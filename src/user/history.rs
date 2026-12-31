use super::{Account, Dialog, Message, dto::senders, signed};
use crate::{Result, telegram::complete};
use grammers_client::{
    InvocationError,
    tl::{enums as e, functions::messages as rpc, types::messages as rows},
};
use grammers_session::types::PeerId;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

const LIMIT: usize = 32;
const PAGE_BYTES: usize = 1024 * 1024 - 4096;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct History {
    /// Inclusive start in ascending order, exclusive upper bound in descending
    /// order. Zero means the oldest/newest known message, respectively.
    pub cursor: i32,
    /// Inclusive upper bound, zero for open-ended.
    pub end: i32,
    pub ascending: bool,
    pub limit: usize,
    #[serde(default)]
    pub topic: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct Page {
    pub items: Vec<Message>,
    pub next_cursor: Option<i32>,
}

impl History {
    fn validate(&self) -> Result<()> {
        if self.cursor < 0
            || self.end < 0
            || !(1..=LIMIT).contains(&self.limit)
            || self.topic.is_some_and(|topic| topic <= 0)
        {
            return Err("invalid_range");
        }
        Ok(())
    }
    fn next(&self, after: i32) -> Option<i32> {
        if self.ascending {
            if self.end > 0 && after >= self.end {
                None
            } else {
                after.checked_add(1)
            }
        } else if after <= 1 {
            None
        } else {
            Some(after)
        }
    }

    // Track the *last inspected id*, even if it denotes a deleted message.
    // Never use a row count as the cursor, especially in sparse group histories.
    fn page(&self, mut rows: Vec<(i32, Option<Message>)>, capacity: usize) -> Result<Page> {
        self.validate()?;
        rows.sort_unstable_by_key(|x| x.0);
        rows.dedup_by_key(|x| x.0);
        if !self.ascending {
            rows.reverse()
        }
        let mut items = Vec::new();
        let mut used = 0;
        let mut last = None;
        let mut next_cursor = None;
        for (id, item) in rows {
            if id <= 0
                || (self.ascending && id < self.cursor)
                || (!self.ascending && self.cursor != 0 && id >= self.cursor)
            {
                return Err("history_not_advancing");
            }
            if self.end > 0 && id > self.end {
                if self.ascending {
                    next_cursor = None;
                    break;
                }
                return Err("wrong_range");
            }
            if let Some(msg) = item {
                let size = serde_json::to_vec(&msg).map_err(|_| "encoding")?.len() + 1;
                if size > capacity && items.is_empty() {
                    return Err("message_too_large");
                }
                if used + size > capacity || items.len() >= self.limit {
                    break;
                }
                used += size;
                items.push(msg);
            }
            last = Some(id);
            next_cursor = self.next(id);
        }
        if last.is_none() {
            next_cursor = None
        }
        Ok(Page { items, next_cursor })
    }
}

impl Account<'_> {
    pub async fn messages(&self, peer: &Dialog, ids: &[i32]) -> Result<Vec<Option<Message>>> {
        let unique: HashSet<_> = ids.iter().collect();
        if !(1..=LIMIT).contains(&ids.len())
            || unique.len() != ids.len()
            || ids.iter().any(|id| *id <= 0)
        {
            return Err("invalid_message_ids");
        }
        let values = self.by_id(peer.reference, ids).await?;
        if values.len() != ids.len() {
            return Err("wrong_message");
        }
        values
            .into_iter()
            .zip(ids)
            .map(|(value, id)| {
                let Some(m) = value else { return Ok(None) };
                if m.id() != *id || m.peer_id() != peer.reference.id {
                    return Err("wrong_message");
                }
                let mut names = HashMap::new();
                if let Some(sender) = m.sender()
                    && let Some(name) = sender.username()
                {
                    names.insert(signed(sender.id())?, name.to_owned());
                }
                Message::from_raw(&m.raw, &peer.chat, self.id, &names)
            })
            .collect()
    }

    pub async fn album(&self, key: &str, id: i32) -> Result<Vec<Message>> {
        if id <= 0 {
            return Err("invalid_message_id");
        }
        // Non-channel message numbers can be interleaved with other dialogs.
        // Ask Telegram for a window of rows in this peer, not id +/- 9.
        let d = self.resolve(key).await?;
        let request = rpc::GetHistory {
            peer: d.reference.into(),
            offset_id: id,
            offset_date: 0,
            add_offset: -10,
            limit: 20,
            max_id: 0,
            min_id: 0,
            hash: 0,
        };
        let mut items = self
            .rows(&d, request, false, None)
            .await?
            .into_iter()
            .filter_map(|(_, item)| item)
            .collect::<Vec<_>>();
        items.sort_unstable_by_key(|m| m.id);
        let group = items
            .iter()
            .find(|m| m.id == id)
            .and_then(|m| m.group_id.clone())
            .ok_or("no_album")?;
        items.retain(|m| m.group_id.as_ref() == Some(&group));
        if items.len() > 10 {
            return Err("invalid_album");
        }
        Ok(items)
    }

    pub async fn history(&self, key: &str, h: History) -> Result<Page> {
        h.validate()?;
        if h.ascending && h.end != 0 && h.cursor > h.end {
            return h.page(Vec::new(), PAGE_BYTES);
        }
        let d = self.resolve(key).await?;
        let limit = h.limit as i32;
        let exclusive = h.end.checked_add(1).filter(|_| h.end != 0).unwrap_or(0);
        let offset_id = if h.ascending {
            h.cursor.max(1)
        } else if exclusive > 0 && (h.cursor == 0 || h.cursor > exclusive) {
            exclusive
        } else {
            h.cursor
        };
        let request = rpc::GetHistory {
            peer: d.reference.into(),
            offset_id,
            offset_date: 0,
            add_offset: if h.ascending { -limit } else { 0 },
            limit,
            max_id: exclusive,
            min_id: if h.ascending { h.cursor.max(1) - 1 } else { 0 },
            hash: 0,
        };
        h.page(self.rows(&d, request, true, h.topic).await?, PAGE_BYTES)
    }

    async fn rows(
        &self,
        d: &Dialog,
        request: rpc::GetHistory,
        whole: bool,
        topic: Option<i32>,
    ) -> Result<Vec<(i32, Option<Message>)>> {
        let answer = self
            .read(|| async {
                let Some(topic) = topic else {
                    return self.client.invoke(&request).await;
                };
                let request = rpc::GetReplies {
                    peer: request.peer.clone(),
                    msg_id: topic,
                    offset_id: request.offset_id,
                    offset_date: request.offset_date,
                    add_offset: request.add_offset,
                    limit: request.limit,
                    max_id: request.max_id,
                    min_id: request.min_id,
                    hash: request.hash,
                };
                match self.client.invoke(&request).await {
                    // A deleted topic has no messages. The others can still be read.
                    Err(InvocationError::Rpc(error)) if error.is("TOPIC_ID_INVALID") => {
                        Ok(rows::Messages {
                            messages: vec![],
                            topics: vec![],
                            chats: vec![],
                            users: vec![],
                        }
                        .into())
                    }
                    answer => answer,
                }
            })
            .await?;
        use e::messages::Messages::*;
        let (mut messages, users) = match answer {
            Messages(x) => (x.messages, x.users),
            Slice(x) => (x.messages, x.users),
            ChannelMessages(x) => (x.messages, x.users),
            NotModified(_) => return Err("invalid_history"),
        };
        let names = senders(&users);
        let mut rows = Vec::with_capacity(messages.len());
        for mut raw in messages.drain(..) {
            if whole {
                complete(self.client, self.pool, d.reference, &mut raw).await?;
            }
            let id = raw.id();
            rows.push((id, Message::from_raw(&raw, &d.chat, self.id, &names)?));
        }
        Ok(rows)
    }

    pub async fn discussion(&self, key: &str, id: i32) -> Result<Message> {
        if id <= 0 {
            return Err("invalid_message_id");
        }
        let source = self.resolve(key).await?;
        let request = rpc::GetDiscussionMessage {
            peer: source.reference.into(),
            msg_id: id,
        };
        let e::messages::DiscussionMessage::Message(r) =
            self.read(|| self.client.invoke(&request)).await?;
        self.remember_chats(&r.chats).await;
        let names = senders(&r.users);
        for raw in r.messages.iter().rev() {
            let e::Message::Message(m) = raw else {
                continue;
            };
            let peer = PeerId::from(m.peer_id.clone());
            if peer == source.reference.id {
                continue;
            }
            let d = self.numeric(peer).await?;
            if !matches!(d.chat.kind, "group" | "supergroup") {
                return Err("wrong_peer");
            }
            return Message::from_raw(raw, &d.chat, self.id, &names)?.ok_or("no_discussion");
        }
        Err("no_discussion")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sparse_ids_holes_and_upper_bound() {
        let h = History {
            cursor: 19,
            end: 100,
            ascending: true,
            limit: 3,
            topic: None,
        };
        let p = h
            .page(
                vec![(98, None), (27, None), (19, None), (19, None)],
                PAGE_BYTES,
            )
            .unwrap();
        assert_eq!(p.next_cursor, Some(99));
        assert!(h.page(vec![(13, None)], PAGE_BYTES).is_err());
        assert!(
            History {
                topic: Some(0),
                ..h
            }
            .validate()
            .is_err()
        );
        assert_eq!(
            h.page(vec![(100, None)], PAGE_BYTES).unwrap().next_cursor,
            None
        );
        assert_eq!(
            h.page(vec![(101, None)], PAGE_BYTES).unwrap().next_cursor,
            None
        );
        assert_eq!(h.page(vec![], PAGE_BYTES).unwrap().next_cursor, None);
        let h = History {
            ascending: false,
            ..h
        };
        assert_eq!(
            h.page(vec![(7, None), (18, None)], PAGE_BYTES)
                .unwrap()
                .next_cursor,
            Some(7)
        );
        assert!(h.page(vec![(19, None)], PAGE_BYTES).is_err());
    }
}
