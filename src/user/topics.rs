//! Read forum metadata without exposing the attached messages, users or chats.
use super::Account;
use crate::Result;
use grammers_client::tl::{enums as e, functions::messages as rpc, types::messages::ForumTopics};
use grammers_session::types::PeerId;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

const LIMIT: usize = 100;
// Telegram can return pinned and General topics in addition to the requested
// slice. Leave headroom in the IPC frame and avoid tiny server-side windows.
const FETCH_SIZE: i32 = 64;

// Telegram's date, top message ID and topic ID, plus rows already inspected.
// A short page alone does not indicate that pagination is finished.
type Cursor = [i32; 4];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopicRequest {
    pub ids: Option<Vec<i32>>,
    pub cursor: Option<Cursor>,
    pub limit: usize,
    pub query: String,
}

#[derive(Debug, Serialize)]
pub struct Topic {
    pub id: i32,
    pub title: String,
}

#[derive(Debug, Serialize)]
pub struct TopicPage {
    pub topics: Vec<Topic>,
    pub next: Option<Cursor>,
}

impl TopicRequest {
    fn validate(&self) -> Result<()> {
        if !(1..=LIMIT).contains(&self.limit)
            || self.query.chars().count() > 256
            || self.query.chars().any(char::is_control)
            || self.cursor.is_some_and(|c| c.iter().any(|&v| v <= 0))
        {
            return Err("invalid_topic_page");
        }
        if let Some(ids) = &self.ids
            && (self.cursor.is_some()
                || !self.query.is_empty()
                || !(1..=LIMIT).contains(&ids.len())
                || ids.iter().any(|&id| id <= 0)
                || ids.iter().collect::<HashSet<_>>().len() != ids.len())
        {
            return Err("invalid_topic_ids");
        }
        Ok(())
    }

    // Telegram may include pins or the offset topic itself in the next
    // window. Use the same rule for a boundary probe and the actual page.
    fn advances(&self, id: i32, pinned: bool, cursor: Cursor) -> bool {
        id != cursor[2] && (!pinned || !self.query.is_empty())
    }

    fn has_successor(&self, probe: &ForumTopics, cursor: Cursor) -> bool {
        probe.topics.iter().any(|t| {
            matches!(t, e::ForumTopic::Topic(item)
                if self.advances(item.id, item.pinned, cursor))
        })
    }

    fn page(&self, peer: PeerId, raw: ForumTopics) -> Result<TopicPage> {
        if raw.topics.len() > LIMIT || raw.count < 0 {
            return Err("invalid_topic_page");
        }
        let mut topics = Vec::new();
        let mut pinned = Vec::new();
        let mut ids = HashSet::new();
        let mut last = None;
        for entry in raw.topics {
            let e::ForumTopic::Topic(t) = entry else {
                continue;
            };
            if PeerId::from(t.peer) != peer
                || t.id <= 0
                || !ids.insert(t.id)
                || self.ids.as_ref().is_some_and(|ids| !ids.contains(&t.id))
            {
                return Err("invalid_forum_topic");
            }
            // Pinned topics may recur before every chronological page.
            // Preserve their order on page one but never paginate from a pin.
            let pin = t.pinned && self.query.is_empty() && self.ids.is_none();
            if self
                .cursor
                .is_some_and(|c| !self.advances(t.id, t.pinned, c))
            {
                continue;
            }
            if !pin {
                last = Some((t.date, t.top_message, t.id));
            }
            let target = if pin { &mut pinned } else { &mut topics };
            target.push(Topic {
                id: t.id,
                title: if t.title_missing {
                    String::new()
                } else {
                    t.title
                },
            });
        }

        let has_pins = !pinned.is_empty();
        pinned.append(&mut topics);
        let topics = pinned;
        let mut next = None;
        if self.ids.is_none() && last.is_none() {
            // No chronological anchor: never claim a truncated pin-only
            // first page or a repeated offset is a complete result.
            if self.cursor.is_some_and(|c| ids.contains(&c[2]))
                || (self.cursor.is_none() && has_pins && raw.count > topics.len() as i32)
            {
                return Err("topics_not_advancing");
            }
        }
        if self.ids.is_none()
            && let Some((created, top, id)) = last
        {
            let seen = self
                .cursor
                .map_or(0, |c| c[3])
                .checked_add(topics.len() as i32)
                .ok_or("invalid_topic_cursor")?;
            // The count can exclude General or pinned topics. A filled window
            // or a continuation may still have a successor at the count boundary.
            if raw.count > seen
                || has_pins
                || ids.contains(&1)
                || self.cursor.is_some()
                || topics.len() >= FETCH_SIZE as usize
            {
                let date = if raw.order_by_create_date {
                    created
                } else {
                    raw.messages
                        .iter()
                        .find_map(|msg| {
                            let (msg_id, source, date) = match msg {
                                e::Message::Message(m) => (m.id, &m.peer_id, m.date),
                                e::Message::Service(m) => (m.id, &m.peer_id, m.date),
                                e::Message::Empty(_) => return None,
                            };
                            (msg_id == top && PeerId::from(source.clone()) == peer).then_some(date)
                        })
                        .ok_or("missing_topic_message")?
                };
                if date <= 0 || top <= 0 {
                    return Err("topics_not_advancing");
                }
                next = Some([date, top, id, seen]);
            }
        }
        Ok(TopicPage { topics, next })
    }
}

impl Account<'_> {
    pub async fn forum_topics(&self, key: &str, page: TopicRequest) -> Result<TopicPage> {
        page.validate()?;
        let d = self.resolve(key).await?;
        if !d.chat.forum {
            return Err("not_forum");
        }
        let peer = d.reference.into();
        if let Some(ids) = &page.ids {
            let req = rpc::GetForumTopicsById {
                peer,
                topics: ids.clone(),
            };
            let e::messages::ForumTopics::Topics(raw) =
                self.read(|| self.client.invoke(&req)).await?;
            return page.page(d.reference.id, raw);
        }

        let fetch = |cursor: Option<Cursor>| {
            let [offset_date, offset_id, offset_topic, _] = cursor.unwrap_or_default();
            rpc::GetForumTopics {
                peer: peer.clone(),
                q: (!page.query.is_empty()).then(|| page.query.clone()),
                offset_date,
                offset_id,
                offset_topic,
                limit: FETCH_SIZE,
            }
        };
        let req = fetch(page.cursor);
        let e::messages::ForumTopics::Topics(raw) = self.read(|| self.client.invoke(&req)).await?;
        let count = raw.count;
        let mut result = page.page(d.reference.id, raw)?;
        if let Some(cursor) = result.next
            && cursor[3] >= count
        {
            // Only probe an ambiguous boundary. A count excluding pins must
            // neither truncate the list nor leave a spurious empty next page.
            let req = fetch(Some(cursor));
            let e::messages::ForumTopics::Topics(probe) =
                self.read(|| self.client.invoke(&req)).await?;
            if !page.has_successor(&probe, cursor) {
                result.next = None;
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use grammers_client::tl::types as t;
    use serde_json::json;

    fn request() -> TopicRequest {
        TopicRequest {
            ids: None,
            cursor: None,
            limit: 100,
            query: String::new(),
        }
    }

    fn channel(id: i64) -> e::Peer {
        e::Peer::Channel(t::PeerChannel { channel_id: id })
    }

    fn answer(id: i32) -> ForumTopics {
        let topic = t::ForumTopic {
            my: false,
            closed: false,
            pinned: false,
            short: false,
            hidden: false,
            title_missing: false,
            id,
            date: 123,
            peer: channel(42),
            title: "资料".into(),
            icon_color: 0,
            icon_emoji_id: None,
            top_message: 99,
            read_inbox_max_id: 0,
            read_outbox_max_id: 0,
            unread_count: 0,
            unread_mentions_count: 0,
            unread_reactions_count: 0,
            unread_poll_votes_count: 0,
            from_id: channel(42),
            notify_settings: e::PeerNotifySettings::Settings(t::PeerNotifySettings {
                show_previews: None,
                silent: None,
                mute_until: None,
                ios_sound: None,
                android_sound: None,
                other_sound: None,
                stories_muted: None,
                stories_hide_sender: None,
                stories_ios_sound: None,
                stories_android_sound: None,
                stories_other_sound: None,
            }),
            draft: None,
        };
        ForumTopics {
            count: 2,
            topics: vec![e::ForumTopic::Topic(topic)],
            order_by_create_date: true,
            messages: vec![],
            chats: vec![],
            users: vec![],
            pts: 1,
        }
    }

    #[test]
    fn short_pages_follow_creation_or_top_message_date_across_count_boundary() {
        let peer = PeerId::from(channel(42));
        let mut req = request();
        let mut raw = answer(1);
        let page = req.page(peer, raw.clone()).unwrap();
        assert_eq!(
            json!(page),
            json!({
                "topics": [{"id": 1, "title":"资料"}],
                "next": [123, 99, 1, 1],
            })
        );
        req.cursor = page.next;
        assert_eq!(
            req.page(peer, answer(57)).unwrap().next,
            Some([123, 99, 57, 2])
        );
        assert_eq!(
            req.page(
                peer,
                ForumTopics {
                    topics: vec![],
                    ..answer(57)
                }
            )
            .unwrap()
            .next,
            None
        );
        req.cursor = None;
        raw.order_by_create_date = false;
        let service = |chat| {
            e::Message::Service(t::MessageService {
                out: false,
                mentioned: false,
                media_unread: false,
                reactions_are_possible: false,
                silent: false,
                post: false,
                legacy: false,
                id: 99,
                from_id: None,
                peer_id: channel(chat),
                saved_peer_id: None,
                reply_to: None,
                date: 456,
                action: e::MessageAction::Empty,
                reactions: None,
                ttl_period: None,
            })
        };
        raw.messages.push(service(43));
        assert_eq!(
            req.page(peer, raw.clone()).unwrap_err(),
            "missing_topic_message"
        );
        raw.messages.push(service(42));
        let next = req.page(peer, raw.clone()).unwrap().next;
        assert_eq!(next, Some([456, 99, 1, 1]));
        req.cursor = next;
        assert_eq!(req.page(peer, raw).unwrap_err(), "topics_not_advancing");
    }

    #[test]
    fn pins_do_not_hide_another_page_or_become_the_cursor() {
        let peer = PeerId::from(channel(42));
        let mut req = request();
        req.limit = 1;
        let mut raw = answer(42);
        let mut pin = answer(1).topics.pop().unwrap();
        if let e::ForumTopic::Topic(topic) = &mut pin {
            topic.pinned = true;
        }
        raw.topics.push(pin.clone());
        let first = req.page(peer, raw).unwrap();
        assert_eq!(
            first.topics.iter().map(|t| t.id).collect::<Vec<_>>(),
            vec![1, 42]
        );
        assert_eq!(first.next, Some([123, 99, 42, 2]));
        req.cursor = first.next;
        let mut raw = answer(57);
        raw.topics.insert(0, pin.clone());
        let second = req.page(peer, raw).unwrap();
        assert_eq!(second.topics.len(), 1);
        assert_eq!(second.topics[0].id, 57);
        assert_eq!(second.next, Some([123, 99, 57, 3]));
        let only_pin = req
            .page(
                peer,
                ForumTopics {
                    topics: vec![pin],
                    ..answer(1)
                },
            )
            .unwrap();
        assert!(only_pin.topics.is_empty());
        assert!(only_pin.next.is_none());
    }

    #[test]
    fn general_and_overlapping_windows_probe_and_advance_consistently() {
        let peer = PeerId::from(channel(42));
        for query in ["", "资料"] {
            let mut req = request();
            req.query = query.into();
            let mut first = answer(1);
            first.topics.extend(answer(42).topics);
            let cursor = req.page(peer, first).unwrap().next.unwrap();
            assert_eq!(cursor, [123, 99, 42, 2]);
            req.cursor = Some(cursor);
            assert!(!req.has_successor(&answer(42), cursor));
            for order in [[42, 57], [57, 42]] {
                let mut raw = answer(order[0]);
                raw.topics.extend(answer(order[1]).topics);
                assert!(req.has_successor(&raw, cursor));
                let next = req.page(peer, raw).unwrap();
                assert_eq!(next.topics.len(), 1);
                assert_eq!(next.topics[0].id, 57);
                assert_eq!(next.next, Some([123, 99, 57, 3]));
            }
        }
    }

    #[test]
    fn only_pins_cannot_silently_end_an_incomplete_first_window() {
        let peer = PeerId::from(channel(42));
        let req = request();
        let mut raw = answer(3);
        if let e::ForumTopic::Topic(t) = &mut raw.topics[0] {
            t.pinned = true;
        }
        assert_eq!(
            req.page(peer, raw.clone()).unwrap_err(),
            "topics_not_advancing"
        );
        raw.count = 1;
        let complete = req.page(peer, raw).unwrap();
        assert_eq!(complete.topics.len(), 1);
        assert!(complete.next.is_none());
    }

    #[test]
    fn batch_only_exposes_requested_topics_of_this_forum() {
        let peer = PeerId::from(channel(42));
        let mut req = request();
        req.ids = Some(vec![1, 7]);
        let mut raw = answer(1);
        raw.count = 200;
        raw.topics
            .push(e::ForumTopic::Deleted(t::ForumTopicDeleted { id: 7 }));
        let page = req.page(peer, raw).unwrap();
        assert_eq!(page.topics.len(), 1);
        assert_eq!(page.next, None);
        assert_eq!(
            req.page(peer, answer(9)).unwrap_err(),
            "invalid_forum_topic"
        );
        assert_eq!(
            req.page(PeerId::from(channel(43)), answer(1)).unwrap_err(),
            "invalid_forum_topic"
        );
        req.validate().unwrap();
        req.query = "资料".into();
        assert_eq!(req.validate(), Err("invalid_topic_ids"));
        req.query.clear();
        for ids in [vec![], vec![1, 1], vec![0], (1..102).collect()] {
            req.ids = Some(ids);
            assert_eq!(req.validate(), Err("invalid_topic_ids"));
        }
        req.ids = None;
        req.cursor = Some([0, 1, 1, 2]);
        assert_eq!(req.validate(), Err("invalid_topic_page"));
    }
}
