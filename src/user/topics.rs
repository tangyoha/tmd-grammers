//! Read forum metadata without exposing the attached messages, users or chats.
use super::Account;
use crate::Result;
use grammers_client::tl::{enums as e, functions::messages as rpc, types::messages::ForumTopics};
use grammers_session::types::PeerId;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

const LIMIT: usize = 100;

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

    fn page(&self, peer: PeerId, raw: ForumTopics) -> Result<TopicPage> {
        if raw.topics.len() > LIMIT || raw.count < 0 {
            return Err("invalid_topic_page");
        }
        let mut topics = Vec::new();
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
            last = Some((t.date, t.top_message, t.id));
            topics.push(Topic {
                id: t.id,
                title: if t.title_missing {
                    String::new()
                } else {
                    t.title
                },
            });
        }

        let mut next = None;
        if self.ids.is_none()
            && let Some((created, top, id)) = last
        {
            // A repeated page can appear to exhaust count if counted twice.
            if self.cursor.is_some_and(|c| c[1] == top && c[2] == id) {
                return Err("topics_not_advancing");
            }
            let seen = self
                .cursor
                .map_or(0, |c| c[3])
                .checked_add(topics.len() as i32)
                .ok_or("invalid_topic_cursor")?;
            if raw.count > seen {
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
        let e::messages::ForumTopics::Topics(raw) = if let Some(ids) = &page.ids {
            let req = rpc::GetForumTopicsById {
                peer,
                topics: ids.clone(),
            };
            self.read(|| self.client.invoke(&req)).await?
        } else {
            let [offset_date, offset_id, offset_topic, _] = page.cursor.unwrap_or_default();
            let req = rpc::GetForumTopics {
                peer,
                q: (!page.query.is_empty()).then(|| page.query.clone()),
                offset_date,
                offset_id,
                offset_topic,
                limit: page.limit as i32,
            };
            self.read(|| self.client.invoke(&req)).await?
        };
        page.page(d.reference.id, raw)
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
    fn short_pages_follow_creation_or_top_message_date_and_stop_at_count() {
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
        assert_eq!(req.page(peer, answer(57)).unwrap().next, None);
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
