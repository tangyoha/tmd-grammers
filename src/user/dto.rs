//! Only explicit, portable fields cross the process boundary. Never serialize
//! TL objects, access hashes, temporary file references or phone numbers.
use super::{Chat, canonical, signed};
use crate::Result;
use grammers_client::{
    media::Photo,
    tl::{enums as e, types as t},
};
use grammers_session::types::PeerId;
use serde::{Deserialize, Serialize};
use std::{borrow::Cow, collections::HashMap};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Entity {
    pub kind: String,
    pub offset: i32,
    pub length: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
}

impl Entity {
    pub fn from_tl(raw: &e::MessageEntity) -> Option<Self> {
        use e::MessageEntity::*;
        let mut value = None;
        let kind = match raw {
            Mention(_) => "mention",
            Hashtag(_) => "hashtag",
            BotCommand(_) => "bot_command",
            Url(_) => "url",
            Email(_) => "email",
            Bold(_) => "bold",
            Italic(_) => "italic",
            Code(_) => "code",
            Pre(x) => {
                value = Some(x.language.clone());
                "pre"
            }
            TextUrl(x) => {
                value = Some(x.url.clone());
                "text_link"
            }
            MentionName(x) => {
                value = Some(x.user_id.to_string());
                "text_mention"
            }
            Phone(_) => "phone_number",
            Cashtag(_) => "cashtag",
            Underline(_) => "underline",
            Strike(_) => "strikethrough",
            BankCard(_) => "bank_card",
            Spoiler(_) => "spoiler",
            CustomEmoji(x) => {
                value = Some(x.document_id.to_string());
                "custom_emoji"
            }
            Blockquote(x) => {
                if x.collapsed {
                    "expandable_blockquote"
                } else {
                    "blockquote"
                }
            }
            _ => return None,
        };
        Some(Self {
            kind: kind.to_owned(),
            offset: raw.offset(),
            length: raw.length(),
            value,
        })
    }

    pub fn validate(text: &str, entities: &[Entity]) -> Result<()> {
        if entities.is_empty() {
            return Ok(());
        }
        if entities.len() > 512 {
            return Err("invalid_entity");
        }
        let bounds = Self::bounds(text);
        if !entities.iter().all(|e| e.valid(&bounds)) {
            return Err("invalid_entity");
        }
        Ok(())
    }
    fn bounds(text: &str) -> Vec<bool> {
        let mut bounds = vec![true];
        for ch in text.chars() {
            if ch.len_utf16() == 2 {
                bounds.push(false)
            }
            bounds.push(true);
        }
        bounds
    }
    fn valid(&self, bounds: &[bool]) -> bool {
        self.length > 0
            && bounds.get(self.offset as usize) == Some(&true)
            && self
                .offset
                .checked_add(self.length)
                .is_some_and(|end| bounds.get(end as usize) == Some(&true))
    }
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct Media {
    pub kind: &'static str,
    pub id: String,
    pub size: u64,
    pub date: i32,
    pub name: Option<String>,
    pub mime: String,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub duration: Option<i32>,
    pub title: Option<String>,
    pub performer: Option<String>,
}

impl Media {
    pub fn from_tl(raw: &e::MessageMedia) -> Option<Self> {
        match raw {
            e::MessageMedia::Photo(photo) => {
                let e::Photo::Photo(p) = photo.photo.as_ref()? else {
                    return None;
                };
                let size = Photo::from_raw_media(photo.clone()).size()? as u64;
                let (width, height) = p
                    .sizes
                    .iter()
                    .filter_map(|s| {
                        let (w, h, n) = match s {
                            e::PhotoSize::Size(x) => (x.w, x.h, x.size),
                            e::PhotoSize::Progressive(x) => (x.w, x.h, *x.sizes.last()?),
                            e::PhotoSize::PhotoCachedSize(x) => (x.w, x.h, x.bytes.len() as i32),
                            _ => return None,
                        };
                        (n as u64 == size).then_some((Some(w), Some(h)))
                    })
                    .next()
                    .unwrap_or_default();
                Some(Self {
                    kind: "photo",
                    id: format!("photo:{}", p.id),
                    size,
                    date: p.date,
                    name: None,
                    mime: "image/jpeg".into(),
                    width,
                    height,
                    duration: None,
                    title: None,
                    performer: None,
                })
            }
            e::MessageMedia::Document(doc) => {
                let e::Document::Document(d) = doc.document.as_ref()? else {
                    return None;
                };
                let mut info = Self {
                    kind: "document",
                    id: format!("document:{}", d.id),
                    size: d.size.try_into().ok()?,
                    date: d.date,
                    name: None,
                    mime: d.mime_type.clone(),
                    width: None,
                    height: None,
                    duration: None,
                    title: None,
                    performer: None,
                };
                let mut special = None;
                for attr in &d.attributes {
                    use e::DocumentAttribute::*;
                    match attr {
                        Filename(x) => info.name = Some(x.file_name.clone()),
                        ImageSize(x) => {
                            info.width = Some(x.w);
                            info.height = Some(x.h);
                        }
                        Video(x) => {
                            info.width = Some(x.w);
                            info.height = Some(x.h);
                            info.duration = Some(x.duration as i32);
                            info.kind = if x.round_message || doc.round {
                                "video_note"
                            } else {
                                "video"
                            };
                        }
                        Audio(x) => {
                            info.kind = if x.voice || doc.voice {
                                "voice"
                            } else {
                                "audio"
                            };
                            info.duration = Some(x.duration);
                            info.performer = x.performer.clone();
                            info.title = x.title.clone();
                        }
                        Animated => special = Some("animation"),
                        Sticker(_) | CustomEmoji(_) => special = Some("sticker"),
                        HasStickers => {}
                    }
                }
                if let Some(kind) = special {
                    info.kind = kind;
                }
                Some(info)
            }
            _ => None,
        }
    }
}

/// The one file a message stands for. Rich text lists its files apart from
/// `media`: take the first video, audio or document, or else the first photo.
pub(crate) fn attachment(raw: &e::Message) -> Option<Cow<'_, e::MessageMedia>> {
    let e::Message::Message(m) = raw else {
        return None;
    };
    if let Some(media) = &m.media {
        return Some(Cow::Borrowed(media));
    }
    let e::RichMessage::Message(rich) = m.rich_message.as_ref()?;
    let documents = rich.documents.iter().map(|document| {
        e::MessageMedia::Document(t::MessageMediaDocument {
            nopremium: false,
            spoiler: false,
            video: false,
            round: false,
            voice: false,
            document: Some(document.clone()),
            alt_documents: None,
            video_cover: None,
            video_timestamp: None,
            ttl_seconds: None,
        })
    });
    let photos = rich.photos.iter().map(|photo| {
        e::MessageMedia::Photo(t::MessageMediaPhoto {
            spoiler: false,
            live_photo: false,
            photo: Some(photo.clone()),
            ttl_seconds: None,
            video: None,
        })
    });
    documents
        .chain(photos)
        .filter_map(|media| Some((Media::from_tl(&media)?.kind, media)))
        .min_by_key(|(kind, _)| match *kind {
            "animation" | "sticker" => 2,
            "photo" => 1,
            _ => 0,
        })
        .map(|(_, media)| Cow::Owned(media))
}

#[derive(Clone, Debug, Serialize)]
pub struct Message {
    pub id: i32,
    pub chat: Chat,
    pub service: bool,
    pub topic_created: bool,
    pub unsupported: bool,
    pub date: i32,
    pub edit_date: Option<i32>,
    pub sender_id: Option<String>,
    pub sender_username: Option<String>,
    pub text: String,
    pub entities: Vec<Entity>,
    pub reply_id: Option<i32>,
    pub topic_id: Option<i32>,
    pub group_id: Option<String>,
    pub protected: bool,
    pub media: Option<Media>,
    /// Files of a rich message beyond `media`. They are not downloaded.
    pub more_files: usize,
}

pub(super) fn senders(users: &[e::User]) -> HashMap<i64, String> {
    users
        .iter()
        .filter_map(|user| match user {
            e::User::User(u) => Some((u.id, u.username.clone()?)),
            _ => None,
        })
        .collect()
}

/// Forum roots and General are resolved exactly once, from the TL header.
/// Keep ordinary chat metadata unchanged, including the absence of a topic.
/// Replies without the topic flag belong to General. Those sent before the
/// group became a forum still name the top of their old thread.
pub(super) fn reply(
    forum: bool,
    peer: &e::Peer,
    header: Option<&e::MessageReplyHeader>,
) -> Result<(Option<i32>, Option<i32>)> {
    let Some(e::MessageReplyHeader::Header(h)) = header else {
        return Ok((None, forum.then_some(1)));
    };
    let parent = h.reply_to_msg_id;
    let top = h.reply_to_top_id;
    if !forum {
        return Ok((parent, top.or(if h.forum_topic { parent } else { None })));
    }
    if parent.is_some_and(|id| id <= 0) || top.is_some_and(|id| id <= 0) {
        return Err("invalid_topic");
    }
    let topic = if !h.forum_topic {
        1
    } else if let Some(id) = top {
        id
    } else {
        // A cross-chat quote's parent is not a local topic ID.
        if h.reply_from.is_some()
            || h.reply_to_peer_id
                .as_ref()
                .is_some_and(|other| other != peer)
        {
            return Err("invalid_topic");
        }
        parent.ok_or("invalid_topic")?
    };
    Ok((parent, Some(topic)))
}

impl Message {
    pub(super) fn from_raw(
        raw: &e::Message,
        chat: &Chat,
        own: i64,
        names: &HashMap<i64, String>,
    ) -> Result<Option<Self>> {
        let (id, peer, date, from, out, header) = match raw {
            e::Message::Message(x) => (
                x.id,
                &x.peer_id,
                x.date,
                x.from_id.as_ref(),
                x.out,
                x.reply_to.as_ref(),
            ),
            e::Message::Service(x) => (
                x.id,
                &x.peer_id,
                x.date,
                x.from_id.as_ref(),
                x.out,
                x.reply_to.as_ref(),
            ),
            e::Message::Empty(_) => return Ok(None),
        };
        if id <= 0 || signed(PeerId::from(peer.clone()))?.to_string() != chat.id {
            return Err("wrong_message");
        }
        let sender = match from {
            Some(s) => Some(signed(PeerId::from(s.clone()))?),
            None if chat.kind == "channel" => None,
            None if out => Some(own),
            None if matches!(chat.kind, "private" | "bot") => Some(canonical(&chat.id)?),
            None => None,
        };
        let topic_created = chat.forum
            && matches!(raw, e::Message::Service(m) if matches!(m.action, e::MessageAction::TopicCreate(_)));
        let (reply_id, topic_id) = reply(chat.forum, peer, header)?;
        let mut result = Self {
            id,
            chat: chat.clone(),
            service: matches!(raw, e::Message::Service(_)),
            topic_created,
            unsupported: false,
            date,
            edit_date: None,
            sender_id: sender.map(|x| x.to_string()),
            sender_username: sender.and_then(|i| names.get(&i).cloned()),
            text: String::new(),
            entities: Vec::new(),
            reply_id,
            topic_id: if topic_created { Some(id) } else { topic_id },
            group_id: None,
            protected: chat.protected,
            media: None,
            more_files: 0,
        };
        if let e::Message::Message(m) = raw {
            result.text = m.message.clone();
            result.edit_date = m.edit_date;
            result.protected |= m.noforwards;
            result.group_id = m.grouped_id.map(|g| g.to_string());
            result.entities = m
                .entities
                .iter()
                .flatten()
                .filter_map(Entity::from_tl)
                .collect();
            if !result.entities.is_empty() {
                let bounds = Entity::bounds(&result.text);
                result.entities.retain(|entity| entity.valid(&bounds));
            }
            if let Some(raw) = attachment(raw).as_deref() {
                result.media = Media::from_tl(raw);
                result.unsupported = result
                    .media
                    .as_ref()
                    .is_none_or(|m| matches!(m.kind, "animation" | "sticker"))
                    && !matches!(raw, e::MessageMedia::Empty | e::MessageMedia::WebPage(_));
            }
            if let (Some(_), None, Some(e::RichMessage::Message(rich))) =
                (&result.media, &m.media, &m.rich_message)
            {
                result.more_files = rich.documents.len() + rich.photos.len() - 1;
            }
        }
        Ok(Some(result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use grammers_client::tl::types as t;

    fn channel(id: i64) -> e::Peer {
        e::Peer::Channel(t::PeerChannel { channel_id: id })
    }

    fn header(
        forum: bool,
        parent: Option<i32>,
        top: Option<i32>,
        foreign: bool,
    ) -> e::MessageReplyHeader {
        e::MessageReplyHeader::Header(t::MessageReplyHeader {
            reply_to_scheduled: false,
            forum_topic: forum,
            quote: false,
            reply_to_ephemeral: false,
            reply_to_msg_id: parent,
            reply_to_peer_id: foreign.then(|| channel(900)),
            reply_from: None,
            reply_media: None,
            reply_to_top_id: top,
            quote_text: None,
            quote_entities: None,
            quote_offset: None,
            todo_item_id: None,
            poll_option: None,
            quote_rich: None,
        })
    }

    #[test]
    fn forum_roots_are_distinct_from_ordinary_replies_and_cross_chat_quotes() {
        let peer = channel(12345);
        assert_eq!(reply(true, &peer, None), Ok((None, Some(1))));
        assert_eq!(reply(false, &peer, None), Ok((None, None)));
        let story = e::MessageReplyHeader::MessageReplyStoryHeader(t::MessageReplyStoryHeader {
            peer: channel(12345),
            story_id: 12,
        });
        assert_eq!(reply(true, &peer, Some(&story)), Ok((None, Some(1))));
        for (flag, parent, top, remote, want) in [
            (false, 33, None, false, 1),
            (false, 33, None, true, 1),
            (false, 33, Some(41), false, 1),
            (true, 41, None, false, 41),
            (true, 70, Some(41), false, 41),
            (true, 70, Some(41), true, 41),
        ] {
            let h = header(flag, Some(parent), top, remote);
            assert_eq!(reply(true, &peer, Some(&h)), Ok((Some(parent), Some(want))));
        }
        let mut forwarded = header(true, Some(33), None, false);
        let e::MessageReplyHeader::Header(h) = &mut forwarded else {
            unreachable!()
        };
        h.reply_from = Some(
            t::MessageFwdHeader {
                imported: false,
                saved_out: false,
                from_id: Some(channel(900)),
                from_name: None,
                date: 0,
                channel_post: None,
                post_author: None,
                saved_from_peer: None,
                saved_from_msg_id: None,
                saved_from_id: None,
                saved_from_name: None,
                saved_date: None,
                psa_type: None,
            }
            .into(),
        );
        for h in [
            forwarded,
            header(true, Some(33), None, true),
            header(true, None, None, false),
            header(true, Some(1), Some(0), false),
            header(true, Some(-2), Some(41), false),
        ] {
            assert_eq!(reply(true, &peer, Some(&h)), Err("invalid_topic"));
        }
    }

    #[test]
    fn topic_creation_is_an_addressable_root_without_leaking_service_payloads() {
        let chat = Chat {
            id: "-1000000012345".into(),
            kind: "supergroup",
            title: None,
            username: None,
            protected: false,
            forum: true,
            premium: false,
            linked_id: None,
        };
        let mut raw = e::Message::Service(t::MessageService {
            out: false,
            mentioned: false,
            media_unread: false,
            reactions_are_possible: false,
            silent: false,
            post: false,
            legacy: false,
            id: 41,
            from_id: None,
            peer_id: channel(12345),
            saved_peer_id: None,
            reply_to: None,
            date: 1700000000,
            action: e::MessageAction::TopicCreate(t::MessageActionTopicCreate {
                title_missing: false,
                title: "private fixture".into(),
                icon_color: 0,
                icon_emoji_id: None,
            }),
            reactions: None,
            ttl_period: None,
        });
        let convert = |m: &e::Message| {
            Message::from_raw(m, &chat, 99, &HashMap::new())
                .unwrap()
                .unwrap()
        };
        let dto = convert(&raw);
        assert!(dto.service && dto.topic_created);
        assert_eq!(dto.topic_id, Some(41));
        assert!(
            !serde_json::to_string(&dto)
                .unwrap()
                .contains("private fixture")
        );
        if let e::Message::Service(m) = &mut raw {
            m.action = e::MessageAction::Empty;
        }
        let ordinary = convert(&raw);
        assert!(ordinary.service && !ordinary.topic_created);
    }

    #[test]
    fn a_rich_message_stands_for_its_main_file() {
        use grammers_client::tl::Deserializable;
        let document = |id, attributes| {
            e::Document::Document(t::Document {
                id,
                access_hash: 1,
                file_reference: vec![7],
                date: 0,
                mime_type: "video/mp4".into(),
                size: 9,
                thumbs: None,
                video_thumbs: None,
                dc_id: 2,
                attributes,
            })
        };
        let animation = document(5, vec![e::DocumentAttribute::Animated]);
        let video = document(6, vec![]);
        let photo = e::Photo::Photo(t::Photo {
            has_stickers: false,
            id: 7,
            access_hash: 1,
            file_reference: vec![7],
            date: 0,
            sizes: vec![e::PhotoSize::Size(t::PhotoSize {
                r#type: "y".into(),
                w: 4,
                h: 3,
                size: 8,
            })],
            video_sizes: None,
            dc_id: 2,
        });
        // Minimal bare TL message: flags, flags2, id, peer, date, empty text.
        let mut bytes = vec![0; 8];
        bytes.extend(8_i32.to_le_bytes());
        bytes.extend(grammers_client::tl::Serializable::to_bytes(&channel(12345)));
        bytes.extend([0; 8]);
        let mut raw = t::Message::from_bytes(&bytes).unwrap();
        for (documents, photos, main) in [
            (
                vec![animation.clone(), video],
                vec![photo.clone()],
                "document:6",
            ),
            (vec![animation], vec![photo], "photo:7"),
        ] {
            let files = documents.len() + photos.len();
            raw.rich_message = Some(e::RichMessage::Message(t::RichMessage {
                rtl: false,
                part: false,
                blocks: vec![],
                photos,
                documents,
            }));
            let chat = Chat {
                id: "-1000000012345".into(),
                kind: "channel",
                title: None,
                username: None,
                protected: false,
                forum: false,
                premium: false,
                linked_id: None,
            };
            let raw = e::Message::Message(raw.clone());
            let dto = Message::from_raw(&raw, &chat, 99, &HashMap::new())
                .unwrap()
                .unwrap();
            assert_eq!(dto.media.unwrap().id, main);
            assert_eq!((dto.more_files, dto.unsupported), (files - 1, false));
        }
    }

    #[test]
    fn utf16_ranges_do_not_split_surrogates() {
        let raw = e::MessageEntity::Bold(t::MessageEntityBold {
            offset: 2,
            length: 1,
        });
        let mut v = vec![Entity::from_tl(&raw).unwrap()];
        assert!(Entity::validate("🧭X", &v).is_ok());
        for (offset, length) in [(1, 1), (0, 1), (2, 2), (-1, 2), (2, i32::MAX), (0, 0)] {
            v[0].offset = offset;
            v[0].length = length;
            assert!(Entity::validate("🧭X", &v).is_err());
        }
    }
}
