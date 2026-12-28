//! A delivery is a single, explicitly addressed Telegram operation. Only reads
//! may be retried. All input media is rebuilt from the verified user's source.
mod entities;
mod rpc;
mod upload;
use super::dto::source_digest;
use super::{Account, Dialog, Entity, Media, canonical};
use crate::Result;
use grammers_client::{
    media::Media as TgMedia,
    tl::{enums as e, types as t},
};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, fs::File};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

#[derive(Deserialize, PartialEq, Eq, Debug, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Copy,
    Forward,
    Upload,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalFile {
    pub path: String,
    pub sha256: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub message_id: i32,
    pub random_id: String,
    pub media_id: Option<String>,
    pub size: Option<u64>,
    pub group_id: Option<String>,
    pub edit_date: Option<i32>,
    pub source_digest: Option<String>,
    pub text: String,
    pub entities: Vec<Entity>,
    pub file: Option<LocalFile>,
}

/// A guard on a re-read source. Does not select the destination or a send key.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceScope {
    id: i32,
    forum: bool,
}

impl SourceScope {
    fn check_forum(&self, forum: bool) -> Result<()> {
        if !self.forum || !forum || self.id <= 0 {
            return Err("send_not_sent");
        }
        Ok(())
    }

    fn check(
        &self,
        forum: bool,
        peer: &e::Peer,
        header: Option<&e::MessageReplyHeader>,
    ) -> Result<()> {
        self.check_forum(forum)?;
        if !matches!(super::dto::reply(forum, peer, header), Ok((_, Some(topic))) if topic == self.id)
        {
            return Err("send_not_sent");
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Send {
    pub operation_id: String,
    pub source: String,
    pub source_scope: Option<SourceScope>,
    pub target: String,
    pub mode: Mode,
    pub topic: Option<i32>,
    pub reply: Option<i32>,
    pub members: Vec<Member>,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct Sent {
    pub ids: Vec<Option<i32>>,
}

/// The host must durably authorize the final, non-idempotent RPC. All reads,
/// cooldowns and staging uploads run before this one-shot boundary.
pub struct Publication<'a> {
    persist: &'a dyn Fn() -> Result<()>,
    started: std::cell::Cell<bool>,
}

impl<'a> Publication<'a> {
    pub fn new(persist: &'a dyn Fn() -> Result<()>) -> Self {
        Self {
            persist,
            started: false.into(),
        }
    }

    pub fn started(&self) -> bool {
        self.started.get()
    }

    /// Called only inside the control gate immediately before invocation.
    pub fn arm(&self) -> Result<()> {
        if self.started() {
            return Err("invalid_publish_ticket");
        }
        (self.persist)()?;
        self.started.set(true);
        Ok(())
    }
}

/// Preflight policy for the signed-in sender. Telegram can still reject a
/// particular write. Message lengths count characters, entity ranges use UTF-16.
#[derive(Clone, Copy, Serialize)]
pub struct DeliveryLimits {
    caption: usize,
    text: usize,
}

impl DeliveryLimits {
    pub fn for_account(premium: bool) -> Self {
        if premium {
            Self {
                caption: 4096,
                text: 8192,
            }
        } else {
            Self {
                caption: 1024,
                text: 4096,
            }
        }
    }
}

struct Item {
    media: Option<e::InputMedia>,
    text: String,
    entities: Option<Vec<e::MessageEntity>>,
    random_id: i64,
}

impl Send {
    pub fn validate(&self, limits: DeliveryLimits) -> Result<Vec<i64>> {
        if canonical(&self.source)? == 777000 || canonical(&self.target)? == 777000 {
            return Err("write_forbidden");
        }
        if self.operation_id.len() != 64
            || !self.operation_id.bytes().all(|b| b.is_ascii_hexdigit())
            || self.topic.is_some_and(|i| i <= 1)
            || self.reply.is_some_and(|i| i <= 0)
            || !(1..=10).contains(&self.members.len())
        {
            return Err("invalid_delivery");
        }
        let mut ids = HashSet::new();
        let mut last = 0;
        let mut result = vec![];
        for m in &self.members {
            let random = canonical(&m.random_id)?;
            if !ids.insert(random)
                || m.message_id <= last
                || m.media_id.is_some() != m.size.is_some()
                || (m.file.is_some() != (self.mode == Mode::Upload))
                || (m.file.is_some() && m.media_id.is_none())
                || (self.mode == Mode::Forward && (!m.text.is_empty() || !m.entities.is_empty()))
                || m.source_digest.as_ref().is_some_and(|digest| {
                    self.mode != Mode::Forward
                        || digest.len() != 64
                        || !digest
                            .bytes()
                            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                })
                || (self.members.len() > 1
                    && (m.media_id.is_none()
                        || m.group_id.is_none()
                        || m.group_id != self.members[0].group_id))
            {
                return Err("invalid_delivery");
            }
            let (maximum, error) = if m.media_id.is_some() {
                (limits.caption, "caption_too_long")
            } else {
                (limits.text, "text_too_long")
            };
            if m.text.chars().count() > maximum {
                return Err(error);
            }
            Entity::validate(&m.text, &m.entities)?;
            last = m.message_id;
            result.push(random);
        }
        Ok(result)
    }

    fn reply_to(&self) -> Option<e::InputReplyTo> {
        Some(
            t::InputReplyToMessage {
                reply_to_msg_id: self.reply.or(self.topic)?,
                top_msg_id: self.topic.filter(|_| self.reply.is_some()),
                reply_to_peer_id: None,
                quote_text: None,
                quote_entities: None,
                quote_offset: None,
                monoforum_peer_id: None,
                todo_item_id: None,
                poll_option: None,
                quote_rich: None,
            }
            .into(),
        )
    }
}

fn album_kind(kind: &str) -> Result<&'static str> {
    match kind {
        "video" | "photo" => Ok("visual"),
        "document" => Ok("document"),
        "audio" => Ok("audio"),
        _ => Err("invalid_album"),
    }
}

fn check_source(
    d: &Dialog,
    dest: &Dialog,
    member: &Member,
    raw: &e::Message,
    job: &Send,
) -> Result<Option<Media>> {
    let e::Message::Message(m) = raw else {
        return Err("unsupported_message");
    };
    if d.reference.id != grammers_session::types::PeerId::from(m.peer_id.clone())
        || m.id != member.message_id
    {
        return Err("source_changed");
    }
    if let Some(scope) = &job.source_scope {
        scope.check(d.chat.forum, &m.peer_id, m.reply_to.as_ref())?;
    }
    if d.chat.protected || m.noforwards || m.ttl_period.is_some() {
        return Err("content_protected");
    }
    if m.grouped_id.map(|i| i.to_string()) != member.group_id || m.edit_date != member.edit_date {
        return Err("source_changed");
    }
    if let Some(expected) = &member.source_digest
        && &source_digest(&m.message, m.entities.as_deref().unwrap_or_default()) != expected
    {
        return Err("source_changed");
    }
    let media = m.media.as_ref().and_then(Media::from_tl);
    if media.as_ref().map(|m| &m.id) != member.media_id.as_ref()
        || media.as_ref().map(|m| m.size) != member.size
    {
        return Err("media_changed");
    }
    if let Some(meta) = &media {
        if !dest.permissions.media.contains(&meta.kind) {
            return Err("media_forbidden");
        }
        let ephemeral = match m.media.as_ref() {
            Some(e::MessageMedia::Photo(x)) => x.ttl_seconds.is_some(),
            Some(e::MessageMedia::Document(x)) => x.ttl_seconds.is_some(),
            _ => true,
        };
        if ephemeral {
            return Err("content_protected");
        }
    } else {
        if !matches!(
            m.media,
            None | Some(e::MessageMedia::Empty | e::MessageMedia::WebPage(_))
        ) {
            return Err("unsupported_media");
        }
        if !dest.permissions.text {
            return Err("text_forbidden");
        }
        if job.mode != Mode::Forward && member.text.trim().is_empty() {
            return Err("empty_text");
        }
    }
    Ok(media)
}

async fn verify_file(file: File, size: u64, receipt: &str) -> Result<tokio::fs::File> {
    use sha2::{Digest, Sha256};
    let mut input = tokio::fs::File::from_std(file);
    if input.metadata().await.map_err(|_| "read_upload")?.len() != size {
        return Err("size_mismatch");
    }
    let mut buf = vec![0u8; 256 * 1024];
    let mut hash = Sha256::new();
    loop {
        let n = input.read(&mut buf).await.map_err(|_| "read_upload")?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
    }
    if format!("{:x}", hash.finalize()) != receipt {
        return Err("sha256_mismatch");
    }
    input.rewind().await.map_err(|_| "read_upload")?;
    Ok(input)
}

async fn run_until_receipt<T>(
    started: &std::cell::Cell<bool>,
    cancel: tokio::sync::oneshot::Receiver<()>,
    operation: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::pin!(operation);
    tokio::select! {
        biased;
        _=cancel=>{
            if !started.get(){return Err("send_cancelled")}
            tokio::time::timeout(std::time::Duration::from_secs(20),operation)
                .await.map_err(|_|"send_unknown")?
        }
        res=&mut operation=>res,
    }
}

impl Account<'_> {
    pub async fn send(
        &self,
        job: &Send,
        publication: &Publication<'_>,
        cancel: tokio::sync::oneshot::Receiver<()>,
        open: impl FnMut(&Member, &LocalFile) -> Result<File>,
        progress: impl FnMut(i32, u64, u64),
    ) -> Result<Sent> {
        run_until_receipt(
            &publication.started,
            cancel,
            self.send_inner(job, publication, open, progress),
        )
        .await
        .map_err(|code| {
            // Only label a transient failure retryable while the final
            // messages.send/forward RPC was provably never invoked.
            if !publication.started()
                && matches!(
                    code,
                    "network"
                        | "rpc_timeout"
                        | "rpc_call_fail"
                        | "rpc_server"
                        | "query_failed"
                        | "transport"
                        | "sender_dropped"
                        | "dc_timeout"
                        | "resolve_timeout"
                        | "peer_not_resolved"
                )
            {
                "send_not_sent"
            } else {
                code
            }
        })
    }

    async fn send_inner(
        &self,
        job: &Send,
        publication: &Publication<'_>,
        mut open: impl FnMut(&Member, &LocalFile) -> Result<File>,
        mut progress: impl FnMut(i32, u64, u64),
    ) -> Result<Sent> {
        let randoms = job.validate(DeliveryLimits::for_account(self.me.chat.premium))?;
        let source = self.fresh(&job.source).await?;
        let mut dest = self.fresh(&job.target).await?;
        if job.reply.is_some()
            && let Some(permissions) = dest.guest_reply.as_ref()
        {
            dest.permissions = permissions.clone();
        }
        if source.chat.id != job.source || dest.chat.id != job.target {
            return Err("wrong_peer");
        }
        if let Some(scope) = &job.source_scope {
            scope.check_forum(source.chat.forum)?;
        }
        if source.chat.protected {
            return Err("content_protected");
        }
        if job.topic.is_some() && !dest.chat.forum {
            return Err("invalid_topic");
        }
        if dest.chat.kind == "bot" || !dest.permissions.present {
            return Err("write_forbidden");
        }
        let ids = job.members.iter().map(|m| m.message_id).collect::<Vec<_>>();
        let originals = self
            .read(|| self.client.get_messages_by_id(source.reference, &ids))
            .await?;
        if originals.len() != ids.len() {
            return Err("wrong_message");
        }
        let mut items = Vec::new();
        let mut group = None;
        // Validate every member before uploading the first byte.
        for (index, (member, original)) in job.members.iter().zip(&originals).enumerate() {
            let original = original.as_ref().ok_or("no_message")?;
            let info = check_source(&source, &dest, member, &original.raw, job)?;
            if job.members.len() > 1 {
                let kind = album_kind(info.as_ref().ok_or("invalid_album")?.kind)?;
                if group.replace(kind).is_some_and(|old| old != kind) {
                    return Err("invalid_album");
                }
            }
            let entities = self.entities(&member.entities).await?;
            let media = if job.mode == Mode::Copy && info.is_some() {
                Some(
                    original
                        .media()
                        .and_then(|m| m.to_raw_input_media())
                        .ok_or("unsupported_media")?,
                )
            } else {
                None
            };
            items.push(Item {
                media,
                text: member.text.clone(),
                entities,
                random_id: randoms[index],
            });
        }
        if job.mode == Mode::Forward {
            return self
                .forward(job, &source, &dest, ids, randoms, publication)
                .await;
        }
        if job.mode == Mode::Upload {
            let mut verified = Vec::with_capacity(job.members.len());
            for (member, original) in job.members.iter().zip(&originals) {
                let original = original.as_ref().ok_or("no_message")?;
                let local = member.file.as_ref().ok_or("missing_file")?;
                let file = open(member, local)?;
                let raw = original.media().ok_or("no_media")?;
                let meta = match &original.raw {
                    e::Message::Message(m) => m.media.as_ref().and_then(Media::from_tl),
                    _ => None,
                }
                .ok_or("no_media")?;
                upload::validate_size(meta.size, self.me.chat.premium)?;
                let reader = verify_file(file, meta.size, &local.sha256).await?;
                verified.push((reader, meta, raw, &local.sha256));
            }
            for ((member, (mut reader, meta, raw, receipt)), item) in
                job.members.iter().zip(verified).zip(&mut items)
            {
                let uploaded = self
                    .upload(&mut reader, &meta, raw, receipt, |done| {
                        progress(member.message_id, done, meta.size)
                    })
                    .await?;
                item.media = Some(if job.members.len() > 1 {
                    let req = grammers_client::tl::functions::messages::UploadMedia {
                        peer: dest.reference.into(),
                        business_connection_id: None,
                        media: uploaded,
                    };
                    let remote = self.read(|| self.client.invoke(&req)).await?;
                    TgMedia::from_raw(remote)
                        .and_then(|m| m.to_raw_input_media())
                        .ok_or("upload_unconfirmed")?
                } else {
                    uploaded
                });
            }
            // File upload may take minutes. Revalidate the Telegram source
            // and content-protection flags immediately before publication.
            let fresh = self.fresh(&job.source).await?;
            if let Some(scope) = &job.source_scope {
                scope.check_forum(fresh.chat.forum)?;
            }
            let current = self
                .read(|| self.client.get_messages_by_id(fresh.reference, &ids))
                .await?;
            if current.len() != ids.len() {
                return Err("wrong_message");
            }
            for (m, original) in job.members.iter().zip(current) {
                check_source(&fresh, &dest, m, &original.ok_or("no_message")?.raw, job)?;
            }
        }
        self.publish(job, &dest, items, randoms, publication).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_a_successful_persistence_barrier_arms_the_publication_once() {
        let broken = Publication::new(&|| Err("publish_storage"));
        assert_eq!(broken.arm(), Err("publish_storage"));
        assert!(!broken.started());
        let calls = std::cell::Cell::new(0);
        let persist = || {
            calls.set(calls.get() + 1);
            Ok(())
        };
        let gate = Publication::new(&persist);
        assert!(!gate.started());
        gate.arm().unwrap();
        assert!(gate.started());
        assert_eq!(gate.arm(), Err("invalid_publish_ticket"));
        assert_eq!(calls.get(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_stops_preflight_but_drains_an_inflight_send() {
        for (started, seconds, expected) in [
            (false, 1, Err("send_cancelled")),
            (true, 1, Ok(4)),
            (true, 30, Err("send_unknown")),
        ] {
            let (tx, rx) = tokio::sync::oneshot::channel();
            tx.send(()).unwrap();
            let result = run_until_receipt(&std::cell::Cell::new(started), rx, async {
                tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
                Ok(4)
            })
            .await;
            assert_eq!(result, expected);
        }
    }

    fn member(i: i32) -> Member {
        Member {
            message_id: i,
            random_id: i.to_string(),
            media_id: Some(format!("document:{i}")),
            size: Some(7),
            group_id: Some("55".into()),
            edit_date: None,
            source_digest: None,
            text: String::new(),
            entities: vec![],
            file: None,
        }
    }
    #[test]
    fn forward_source_digest_preserves_link_targets_and_utf8() {
        let link = |url: &str| {
            e::MessageEntity::TextUrl(t::MessageEntityTextUrl {
                offset: 0,
                length: 2,
                url: url.into(),
            })
        };
        let original = source_digest("图文🚀", &[link("https://example.org/a")]);
        assert_eq!(
            original,
            "6c3b3205b2d082c92707d1248986abafd12753f5df94716173d8bdedae61204b"
        );
        assert_ne!(
            source_digest("图文🚀", &[link("https://example.org/b")]),
            original
        );
        assert_ne!(source_digest("图文🚀", &[]), original);
    }

    #[test]
    fn unchanged_formatted_date_can_be_forwarded_and_its_value_is_part_of_the_proof() {
        let date = |date| {
            e::MessageEntity::FormattedDate(t::MessageEntityFormattedDate {
                offset: 0,
                length: 5,
                date,
                relative: true,
                short_time: false,
                long_time: false,
                short_date: false,
                long_date: false,
                day_of_week: false,
            })
        };
        assert!(Entity::from_tl(&date(42)).is_none());
        let first = source_digest("today", &[date(42)]);
        assert_eq!(source_digest("today", &[date(42)]), first);
        assert_ne!(source_digest("today", &[date(43)]), first);
        assert_ne!(source_digest("other", &[date(42)]), first);
        assert_ne!(source_digest("today", &[]), first);
    }

    #[test]
    fn sender_limits_count_characters_and_preserve_utf16_entity_ranges() {
        for (premium, caption, body) in [(false, 1024, 4096), (true, 4096, 8192)] {
            let limits = DeliveryLimits::for_account(premium);
            for (mode, media, maximum, error) in [
                (Mode::Copy, false, body, "text_too_long"),
                (Mode::Copy, true, caption, "caption_too_long"),
                (Mode::Upload, true, caption, "caption_too_long"),
            ] {
                let mut job = Send {
                    operation_id: "f".repeat(64),
                    source: "-99".into(),
                    source_scope: None,
                    target: "44".into(),
                    mode,
                    topic: None,
                    reply: None,
                    members: vec![Member {
                        media_id: media.then(|| "photo:1".to_owned()),
                        size: media.then_some(7),
                        group_id: None,
                        file: (mode == Mode::Upload).then(|| LocalFile {
                            path: "photo.jpg".to_owned(),
                            sha256: "a".repeat(64),
                        }),
                        text: "a".repeat(maximum),
                        ..member(1)
                    }],
                };
                assert_eq!(job.validate(limits), Ok(vec![1]));
                job.members[0].text.push('b');
                assert_eq!(job.validate(limits), Err(error));
                let m = &mut job.members[0];
                m.text = "a".repeat(maximum - 1) + "🧭";
                m.entities = vec![
                    Entity {
                        kind: "bold".into(),
                        offset: 0,
                        length: maximum as i32 + 1,
                        value: None,
                    },
                    Entity {
                        kind: "italic".into(),
                        offset: maximum as i32 - 1,
                        length: 2,
                        value: None,
                    },
                ];
                assert_eq!(job.validate(limits), Ok(vec![1]));
                job.members[0].entities[1].length = 1;
                assert_eq!(job.validate(limits), Err("invalid_entity"));
            }
        }
    }

    #[test]
    fn source_scope_checks_the_current_forum_before_publication() {
        let peer = e::Peer::Channel(t::PeerChannel { channel_id: 12345 });
        let general = SourceScope { id: 1, forum: true };
        assert_eq!(general.check(true, &peer, None), Ok(()));
        assert_eq!(general.check(false, &peer, None), Err("send_not_sent"));
        for bad in [
            SourceScope {
                id: 41,
                forum: true,
            },
            SourceScope {
                id: 1,
                forum: false,
            },
            SourceScope { id: 0, forum: true },
        ] {
            assert_eq!(bad.check(true, &peer, None), Err("send_not_sent"));
        }
    }
    #[test]
    fn source_identity_precedes_scope_and_moved_members_cannot_be_sent() {
        use crate::user::{Chat, Permissions};
        use grammers_client::tl::{Deserializable, Serializable};
        use grammers_session::types::{PeerAuth, PeerId, PeerRef};
        let d = Dialog {
            chat: Chat {
                id: "-1000000012345".into(),
                kind: "supergroup",
                title: None,
                username: None,
                protected: false,
                forum: true,
                premium: false,
                linked_id: None,
            },
            reference: PeerRef {
                id: PeerId::channel(12345).unwrap(),
                auth: PeerAuth::from_hash(12),
            },
            guest_reply: None,
            permissions: Permissions {
                present: true,
                admin: false,
                creator: false,
                post: false,
                text: true,
                media: vec![],
            },
        };
        let job = Send {
            operation_id: "a".repeat(64),
            source: d.chat.id.clone(),
            source_scope: Some(SourceScope {
                id: 41,
                forum: true,
            }),
            target: "123".into(),
            mode: Mode::Forward,
            topic: None,
            reply: None,
            members: vec![Member {
                media_id: None,
                size: None,
                group_id: None,
                source_digest: Some(source_digest("", &[])),
                ..member(8)
            }],
        };
        let peer = e::Peer::Channel(t::PeerChannel { channel_id: 12345 });
        // Minimal bare TL message: flags, flags2, id, peer, date, empty text.
        let mut bytes = vec![0; 8];
        bytes.extend(8_i32.to_le_bytes());
        bytes.extend(peer.to_bytes());
        bytes.extend([0; 8]);
        let mut msg = t::Message::from_bytes(&bytes).unwrap();
        let check = |m: &t::Message| {
            check_source(
                &d,
                &d,
                &job.members[0],
                &e::Message::Message(m.clone()),
                &job,
            )
            .map(|_| ())
        };
        assert_eq!(check(&msg), Err("send_not_sent"));
        msg.peer_id = e::Peer::Channel(t::PeerChannel { channel_id: 12346 });
        assert_eq!(check(&msg), Err("source_changed"));
        msg.peer_id = peer;
        let mut header = t::MessageReplyHeader::from_bytes(&[0; 4]).unwrap();
        header.forum_topic = true;
        header.reply_to_msg_id = Some(41);
        msg.reply_to = Some(header.clone().into());
        assert_eq!(check(&msg), Ok(()));
        msg.message = "edited within the same second".into();
        assert_eq!(check(&msg), Err("source_changed"));
        msg.message.clear();
        msg.entities = Some(vec![]);
        assert_eq!(check(&msg), Ok(()));
        // An unrendered edit must still change the proof on the same source ID.
        let diff = |old: &str| {
            e::MessageEntity::DiffReplace(t::MessageEntityDiffReplace {
                offset: 0,
                length: 4,
                old_text: old.to_owned(),
            })
        };
        msg.message = "text".into();
        msg.entities = Some(vec![diff("private former text")]);
        let raw = e::Message::Message(msg.clone());
        let dto = crate::user::Message::from_raw(&raw, &d.chat, 41, &Default::default())
            .unwrap()
            .unwrap();
        assert!(dto.entities.is_empty());
        assert!(
            !serde_json::to_string(&dto)
                .unwrap()
                .contains("private former text")
        );
        let original = Member {
            source_digest: dto.forward_digest,
            media_id: None,
            size: None,
            group_id: None,
            ..member(8)
        };
        assert!(original.source_digest.is_some());
        assert!(check_source(&d, &d, &original, &raw, &job).is_ok());
        msg.entities = Some(vec![diff("changed")]);
        assert_eq!(
            check_source(&d, &d, &original, &e::Message::Message(msg.clone()), &job).map(|_| ()),
            Err("source_changed")
        );
        msg.message.clear();
        msg.entities = None;
        header.reply_to_top_id = Some(42);
        msg.reply_to = Some(header.into());
        assert_eq!(check(&msg), Err("send_not_sent"));
    }

    #[test]
    fn member_list_and_target_are_bound_before_any_network_call() {
        let limits = DeliveryLimits::for_account(false);
        let mut job = Send {
            operation_id: "f".repeat(64),
            source: "-99".into(),
            source_scope: None,
            target: "44".into(),
            mode: Mode::Copy,
            topic: Some(9),
            reply: Some(13),
            members: vec![member(1), member(2)],
        };
        assert_eq!(job.validate(limits).unwrap(), vec![1, 2]);
        job.topic = Some(1);
        assert_eq!(job.validate(limits), Err("invalid_delivery"));
        job.topic = Some(9);
        job.target = "777000".into();
        assert_eq!(job.validate(limits), Err("write_forbidden"));
        job.target = "44".into();
        job.source = "777000".into();
        assert_eq!(job.validate(limits), Err("write_forbidden"));
        job.source = "-99".into();
        let Some(e::InputReplyTo::Message(reply)) = job.reply_to() else {
            panic!()
        };
        assert_eq!((reply.reply_to_msg_id, reply.top_msg_id), (13, Some(9)));
        job.topic = None;
        let Some(e::InputReplyTo::Message(comment)) = job.reply_to() else {
            panic!()
        };
        assert_eq!((comment.reply_to_msg_id, comment.top_msg_id), (13, None));
        job.reply = None;
        assert!(job.reply_to().is_none());
        job.topic = Some(9);
        let Some(e::InputReplyTo::Message(root)) = job.reply_to() else {
            panic!()
        };
        assert_eq!((root.reply_to_msg_id, root.top_msg_id), (9, None));
        job.members[1].random_id = "1".into();
        assert!(job.validate(limits).is_err());
        job.members.reverse();
        assert!(job.validate(limits).is_err());
        job.members = (1..12).map(member).collect();
        assert!(job.validate(limits).is_err());
        job.members = vec![member(1)];
        job.mode = Mode::Upload;
        assert!(job.validate(limits).is_err());
    }
}
