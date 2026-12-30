//! All user-account RPCs share the verified control connection and its flood
//! gate. There is no dependency on the Python process or the wire protocol.
pub mod delivery;
mod dto;
mod history;
mod topics;
use crate::{
    Result,
    connections::FilePool,
    telegram::{complete, metadata_rpc},
};
pub(crate) use dto::attachment;
pub use dto::{Entity, Media, Message};
use grammers_client::{
    Client, InvocationError,
    message::Message as TgMessage,
    peer::{Peer, User},
    tl::{enums as e, functions as f},
};
use grammers_session::{
    Session,
    storages::MemorySession,
    types::{PeerId, PeerKind, PeerRef},
};
pub use history::{History, Page};
use serde::Serialize;
use std::{cell::RefCell, collections::HashMap, future::Future, time::Duration};
use tokio::{
    sync::Mutex,
    time::{Instant, sleep},
};
pub use topics::{Topic, TopicPage, TopicRequest};

const MAX_DIALOGS: usize = 2000;
// What upstream's dialog iterator asks for in one request.
const DIALOG_PAGE: usize = 100;
const MAX_PEERS: usize = 4096;

pub fn canonical(value: &str) -> Result<i64> {
    value
        .parse::<i64>()
        .ok()
        .filter(|x| *x != 0 && x.to_string() == value)
        .ok_or("invalid_id")
}

fn signed(id: PeerId) -> Result<i64> {
    id.bot_api_dialog_id().ok_or("invalid_peer")
}

#[derive(Clone, Debug, Serialize)]
pub struct Chat {
    pub id: String,
    pub kind: &'static str,
    pub title: Option<String>,
    pub username: Option<String>,
    pub protected: bool,
    pub forum: bool,
    pub premium: bool,
    pub linked_id: Option<String>,
}

impl Chat {
    fn from_peer(peer: &Peer) -> Result<Self> {
        let (kind, protected, forum) = match peer {
            Peer::User(u) => (if u.is_bot() { "bot" } else { "private" }, false, false),
            Peer::Group(g) => match &g.raw {
                e::Chat::Chat(c) => ("group", c.noforwards, false),
                e::Chat::Channel(c) => ("supergroup", c.noforwards, c.forum),
                _ => return Err("channel_private"),
            },
            Peer::Channel(c) => ("channel", c.raw.noforwards, c.raw.forum),
            Peer::Community(_) => return Err("unsupported_peer"),
        };
        let premium =
            matches!(peer,Peer::User(u) if matches!(&u.raw,e::User::User(u) if u.premium));
        let title = match peer {
            Peer::User(u) => Some(u.full_name()),
            _ => peer.name().map(str::to_owned),
        };
        Ok(Self {
            id: signed(peer.id())?.to_string(),
            kind,
            title,
            username: peer.username().map(str::to_owned),
            protected,
            forum,
            premium,
            linked_id: None,
        })
    }
}

#[derive(Clone)]
pub struct Dialog {
    pub chat: Chat,
    pub permissions: Permissions,
    guest_reply: Option<Permissions>,
    pub reference: PeerRef,
}

pub struct Account<'a> {
    pub client: &'a Client,
    pub pool: &'a FilePool,
    session: &'a MemorySession,
    pub me: Dialog,
    pub id: i64,
    cache: RefCell<HashMap<PeerId, (Instant, Dialog)>>,
    scan: Mutex<Option<Instant>>,
}

impl<'a> Account<'a> {
    pub async fn new(
        client: &'a Client,
        pool: &'a FilePool,
        session: &'a MemorySession,
        me: User,
    ) -> Result<Self> {
        if me.is_bot() || !me.is_self() || me.deleted() {
            return Err("identity_mismatch");
        }
        let id = signed(me.id())?;
        let me = Self::dialog(&Peer::User(me)).await?;
        Ok(Self {
            client,
            pool,
            session,
            me,
            id,
            cache: RefCell::new(HashMap::new()),
            scan: Mutex::new(None),
        })
    }

    async fn read<T, F>(&self, call: impl FnMut() -> F) -> Result<T>
    where
        F: Future<Output = std::result::Result<T, InvocationError>>,
    {
        metadata_rpc(self.pool, "query_failed", call, sleep).await
    }

    async fn by_id(&self, peer: PeerRef, ids: &[i32]) -> Result<Vec<Option<TgMessage>>> {
        let mut found = self
            .read(|| self.client.get_messages_by_id(peer, ids))
            .await?;
        for message in found.iter_mut().flatten() {
            complete(self.client, self.pool, peer, &mut message.raw).await?;
        }
        Ok(found)
    }

    async fn dialog(peer: &Peer) -> Result<Dialog> {
        let chat = Chat::from_peer(peer)?;
        let reference = peer
            .to_ref()
            .await
            .map_err(|_| "session")?
            .ok_or("peer_not_resolved")?;
        if reference.id != peer.id() {
            return Err("wrong_peer");
        }
        Ok(Dialog {
            permissions: Permissions::for_peer(peer),
            guest_reply: match peer {
                Peer::Group(g) => match &g.raw {
                    e::Chat::Channel(c) if c.left && !c.broadcast && !c.join_to_send => {
                        Some(Permissions::rights(
                            false,
                            false,
                            c.creator,
                            c.admin_rights.as_ref(),
                            c.banned_rights.as_ref(),
                            c.default_banned_rights.as_ref(),
                        ))
                    }
                    _ => None,
                },
                _ => None,
            },
            chat,
            reference,
        })
    }

    fn retain(&self, d: Dialog) -> Dialog {
        let mut cache = self.cache.borrow_mut();
        if cache.len() >= MAX_PEERS {
            cache.clear()
        }
        cache.insert(d.reference.id, (Instant::now(), d.clone()));
        d
    }

    fn cached(&self, id: PeerId) -> Option<Dialog> {
        self.cache
            .borrow()
            .get(&id)
            .filter(|(at, _)| at.elapsed() < Duration::from_secs(300))
            .map(|(_, p)| p.clone())
    }

    /// Access references for explicit selections. Storage belongs to the
    /// application, and neither raw hashes nor references cross IPC.
    pub fn reference(&self, signed: &str) -> Option<PeerRef> {
        let id = PeerId::from_bot_api_dialog_id(canonical(signed).ok()?)?;
        self.cached(id).map(|dialog| dialog.reference)
    }

    async fn remember_chats(&self, chats: &[e::Chat]) {
        for c in chats {
            if !matches!(c, e::Chat::Chat(_)) && !matches!(c,e::Chat::Channel(x) if !x.min) {
                continue;
            }
            if let Ok(d) = Self::dialog(&Peer::from_raw(self.client, c.clone())).await {
                self.retain(d);
            }
        }
    }

    async fn by_ref(&self, r: PeerRef) -> Result<Dialog> {
        if r.id == self.me.reference.id {
            return Ok(self.me.clone());
        }
        let peer = self.read(|| self.client.resolve_peer(r)).await?;
        if peer.id() != r.id {
            return Err("wrong_peer");
        }
        Ok(self.retain(Self::dialog(&peer).await?))
    }

    async fn numeric(&self, id: PeerId) -> Result<Dialog> {
        if id == self.me.reference.id {
            return Ok(self.me.clone());
        }
        if let Some(d) = self.cached(id) {
            return Ok(d);
        }
        if let Some(r) = self.session.peer_ref(id).await.map_err(|_| "session")? {
            match self.by_ref(r).await {
                // A previously valid reference may have expired. A fresh
                // dialog scan must still prove the exact same peer identity.
                Err("channel_invalid" | "peer_not_resolved" | "rpc_bad_request") => {}
                result => return result,
            }
        }
        // Ask Telegram once by number alone. Basic groups need no hash, and it
        // may know this account's other chats too.
        match self.by_ref(id.to_ambient_ref()).await {
            Err(_) if id.kind() != PeerKind::Chat => {}
            result => return result,
        }
        // Only the chat list has the hash now. Read it once under a shared
        // gate, never guess a hash.
        let mut scanned = self.scan.lock().await;
        if let Some(d) = self.cached(id) {
            return Ok(d);
        }
        if scanned.is_some_and(|at| at.elapsed() < Duration::from_secs(60)) {
            return Err("peer_not_resolved");
        }
        let mut dialogs = self.client.iter_dialogs();
        for seen in 0..MAX_DIALOGS {
            // The rest of a page is already in memory. Only a request to
            // Telegram takes a turn.
            let item = if seen.is_multiple_of(DIALOG_PAGE) {
                self.pool
                    .query_rpc(|| dialogs.next())
                    .await
                    .map_err(control_error)?
            } else {
                dialogs.next().await.map_err(crate::classify)?
            };
            let Some(item) = item else { break };
            if let Ok(d) = Self::dialog(item.peer()).await {
                let hit = d.reference.id == id;
                let d = self.retain(d);
                if hit {
                    return Ok(d);
                }
            }
        }
        *scanned = Some(Instant::now());
        Err("peer_not_resolved")
    }

    pub async fn resolve(&self, key: &str) -> Result<Dialog> {
        if key.eq_ignore_ascii_case("me") || key.eq_ignore_ascii_case("self") {
            return Ok(self.me.clone());
        }
        if key.starts_with('-') || key.bytes().all(|b| b.is_ascii_digit()) {
            let id = PeerId::from_bot_api_dialog_id(canonical(key)?).ok_or("invalid_peer")?;
            return self.numeric(id).await;
        }
        let name = key.strip_prefix('@').unwrap_or(key);
        if !(1..=32).contains(&name.len())
            || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err("invalid_username");
        }
        let peer = self
            .read(|| self.client.resolve_username(name))
            .await?
            .ok_or("peer_not_resolved")?;
        Ok(self.retain(Self::dialog(&peer).await?))
    }

    pub async fn chat(&self, key: &str, linked: bool) -> Result<Chat> {
        let mut d = self.resolve(key).await?;
        if linked && d.reference.id.kind() == PeerKind::Channel {
            let request = f::channels::GetFullChannel {
                channel: d.reference.into(),
            };
            let e::messages::ChatFull::Full(full) =
                self.read(|| self.client.invoke(&request)).await?;
            if let e::ChatFull::ChannelFull(c) = full.full_chat {
                if Some(c.id) != d.reference.id.bare_id() {
                    return Err("wrong_peer");
                }
                self.remember_chats(&full.chats).await;
                if let Some(fresh) = self.cached(d.reference.id) {
                    d.chat = fresh.chat;
                }
                d.chat.linked_id = c
                    .linked_chat_id
                    .and_then(PeerId::channel)
                    .map(signed)
                    .transpose()?
                    .map(|i| i.to_string());
            }
        }
        Ok(d.chat)
    }

    pub async fn fresh(&self, key: &str) -> Result<Dialog> {
        let old = self.resolve(key).await?;
        self.by_ref(old.reference).await
    }

    pub async fn permissions(&self, key: &str, member: &str) -> Result<Permissions> {
        if member != "me" && member != self.me.chat.id {
            return Err("invalid_participant");
        }
        Ok(self.fresh(key).await?.permissions)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Permissions {
    pub present: bool,
    pub admin: bool,
    pub creator: bool,
    pub post: bool,
    pub text: bool,
    pub media: Vec<&'static str>,
}

impl Permissions {
    fn for_peer(peer: &Peer) -> Self {
        match peer {
            Peer::User(u) => Self::rights(false, u.deleted(), false, None, None, None),
            Peer::Group(g) => match &g.raw {
                e::Chat::Chat(c) => Self::rights(
                    false,
                    c.left || c.deactivated,
                    c.creator,
                    c.admin_rights.as_ref(),
                    None,
                    c.default_banned_rights.as_ref(),
                ),
                e::Chat::Channel(c) => Self::channel(c),
                _ => Self::rights(false, true, false, None, None, None),
            },
            Peer::Channel(c) => Self::channel(&c.raw),
            Peer::Community(_) => Self::rights(false, true, false, None, None, None),
        }
    }
    fn channel(c: &grammers_client::tl::types::Channel) -> Self {
        Self::rights(
            c.broadcast,
            c.left,
            c.creator,
            c.admin_rights.as_ref(),
            c.banned_rights.as_ref(),
            c.default_banned_rights.as_ref(),
        )
    }
    fn rights(
        broadcast: bool,
        left: bool,
        creator: bool,
        rights: Option<&e::ChatAdminRights>,
        banned: Option<&e::ChatBannedRights>,
        default: Option<&e::ChatBannedRights>,
    ) -> Self {
        let admin = creator || rights.is_some();
        let post =
            creator || matches!(rights,Some(e::ChatAdminRights::Rights(r)) if r.post_messages);
        let mut p = Self {
            present: !left,
            admin,
            creator,
            post,
            text: !left && (!broadcast || post),
            media: vec!["photo", "video", "audio", "document", "voice", "video_note"],
        };
        if !p.text {
            p.media.clear()
        }
        for e::ChatBannedRights::Rights(r) in [banned, if admin { None } else { default }]
            .into_iter()
            .flatten()
        {
            p.present &= !r.view_messages;
            p.text &= p.present && !r.send_messages && !r.send_plain;
            p.media.retain(|&kind| {
                p.present
                    && !r.send_messages
                    && !r.send_media
                    && !match kind {
                        "photo" => r.send_photos,
                        "video" => r.send_videos,
                        "audio" => r.send_audios,
                        "voice" => r.send_voices,
                        "video_note" => r.send_roundvideos,
                        _ => r.send_docs,
                    }
            });
        }
        p
    }
}

fn control_error(error: crate::connections::ControlError) -> &'static str {
    use crate::connections::ControlError::*;
    match error {
        Stopped(e) => e,
        Rpc(e) => crate::classify(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn canonical_ids_keep_their_namespace() {
        for s in [
            "+7",
            "00",
            "-0",
            "0012",
            " 9",
            "",
            "1234567890123456789012345",
        ] {
            assert!(canonical(s).is_err());
        }
        for id in [18, -18, -1000000000018] {
            assert_eq!(signed(PeerId::from_bot_api_dialog_id(id).unwrap()), Ok(id));
        }
    }
}
