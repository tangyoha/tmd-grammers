//! Bind a Telegram peer and refreshable file reference to desktop-download.
mod desktop;
use crate::{
    Result, classify,
    connections::{ControlError, FilePool},
    user::attachment,
};
use grammers_client::{
    Client, InvocationError,
    media::{Downloadable, Media},
    tl,
};
use grammers_session::types::PeerRef;
use std::{future::Future, time::Duration};
use tokio::{sync::RwLock, time::sleep};

struct Reference {
    location: tl::enums::InputFileLocation,
    dc: i32,
    revision: u32,
}

impl Reference {
    fn token(&self) -> Option<&[u8]> {
        use tl::enums::InputFileLocation::*;
        match &self.location {
            InputDocumentFileLocation(doc) => Some(&doc.file_reference),
            InputPhotoFileLocation(photo) => Some(&photo.file_reference),
            _ => None,
        }
    }
}

pub struct Source<'a> {
    client: &'a Client,
    pool: &'a FilePool,
    peer: PeerRef,
    message_id: i32,
    reference: RwLock<Result<Reference>>,
    pub identity: String,
    pub size: u64,
}
// Only idempotent metadata reads use this policy. The caller's
// timeout covers the entire sequence, including both backoff intervals.
pub(crate) async fn metadata_rpc<T, F, D>(
    pool: &FilePool,
    call_failure: &'static str,
    mut call: impl FnMut() -> F,
    mut delay: impl FnMut(Duration) -> D,
) -> Result<T>
where
    F: Future<Output = std::result::Result<T, InvocationError>>,
    D: Future<Output = ()>,
{
    let mut backoff = [250, 500].into_iter();
    let mut waits = 0;
    loop {
        let error = match pool.query_rpc(&mut call).await {
            Ok(value) => return Ok(value),
            Err(ControlError::Stopped(error)) => return Err(error),
            Err(ControlError::Rpc(error)) => error,
        };
        let InvocationError::Rpc(r) = &error else {
            let category = classify(error);
            // The main connection was lost. The next call opens a new one.
            if category == "network"
                && let Some(ms) = backoff.next()
            {
                delay(Duration::from_millis(ms)).await;
                continue;
            }
            return Err(category);
        };
        // Only idempotent reads and staging a file (fixed id and part) may
        // use this policy. Never use it to publish messages or log in.
        if pool.continuous()
            && r.code == 420
            && r.value.is_some()
            && waits < 2
            && (r.is("FLOOD_WAIT") || r.is("FLOOD_PREMIUM_WAIT"))
        {
            waits += 1;
            continue;
        }
        if matches!(r.code, 401 | 403 | 420 | 429)
            || r.is("AUTH_*")
            || r.is("SESSION_*")
            || r.is("FLOOD_*")
        {
            return Err(classify(error));
        }
        let transient_server = matches!(r.code, 500 | 503);
        let category = classify(error);
        let transient = matches!(category, "rpc_call_fail" | "rpc_timeout")
            || (category == "rpc_server" && transient_server);
        if let Some(ms) = backoff.next().filter(|_| transient) {
            delay(Duration::from_millis(ms)).await;
            continue;
        }
        return Err(if category == "rpc_call_fail" {
            call_failure
        } else {
            category
        });
    }
}

/// Telegram may send only the start of a long rich message. Its file can be in
/// the missing part, so read the whole message before choosing one.
pub(crate) async fn complete(
    client: &Client,
    pool: &FilePool,
    peer: PeerRef,
    raw: &mut tl::enums::Message,
) -> Result<()> {
    use tl::enums::{Message, RichMessage};
    let id = match &*raw {
        Message::Message(m) => match &m.rich_message {
            Some(RichMessage::Message(rich)) if rich.part => m.id,
            _ => return Ok(()),
        },
        _ => return Ok(()),
    };
    let request = tl::functions::messages::GetRichMessage {
        peer: peer.into(),
        id,
    };
    let answer = metadata_rpc(pool, "query_failed", || client.invoke(&request), sleep).await;
    if let Some(whole) = whole(id, answer)? {
        *raw = whole;
    }
    Ok(())
}

/// None keeps the start of the message: one post that Telegram refuses to send
/// in full must not stop the history page it is on.
fn whole(
    id: i32,
    answer: Result<tl::enums::messages::Messages>,
) -> Result<Option<tl::enums::Message>> {
    use tl::enums::messages::Messages::*;
    let messages = match answer {
        Ok(Messages(x)) => x.messages,
        Ok(Slice(x)) => x.messages,
        Ok(ChannelMessages(x)) => x.messages,
        Ok(NotModified(_)) | Err("message_id_invalid" | "rpc_bad_request") => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok(messages
        .into_iter()
        .find(|message| matches!(message, tl::enums::Message::Message(m) if m.id == id)))
}

async fn resolve(
    client: &Client,
    pool: &FilePool,
    peer: PeerRef,
    message_id: i32,
) -> Result<(String, u64, Reference)> {
    let ids = [message_id];
    let mut message = metadata_rpc(
        pool,
        "message_rpc_call_fail",
        || client.get_messages_by_id(peer, &ids),
        sleep,
    )
    .await?
    .pop()
    .flatten()
    .ok_or("no_message")?;
    complete(client, pool, peer, &mut message.raw).await?;
    if message.id() != message_id || message.peer_id() != peer.id {
        return Err("wrong_message");
    }
    let media = attachment(&message.raw)
        .and_then(|media| Media::from_raw(media.into_owned()))
        .ok_or("no_media")?;
    let size = media.size().filter(|n| *n > 0).ok_or("unknown_size")? as u64;
    let id = match &media {
        Media::Photo(p) => format!("photo:{}", p.id()),
        Media::Document(d) => format!("document:{}", d.id()),
        Media::Sticker(s) => format!("document:{}", s.document.id()),
        _ => return Err("unsupported_media"),
    };
    Ok((
        id,
        size,
        Reference {
            location: media.to_raw_input_location().ok_or("no_location")?,
            dc: media.dc_id().ok_or("no_dc")?,
            revision: 0,
        },
    ))
}

impl<'a> Source<'a> {
    pub fn dialog_id(&self) -> Option<i64> {
        self.peer.id.bot_api_dialog_id()
    }

    pub async fn from_peer(
        client: &'a Client,
        pool: &'a FilePool,
        peer: PeerRef,
        message_id: i32,
    ) -> Result<Self> {
        let resolved = pool
            .control_timeout(
                Duration::from_secs(60),
                resolve(client, pool, peer, message_id),
            )
            .await
            .map_err(|e| e.stage("resolve_timeout"))??;
        Ok(Self::build(client, pool, peer, message_id, resolved))
    }

    fn build(
        client: &'a Client,
        pool: &'a FilePool,
        peer: PeerRef,
        message_id: i32,
        (identity, size, reference): (String, u64, Reference),
    ) -> Self {
        Self {
            client,
            pool,
            peer,
            message_id,

            identity,
            size,
            reference: RwLock::new(Ok(reference)),
        }
    }

    async fn refresh(&self, generation: u32) -> Result<()> {
        self.refresh_with(
            generation,
            resolve(self.client, self.pool, self.peer, self.message_id),
        )
        .await
    }

    async fn refresh_with(
        &self,
        generation: u32,
        lookup: impl Future<Output = Result<(String, u64, Reference)>>,
    ) -> Result<()> {
        // No file permit is held during the lookup. Block new readers from
        // sending the expired location, including on resumption after a wait.
        let mut state = self.reference.write().await;
        let current = state.as_ref().map_err(|&why| why)?;
        if current.revision != generation {
            return Ok(());
        }
        self.pool.wait_ready().await?;
        *state = self
            .pool
            .control_timeout(Duration::from_secs(60), lookup)
            .await
            .map_err(|e| e.stage("resolve_timeout"))
            .and_then(|result| result)
            .and_then(|(id, size, mut fresh)| {
                if id != self.identity || size != self.size {
                    return Err("media_changed");
                }
                if fresh.token().is_none_or(<[u8]>::is_empty) {
                    return Err("file_reference_empty");
                }
                if fresh.token() == current.token() {
                    return Err("file_reference_unchanged");
                }

                // The message may still advertise the original DC. Keep
                // the latest FILE_MIGRATE routing decision for this object.
                fresh.revision = generation.checked_add(1).ok_or("invalid_revision")?;
                Ok(fresh)
            })
            .map_err(mixed_part_error);
        state.as_ref().map(|_| ()).map_err(|&why| why)
    }
}
fn mixed_part_error(error: &'static str) -> &'static str {
    match error {
        "network" | "dc_timeout" | "resolve_timeout" | "rpc_timeout" => "part_recovery_interrupted",
        _ => error,
    }
}

#[cfg(test)]
pub(crate) fn offline_source<'a>(
    client: &'a Client,
    pool: &'a FilePool,
    dc: i32,
    size: u64,
) -> Source<'a> {
    use grammers_session::types::{PeerAuth, PeerId};
    Source {
        client,
        pool,
        peer: PeerRef {
            id: PeerId::channel(1).unwrap(),
            auth: PeerAuth::from_hash(0),
        },
        message_id: 1,
        reference: RwLock::new(Ok(Reference {
            location: tl::enums::InputFileLocation::InputTakeoutFileLocation,
            dc,
            revision: 0,
        })),
        identity: "offline".into(),
        size,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::Cell, future::ready};
    use tokio::time::Instant;

    #[test]
    fn a_long_message_that_cannot_be_read_in_full_keeps_its_start() {
        use tl::{Deserializable, Serializable};
        let message = |id: i32| {
            // Minimal bare TL message: flags, flags2, id, peer, date, empty text.
            let peer = tl::enums::Peer::User(tl::types::PeerUser { user_id: 1 });
            let bytes = [&[0; 8], &id.to_le_bytes()[..], &peer.to_bytes(), &[0; 8]].concat();
            tl::types::Message::from_bytes(&bytes).unwrap().into()
        };
        let answer = |message| {
            Ok(tl::types::messages::Messages {
                messages: vec![message],
                topics: vec![],
                chats: vec![],
                users: vec![],
            }
            .into())
        };
        let empty = tl::types::MessageEmpty {
            id: 8,
            peer_id: None,
        };
        let found = whole(8, answer(message(8))).unwrap();
        assert_eq!(found.unwrap().id(), 8);
        for refused in [
            answer(message(9)),
            answer(empty.into()),
            Err("message_id_invalid"),
            Err("rpc_bad_request"),
        ] {
            assert!(whole(8, refused).unwrap().is_none());
        }
        assert_eq!(whole(8, Err("network")).unwrap_err(), "network");
    }

    fn offline_pool() -> (Client, FilePool) {
        use grammers_session::{SessionData, storages::MemorySession};
        let session = std::sync::Arc::new(MemorySession::from(SessionData::default()));
        let sender = grammers_client::SenderPool::new(session.clone(), 1);
        let client = Client::new(sender.handle);
        let pool = FilePool::new(client.clone(), session, 1, None, 1).unwrap();
        (client, pool)
    }

    fn location(photo: bool, token: &[u8], hash: i64) -> Reference {
        let location = if photo {
            tl::types::InputPhotoFileLocation {
                id: 12,
                access_hash: hash,
                file_reference: token.to_vec(),
                thumb_size: "x".into(),
            }
            .into()
        } else {
            tl::types::InputDocumentFileLocation {
                id: 12,
                access_hash: hash,
                file_reference: token.to_vec(),
                thumb_size: String::new(),
            }
            .into()
        };
        Reference {
            location,
            dc: 2,
            revision: 0,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_expired_reference_cannot_escape_during_a_server_wait() {
        use futures_util::FutureExt;
        let (client, pool) = offline_pool();
        let source = offline_source(&client, &pool, 2, 100);
        *source.reference.write().await = Ok(location(true, b"obsolete", 42));
        pool.pause(90);
        let start = Instant::now();
        let mut refresh = Box::pin(source.refresh_with(0, async {
            assert!(start.elapsed() >= Duration::from_secs(90));
            Ok(("offline".into(), 100, location(true, b"new", 42)))
        }));
        assert!(refresh.as_mut().now_or_never().is_none());
        assert!(source.reference.try_read().is_err());
        refresh.await.unwrap();
        assert_eq!(source.description().await.unwrap().revision, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_expired_parts_share_both_refresh_success_and_failure() {
        for photo in [false, true] {
            for (token, id, size, expected) in [
                ("new", "offline", 100, Ok(())),
                ("old", "offline", 100, Err("file_reference_unchanged")),
                ("", "offline", 100, Err("file_reference_empty")),
                ("new", "other", 100, Err("media_changed")),
                ("new", "offline", 101, Err("media_changed")),
            ] {
                let (client, pool) = offline_pool();
                let source = offline_source(&client, &pool, 2, 100);
                *source.reference.write().await = Ok(location(photo, b"old", 11));
                let lookups = Cell::new(0);
                let pending = (0..16).map(|_| {
                    source.refresh_with(0, async {
                        lookups.set(lookups.get() + 1);
                        tokio::task::yield_now().await;
                        // Changing the access hash alone cannot fix a rejected token.
                        Ok((id.into(), size, location(photo, token.as_bytes(), 22)))
                    })
                });
                let results = futures_util::future::join_all(pending).await;
                assert_eq!(results, vec![expected; 16]);
                assert_eq!(lookups.get(), 1);
                if let Err(why) = expected {
                    assert!(
                        matches!(source.description().await, Err(desktop_download::Error::Host(reason)) if reason == why)
                    );
                } else {
                    let guard = source.reference.read().await;
                    let updated = guard.as_ref().unwrap();
                    assert_eq!(updated.revision, 1);
                    assert_eq!(updated.token(), Some(b"new".as_slice()));
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_the_refresh_owner_does_not_poison_later_lookups() {
        use futures_util::FutureExt;
        let (client, pool) = offline_pool();
        let source = offline_source(&client, &pool, 2, 100);
        let mut pending = Box::pin(source.refresh_with(0, std::future::pending()));
        assert!(pending.as_mut().now_or_never().is_none());
        assert!(source.reference.try_read().is_err());
        drop(pending);
        assert!(source.description().await.is_ok());
        assert_eq!(
            source.refresh_with(0, ready(Err("network"))).await,
            Err("part_recovery_interrupted")
        );
        assert_eq!(source.refresh(0).await, Err("part_recovery_interrupted"));
    }

    #[tokio::test(start_paused = true)]
    async fn reference_refresh_waits_for_flood_without_spending_the_rpc_budget() {
        let (client, pool) = offline_pool();
        let source = offline_source(&client, &pool, 2, 100);
        pool.pause(90);
        let start = tokio::time::Instant::now();
        assert_eq!(source.refresh(0).await, Err("sender_dropped"));
        assert!(start.elapsed() >= Duration::from_secs(90));
    }

    fn rpc(code: i32, name: &str) -> InvocationError {
        InvocationError::Rpc(grammers_client::sender::RpcError {
            code,
            name: name.to_owned(),
            value: None,
            caused_by: None,
        })
    }

    #[tokio::test]
    async fn metadata_retries_twice_with_backoff_and_reports_the_stage() {
        let (_, pool) = offline_pool();
        for stage in ["resolve_rpc_call_fail", "message_rpc_call_fail"] {
            let mut attempts = 0;
            let mut waits = Vec::new();
            let result = metadata_rpc(
                &pool,
                stage,
                || {
                    attempts += 1;
                    ready(Err::<(), _>(rpc(500, "RPC_CALL_FAIL")))
                },
                |d| {
                    waits.push(d.as_millis());
                    ready(())
                },
            )
            .await;
            assert_eq!(result, Err(stage));
            assert_eq!(attempts, 3);
            assert_eq!(waits, [250, 500]);
        }
    }

    #[tokio::test]
    async fn transient_metadata_errors_can_recover() {
        let (_, pool) = offline_pool();
        for error in [
            rpc(400, "TIMEOUT"),
            rpc(500, "INTERNAL"),
            rpc(503, "UNAVAILABLE"),
            InvocationError::Io(std::io::ErrorKind::TimedOut.into()),
        ] {
            let mut replies = [Err(error), Ok(19)].into_iter();
            let result = metadata_rpc(
                &pool,
                "resolve_rpc_call_fail",
                || ready(replies.next().unwrap()),
                |_| ready(()),
            )
            .await;
            assert_eq!(result, Ok(19));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn metadata_retry_observes_a_new_pause_without_replaying_the_first_call() {
        let (_, pool) = offline_pool();
        let start = tokio::time::Instant::now();
        let mut attempts = Vec::new();
        let lookup = metadata_rpc(
            &pool,
            "message_rpc_call_fail",
            || {
                attempts.push(start.elapsed().as_secs());
                ready(if attempts.len() == 1 {
                    Err(rpc(500, "INTERNAL"))
                } else {
                    Ok(42)
                })
            },
            |delay| {
                pool.pause(90);
                sleep(delay)
            },
        );
        let result = pool.control_timeout(Duration::from_secs(60), lookup).await;
        assert_eq!(result.unwrap(), Ok(42));
        assert_eq!(attempts, [0, 90]);
    }

    #[tokio::test(start_paused = true)]
    async fn continuous_metadata_waits_in_full_and_never_retries_an_undated_limit() {
        let (_, mut pool) = offline_pool();
        pool.set_continuous_rate(24).unwrap();
        let start = Instant::now();
        let mut times = vec![];
        let result = metadata_rpc(
            &pool,
            "message_rpc_call_fail",
            || {
                times.push(start.elapsed().as_secs());
                if times.len() == 3 {
                    return ready(Ok(71));
                }
                let InvocationError::Rpc(mut err) = rpc(420, "FLOOD_WAIT") else {
                    unreachable!()
                };
                err.value = Some(90);
                ready(Err(InvocationError::Rpc(err)))
            },
            |_| ready(()),
        );
        assert_eq!(
            pool.control_timeout(Duration::from_secs(10), result)
                .await
                .unwrap(),
            Ok(71)
        );
        assert_eq!(times, [0, 90, 180]);
        let mut called = 0;
        let result = metadata_rpc(
            &pool,
            "message_rpc_call_fail",
            || {
                called += 1;
                ready(Err::<(), _>(rpc(420, "FLOOD_WAIT")))
            },
            |_| ready(()),
        )
        .await;
        assert_eq!(result, Err("flood_wait"));
        assert_eq!(called, 1);
        assert_eq!(pool.check_session(), Err("flood_wait"));
    }

    #[tokio::test(start_paused = true)]
    async fn control_flood_is_fatal_and_also_pauses_later_calls() {
        let (_, pool) = offline_pool();
        let InvocationError::Rpc(mut error) = rpc(420, "FLOOD_WAIT") else {
            unreachable!()
        };
        error.value = Some(12);
        let mut once = Some(InvocationError::Rpc(error));
        let result = metadata_rpc(
            &pool,
            "message_rpc_call_fail",
            || ready(Err::<(), _>(once.take().unwrap())),
            |_| async { panic!("unexpected retry") },
        )
        .await;
        assert_eq!(result, Err("flood_wait"));
        let start = tokio::time::Instant::now();
        pool.wait_ready().await.unwrap();
        assert_eq!(start.elapsed().as_secs(), 12);
        assert_eq!(pool.report()["flood_waits"], 1);
    }

    #[tokio::test]
    async fn metadata_never_retries_auth_permissions_flood_or_transport_errors() {
        for error in [
            rpc(401, "AUTH_KEY_UNREGISTERED"),
            rpc(403, "CHANNEL_PRIVATE"),
            rpc(420, "FLOOD_WAIT"),
            rpc(429, "TIMEOUT"),
            rpc(500, "AUTH_KEY_DUPLICATED"),
            rpc(500, "SESSION_REVOKED"),
            rpc(400, "USERNAME_INVALID"),
            rpc(502, "BAD_GATEWAY"),
            InvocationError::Dropped("offline"),
        ] {
            let (_, pool) = offline_pool();
            let mut once = Some(error);
            let result = metadata_rpc(
                &pool,
                "message_rpc_call_fail",
                || ready(Err::<(), _>(once.take().unwrap())),
                |_| async { panic!("unexpected retry") },
            )
            .await;
            assert!(result.is_err());
            assert!(once.is_none());
        }
    }
}
