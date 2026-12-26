//! One temporary key per account, DC and purpose. Only the winning creator
//! publishes a key. Its connection and session may be reused by the caller.
use crate::{
    Error, Result,
    packet::{self, Event},
    policy::Net,
    timing::Retry,
    tl,
    wire::{Route, Wire, Zone},
};
use grammers_crypto::{AuthKey, rsa};
use grammers_mtproto::{
    authentication as auth, binding,
    envelope::{Session, seconds},
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{
            AtomicBool,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
    time::Duration,
};
use tl::Serializable;
use tokio::{
    sync::Mutex as AsyncMutex,
    time::{Instant, sleep, timeout},
};

const LIFE: i32 = 86_400;
pub(crate) type PublicKeys = Vec<(i64, rsa::Key)>;
#[derive(Clone)]
pub(crate) enum Trust {
    Account {
        permanent: Arc<AuthKey>,
        dc: i32,
        version: u64,
    },
    Cdn(Arc<PublicKeys>),
}
#[derive(Clone)]
pub(crate) struct Plan {
    pub route: Route,
    pub trust: Trust,
}
// A successful re-import can use the same permanent key. Neither a prepared
// socket nor its temporary key is transferable across that boundary.
#[derive(Clone, Copy, Default, PartialEq, Eq, Hash)]
pub(crate) struct Tag {
    key: [u8; 8],
    version: u64,
}
impl Plan {
    pub fn tag(&self) -> Tag {
        match &self.trust {
            Trust::Account {
                permanent, version, ..
            } => Tag {
                key: permanent.key_id(),
                version: *version,
            },
            Trust::Cdn(_) => Tag::default(),
        }
    }
}

pub(crate) struct Temp {
    pub key: AuthKey,
    pub first_salt: i64,
    pub offset: i32,
    tag: Tag,
    deadline: Instant,
    valid: AtomicBool,
}
impl Temp {
    pub fn live(&self) -> bool {
        self.valid.load(Acquire) && Instant::now() < self.deadline
    }
    pub fn revoke(&self) {
        self.valid.store(false, Release);
    }
    #[cfg(test)]
    pub fn testing(key: AuthKey) -> Self {
        Self {
            key,
            first_salt: 17,
            offset: 0,
            tag: Tag::default(),
            deadline: Instant::now() + Duration::from_secs(86_000),
            valid: AtomicBool::new(true),
        }
    }
}
pub(crate) struct Start {
    pub wire: Wire,
    pub session: Session,
    pub acks: Vec<i64>,
}
pub(crate) struct Authorized {
    pub temp: Arc<Temp>,
    pub start: Option<Start>,
}
type Cell = Arc<AsyncMutex<Option<Arc<Temp>>>>;
#[derive(Default)]
pub(crate) struct Keyring(Mutex<HashMap<Zone, Cell>>);

impl Keyring {
    #[cfg(test)]
    pub fn seed_local(&self, zone: Zone, tag: Tag) {
        let mut temp = Temp::testing(AuthKey::from_bytes([7; 256]));
        temp.tag = tag;
        self.0
            .lock()
            .unwrap()
            .insert(zone, Arc::new(AsyncMutex::new(Some(Arc::new(temp)))));
    }
    pub async fn acquire(&self, plan: &Plan, net: &Net) -> Result<Authorized> {
        match (&plan.trust, plan.route.zone) {
            // Both purposes bind directly to the permanent key of this DC.
            // Only a regular fallback needs a regular temporary key.
            (Trust::Account { dc, .. }, Zone::Media(n) | Zone::Regular(n)) if *dc == n => {}
            (Trust::Cdn(keys), Zone::Cdn(_)) if !keys.is_empty() => (),
            _ => return Err(Error::Route),
        }
        let cell = self
            .0
            .lock()
            .unwrap()
            .entry(plan.route.zone)
            .or_default()
            .clone();
        let mut current = cell.lock().await;
        if let Some(t) = &*current {
            let tag = plan.tag();
            if tag.version < t.tag.version {
                return Err(Error::Unregistered);
            }
            if t.live() && t.tag == tag {
                return Ok(Authorized {
                    temp: t.clone(),
                    start: None,
                });
            }
            t.revoke();
        }
        *current = None;
        let mut dial = Retry::default();
        let mut failures = 0;
        loop {
            let result = create(plan, net, &mut dial).await;
            match result {
                Err(Error::Paused) => continue,
                Ok(authorized) => {
                    *current = Some(authorized.temp.clone());
                    return Ok(authorized);
                }
                Err(
                    e @ (Error::ConnectTimeout
                    | Error::ReceiveTimeout
                    | Error::Eof
                    | Error::Io
                    | Error::KeyExpired),
                ) if failures < 4 => {
                    failures += 1;
                    if e == Error::ConnectTimeout {
                        dial.connect_timed_out();
                        net.stats.connect_timeouts.fetch_add(1, Relaxed);
                    }
                    if matches!(e, Error::Eof | Error::Io) {
                        sleep(dial.after_loss()).await;
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }
    pub fn expire(&self) {
        self.0.lock().unwrap().retain(|_, cell| {
            Arc::strong_count(cell) > 1
                || cell
                    .try_lock()
                    .map_or(true, |g| g.as_ref().is_some_and(|t| t.live()))
        });
    }
}

async fn exchange(w: &mut Wire, plan: &Plan, net: &Net) -> Result<auth::Finished> {
    let (a, pq) = w.opening.take().ok_or(Error::Auth)?;
    let dc = i32::from(plan.route.zone.signed());
    let keys = match &plan.trust {
        Trust::Cdn(keys) => Some(keys.clone()),
        _ => None,
    };
    // Big integer operations cannot block an unrelated active session.
    let (q, b) = tokio::task::spawn_blocking(move || {
        auth::step2_temporary(a, pq, dc, LIFE, keys.as_deref().map(|k| k.as_slice()))
    })
    .await
    .map_err(|_| Error::Auth)?
    .map_err(|_| Error::Auth)?;
    let answer = w.plain(&q, net).await?;
    let mut retry = None;
    for _ in 0..5 {
        let stage = b.clone();
        let dh = answer.clone();
        let again = retry.take();
        let (q, c) = tokio::task::spawn_blocking(move || match again {
            Some((previous, response)) => auth::retry_step3(stage, dh, previous, response),
            None => auth::step3(stage, dh),
        })
        .await
        .map_err(|_| Error::Auth)?
        .map_err(|_| Error::Auth)?;
        let result = w.plain(&q, net).await?;
        if matches!(result, tl::enums::SetClientDhParamsAnswer::DhGenRetry(_)) {
            retry = Some((c, result));
            continue;
        }
        return auth::create_key(c, result).map_err(|_| Error::Auth);
    }
    Err(Error::Auth)
}

async fn create(plan: &Plan, net: &Net, dial: &mut Retry) -> Result<Authorized> {
    net.wait().await?;
    let budget = dial.connect_timeout(net.dial_hint(plan.route.zone.id()));
    let mut w = plan.route.connect_for_key(net, budget).await?;
    dial.connected();
    let when = Instant::now();
    let done = timeout(Duration::from_secs(12), exchange(&mut w, plan, net))
        .await
        .map_err(|_| Error::ReceiveTimeout)??;
    let mut session = Session::new(done.first_salt, done.time_offset).map_err(|_| Error::Auth)?;
    let key = AuthKey::from_bytes(done.auth_key);
    let mut acks = Vec::new();
    if let Trust::Account { permanent, .. } = &plan.trust {
        let expires = i32::try_from(seconds() + i64::from(done.time_offset) + i64::from(LIFE) + 30)
            .map_err(|_| Error::Auth)?;
        (w, acks) =
            bind_until_ready(w, &mut session, &key, permanent, expires, &plan.route, net).await?;
        net.first(&net.stats.first_bind_ms);
        if matches!(plan.route.zone, Zone::Media(_)) {
            net.stats.media_keys_bound.fetch_add(1, Relaxed);
        }
    }
    let temp = Arc::new(Temp {
        key,
        tag: plan.tag(),
        offset: session.offset(),
        first_salt: session.salt,
        deadline: when + Duration::from_secs((LIFE - 90) as u64),
        valid: AtomicBool::new(true),
    });
    Ok(Authorized {
        temp,
        start: Some(Start {
            wire: w,
            session,
            acks,
        }),
    })
}

async fn bind_until_ready(
    mut w: Wire,
    session: &mut Session,
    key: &AuthKey,
    permanent: &AuthKey,
    expires: i32,
    route: &Route,
    net: &Net,
) -> Result<(Wire, Vec<i64>)> {
    for attempt in 0..=3 {
        net.wait().await?;
        match bind(&mut w, session, key, permanent, expires, net).await {
            Ok(acks) => return Ok((w, acks)),
            // bind() already charged the shared gate. Discard the unpublished
            // key and let Keyring::acquire re-enter create() through net.wait().
            // A terminal limit is never converted to a retryable pause.
            Err(Error::Wait(_)) => return Err(Error::Paused),
            Err(Error::Eof | Error::Io | Error::ReceiveTimeout | Error::Rebind) if attempt < 3 => {
                // Before publication no file RPCs are in flight. Discard this
                // unbound sequence when delivery of a bind cannot be established.
                drop(w);
                session.reset().map_err(|_| Error::Auth)?;
                net.wait().await?;
                net.stats.socket_reconnects.fetch_add(1, Relaxed);
                let budget = Duration::from_secs(1 << attempt);
                w = route
                    .connect(net, budget.max(net.dial_hint(route.zone.id())))
                    .await?;
            }
            Err(e) => return Err(e),
        }
    }
    Err(Error::Rebind)
}

async fn bind(
    w: &mut Wire,
    session: &mut Session,
    key: &AuthKey,
    permanent: &AuthKey,
    expires: i32,
    net: &Net,
) -> Result<Vec<i64>> {
    let stamp = session.allocate(true);
    let binding = binding::prepare(permanent, key, session.id(), stamp.id, expires)
        .map_err(|_| Error::Auth)?;
    if binding.msg_id != stamp.id {
        return Err(Error::Auth);
    }
    let bytes = session
        .seal(key, stamp, &binding.request.to_bytes())
        .map_err(|_| Error::Auth)?;
    w.write(&bytes, net).await?;
    let observe = async {
        let mut acks = Vec::new();
        loop {
            let mut frame = w.frame(net).await?;
            let message = session.open(key, &mut frame).map_err(|_| Error::BadFrame)?;
            let mut confirmed = false;
            let outer = message.stamp.id;
            if message.stamp.seq & 1 != 0 {
                acks.push(outer);
            }
            for reply in packet::parse(&message)? {
                if reply.stamp.id != outer && reply.stamp.seq & 1 != 0 {
                    acks.push(reply.stamp.id);
                }
                if acks.len() > 1024 {
                    return Err(Error::BadFrame);
                }
                match reply.event {
                    Event::Rpc(id, result) if id == stamp.id => {
                        let data = result.map_err(|e| net.observed(e))?;
                        // A matched BoolTrue alone authenticates this slot. It never
                        // sets the subsequent business layer initialization flag.
                        if data != 0x997275b5u32.to_le_bytes() {
                            return Err(Error::Auth);
                        }
                        if !session.accepts_time(outer) {
                            session.correct(outer, false).map_err(|_| Error::Protocol)?;
                        }
                        confirmed = true;
                    }
                    Event::Bad {
                        target,
                        seq,
                        code,
                        salt,
                    } if target == stamp.id && seq == stamp.seq => {
                        if matches!(code, 16 | 17) {
                            session
                                .correct(outer, code == 17)
                                .map_err(|_| Error::Protocol)?;
                        }
                        if code == 48 {
                            session.salt = salt.ok_or(Error::Protocol)?;
                        }
                        if !matches!(code, 16 | 17 | 32 | 33 | 48 | 64) {
                            return Err(Error::Protocol);
                        }
                        return Err(Error::Rebind);
                    }
                    Event::New(id, salt) if id == stamp.id => session.salt = salt,
                    _ => (),
                }
            }
            if confirmed {
                return Ok(acks);
            }
        }
    };
    timeout(Duration::from_secs(10), observe)
        .await
        .map_err(|_| Error::ReceiveTimeout)?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        loopback::{Peer, plan},
        policy::tests::test_net,
    };
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn bind_flood_wait_defers_the_unpublished_key_to_the_account_gate() {
        let net = test_net();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let route = plan(listener.local_addr().unwrap()).route;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(&listener, true).await;
            let (_, id, _, _) = peer.binding().await;
            peer.rpc(
                id,
                tl::enums::RpcError::Error(tl::types::RpcError {
                    error_code: 420,
                    error_message: "FLOOD_WAIT_30".into(),
                })
                .to_bytes(),
            )
            .await;
        });
        let wire = route.connect(&net, Duration::from_secs(2)).await.unwrap();
        let mut session = Session::new(7, 0).unwrap();
        let result = bind_until_ready(
            wire,
            &mut session,
            &AuthKey::from_bytes([7; 256]),
            &AuthKey::from_bytes([3; 256]),
            1_900_000_000,
            &route,
            &net,
        )
        .await;
        server.await.unwrap();
        assert!(matches!(result, Err(Error::Paused)));
        assert!(!net.ready().unwrap());
        assert_eq!(net.stats.snapshot().flood_waits, 1);
        assert_eq!(net.stats.snapshot().socket_reconnects, 0);
    }

    #[tokio::test]
    async fn bind_bad_salt_restarts_unpublished_session_and_rejects_invalid_permanent_key() {
        for invalid in [false, true] {
            let net = test_net();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let route = plan(listener.local_addr().unwrap()).route;
            let server = tokio::spawn(async move {
                let mut a = Peer::accept(&listener, true).await;
                let (session, id, seq, nonce) = a.binding().await;
                assert_eq!(seq, 1);
                let bad = tl::enums::BadMsgNotification::BadServerSalt(tl::types::BadServerSalt {
                    bad_msg_id: id,
                    bad_msg_seqno: seq,
                    error_code: 48,
                    new_server_salt: 81,
                });
                let frame = a.encrypt(&bad.to_bytes());
                a.send(&frame).await;
                let mut b = Peer::accept(&listener, true).await;
                let (next, new_id, new_seq, new_nonce) = b.binding().await;
                assert_ne!(next, session);
                assert_ne!(new_nonce, nonce);
                assert_ne!(new_id, id);
                assert_eq!(new_seq, 1);
                let result = if invalid {
                    tl::enums::RpcError::Error(tl::types::RpcError {
                        error_code: 400,
                        error_message: "ENCRYPTED_MESSAGE_INVALID".into(),
                    })
                    .to_bytes()
                } else {
                    0x997275b5u32.to_le_bytes().to_vec()
                };
                b.rpc(new_id, result).await;
            });
            let wire = route.connect(&net, Duration::from_secs(2)).await.unwrap();
            let mut session = Session::new(7, 0).unwrap();
            let result = bind_until_ready(
                wire,
                &mut session,
                &AuthKey::from_bytes([7; 256]),
                &AuthKey::from_bytes([3; 256]),
                1_900_000_000,
                &route,
                &net,
            )
            .await;
            server.await.unwrap();
            if invalid {
                assert!(matches!(result, Err(Error::AuthorizationLost)));
            } else {
                assert!(result.is_ok());
            }
            assert_eq!(session.salt, 81);
            assert_eq!(net.stats.snapshot().socket_reconnects, 1);
        }
    }

    #[tokio::test]
    async fn cancelled_waiter_does_not_replace_the_authorization_owner() {
        let net = test_net();
        let plan = plan("127.0.0.1:1".parse().unwrap());
        let keys = Keyring::default();
        let cell = Cell::default();
        keys.0.lock().unwrap().insert(plan.route.zone, cell.clone());
        let mut first = cell.lock().await;
        assert!(
            timeout(Duration::from_millis(5), keys.acquire(&plan, &net))
                .await
                .is_err()
        );
        let mut k = Temp::testing(AuthKey::from_bytes([7; 256]));
        k.tag = plan.tag();
        *first = Some(Arc::new(k));
        drop(first);
        let (a, b) = tokio::join!(keys.acquire(&plan, &net), keys.acquire(&plan, &net));
        assert!(Arc::ptr_eq(&a.unwrap().temp, &b.unwrap().temp));
        assert_eq!(net.stats.snapshot().probes, 0);
    }
    #[tokio::test(start_paused = true)]
    async fn temporary_keys_expire_early_and_retired_generations_cannot_return() {
        let key = Temp::testing(AuthKey::from_bytes([2; 256]));
        assert!(key.live());
        tokio::time::advance(Duration::from_secs(86_001)).await;
        assert!(!key.live());
        let fresh = Temp::testing(AuthKey::from_bytes([3; 256]));
        fresh.revoke();
        assert!(!fresh.live());
    }
    #[tokio::test]
    async fn an_old_plan_cannot_revoke_a_reimport_of_the_same_permanent_key() {
        let net = test_net();
        let old = plan("127.0.0.1:1".parse().unwrap());
        let mut new = old.clone();
        let Trust::Account { version, .. } = &mut new.trust else {
            unreachable!()
        };
        *version += 1;
        let keys = Keyring::default();
        keys.seed_local(new.route.zone, new.tag());
        let first = keys.acquire(&new, &net).await.unwrap();
        assert!(matches!(
            keys.acquire(&old, &net).await,
            Err(Error::Unregistered)
        ));
        let last = keys.acquire(&new, &net).await.unwrap();
        assert!(Arc::ptr_eq(&first.temp, &last.temp));
        assert!(last.temp.live());
        assert_eq!(net.stats.snapshot().probes, 0);
    }

    #[tokio::test]
    async fn wrong_trust_domain_never_connects() {
        let net = crate::policy::tests::test_net();
        let plan = Plan {
            route: Route {
                zone: Zone::Cdn(203),
                endpoints: vec![],
            },
            trust: Trust::Account {
                permanent: Arc::new(AuthKey::from_bytes([1; 256])),
                dc: 203,
                version: 0,
            },
        };
        assert!(matches!(
            Keyring::default().acquire(&plan, &net).await,
            Err(Error::Route)
        ));
        assert_eq!(net.stats.snapshot().probes, 0);
    }
}
