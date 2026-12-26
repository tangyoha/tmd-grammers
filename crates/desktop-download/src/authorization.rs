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
    sync::{Mutex as AsyncMutex, MutexGuard, watch},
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
pub(crate) enum Start {
    Bound {
        wire: Wire,
        session: Session,
        acks: Vec<i64>,
    },
    Probed {
        budget: Duration,
        wire: Result<Wire>,
    },
}
pub(crate) struct Authorized {
    pub temp: Arc<Temp>,
    pub start: Option<Start>,
}
#[derive(Default)]
struct KeyState {
    // A newer import retires older credentials even if its first attempt
    // is cancelled or fails before publishing a temporary key.
    version: u64,
    temp: Option<Arc<Temp>>,
}
#[derive(Default)]
struct Entry {
    current: AsyncMutex<KeyState>,
    // Set only after a valid resPQ. A failed or cancelled attempt invalidates
    // every outstanding probe, even if the next attempt has the same tag.
    progress: watch::Sender<Option<Tag>>,
}
struct Opening<'a>(Option<&'a watch::Sender<Option<Tag>>>);
impl Drop for Opening<'_> {
    fn drop(&mut self) {
        if let Some(tx) = self.0 {
            tx.send_replace(None);
        }
    }
}

enum Admission<'a> {
    Locked(MutexGuard<'a, KeyState>),
    Probed(Box<Authorized>),
}
impl Entry {
    async fn wait(&self, plan: &Plan, net: &Net) -> Admission<'_> {
        let tag = plan.tag();
        let mut gate = self.progress.subscribe();
        let lock = self.current.lock();
        tokio::pin!(lock);
        // Subscribe before queuing. A worker that wins the lock is the
        // potential creator and must never start a second dial for itself.
        tokio::select! {
            biased;
            current = &mut lock => return Admission::Locked(current),
            _ = gate.wait_for(|v| *v == Some(tag)) => (),
        }
        let mut published = None;
        {
            let budget = net
                .dial_hint(plan.route.zone.id())
                .max(Duration::from_secs(2));
            let probe = plan.route.connect(net, budget);
            tokio::pin!(probe);
            let mut done = None;
            loop {
                tokio::select! {
                    biased;
                    _ = gate.changed() => break,
                    current = &mut lock, if published.is_none() => {
                        let Some(temp) = current.temp.as_ref().filter(|t| t.live() && t.tag == tag)
                        else {
                            return Admission::Locked(current);
                        };
                        // Release the lock even if the probe is still silent.
                        published = Some(temp.clone());
                    }
                    wire = &mut probe, if done.is_none() => done = Some(wire),
                }
                if let Some(temp) = &published
                    && let Some(wire) = done.take()
                {
                    if !temp.live() || !matches!(gate.has_changed(), Ok(false)) {
                        break;
                    }
                    return Admission::Probed(Box::new(Authorized {
                        temp: temp.clone(),
                        start: Some(Start::Probed { budget, wire }),
                    }));
                }
            }
        }
        // Drop the stale socket before waiting for the replacement. Keep
        // our FIFO position unless we already took and released the lock.
        Admission::Locked(if published.is_some() {
            self.current.lock().await
        } else {
            lock.await
        })
    }
}
type Cell = Arc<Entry>;
#[derive(Default)]
pub(crate) struct Keyring(Mutex<HashMap<Zone, Cell>>);

impl Keyring {
    #[cfg(test)]
    pub fn seed_local(&self, zone: Zone, tag: Tag) {
        let mut temp = Temp::testing(AuthKey::from_bytes([7; 256]));
        temp.tag = tag;
        self.0.lock().unwrap().insert(
            zone,
            Arc::new(Entry {
                current: AsyncMutex::new(KeyState {
                    version: tag.version,
                    temp: Some(Arc::new(temp)),
                }),
                ..Entry::default()
            }),
        );
    }
    pub async fn acquire(&self, plan: &Plan, net: &Net, early: bool) -> Result<Authorized> {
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
        let media = matches!(plan.route.zone, Zone::Media(_));
        let mut current = if media && early {
            match cell.wait(plan, net).await {
                Admission::Locked(current) => current,
                Admission::Probed(authorized) => return Ok(*authorized),
            }
        } else {
            cell.current.lock().await
        };
        let tag = plan.tag();
        if tag.version < current.version {
            return Err(Error::Unregistered);
        }
        if let Some(t) = &current.temp {
            if t.live() && t.tag == tag {
                return Ok(Authorized {
                    temp: t.clone(),
                    start: None,
                });
            }
            t.revoke();
        }
        current.version = tag.version;
        current.temp = None;
        let progress = media.then_some(&cell.progress);
        if let Some(tx) = progress {
            tx.send_replace(None);
        }
        let mut dial = Retry::default();
        let mut failures = 0;
        loop {
            let result = create(plan, net, &mut dial, progress).await;
            match result {
                Err(Error::Paused) => continue,
                Ok(authorized) => {
                    current.temp = Some(authorized.temp.clone());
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
                    .current
                    .try_lock()
                    .map_or(true, |g| g.temp.as_ref().is_some_and(|t| t.live()))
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

async fn create(
    plan: &Plan,
    net: &Net,
    dial: &mut Retry,
    progress: Option<&watch::Sender<Option<Tag>>>,
) -> Result<Authorized> {
    net.wait().await?;
    let budget = dial.connect_timeout(net.dial_hint(plan.route.zone.id()));
    let mut w = plan.route.connect_for_key(net, budget).await?;
    let mut opening = Opening(progress);
    if let Some(tx) = progress {
        tx.send_replace(Some(plan.tag()));
    }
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
    // Publication leaves this hint valid until another exchange begins.
    opening.0 = None;
    Ok(Authorized {
        temp,
        start: Some(Start::Bound {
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
            // key and let Keyring::one re-enter create() through net.wait().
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
        PART,
        loopback::{Peer, location, plan},
        packet::{Answer, ReadPart},
        policy::tests::test_net,
        worker::{Link, Reply},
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

    struct MediaSlot {
        listener: TcpListener,
        plan: Plan,
        net: Arc<Net>,
        keys: Arc<Keyring>,
        cell: Cell,
    }
    impl MediaSlot {
        async fn new() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let plan = plan(listener.local_addr().unwrap());
            let keys = Arc::new(Keyring::default());
            let cell = Cell::default();
            keys.0.lock().unwrap().insert(plan.route.zone, cell.clone());
            Self {
                listener,
                plan,
                net: test_net(),
                keys,
                cell,
            }
        }
        fn request(&self) -> (Link, Reply) {
            let link = Link::open(
                self.plan.clone(),
                self.net.clone(),
                self.keys.clone(),
                false,
                || panic!("a probe must not signal a file timeout"),
            );
            let reply = link.submit(ReadPart::source(location(), 0)).unwrap();
            (link, reply)
        }
        fn ready(&self) {
            self.cell.progress.send_replace(Some(self.plan.tag()));
        }
        fn publish(&self, mut owner: MutexGuard<'_, KeyState>) {
            let mut key = Temp::testing(AuthKey::from_bytes([7; 256]));
            key.tag = self.plan.tag();
            owner.version = key.tag.version;
            owner.temp = Some(Arc::new(key));
        }
    }

    #[tokio::test]
    async fn waiting_media_stream_can_probe_but_cannot_read_until_authorized() {
        let slot = MediaSlot::new().await;
        let owner = slot.cell.current.lock().await;
        let (_link, reply) = slot.request();
        assert!(
            timeout(Duration::from_millis(55), slot.listener.accept())
                .await
                .is_err(),
            "a waiter must not race the creator's first probe"
        );
        slot.ready();
        let mut peer = timeout(Duration::from_secs(2), Peer::accept(&slot.listener, true))
            .await
            .expect("a waiting media connection should be able to probe");
        assert!(
            timeout(Duration::from_millis(50), peer.read())
                .await
                .is_err()
        );
        assert_eq!(slot.net.stats.snapshot().file_requests, 0);
        assert_eq!(slot.net.stats.snapshot().probes, 1);
        slot.publish(owner);
        let q = timeout(Duration::from_secs(1), peer.batch(1))
            .await
            .unwrap();
        peer.respond(q[0].id, vec![23; PART]).await;
        let v = timeout(Duration::from_secs(1), reply.get())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(v, Answer::Bytes(bytes) if bytes == vec![23; PART]));
        assert_eq!(slot.net.stats.snapshot().probes, 1);
        assert_eq!(slot.net.stats.snapshot().file_requests, 1);
    }

    #[tokio::test]
    async fn waiting_media_stream_drops_probe_on_last_cancellation() {
        for publish in [false, true] {
            let slot = MediaSlot::new().await;
            let owner = slot.cell.current.lock().await;
            slot.ready();
            let (_link, reply) = slot.request();
            let mut peer = timeout(Duration::from_secs(2), Peer::accept(&slot.listener, true))
                .await
                .unwrap();
            timeout(Duration::from_secs(1), async {
                while slot.net.stats.snapshot().probe_successes == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            drop(reply);
            if publish {
                slot.publish(owner);
            }
            assert!(
                timeout(Duration::from_secs(1), peer.read())
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(slot.net.stats.snapshot().file_requests, 0);
            assert_eq!(slot.net.stats.snapshot().active_sessions, 0);
        }
    }

    #[tokio::test]
    async fn waiting_media_stream_probe_404_cannot_expire_the_bound_key() {
        // Unlike Peer::accept, reject the plain req_pq before sending resPQ.
        async fn reject(listener: &TcpListener, status: i32) {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let (mut io, _) = listener.accept().await.unwrap();
            let mut header = [0; 64];
            io.read_exact(&mut header).await.unwrap();
            let mut codec = grammers_crypto::ObfuscatedCipher::new(&header);
            codec.encrypt(&mut header);
            let mut request = [0; 1 + 20 + 4 + 16];
            io.read_exact(&mut request).await.unwrap();
            codec.encrypt(&mut request);
            let probe = <tl::functions::ReqPq as tl::Identifiable>::CONSTRUCTOR_ID;
            assert_eq!(&request[21..25], &probe.to_le_bytes());
            let mut frame = [1, 0, 0, 0, 0];
            frame[1..].copy_from_slice(&status.to_le_bytes());
            codec.decrypt(&mut frame);
            io.write_all(&frame).await.unwrap();
        }
        timeout(Duration::from_secs(3), async {
            let slot = MediaSlot::new().await;
            let owner = slot.cell.current.lock().await;
            slot.ready();
            let (_link, reply) = slot.request();
            reject(&slot.listener, -404).await;
            slot.publish(owner);
            // The normal retry is still a plain probe. Limits stay terminal.
            reject(&slot.listener, -404).await;
            reject(&slot.listener, -429).await;
            assert!(matches!(reply.get().await, Err(Error::Limit(60))));
            assert!(slot.cell.current.lock().await.temp.as_ref().unwrap().live());
            let s = slot.net.stats.snapshot();
            assert_eq!((s.probes, s.media_io, s.flood_waits), (3, 2, 1));
            assert_eq!((s.expired_keys, s.file_requests, s.part_retries), (0, 0, 0));
        })
        .await
        .expect("plain probe rejection did not use the ordinary retry budget");
    }

    #[tokio::test]
    async fn waiting_media_stream_uses_one_retry_after_a_silent_probe() {
        timeout(Duration::from_secs(7), async {
            let slot = MediaSlot::new().await;
            let owner = slot.cell.current.lock().await;
            // A fast creator would normally give the next dial one second.
            slot.net
                .dialed(slot.plan.route.zone.id(), Duration::from_millis(764));
            slot.ready();
            let started = Instant::now();
            let (_link, reply) = slot.request();
            let (_silent, _) = slot.listener.accept().await.unwrap();
            slot.publish(owner);
            timeout(
                Duration::from_millis(500),
                slot.keys.acquire(&slot.plan, &slot.net, false),
            )
            .await
            .expect("a silent probe must not keep the key locked")
            .unwrap();
            let mut peer = Peer::accept(&slot.listener, true).await;
            assert!(started.elapsed() >= Duration::from_millis(1900));
            let requests = peer.batch(1).await;
            peer.respond(requests[0].id, vec![7; PART]).await;
            assert!(matches!(reply.get().await, Ok(Answer::Bytes(_))));
            let s = slot.net.stats.snapshot();
            assert_eq!((s.probes, s.connect_timeouts, s.file_requests), (2, 1, 1));
            assert_eq!((s.receive_timeouts, s.part_retries), (0, 0));
        })
        .await
        .expect("the waiting worker did not recover its silent probe");
    }

    #[tokio::test]
    async fn waiting_media_stream_discards_its_probe_when_the_creator_is_cancelled() {
        timeout(Duration::from_secs(5), async {
            let slot = MediaSlot::new().await;
            let (_first, creator) = slot.request();
            let mut owner = Peer::accept(&slot.listener, true).await;
            assert!(owner.read().await.is_some());
            let (_next, _waiter) = slot.request();
            let mut early = Peer::accept(&slot.listener, true).await;
            drop(creator);
            assert!(early.read().await.is_none());
            let mut replacement = Peer::accept(&slot.listener, true).await;
            let request = replacement.read().await.unwrap();
            let step = <tl::functions::ReqDhParams as tl::Identifiable>::CONSTRUCTOR_ID;
            assert_eq!(&request[20..24], &step.to_le_bytes());
            let s = slot.net.stats.snapshot();
            assert_eq!((s.probes, s.file_requests, s.connect_timeouts), (3, 0, 0));
        })
        .await
        .expect("the next creator did not abandon the old probe");
    }

    #[tokio::test]
    async fn waiting_media_stream_abandons_a_silent_probe_on_reimport() {
        let slot = MediaSlot::new().await;
        let owner = slot.cell.current.lock().await;
        slot.ready();
        let (_link, reply) = slot.request();
        let (_silent, _) = timeout(Duration::from_secs(1), slot.listener.accept())
            .await
            .unwrap()
            .unwrap();

        slot.publish(owner);
        // The FIFO mutex hands the bound key to the waiter before this import.
        let mut next = slot.cell.current.lock().await;
        next.temp.as_ref().unwrap().revoke();
        slot.cell.progress.send_replace(None);
        let mut key = Temp::testing(AuthKey::from_bytes([8; 256]));
        key.tag = slot.plan.tag();
        key.tag.version += 1;
        next.version = key.tag.version;
        next.temp = Some(Arc::new(key));
        drop(next);
        let result = timeout(Duration::from_millis(500), reply.get())
            .await
            .unwrap();
        assert!(matches!(result, Err(Error::Unregistered)));
        let s = slot.net.stats.snapshot();
        assert_eq!((s.probes, s.connect_timeouts, s.file_requests), (1, 0, 0));
    }

    #[tokio::test]
    async fn waiting_media_stream_cannot_recreate_a_retired_key_after_an_interrupted_import() {
        for cancel in [true, false] {
            timeout(Duration::from_secs(3), async {
                let slot = MediaSlot::new().await;
                let owner = slot.cell.current.lock().await;
                slot.ready();
                let (_link, reply) = slot.request();
                let (_silent, _) = slot.listener.accept().await.unwrap();
                slot.publish(owner);

                let mut new = slot.plan.clone();
                let Trust::Account { version, .. } = &mut new.trust else {
                    unreachable!()
                };
                *version += 1;
                let import = || slot.keys.acquire(&new, &slot.net, true);
                if cancel {
                    tokio::select! {
                        _ = import() => panic!("the new import should still be probing"),
                        result = slot.listener.accept() => { result.unwrap(); }
                    }
                } else {
                    let (result, _) = tokio::join!(import(), Peer::accept(&slot.listener, false));
                    assert!(matches!(result, Err(Error::BadFrame)));
                }
                tokio::select! {
                    result = reply.get() => assert!(matches!(result, Err(Error::Unregistered))),
                    _ = slot.listener.accept() => panic!("the old import took over key creation"),
                }
                // The same new version may still try again.
                let (retry, _) = tokio::join!(import(), Peer::accept(&slot.listener, false));
                assert!(matches!(retry, Err(Error::BadFrame)));
                let s = slot.net.stats.snapshot();
                assert_eq!((s.probes, s.connect_timeouts, s.file_requests), (3, 0, 0));
            })
            .await
            .expect("the retired waiter or its replacement stalled");
        }
    }

    #[tokio::test]
    async fn waiting_media_stream_respects_generation_preparation_and_cooldown() {
        let slot = MediaSlot::new().await;
        let _owner = slot.cell.current.lock().await;
        let mut other = slot.plan.tag();
        other.version += 1;
        slot.cell.progress.send_replace(Some(other));
        let waiter = slot.keys.acquire(&slot.plan, &slot.net, true);
        tokio::pin!(waiter);
        assert!(futures_util::poll!(&mut waiter).is_pending());
        assert_eq!(slot.net.stats.snapshot().probes, 0);

        slot.ready();
        let mut regular = slot.plan.clone();
        regular.route.zone = Zone::Regular(4);
        slot.keys
            .0
            .lock()
            .unwrap()
            .insert(regular.route.zone, slot.cell.clone());
        let fallback = slot.keys.acquire(&regular, &slot.net, true);
        tokio::pin!(fallback);
        assert!(futures_util::poll!(&mut fallback).is_pending());
        let preparation = slot.keys.acquire(&slot.plan, &slot.net, false);
        tokio::pin!(preparation);
        assert!(futures_util::poll!(&mut preparation).is_pending());
        assert_eq!(slot.net.stats.snapshot().probes, 0);
        slot.net.observed(Error::Wait(60));
        assert!(futures_util::poll!(&mut waiter).is_pending());
        assert_eq!(slot.net.stats.snapshot().probes, 0);
    }

    #[tokio::test]
    async fn cancelled_waiter_does_not_replace_the_authorization_owner() {
        let net = test_net();
        let plan = plan("127.0.0.1:1".parse().unwrap());
        let keys = Keyring::default();
        let cell = Cell::default();
        keys.0.lock().unwrap().insert(plan.route.zone, cell.clone());
        let mut first = cell.current.lock().await;
        assert!(
            timeout(Duration::from_millis(5), keys.acquire(&plan, &net, false))
                .await
                .is_err()
        );
        let mut k = Temp::testing(AuthKey::from_bytes([7; 256]));
        k.tag = plan.tag();
        first.version = k.tag.version;
        first.temp = Some(Arc::new(k));
        drop(first);
        let (a, b) = tokio::join!(
            keys.acquire(&plan, &net, false),
            keys.acquire(&plan, &net, false)
        );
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
        let first = keys.acquire(&new, &net, false).await.unwrap();
        assert!(matches!(
            keys.acquire(&old, &net, false).await,
            Err(Error::Unregistered)
        ));
        let last = keys.acquire(&new, &net, false).await.unwrap();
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
            Keyring::default().acquire(&plan, &net, false).await,
            Err(Error::Route)
        ));
        assert_eq!(net.stats.snapshot().probes, 0);
    }
}
