//! Offline TCP tests exercise actual framing, reply correlation and recovery.
//! Only the negotiated key is seeded. This module and the seed hook are test-only.
use crate::{
    Error, PART,
    authorization::{Keyring, Plan, Trust},
    packet::{self, Answer, ReadPart},
    policy::tests::test_net,
    tl,
    wire::{Route, Zone},
    worker::Link,
};
use grammers_crypto::{AuthKey, ObfuscatedCipher};
use grammers_mtproto::envelope::seconds;
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tl::Serializable;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

pub fn location() -> tl::enums::InputFileLocation {
    tl::enums::InputFileLocation::InputDocumentFileLocation(tl::types::InputDocumentFileLocation {
        id: 7,
        access_hash: 19,
        file_reference: vec![1; 20],
        thumb_size: String::new(),
    })
}
pub fn plan(addr: SocketAddr) -> Plan {
    Plan {
        route: Route {
            zone: Zone::Media(4),
            endpoints: vec![addr],
        },
        trust: Trust::Account(Arc::new(AuthKey::from_bytes([3; 256]))),
    }
}
pub fn seed(keys: &Keyring, plan: &Plan) {
    keys.seed_local(Zone::Media(4), plan.tag());
}
fn val(data: &[u8]) -> i64 {
    i64::from_le_bytes(data[..8].try_into().unwrap())
}
fn len(data: &[u8]) -> usize {
    u32::from_le_bytes(data[..4].try_into().unwrap()) as usize
}
#[derive(Debug, PartialEq, Eq)]
pub struct Request {
    pub session: i64,
    pub id: i64,
    pub seq: usize,
    pub offset: u64,
}
pub struct Peer {
    pub io: TcpStream,
    codec: ObfuscatedCipher,
    last: i64,
    session: i64,
}
impl Peer {
    pub async fn accept(listener: &TcpListener, valid: bool) -> Self {
        Self::accept_probe(listener, valid, -4, || {}).await
    }
    /// Take a connection and its probe, without answering it.
    async fn open(listener: &TcpListener, dc: i16) -> (Self, Vec<u8>) {
        let (mut io, addr) = listener.accept().await.unwrap();
        assert!(addr.ip().is_loopback());
        io.set_nodelay(true).unwrap();
        let mut header = [0; 64];
        io.read_exact(&mut header).await.unwrap();
        let mut codec = ObfuscatedCipher::new(&header);
        codec.encrypt(&mut header);
        assert_eq!(&header[56..60], &[0xef; 4]);
        assert_eq!(&header[60..62], &dc.to_le_bytes());
        let mut p = Self {
            io,
            codec,
            last: (seconds() << 32) + 1,
            session: 0,
        };
        let request = p.read().await.unwrap();
        (p, request)
    }
    async fn accept_probe(
        listener: &TcpListener,
        valid: bool,
        dc: i16,
        before: impl FnOnce(),
    ) -> Self {
        let (mut p, request) = Self::open(listener, dc).await;
        let mut nonce: [u8; 16] = request[24..40].try_into().unwrap();
        if !valid {
            nonce[3] ^= 1;
        }
        let pq = tl::enums::ResPq::Pq(tl::types::ResPq {
            nonce,
            server_nonce: [0; 16],
            // A usable answer, since a key exchange continues from it.
            pq: 0x17ED48941A08F981u64.to_be_bytes().to_vec(),
            server_public_key_fingerprints: vec![-3414540481677951611],
        })
        .to_bytes();
        let mut bytes = vec![0; 8];
        bytes.extend_from_slice(&p.last.to_le_bytes());
        bytes.extend_from_slice(&(pq.len() as i32).to_le_bytes());
        bytes.extend(pq);
        before();
        p.send(&bytes).await;
        p
    }
    pub async fn read(&mut self) -> Option<Vec<u8>> {
        let mut head = [0; 4];
        self.io.read_exact(&mut head[..1]).await.ok()?;
        self.codec.encrypt(&mut head[..1]);
        let words = if head[0] == 127 {
            self.io.read_exact(&mut head[1..]).await.ok()?;
            self.codec.encrypt(&mut head[1..]);
            len(&head) >> 8
        } else {
            head[0] as usize
        };
        assert!(words < 1024 * 1024);
        let mut frame = vec![0; words * 4];
        for chunk in frame.chunks_mut(19) {
            self.io.read_exact(chunk).await.ok()?;
            self.codec.encrypt(chunk);
        }
        Some(frame)
    }
    fn wrap(&mut self, bytes: &[u8]) -> Vec<u8> {
        let words = bytes.len() / 4;
        let mut data = if words < 127 {
            vec![words as u8]
        } else {
            (((words as u32) << 8) | 127).to_le_bytes().to_vec()
        };
        data.extend_from_slice(bytes);
        self.codec.decrypt(&mut data);
        data
    }
    pub async fn send(&mut self, bytes: &[u8]) {
        let data = self.wrap(bytes);
        self.io.write_all(&data[..2]).await.unwrap();
        tokio::task::yield_now().await;
        self.io.write_all(&data[2..]).await.unwrap();
    }
    pub async fn requests(&mut self) -> Option<Vec<Request>> {
        loop {
            let mut frame = self.read().await?;
            // Uniform fake key makes client/server KDF slices identical; the
            // real key exchange is covered by independent Grammers fixtures.
            let key = AuthKey::from_bytes([7; 256]);
            let body = grammers_crypto::decrypt_data_v2(&mut frame, &key).unwrap();
            self.session = val(&body[8..]);
            let mut msgs = vec![];
            if body[32..36] == packet::CONTAINER.to_le_bytes() {
                let mut at = 40;
                for _ in 0..len(&body[36..]) {
                    let next = at + 16 + len(&body[at + 12..]);
                    msgs.push(&body[at..next]);
                    at = next;
                }
            } else {
                msgs.push(&body[16..32 + len(&body[28..])]);
            }
            let mut reads = Vec::new();
            let signature = tl::functions::upload::GetFile {
                precise: false,
                cdn_supported: true,
                location: location(),
                offset: 0,
                limit: PART as i32,
            }
            .to_bytes();
            for msg in msgs {
                let body = &msg[16..];
                if body.len() < signature.len() {
                    continue;
                }
                let query = &body[body.len() - signature.len()..];
                if query[..signature.len() - 12] != signature[..signature.len() - 12] {
                    continue;
                }
                assert_eq!(len(&query[query.len() - 4..]), PART);
                reads.push(Request {
                    session: self.session,
                    id: val(msg),
                    seq: len(&msg[8..]),
                    offset: val(&query[query.len() - 12..]) as u64,
                });
            }
            if !reads.is_empty() {
                return Some(reads);
            }
        }
    }
    /// Answer the next keep-alive. Returns the last server message ID.
    pub async fn pong(&mut self) -> i64 {
        let ping = <tl::functions::Ping as tl::Identifiable>::CONSTRUCTOR_ID.to_le_bytes();
        loop {
            let mut frame = self.read().await.expect("stream lost a keep-alive");
            let key = AuthKey::from_bytes([7; 256]);
            let body = grammers_crypto::decrypt_data_v2(&mut frame, &key).unwrap();
            self.session = val(&body[8..]);
            // The header of a message holds its ID, sequence and length.
            if let Some(at) = body.windows(4).position(|w| w == ping) {
                let msg = tl::types::Pong {
                    msg_id: val(&body[at - 16..]),
                    ping_id: val(&body[at + 4..]),
                };
                let bytes = self.encrypt(&tl::enums::Pong::Pong(msg).to_bytes());
                self.send(&bytes).await;
                return self.last;
            }
        }
    }
    pub fn encrypt(&mut self, body: &[u8]) -> Vec<u8> {
        self.last += 4;
        let key = AuthKey::from_bytes([7; 256]);
        let mut data = 17i64.to_le_bytes().to_vec();
        data.extend_from_slice(&self.session.to_le_bytes());
        data.extend_from_slice(&self.last.to_le_bytes());
        data.extend_from_slice(&1i32.to_le_bytes());
        data.extend_from_slice(&(body.len() as i32).to_le_bytes());
        data.extend_from_slice(body);
        let (pad, n) = grammers_crypto::get_padding_data_v2(data.len());
        data.extend_from_slice(&pad[..n]);
        let mac = grammers_crypto::encrypt_data_v2(&mut data, &key);
        let mut packet = key.key_id().to_vec();
        packet.extend(mac);
        packet.extend(data);
        packet
    }
    pub async fn binding(&mut self) -> (i64, i64, i32, i64) {
        let mut frame = self.read().await.unwrap();
        let key = AuthKey::from_bytes([7; 256]);
        let plain = grammers_crypto::decrypt_data_v2(&mut frame, &key).unwrap();
        self.session = val(&plain[8..]);
        let id = val(&plain[16..]);
        let seq = len(&plain[24..]) as i32;
        let nonce = val(&plain[44..]);
        (self.session, id, seq, nonce)
    }
    pub(crate) async fn ack(&mut self, id: i64) {
        let msg = tl::enums::MsgsAck::Ack(tl::types::MsgsAck { msg_ids: vec![id] }).to_bytes();
        let bytes = self.encrypt(&msg);
        self.send(&bytes).await;
    }
    /// Reconnect into the same logical session without reusing a server id
    /// when several streams arrive in the same wall-clock second.
    pub(crate) async fn ack_and_disconnect(mut self, reads: &[Request]) -> i64 {
        let msg_ids = reads.iter().map(|r| r.id).collect();
        let body = tl::enums::MsgsAck::Ack(tl::types::MsgsAck { msg_ids }).to_bytes();
        let bytes = self.encrypt(&body);
        self.send(&bytes).await;
        self.io.shutdown().await.unwrap();
        self.last
    }
    pub(crate) fn continue_after(&mut self, id: i64) {
        self.last = self.last.max(id);
    }
    pub(crate) async fn batch(&mut self, count: usize) -> Vec<Request> {
        let mut reads = Vec::new();
        while reads.len() < count {
            reads.extend(self.requests().await.expect("stream lost pending requests"));
        }
        assert_eq!(reads.len(), count);
        reads.sort_by_key(|r| r.offset);
        assert!(reads.windows(2).all(|a| a[0].offset != a[1].offset));
        assert!(reads.iter().all(|r| r.session == self.session));
        reads
    }
    pub async fn respond(&mut self, id: i64, bytes: Vec<u8>) {
        let data = tl::enums::upload::File::File(tl::types::upload::File {
            r#type: tl::enums::storage::FileType::FileUnknown,
            mtime: 0,
            bytes,
        })
        .to_bytes();
        self.rpc(id, data).await;
    }
    pub async fn rpc(&mut self, id: i64, data: Vec<u8>) {
        let mut msg = packet::RPC.to_le_bytes().to_vec();
        msg.extend(id.to_le_bytes());
        msg.extend(data);
        let buf = self.encrypt(&msg);
        self.send(&buf).await;
    }
}
#[tokio::test]
async fn cold_worker_waits_inside_acquire_and_only_surfaces_exhausted_io() {
    timeout(Duration::from_secs(9), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let plan = plan(listener.local_addr().unwrap());
        let net = test_net();
        let link = Link::open(
            plan,
            net.clone(),
            Arc::new(Keyring::default()),
            false,
            || panic!("no file yet"),
        );
        let reply = link.submit(ReadPart::source(location(), 0)).unwrap();
        // The probe was written while the account was ready. A different
        // connection reports a wait just before the real key exchange.
        let mut paused = Peer::accept_probe(&listener, true, -4, || {
            net.observed(Error::Wait(1));
        })
        .await;
        assert!(paused.read().await.is_none());
        assert_eq!(net.stats.snapshot().probes, 1);
        assert!(
            timeout(Duration::from_millis(150), listener.accept())
                .await
                .is_err()
        );
        // Every probe succeeds. Break each actual handshake *after* receiving
        // its first plaintext request, which continues from the probe's answer
        // instead of asking for it again. No cached or synthetic temp keys.
        for _ in 0..5 {
            let mut p = Peer::accept(&listener, true).await;
            assert!(net.ready().unwrap());
            let handshake = p.read().await.unwrap();
            assert_eq!(&handshake[..8], &[0; 8]);
            let step2 = <tl::functions::ReqDhParams as tl::Identifiable>::CONSTRUCTOR_ID;
            assert_eq!(&handshake[20..24], &step2.to_le_bytes());
            p.io.shutdown().await.unwrap();
        }
        assert!(matches!(reply.get().await, Err(Error::Eof | Error::Io)));
        let s = net.stats.snapshot();
        assert_eq!((s.probes, s.probe_successes, s.flood_waits), (6, 6, 1));
        assert_eq!(
            (s.file_requests, s.media_keys_bound, s.part_retries),
            (0, 0, 0)
        );
    })
    .await
    .expect("cold key acquisition was not bounded");
}

#[tokio::test]
async fn cold_worker_retries_one_dial_timeout_but_fails_closed_on_wrong_nonce() {
    timeout(Duration::from_secs(6), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let net = test_net();
        let link = Link::open(
            plan(listener.local_addr().unwrap()),
            net.clone(),
            Arc::new(Keyring::default()),
            false,
            || panic!("no file yet"),
        );
        let reply = link.submit(ReadPart::source(location(), 0)).unwrap();
        let (_silent, _) = listener.accept().await.unwrap();
        let _bad = Peer::accept_probe(&listener, false, -4, || {}).await;
        assert!(matches!(reply.get().await, Err(Error::BadFrame)));
        let s = net.stats.snapshot();
        assert_eq!((s.probes, s.connect_timeouts, s.file_requests), (2, 1, 0));
    })
    .await
    .expect("dial timeout did not progress");
}

#[tokio::test]
async fn eof_after_ack_and_partial_frame_resumes_the_same_request() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plan = plan(listener.local_addr().unwrap());
    let keys = Arc::new(Keyring::default());
    seed(&keys, &plan);
    let net = test_net();
    let link = Link::open(plan, net.clone(), keys, false, || {
        panic!("EOF is not a receive timeout")
    });
    let reply = link.submit(ReadPart::source(location(), 0)).unwrap();
    let server = tokio::spawn(async move {
        let mut a = Peer::accept(&listener, true).await;
        let first = a.requests().await.unwrap().pop().unwrap();
        a.ack(first.id).await;
        let incomplete = a.wrap(&[0; 80]);
        a.io.write_all(&incomplete[..13]).await.unwrap();
        let a_last = a.last;
        a.io.shutdown().await.unwrap();
        drop(a);
        let mut b = Peer::accept(&listener, true).await;
        // A new physical peer still serves the same logical session. The
        // server cannot reuse its last message ID for a different reply.
        b.last = b.last.max(a_last);
        let repeated = b.requests().await.unwrap().pop().unwrap();
        assert_eq!(repeated, first);
        b.respond(repeated.id, vec![3; PART]).await;
    });
    let result = timeout(Duration::from_secs(8), reply.get())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "server_done={} {:?}",
                server.is_finished(),
                net.stats.snapshot()
            )
        });
    server.await.unwrap();
    assert!(matches!(result,Ok(Answer::Bytes(bytes)) if bytes==vec![3;PART]));
    let s = net.stats.snapshot();
    assert_eq!(s.session_replays, 1);
    assert_eq!(s.socket_reconnects, 1);
    assert_eq!(s.probes, 2);
    assert_eq!(s.probe_socket_ready, 2);
    assert_eq!(s.probe_successes, 2);
    assert!(s.first_probe_socket_ms <= s.first_media_probe_ms);
    assert!(s.first_media_probe_ms <= s.last_probe_ms);
    assert!(s.last_probe_duration_ms <= s.peak_probe_ms);
    assert!(s.media_eof >= 1);
    assert_eq!(s.media_decode, 0);
    assert_eq!(s.receive_timeouts + s.part_retries, 0);
}

#[tokio::test]
async fn idle_redials_slow_down_but_a_request_dials_at_once() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plan = plan(listener.local_addr().unwrap());
    let keys = Arc::new(Keyring::default());
    seed(&keys, &plan);
    let net = test_net();
    let link = Link::open(plan, net.clone(), keys, true, || panic!());
    let soon = Duration::from_secs(1);
    for _ in 0..5 {
        drop(timeout(2 * soon, listener.accept()).await.unwrap());
    }
    assert!(timeout(soon / 2, listener.accept()).await.is_err());
    let reply = link.submit(ReadPart::source(location(), 0)).unwrap();
    let mut peer = timeout(soon, Peer::accept(&listener, true)).await.unwrap();
    let request = peer.requests().await.unwrap().pop().unwrap();
    peer.respond(request.id, vec![7; PART]).await;
    assert!(matches!(reply.get().await, Ok(Answer::Bytes(_))));
    let s = net.stats.snapshot();
    assert_eq!((s.idle_closes, s.media_io + s.media_eof), (5, 0));
}

#[tokio::test]
async fn a_request_gets_every_key_attempt_after_background_failures() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plan = plan(listener.local_addr().unwrap());
    let link = Link::open(plan, test_net(), Arc::default(), true, || panic!());
    for _ in 0..4 {
        drop(listener.accept().await.unwrap());
    }
    let reply = link.submit(ReadPart::source(location(), 0)).unwrap();
    let mut attempts = 0;
    let refuse = async {
        loop {
            drop(listener.accept().await.unwrap());
            attempts += 1;
        }
    };
    tokio::select! {
        _ = refuse => unreachable!(),
        result = reply.get() => assert!(result.is_err()),
    }
    assert!(attempts >= 5, "{attempts}");
}

#[tokio::test]
async fn wrong_nonce_never_reaches_encrypted_io() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plan = plan(listener.local_addr().unwrap());
    let net = test_net();
    let server = tokio::spawn(async move {
        Peer::accept(&listener, false).await;
    });
    assert!(matches!(
        plan.route.connect(&net, Duration::from_secs(2)).await,
        Err(Error::BadFrame)
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn cancelling_during_a_server_pause_never_sends_after_the_pause() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plan = plan(listener.local_addr().unwrap());
    let keys = Arc::new(Keyring::default());
    seed(&keys, &plan);
    let net = test_net();
    net.observed(Error::Wait(60));
    let link = Link::open(plan, net.clone(), keys, false, || panic!());
    let rx = link.submit(ReadPart::source(location(), 0)).unwrap();
    tokio::task::yield_now().await;
    drop(rx);
    tokio::task::yield_now().await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::task::yield_now().await;
    assert_eq!(net.stats.snapshot().probes, 0);
    assert_eq!(net.stats.snapshot().file_requests, 0);
    assert!(!link.stopped());
    tokio::time::resume();
    let next = link.submit(ReadPart::source(location(), 0)).unwrap();
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(&listener, true).await;
        let request = peer.requests().await.unwrap().pop().unwrap();
        peer.respond(request.id, vec![7; PART]).await;
    });
    assert!(matches!(
        timeout(Duration::from_secs(4), next.get()).await,
        Ok(Ok(Answer::Bytes(_)))
    ));
    server.await.unwrap();
    assert_eq!(net.stats.snapshot().socket_reconnects, 0);
    assert_eq!(net.stats.snapshot().connect_timeouts, 0);
}

#[tokio::test]
async fn wire_limit_persists_before_the_request_returns() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plan = plan(listener.local_addr().unwrap());
    let keys = Arc::new(Keyring::default());
    seed(&keys, &plan);
    let net = test_net();
    let link = Link::open(plan, net.clone(), keys, false, || panic!());
    let rx = link.submit(ReadPart::source(location(), 0)).unwrap();
    let server = tokio::spawn(async move {
        let mut p = Peer::accept(&listener, true).await;
        p.requests().await.unwrap();
        p.send(&(-429i32).to_le_bytes()).await;
    });
    assert!(matches!(
        timeout(Duration::from_secs(4), rx.get()).await,
        Ok(Err(Error::Limit(60)))
    ));
    server.await.unwrap();
    assert!(!net.ready().unwrap());
    assert_eq!(net.stats.snapshot().flood_waits, 1);
}

#[tokio::test]
async fn a_rejected_plain_probe_keeps_the_shared_key() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plan = plan(listener.local_addr().unwrap());
    let keys = Arc::new(Keyring::default());
    seed(&keys, &plan);
    let net = test_net();
    let link = Link::open(plan, net.clone(), keys, false, || panic!());
    let reply = link.submit(ReadPart::source(location(), 0)).unwrap();
    timeout(Duration::from_secs(4), async {
        let (mut rejected, _) = Peer::open(&listener, -4).await;
        rejected.send(&(-404i32).to_le_bytes()).await;
        // A new key would start with a key exchange, not with this request.
        let mut peer = Peer::accept(&listener, true).await;
        let request = peer.batch(1).await;
        peer.respond(request[0].id, vec![7; PART]).await;
        assert!(matches!(reply.get().await, Ok(Answer::Bytes(_))));
    })
    .await
    .unwrap();
    assert_eq!(net.stats.snapshot().expired_keys, 0);
}

#[tokio::test]
async fn terminal_failure_interrupts_an_established_silent_link() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plan = plan(listener.local_addr().unwrap());
    let keys = Arc::new(Keyring::default());
    seed(&keys, &plan);
    let net = crate::policy::tests::stoppable_net(Duration::ZERO);
    let link = Link::open(plan, net.clone(), keys, false, || {
        panic!("unexpected timeout")
    });
    let reply = link.submit(ReadPart::source(location(), 0)).unwrap();
    let mut peer = timeout(Duration::from_secs(4), Peer::accept(&listener, true))
        .await
        .unwrap();
    timeout(Duration::from_secs(4), peer.requests())
        .await
        .unwrap()
        .unwrap();
    // Another session fails while the socket is live but no frame arrives.
    net.observed(Error::AuthorizationLost);
    assert!(matches!(
        timeout(Duration::from_secs(2), reply.get()).await,
        Ok(Err(Error::AuthorizationLost))
    ));
    assert_eq!(net.stats.snapshot().receive_timeouts, 0);
    drop(peer);
}
