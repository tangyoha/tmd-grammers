use super::*;
mod recovery;
use crate::{
    Config,
    loopback::{Peer, location, plan, seed},
    policy::tests::guard,
};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use tokio::{net::TcpListener, time::timeout};

struct Local(SocketAddr);
impl Host for Local {
    async fn config(&self) -> Result<Vec<tl::enums::DcOption>> {
        Ok([true, false]
            .into_iter()
            .map(|media_only| {
                tl::enums::DcOption::Option(tl::types::DcOption {
                    id: 4,
                    ip_address: self.0.ip().to_string(),
                    port: i32::from(self.0.port()),
                    ipv6: false,
                    tcpo_only: true,
                    media_only,
                    cdn: false,
                    r#static: true,
                    secret: None,
                    this_port_only: false,
                })
            })
            .collect())
    }
    async fn access(&self, dc: i32, stale: Option<u64>) -> Result<Access> {
        assert_eq!(dc, 4);
        assert!(stale.is_none());
        Ok(Access {
            key: [3; 256],
            version: 0,
            home: true,
        })
    }
    async fn refresh(&self, revision: u32) -> Result<Description> {
        let mut doc = description(PART as u64);
        doc.revision = revision + 1;
        doc.identity = "different".to_string();
        Ok(doc)
    }
    async fn cdn_keys(&self) -> Result<Vec<tl::enums::CdnPublicKey>> {
        unreachable!()
    }
    async fn hashes(&self, dc: i32, token: &[u8], offset: u64) -> Result<Vec<tl::enums::FileHash>> {
        assert_eq!((dc, token, offset), (4, &[91][..], 0));
        sleep(Duration::from_secs(9)).await;
        Ok(vec![tl::enums::FileHash::Hash(tl::types::FileHash {
            offset: 0,
            limit: 32,
            hash: Sha256::digest((0u8..32).collect::<Vec<_>>()).to_vec(),
        })])
    }
    async fn reupload(&self, _: i32, _: &[u8], _: &[u8]) -> Result<Vec<tl::enums::FileHash>> {
        unreachable!()
    }
}
fn description(total: u64) -> Description {
    Description {
        identity: "immutable".to_owned(),
        total,
        dc: 4,
        location: location(),
        revision: 0,
    }
}
fn local(addr: SocketAddr) -> (Engine, Local) {
    let mut c = Config::new(1, None);
    c.max_sessions = 1;
    let e = Engine::new(c, guard()).unwrap();
    seed(&e.hub.keys, &plan(addr));
    (e, Local(addr))
}

#[tokio::test]
async fn preparation_only_opens_one_media_link_and_the_first_read_uses_it() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (e, host) = local(listener.local_addr().unwrap());
    let opts = host.config().await.unwrap();
    let prepare = || async { e.prepare(4, &opts, host.access(4, None).await.unwrap()) };
    assert!(prepare().await);
    assert!(!prepare().await);
    let mut peer = timeout(Duration::from_secs(2), Peer::accept(&listener, true))
        .await
        .unwrap();
    let file = e.open(&host, 1, 0, description(32)).await.unwrap();
    assert_eq!(e.active_requests(), 0);
    assert_eq!(
        (e.snapshot().file_requests, e.snapshot().dispatched_bytes),
        (0, 0)
    );
    assert!(!prepare().await);
    let serve = async {
        let r = peer.batch(1).await;
        peer.respond(r[0].id, vec![5; 32]).await;
    };
    let data = timeout(Duration::from_secs(2), async {
        tokio::join!(file.read(0, 32), serve).0
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(data, vec![5; 32]);
    assert!(!prepare().await);
    let s = e.snapshot();
    assert_eq!((s.media_connections, s.probes, s.file_requests), (1, 1, 1));
}

#[tokio::test]
async fn unclaimed_preparation_expires_and_never_starts_during_cooldown_or_on_fallback() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (e, host) = local(listener.local_addr().unwrap());
    let opts = host.config().await.unwrap();
    let access = || host.access(4, None);
    assert!(!e.prepare(4, &opts[1..], access().await.unwrap()));
    assert!(e.prepare(4, &opts, access().await.unwrap()));
    let mut peer = Peer::accept(&listener, true).await;
    tokio::time::pause();
    tokio::time::advance(crate::balance::IDLE).await;
    tokio::task::yield_now().await;
    tokio::time::resume();
    assert!(
        timeout(Duration::from_secs(1), peer.requests())
            .await
            .unwrap()
            .is_none()
    );
    e.hub.net.observed(Error::Wait(10));
    assert!(!e.prepare(4, &opts, access().await.unwrap()));
    let s = e.snapshot();
    assert_eq!((s.probes, s.file_requests, s.active_sessions), (1, 0, 0));
}

#[tokio::test]
async fn cancelling_the_first_read_interrupts_an_unfinished_preparation() {
    use tokio::io::AsyncReadExt;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (e, host) = local(listener.local_addr().unwrap());
    assert!(e.prepare(
        4,
        &host.config().await.unwrap(),
        host.access(4, None).await.unwrap()
    ));
    let (mut silent, _) = listener.accept().await.unwrap();
    let file = e.open(&host, 1, 0, description(32)).await.unwrap();
    let mut read = Box::pin(file.read(0, 32));
    assert!(futures_util::poll!(&mut read).is_pending());
    drop(read);
    let mut bytes = Vec::new();
    timeout(Duration::from_millis(500), silent.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(e.active_requests(), 0);
    assert_eq!(e.snapshot().probes, 1);
    assert_eq!(e.snapshot().file_requests, 0);
}

#[tokio::test]
async fn start_window_depends_on_the_remaining_media_and_respects_both_caps() {
    let large = 16 << 20;
    for (size, offset, links, requests, slots, depth, admitted) in [
        (large - 1, 0, 8, 128, 1, 4, 4),
        (large, 0, 8, 128, 4, 8, 32),
        (large, PART as u64, 8, 128, 1, 4, 4),
        (large, 0, 2, 128, 2, 4, 8),
        (large, 0, 4, 7, 4, 2, 7),
    ] {
        let mut config = Config::new(1, None);
        config.max_sessions = links;
        config.max_requests = requests;
        let e = Engine::new(config, guard()).unwrap();
        let host = Local("127.0.0.1:1".parse().unwrap());
        let f = e.open(&host, 1, 0, description(size)).await.unwrap();
        // Poll one batch without running the sockets: no success or timeout
        // feedback can influence the initial allocation.
        let mut reads = Box::pin(tokio::task::unconstrained(try_join_all(
            (0..40).map(|n| f.read(offset + n * PART as u64, PART)),
        )));
        assert!(futures_util::poll!(&mut reads).is_pending());
        let s = e.snapshot();
        assert_eq!(
            (s.peak_dc_slots, s.peak_on_link, e.active_requests()),
            (slots, depth, admitted)
        );
        drop(reads);
        assert_eq!(e.active_requests(), 0);
    }
}

#[tokio::test]
async fn a_sparse_checkpoint_with_a_hole_at_zero_does_not_launch_four_links() {
    let e = Engine::new(Config::new(1, None), guard()).unwrap();
    let host = Local("127.0.0.1:1".parse().unwrap());
    let f = e.open(&host, 1, 0, description(1 << 30)).await.unwrap();
    let mut read = Box::pin(f.read_pending(0, PART, PART as u64));
    assert!(futures_util::poll!(&mut read).is_pending());
    assert_eq!(e.window_bytes(), 4 * PART);
}

#[tokio::test]
async fn failed_migration_wakes_original_waiters_and_duplicate_jobs_cannot_close_them() {
    let (e, host) = local("127.0.0.1:1".parse().unwrap());
    let f = e.open(&host, 1, 10, description(32)).await.unwrap();
    assert!(matches!(
        e.open(&host, 1, 10, description(32)).await,
        Err(Error::Host("duplicate_job"))
    ));
    let v = f.current.borrow().clone();
    let mut slots = Vec::new();
    for i in 0..4 {
        slots.push(e.hub.grant(1, Zone::Media(4), i, 10, true).await.unwrap());
    }
    let waiting = e.hub.grant(1, Zone::Media(4), 4, 10, true);
    tokio::pin!(waiting);
    assert!(futures_util::poll!(&mut waiting).is_pending());
    assert_eq!(f.change(&v, Change::Move(5)).await, Err(Error::Route));
    assert!(Arc::ptr_eq(&f.current.borrow(), &v));
    slots.pop();
    let lease = timeout(Duration::from_millis(250), waiting)
        .await
        .unwrap()
        .unwrap();
    drop((lease, slots, f));
    assert_eq!(e.active_requests(), 0);
    assert!(e.open(&host, 1, 0, description(32)).await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn slow_cdn_hashes_obey_the_gate_without_occupying_a_network_slot() {
    let (e, host) = local("127.0.0.1:1".parse().unwrap());
    let file = e.open(&host, 3, 0, description(32)).await.unwrap();
    let mut v = (**file.current.borrow()).clone();
    let plan = Plan {
        route: Route {
            zone: Zone::Cdn(203),
            endpoints: vec![],
        },
        trust: Trust::Cdn(Arc::default()),
    };
    let redirect = tl::types::upload::FileCdnRedirect {
        dc_id: 203,
        file_token: vec![91],
        encryption_key: (0..32).collect(),
        encryption_iv: (0..16).collect(),
        file_hashes: vec![],
    };
    v.cdn = Some(Arc::new(Cdn::new(plan, redirect, 32).unwrap()));
    let lease = e.hub.grant(3, Zone::Media(4), 0, 0, true).await.unwrap();
    e.hub.net.observed(Error::Wait(5));
    let blob =
        hex::decode("bddd4ec9b55560cbc9f76107b61e30b9e4d3c90ed79d13b4638b0d0741179fd3").unwrap();
    let start = tokio::time::Instant::now();
    let verifying = file.accept_bytes(lease, &v, 0, blob);
    tokio::pin!(verifying);
    assert!(futures_util::poll!(&mut verifying).is_pending());
    assert_eq!(e.active_requests(), 0);
    assert_eq!(e.snapshot().cdn_parts, 0);
    assert!(matches!(verifying.await,Ok(Answer::Bytes(b)) if b==(0..32).collect::<Vec<u8>>()));
    assert!(start.elapsed() >= Duration::from_secs(14));
    assert_eq!(e.snapshot().cdn_parts, 1);
}

#[tokio::test]
async fn recover_aggregated_checkpoint_layouts_after_ack_and_validate_short_tail() {
    for n in [1usize, 2, 4] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (e, host) = local(listener.local_addr().unwrap());
        let total = n * PART + 53;
        let file = e
            .open(&host, 1, 0, description(total as u64))
            .await
            .unwrap();
        let expected: Vec<_> = (0..total)
            .map(|i| (i.wrapping_mul(19) % 251) as u8)
            .collect();
        let data = expected.clone();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(&listener, true).await;
            let original = peer.batch(n).await;
            let last = peer.ack_and_disconnect(&original).await;
            let mut peer = Peer::accept(&listener, true).await;
            peer.continue_after(last);
            let reads = peer.batch(n).await;
            assert_eq!(reads, original);
            for r in reads.into_iter().rev() {
                peer.respond(
                    r.id,
                    data[r.offset as usize..r.offset as usize + PART].to_vec(),
                )
                .await;
            }
            let tail = peer.requests().await.unwrap().pop().unwrap();
            assert_eq!(tail.offset, n as u64 * PART as u64);
            peer.respond(tail.id, data[n * PART..].to_vec()).await;
        });
        let mut bytes = timeout(Duration::from_secs(5), file.read(0, n * PART))
            .await
            .unwrap()
            .unwrap();
        bytes.extend(file.read((n * PART) as u64, 53).await.unwrap());
        assert_eq!(Sha256::digest(&bytes), Sha256::digest(&expected));
        assert_eq!(bytes, expected);
        assert_eq!(file.fetched(), total as u64);
        assert_eq!(file.retries(), 0);
        assert_eq!(e.snapshot().socket_reconnects, 1);
        assert_eq!(e.snapshot().session_replays, n as u64);
        assert_eq!(e.active_requests(), 0);
        server.await.unwrap();
    }
}
#[tokio::test]
async fn aggregated_read_accepts_short_last_piece_only_at_eof() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (e, host) = local(listener.local_addr().unwrap());
    let n = 2 * PART + 53;
    let file = e
        .open(&host, 8, 0, description((PART + n) as u64))
        .await
        .unwrap();
    assert_eq!(file.read(0, n).await, Err(Error::InvalidFile));
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(&listener, true).await;
        let parts = peer.batch(3).await;
        for (i, part) in parts.iter().enumerate().rev() {
            assert_eq!(part.offset, ((i + 1) * PART) as u64);
            peer.respond(part.id, vec![i as u8; if i == 2 { 53 } else { PART }])
                .await;
        }
    });
    let data = timeout(Duration::from_secs(4), file.read(PART as u64, n))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(data, [vec![0; PART], vec![1; PART], vec![2; 53]].concat());
    server.await.unwrap();
    assert_eq!(file.fetched(), n as u64);
    assert_eq!(e.active_requests(), 0);
    assert_eq!(e.snapshot().file_requests, 3);
}

#[test]
fn unrelated_failures_never_consume_one_anothers_budgets() {
    let mut r = Recovery::default();
    assert_eq!(r.reupload(&[]), Err(Error::Token));
    assert_eq!(r.reupload(&[0; 4097]), Err(Error::Token));
    for i in 0..7 {
        if i < 3 {
            r.reupload(&[1]).unwrap();
        }
        if i == 2 || i == 6 {
            assert_eq!(r.retry(Error::KeyExpired), Ok(Duration::ZERO));
            assert_eq!(r.retry(Error::LinkClosed), Ok(Duration::ZERO));
        }
        assert_eq!(r.retry(Error::Server), Ok(Duration::from_secs(1 << i)));
    }
    for e in [
        Error::KeyExpired,
        Error::LinkClosed,
        Error::Server,
        Error::Cancelled,
        Error::Limit(60),
    ] {
        assert_eq!(r.retry(e), Err(e));
    }
    assert_eq!(r.reupload(&[1]), Err(Error::Token));
}
#[tokio::test]
async fn reject_short_nonterminal_parts_and_changed_media() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (e, host) = local(listener.local_addr().unwrap());
    let f = e.open(&host, 1, 0, description(PART as u64)).await.unwrap();
    let v = f.current.borrow().clone();
    assert_eq!(
        f.change(&v, Change::Refresh).await,
        Err(Error::Host("media_changed"))
    );
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(&listener, true).await;
        let r = peer.requests().await.unwrap().pop().unwrap();
        peer.respond(r.id, vec![1; 44]).await;
    });
    assert_eq!(f.read(0, PART).await, Err(Error::InvalidFile));
    assert_eq!(e.snapshot().data_errors, 1);
    assert_eq!(f.fetched(), 0);
    assert_eq!(e.active_requests(), 0);
    server.await.unwrap();
}
