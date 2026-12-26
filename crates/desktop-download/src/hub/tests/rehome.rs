//! Exercise the real encrypted stream, including the timeout callback.
//! Only the warm-up successes are simulated to make socket order explicit.
use super::*;
use crate::loopback::Request;
use tokio::task::JoinSet;

pub(super) async fn warm(e: &Engine, dc: i32) {
    for _ in 0..32 {
        if e.hub
            .state
            .lock()
            .unwrap()
            .regions
            .get(&Zone::Media(dc))
            .is_some_and(|r| r.balance.count() == 8)
        {
            e.hub.close(100, None);
            return;
        }
        let mut wave = Vec::new();
        let n = e
            .hub
            .state
            .lock()
            .unwrap()
            .regions
            .get(&Zone::Media(dc))
            .map_or(4, |r| (r.balance.capacity() / PART).min(8));
        for i in 0..n {
            wave.push(
                e.hub
                    .grant(100, Zone::Media(dc), (i * PART) as u64, 0, true)
                    .await
                    .unwrap(),
            );
        }
        for lease in wave {
            assert!(lease.finish());
        }
    }
    panic!("failed to warm the source");
}

async fn send(e: &Engine, plan: &Plan, tasks: &mut JoinSet<()>, i: usize) {
    let offset = (i * PART) as u64;
    let mut lease = e
        .hub
        .grant(1, plan.route.zone, offset, 0, true)
        .await
        .unwrap();
    let plan = plan.clone();
    tasks.spawn(async move {
        let answer = lease
            .call(&plan, || ReadPart::source(location(), offset))
            .await
            .unwrap();
        assert!(matches!(answer,Answer::Bytes(v) if v==vec![i as u8;PART]));
        assert!(lease.finish());
    });
}

async fn single(peer: &mut Peer) -> Request {
    let mut reads = peer.requests().await.unwrap();
    assert_eq!(reads.len(), 1);
    reads.pop().unwrap()
}

async fn occupy(
    e: &Engine,
    listener: &TcpListener,
    tasks: &mut JoinSet<()>,
) -> (Plan, Vec<Peer>, Vec<Request>) {
    warm(e, 4).await;
    let plan = plan(listener.local_addr().unwrap());
    seed(&e.hub.keys, &plan);
    let mut peers = Vec::new();
    let mut requests = Vec::new();
    for i in 0..8 {
        send(e, &plan, tasks, i).await;
        let mut peer = Peer::accept(listener, true).await;
        let r = single(&mut peer).await;
        assert_eq!(r.offset, (i * PART) as u64);
        peers.push(peer);
        requests.push(r);
    }
    assert_eq!(e.active_requests(), 8);
    assert_eq!(e.snapshot().active_sessions, 8);
    (plan, peers, requests)
}

fn assert_accounting(e: &Engine, sessions: usize, expected: usize) {
    let s = e.hub.state.lock().unwrap();
    let r = &s.regions[&Zone::Media(4)];
    assert_eq!(r.balance.count(), sessions);
    assert_eq!(r.balance.in_flight(), expected);
    assert_eq!(r.admitted.len(), expected);
    assert!(r.admitted.values().all(|t| r.balance.owns(t.slot)));
}

#[tokio::test]
async fn four_real_timeouts_shrink_eight_live_links_without_losing_the_acknowledged_tail() {
    timeout(Duration::from_secs(16), async {
        let e = engine();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut tasks = JoinSet::new();
        let (_, mut peers, reads) = occupy(&e, &listener, &mut tasks).await;
        // 0..4 are silent, 4..7 finish. An ACK on the last link leaves
        // its RPC unfinished while the first four receive deadlines fire.
        for i in 4..7 {
            peers[i].respond(reads[i].id, vec![i as u8; PART]).await;
        }
        for _ in 4..7 {
            tasks.join_next().await.unwrap().unwrap();
        }
        assert_accounting(&e, 8, 5);
        tokio::time::sleep(Duration::from_millis(900)).await;
        peers[7].ack(reads[7].id).await;
        let mut seen = HashSet::new();
        let mut restored = Vec::new();
        for _ in 0..4 {
            let mut peer = Peer::accept(&listener, true).await;
            let r = single(&mut peer).await;
            assert!(
                reads[..4].contains(&r),
                "connection replay changed the request"
            );
            assert!(seen.insert(r.offset));
            restored.push((peer, r));
        }
        // Slot 4 is the lowest-index free session. Only the retired slot's
        // request gets a new session. The other four keep their message ids.
        let migrated = single(&mut peers[4]).await;
        assert_eq!(migrated.session, reads[4].session);
        assert_ne!(migrated.session, reads[7].session);
        assert_eq!(migrated.offset, reads[7].offset);
        assert_accounting(&e, 7, 5);
        peers[4].respond(migrated.id, vec![7; PART]).await;
        for (peer, r) in &mut restored {
            peer.respond(r.id, vec![(r.offset / PART as u64) as u8; PART])
                .await;
        }
        while let Some(task) = tasks.join_next().await {
            task.unwrap();
        }
        assert_accounting(&e, 7, 0);
        let s = e.snapshot();
        assert_eq!(
            (
                s.receive_timeouts,
                s.socket_reconnects,
                s.session_replays,
                s.session_rehomes
            ),
            (4, 4, 4, 1)
        );
        assert_eq!(
            (s.part_retries, s.unhandled_disconnects, s.data_errors),
            (0, 0, 0)
        );
    })
    .await
    .expect("recovery stalled");
}

#[tokio::test]
async fn retiring_a_full_link_preserves_admission_and_already_delivered_bytes() {
    timeout(Duration::from_secs(10), async {
        let mut config = Config::new(1, None);
        config.max_requests = 16;
        let e = Engine::new(config, guard()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut tasks = JoinSet::new();
        let (plan, mut peers, mut reads) = occupy(&e, &listener, &mut tasks).await;
        for i in 8..15 {
            send(&e, &plan, &mut tasks, i).await;
            reads.push(single(&mut peers[i - 8]).await);
        }
        let offset = (15 * PART) as u64;
        let mut handed = e
            .hub
            .grant(1, plan.route.zone, offset, 0, true)
            .await
            .unwrap();
        let (answer, _) = tokio::join!(
            handed.call(&plan, || ReadPart::source(location(), offset)),
            async {
                let r = single(&mut peers[7]).await;
                assert_eq!(r.offset, offset);
                peers[7].respond(r.id, vec![15; PART]).await;
            }
        );
        assert_accounting(&e, 8, 16);
        let physical = |index| {
            let s = e.hub.state.lock().unwrap();
            let (&id, p) = s.sockets.iter().find(|(id, _)| id.index == index).unwrap();
            (id, p.generation)
        };
        let (source, generation) = physical(0);
        let (stale, old) = physical(7);
        {
            let waiter = e.hub.grant(2, Zone::Media(4), 0, 1, true);
            tokio::pin!(waiter);
            assert!(futures_util::poll!(&mut waiter).is_pending());
            for _ in 0..4 {
                e.hub.timeout(source, generation);
            }
            // No yield here. There is no admission gap while the displaced
            // read hasn't yet been polled on the surviving worker.
            assert_accounting(&e, 7, 16);
            assert!(futures_util::poll!(&mut waiter).is_pending());
            for _ in 0..4 {
                e.hub.timeout(stale, old);
            }
            assert_accounting(&e, 7, 16);
        }
        assert!(matches!(answer,Ok(Answer::Bytes(v)) if v==vec![15;PART]));
        assert!(handed.finish());
        assert_accounting(&e, 7, 15);
        let moved = single(&mut peers[0]).await;
        assert_eq!(moved.offset, reads[7].offset);
        assert_eq!(moved.session, reads[0].session);
        peers[0].respond(moved.id, vec![7; PART]).await;
        for i in (0..15).rev().filter(|i| *i != 7) {
            peers[i % 8].respond(reads[i].id, vec![i as u8; PART]).await;
        }
        while let Some(task) = tasks.join_next().await {
            task.unwrap();
        }
        assert_accounting(&e, 7, 0);
        let stats = e.snapshot();
        assert_eq!(stats.session_rehomes, 1);
        assert_eq!(stats.file_requests, 17);
    })
    .await
    .expect("handoff stalled");
}
