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

fn assert_accounting(e: &Engine, expected: usize) {
    let s = e.hub.state.lock().unwrap();
    let r = &s.regions[&Zone::Media(4)];
    let counts = (r.balance.count(), r.balance.in_flight(), r.admitted.len());
    let owned = r.admitted.values().all(|t| r.balance.owns(t.slot));
    drop(s);
    assert_eq!(counts, (8, expected, expected));
    assert!(owned);
}

#[tokio::test]
async fn four_real_timeouts_replay_only_the_affected_links_and_leave_the_tail_alive() {
    timeout(Duration::from_secs(16), async {
        let e = engine();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut tasks = JoinSet::new();
        let (_, mut peers, reads) = occupy(&e, &listener, &mut tasks).await;
        // 0..4 are silent, 4..7 finish. An ACK on the last link leaves
        // its RPC unfinished while the first four receive deadlines fire.
        peers[7].ack(reads[7].id).await;
        for i in 4..7 {
            peers[i].respond(reads[i].id, vec![i as u8; PART]).await;
        }
        for _ in 4..7 {
            tasks.join_next().await.unwrap().unwrap();
        }
        assert_accounting(&e, 5);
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
        assert_accounting(&e, 5);
        peers[7].respond(reads[7].id, vec![7; PART]).await;
        for (peer, r) in &mut restored {
            peer.respond(r.id, vec![(r.offset / PART as u64) as u8; PART])
                .await;
        }
        while let Some(task) = tasks.join_next().await {
            task.unwrap();
        }
        assert_accounting(&e, 0);
        let s = e.snapshot();
        assert_eq!(
            (
                s.receive_timeouts,
                s.socket_reconnects,
                s.session_replays,
                s.session_rehomes
            ),
            (4, 4, 4, 0)
        );
        assert_eq!(s.slow_rotations, 0);
        assert_eq!(
            (s.part_retries, s.unhandled_disconnects, s.data_errors),
            (0, 0, 0)
        );
    })
    .await
    .expect("recovery stalled");
}

#[tokio::test]
async fn a_fast_direct_reply_replaces_only_the_stalled_stream_and_reuses_its_permits() {
    timeout(Duration::from_secs(24), async {
        let e = engine();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut tasks = JoinSet::new();
        let (plan, mut peers, mut reads) = occupy(&e, &listener, &mut tasks).await;
        for i in 8..=32 {
            send(&e, &plan, &mut tasks, i).await;
            let r = single(&mut peers[i % 8]).await;
            assert_eq!(r.offset, (i * PART) as u64);
            reads.push(r);
        }
        let generations = || {
            let state = e.hub.state.lock().unwrap();
            let mut workers = [0; 8];
            for (id, socket) in &state.sockets {
                workers[id.index] = socket.generation;
            }
            workers
        };
        let before = generations();
        // Reply to slot zero's fifth request to disarm its receive timeout.
        // The four earlier writes are still waiting on the same live stream.
        peers[0].respond(reads[32].id, vec![32; PART]).await;
        for (i, r) in reads.iter().enumerate().filter(|(i, _)| i % 8 != 0) {
            peers[i % 8].respond(r.id, vec![i as u8; PART]).await;
        }
        for _ in 0..reads.len() - 4 {
            tasks.join_next().await.unwrap().unwrap();
        }
        assert_accounting(&e, 4);
        let capacity = e.window_bytes();

        // Advance only between completed TCP operations. The passage of time
        // alone must not rotate a worker until a healthy peer returns data.
        tokio::time::pause();
        advance(Duration::from_secs(8)).await;
        tokio::time::resume();
        assert_eq!(generations(), before);
        assert_eq!(e.snapshot().slow_rotations, 0);
        send(&e, &plan, &mut tasks, 33).await;
        let fast = single(&mut peers[1]).await;
        assert_eq!(fast.session, reads[1].session);
        assert_eq!(fast.offset, (33 * PART) as u64);
        peers[1].respond(fast.id, vec![33; PART]).await;
        tasks.join_next().await.unwrap().unwrap();

        let mut new = Peer::accept(&listener, true).await;
        let reissued = new.batch(4).await;
        assert_eq!(e.snapshot().slow_rotations, 1);
        let after = generations();
        assert_ne!(before[0], after[0]);
        assert_eq!(&before[1..], &after[1..]);
        assert_eq!(e.window_bytes(), capacity);
        assert_accounting(&e, 4);
        for (i, r) in (0..32).step_by(8).zip(reissued) {
            assert_ne!(r.session, reads[i].session);
            assert_eq!(r.offset, reads[i].offset);
            new.respond(r.id, vec![i as u8; PART]).await;
        }
        while let Some(task) = tasks.join_next().await {
            task.unwrap();
        }
        assert_accounting(&e, 0);
        let s = e.snapshot();
        assert_eq!(
            (s.session_rehomes, s.receive_timeouts, s.file_requests),
            (4, 0, 38)
        );
        assert_eq!(
            (s.socket_reconnects, s.session_replays, s.part_retries),
            (0, 0, 0)
        );
    })
    .await
    .expect("the stalled stream did not rotate");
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
        assert_accounting(&e, 16);
        let (stale, old, slot) = handed.link.unwrap();
        assert_eq!(slot.index, 7);
        {
            let waiter = e.hub.grant(2, Zone::Media(4), 0, 1, true);
            tokio::pin!(waiter);
            assert!(futures_util::poll!(&mut waiter).is_pending());
            e.hub.state.lock().unwrap().retire(plan.route.zone, slot);
            e.hub.retired.notify_waiters();
            // No yield here. No admission gap precedes polling the new worker.
            assert_accounting(&e, 16);
            assert!(futures_util::poll!(&mut waiter).is_pending());
        }
        let mut new = Peer::accept(&listener, true).await;
        let moved = single(&mut new).await;
        assert_eq!(moved.offset, reads[7].offset);
        assert_ne!(moved.session, reads[7].session);
        for _ in 0..4 {
            e.hub.timeout(stale, old);
        }
        assert_accounting(&e, 16);
        assert!(matches!(answer,Ok(Answer::Bytes(v)) if v==vec![15;PART]));
        assert!(handed.finish());
        assert_accounting(&e, 15);
        new.respond(moved.id, vec![7; PART]).await;
        for i in (0..15).rev().filter(|i| *i != 7) {
            peers[i % 8].respond(reads[i].id, vec![i as u8; PART]).await;
        }
        while let Some(task) = tasks.join_next().await {
            task.unwrap();
        }
        assert_accounting(&e, 0);
        let stats = e.snapshot();
        assert_eq!(stats.session_rehomes, 1);
        assert_eq!(stats.file_requests, 17);
    })
    .await
    .expect("handoff stalled");
}
