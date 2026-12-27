use super::*;
mod rehome;
mod saturation;
use crate::{
    loopback::{Peer, location, plan, seed},
    policy::tests::guard,
};
use std::time::Duration;
use tokio::{
    net::TcpListener,
    task::yield_now,
    time::{advance, timeout},
};

fn engine() -> Engine {
    Engine::new(Config::new(1, None), guard()).unwrap()
}

#[tokio::test]
async fn reimport_with_the_same_key_discards_the_prepared_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut p = plan(listener.local_addr().unwrap());
    let e = engine();
    seed(&e.hub.keys, &p);
    assert!(e.hub.prepare(&p));
    timeout(Duration::from_secs(4), async {
        let mut old = Peer::accept(&listener, true).await;
        let crate::authorization::Trust::Account { version, .. } = &mut p.trust else {
            unreachable!()
        };
        *version += 1;
        seed(&e.hub.keys, &p);
        let mut lease = e.hub.grant(1, p.route.zone, 0, 0, true).await.unwrap();
        let serve = async {
            assert!(old.requests().await.is_none());
            let mut new = Peer::accept(&listener, true).await;
            let request = new.batch(1).await;
            new.respond(request[0].id, vec![8; PART]).await;
        };
        let read = lease.call(&p, || ReadPart::source(location(), 0));
        let (answer, ()) = tokio::join!(read, serve);
        assert!(matches!(answer.unwrap(), Answer::Bytes(v) if v == vec![8; PART]));
        assert!(lease.finish());
    })
    .await
    .unwrap();
    let s = e.snapshot();
    assert_eq!((s.probes, s.file_requests), (2, 1));
}

#[tokio::test]
async fn two_jobs_share_one_link_cancelling_one_does_not_kill_the_other() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plan = plan(listener.local_addr().unwrap());
    let e = engine();
    seed(&e.hub.keys, &plan);
    let (ready, signal) = tokio::sync::oneshot::channel();
    let (go, wait) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(&listener, true).await;
        let mut requests = peer.requests().await.unwrap();
        while requests.len() < 2 {
            requests.extend(peer.requests().await.unwrap());
        }
        ready.send(()).unwrap();
        wait.await.unwrap();
        requests.sort_by_key(|r| r.offset);
        let a = &requests[0];
        let b = &requests[1];
        assert_eq!(a.session, b.session);
        peer.respond(a.id, vec![1; PART]).await;
        peer.respond(b.id, vec![2; PART]).await;
        let c = peer.requests().await.unwrap().pop().unwrap();
        assert_eq!(b.session, c.session);
        peer.respond(c.id, vec![3; PART]).await;
    });
    let task = |id: u64| {
        let hub = e.hub.clone();
        let p = plan.clone();
        tokio::spawn(async move {
            let offset = (id - 1) * PART as u64;
            let mut g = hub.grant(id, p.route.zone, offset, 0, true).await.unwrap();
            let reply = g
                .call(&p, || ReadPart::source(location(), offset))
                .await
                .unwrap();
            assert!(g.finish());
            assert!(matches!(reply,Answer::Bytes(v) if v==vec![id as u8;PART]));
        })
    };
    let a = task(1);
    let b = task(2);
    timeout(Duration::from_secs(4), signal)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(e.active_requests(), 2);
    a.abort();
    let _ = a.await;
    e.hub.close(1, None);
    assert_eq!(e.active_requests(), 1);
    go.send(()).unwrap();
    timeout(Duration::from_secs(4), b).await.unwrap().unwrap();
    timeout(Duration::from_secs(4), task(3))
        .await
        .unwrap()
        .unwrap();
    server.await.unwrap();
    assert_eq!(e.active_requests(), 0);
    let s = e.snapshot();
    assert_eq!(s.media_connections, 1);
    assert_eq!(s.session_replays, 0);
}

#[tokio::test(start_paused = true)]
async fn virtual_day_crosses_batches_pauses_and_reaps_without_leaking_permits() {
    let e = engine();
    let hub = &e.hub;
    let start = Instant::now();
    for batch in 1..=1440 {
        let mut grants = vec![];
        // Every existing session must earn its own three successes before growth.
        let capacity = hub
            .state
            .lock()
            .unwrap()
            .regions
            .get(&Zone::Media(4))
            .map_or(4, |r| r.balance.capacity() / PART);
        for offset in 0..capacity as u64 {
            grants.push(
                hub.grant(batch, Zone::Media(4), offset * PART as u64, 0, true)
                    .await
                    .unwrap(),
            );
        }
        let separate = hub.grant(batch, Zone::Media(3), 0, 0, true).await.unwrap();
        if batch % 24 == 0 {
            hub.net.observed(Error::Wait(3));
            advance(Duration::from_secs(3)).await;
        }
        if batch % 10 == 0 {
            grants.pop();
        }
        for g in grants {
            assert!(g.finish());
        }
        drop(separate);
        hub.close(batch, None);
        assert_eq!(e.active_requests(), 0);
        advance(Duration::from_secs(14)).await;
        yield_now().await;
        assert!(
            hub.state.lock().unwrap().regions[&Zone::Media(4)]
                .balance
                .idle_deadline()
                .is_some()
        );
        advance(Duration::from_secs(1)).await;
        yield_now().await;
        assert!(
            hub.state.lock().unwrap().regions[&Zone::Media(4)]
                .balance
                .idle_deadline()
                .is_none()
        );
        let next = start + Duration::from_secs(batch * 60);
        advance(next - Instant::now()).await;
        yield_now().await;
    }
    assert_eq!(start.elapsed(), Duration::from_secs(86400));
    assert_eq!(e.snapshot().flood_waits, 60);
    assert_eq!(
        hub.state.lock().unwrap().regions[&Zone::Media(4)]
            .balance
            .count(),
        8
    );
}
#[tokio::test(start_paused = true)]
async fn cancelled_capacity_waiters_never_block_another_job() {
    let mut config = Config::new(1, None);
    config.max_requests = 1;
    let e = Engine::new(config, guard()).unwrap();
    let a = e.hub.grant(1, Zone::Regular(4), 0, 0, true).await.unwrap();
    let waiting = e.hub.grant(2, Zone::Regular(4), 0, 0, true);
    assert!(timeout(Duration::from_millis(50), waiting).await.is_err());
    let different = e.hub.grant(3, Zone::Media(2), 0, 0, true);
    assert!(timeout(Duration::from_millis(50), different).await.is_err());
    assert_eq!(e.active_requests(), 1);
    drop(a);
    let b = e
        .hub
        .grant(1, Zone::Regular(4), PART as u64, 0, true)
        .await
        .unwrap();
    assert!(b.finish());
    assert_eq!(e.active_requests(), 0);
}

#[tokio::test(start_paused = true)]
async fn large_start_only_applies_to_fresh_media_demand() {
    for (zone, fresh) in [
        (Zone::Regular(4), true),
        (Zone::Cdn(203), true),
        (Zone::Media(4), false),
    ] {
        let e = engine();
        let _lease = e
            .hub
            .grant_while((1, 0), zone, 0, fresh, true, || true)
            .await
            .unwrap();
        assert_eq!(e.window_bytes(), 4 * PART);
    }
}

#[tokio::test(start_paused = true)]
async fn a_slow_handshake_keeps_every_starting_session() {
    let e = engine();
    let mut reads = Vec::new();
    for i in 0..32 {
        let offset = i * PART as u64;
        reads.push(
            e.hub
                .grant_while((1, 0), Zone::Media(4), offset, true, true, || true)
                .await
                .unwrap(),
        );
    }
    advance(Duration::from_secs(12)).await;
    for read in reads {
        assert!(read.finish());
    }
    assert_eq!(e.window_bytes(), 32 * PART);
}

#[tokio::test(start_paused = true)]
async fn a_superseded_sender_cannot_reinsert_a_high_priority_queue_entry() {
    let e = engine();
    let h = &e.hub;
    let a = h.grant(1, Zone::Media(4), 0, 0, true).await.unwrap();
    let removed = h
        .grant_while((2, 100), Zone::Media(4), 0, true, true, || false)
        .await;
    assert!(matches!(removed, Err(Error::Moved)));
    let b = timeout(
        Duration::from_millis(5),
        h.grant(3, Zone::Media(4), 0, 0, true),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(e.active_requests(), 2);
    drop((a, b));
}
