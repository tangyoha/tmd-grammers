use super::*;
mod rehome;
mod saturation;
use crate::{
    ledger::Call,
    loopback::{Peer, location, plan, seed},
    policy::tests::{guard, stoppable},
};
use std::time::Duration;
use tokio::{
    net::TcpListener,
    sync::mpsc,
    task::yield_now,
    time::{advance, timeout},
};

fn engine() -> Engine {
    Engine::new(Config::new(1, None), guard()).unwrap()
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
fn hold(e: &Engine, zone: Zone, index: usize, tag: [u8; 8]) -> mpsc::UnboundedReceiver<Call> {
    let (link, calls) = Link::held_replies();
    let socket = Socket {
        link,
        generation: e.hub.next(),
        usage: HashMap::new(),
        idle: None,
    };
    let mut state = e.hub.state.lock().unwrap();
    state.sockets.insert(Physical { zone, index, tag }, socket);
    calls
}
#[tokio::test]
async fn a_rejected_login_stops_the_account_when_a_file_gets_the_answer() {
    let e = Engine::new(Config::new(1, None), stoppable(Duration::ZERO)).unwrap();
    let plan = plan("127.0.0.1:1".parse().unwrap());
    let mut calls = hold(&e, plan.route.zone, 0, plan.tag());
    let mut lease = e.hub.grant(1, plan.route.zone, 0, 0, true).await.unwrap();
    let (result, _) = tokio::join!(
        lease.call(&plan, || ReadPart::source(location(), 0)),
        async {
            let reply = calls.recv().await.unwrap().reply;
            reply.send(Err(Error::AuthorizationLost)).ok()
        }
    );
    assert!(matches!(result, Err(Error::AuthorizationLost)));
    assert_eq!(e.hub.net.ready(), Err(Error::AuthorizationLost));
}
#[tokio::test(start_paused = true)]
async fn only_the_first_link_of_a_media_dc_outlives_an_idle_source() {
    let e = engine();
    let (media, regular) = (Zone::Media(4), Zone::Regular(4));
    let mut peers = Vec::new();
    for (zone, index) in [(media, 0), (media, 1), (regular, 0)] {
        peers.push(hold(&e, zone, index, [0; 8]));
    }
    for zone in [media, regular] {
        assert!(e.hub.grant(1, zone, 0, 0, true).await.unwrap().finish());
    }
    let open = || {
        let state = e.hub.state.lock().unwrap();
        let mut ids: Vec<_> = state.sockets.keys().map(|p| (p.zone, p.index)).collect();
        ids.sort();
        ids
    };
    yield_now().await;
    assert_eq!(open().len(), 3);
    advance(IDLE).await;
    yield_now().await;
    assert_eq!(open(), [(media, 0)]);
    // The same DC with a replaced login.
    e.hub.warm(&plan("127.0.0.1:1".parse().unwrap()));
    assert_eq!(open(), [(media, 0)]);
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
async fn a_superseded_sender_cannot_reinsert_a_high_priority_queue_entry() {
    let e = engine();
    let h = &e.hub;
    let a = h.grant(1, Zone::Media(4), 0, 0, true).await.unwrap();
    let removed = h
        .grant_while((2, 100), Zone::Media(4), 0, true, || false)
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
