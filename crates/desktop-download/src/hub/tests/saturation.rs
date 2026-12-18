//! Admission and callback races at precise scheduler boundaries.
use super::rehome::warm;
use super::*;
use crate::authorization::Trust;

async fn fill(e: &Engine, dc: i32, n: usize) -> Vec<Lease> {
    let mut reads = Vec::new();
    for i in 0..n {
        reads.push(
            e.hub
                .grant(dc as u64, Zone::Media(dc), (i * PART) as u64, 0, true)
                .await
                .unwrap(),
        );
    }
    reads
}
fn precharge(e: &Engine, n: usize) {
    let mut s = e.hub.state.lock().unwrap();
    let r = s.regions.get_mut(&Zone::Media(4)).unwrap();
    let slot = r.admitted.values().next().unwrap().slot;
    for _ in 0..n {
        assert_eq!(r.balance.timed_out(slot, Instant::now()), None);
    }
}

#[tokio::test(start_paused = true)]
async fn regular_fallback_does_not_cap_the_media_route_for_the_same_dc() {
    let e = engine();
    for i in 0..16 {
        assert!(
            e.hub
                .grant(1, Zone::Regular(4), i * PART as u64, 0, true)
                .await
                .unwrap()
                .finish()
        );
    }
    warm(&e, 4).await;
    let s = e.hub.state.lock().unwrap();
    assert_eq!(s.regions[&Zone::Regular(4)].balance.count(), 1);
    assert_eq!(s.regions[&Zone::Media(4)].balance.count(), 8);
}

#[tokio::test(start_paused = true)]
async fn a_busy_dc_cannot_reclaim_the_last_credit_ahead_of_a_waiting_dc() {
    let mut config = Config::new(1, None);
    config.max_requests = 1;
    let e = Engine::new(config, guard()).unwrap();
    let initial = fill(&e, 4, 1).await;
    let busy = e.hub.grant(4, Zone::Media(4), PART as u64, 0, true);
    let other = e.hub.grant(3, Zone::Media(3), 0, 0, true);
    tokio::pin!(busy, other);
    assert!(futures_util::poll!(&mut busy).is_pending());
    assert!(futures_util::poll!(&mut other).is_pending());
    drop(initial);
    assert!(futures_util::poll!(&mut busy).is_pending());
    drop(
        timeout(Duration::from_millis(1), other)
            .await
            .unwrap()
            .unwrap(),
    );
    drop(
        timeout(Duration::from_millis(1), busy)
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(e.active_requests(), 0);
}

#[tokio::test(start_paused = true)]
async fn default_full_window_counts_all_source_dcs_and_releases_on_cancel() {
    let e = engine();
    warm(&e, 4).await;
    for _ in 0..16 {
        let n = e.window_bytes() / PART;
        if n == 128 {
            break;
        }
        for lease in fill(&e, 4, n).await {
            assert!(lease.finish());
        }
    }
    assert_eq!(e.window_bytes(), 128 * PART);
    let mut main = fill(&e, 4, 127).await;
    let other = fill(&e, 3, 1).await;
    assert_eq!(e.active_requests(), 128);
    let more = e.hub.grant(6, Zone::Media(3), PART as u64, 0, true);
    tokio::pin!(more);
    assert!(futures_util::poll!(&mut more).is_pending());
    drop(main.pop());
    let admitted = timeout(Duration::from_millis(1), more)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(e.active_requests(), 128);
    assert_eq!(e.snapshot().peak_in_flight_bytes, 128 * PART as u64);
    drop((admitted, other, main));
    assert_eq!(e.active_requests(), 0);
}

#[tokio::test(start_paused = true)]
async fn retire_with_all_eight_windows_at_sixteen_preserves_every_permit() {
    let e = engine();
    warm(&e, 4).await;
    for _ in 0..16 {
        let n = e.window_bytes() / PART;
        if n == 128 {
            break;
        }
        for lease in fill(&e, 4, n).await {
            assert!(lease.finish());
        }
    }
    assert_eq!(e.window_bytes(), 128 * PART);
    let mut leases = fill(&e, 4, 128).await;
    precharge(&e, 3);
    {
        let mut state = e.hub.state.lock().unwrap();
        let r = state.regions.get_mut(&Zone::Media(4)).unwrap();
        let mut before = [0; 8];
        for t in r.admitted.values() {
            before[t.slot.index] += 1;
        }
        assert_eq!(before, [16; 8]);
        let slot = r.admitted.values().next().unwrap().slot;
        let last = r.balance.timed_out(slot, Instant::now()).unwrap();
        state.retire(Zone::Media(4), last);
        let r = &state.regions[&Zone::Media(4)];
        let mut after = [0; 7];
        for t in r.admitted.values() {
            after[t.slot.index] += 1;
        }
        assert_eq!(after, [19, 19, 18, 18, 18, 18, 18]);
        assert_eq!(r.balance.in_flight(), 128);
        assert_eq!(r.balance.capacity(), 112 * PART);
    }
    let other = e.hub.grant(5, Zone::Media(4), 0, 0, true);
    tokio::pin!(other);
    assert!(futures_util::poll!(&mut other).is_pending());
    // Drop the 16 displaced requests, now all 7 survivors are exactly full.
    for i in (7..128).step_by(8).rev() {
        drop(leases.remove(i));
    }
    assert_eq!(e.active_requests(), 112);
    assert!(futures_util::poll!(&mut other).is_pending());
    drop(leases.pop());
    let admitted = timeout(Duration::from_millis(1), other)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(e.active_requests(), 112);
    drop((leases, admitted));
    assert_eq!(e.active_requests(), 0);
    assert_eq!(e.snapshot().peak_in_flight_bytes, 128 * PART as u64);
}

#[tokio::test(start_paused = true)]
async fn shared_cdn_discards_a_retired_reply_and_keeps_the_other_origin_alive() {
    let e = engine();
    warm(&e, 4).await;
    warm(&e, 3).await;
    let mut a = fill(&e, 4, 8).await;
    let mut b = fill(&e, 3, 8).await;
    let mut moved = a.pop().unwrap();
    let mut kept = b.pop().unwrap();
    let mut plan = plan("127.0.0.1:1".parse().unwrap());
    plan.route.zone = Zone::Cdn(203);
    plan.trust = Trust::Cdn(Arc::default());
    let hold = |index| {
        let id = Physical {
            zone: plan.route.zone,
            index,
            tag: plan.tag(),
        };
        let (link, rx) = Link::held_replies();
        let generation = e.hub.next();
        e.hub.state.lock().unwrap().sockets.insert(
            id,
            Socket {
                link,
                generation,
                usage: HashMap::new(),
                idle: None,
            },
        );
        (id, generation, rx)
    };
    let (tail, gen7, mut at7) = hold(7);
    let (_, _, mut at0) = hold(0);
    {
        let x = moved.call(&plan, || ReadPart::cdn(vec![4], 7 * PART as u64));
        let y = kept.call(&plan, || ReadPart::cdn(vec![3], 7 * PART as u64));
        tokio::pin!(x, y);
        assert!(futures_util::poll!(&mut x).is_pending());
        assert!(futures_util::poll!(&mut y).is_pending());
        let stale = at7.try_recv().unwrap();
        let live = at7.try_recv().unwrap();
        precharge(&e, 3);
        e.hub.timeout(tail, gen7);
        {
            let s = e.hub.state.lock().unwrap();
            assert_eq!(s.regions[&Zone::Media(4)].balance.count(), 7);
            assert_eq!(s.regions[&Zone::Media(3)].balance.count(), 8);
            let usage = &s.sockets[&tail].usage;
            assert_eq!(usage.len(), 1);
            assert_eq!(usage.keys().next().unwrap().dc, Zone::Media(3));
        }
        // A valid but late RPC arrives before its receiver has been repolled.
        assert!(stale.reply.send(Ok(Answer::Bytes(vec![99; PART]))).is_ok());
        assert!(live.reply.send(Ok(Answer::Bytes(vec![3; PART]))).is_ok());
        assert!(futures_util::poll!(&mut x).is_pending());
        let current = at0.try_recv().unwrap();
        assert!(
            matches!(current.query,ReadPart::Cdn(q) if q.file_token==[4] && q.offset==7*PART as i64)
        );
        assert!(current.reply.send(Ok(Answer::Bytes(vec![4; PART]))).is_ok());
        assert!(matches!(x.await,Ok(Answer::Bytes(data)) if data==vec![4;PART]));
        assert!(matches!(y.await,Ok(Answer::Bytes(data)) if data==vec![3;PART]));
    }
    assert!(moved.finish());
    assert!(kept.finish());
    drop((a, b));
    assert_eq!(e.snapshot().session_rehomes, 1);
    assert_eq!(e.active_requests(), 0);
    assert!(!at7.is_closed());
    advance(Duration::from_secs(15)).await;
    yield_now().await;
    assert!(at7.is_closed());
    assert!(at0.is_closed());
}
