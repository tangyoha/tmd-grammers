//! Admission and callback races at precise scheduler boundaries.
use super::rehome::warm;
use super::*;
use crate::{authorization::Trust, ledger::Call};
use tokio::sync::mpsc::UnboundedReceiver;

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

async fn warm_full_window(e: &Engine) {
    warm(e, 4).await;
    for _ in 0..16 {
        let n = e.window_bytes() / PART;
        if n == 128 {
            break;
        }
        for lease in fill(e, 4, n).await {
            assert!(lease.finish());
        }
    }
    assert_eq!(e.window_bytes(), 128 * PART);
}

fn slot(lease: &Lease) -> Slot {
    lease.hub.state.lock().unwrap().regions[&lease.dc].admitted[&lease.request.unwrap()].slot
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
    warm_full_window(&e).await;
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
    warm_full_window(&e).await;
    let mut leases = fill(&e, 4, 128).await;
    let replacement = {
        let mut state = e.hub.state.lock().unwrap();
        let r = &state.regions[&Zone::Media(4)];
        let before: Vec<_> = r.admitted.iter().map(|(&id, t)| (id, t.slot)).collect();
        let old = before[3].1;
        assert_eq!(old.index, 3);
        state.retire(Zone::Media(4), old);
        let r = &state.regions[&Zone::Media(4)];
        let new = r.admitted[&before[3].0].slot;
        assert_eq!(new.index, old.index);
        assert_ne!(new.generation, old.generation);
        assert!(!r.balance.owns(old));
        assert!(r.balance.owns(new));
        let mut counts = [0; 8];
        for (id, slot) in before {
            let current = r.admitted[&id].slot;
            assert_eq!(current, if slot == old { new } else { slot });
            counts[current.index] += 1;
        }
        assert_eq!(counts, [16; 8]);
        assert_eq!(r.balance.in_flight(), 128);
        assert_eq!(r.balance.capacity(), 128 * PART);
        new
    };
    e.hub.retired.notify_waiters();
    let other = e.hub.grant(5, Zone::Media(4), 0, 0, true);
    tokio::pin!(other);
    assert!(futures_util::poll!(&mut other).is_pending());
    // Cancelling one displaced request frees exactly its slot on the new generation.
    drop(leases.remove(3));
    assert_eq!(e.active_requests(), 127);
    let admitted = timeout(Duration::from_millis(1), other)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(e.active_requests(), 128);
    assert_eq!(slot(&admitted), replacement);
    drop((leases, admitted));
    assert_eq!(e.active_requests(), 0);
    assert_eq!(e.snapshot().peak_in_flight_bytes, 128 * PART as u64);
}

fn hold(e: &Engine, plan: &Plan, index: usize) -> (Physical, u64, UnboundedReceiver<Call>) {
    let id = Physical {
        zone: plan.route.zone,
        index,
        tag: plan.tag(),
    };
    let (link, rx) = Link::held_replies();
    let generation = e.hub.next();
    let previous = e.hub.state.lock().unwrap().sockets.insert(
        id,
        Socket {
            link,
            generation,
            usage: HashMap::new(),
            idle: None,
        },
    );
    assert!(previous.is_none());
    (id, generation, rx)
}

#[tokio::test(start_paused = true)]
async fn stale_direct_callbacks_cannot_finish_a_reissue_or_penalize_its_worker() {
    let e = engine();
    // Keep the pool below its ceiling so a stale timeout would suppress growth.
    for lease in fill(&e, 4, 4).await {
        assert!(lease.finish());
    }
    let mut leases = fill(&e, 4, 2).await;
    let mut moved = leases.pop().unwrap();
    let plan = plan("127.0.0.1:1".parse().unwrap());
    let dc = plan.route.zone;
    let old = slot(&moved);
    assert_eq!(old.index, 1);
    let (id, generation, mut first) = hold(&e, &plan, old.index);
    let offset = PART as u64;
    {
        let call = moved.call(&plan, || ReadPart::source(location(), offset));
        tokio::pin!(call);
        assert!(futures_util::poll!(&mut call).is_pending());
        let stale = first.try_recv().unwrap();
        e.hub.state.lock().unwrap().retire(dc, old);
        e.hub.retired.notify_waiters();
        assert!(first.is_closed());
        let (_, _, mut next) = hold(&e, &plan, old.index);
        // A valid RPC races the retirement before its receiver has been repolled.
        assert!(stale.reply.send(Ok(Answer::Bytes(vec![99; PART]))).is_ok());
        assert!(futures_util::poll!(&mut call).is_pending());
        let current = next.try_recv().unwrap();
        assert!(matches!(current.query, ReadPart::Original(q) if q.offset == offset as i64));
        e.hub.timeout(id, generation);
        assert_eq!(e.active_requests(), 2);
        assert!(current.reply.send(Ok(Answer::Bytes(vec![4; PART]))).is_ok());
        assert!(matches!(call.await, Ok(Answer::Bytes(data)) if data == vec![4; PART]));
    }
    assert!(moved.finish());
    drop(leases);
    assert_eq!(e.snapshot().session_rehomes, 1);
    assert_eq!(e.active_requests(), 0);
    // After the rotation cooldown one good round should earn a third worker.
    advance(Duration::from_secs(8)).await;
    for lease in fill(&e, 4, 6).await {
        assert!(lease.finish());
    }
    assert_eq!(e.hub.state.lock().unwrap().regions[&dc].balance.count(), 3);
}

#[tokio::test(start_paused = true)]
async fn a_rotation_cannot_reset_the_budget_after_transport_replays() {
    let e = engine();
    let mut lease = fill(&e, 4, 1).await.pop().unwrap();
    let old = slot(&lease);
    let plan = plan("127.0.0.1:1".parse().unwrap());
    let dc = plan.route.zone;
    let (_, _, mut first) = hold(&e, &plan, old.index);
    {
        let call = lease.call(&plan, || ReadPart::source(location(), 0));
        tokio::pin!(call);
        assert!(futures_util::poll!(&mut call).is_pending());
        let stale = first.try_recv().unwrap();
        let f = stale.flight.unwrap();
        let stream = Arc::new(());
        for _ in 0..=crate::ledger::MAX_REPLAYS {
            f.sent(Instant::now(), &stream);
        }
        e.hub.state.lock().unwrap().retire(dc, old);
        e.hub.retired.notify_waiters();
        let (_, _, mut next) = hold(&e, &plan, old.index);
        assert!(matches!(
            futures_util::poll!(&mut call),
            std::task::Poll::Ready(Err(Error::RetryBudget))
        ));
        assert!(next.try_recv().is_err());
        assert_eq!(e.active_requests(), 1);
    }
    drop(lease);
    assert_eq!(e.active_requests(), 0);
    assert_eq!(e.snapshot().session_rehomes, 0);
}

#[tokio::test(start_paused = true)]
async fn shared_cdn_timeouts_leave_both_origins_and_their_replies_intact() {
    let e = engine();
    warm(&e, 4).await;
    warm(&e, 3).await;
    let mut a = fill(&e, 4, 8).await;
    let mut b = fill(&e, 3, 8).await;
    let mut first = a.pop().unwrap();
    let mut second = b.pop().unwrap();
    let mut plan = plan("127.0.0.1:1".parse().unwrap());
    plan.route.zone = Zone::Cdn(203);
    plan.trust = Trust::Cdn(Arc::default());
    let (tail, generation, mut at7) = hold(&e, &plan, 7);
    {
        let x = first.call(&plan, || ReadPart::cdn(vec![4], 7 * PART as u64));
        let y = second.call(&plan, || ReadPart::cdn(vec![3], 7 * PART as u64));
        tokio::pin!(x, y);
        assert!(futures_util::poll!(&mut x).is_pending());
        assert!(futures_util::poll!(&mut y).is_pending());
        let from4 = at7.try_recv().unwrap();
        let from3 = at7.try_recv().unwrap();
        assert!(from4.flight.is_none() && from3.flight.is_none());
        assert!(matches!(from4.query, ReadPart::Cdn(q) if q.file_token == [4]));
        assert!(matches!(from3.query, ReadPart::Cdn(q) if q.file_token == [3]));
        for _ in 0..4 {
            e.hub.timeout(tail, generation);
        }
        {
            let s = e.hub.state.lock().unwrap();
            let usage = &s.sockets[&tail].usage;
            assert_eq!(usage.len(), 2);
            for dc in [Zone::Media(4), Zone::Media(3)] {
                let r = &s.regions[&dc];
                assert_eq!(r.balance.count(), 8);
                let slot = r.admitted.values().last().unwrap().slot;
                assert_eq!(slot.index, 7);
                assert_eq!(usage[&Origin { dc, slot }], 1);
            }
        }
        assert!(from4.reply.send(Ok(Answer::Bytes(vec![4; PART]))).is_ok());
        assert!(from3.reply.send(Ok(Answer::Bytes(vec![3; PART]))).is_ok());
        assert!(matches!(x.await, Ok(Answer::Bytes(data)) if data == vec![4; PART]));
        assert!(matches!(y.await, Ok(Answer::Bytes(data)) if data == vec![3; PART]));
    }
    assert!(first.finish());
    assert!(second.finish());
    drop((a, b));
    let stats = e.snapshot();
    assert_eq!((stats.slow_rotations, stats.session_rehomes), (0, 0));
    assert_eq!(e.active_requests(), 0);
    assert!(!at7.is_closed());
    advance(Duration::from_secs(15)).await;
    yield_now().await;
    assert!(at7.is_closed());
}
