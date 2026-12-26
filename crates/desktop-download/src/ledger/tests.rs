use super::*;

#[tokio::test]
async fn cancelled_late_limit_still_allows_sibling_delivery_in_same_container() {
    let (mut l, t, net) = setup();
    let a = add(&mut l);
    let b = add(&mut l);
    l.send(&t, &net).unwrap();
    let ia = l.work[0].stamp.unwrap().id;
    let ib = l.work[1].stamp.unwrap().id;
    drop(a);
    l.prune();
    let id = (grammers_mtproto::envelope::seconds() << 32) + 1;
    let s = |n: i64| Stamp {
        id: id + 4 * n,
        seq: 1,
    };
    let events = vec![
        packet::Inbound {
            stamp: s(1),
            event: Event::Rpc(ia, Err(Error::Limit(60))),
        },
        packet::Inbound {
            stamp: s(2),
            event: response(ib),
        },
    ];
    assert_eq!(l.apply(s(3), 17, events, &net), Err(Error::Limit(60)));
    assert!(b.await.unwrap().is_ok());
    assert!(l.control.ack.contains(&s(2).id));
    assert_eq!(net.stats.snapshot().flood_waits, 1);
}

#[tokio::test(start_paused = true)]
async fn reject_unrelated_notifications_and_correct_standalone_state_salt() {
    let (mut l, t, net) = setup();
    let _done = add(&mut l);
    l.send(&t, &net).unwrap();
    tokio::time::advance(WAIT + Duration::from_secs(1)).await;
    l.send(&t, &net).unwrap();
    let check = *l.control.states.keys().next().unwrap();
    let seq = l.control.recent[&check];
    incoming(
        &mut l,
        1,
        Event::Bad {
            target: check,
            seq: seq + 1,
            code: 48,
            salt: Some(42),
        },
        &net,
    )
    .unwrap();
    assert_ne!(l.session.salt, 42);
    incoming(
        &mut l,
        2,
        Event::Bad {
            target: check,
            seq,
            code: 48,
            salt: Some(42),
        },
        &net,
    )
    .unwrap();
    assert_eq!(l.session.salt, 42);
    assert!(l.send(&t, &net).unwrap().is_some());
    assert_eq!(net.stats.snapshot().state_requests, 2);
}
#[tokio::test]
async fn history_rollover_waits_until_after_the_inner_messages() {
    let (mut l, t, net) = setup();
    let done = add(&mut l);
    l.send(&t, &net).unwrap();
    let request = l.work[0].stamp.unwrap().id;
    let base = (grammers_mtproto::envelope::seconds() << 32) + 1;
    for i in 1..=HISTORY as i64 {
        l.control.seen.insert(base + 4 * i);
    }
    let outer = Stamp {
        id: base + 20000,
        seq: 0,
    };
    let inner = Stamp { id: base, seq: 1 };
    let v = vec![packet::Inbound {
        stamp: inner,
        event: response(request),
    }];
    assert_eq!(l.apply(outer, 0, v, &net), Ok(1));
    assert!(done.await.unwrap().is_ok());
    assert_eq!(l.control.seen.len(), HISTORY);
    assert_eq!(net.stats.snapshot().session_resets, 0);
}
use crate::policy::tests::test_net;
use grammers_crypto::AuthKey;

fn setup() -> (Ledger, Temp, std::sync::Arc<Net>) {
    (
        Ledger::new(Session::new(12, 0).unwrap(), vec![]),
        Temp::testing(AuthKey::from_bytes([7; 256])),
        test_net(),
    )
}
fn add(l: &mut Ledger) -> oneshot::Receiver<Result<Answer>> {
    let (reply, rx) = oneshot::channel();
    l.push(Call {
        query: ReadPart::cdn(vec![0; 16], 0),
        reply,
        flight: None,
    });
    rx
}
fn incoming(l: &mut Ledger, n: i64, e: Event, net: &Net) -> Result<usize> {
    let stamp = Stamp {
        id: (grammers_mtproto::envelope::seconds() << 32) + 1 + n * 4,
        seq: 1,
    };
    l.apply(stamp, 12, vec![packet::Inbound { stamp, event: e }], net)
}
fn response(id: i64) -> Event {
    Event::Rpc(
        id,
        Ok(
            tl::enums::upload::CdnFile::File(tl::types::upload::CdnFile { bytes: vec![7; 3] })
                .to_bytes(),
        ),
    )
}
#[tokio::test(start_paused = true)]
async fn queued_replays_and_protocol_errors_cannot_trigger_a_rotation() {
    use crate::balance::Balance;
    let (mut l, t, net) = setup();
    let mut b = Balance::new(2);
    b.start_large(8);
    let start = Instant::now();
    let mut jobs = BTreeMap::new();
    let mut keep = Vec::new();
    for i in 0..8 {
        let mut ticket = b.reserve(start, 0).unwrap();
        if ticket.slot.index == 0 {
            keep.push(add(&mut l));
            let f = Arc::new(Flight::default());
            l.work.back_mut().unwrap().call.flight = Some(f.clone());
            ticket.flight = Some(f);
        }
        jobs.insert(i, ticket);
    }
    let wire = Arc::new(());
    let frame = l.send(&t, &net).unwrap().unwrap();
    l.written(&frame, start, &wire);
    let stamp = l.work[0].stamp.unwrap();
    let tick = Duration::from_millis(250);
    let at = start + Duration::from_secs(8);
    assert_eq!(b.stalled(&jobs, at, 0), Some(jobs[&0].slot));
    incoming(&mut l, 1, Event::All(vec![stamp.id], vec![1]), &net).unwrap();
    assert!(l.work[0].due);
    assert_eq!(b.stalled(&jobs, at + tick, 0), None);
    let resend = l.send(&t, &net).unwrap().unwrap();
    l.written(&resend, at + tick, &wire);
    let end = at + WAIT;
    assert_eq!(b.stalled(&jobs, end, 0), Some(jobs[&0].slot));
    incoming(
        &mut l,
        2,
        Event::Bad {
            target: stamp.id,
            seq: stamp.seq,
            code: 20,
            salt: None,
        },
        &net,
    )
    .unwrap();
    assert!(matches!(
        keep.remove(0).await.unwrap(),
        Err(Error::Protocol)
    ));
    assert_eq!(b.stalled(&jobs, end + tick, 0), None);
}

#[tokio::test(start_paused = true)]
async fn ack_followed_by_eof_reuses_inner_stamp_and_completes_once() {
    let (mut l, t, net) = setup();
    let mut done = add(&mut l);
    l.send(&t, &net).unwrap().unwrap();
    let stamp = l.work[0].stamp.unwrap();
    incoming(&mut l, 0, Event::Ack(vec![stamp.id]), &net).unwrap();
    assert!(done.try_recv().is_err());
    let session = l.session.id();
    l.connected();
    l.send(&t, &net).unwrap().unwrap();
    assert_eq!(l.session.id(), session);
    assert_eq!(l.work[0].stamp, Some(stamp));
    assert_eq!(net.stats.snapshot().session_replays, 1);
    assert_eq!(incoming(&mut l, 1, response(stamp.id), &net), Ok(1));
    assert!(matches!(done.await.unwrap(),Ok(Answer::Bytes(b)) if b==[7;3]));
    assert_eq!(incoming(&mut l, 1, response(stamp.id), &net), Ok(0));
    assert_eq!(incoming(&mut l, 2, response(stamp.id), &net), Ok(0));
    assert!(!l.busy());
    tokio::time::advance(WAIT).await;
    assert!(!l.send(&t, &net).unwrap().unwrap().expect);
}
#[tokio::test(start_paused = true)]
async fn query_after_ten_seconds_and_detailed_info_recover_the_right_request() {
    let (mut l, t, net) = setup();
    let _done = add(&mut l);
    l.send(&t, &net).unwrap();
    let request = l.work[0].stamp.unwrap();
    tokio::time::advance(WAIT).await;
    assert!(l.send(&t, &net).unwrap().is_none());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(l.send(&t, &net).unwrap().unwrap().expect);
    let check = *l.control.states.keys().next().unwrap();
    incoming(&mut l, 1, Event::State(check, vec![2]), &net).unwrap();
    assert!(l.work[0].due);
    l.send(&t, &net).unwrap();
    assert_eq!(l.work[0].stamp, Some(request));
    incoming(&mut l, 2, Event::Detail(Some(request.id), 101), &net).unwrap();
    assert!(l.work[0].ack);
    assert!(l.control.ask.contains(&101));
    let current = *l.control.seen.last().unwrap();
    incoming(&mut l, 3, Event::Detail(None, current), &net).unwrap();
    assert!(l.control.ack.contains(&current));
    assert_eq!(
        incoming(&mut l, 4, Event::All(vec![request.id], vec![]), &net),
        Err(Error::Protocol)
    );
}
#[tokio::test]
async fn clock_rollback_rejects_old_results_and_unrelated_salt() {
    let (mut l, t, net) = setup();
    l.session = Session::new(12, 300).unwrap();
    let mut done = add(&mut l);
    l.send(&t, &net).unwrap();
    let old = l.work[0].stamp.unwrap();
    incoming(
        &mut l,
        0,
        Event::Bad {
            target: 99,
            seq: old.seq,
            code: 48,
            salt: Some(999),
        },
        &net,
    )
    .unwrap();
    assert_eq!(l.session.salt, 12);
    incoming(
        &mut l,
        1,
        Event::Bad {
            target: old.id,
            seq: old.seq,
            code: 17,
            salt: None,
        },
        &net,
    )
    .unwrap();
    l.send(&t, &net).unwrap();
    let new = l.work[0].stamp.unwrap();
    assert!(new.id < old.id && new.seq > old.seq);
    assert!(l.control.stale.contains(&old.id));
    incoming(
        &mut l,
        8,
        Event::Bad {
            target: old.id,
            seq: old.seq,
            code: 48,
            salt: Some(789),
        },
        &net,
    )
    .unwrap();
    assert_eq!(l.session.salt, 12);
    incoming(&mut l, 9, Event::Ack(vec![old.id]), &net).unwrap();
    assert!(!l.work[0].ack);
    incoming(&mut l, 2, response(old.id), &net).unwrap();
    assert!(done.try_recv().is_err());
    incoming(
        &mut l,
        3,
        Event::Bad {
            target: new.id,
            seq: new.seq,
            code: 48,
            salt: Some(701),
        },
        &net,
    )
    .unwrap();
    assert_eq!(l.session.salt, 701);
    l.send(&t, &net).unwrap();
    incoming(&mut l, 4, response(new.id), &net).unwrap();
    assert!(done.await.unwrap().is_ok());
}
#[tokio::test]
async fn bad_ping_preserves_siblings_and_a_rejected_outer_is_retired_once() {
    let (mut l, t, net) = setup();
    l.connected();
    let _a = add(&mut l);
    let _b = add(&mut l);
    l.send(&t, &net).unwrap();
    let ping = l.control.ping.unwrap().0;
    let (&group, g) = l.control.groups.first_key_value().unwrap();
    let seq = g.seq;
    let reject = |target, seq, salt| Event::Bad {
        target,
        seq,
        code: 48,
        salt: Some(salt),
    };
    incoming(&mut l, 1, reject(ping.id, ping.seq, 9), &net).unwrap();
    assert_eq!(l.control.groups[&group].ids.len(), 2);
    incoming(&mut l, 2, reject(group, seq, 16), &net).unwrap();
    assert!(l.work.iter().all(|p| p.due && p.fixes == 1));
    assert_eq!(l.session.salt, 16);
    incoming(&mut l, 3, reject(group, seq, 77), &net).unwrap();
    assert!(l.work.iter().all(|p| p.fixes == 1));
    assert_eq!(l.session.salt, 16);
    l.send(&t, &net).unwrap();
    let outer = *l.control.groups.keys().last().unwrap();
    incoming(&mut l, 4, Event::Ack(vec![outer]), &net).unwrap();
    assert!(l.work.iter().all(|p| p.ack));
    assert!(!l.control.groups.contains_key(&outer));
}

#[tokio::test(start_paused = true)]
async fn reordered_time_does_not_drop_state_query_for_surviving_sibling() {
    let (mut l, t, net) = setup();
    let _a = add(&mut l);
    let _b = add(&mut l);
    l.send(&t, &net).unwrap();
    let old = l.work[0].stamp.unwrap();
    let sibling = l.work[1].stamp.unwrap();
    tokio::time::advance(WAIT + Duration::from_secs(1)).await;
    l.send(&t, &net).unwrap();
    let check = *l.control.states.keys().next().unwrap();
    let seq = l.control.recent[&check];
    incoming(
        &mut l,
        1,
        Event::Bad {
            target: old.id,
            seq: old.seq,
            code: 17,
            salt: None,
        },
        &net,
    )
    .unwrap();
    assert!(l.work[0].stamp.is_none());
    assert_eq!(l.work[1].stamp, Some(sibling));
    assert_eq!(l.control.states[&check].ids.len(), 2);
    incoming(&mut l, 2, Event::State(check, vec![2, 4]), &net).unwrap();
    assert!(l.work[1].ack && !l.work[1].due);
    incoming(
        &mut l,
        3,
        Event::Bad {
            target: check,
            seq,
            code: 48,
            salt: Some(45),
        },
        &net,
    )
    .unwrap();
    assert_ne!(l.session.salt, 45);
}

#[tokio::test]
async fn rejected_pings_cannot_recorrect_forever() {
    let (mut l, t, net) = setup();
    l.connected();
    let _done = add(&mut l);
    for n in 0..=MAX_CORRECTIONS {
        l.send(&t, &net).unwrap().unwrap();
        let ping = l.control.ping.unwrap().0;
        let result = incoming(
            &mut l,
            n as i64,
            Event::Bad {
                target: ping.id,
                seq: ping.seq,
                code: 48,
                salt: Some(99),
            },
            &net,
        );
        if n == MAX_CORRECTIONS {
            assert_eq!(result, Err(Error::RetryBudget));
        } else {
            result.unwrap();
            assert!(l.control.stale.contains(&ping.id));
            assert!(l.control.send_ping);
        }
    }
}
#[tokio::test]
async fn reset_reissues_all_batches_and_omits_cancelled_requests() {
    let (mut l, t, net) = setup();
    let mut pending = Vec::new();
    for _ in 0..18 {
        let (reply, rx) = oneshot::channel();
        pending.push(rx);
        l.push(Call {
            query: ReadPart::cdn(vec![1; 6300], 0),
            reply,
            flight: None,
        });
    }
    pending.pop();
    while l.send(&t, &net).unwrap().is_some() {}
    assert_eq!(l.work.len(), 17);
    assert_eq!(l.control.groups.len(), 2);
    let was = l.session.id();
    let ids: Vec<_> = l.work.iter().map(|p| p.stamp.unwrap()).collect();
    incoming(
        &mut l,
        0,
        Event::Bad {
            target: ids[1].id,
            seq: ids[1].seq,
            code: 33,
            salt: None,
        },
        &net,
    )
    .unwrap();
    assert_ne!(was, l.session.id());
    pending.pop();
    while l.send(&t, &net).unwrap().is_some() {}
    assert_eq!(net.stats.snapshot().session_replays, 16);
    assert_eq!(l.control.groups.len(), 2);
    assert!(l.work.iter().all(|p| !ids.contains(&p.stamp.unwrap())));
}
#[tokio::test]
async fn a_split_container_cannot_bypass_a_rate_or_pause() {
    let (mut l, t, _) = setup();
    let mut config = crate::Config::new(1, None);
    config.rate = Some(1);
    let net = Net::new(config, crate::policy::tests::guard()).unwrap();
    let _a = add(&mut l);
    let _b = add(&mut l);
    assert!(l.send(&t, &net).unwrap().is_some());
    assert!(l.send(&t, &net).unwrap().is_none());
    net.observed(Error::Limit(60));
    l.connected();
    assert!(l.send(&t, &net).unwrap().is_none());
    assert_eq!(net.stats.snapshot().file_requests, 1);
}

#[tokio::test(start_paused = true)]
async fn pause_between_rate_grant_and_send_schedules_a_precise_wakeup() {
    use std::sync::{Arc, atomic::AtomicBool};
    struct Racing(AtomicBool, Instant, tokio::sync::Notify);
    impl crate::policy::Guard for Racing {
        fn stopped(&self) -> &tokio::sync::Notify {
            &self.2
        }
        fn status(&self) -> Result<(Instant, u64)> {
            if self.0.swap(true, Relaxed) {
                Ok((self.1, 1))
            } else {
                Ok((Instant::now(), 0))
            }
        }
        fn pause(&self, _: u32) {
            unreachable!()
        }
        fn limit(&self, _: u32) {
            unreachable!()
        }
        fn authorization_lost(&self) {
            unreachable!()
        }
    }
    let delay = Duration::from_secs(3);
    let wake = Instant::now() + delay;
    let net = Net::new(
        crate::Config::new(1, None),
        Arc::new(Racing(false.into(), wake, tokio::sync::Notify::new())),
    )
    .unwrap();
    let (mut ledger, temp, _) = setup();
    let _reply = add(&mut ledger);
    assert!(ledger.send(&temp, &net).unwrap().is_none());
    assert_eq!(ledger.deadline(), Some(wake));
    assert_eq!(net.stats.snapshot().file_requests, 0);
    tokio::time::advance(delay).await;
    assert!(ledger.send(&temp, &net).unwrap().is_some());
    assert_eq!(net.stats.snapshot().file_requests, 1);
}
