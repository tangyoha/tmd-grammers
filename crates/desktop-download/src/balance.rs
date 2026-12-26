//! One owner per source DC. Network reconnects never allocate logical sessions.
use crate::{MAX_SESSIONS, PART, WINDOW};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::time::Instant;

mod flight;
pub(crate) use flight::Flight;

pub(crate) const IDLE: Duration = Duration::from_secs(15);
const SLOW: Duration = Duration::from_secs(8);
const INITIAL: usize = 4 * PART;
const LARGE_SESSIONS: usize = 4;
const LARGE_INITIAL: usize = 8 * PART;
const MAX: usize = PART * WINDOW;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) struct Slot {
    pub index: usize,
    pub generation: u64,
}

#[derive(Debug)]
pub(crate) struct Ticket {
    pub slot: Slot,
    pub since: Instant,
    pub depth: usize,
    pub pause: u64,
    pub flight: Option<Arc<Flight>>,
    migrated: bool,
}

#[derive(Debug)]
struct Session {
    slot: Slot,
    outstanding: usize,
    limit: usize,
    good: u8,
    last_fast: Option<Instant>,
}

/// One ticket owns one permit. Replacing a slow stream changes its generation
/// without transferring capacity to a healthy session.
pub(crate) struct Balance {
    live: Vec<Session>,
    maximum: usize,
    large_started: bool,
    next_generation: u64,
    timeouts: u8,
    last_rotation: Option<Instant>,
    last_scan: Option<Instant>,
    idle_since: Option<Instant>,
}

impl Balance {
    pub fn new(maximum: usize) -> Self {
        let mut result = Self {
            live: Vec::with_capacity(MAX_SESSIONS),
            maximum: maximum.clamp(1, MAX_SESSIONS),
            large_started: false,
            next_generation: 0,
            timeouts: 0,
            last_rotation: None,
            last_scan: None,
            idle_since: None,
        };
        result.append();
        result
    }

    /// One launch per active period, even if several files share this DC.
    /// Never undo a retirement or reduce a window learned from actual reads.
    pub fn start_large(&mut self, requests: usize) {
        if self.large_started || self.last_rotation.is_some() || self.timeouts > 0 {
            return;
        }
        self.large_started = true;
        let count = LARGE_SESSIONS.min(self.maximum).min(requests);
        while self.count() < count {
            self.append();
        }
        if count == LARGE_SESSIONS && self.count() == count {
            for session in &mut self.live {
                session.limit = session.limit.max(LARGE_INITIAL);
            }
        }
    }

    fn append(&mut self) {
        let slot = Slot {
            index: self.live.len(),
            generation: self.next_generation,
        };
        self.next_generation += 1;
        self.live.push(Session {
            slot,
            outstanding: 0,
            limit: INITIAL,
            good: 0,
            last_fast: None,
        });
    }

    pub fn count(&self) -> usize {
        self.live.len()
    }
    pub fn in_flight(&self) -> usize {
        self.live.iter().map(|s| s.outstanding / PART).sum()
    }
    pub fn capacity(&self) -> usize {
        self.live.iter().map(|s| s.limit).sum()
    }
    pub fn has_room(&self) -> bool {
        self.live.iter().any(|s| s.outstanding + PART <= s.limit)
    }
    pub fn owns(&self, slot: Slot) -> bool {
        self.live.get(slot.index).is_some_and(|s| s.slot == slot)
    }

    pub fn reserve(&mut self, now: Instant, pause: u64) -> Option<Ticket> {
        let selected = self
            .live
            .iter_mut()
            .filter(|s| s.outstanding + PART <= s.limit)
            .min_by_key(|s| s.outstanding)?;
        selected.outstanding += PART;
        self.idle_since = None;
        Some(Ticket {
            slot: selected.slot,
            since: now,
            depth: selected.outstanding,
            pause,
            migrated: false,
            flight: None,
        })
    }

    /// Success, cancellation and redirection all release capacity. Only an
    /// undelayed, fast direct read permits inspecting peers for stalls.
    pub fn finish(&mut self, t: Ticket, now: Instant, success: bool, pause: u64) -> bool {
        if !self.owns(t.slot) {
            return false;
        }
        let i = t.slot.index;
        self.live[i].outstanding -= PART;
        if self.in_flight() == 0 {
            self.idle_since = Some(now);
        }
        if !success || pause != t.pause {
            return false;
        }
        // Long local queues and transferred reads can't drive growth, but a
        // recent fast response still protects this connection from eviction.
        let fast = t.flight.as_ref().and_then(|f| f.fast_at());
        if let Some(at) = fast {
            let last = &mut self.live[i].last_fast;
            *last = Some(last.map_or(at, |t| t.max(at)));
        }
        if t.migrated
            || self.last_rotation.is_some_and(|at| t.since <= at)
            || t.depth > self.live[i].limit
        {
            return false;
        }
        if now.saturating_duration_since(t.since) >= SLOW {
            self.timed_out(t.slot);
            return false;
        }
        let session = &mut self.live[i];
        let fast = fast.is_some_and(|at| now < at + SLOW / 4);
        if t.depth == session.limit {
            session.limit = (session.limit + PART).min(MAX);
        }
        session.good = (session.good + 1).min(3);
        if self.live.iter().any(|s| s.good < 3) {
            return fast;
        }
        for s in &mut self.live {
            s.good = 0;
        }
        if self.timeouts > 0 {
            self.timeouts -= 1;
        } else if self.live.len() < self.maximum
            && self.last_rotation.is_none_or(|at| now >= at + SLOW)
        {
            self.append();
        }
        fast
    }

    /// The worker reconnects on a receive timeout. Suppress growth here, but
    /// never evict another worker for a timeout it did not cause.
    pub fn timed_out(&mut self, slot: Slot) {
        if !self.owns(slot) {
            return;
        }
        for s in &mut self.live {
            s.good = 0;
        }
        if self.live.len() > 1 {
            self.timeouts = (self.timeouts + 1).min(4);
        }
    }

    /// Called only on fresh evidence that another connection to this DC is
    /// fast. At most four bounded scans per second and one rotation per 8 s.
    pub fn stalled(
        &mut self,
        jobs: &BTreeMap<u64, Ticket>,
        now: Instant,
        pause: u64,
    ) -> Option<Slot> {
        if self.count() < 2
            || self.last_rotation.is_some_and(|at| now < at + SLOW)
            || self
                .last_scan
                .is_some_and(|at| now < at + Duration::from_millis(250))
        {
            return None;
        }
        self.last_scan = Some(now);
        self.live
            .iter()
            .filter(|s| {
                s.outstanding >= 4 * PART && s.last_fast.is_none_or(|at| now >= at + SLOW / 4)
            })
            .filter_map(|s| {
                let tickets = jobs.values().filter(|t| t.slot == s.slot);
                flight::stalled(tickets, now, pause).map(|stall| (stall, s.slot))
            })
            .min_by_key(|(stall, slot)| (stall.fourth, slot.index))
            .filter(|(stall, _)| stall.live())
            .map(|(_, slot)| slot)
    }

    pub fn rotate(&mut self, slot: Slot, now: Instant, jobs: &mut BTreeMap<u64, Ticket>) {
        debug_assert!(self.owns(slot));
        let s = &mut self.live[slot.index];
        s.slot.generation = self.next_generation;
        self.next_generation += 1;
        s.last_fast = None;
        for ticket in jobs.values_mut().filter(|t| t.slot == slot) {
            ticket.slot = s.slot;
            ticket.since = now;
            ticket.migrated = true;
            ticket.flight = ticket.flight.take().map(|old| Arc::new(old.successor()));
        }
        self.last_rotation = Some(now);
        self.timeouts = 0;
        for s in &mut self.live {
            s.good = 0;
        }
    }

    pub fn idle_deadline(&self) -> Option<Instant> {
        self.idle_since.map(|t| t + IDLE)
    }

    pub fn reap(&mut self, now: Instant) -> bool {
        if self.idle_deadline().is_none_or(|t| now < t) || self.in_flight() > 0 {
            return false;
        }
        let count = self.count();
        self.live.clear();
        self.large_started = false;
        self.timeouts = 0;
        self.last_rotation = None;
        self.last_scan = None;
        self.idle_since = None;
        for _ in 0..count {
            self.append();
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fill(b: &mut Balance, now: Instant) -> Vec<Ticket> {
        std::iter::from_fn(|| b.reserve(now, 0)).collect()
    }
    fn round(b: &mut Balance, now: Instant) {
        for t in fill(b, now) {
            assert!(!b.finish(t, now, true, 0));
        }
    }
    #[test]
    fn large_start_does_not_overrule_feedback_or_propagate_to_new_sessions() {
        let mut b = Balance::new(8);
        let now = Instant::now();
        b.start_large(128);
        assert_eq!(b.capacity(), 32 * PART);
        round(&mut b, now);
        assert_eq!((b.count(), b.capacity()), (5, 40 * PART));
        let slot = b.live[0].slot;
        for _ in 0..8 {
            b.timed_out(slot);
        }
        b.start_large(128);
        assert_eq!((b.count(), b.capacity()), (5, 40 * PART));
        assert!(b.reap(now + IDLE));
        assert_eq!(b.capacity(), 20 * PART);
        b.start_large(128);
        assert_eq!(b.capacity(), 20 * PART);
    }

    #[test]
    fn full_window_growth_least_bytes_and_saturation() {
        let now = Instant::now();
        let mut b = Balance::new(12);
        let mut parts = fill(&mut b, now);
        assert_eq!(parts.len(), 4);
        b.finish(parts.remove(0), now, true, 0);
        assert_eq!(b.capacity(), 4 * PART);
        b.finish(parts.pop().unwrap(), now, true, 0);
        assert_eq!(b.capacity(), 5 * PART);
        b.finish(parts.remove(0), now, true, 0);
        assert_eq!(b.count(), 2);
        let t = b.reserve(now, 0).unwrap();
        assert_eq!(t.slot.index, 1);
        b.finish(t, now, true, 0);
        b.finish(parts.pop().unwrap(), now, true, 0);
        for _ in 0..29 {
            round(&mut b, now);
        }
        assert_eq!(b.count(), 8);
        assert_eq!(b.capacity(), 16 << 20);
        assert_eq!(fill(&mut b, now).len(), 128);
    }
    #[test]
    fn rotation_changes_only_the_slow_generation_and_preserves_its_permits() {
        let now = Instant::now();
        let mut b = Balance::new(8);
        b.start_large(128);
        let mut jobs = batch(&mut b, now, 32);
        let first = jobs[&0].slot;
        let last = jobs[&3].slot;
        for _ in 0..4 {
            b.timed_out(first);
        }
        assert!(b.owns(first) && b.owns(last));
        b.rotate(first, now + SLOW, &mut jobs);
        assert!(!b.owns(first) && b.owns(last));
        assert_eq!((b.in_flight(), b.capacity()), (32, 32 * PART));
        b.timed_out(first);
        assert_eq!(b.timeouts, 0);
        for t in jobs.into_values() {
            assert!(b.owns(t.slot));
            assert_eq!(t.migrated, t.slot.index == first.index);
            assert!(!b.finish(t, now + SLOW * 2, true, 0));
        }
        assert_eq!((b.in_flight(), b.capacity()), (0, 32 * PART));
        assert_eq!(b.timeouts, 0);
        assert!(b.live.iter().all(|s| s.good == 0));
    }

    #[test]
    fn cancellation_flood_slow_feedback_and_idle() {
        let now = Instant::now();
        let mut b = Balance::new(2);
        for t in fill(&mut b, now) {
            b.finish(t, now + SLOW, true, 1);
        }
        assert_eq!(b.capacity(), INITIAL);
        round(&mut b, now + SLOW);
        let n = b.live[0].slot;
        let t = now + SLOW * 2;
        assert!(!b.reap(t));
        let x = b.reserve(t, 0).unwrap();
        assert!(!b.reap(t + IDLE));
        b.finish(x, t + IDLE, true, 0);
        assert_eq!(b.timeouts, 1);
        round(&mut b, t + IDLE);
        assert_eq!(b.timeouts, 0);
        assert!(b.reap(t + IDLE * 2));
        assert_eq!(b.capacity(), INITIAL * 2);
        assert!(!b.owns(n));
    }
    fn batch(b: &mut Balance, now: Instant, n: u64) -> BTreeMap<u64, Ticket> {
        (0..n)
            .map(|id| {
                let mut t = b.reserve(now, 0).unwrap();
                t.flight = Some(Arc::default());
                (id, t)
            })
            .collect()
    }

    #[test]
    fn only_successful_fast_data_can_trigger_a_scan() {
        let now = Instant::now();
        let mut b = Balance::new(1);
        let stream = Arc::new(());
        for (delay, data, ok, pause, fast) in [
            (1, false, true, 0, false),
            (1, true, false, 0, false),
            (1, true, true, 1, false),
            (4, true, true, 0, false),
            (3, true, true, 0, true),
        ] {
            let t = batch(&mut b, now, 1).remove(&0).unwrap();
            let f = t.flight.as_ref().unwrap();
            f.sent(now, &stream);
            let done = now + Duration::from_secs(delay);
            f.answered(done, data);
            assert_eq!(b.finish(t, done, ok, pause), fast);
        }
    }

    #[test]
    fn a_queued_fast_reply_protects_its_slot_but_cannot_trigger_a_scan() {
        let start = Instant::now();
        let mut b = Balance::new(4);
        b.start_large(32);
        let mut jobs = batch(&mut b, start, 17);
        let wire = Arc::new(());
        for t in jobs.values().filter(|t| t.slot.index == 0) {
            t.flight.as_ref().unwrap().sent(start, &wire);
        }
        let late = jobs.remove(&16).unwrap();
        let f = late.flight.as_ref().unwrap();
        f.sent(start + SLOW, &wire);
        let at = start + SLOW + Duration::from_millis(100);
        f.answered(at, true);
        assert!(!b.finish(late, at, true, 0));
        assert_eq!(b.stalled(&jobs, at, 0), None);
        assert_eq!(b.stalled(&jobs, at + SLOW / 4, 0), Some(jobs[&0].slot));
    }

    #[test]
    fn require_four_unanswered_writes_on_one_live_unpaused_stream() {
        let base = Instant::now();
        let mut b = Balance::new(4);
        b.start_large(32);
        let mut jobs = batch(&mut b, base, 16);
        let wire = Arc::new(());
        let mut now = base + SLOW;
        let tick = Duration::from_millis(250);
        for t in jobs.values().filter(|t| t.slot.index == 0).take(3) {
            t.flight.as_ref().unwrap().sent(base, &wire);
        }
        assert_eq!(b.stalled(&jobs, now, 0), None); // still queued
        let fourth = jobs[&12].flight.clone().unwrap();
        let other = Arc::new(());
        fourth.sent(base, &other);
        now += tick;
        assert_eq!(b.stalled(&jobs, now, 0), None);
        fourth.sent(base, &wire);
        assert_eq!(b.stalled(&jobs, now, 0), None); // scan throttle
        now += tick;
        assert_eq!(b.stalled(&jobs, now, 1), None);
        now += tick;
        assert_eq!(b.stalled(&jobs, now, 0), Some(jobs[&0].slot));
        drop(wire);
        now += tick;
        assert_eq!(b.stalled(&jobs, now, 0), None);
        for t in jobs.values().filter(|t| t.slot.index == 0) {
            t.flight.as_ref().unwrap().sent(now, &other);
        }
        let end = now + SLOW;
        assert_eq!(b.stalled(&jobs, end - tick, 0), None);
        assert_eq!(b.stalled(&jobs, end, 0), Some(jobs[&0].slot));
        fourth.answered(end, false);
        assert_eq!(b.stalled(&jobs, end + tick, 0), None);
        jobs.get_mut(&12).unwrap().flight = None;
        assert_eq!(b.stalled(&jobs, end + tick * 2, 0), None);
    }

    #[test]
    fn rank_by_fourth_write_and_protect_recent_successes_and_replacements() {
        let base = Instant::now();
        let mut b = Balance::new(4);
        b.start_large(32);
        let mut jobs = batch(&mut b, base, 16);
        let streams = [Arc::new(()), Arc::new(())];
        for (&id, t) in &jobs {
            if let Some(wire) = streams.get(t.slot.index) {
                let delay = if id == 12 { 2 } else { t.slot.index as u64 };
                t.flight
                    .as_ref()
                    .unwrap()
                    .sent(base + Duration::from_secs(delay), wire);
            }
        }
        let now = base + SLOW + Duration::from_secs(2);
        let first = jobs[&0].slot;
        let second = jobs[&1].slot;
        {
            // A pending candidate holds one consistent snapshot. A competing
            // scan skips it and a closed stream can't win the final check.
            let held = flight::stalled(jobs.values().filter(|t| t.slot == second), now, 0).unwrap();
            assert!(held.live());
            assert!(flight::stalled(jobs.values().filter(|t| t.slot == second), now, 0).is_none());
        }
        b.live[1].last_fast = Some(now);
        assert_eq!(b.stalled(&jobs, now, 0), Some(first));
        let next = now + SLOW / 4;
        assert_eq!(b.stalled(&jobs, next, 0), Some(second));
        b.rotate(second, next, &mut jobs);
        assert_eq!(b.stalled(&jobs, next + SLOW / 2, 0), None);
        assert_eq!(b.stalled(&jobs, next + SLOW, 0), Some(first));
    }
}
