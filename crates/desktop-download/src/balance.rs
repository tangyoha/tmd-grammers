//! One owner per source DC. Network reconnects never allocate logical sessions.
use crate::{MAX_SESSIONS, PART, WINDOW};
use std::time::Duration;
use tokio::time::Instant;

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
    migrated: bool,
}

#[derive(Debug)]
struct Session {
    slot: Slot,
    outstanding: usize,
    limit: usize,
    good: u16,
    // First answer of this session. A later reconnect does not reset it.
    ready: Option<Instant>,
}

/// The owner removes a ticket before returning its capacity. When a slot is
/// retired it takes all its tickets with it, so late replies cannot free a
/// replacement session's capacity.
pub(crate) struct Balance {
    live: Vec<Session>,
    maximum: usize,
    large_started: bool,
    next_generation: u64,
    timeouts: u8,
    last_remove: Option<(usize, Instant)>,
    consecutive: u16,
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
            last_remove: None,
            consecutive: 0,
            idle_since: None,
        };
        result.append();
        result
    }

    /// One launch per active period, even if several files share this DC.
    /// Never undo a retirement or reduce a window learned from actual reads.
    pub fn start_large(&mut self, requests: usize) {
        if self.large_started || self.last_remove.is_some() || self.timeouts > 0 {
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
            ready: None,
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

    /// Migration replaces already admitted work, and can temporarily overfill
    /// a surviving session. Ordinary work never bypasses the byte window.
    pub fn reserve(&mut self, now: Instant, pause: u64, migrating: bool) -> Option<Ticket> {
        let selected = self
            .live
            .iter_mut()
            .filter(|s| migrating || s.outstanding + PART <= s.limit)
            .min_by_key(|s| s.outstanding)?;
        selected.outstanding += PART;
        self.idle_since = None;
        Some(Ticket {
            slot: selected.slot,
            since: now,
            depth: selected.outstanding,
            pause,
            migrated: migrating,
        })
    }

    /// Success, cancellation and redirection all release capacity. Only an
    /// undelayed success supplies a sample to the controller.
    pub fn finish(&mut self, t: Ticket, now: Instant, success: bool, pause: u64) -> Option<Slot> {
        if !self.owns(t.slot) {
            return None;
        }
        let i = t.slot.index;
        self.live[i].outstanding -= PART;
        if self.in_flight() == 0 {
            self.idle_since = Some(now);
        }
        if !success {
            return None;
        }
        let ready = *self.live[i].ready.get_or_insert(now);
        if t.migrated
            || pause != t.pause
            || self.last_remove.is_some_and(|(_, at)| t.since <= at)
            || t.depth > self.live[i].limit
        {
            return None;
        }
        if now.saturating_duration_since(t.since) >= SLOW {
            // Dialing and binding the key are not a slow read. Requests that
            // waited for them are only late 8 s after the first answer.
            if now.saturating_duration_since(t.since.max(ready)) < SLOW {
                return None;
            }
            return self.timed_out(t.slot, now);
        }
        let session = &mut self.live[i];
        if t.depth == session.limit {
            session.limit = (session.limit + PART).min(MAX);
        }
        session.good = (session.good + 1).min(192);
        let factor = self.consecutive + 1;
        if self.live.iter().any(|s| s.good < 3 * factor) {
            return None;
        }
        for s in &mut self.live {
            s.good = 0;
        }
        if self.timeouts > 0 {
            self.timeouts -= 1;
        } else if self.live.len() < self.maximum
            && self
                .last_remove
                .is_none_or(|(_, at)| now >= at + SLOW * u32::from(factor))
        {
            self.append();
        }
        None
    }

    pub fn timed_out(&mut self, slot: Slot, now: Instant) -> Option<Slot> {
        if !self.owns(slot) {
            return None;
        }
        for s in &mut self.live {
            s.good = 0;
        }
        if self.live.len() == 1 {
            return None;
        }
        self.timeouts += 1;
        if self.timeouts < 4 {
            return None;
        }
        self.timeouts = 0;
        let last = self.live.pop().expect("at least two sessions").slot;
        self.consecutive = if self.last_remove.is_some_and(|(i, _)| i == last.index) {
            (self.consecutive + 1).min(64)
        } else {
            1
        };
        self.last_remove = Some((last.index, now));
        if self.in_flight() == 0 {
            self.idle_since.get_or_insert(now);
        }
        Some(last)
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
        self.last_remove = None;
        self.consecutive = 0;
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
        std::iter::from_fn(|| b.reserve(now, 0, false)).collect()
    }
    fn round(b: &mut Balance, now: Instant) {
        for t in fill(b, now) {
            assert!(b.finish(t, now, true, 0).is_none());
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
            b.timed_out(slot, now);
        }
        b.start_large(128);
        assert_eq!(b.count(), 3);
        assert!(b.reap(now + IDLE));
        assert_eq!(b.capacity(), 12 * PART);
        b.start_large(128);
        assert_eq!(b.capacity(), 32 * PART);
    }

    #[test]
    fn a_slow_opening_is_not_a_slow_read_but_later_delays_are() {
        let mut b = Balance::new(8);
        let now = Instant::now();
        b.start_large(128);
        let mut opening = fill(&mut b, now);
        let late = opening.split_off(28);
        let ready = now + SLOW;
        for t in opening {
            assert!(b.finish(t, ready, true, 0).is_none());
        }
        assert_eq!((b.count(), b.capacity(), b.timeouts), (4, 32 * PART, 0));
        // The last read of each session still arrives 8 s after its first.
        let last = b.live[3].slot;
        let removed: Vec<_> = late
            .into_iter()
            .filter_map(|t| b.finish(t, ready + SLOW, true, 0))
            .collect();
        assert_eq!((removed, b.count()), (vec![last], 3));
    }

    #[test]
    fn a_rehomed_request_never_raises_or_cuts_a_window() {
        let mut b = Balance::new(8);
        let now = Instant::now();
        for _ in 0..8 {
            let t = b.reserve(now, 0, true).unwrap();
            b.finish(t, now + Duration::from_millis(5), true, 0);
        }
        assert_eq!(b.count(), 1);
        assert_eq!(b.live[0].good, 0);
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
        let t = b.reserve(now, 0, false).unwrap();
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
    fn remove_last_rehome_and_ignore_late_result() {
        let now = Instant::now();
        let mut b = Balance::new(8);
        round(&mut b, now);
        let mut requests = fill(&mut b, now);
        let first = requests[0].slot;
        let last = requests[1].slot;
        for _ in 0..3 {
            assert_eq!(b.timed_out(first, now), None);
        }
        assert_eq!(b.timed_out(first, now), Some(last));
        let moved = b.reserve(now, 0, true).unwrap();
        let n = b.in_flight();
        b.finish(requests.remove(1), now, true, 0);
        assert_eq!(b.in_flight(), n);
        for t in requests {
            b.finish(t, now, true, 0);
        }
        b.finish(moved, now, true, 0);
        assert_eq!(b.live[0].good, 0);
        assert_eq!(b.timeouts, 0);
        let mut t = now + Duration::from_secs(15);
        for _ in 0..4 {
            round(&mut b, t);
        }
        assert_eq!(b.count(), 1);
        t += Duration::from_secs(1);
        for _ in 0..2 {
            round(&mut b, t);
        }
        assert!(b.count() >= 2);
        assert!(!b.owns(last));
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
        let x = b.reserve(t, 0, false).unwrap();
        assert!(!b.reap(t + IDLE));
        b.finish(x, t + IDLE, true, 0);
        assert_eq!(b.timeouts, 1);
        round(&mut b, t + IDLE);
        assert_eq!(b.timeouts, 0);
        assert!(b.reap(t + IDLE * 2));
        assert_eq!(b.capacity(), INITIAL * 2);
        assert!(!b.owns(n));
    }
    #[test]
    fn saturated_removals_stop_growth_until_idle() {
        let now = Instant::now();
        let mut b = Balance::new(8);
        b.consecutive = 64;
        for _ in 0..30 {
            round(&mut b, now);
        }
        assert_eq!((b.live[0].good, b.count()), (192, 1));
        assert!(b.reap(now + IDLE));
        round(&mut b, now + IDLE);
        assert_eq!(b.count(), 2);
    }
}
