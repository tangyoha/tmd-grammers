//! Physical stream timing. No socket failure directly changes a DC window.
use std::time::Duration;
use tokio::time::Instant;

const LOW: Duration = Duration::from_secs(4);
const HIGH: Duration = Duration::from_secs(64);
const OLD: Duration = Duration::from_secs(192);
const DIAL_LOW: Duration = Duration::from_secs(1);
const DIAL_HIGH: Duration = Duration::from_secs(8);

/// The first of 1, 2, 4 and 8 seconds that leaves a quarter to spare.
pub(crate) fn dial_budget(took: Duration) -> Duration {
    let enough = took + took / 4;
    let mut budget = DIAL_LOW;
    while budget < enough && budget < DIAL_HIGH {
        budget *= 2;
    }
    budget
}

#[derive(Default)]
pub(crate) struct Retry {
    losses: u8,
    dial: Duration,
}

impl Retry {
    pub fn after_loss(&mut self) -> Duration {
        let ms = match self.losses {
            n @ 0..=2 => 1 + u64::from(n),
            n => 1000 << (n - 3).min(6),
        };
        self.losses = self.losses.saturating_add(1);
        Duration::from_millis(ms)
    }
    /// `learned` is what recent connections needed. Failures double from there.
    pub fn connect_timeout(&mut self, learned: Duration) -> Duration {
        self.dial = self.dial.max(learned).clamp(DIAL_LOW, DIAL_HIGH);
        self.dial
    }
    pub fn connect_timed_out(&mut self) {
        self.dial = (self.dial * 2).min(DIAL_HIGH);
    }
    pub fn connected(&mut self) {
        self.dial = Duration::ZERO;
    }
    pub fn valid_packet(&mut self) {
        self.losses = 0;
    }
}

pub(crate) struct Watch {
    budget: Duration,
    started: Option<Instant>,
    first_read: bool,
    last_read: Instant,
    deadline: Option<Instant>,
    compensated: Option<Instant>,
}

impl Watch {
    pub fn new(t: Instant) -> Self {
        Self {
            budget: LOW,
            started: None,
            first_read: false,
            last_read: t,
            deadline: None,
            compensated: None,
        }
    }
    pub fn connected(&mut self, now: Instant) {
        self.compensated = None;
        self.started = None;
        self.first_read = false;
        self.last_read = now;
        self.deadline = None;
    }
    pub fn sent(&mut self, now: Instant, bytes: usize) {
        if self.deadline.is_some() {
            return;
        }
        let old = now.saturating_duration_since(self.last_read) >= OLD;
        if old {
            self.budget = LOW;
        }
        let delay = if old {
            LOW
        } else {
            let by_size = self.budget.as_millis().saturating_mul(bytes as u128) / 8192;
            Duration::from_millis(by_size.clamp(self.budget.as_millis(), HIGH.as_millis()) as u64)
        };
        self.deadline = Some(now + delay);
        if !self.first_read {
            self.started.get_or_insert(now);
        }
    }
    // A partial response is evidence of a live stream, not a completed RPC.
    pub fn read(&mut self, now: Instant) {
        self.last_read = now;
        self.deadline = None;
        if let Some(t) = self.started.take() {
            let rtt = now.saturating_duration_since(t);
            if !rtt.is_zero() {
                self.budget = (rtt * 2).clamp(LOW, self.budget);
            }
            self.first_read = true;
        }
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }
    pub fn expired(&mut self, now: Instant) -> bool {
        if self.deadline.is_none_or(|deadline| deadline > now) {
            return false;
        }
        self.budget = (self.budget * 2).min(HIGH);
        self.deadline = None;
        true
    }
    pub fn pause(&mut self, now: Instant, until: Instant) {
        let from = self.compensated.unwrap_or(now).max(now);
        if from >= until {
            return;
        }
        self.compensated = Some(until);
        let delta = until - from;
        if let Some(t) = &mut self.deadline {
            *t += delta;
        }
        if let Some(t) = &mut self.started {
            *t += delta;
        }
    }
    pub fn idle(&mut self) {
        self.deadline = None;
        self.started = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retry_series_reset_independently() {
        let mut r = Retry::default();
        for millis in [1, 2, 3, 1000, 2000, 4000, 8000, 16000, 32000, 64000, 64000] {
            assert_eq!(r.after_loss().as_millis(), millis);
        }
        for s in [1, 2, 4, 8, 8] {
            assert_eq!(r.connect_timeout(Duration::ZERO).as_secs(), s);
            assert_eq!(r.connect_timeout(Duration::ZERO).as_secs(), s);
            r.connect_timed_out();
        }
        r.connected();
        assert_eq!(r.connect_timeout(Duration::ZERO).as_secs(), 1);
        assert_eq!(r.after_loss(), HIGH);
        r.valid_packet();
        assert_eq!(r.after_loss().as_millis(), 1);
    }
    #[test]
    fn dials_start_from_the_learned_budget_and_double_from_there() {
        let budget = |ms| dial_budget(Duration::from_millis(ms)).as_secs();
        assert_eq!([0, 800, 801, 1600].map(budget), [1, 1, 2, 2]);
        assert_eq!([3200, 3300, 60_000].map(budget), [4, 8, 8]);
        let learned = Duration::from_secs(4);
        let mut r = Retry::default();
        assert_eq!(r.connect_timeout(learned), learned);
        r.connect_timed_out();
        assert_eq!(r.connect_timeout(learned), learned * 2);
        r.connect_timed_out();
        assert_eq!(r.connect_timeout(learned), DIAL_HIGH);
        r.connected();
        assert_eq!(r.connect_timeout(learned), learned);
        // Another connection can teach a waiting one, but never shorten it.
        assert_eq!(r.connect_timeout(DIAL_LOW), learned);
    }
    #[test]
    fn partial_input_disarms_silence_but_writes_do_not_buy_time() {
        let t = Instant::now();
        let mut w = Watch::new(t);
        w.sent(t, 90);
        w.sent(t + LOW / 2, 40000);
        assert_eq!(w.deadline(), Some(t + LOW));
        w.read(t + LOW / 2);
        assert!(!w.expired(t + LOW));
        w.sent(t + LOW, 16384);
        w.pause(t + LOW, t + LOW * 2);
        w.pause(t + LOW, t + LOW * 2);
        w.pause(t + LOW + Duration::from_millis(700), t + LOW * 2);
        assert_eq!(w.deadline(), Some(t + LOW * 4));
        assert!(w.expired(t + LOW * 4));
        assert!(!w.expired(t + LOW * 4));
        assert_eq!(w.budget, LOW * 2);
        w.connected(t + LOW * 5);
        w.sent(t + LOW * 5, 1000);
        w.read(t + LOW * 5 + Duration::from_secs(3));
        assert_eq!(w.budget, Duration::from_secs(6));
        w.sent(t + OLD * 2, usize::MAX);
        assert_eq!(w.budget, LOW);
    }
}
