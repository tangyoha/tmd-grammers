//! Physical stream timing. No socket failure directly changes a DC window.
use std::time::Duration;
use tokio::time::Instant;

const LOW: Duration = Duration::from_secs(4);
const HIGH: Duration = Duration::from_secs(64);
const OLD: Duration = Duration::from_secs(192);
/// An idle resident link asks for a sign of life after this much silence. A
/// changed VPN leaves the old socket open but dead, without any error.
pub(crate) const QUIET: Duration = if cfg!(test) {
    Duration::from_millis(200)
} else {
    Duration::from_secs(10)
};

#[derive(Default)]
pub(crate) struct Retry {
    losses: u8,
    dials: u8,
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
    pub fn connect_timeout(&self) -> Duration {
        // A slow network needs 1.2 to 1.6 s for the first answer. Starting at
        // one second would throw that connection away every time.
        Duration::from_secs(2 << self.dials.min(2))
    }
    pub fn connect_timed_out(&mut self) {
        self.dials = self.dials.saturating_add(1);
    }
    pub fn connected(&mut self) {
        self.dials = 0;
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
    /// Nothing is expected, so only a ping can tell whether the stream lives.
    pub fn ping_at(&self) -> Option<Instant> {
        self.deadline.is_none().then(|| self.last_read + QUIET)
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
        for s in [2, 4, 8, 8, 8] {
            assert_eq!(r.connect_timeout().as_secs(), s);
            assert_eq!(r.connect_timeout().as_secs(), s);
            r.connect_timed_out();
        }
        r.connected();
        assert_eq!(r.connect_timeout().as_secs(), 2);
        assert_eq!(r.after_loss(), HIGH);
        r.valid_packet();
        assert_eq!(r.after_loss().as_millis(), 1);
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
