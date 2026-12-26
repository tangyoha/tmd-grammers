//! Bound control RPCs and file frames on the main authorization. Dedicated
//! download connections have their own pacing in desktop-download.
use std::time::Duration;
use tokio::time::Instant;

const CONTROL_GAP: Duration = Duration::from_millis(500);
const AFTER_WAIT: Duration = Duration::from_secs(300);
/// Opening one link takes a few queries. This many may leave together, then
/// they are spaced like every other control RPC.
const QUERY_BURST: u32 = 8;

#[derive(Default)]
pub(crate) struct Pacer {
    rate: Option<u32>,
    next_control: Option<Instant>,
    next_query: Option<Instant>,
    resume: Option<Instant>,
    penalty: u32,
    next_frame: Option<Instant>,
}
impl Pacer {
    pub(crate) fn set_rate(&mut self, rps: u32) -> crate::Result<()> {
        if !(1..=64).contains(&rps) {
            return Err("invalid_rate");
        }
        self.rate = Some(rps);
        Ok(())
    }

    pub(crate) fn continuous(&self) -> bool {
        self.rate.is_some()
    }

    pub(crate) fn restore_wait(&mut self, deadline: Instant) {
        // Only the UTC deadline is stored. On restart the previous number
        // of overlapping errors is unknown. Use the bounded slowest ramp.
        self.resume = Some(deadline);
        self.penalty = 3;
    }

    pub(crate) fn on_wait(&mut self, now: Instant, until: Instant) {
        // Multiple in-flight offsets often receive the same wait. Count the
        // entire overlapping interval as one event when reducing the rate.
        if self.resume.is_none_or(|previous| now >= previous) {
            self.penalty = if self.waited_recently(now) {
                (self.penalty + 1).min(3)
            } else {
                1
            };
        }
        self.resume = Some(self.resume.map_or(until, |r| r.max(until)));
    }

    fn waited_recently(&self, now: Instant) -> bool {
        self.resume.is_some_and(|r| now < r + AFTER_WAIT)
    }

    fn rate_at(&self, now: Instant) -> Option<u32> {
        let mut rate = self.rate;
        if let Some(resume) = self.resume {
            let elapsed = now.saturating_duration_since(resume).as_secs();
            let ceiling = match elapsed {
                0..=1 => 4,
                2..=9 => 8,
                10..=29 => 16,
                30..=59 => 32,
                _ => u32::MAX,
            };
            if let Some(base) = rate {
                // Restore one doubling per minute without another wait.
                let shift = self.penalty.saturating_sub((elapsed / 60).min(3) as u32);
                rate = Some((base >> shift).max(1));
            }
            if ceiling != u32::MAX {
                rate = Some(rate.unwrap_or(ceiling).min(ceiling));
            }
        }
        rate
    }

    pub(crate) fn reserve_frame(&mut self, now: Instant, reserve: bool) -> Option<Instant> {
        if let Some(next) = self.next_frame.filter(|&t| t > now) {
            return Some(next);
        }
        if reserve && let Some(rate) = self.rate_at(now) {
            self.next_frame =
                Some(now + Duration::from_nanos(1_000_000_000_u64.div_ceil(u64::from(rate))));
        }
        None
    }

    pub(crate) fn control_deadline(&mut self, now: Instant) -> Option<Instant> {
        if let Some(t) = self.next_control.filter(|&t| t > now) {
            return Some(t);
        }
        if self.rate_at(now).is_some() {
            self.next_control = Some(now + CONTROL_GAP);
        }
        None
    }

    /// Reads without side effects keep their own clock, so a long scan never
    /// holds back a send. After Telegram asked for a wait, both share the
    /// stricter clock again.
    pub(crate) fn query_deadline(&mut self, now: Instant) -> Option<Instant> {
        if self.waited_recently(now) {
            return self.control_deadline(now);
        }
        let spare = CONTROL_GAP * (QUERY_BURST - 1);
        let booked = self
            .next_query
            .map_or(Duration::ZERO, |t| t.saturating_duration_since(now));
        if booked > spare {
            return Some(now + (booked - spare));
        }
        if self.rate_at(now).is_some() {
            self.next_query = Some(now + booked + CONTROL_GAP);
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn after_a_wait_frame_probes_do_not_consume_capacity() {
        let now = Instant::now();
        let mut p = Pacer::default();
        assert_eq!(p.set_rate(0), Err("invalid_rate"));
        assert_eq!(p.set_rate(65), Err("invalid_rate"));
        p.set_rate(64).unwrap();
        p.on_wait(now, now);
        for (elapsed, rate) in [(0, 4), (2, 8), (10, 16), (30, 32), (60, 64)] {
            assert_eq!(p.rate_at(now + Duration::from_secs(elapsed)), Some(rate));
        }
        assert_eq!(p.reserve_frame(now, false), None);
        assert_eq!(p.reserve_frame(now, true), None);
        assert_eq!(
            p.reserve_frame(now, true),
            Some(now + Duration::from_millis(250))
        );
        assert_eq!(p.control_deadline(now), None);
        assert_eq!(p.control_deadline(now), Some(now + CONTROL_GAP));
        // Not even a query may skip the gap right after a wait.
        assert_eq!(p.query_deadline(now), Some(now + CONTROL_GAP));
    }

    #[test]
    fn a_few_queries_leave_together_and_never_hold_back_a_send() {
        let now = Instant::now();
        let mut p = Pacer::default();
        p.set_rate(64).unwrap();
        for _ in 0..QUERY_BURST {
            assert_eq!(p.query_deadline(now), None);
        }
        assert_eq!(p.query_deadline(now), Some(now + CONTROL_GAP));
        assert_eq!(p.control_deadline(now), None);
        assert_eq!(p.control_deadline(now), Some(now + CONTROL_GAP));
    }

    #[test]
    fn restored_and_repeated_waits_keep_the_slow_restart_budget() {
        let now = Instant::now();
        let mut p = Pacer::default();
        p.set_rate(32).unwrap();
        p.restore_wait(now);
        assert_eq!(p.rate_at(now + Duration::from_secs(59)), Some(4));
        assert_eq!(p.rate_at(now + Duration::from_secs(120)), Some(16));
        assert_eq!(p.rate_at(now + Duration::from_secs(180)), Some(32));
        p.on_wait(now + Duration::from_secs(5), now + Duration::from_secs(10));
        assert_eq!(p.rate_at(now + Duration::from_secs(60)), Some(4));
    }
}
