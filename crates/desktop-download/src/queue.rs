//! Priority is per file at its source DC, never per transport.
use std::{collections::BTreeSet, time::Duration};
use tokio::time::Instant;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub(crate) struct Demand {
    // false sorts first. A missing part always precedes a new one.
    pub fresh: bool,
    pub offset: u64,
    pub id: u64,
}

struct File {
    owner: u64,
    priority: i32,
    waiting: BTreeSet<Demand>,
}

#[derive(Default)]
pub(crate) struct Queue {
    order: Vec<File>,
    generation_end: Option<Instant>,
}

impl Queue {
    fn advance(&mut self, now: Instant) {
        if self.generation_end.is_some_and(|deadline| deadline <= now) {
            self.generation_end = None;
            for f in &mut self.order {
                if f.priority == 0 {
                    f.priority = -1;
                }
            }
        }
    }

    pub fn request(&mut self, owner: u64, priority: i32, demand: Demand, now: Instant) {
        self.advance(now);
        // A job's priority is immutable for its lifetime. Adding an offset
        // neither promotes the job nor resets the generation timer.
        if let Some(f) = self.order.iter_mut().find(|f| f.owner == owner) {
            f.waiting.insert(demand);
            return;
        }
        let at = self.order.partition_point(|f| f.priority > priority);
        self.order.insert(
            at,
            File {
                owner,
                priority,
                waiting: BTreeSet::from([demand]),
            },
        );
        self.generation_end
            .get_or_insert(now + Duration::from_millis(200));
    }

    pub fn head(&mut self, busy: bool, now: Instant) -> Option<Demand> {
        self.advance(now);
        let priority = self.order.first()?.priority;
        self.order
            .iter()
            .take_while(|f| !busy || priority <= 0 || f.priority == priority)
            .find_map(|f| f.waiting.first().copied())
    }

    pub fn remove(&mut self, owner: u64, d: Demand) {
        if let Some(f) = self.order.iter_mut().find(|f| f.owner == owner) {
            f.waiting.remove(&d);
        }
    }

    pub fn close(&mut self, owner: u64) {
        self.order.retain(|f| f.owner != owner);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fresh(id: u64) -> Demand {
        Demand {
            fresh: true,
            offset: id,
            id,
        }
    }
    #[test]
    fn most_recent_equal_priority_first_then_fill_a_free_session() {
        let t = Instant::now();
        let mut q = Queue::default();
        q.request(1, 0, fresh(1), t);
        q.request(2, 0, fresh(2), t);
        q.request(1, 0, fresh(3), t);
        assert_eq!(q.head(true, t), Some(fresh(2)));
        q.remove(2, fresh(2));
        assert_eq!(q.head(true, t), Some(fresh(1)));
        let resend = Demand {
            fresh: false,
            offset: 90,
            id: 4,
        };
        q.request(1, 0, resend, t);
        assert_eq!(q.head(true, t), Some(resend));
        q.close(1);
        assert_eq!(q.head(false, t), None);
    }
    #[test]
    fn positive_priority_blocks_only_during_pending_work() {
        let t = Instant::now();
        let mut q = Queue::default();
        q.request(1, 0, fresh(1), t);
        q.request(2, 1, fresh(2), t);
        q.remove(2, fresh(2));
        assert_eq!(q.head(true, t), None);
        assert_eq!(q.head(false, t), Some(fresh(1)));
        q.close(2);
        assert_eq!(q.head(true, t), Some(fresh(1)));
    }
    #[test]
    fn generation_timer_is_rearmed_but_never_debounced() {
        let t = Instant::now();
        let mut q = Queue::default();
        for (id, ms) in [(1, 0), (2, 195), (3, 205)] {
            q.request(id, 0, fresh(id), t + Duration::from_millis(ms));
        }
        assert_eq!(
            q.order.iter().map(|f| f.priority).collect::<Vec<_>>(),
            vec![0, -1, -1]
        );
        q.advance(t + Duration::from_millis(405));
        assert!(q.order.iter().all(|f| f.priority == -1));
    }
}
