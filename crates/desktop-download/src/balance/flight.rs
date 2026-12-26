//! Only direct media calls carry this record. Each physical stream owns its
//! sole strong token. Disconnecting invalidates all its write times at once.
use super::{SLOW, Ticket};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use tokio::time::Instant;

#[derive(Debug, Default)]
enum Status {
    #[default]
    Queued,
    Waiting(Instant, Weak<()>),
    Answered(Option<Instant>),
}

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Spent {
    pub writes: u8,
    pub checks: u8,
    pub fixes: u8,
}

#[derive(Debug, Default)]
struct Sample {
    status: Status,
    spent: Spent,
}

#[derive(Debug, Default)]
pub(crate) struct Flight(Mutex<Sample>);

impl Flight {
    pub fn spent(&self) -> Spent {
        self.0.lock().unwrap().spent
    }

    // Separate the next worker from late callbacks while retaining the
    // original request's retry budget across every transfer.
    pub(super) fn successor(&self) -> Self {
        Self(Mutex::new(Sample {
            spent: self.spent(),
            status: Status::Queued,
        }))
    }

    pub fn queued(&self, fixes: u8) {
        let mut s = self.0.lock().unwrap();
        s.spent.fixes = fixes;
        s.status = Status::Queued;
    }

    pub fn checked(&self, checks: u8) {
        self.0.lock().unwrap().spent.checks = checks;
    }

    pub fn sent(&self, sent: Instant, stream: &Arc<()>) {
        let mut s = self.0.lock().unwrap();
        s.spent.writes += 1;
        s.status = Status::Waiting(sent, Arc::downgrade(stream));
    }

    pub fn answered(&self, now: Instant, data: bool) {
        let mut s = self.0.lock().unwrap();
        let fast = data
            && matches!(&s.status, Status::Waiting(sent, stream)
            if stream.strong_count() != 0 && now.saturating_duration_since(*sent) < SLOW / 2);
        s.status = Status::Answered(fast.then_some(now));
    }

    pub(super) fn fast_at(&self) -> Option<Instant> {
        match self.0.lock().unwrap().status {
            Status::Answered(at) => at,
            _ => None,
        }
    }
}

/// Keep the candidate's observations stable until selection under the hub
/// lock. Workers take only one sample lock at a time. A busy slot can wait
/// for the next scan instead of delaying any worker.
pub(super) struct Stall<'a> {
    pub fourth: Instant,
    stream: Weak<()>,
    _samples: Vec<MutexGuard<'a, Sample>>,
}
impl Stall<'_> {
    pub fn live(&self) -> bool {
        self.stream.strong_count() != 0
    }
}

/// Rank by the fourth oldest actual write. Don't rotate a logical slot shared
/// with a CDN, another authorization, or a different TCP stream.
pub(super) fn stalled<'a>(
    tickets: impl Iterator<Item = &'a Ticket>,
    now: Instant,
    pause: u64,
) -> Option<Stall<'a>> {
    let mut stream: Option<Weak<()>> = None;
    let mut samples = Vec::new();
    let mut times = Vec::new();
    for ticket in tickets {
        if ticket.pause != pause {
            return None;
        }
        let sample = ticket.flight.as_ref()?.0.try_lock().ok()?;
        let Status::Waiting(sent, wire) = &sample.status else {
            return None;
        };
        if !stream.get_or_insert_with(|| wire.clone()).ptr_eq(wire) {
            return None;
        }
        if now.saturating_duration_since(*sent) >= SLOW {
            times.push(*sent);
        }
        samples.push(sample);
    }
    if times.len() < 4 {
        return None;
    }
    times.sort_unstable();
    Some(Stall {
        fourth: times[3],
        stream: stream?,
        _samples: samples,
    })
}
