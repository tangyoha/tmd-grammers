//! Logical session state outlives a failed TCP stream. Only ReadPart is replayable.
use crate::{
    Error, Result,
    authorization::Temp,
    balance::Flight,
    packet::{self, Answer, Event, Outbound, ReadPart},
    policy::Net,
    tl,
};
use grammers_mtproto::envelope::{Session, Stamp};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, atomic::Ordering::Relaxed},
    time::Duration,
};
use tl::Serializable;
use tokio::{sync::oneshot, time::Instant};

const WAIT: Duration = Duration::from_secs(10);
pub(crate) const MAX_REPLAYS: u8 = 8;
const MAX_CORRECTIONS: u8 = 3;
const HISTORY: usize = 4096;

pub(crate) struct Call {
    pub query: ReadPart,
    pub reply: oneshot::Sender<Result<Answer>>,
    pub flight: Option<Arc<Flight>>,
}
impl Call {
    fn complete(self, answer: Result<Answer>) {
        if let Some(flight) = self.flight {
            flight.answered(
                Instant::now(),
                matches!(&answer, Ok(Answer::Bytes(v)) if !v.is_empty()),
            );
        }
        let _ = self.reply.send(answer);
    }
}
struct Pending {
    call: Call,
    stamp: Option<Stamp>,
    encoded: Vec<u8>,
    due: bool,
    ack: bool,
    refresh: bool,
    attempts: u8,
    prior_writes: u8,
    fixes: u8,
    state_at: Option<Instant>,
    checks: u8,
}
impl Pending {
    fn marked(&self, id: i64) -> bool {
        self.stamp.is_some_and(|s| s.id == id)
    }
    fn replay(&mut self) {
        if let Some(flight) = &self.call.flight {
            flight.queued(self.fixes);
        }
        self.due = true;
        self.ack = false;
        self.state_at = None;
    }
    fn reissue(&mut self) {
        self.refresh = true;
        self.replay();
    }
}

struct Group {
    when: Instant,
    seq: i32,
    ids: Vec<i64>,
}
struct StatusQuery {
    ids: Vec<i64>,
    answers: bool,
}
#[derive(Default)]
struct Control {
    ping: Option<(Stamp, i64)>,
    send_ping: bool,
    ack: BTreeSet<i64>,
    ack_by: Option<Instant>,
    ask: BTreeSet<i64>,
    states: BTreeMap<i64, StatusQuery>,
    recent: BTreeMap<i64, i32>,
    stale: BTreeSet<i64>,
    corrections: u8,
    immediate_check: bool,
    groups: BTreeMap<i64, Group>,
    seen: BTreeSet<i64>,
    floor: i64,
}
impl Control {
    fn retire(&mut self, id: i64) {
        self.stale.insert(id);
        self.recent.remove(&id);
        // A server may still acknowledge or reject the other inner messages.
        // Never shorten a state query's positional response vector.
        self.groups.retain(|outer, group| {
            group.ids.retain(|&inner| inner != id);
            if *outer == id || group.ids.is_empty() {
                self.stale.insert(*outer);
                self.recent.remove(outer);
                false
            } else {
                true
            }
        });
        self.states.remove(&id);
        if self.ping.is_some_and(|(s, _)| s.id == id) {
            self.ping = None;
        }
        while self.stale.len() > HISTORY {
            self.stale.pop_first();
        }
    }
    fn allocate(&self, session: &mut Session, content: bool) -> Stamp {
        let mut s = session.allocate(content);
        while self.stale.contains(&s.id) || self.recent.contains_key(&s.id) {
            s.id = session.next_id();
        }
        s
    }
    fn ack(&mut self, id: i64) {
        self.ack.insert(id);
        self.ack_by.get_or_insert(Instant::now() + WAIT);
    }
    fn receive(&mut self, stamp: Stamp) -> Result<bool> {
        if stamp.seq & 1 == 1 {
            self.ack(stamp.id);
        }
        if stamp.id <= self.floor {
            return Err(Error::Protocol);
        }
        let fresh = self.seen.insert(stamp.id);
        if self.ack.len() > HISTORY || self.ask.len() > HISTORY {
            return Err(Error::Protocol);
        }
        Ok(fresh)
    }
    fn prune(&mut self, now: Instant) {
        while self.recent.len() > HISTORY {
            self.recent.pop_first();
        }
        while self.groups.len() >= HISTORY
            || self
                .groups
                .first_key_value()
                .is_some_and(|(_, g)| now.duration_since(g.when) >= Duration::from_secs(600))
        {
            self.groups.pop_first();
        }
        while self.states.len() >= 64 {
            self.states.pop_first();
        }
    }
}

pub(crate) struct Send {
    pub bytes: Vec<u8>,
    pub expect: bool,
    pub size: usize,
    indices: Vec<usize>,
}
pub(crate) struct Ledger {
    pub session: Session,
    work: VecDeque<Pending>,
    control: Control,
    initialized: bool,
    next_rate: Option<Instant>,
    resets: u8,
}
impl Ledger {
    pub fn new(session: Session, acks: Vec<i64>) -> Self {
        let mut control = Control::default();
        for a in acks {
            control.ack(a);
        }
        Self {
            session,
            work: VecDeque::new(),
            control,
            initialized: false,
            next_rate: None,
            resets: 0,
        }
    }
    pub fn push(&mut self, call: Call) {
        if call.reply.is_closed() {
            return;
        }
        let spent = call.flight.as_ref().map(|f| f.spent()).unwrap_or_default();
        self.work.push_back(Pending {
            call,
            stamp: None,
            encoded: Vec::new(),
            due: true,
            ack: false,
            refresh: false,
            attempts: 0,
            prior_writes: spent.writes,
            fixes: spent.fixes,
            state_at: None,
            checks: spent.checks,
        });
    }
    pub fn drain(&mut self, err: Error) {
        for p in self.work.drain(..) {
            p.call.complete(Err(err));
        }
    }
    pub fn prune(&mut self) {
        self.work.retain(|p| !p.call.reply.is_closed());
    }
    pub fn busy(&self) -> bool {
        !self.work.is_empty()
    }
    pub fn connected(&mut self) {
        self.control.send_ping = true;
        if let Some((ping, _)) = self.control.ping.take() {
            self.control.retire(ping.id);
        }
        for (id, _) in std::mem::take(&mut self.control.states) {
            self.control.retire(id);
        }
        for p in &mut self.work {
            p.replay();
        }
    }
    pub fn replace_key(&mut self, session: Session, acks: Vec<i64>) {
        self.session = session;
        self.control = Control::default();
        for a in acks {
            self.control.ack(a);
        }
        self.initialized = false;
        for p in &mut self.work {
            p.stamp = None;
            p.reissue();
        }
    }
    fn reset(&mut self, net: &Net) -> Result<()> {
        self.resets += 1;
        if self.resets > MAX_CORRECTIONS {
            return Err(Error::Protocol);
        }
        self.session.reset().map_err(|_| Error::Auth)?;
        self.control = Control {
            send_ping: true,
            ..Control::default()
        };
        self.initialized = false;
        for p in &mut self.work {
            p.stamp = None;
            p.reissue();
        }
        net.stats.session_resets.fetch_add(1, Relaxed);
        Ok(())
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.work
            .iter()
            .filter(|p| !p.due)
            .filter_map(|p| {
                p.state_at.map(|at| {
                    if self.control.immediate_check {
                        at
                    } else {
                        at + Duration::from_secs(1)
                    }
                })
            })
            .chain(self.control.ack_by)
            .chain(self.next_rate)
            .min()
    }
    fn due_for_state(&self, now: Instant) -> Vec<i64> {
        self.work
            .iter()
            .filter(|p| !p.due && p.state_at.is_some_and(|t| t <= now))
            .filter_map(|p| p.stamp.map(|s| s.id))
            .collect()
    }

    pub fn send(&mut self, temp: &Temp, net: &Net) -> Result<Option<Send>> {
        self.prune();
        let now = Instant::now();
        let mut indices = Vec::new();
        let mut size = 0;
        for (i, p) in self.work.iter_mut().enumerate().filter(|(_, p)| p.due) {
            if p.prior_writes + p.attempts > MAX_REPLAYS {
                return Err(Error::RetryBudget);
            }
            if p.encoded.is_empty() || p.refresh || p.stamp.is_none() {
                p.encoded = p.call.query.encode(net, self.initialized);
            }
            if p.encoded.len() > packet::CUT {
                return Err(Error::Protocol);
            }
            size += p.encoded.len() + 16;
            indices.push(i);
            if size >= packet::CUT {
                break;
            }
        }
        let (granted, next) = net.take(indices.len())?;
        self.next_rate = next;
        // Another connection may have paused the account between granting
        // credit and framing the batch. Pending work has no state deadline
        // yet, so retain the new wakeup instead of falling back to idle time.
        let (blocked, _) = net.guard.status()?;
        if blocked > Instant::now() {
            self.next_rate = Some(blocked);
            return Ok(None);
        }
        indices.truncate(granted);
        let mut checks = self.due_for_state(now);
        // Send immediately with other traffic. Otherwise leave one second
        // for adjacent 10-second status checks to coalesce.
        if !self.control.immediate_check
            && indices.is_empty()
            && !self.control.send_ping
            && self.control.ask.is_empty()
            && self.control.ack_by.is_none_or(|t| t > now)
            && !self.work.iter().any(|p| {
                p.state_at
                    .is_some_and(|t| t + Duration::from_secs(1) <= now)
            })
        {
            checks.clear();
        }
        let c = &mut self.control;
        c.prune(now);
        let need = !indices.is_empty() || c.send_ping || !c.ask.is_empty() || !checks.is_empty();
        if !need && c.ack_by.is_none_or(|t| t > now) && c.ack.len() < 256 {
            return Ok(None);
        }
        let mut out = Vec::new();
        if c.send_ping {
            let stamp = c.allocate(&mut self.session, true);
            let ping_id = getrandom::u64().map_err(|_| Error::Protocol)? as i64;
            c.ping = Some((stamp, ping_id));
            c.send_ping = false;
            out.push(Outbound {
                stamp,
                body: tl::functions::Ping { ping_id }.to_bytes(),
            });
        }
        if !c.ack.is_empty() {
            let msg_ids = std::mem::take(&mut c.ack).into_iter().collect::<Vec<_>>();
            c.ack_by = None;
            net.stats
                .acknowledgments
                .fetch_add(msg_ids.len() as u64, Relaxed);
            out.push(Outbound {
                stamp: c.allocate(&mut self.session, false),
                body: tl::enums::MsgsAck::Ack(tl::types::MsgsAck { msg_ids }).to_bytes(),
            });
        }
        if !c.ask.is_empty() {
            let msg_ids = std::mem::take(&mut c.ask).into_iter().collect::<Vec<_>>();
            // Telegram Desktop marks resend and state requests as needing
            // acknowledgement. Only the ACK and outer container use even
            // sequence numbers here (core.telegram.org/mtproto/description).
            let stamp = c.allocate(&mut self.session, true);
            c.states.insert(
                stamp.id,
                StatusQuery {
                    ids: msg_ids.clone(),
                    answers: true,
                },
            );
            out.push(Outbound {
                stamp,
                body: tl::enums::MsgResendReq::Req(tl::types::MsgResendReq { msg_ids }).to_bytes(),
            });
        }
        if !checks.is_empty() {
            c.immediate_check = false;
            for p in &mut self.work {
                if p.stamp.is_some_and(|s| checks.contains(&s.id)) {
                    p.checks += 1;
                    if let Some(flight) = &p.call.flight {
                        flight.checked(p.checks);
                    }
                    if p.checks > MAX_REPLAYS {
                        return Err(Error::RetryBudget);
                    }
                    p.state_at = Some(now + WAIT);
                }
            }
            net.stats.state_requests.fetch_add(1, Relaxed);
            let stamp = c.allocate(&mut self.session, true);
            c.states.insert(
                stamp.id,
                StatusQuery {
                    ids: checks.clone(),
                    answers: false,
                },
            );
            out.push(Outbound {
                stamp,
                body: tl::enums::MsgsStateReq::Req(tl::types::MsgsStateReq { msg_ids: checks })
                    .to_bytes(),
            });
        }
        let mut force = false;
        for &i in &indices {
            let p = &mut self.work[i];
            if p.attempts > 0 {
                force = true;
                net.stats.session_replays.fetch_add(1, Relaxed);
            }
            let stamp = match p.stamp {
                Some(s) if !p.refresh && s.id <= self.session.next_id() => s,
                _ => {
                    if let Some(old) = p.stamp {
                        c.retire(old.id);
                    }
                    c.allocate(&mut self.session, true)
                }
            };
            p.stamp = Some(stamp);
            p.refresh = false;
            p.attempts += 1;
            p.due = false;
            p.state_at = Some(now + WAIT);
            out.push(Outbound {
                stamp,
                body: p.encoded.clone(),
            });
            net.stats.file_requests.fetch_add(1, Relaxed);
        }
        if out.is_empty() {
            return Ok(None);
        }
        out.sort_by_key(|p| p.stamp.id);
        c.recent
            .extend(out.iter().map(|p| (p.stamp.id, p.stamp.seq)));
        let ids = out.iter().map(|p| p.stamp.id).collect::<Vec<_>>();
        let mut outer = packet::batch(&mut self.session, out, force)?;
        if force || ids.len() > 1 {
            while c.stale.contains(&outer.stamp.id) || c.recent.contains_key(&outer.stamp.id) {
                outer.stamp.id = self.session.next_id();
            }
        }
        c.recent.insert(outer.stamp.id, outer.stamp.seq);
        if force || ids.len() > 1 {
            c.groups.insert(
                outer.stamp.id,
                Group {
                    ids,
                    when: now,
                    seq: outer.stamp.seq,
                },
            );
            net.stats.containers.fetch_add(1, Relaxed);
        }
        let bytes = self
            .session
            .seal(&temp.key, outer.stamp, &outer.body)
            .map_err(|_| Error::Protocol)?;
        let size = self
            .work
            .iter()
            .filter(|p| !p.due && !p.ack)
            .map(|p| p.encoded.len() + 16)
            .sum::<usize>()
            .max(bytes.len());
        Ok(Some(Send {
            bytes,
            expect: need,
            size,
            indices,
        }))
    }

    /// The worker owns the ledger exclusively through send/write. Only actual
    /// part writes (including replays) start a timer, never ACKs or pings.
    pub fn written(&self, frame: &Send, sent: Instant, stream: &Arc<()>) {
        for &i in &frame.indices {
            if let Some(flight) = &self.work[i].call.flight {
                flight.sent(sent, stream);
            }
        }
    }
}

mod receive;
#[cfg(test)]
mod tests;
