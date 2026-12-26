//! Scheduling is keyed by the source. A physical link is keyed by its actual
//! destination and slot index, and can serve more than one CDN origin.
use crate::{
    Config, Error, Guard, MAX_SESSIONS, PART, Result, Snapshot, WINDOW,
    authorization::{Keyring, Plan, Tag},
    balance::{Balance, Flight, IDLE, Slot, Ticket},
    packet::{Answer, ReadPart},
    policy::Net,
    queue::{Demand, Queue},
    wire::Zone,
    worker::{Link, Reply},
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};
use tokio::{
    sync::Notify,
    time::{Instant, sleep_until},
};
#[cfg(test)]
mod tests;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Physical {
    zone: Zone,
    index: usize,
    tag: Tag,
}
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Origin {
    dc: Zone,
    slot: Slot,
}
struct Socket {
    link: Link,
    generation: u64,
    usage: HashMap<Origin, usize>,
    idle: Option<Instant>,
}
struct Prepared {
    id: Physical,
    socket: Socket,
    deadline: Instant,
}
struct Region {
    balance: Balance,
    queue: Queue,
    // A permit belongs to a request, including while its worker changes.
    // Iterating by demand id makes simultaneous relocations deterministic.
    admitted: BTreeMap<u64, Ticket>,
}
#[derive(Default)]
struct State {
    jobs: HashSet<u64>,
    // A regular fallback has a different key and session ceiling than
    // a media source, even if a new route uses the same numeric DC.
    regions: HashMap<Zone, Region>,
    sockets: HashMap<Physical, Socket>,
    prepared: Option<Prepared>,
    last_dc: Option<Zone>,
}
impl State {
    fn expire_preparation(&mut self, now: Instant, net: &Net) {
        if self
            .prepared
            .take_if(|p| now >= p.deadline || p.socket.link.stopped())
            .is_some()
        {
            net.stats.idle_closes.fetch_add(1, Relaxed);
        }
    }
    // Only the shared account ceiling can block a different source DC.
    // Rotate the final permit across ready DCs without changing file order.
    fn next_dc(&mut self, now: Instant) -> Option<Zone> {
        let last = self.last_dc;
        self.regions
            .iter_mut()
            .filter_map(|(&id, r)| {
                (r.balance.has_room() && r.queue.head(r.balance.in_flight() > 0, now).is_some())
                    .then_some(id)
            })
            .min_by_key(|&id| (last.is_some_and(|dc| id <= dc), id))
    }
    fn retire(&mut self, dc: Zone, slot: Slot) {
        // Roll over the slot and all its permits before waking any caller.
        let r = self.regions.get_mut(&dc).unwrap();
        r.balance.rotate(slot, Instant::now(), &mut r.admitted);
        debug_assert_eq!(r.admitted.len(), r.balance.in_flight());
        let origin = Origin { dc, slot };
        self.sockets
            .retain(|_, s| s.usage.remove(&origin).is_none() || !s.usage.is_empty());
    }
    fn reap(&mut self, now: Instant, net: &Net) -> Option<Instant> {
        self.expire_preparation(now, net);
        let reaped: Vec<_> = self
            .regions
            .iter_mut()
            .filter_map(|(&dc, r)| r.balance.reap(now).then_some(dc))
            .collect();
        let mut expired = 0;
        self.sockets.retain(|id, s| {
            if !s.usage.is_empty() {
                return true;
            }
            if s.link.stopped() {
                return false;
            }
            let keep = match id.zone {
                Zone::Cdn(_) => s.idle.is_none_or(|t| t + IDLE > now),
                zone => !reaped.contains(&zone),
            };
            if !keep {
                expired += 1;
            }
            keep
        });
        net.stats.idle_closes.fetch_add(expired, Relaxed);
        self.regions
            .values()
            .filter_map(|r| r.balance.idle_deadline())
            .chain(self.prepared.as_ref().map(|p| p.deadline))
            .chain(
                self.sockets
                    .iter()
                    .filter(|(k, _)| matches!(k.zone, Zone::Cdn(_)))
                    .filter_map(|(_, s)| s.idle.map(|t| t + IDLE)),
            )
            .min()
    }
}

pub(crate) struct Hub {
    pub net: Arc<Net>,
    pub keys: Arc<Keyring>,
    state: Mutex<State>,
    serial: AtomicU64,
    changed: Notify,
    retired: Notify,
    schedule: Arc<Notify>,
}
impl Drop for Hub {
    fn drop(&mut self) {
        self.schedule.notify_one();
    }
}

#[derive(Clone)]
pub struct Engine {
    pub(crate) hub: Arc<Hub>,
}
impl Engine {
    /// Construct one engine per authenticated account, inside the IPC runtime.
    pub fn new(config: Config, guard: Arc<dyn Guard>) -> Result<Self> {
        let net = Arc::new(Net::new(config, guard)?);
        let schedule = Arc::new(Notify::new());
        let hub = Arc::new(Hub {
            net,
            keys: Arc::default(),
            state: Mutex::default(),
            serial: AtomicU64::new(1),
            changed: Notify::new(),
            retired: Notify::new(),
            schedule: schedule.clone(),
        });
        let weak = Arc::downgrade(&hub);
        tokio::runtime::Handle::try_current()
            .map_err(|_| Error::Host("runtime"))?
            .spawn(async move {
                loop {
                    let next = {
                        let Some(h) = weak.upgrade() else { break };
                        h.keys.expire();
                        h.state.lock().unwrap().reap(Instant::now(), &h.net)
                    };
                    if let Some(t) = next {
                        tokio::select! {_=sleep_until(t)=>(),_=schedule.notified()=>()}
                    } else {
                        schedule.notified().await;
                    }
                }
            });
        Ok(Self { hub })
    }
    /// The host already connected to this DC. Start from what that needed.
    pub fn seed_dial(&self, dc: i32, took: std::time::Duration) {
        self.hub.net.dialed(dc, took);
    }
    pub fn snapshot(&self) -> Snapshot {
        self.hub.net.stats.snapshot()
    }
    pub fn requests_last_second(&self) -> usize {
        self.hub.net.requests_last_second()
    }
    pub fn max_requests(&self) -> usize {
        self.hub.net.config.max_requests.min(MAX_SESSIONS * WINDOW)
    }
    /// Actual aggregate window over source DCs, before optional user limits.
    pub fn window_bytes(&self) -> usize {
        self.hub
            .state
            .lock()
            .unwrap()
            .regions
            .values()
            .map(|r| r.balance.capacity())
            .sum()
    }
    pub fn active_requests(&self) -> usize {
        self.hub
            .state
            .lock()
            .unwrap()
            .regions
            .values()
            .map(|r| r.balance.in_flight())
            .sum()
    }
}

struct Waiting {
    hub: Arc<Hub>,
    dc: Zone,
    owner: u64,
    demand: Demand,
    admitted: bool,
}
impl Drop for Waiting {
    fn drop(&mut self) {
        if self.admitted {
            return;
        }
        if let Some(r) = self.hub.state.lock().unwrap().regions.get_mut(&self.dc) {
            r.queue.remove(self.owner, self.demand);
        }
        self.hub.changed.notify_waiters();
    }
}
pub(crate) struct Lease {
    hub: Arc<Hub>,
    dc: Zone,
    request: Option<u64>,
    link: Option<(Physical, u64, Slot)>,
}
impl Lease {
    fn release(&mut self, ok: bool) -> bool {
        let Some(request) = self.request.take() else {
            return false;
        };
        let mut s = self.hub.state.lock().unwrap();
        let now = Instant::now();
        if let Some((id, generation, slot)) = self.link
            && let Some(physical) = s.sockets.get_mut(&id)
            && physical.generation == generation
        {
            let origin = Origin { dc: self.dc, slot };
            if let Some(n) = physical.usage.get_mut(&origin) {
                *n -= 1;
                if *n == 0 {
                    physical.usage.remove(&origin);
                }
                if physical.usage.is_empty() {
                    physical.idle = Some(now);
                }
            }
        }
        let r = s.regions.get_mut(&self.dc).unwrap();
        let ticket = r.admitted.remove(&request).expect("one permit per lease");
        debug_assert!(r.balance.owns(ticket.slot));
        let guard = self.hub.net.guard.status();
        let ready = guard.is_ok_and(|(until, _)| until <= Instant::now());
        let marker = guard.map_or(0, |(_, m)| m);
        let fast = r.balance.finish(ticket, now, ok && ready, marker);
        let retired = if fast {
            r.balance.stalled(&r.admitted, now, marker)
        } else {
            None
        };
        let idle = r.balance.in_flight() == 0;
        if let Some(slot) = retired {
            s.retire(self.dc, slot);
            self.hub.net.stats.slow_rotations.fetch_add(1, Relaxed);
            self.hub.retired.notify_waiters();
        }
        if idle
            || retired.is_some()
            || self
                .link
                .is_some_and(|(p, _, _)| matches!(p.zone, Zone::Cdn(_)))
        {
            self.hub.schedule.notify_one();
        }
        drop(s);
        self.hub.changed.notify_waiters();
        true
    }
    pub fn finish(mut self) -> bool {
        self.release(true)
    }
    fn submit(&mut self, plan: &Plan, query: ReadPart) -> Result<Reply> {
        let mut state = self.hub.state.lock().unwrap();
        let ticket = state
            .regions
            .get_mut(&self.dc)
            .unwrap()
            .admitted
            .get_mut(&self.request.unwrap())
            .expect("one permit per lease");
        // Stop this offset before opening its successor, without failing
        // other reads that still have replay credit on the same worker.
        if ticket
            .flight
            .as_ref()
            .is_some_and(|f| f.spent().writes > crate::ledger::MAX_REPLAYS)
        {
            return Err(Error::RetryBudget);
        }
        let origin = Origin {
            dc: self.dc,
            slot: ticket.slot,
        };
        let id = Physical {
            zone: plan.route.zone,
            index: origin.slot.index,
            tag: plan.tag(),
        };
        if id.zone == self.dc && matches!(id.zone, Zone::Media(_)) {
            ticket
                .flight
                .get_or_insert_with(|| Arc::new(Flight::default()));
        }
        let flight = ticket.flight.clone();
        if state.sockets.get(&id).is_some_and(|s| s.link.stopped()) {
            state.sockets.remove(&id);
        }
        // Move slot zero (even mid-handshake) into the normal worker pool.
        // A different authorization can never inherit a prepared session.
        if state
            .prepared
            .as_ref()
            .is_some_and(|p| p.id.zone == id.zone && id.index == 0)
        {
            let p = state.prepared.take().unwrap();
            if p.id == id && p.deadline > Instant::now() && !p.socket.link.stopped() {
                state.sockets.insert(id, p.socket);
            }
        }
        let socket = state
            .sockets
            .entry(id)
            .or_insert_with(|| self.hub.socket(id, plan, false));
        let reply = socket.link.submit_tracked(query, flight)?;
        self.hub.net.first(&self.hub.net.stats.first_request_ms);
        self.link = Some((id, socket.generation, origin.slot));
        socket.idle = None;
        *socket.usage.entry(origin).or_default() += 1;
        self.hub
            .net
            .stats
            .dispatched_bytes
            .fetch_add(PART as u64, Relaxed);
        Ok(reply)
    }
    pub async fn call(&mut self, plan: &Plan, query: impl Fn() -> ReadPart) -> Result<Answer> {
        // Only a retirement below may transfer a live permit between sockets.
        if self.link.is_some() {
            return Err(Error::Protocol);
        }
        for attempt in 0..=crate::ledger::MAX_REPLAYS {
            if attempt != 0 {
                self.hub.net.wait().await?;
            }
            let reply = self.submit(plan, query())?;
            if attempt != 0 {
                self.hub.net.stats.session_rehomes.fetch_add(1, Relaxed);
            }
            let slot = self.link.unwrap().2;
            let response = reply.get();
            tokio::pin!(response);
            loop {
                let notified = self.hub.retired.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let live = || {
                    self.hub.state.lock().unwrap().regions[&self.dc]
                        .balance
                        .owns(slot)
                };
                if !live() {
                    break;
                }
                tokio::select! {
                    _=&mut notified=>continue,
                    result=&mut response=>{
                        // This is the handoff point. A later retirement cannot
                        // invalidate an answer already accepted by this caller.
                        if live() { return result; }
                        break;
                    },
                }
            }
        }
        Err(Error::RetryBudget)
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.release(false);
    }
}

impl Hub {
    fn socket(self: &Arc<Self>, id: Physical, plan: &Plan, prepare: bool) -> Socket {
        let weak = Arc::downgrade(self);
        let generation = self.next();
        let link = Link::open(
            plan.clone(),
            self.net.clone(),
            self.keys.clone(),
            prepare,
            move || {
                if let Some(h) = weak.upgrade() {
                    h.timeout(id, generation);
                }
            },
        );
        Socket {
            link,
            generation,
            usage: HashMap::new(),
            idle: None,
        }
    }

    /// One unclaimed connection per account, no file queue or request permit.
    pub fn prepare(self: &Arc<Self>, plan: &Plan) -> bool {
        let zone = plan.route.zone;
        if !matches!(zone, Zone::Media(_)) || self.net.ready() != Ok(true) {
            return false;
        }
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        state.expire_preparation(now, &self.net);
        if state.prepared.is_some()
            || state
                .sockets
                .iter()
                .any(|(id, s)| id.zone == zone && !s.link.stopped())
        {
            return false;
        }
        let id = Physical {
            zone,
            index: 0,
            tag: plan.tag(),
        };
        state.prepared = Some(Prepared {
            id,
            socket: self.socket(id, plan, true),
            deadline: now + IDLE,
        });
        self.schedule.notify_one();
        true
    }

    pub fn register(&self, owner: u64) -> Result<()> {
        if self.state.lock().unwrap().jobs.insert(owner) {
            Ok(())
        } else {
            Err(Error::Host("duplicate_job"))
        }
    }
    pub fn next(&self) -> u64 {
        self.serial.fetch_add(1, Relaxed)
    }
    pub fn close(&self, owner: u64, dc: Option<i32>) {
        let mut state = self.state.lock().unwrap();
        if dc.is_none() {
            state.jobs.remove(&owner);
        }
        for (&id, r) in &mut state.regions {
            if dc.is_none_or(|n| id.id() == n) {
                r.queue.close(owner);
            }
        }
        drop(state);
        self.changed.notify_waiters();
    }
    fn timeout(&self, id: Physical, generation: u64) {
        let mut s = self.state.lock().unwrap();
        let Some(physical) = s.sockets.get(&id).filter(|p| p.generation == generation) else {
            return;
        };
        // One event per affected source DC even on a shared CDN session.
        let origins: Vec<_> = physical.usage.keys().copied().collect();
        for Origin { dc, slot } in origins {
            let r = s.regions.get_mut(&dc).unwrap();
            r.balance.timed_out(slot);
        }
    }
    #[cfg(test)]
    pub async fn grant(
        self: &Arc<Self>,
        owner: u64,
        source: Zone,
        offset: u64,
        priority: i32,
        fresh: bool,
    ) -> Result<Lease> {
        self.grant_while((owner, priority), source, offset, fresh, false, || true)
            .await
    }
    pub async fn grant_while(
        self: &Arc<Self>,
        (owner, priority): (u64, i32),
        source: Zone,
        offset: u64,
        fresh: bool,
        large: bool,
        current: impl Fn() -> bool,
    ) -> Result<Lease> {
        let dc = source;
        let demand = Demand {
            fresh,
            offset,
            id: self.next(),
        };
        let mut w = Waiting {
            hub: self.clone(),
            dc,
            owner,
            demand,
            admitted: false,
        };
        let maximum = if matches!(source, Zone::Regular(_)) {
            1
        } else {
            self.net.config.max_sessions
        };
        {
            let mut s = self.state.lock().unwrap();
            // The old queue is closed under this lock after publication. A late
            // poll cannot recreate a high-priority job on a previous source.
            if !current() {
                return Err(Error::Moved);
            }
            let r = s.regions.entry(dc).or_insert_with(|| Region {
                balance: Balance::new(maximum),
                queue: Queue::default(),
                admitted: BTreeMap::new(),
            });
            r.queue.request(owner, priority, demand, Instant::now());
        }
        let cap = self.net.config.max_requests.min(MAX_SESSIONS * WINDOW);
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let pause = self.net.wait().await?;
            {
                let mut s = self.state.lock().unwrap();
                if !current() {
                    return Err(Error::Moved);
                }
                // A full per-DC window is also the default account budget.
                // Count reservations across DCs, including displaced requests.
                let outstanding = s.regions.values().map(|r| r.admitted.len()).sum::<usize>();
                let now = Instant::now();
                let turn =
                    outstanding + 1 != cap || s.regions.len() == 1 || s.next_dc(now) == Some(dc);
                let r = s.regions.get_mut(&dc).unwrap();
                let n = r.balance.in_flight();
                let ready = outstanding < cap && turn && r.queue.head(n > 0, now) == Some(demand);
                if ready && fresh && large && matches!(source, Zone::Media(_)) {
                    r.balance.start_large(cap);
                }
                if ready && let Some(ticket) = r.balance.reserve(now, pause) {
                    r.queue.remove(owner, demand);
                    w.admitted = true;
                    self.net
                        .stats
                        .peak_in_flight_bytes
                        .fetch_max(((outstanding + 1) * PART) as u64, Relaxed);
                    self.net
                        .stats
                        .peak_dc_slots
                        .fetch_max(r.balance.count() as u64, Relaxed);
                    self.net
                        .stats
                        .peak_on_link
                        .fetch_max((ticket.depth / PART) as u64, Relaxed);
                    r.admitted.insert(demand.id, ticket);
                    debug_assert_eq!(r.admitted.len(), r.balance.in_flight());
                    s.last_dc = Some(dc);
                    drop(s);
                    self.changed.notify_waiters();
                    return Ok(Lease {
                        hub: self.clone(),
                        dc,
                        request: Some(demand.id),
                        link: None,
                    });
                }
            }
            notified.await;
        }
    }
}
