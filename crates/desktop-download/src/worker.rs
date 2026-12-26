//! The only owner of reconnect, timeout feedback, and socket replacement.
//! Cancellation of the last waiter interrupts dialing and cooldown immediately.
use crate::{
    Error, Result,
    authorization::{Authorized, Keyring, Plan, Start, Temp},
    balance::Flight,
    ledger::{Call, Ledger},
    packet::{Answer, ReadPart},
    policy::Net,
    timing::{Retry, Watch},
    wire::{Wire, Zone},
};
use grammers_mtproto::envelope::Session;
use std::{
    sync::{Arc, atomic::Ordering::Relaxed},
    time::Duration,
};
use tokio::{
    sync::{Notify, mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, sleep, sleep_until},
};

pub(crate) struct Link {
    tx: mpsc::UnboundedSender<Call>,
    wake: Arc<Notify>,
    task: JoinHandle<()>,
}
impl Drop for Link {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) struct Reply {
    wake: Arc<Notify>,
    rx: oneshot::Receiver<Result<Answer>>,
}
impl Reply {
    pub async fn get(mut self) -> Result<Answer> {
        (&mut self.rx).await.map_err(|_| Error::LinkClosed)?
    }
}
impl Drop for Reply {
    fn drop(&mut self) {
        if self.rx.is_terminated() {
            return;
        }
        self.rx.close();
        self.wake.notify_one();
    }
}
impl Link {
    /// Hold a reply at the worker/lease boundary to test retirement races
    /// deterministically. There is no socket or authorization in this fixture.
    #[cfg(test)]
    pub fn held_replies() -> (Self, mpsc::UnboundedReceiver<Call>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (
            Self {
                tx,
                wake: Arc::new(Notify::new()),
                task: tokio::spawn(std::future::pending()),
            },
            rx,
        )
    }
    pub fn open(
        plan: Plan,
        net: Arc<Net>,
        keys: Arc<Keyring>,
        prepare: bool,
        timed_out: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        // At most 256 requests per job are admitted by the scheduler. A link can
        // own migrated work from several DCs and must not block the scheduler lock.
        let (tx, rx) = mpsc::unbounded_channel();
        let wake = Arc::new(Notify::new());
        let worker = Worker {
            net,
            keys,
            plan,
            rx,
            wake: wake.clone(),
            timed_out: Box::new(timed_out),
        };
        let task = tokio::spawn(worker.run(prepare));
        Self { tx, wake, task }
    }
    #[cfg(test)]
    pub fn submit(&self, query: ReadPart) -> Result<Reply> {
        self.submit_tracked(query, None)
    }
    pub fn submit_tracked(&self, query: ReadPart, flight: Option<Arc<Flight>>) -> Result<Reply> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Call {
                query,
                reply,
                flight,
            })
            .map_err(|_| Error::LinkClosed)?;
        Ok(Reply {
            rx,
            wake: self.wake.clone(),
        })
    }
    pub fn stopped(&self) -> bool {
        self.tx.is_closed() || self.task.is_finished()
    }
}

struct Worker {
    net: Arc<Net>,
    keys: Arc<Keyring>,
    plan: Plan,
    rx: mpsc::UnboundedReceiver<Call>,
    wake: Arc<Notify>,
    timed_out: Box<dyn Fn() + Send + Sync>,
}
struct Activity(Arc<Net>);
impl Activity {
    fn open(net: &Arc<Net>, zone: Zone) -> Self {
        let stats = &net.stats;
        net.first(&stats.first_connect_ms);
        let c = stats.active_sessions.fetch_add(1, Relaxed) + 1;
        stats.peak_sessions.fetch_max(c, Relaxed);
        match zone {
            Zone::Regular(_) => &stats.normal_connections,
            Zone::Media(_) => &stats.media_connections,
            Zone::Cdn(_) => &stats.cdn_connections,
        }
        .fetch_add(1, Relaxed);
        Self(net.clone())
    }
}
impl Drop for Activity {
    fn drop(&mut self) {
        self.0.stats.active_sessions.fetch_sub(1, Relaxed);
    }
}

struct State {
    // Only the first connection can run without a request. From the first
    // submit onward the ordinary last-waiter cancellation rules apply.
    preparing: bool,
    ledger: Ledger,
    retry: Retry,
    watch: Watch,
    failures: u8,
    replacements: u8,
}
impl State {
    fn new(preparing: bool) -> Result<Self> {
        Ok(Self {
            preparing,
            ledger: Ledger::new(Session::new(0, 0).map_err(|_| Error::Auth)?, vec![]),
            retry: Retry::default(),
            watch: Watch::new(Instant::now()),
            failures: 0,
            replacements: 0,
        })
    }
}

async fn interruptible<T>(
    state: &mut State,
    rx: &mut mpsc::UnboundedReceiver<Call>,
    wake: &Notify,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::pin!(work);
    loop {
        state.ledger.prune();
        if !state.preparing && !state.ledger.busy() {
            return Err(Error::Cancelled);
        }
        tokio::select! {
            result=&mut work=>return result,
            _=wake.notified()=>(),
            cmd=rx.recv()=>match cmd {
                Some(c) => {
                    state.preparing = false;
                    state.ledger.push(c);
                }
                None => return Err(Error::Cancelled)
            }
        }
    }
}

impl Worker {
    async fn run(mut self, prepare: bool) {
        let mut state = match State::new(prepare) {
            Ok(s) => s,
            Err(e) => {
                self.stop(e);
                return;
            }
        };
        // One subscription spans the whole connection, including silent
        // sockets, key exchange, paused reads, reconnects and retry sleeps.
        // Drop serve before draining so no socket can outlive the account.
        let net = self.net.clone();
        let error = tokio::select! {
            biased;
            reason = net.terminal_error() => reason,
            result = self.serve(&mut state) => result.err().unwrap_or(Error::Cancelled),
        };
        state.ledger.drain(error);
        self.stop(error);
    }
    fn stop(&mut self, error: Error) {
        self.rx.close();
        while let Ok(call) = self.rx.try_recv() {
            let _ = call.reply.send(Err(error));
        }
    }
    async fn serve(&mut self, state: &mut State) -> Result<()> {
        let mut current: Option<Arc<Temp>> = None;
        let mut connected_before = false;
        loop {
            state.ledger.prune();
            while !state.preparing && !state.ledger.busy() {
                let Some(call) = self.rx.recv().await else {
                    return Ok(());
                };
                state.ledger.push(call);
            }
            let mut stream = None;
            if current.as_ref().is_none_or(|k| !k.live()) {
                // Only a first dial with queued work may overlap another
                // link's key exchange. Preparation never adds a waiter.
                let early = !connected_before
                    && !state.preparing
                    && state.ledger.busy()
                    && state.failures == 0;
                let auth = interruptible(
                    state,
                    &mut self.rx,
                    &self.wake,
                    self.keys.acquire(&self.plan, &self.net, early),
                )
                .await;
                let Authorized { temp, start } = match auth {
                    Ok(a) => a,
                    Err(Error::Cancelled) => continue,
                    Err(e) => return Err(e),
                };
                if let Some(Start::Bound {
                    wire,
                    session,
                    acks,
                }) = start
                {
                    state.ledger.replace_key(session, acks);
                    stream = Some(Ok(wire));
                } else {
                    let session =
                        Session::new(temp.first_salt, temp.offset).map_err(|_| Error::Auth)?;
                    state.ledger.replace_key(session, vec![]);
                    if let Some(Start::Probed { budget, wire }) = start {
                        // Binding and the last cancellation can wake the
                        // same select. Never promote an abandoned probe.
                        state.ledger.prune();
                        if !state.ledger.busy() {
                            continue;
                        }
                        state.retry.connect_timeout(budget);
                        stream = Some(wire);
                    }
                }
                current = Some(temp);
            }
            let temp = current.as_ref().unwrap();
            let candidate = match stream {
                Some(w) => w,
                None => {
                    let route = &self.plan.route;
                    let hint = self.net.dial_hint(route.zone.id());
                    let budget = state.retry.connect_timeout(hint);
                    interruptible(
                        state,
                        &mut self.rx,
                        &self.wake,
                        route.connect(&self.net, budget),
                    )
                    .await
                }
            };
            state.preparing = false;
            let result = match candidate {
                Ok(mut w) => {
                    if connected_before {
                        self.net.stats.socket_reconnects.fetch_add(1, Relaxed);
                    }
                    connected_before = true;
                    let _active = Activity::open(&self.net, self.plan.route.zone);
                    state.retry.connected();
                    state.watch.connected(Instant::now());
                    state.ledger.connected();
                    self.stream(&mut w, state, temp).await
                }
                // A plain req_pq never used the shared key. A -404 here
                // costs one network retry and cannot invalidate the binding.
                Err(Error::KeyExpired) => Err(Error::Io),
                Err(e) => Err(e),
            };
            let error = match result {
                Ok(()) => return Ok(()),
                Err(e) => e,
            };
            let stats = &self.net.stats;
            state.ledger.prune();
            if !state.ledger.busy() && matches!(error, Error::Eof | Error::Io) {
                stats.idle_closes.fetch_add(1, Relaxed);
                continue;
            }
            let delay = match error {
                Error::Cancelled => continue,
                Error::Paused => {
                    match interruptible(state, &mut self.rx, &self.wake, self.net.wait()).await {
                        Ok(_) | Err(Error::Cancelled) => continue,
                        Err(e) => return Err(e),
                    }
                }
                Error::KeyExpired => {
                    temp.revoke();
                    state.replacements += 1;
                    stats.expired_keys.fetch_add(1, Relaxed);
                    if state.replacements > 2 {
                        return Err(Error::Auth);
                    }
                    Duration::ZERO
                }
                Error::ReceiveTimeout => {
                    stats.receive_timeouts.fetch_add(1, Relaxed);
                    (self.timed_out)();
                    Duration::ZERO
                }
                Error::ConnectTimeout => {
                    state.retry.connect_timed_out();
                    stats.connect_timeouts.fetch_add(1, Relaxed);
                    Duration::ZERO
                }
                Error::Eof => {
                    stats.media_eof.fetch_add(1, Relaxed);
                    state.retry.after_loss()
                }
                Error::Io => {
                    stats.media_io.fetch_add(1, Relaxed);
                    state.retry.after_loss()
                }
                Error::BadFrame => {
                    stats.media_decode.fetch_add(1, Relaxed);
                    return Err(error);
                }
                _ => return Err(error),
            };
            if !state.ledger.busy() {
                continue;
            }
            state.failures += 1;
            if state.failures > 10 {
                stats.unhandled_disconnects.fetch_add(1, Relaxed);
                return Err(Error::RetryBudget);
            }
            if !delay.is_zero() {
                match interruptible(state, &mut self.rx, &self.wake, async {
                    sleep(delay).await;
                    Ok(())
                })
                .await
                {
                    Ok(()) | Err(Error::Cancelled) => (),
                    Err(e) => return Err(e),
                }
            }
        }
    }

    async fn stream(&mut self, wire: &mut Wire, state: &mut State, temp: &Temp) -> Result<()> {
        let stream = Arc::new(());
        loop {
            state.ledger.prune();
            while let Ok(job) = self.rx.try_recv() {
                state.ledger.push(job);
            }
            while let Some(mut packet) = wire.pop(&self.net)? {
                let n = state.ledger.receive(&mut packet, temp, &self.net)?;
                state.retry.valid_packet();
                if n > 0 {
                    state.failures = 0;
                    state.replacements = 0;
                }
            }
            if !temp.live() {
                return Err(Error::KeyExpired);
            }
            let now = Instant::now();
            if !state.ledger.busy() {
                state.watch.idle();
            }
            let (blocked, _) = self.net.guard.status()?;
            let waiting = blocked > now;
            if !waiting {
                if state.ledger.busy() && state.watch.expired(now) {
                    return Err(Error::ReceiveTimeout);
                }
                if let Some(frame) = state.ledger.send(temp, &self.net)? {
                    wire.write(&frame.bytes, &self.net).await?;
                    let sent = Instant::now();
                    state.ledger.written(&frame, sent, &stream);
                    if frame.expect {
                        state.watch.sent(sent, frame.size);
                    }
                    continue;
                }
            }
            let wake = if waiting {
                state.watch.pause(now, blocked);
                blocked
            } else {
                state
                    .ledger
                    .deadline()
                    .into_iter()
                    .chain(state.watch.deadline().filter(|_| state.ledger.busy()))
                    .min()
                    .unwrap_or(now + Duration::from_secs(60))
            };
            tokio::select! {
                _=sleep_until(wake)=>(),
                _=self.wake.notified()=>(),
                reply=self.rx.recv()=>match reply {Some(c)=>state.ledger.push(c), None=>return Ok(())},
                read=wire.read()=>{read?;state.watch.read(Instant::now());}
            }
        }
    }
}
