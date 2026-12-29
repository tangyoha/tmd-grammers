//! Decode-time server signals and first-write admission shared by all senders.
//! No network awaits while the shared state lock is held.
use super::{
    AUTO_WAIT_BUDGET, Arc, Duration, Gate, Instant, InvocationError, RequestGate, SLOW, Shared,
};
use grammers_client::sender::{PING_DELAY, PoolWatch};

impl RequestGate for Gate {
    fn pool_watch(&self) -> PoolWatch {
        let Some(shared) = self.0.upgrade() else {
            return PoolWatch::Stopped;
        };
        let state = shared.state.lock().unwrap();
        if state.fatal.is_some() {
            return PoolWatch::Stopped;
        }
        // See `FilePool::patience`. Otherwise allow 10 seconds for the answer
        // to a ping.
        let patient = Arc::strong_count(&shared.patience) > 1;
        PoolWatch::Running {
            silence: if patient {
                Duration::from_secs(64)
            } else {
                PING_DELAY + Duration::from_secs(10)
            },
            total_pause: state.pause_total,
            paused_until: (state.paused_until > Instant::now()).then_some(state.paused_until),
        }
    }

    fn pace_file_frames(&self) -> bool {
        // A future server wait can interrupt a frame already serialized
        // on another connection. Keep file RPCs separable from the start.
        // This does not introduce a delay while bulk operation is healthy.
        true
    }

    fn file_deadline(&self, reserve: bool) -> Option<Instant> {
        let Some(shared) = self.0.upgrade() else {
            return Some(Instant::now() + SLOW);
        };
        let mut state = shared.state.lock().unwrap();
        let now = Instant::now();
        if state.fatal.is_some() {
            return Some(state.paused_until.max(now + SLOW));
        }
        if now < state.paused_until {
            return Some(state.paused_until);
        }
        state.pacer.reserve_frame(now, reserve)
    }

    fn observe(&self, error: &InvocationError) {
        if let Some(shared) = self.0.upgrade() {
            shared.observe(error);
        }
    }

    fn blocked_until(&self) -> Option<Instant> {
        let shared = self.0.upgrade()?;
        let state = shared.state.lock().unwrap();
        let now = Instant::now();
        if state.fatal.is_some() {
            return Some(state.paused_until.max(now + Duration::from_secs(60)));
        }
        (state.paused_until > now).then_some(state.paused_until)
    }
}

impl Shared {
    pub(super) fn authorization_lost(&self) {
        self.state
            .lock()
            .unwrap()
            .fatal
            .get_or_insert("unauthorized");
        self.available.notify_waiters();
        self.stopped.notify_waiters();
    }

    pub(super) fn observe(&self, error: &InvocationError) {
        // No duration is specified for transport 429. Stop the current
        // session and impose a conservative minimum restart cooldown.
        match error {
            e if crate::transport_flood(e) => self.pause(60, Some("transport_flood")),
            InvocationError::Rpc(r) if r.code == 429 => {
                self.pause(r.value.unwrap_or(0).max(60), Some("flood_wait"));
            }
            InvocationError::Rpc(r)
                if r.code == 420 && (r.is("FLOOD_WAIT") || r.is("FLOOD_PREMIUM_WAIT")) =>
            {
                match r.value {
                    Some(seconds) if seconds > 0 => self.pause(seconds, None),
                    _ => self.pause(60, Some("flood_wait")),
                }
            }
            InvocationError::Rpc(r) if r.code == 420 || r.is("FLOOD_*") => {
                self.pause(r.value.unwrap_or(0).max(60), Some("flood_wait"));
            }
            // A sibling RPC can lose its caller when the first failed part
            // cancels a batch. Do not lose a terminal session error with it.
            // An unregistered media key still has its own bounded refresh.
            InvocationError::Rpc(r)
                if r.is("AUTH_KEY_DUPLICATED")
                    || r.is("SESSION_REVOKED")
                    || r.is("SESSION_EXPIRED")
                    || (r.code == 401 && !r.is("AUTH_KEY_UNREGISTERED")) =>
            {
                let reason = if r.is("AUTH_KEY_DUPLICATED") {
                    "auth_key_duplicated"
                } else {
                    "unauthorized"
                };
                self.state.lock().unwrap().fatal.get_or_insert(reason);
                self.available.notify_waiters();
                self.stopped.notify_waiters();
            }
            _ => (),
        }
    }

    pub(super) fn pause(&self, seconds: u32, fatal: Option<&'static str>) {
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        let until = now + Duration::from_secs(seconds.max(1).into());
        let extension = until.saturating_duration_since(now.max(state.paused_until));
        state.pause_total += extension;
        let quiet = now.saturating_duration_since(state.paused_until);
        let budget_used = if let Some(streak) = &mut state.wait_streak {
            if quiet >= Duration::from_secs(3600) {
                *streak = Duration::ZERO;
            }
            *streak += extension;
            *streak
        } else {
            state.pause_total
        };
        state.paused_until = state.paused_until.max(until);
        state.pacer.on_wait(now, until);
        let fatal = fatal.or_else(|| (budget_used > AUTO_WAIT_BUDGET).then_some("flood_wait"));
        state.fatal = state.fatal.or(fatal);
        let cooldown = state.cooldown.clone();
        state.stats.flood_waits += 1;
        drop(state);
        self.available.notify_waiters();
        if fatal.is_some() {
            self.stopped.notify_waiters();
        }
        // The gate is already closed and no connection state lock is held.
        if !extension.is_zero()
            && let Some(file) = cooldown
            && let Err(error) = file.extend(until)
        {
            self.state.lock().unwrap().fatal.get_or_insert(error);
            self.available.notify_waiters();
            self.stopped.notify_waiters();
        }
    }
}
