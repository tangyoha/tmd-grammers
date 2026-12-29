//! Account-level guard, main connection and per-DC authorization.
//! desktop-download owns every data socket, byte window and download queue.
mod desktop;
mod gate;
use crate::{Result, classify, cooldown::Cooldown, pacing::Pacer};
use grammers_client::{
    Client, InvocationError,
    sender::{RequestGate, SenderPoolRunner},
    tl,
};
use grammers_session::{Session, storages::MemorySession, types::DcOption, updates::UpdatesLike};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    convert::Infallible,
    future::Future,
    path::Path,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    sync::{Mutex as AsyncMutex, Notify, OnceCell, mpsc},
    time::{Instant, timeout_at},
};

const SLOW: Duration = Duration::from_secs(8);

const MAX_LINKS: usize = 8;

// An unattended batch must not turn repeated server warnings into an
// infinite wait/retry loop. The persisted server deadline is never capped.
const AUTO_WAIT_BUDGET: Duration = Duration::from_secs(300);

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DeadlineError {
    Expired,
    Stopped(&'static str),
}

impl DeadlineError {
    pub(crate) fn stage(self, timeout: &'static str) -> &'static str {
        match self {
            Self::Expired => timeout,
            Self::Stopped(reason) => reason,
        }
    }
}

pub(crate) enum ControlError {
    Stopped(&'static str),
    Rpc(InvocationError),
}

impl ControlError {
    fn stage(self, stage: &'static str) -> &'static str {
        match self {
            Self::Stopped(reason) => reason,
            Self::Rpc(error) => match classify(error) {
                "rpc_call_fail" => stage,
                other => other,
            },
        }
    }
}

#[derive(Default, Clone, Copy, serde::Serialize)]
struct Stats {
    imports: usize,
    cache_errors: usize,
    flood_waits: u64,
}

struct State {
    media_keys: HashMap<i32, [u8; 32]>,
    stats: Stats,
    paused_until: Instant,
    pause_total: Duration,
    wait_streak: Option<Duration>,
    cooldown: Option<Arc<Cooldown>>,
    fatal: Option<&'static str>,
    pacer: Pacer,
}
struct Shared {
    state: Mutex<State>,
    available: Notify,
    stopped: Notify,
    patience: Arc<()>,
}

// The media runner can outlive a cancelled permit. Avoid a strong cycle
// from the pool through the socket back to the pool.
struct Gate(Weak<Shared>);

struct AuthorizationCache {
    user_id: i64,
    save: Box<dyn Fn(DcOption) -> Result<()> + Send + Sync>,
}

pub struct FilePool {
    desktop: desktop::AccessState,
    salts: Arc<crate::salts::SaltBook>,
    control_observed: bool,
    cache: Option<AuthorizationCache>,
    main: Client,
    session: Arc<MemorySession>,
    api_id: i32,
    proxy: Option<String>,
    max_links: usize,
    init: Mutex<HashMap<i32, Weak<AsyncMutex<()>>>>,
    shared: Arc<Shared>,
}

impl FilePool {
    pub fn new(
        main: Client,
        session: Arc<MemorySession>,
        api_id: i32,
        proxy: Option<String>,
        max_links: usize,
    ) -> Result<Self> {
        if !(1..=MAX_LINKS).contains(&max_links) {
            return Err("invalid_connections");
        }
        let now = Instant::now();
        Ok(Self {
            desktop: desktop::AccessState::default(),
            salts: Arc::default(),
            control_observed: false,
            cache: None,
            main,
            session,
            api_id,
            proxy,
            max_links,
            init: Mutex::default(),
            shared: Arc::new(Shared {
                state: Mutex::new(State {
                    media_keys: HashMap::new(),
                    stats: Stats::default(),
                    paused_until: now,
                    pause_total: Duration::ZERO,
                    wait_streak: None,
                    cooldown: None,
                    fatal: None,
                    pacer: Pacer::default(),
                }),
                available: Notify::new(),
                stopped: Notify::new(),
                patience: Arc::default(),
            }),
        })
    }

    /// Call before launching the Grammers runner with the profile lock held.
    /// Restore the previous process's wait before even the identity check.
    pub fn protect_session(&mut self, dir: &Path, runner: &mut SenderPoolRunner) -> Result<()> {
        let (file, deadline) = Cooldown::open(dir)?;
        let mut state = self.shared.state.lock().unwrap();
        state.cooldown = Some(Arc::new(file));
        if let Some(deadline) = deadline {
            state.paused_until = state.paused_until.max(deadline);
            state.pacer.restore_wait(deadline);
            if deadline.saturating_duration_since(Instant::now()) > AUTO_WAIT_BUDGET {
                return Err("flood_wait");
            }
        }
        runner.set_request_gate(Arc::new(Gate(Arc::downgrade(&self.shared))));
        runner.set_salt_store(self.salts.clone());
        self.control_observed = true;
        Ok(())
    }

    /// While held, the main connection survives a longer silence. A send must
    /// not be repeated, so give its reply every chance. A large upload part
    /// can also take long to leave before anything comes back.
    #[must_use]
    pub fn patience(&self) -> Arc<()> {
        self.shared.patience.clone()
    }

    /// Updates are not used here. Only watch for the loss of the main
    /// connection and open it again, so the next link need not wait for it.
    pub async fn keep_main_open(&self, mut updates: mpsc::Receiver<UpdatesLike>) -> Infallible {
        let (mut wait, mut opened) = (0, Instant::now());
        while let Some(update) = updates.recv().await {
            if !matches!(update, UpdatesLike::ConnectionClosed) {
                continue;
            }
            // Slow down as well when each new connection is lost at once.
            if opened.elapsed() >= Duration::from_secs(64) {
                wait = 0;
            }
            while self.check_session().is_ok() {
                tokio::time::sleep(Duration::from_secs(wait)).await;
                wait = (wait * 2).clamp(1, 64);
                let ping = tl::functions::Ping { ping_id: 0 };
                let open = self.query_rpc(|| self.main.invoke(&ping));
                let open = self.control_timeout(Duration::from_secs(20), open).await;
                if matches!(open, Ok(Ok(_))) {
                    opened = Instant::now();
                    break;
                }
            }
        }
        std::future::pending().await
    }

    pub fn check_session(&self) -> Result<()> {
        self.shared.state.lock().unwrap().fatal.map_or(Ok(()), Err)
    }

    pub fn salts(&self) -> &crate::salts::SaltBook {
        &self.salts
    }

    /// Set a shared limit before accepting resident jobs.
    pub fn set_continuous_rate(&mut self, requests_per_second: u32) -> Result<()> {
        self.shared
            .state
            .lock()
            .unwrap()
            .pacer
            .set_rate(requests_per_second)
    }

    pub(crate) fn continuous(&self) -> bool {
        self.shared.state.lock().unwrap().pacer.continuous()
    }

    pub fn report(&self) -> serde_json::Value {
        let s = self.shared.state.lock().unwrap();
        let mut report = serde_json::json!(s.stats);
        report["connections"] = self.max_links.into();
        report["wait_ms"] = (s.pause_total.as_millis() as u64).into();
        report["cooldown_ms"] = (s
            .paused_until
            .saturating_duration_since(Instant::now())
            .as_millis() as u64)
            .into();
        report
    }

    #[cfg(test)]
    fn stats(&self) -> Stats {
        self.shared.state.lock().unwrap().stats
    }

    pub fn total_wait(&self) -> Duration {
        self.shared.state.lock().unwrap().pause_total
    }

    /// Capture a retry's starting point only while the gate is open. A
    /// completed wait from earlier in a large file has already been served.
    pub fn retry_mark(&self) -> Result<Duration> {
        let state = self.shared.state.lock().unwrap();
        if let Some(error) = state.fatal {
            return Err(error);
        }
        if state.paused_until > Instant::now() {
            return Err("flood_wait");
        }
        Ok(state.pause_total)
    }

    pub async fn wait_before_retry(&self, mark: Duration, delay: Duration) -> Result<()> {
        let end = Instant::now().checked_add(delay).ok_or("invalid_delay")?;
        loop {
            let changed = self.shared.available.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.retry_mark()? != mark {
                return Err("flood_wait");
            }
            if Instant::now() >= end {
                return Ok(());
            }
            let _ = timeout_at(end, changed).await;
        }
    }

    pub(crate) fn observe_primary(&self, error: &InvocationError) {
        if !self.control_observed {
            self.shared.observe(error);
        }
    }

    /// The host may preload session keys and persist newly imported DCs.
    /// Only preload keys bound to the verified primary login.
    pub fn with_dc_cache(
        mut self,
        user_id: i64,
        loaded: Vec<i32>,
        save: impl Fn(DcOption) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        let keys = loaded
            .into_iter()
            .filter_map(|dc| {
                let key = self.dc_key(dc).ok()?;
                Some((dc, Sha256::digest(key).into()))
            })
            .collect();
        self.shared.state.lock().unwrap().media_keys = keys;
        self.cache = Some(AuthorizationCache {
            user_id,
            save: Box::new(save),
        });
        self
    }

    pub fn pause(&self, seconds: u32) {
        self.shared.pause(seconds, None);
    }

    pub async fn wait_ready(&self) -> Result<()> {
        loop {
            let notified = self.shared.available.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let end = {
                let state = self.shared.state.lock().unwrap();
                if let Some(error) = state.fatal {
                    return Err(error);
                }
                state.paused_until
            };
            if end <= Instant::now() {
                return Ok(());
            }
            tokio::select! {
                _ = &mut notified => (),
                _ = tokio::time::sleep_until(end) => (),
            }
        }
    }

    // Keep one timeout budget across retries, lock contention and multi-step
    // authorization. Extend it only by non-overlapping server waits. Poll the
    // SAME future after an extension, especially for non-idempotent imports.
    pub(crate) async fn control_timeout<F: Future>(
        &self,
        budget: Duration,
        operation: F,
    ) -> std::result::Result<F::Output, DeadlineError> {
        // Register before inspecting the gate. A terminal reply on another
        // socket must interrupt this call even if its own socket stays silent.
        let stopped = self.shared.stopped.notified();
        tokio::pin!(stopped);
        stopped.as_mut().enable();
        let (mut deadline, mut counted) = {
            let state = self.shared.state.lock().unwrap();
            if let Some(error) = state.fatal {
                return Err(DeadlineError::Stopped(error));
            }
            (
                Instant::now().max(state.paused_until) + budget,
                state.pause_total,
            )
        };
        tokio::pin!(operation);
        loop {
            tokio::select! {
                biased;
                _ = &mut stopped => {}
                result = timeout_at(deadline, &mut operation) => {
                    if let Ok(value) = result {
                        self.check_session().map_err(DeadlineError::Stopped)?;
                        return Ok(value);
                    }
                }
            }
            let state = self.shared.state.lock().unwrap();
            if let Some(error) = state.fatal {
                return Err(DeadlineError::Stopped(error));
            }
            let total = state.pause_total;
            if total == counted {
                return Err(DeadlineError::Expired);
            }
            deadline += total - counted;
            counted = total;
        }
    }

    // Recheck immediately before each control RPC, including after any
    // locks, backoff or earlier RPC. A control-plane flood is still fatal.
    pub(crate) async fn control_rpc<T, F>(
        &self,
        call: impl FnOnce() -> F,
    ) -> std::result::Result<T, ControlError>
    where
        F: Future<Output = std::result::Result<T, InvocationError>>,
    {
        self.control_rpc_at(None, call).await
    }

    /// The same gate for lookups and upload parts. A few of them may leave
    /// together, so opening one link does not wait between its own queries.
    pub(crate) async fn query_rpc<T, F>(
        &self,
        call: impl FnOnce() -> F,
    ) -> std::result::Result<T, ControlError>
    where
        F: Future<Output = std::result::Result<T, InvocationError>>,
    {
        let response = self
            .invoke_control(None, Pacer::query_deadline, || Ok(call()))
            .await;
        self.check_session().map_err(ControlError::Stopped)?;
        response
    }

    /// A control call targets the primary login unless the caller explicitly
    /// selects a remote DC. Only a remote auth key can be repaired by import.
    pub(crate) async fn control_rpc_at<T, F>(
        &self,
        target: Option<i32>,
        call: impl FnOnce() -> F,
    ) -> std::result::Result<T, ControlError>
    where
        F: Future<Output = std::result::Result<T, InvocationError>>,
    {
        let response = self
            .invoke_control(target, Pacer::control_deadline, || Ok(call()))
            .await;
        self.check_session().map_err(ControlError::Stopped)?;
        response
    }

    /// A final send must retain its own reply, even when observing it or a
    /// sibling's error stops the session. Subsequent calls still stop at the gate.
    pub(crate) async fn publish_rpc<T, F>(
        &self,
        call: impl FnOnce() -> Result<F>,
    ) -> std::result::Result<T, ControlError>
    where
        F: Future<Output = std::result::Result<T, InvocationError>>,
    {
        let _patience = self.patience();
        self.invoke_control(None, Pacer::control_deadline, call)
            .await
    }

    async fn invoke_control<T, F>(
        &self,
        target: Option<i32>,
        deadline: fn(&mut Pacer, Instant) -> Option<Instant>,
        call: impl FnOnce() -> Result<F>,
    ) -> std::result::Result<T, ControlError>
    where
        F: Future<Output = std::result::Result<T, InvocationError>>,
    {
        loop {
            self.wait_ready().await.map_err(ControlError::Stopped)?;
            let at = deadline(&mut self.shared.state.lock().unwrap().pacer, Instant::now());
            let Some(at) = at else { break };
            tokio::time::sleep_until(at).await;
        }
        // Associate a remote rejection with exactly the generation that sent
        // the request. A delayed 401 must not invalidate a refreshed key.
        // Re-importing authorization can reuse the transport key. A late CDN
        // reply belongs to the import generation seen before sending the RPC.
        let observed = target.and_then(|dc| {
            let epoch = self.desktop.epoch(dc);
            self.media_marker(dc).map(|tag| (dc, epoch, tag))
        });
        let result = call().map_err(ControlError::Stopped)?.await;
        if let Err(error) = &result {
            self.observe_primary(error);
            if matches!(error,InvocationError::Rpc(r) if r.code == 401 && r.is("AUTH_KEY_UNREGISTERED"))
            {
                if target.is_none_or(|dc| self.session.home_dc_id().map_or(true, |home| home == dc))
                {
                    self.shared.authorization_lost();
                } else if let Some((dc, epoch, marker)) = observed {
                    let _guard = self.init_for(dc).lock_owned().await;
                    if self.desktop.epoch(dc) == epoch {
                        self.reject_marker(dc, marker);
                    }
                }
            }
        }
        result.map_err(ControlError::Rpc)
    }

    pub fn seed_routes(&self, options: &[tl::enums::DcOption]) {
        self.desktop.seed(options);
    }

    async fn import_into(&self, dc: i32) -> Result<()> {
        // desktop_access already holds the DC lock and retired the old marker.
        // Never observe one here and try to lock the same DC on import failure.
        if self.media_marker(dc).is_some() {
            return Err("media_auth_uncertain");
        }
        let export = tl::functions::auth::ExportAuthorization { dc_id: dc };
        let tl::enums::auth::ExportedAuthorization::Authorization(auth) = self
            .control_rpc(|| self.main.invoke(&export))
            .await
            .map_err(|e| e.stage("export_rpc_call_fail"))?;
        let import = tl::functions::auth::ImportAuthorization {
            id: auth.id,
            bytes: auth.bytes,
        };
        let result = self
            .control_rpc_at(Some(dc), || self.main.invoke_in_dc(dc, &import))
            .await
            .map_err(|e| e.stage("import_rpc_call_fail"))?;
        let tl::enums::auth::Authorization::Authorization(authorization) = result else {
            return Err("unauthorized");
        };
        self.finish_import(
            dc,
            match authorization.user {
                tl::enums::User::User(user) if !user.bot => Some(user.id),
                _ => None,
            },
        )
    }

    fn finish_import(&self, dc: i32, user: Option<i64>) -> Result<()> {
        if let Some(cache) = &self.cache {
            if user != Some(cache.user_id) {
                self.shared.state.lock().unwrap().media_keys.remove(&dc);
                return Err("identity_mismatch");
            }
            // The verified in-process authorization survives an optional
            // disk save failure. Never retain a second copy of the key.
            let option = self.session.dc_option(dc).ok().flatten();
            let tag = option
                .as_ref()
                .and_then(|o| o.auth_key.as_ref())
                .map(Sha256::digest);
            let saved = tag.is_some() && option.is_some_and(|o| (cache.save)(o).is_ok());
            let mut state = self.shared.state.lock().unwrap();
            if let Some(tag) = tag {
                state.media_keys.insert(dc, tag.into());
            } else {
                state.media_keys.remove(&dc);
            }
            state.stats.cache_errors += usize::from(!saved);
        }
        self.shared.state.lock().unwrap().stats.imports += 1;
        Ok(())
    }

    fn media_marker(&self, dc: i32) -> Option<[u8; 32]> {
        self.shared
            .state
            .lock()
            .unwrap()
            .media_keys
            .get(&dc)
            .copied()
    }

    fn reject_marker(&self, dc: i32, rejected: [u8; 32]) {
        {
            let mut state = self.shared.state.lock().unwrap();
            if state.media_keys.get(&dc) != Some(&rejected) {
                return;
            }
            state.media_keys.remove(&dc);
        }
        if let Some(cache) = &self.cache
            && let Ok(Some(mut option)) = self.session.dc_option(dc)
        {
            // Drop the cached authorization only. The sender owns the
            // transport key and will perform the next explicit import.
            option.auth_key = None;
            if (cache.save)(option).is_err() {
                self.shared.state.lock().unwrap().stats.cache_errors += 1;
            }
        }
    }

    fn remembered_key(&self, dc: i32) -> Result<Option<[u8; 256]>> {
        let tag = self.media_marker(dc);
        let Some(tag) = tag else {
            return Ok(None);
        };
        let option = self.session.dc_option(dc).map_err(|_| "session")?;
        if let Some(key) = option.and_then(|o| o.auth_key)
            && <[u8; 32]>::from(Sha256::digest(key)) == tag
        {
            return Ok(Some(key));
        }
        self.shared.state.lock().unwrap().media_keys.remove(&dc);
        Ok(None)
    }

    /// Coalesce same-DC imports without blocking unrelated DC handshakes.
    fn init_for(&self, dc: i32) -> Arc<AsyncMutex<()>> {
        let mut locks = self.init.lock().unwrap();
        locks.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = locks.get(&dc).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(AsyncMutex::new(()));
        locks.insert(dc, Arc::downgrade(&lock));
        lock
    }

    fn dc_key(&self, dc: i32) -> Result<[u8; 256]> {
        self.session
            .dc_option(dc)
            .map_err(|_| "session")?
            .and_then(|option| option.auth_key)
            .ok_or("missing_dc_key")
    }
}
#[cfg(test)]
mod tests;
