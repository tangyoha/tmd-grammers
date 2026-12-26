//! Account-wide feedback and accounting, independent from any file or socket.
use crate::timing::dial_budget;
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::time::{Instant, sleep_until};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Eof,
    Io,
    ConnectTimeout,
    ReceiveTimeout,
    BadFrame,
    Protocol,
    Route,
    Auth,
    Unregistered,
    KeyExpired,
    Rebind,
    AuthorizationLost,
    Limit(u32),
    Wait(u32),
    Server,
    Missing,
    Migrated(i32),
    Reference,
    Token,
    InvalidFile,
    Transfer,
    RetryBudget,
    Moved,
    LinkClosed,
    Paused,
    Cancelled,
    Host(&'static str),
}

impl Error {
    pub fn stage(self) -> &'static str {
        match self {
            Self::Eof => "media_eof",
            Self::Io => "media_io",
            Self::ConnectTimeout => "media_connect_timeout",
            Self::ReceiveTimeout => "media_receive_timeout",
            Self::BadFrame => "media_decode",
            Self::Protocol => "media_protocol",
            Self::Route => "media_route",
            Self::Auth => "media_authentication",
            Self::Unregistered => "media_dc_unauthorized",
            Self::KeyExpired => "media_temp_expired",
            Self::Rebind => "media_bind",
            Self::AuthorizationLost => "unauthorized",
            Self::Limit(_) | Self::Wait(_) => "flood_wait",
            Self::Server => "media_server",
            Self::Missing => "file_id_invalid",
            Self::Migrated(_) => "file_migrate",
            Self::Reference => "file_reference",
            Self::Token => "cdn_token_invalid",
            Self::InvalidFile => "media_integrity",
            Self::Transfer => "media_rpc",
            Self::RetryBudget => "media_retry_exhausted",
            Self::Moved => "media_reassigned",
            Self::LinkClosed => "media_link_closed",
            Self::Paused => "media_paused",
            Self::Cancelled => "cancelled",
            Self::Host(e) => e,
        }
    }
    pub(crate) fn transport(status: u32) -> Self {
        match status {
            404 => Self::KeyExpired,
            429 => Self::Limit(60),
            444 => Self::Route,
            _ => Self::Protocol,
        }
    }
    pub(crate) fn rpc(code: i32, name: &str) -> Self {
        if matches!(code, 420 | 429) || name.starts_with("FLOOD_") {
            let (kind, seconds) = name
                .rsplit_once('_')
                .and_then(|(kind, n)| n.parse::<u32>().ok().map(|s| (kind, s)))
                .unwrap_or((name, 0));
            if code == 420 && seconds > 0 && matches!(kind, "FLOOD_WAIT" | "FLOOD_PREMIUM_WAIT") {
                return Self::Wait(seconds);
            }
            return Self::Limit(seconds.max(60));
        }
        match (code, name) {
            (303, s) if s.starts_with("FILE_MIGRATE_") => s[13..]
                .parse::<i16>()
                .ok()
                .filter(|&dc| dc > 0)
                .map_or(Self::Protocol, |dc| Self::Migrated(dc.into())),
            (_, "AUTH_KEY_PERM_EMPTY") => Self::KeyExpired,
            (400, "ENCRYPTED_MESSAGE_INVALID") | (406, "AUTH_KEY_DUPLICATED") => {
                Self::AuthorizationLost
            }
            (401, "AUTH_KEY_UNREGISTERED") => Self::Unregistered,
            (401, _) => Self::AuthorizationLost,
            (400, "FILE_ID_INVALID") => Self::Missing,
            (400, s) if s.starts_with("FILE_REFERENCE_") || s == "FILEREF_UPGRADE_NEEDED" => {
                Self::Reference
            }
            (400, "FILE_TOKEN_INVALID" | "REQUEST_TOKEN_INVALID") => Self::Token,
            (500..=599, _) => Self::Server,
            _ => Self::Transfer,
        }
    }
}

/// A host persists server waits across operations and process restarts.
/// The monotonically increasing marker excludes delayed samples from growth.
pub trait Guard: Send + Sync {
    fn status(&self) -> Result<(Instant, u64)>;
    /// Notify every suspended waiter after publishing a terminal failure.
    fn stopped(&self) -> &tokio::sync::Notify;
    fn pause(&self, seconds: u32);
    /// Stop the current run and persist at least the reported cooldown.
    fn limit(&self, seconds: u32);
    /// Stop the account on loss of its primary authorization.
    fn authorization_lost(&self);
}

#[derive(Clone)]
pub struct Config {
    pub api_id: i32,
    pub proxy: Option<String>,
    pub ipv6: bool,
    pub max_sessions: usize,
    pub max_requests: usize,
    pub rate: Option<usize>,
}
impl Config {
    pub fn new(api_id: i32, proxy: Option<String>) -> Self {
        Self {
            api_id,
            proxy,
            ipv6: false,
            max_sessions: crate::MAX_SESSIONS,
            max_requests: crate::WINDOW * crate::MAX_SESSIONS,
            rate: None,
        }
    }
}

macro_rules! counters {
    ($($field:ident),* $(,)?)=>{
        #[derive(Default)]
        pub(crate) struct Metrics {$(pub $field:AtomicU64,)*}
        #[derive(Default, Debug, Clone, Copy)]
        pub struct Snapshot {$(pub $field:u64,)*}
        impl Metrics {
            pub fn snapshot(&self)->Snapshot {Snapshot{$($field:self.$field.load(Relaxed),)*}}
        }
    };
}
counters! {
    media_eof,media_io,media_decode,socket_reconnects,session_replays,
    receive_timeouts,cdn_redirects,cdn_parts,media_keys_bound,data_errors,
    unhandled_disconnects,part_retries,flood_waits,file_requests,peak_dc_slots,
    peak_on_link,active_sessions,peak_sessions,protocol_fixes,session_resets,
    expired_keys,connect_timeouts,probes,containers,media_connections,normal_connections,
    cdn_connections,acknowledgments,state_requests,server_errors,session_rehomes,slow_rotations,
    idle_closes,peak_file_frames_1s,dispatched_bytes,verified_bytes,
    first_request_ms,first_bind_ms,first_connect_ms,first_file_ms,last_probe_ms,
    probe_successes,probe_socket_ms,probe_handshake_ms,probe_socket_ready,
    peak_probe_ms,last_probe_duration_ms,first_regular_probe_ms,first_media_probe_ms,
    first_probe_socket_ms,
    peak_in_flight_bytes,
}

pub(crate) struct Net {
    pub config: Config,
    pub guard: Arc<dyn Guard>,
    pub stats: Metrics,
    start: Instant,
    sent: Mutex<VecDeque<Instant>>,
    dials: Mutex<Dials>,
}

/// How long the latest connections needed, shared by every worker and key
/// exchange. Without it each of them rediscovers a slow network by timing out.
#[derive(Default)]
struct Dials {
    by_dc: HashMap<i32, Duration>,
    last: Duration,
}

impl Net {
    pub fn new(config: Config, guard: Arc<dyn Guard>) -> Result<Self> {
        if config.api_id <= 0
            || config.rate == Some(0)
            || config.max_sessions == 0
            || config.max_requests == 0
            || config.proxy.as_deref().is_some_and(|p| {
                !["socks5://", "socks4://", "http://"]
                    .iter()
                    .any(|s| p.starts_with(s))
            })
        {
            return Err(Error::Route);
        }
        Ok(Self {
            config,
            guard,
            stats: Metrics::default(),
            start: Instant::now(),
            sent: Mutex::default(),
            dials: Mutex::default(),
        })
    }
    /// The wait a new connection to this DC should start with. Zero means that
    /// nothing has connected yet.
    pub fn dial_hint(&self, dc: i32) -> Duration {
        let dials = self.dials.lock().unwrap();
        let known = dials.by_dc.get(&dc).copied().unwrap_or_default();
        known.max(dials.last)
    }
    pub fn dialed(&self, dc: i32, took: Duration) {
        let budget = dial_budget(took);
        let mut dials = self.dials.lock().unwrap();
        dials.by_dc.insert(dc, budget);
        dials.last = budget;
    }
    /// Milestones use one engine-relative monotonic clock. Zero means not reached.
    pub fn elapsed_ms(&self) -> u64 {
        (self.start.elapsed().as_millis() as u64).max(1)
    }
    pub fn first(&self, milestone: &AtomicU64) {
        let _ = milestone.compare_exchange(0, self.elapsed_ms(), Relaxed, Relaxed);
    }
    pub fn requests_last_second(&self) -> usize {
        let now = Instant::now();
        self.sent
            .lock()
            .unwrap()
            .iter()
            .rev()
            .take_while(|t| now.duration_since(**t) < Duration::from_secs(1))
            .count()
    }
    pub fn observed(&self, e: Error) -> Error {
        match e {
            Error::Wait(seconds) => {
                self.guard.pause(seconds);
                self.stats.flood_waits.fetch_add(1, Relaxed);
            }
            Error::Limit(seconds) => {
                self.guard.limit(seconds);
                self.stats.flood_waits.fetch_add(1, Relaxed);
            }
            Error::AuthorizationLost => self.guard.authorization_lost(),
            Error::InvalidFile => {
                self.stats.data_errors.fetch_add(1, Relaxed);
            }
            Error::Server => {
                self.stats.server_errors.fetch_add(1, Relaxed);
            }
            _ => (),
        }
        e
    }
    pub fn ready(&self) -> Result<bool> {
        Ok(self.guard.status()?.0 <= Instant::now())
    }
    /// Only the explicit server reply can authorize repeating these control
    /// calls. Never retry a lost acknowledgement or an authorization change.
    pub async fn control<T, F: Future<Output = Result<T>>>(
        &self,
        mut call: impl FnMut() -> F,
    ) -> Result<T> {
        let mut errors = 0;
        loop {
            self.wait().await?;
            match call().await {
                Err(e @ Error::Wait(_)) => {
                    self.observed(e);
                }
                Err(e @ (Error::Limit(_) | Error::AuthorizationLost)) => {
                    return Err(self.observed(e));
                }
                Err(Error::Server) if errors < 7 => {
                    self.observed(Error::Server);
                    tokio::select! {
                        biased;
                        reason = self.terminal_error() => return Err(reason),
                        _ = tokio::time::sleep(Duration::from_secs(1 << errors)) => (),
                    }
                    errors += 1;
                }
                result => return result,
            }
        }
    }
    /// Register before reading status so a concurrent stop cannot be lost.
    /// A wake alone is not proof of failure. Always read the account reason.
    pub(crate) async fn terminal_error(&self) -> Error {
        loop {
            let stopped = self.guard.stopped().notified();
            tokio::pin!(stopped);
            stopped.as_mut().enable();
            if let Err(reason) = self.guard.status() {
                return reason;
            }
            stopped.await;
        }
    }
    pub async fn wait(&self) -> Result<u64> {
        loop {
            let stopped = self.guard.stopped().notified();
            tokio::pin!(stopped);
            stopped.as_mut().enable();
            let (end, marker) = self.guard.status()?;
            if end <= Instant::now() {
                return Ok(marker);
            }
            tokio::select! {
                _ = sleep_until(end) => (),
                _ = stopped => (),
            }
        }
    }
    /// Called immediately before building a frame. The count includes replays.
    /// The caller may always send uncharged service messages when the gate is open.
    pub fn take(&self, want: usize) -> Result<(usize, Option<Instant>)> {
        let (end, _) = self.guard.status()?;
        let now = Instant::now();
        if end > now {
            return Ok((0, Some(end)));
        }
        let mut recent = self.sent.lock().unwrap();
        while recent
            .front()
            .is_some_and(|t| now.duration_since(*t) >= Duration::from_secs(1))
        {
            recent.pop_front();
        }
        let left = self
            .config
            .rate
            .unwrap_or(usize::MAX)
            .saturating_sub(recent.len());
        let count = want.min(left);
        recent.extend(std::iter::repeat_n(now, count));
        self.stats
            .peak_file_frames_1s
            .fetch_max(recent.len() as u64, Relaxed);
        let until = (count < want).then(|| recent[0] + Duration::from_secs(1));
        Ok((count, until))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    pub struct Local(Mutex<(Instant, u64)>, tokio::sync::Notify);
    impl Guard for Local {
        fn stopped(&self) -> &tokio::sync::Notify {
            &self.1
        }
        fn status(&self) -> Result<(Instant, u64)> {
            Ok(*self.0.lock().unwrap())
        }
        fn pause(&self, n: u32) {
            let mut t = self.0.lock().unwrap();
            t.0 = t.0.max(Instant::now() + Duration::from_secs(n.into()));
            t.1 += 1;
        }
        fn limit(&self, seconds: u32) {
            self.pause(seconds);
        }
        fn authorization_lost(&self) {}
    }
    pub fn guard() -> Arc<dyn Guard> {
        Arc::new(Local(
            Mutex::new((Instant::now(), 0)),
            tokio::sync::Notify::new(),
        ))
    }
    pub fn test_net() -> Arc<Net> {
        Arc::new(Net::new(Config::new(1, None), guard()).unwrap())
    }
    #[tokio::test(start_paused = true)]
    async fn control_rpcs_respect_shared_waits_and_do_not_repeat_unauthorized_calls() {
        let net = test_net();
        let mut replies = vec![
            Err(Error::AuthorizationLost),
            Err(Error::Server),
            Err(Error::Wait(9)),
        ];
        let start = Instant::now();
        net.observed(Error::Wait(5));
        let r: Result<()> = net
            .control(|| std::future::ready(replies.pop().unwrap()))
            .await;
        assert_eq!(r, Err(Error::AuthorizationLost));
        assert_eq!(start.elapsed(), Duration::from_secs(15));
        assert_eq!(net.stats.snapshot().flood_waits, 2);
        assert_eq!(
            net.control(|| std::future::ready(Err::<(), _>(Error::Limit(60))))
                .await,
            Err(Error::Limit(60))
        );
        assert!(!net.ready().unwrap());
    }
    #[tokio::test(start_paused = true)]
    async fn limits_are_shared_across_connections_and_apply_per_request() {
        let mut cfg = Config::new(1, None);
        cfg.rate = Some(3);
        let net = Net::new(cfg, guard()).unwrap();
        assert_eq!(net.take(2).unwrap().0, 2);
        assert_eq!(net.take(6).unwrap().0, 1);
        assert_eq!(net.requests_last_second(), 3);
        net.first(&net.stats.first_request_ms);
        let t = Instant::now();
        assert_eq!(net.take(1).unwrap(), (0, Some(t + Duration::from_secs(1))));
        net.observed(Error::rpc(420, "FLOOD_PREMIUM_WAIT_71"));
        net.observed(Error::transport(429));
        assert_eq!(net.take(1).unwrap(), (0, Some(t + Duration::from_secs(71))));
        assert_eq!(net.wait().await.unwrap(), 2);
        assert_eq!(t.elapsed(), Duration::from_secs(71));
        assert_eq!(net.requests_last_second(), 0);
        net.first(&net.stats.first_request_ms);
        assert_eq!(net.stats.snapshot().first_request_ms, 1);
        assert_eq!(net.take(10).unwrap().0, 3);
        assert_eq!(net.stats.snapshot().flood_waits, 2);
        assert_eq!(Error::rpc(420, "FLOOD_WAIT"), Error::Limit(60));
        assert_eq!(Error::rpc(303, "FILE_MIGRATE_4"), Error::Migrated(4));
        assert_eq!(Error::rpc(401, "AUTH_KEY_PERM_EMPTY"), Error::KeyExpired);
    }

    #[test]
    fn a_slow_connection_teaches_its_dc_and_the_next_new_one() {
        let net = test_net();
        let secs = |dc| net.dial_hint(dc).as_secs();
        assert_eq!((secs(4), secs(5)), (0, 0));
        net.dialed(4, Duration::from_millis(2900));
        assert_eq!((secs(4), secs(5)), (4, 4));
        // A fast answer elsewhere does not erase what this DC needed.
        net.dialed(5, Duration::from_millis(90));
        assert_eq!((secs(4), secs(5), secs(1)), (4, 1, 1));
        net.dialed(4, Duration::from_millis(90));
        assert_eq!((secs(4), secs(5)), (1, 1));
    }

    struct Stop(std::sync::atomic::AtomicBool, tokio::sync::Notify, Instant);
    impl Guard for Stop {
        fn status(&self) -> Result<(Instant, u64)> {
            if self.0.load(Relaxed) {
                return Err(Error::AuthorizationLost);
            }
            Ok((self.2, 1))
        }
        fn stopped(&self) -> &tokio::sync::Notify {
            &self.1
        }
        fn pause(&self, _: u32) {}
        fn limit(&self, _: u32) {
            self.authorization_lost();
        }
        fn authorization_lost(&self) {
            self.0.store(true, Relaxed);
            self.1.notify_waiters();
        }
    }
    pub fn stoppable_net(delay: Duration) -> Arc<Net> {
        let guard = Stop(
            false.into(),
            tokio::sync::Notify::new(),
            Instant::now() + delay,
        );
        Arc::new(Net::new(Config::new(1, None), Arc::new(guard)).unwrap())
    }
    #[tokio::test(start_paused = true)]
    async fn terminal_failure_interrupts_server_backoff_without_retrying() {
        let net = stoppable_net(Duration::ZERO);
        let start = Instant::now();
        let control = net.control(|| std::future::ready(Err::<(), _>(Error::Server)));
        tokio::pin!(control);
        assert!(futures_util::poll!(&mut control).is_pending());
        net.observed(Error::AuthorizationLost);
        assert_eq!(control.await, Err(Error::AuthorizationLost));
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(net.stats.snapshot().server_errors, 1);
    }
    #[tokio::test(start_paused = true)]
    async fn fatal_during_a_long_pause_wakes_all_file_waiters_immediately() {
        let net = stoppable_net(Duration::from_secs(300));
        let start = Instant::now();
        let a = net.wait();
        let b = net.wait();
        tokio::pin!(a, b);
        assert!(futures_util::poll!(&mut a).is_pending());
        assert!(futures_util::poll!(&mut b).is_pending());
        net.observed(Error::AuthorizationLost);
        assert_eq!(a.await, Err(Error::AuthorizationLost));
        assert_eq!(b.await, Err(Error::AuthorizationLost));
        assert_eq!(start.elapsed(), Duration::ZERO);
    }
    #[tokio::test(start_paused = true)]
    async fn limits_preserve_the_server_duration_and_do_not_recharge_control_errors() {
        let net = test_net();
        let now = Instant::now();
        assert_eq!(Error::rpc(420, "FLOOD_WAIT_0"), Error::Limit(60));
        assert_eq!(Error::rpc(420, "FLOOD_PREMIUM_WAIT_7"), Error::Wait(7));
        assert_eq!(Error::rpc(420, "FLOOD_OTHER_401"), Error::Limit(401));
        assert_eq!(Error::rpc(429, "FLOOD_WAIT_12"), Error::Limit(60));
        assert_eq!(Error::transport(429), Error::Limit(60));
        net.observed(Error::rpc(429, "FLOOD_WAIT_305"));
        net.observed(Error::Host("flood_wait"));
        assert_eq!(net.guard.status(), Ok((now + Duration::from_secs(305), 1)));
        assert_eq!(net.stats.snapshot().flood_waits, 1);
        assert_eq!(Error::Unregistered.stage(), "media_dc_unauthorized");
        assert_eq!(Error::AuthorizationLost.stage(), "unauthorized");
    }
}
