//! Control-plane adapter for one resident desktop download engine.
//! The host owns persistent credentials and account waits. The engine owns
//! all download sockets, temporary keys, request windows and file retries.
use super::*;
use desktop_download as desktop;

#[derive(Default)]
pub(super) struct AccessState {
    options: OnceCell<Vec<tl::enums::DcOption>>,
    pub(super) dial: OnceCell<Duration>,
    epochs: Mutex<HashMap<i32, u64>>,
    unconfirmed: Mutex<std::collections::HashSet<i32>>,
}

impl AccessState {
    pub(super) fn epoch(&self, dc: i32) -> u64 {
        self.epochs
            .lock()
            .unwrap()
            .get(&dc)
            .copied()
            .unwrap_or_default()
    }

    fn check_import(&self, dc: i32) -> desktop::Result<()> {
        if self.unconfirmed.lock().unwrap().contains(&dc) {
            return Err(desktop::Error::Host("media_auth_uncertain"));
        }
        Ok(())
    }

    // Called with the per-DC lock held, after export and admission. A cancelled
    // or unanswered import must not be repeated by the next waiting file.
    pub(super) async fn track_import<T>(
        &self,
        dc: i32,
        call: impl Future<Output = std::result::Result<T, InvocationError>>,
    ) -> std::result::Result<T, InvocationError> {
        self.unconfirmed.lock().unwrap().insert(dc);
        let reply = call.await;
        if reply.is_ok() || matches!(&reply, Err(InvocationError::Rpc(r)) if !r.is("TIMEOUT")) {
            self.unconfirmed.lock().unwrap().remove(&dc);
        }
        reply
    }

    pub(super) fn seed(&self, options: &[tl::enums::DcOption]) {
        if !options.is_empty() {
            let _ = self.options.set(options.to_vec());
        }
    }
}

struct AccountGuard(Arc<Shared>);

impl desktop::Guard for AccountGuard {
    fn stopped(&self) -> &Notify {
        &self.0.stopped
    }
    fn status(&self) -> desktop::Result<(Instant, u64)> {
        let state = self.0.state.lock().unwrap();
        if let Some(reason) = state.fatal {
            return Err(desktop::Error::Host(reason));
        }
        let marker = state.stats.flood_waits;
        Ok((state.paused_until, marker))
    }
    fn pause(&self, seconds: u32) {
        self.0.pause(seconds, None);
    }
    fn limit(&self, seconds: u32) {
        self.0.pause(seconds.max(60), Some("flood_wait"));
    }
    fn authorization_lost(&self) {
        self.0.authorization_lost();
    }
}

impl FilePool {
    pub fn desktop_engine(&self, workers: usize, rate: Option<usize>) -> Result<desktop::Engine> {
        let mut config = desktop::Config::new(self.api_id, self.proxy.clone());
        config.max_sessions = self.max_links;
        config.max_requests = workers;
        config.rate = rate;
        let guard = Arc::new(AccountGuard(self.shared.clone()));
        let engine = desktop::Engine::new(config, guard).map_err(|e| e.stage())?;
        if let (Some(took), Ok(home)) = (self.desktop.dial.get(), self.session.home_dc_id()) {
            engine.seed_dial(home, *took);
        }
        let mut state = self.shared.state.lock().unwrap();
        let total = state.pause_total;
        state.wait_streak.get_or_insert(total);
        Ok(engine)
    }

    /// A hint may use an already confirmed DC authorization. Never discover
    /// routes, export/import, or wait behind an authorization change for it.
    pub fn prepare_desktop(&self, engine: &desktop::Engine, dc: i32) -> bool {
        let Some(options) = self.desktop.options.get() else {
            return false;
        };
        let Ok(_guard) = self.init_for(dc).try_lock_owned() else {
            return false;
        };
        let Ok(home) = self.session.home_dc_id() else {
            return false;
        };
        let home = dc == home;
        let key = if home {
            self.dc_key(dc).ok()
        } else if self.desktop.check_import(dc).is_ok() {
            self.remembered_key(dc).ok().flatten()
        } else {
            None
        };
        let Some(key) = key else { return false };
        engine.prepare(
            dc,
            options,
            desktop::Access {
                key,
                version: self.desktop.epoch(dc),
                home,
            },
        )
    }

    pub(crate) async fn desktop_config(&self) -> desktop::Result<Vec<tl::enums::DcOption>> {
        let options = self
            .desktop
            .options
            .get_or_try_init(|| async {
                let tl::enums::Config::Config(config) = self
                    .control_rpc(|| self.main.invoke(&tl::functions::help::GetConfig {}))
                    .await
                    .map_err(|e| desktop::Error::Host(e.stage("routes_rpc_call_fail")))?;
                if config.dc_options.is_empty() {
                    return Err(desktop::Error::Route);
                }
                Ok(config.dc_options)
            })
            .await?;
        Ok(options.clone())
    }

    pub(crate) async fn desktop_access(
        &self,
        dc: i32,
        stale: Option<u64>,
    ) -> desktop::Result<desktop::Access> {
        use desktop::Error;
        let _guard = self.init_for(dc).lock_owned().await;
        self.wait_ready().await.map_err(Error::Host)?;
        let home = dc == self.session.home_dc_id().map_err(|_| Error::Auth)?;
        if home {
            if stale.is_some() {
                self.shared.authorization_lost();
                return Err(Error::AuthorizationLost);
            }
            return Ok(desktop::Access {
                key: self.dc_key(dc).map_err(Error::Host)?,
                version: 0,
                home,
            });
        }
        // Only the first caller observing a stale generation may repair it.
        // Never hold a synchronous state lock across the two authorization RPCs.
        self.desktop.check_import(dc)?;
        let mut version = self.desktop.epoch(dc);
        let mut key = self.remembered_key(dc).map_err(Error::Host)?;
        if key.is_none() || stale == Some(version) {
            if let Some(stale_key) = key {
                self.reject_marker(dc, Sha256::digest(stale_key).into());
            }
            self.import_into(dc).await.map_err(|reason| {
                if let Err(fatal) = self.check_session() {
                    return Error::Host(fatal);
                }
                match reason {
                    "unauthorized" => Error::Unregistered,
                    "network" | "rpc_timeout" | "dc_timeout" | "resolve_timeout"
                    | "sender_dropped" => Error::Host("media_auth_uncertain"),
                    _ => Error::Host(reason),
                }
            })?;
            key = self.remembered_key(dc).map_err(Error::Host)?;
            if key.is_none() {
                return Err(Error::Unregistered);
            }
            version = version.checked_add(1).ok_or(Error::Auth)?;
            self.desktop.epochs.lock().unwrap().insert(dc, version);
        }
        Ok(desktop::Access {
            key: key.ok_or(Error::Unregistered)?,
            version,
            home,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use desktop::Guard;
    use grammers_session::SessionData;

    fn pool() -> FilePool {
        let mut data = SessionData::default();
        data.dc_options.get_mut(&data.home_dc).unwrap().auth_key = Some([3; 256]);
        let session = Arc::new(MemorySession::from(data));
        let sender = grammers_client::SenderPool::new(session.clone(), 1);
        FilePool::new(Client::new(sender.handle), session, 1, None, 4).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn desktop_and_control_share_the_same_wait_and_terminal_limit() {
        let pool = pool();
        let guard = AccountGuard(pool.shared.clone());
        let start = Instant::now();
        guard.pause(7);
        pool.pause(3);
        assert_eq!(guard.status().unwrap(), (start + Duration::from_secs(7), 2));
        assert_eq!(pool.report()["flood_waits"], 2);
        pool.wait_ready().await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_secs(7));
        guard.limit(305);
        assert_eq!(pool.check_session(), Err("flood_wait"));
        assert_eq!(pool.report()["cooldown_ms"], 305_000);
        assert_eq!(guard.status(), Err(desktop::Error::Host("flood_wait")));
    }

    #[tokio::test]
    async fn preparation_is_cache_only_and_never_competes_with_an_import() {
        let pool = pool();
        let engine = pool.desktop_engine(128, None).unwrap();
        let home = pool.session.home_dc_id().unwrap();
        let foreign = if home == 2 { 3 } else { 2 };
        assert!(!pool.prepare_desktop(&engine, home));
        let opts: Vec<_> = [home, foreign]
            .into_iter()
            .map(|id| {
                tl::enums::DcOption::Option(tl::types::DcOption {
                    id,
                    ip_address: "127.0.0.1".into(),
                    port: 1,
                    ipv6: false,
                    tcpo_only: true,
                    media_only: true,
                    cdn: false,
                    r#static: true,
                    secret: None,
                    this_port_only: false,
                })
            })
            .collect();
        pool.seed_routes(&opts);
        assert!(!pool.prepare_desktop(&engine, foreign));
        let busy = pool.init_for(home).lock_owned().await;
        assert!(!pool.prepare_desktop(&engine, home));
        drop(busy);
        assert!(pool.prepare_desktop(&engine, home));
        assert!(!pool.prepare_desktop(&engine, home));
        assert_eq!(engine.snapshot().file_requests, 0);
    }

    #[tokio::test]
    async fn cancelled_import_is_not_repeated_by_another_file_on_the_same_dc() {
        let state = AccessState::default();
        {
            let pending = state.track_import::<()>(3, std::future::pending());
            tokio::pin!(pending);
            assert!(futures_util::poll!(&mut pending).is_pending());
        }
        assert_eq!(
            state.check_import(3),
            Err(desktop::Error::Host("media_auth_uncertain"))
        );
        assert_eq!(state.check_import(2), Ok(()));
        state
            .track_import(2, std::future::ready(Ok(())))
            .await
            .unwrap();
        assert_eq!(state.check_import(2), Ok(()));
    }

    #[tokio::test]
    async fn late_media_401_cannot_evict_a_refreshed_import_with_the_same_key() {
        let mut data = SessionData::default();
        let dc = if data.home_dc == 2 { 3 } else { 2 };
        data.dc_options.get_mut(&dc).unwrap().auth_key = Some([7; 256]);
        let session = Arc::new(MemorySession::from(data));
        let sender = grammers_client::SenderPool::new(session.clone(), 1);
        let pool = FilePool::new(Client::new(sender.handle), session, 1, None, 1)
            .unwrap()
            .with_dc_cache(1, vec![dc], |_| Ok(()));
        for refreshed in [true, false] {
            let result = pool
                .control_rpc_at(Some(dc), || async {
                    if refreshed {
                        let _lock = pool.init_for(dc).lock_owned().await;
                        pool.finish_import(dc, Some(1)).unwrap();
                        pool.desktop.epochs.lock().unwrap().insert(dc, 1);
                    }
                    Err::<(), _>(InvocationError::Rpc(grammers_client::sender::RpcError {
                        code: 401,
                        name: "AUTH_KEY_UNREGISTERED".into(),
                        value: None,
                        caused_by: None,
                    }))
                })
                .await;
            assert!(matches!(result, Err(ControlError::Rpc(_))));
            assert_eq!(pool.remembered_key(dc).unwrap().is_some(), refreshed);
            assert_eq!(pool.check_session(), Ok(()));
        }
    }

    #[tokio::test]
    async fn only_primary_unregistration_is_terminal_for_control_calls() {
        for target in [None, Some(true), Some(false)] {
            let pool = pool();
            let home = pool.session.home_dc_id().unwrap();
            let dc = target.map(|primary| if primary { home } else { home + 1 });
            let result = pool
                .control_rpc_at(dc, || async {
                    Err::<(), _>(InvocationError::Rpc(grammers_client::sender::RpcError {
                        code: 401,
                        name: "AUTH_KEY_UNREGISTERED".into(),
                        value: None,
                        caused_by: None,
                    }))
                })
                .await;
            if target == Some(false) {
                assert!(matches!(result, Err(ControlError::Rpc(_))));
                assert_eq!(pool.check_session(), Ok(()));
            } else {
                assert!(matches!(result, Err(ControlError::Stopped("unauthorized"))));
                assert_eq!(pool.check_session(), Err("unauthorized"));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn only_an_hour_without_a_server_wait_renews_the_resident_budget() {
        for (quiet, expected) in [(3599, Err("flood_wait")), (3600, Ok(()))] {
            let mut pool = pool();
            pool.proxy = Some("socks5://127.0.0.1:1".to_string());
            let _engine = pool.desktop_engine(128, None).unwrap();
            let guard = AccountGuard(pool.shared.clone());
            guard.pause(200);
            pool.pause(100); // overlapping interval, not charged twice
            tokio::time::advance(Duration::from_secs(200 + quiet)).await;
            guard.pause(101);
            assert_eq!(pool.check_session(), expected);
            assert_eq!(pool.report()["wait_ms"], 301_000);
            assert_eq!(pool.report()["flood_waits"], 3);
        }
    }

    #[tokio::test]
    async fn desktop_supports_explicit_direct_and_never_imports_a_stale_home_key() {
        let pool = pool();
        let dc = pool.session.home_dc_id().unwrap();
        assert!(pool.desktop_engine(128, None).is_ok());
        let access = pool.desktop_access(dc, None).await.unwrap();
        assert!(access.home && access.key == [3; 256]);
        assert!(matches!(
            pool.desktop_access(dc, Some(0)).await,
            Err(desktop::Error::AuthorizationLost)
        ));
        assert_eq!(pool.stats().imports, 0);
        assert_eq!(pool.wait_ready().await, Err("unauthorized"));
    }
}
