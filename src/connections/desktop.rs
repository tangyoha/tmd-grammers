//! Control-plane adapter for one resident desktop download engine.
//! The host owns persistent credentials and account waits. The engine owns
//! all download sockets, temporary keys, request windows and file retries.
use super::*;
use desktop_download as desktop;

#[derive(Default)]
pub(super) struct AccessState {
    options: OnceCell<Vec<tl::enums::DcOption>>,
    epochs: Mutex<HashMap<i32, u64>>,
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

    pub(super) fn seed(&self, options: &[tl::enums::DcOption]) {
        if !options.is_empty() {
            let _ = self.options.set(options.to_vec());
        }
    }
}

/// Without a reply nobody knows whether an import was accepted. It only signs
/// this login in to one more DC, so a fresh export may simply import it again.
/// Telegram Desktop does the same for the next request that needs the DC.
async fn import_again<F: Future<Output = Result<()>>>(mut import: impl FnMut() -> F) -> Result<()> {
    for _ in 0..2 {
        match import().await {
            Err(
                "network" | "rpc_timeout" | "dc_timeout" | "resolve_timeout" | "sender_dropped",
            ) => {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            result => return result,
        }
    }
    import().await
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
        let mut state = self.shared.state.lock().unwrap();
        let total = state.pause_total;
        state.wait_streak.get_or_insert(total);
        Ok(engine)
    }

    /// Connect to every DC that this login has used, so that the first file
    /// does not wait for a new connection and a key exchange.
    pub fn warm(&self, engine: &desktop::Engine) {
        let Some(options) = self.desktop.options.get() else {
            return;
        };
        let mut dcs: Vec<i32> = {
            let state = self.shared.state.lock().unwrap();
            state.media_keys.keys().copied().collect()
        };
        dcs.extend(self.session.home_dc_id());
        for dc in dcs {
            if let Ok(key) = self.dc_key(dc) {
                engine.warm(options, dc, key);
            }
        }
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
        let mut version = self.desktop.epoch(dc);
        let mut key = self.remembered_key(dc).map_err(Error::Host)?;
        if key.is_none() || stale == Some(version) {
            if let Some(stale_key) = key {
                self.reject_marker(dc, Sha256::digest(stale_key).into());
            }
            import_again(|| self.import_into(dc))
                .await
                .map_err(|reason| {
                    if let Err(fatal) = self.check_session() {
                        return Error::Host(fatal);
                    }
                    match reason {
                        "unauthorized" => Error::Unregistered,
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

    #[tokio::test(start_paused = true)]
    async fn only_an_import_without_a_reply_is_made_again_and_at_most_twice() {
        for (replies, expected) in [
            (vec![Err("network"), Err("sender_dropped"), Ok(())], Ok(())),
            (vec![Err("network"); 3], Err("network")),
            (vec![Err("unauthorized")], Err("unauthorized")),
        ] {
            let mut left = replies.into_iter();
            let result = import_again(|| std::future::ready(left.next().unwrap())).await;
            assert_eq!((result, left.next()), (expected, None));
        }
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
