use super::*;

fn offline_client() -> (Client, Arc<MemorySession>) {
    let session = Arc::new(MemorySession::from(grammers_session::SessionData::default()));
    let pool = grammers_client::SenderPool::new(session.clone(), 1);
    (Client::new(pool.handle), session)
}

#[tokio::test(start_paused = true)]
async fn retry_sleep_is_interrupted_by_a_late_wire_warning() {
    let (client, session) = offline_client();
    let pool = FilePool::new(client, session, 1, None, 1).unwrap();
    let start = Instant::now();
    let (retry, ()) = tokio::join!(
        pool.wait_before_retry(Duration::ZERO, Duration::from_secs(10)),
        async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            pool.pause(30);
        }
    );
    assert_eq!(retry, Err("flood_wait"));
    assert_eq!(start.elapsed(), Duration::from_secs(1));
    pool.shared.pause(60, Some("transport_flood"));
    assert_eq!(
        pool.wait_before_retry(Duration::ZERO, Duration::from_secs(10))
            .await,
        Err("transport_flood")
    );
}

#[tokio::test(start_paused = true)]
async fn cumulative_wait_budget_stops_the_session_without_shortening_the_gate() {
    let (client, session) = offline_client();
    let pool = FilePool::new(client, session, 1, None, 1).unwrap();
    let start = Instant::now();
    pool.pause(200);
    pool.pause(200);
    pool.wait_ready().await.unwrap();
    assert_eq!(start.elapsed(), Duration::from_secs(200));

    pool.pause(100);
    assert!(pool.check_session().is_ok());
    pool.pause(3600);
    assert_eq!(pool.check_session(), Err("flood_wait"));
    assert_eq!(pool.total_wait(), Duration::from_secs(3800));
    let until = pool.shared.state.lock().unwrap().paused_until;
    assert_eq!(until.duration_since(start), Duration::from_secs(3800));
    assert_eq!(pool.wait_ready().await, Err("flood_wait"));
}

#[tokio::test]
async fn a_media_key_marker_requires_the_same_identity_key_and_pool() {
    let mut data = grammers_session::SessionData::default();
    let dc = if data.home_dc == 2 { 3 } else { 2 };
    data.dc_options.get_mut(&dc).unwrap().auth_key = Some([7; 256]);
    let session = Arc::new(MemorySession::from(data));
    let build = || FilePool::new(offline_client().0, session.clone(), 1, None, 1).unwrap();
    let pool = build().with_dc_cache(1, vec![], |_| Err("write_cache"));
    assert!(pool.remembered_key(dc).unwrap().is_none());
    for user in [Some(2), None] {
        assert_eq!(pool.finish_import(dc, user), Err("identity_mismatch"));
        assert!(pool.remembered_key(dc).unwrap().is_none());
    }
    assert_eq!((pool.stats().imports, pool.stats().cache_errors), (0, 0));
    pool.finish_import(dc, Some(1)).unwrap();
    // The disk cache failed. The server-verified key still belongs to this
    // process, never to another pool created without trusted preloads.
    assert_eq!((pool.stats().imports, pool.stats().cache_errors), (1, 1));
    assert!(pool.remembered_key(dc).unwrap().is_some());
    assert!(build().remembered_key(dc).unwrap().is_none());
    let restored = build().with_dc_cache(1, vec![dc], |_| Ok(()));
    assert!(restored.remembered_key(dc).unwrap().is_some());
    let mut option = session.dc_option(dc).unwrap().unwrap();
    option.auth_key = Some([8; 256]);
    session.set_dc_option(&option).await.unwrap();
    assert!(pool.remembered_key(dc).unwrap().is_none());
    assert!(restored.remembered_key(dc).unwrap().is_none());
    option.auth_key = Some([7; 256]);
    session.set_dc_option(&option).await.unwrap();
    assert!(pool.remembered_key(dc).unwrap().is_none());
    pool.finish_import(dc, Some(1)).unwrap();
    assert!(pool.remembered_key(dc).unwrap().is_some());
    option.auth_key = None;
    session.set_dc_option(&option).await.unwrap();
    assert!(pool.remembered_key(dc).unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn account_revocation_cancels_pending_operations_and_wakes_sleepers() {
    let (client, session) = offline_client();
    let pool = FilePool::new(client, session, 1, None, 1).unwrap();
    let start = Instant::now();
    let (rpc, delay, ()) = tokio::join!(
        pool.control_timeout(Duration::from_secs(60), std::future::pending::<()>()),
        pool.wait_before_retry(Duration::ZERO, Duration::from_secs(10)),
        async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            pool.shared.authorization_lost();
        }
    );
    assert_eq!(rpc, Err(DeadlineError::Stopped("unauthorized")));
    assert_eq!(delay, Err("unauthorized"));
    assert_eq!(start.elapsed(), Duration::from_secs(1));
    assert_eq!(pool.wait_ready().await, Err("unauthorized"));
}

#[tokio::test(start_paused = true)]
async fn a_single_control_operation_survives_overlapping_account_waits() {
    let (client, session) = offline_client();
    let pool = FilePool::new(client, session, 1, None, 1).unwrap();
    let start = Instant::now();
    let result = pool
        .control_timeout(Duration::from_secs(10), async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            pool.pause(30);
            pool.pause(5);
            pool.wait_ready().await.unwrap();
            42
        })
        .await;
    assert_eq!(result, Ok(42));
    assert_eq!(start.elapsed(), Duration::from_secs(32));
    assert_eq!(pool.report()["wait_ms"], 30_000);
}

#[tokio::test]
async fn a_rejected_key_cannot_reappear_after_a_failed_refresh() {
    let mut data = grammers_session::SessionData::default();
    let dc = if data.home_dc == 2 { 3 } else { 2 };
    data.dc_options.get_mut(&dc).unwrap().auth_key = Some([7; 256]);
    let session = Arc::new(MemorySession::from(data));
    let saves = Arc::new(Mutex::new(Vec::new()));
    let log = saves.clone();
    let pool = FilePool::new(offline_client().0, session, 1, None, 1)
        .unwrap()
        .with_dc_cache(1, vec![dc], move |o| {
            log.lock().unwrap().push((o.id, o.auth_key.is_some()));
            Ok(())
        });
    let stale = pool.media_marker(dc).unwrap();
    pool.reject_marker(dc, [0; 32]);
    assert_eq!(pool.media_marker(dc), Some(stale));
    // The offline sender cannot export a new authorization.
    assert!(pool.desktop_access(dc, Some(0)).await.is_err());
    assert!(pool.remembered_key(dc).unwrap().is_none());
    assert_eq!(saves.lock().unwrap().as_slice(), &[(dc, false)]);
}

#[tokio::test(start_paused = true)]
async fn a_few_queries_leave_together_and_never_hold_back_a_send() {
    let (client, session) = offline_client();
    let mut pool = FilePool::new(client, session, 1, None, 1).unwrap();
    pool.set_continuous_rate(64).unwrap();
    let start = Instant::now();
    for _ in 0..20 {
        assert!(pool.query_rpc(|| async { Ok(()) }).await.is_ok());
    }
    assert_eq!(start.elapsed(), Duration::from_secs(6));

    let start = Instant::now();
    for _ in 0..3 {
        assert!(pool.control_rpc(|| async { Ok(()) }).await.is_ok());
    }
    assert_eq!(start.elapsed(), Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn publication_keeps_its_direct_reply_even_when_the_session_stops() {
    let (client, session) = offline_client();
    let pool = FilePool::new(client, session, 1, None, 1).unwrap();
    let response = pool
        .publish_rpc(|| {
            Ok(async {
                pool.shared.pause(60, Some("transport_flood"));
                Ok(77)
            })
        })
        .await;
    assert!(matches!(response, Ok(77)));
    assert_eq!(pool.check_session(), Err("transport_flood"));
    let invoked = std::cell::Cell::new(false);
    let next = pool
        .publish_rpc(|| {
            invoked.set(true);
            Ok(async { Ok(()) })
        })
        .await;
    assert!(!invoked.get());
    assert!(matches!(
        next,
        Err(ControlError::Stopped("transport_flood"))
    ));
}

#[tokio::test(start_paused = true)]
async fn direct_flood_remains_a_rejection_and_stops_subsequent_calls() {
    let (client, session) = offline_client();
    let pool = FilePool::new(client, session, 1, None, 1).unwrap();
    let response = pool
        .publish_rpc(|| {
            Ok(async {
                Err::<(), _>(InvocationError::Rpc(grammers_client::sender::RpcError {
                    code: 429,
                    name: "FLOOD_WAIT".into(),
                    value: Some(400),
                    caused_by: None,
                }))
            })
        })
        .await;
    assert!(matches!(response, Err(ControlError::Rpc(InvocationError::Rpc(r))) if r.code == 429));
    assert_eq!(pool.check_session(), Err("flood_wait"));
    assert_eq!(pool.report()["cooldown_ms"], 400_000);
}

#[tokio::test(start_paused = true)]
async fn a_publication_only_arms_after_cooldown_and_pacing() {
    let (client, session) = offline_client();
    let mut pool = FilePool::new(client, session, 1, None, 1).unwrap();
    pool.set_continuous_rate(64).unwrap();
    pool.pause(20);
    let start = Instant::now();
    for delay in [20_000, 20_500] {
        let persist = || {
            assert_eq!(start.elapsed(), Duration::from_millis(delay));
            Ok(())
        };
        let publication = crate::user::delivery::Publication::new(&persist);
        let response = pool
            .publish_rpc(|| {
                publication.arm()?;
                Ok(async {
                    assert!(publication.started());
                    Ok(7)
                })
            })
            .await;
        assert!(matches!(response, Ok(7)));
    }
    let broken = crate::user::delivery::Publication::new(&|| Err("publish_storage"));
    let response = pool
        .publish_rpc(|| {
            broken.arm()?;
            Ok(async { Ok(7) })
        })
        .await;
    assert!(matches!(
        response,
        Err(ControlError::Stopped("publish_storage"))
    ));
    assert!(!broken.started());
}

#[tokio::test]
async fn a_send_in_flight_gets_the_longer_silence() {
    use grammers_client::sender::PoolWatch;
    let (client, session) = offline_client();
    let pool = FilePool::new(client, session, 1, None, 1).unwrap();
    let gate = Gate(Arc::downgrade(&pool.shared));
    let seconds = || match gate.pool_watch() {
        PoolWatch::Running { silence, .. } => silence.as_secs(),
        _ => panic!("the pool is running"),
    };
    let sent = pool.publish_rpc(|| Ok(async { Ok(seconds()) })).await;
    assert!(matches!(sent, Ok(64)));
    let asked = pool.query_rpc(|| async { Ok(seconds()) }).await;
    assert!(matches!(asked, Ok(15)));
}

#[tokio::test]
async fn a_lost_main_connection_is_tried_again_after_a_failed_attempt() {
    let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let std::net::SocketAddr::V4(address) = server.local_addr().unwrap() else {
        panic!("an IPv4 listener")
    };
    let mut data = grammers_session::SessionData::default();
    let home = data.home_dc;
    let dc = data.dc_options.get_mut(&home).unwrap();
    (dc.ipv4, dc.auth_key) = (address, Some([7; 256]));
    let session = Arc::new(MemorySession::from(data));
    let params = grammers_client::sender::ConnectionParams {
        retry_policy: Box::new(grammers_client::sender::NoRetries),
        ..Default::default()
    };
    let sender = grammers_client::SenderPool::with_configuration(session.clone(), 1, params);
    let pool = FilePool::new(Client::new(sender.handle), session, 1, None, 1).unwrap();
    let runner = tokio::spawn(sender.runner.run());
    let (lost, updates) = mpsc::channel(1);
    lost.send(UpdatesLike::ConnectionClosed).await.unwrap();
    let reconnects = async {
        // Hang up on the first attempt. There must be a second.
        for _ in 0..2 {
            drop(server.accept().await.unwrap());
        }
    };
    tokio::select! {
        never = pool.keep_main_open(updates) => match never {},
        result = tokio::time::timeout(Duration::from_secs(10), reconnects) => result.unwrap(),
    }
    runner.abort();
}
