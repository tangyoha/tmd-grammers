//! IPC v2 only. All user credentials are handled inside the worker.
mod cli;
mod dc_cache;
#[cfg(windows)]
mod dpapi;
#[cfg(unix)]
#[path = "vault.rs"]
mod dpapi;
mod ipc;
mod login;
mod queue;
mod route;
use grammers_client::{Client, SenderPool, sender::ConnectionParams};
use grammers_session::{SessionData, storages::MemorySession, types::DcOption};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
#[cfg(any(windows, test))]
use std::fs;
use std::{path::PathBuf, sync::Arc, time::Duration};
use tdl_rust::{Result, classify, connections::FilePool, transfer};

struct Request {
    workdir: PathBuf,
    proxy_url: Option<String>,
    workers: usize,
    connections: usize,
    part_kib: usize,
    desktop_rate: Option<usize>,
    schedule: cli::Schedule,
    cache_media_auth: bool,
}

#[derive(Serialize, Deserialize)]
struct Account {
    api_id: i32,
    user_id: i64,
    dc: DcOption,
}

#[derive(Default)]
struct Failure {
    stage: Option<&'static str>,
    cooldown: Option<tokio::time::Instant>,
}

async fn run(mut req: Request, failure: &mut Failure) -> Result<Option<Value>> {
    let path = req.workdir.join(cli::SESSION);
    #[cfg(windows)]
    let protected = fs::read(&path).map_err(|_| "read_session")?;
    #[cfg(unix)]
    let protected = dpapi::read_private(&path)?;
    let account: Account =
        serde_json::from_slice(&dpapi::unprotect(&protected)?).map_err(|_| "invalid_session")?;
    if account.dc.auth_key.is_none() || account.api_id <= 0 || account.user_id <= 0 {
        return Err("session_mismatch");
    }
    let setup = ipc::handshake(&account, &req.workdir, &mut req.proxy_url).await?;
    serve_account(req, account, Some(setup), failure).await
}

async fn serve_account(
    req: Request,
    account: Account,
    setup: Option<ipc::Setup>,
    failure: &mut Failure,
) -> Result<Option<Value>> {
    let max_links = req.connections;
    let mut data = SessionData {
        home_dc: account.dc.id,
        ..Default::default()
    };
    data.dc_options.insert(data.home_dc, account.dc.clone());
    let cache = if req.cache_media_auth {
        let cache = dc_cache::Cache::new(&req.workdir, &account)?;
        {
            cache.restore_peers(&mut data);
        }
        let cached_dcs = cache.restore(&mut data);
        Some((cache, cached_dcs))
    } else {
        None
    };
    let params = ConnectionParams {
        proxy_url: req.proxy_url.clone(),
        retry_policy: Box::new(grammers_client::sender::NoRetries),
        ..Default::default()
    };
    let session = Arc::new(MemorySession::from(data));
    let mut pool = SenderPool::with_configuration(session.clone(), account.api_id, params);
    let home_options = (max_links > 1).then(|| pool.runner.initial_home_dc_options());
    let client = Client::new(pool.handle);
    let mut files = FilePool::new(
        client.clone(),
        session.clone(),
        account.api_id,
        req.proxy_url.clone(),
        max_links,
    )?;
    let protected = files.protect_session(&req.workdir, &mut pool.runner);
    // A saved wait can exceed the SDK's startup timeout. Hand it back before
    // dialing, keeping the same validated profile and binding on the next open.
    let until = files.cooldown_until();
    if setup.as_ref().is_some_and(|s| s.cooldown) && until > tokio::time::Instant::now() {
        failure.cooldown = Some(until);
        return Err("flood_wait");
    }
    protected?;
    files.set_continuous_rate(64)?;
    if let Some((cache, _)) = &cache {
        cache.restore_salts(files.salts());
    }
    files.wait_ready().await?;
    let initial = pool.runner.watch_first_setup();
    let _runner = tokio::spawn(pool.runner.run());
    let identity = tokio::time::timeout(Duration::from_secs(60), client.get_me()).await;
    failure.stage = Some(match *initial.borrow() {
        "connected" => "get_me",
        label => label,
    });
    failure.cooldown = Some(files.restart_at());
    files.check_session()?;
    let me = identity.map_err(|_| "login_timeout")?.map_err(classify)?;
    if me.is_bot() || me.id().bare_id() != Some(account.user_id) {
        return Err("identity_mismatch");
    }
    failure.stage = None;
    let persistence = cache.as_ref().map(|(cache, _)| cache.clone());
    let files = match cache {
        Some((cache, loaded)) => {
            files.with_dc_cache(account.user_id, loaded, move |dc| cache.save(dc))
        }
        // Even without on-disk caching, bind new imports to the verified
        // account for this process. No keys are loaded or saved here.
        None => files.with_dc_cache(account.user_id, Vec::new(), |_| Ok(())),
    };
    // Reuse the verified control connection's handshake without delaying
    // startup. A missing snapshot leaves normal route discovery in place.
    if let Some(options) = home_options.and_then(|mut rx| rx.try_recv().ok()) {
        files.seed_routes(&options);
    }

    let user = tdl_rust::user::Account::new(&client, &files, &session, me).await?;
    let result = ipc::serve(
        user,
        setup.ok_or("missing_handshake")?,
        &req,
        persistence.as_ref(),
    )
    .await;
    failure.cooldown = Some(files.restart_at());
    result?;
    Ok(None)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    // Never include request fields or library diagnostics in stderr.
    std::panic::set_hook(Box::new(|error| {
        if let Some(loc) = error.location() {
            let name = std::path::Path::new(loc.file())
                .file_name()
                .unwrap_or_default();
            eprintln!(
                "worker panic at {} line {}",
                name.to_string_lossy(),
                loc.line()
            );
        }
    }));
    let mut failure = Failure::default();
    let result = async {
        let args = std::env::args_os().skip(1).collect::<Vec<_>>();
        if let [mode] = args.as_slice()
            && mode == "--check-runtime"
        {
            return ipc::probe::run().await.map(Some);
        }
        #[cfg(windows)]
        if let [mode, root, relative, key, operation] = args.as_slice()
            && mode == "--repair-alias"
        {
            let profile = cli::profile_dir()?;
            let _lock = cli::lock_profile(&profile)?;
            let apply = match operation.to_str() {
                Some("--check") => false,
                Some("--apply") => true,
                _ => return Err("invalid_repair"),
            };
            ipc::repair::repair(
                std::path::Path::new(root),
                &profile,
                relative.to_str().ok_or("invalid_repair")?,
                key.to_str().ok_or("invalid_repair")?,
                apply,
            )?;
            return Ok(Some(json!({"ok":true,"applied":apply})));
        }
        if let [mode] = args.as_slice()
            && mode == "--login"
        {
            let (path, _lock) = cli::new_profile()?;
            return login::first(&path).await.map(Some);
        }

        let Some((req, _lock)) = cli::parse(args)? else {
            return Ok(None);
        };
        run(req, &mut failure).await
    }
    .await;
    match result {
        Ok(None) => std::process::ExitCode::SUCCESS,
        Ok(Some(out)) => {
            println!("{out}");
            std::process::ExitCode::SUCCESS
        }
        // A stuck writer may still hold stdout when the parent disappears.
        Err("output" | "output_backpressure") => std::process::ExitCode::FAILURE,
        Err(error) => {
            let mut response = json!({"ok": false, "error": error});
            if let Some(stage) = failure.stage {
                response["startup_stage"] = json!(stage);
            }
            if matches!(error, "flood_wait" | "transport_flood")
                && let Some(until) = failure.cooldown
                && let Some(left) = until.checked_duration_since(tokio::time::Instant::now())
                && !left.is_zero()
            {
                response["cooldown_ms"] = json!(left.as_nanos().div_ceil(1_000_000));
            }
            println!("{response}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn initial_failures_distinguish_socks_replies_from_the_encrypted_handshake() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let scratch = std::env::temp_dir().join(format!("tdl-setup-test-{}", std::process::id()));
        fs::create_dir(&scratch).unwrap();
        for (expected, code) in [
            ("proxy_auth", 255),
            ("proxy_denied", 2),
            ("proxy_target", 5),
            ("get_config", 0),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let (mut req, _) = cli::request(&["--user".into()], scratch.clone()).unwrap();
            req.proxy_url = Some(format!("socks5://{addr}"));
            let mut dc = SessionData::default().dc_options.remove(&3).unwrap();
            dc.auth_key = Some([7; 256]);
            dc.ipv4 = std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, addr.port());
            let account = Account {
                api_id: 1,
                user_id: 2,
                dc,
            };
            let peer = async {
                let (mut sock, _) = listener.accept().await.unwrap();
                assert_eq!(sock.read_u8().await.unwrap(), 5);
                let count = sock.read_u8().await.unwrap();
                sock.read_exact(&mut vec![0; count as usize]).await.unwrap();
                if code == 255 {
                    sock.write_all(&[5, 255]).await.unwrap();
                    return;
                }
                sock.write_all(&[5, 0]).await.unwrap();
                let mut target = [0; 10];
                sock.read_exact(&mut target).await.unwrap();
                assert_eq!(target[..8], [5, 1, 0, 1, 127, 0, 0, 1]);
                sock.write_all(&[5, code, 0, 1, 127, 0, 0, 1, 0, 1])
                    .await
                    .unwrap();
                if code == 0 {
                    // Consume one full encrypted initialization frame before EOF.
                    let n = sock.read_u32_le().await.unwrap() as usize;
                    assert!((64..4096).contains(&n));
                    sock.read_exact(&mut vec![0; n - 4]).await.unwrap();
                }
            };
            let mut failure = Failure::default();
            let (result, _) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(serve_account(req, account, None, &mut failure), peer)
            })
            .await
            .unwrap();
            assert_eq!(result, Err("network"));
            assert_eq!(failure.stage, Some(expected));
        }
        // No login or session was written on any of these failures.
        fs::remove_dir(scratch).unwrap();
    }
}
