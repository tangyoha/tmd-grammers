//! Exercise packaging, handshake, storage and engine wiring with no account.
//! Never start a sender runner or read any real account/session file.
use super::{engine, wire};
use crate::{Account, Result, cli, dpapi, login};
use grammers_client::{Client, SenderPool};
use grammers_session::{SessionData, storages::MemorySession};
use serde_json::{Value, json};
#[cfg(windows)]
use std::fs;
use std::{env, path::PathBuf, sync::Arc};
use tdl_rust::connections::FilePool;

const MARKER: &[u8] = b"TMD storage self-test v1";

async fn check(dir: PathBuf) -> Result<Value> {
    if !dir.is_absolute() || dir.file_name().is_none_or(|s| s != "tmd-runtime-check") {
        return Err("invalid_probe_path");
    }
    #[cfg(unix)]
    {
        let key = dpapi::key_path(&dir);
        let parent = key.parent().ok_or("invalid_probe_path")?;
        if key.file_name().is_none_or(|s| s != "probe.key")
            || parent.file_name().is_none_or(|s| s != "tmd-runtime-check")
        {
            return Err("invalid_probe_path");
        }
        dpapi::private_dir(&dir, true)?;
        // Unlike a logged-in worker this probe can start with empty mounts.
        // Root::open requires both protected directories before validating
        // the output path. Only create directories here, never a replacement
        // key or marker until the handshake and existing-state checks pass.
        dpapi::private_dir(parent, true)?;
    }
    #[cfg(windows)]
    fs::create_dir_all(&dir).map_err(|_| "create_profile")?;
    let _lock = cli::lock_profile(&dir)?;
    if dir.join(cli::SESSION).symlink_metadata().is_ok() {
        return Err("profile_exists");
    }
    let data = SessionData::default();
    let account = Account {
        api_id: 1,
        user_id: 1,
        dc: data
            .dc_options
            .get(&data.home_dc)
            .ok_or("invalid_dc")?
            .clone(),
    };
    let setup = wire::handshake(&account, &dir, &mut Some("offline".to_owned())).await?;
    if setup.root.output("../escape.bin", false).is_ok() {
        return Err("unsafe_root");
    }
    let marker = dir.join("probe.vault");
    let fresh = marker
        .symlink_metadata()
        .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound);
    #[cfg(unix)]
    dpapi::initialize(&dir, fresh)?;
    if fresh {
        login::save_protected(&marker, MARKER)?;
    }
    #[cfg(unix)]
    let raw = dpapi::read_private(&marker)?;
    #[cfg(windows)]
    let raw = fs::read(&marker).map_err(|_| "read_session")?;
    if raw == MARKER || dpapi::unprotect(&raw)? != MARKER {
        return Err("invalid_probe");
    }
    let (mut req, _) = cli::request(&["--user".into()], dir)?;
    req.proxy_url = Some("socks5://127.0.0.1:1".to_owned());
    let session = Arc::new(MemorySession::from(data));
    let sender = SenderPool::new(session.clone(), 1);
    let pool = FilePool::new(
        Client::new(sender.handle),
        session,
        1,
        req.proxy_url.clone(),
        req.connections,
    )?;
    let backend = engine::Backend::new(&req, &pool, req.workers)?;
    let mut result = json!({"ok":true, "v":wire::VERSION, "epoch":setup.epoch,
        "schedule":req.schedule, "storage": if fresh {"created"} else {"reused"}});
    backend.report(&mut result, req.part_kib * 1024);
    Ok(result)
}

pub(crate) async fn run() -> Result<Value> {
    let dir = env::var_os("TMD_PROFILE_DIR").ok_or("invalid_probe_path")?;
    check(dir.into()).await
}
