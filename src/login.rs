//! First authorization only. NDJSON is read from a bounded, cancellable
//! channel. No phone number, proxy secret or challenge is put on argv.
mod flow;
mod telegram;

use super::{
    Account, Client, ConnectionParams, MemorySession, Result, SenderPool, SessionData, classify,
    dpapi,
};
use grammers_session::Session;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, BufRead, Read, Write},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::{sync::mpsc, time::timeout};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Login {
    api_id: i32,
    api_hash: String,
    method: String,
    #[serde(default)]
    phone: String,
    expected_user_id: Option<i64>,
    #[serde(default)]
    proxy: crate::route::Route,
}

impl Login {
    fn validate(&self) -> Result<()> {
        if self.api_id <= 0
            || self.expected_user_id.is_some_and(|id| id <= 0)
            || self.api_hash.len() != 32
            || !self.api_hash.bytes().all(|b| b.is_ascii_hexdigit())
            || !match self.method.as_str() {
                "qr" => self.phone.is_empty(),
                "phone" => {
                    (6..=16).contains(&self.phone.len())
                        && self.phone.starts_with('+')
                        && !self.phone.starts_with("+0")
                        && self.phone[1..].bytes().all(|c| c.is_ascii_digit())
                }
                _ => false,
            }
        {
            return Err("invalid_login");
        }
        Ok(())
    }
}

fn emit(event: Value) -> Result<()> {
    let mut out = io::stdout().lock();
    writeln!(out, "{event}")
        .and_then(|_| out.flush())
        .map_err(|_| "output")
}
fn frame(reader: &mut impl BufRead) -> Result<Option<Value>> {
    let mut buf = Vec::new();
    let n = reader
        .take(16384)
        .read_until(b'\n', &mut buf)
        .map_err(|_| "input")?;
    if n == 0 {
        return Ok(None);
    }
    if !buf.ends_with(b"\n") {
        return Err("invalid_frame");
    }
    serde_json::from_slice(&buf)
        .map(Some)
        .map_err(|_| "invalid_login")
}
fn input() -> mpsc::Receiver<Result<Value>> {
    let (send, recv) = mpsc::channel(1);
    std::thread::spawn(move || {
        let mut r = io::stdin().lock();
        while let Some(v) = frame(&mut r).transpose() {
            let last = v.is_err();
            if send.blocking_send(v).is_err() || last {
                break;
            }
        }
    });
    recv
}

fn verify_owner(expected: Option<i64>, actual: i64) -> Result<i64> {
    if actual <= 0 || expected.is_some_and(|id| id != actual) {
        return Err("account_mismatch");
    }
    Ok(actual)
}

pub(super) fn save_new(path: &Path, account: &Account) -> Result<()> {
    let bytes = serde_json::to_vec(account).map_err(|_| "serialize")?;
    save_protected(path, &bytes)
}

pub(super) fn save_protected(path: &Path, bytes: &[u8]) -> Result<()> {
    let encrypted = dpapi::protect(bytes)?;
    let nonce = getrandom::u64().map_err(|_| "random")?;
    let tmp = path.with_extension(format!("{nonce:016x}.dpapi.tmp"));
    let mut opts = fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts
        .create_new(true)
        .write(true)
        .open(&tmp)
        .map_err(|_| "write_session")?;
    let saved = file.write_all(&encrypted).and_then(|_| file.sync_all());
    #[cfg(windows)]
    let result = {
        drop(file);
        saved.and_then(|_| fs::hard_link(&tmp, path))
    };
    #[cfg(unix)]
    let result = saved.and_then(|_| {
        tdl_rust::transfer::publish_unix(&file, &tmp, path).map_err(std::io::Error::other)
    });
    let _ = fs::remove_file(tmp);
    result.map_err(|_| "write_session")
}

async fn verify(client: &Client, session: &MemorySession, login: &Login) -> Result<Account> {
    let user = timeout(Duration::from_secs(30), client.get_me())
        .await
        .map_err(|_| "login_timeout")?
        .map_err(classify)?;
    if user.is_bot() || user.deleted() || !user.is_self() {
        return Err("identity_mismatch");
    }
    let user_id = verify_owner(
        login.expected_user_id,
        user.id().bare_id().ok_or("invalid_user_id")?,
    )?;
    let id = session.home_dc_id().map_err(|_| "invalid_dc")?;
    let dc = session
        .dc_option(id)
        .map_err(|_| "invalid_dc")?
        .filter(|d| d.auth_key.is_some())
        .ok_or("missing_key")?;
    Ok(Account {
        api_id: login.api_id,
        user_id,
        dc,
    })
}

pub(super) async fn first(path: &Path) -> Result<Value> {
    let mut lines = input();
    emit(json!({"event":"login"}))?;
    let raw = timeout(Duration::from_secs(180), lines.recv())
        .await
        .map_err(|_| "login_timeout")?
        .ok_or("cancelled")??;
    let mut login: Login = serde_json::from_value(raw).map_err(|_| "invalid_login")?;
    login.validate()?;
    let proxy_url = std::mem::take(&mut login.proxy).resolve(None)?;
    let session = Arc::new(MemorySession::from(SessionData::default()));
    let pool = SenderPool::with_configuration(
        session.clone(),
        login.api_id,
        ConnectionParams {
            proxy_url,
            retry_policy: Box::new(grammers_client::sender::NoRetries),
            ..Default::default()
        },
    );
    let client = Client::new(pool.handle);
    let _runner = tokio::spawn(pool.runner.run());
    let mut api = telegram::Telegram {
        client: &client,
        login: &login,
    };
    let mut updates = pool.updates;
    let result = timeout(
        Duration::from_secs(600),
        flow::drive(
            &mut api,
            login.method == "qr",
            &mut lines,
            &mut updates,
            emit,
        ),
    )
    .await
    .unwrap_or(Err("login_timeout"));
    // An EOF may race a successful RPC. Only the new in-memory login can
    // be revoked here. Existing profiles never reach this code.
    let saved = async {
        result?;
        let account = tokio::select! {
            biased;
            _ = lines.recv() => return Err("cancelled"),
            r = verify(&client, &session, &login) => r?,
        };
        emit(json!({"event":"authorized"}))?;
        let decision = timeout(Duration::from_secs(10), lines.recv())
            .await
            .map_err(|_| "login_timeout")?
            .ok_or("cancelled")??;
        if decision != json!({"action":"commit"}) {
            return Err("cancelled");
        }
        save_new(path, &account)
    }
    .await;
    if let Err(reason) = saved {
        if result.is_ok() || matches!(reason, "cancelled" | "login_timeout" | "output" | "input") {
            let _ = timeout(Duration::from_secs(5), client.sign_out()).await;
        }
        return Err(reason);
    }
    Ok(json!({"ok":true,"event":"saved"}))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod profile_tests {
    use super::*;
    #[test]
    fn first_login_compares_the_owner_before_writing_the_profile() {
        assert_eq!(verify_owner(None, 41), Ok(41));
        assert_eq!(verify_owner(Some(41), 41), Ok(41));
        assert_eq!(verify_owner(Some(41), 42), Err("account_mismatch"));
        assert_eq!(verify_owner(None, 0), Err("account_mismatch"));
    }
    #[test]
    fn encrypted_login_cannot_replace_an_existing_profile() {
        let path = std::env::temp_dir().join(format!("tmd-first-{}.dpapi", std::process::id()));
        let mut dc = SessionData::default().dc_options.remove(&2).unwrap();
        dc.auth_key = Some([42; 256]);
        let mut account = Account {
            api_id: 1,
            user_id: 2,
            dc,
        };
        save_new(&path, &account).unwrap();
        account.user_id = 3;
        assert_eq!(save_new(&path, &account), Err("write_session"));
        let raw = fs::read(&path).unwrap();
        fs::remove_file(path).unwrap();
        assert!(serde_json::from_slice::<Account>(&raw).is_err());
        let saved: Account = serde_json::from_slice(&dpapi::unprotect(&raw).unwrap()).unwrap();
        assert_eq!(saved.user_id, 2);
    }
}
