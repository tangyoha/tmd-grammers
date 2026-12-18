//! Explicit first login. Never replace an existing authorization or accept secrets on argv.
use super::{
    Account, Client, ConnectionParams, MemorySession, Result, SenderPool, SessionData, classify,
    dpapi,
};
use grammers_client::SignInError;
use grammers_session::Session;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{fs, io::Write, path::Path, sync::Arc};
use tokio::io::{AsyncBufReadExt, BufReader, Lines, Stdin};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Login {
    api_id: i32,
    api_hash: String,
    phone: String,
    expected_user_id: Option<i64>,
}

fn verify_owner(expected: Option<i64>, actual: i64) -> Result<i64> {
    if actual <= 0 || expected.is_some_and(|id| id != actual) {
        return Err("account_mismatch");
    }
    Ok(actual)
}

async fn ask<T: DeserializeOwned>(lines: &mut Lines<BufReader<Stdin>>, event: &str) -> Result<T> {
    println!("{}", json!({"event":event}));
    let line = lines
        .next_line()
        .await
        .map_err(|_| "input")?
        .ok_or("cancelled")?;
    serde_json::from_str(&line).map_err(|_| "invalid_login")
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

pub(super) async fn first(path: &Path, proxy: String) -> Result<Value> {
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let login: Login = ask(&mut lines, "login").await?;
    if login.api_id <= 0
        || login.expected_user_id.is_some_and(|i| i <= 0)
        || login.api_hash.len() != 32
        || !login.api_hash.bytes().all(|c| c.is_ascii_hexdigit())
        || !login.phone.starts_with('+')
        || !(6..=16).contains(&login.phone.len())
        || !login.phone[1..].bytes().all(|c| c.is_ascii_digit())
    {
        return Err("invalid_login");
    }
    let session = Arc::new(MemorySession::from(SessionData::default()));
    let pool = SenderPool::with_configuration(
        session.clone(),
        login.api_id,
        ConnectionParams {
            proxy_url: Some(proxy),
            retry_policy: Box::new(grammers_client::sender::NoRetries),
            ..Default::default()
        },
    );
    let client = Client::new(pool.handle);
    let _runner = tokio::spawn(pool.runner.run());
    let token = client
        .request_login_code(&login.phone, &login.api_hash)
        .await
        .map_err(classify)?;
    let code: String = ask(&mut lines, "code").await?;
    let user = match client.sign_in(&token, &code).await {
        Ok(user) => user,
        Err(SignInError::PasswordRequired(token)) => {
            let password: String = ask(&mut lines, "password").await?;
            client
                .check_password(token, password)
                .await
                .map_err(|_| "login_failed")?
        }
        Err(SignInError::Other(e)) => return Err(classify(e)),
        Err(_) => return Err("login_failed"),
    };
    // Only this new sign-in exists in this function. On failure do not
    // leave a new remote authorization without a corresponding local profile.
    let saved = (|| {
        if user.is_bot() || user.deleted() || !user.is_self() {
            return Err("identity_mismatch");
        }
        let user_id = verify_owner(
            login.expected_user_id,
            user.id().bare_id().ok_or("invalid_user_id")?,
        )?;
        let dc_id = session.home_dc_id().map_err(|_| "invalid_dc")?;
        let dc = session
            .dc_option(dc_id)
            .map_err(|_| "invalid_dc")?
            .filter(|dc| dc.auth_key.is_some())
            .ok_or("missing_key")?;
        save_new(
            path,
            &Account {
                api_id: login.api_id,
                user_id,
                dc,
            },
        )
    })();
    if let Err(code) = saved {
        let _ = tokio::time::timeout(std::time::Duration::from_secs(8), client.sign_out()).await;
        return Err(code);
    }
    Ok(json!({"ok":true,"event":"saved"}))
}

#[cfg(test)]
mod tests {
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
