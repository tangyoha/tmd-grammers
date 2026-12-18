//! A single owner drives prompts. A QR update triggers export, never polling
//! Telegram in response to an HTTP status request.
use super::Result;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use grammers_client::tl;
use grammers_session::updates::UpdatesLike;
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::{
    sync::mpsc::Receiver,
    time::{Instant, timeout},
};

pub(super) enum Call {
    Export,
    Import(Vec<u8>),
    Send,
    Resend(String),
    SignIn {
        hash: String,
        code: String,
        email: bool,
    },
    Password(String),
}
pub(super) enum Step {
    Migrate(i32, Option<Vec<u8>>),
    Qr(i32, Vec<u8>),
    Code {
        hash: String,
        channel: &'static str,
        length: Option<i32>,
        resend: Option<u32>,
    },
    WrongCode,
    Password(Option<&'static str>),
    Accepted,
    Flood(u32),
}
pub(super) trait Api {
    async fn switch(&mut self, dc: i32) -> Result<()>;
    async fn invoke(&mut self, call: Call) -> Result<Step>;
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Answer {
    action: String,
    #[serde(default)]
    value: String,
}
async fn answer(lines: &mut Receiver<Result<Value>>) -> Result<Answer> {
    let value = lines.recv().await.ok_or("cancelled")??;
    let a: Answer = serde_json::from_value(value).map_err(|_| "invalid_login")?;
    if a.action == "cancel" {
        return Err("cancelled");
    }
    Ok(a)
}
fn login_update(update: UpdatesLike) -> bool {
    use tl::enums::{Update, Updates};
    let has = |u: &Update| matches!(u, Update::LoginToken);
    match update {
        UpdatesLike::Updates(Updates::Updates(u)) => u.updates.iter().any(has),
        UpdatesLike::Updates(Updates::Combined(u)) => u.updates.iter().any(has),
        UpdatesLike::Updates(Updates::UpdateShort(u)) => has(&u.update),
        _ => false,
    }
}

struct Challenge {
    hash: String,
    channel: &'static str,
    length: Option<i32>,
    resend_at: Option<Instant>,
}
pub(super) async fn drive(
    api: &mut impl Api,
    qr: bool,
    lines: &mut Receiver<Result<Value>>,
    updates: &mut Receiver<UpdatesLike>,
    mut emit: impl FnMut(Value) -> Result<()>,
) -> Result<()> {
    let mut migrations = 0;
    let mut challenge: Option<Challenge> = None;
    let mut call = if qr { Call::Export } else { Call::Send };
    let mut stale = 0;
    loop {
        let step = tokio::select! {
            biased;
            _ = lines.recv() => return Err("cancelled"),
            r = timeout(Duration::from_secs(45),api.invoke(call)) => r.map_err(|_|"login_timeout")??,
        };
        let mut error = None;
        match step {
            Step::Accepted => return Ok(()),
            Step::Flood(seconds) => {
                emit(json!({"event":"flood","seconds":seconds}))?;
                return Err("flood_wait");
            }
            Step::Migrate(dc, token) => {
                migrations += 1;
                if migrations > 2 || (!qr && token.is_some()) {
                    return Err("invalid_dc");
                }
                tokio::select! {
                    biased;
                    _ = lines.recv() => return Err("cancelled"),
                    r = timeout(Duration::from_secs(45),api.switch(dc)) => r.map_err(|_|"login_timeout")??,
                }
                call = token.map_or(if qr { Call::Export } else { Call::Send }, Call::Import);
                continue;
            }
            Step::Qr(expires, token) => {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| "clock")?
                    .as_secs();
                let left = (expires as i64) - (now as i64);
                if token.is_empty() || token.len() > 2048 || left > 180 {
                    return Err("invalid_qr");
                }
                if left <= 0 {
                    stale += 1;
                    if stale > 1 {
                        return Err("qr_expired");
                    }
                } else {
                    stale = 0;
                    emit(
                        json!({"event":"qr","token":URL_SAFE_NO_PAD.encode(token),"expires":expires}),
                    )?;
                    let deadline = Instant::now() + Duration::from_secs(left as u64);
                    loop {
                        tokio::select! {
                            _=lines.recv()=>return Err("cancelled"),
                            _=tokio::time::sleep_until(deadline)=>break,
                            update=updates.recv()=>if login_update(update.ok_or("connection_lost")?){break;},
                        }
                    }
                }
                call = Call::Export;
                continue;
            }
            Step::Password(reason) => {
                emit(json!({"event":"password","error":reason}))?;
                let a = answer(lines).await?;
                if a.action != "password" || a.value.is_empty() || a.value.len() > 1024 {
                    return Err("invalid_login");
                }
                call = Call::Password(a.value);
                continue;
            }
            Step::WrongCode => error = Some("wrong_code"),
            Step::Code {
                hash,
                channel,
                length,
                resend,
            } => {
                if hash.is_empty() || length.is_some_and(|n| !(1..=64).contains(&n)) {
                    return Err("invalid_code_type");
                }
                challenge = Some(Challenge {
                    hash,
                    channel,
                    length,
                    resend_at: resend.map(|t| Instant::now() + Duration::from_secs(t as u64)),
                });
            }
        }
        let ch = challenge.as_ref().ok_or("invalid_login")?;
        loop {
            let resend = ch.resend_at.map(|at| {
                at.saturating_duration_since(Instant::now())
                    .as_secs_f64()
                    .ceil() as u64
            });
            emit(
                json!({"event":"code","channel":ch.channel,"length":ch.length,"resend":resend,"error":error}),
            )?;
            let a = answer(lines).await?;
            match a.action.as_str() {
                "resend" if ch.resend_at.is_some_and(|at| Instant::now() >= at) => {
                    call = Call::Resend(ch.hash.clone())
                }
                "resend" => {
                    error = Some("resend_unavailable");
                    continue;
                }
                "code" if !a.value.trim().is_empty() && a.value.len() <= 256 => {
                    call = Call::SignIn {
                        hash: ch.hash.clone(),
                        code: a.value.trim().to_owned(),
                        email: ch.channel == "email",
                    };
                }
                _ => return Err("invalid_login"),
            }
            break;
        }
    }
}
