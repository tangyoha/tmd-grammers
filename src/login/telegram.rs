//! Telegram-specific adapter. The caller sees only prompts and allowlisted
//! error categories. In particular phone_code_hash never leaves this process.
use super::{
    Client, Login, Result, classify,
    flow::{Api, Call, Step},
};
use grammers_client::{InvocationError, client::PasswordToken, tl};
use tl::enums::auth::{Authorization, LoginToken, SentCode, SentCodeType};
use tl::functions::auth;

pub(super) struct Telegram<'a> {
    pub client: &'a Client,
    pub login: &'a Login,
}

fn rpc(e: InvocationError) -> Result<Step> {
    if let InvocationError::Rpc(r) = &e {
        for (name, reason) in [
            ("PHONE_CODE_EXPIRED", "code_expired"),
            ("PHONE_CODE_HASH_EMPTY", "code_expired"),
            ("PHONE_NUMBER_INVALID", "phone_invalid"),
            ("PHONE_NUMBER_BANNED", "phone_banned"),
            ("PHONE_NUMBER_FLOOD", "phone_flood"),
            ("API_ID_INVALID", "api_invalid"),
            ("API_ID_PUBLISHED_FLOOD", "api_restricted"),
            ("AUTH_TOKEN_EXPIRED", "qr_expired"),
            ("AUTH_TOKEN_INVALID", "invalid_qr"),
            ("AUTH_TOKEN_ALREADY_ACCEPTED", "qr_used"),
            ("SESSION_TOO_FRESH", "session_too_fresh"),
            ("PHONE_CODE_FLOOD", "phone_flood"),
        ] {
            if r.is(name) {
                return Err(reason);
            }
        }
        if matches!(r.code, 420 | 429) || r.is("FLOOD_WAIT") || r.is("FLOOD_PREMIUM_WAIT") {
            return Ok(Step::Flood(r.value.unwrap_or(60).max(1)));
        }
        if r.is("SESSION_PASSWORD_NEEDED") {
            return Ok(Step::Password(None));
        }
        if r.is("PASSWORD_HASH_INVALID") {
            return Ok(Step::Password(Some("wrong_password")));
        }
        if r.is("SRP_ID_INVALID") {
            return Ok(Step::Password(Some("password_expired")));
        }
        if r.is("PHONE_CODE_INVALID") || r.is("EMAIL_VERIFY_CODE_INVALID") || r.is("CODE_INVALID") {
            return Ok(Step::WrongCode);
        }
    }
    Err(classify(e))
}
fn accepted(a: Authorization) -> Result<Step> {
    match a {
        Authorization::SignUpRequired(_) => Err("signup_required"),
        Authorization::Authorization(_) => Ok(Step::Accepted),
    }
}
fn token(t: LoginToken) -> Result<Step> {
    match t {
        LoginToken::Token(q) => Ok(Step::Qr(q.expires, q.token)),
        LoginToken::MigrateTo(m) => Ok(Step::Migrate(m.dc_id, Some(m.token))),
        LoginToken::Success(s) => accepted(s.authorization),
    }
}
fn sent(s: SentCode) -> Result<Step> {
    let c = match s {
        SentCode::Code(c) => c,
        SentCode::Success(s) => return accepted(s.authorization),
        SentCode::PaymentRequired(_) => return Err("payment_required"),
    };
    let (channel, length) = match c.r#type {
        SentCodeType::App(t) => ("app", Some(t.length)),
        SentCodeType::Sms(t) => ("sms", Some(t.length)),
        SentCodeType::Call(t) => ("call", Some(t.length)),
        SentCodeType::MissedCall(t) => ("missed_call", Some(t.length)),
        SentCodeType::EmailCode(t) => ("email", Some(t.length)),
        SentCodeType::FragmentSms(t) => ("fragment", Some(t.length)),
        SentCodeType::SmsWord(_) => ("word", None),
        SentCodeType::SmsPhrase(_) => ("phrase", None),
        _ => return Err("unsupported_code_delivery"),
    };
    Ok(Step::Code {
        hash: c.phone_code_hash,
        channel,
        length,
        resend: c.next_type.map(|_| c.timeout.unwrap_or(60).max(0) as u32),
    })
}
impl Api for Telegram<'_> {
    async fn switch(&mut self, dc: i32) -> Result<()> {
        self.client
            .switch_login_dc(dc)
            .await
            .map_err(|_| "invalid_dc")
    }
    async fn invoke(&mut self, call: Call) -> Result<Step> {
        let c = self.client;
        let l = self.login;
        match call {
            Call::Export => c
                .invoke(&auth::ExportLoginToken {
                    api_id: l.api_id,
                    api_hash: l.api_hash.clone(),
                    except_ids: vec![],
                })
                .await
                .map_or_else(
                    |e| match e {
                        InvocationError::Rpc(r) if r.code == 303 => Ok(Step::Migrate(
                            r.value
                                .and_then(|n| i32::try_from(n).ok())
                                .ok_or("invalid_dc")?,
                            None,
                        )),
                        e => rpc(e),
                    },
                    token,
                ),
            Call::Import(token_bytes) => c
                .invoke(&auth::ImportLoginToken { token: token_bytes })
                .await
                .map_or_else(rpc, token),
            Call::Send => {
                let settings = tl::types::CodeSettings {
                    allow_flashcall: false,
                    current_number: false,
                    allow_app_hash: false,
                    allow_missed_call: false,
                    allow_firebase: false,
                    logout_tokens: None,
                    token: None,
                    app_sandbox: None,
                    unknown_number: false,
                };
                match c
                    .invoke(&auth::SendCode {
                        phone_number: l.phone.clone(),
                        api_id: l.api_id,
                        api_hash: l.api_hash.clone(),
                        settings: settings.into(),
                    })
                    .await
                {
                    Err(InvocationError::Rpc(r)) if r.code == 303 => Ok(Step::Migrate(
                        r.value
                            .and_then(|n| i32::try_from(n).ok())
                            .ok_or("invalid_dc")?,
                        None,
                    )),
                    Err(e) => rpc(e),
                    Ok(s) => sent(s),
                }
            }
            Call::Resend(hash) => c
                .invoke(&auth::ResendCode {
                    phone_number: l.phone.clone(),
                    phone_code_hash: hash,
                    reason: None,
                })
                .await
                .map_or_else(rpc, sent),
            Call::SignIn { hash, code, email } => {
                let (phone_code, email_verification) = if email {
                    (None, Some(tl::types::EmailVerificationCode { code }.into()))
                } else {
                    (Some(code), None)
                };
                c.invoke(&auth::SignIn {
                    phone_number: l.phone.clone(),
                    phone_code_hash: hash,
                    phone_code,
                    email_verification,
                })
                .await
                .map_or_else(rpc, accepted)
            }
            Call::Password(value) => {
                // Fetch when the user submits, not when rendering a form which
                // may remain open for minutes. Never reuse a stale SRP ID.
                let info = match c.invoke(&tl::functions::account::GetPassword {}).await {
                    Ok(i) => i,
                    Err(e) => return rpc(e),
                };
                c.submit_password(PasswordToken::new(info.into()), value)
                    .await
                    .map_or_else(rpc, accepted)
            }
        }
    }
}

#[test]
fn specific_flood_errors_precede_generic_waits() {
    let failure = |name: &str| {
        rpc(InvocationError::Rpc(
            tl::types::RpcError {
                error_code: 420,
                error_message: name.into(),
            }
            .into(),
        ))
    };
    assert!(matches!(failure("PHONE_NUMBER_FLOOD"), Err("phone_flood")));
    assert!(matches!(failure("PHONE_CODE_FLOOD"), Err("phone_flood")));
    assert!(matches!(
        failure("API_ID_PUBLISHED_FLOOD"),
        Err("api_restricted")
    ));
    assert!(matches!(failure("FLOOD_WAIT_42"), Ok(Step::Flood(42))));
}
