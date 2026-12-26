//! Reusable transfer engine. The host owns the Grammers client and its session.
pub mod connections;
mod cooldown;
mod pacing;
pub mod salts;
pub mod telegram;
pub mod transfer;
pub mod user;

use grammers_client::InvocationError;
use grammers_mtproto::{mtp::DeserializeError, transport::Error as TransportError};

pub type Result<T> = std::result::Result<T, &'static str>;

fn network_error(error: &std::io::Error) -> bool {
    use std::io::ErrorKind;
    !matches!(
        error.kind(),
        ErrorKind::InvalidData | ErrorKind::InvalidInput | ErrorKind::PermissionDenied
    )
}

fn transport_flood(error: &InvocationError) -> bool {
    matches!(
        error,
        InvocationError::Transport(TransportError::BadStatus { status: 429 })
            | InvocationError::Deserialize(DeserializeError::Transport(
                TransportError::BadStatus { status: 429 }
            ))
    )
}

pub fn classify(error: InvocationError) -> &'static str {
    match error {
        e if transport_flood(&e) => "transport_flood",
        InvocationError::Rpc(r) if r.is("AUTH_KEY_DUPLICATED") => "auth_key_duplicated",
        InvocationError::Rpc(r) if r.code == 401 => "unauthorized",
        InvocationError::Rpc(r) if matches!(r.code, 420 | 429) => "flood_wait",
        // Keep RPC diagnostics bounded. Server-supplied text can contain private data.
        InvocationError::Rpc(r) if r.is("CHANNEL_PRIVATE") => "channel_private",
        InvocationError::Rpc(r) if r.is("CHANNEL_INVALID") => "channel_invalid",
        InvocationError::Rpc(r) if r.is("USERNAME_NOT_OCCUPIED") => "no_channel",
        InvocationError::Rpc(r) if r.is("AUTH_BYTES_INVALID") => "auth_bytes_invalid",
        InvocationError::Rpc(r) if r.is("RPC_CALL_FAIL") => "rpc_call_fail",
        InvocationError::Rpc(r) if r.is("TIMEOUT") => "rpc_timeout",
        InvocationError::Rpc(r) if r.code >= 500 => "rpc_server",
        InvocationError::Rpc(r) if r.code == 403 => "rpc_forbidden",
        InvocationError::Rpc(r) if r.code == 400 => "rpc_bad_request",
        InvocationError::Rpc(_) => "rpc",
        InvocationError::Io(e) if network_error(&e) => "network",
        InvocationError::Io(_) => "invalid_io",
        InvocationError::Transport(_) => "transport",
        InvocationError::Deserialize(_) => "protocol",
        // The request gate rejected a queued connection before any RPC was sent.
        InvocationError::Dropped("connection paused") => "flood_wait",
        InvocationError::Dropped(_) => "sender_dropped",
        InvocationError::InvalidDc => "invalid_dc",
        InvocationError::Authentication(_) => "dc_auth",
        InvocationError::Session(_) => "session",
    }
}

#[test]
fn rpc_errors_use_fixed_public_categories() {
    let rpc = |code, name: &str| {
        classify(InvocationError::Rpc(grammers_client::sender::RpcError {
            code,
            name: name.to_owned(),
            value: None,
            caused_by: None,
        }))
    };
    assert_eq!(rpc(400, "CHANNEL_PRIVATE"), "channel_private");
    assert_eq!(rpc(500, "PRIVATE_DETAILS"), "rpc_server");
    assert_eq!(rpc(420, "FLOOD_WAIT"), "flood_wait");
    assert_eq!(rpc(429, "TIMEOUT"), "flood_wait");
    assert_eq!(rpc(429, "RPC_CALL_FAIL"), "flood_wait");
    assert_eq!(rpc(401, "SENSITIVE_DETAILS"), "unauthorized");
    assert_eq!(rpc(404, "PRIVATE_DETAILS"), "rpc");
    assert_eq!(
        classify(InvocationError::Dropped("connection paused")),
        "flood_wait"
    );
    assert_eq!(
        classify(InvocationError::Dropped("offline")),
        "sender_dropped"
    );
}

#[test]
fn transport_429_is_fatal_in_both_sender_error_paths() {
    let error = TransportError::BadStatus { status: 429 };
    assert_eq!(
        classify(InvocationError::Transport(error.clone())),
        "transport_flood"
    );
    assert_eq!(
        classify(InvocationError::Deserialize(DeserializeError::Transport(
            error
        ))),
        "transport_flood"
    );
    assert!(!transport_flood(&InvocationError::Transport(
        TransportError::BadStatus { status: 404 }
    )));
}
