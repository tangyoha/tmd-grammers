//! Separate bounded pipes prevent writes (including progress) from starving
//! cancellation. A parent which stops reading cannot grow the worker heap.
use super::{Command, paths::Root};
use crate::{Account, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    io::{self, BufRead, Read, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::sync::{mpsc as channel, oneshot};

pub const VERSION: u8 = 2;
pub const LIMIT: usize = 1024 * 1024;
pub const CAPS: &[&str] = &[
    "identity",
    "binding",
    "resolve_chat",
    "messages",
    "history",
    "album",
    "discussion",
    "permissions",
    "download",
    "cancel",
    "status",
    "cooldown",
    "send",
    "cleanup",
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Hello {
    #[serde(default)]
    proxy: crate::route::Route,
    v: u8,
    epoch: String,
    root: PathBuf,
    max_bytes: usize,
    require: Vec<String>,
    expected_user_id: Option<String>,
    api_id: Option<i32>,
    expected_binding: Option<String>,
}

pub(crate) struct Setup {
    pub epoch: String,
    pub binding: String,
    pub cooldown: bool,
    pub(super) root: Root,
}

// The SDK can pin this pair across restarts without storing the API ID in
// another file or requesting the API hash from Python.
fn binding(id: i64, api: i32) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(format!("tmd:v2:{id}:{api}")))
}

impl Hello {
    fn validate(&self, id: i64, api: i32) -> Result<()> {
        if self.v != VERSION || self.max_bytes != LIMIT {
            return Err("protocol_version");
        }
        if self.epoch.len() != 32 || !self.epoch.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("invalid_epoch");
        }
        if self.require.iter().any(|s| !CAPS.contains(&s.as_str())) {
            return Err("missing_capability");
        }
        if id <= 0
            || api <= 0
            || self
                .expected_user_id
                .as_ref()
                .is_some_and(|i| i != &id.to_string())
            || self.api_id.is_some_and(|a| a != api)
            || self
                .expected_binding
                .as_ref()
                .is_some_and(|b| b != &binding(id, api))
        {
            return Err("account_mismatch");
        }
        Ok(())
    }
}

fn read<T: DeserializeOwned>(reader: &mut impl BufRead, limit: usize) -> Result<Option<T>> {
    let mut line = Vec::new();
    let n = reader
        .take(limit as u64)
        .read_until(b'\n', &mut line)
        .map_err(|_| "input")?;
    if n == 0 {
        return Ok(None);
    }
    if !line.ends_with(b"\n") {
        return Err("invalid_frame");
    }
    serde_json::from_slice(&line)
        .map(Some)
        .map_err(|_| "invalid_frame")
}

pub(crate) async fn handshake(
    account: &Account,
    profile: &Path,
    route: &mut Option<String>,
) -> Result<Setup> {
    let (tx, rx) = oneshot::channel();
    std::thread::spawn(move || {
        let _ = tx.send(read::<Hello>(&mut io::stdin().lock(), 65536));
    });
    let h = tokio::time::timeout(Duration::from_secs(15), rx)
        .await
        .map_err(|_| "hello_timeout")?
        .map_err(|_| "input")??
        .ok_or("missing_hello")?;
    h.validate(account.user_id, account.api_id)?;
    *route = h.proxy.resolve(route.take())?;
    Ok(Setup {
        epoch: h.epoch,
        binding: binding(account.user_id, account.api_id),
        cooldown: h.require.iter().any(|s| s == "cooldown"),
        root: Root::open(&h.root, profile)?,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Frame {
    v: u8,
    epoch: String,
    pub id: u64,
    pub request: Command,
}

impl Frame {
    pub fn check(&self, epoch: &str, last: u64) -> Result<()> {
        if self.v != VERSION || self.epoch != epoch || self.id <= last {
            return Err("unexpected_frame");
        }
        Ok(())
    }
}

pub(super) fn input() -> channel::Receiver<Result<Frame>> {
    let (tx, rx) = channel::channel(16);
    std::thread::spawn(move || {
        let mut reader = io::stdin().lock();
        while let Some(frame) = read(&mut reader, LIMIT).transpose() {
            let stop = frame.is_err();
            if tx.blocking_send(frame).is_err() || stop {
                break;
            }
        }
    });
    rx
}

pub(super) struct Output {
    tx: channel::Sender<Vec<u8>>,
    epoch: String,
}

impl Output {
    pub fn new(epoch: String) -> (Self, oneshot::Receiver<Result<()>>) {
        let (tx, mut rx) = channel::channel::<Vec<u8>>(24);
        let (done, wait) = oneshot::channel();
        std::thread::spawn(move || {
            let mut writer = io::stdout().lock();
            while let Some(data) = rx.blocking_recv() {
                if writer
                    .write_all(&data)
                    .and_then(|_| writer.flush())
                    .is_err()
                {
                    let _ = done.send(Err("output"));
                    return;
                }
            }
            let _ = done.send(Ok(()));
        });
        (Self { epoch, tx }, wait)
    }

    fn encode(&self, id: u64, event: &str, value: &impl Serialize) -> Result<Vec<u8>> {
        let mut data = serde_json::to_vec(&json!({"v":VERSION,"epoch":self.epoch,"id":id,
            "event":event,"data":value}))
        .map_err(|_| "encoding")?;
        data.push(b'\n');
        if data.len() > LIMIT {
            return Err("message_too_large");
        }
        Ok(data)
    }

    pub fn ready(&self, me: &tdl_rust::user::Chat, binding: &str) -> Result<()> {
        let mut identity = json!(me);
        identity["delivery_limits"] = json!(tdl_rust::user::delivery::DeliveryLimits::for_account(
            me.premium
        ));
        self.tx
            .try_send(self.encode(
                0,
                "ready",
                &json!({"version":env!("CARGO_PKG_VERSION"),
            "capabilities":CAPS,"max_bytes":LIMIT,"identity":identity,"binding":binding}),
            )?)
            .map_err(|_| "output")
    }

    pub fn progress(&self, id: u64, value: Value) {
        // Progress may only occupy eight slots. Leave sixteen for terminal
        // frames even when the UI is slower than the download.
        if self.tx.capacity() > 16
            && let Ok(frame) = self.encode(id, "progress", &value)
        {
            let _ = self.tx.try_send(frame);
        }
    }

    // Unlike progress, the account deadline must reach the SDK before an
    // affected request settles, even if the progress queue is full.
    pub async fn cooldown(
        &self,
        sent: &mut tokio::time::Instant,
        until: tokio::time::Instant,
    ) -> Result<()> {
        if until > *sent {
            *sent = until;
            let ms = until
                .saturating_duration_since(tokio::time::Instant::now())
                .as_nanos()
                .div_ceil(1_000_000);
            if ms > 0 {
                self.send(self.encode(0, "cooldown", &ms)?).await?;
            }
        }
        Ok(())
    }

    pub async fn finish(&self, id: u64, value: Result<Value>) -> Result<()> {
        let frame = match value.and_then(|data| self.encode(id, "result", &data)) {
            Ok(frame) => frame,
            Err(code) => self.encode(id, "error", &code)?,
        };
        self.send(frame).await
    }

    async fn send(&self, frame: Vec<u8>) -> Result<()> {
        tokio::time::timeout(Duration::from_secs(5), self.tx.send(frame))
            .await
            .map_err(|_| "output_backpressure")?
            .map_err(|_| "output")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn cooldown_precedes_the_request_error_and_is_not_a_progress_frame() {
        let (tx, mut rx) = channel::channel(2);
        let out = Output {
            tx,
            epoch: "e".repeat(32),
        };
        let mut sent = tokio::time::Instant::now();
        let until = sent + Duration::from_secs(601);
        out.cooldown(&mut sent, until).await.unwrap();
        out.cooldown(&mut sent, until).await.unwrap();
        out.finish(5, Err("flood_wait")).await.unwrap();
        let wait: Value = serde_json::from_slice(&rx.try_recv().unwrap()).unwrap();
        assert_eq!(wait["event"], "cooldown");
        assert_eq!(wait["id"], 0);
        assert_eq!(wait["data"], 601000);
        let err: Value = serde_json::from_slice(&rx.try_recv().unwrap()).unwrap();
        assert_eq!(err["id"], 5);
        assert_eq!(err["data"], "flood_wait");
    }
    #[test]
    fn ready_reports_sender_limits_for_both_account_tiers() {
        for (premium, caption, text) in [(false, 1024, 4096), (true, 4096, 8192)] {
            let (tx, mut rx) = channel::channel(1);
            let out = Output {
                tx,
                epoch: "b".repeat(32),
            };
            let me = tdl_rust::user::Chat {
                id: "1".into(),
                kind: "private",
                title: None,
                username: None,
                protected: false,
                forum: false,
                premium,
                linked_id: None,
            };
            out.ready(&me, &"a".repeat(64)).unwrap();
            let frame: Value = serde_json::from_slice(&rx.try_recv().unwrap()).unwrap();
            let identity = &frame["data"]["identity"];
            assert_eq!(identity["premium"], premium);
            assert_eq!(
                identity["delivery_limits"],
                json!({"caption":caption,"text":text})
            );
        }
    }

    #[tokio::test]
    async fn slow_pipe_reserves_terminal_capacity() {
        let (tx, mut rx) = channel::channel(24);
        let out = Output {
            tx,
            epoch: "b".repeat(32),
        };
        for _ in 0..50 {
            out.progress(9, json!({}));
        }
        assert_eq!(out.tx.capacity(), 16);
        for i in 0..16 {
            out.finish(i, Ok(json!(true))).await.unwrap();
        }
        let next = out.finish(22, Err("cancelled"));
        let (_, res) = tokio::join!(rx.recv(), next);
        res.unwrap();
        drop(rx);
        assert_eq!(out.finish(31, Ok(json!(true))).await, Err("output"));
    }

    #[test]
    fn framing_has_a_hard_pre_handshake_limit() {
        for invalid in [&b"{}"[..], &b"{}\n"[..], &b"\xff\n"[..]] {
            let limit = if invalid.len() == 3 { 2 } else { 64 };
            assert!(read::<Value>(&mut &*invalid, limit).is_err());
        }
        assert_eq!(
            read::<Value>(&mut &b"{}\n"[..], 3).unwrap(),
            Some(json!({}))
        );
    }

    #[test]
    fn scope_and_version_are_checked_before_the_network() {
        let mut h = Hello {
            proxy: Default::default(),
            v: 2,
            epoch: "1".repeat(32),
            root: "x".into(),
            max_bytes: LIMIT,
            require: vec!["history".into()],
            expected_user_id: Some("12".into()),
            api_id: Some(3),
            expected_binding: None,
        };
        h.validate(12, 3).unwrap();
        assert_eq!(h.validate(13, 3), Err("account_mismatch"));
        assert_eq!(h.validate(12, 4), Err("account_mismatch"));
        h.api_id = None;
        h.expected_binding = Some(binding(12, 3));
        h.validate(12, 3).unwrap();
        assert_eq!(h.validate(12, 4), Err("account_mismatch"));
        h.require.push("absent".into());
        assert_eq!(h.validate(12, 3), Err("missing_capability"));
        h.v = 1;
        assert_eq!(h.validate(12, 3), Err("protocol_version"));
    }
}
