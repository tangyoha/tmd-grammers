use super::*;
use crate::{cli, ipc::wire};
use std::{
    env, fs,
    io::Write,
    path::PathBuf,
    process::{Command as Process, Stdio},
    time::{Duration, Instant},
};

const EPOCH: &str = "11111111111111111111111111111111";
const NEXT: &str = "22222222222222222222222222222222";

fn barrier(dir: &Path, cut: &str, at: &str) {
    if cut == at {
        fs::File::create_new(dir.join("barrier")).unwrap();
        // The parent kills this worker here. Exit even if the parent crashes.
        std::thread::sleep(Duration::from_secs(45));
        panic!("fault injection timed out");
    }
}

/// Subprocess fixture. Use the real frame parser, output writer, profile lock,
/// persistence and publication gate. No network or live account is involved.
#[tokio::test]
async fn worker() {
    let Some(dir) = env::var_os("TMD_TEST_PUBLISH_PROFILE") else {
        return;
    };
    let dir = PathBuf::from(dir);
    assert!(
        dir.file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("tmd-publish-test-")
    );
    assert!(!dir.join(cli::SESSION).exists());
    let epoch = env::var("TMD_TEST_PUBLISH_EPOCH").unwrap();
    let cut = env::var("TMD_TEST_PUBLISH_CUT").unwrap_or_default();
    let _lock = cli::lock_profile(&dir).unwrap();
    let tickets = Tickets::new(&dir, 41, &"a".repeat(64), &epoch).unwrap();
    let mut input = wire::input();
    let (out, done) = wire::Output::new(epoch.clone());
    let mut last = 0;
    while let Some(frame) = input.recv().await {
        let frame = frame.unwrap();
        frame.check(&epoch, last).unwrap();
        last = frame.id;
        let result = match frame.request {
            Command::Send(key) => {
                let response = tickets
                    .execute(key, async |job, gate| {
                        barrier(&dir, &cut, "upload");
                        if cut == "cancelled" {
                            return Err("send_cancelled");
                        }
                        if cut == "not_sent" {
                            return Err("send_not_sent");
                        }
                        gate.arm()?;
                        barrier(&dir, &cut, "armed");
                        if matches!(cut.as_str(), "rejected" | "rejected_before_save") {
                            barrier(&dir, &cut, "rejected_before_save");
                            return Err("send_rejected");
                        }
                        if cut == "flood" {
                            return Err("flood_wait");
                        }
                        if cut == "unknown" {
                            return Err("send_unknown");
                        }
                        let ids = job
                            .members
                            .iter()
                            .enumerate()
                            .map(|(n, m)| {
                                (cut != "partial" || n == 0).then_some(5000 + m.message_id)
                            })
                            .collect();
                        barrier(&dir, &cut, "result_before_save");
                        Ok(Sent { ids })
                    })
                    .await;
                if matches!(
                    cut.as_str(),
                    "cancelled"
                        | "not_sent"
                        | "result"
                        | "rejected"
                        | "partial"
                        | "flood"
                        | "unknown"
                ) {
                    barrier(&dir, &cut, &cut);
                }
                response
            }
            Command::Shutdown => {
                out.finish(last, Ok(json!(true))).await.unwrap();
                break;
            }
            Command::Ping => Ok(json!(true)),
            cmd => {
                let preparing = matches!(cmd, Command::SendPrepare { .. });
                let response = tickets.control(cmd, &Activity::default());
                if preparing && response.is_ok() {
                    barrier(&dir, &cut, "prepared");
                }
                response
            }
        };
        out.finish(last, result).await.unwrap();
    }
    drop(out);
    done.await.unwrap().unwrap();
}

struct Profile(PathBuf);

impl Profile {
    fn new() -> Self {
        let dir = env::temp_dir().join(format!(
            "tmd-publish-test-{:016x}",
            getrandom::u64().unwrap()
        ));
        #[cfg(unix)]
        crate::dpapi::private_dir(&dir, true).unwrap();
        #[cfg(windows)]
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
    fn open(&self, epoch: &str) -> Tickets {
        Tickets::new(&self.0, 41, &"a".repeat(64), epoch).unwrap()
    }

    fn crash(&self, cut: &str) {
        let mut child = Process::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "ipc::publish::tests::worker",
                "--nocapture",
                "--quiet",
            ])
            .env("TMD_TEST_PUBLISH_PROFILE", &self.0)
            .env("TMD_TEST_PUBLISH_EPOCH", EPOCH)
            .env("TMD_TEST_PUBLISH_CUT", cut)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let key = key(1);
        let frames = [prepare(&key), json!({"op":"send","args":key})];
        for (n, request) in frames.into_iter().enumerate() {
            let frame = json!({"v":2,"id":n+1,"epoch":EPOCH,"request":request});
            writeln!(child.stdin.as_mut().unwrap(), "{frame}").unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while !self.0.join("barrier").exists() {
            assert!(
                child.try_wait().unwrap().is_none(),
                "worker exited before {cut}"
            );
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("worker never reached {cut}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());
    }
}

impl Drop for Profile {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn key(n: u128) -> Ticket {
    Ticket {
        ticket: format!("{EPOCH}{n:032x}"),
        operation_id: "b".repeat(64),
    }
}

fn prepare(key: &Ticket) -> Value {
    let member = |i| {
        json!({"message_id":i,"random_id":format!("{i}"),"text":"secret-body",
        "media_id":"photo:8","group_id":"8","size":4,"entities":[],
        "file":{"path":"private-path","sha256":"c".repeat(64)}})
    };
    json!({"op":"send_prepare","args":{"ticket":key.ticket,
        "job":{"operation_id":key.operation_id,"source":"1","target":"2",
          "mode":"upload","members":[member(8),member(9)]}}})
}

fn control(tickets: &Tickets, cmd: Command) -> Result<Value> {
    tickets.control(cmd, &Activity::default())
}

#[test]
fn killed_worker_leaves_exactly_the_last_durable_stage() {
    for (cut, state, started, error) in [
        ("prepared", "prepared", false, None),
        ("upload", "prepared", false, None),
        ("armed", "armed", true, None),
        ("result_before_save", "armed", true, None),
        ("rejected_before_save", "armed", true, None),
        ("result", "result", true, None),
        ("partial", "result", true, None),
        ("cancelled", "error", false, Some("send_cancelled")),
        ("not_sent", "error", false, Some("send_not_sent")),
        ("rejected", "error", true, Some("send_rejected")),
        ("flood", "error", true, Some("flood_wait")),
        ("unknown", "error", true, Some("send_unknown")),
    ] {
        let profile = Profile::new();
        profile.crash(cut);
        let _lock = cli::lock_profile(&profile.0).unwrap();
        let recovered = profile.open(NEXT);
        let key = key(1);
        assert_eq!(recovered.take(key.clone()).err(), Some(INVALID));
        let mut expected = json!({"ticket":key.ticket,"operation_id":key.operation_id,"state":state,"started":started});
        if let Some(error) = error {
            expected["error"] = json!(error);
        }
        if state == "result" {
            expected["ids"] = json!([5008, (cut != "partial").then_some(5009)]);
        }
        assert_eq!(
            control(&recovered, Command::SendStatus(key.clone())),
            Ok(expected),
            "{cut}"
        );
        for _ in 0..2 {
            assert_eq!(
                control(&recovered, Command::SendAck(key.clone())),
                Ok(json!(true))
            );
        }
        assert_eq!(
            control(&recovered, Command::SendStatus(key.clone())).unwrap()["state"],
            "absent"
        );
        assert_eq!(
            control(&recovered, serde_json::from_value(prepare(&key)).unwrap()),
            Err(INVALID)
        );
    }
}

fn register(tickets: &Tickets, key: &Ticket) -> Result<Value> {
    control(tickets, serde_json::from_value(prepare(key)).unwrap())
}

#[test]
fn tickets_are_monotonic_and_ack_or_status_revokes_the_pending_job() {
    let profile = Profile::new();
    let tickets = profile.open(EPOCH);
    assert_eq!(register(&tickets, &key(0)), Err(INVALID));
    assert_eq!(register(&tickets, &key(3)), Ok(json!(true)));
    assert_eq!(register(&tickets, &key(4)), Err("busy"));
    assert_eq!(tickets.take(key(4)).err(), Some(INVALID));
    assert_eq!(
        control(&tickets, Command::SendStatus(key(3))).unwrap()["state"],
        "prepared"
    );
    assert_eq!(tickets.take(key(3)).err(), Some(INVALID));
    assert_eq!(register(&tickets, &key(4)), Ok(json!(true)));
    assert_eq!(control(&tickets, Command::SendAck(key(4))), Ok(json!(true)));
    assert_eq!(tickets.take(key(4)).err(), Some(INVALID));
    for n in [1, 2, 3, 4] {
        assert_eq!(register(&tickets, &key(n)), Err(INVALID));
    }
    assert_eq!(register(&tickets, &key(9)), Ok(json!(true)));
    let (run, _) = tickets.take(key(9)).unwrap();
    assert_eq!(tickets.take(key(9)).err(), Some(INVALID));
    tickets.arm(&run).unwrap();
    assert_eq!(tickets.arm(&run), Err(STORAGE));
    assert_eq!(
        control(&tickets, Command::SendStatus(key(3))).unwrap()["state"],
        "prepared"
    );
    assert_eq!(
        control(&tickets, Command::SendStatus(key(9))).unwrap()["state"],
        "armed"
    );
}

#[test]
fn active_send_blocks_ticket_controls_even_while_cancelling() {
    let profile = Profile::new();
    let tickets = profile.open(EPOCH);
    register(&tickets, &key(1)).unwrap();
    let mut activity = Activity::default();
    let _rx = activity.admit(1, &Command::Send(key(1))).unwrap();
    assert!(activity.cancel(1));
    for cmd in [
        Command::SendStatus(key(1)),
        Command::SendAck(key(1)),
        serde_json::from_value(prepare(&key(2))).unwrap(),
    ] {
        assert_eq!(tickets.control(cmd, &activity), Err("busy"));
    }
    let (run, _) = tickets.take(key(1)).unwrap();
    assert_eq!(
        tickets.finish(run, false, Err("send_cancelled")),
        Err("send_cancelled")
    );
    activity.active.remove(&1);
    assert_eq!(
        tickets
            .control(Command::SendStatus(key(1)), &activity)
            .unwrap()["error"],
        "send_cancelled"
    );
}

#[test]
fn profile_records_are_minimal_private_and_bound_to_one_operation() {
    let profile = Profile::new();
    let tickets = profile.open(EPOCH);
    register(&tickets, &key(1)).unwrap();
    let path = tickets.files.path(&key(1)).unwrap();
    let sealed = fs::read(&path).unwrap();
    assert!(!sealed.windows(64).any(|b| b == key(1).ticket.as_bytes()));
    let plain = String::from_utf8(crate::dpapi::unprotect(&sealed).unwrap()).unwrap();
    for secret in [
        "secret-body",
        "private-path",
        "photo:8",
        "random_id",
        "members",
    ] {
        assert!(!plain.contains(secret));
    }
    let wrong_op = Ticket {
        operation_id: "c".repeat(64),
        ..key(1)
    };
    assert_eq!(tickets.take(wrong_op.clone()).err(), Some(INVALID));
    for cmd in [
        Command::SendStatus(wrong_op.clone()),
        Command::SendAck(wrong_op),
    ] {
        assert_eq!(control(&tickets, cmd), Err(INVALID));
    }
    for (account, binding) in [(42, "a"), (41, "b")] {
        let other = Tickets::new(&profile.0, account, &binding.repeat(64), NEXT).unwrap();
        assert_eq!(control(&other, Command::SendStatus(key(1))), Err(INVALID));
        assert_eq!(control(&other, Command::SendAck(key(1))), Err(INVALID));
    }
    assert_eq!(fs::read(&path).unwrap(), sealed);
    let (run, _) = tickets.take(key(1)).unwrap();
    tickets.arm(&run).unwrap();
    assert_eq!(register(&tickets, &key(2)), Ok(json!(true)));
    let sibling = tickets.files.path(&key(2)).unwrap();
    fs::copy(&path, &sibling).unwrap();
    assert!(control(&tickets, Command::SendAck(key(2))).is_err());
    assert!(sibling.exists());
    assert_eq!(
        control(&tickets, Command::SendStatus(key(1))).unwrap()["state"],
        "armed"
    );
}

#[test]
fn damaged_linked_or_missing_records_cannot_be_armed_or_acknowledged_as_valid() {
    let profile = Profile::new();
    let tickets = profile.open(EPOCH);
    register(&tickets, &key(1)).unwrap();
    let (run, _) = tickets.take(key(1)).unwrap();
    let path = tickets.files.path(&key(1)).unwrap();
    let link = profile.0.join("link");
    fs::hard_link(&path, &link).unwrap();
    assert_eq!(control(&tickets, Command::SendAck(key(1))), Err(STORAGE));
    assert_eq!(tickets.arm(&run), Err(STORAGE));
    fs::remove_file(&link).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::{PermissionsExt, symlink};
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o077, 0);
        fs::rename(&path, &link).unwrap();
        symlink(&link, &path).unwrap();
        assert_eq!(tickets.arm(&run), Err(STORAGE));
        assert_eq!(control(&tickets, Command::SendAck(key(1))), Err(STORAGE));
        fs::remove_file(&path).unwrap();
        fs::rename(&link, &path).unwrap();
    }
    let mut blob = fs::read(&path).unwrap();
    blob[20] ^= 1;
    fs::write(&path, &blob).unwrap();
    assert_eq!(tickets.arm(&run), Err(STORAGE));
    assert_eq!(control(&tickets, Command::SendStatus(key(1))), Err(STORAGE));
    assert_eq!(control(&tickets, Command::SendAck(key(1))), Err(STORAGE));
    assert_eq!(fs::read(&path).unwrap(), blob);
    assert_eq!(register(&tickets, &key(2)), Ok(json!(true)));
    fs::remove_file(path).unwrap();
    assert_eq!(tickets.arm(&run), Err(STORAGE));
    assert_eq!(
        control(&tickets, Command::SendStatus(key(1))).unwrap()["state"],
        "absent"
    );
    assert!(tickets.take(key(2)).is_ok());
}

#[tokio::test]
async fn failed_arm_never_reaches_the_rpc_and_failed_result_never_reaches_the_pipe() {
    let profile = Profile::new();
    let tickets = profile.open(EPOCH);
    register(&tickets, &key(1)).unwrap();
    let path = tickets.files.path(&key(1)).unwrap();
    let result = tickets
        .execute(key(1), async |_, gate| {
            fs::remove_file(&path).unwrap();
            gate.arm()?;
            panic!("unrecorded final invocation");
        })
        .await;
    assert_eq!(result, Err(STORAGE));
    register(&tickets, &key(2)).unwrap();
    let path = tickets.files.path(&key(2)).unwrap();
    let result = tickets
        .execute(key(2), async |_, gate| {
            gate.arm()?;
            fs::write(path, b"corrupted").unwrap();
            Ok(Sent {
                ids: vec![Some(8), Some(9)],
            })
        })
        .await;
    assert_eq!(result, Err(STORAGE));
    assert_eq!(control(&tickets, Command::SendAck(key(2))), Err(STORAGE));
}
