use super::{
    flow::{Api, Call, Step, drive},
    *,
};
use grammers_client::tl;
use grammers_session::updates::UpdatesLike;
use std::{
    collections::VecDeque,
    time::{SystemTime, UNIX_EPOCH},
};

struct Fake {
    steps: VecDeque<Step>,
    dc: i32,
    calls: Vec<(i32, &'static str)>,
}
impl Fake {
    fn new(steps: Vec<Step>) -> Self {
        Self {
            steps: steps.into(),
            dc: 2,
            calls: vec![],
        }
    }
}
impl Api for Fake {
    async fn switch(&mut self, dc: i32) -> Result<()> {
        if dc == 99 {
            std::future::pending::<()>().await;
        }
        self.dc = dc;
        Ok(())
    }
    async fn invoke(&mut self, call: Call) -> Result<Step> {
        let kind = match call {
            Call::Export => "export",
            Call::Import(value) => {
                assert_eq!(value, [42]);
                "import"
            }
            Call::Send => "send",
            Call::Resend(hash) => {
                assert_eq!(hash, "old");
                "resend"
            }
            Call::SignIn { hash, .. } => {
                assert_eq!(hash, "fresh");
                "sign_in"
            }
            Call::Password(_) => "password",
        };
        self.calls.push((self.dc, kind));
        self.steps.pop_front().ok_or("unexpected_request")
    }
}

#[tokio::test(start_paused = true)]
async fn qr_refreshes_on_expiry_and_update_then_uses_import_dc_for_every_password() {
    let expires = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i32
        + 25;
    let mut fake = Fake::new(vec![
        Step::Qr(expires, vec![254]),
        Step::Qr(expires, vec![255]),
        Step::Migrate(4, Some(vec![42])),
        Step::Password(None),
        Step::Password(Some("wrong_password")),
        Step::Password(Some("password_expired")),
        Step::Accepted,
    ]);
    let (tx, mut lines) = mpsc::channel(1);
    let (u, mut updates) = mpsc::channel(2);
    let mut events = vec![];
    drive(&mut fake, true, &mut lines, &mut updates, |e| {
        if e["event"] == "qr" && !events.is_empty() {
            u.try_send(UpdatesLike::Updates(tl::enums::Updates::UpdateShort(
                tl::types::UpdateShort {
                    update: tl::enums::Update::LoginToken,
                    date: 0,
                },
            )))
            .unwrap();
        } else if e["event"] == "password" {
            tx.try_send(Ok(json!({"action":"password","value":"fixture"})))
                .unwrap();
        }
        events.push(e);
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(events[0]["token"], "_g");
    assert_eq!(events[1]["token"], "_w");
    assert_eq!(
        fake.calls,
        [
            (2, "export"),
            (2, "export"),
            (2, "export"),
            (4, "import"),
            (4, "password"),
            (4, "password"),
            (4, "password")
        ]
    );
}

#[tokio::test]
async fn phone_migration_resend_cooldown_and_wrong_code_keep_hash_private() {
    let code = |hash: &str, seconds| Step::Code {
        hash: hash.to_string(),
        channel: "sms",
        length: Some(5),
        resend: Some(seconds),
    };
    let mut fake = Fake::new(vec![
        Step::Migrate(5, None),
        code("old", 0),
        code("fresh", 30),
        Step::WrongCode,
        Step::Password(None),
        Step::Accepted,
    ]);
    let (tx, mut lines) = mpsc::channel(1);
    let (_u, mut updates) = mpsc::channel(1);
    let mut inputs = ["resend", "resend", "code", "code", "password"].into_iter();
    let mut prompts = vec![];
    drive(&mut fake, false, &mut lines, &mut updates, |e| {
        assert!(!e.to_string().contains("fresh") && !e.to_string().contains("old"));
        tx.try_send(Ok(json!({"action":inputs.next().unwrap(),"value":"test"})))
            .unwrap();
        prompts.push(e);
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(prompts[2]["error"], "resend_unavailable");
    assert_eq!(prompts[3]["error"], "wrong_code");
    assert_eq!(
        fake.calls,
        [
            (2, "send"),
            (5, "send"),
            (5, "resend"),
            (5, "sign_in"),
            (5, "sign_in"),
            (5, "password")
        ]
    );
}
#[tokio::test]
async fn migration_and_flood_never_loop() {
    let (_tx, mut lines) = mpsc::channel(1);
    let (_u, mut updates) = mpsc::channel(1);
    let mut fake = Fake::new(vec![
        Step::Migrate(4, None),
        Step::Migrate(5, None),
        Step::Migrate(4, None),
    ]);
    assert_eq!(
        drive(&mut fake, false, &mut lines, &mut updates, |_| Ok(())).await,
        Err("invalid_dc")
    );
    let mut fake = Fake::new(vec![Step::Flood(3600)]);
    assert_eq!(
        drive(&mut fake, true, &mut lines, &mut updates, |e| {
            assert_eq!(e["seconds"], 3600);
            Ok(())
        })
        .await,
        Err("flood_wait")
    );
    let mut fake = Fake::new(vec![Step::Password(None)]);
    drop(_tx);
    assert_eq!(
        drive(&mut fake, false, &mut lines, &mut updates, |_| Ok(())).await,
        Err("cancelled")
    );
}
#[test]
fn lines_and_phone_are_bounded() {
    let input = vec![b'1'; 20000];
    assert_eq!(frame(&mut &input[..]), Err("invalid_frame"));
    let mut login: Login = serde_json::from_value(
        json!({"api_id":1,"api_hash":"a".repeat(32),"method":"phone","proxy":null}),
    )
    .unwrap();
    for bad in [
        "12345",
        "+1234",
        "+0123456",
        "+1234 56",
        "+12345678901234567",
    ] {
        login.phone = bad.into();
        assert!(login.validate().is_err());
    }
    login.phone = "+12345678".into();
    login.validate().unwrap();
}

#[tokio::test(start_paused = true)]
async fn wait_before_first_resend_is_checked_at_answer_time() {
    let mut fake = Fake::new(vec![
        Step::Code {
            hash: "old".into(),
            channel: "sms",
            length: Some(5),
            resend: Some(30),
        },
        Step::Accepted,
    ]);
    let (tx, mut lines) = mpsc::channel(1);
    let (_u, mut updates) = mpsc::channel(1);
    let mut count = 0;
    drive(&mut fake, false, &mut lines, &mut updates, |_| {
        count += 1;
        assert_eq!(count, 1);
        let tx = tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(31)).await;
            tx.send(Ok(json!({"action":"resend"}))).await.unwrap();
        });
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(fake.calls, [(2, "send"), (2, "resend")]);
}
#[tokio::test]
async fn qr_network_migration_reexports_without_a_token() {
    let mut fake = Fake::new(vec![
        Step::Migrate(5, None),
        Step::Migrate(4, Some(vec![42])),
        Step::Accepted,
    ]);
    let (_tx, mut lines) = mpsc::channel(1);
    let (_u, mut updates) = mpsc::channel(1);
    drive(&mut fake, true, &mut lines, &mut updates, |_| Ok(()))
        .await
        .unwrap();
    assert_eq!(fake.calls, [(2, "export"), (5, "export"), (4, "import")]);
}

#[tokio::test(start_paused = true)]
async fn stalled_dc_migration_times_out_or_stops_on_cancel() {
    for cancel in [false, true] {
        let mut fake = Fake::new(vec![Step::Migrate(99, None)]);
        let (tx, mut lines) = mpsc::channel(1);
        let (_u, mut updates) = mpsc::channel(2);
        let (result, _) = tokio::join!(
            drive(&mut fake, true, &mut lines, &mut updates, |_| Ok(())),
            async {
                if cancel {
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    tx.send(Ok(json!({"action":"cancel"}))).await.unwrap();
                }
            }
        );
        assert_eq!(
            result,
            Err(if cancel { "cancelled" } else { "login_timeout" })
        );
    }
}
