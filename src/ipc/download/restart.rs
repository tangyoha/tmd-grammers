//! Stop a real process without running Rust destructors, then resume from a
//! different process. The files and the RPC payload are entirely synthetic.
use super::*;
use std::{
    cell::RefCell,
    collections::HashSet,
    env,
    fs::{self, OpenOptions},
    io::{Seek, SeekFrom, Write},
    process::{self, Command},
    time::{SystemTime, UNIX_EPOCH},
};

const BLOCK: usize = 256 << 10;
const TAIL: usize = 123;
const SIZE: usize = 7 * BLOCK + TAIL;
const CHILD: &str = "TDL_TEST_QUEUE_EXIT";
const IDENTITY: &str = "tmd-v2:offline";
const RECEIPT: &str = ".tdl-offline.sha256";
const OUTPUT: &str = "测试 文件 2.bin";

fn payload() -> Vec<u8> {
    (0..SIZE).map(|n| (n / BLOCK + 1) as u8).collect()
}

async fn attempt(dir: &Path, stage: &str) {
    let root = paths::Root::open(&dir.join("media"), &dir.join("profile")).unwrap();
    let out = Arc::new(root.output(&format!("chat/{OUTPUT}"), true).unwrap());
    let path = out.path.clone();
    let verify = verifier(&root, &path, "offline").unwrap();
    assert_eq!(
        transfer::checkpoint_block(
            &path,
            IDENTITY,
            SIZE as u64,
            if stage == "sparse" { BLOCK } else { 128 << 10 }
        )
        .unwrap(),
        BLOCK
    );
    let writing = stage == "sparse";
    let verifying = stage == "receipt";
    let expected: [u8; 32] = Sha256::digest(payload()).into();
    let target = transfer::Target {
        path: &path,
        directory: Some(out.clone()),
        check: Some(Box::new(move |digest| {
            assert_eq!(digest, expected);
            verify(digest)?;
            if verifying {
                process::exit(42);
            }
            Ok(())
        })),
    };
    let seen = RefCell::new(HashSet::new());
    let mut first_update = true;
    let run = transfer::download_to(
        target,
        IDENTITY,
        SIZE as u64,
        8,
        BLOCK,
        |offset, len| {
            let part = offset as usize / BLOCK;
            assert!(seen.borrow_mut().insert(part));
            if !writing {
                // The remaining intact parts must never be requested again.
                assert!(verifying && [0, 2, 3, 4, 6, 7].contains(&part));
            }
            async move {
                if writing && part.is_multiple_of(2) {
                    std::future::pending::<()>().await;
                }
                Ok(vec![(part + 1) as u8; len])
            }
        },
        |written, _| {
            if verifying && first_update {
                assert_eq!(written, (2 * BLOCK) as u64);
                first_update = false;
            }
            if writing && written == (3 * BLOCK + TAIL) as u64 {
                process::exit(41);
            }
        },
    );
    let result = tokio::time::timeout(Duration::from_secs(45), run)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stage, "finish");
    assert_eq!(result.verified_sha256, Some(expected));
    let file = fs::File::open(&path).unwrap();
    let identity = result
        .published_identity
        .expect("identity of published file");
    assert_eq!(transfer::file_identity(&file), Some(identity));
    drop(file);
    let digest = queue::hex_digest(expected);
    let (marker, _) = owner_receipt(&path, "offline", &digest, identity);
    let receipts = root.receipts(false).unwrap();
    let marker = receipts.target(&marker).unwrap();
    // A verified skip cannot authorize deletion of a replacement file.
    let verify = expected_digest(&root.receipts(false).unwrap(), &path, "offline").unwrap();
    let (_, stop) = watch::channel(false);
    assert!(
        complete(&path, verify.clone(), SIZE as u64, stop)
            .unwrap()
            .is_some()
    );
    assert!(!marker.exists());
    // An unavailable sidecar must not damage or invalidate completed output.
    fs::create_dir(&marker).unwrap();
    record_owner(&receipts, &path, "offline", &digest, identity);
    fs::remove_dir(&marker).unwrap();
    let (_, stop) = watch::channel(false);
    assert!(
        complete(&path, verify, SIZE as u64, stop)
            .unwrap()
            .is_some()
    );
    assert!(seen.into_inner().is_empty());
}

#[tokio::test]
async fn resume_across_process_exits() {
    if let Ok(stage) = env::var(CHILD) {
        assert!(matches!(stage.as_str(), "sparse" | "receipt"));
        let dir = env::current_dir().unwrap().canonicalize().unwrap();
        assert_eq!(
            dir.parent().unwrap(),
            env::temp_dir().canonicalize().unwrap()
        );
        assert!(
            dir.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("tdl-queue-loss-")
        );
        attempt(&env::temp_dir().join(dir.file_name().unwrap()), &stage).await;
        panic!("child returned without reaching the exit point");
    }
    let dir = env::temp_dir().join(format!(
        "tdl-queue-loss-{}-{}",
        process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let chat = dir.join("media/chat");
    let meta = dir.join("media/.tdl-meta");
    fs::create_dir_all(&chat).unwrap();
    fs::create_dir(dir.join("profile")).unwrap();
    let interrupt = |stage: &str, code: i32| {
        let child = Command::new(env::current_exe().unwrap())
            .current_dir(&dir)
            .env(CHILD, stage)
            .args([
                "--exact",
                "ipc::download::restart::resume_across_process_exits",
                "--nocapture",
            ])
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(code), "{child:?}");
        assert!(!chat.join(OUTPUT).exists());
    };

    // Leave only odd parts, including the short tail, on disk.
    interrupt("sparse", 41);
    let receipt = meta.join(RECEIPT);
    assert!(!receipt.exists());
    for entry in fs::read_dir(&chat).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|s| s != "part") {
            continue;
        }
        let mut file = OpenOptions::new().write(true).open(&path).unwrap();
        if path.to_string_lossy().ends_with(".sha256.part") {
            file.set_len(7 * 32 + 12).unwrap(); // tear the tail digest
        } else {
            file.seek(SeekFrom::Start((3 * BLOCK) as u64)).unwrap();
            file.write_all(b"x").unwrap(); // corrupt part 3 without changing length
        }
    }
    interrupt("receipt", 42);
    assert!(
        !chat.join(RECEIPT).exists(),
        "digest leaked into the media folder"
    );
    assert_eq!(
        fs::read_to_string(&receipt).unwrap(),
        format!("{:x}", Sha256::digest(payload()))
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&receipt).unwrap().permissions().mode() & 0o077,
            0
        );
    }
    attempt(&dir, "finish").await;
    assert_eq!(fs::read(chat.join(OUTPUT)).unwrap(), payload());
    fs::remove_file(chat.join(OUTPUT)).unwrap();
    fs::remove_file(receipt).unwrap();
    fs::remove_dir(chat).unwrap(); // All partials and locks must have gone.
    fs::remove_dir(meta).unwrap();
    fs::remove_dir(dir.join("media")).unwrap();
    fs::remove_dir(dir.join("profile")).unwrap();
    fs::remove_dir(dir).unwrap();
}
