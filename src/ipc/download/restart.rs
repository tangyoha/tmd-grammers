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
const RECEIPT: &str = ".tdl-offline.sha256";
const OUTPUT: &str = "测试 文件 2.bin";

fn payload() -> Vec<u8> {
    (0..SIZE).map(|n| (n / BLOCK + 1) as u8).collect()
}

async fn attempt(dir: &Path, stage: &str) {
    let path = dir.join(OUTPUT);
    let receipt = check(&path, "offline").unwrap();
    assert_eq!(
        transfer::checkpoint_block(
            &path,
            "offline-document",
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
        directory: None,
        check: Some(Box::new(move |digest| {
            assert_eq!(digest, expected);
            receipt.verify(digest)?;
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
        "offline-document",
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
    // Resuming with a legacy digest works. A later verified skip cannot
    // retroactively authorize deletion of whichever file happens to be here.
    let verify = check(&path, "offline").unwrap();
    let (_, stop) = watch::channel(false);
    assert!(
        complete(&path, &verify, SIZE as u64, stop)
            .unwrap()
            .is_some()
    );
    assert!(!marker.exists());
    // An unavailable sidecar must not damage or invalidate completed output.
    fs::create_dir(&marker).unwrap();
    record_owner(&path, "offline", &digest, identity);
    fs::remove_dir(&marker).unwrap();
    let (_, stop) = watch::channel(false);
    assert!(
        complete(&path, &verify, SIZE as u64, stop)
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
        attempt(&dir, &stage).await;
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
    fs::create_dir(&dir).unwrap();
    let dir = dir.canonicalize().unwrap();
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
        assert!(!dir.join(OUTPUT).exists());
    };

    // Leave only odd parts, including the short tail, on disk.
    interrupt("sparse", 41);
    assert!(!dir.join(RECEIPT).exists());
    for entry in fs::read_dir(&dir).unwrap() {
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
    assert_eq!(
        fs::read_to_string(dir.join(RECEIPT)).unwrap(),
        format!("{:x}", Sha256::digest(payload()))
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(dir.join(RECEIPT))
                .unwrap()
                .permissions()
                .mode()
                & 0o077,
            0
        );
    }
    attempt(&dir, "finish").await;
    assert_eq!(fs::read(dir.join(OUTPUT)).unwrap(), payload());
    for name in [OUTPUT, RECEIPT] {
        fs::remove_file(dir.join(name)).unwrap();
    }
    fs::remove_dir(dir).unwrap(); // All partials and locks must have gone.
}
