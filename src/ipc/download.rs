use super::{
    Service,
    paths::{self, Output, Receipts},
};
use crate::{Result, queue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use tdl_rust::{telegram, transfer, user::canonical};
use tokio::sync::watch;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Item {
    pub peer: String,
    pub message_id: i32,
    pub media_id: String,
    pub size: u64,
    pub path: String,
}

impl Item {
    fn validate(&self) -> Result<()> {
        let (kind, id) = self.media_id.split_once(':').ok_or("invalid_media")?;
        if !matches!(kind, "photo" | "document")
            || canonical(id).is_err()
            || canonical(&self.peer).is_err()
            || self.size == 0
            || self.size > (8u64 << 30)
            || self.message_id <= 0
        {
            return Err("invalid_job");
        }
        Ok(())
    }
    pub fn key(&self, user_id: i64, path: &Path) -> Result<String> {
        self.validate()?;
        let mut key = Sha256::new();
        key.update(b"tmd-ipc-v2\0");
        key.update(user_id.to_le_bytes());
        key.update(canonical(&self.peer)?.to_le_bytes());
        key.update(self.message_id.to_le_bytes());
        key.update(self.size.to_le_bytes());
        key.update(self.media_id.as_bytes());
        key.update([0]);
        #[cfg(windows)]
        key.update(path.to_string_lossy().to_lowercase().as_bytes());
        #[cfg(unix)]
        key.update(path.as_os_str().as_encoded_bytes());
        Ok(format!("{:x}", key.finalize()))
    }
}

pub(super) fn receipt(path: &Path, key: &str) -> PathBuf {
    path.with_file_name(format!(".tdl-{key}.sha256"))
}

pub(super) fn expected_digest(
    receipts: &Receipts,
    path: &Path,
    key: &str,
) -> Result<Option<String>> {
    let Some(mut file) = receipts.open(&receipt(path, key))? else {
        return Ok(None);
    };
    let mut bytes = [0u8; 64];
    if file.metadata().map_err(|_| "read_queue_hash")?.len() != 64 {
        return Err("invalid_queue_hash");
    }
    file.read_exact(&mut bytes).map_err(|_| "read_queue_hash")?;
    let digest = String::from_utf8(bytes.to_vec()).map_err(|_| "invalid_queue_hash")?;
    if !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("invalid_queue_hash");
    }
    Ok(Some(digest.to_ascii_lowercase()))
}

fn verifier(root: &paths::Root, path: &Path, key: &str) -> Result<transfer::CheckDigest> {
    // A legacy checkpoint may already have a valid digest on a read-only root.
    if let Some(hash) = expected_digest(&root.receipts(false)?, path, key)? {
        return Ok(Box::new(move |digest| {
            queue::Check::Expected(hash).verify(digest)
        }));
    }
    let receipts = root.receipts(true)?;
    let legacy = receipt(path, key);
    // The blocking verifier may outlive a cancelled request. Keep the
    // directory pinned and resolve the write target just before publication.
    Ok(Box::new(move |digest| {
        queue::Check::Record(receipts.target(&legacy)?).verify(digest)
    }))
}

fn complete(
    path: &Path,
    expected: Option<String>,
    size: u64,
    stop: watch::Receiver<bool>,
) -> Result<Option<Value>> {
    let Some(mut file) = paths::regular(path)? else {
        return Ok(None);
    };
    let expected = expected.ok_or("output_exists")?;
    if file.metadata().map_err(|_| "read_result")?.len() != size {
        return Err("size_mismatch");
    }
    let mut buf = vec![0u8; 256 * 1024];
    let mut hash = Sha256::new();
    let mut count = 0;
    loop {
        if *stop.borrow() {
            return Err("cancelled");
        }
        let n = file.read(&mut buf).map_err(|_| "read_result")?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
        count += n as u64;
    }
    if count != size {
        return Err("size_mismatch");
    }
    let digest = hash.finalize().into();
    queue::Check::Expected(expected).verify(digest)?;
    Ok(Some(
        json!({"bytes":size,"sha256":queue::hex_digest(digest),"skipped":true,"reused_bytes":size}),
    ))
}

/// Where recently looked up media is stored. A stale entry costs one idle
/// connection at most, because every download checks its message again.
#[derive(Default)]
pub(super) struct Hints(std::cell::RefCell<std::collections::VecDeque<(String, i32)>>);
impl Hints {
    pub fn observe(&self, media: &tdl_rust::user::Media) {
        let mut known = self.0.borrow_mut();
        known.retain(|(id, _)| *id != media.id);
        known.push_front((media.id.clone(), media.dc));
        known.truncate(32);
    }
    fn dc(&self, media_id: &str) -> Option<i32> {
        let known = self.0.borrow();
        known.iter().find(|(id, _)| id == media_id).map(|x| x.1)
    }
}

#[derive(Default)]
pub(super) struct Reservations(std::cell::RefCell<std::collections::HashSet<String>>);
struct Reservation<'a>(&'a Reservations, String);
impl Reservations {
    fn claim(&self, path: &Path) -> Result<Reservation<'_>> {
        #[cfg(target_os = "linux")]
        let name = path.to_string_lossy().into_owned();
        // Windows and the default macOS volume are case insensitive.
        #[cfg(not(target_os = "linux"))]
        let name = path.to_string_lossy().to_lowercase();
        if !self.0.borrow_mut().insert(name.clone()) {
            return Err("download_busy");
        }
        Ok(Reservation(self, name))
    }
}
impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.0.0.borrow_mut().remove(&self.1);
    }
}

// One logical download can reopen its checkpoint several times. Never count
// bytes fetched earlier in this job as bytes saved by a previous run.
#[derive(Default)]
struct Accounting {
    retries: std::cell::Cell<u32>,
    fetched: std::cell::Cell<u64>,
    reported: std::cell::Cell<u64>,
}

impl Accounting {
    fn end_attempt(&self, fetched: u64, retries: u32) {
        self.fetched.set(self.fetched.get().saturating_add(fetched));
        self.retries.set(self.retries.get().saturating_add(retries));
    }
    fn reused(&self, size: u64) -> u64 {
        size.saturating_sub(self.fetched.get())
    }
}

impl Service<'_> {
    async fn fetch(
        &self,
        id: u64,
        item: &Item,
        out: &Arc<Output>,
        key: &str,
        accounting: &Accounting,
    ) -> Result<Value> {
        let user = &self.user;
        let pool = user.pool;
        let identity = format!("tmd-v2:{key}");
        let part_size =
            transfer::checkpoint_block(&out.path, &identity, item.size, self.part_size)?;
        let d = user.resolve(&item.peer).await?;
        if d.chat.id != item.peer {
            return Err("wrong_peer");
        }
        let source =
            telegram::Source::from_peer(user.client, pool, d.reference, item.message_id).await?;
        if source.dialog_id() != Some(canonical(&item.peer)?)
            || source.identity != item.media_id
            || source.size != item.size
        {
            return Err("media_changed");
        }
        let input = self.backend.open(id, &source).await?;
        let workers = input.workers(part_size);
        let target = transfer::Target {
            path: &out.path,
            directory: Some(out.clone()),
            check: Some(verifier(&self.root, &out.path, key)?),
        };
        let mut last = None;
        let prior = accounting.retries.get();
        let disk = transfer::download_to(
            target,
            &identity,
            item.size,
            workers,
            part_size,
            |offset, len| input.read(offset, len),
            |bytes, total| {
                if bytes >= accounting.reported.get() && (bytes == total
                    || last.is_none_or(|t: Instant| t.elapsed() >= Duration::from_millis(400)))
                {
                    accounting.reported.set(bytes);
                    last = Some(Instant::now());
                    self.out.progress(
                        id,
                        json!({"bytes":bytes,"total":total,"part_retries":prior.saturating_add(input.retries())}),
                    );
                }
            },
        )
        .await;
        accounting.end_attempt(input.fetched(), input.retries());
        let disk = disk?;
        if disk.cleanup_pending {
            self.cleanup_pending.set(self.cleanup_pending.get() + 1);
        }
        let digest = queue::hex_digest(disk.verified_sha256.ok_or("missing_verification")?);
        Ok(
            json!({"bytes":item.size,"sha256":digest,"skipped":false,"reused_bytes":accounting.reused(item.size),"cleanup_pending":disk.cleanup_pending,"part_retries":accounting.retries.get(),"part_size":part_size,"verify_ms":disk.verification.as_millis() as u64}),
        )
    }

    pub async fn download(
        &self,
        id: u64,
        item: Item,
        mut stop: tokio::sync::oneshot::Receiver<()>,
    ) -> Result<Value> {
        item.validate()?;
        let out = Arc::new(self.root.output(&item.path, true)?);
        let _reservation = self.paths.claim(out.stable())?;
        let key = item.key(self.user.id, out.stable())?;
        let (cancel, verify_stop) = watch::channel(false);
        let work = async {
            let locked = out.clone();
            let verify = expected_digest(&self.root.receipts(false)?, &out.path, &key)?;
            let size = item.size;
            if let Some(done) = tokio::task::spawn_blocking(move || {
                complete(&locked.path, verify, size, verify_stop)
            })
            .await
            .map_err(|_| "read_result")??
            {
                return Ok(done);
            }
            // Dial while the peer and message are checked again below.
            if item.size >= desktop_download::LARGE_FILE
                && let Some(dc) = self.hints.dc(&item.media_id)
            {
                self.backend.prepare(self.user.pool, dc);
            }
            let accounting = Accounting::default();
            self.budget
                .run(
                    self.user.pool,
                    async |_| self.fetch(id, &item, &out, &key, &accounting).await,
                    |reason, seconds| {
                        self.out
                            .progress(id, json!({"retry":reason,"seconds":seconds}))
                    },
                )
                .await
        };
        let result = tokio::select! {
            biased;
            result=work=>result,
            _=&mut stop=>Err("cancelled"),
        };
        if result.is_err() {
            cancel.send_replace(true);
            cancel.closed().await;
            transfer::drain_output(&out.path).await;
        }
        if let Some(cache) = self.cache {
            let _ = cache.save_salts(self.user.pool.salts());
        }
        result
    }
}

#[cfg(test)]
mod restart;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_receipt_only_matches_the_topic_path_that_created_it() {
        use std::fs;
        let tmp = std::env::temp_dir().join(format!("tmd-topics-{}", getrandom::u64().unwrap()));
        let profile = tmp.join("profile");
        let media = tmp.join("media");
        fs::create_dir_all(&profile).unwrap();
        let mut item = Item {
            peer: "-1001234567890".into(),
            message_id: 12,
            media_id: "document:42".into(),
            size: 4,
            path: "chat/Topic_41/file.mp4".into(),
        };
        let hash = Sha256::digest(b"data");
        {
            let root = paths::Root::open(&media, &profile).unwrap();
            let first = root.output(&item.path, true).unwrap();
            let key = item.key(55, first.stable()).unwrap();
            fs::write(&first.path, b"data").unwrap();
            verifier(&root, &first.path, &key).unwrap()(hash.into()).unwrap();
            assert!(!receipt(&first.path, &key).exists());
        }
        {
            let root = paths::Root::open(&media, &profile).unwrap();
            let receipts = root.receipts(false).unwrap();
            let check = |item: &Item| {
                let out = root.output(&item.path, false)?;
                let key = item.key(55, out.stable())?;
                let expected = expected_digest(&receipts, &out.path, &key)?;
                complete(&out.path, expected, item.size, watch::channel(false).1)
            };
            assert_eq!(check(&item).unwrap().unwrap()["skipped"], true);
            // A layout change may put the same message under a different folder.
            item.path = "chat/Topic_42/file.mp4".into();
            let other = root.output(&item.path, true).unwrap();
            fs::write(&other.path, b"data").unwrap();
            assert_eq!(check(&item), Err("output_exists"));
            let key = item.key(55, other.stable()).unwrap();
            fs::write(receipt(&other.path, &key), format!("{hash:x}")).unwrap();
            assert_eq!(check(&item).unwrap().unwrap()["skipped"], true);
        }
        fs::remove_dir_all(tmp).unwrap();
    }

    #[test]
    fn legacy_skip_is_read_only_and_bad_central_receipts_are_not_bypassed() {
        use std::fs;
        let tmp = std::env::temp_dir().join(format!("tmd-legacy-{}", getrandom::u64().unwrap()));
        let profile = tmp.join("profile");
        let media = tmp.join("media");
        let meta = media.join(".tdl-meta");
        fs::create_dir_all(&profile).unwrap();
        {
            let root = paths::Root::open(&media, &profile).unwrap();
            let out = root.output("chat/2026/item.jpg", true).unwrap();
            let legacy = receipt(&out.path, "old");
            let central = meta.join(".tdl-old.sha256");
            let read = || expected_digest(&root.receipts(false)?, &out.path, "old");
            let skip = || complete(&out.path, read()?, 4, watch::channel(false).1);
            fs::write(&out.path, b"data").unwrap();
            assert_eq!(skip(), Err("output_exists"));
            let hash = format!("{:x}", Sha256::digest(b"data"));
            fs::write(&legacy, &hash).unwrap();
            assert_eq!(skip().unwrap().unwrap()["skipped"], true);
            let verify = verifier(&root, &out.path, "old").unwrap();
            verify(Sha256::digest(b"data").into()).unwrap();
            assert!(!meta.exists());

            fs::create_dir(&meta).unwrap();
            assert!(skip().unwrap().is_some());
            fs::write(&central, "bad").unwrap();
            assert_eq!(skip(), Err("invalid_queue_hash"));
            fs::write(&central, "0".repeat(64)).unwrap();
            assert_eq!(skip(), Err("sha256_mismatch"));
            fs::remove_file(&central).unwrap();
            fs::hard_link(&legacy, &central).unwrap();
            assert_eq!(skip(), Err("unsafe_file"));
            fs::remove_file(&central).unwrap();
            #[cfg(unix)]
            {
                std::os::unix::fs::symlink(&legacy, &central).unwrap();
                assert_eq!(skip(), Err("unsafe_file"));
                fs::remove_file(&central).unwrap();
            }
            assert_eq!(fs::read_to_string(legacy).unwrap(), hash);
            assert!(skip().unwrap().is_some());
        }
        fs::remove_dir_all(tmp).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn receipt_publication_rejects_a_replaced_directory() {
        use std::fs;
        let tmp = std::env::temp_dir().join(format!("tmd-move-{}", getrandom::u64().unwrap()));
        let profile = tmp.join("profile");
        let media = tmp.join("media");
        let meta = media.join(".tdl-meta");
        fs::create_dir_all(&profile).unwrap();
        let root = paths::Root::open(&media, &profile).unwrap();
        let out = root.output("file.dat", true).unwrap();
        let verify = verifier(&root, &out.path, "test").unwrap();
        fs::rename(&meta, media.join("moved")).unwrap();
        fs::create_dir(&meta).unwrap();
        assert_eq!(verify([1; 32]), Err("unsafe_path"));
        assert_eq!(fs::read_dir(&meta).unwrap().count(), 0);
        assert_eq!(fs::read_dir(media.join("moved")).unwrap().count(), 0);
        fs::remove_dir_all(tmp).unwrap();
    }

    #[test]
    fn restarted_jobs_count_only_bytes_reused_from_before_the_job() {
        let stats = Accounting::default();
        stats.end_attempt(128, 2);
        stats.end_attempt(256, 1);
        assert_eq!(stats.reused(512), 128);
        assert_eq!(stats.retries.get(), 3);
        stats.end_attempt(256, 0);
        assert_eq!(stats.reused(512), 0);
    }
    #[test]
    fn hints_keep_the_latest_place_of_a_few_media() {
        let hints = Hints::default();
        let mut media = tdl_rust::user::Media {
            dc: 4,
            kind: "document",
            id: "document:91".into(),
            size: 1,
            date: 1,
            name: None,
            mime: String::new(),
            width: None,
            height: None,
            duration: None,
            title: None,
            performer: None,
        };
        // The data center stays inside this process.
        assert!(json!(&media).get("dc").is_none());
        hints.observe(&media);
        media.dc = 2;
        hints.observe(&media);
        assert_eq!(hints.dc("document:91"), Some(2));
        assert_eq!(hints.dc("photo:91"), None);
        for id in 0..32 {
            media.id = format!("photo:{id}");
            hints.observe(&media);
        }
        assert_eq!(hints.dc("photo:0"), Some(2));
        assert_eq!(hints.dc("document:91"), None);
    }
    #[test]
    fn reservations_use_platform_path_rules() {
        let paths = Reservations::default();
        let one = paths.claim(Path::new("A.bin")).unwrap();
        assert!(paths.claim(Path::new("A.bin")).is_err());
        assert_eq!(
            paths.claim(Path::new("a.bin")).is_ok(),
            cfg!(target_os = "linux")
        );
        drop(one);
        assert!(paths.claim(Path::new("A.bin")).is_ok());
    }
    #[test]
    fn checkpoints_and_receipts_are_account_and_media_scoped() {
        let p = Path::new("C:/data/file.jpg");
        let mut i = Item {
            peer: "-1000000000008".into(),
            message_id: 2,
            media_id: "photo:7".into(),
            size: 1,
            path: "file.jpg".into(),
        };
        let k = i.key(1, p).unwrap();
        #[cfg(windows)]
        assert_eq!(i.key(1, Path::new("c:/data/FILE.JPG")).unwrap(), k);
        assert_ne!(i.key(2, p).unwrap(), k);
        i.peer = "99".into();
        assert_ne!(i.key(1, p).unwrap(), k);
        i.peer = "-1000000000008".into();
        i.media_id = "document:7".into();
        assert_ne!(i.key(1, p).unwrap(), k);
        i.media_id = "photo:0".into();
        assert!(i.key(1, p).is_err());
    }
}
