use super::{
    Service,
    download::{self, Item},
    paths,
};
use crate::{Result, queue};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    time::{Duration, Instant},
};
use tokio::io::AsyncReadExt;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Cleanup {
    pub item: Item,
    pub sha256: String,
}

impl paths::Root {
    fn local(&self, user_id: i64, item: &Item, sha256: &str, delete: bool) -> Result<File> {
        let out = self.output(&item.path, false)?;
        let key = item.key(user_id, out.stable())?;
        let Some(digest) = download::expected_digest(&self.receipts(false)?, &out.path, &key)?
        else {
            return Err("missing_receipt");
        };
        if digest != sha256 {
            return Err("sha256_mismatch");
        }
        let file = paths::open_file(&out.path, delete)?.ok_or("missing_output")?;
        if file.metadata().map_err(|_| "read_result")?.len() != item.size {
            return Err("size_mismatch");
        }
        Ok(file)
    }
}

impl Service<'_> {
    pub async fn send(
        &self,
        id: u64,
        ticket: super::publish::Ticket,
        cancel: tokio::sync::oneshot::Receiver<()>,
    ) -> Result<Value> {
        let mut last = None;
        self.tickets
            .execute(ticket, async |job, publication| {
                self.user
                    .send(
                        job,
                        publication,
                        cancel,
                        |member, local| {
                            let item = Item {
                                peer: job.source.clone(),
                                message_id: member.message_id,
                                media_id: member.media_id.clone().ok_or("no_media")?,
                                size: member.size.ok_or("unknown_size")?,
                                path: local.path.clone(),
                            };
                            self.root.local(self.user.id, &item, &local.sha256, false)
                        },
                        |message_id, bytes, total| {
                            if bytes == total
                                || last.is_none_or(|t: Instant| {
                                    t.elapsed() >= Duration::from_millis(400)
                                })
                            {
                                last = Some(Instant::now());
                                self.out.progress(
                                    id,
                                    json!({"message_id":message_id,"bytes":bytes,"total":total}),
                                );
                            }
                        },
                    )
                    .await
            })
            .await
    }

    // The app calls cleanup only after the entire remote receipt is durable.
    // Revalidate the identity of the hashed file before deleting it.
    pub async fn cleanup(&self, job: Cleanup) -> Result<Value> {
        self.root.cleanup_for(self.user.id, job).await
    }
}

impl paths::Root {
    async fn cleanup_for(&self, user_id: i64, job: Cleanup) -> Result<Value> {
        let mut file =
            tokio::fs::File::from_std(self.local(user_id, &job.item, &job.sha256, true)?);
        let mut hash = Sha256::new();
        let mut bytes = vec![0u8; 256 * 1024];
        loop {
            let count = file.read(&mut bytes).await.map_err(|_| "read_result")?;
            if count == 0 {
                break;
            }
            hash.update(&bytes[..count]);
        }
        if format!("{:x}", hash.finalize()) != job.sha256 {
            return Err("sha256_mismatch");
        }
        let file = file.into_std().await;
        let out = self.output(&job.item.path, false)?;
        let key = job.item.key(user_id, out.stable())?;
        let identity = tdl_rust::transfer::file_identity(&file).ok_or("missing_identity")?;
        let (marker, proof) = download::owner_receipt(&out.path, &key, &job.sha256, identity);
        let receipts = self.receipts(false)?;
        let (mut owner, _marker) = receipts.open(marker, true)?.ok_or("missing_identity")?;
        let mut bytes = [0; 64];
        if owner.metadata().map_err(|_| "missing_identity")?.len() != 64
            || std::io::Read::read_exact(&mut owner, &mut bytes).is_err()
            || bytes.as_slice() != queue::hex_digest(proof).as_bytes()
            || tdl_rust::transfer::file_identity(&file) != Some(identity)
        {
            return Err("missing_identity");
        }
        // Retire only the marker we checked, and only after successful cleanup.
        // A stale marker cannot authorize a different file at this path.
        #[cfg(windows)]
        {
            tdl_rust::transfer::unlink_open(&file)?;
            let _ = tdl_rust::transfer::unlink_open(&owner);
        }
        #[cfg(unix)]
        {
            tdl_rust::transfer::unlink_unix(&file, &out.path)?;
            let _ = tdl_rust::transfer::unlink_unix(&owner, &_marker);
        }
        Ok(json!(true))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[tokio::test]
    async fn cleanup_checks_the_central_owner_first_then_supports_legacy_files() {
        let tmp = std::env::temp_dir().join(format!("tmd-owner-{}", getrandom::u64().unwrap()));
        let profile = tmp.join("profile");
        let media = tmp.join("media");
        fs::create_dir_all(&profile).unwrap();
        {
            let root = paths::Root::open(&media, &profile).unwrap();
            let item = Item {
                peer: "-1001234567890".into(),
                message_id: 12,
                media_id: "document:42".into(),
                size: 4,
                path: "chat/month/video.mp4".into(),
            };
            let out = root.output(&item.path, true).unwrap();
            let key = item.key(55, out.stable()).unwrap();
            let sha256 = format!("{:x}", Sha256::digest(b"data"));
            let job = || Cleanup {
                item: item.clone(),
                sha256: sha256.clone(),
            };
            let receipts = root.receipts(true).unwrap();
            fs::write(&out.path, b"data").unwrap();
            let identity =
                tdl_rust::transfer::file_identity(&File::open(&out.path).unwrap()).unwrap();
            let legacy_hash = download::receipt(&out.path, &key);
            let (legacy_owner, _) = download::owner_receipt(&out.path, &key, &sha256, identity);
            let central_hash = receipts.target(&legacy_hash).unwrap();
            let central_owner = receipts.target(&legacy_owner).unwrap();
            fs::write(&central_hash, &sha256).unwrap();
            download::record_owner(&receipts, &out.path, &key, &sha256, identity);
            assert_eq!(fs::read_dir(media.join(".tdl-meta")).unwrap().count(), 2);
            assert_eq!(fs::read_dir(media.join("chat/month")).unwrap().count(), 1);
            assert!(root.local(55, &item, &sha256, false).is_ok());

            // A damaged new proof must block cleanup even with a good legacy copy.
            fs::rename(&central_owner, &legacy_owner).unwrap();
            fs::write(&central_owner, "0".repeat(64)).unwrap();
            assert_eq!(root.cleanup_for(55, job()).await, Err("missing_identity"));
            assert!(out.path.exists() && legacy_owner.exists());
            fs::remove_file(&central_owner).unwrap();
            fs::rename(&central_hash, &legacy_hash).unwrap();
            assert_eq!(root.cleanup_for(55, job()).await, Ok(json!(true)));
            assert!(!out.path.exists() && !legacy_owner.exists());
            assert_eq!(fs::read_to_string(legacy_hash).unwrap(), sha256);
        }
        fs::remove_dir_all(tmp).unwrap();
    }

    #[tokio::test]
    async fn cleanup_requires_the_exact_user_media_and_current_file_digest() {
        let tmp = std::env::temp_dir().join(format!(
            "tmd-v2-receipt-{}-{}",
            std::process::id(),
            getrandom::u64().unwrap()
        ));
        let profile = tmp.join("profile");
        fs::create_dir_all(&profile).unwrap();
        {
            let root = paths::Root::open(&tmp.join("media"), &profile).unwrap();
            let item = Item {
                peer: "-1001234567890".into(),
                message_id: 12,
                media_id: "document:42".into(),
                size: 4,
                path: "chat/item.bin".into(),
            };
            let out = root.output(&item.path, true).unwrap();
            let key = item.key(55, out.stable()).unwrap();
            let sha256 = format!("{:x}", Sha256::digest(b"data"));
            let job = || Cleanup {
                item: item.clone(),
                sha256: sha256.clone(),
            };
            fs::write(&out.path, b"data").unwrap();
            assert_eq!(root.cleanup_for(55, job()).await, Err("missing_receipt"));
            fs::write(download::receipt(&out.path, &key), &sha256).unwrap();
            // A pre-upgrade digest is enough to reuse the download, never to delete it.
            assert!(root.local(55, &item, &sha256, false).is_ok());
            assert_eq!(root.cleanup_for(55, job()).await, Err("missing_identity"));
            assert_eq!(fs::read(&out.path).unwrap(), b"data");
            assert_eq!(root.cleanup_for(56, job()).await, Err("missing_receipt"));
            let mut wrong = job();
            wrong.item.media_id = "document:43".into();
            assert_eq!(root.cleanup_for(55, wrong).await, Err("missing_receipt"));
            fs::write(&out.path, b"swap").unwrap();
            assert_eq!(root.cleanup_for(55, job()).await, Err("sha256_mismatch"));
            assert_eq!(fs::read(&out.path).unwrap(), b"swap");
            fs::write(&out.path, b"data").unwrap();
            let identify =
                || tdl_rust::transfer::file_identity(&File::open(&out.path).unwrap()).unwrap();
            let original = identify();
            let receipts = root.receipts(true).unwrap();
            download::record_owner(&receipts, &out.path, &key, &sha256, original);
            let (old, _) = download::owner_receipt(&out.path, &key, &sha256, original);
            let old = receipts.target(&old).unwrap();
            let proof = fs::read(&old).unwrap();
            // Keep the first inode allocated. The replacement has identical
            // bytes, the same path, and the same account/media SHA-256 receipt.
            fs::rename(&out.path, out.path.with_file_name("original.bin")).unwrap();
            fs::write(&out.path, b"data").unwrap();
            assert!(root.local(55, &item, &sha256, false).is_ok());
            assert_eq!(root.cleanup_for(55, job()).await, Err("missing_identity"));
            assert_eq!(fs::read(&out.path).unwrap(), b"data");
            let fresh = identify();
            assert_ne!(original, fresh);
            let (marker, _) = download::owner_receipt(&out.path, &key, &sha256, fresh);
            let marker = receipts.target(&marker).unwrap();
            // A copied or pre-existing sidecar must not be accepted or overwritten.
            fs::write(&marker, &proof).unwrap();
            download::record_owner(&receipts, &out.path, &key, &sha256, fresh);
            assert_eq!(fs::read(&marker).unwrap(), proof);
            assert_eq!(root.cleanup_for(55, job()).await, Err("missing_identity"));
            fs::remove_file(&marker).unwrap();
            download::record_owner(&receipts, &out.path, &key, &sha256, fresh);
            assert_eq!(root.cleanup_for(55, job()).await, Ok(json!(true)));
            assert!(!out.path.exists());
            assert!(!marker.exists());
            assert_eq!(fs::read(&old).unwrap(), proof);
            assert_eq!(root.cleanup_for(55, job()).await, Err("missing_output"));
        }
        fs::remove_dir_all(tmp).unwrap();
    }
}
