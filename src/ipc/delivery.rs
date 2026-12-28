use super::{
    Service,
    download::{self, Item},
    paths,
};
use crate::Result;
use serde_json::{Value, json};
use std::{
    fs::File,
    time::{Duration, Instant},
};

impl paths::Root {
    fn local(&self, user_id: i64, item: &Item, sha256: &str) -> Result<File> {
        let out = self.output(&item.path, false)?;
        let key = item.key(user_id, out.stable())?;
        let Some(digest) = download::expected_digest(&self.receipts(false)?, &out.path, &key)?
        else {
            return Err("missing_receipt");
        };
        if digest != sha256 {
            return Err("sha256_mismatch");
        }
        let file = paths::regular(&out.path)?.ok_or("missing_output")?;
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
                            self.root.local(self.user.id, &item, &local.sha256)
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::fs;

    #[test]
    fn legacy_cleanup_is_rejected_even_with_valid_download_receipts() {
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
            assert!(root.local(55, &item, &sha256).is_ok());

            // Even a well-formed legacy request with a matching digest and
            // owner receipt must fail before the command can be dispatched.
            let request = json!({"op":"cleanup","args":{"item":item,"sha256":sha256}});
            assert!(serde_json::from_value::<super::super::Command>(request).is_err());
            assert_eq!(fs::read(&out.path).unwrap(), b"data");
            assert!(central_owner.exists());

            // Verification still works with either layout. A damaged
            // central digest must not be bypassed using a legacy copy.
            fs::rename(&central_hash, &legacy_hash).unwrap();
            fs::rename(&central_owner, &legacy_owner).unwrap();
            assert!(root.local(55, &item, &sha256).is_ok());
            fs::write(central_hash, "0".repeat(64)).unwrap();
            assert_eq!(
                root.local(55, &item, &sha256).unwrap_err(),
                "sha256_mismatch"
            );
            assert_eq!(fs::read(&out.path).unwrap(), b"data");
        }
        fs::remove_dir_all(tmp).unwrap();
    }

    #[test]
    fn upload_requires_the_exact_user_media_and_download_digest() {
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
            fs::write(&out.path, b"data").unwrap();
            assert_eq!(
                root.local(55, &item, &sha256).unwrap_err(),
                "missing_receipt"
            );
            fs::write(download::receipt(&out.path, &key), &sha256).unwrap();
            assert!(root.local(55, &item, &sha256).is_ok());
            assert_eq!(
                root.local(56, &item, &sha256).unwrap_err(),
                "missing_receipt"
            );
            let mut wrong = item.clone();
            wrong.media_id = "document:43".into();
            assert_eq!(
                root.local(55, &wrong, &sha256).unwrap_err(),
                "missing_receipt"
            );
            assert_eq!(
                root.local(55, &item, &"0".repeat(64)).unwrap_err(),
                "sha256_mismatch"
            );
            fs::write(&out.path, b"short").unwrap();
            assert_eq!(root.local(55, &item, &sha256).unwrap_err(), "size_mismatch");
        }
        fs::remove_dir_all(tmp).unwrap();
    }
}
