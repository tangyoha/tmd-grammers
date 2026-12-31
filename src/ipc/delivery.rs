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
    fn local(
        &self,
        db: &paths::ReceiptDb,
        user_id: i64,
        item: &Item,
        sha256: &str,
    ) -> Result<File> {
        let out = self.output(&item.path, false)?;
        let key = item.key(user_id, out.stable())?;
        let Some(digest) = download::expected_digest(db, &self.receipts()?, &out.path, &key)?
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
                            self.root
                                .local(&self.receipts, self.user.id, &item, &local.sha256)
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
    fn upload_requires_the_exact_user_media_and_download_digest() {
        let tmp = std::env::temp_dir().join(format!("tmd-upload-{}", getrandom::u64().unwrap()));
        let profile = tmp.join("profile");
        fs::create_dir_all(&profile).unwrap();
        {
            let root = paths::Root::open(&tmp.join("media"), &profile).unwrap();
            let db = paths::ReceiptDb::open(&profile).unwrap();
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
            fs::write(&out.path, b"data").unwrap();
            assert_eq!(
                root.local(&db, 55, &item, &sha256).unwrap_err(),
                "missing_receipt"
            );
            let legacy = download::receipt(&out.path, &key);
            fs::write(&legacy, &sha256).unwrap();
            assert!(root.local(&db, 55, &item, &sha256).is_ok());
            assert_eq!(
                root.local(&db, 56, &item, &sha256).unwrap_err(),
                "missing_receipt"
            );
            let mut wrong = item.clone();
            wrong.media_id = "document:43".into();
            assert_eq!(
                root.local(&db, 55, &wrong, &sha256).unwrap_err(),
                "missing_receipt"
            );
            assert_eq!(
                root.local(&db, 55, &item, &"0".repeat(64)).unwrap_err(),
                "sha256_mismatch"
            );

            let meta = tmp.join("media/.tdl-meta");
            fs::create_dir(&meta).unwrap();
            let central = meta.join(legacy.file_name().unwrap());
            // A conflicting central digest always takes priority over the legacy copy.
            fs::write(&central, "0".repeat(64)).unwrap();
            assert_eq!(
                root.local(&db, 55, &item, &sha256).unwrap_err(),
                "sha256_mismatch"
            );
            fs::write(&central, &sha256).unwrap();
            let marker = central.with_extension("owner");
            fs::write(&marker, b"legacy").unwrap();
            assert!(root.local(&db, 55, &item, &sha256).is_ok());
            let request = json!({"op":"cleanup","args":{"item":item,"sha256":sha256}});
            assert!(serde_json::from_value::<super::super::Command>(request).is_err());
            assert_eq!(fs::read(&out.path).unwrap(), b"data");
            assert_eq!(fs::read(marker).unwrap(), b"legacy");

            fs::write(&out.path, b"short").unwrap();
            assert_eq!(
                root.local(&db, 55, &item, &sha256).unwrap_err(),
                "size_mismatch"
            );
        }
        fs::remove_dir_all(tmp).unwrap();
    }
}
