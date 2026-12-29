//! Bounded uploads. Each part uses the same account cooldown as reads.
//! Hold the already verified file handle through the last part.
use super::{Account, Media, TgMedia, e, t};
use crate::Result;
use grammers_client::tl::functions::upload;
use sha2::{Digest, Sha256};
use tokio::{fs::File, io::AsyncReadExt};

const CHUNK: u64 = 512 * 1024;

// Telegram app configuration, upload_max_fileparts_default / _premium.
pub(super) fn validate_size(size: u64, premium: bool) -> Result<()> {
    let max = if premium { 8000 } else { 4000 };
    if size == 0 || size.div_ceil(CHUNK) > max {
        return Err("invalid_upload_size");
    }
    Ok(())
}

fn attributes(raw: &t::Document) -> Vec<e::DocumentAttribute> {
    raw.attributes
        .iter()
        .filter(|a| {
            matches!(
                a,
                e::DocumentAttribute::Video(_)
                    | e::DocumentAttribute::Audio(_)
                    | e::DocumentAttribute::Filename(_)
                    | e::DocumentAttribute::ImageSize(_)
            )
        })
        .cloned()
        .collect()
}

async fn upload_parts(
    input: &mut File,
    size: u64,
    receipt: &str,
    mut save: impl AsyncFnMut(i32, Vec<u8>) -> Result<bool>,
    mut progress: impl FnMut(u64),
) -> Result<()> {
    // The verified handle pins the file, not its contents. Hash the buffers
    // handed to Telegram once per part, outside any retries of that part.
    let mut hash = Sha256::new();
    let mut done = 0;
    for part in 0..size.div_ceil(CHUNK) as i32 {
        let n = (size - done).min(CHUNK);
        let mut bytes = vec![0u8; n as usize];
        input
            .read_exact(&mut bytes)
            .await
            .map_err(|_| "read_upload")?;
        hash.update(&bytes);
        done += bytes.len() as u64;
        if !save(part, bytes).await? {
            return Err("upload_rejected");
        }
        progress(done);
    }
    if done != size || input.read(&mut [0]).await.map_err(|_| "read_upload")? != 0 {
        return Err("size_mismatch");
    }
    if format!("{:x}", hash.finalize()) != receipt {
        return Err("sha256_mismatch");
    }
    Ok(())
}

impl Account<'_> {
    pub(super) async fn upload(
        &self,
        input: &mut File,
        media: &Media,
        original: TgMedia,
        receipt: &str,
        progress: impl FnMut(u64),
    ) -> Result<e::InputMedia> {
        validate_size(media.size, self.me.chat.premium)?;
        let _patience = self.pool.patience();
        let big = media.size > 10 * 1024 * 1024;
        let parts = media.size.div_ceil(CHUNK) as i32;
        let id = i64::from_le_bytes(getrandom::u64().map_err(|_| "random")?.to_le_bytes());
        let mut md5 = md5::Context::new();
        upload_parts(
            input,
            media.size,
            receipt,
            async |part, bytes| {
                if big {
                    let req = upload::SaveBigFilePart {
                        file_id: id,
                        file_part: part,
                        file_total_parts: parts,
                        bytes,
                    };
                    self.read(|| self.client.invoke(&req)).await
                } else {
                    md5.consume(&bytes);
                    let req = upload::SaveFilePart {
                        file_id: id,
                        file_part: part,
                        bytes,
                    };
                    self.read(|| self.client.invoke(&req)).await
                }
            },
            progress,
        )
        .await?;
        let name = media.name.clone().unwrap_or_else(|| {
            if media.kind == "photo" {
                "image.jpg".to_owned()
            } else {
                "file".to_owned()
            }
        });
        let file = if big {
            t::InputFileBig { id, parts, name }.into()
        } else {
            t::InputFile {
                id,
                parts,
                name,
                md5_checksum: format!("{:x}", md5.finalize()),
            }
            .into()
        };
        match original {
            TgMedia::Photo(p) => Ok(t::InputMediaUploadedPhoto {
                file,
                spoiler: p.raw.spoiler,
                stickers: None,
                ttl_seconds: None,
                live_photo: false,
                video: None,
            }
            .into()),
            TgMedia::Document(d) => {
                let Some(e::Document::Document(raw)) = d.raw.document else {
                    return Err("unsupported_media");
                };
                Ok(t::InputMediaUploadedDocument {
                    file,
                    nosound_video: false,
                    force_file: media.kind == "document",
                    spoiler: d.raw.spoiler,
                    thumb: None,
                    mime_type: media.mime.clone(),
                    attributes: attributes(&raw),
                    stickers: None,
                    video_cover: None,
                    video_timestamp: None,
                    ttl_seconds: None,
                }
                .into())
            }
            _ => Err("unsupported_media"),
        }
    }
}

#[test]
fn upload_limit_counts_partial_blocks() {
    for (premium, limit) in [(true, 8000), (false, 4000)] {
        assert!(validate_size(CHUNK * limit, premium).is_ok());
        assert!(validate_size(CHUNK * limit + 1, premium).is_err());
    }
}

#[tokio::test]
async fn only_the_verified_bytes_can_finish_an_upload() {
    use std::io::{Seek, SeekFrom, Write};

    for parts in [2, 21] {
        let size = parts * CHUNK - 9;
        let bytes = vec![0x41; size as usize];
        let digest = format!("{:x}", Sha256::digest(&bytes));
        for (change, expected) in [
            ("none", Ok(())),
            ("overwrite", Err("sha256_mismatch")),
            ("grow", Err("size_mismatch")),
            ("truncate", Err("read_upload")),
        ] {
            let path = std::env::temp_dir().join(format!("upload-{}", getrandom::u64().unwrap()));
            let mut writer = std::fs::File::create_new(&path).unwrap();
            writer.write_all(&bytes).unwrap();
            let file = std::fs::File::open(&path).unwrap();
            let mut input = super::verify_file(file, size, &digest).await.unwrap();
            let mut sent = 0;
            let result = upload_parts(
                &mut input,
                size,
                &digest,
                async |part, data| {
                    sent += data.len();
                    if part == 0 {
                        match change {
                            "overwrite" => {
                                writer.seek(SeekFrom::End(-1)).unwrap();
                                writer.write_all(b"B").unwrap();
                            }
                            "grow" => writer.write_all(b"B").unwrap(),
                            "truncate" => writer.set_len(CHUNK).unwrap(),
                            _ => (),
                        }
                    } else if change == "overwrite" && sent as u64 == size {
                        // Restore the file before the last RPC returns. Merely
                        // re-hashing the file after upload would miss this.
                        assert_eq!(data.last(), Some(&b'B'));
                        writer.seek(SeekFrom::End(-1)).unwrap();
                        writer.write_all(b"A").unwrap();
                    }
                    Ok(true)
                },
                |_| {},
            )
            .await;
            drop((writer, input));
            std::fs::remove_file(path).unwrap();
            assert_eq!(result, expected, "{change} during {parts}-part upload");
            if result.is_ok() {
                assert_eq!(sent as u64, size);
            }
        }
    }
}
