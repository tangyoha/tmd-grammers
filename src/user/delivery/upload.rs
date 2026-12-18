//! Bounded uploads. Each part uses the same account cooldown as reads.
//! Hold the already verified file handle through the last part.
use super::{Account, Media, TgMedia, e, t};
use crate::Result;
use grammers_client::tl::functions::upload;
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

impl Account<'_> {
    pub(super) async fn upload(
        &self,
        input: &mut File,
        media: &Media,
        original: TgMedia,
        mut progress: impl FnMut(u64),
    ) -> Result<e::InputMedia> {
        validate_size(media.size, self.me.chat.premium)?;
        let big = media.size > 10 * 1024 * 1024;
        let parts = media.size.div_ceil(CHUNK) as i32;
        let id = i64::from_le_bytes(getrandom::u64().map_err(|_| "random")?.to_le_bytes());
        let mut md5 = md5::Context::new();
        let mut done = 0;
        for part in 0..parts {
            let n = (media.size - done).min(CHUNK);
            let mut bytes = vec![0u8; n as usize];
            input
                .read_exact(&mut bytes)
                .await
                .map_err(|_| "read_upload")?;
            let accepted = if big {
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
            }?;
            if !accepted {
                return Err("upload_rejected");
            }
            done += n;
            progress(done);
        }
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
