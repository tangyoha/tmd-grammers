//! Sealed metadata under the profile lock. A random temporary name is never
//! authoritative. Publication and replacement synchronize both file and name.
use super::{INVALID, Record, Run, STORAGE, State, Ticket};
use crate::{Result, dpapi, ipc::paths};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};
use tdl_rust::transfer;

const MAX_RECORD: usize = 4096;

pub(super) struct Files {
    profile: PathBuf,
    directory: File,
}

impl Files {
    pub fn new(profile: &Path) -> Result<Self> {
        #[cfg(unix)]
        {
            dpapi::private_dir(profile, false).map_err(|_| STORAGE)?;
            let directory = File::open(profile).map_err(|_| STORAGE)?;
            Ok(Self {
                profile: profile.to_owned(),
                directory,
            })
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
            for ancestor in profile.ancestors() {
                let info = ancestor.symlink_metadata().map_err(|_| STORAGE)?;
                if !info.is_dir() || info.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                    return Err(STORAGE);
                }
            }
            let directory = paths::dir(profile, false).map_err(|_| STORAGE)?;
            let profile = transfer::final_path(&directory).map_err(|_| STORAGE)?;
            Ok(Self { profile, directory })
        }
    }

    pub(super) fn path(&self, key: &Ticket) -> Result<PathBuf> {
        #[cfg(unix)]
        paths::verify_dir(&self.directory, &self.profile).map_err(|_| STORAGE)?;
        #[cfg(windows)]
        if transfer::final_path(&self.directory).map_err(|_| STORAGE)? != self.profile {
            return Err(STORAGE);
        }
        let hash = Sha256::digest(key.ticket.as_bytes());
        Ok(self
            .profile
            .join(format!("grammers-publish-{hash:x}.dpapi")))
    }

    pub fn read(&self, key: &Ticket, delete: bool) -> Result<Option<(Record, File)>> {
        let Some(file) = paths::open_file(&self.path(key)?, delete).map_err(|_| STORAGE)? else {
            return Ok(None);
        };
        #[cfg(unix)]
        dpapi::check_private(&file).map_err(|_| STORAGE)?;
        let mut blob = Vec::new();
        (&file)
            .take(MAX_RECORD as u64 + 1)
            .read_to_end(&mut blob)
            .map_err(|_| STORAGE)?;
        if blob.len() > MAX_RECORD {
            return Err(STORAGE);
        }
        let raw = dpapi::unprotect(&blob).map_err(|_| STORAGE)?;
        let record: Record = serde_json::from_slice(&raw).map_err(|_| STORAGE)?;
        record.check()?;
        if record.run.key != *key {
            return Err(INVALID);
        }
        Ok(Some((record, file)))
    }

    pub fn expect(&self, run: &Run, state: State) -> Result<File> {
        let (record, file) = self
            .read(&run.key, false)
            .map_err(|_| STORAGE)?
            .ok_or(STORAGE)?;
        if record.run != *run || record.outcome != state {
            return Err(STORAGE);
        }
        Ok(file)
    }

    pub fn remove(&self, key: &Ticket, file: File) -> Result<()> {
        #[cfg(unix)]
        transfer::unlink_unix(&file, &self.path(key)?).map_err(|_| STORAGE)?;
        #[cfg(windows)]
        {
            if transfer::final_path(&file).map_err(|_| STORAGE)? != self.path(key)? {
                return Err(STORAGE);
            }
            transfer::unlink_open(&file).map_err(|_| STORAGE)?;
        }
        Ok(())
    }

    pub fn write(&self, record: &Record, previous: Option<File>) -> Result<()> {
        record.check()?;
        let path = self.path(&record.run.key)?;
        let bytes = serde_json::to_vec(record).map_err(|_| STORAGE)?;
        let sealed = dpapi::protect(&bytes).map_err(|_| STORAGE)?;
        if sealed.len() > MAX_RECORD {
            return Err(STORAGE);
        }
        let nonce = getrandom::u64().map_err(|_| STORAGE)?;
        let tmp = path.with_extension(format!("{nonce:016x}.tmp"));
        let mut options = OpenOptions::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options
            .create_new(true)
            .write(true)
            .open(&tmp)
            .map_err(|_| STORAGE)?;
        let published = (|| {
            file.write_all(&sealed)
                .and_then(|_| file.sync_all())
                .map_err(|_| STORAGE)?;
            #[cfg(unix)]
            match previous {
                None => transfer::publish_unix(&file, &tmp, &path),
                Some(old) => transfer::replace_unix(&file, &tmp, &old, &path),
            }
            .map_err(|_| STORAGE)?;
            #[cfg(windows)]
            {
                drop(file);
                let replace = previous.is_some();
                drop(previous);
                publish(&tmp, &path, replace)?;
            }
            Ok(())
        })();
        if published.is_err() {
            let _ = fs::remove_file(tmp);
        }
        published
    }
}

#[cfg(windows)]
fn publish(from: &Path, to: &Path, replace: bool) -> Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
    };
    let wide = |path: &Path| {
        path.as_os_str()
            .encode_wide()
            .chain([0])
            .collect::<Vec<_>>()
    };
    let flags = MOVEFILE_WRITE_THROUGH
        | if replace {
            MOVEFILE_REPLACE_EXISTING
        } else {
            0
        };
    // SAFETY: both absolute paths are NUL-terminated and live for the call.
    if unsafe { MoveFileExW(wide(from).as_ptr(), wide(to).as_ptr(), flags) } == 0 {
        return Err(STORAGE);
    }
    Ok(())
}
