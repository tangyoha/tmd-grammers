//! Unix account protection. A separately mounted key protects profile backups.
//! With a local key, access to the entire Unix account still grants access.
use crate::Result;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use std::{
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::OnceLock,
};
const MAGIC: &[u8] = b"TMD-V1\0";
static KEY: OnceLock<LessSafeKey> = OnceLock::new();

fn owned(m: &fs::Metadata) -> bool {
    // SAFETY: geteuid takes no arguments.
    m.uid() == unsafe { libc::geteuid() } && m.mode() & 0o077 == 0
}
pub fn private_dir(path: &Path, create: bool) -> Result<()> {
    if !path.is_absolute()
        || path.parent().is_none()
        || path
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err("unsafe_profile");
    }
    // A trailing slash or "/." makes lstat follow a directory symlink.
    // Strip these lexically on every component before any I/O. Never
    // canonicalize an untrusted path or fold a parent component here.
    let normalized: PathBuf = path.components().collect();
    let path = normalized.as_path();
    // Refuse intermediary symlinks as well as a symlink in the last component.
    // The two system aliases below are part of the macOS filesystem layout.
    for part in path.ancestors() {
        #[cfg(target_os = "macos")]
        if part == Path::new("/tmp") || part == Path::new("/var") {
            continue;
        }
        match part.symlink_metadata() {
            Ok(meta) if !meta.is_dir() => return Err("unsafe_profile"),
            Ok(_) => (),
            Err(e) if create && e.kind() == ErrorKind::NotFound => (),
            Err(_) => return Err("unsafe_profile"),
        }
    }
    if create {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)
            .map_err(|_| "create_profile")?;
    }
    let m = path.symlink_metadata().map_err(|_| "unsafe_profile")?;
    if !m.is_dir() || !owned(&m) {
        return Err("unsafe_profile");
    }
    Ok(())
}

pub(crate) fn check_private(file: &File) -> Result<()> {
    let m = file.metadata().map_err(|_| "unsafe_profile")?;
    if !m.is_file() || !owned(&m) || m.nlink() != 1 {
        return Err("unsafe_profile");
    }
    Ok(())
}
pub fn read_private(path: &Path) -> Result<Vec<u8>> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| "read_session")?;
    check_private(&file)?;
    let mut data = Vec::new();
    file.take(1048577)
        .read_to_end(&mut data)
        .map_err(|_| "read_session")?;
    if data.len() > 1048576 {
        return Err("invalid_session");
    }
    Ok(data)
}
fn load_key(path: &Path, create: bool) -> Result<LessSafeKey> {
    if !path.is_absolute() {
        return Err("unsafe_profile");
    }
    let parent = path.parent().ok_or("unsafe_profile")?;
    if !create
        && parent
            .symlink_metadata()
            .is_err_and(|e| e.kind() == ErrorKind::NotFound)
    {
        return Err("invalid_key_file");
    }
    private_dir(parent, create)?;
    if create
        && path
            .symlink_metadata()
            .is_err_and(|e| e.kind() == ErrorKind::NotFound)
    {
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes).map_err(|_| "random")?;
        let tmp = parent.join(format!(
            ".key-{:016x}.tmp",
            getrandom::u64().map_err(|_| "random")?
        ));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)
            .map_err(|_| "write_key")?;
        let write = file.write_all(&bytes).and_then(|_| file.sync_all());
        let publish = write
            .map_err(|_| "write_key")
            .and_then(|_| tdl_rust::transfer::publish_unix(&file, &tmp, path));
        if publish.is_err() {
            let _ = fs::remove_file(tmp);
        }
        publish?;
    }
    let key = read_private(path).map_err(|_| "invalid_key_file")?;
    UnboundKey::new(&AES_256_GCM, &key)
        .map(LessSafeKey::new)
        .map_err(|_| "invalid_key_file")
}

pub fn key_path(dir: &Path) -> PathBuf {
    std::env::var_os("TMD_KEY_FILE")
        .map(PathBuf::from)
        .unwrap_or_else(|| dir.join("profile.key"))
}

fn check_key_name(dir: &Path, path: &Path) -> Result<()> {
    let name = path.file_name().ok_or("invalid_key_file")?;
    // file_name strips trailing separators and ".". Publication uses the
    // basename, so reject these aliases before creating any key material.
    if path
        .as_os_str()
        .as_encoded_bytes()
        .rsplit(|b| *b == b'/')
        .next()
        != Some(name.as_encoded_bytes())
    {
        return Err("invalid_key_file");
    }
    let reserved = [
        crate::cli::SESSION,
        "client.lock",
        "grammers-peers.dpapi",
        "grammers-media.dpapi",
        "grammers-salts.dpapi",
        "grammers-cooldown-ms",
        "grammers-cooldown-ms.pending",
        "pyrogram.dpapi",
        "receipts.db",
    ];
    // Compare directory identity, including macOS /var and /private/var aliases.
    // This check can only reject a key; load_key still checks every component.
    if name
        .to_string_lossy()
        .to_ascii_lowercase()
        .starts_with("grammers-publish-")
        || reserved
            .iter()
            .any(|n| name.eq_ignore_ascii_case(std::ffi::OsStr::new(n)))
    {
        let profile = dir.metadata().map_err(|_| "unsafe_profile")?;
        if let Ok(parent) = path.parent().ok_or("invalid_key_file")?.metadata()
            && (profile.dev(), profile.ino()) == (parent.dev(), parent.ino())
        {
            return Err("invalid_key_file");
        }
    }
    Ok(())
}
pub fn initialize(dir: &Path, new: bool) -> Result<()> {
    private_dir(dir, false)?;
    let path = key_path(dir);
    check_key_name(dir, &path)?;
    let key = load_key(&path, new)?;
    KEY.set(key).map_err(|_| "profile_in_use")
}
fn key() -> Result<&'static LessSafeKey> {
    #[cfg(test)]
    KEY.get_or_init(|| LessSafeKey::new(UnboundKey::new(&AES_256_GCM, &[41; 32]).unwrap()));
    KEY.get().ok_or("invalid_key_file")
}
fn seal(key: &LessSafeKey, data: &[u8]) -> Result<Vec<u8>> {
    let mut nonce = [0; 12];
    getrandom::fill(&mut nonce).map_err(|_| "random")?;
    let mut blob = [MAGIC, &nonce, data].concat();
    let tag = key
        .seal_in_place_separate_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(MAGIC),
            &mut blob[MAGIC.len() + 12..],
        )
        .map_err(|_| "seal_failed")?;
    blob.extend_from_slice(tag.as_ref());
    Ok(blob)
}
fn open(key: &LessSafeKey, data: &[u8]) -> Result<Vec<u8>> {
    let (nonce, encrypted) = data
        .strip_prefix(MAGIC)
        .and_then(|b| b.split_at_checked(12))
        .ok_or("invalid_vault")?;
    let nonce = Nonce::try_assume_unique_for_key(nonce).map_err(|_| "invalid_vault")?;
    let mut body = encrypted.to_vec();
    let n = key
        .open_in_place(nonce, Aad::from(MAGIC), &mut body)
        .map_err(|_| "invalid_vault")?
        .len();
    body.truncate(n);
    Ok(body)
}
pub fn protect(data: &[u8]) -> Result<Vec<u8>> {
    seal(key()?, data)
}
pub fn unprotect(data: &[u8]) -> Result<Vec<u8>> {
    open(key()?, data)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn private_directory_checks_the_link_itself_even_with_trailing_dots() {
        use std::os::unix::fs::symlink;
        let dir = std::env::temp_dir().join(format!("tmd-links-{}", getrandom::u64().unwrap()));
        let real = dir.join("real");
        private_dir(&real, true).unwrap();
        symlink(&real, dir.join("link")).unwrap();
        for reserved in [
            crate::cli::SESSION,
            "CLIENT.LOCK",
            "grammers-media.dpapi",
            "grammers-cooldown-ms.pending",
            "grammers-peers.dpapi",
            "Grammers-Publish-123.dpapi",
            "grammers-salts.dpapi",
        ] {
            assert_eq!(
                check_key_name(&real, &dir.join("link/.").join(reserved)),
                Err("invalid_key_file")
            );
        }
        check_key_name(&real, &real.join("profile.key")).unwrap();
        for name in ["profile.key/", "profile.key/.", "profile.key//./"] {
            assert_eq!(
                check_key_name(&real, &real.join(name)),
                Err("invalid_key_file")
            );
        }
        for create in [false, true] {
            for suffix in ["", "/", "/.", "//./", "/././/"] {
                let path = dir.join(format!("link{suffix}"));
                assert_eq!(
                    private_dir(&path, create),
                    Err("unsafe_profile"),
                    "{path:?}"
                );
                private_dir(&dir.join(format!("real{suffix}")), create).unwrap();
            }
        }
        assert_eq!(
            private_dir(&dir.join("link/./new"), true),
            Err("unsafe_profile")
        );
        assert!(!real.join("new").exists());
        assert_eq!(
            private_dir(&dir.join("real/.."), false),
            Err("unsafe_profile")
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn restart_and_tamper() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = std::env::temp_dir().join(format!("tmd-vault-{}", getrandom::u64().unwrap()));
        let file = dir.join("secret");
        assert!(load_key(&file, false).is_err());
        let k = load_key(&file, true).unwrap();
        let mut blob = seal(&k, b"test-account").unwrap();
        assert_ne!(blob, seal(&k, b"test-account").unwrap());
        let saved = load_key(&file, false).unwrap();
        assert_eq!(open(&saved, &blob).unwrap(), b"test-account");
        assert!(open(&load_key(&dir.join("other"), true).unwrap(), &blob).is_err());
        blob[8] ^= 1;
        assert!(open(&k, &blob).is_err());
        assert!(open(&k, &blob[..9]).is_err());
        fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(load_key(&file, true).is_err());
        fs::remove_file(&file).unwrap();
        symlink(dir.join("other"), &file).unwrap();
        assert!(load_key(&file, true).is_err());
        fs::remove_dir_all(dir).unwrap();
    }
}
