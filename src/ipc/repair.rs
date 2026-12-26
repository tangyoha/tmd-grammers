//! Explicit local repair for a pre-0.3 publication that left two NTFS names.
//! Not available over IPC. Neither the profile nor the user session is read.
use super::{download::receipt, paths};
use crate::{Result, queue};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::Read,
    os::windows::{fs::OpenOptionsExt, io::AsRawHandle},
    path::Path,
    ptr::null_mut,
};
use tdl_rust::transfer;
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, DELETE, FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_OPEN_REPARSE_POINT,
    FILE_GENERIC_READ, FILE_SHARE_DELETE, FILE_SHARE_READ, GetFileInformationByHandle,
    GetVolumeInformationByHandleW,
};

fn checked_id(file: &File, path: &Path) -> Result<(u32, u32, u32)> {
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: file is open, info is fully allocated for the duration.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0
        || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
        || info.nNumberOfLinks != 2
        || !file.metadata().is_ok_and(|m| m.is_file())
        || transfer::final_path(file)? != path
    {
        return Err("unsafe_alias");
    }
    Ok((
        info.dwVolumeSerialNumber,
        info.nFileIndexHigh,
        info.nFileIndexLow,
    ))
}

fn ntfs(file: &File) -> bool {
    let mut name = [0u16; 32];
    // SAFETY: no optional output besides name is requested.
    let ok = unsafe {
        GetVolumeInformationByHandleW(
            file.as_raw_handle(),
            null_mut(),
            0,
            null_mut(),
            null_mut(),
            null_mut(),
            name.as_mut_ptr(),
            name.len() as u32,
        )
    };
    ok != 0 && name[..5] == [78, 84, 70, 83, 0]
}

pub(crate) fn repair(
    root: &Path,
    profile: &Path,
    relative: &str,
    key: &str,
    apply: bool,
) -> Result<()> {
    if !root.is_dir()
        || key.len() != 64
        || !key
            .bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    {
        return Err("invalid_repair");
    }
    let locked = paths::Root::open_scoped(root, profile, false)?;
    let output = locked.output(relative, false)?;
    let name = &output.path;
    let (mut digest_file, _) = locked
        .receipts(false)?
        .open(receipt(name, key), false)?
        .ok_or("missing_receipt")?;
    let mut expected = String::new();
    (&mut digest_file)
        .take(65)
        .read_to_string(&mut expected)
        .map_err(|_| "invalid_receipt")?;
    if expected.len() != 64 || !expected.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err("invalid_receipt");
    }
    expected.make_ascii_lowercase();
    let size = fs::symlink_metadata(name)
        .map_err(|_| "missing_output")?
        .len();
    if size == 0 || size > (8u64 << 30) {
        return Err("size_mismatch");
    }
    let identity = format!("tmd-v2:{key}");
    let block = transfer::checkpoint_block(name, &identity, size, 256 << 10)?;
    let alias = transfer::checkpoint_data(name, &identity, size, block);
    // Take exclusive delete access through the *temporary* name first.
    // No other open may write, rename or delete while either name is verified.
    let partial = OpenOptions::new()
        .access_mode(FILE_GENERIC_READ | DELETE)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(&alias)
        .map_err(|_| "missing_alias")?;
    let mut complete = OpenOptions::new()
        .access_mode(FILE_GENERIC_READ)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_DELETE)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(name)
        .map_err(|_| "unsafe_alias")?;
    let id = checked_id(&partial, &alias)?;
    if !ntfs(&partial) || checked_id(&complete, name)? != id {
        return Err("unsafe_alias");
    }
    let mut sha = Sha256::new();
    let count = std::io::copy(&mut complete, &mut sha).map_err(|_| "read_result")?;
    if count != size || queue::hex_digest(sha.finalize().into()) != expected {
        return Err("sha256_mismatch");
    }
    if apply {
        if checked_id(&partial, &alias)? != id || checked_id(&complete, name)? != id {
            return Err("unsafe_alias");
        }
        drop(complete);
        transfer::unlink_open(&partial)?;
        drop(partial);
        if alias.try_exists().map_err(|_| "cleanup_failed")? || paths::regular(name)?.is_none() {
            return Err("cleanup_failed");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn offline_repair_requires_two_precise_names_and_a_verified_receipt() {
        let root = std::env::temp_dir().join(format!("tmd-alias-{}", std::process::id()));
        let dir = root.join("media");
        let profile = root.join("profile");
        fs::create_dir_all(&dir).unwrap();
        fs::create_dir_all(&profile).unwrap();
        let dest = dir.join("example.iso");
        let key = "b".repeat(64);
        let data = b"verified";
        let alias = transfer::checkpoint_data(
            &dest,
            &format!("tmd-v2:{key}"),
            data.len() as u64,
            256 << 10,
        );
        let receipt = receipt(&dest, &key);
        fs::write(&dest, data).unwrap();
        fs::hard_link(&dest, &alias).unwrap();
        let run = |apply| repair(&dir, &profile, "example.iso", &key, apply);
        assert_eq!(run(true), Err("missing_receipt"));
        fs::write(&receipt, "0".repeat(64)).unwrap();
        assert_eq!(run(true), Err("sha256_mismatch"));
        fs::write(&receipt, format!("{:x}", Sha256::digest(data))).unwrap();
        let extra = dir.join("extra");
        fs::hard_link(&dest, &extra).unwrap();
        assert_eq!(run(true), Err("unsafe_alias"));
        fs::remove_file(&extra).unwrap();
        let other = transfer::checkpoint_data(
            &dest,
            &format!("tmd-v2:{key}"),
            data.len() as u64,
            512 << 10,
        );
        fs::write(&other, b"other").unwrap();
        assert_eq!(run(true), Err("checkpoint_conflict"));
        fs::remove_file(&other).unwrap();
        assert!(alias.exists());
        run(false).unwrap();
        assert!(dest.exists() && alias.exists());
        let meta = dir.join(".tdl-meta");
        fs::create_dir(&meta).unwrap();
        let central = meta.join(receipt.file_name().unwrap());
        fs::rename(&receipt, &central).unwrap();
        run(true).unwrap();
        assert_eq!(fs::read(&dest).unwrap(), data);
        assert!(!alias.exists() && central.exists());
        assert_eq!(run(true), Err("missing_alias"));
        fs::write(&alias, data).unwrap();
        fs::hard_link(&alias, &extra).unwrap();
        fs::hard_link(&dest, dir.join("third")).unwrap();
        assert_eq!(run(true), Err("unsafe_alias"));
        assert!(dest.exists() && alias.exists());
        fs::remove_dir_all(root).unwrap();
    }
}
