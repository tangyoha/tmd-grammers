//! Unix file publication and removal, relative to one held directory.
//! The containing tree must be under the operator's sole control.
use super::*;
use std::{
    ffi::CString,
    os::{
        fd::AsRawFd,
        unix::{ffi::OsStrExt, fs::MetadataExt},
    },
};

fn name(path: &Path) -> crate::Result<CString> {
    CString::new(path.file_name().ok_or("unsafe_path")?.as_bytes()).map_err(|_| "unsafe_path")
}
fn parent(path: &Path) -> crate::Result<File> {
    File::open(path.parent().ok_or("unsafe_path")?).map_err(|_| "unsafe_path")
}
#[allow(clippy::unnecessary_cast)]
fn same_with_links(file: &File, dir: &File, name: &CString, links: u64) -> crate::Result<()> {
    let meta = file.metadata().map_err(|_| "unsafe_file")?;
    if !meta.is_file() || meta.nlink() != links {
        return Err("unsafe_file");
    }
    let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: dir and name are live throughout fstatat, which initializes stat on success.
    if unsafe {
        libc::fstatat(
            dir.as_raw_fd(),
            name.as_ptr(),
            stat.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        return Err("unsafe_file");
    }
    // SAFETY: successful fstatat above.
    let stat = unsafe { stat.assume_init() };
    if stat.st_dev as u64 != meta.dev()
        || stat.st_ino != meta.ino()
        || stat.st_nlink as u64 != links
    {
        return Err("unsafe_file");
    }
    Ok(())
}
fn same(file: &File, dir: &File, name: &CString) -> crate::Result<()> {
    same_with_links(file, dir, name, 1)
}

pub(super) fn check_partial(file: &File, path: &Path) -> crate::Result<()> {
    same(file, &parent(path)?, &name(path)?).map_err(|_| "unsafe_partial")
}
pub fn publish_unix(file: &File, from: &Path, to: &Path) -> crate::Result<()> {
    publish(file, from, to, false)
}

/// Replace only the verified existing entry under the profile's writer lock.
pub fn replace_unix(file: &File, from: &Path, previous: &File, to: &Path) -> crate::Result<()> {
    if from.parent() != to.parent() {
        return Err("unsafe_path");
    }
    let dir = parent(from)?;
    let a = name(from)?;
    let b = name(to)?;
    same(file, &dir, &a)?;
    same(previous, &dir, &b)?;
    let fd = dir.as_raw_fd();
    // SAFETY: both names are single components relative to the held directory.
    if unsafe { libc::renameat(fd, a.as_ptr(), fd, b.as_ptr()) } != 0 {
        return Err("publish");
    }
    same(file, &dir, &b)?;
    dir.sync_all().map_err(|_| "publish")
}

/// Allow the Linux hard-link fallback only for complete downloads and
/// their checksums. Credential files retain the stricter rename contract.
pub fn publish_download(file: &File, from: &Path, to: &Path) -> crate::Result<()> {
    publish(file, from, to, true)
}

#[cfg(any(target_os = "linux", test))]
fn link_exclusive(file: &File, dir: &File, a: &CString, b: &CString) -> crate::Result<()> {
    same(file, dir, a)?;
    let fd = dir.as_raw_fd();
    // SAFETY: both single-component names are relative to the held parent.
    // linkat never replaces an existing target, including a dangling symlink.
    if unsafe { libc::linkat(fd, a.as_ptr(), fd, b.as_ptr(), 0) } != 0 {
        return Err(match std::io::Error::last_os_error().kind() {
            ErrorKind::AlreadyExists => "output_exists",
            _ => "publish",
        });
    }
    // A crash here leaves two immutable names. The normal open and cleanup
    // guards reject multi-link files instead of resuming writes through them.
    same_with_links(file, dir, a, 2)?;
    same_with_links(file, dir, b, 2)?;
    // SAFETY: a is the just-verified original entry in this directory.
    if unsafe { libc::unlinkat(fd, a.as_ptr(), 0) } != 0 {
        return Err("publish");
    }
    same(file, dir, b)?;
    dir.sync_all().map_err(|_| "publish")
}

fn publish(file: &File, from: &Path, to: &Path, allow_link: bool) -> crate::Result<()> {
    #[cfg(not(target_os = "linux"))]
    let _ = allow_link;
    if from.parent() != to.parent() {
        return Err("unsafe_path");
    }
    let dir = parent(from)?;
    let a = name(from)?;
    let b = name(to)?;
    same(file, &dir, &a)?;
    let fd = dir.as_raw_fd();
    // SAFETY: both names are NUL-terminated and relative to the same held directory.
    #[cfg(target_os = "linux")]
    let rc = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            fd,
            a.as_ptr(),
            fd,
            b.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    #[cfg(target_os = "macos")]
    let rc = unsafe { libc::renameatx_np(fd, a.as_ptr(), fd, b.as_ptr(), libc::RENAME_EXCL) };
    if rc != 0 {
        let error = std::io::Error::last_os_error();
        #[cfg(target_os = "linux")]
        if allow_link
            && matches!(
                error.raw_os_error(),
                Some(libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP)
            )
        {
            return link_exclusive(file, &dir, &a, &b);
        }
        return Err(match error.kind() {
            ErrorKind::AlreadyExists => "output_exists",
            _ => "publish",
        });
    }
    same(file, &dir, &b)?;
    dir.sync_all().map_err(|_| "publish")
}
pub fn unlink_unix(file: &File, path: &Path) -> crate::Result<()> {
    let dir = parent(path)?;
    let n = name(path)?;
    same(file, &dir, &n)?;
    // SAFETY: n is one component relative to the held directory.
    if unsafe { libc::unlinkat(dir.as_raw_fd(), n.as_ptr(), 0) } != 0 {
        return Err("cleanup");
    }
    dir.sync_all().map_err(|_| "cleanup")
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn link_publication_is_exclusive_and_never_reuses_linked_partials() {
        let dir = std::env::temp_dir().join(format!("link-{}", getrandom::u64().unwrap()));
        fs::create_dir(&dir).unwrap();
        let (from, to) = (dir.join("a"), dir.join("b"));
        fs::write(&from, b"new").unwrap();
        fs::write(&to, b"old").unwrap();
        let f = File::open(&from).unwrap();
        let parent = parent(&from).unwrap();
        let publish = || link_exclusive(&f, &parent, &name(&from).unwrap(), &name(&to).unwrap());
        assert_eq!(publish(), Err("output_exists"));
        assert_eq!(fs::read(&to).unwrap(), b"old");
        fs::remove_file(&to).unwrap();
        // Simulate a killed worker between link and unlink. Never open
        // that linked partial for another write or treat it as disposable.
        fs::hard_link(&from, &to).unwrap();
        assert!(check_partial(&f, &from).is_err());
        assert!(unlink_unix(&f, &from).is_err());
        fs::remove_file(&to).unwrap();
        publish().unwrap();
        assert!(!from.exists());
        assert_eq!(fs::read(&to).unwrap(), b"new");
        unlink_unix(&f, &to).unwrap();
        fs::remove_dir(&dir).unwrap();
    }

    #[test]
    fn cannot_replace_or_unlink_another_file() {
        let dir = std::env::temp_dir().join(format!("publish-{}", getrandom::u64().unwrap()));
        fs::create_dir(&dir).unwrap();
        let from = dir.join("a");
        let to = dir.join("b");
        fs::write(&from, b"a").unwrap();
        fs::write(&to, b"b").unwrap();
        let f = File::open(&from).unwrap();
        assert_eq!(publish_unix(&f, &from, &to), Err("output_exists"));
        assert!(unlink_unix(&f, &to).is_err());
        assert_eq!(fs::read(&to).unwrap(), b"b");
        fs::remove_file(&to).unwrap();
        publish_unix(&f, &from, &to).unwrap();
        assert_eq!(fs::read(&to).unwrap(), b"a");
        unlink_unix(&f, &to).unwrap();
        fs::remove_dir(&dir).unwrap();
    }
}
