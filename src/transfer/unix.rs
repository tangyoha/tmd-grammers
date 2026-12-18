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
fn same(file: &File, dir: &File, name: &CString) -> crate::Result<()> {
    let meta = file.metadata().map_err(|_| "unsafe_file")?;
    if !meta.is_file() || meta.nlink() != 1 {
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
    if stat.st_dev as u64 != meta.dev() || stat.st_ino != meta.ino() || stat.st_nlink != 1 {
        return Err("unsafe_file");
    }
    Ok(())
}
pub(super) fn check_partial(file: &File, path: &Path) -> crate::Result<()> {
    same(file, &parent(path)?, &name(path)?).map_err(|_| "unsafe_partial")
}
pub fn publish_unix(file: &File, from: &Path, to: &Path) -> crate::Result<()> {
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
        return Err(match std::io::Error::last_os_error().kind() {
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
