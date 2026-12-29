use super::*;
use std::{
    ffi::CString,
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::{
            ffi::OsStrExt,
            fs::{MetadataExt, OpenOptionsExt},
        },
    },
};

fn descend(parent: &File, component: &std::ffi::OsStr, create: bool) -> Result<File> {
    let name = CString::new(component.as_bytes()).map_err(|_| "unsafe_path")?;
    let open = || {
        // SAFETY: valid single-component name and a live parent directory.
        let fd = unsafe {
            libc::openat(
                parent.as_raw_fd(),
                name.as_ptr(),
                libc::O_NOFOLLOW | libc::O_DIRECTORY | libc::O_RDONLY | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: openat returned a new owned descriptor.
        Ok(unsafe { File::from_raw_fd(fd) })
    };
    match open() {
        Ok(dir) => Ok(dir),
        Err(e) if create && e.kind() == ErrorKind::NotFound => {
            // SAFETY: same parent as openat, no recursive paths.
            if unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), 0o700) } != 0
                && std::io::Error::last_os_error().kind() != ErrorKind::AlreadyExists
            {
                return Err("create_directory");
            }
            open().map_err(|_| "unsafe_path")
        }
        Err(_) => Err("unsafe_path"),
    }
}
pub(in crate::ipc) fn verify_dir(dir: &File, path: &Path) -> Result<()> {
    let m = dir.metadata().map_err(|_| "unsafe_path")?;
    let target = path.symlink_metadata().map_err(|_| "unsafe_path")?;
    if !target.is_dir() || target.dev() != m.dev() || target.ino() != m.ino() {
        return Err("unsafe_path");
    }
    Ok(())
}
impl Root {
    pub fn open(path: &Path, profile: &Path) -> Result<Self> {
        let key = std::env::var_os("TMD_KEY_FILE").map(PathBuf::from);
        Self::open_with_key(path, profile, key.as_deref())
    }
    fn open_with_key(path: &Path, profile: &Path, key: Option<&Path>) -> Result<Self> {
        if !path.is_absolute()
            || path.parent().is_none()
            || path.components().any(|part| part == Component::ParentDir)
        {
            return Err("unsafe_root");
        }
        // macOS exposes /var and /tmp as system aliases of /private/{var,tmp}.
        #[cfg(target_os = "macos")]
        let path_buf = if path.starts_with("/var") || path.starts_with("/tmp") {
            Path::new("/private").join(path.strip_prefix("/").map_err(|_| "unsafe_root")?)
        } else {
            path.to_owned()
        };
        #[cfg(target_os = "macos")]
        let path = path_buf.as_path();
        let profile = profile.canonicalize().map_err(|_| "invalid_workdir")?;
        // The vault is initialized before the IPC handshake. Do not create
        // output directories within the key mount, even if the file is absent.
        let keys = key
            .map(|p| {
                p.parent()
                    .ok_or("unsafe_root")?
                    .canonicalize()
                    .map_err(|_| "unsafe_root")
            })
            .transpose()?;
        let overlaps = |root: &Path| {
            std::iter::once(&profile)
                .chain(keys.as_ref())
                .any(|dir| root.starts_with(dir) || dir.starts_with(root))
        };
        if overlaps(path) {
            return Err("unsafe_root");
        }
        let mut dir = File::open("/").map_err(|_| "unsafe_root")?;
        for part in path.components().skip(1) {
            let Component::Normal(s) = part else {
                return Err("unsafe_root");
            };
            dir = descend(&dir, s, true)?;
        }
        verify_dir(&dir, path)?;
        let path = path.canonicalize().map_err(|_| "unsafe_root")?;
        if overlaps(&path) {
            return Err("unsafe_root");
        }
        Ok(Self {
            path,
            _held: vec![dir],
        })
    }
    pub(super) fn meta_dir(&self, path: PathBuf, create: bool) -> Result<(PathBuf, File)> {
        verify_dir(&self._held[0], &self.path)?;
        let dir = descend(&self._held[0], META.as_ref(), create)?;
        verify_dir(&dir, &path)?;
        Ok((path, dir))
    }

    pub fn output(&self, relative: &str, create: bool) -> Result<Output> {
        if relative.len() > 8192 || relative.split('/').count() > 64 {
            return Err("unsafe_path");
        }
        let mut parts = relative.split('/').collect::<Vec<_>>();
        for s in &parts {
            component(s)?;
        }
        let name = parts.pop().ok_or("unsafe_path")?;
        let mut path = self.path.clone();
        let mut dir = self._held[0].try_clone().map_err(|_| "unsafe_root")?;
        verify_dir(&dir, &path)?;
        for s in parts {
            dir = descend(&dir, s.as_ref(), create)?;
            path.push(s);
            verify_dir(&dir, &path)?;
        }
        let stable = path.join(name);
        #[cfg(target_os = "linux")]
        let path = PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd())).join(name);
        #[cfg(target_os = "macos")]
        let path = stable.clone();
        Ok(Output {
            path,
            stable,
            _held: vec![dir],
        })
    }
}
pub(crate) fn regular(path: &Path) -> Result<Option<File>> {
    open_file(path, false)
}
pub(crate) fn open_file(path: &Path, _delete: bool) -> Result<Option<File>> {
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err("unsafe_file"),
    };
    let m = file.metadata().map_err(|_| "unsafe_file")?;
    if !m.is_file() || m.nlink() != 1 {
        return Err("unsafe_file");
    }
    Ok(Some(file))
}

#[cfg(test)]
#[test]
fn reject_nested_vault_and_invalid_components_before_creating_anything() {
    let tmp = std::env::temp_dir().join(format!("tmd-key-roots-{}", getrandom::u64().unwrap()));
    let keys = tmp.join("private/keys");
    let profile = tmp.join("profile");
    fs::create_dir_all(&keys).unwrap();
    fs::create_dir(&profile).unwrap();
    let key = keys.join("profile.key");
    for root in [
        keys.clone(),
        keys.join("media"),
        tmp.join("private"),
        tmp.join("new/../media"),
    ] {
        assert!(Root::open_with_key(&root, &profile, Some(&key)).is_err());
    }
    assert!(!keys.join("media").exists());
    assert!(!tmp.join("new").exists());
    Root::open_with_key(&tmp.join("media"), &profile, Some(&key)).unwrap();
    fs::remove_dir_all(tmp).unwrap();
}
