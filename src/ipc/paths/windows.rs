use super::*;
use std::{
    os::windows::{
        fs::{MetadataExt, OpenOptionsExt},
        io::AsRawHandle,
    },
    path::Prefix,
};
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS,
    FILE_FLAG_OPEN_REPARSE_POINT, FILE_LIST_DIRECTORY, FILE_READ_ATTRIBUTES, FILE_SHARE_READ,
    FILE_SHARE_WRITE, GetFileInformationByHandle,
};

use tdl_rust::transfer::final_path as handle_path;

pub(in crate::ipc) fn dir(path: &Path, create: bool) -> Result<File> {
    if create
        && let Err(err) = fs::create_dir(path)
        && err.kind() != ErrorKind::AlreadyExists
    {
        return Err("create_directory");
    }
    let handle = OpenOptions::new()
        .access_mode(FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
        .map_err(|_| "unsafe_path")?;
    let meta = handle.metadata().map_err(|_| "unsafe_path")?;
    if !meta.is_dir() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err("unsafe_path");
    }
    Ok(handle)
}

fn descend(path: &mut PathBuf, s: &str, create: bool) -> Result<File> {
    component(s)?;
    path.push(s);
    dir(path, create)
}

impl Root {
    pub fn open(path: &Path, profile: &Path) -> Result<Self> {
        Self::open_scoped(path, profile, true)
    }

    pub fn open_scoped(path: &Path, profile: &Path, create: bool) -> Result<Self> {
        let mut parts = path.components();
        if !path.is_absolute()
            || !matches!(parts.next(),Some(Component::Prefix(p)) if matches!(p.kind(),Prefix::Disk(_)))
            || !matches!(parts.next(), Some(Component::RootDir))
        {
            return Err("unsafe_root");
        }
        let profile = fs::canonicalize(profile).map_err(|_| "invalid_workdir")?;
        let mut prefix = path.ancestors().last().ok_or("unsafe_root")?.to_owned();
        let mut held = vec![];
        for p in parts {
            let Component::Normal(name) = p else {
                return Err("unsafe_root");
            };
            let handle = descend(&mut prefix, name.to_str().ok_or("unsafe_root")?, create)?;
            if handle_path(&handle)? == profile {
                return Err("unsafe_root");
            }
            held.push(handle);
        }
        let path = handle_path(held.last().ok_or("unsafe_root")?)?;
        if profile.starts_with(&path) || path.starts_with(&profile) {
            return Err("unsafe_root");
        }
        Ok(Self { path, _held: held })
    }

    pub(super) fn meta_dir(&self, path: PathBuf, create: bool) -> Result<(PathBuf, File)> {
        let held = dir(&path, create)?;
        let actual = handle_path(&held)?;
        if actual.parent() != Some(self.path.as_path())
            || !actual
                .file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|s| s.eq_ignore_ascii_case(META))
        {
            return Err("unsafe_path");
        }
        Ok((actual, held))
    }

    pub fn output(&self, relative: &str, create: bool) -> Result<Output> {
        if relative.len() > 8192 || relative.split('/').count() > 64 {
            return Err("unsafe_path");
        }
        let mut parts = relative.split('/').collect::<Vec<_>>();
        for s in &parts {
            component(s)?
        }
        let name = parts.pop().ok_or("unsafe_path")?;
        let mut path = self.path.clone();
        let mut held = vec![];
        for s in parts {
            let handle = descend(&mut path, s, create)?;
            path = handle_path(&handle)?;
            if !path.starts_with(&self.path) {
                return Err("unsafe_path");
            }
            // A short name can resolve to a reserved directory on NTFS.
            component(
                path.file_name()
                    .and_then(|s| s.to_str())
                    .ok_or("unsafe_path")?,
            )?;
            held.push(handle);
        }
        path.push(name);
        Ok(Output { path, _held: held })
    }
}

/// A read lock excludes replacement and writes while verifying or uploading.
pub(crate) fn regular(path: &Path) -> Result<Option<File>> {
    open_file(path, false)
}

pub(crate) fn open_file(path: &Path, delete: bool) -> Result<Option<File>> {
    use windows_sys::Win32::Storage::FileSystem::{DELETE, FILE_GENERIC_READ};
    let file = match OpenOptions::new()
        .access_mode(FILE_GENERIC_READ | if delete { DELETE } else { 0 })
        .share_mode(FILE_SHARE_READ)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
    {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err("unsafe_file"),
    };
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: file remains open and info is writable during the call.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0
        || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
        || info.nNumberOfLinks != 1
        || !file.metadata().is_ok_and(|m| m.is_file())
        || handle_path(&file)?.parent() != path.parent()
    {
        return Err("unsafe_file");
    }
    Ok(Some(file))
}
