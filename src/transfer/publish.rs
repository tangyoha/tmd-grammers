//! Publish the same open file that was synced and verified. Never replace
//! another destination or create a second directory entry for the data.
use super::{File, Path};
use std::os::windows::{ffi::OsStrExt, io::AsRawHandle};
use windows_sys::Win32::Storage::FileSystem::{
    FILE_DISPOSITION_INFO, FILE_RENAME_INFO, FileDispositionInfo, FileRenameInfo,
    SetFileInformationByHandle,
};

pub fn rename(file: &File, dest: &Path) -> crate::Result<()> {
    let path = std::path::absolute(dest).map_err(|_| "output_path")?;
    let name: Vec<u16> = path.as_os_str().encode_wide().collect();
    if name.is_empty() || name.len() >= 32768 || name.contains(&0) {
        return Err("output_path");
    }
    let byte_count = name.len() * size_of::<u16>();
    let offset = std::mem::offset_of!(FILE_RENAME_INFO, FileName);
    let length = (offset + byte_count + 2).max(size_of::<FILE_RENAME_INFO>());
    // Zeroes keep ReplaceIfExists false, RootDirectory null and the UTF-16
    // terminator intact. The trailing variable-length name is counted in bytes.
    let mut storage = vec![0usize; length.div_ceil(size_of::<usize>())];
    let raw = storage.as_mut_ptr().cast::<u8>();
    // SAFETY: usize provides the alignment of the pointer-bearing Windows
    // header. The allocation includes the entire header and UTF-16 suffix.
    // Both the backing storage and the DELETE-capable handle live through the call.
    let ok = unsafe {
        (*raw.cast::<FILE_RENAME_INFO>()).FileNameLength = byte_count as u32;
        std::ptr::copy_nonoverlapping(name.as_ptr().cast::<u8>(), raw.add(offset), byte_count);
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileRenameInfo,
            raw.cast(),
            length as u32,
        )
    };
    if ok == 0 {
        return Err(match std::io::Error::last_os_error().kind() {
            std::io::ErrorKind::AlreadyExists => "output_exists",
            _ if dest.exists() => "output_exists",
            _ => "publish",
        });
    }
    Ok(())
}

/// Mark only the directory entry used to open this DELETE-capable handle.
pub fn unlink_open(file: &File) -> crate::Result<()> {
    let flag = FILE_DISPOSITION_INFO { DeleteFile: true };
    // SAFETY: file is open and flag has the documented class and size.
    let ok = unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileDispositionInfo,
            (&flag as *const FILE_DISPOSITION_INFO).cast(),
            size_of::<FILE_DISPOSITION_INFO>() as u32,
        )
    };
    if ok == 0 {
        return Err("cleanup_failed");
    }
    Ok(())
}
