//! Anchor outputs in a checked directory underneath one caller-selected root.
use crate::Result;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::{
    fs::{self, File, OpenOptions},
    io::ErrorKind,
    path::{Component, Path, PathBuf},
};
#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;
#[cfg(unix)]
pub(super) use unix::verify_dir;
#[cfg(unix)]
pub(super) use unix::{open_file, regular};
#[cfg(windows)]
pub(super) use windows::dir;
#[cfg(windows)]
pub(super) use windows::{open_file, regular};
#[derive(Debug)]
pub(super) struct Root {
    path: PathBuf,
    _held: Vec<File>,
}

#[derive(Debug)]
pub(super) struct Output {
    pub path: PathBuf,
    #[cfg(unix)]
    stable: PathBuf,
    _held: Vec<File>,
}

const META: &str = ".tdl-meta";

/// Hold the checked metadata directory for the lifetime of receipt I/O.
/// A read-only lookup on a pre-upgrade tree need not create anything.
pub(super) struct Receipts {
    dir: Option<(PathBuf, File)>,
}

impl Root {
    pub(super) fn receipts(&self, create: bool) -> Result<Receipts> {
        let path = self.path.join(META);
        if !create {
            match fs::symlink_metadata(&path) {
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Receipts { dir: None }),
                Ok(m) if m.is_dir() => (),
                _ => return Err("unsafe_path"),
            }
        }
        Ok(Receipts {
            dir: Some(self.meta_dir(path, create)?),
        })
    }
}

impl Receipts {
    pub(super) fn target(&self, legacy: &Path) -> Result<PathBuf> {
        let (path, _dir) = self.dir.as_ref().ok_or("missing_receipt")?;
        #[cfg(unix)]
        unix::verify_dir(_dir, path)?;
        #[cfg(target_os = "linux")]
        let path = PathBuf::from(format!("/proc/self/fd/{}", _dir.as_raw_fd()));
        Ok(path.join(legacy.file_name().ok_or("unsafe_path")?))
    }

    /// Fall back only on absence. A malformed or unsafe central entry must
    /// never be bypassed by an older copy next to the media.
    pub(super) fn open(&self, legacy: PathBuf, delete: bool) -> Result<Option<(File, PathBuf)>> {
        if self.dir.is_some() {
            let path = self.target(&legacy)?;
            if let Some(file) = open_file(&path, delete)? {
                return Ok(Some((file, path)));
            }
        }
        Ok(open_file(&legacy, delete)?.map(|file| (file, legacy)))
    }
}

fn component(s: &str) -> Result<()> {
    let stem = s
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_uppercase();
    let device = matches!(
        stem.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CLOCK$" | "CONIN$" | "CONOUT$"
    ) || ["COM", "LPT"].iter().any(|prefix| {
        stem.strip_prefix(prefix).is_some_and(|i| {
            matches!(
                i,
                "0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
    });
    if device
        || s.is_empty()
        || s.ends_with(['.', ' '])
        || (cfg!(unix) && s.len() > 255)
        || s.encode_utf16().count() > 255
        || s.chars()
            .any(|c| c.is_control() || r#"<>:"/\|?*"#.contains(c))
        || s.to_ascii_lowercase().starts_with(".tdl-")
    {
        return Err("unsafe_path");
    }
    Ok(())
}

impl Output {
    pub(super) fn stable(&self) -> &Path {
        #[cfg(unix)]
        {
            &self.stable
        }
        #[cfg(windows)]
        {
            &self.path
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn refuses_ambiguous_components() {
        for name in [
            "",
            ".",
            "..",
            r"C:tmp",
            r"\host",
            "x:y",
            "lpt².bin",
            "NUL.txt",
            "con .txt",
            "foo.",
            "a ",
            "a/b",
            "x\0",
            ".tdl-id",
            "COM9",
        ] {
            assert!(component(name).is_err(), "{name}");
        }
        for name in ["旅途🌍", "x.1.mp4", "COMET.txt"] {
            component(name).unwrap()
        }
    }
    #[test]
    fn holds_parents_and_rejects_hard_links() {
        let tmp = std::env::temp_dir().join(format!("tmd-v2-paths-{}", std::process::id()));
        let profile = tmp.join("profile");
        fs::create_dir_all(&profile).unwrap();
        {
            let root = Root::open(&tmp.join("media"), &profile).unwrap();
            assert!(Root::open(&tmp, &profile).is_err());
            assert!(Root::open(&profile, &profile).is_err());
            assert!(root.output("../a", true).is_err());
            assert!(root.output("a//b", true).is_err());
            assert!(root.output(".tdl-meta/fake", true).is_err());
            assert!(root.output(".TDL-META/fake", true).is_err());
            let meta = tmp.join("media/.tdl-meta");
            fs::write(&meta, b"private").unwrap();
            assert!(root.receipts(false).is_err());
            assert!(root.receipts(true).is_err());
            assert_eq!(fs::read(&meta).unwrap(), b"private");
            fs::remove_file(meta).unwrap();
            let out = root.output("sub/A.mp4", true).unwrap();
            fs::write(&out.path, b"x").unwrap();
            assert!(regular(&out.path).unwrap().is_some());
            #[cfg(windows)]
            assert!(fs::rename(out.path.parent().unwrap(), tmp.join("other")).is_err());
            fs::hard_link(&out.path, tmp.join("link")).unwrap();
            assert!(regular(&out.path).is_err());
        }
        fs::remove_dir_all(tmp).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlink_ancestors_and_leaf() {
        use std::os::unix::fs::symlink;
        let tmp = std::env::temp_dir().join(format!("tmd-path-sym-{}", getrandom::u64().unwrap()));
        let profile = tmp.join("profile");
        fs::create_dir_all(&profile).unwrap();
        let root = Root::open(&tmp.join("media"), &profile).unwrap();
        symlink(&profile, tmp.join("media/.tdl-meta")).unwrap();
        assert!(root.receipts(false).is_err());
        assert!(root.receipts(true).is_err());
        assert_eq!(fs::read_dir(&profile).unwrap().count(), 0);
        symlink(&profile, tmp.join("media/escape")).unwrap();
        assert!(root.output("escape/x", true).is_err());
        let out = root.output("leaf", true).unwrap();
        symlink(&profile, &out.path).unwrap();
        assert!(regular(&out.path).is_err());
        assert!(!profile.join("x").exists());
        fs::remove_dir_all(tmp).unwrap();
    }
}
