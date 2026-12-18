//! Local account worker arguments.
use crate::{Request, Result, dpapi};
use serde::Deserialize;
use std::{
    env,
    ffi::OsString,
    fs::{File, OpenOptions},
    io::ErrorKind,
    path::{Path, PathBuf},
};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Schedule {
    Single,
    #[default]
    Priority,
}

impl Schedule {
    pub fn slots(self) -> usize {
        if self == Self::Priority { 4 } else { 1 }
    }
}

#[cfg(windows)]
pub(crate) const SESSION: &str = "grammers.dpapi";
#[cfg(unix)]
pub(crate) const SESSION: &str = "grammers.vault";

fn number(arg: Option<&OsString>) -> Option<usize> {
    arg?.to_str()?.parse().ok()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProxyMode {
    Auto,
    Saved,
    Local(u16),
}

impl ProxyMode {
    fn parse(value: &str) -> Result<Self> {
        if value == "saved" {
            return Ok(Self::Saved);
        }
        let port = value
            .strip_prefix("socks5://127.0.0.1:")
            .or_else(|| value.strip_prefix("socks5://localhost:"))
            .filter(|s| s.len() <= 5 && s.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|s| s.parse::<u16>().ok())
            .filter(|port| *port > 0)
            .ok_or("invalid_proxy")?;
        Ok(Self::Local(port))
    }

    fn resolve(self, dir: &Path) -> Result<Option<String>> {
        match self {
            Self::Auto | Self::Saved => Ok(Some(saved_proxy(dir)?.ok_or("missing_proxy")?)),
            Self::Local(port) => Ok(Some(format!("socks5://127.0.0.1:{port}"))),
        }
    }
}

pub(crate) fn request(args: &[OsString], workdir: PathBuf) -> Result<(Request, ProxyMode)> {
    let [mode, rest @ ..] = args else {
        return Err("invalid_arguments");
    };
    if mode != "--user" {
        return Err("retired_command_use_user_ipc_v2");
    }
    let mut workers = None;
    let mut proxy = ProxyMode::Auto;
    let mut cache_media_auth = false;
    let mut policy = None;
    let mut rate = None;
    let mut connections = None;
    let mut part_kib = None;
    let mut iter = rest.iter();
    while let Some(arg) = iter.next() {
        match arg.to_str() {
            Some("--schedule") if policy.is_none() => {
                policy = Some(match iter.next().and_then(|s| s.to_str()) {
                    Some("single") => Schedule::Single,
                    Some("priority") => Schedule::Priority,
                    _ => return Err("invalid_schedule"),
                });
            }
            Some("--max-rps") if rate.is_none() => {
                rate = Some(
                    number(iter.next())
                        .filter(|n| (1..=64).contains(n))
                        .ok_or("invalid_rate")? as u32,
                );
            }
            Some("--direct") => return Err("invalid_proxy"),
            Some("--proxy") if proxy == ProxyMode::Auto => {
                let value = iter
                    .next()
                    .and_then(|s| s.to_str())
                    .ok_or("invalid_proxy")?;
                proxy = ProxyMode::parse(value)?;
            }
            Some("--cache-media-auth") if !cache_media_auth => cache_media_auth = true,
            Some("--connections") if connections.is_none() => {
                connections = Some(
                    number(iter.next())
                        .filter(|v| (1..=8).contains(v))
                        .ok_or("invalid_connections")?,
                );
            }
            Some("--workers") if workers.is_none() => {
                workers = Some(
                    number(iter.next())
                        .filter(|v| (1..=128).contains(v))
                        .ok_or("invalid_workers")?,
                );
            }
            Some("--part-kib") if part_kib.is_none() => {
                part_kib = Some(
                    number(iter.next())
                        .filter(|v| matches!(*v, 128 | 256 | 512))
                        .ok_or("invalid_part_kib")?,
                );
            }
            _ => return Err("invalid_arguments"),
        }
    }

    let workers = workers.unwrap_or(desktop_download::WINDOW * desktop_download::MAX_SESSIONS);
    let connections = connections.unwrap_or(workers.min(8));
    if connections > workers {
        return Err("invalid_connections");
    }
    Ok((
        Request {
            workdir,
            proxy_url: None,
            workers,
            connections,
            part_kib: part_kib.unwrap_or(128),
            schedule: policy.unwrap_or_default(),
            desktop_rate: rate.map(|n| n as usize),
            cache_media_auth,
        },
        proxy,
    ))
}

// Deserialize only the proxy. The account itself is restored from grammers.dpapi.
#[derive(Deserialize)]
struct Settings {
    proxy: Option<Proxy>,
}

#[derive(Deserialize)]
struct Proxy {
    scheme: String,
    hostname: String,
    port: u16,
    username: Option<String>,
    password: Option<String>,
}

fn proxy_url(bytes: &[u8]) -> Result<Option<String>> {
    let settings: Settings = serde_json::from_slice(bytes).map_err(|_| "invalid_proxy_config")?;
    let Some(proxy) = settings.proxy else {
        return Ok(None);
    };
    if !matches!(proxy.scheme.as_str(), "http" | "socks5")
        || !matches!(proxy.hostname.as_str(), "127.0.0.1" | "localhost" | "::1")
        || proxy.port == 0
        || proxy.username.is_some_and(|s| !s.is_empty())
        || proxy.password.is_some_and(|s| !s.is_empty())
    {
        return Err("unsupported_proxy");
    }
    Ok(Some(format!("socks5://127.0.0.1:{}", proxy.port)))
}

fn saved_proxy(dir: &Path) -> Result<Option<String>> {
    let path = dir.join("pyrogram.dpapi");
    match path.symlink_metadata() {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Ok(meta) if meta.is_file() && meta.len() <= 1_048_576 => (),
        _ => return Err("read_proxy_config"),
    }
    #[cfg(unix)]
    let blob = dpapi::read_private(&path).map_err(|_| "read_proxy_config")?;
    #[cfg(windows)]
    let blob = std::fs::read(&path).map_err(|_| "read_proxy_config")?;
    proxy_url(&dpapi::unprotect(&blob)?)
}

pub(crate) fn profile_dir() -> Result<PathBuf> {
    #[cfg(unix)]
    {
        let path = if let Some(p) = env::var_os("TMD_PROFILE_DIR") {
            PathBuf::from(p)
        } else {
            PathBuf::from(env::var_os("HOME").ok_or("missing_profile")?)
                .join(".telegram_media_downloader/default")
        };
        if !path.is_absolute() || path.parent().is_none() {
            return Err("missing_profile");
        }
        Ok(path)
    }
    #[cfg(windows)]
    {
        let home = PathBuf::from(env::var_os("USERPROFILE").ok_or("missing_profile")?);
        if !home.is_absolute() {
            return Err("missing_profile");
        }
        Ok(home.join(".telegram_media_downloader").join("default"))
    }
}
pub(crate) fn lock_profile(path: &Path) -> Result<File> {
    #[cfg(unix)]
    dpapi::private_dir(path, false)?;
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let lock = options
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join("client.lock"))
        .map_err(|_| "open_profile_lock")?;
    #[cfg(unix)]
    dpapi::check_private(&lock)?;
    lock.try_lock().map_err(|_| "profile_in_use")?;
    Ok(lock)
}
pub(super) fn new_profile(proxy: &str) -> Result<(PathBuf, String, File)> {
    let dir = profile_dir()?;
    let proxy = ProxyMode::parse(proxy)?
        .resolve(&dir)?
        .ok_or("missing_proxy")?;
    #[cfg(unix)]
    dpapi::private_dir(&dir, true)?;
    #[cfg(windows)]
    std::fs::create_dir_all(&dir).map_err(|_| "create_profile")?;
    let lock = lock_profile(&dir)?;
    let path = dir.join(SESSION);
    // A dangling symlink also occupies the session name. Detect it before
    // creating a key or starting the interactive login flow.
    match path.symlink_metadata() {
        Ok(_) => return Err("profile_exists"),
        Err(e) if e.kind() == ErrorKind::NotFound => (),
        Err(_) => return Err("read_session"),
    }
    #[cfg(unix)]
    dpapi::initialize(&dir, true)?;
    Ok((path, proxy, lock))
}

pub fn parse(args: Vec<OsString>) -> Result<Option<(Request, File)>> {
    if args.len() == 1 && (args[0] == "--help" || args[0] == "-h") {
        println!(
            "tdl-rust {} --user --proxy socks5://127.0.0.1:PORT [--schedule priority|single] [--part-kib 128|256|512] [--cache-media-auth]",
            env!("CARGO_PKG_VERSION")
        );
        println!("Use the tmd_grammers SDK for login, history and verified downloads.");
        println!("Run media_downloader.py --check-runtime for an offline installation check.");
        return Ok(None);
    }
    let (mut req, proxy) = request(&args, profile_dir()?)?;
    if !req.workdir.is_dir() {
        return Err("missing_profile");
    }
    let lock = lock_profile(&req.workdir)?;
    let session = req.workdir.join(SESSION);
    if !session.try_exists().map_err(|_| "read_session")? {
        return Err("missing_session");
    }
    #[cfg(unix)]
    dpapi::initialize(&req.workdir, false)?;
    req.proxy_url = proxy.resolve(&req.workdir)?;
    Ok(Some((req, lock)))
}
#[cfg(test)]
mod tests {
    use super::*;
    fn options(args: &[&str]) -> Result<(Request, ProxyMode)> {
        request(
            &args.iter().map(OsString::from).collect::<Vec<_>>(),
            PathBuf::new(),
        )
    }
    #[test]
    fn only_desktop_schedules_and_bounded_rate() {
        let (r, _) = options(&["--user"]).unwrap();
        assert_eq!(
            (r.workers, r.part_kib, r.schedule),
            (128, 128, Schedule::Priority)
        );
        let (r, _) = options(&["--user", "--schedule", "single", "--max-rps", "4"]).unwrap();
        assert_eq!((r.schedule, r.desktop_rate), (Schedule::Single, Some(4)));
        for mode in ["--resident", "--bridge", "--queue", "https://t.me/news/5"] {
            assert!(options(&[mode]).is_err());
        }
        for arg in [
            ["--schedule", "legacy"],
            ["--part-kib", "1024"],
            ["--workers", "129"],
            ["--max-rps", "65"],
            ["--connections", "9"],
            ["--proxy", "socks5://remote:7897"],
        ] {
            assert!(options(&["--user", arg[0], arg[1]]).is_err());
        }
        assert!(options(&["--user", "--direct"]).is_err());
    }
    #[test]
    fn proxy_validation_does_not_fall_back_to_direct_on_error() {
        assert_eq!(proxy_url(br#"{"proxy":null}"#), Ok(None));
        assert_eq!(
            proxy_url(br#"{"proxy":{"scheme":"http","hostname":"localhost","port":8080}}"#),
            Ok(Some("socks5://127.0.0.1:8080".into()))
        );
        for bad in [
            r#"{"proxy":{"scheme":"http","hostname":"example.org","port":8080}}"#,
            r#"{"proxy":{"scheme":"socks5","hostname":"127.0.0.1","port":1080,"username":"test"}}"#,
            r#"{"proxy":{"scheme":"socks5","hostname":"localhost","port":0}}"#,
            r#"{"proxy":{}}"#,
        ] {
            assert!(proxy_url(bad.as_bytes()).is_err());
        }
    }
}
