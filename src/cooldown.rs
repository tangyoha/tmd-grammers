//! The profile lock is held for the entire session. Only a UTC deadline is
//! stored here, never the RPC, account, chat, file name or server message.
use crate::Result;
use std::{
    fs::{self, OpenOptions},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::Instant;

pub(crate) struct Cooldown(PathBuf, Mutex<Instant>);

// Keep the post-wait ramp even if the process starts just after expiry.
// The file itself still contains only an absolute deadline in milliseconds.
const RECENT: Duration = Duration::from_secs(180);

fn restore_deadline(deadline: Duration, utc: Duration, at: Instant) -> Result<Option<Instant>> {
    if deadline >= utc {
        let left = deadline - utc;
        if left.as_secs() > u64::from(u32::MAX) + 1 {
            return Err("invalid_cooldown");
        }
        Ok(Some(at + left))
    } else if utc - deadline < RECENT {
        Ok(Some(at.checked_sub(utc - deadline).unwrap_or(at)))
    } else {
        Ok(None)
    }
}

fn now() -> Result<Duration> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "system_time")
}

fn read_deadline(path: &Path, pending: bool) -> Result<Option<u64>> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() && meta.len() <= 21 => (),
        Ok(_) => return Err("invalid_cooldown"),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err("read_cooldown"),
    }
    let mut opts = OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = opts.read(true).open(path).map_err(|_| "read_cooldown")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = file.metadata().map_err(|_| "read_cooldown")?;
        // SAFETY: geteuid takes no arguments.
        let owner = unsafe { libc::geteuid() };
        if !meta.is_file() || meta.uid() != owner || meta.nlink() != 1 || meta.mode() & 0o077 != 0 {
            return Err("invalid_cooldown");
        }
    }
    // Bound the read even if the file grows after the initial length check.
    let mut value = String::new();
    file.take(22)
        .read_to_string(&mut value)
        .map_err(|_| "read_cooldown")?;
    if value.len() > 21 {
        return Err("invalid_cooldown");
    }
    // The terminator distinguishes a complete staged deadline from a
    // truncated write. Existing published records used only the digits.
    let digits = match value.strip_suffix('\n') {
        Some(text) => text,
        None if !pending => &value,
        None => return Err("invalid_cooldown"),
    };
    Ok(Some(digits.parse().map_err(|_| "invalid_cooldown")?))
}

impl Cooldown {
    pub(crate) fn open(dir: &Path) -> Result<(Self, Option<Instant>)> {
        let path = dir.join("grammers-cooldown-ms");
        let temp = path.with_extension("pending");
        let published = read_deadline(&path, false)?;
        let pending = read_deadline(&temp, true)?;
        let deadline = match pending.max(published) {
            Some(ms) => restore_deadline(Duration::from_millis(ms), now()?, Instant::now())?,
            None => None,
        };
        // The profile lock excludes live writers. Recover a crash between
        // sync_all and replace, always keeping the later deadline.
        if pending.is_some() {
            if pending > published {
                fs::rename(&temp, &path).map_err(|_| "write_cooldown")?;
            } else {
                fs::remove_file(&temp).map_err(|_| "write_cooldown")?;
            }
        }
        Ok((
            Self(path, Mutex::new(deadline.unwrap_or_else(Instant::now))),
            deadline,
        ))
    }

    pub(crate) fn saved_until(&self) -> Instant {
        *self.1.lock().unwrap()
    }

    pub(crate) fn extend(&self, until: Instant) -> Result<()> {
        // Do not let a burst of replies trigger one disk barrier per part.
        // The live monotonic gate still uses exactly the longest actual wait.
        let mut saved = self.1.lock().unwrap();
        if until > *saved {
            let durable = until + Duration::from_secs(1);
            self.save(durable.saturating_duration_since(Instant::now()))?;
            *saved = durable;
        }
        Ok(())
    }

    fn save(&self, remaining: Duration) -> Result<()> {
        let deadline = (now()? + remaining).as_micros().div_ceil(1000);
        let temp = self.0.with_extension("pending");
        let mut options = OpenOptions::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options
            .create_new(true)
            .write(true)
            .open(&temp)
            .map_err(|_| "write_cooldown")?;
        let written = writeln!(file, "{deadline}");
        if written.is_err() {
            drop(file);
            // Never remove a pending record owned by a previous process.
            let _ = fs::remove_file(&temp);
            return Err("write_cooldown");
        }
        // A complete pending record can contain a later server deadline.
        // Preserve it on fsync or promotion errors for recovery in open().
        // The caller stops this account on failure. Never overwrite a pending
        // record with an earlier deadline in a second in-process attempt.
        file.sync_all().map_err(|_| "write_cooldown")?;
        drop(file);
        fs::rename(&temp, &self.0).map_err(|_| "write_cooldown")?;
        #[cfg(unix)]
        fs::File::open(self.0.parent().ok_or("write_cooldown")?)
            .and_then(|p| p.sync_all())
            .map_err(|_| "write_cooldown")?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(path: &Path, body: &str) {
        fs::write(path, body).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
        }
    }

    #[test]
    fn reopen_preserves_the_deadline_and_rejects_a_damaged_record() {
        let dir = std::env::temp_dir().join(format!(
            "tdl-cooldown-{}-{}",
            std::process::id(),
            now().unwrap().as_nanos()
        ));
        fs::create_dir(&dir).unwrap();
        let (file, wait) = Cooldown::open(&dir).unwrap();
        assert_eq!(wait, None);
        let temp = file.0.with_extension("pending");
        fixture(&temp, "12");
        assert_eq!(Cooldown::open(&dir).err(), Some("invalid_cooldown"));
        fixture(&temp, "1\n");
        assert!(Cooldown::open(&dir).unwrap().1.is_none());
        assert!(!temp.exists());
        file.save(Duration::from_secs(20)).unwrap();
        file.save(Duration::from_secs(60)).unwrap();
        fs::rename(&file.0, &temp).unwrap();
        fixture(&file.0, "1");
        let (_, left) = Cooldown::open(&dir).unwrap();
        assert!((58..=60).contains(&left.unwrap().duration_since(Instant::now()).as_secs()));
        fixture(&temp, "1\n");
        assert!(Cooldown::open(&dir).unwrap().1.is_some());
        assert!(!temp.exists());
        let (again, _) = Cooldown::open(&dir).unwrap();
        let start = tokio::time::Instant::now();
        again.extend(start + Duration::from_secs(120)).unwrap();
        let persistent = fs::read(&file.0).unwrap();
        again
            .extend(start + Duration::from_millis(120_500))
            .unwrap();
        assert_eq!(fs::read(&file.0).unwrap(), persistent);
        fixture(&file.0, "1");
        assert_eq!(Cooldown::open(&dir).unwrap().1, None);
        #[cfg(unix)]
        {
            use std::os::unix::fs::{PermissionsExt, symlink};
            let alias = dir.join("alias");
            fs::hard_link(&file.0, &alias).unwrap();
            assert_eq!(Cooldown::open(&dir).err(), Some("invalid_cooldown"));
            fs::remove_file(&alias).unwrap();
            symlink(&file.0, &temp).unwrap();
            assert_eq!(Cooldown::open(&dir).err(), Some("invalid_cooldown"));
            fs::remove_file(&temp).unwrap();
            fs::set_permissions(&file.0, fs::Permissions::from_mode(0o644)).unwrap();
            assert_eq!(Cooldown::open(&dir).err(), Some("invalid_cooldown"));
        }
        fixture(&file.0, "bad");
        assert_eq!(Cooldown::open(&dir).err(), Some("invalid_cooldown"));
        fs::remove_file(&file.0).unwrap();
        fs::remove_dir(&dir).unwrap();
    }

    #[test]
    fn recover_a_complete_wait_after_promotion_failure() {
        let dir = std::env::temp_dir().join(format!(
            "tmd-pause-{}-{}",
            std::process::id(),
            now().unwrap().as_nanos()
        ));
        fs::create_dir(&dir).unwrap();
        let (file, _) = Cooldown::open(&dir).unwrap();
        fs::create_dir(&file.0).unwrap();
        assert_eq!(file.save(Duration::from_secs(30)), Err("write_cooldown"));
        let pending = file.0.with_extension("pending");
        assert!(pending.exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(pending.metadata().unwrap().permissions().mode() & 0o077, 0);
        }
        fs::remove_dir(&file.0).unwrap();
        let (reopened, deadline) = Cooldown::open(&dir).unwrap();
        assert!(deadline.is_some_and(|t| t > Instant::now()));
        assert!(!pending.exists());
        reopened.save(Duration::from_secs(31)).unwrap();
        fs::remove_file(&file.0).unwrap();
        fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn an_expired_server_wait_can_still_require_a_gentle_restart() {
        let utc = Duration::from_secs(1_700_000_000);
        let at = Instant::now();
        let ago = Duration::from_secs(20);
        assert_eq!(restore_deadline(utc - ago, utc, at), Ok(Some(at - ago)));
        assert_eq!(restore_deadline(utc, utc, at), Ok(Some(at)));
        assert_eq!(restore_deadline(utc - RECENT, utc, at), Ok(None));
        assert_eq!(restore_deadline(utc + ago, utc, at), Ok(Some(at + ago)));
        assert_eq!(
            restore_deadline(Duration::MAX, utc, at),
            Err("invalid_cooldown")
        );
    }
}
