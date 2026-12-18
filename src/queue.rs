//! Verified download receipts and one account-wide retry budget.
use crate::{FilePool, Result};
use std::{
    collections::VecDeque,
    fs::OpenOptions,
    io::Write,
    path::PathBuf,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::Instant;
#[derive(Clone)]
pub enum Check {
    Expected(String),
    Record(PathBuf),
}

pub fn hex_digest(digest: [u8; 32]) -> String {
    use std::fmt::Write;
    let mut text = String::with_capacity(64);
    for b in digest {
        write!(&mut text, "{b:02x}").unwrap();
    }
    text
}

impl Check {
    pub fn verify(&self, digest: [u8; 32]) -> Result<()> {
        let actual = hex_digest(digest);
        match self {
            Self::Expected(expected) if expected == &actual => Ok(()),
            Self::Expected(_) => Err("sha256_mismatch"),
            Self::Record(path) => {
                // A crash before publication leaves either no receipt or a
                // complete digest against which the checkpoint can be checked.
                let nonce = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| "system_time")?
                    .as_nanos();
                let tmp = path.with_extension(format!("{}.{nonce}.tmp", std::process::id()));
                let mut options = OpenOptions::new();
                #[cfg(windows)]
                {
                    use std::os::windows::fs::OpenOptionsExt;
                    use windows_sys::Win32::Storage::FileSystem::{
                        DELETE, FILE_FLAG_OPEN_REPARSE_POINT, FILE_GENERIC_WRITE, FILE_SHARE_READ,
                    };
                    options
                        .access_mode(FILE_GENERIC_WRITE | DELETE)
                        .share_mode(FILE_SHARE_READ)
                        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
                }
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.mode(0o600);
                }
                let mut file = options
                    .create_new(true)
                    .write(true)
                    .open(&tmp)
                    .map_err(|_| "write_queue_hash")?;
                let result = file
                    .write_all(actual.as_bytes())
                    .and_then(|_| file.sync_all());
                #[cfg(windows)]
                {
                    if result.is_err() || crate::transfer::publish_open(&file, path).is_err() {
                        let _ = crate::transfer::unlink_open(&file);
                        return Err("write_queue_hash");
                    }
                    Ok(())
                }
                #[cfg(unix)]
                {
                    if result.is_err()
                        || crate::transfer::publish_download(&file, &tmp, path).is_err()
                    {
                        let _ = crate::transfer::unlink_unix(&file, &tmp);
                        return Err("write_queue_hash");
                    }
                    Ok(())
                }
            }
        }
    }
}
fn retryable(error: &str) -> bool {
    matches!(
        error,
        "network" | "dc_timeout" | "resolve_timeout" | "rpc_timeout" | "part_network_exhausted"
    )
}

const BACKOFF_SECS: [u64; 4] = [10, 30, 90, 180];
const RETRY_WINDOW: Duration = Duration::from_secs(600);

/// A successful small file must not reset a flapping route's retry budget.
#[derive(Default)]
pub struct RetryBudget {
    restarts: std::sync::Mutex<VecDeque<Instant>>,
    total: std::sync::atomic::AtomicU64,
}

impl RetryBudget {
    pub fn total(&self) -> u64 {
        self.total.load(std::sync::atomic::Ordering::Relaxed)
    }

    // Only this check-and-charge is serialized. Never hold the guard over
    // network I/O, disk work or backoff. Cancelled sleepers spend no credit.
    fn available(&self, reserve: bool) -> bool {
        let mut log = self.restarts.lock().unwrap();
        let now = Instant::now();
        while log
            .front()
            .is_some_and(|t| now.duration_since(*t) >= RETRY_WINDOW)
        {
            log.pop_front();
        }
        if log.len() >= BACKOFF_SECS.len() {
            return false;
        }
        if reserve {
            log.push_back(now);
            self.total
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        true
    }

    pub async fn run<T>(
        &self,
        pool: &FilePool,
        mut transfer: impl AsyncFnMut(usize) -> Result<T>,
        mut announce: impl FnMut(&'static str, u64),
    ) -> Result<T> {
        pool.wait_ready().await?;
        let mut attempt = 1;
        loop {
            // A completed, verified publish cannot be undone by a later
            // connection error. Reject new work through the shared gate.
            let error = match transfer(attempt).await {
                Ok(value) => return Ok(value),
                Err(error) => error,
            };
            pool.check_session()?;
            if !retryable(error) {
                return Err(error);
            }
            let &seconds = BACKOFF_SECS.get(attempt - 1).ok_or(error)?;
            if !self.available(false) {
                return Err(error);
            }
            let mark = pool.retry_mark()?;
            announce(error, seconds);
            pool.wait_before_retry(mark, Duration::from_secs(seconds))
                .await?;
            if !self.available(true) {
                return Err(error);
            }
            attempt += 1;
        }
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    fn offline_pool() -> FilePool {
        use grammers_client::{Client, SenderPool};
        use grammers_session::{SessionData, storages::MemorySession};
        let session = std::sync::Arc::new(MemorySession::from(SessionData::default()));
        let sender = SenderPool::new(session.clone(), 1);
        let mut pool = FilePool::new(Client::new(sender.handle), session, 1, None, 1).unwrap();
        pool.set_continuous_rate(24).unwrap();
        pool
    }

    #[tokio::test(start_paused = true)]
    async fn outages_have_a_finite_schedule_and_never_skip_the_current_job() {
        for (offline, expected, success) in [
            (15, vec![0, 10, 40], true),
            (120, vec![0, 10, 40, 130], true),
            (250, vec![0, 10, 40, 130, 310], true),
            (400, vec![0, 10, 40, 130, 310], false),
        ] {
            let pool = offline_pool();
            let start = Instant::now();
            let mut calls = vec![];
            let mut events = vec![];
            let result = RetryBudget::default()
                .run(
                    &pool,
                    async |attempt| {
                        assert_eq!(calls.len() + 1, attempt);
                        calls.push(start.elapsed().as_secs());
                        if start.elapsed().as_secs() < offline {
                            return Err("part_network_exhausted");
                        }
                        Ok(())
                    },
                    |why, secs| {
                        assert_eq!(why, "part_network_exhausted");
                        events.push(secs);
                    },
                )
                .await;
            assert_eq!(calls, expected);
            assert_eq!(result.is_ok(), success);
            assert_eq!(events, BACKOFF_SECS[..calls.len() - 1]);
            assert_eq!(pool.total_wait(), Duration::ZERO);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_retries_only_charge_on_actual_restart() {
        let budget = RetryBudget::default();
        let pool = offline_pool();
        let run = || {
            budget.run(
                &pool,
                async |attempt| if attempt == 1 { Err("network") } else { Ok(()) },
                |_, _| {},
            )
        };
        assert!(
            tokio::time::timeout(Duration::from_secs(1), run())
                .await
                .is_err()
        );
        assert_eq!(budget.total(), 0);
        let start = Instant::now();
        let outcomes = futures_util::future::join_all((0..6).map(|_| run())).await;
        assert_eq!(outcomes.iter().filter(|v| v.is_ok()).count(), 4);
        assert_eq!(budget.total(), 4);
        assert_eq!(start.elapsed(), Duration::from_secs(10));
    }

    #[tokio::test(start_paused = true)]
    async fn retry_budget_is_shared_by_neighbouring_jobs_and_expires_without_bursts() {
        let pool = offline_pool();
        let budget = RetryBudget::default();
        for i in 0..6 {
            if i == 5 {
                tokio::time::advance(RETRY_WINDOW).await;
            }
            let result = budget
                .run(
                    &pool,
                    async |n| {
                        if n == 1 { Err("network") } else { Ok(n) }
                    },
                    |_, seconds| assert_eq!(seconds, 10),
                )
                .await;
            assert_eq!(result, if i == 4 { Err("network") } else { Ok(2) });
        }
        assert_eq!(budget.restarts.lock().unwrap().len(), 1);
        assert_eq!(budget.total(), 5);
    }

    #[tokio::test(start_paused = true)]
    async fn completed_and_late_server_waits_have_distinct_outcomes() {
        let pool = offline_pool();
        let budget = RetryBudget::default();
        let res = budget
            .run(
                &pool,
                async |n| {
                    if n == 1 {
                        pool.pause(18);
                        pool.wait_ready().await?;
                        return Err("network");
                    }
                    Ok(n)
                },
                |_, _| {},
            )
            .await;
        assert_eq!(res, Ok(2));
        let start = Instant::now();
        let res = budget.run(
            &pool,
            async |n| {
                assert!(n <= 3);
                Err::<(), _>("network")
            },
            |_, _| {},
        );
        let (res, ()) = tokio::join!(res, async {
            tokio::time::sleep(Duration::from_secs(100)).await;
            pool.pause(90);
        });
        assert_eq!(res, Err("flood_wait"));
        assert_eq!(start.elapsed().as_secs(), 100);
        assert_eq!(pool.retry_mark(), Err("flood_wait"));
        pool.wait_ready().await.unwrap();
        assert_eq!(start.elapsed().as_secs(), 190);
    }
}
