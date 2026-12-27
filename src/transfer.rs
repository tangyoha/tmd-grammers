//! Bounded concurrent reads with a single positional writer. Each completed
//! part has a SHA-256 slot, so a sparse file's length never implies progress.
#[cfg(unix)]
mod unix;
#[cfg(unix)]
use unix::check_partial;
#[cfg(unix)]
pub use unix::publish_download;
#[cfg(unix)]
pub use unix::{publish_unix, replace_unix, unlink_unix};
#[cfg(windows)]
mod publish;
use futures_util::{StreamExt, stream};
#[cfg(windows)]
pub use publish::{rename as publish_open, unlink_open};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    future::Future,
    io::{ErrorKind, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc::{Receiver, SyncSender, TrySendError, sync_channel},
    },
    thread,
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch};

// Preserve old checkpoints, even though desktop-download uses 128 KiB
// requests on the wire. The 512 KiB fixture exercises backwards compatibility.
const PART_SIZES: [usize; 3] = [128 << 10, 256 << 10, 512 << 10];
#[cfg(test)]
const PART_SIZE: usize = PART_SIZES[2];
const HASH: u64 = 32;
// One credit covers a complete part until its data and digest have been
// written. Keep the existing eight credits on small pools. For a busy
// pool let the writer absorb up to half a window, capped at four MiB.
const MIN_WRITE_DEPTH: usize = 8;
const WRITE_BYTES: usize = 4 << 20;

fn write_depth(workers: usize, part_size: usize) -> usize {
    (workers / 2).clamp(MIN_WRITE_DEPTH, WRITE_BYTES / part_size)
}
const FLUSH_INTERVAL: u64 = 16 << 20;
type Part = (u64, Vec<u8>);
type Update = Result<Written, &'static str>;

enum Written {
    Plan(Vec<u64>, u64),
    Progress(u64),
    Synced(SyncedFile),
}

struct SyncedFile {
    file: File,
    hashes: File,
    plan: Duration,
    sync: Duration,
    early_flushes: usize,
    early_flush: Duration,
}

#[derive(Debug, Clone, Copy)]
pub struct DiskTimings {
    /// Output checks, opening the partial files, and checkpoint verification.
    pub plan: Duration,
    /// The durability barrier on the completed data file.
    pub sync: Duration,
    /// A verified output is final even if a checkpoint index could not be retired.
    pub cleanup_pending: bool,
    /// Publishing the finished file, closing it, and retiring the index.
    pub publish: Duration,
    /// Work overlapped with network I/O, not extra time to add to elapsed.
    pub early_flushes: usize,
    pub early_flush: Duration,
    /// Time for which a full write queue prevented polling another part.
    /// Does not include draining the final writes after submitting all bytes.
    pub queue_blocked: Duration,
    pub queue_peak: usize,
    pub queue_limit: usize,
    /// Present only for callers that verify the complete file before publication.
    pub verified_sha256: Option<[u8; 32]>,
    /// Captured from the verified handle after publication. Never infer ownership
    /// by reopening the output path, which might already name another file.
    pub published_identity: Option<[u8; 32]>,
    pub verification: Duration,
}

/// A deletion guard, separate from content verification. Failure to obtain a
/// reliable file ID must not turn an otherwise valid download into a failure.
pub fn file_identity(file: &File) -> Option<[u8; 32]> {
    let mut hash = Sha256::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let m = file.metadata().ok()?;
        if !m.is_file() || m.nlink() != 1 || m.ino() == 0 {
            return None;
        }
        hash.update(b"unix-file-v1");
        hash.update(m.dev().to_le_bytes());
        hash.update(m.ino().to_le_bytes());
        // Inode numbers can be reused. Include the last status change, sampled
        // after rename/link publication so the publication itself is accounted for.
        hash.update(m.ctime().to_le_bytes());
        hash.update(m.ctime_nsec().to_le_bytes());
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{
            BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
        };
        let mut info = BY_HANDLE_FILE_INFORMATION::default();
        // SAFETY: the handle is live and info is writable throughout this call.
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0
            || info.nNumberOfLinks != 1
            || (info.nFileIndexHigh == 0 && info.nFileIndexLow == 0)
        {
            return None;
        }
        hash.update(b"windows-file-v1");
        hash.update(info.dwVolumeSerialNumber.to_le_bytes());
        hash.update(info.nFileIndexHigh.to_le_bytes());
        hash.update(info.nFileIndexLow.to_le_bytes());
        hash.update(info.ftCreationTime.dwHighDateTime.to_le_bytes());
        hash.update(info.ftCreationTime.dwLowDateTime.to_le_bytes());
    }
    Some(hash.finalize().into())
}

/// Called with the digest of the locked, synced file before it gets a final name.
pub type CheckDigest = Box<dyn FnOnce([u8; 32]) -> Result<(), &'static str> + Send>;

pub struct Target<'a> {
    pub path: &'a Path,
    /// Keep any directory handles backing this path alive through the last
    /// writer or verifier, even if the caller drops the download future.
    pub directory: Option<Arc<dyn Send + Sync>>,
    pub check: Option<CheckDigest>,
}

/// Start flushing large dirty ranges while the network still has work.
/// The helper never seeks or publishes. At most one extra handle is alive,
/// and all error/cancellation paths join it before releasing the checkpoint.
#[derive(Default)]
struct FlushAhead {
    worker: Option<thread::JoinHandle<std::io::Result<Duration>>>,
    dirty: u64,
    count: usize,
    elapsed: Duration,
}

impl FlushAhead {
    fn record(&mut self, file: &File, written: u64, left: u64) -> Result<(), &'static str> {
        self.dirty += written;
        if self.dirty < FLUSH_INTERVAL
            || left < FLUSH_INTERVAL / 4
            || self.worker.as_ref().is_some_and(|task| !task.is_finished())
        {
            return Ok(());
        }
        self.finish()?;
        self.dirty = 0;
        // This is opportunistic. A resource shortage still leaves sync_all
        // at the end in charge of durability.
        let Ok(handle) = file.try_clone() else {
            return Ok(());
        };
        self.worker = thread::Builder::new()
            .name("tdl-flush".into())
            .spawn(move || {
                let start = Instant::now();
                handle.sync_data()?;
                Ok(start.elapsed())
            })
            .ok();
        Ok(())
    }

    fn finish(&mut self) -> Result<(), &'static str> {
        if let Some(task) = self.worker.take() {
            self.elapsed += task
                .join()
                .map_err(|_| "flush_thread")?
                .map_err(|_| "sync")?;
            self.count += 1;
        }
        Ok(())
    }
}

impl Drop for FlushAhead {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

// An active download still rejects competing writers. Only a cancelled one's
// successor waits for its disk queue and file locks, without blocking Tokio.
enum Owner {
    Active,
    Draining(watch::Receiver<()>),
}
static WRITERS: LazyLock<Mutex<HashMap<PathBuf, Owner>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

struct Checkpoint {
    path: PathBuf,
    _directory: Option<Arc<dyn Send + Sync>>,
    released: watch::Sender<()>,
    cancelled: AtomicBool,
}

fn writer_key(path: &Path) -> PathBuf {
    let path = std::path::absolute(path).unwrap_or_else(|_| path.to_owned());
    #[cfg(target_os = "linux")]
    let path = path
        .parent()
        .and_then(|p| p.canonicalize().ok())
        .and_then(|p| Some(p.join(path.file_name()?)))
        .unwrap_or(path);
    #[cfg(windows)]
    let path = PathBuf::from(path.to_string_lossy().replace('/', "\\").to_lowercase());
    path
}

impl Checkpoint {
    async fn claim(
        path: &Path,
        directory: Option<Arc<dyn Send + Sync>>,
    ) -> Result<Arc<Self>, &'static str> {
        let normalized = writer_key(path);
        let path = normalized.as_path();
        loop {
            let mut released = {
                let mut writers = WRITERS.lock().unwrap();
                match writers.get(path) {
                    Some(Owner::Active) => return Err("download_busy"),
                    Some(Owner::Draining(wait)) => wait.clone(),
                    None => {
                        writers.insert(path.to_owned(), Owner::Active);
                        return Ok(Arc::new(Self {
                            path: path.to_owned(),
                            _directory: directory,
                            released: watch::channel(()).0,
                            cancelled: AtomicBool::new(false),
                        }));
                    }
                }
            };
            // The last owner closes the channel after removing the entry.
            let _ = released.changed().await;
        }
    }
}

impl Drop for Checkpoint {
    fn drop(&mut self) {
        WRITERS.lock().unwrap().remove(&self.path);
    }
}

// The worker never publishes a file. Drop the channels (including any
// buffered Synced file handle) before releasing our share of the checkpoint.
struct Writer {
    work: SyncSender<Part>,
    updates: mpsc::Receiver<Update>,
    checkpoint: Arc<Checkpoint>,
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.checkpoint.cancelled.store(true, Ordering::Release);
        self.updates.close();
        let mut writers = WRITERS.lock().unwrap();
        *writers.get_mut(&self.checkpoint.path).unwrap() =
            Owner::Draining(self.checkpoint.released.subscribe());
    }
}

/// Before exiting a worker process, let already cancelled transfers finish
/// accepted writes. Live downloads are independent and are never cancelled here.
#[cfg(test)]
async fn drain_cancelled() {
    let draining: Vec<_> = WRITERS
        .lock()
        .unwrap()
        .values()
        .filter_map(|owner| match owner {
            Owner::Active => None,
            Owner::Draining(wait) => Some(wait.clone()),
        })
        .collect();
    for mut released in draining {
        let _ = released.changed().await;
    }
}

/// Await only this output's already-cancelled writer and verifier.
pub async fn drain_output(path: &Path) {
    let norm = writer_key(path);
    let path = norm.as_path();
    let wait = match WRITERS.lock().unwrap().get(path) {
        Some(Owner::Draining(rx)) => Some(rx.clone()),
        _ => None,
    };
    if let Some(mut rx) = wait {
        let _ = rx.changed().await;
    }
}

fn paths(dest: &Path, identity: &str, size: u64, block: u64) -> (PathBuf, PathBuf) {
    let mut key = Sha256::new();
    // v2 has already bound the canonical path (including Windows case
    // folding) to its receipt key. Preserve legacy checkpoint names verbatim.
    if !identity.starts_with("tmd-v2:") {
        key.update(dest.as_os_str().as_encoded_bytes());
    }
    key.update([0]);
    key.update(identity.as_bytes());
    key.update(size.to_le_bytes());
    key.update(block.to_le_bytes());
    let stem = format!(".tdl-{:x}", key.finalize());
    (
        dest.with_file_name(format!("{stem}.part")),
        dest.with_file_name(format!("{stem}.sha256.part")),
    )
}

/// Find an old v2 checkpoint before resolving any media or choosing offsets.
/// No data is trusted until recover() verifies its bitmap and digests.
pub fn checkpoint_block(
    dest: &Path,
    identity: &str,
    size: u64,
    preferred: usize,
) -> crate::Result<usize> {
    let mut found = None;
    for block in PART_SIZES {
        let (data, hashes) = paths(dest, identity, size, block as u64);
        let mut present = false;
        for path in [data, hashes] {
            match fs::symlink_metadata(path) {
                Ok(m) if m.is_file() && !m.is_symlink() => present = true,
                Err(e) if e.kind() == ErrorKind::NotFound => (),
                _ => return Err("unsafe_partial"),
            }
        }
        if present && found.replace(block).is_some() {
            return Err("checkpoint_conflict");
        }
    }
    Ok(found.unwrap_or(preferred))
}

/// Used solely to identify a stranded pre-0.3 output alias.
pub fn checkpoint_data(dest: &Path, identity: &str, size: u64, block: usize) -> PathBuf {
    paths(dest, identity, size, block as u64).0
}

fn open_partial(path: &Path) -> Result<File, &'static str> {
    if path.is_symlink() {
        return Err("unsafe_partial");
    }
    let mut options = OpenOptions::new();
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            DELETE, FILE_FLAG_OPEN_REPARSE_POINT, FILE_GENERIC_READ, FILE_GENERIC_WRITE,
            FILE_SHARE_READ,
        };
        options
            .access_mode(FILE_GENERIC_READ | FILE_GENERIC_WRITE | DELETE)
            .share_mode(FILE_SHARE_READ)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .mode(0o600);
    }
    let handle = options
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .map_err(|_| "open_partial")?;
    check_partial(&handle, path)?;
    Ok(handle)
}

#[cfg(windows)]
pub fn final_path(file: &File) -> Result<PathBuf, &'static str> {
    use std::{
        ffi::OsString,
        os::windows::{ffi::OsStringExt, io::AsRawHandle},
    };
    use windows_sys::Win32::Storage::FileSystem::GetFinalPathNameByHandleW;
    let mut buf = vec![0u16; 32768];
    // SAFETY: the file handle is live and the output buffer is the advertised length.
    let len = unsafe {
        GetFinalPathNameByHandleW(file.as_raw_handle(), buf.as_mut_ptr(), buf.len() as u32, 0)
    } as usize;
    if len == 0 || len >= buf.len() {
        return Err("unsafe_path");
    }
    Ok(OsString::from_wide(&buf[..len]).into())
}

#[cfg(windows)]
fn check_partial(file: &File, path: &Path) -> Result<(), &'static str> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_REPARSE_POINT, GetFileInformationByHandle,
    };

    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: file owns a live handle and info is writable for the entire call.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err("stat_partial");
    }
    let parent =
        fs::canonicalize(path.parent().ok_or("unsafe_partial")?).map_err(|_| "unsafe_partial")?;
    if info.nNumberOfLinks != 1
        || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
        || final_path(file)?.parent() != Some(parent.as_path())
    {
        return Err("unsafe_partial");
    }
    Ok(())
}

fn part_len(size: u64, offset: u64, block: u64) -> usize {
    (size - offset).min(block) as usize
}

/// Verify the on-disk data on restart. Torn writes, missing hashes and holes
/// become ordinary outstanding requests. No per-part fsync is necessary.
fn recover(
    file: &mut File,
    hashes: &mut File,
    size: u64,
    block: u64,
    updates: &mpsc::Sender<Update>,
) -> std::io::Result<(Vec<u64>, u64)> {
    let parts = size.div_ceil(block);
    let length = file.metadata()?.len();
    if length > size {
        file.set_len(size)?;
    }
    let mut slots = vec![0; (parts * HASH) as usize];
    hashes.set_len(parts * HASH)?;
    hashes.read_exact(&mut slots)?;
    let mut missing = Vec::new();
    let mut verified = 0;
    let mut buf = vec![0; block as usize];
    for (index, hash) in slots.chunks_exact(HASH as usize).enumerate() {
        if updates.is_closed() {
            return Err(ErrorKind::Interrupted.into());
        }
        let offset = index as u64 * block;
        let part = &mut buf[..part_len(size, offset, block)];
        if hash != [0; 32] && offset + part.len() as u64 <= length {
            file.seek(SeekFrom::Start(offset))?;
            file.read_exact(part)?;
            if &Sha256::digest(&*part)[..] == hash {
                verified += part.len() as u64;
                continue;
            }
        }
        missing.push(offset);
    }
    Ok((missing, verified))
}

fn write_parts(
    destination: &Path,
    paths: &(PathBuf, PathBuf),
    size: u64,
    block: u64,
    work: &Receiver<Part>,
    updates: &mpsc::Sender<Update>,
) -> Result<SyncedFile, &'static str> {
    let plan_start = Instant::now();
    if destination.try_exists().map_err(|_| "output_path")? {
        return Err("output_exists");
    }
    let parent = destination.parent().ok_or("output_path")?;
    fs::create_dir_all(parent).map_err(|_| "output_dir")?;
    let mut file = open_partial(&paths.0)?;
    file.try_lock().map_err(|_| "download_busy")?;
    let mut hashes = open_partial(&paths.1)?;
    hashes.try_lock().map_err(|_| "download_busy")?;
    // A crash between publication and cleanup can leave a partial linked to a
    // finished file that has since moved. Even recover() may truncate either file.

    let (missing, mut verified) =
        recover(&mut file, &mut hashes, size, block, updates).map_err(|_| "read_checkpoint")?;
    let plan = plan_start.elapsed();
    let mut flush = FlushAhead::default();
    updates
        .blocking_send(Ok(Written::Plan(missing, verified)))
        .map_err(|_| "interrupted")?;
    while verified < size {
        let (offset, bytes) = work.recv().map_err(|_| "interrupted")?;
        file.seek(SeekFrom::Start(offset))
            .and_then(|_| file.write_all(&bytes))
            .map_err(|_| "write_part")?;
        hashes
            .seek(SeekFrom::Start(offset / block * HASH))
            .and_then(|_| hashes.write_all(&Sha256::digest(&bytes)))
            .map_err(|_| "write_checkpoint")?;
        verified += bytes.len() as u64;
        flush.record(&file, bytes.len() as u64, size.saturating_sub(verified))?;
        drop(bytes);
        if verified < size {
            // Drain already accepted parts even if a later network read failed.
            let _ = updates.blocking_send(Ok(Written::Progress(verified)));
        }
    }
    if verified != size || file.metadata().map_err(|_| "stat")?.len() != size {
        return Err("size_mismatch");
    }
    if updates.is_closed() {
        return Err("interrupted");
    }
    let sync_start = Instant::now();
    flush.finish()?;
    file.sync_all().map_err(|_| "sync")?;
    Ok(SyncedFile {
        file,
        hashes,
        plan,
        sync: sync_start.elapsed(),
        early_flushes: flush.count,
        early_flush: flush.elapsed,
    })
}

impl Writer {
    async fn start(
        destination: PathBuf,
        directory: Option<Arc<dyn Send + Sync>>,
        paths: (PathBuf, PathBuf),
        identity: &str,
        size: u64,
        block: u64,
        depth: usize,
    ) -> Result<Self, &'static str> {
        // Writers using different part sizes or media versions have
        // distinct checkpoints, but only one can publish this destination.
        let checkpoint = Checkpoint::claim(&destination, directory).await?;
        // The initial probe happened before the metadata RPC. A cancelled
        // predecessor may have finished draining a different block size.
        if identity.starts_with("tmd-v2:")
            && checkpoint_block(&destination, identity, size, block as usize)? != block as usize
        {
            return Err("checkpoint_conflict");
        }
        Self::spawn(checkpoint, depth, move |parts, events| {
            write_parts(&destination, &paths, size, block, parts, events)
        })
    }

    fn spawn(
        checkpoint: Arc<Checkpoint>,
        depth: usize,
        run: impl FnOnce(&Receiver<Part>, &mpsc::Sender<Update>) -> Result<SyncedFile, &'static str>
        + Send
        + 'static,
    ) -> Result<Self, &'static str> {
        let (work, parts) = sync_channel(depth);
        let (events, updates) = mpsc::channel(depth);
        let worker = checkpoint.clone();
        thread::Builder::new()
            .name("tdl-disk".into())
            .spawn(move || {
                let result = run(&parts, &events);
                let _ = events.blocking_send(result.map(Written::Synced));
                drop(events);
                drop(worker);
            })
            .map_err(|_| "writer_start")?;
        Ok(Self {
            work,
            updates,
            checkpoint,
        })
    }

    async fn next(&mut self) -> Update {
        self.updates.recv().await.ok_or("writer_stopped")?
    }

    async fn drain(self) {
        let mut released = self.checkpoint.released.subscribe();
        drop(self);
        let _ = released.changed().await;
    }
}

/// Download using the original 512 KiB checkpoint format.
#[cfg(test)]
async fn download<F, Fut, P>(
    destination: &Path,
    identity: &str,
    size: u64,
    workers: usize,
    fetch: F,
    progress: P,
) -> Result<(), &'static str>
where
    F: Fn(u64, usize) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, &'static str>>,
    P: FnMut(u64, u64),
{
    download_with_part(
        destination,
        identity,
        size,
        workers,
        PART_SIZE,
        fetch,
        progress,
    )
    .await
}

/// Part sizes are in bytes. Each size has an independent checkpoint.
/// The identity must identify an immutable Telegram media object across
/// file-reference renewals. Dropping this future also drops all pending reads.
#[cfg(test)]
async fn download_with_part<F, Fut, P>(
    destination: &Path,
    identity: &str,
    size: u64,
    workers: usize,
    part_size: usize,
    fetch: F,
    progress: P,
) -> Result<(), &'static str>
where
    F: Fn(u64, usize) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, &'static str>>,
    P: FnMut(u64, u64),
{
    download_with_part_timed(
        destination,
        identity,
        size,
        workers,
        part_size,
        fetch,
        progress,
    )
    .await
    .map(|_| ())
}

/// The same transfer, with durations for the three disk phases measured separately.
#[cfg(test)]
async fn download_with_part_timed<F, Fut, P>(
    destination: &Path,
    identity: &str,
    size: u64,
    workers: usize,
    part_size: usize,
    fetch: F,
    progress: P,
) -> Result<DiskTimings, &'static str>
where
    F: Fn(u64, usize) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, &'static str>>,
    P: FnMut(u64, u64),
{
    download_to(
        Target {
            path: destination,
            directory: None,
            check: None,
        },
        identity,
        size,
        workers,
        part_size,
        fetch,
        progress,
    )
    .await
}

/// A failed digest check leaves a resumable checkpoint and no published file.
pub async fn download_to<F, Fut, P>(
    target: Target<'_>,
    identity: &str,
    size: u64,
    workers: usize,
    part_size: usize,
    fetch: F,
    mut progress: P,
) -> Result<DiskTimings, &'static str>
where
    F: Fn(u64, usize) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, &'static str>>,
    P: FnMut(u64, u64),
{
    let destination = target.path;
    let block = part_size as u64;
    if !PART_SIZES.contains(&part_size)
        || size == 0
        || size.div_ceil(block) > 65536
        || identity.is_empty()
        || !(1..=128).contains(&workers)
    {
        return Err("invalid_download");
    }
    let partials = paths(destination, identity, size, block);
    let queue_limit = write_depth(workers, part_size);
    let mut writer = Writer::start(
        destination.to_owned(),
        target.directory,
        partials.clone(),
        identity,
        size,
        block,
        queue_limit,
    )
    .await?;
    let Written::Plan(missing, mut submitted) = writer.next().await? else {
        return Err("writer_protocol");
    };
    if submitted > 0 && submitted < size {
        progress(submitted, size);
    }
    let mut queue_blocked = Duration::ZERO;
    let mut queue_peak = 0;
    let result = async {
        let mut pending = stream::iter(missing)
            .map(|offset| {
                let len = part_len(size, offset, block);
                let request = fetch(offset, len);
                async move { (offset, len, request.await) }
            })
            .buffer_unordered(workers);
        let mut queued = 0;
        loop {
            let blocked = (queued == queue_limit && submitted < size).then(Instant::now);
            tokio::select! {
                biased;
                update = writer.next() => match update? {
                    Written::Progress(done) => {
                        if let Some(since) = blocked {
                            queue_blocked += since.elapsed();
                        }
                        queued -= 1;
                        progress(done, size);
                    }
                    Written::Synced(file) => break Ok(file),
                    Written::Plan(..) => return Err("writer_protocol"),
                },
                item = pending.next(), if submitted < size && queued < queue_limit => {
                    let (offset, len, part) = item.ok_or("size_mismatch")?;
                    let bytes = part?;
                    if bytes.len() != len {
                        return Err("part_length");
                    }
                    // Count a credit until the write is acknowledged. A full disk
                    // queue must never block the network thread on a synchronous send.
                    match writer.work.try_send((offset, bytes)) {
                        Ok(()) => {
                            submitted += len as u64;
                            queued += 1;
                            queue_peak = queue_peak.max(queued);
                        }
                        // The worker has already sent its error. Read it above.
                        Err(TrySendError::Disconnected(_)) => submitted = size,
                        Err(TrySendError::Full(_)) => return Err("writer_protocol"),
                    }
                }
            }
        }
    }
    .await;
    let SyncedFile {
        file,
        hashes,
        plan,
        sync,
        early_flushes,
        early_flush,
    } = match result {
        Ok(file) => file,
        Err(error) => {
            // Pending reads have been cancelled. Finish accepted writes before
            // reporting the error, even when the caller exits immediately.
            writer.drain().await;
            return Err(error);
        }
    };
    let (file, verified_sha256, verification) = if let Some(check) = target.check {
        let checkpoint = writer.checkpoint.clone();
        tokio::task::spawn_blocking(move || {
            // Keep the checkpoint and the file lock until the blocking read
            // ends, including if a host cancels the outer future.
            let checkpoint_guard = checkpoint;
            let start = Instant::now();
            let mut file = file;
            let mut hash = Sha256::new();
            file.rewind().map_err(|_| "read_result")?;
            let mut read = 0u64;
            let mut buf = vec![0; 256 * 1024];
            loop {
                if checkpoint_guard.cancelled.load(Ordering::Acquire) {
                    return Err("cancelled");
                }
                let n = file.read(&mut buf).map_err(|_| "read_result")?;
                if n == 0 {
                    break;
                }
                read += n as u64;
                hash.update(&buf[..n]);
            }
            if read != size {
                return Err("size_mismatch");
            }
            let digest = hash.finalize().into();
            if checkpoint_guard.cancelled.load(Ordering::Acquire) {
                return Err("cancelled");
            }
            check(digest)?;
            Ok((file, Some(digest), start.elapsed()))
        })
        .await
        .map_err(|_| "read_result")??
    } else {
        (file, None, Duration::ZERO)
    };
    let publish_start = Instant::now();
    #[cfg(windows)]
    let cleanup_pending = {
        check_partial(&file, &partials.0)?;
        publish::rename(&file, destination)?;
        check_partial(&hashes, &partials.1).is_err() || unlink_open(&hashes).is_err()
    };
    #[cfg(unix)]
    let cleanup_pending = {
        publish_download(&file, &partials.0, destination)?;
        unlink_unix(&hashes, &partials.1).is_err()
    };
    let published_identity = verified_sha256.and_then(|_| file_identity(&file));
    drop((file, hashes));
    let publish = publish_start.elapsed();
    progress(size, size);
    Ok(DiskTimings {
        cleanup_pending,
        plan,
        sync,
        publish,
        queue_blocked,
        queue_peak,
        queue_limit,
        early_flushes,
        early_flush,
        verified_sha256,
        published_identity,
        verification,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::Cell,
        future::{pending, ready},
        sync::atomic::{AtomicUsize, Ordering},
    };

    const ID: &str = "document:123";
    const BLOCK: u64 = PART_SIZE as u64;
    const SIZE: u64 = 2 * BLOCK + 7;
    struct Sample(PathBuf);

    impl Sample {
        fn new() -> Self {
            static SEQ: AtomicUsize = AtomicUsize::new(0);
            let id = SEQ.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!("tdl-test-{}-{id}", std::process::id()));
            fs::create_dir(&path).unwrap();
            Self(path.join("video"))
        }
    }

    impl Drop for Sample {
        fn drop(&mut self) {
            for part_size in PART_SIZES {
                let (data, hashes) = paths(&self.0, ID, SIZE, part_size as u64);
                let _ = fs::remove_file(data);
                let _ = fs::remove_file(hashes);
            }
            let _ = fs::remove_file(&self.0);
            let _ = fs::remove_dir(self.0.parent().unwrap());
        }
    }

    fn part(offset: u64, len: usize) -> Vec<u8> {
        vec![(offset / BLOCK) as u8 + 1; len]
    }

    #[tokio::test]
    async fn early_flush_never_moves_the_cursor_or_publishes_unfinished_data() {
        let Sample(ref path) = Sample::new();
        let size = FLUSH_INTERVAL + (6 << 20) + 7;
        let mut last = 0;
        let timing = download_with_part_timed(
            path,
            ID,
            size,
            8,
            PART_SIZE,
            |offset, len| ready(Ok(part(offset, len))),
            |done, total| {
                assert!(last < done && done <= total);
                assert_eq!(path.exists(), done == total);
                last = done;
            },
        )
        .await
        .unwrap();
        assert_eq!(last, size);
        assert_eq!(timing.early_flushes, 1);
        for (i, bytes) in fs::read(path).unwrap().chunks(PART_SIZE).enumerate() {
            assert_eq!(bytes, part(i as u64 * BLOCK, bytes.len()));
        }
    }

    #[tokio::test]
    async fn disk_timing_excludes_fetch_and_keeps_publication_before_completion() {
        let Sample(ref path) = Sample::new();
        let payload = b"payload";
        let size = payload.len() as u64;
        let fetch_time = &Cell::new(Duration::ZERO);
        let mut complete = false;
        let started = Instant::now();
        let timing = download_with_part_timed(
            path,
            ID,
            size,
            1,
            PART_SIZE,
            |offset, len| async move {
                assert_eq!((offset, len), (0, payload.len()));
                let started = Instant::now();
                tokio::time::sleep(Duration::from_millis(20)).await;
                fetch_time.set(started.elapsed());
                Ok(payload.to_vec())
            },
            |done, total| {
                assert_eq!((done, total), (size, size));
                assert_eq!(fs::read(path).unwrap(), payload);
                complete = true;
            },
        )
        .await
        .unwrap();
        assert!(complete);
        assert_eq!(timing.queue_peak, 1);
        assert_eq!(timing.queue_blocked, Duration::ZERO);
        assert!(timing.plan + timing.sync + timing.publish + fetch_time.get() <= started.elapsed());
        let (data, hashes) = paths(path, ID, size, BLOCK);
        assert!(!data.exists() && !hashes.exists());
    }

    #[tokio::test]
    async fn smaller_parts_resume_only_the_rejected_tail() {
        for part_size in [128 << 10, 256 << 10] {
            let Sample(ref path) = Sample::new();
            let block = part_size as u64;
            let tail = SIZE - 7;
            let result = download_with_part(
                path,
                ID,
                SIZE,
                1,
                part_size,
                |offset, len| {
                    assert_eq!(offset % block, 0);
                    assert_eq!(len, if offset == tail { 7 } else { part_size });
                    let bytes = vec![(offset / block) as u8; len + usize::from(offset == tail)];
                    ready(Ok(bytes))
                },
                |_, _| {},
            )
            .await;
            assert_eq!(result, Err("part_length"));
            assert!(!path.exists());
            let (_, hashes) = paths(path, ID, SIZE, block);
            assert_eq!(
                fs::metadata(hashes).unwrap().len(),
                SIZE.div_ceil(block) * HASH
            );
            let mut progress = Vec::new();
            download_with_part(
                path,
                ID,
                SIZE,
                128,
                part_size,
                |offset, len| {
                    assert_eq!((offset, len), (tail, 7));
                    ready(Ok(vec![(offset / block) as u8; len]))
                },
                |done, _| progress.push(done),
            )
            .await
            .unwrap();
            assert_eq!(progress, [tail, SIZE]);
            let bytes = fs::read(path).unwrap();
            assert_eq!(bytes.len() as u64, SIZE);
            for (index, chunk) in bytes.chunks(part_size).enumerate() {
                assert!(chunk.iter().all(|&byte| byte == index as u8));
            }
        }
    }

    #[tokio::test]
    async fn smallest_parts_index_four_gib_without_fetching_the_file() {
        let Sample(ref path) = Sample::new();
        let size = 4_u64 << 30;
        let part_size = 128 << 10;
        let result = download_with_part(
            path,
            ID,
            size,
            128,
            part_size,
            |_, _| ready(Err("interrupted")),
            |_, _| {},
        )
        .await;
        assert_eq!(result, Err("interrupted"));
        let (data, hashes) = paths(path, ID, size, part_size as u64);
        assert_eq!(fs::metadata(&hashes).unwrap().len(), 32_768 * HASH);
        assert_eq!(fs::metadata(&data).unwrap().len(), 0);
        fs::remove_file(data).unwrap();
        fs::remove_file(hashes).unwrap();
    }

    #[tokio::test]
    async fn unsupported_parts_and_worker_counts_fail_before_io() {
        let Sample(ref path) = Sample::new();
        for (workers, part_size) in [(0, PART_SIZE), (129, PART_SIZE), (1, 0), (1, 384 << 10)] {
            let result = download_with_part(
                path,
                ID,
                SIZE,
                workers,
                part_size,
                |_, _| ready(Err("unexpected_request")),
                |_, _| {},
            )
            .await;
            assert_eq!(result, Err("invalid_download"));
        }
        assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn concurrent_out_of_order_reads_are_bounded_and_published_once() {
        let Sample(ref path) = Sample::new();
        let active = &Cell::new(0);
        let peak = &Cell::new(0);
        let mut progress = Vec::new();
        download(
            path,
            ID,
            SIZE,
            2,
            |offset, len| async move {
                active.set(active.get() + 1);
                peak.set(peak.get().max(active.get()));
                if offset == 0 {
                    tokio::task::yield_now().await;
                }
                active.set(active.get() - 1);
                Ok(part(offset, len))
            },
            |done, total| {
                assert_eq!(path.exists(), done == total);
                progress.push(done);
            },
        )
        .await
        .unwrap();
        assert_eq!(peak.get(), 2);
        assert_eq!(progress.last(), Some(&SIZE));
        assert!(progress.windows(2).all(|w| w[0] < w[1]));
        let bytes = fs::read(path).unwrap();
        for (i, chunk) in bytes.chunks(PART_SIZE).enumerate() {
            assert_eq!(chunk, part(i as u64 * BLOCK, chunk.len()));
        }
        let (data, hashes) = paths(path, ID, SIZE, BLOCK);
        assert!(!data.exists() && !hashes.exists());
    }

    #[tokio::test]
    async fn cancelled_sparse_download_repairs_holes_and_corruption() {
        let Sample(ref path) = Sample::new();
        {
            let written = tokio::sync::Notify::new();
            let interrupted = download(
                path,
                ID,
                SIZE,
                3,
                |offset, len| async move {
                    if offset == 0 {
                        pending::<()>().await;
                    }
                    Ok(part(offset, len))
                },
                |done, _| {
                    if done == SIZE - BLOCK {
                        written.notify_one();
                    }
                },
            );
            tokio::select! {
                result = interrupted => panic!("expected a pending read, got {result:?}"),
                _ = written.notified() => {}
            }
        }
        assert!(!path.exists());
        let (data, _) = paths(path, ID, SIZE, BLOCK);
        // Wait for cancellation to release the OS lock before simulating damage.
        let checkpoint = Checkpoint::claim(path, None).await.unwrap();
        // The last chunk arrived first, so length alone would report 100%.
        assert_eq!(fs::metadata(&data).unwrap().len(), SIZE);
        let mut file = OpenOptions::new().write(true).open(data).unwrap();
        file.seek(SeekFrom::End(-1)).unwrap();
        file.write_all(&[99]).unwrap();
        drop(file);
        drop(checkpoint);
        let mut progress = Vec::new();
        download(
            path,
            ID,
            SIZE,
            2,
            |offset, len| {
                assert_ne!(offset, BLOCK, "intact middle part must be reused");
                ready(Ok(part(offset, len)))
            },
            |done, _| progress.push(done),
        )
        .await
        .unwrap();
        assert_eq!(progress[0], BLOCK);
        let bytes = fs::read(path).unwrap();
        assert_eq!(
            (bytes[0], bytes[PART_SIZE], bytes[SIZE as usize - 1]),
            (1, 2, 3)
        );
    }

    #[tokio::test]
    async fn blocked_disk_worker_leaves_single_thread_runtime_free_to_tick() {
        use std::time::Duration;
        let Sample(ref path) = Sample::new();
        let checkpoint = Checkpoint::claim(path, None).await.unwrap();
        let (release, gate) = sync_channel(1);
        let mut writer = Writer::spawn(checkpoint, MIN_WRITE_DEPTH, move |_, updates| {
            updates
                .blocking_send(Ok(Written::Plan(vec![0], 0)))
                .unwrap();
            // Simulate disk latency until the network thread handles a timer.
            gate.recv_timeout(Duration::from_secs(3))
                .map_err(|_| "timer_starved")?;
            Err("simulated_disk_failure")
        })
        .unwrap();
        assert!(matches!(writer.next().await, Ok(Written::Plan(..))));
        let tick = async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            release.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(writer.next(), tick);
        assert!(matches!(result, Err("simulated_disk_failure")));
    }

    #[tokio::test]
    async fn cancelled_writer_frees_runtime_while_retry_waits_for_file_lock() {
        use std::time::Duration;
        let Sample(ref path) = Sample::new();
        let partials = paths(path, ID, SIZE, BLOCK);
        let directory = Arc::new(());
        let held = Arc::downgrade(&directory);
        let checkpoint = Checkpoint::claim(path, Some(directory)).await.unwrap();
        let (release, gate) = sync_channel(1);
        let (synced, locked) = tokio::sync::oneshot::channel();
        let dest = path.to_owned();
        let files = partials.clone();
        let mut writer = Writer::spawn(checkpoint, MIN_WRITE_DEPTH, move |parts, updates| {
            let file = write_parts(&dest, &files, SIZE, BLOCK, parts, updates)?;
            synced.send(()).unwrap();
            // Simulate a slow final flush, with the checkpoint still locked.
            gate.recv_timeout(Duration::from_secs(3))
                .map_err(|_| "timer_starved")?;
            Ok(file)
        })
        .unwrap();
        let Written::Plan(missing, 0) = writer.next().await.unwrap() else {
            panic!("unexpected checkpoint");
        };
        for offset in missing {
            let bytes = part(offset, part_len(SIZE, offset, BLOCK));
            writer.work.try_send((offset, bytes)).unwrap();
        }
        locked.await.unwrap();
        assert!(matches!(
            Writer::start(
                path.clone(),
                None,
                partials.clone(),
                ID,
                SIZE,
                BLOCK,
                MIN_WRITE_DEPTH
            )
            .await,
            Err("download_busy")
        ));
        assert!(matches!(
            Writer::start(
                path.clone(),
                None,
                paths(path, ID, SIZE, BLOCK / 2),
                ID,
                SIZE,
                BLOCK / 2,
                MIN_WRITE_DEPTH
            )
            .await,
            Err("download_busy")
        ));
        drop(writer);
        assert!(
            held.upgrade().is_some(),
            "directory closed during disk flush"
        );
        let shutdown = drain_cancelled();
        tokio::pin!(shutdown);
        let retry = download(
            path,
            ID,
            SIZE,
            1,
            |_, _| ready(Err("unexpected_fetch")),
            |_, _| {},
        );
        tokio::pin!(retry);
        tokio::select! {
            biased;
            _ = &mut shutdown => panic!("shutdown left accepted writes in progress"),
            result = &mut retry => panic!("reopened a locked checkpoint: {result:?}"),
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }
        assert!(!path.exists());
        release
            .send(())
            .expect("writer cancellation blocked the timer");
        shutdown.await;
        assert!(held.upgrade().is_none(), "leaked directory after drain");
        retry.await.unwrap();
        assert!(path.exists());
    }

    #[tokio::test]
    async fn failed_read_drains_accepted_parts_before_returning() {
        let Sample(ref path) = Sample::new();
        let result = download(
            path,
            ID,
            SIZE,
            1,
            |offset, len| {
                ready(if offset == 0 {
                    Ok(part(offset, len))
                } else {
                    Err("network")
                })
            },
            |_, _| {},
        )
        .await;
        assert_eq!(result, Err("network"));
        let (data, hashes) = paths(path, ID, SIZE, BLOCK);
        let expected = part(0, PART_SIZE);
        assert_eq!(fs::read(&data).unwrap(), expected);
        assert_eq!(
            &fs::read(hashes).unwrap()[..HASH as usize],
            &Sha256::digest(expected)[..]
        );
        assert!(!WRITERS.lock().unwrap().contains_key(&writer_key(path)));
    }

    #[test]
    fn writer_absorbs_bursts_without_exceeding_four_mib() {
        assert_eq!(write_depth(64, 128 << 10), 32);
        assert_eq!(write_depth(16, 256 << 10), 8);
        assert_eq!(write_depth(64, 256 << 10), 16);
        for part in PART_SIZES {
            for workers in 1..=128 {
                let limit = write_depth(workers, part);
                assert!(limit >= MIN_WRITE_DEPTH);
                assert!(limit * part <= WRITE_BYTES);
            }
        }
    }

    #[tokio::test]
    async fn disk_progress_is_bounded_and_only_acknowledges_completed_writes() {
        for workers in [1, 64] {
            check_disk_progress(workers).await;
        }
    }

    async fn check_disk_progress(workers: usize) {
        let Sample(ref path) = Sample::new();
        let block = 128 << 10;
        let limit = write_depth(workers, block);
        let size = (limit * 3 * block) as u64;
        let fetched = Cell::new(0);
        let saved = Cell::new(0);
        let before = Instant::now();
        let timing = download_with_part_timed(
            path,
            ID,
            size,
            workers,
            block,
            |offset, len| {
                // buffer_unordered constructs workers futures eagerly. Count
                // actual completions, not future construction.
                let (fetched, saved) = (&fetched, &saved);
                async move {
                    let count = fetched.get() + 1;
                    fetched.set(count);
                    assert!(count - saved.get() <= limit);
                    Ok(part(offset, len))
                }
            },
            |bytes, total| {
                assert_eq!(bytes, (saved.get() + 1) as u64 * block as u64);
                assert_eq!(path.exists(), bytes == total);
                saved.set(saved.get() + 1);
            },
        )
        .await
        .unwrap();
        assert_eq!(timing.queue_limit, limit);
        assert!((1..=limit).contains(&timing.queue_peak));
        assert!(timing.queue_blocked <= before.elapsed());
        if !timing.queue_blocked.is_zero() {
            assert_eq!(timing.queue_peak, limit);
        }
        assert_eq!(fetched.get(), limit * 3);
        assert_eq!(saved.get(), limit * 3);
        assert_eq!(fs::metadata(path).unwrap().len(), size);
    }

    #[tokio::test]
    async fn cancelled_after_drain_cannot_publish_and_complete_checkpoint_resumes() {
        let Sample(ref path) = Sample::new();
        let partials = paths(path, ID, SIZE, BLOCK);
        {
            let mut writer = Writer::start(
                path.clone(),
                None,
                partials.clone(),
                ID,
                SIZE,
                BLOCK,
                MIN_WRITE_DEPTH,
            )
            .await
            .unwrap();
            let Written::Plan(missing, 0) = writer.next().await.unwrap() else {
                panic!("unexpected checkpoint");
            };
            for offset in missing {
                let bytes = part(offset, part_len(SIZE, offset, BLOCK));
                writer.work.try_send((offset, bytes)).unwrap();
            }
            // The async owner goes away before accepting the synced handle.
        }
        assert!(!path.exists());
        let mut progress = vec![];
        download(
            path,
            ID,
            SIZE,
            1,
            |_, _| ready(Err("unexpected_fetch")),
            |done, _| progress.push(done),
        )
        .await
        .unwrap();
        assert_eq!(progress, [SIZE]);
        assert!(path.exists() && !partials.0.exists() && !partials.1.exists());
    }

    #[tokio::test]
    async fn failed_and_malformed_reads_never_publish() {
        let Sample(ref path) = Sample::new();
        for response in [Err("network"), Ok(vec![1]), Ok(vec![1; PART_SIZE + 1])] {
            let result =
                download(path, ID, SIZE, 1, |_, _| ready(response.clone()), |_, _| {}).await;
            assert_eq!(result, Err(response.err().unwrap_or("part_length")));
            assert!(!path.exists());
        }
    }

    #[tokio::test]
    async fn v2_reuses_the_old_block_and_refuses_ambiguous_checkpoints() {
        let Sample(ref path) = Sample::new();
        let identity = "tmd-v2:recovery";
        let old = 256usize << 10;
        let size = (old * 2 + 77) as u64;
        let (data, hashes) = paths(path, identity, size, old as u64);
        let (other, _) = paths(path, identity, size, PART_SIZE as u64);
        assert_eq!(
            checkpoint_block(path, identity, size, PART_SIZE),
            Ok(PART_SIZE)
        );
        let first = part(0, old);
        fs::write(&data, &first).unwrap();
        fs::write(&hashes, Sha256::digest(&first)).unwrap();
        fs::write(&other, b"x").unwrap();
        assert_eq!(
            checkpoint_block(path, identity, size, PART_SIZE),
            Err("checkpoint_conflict")
        );
        fs::remove_file(&other).unwrap();
        let found = checkpoint_block(path, identity, size, PART_SIZE).unwrap();
        assert_eq!(found, old);
        download_with_part(
            path,
            identity,
            size,
            2,
            found,
            |offset, len| {
                assert!(offset >= old as u64);
                ready(Ok(part(offset, len)))
            },
            |_, _| {},
        )
        .await
        .unwrap();
        assert_eq!(
            fs::read(path).unwrap(),
            [first, part(old as u64, old), part((2 * old) as u64, 77)].concat()
        );
        assert!(!data.exists() && !hashes.exists());
    }

    #[tokio::test]
    async fn stale_v2_plan_cannot_open_a_different_block_size() {
        let Sample(ref path) = Sample::new();
        let identity = "tmd-v2:stale";
        let old = paths(path, identity, SIZE, BLOCK / 2);
        assert_eq!(
            checkpoint_block(path, identity, SIZE, PART_SIZE).unwrap(),
            PART_SIZE
        );
        fs::write(&old.0, b"old").unwrap();
        let result = download(
            path,
            identity,
            SIZE,
            1,
            |_, _| ready(Err("unexpected_fetch")),
            |_, _| {},
        )
        .await;
        assert_eq!(result, Err("checkpoint_conflict"));
        assert_eq!(fs::read(&old.0).unwrap(), b"old");
        fs::remove_file(old.0).unwrap();
    }

    #[tokio::test]
    async fn cancellation_during_verification_holds_only_that_output() {
        let Sample(ref path) = Sample::new();
        let Sample(ref other) = Sample::new();
        let (release, gate) = std::sync::mpsc::channel();
        let (started, started_rx) = tokio::sync::oneshot::channel();
        let target = Target {
            path,
            directory: None,
            check: Some(Box::new(move |_| {
                started.send(()).unwrap();
                gate.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(())
            })),
        };
        let mut task = Box::pin(download_to(
            target,
            ID,
            SIZE,
            2,
            PART_SIZE,
            |off, len| ready(Ok(part(off, len))),
            |_, _| {},
        ));
        tokio::select! {
            result=&mut task=>panic!("verification should be blocked: {result:?}"),
            _=started_rx=>{}
        }
        drop(task);
        tokio::time::timeout(Duration::from_secs(1), drain_output(other))
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(10), drain_output(path))
                .await
                .is_err()
        );
        assert!(!path.exists());
        release.send(()).unwrap();
        drain_output(path).await;
        assert!(!path.exists());
        assert!(!WRITERS.lock().unwrap().contains_key(&writer_key(path)));
        download(
            path,
            ID,
            SIZE,
            1,
            |_, _| ready(Err("unexpected_fetch")),
            |_, _| {},
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn competing_output_is_never_overwritten() {
        let Sample(ref path) = Sample::new();
        let result = download(
            path,
            ID,
            SIZE,
            2,
            |offset, len| {
                if offset == 0 {
                    fs::write(path, b"existing").unwrap();
                }
                ready(Ok(part(offset, len)))
            },
            |_, _| {},
        )
        .await;
        assert_eq!(result, Err("output_exists"));
        assert_eq!(fs::read(path).unwrap(), b"existing");
    }

    #[tokio::test]
    async fn linked_partials_cannot_overwrite_a_moved_output() {
        for is_hash in [false, true] {
            let Sample(ref path) = Sample::new();
            let Sample(ref moved) = Sample::new();
            let (data, hashes) = paths(path, ID, SIZE, BLOCK);
            let partial = if is_hash { hashes } else { data };
            let original = vec![99; SIZE as usize];
            fs::write(&partial, &original).unwrap();
            fs::hard_link(&partial, path).unwrap();
            fs::rename(path, moved).unwrap();

            let result = download(
                path,
                ID,
                SIZE,
                2,
                |offset, len| ready(Ok(part(offset, len))),
                |_, _| {},
            )
            .await;
            assert_eq!(result, Err("unsafe_partial"));
            assert!(!path.exists());
            assert_eq!(fs::read(moved).unwrap(), original);
        }
    }
}
