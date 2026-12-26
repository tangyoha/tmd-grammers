//! Known-size document API. The caller owns only identity, authorization,
//! reference lookups, persistent waits and storage, never the file sessions.
use crate::{
    Engine, Error, MAX_PER_FILE, PART, Result,
    authorization::{Plan, Trust},
    cdn::{self, Cdn},
    expected,
    packet::{Answer, ReadPart},
    tl,
    wire::{Route, Zone},
};
use futures_util::future::try_join_all;
use grammers_crypto::AuthKey;
use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    sync::{Mutex, Semaphore, watch},
    time::sleep,
};

#[derive(Clone)]
pub struct Description {
    pub identity: String,
    pub total: u64,
    pub dc: i32,
    pub location: tl::enums::InputFileLocation,
    pub revision: u32,
}
pub struct Access {
    pub key: [u8; 256],
    pub version: u64,
    pub home: bool,
}
impl Access {
    fn plan(self, dc: i32, route: Route) -> Plan {
        let trust = Trust::Account {
            permanent: Arc::new(AuthKey::from_bytes(self.key)),
            dc,
            version: self.version,
        };
        Plan { route, trust }
    }
}

/// Document control plane. An implementation may borrow the IPC account.
/// No host future is spawned on the network runtime.
#[allow(async_fn_in_trait)]
pub trait Host {
    async fn config(&self) -> Result<Vec<tl::enums::DcOption>>;
    async fn access(&self, dc: i32, stale: Option<u64>) -> Result<Access>;
    async fn refresh(&self, revision: u32) -> Result<Description>;
    async fn cdn_keys(&self) -> Result<Vec<tl::enums::CdnPublicKey>>;
    async fn hashes(
        &self,
        source: i32,
        token: &[u8],
        offset: u64,
    ) -> Result<Vec<tl::enums::FileHash>>;
    async fn reupload(
        &self,
        source: i32,
        token: &[u8],
        request: &[u8],
    ) -> Result<Vec<tl::enums::FileHash>>;
}

#[derive(Clone)]
struct Version {
    doc: Description,
    source: Plan,
    auth_version: u64,
    home: bool,
    cdn: Option<Arc<Cdn>>,
    migrations: u8,
    imports: u8,
    refreshes: u8,
    redirects: u8,
}
enum Change {
    Redirect(tl::types::upload::FileCdnRedirect),
    Origin,
    Refresh,
    Move(i32),
    Import,
}

#[derive(Default)]
struct Recovery {
    reuploads: u8,
    servers: u8,
    keys: u8,
    links: u8,
}
impl Recovery {
    fn reupload(&mut self, token: &[u8]) -> Result<()> {
        if self.reuploads >= 3 || token.is_empty() || token.len() > 4096 {
            return Err(Error::Token);
        }
        self.reuploads += 1;
        Ok(())
    }
    fn retry(&mut self, e: Error) -> Result<Duration> {
        let (count, limit) = match e {
            Error::Server => (&mut self.servers, 7),
            Error::KeyExpired => (&mut self.keys, 2),
            Error::LinkClosed => (&mut self.links, 2),
            _ => return Err(e),
        };
        if *count >= limit {
            return Err(e);
        }
        let seconds = if e == Error::Server { 1 << *count } else { 0 };
        *count += 1;
        Ok(Duration::from_secs(seconds))
    }
}
pub struct File<'a, H: Host> {
    host: &'a H,
    engine: Engine,
    options: Vec<tl::enums::DcOption>,
    current: watch::Sender<Arc<Version>>,
    changing: Mutex<()>,
    owner: u64,
    priority: i32,
    total: u64,
    permits: Semaphore,
    retries: AtomicU32,
    fetched: AtomicU64,
}
impl<H: Host> Drop for File<'_, H> {
    fn drop(&mut self) {
        self.engine.hub.close(self.owner, None);
    }
}
impl Engine {
    /// Start one media handshake using an already confirmed authorization.
    /// This hint never calls the host, waits for a slot or submits a file RPC.
    pub fn prepare(&self, dc: i32, opts: &[tl::enums::DcOption], access: Access) -> bool {
        let Ok(route) = Route::choose(opts, Zone::Media(dc), &self.hub.net) else {
            return false;
        };
        self.hub.prepare(&access.plan(dc, route))
    }

    async fn source<H: Host>(
        &self,
        host: &H,
        dc: i32,
        opts: &[tl::enums::DcOption],
        stale: Option<u64>,
    ) -> Result<(Plan, u64, bool)> {
        let route = Route::choose(opts, Zone::Media(dc), &self.hub.net)?;
        self.hub.net.wait().await?;
        // Do not auto-retry authorization side effects. A server wait still
        // applies to the other workers belonging to this account.
        let access = host.access(dc, stale).await.map_err(|e| match e {
            Error::Limit(_) | Error::Wait(_) | Error::AuthorizationLost => self.hub.net.observed(e),
            _ => e,
        })?;
        let (version, home) = (access.version, access.home);
        Ok((access.plan(dc, route), version, home))
    }
    pub async fn open<'a, H: Host>(
        &self,
        host: &'a H,
        owner: u64,
        priority: i32,
        doc: Description,
    ) -> Result<File<'a, H>> {
        if doc.total == 0 || doc.total > i64::MAX as u64 || doc.identity.is_empty() {
            return Err(Error::InvalidFile);
        }
        let options = self.hub.net.control(|| host.config()).await?;
        let (source, auth_version, home) = self.source(host, doc.dc, &options, None).await?;
        let total = doc.total;
        let v = Version {
            doc,
            source,
            auth_version,
            home,
            cdn: None,
            migrations: 0,
            imports: 0,
            refreshes: 0,
            redirects: 0,
        };
        self.hub.register(owner)?;
        Ok(File {
            host,
            engine: self.clone(),
            options,
            current: watch::channel(Arc::new(v)).0,
            changing: Mutex::new(()),
            owner,
            priority,
            total,
            permits: Semaphore::new(MAX_PER_FILE),
            retries: AtomicU32::new(0),
            fetched: AtomicU64::new(0),
        })
    }
}

impl<H: Host> File<'_, H> {
    pub fn retries(&self) -> u32 {
        self.retries.load(Relaxed)
    }
    pub fn fetched(&self) -> u64 {
        self.fetched.load(Relaxed)
    }
    pub fn workers(&self, block: usize) -> usize {
        self.engine
            .max_requests()
            .min(MAX_PER_FILE / block.div_ceil(PART).max(1))
            .min(self.total.div_ceil(block.max(1) as u64) as usize)
            .max(1)
    }
    pub async fn read(&self, offset: u64, length: usize) -> Result<Vec<u8>> {
        self.read_pending(offset, length, self.total.saturating_sub(offset))
            .await
    }

    /// The writer knows which checkpoint blocks survived verification. A low
    /// offset by itself does not imply the rest of the file still needs I/O.
    pub async fn read_pending(
        &self,
        offset: u64,
        length: usize,
        remaining: u64,
    ) -> Result<Vec<u8>> {
        if !offset.is_multiple_of(PART as u64)
            || length == 0
            || length > 4 * PART
            || offset.checked_add(length as u64).is_none_or(|end| {
                end > self.total
                    || (end != self.total
                        && !matches!(length,n if n==PART || n==2*PART || n==4*PART))
            })
        {
            return Err(Error::InvalidFile);
        }
        let n = length.div_ceil(PART);
        // The permits cover the whole old block, even while siblings wait for hashes.
        let _credits = self
            .permits
            .acquire_many(n as u32)
            .await
            .map_err(|_| Error::Cancelled)?;
        let large = remaining.min(self.total) >= crate::LARGE_FILE;
        let result = if n == 1 {
            self.piece(offset, large).await
        } else {
            try_join_all((0..n).map(|i| self.piece(offset + (i * PART) as u64, large)))
                .await
                .map(|parts| parts.concat())
        };
        let bytes = result.map_err(|e| {
            if e == Error::InvalidFile {
                self.engine.hub.net.observed(e)
            } else {
                e
            }
        })?;
        if bytes.len() != length {
            return Err(self.engine.hub.net.observed(Error::InvalidFile));
        }
        self.fetched.fetch_add(length as u64, Relaxed);
        let net = &self.engine.hub.net;
        net.first(&net.stats.first_file_ms);
        net.stats.verified_bytes.fetch_add(length as u64, Relaxed);
        Ok(bytes)
    }

    async fn change(&self, prior: &Arc<Version>, change: Change) -> Result<()> {
        let _single = self.changing.lock().await;
        if !Arc::ptr_eq(&self.current.borrow(), prior) {
            return Ok(());
        }
        let net = &self.engine.hub.net;
        net.wait().await?;
        let mut v = (**prior).clone();
        v.cdn = None;
        match change {
            Change::Redirect(r) => {
                if v.redirects >= 4 {
                    return Err(Error::Token);
                }
                let route = Route::choose(&self.options, Zone::Cdn(r.dc_id), net)?;
                let keys = cdn::trusted(&net.control(|| self.host.cdn_keys()).await?, r.dc_id)?;
                let plan = Plan {
                    route,
                    trust: Trust::Cdn(Arc::new(keys)),
                };
                v.cdn = Some(Arc::new(Cdn::new(plan, r, self.total)?));
                v.redirects += 1;
                net.stats.cdn_redirects.fetch_add(1, Relaxed);
            }
            Change::Origin => (),
            Change::Refresh => {
                if v.refreshes >= 2 {
                    return Err(Error::Reference);
                }
                let mut doc = net.control(|| self.host.refresh(v.doc.revision)).await?;
                if doc.total != v.doc.total
                    || doc.identity != v.doc.identity
                    || doc.revision <= v.doc.revision
                {
                    return Err(Error::Host("media_changed"));
                }
                if v.migrations > 0 {
                    doc.dc = v.doc.dc;
                }
                v.doc = doc;
                v.refreshes += 1;
            }
            Change::Move(to) => {
                if to == v.doc.dc || v.migrations >= 3 {
                    return Err(Error::Route);
                }
                v.migrations += 1;
                v.doc.dc = to;
                v.imports = 0;
            }
            Change::Import => {
                if v.home {
                    return Err(self.engine.hub.net.observed(Error::AuthorizationLost));
                }
                if v.imports >= 1 {
                    return Err(Error::Unregistered);
                }
                v.imports += 1;
                (v.source, v.auth_version, v.home) = self
                    .engine
                    .source(self.host, v.doc.dc, &self.options, Some(v.auth_version))
                    .await?;
            }
        }
        let migrated = v.doc.dc != prior.doc.dc;
        if migrated {
            // Leave the old queue and its waiters intact if lookup fails or is cancelled.
            (v.source, v.auth_version, v.home) = self
                .engine
                .source(self.host, v.doc.dc, &self.options, None)
                .await?;
        }
        self.current.send_replace(Arc::new(v));
        if migrated {
            self.engine.hub.close(self.owner, Some(prior.doc.dc));
        }
        Ok(())
    }

    async fn accept_bytes(
        &self,
        lease: crate::hub::Lease,
        v: &Version,
        offset: u64,
        mut buf: Vec<u8>,
    ) -> Result<Answer> {
        if expected(self.total, offset) != Some(buf.len()) {
            return Err(Error::InvalidFile);
        }
        // Do not include source-DC hash lookup latency in the CDN connection
        // sample. The outer read still holds all credits until verification.
        // Lease::call has already checked the sender generation. Retiring
        // that slot now only changes which permit is released. Version
        // changes are still rejected by piece() before publishing the data.
        lease.finish();
        if let Some(c) = &v.cdn {
            let net = &self.engine.hub.net;
            c.verify(
                offset,
                &mut buf,
                net.control(|| self.host.hashes(v.doc.dc, &c.token, offset)),
            )
            .await?;
            net.stats.cdn_parts.fetch_add(1, Relaxed);
        }
        Ok(Answer::Bytes(buf))
    }
    async fn piece(&self, offset: u64, large: bool) -> Result<Vec<u8>> {
        let hub = &self.engine.hub;
        let mut recovery = Recovery::default();
        let mut fresh = true;
        let mut version = self.current.subscribe();
        loop {
            let v = version.borrow_and_update().clone();
            let fetch = async {
                let mut lease = hub
                    .grant_while(
                        (self.owner, self.priority),
                        v.source.route.zone,
                        offset,
                        fresh,
                        large && v.cdn.is_none(),
                        || Arc::ptr_eq(&self.current.borrow(), &v),
                    )
                    .await?;
                let result = match &v.cdn {
                    None => {
                        lease
                            .call(&v.source, || {
                                ReadPart::source(v.doc.location.clone(), offset)
                            })
                            .await
                    }
                    Some(c) => {
                        lease
                            .call(&c.plan, || ReadPart::cdn(c.token.clone(), offset))
                            .await
                    }
                };
                match result {
                    Ok(Answer::Bytes(buf)) => self.accept_bytes(lease, &v, offset, buf).await,
                    other => other,
                }
            };
            let response = tokio::select! {
                biased;
                update=version.changed()=>{update.map_err(|_|Error::Cancelled)?;fresh=false;continue},
                r=fetch=>r,
            };
            fresh = false;
            if !Arc::ptr_eq(&self.current.borrow(), &v) {
                continue;
            }
            match response {
                Ok(Answer::Bytes(buf)) => return Ok(buf),
                Ok(Answer::Redirect(r)) => self.change(&v, Change::Redirect(r)).await?,
                Ok(Answer::Reupload(token)) => {
                    recovery.reupload(&token)?;
                    let c = v.cdn.as_ref().ok_or(Error::Protocol)?;
                    match hub
                        .net
                        .control(|| self.host.reupload(v.doc.dc, &c.token, &token))
                        .await
                    {
                        Ok(hashes) => c.add(hashes).await?,
                        Err(Error::Token) => self.change(&v, Change::Origin).await?,
                        Err(e) => return Err(e),
                    }
                }
                Err(Error::Token) if v.cdn.is_some() => self.change(&v, Change::Origin).await?,
                Err(Error::Migrated(dc)) if v.cdn.is_none() => {
                    self.change(&v, Change::Move(dc)).await?
                }
                Err(Error::Reference) if v.cdn.is_none() => {
                    self.change(&v, Change::Refresh).await?
                }
                Err(Error::Unregistered | Error::Missing)
                    if !v.home && v.cdn.is_none() && v.imports == 0 =>
                {
                    self.change(&v, Change::Import).await?;
                }
                Err(Error::Unregistered) if v.home && v.cdn.is_none() => {
                    return Err(hub.net.observed(Error::AuthorizationLost));
                }
                Err(Error::Wait(_)) => {
                    hub.net.wait().await?;
                }
                Err(e @ (Error::Server | Error::KeyExpired | Error::LinkClosed)) => {
                    let delay = recovery.retry(e)?;
                    self.retries.fetch_add(1, Relaxed);
                    hub.net.stats.part_retries.fetch_add(1, Relaxed);
                    if !delay.is_zero() {
                        sleep(delay).await;
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }
}

#[cfg(test)]
mod tests;
