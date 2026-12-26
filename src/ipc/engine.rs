//! A single resident engine serves all IPC v2 downloads.
use crate::{Request, Result};
use desktop_download as desktop;
use serde_json::{Value, json};
use tdl_rust::{connections::FilePool, telegram::Source};
pub(super) struct Backend(desktop::Engine);
pub(super) struct Reader<'a, 'b>(desktop::File<'a, Source<'b>>);
impl Backend {
    pub fn new(req: &Request, pool: &FilePool, workers: usize) -> Result<Self> {
        pool.desktop_engine(workers, req.desktop_rate).map(Self)
    }
    pub fn prepare(&self, pool: &FilePool, dc: i32) -> bool {
        pool.prepare_desktop(&self.0, dc)
    }
    pub async fn open<'a, 'b>(&self, id: u64, source: &'a Source<'b>) -> Result<Reader<'a, 'b>> {
        let info = source.description().await.map_err(|e| e.stage())?;
        self.0
            .open(source, id, 0, info)
            .await
            .map(Reader)
            .map_err(|e| e.stage())
    }
    pub fn report(&self, status: &mut Value, block: usize) {
        status["engine_version"] = json!(env!("CARGO_PKG_VERSION"));
        status["part_size"] = json!(block);
        let engine = &self.0;
        let m = engine.snapshot();
        status["engine"] = json!(desktop::ENGINE);
        status["network_part_size"] = json!(desktop::PART);
        status["links"] = json!(m.active_sessions);
        status["in_flight_bytes"] = json!(engine.active_requests() * desktop::PART);
        status["window_bytes"] = json!(
            engine
                .window_bytes()
                .min(engine.max_requests() * desktop::PART)
        );
        status["rps"] = json!(engine.requests_last_second());
        status["file_frames"] = json!(m.file_requests);
        status["peak_frames_1s"] = json!(m.peak_file_frames_1s);
        status["peak_in_flight"] = json!(m.peak_in_flight_bytes / desktop::PART as u64);
        status["disconnects"] = json!(m.media_eof + m.media_io);
        // Account waits and job retries are reported by the host, not added twice.
        macro_rules! copy {
            ($($field:ident),* $(,)?) => {
                $(status[stringify!($field)] = json!(m.$field);)*
            };
        }
        copy!(
            media_eof,
            media_io,
            media_decode,
            socket_reconnects,
            session_replays,
            receive_timeouts,
            cdn_redirects,
            cdn_parts,
            media_keys_bound,
            data_errors,
            unhandled_disconnects,
            part_retries,
            file_requests,
            peak_dc_slots,
            peak_on_link,
            active_sessions,
            peak_sessions,
            protocol_fixes,
            session_resets,
            expired_keys,
            connect_timeouts,
            probes,
            containers,
            media_connections,
            normal_connections,
            cdn_connections,
            acknowledgments,
            state_requests,
            server_errors,
            session_rehomes,
            slow_rotations,
            idle_closes,
            peak_file_frames_1s,
            dispatched_bytes,
            verified_bytes,
            first_request_ms,
            first_bind_ms,
            first_connect_ms,
            first_file_ms,
            last_probe_ms,
            peak_in_flight_bytes,
            probe_successes,
            probe_socket_ms,
            probe_handshake_ms,
            probe_socket_ready,
            peak_probe_ms,
            last_probe_duration_ms,
            first_regular_probe_ms,
            first_media_probe_ms,
            first_probe_socket_ms,
        );
    }
}

fn file_error(error: desktop::Error) -> &'static str {
    // Only exhausted idempotent network reads qualify for the IPC job budget.
    use desktop::Error::*;
    match error {
        Eof | Io | ConnectTimeout | ReceiveTimeout | RetryBudget | LinkClosed => {
            "part_network_exhausted"
        }
        _ => error.stage(),
    }
}

impl Reader<'_, '_> {
    pub fn workers(&self, block: usize) -> usize {
        self.0.workers(block)
    }
    pub async fn read(&self, offset: u64, len: usize, remaining: u64) -> Result<Vec<u8>> {
        self.0
            .read_pending(offset, len, remaining)
            .await
            .map_err(file_error)
    }
    pub fn retries(&self) -> u32 {
        self.0.retries()
    }
    pub fn fetched(&self) -> u64 {
        self.0.fetched()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_terminal_network_reads_enter_the_outer_retry_budget() {
        use desktop::Error::*;
        for e in [
            Eof,
            Io,
            ReceiveTimeout,
            ConnectTimeout,
            RetryBudget,
            LinkClosed,
        ] {
            assert_eq!(file_error(e), "part_network_exhausted");
        }
        for e in [
            BadFrame,
            Auth,
            AuthorizationLost,
            Protocol,
            InvalidFile,
            Limit(61),
            Unregistered,
            Wait(5),
            Cancelled,
            Server,
            Host("media_auth_timeout"),
        ] {
            assert_eq!(file_error(e), e.stage());
        }
    }
}
