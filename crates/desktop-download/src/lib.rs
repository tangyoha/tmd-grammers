//! Telegram document downloads. See SPEC-005 for the pinned behavior.
#![forbid(unsafe_code)]
mod authorization;
mod balance;
mod cdn;
mod file;
mod hub;
pub use file::{Access, Description, File, Host};
pub use hub::Engine;
mod ledger;
#[cfg(test)]
mod loopback;
mod packet;
mod policy;
mod queue;
mod timing;
mod wire;
mod worker;
pub use grammers_tl_types as tl;
pub use policy::{Config, Error, Guard, Result, Snapshot};

pub const PART: usize = 128 * 1024;
pub const MAX_SESSIONS: usize = 8;
pub const WINDOW: usize = 16;
pub const MAX_PER_FILE: usize = 256;
/// Enough missing data to fill even a fully grown DC window.
pub const LARGE_FILE: u64 = (MAX_SESSIONS * WINDOW * PART) as u64;
pub const ENGINE: &str = "desktop-download";

/// The last piece may be short. Offsets themselves must still be aligned.
pub fn expected(size: u64, offset: u64) -> Option<usize> {
    (offset < size && offset.is_multiple_of(PART as u64))
        .then(|| (size - offset).min(PART as u64) as usize)
}

#[test]
fn exact_tail_and_no_holes() {
    let n = PART as u64;
    assert_eq!(expected(n + 9, 0), Some(PART));
    assert_eq!(expected(n + 9, n), Some(9));
    assert_eq!(expected(n + 9, 1), None);
    assert_eq!(expected(n, n), None);
    assert_eq!(expected(0, 0), None);
}
