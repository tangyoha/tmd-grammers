//! In-process cache of server-provided MTProto salt schedules. The host
//! optionally seals the serialized snapshot under the current login.
use grammers_client::tl::types::FutureSalt;
use grammers_mtproto::mtp::SaltStore;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Serialize, Deserialize)]
struct Schedule {
    #[serde(skip)]
    revision: u64,
    observed: u64,
    server_time: i32,
    salts: Vec<(i32, i32, i64)>,
}

type Schedules = BTreeMap<u64, Schedule>;

fn clock() -> Option<u64> {
    Some(SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs())
}

impl Schedule {
    fn current(&self, now: u64) -> Option<(i32, Vec<FutureSalt>)> {
        let age = now.checked_sub(self.observed)?;
        let server = self.server_time.checked_add(i32::try_from(age).ok()?)?;
        if age > 24 * 3600 || !(2..=64).contains(&self.salts.len()) {
            return None;
        }
        let values: Vec<_> = self
            .salts
            .iter()
            .filter(|&&(from, until, salt)| from < until && until > server && salt != 0)
            .map(|&(valid_since, valid_until, salt)| FutureSalt {
                valid_since,
                valid_until,
                salt,
            })
            .collect();
        // Near expiry, fall back to Grammers' own handshake unless there
        // is a usable successor. Do not synthesize or extend server salts.
        if !values.iter().any(|s| s.valid_since <= server)
            || !values.iter().any(|s| s.valid_since > server)
        {
            return None;
        }
        Some((server, values))
    }
}

#[derive(Default)]
struct State {
    entries: Schedules,
    dirty: bool,
    revision: u64,
}

#[derive(Default)]
pub struct SaltBook {
    state: Mutex<State>,
    hits: AtomicUsize,
    writer: Mutex<()>,
}

impl SaltBook {
    pub fn hits(&self) -> usize {
        self.hits.load(Ordering::Relaxed)
    }

    /// Only call on a new book with a decrypted, login-bound snapshot.
    pub fn restore(&self, bytes: &[u8]) {
        if let Some(now) = clock()
            && let Ok(mut entries) = serde_json::from_slice::<Schedules>(bytes)
            && entries.len() <= 32
        {
            entries.retain(|_, schedule| schedule.current(now).is_some());
            let mut state = self.state.lock().unwrap();
            for schedule in entries.values_mut() {
                state.revision += 1;
                schedule.revision = state.revision;
            }
            state.entries = entries;
        }
    }

    /// The caller must encrypt these bytes before persisting them.
    pub fn save_if_changed(
        &self,
        save: impl FnOnce(&[u8]) -> crate::Result<()>,
    ) -> crate::Result<()> {
        let _writer = self.writer.lock().unwrap();
        let snapshot = {
            let mut state = self.state.lock().unwrap();
            if !state.dirty {
                return Ok(());
            }
            let bytes = serde_json::to_vec(&state.entries).map_err(|_| "serialize")?;
            state.dirty = false;
            bytes
        };
        save(&snapshot).inspect_err(|_| self.state.lock().unwrap().dirty = true)
    }
}

impl SaltStore for SaltBook {
    fn load(&self, id: [u8; 8]) -> Option<(i32, Vec<FutureSalt>, u64)> {
        let state = self.state.lock().unwrap();
        let entry = state.entries.get(&u64::from_le_bytes(id))?;
        let (now, salts) = entry.current(clock()?)?;
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some((now, salts, entry.revision))
    }

    fn save(&self, id: [u8; 8], server_time: i32, salts: &[FutureSalt]) -> Option<u64> {
        let observed = clock()?;
        if !(2..=64).contains(&salts.len()) {
            return None;
        }
        let mut schedule = Schedule {
            revision: 0,
            observed,
            server_time,
            salts: salts
                .iter()
                .map(|s| (s.valid_since, s.valid_until, s.salt))
                .collect(),
        };
        schedule.current(observed)?;
        let mut state = self.state.lock().unwrap();
        let key = u64::from_le_bytes(id);
        if let Some(old) = state.entries.get(&key)
            && old.server_time > server_time
            && old.current(observed).is_some()
        {
            return None;
        }
        if !state.entries.contains_key(&key) && state.entries.len() >= 32 {
            state.entries.retain(|_, s| s.current(observed).is_some());
            if state.entries.len() >= 32 {
                return None;
            }
        }
        state.revision += 1;
        schedule.revision = state.revision;
        state.entries.insert(key, schedule);
        state.dirty = true;
        Some(state.revision)
    }

    fn invalidate(&self, id: [u8; 8], revision: u64) {
        let mut state = self.state.lock().unwrap();
        let key = u64::from_le_bytes(id);
        if state
            .entries
            .get(&key)
            .is_some_and(|s| s.revision == revision)
        {
            state.entries.remove(&key);
            state.dirty = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_and_server_validity_are_both_mandatory() {
        let book = SaltBook::default();
        let values = [
            FutureSalt {
                valid_since: 5,
                valid_until: 500,
                salt: 7,
            },
            FutureSalt {
                valid_since: 500,
                valid_until: 900,
                salt: 8,
            },
        ];
        let first = book.save([1; 8], 10, &values).unwrap();
        let second = book.save([1; 8], 11, &values).unwrap();
        assert!(book.save([1; 8], 10, &values).is_none());
        book.invalidate([1; 8], first);
        assert_eq!(book.load([1; 8]).unwrap().2, second);
        assert!(book.load([2; 8]).is_none());
        assert_eq!(book.load([1; 8]).unwrap().1.len(), 2);
        let restored = SaltBook::default();
        assert!(book.save_if_changed(|_| Err("write_cache")).is_err());
        book.save_if_changed(|bytes| {
            restored.restore(bytes);
            Ok(())
        })
        .unwrap();
        book.save_if_changed(|_| panic!("unchanged snapshot"))
            .unwrap();
        assert!(restored.load([1; 8]).is_some());
        restored.invalidate([1; 8], restored.load([1; 8]).unwrap().2);
        assert!(restored.load([1; 8]).is_none());
        let state = book.state.lock().unwrap();
        let s = state.entries.values().next().unwrap();
        assert!(s.current(s.observed - 1).is_none());
        assert!(s.current(s.observed + 900).is_none());
    }
}
