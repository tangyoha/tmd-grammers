//! Optional cache for file-DC keys. Never replace the primary authorization.
use crate::{Account, Result, dpapi};
use grammers_session::{
    SessionData,
    types::{DcOption, PeerAuth, PeerId, PeerInfo, PeerKind, PeerRef},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

fn read_cache(path: &Path) -> Option<Vec<u8>> {
    #[cfg(unix)]
    {
        dpapi::read_private(path).ok()
    }
    #[cfg(windows)]
    {
        let meta = path.symlink_metadata().ok()?;
        if !meta.is_file() || meta.len() > 1_048_576 {
            return None;
        }
        fs::read(path).ok()
    }
}

#[derive(Serialize, Deserialize)]
struct Keys {
    binding: [u8; 32],
    keys: BTreeMap<i32, Vec<u8>>,
}

// Only explicitly addressed peers, never a snapshot of all dialogs. Access
// hashes are scoped to the primary authorization and never enter the SDK.
const PEER_LIMIT: usize = 1024;

#[derive(Serialize, Deserialize)]
struct Peers {
    binding: [u8; 32],
    refs: Vec<(i64, i64)>,
}

#[derive(Clone)]
pub struct Cache {
    path: PathBuf,
    home: i32,
    binding: [u8; 32],
}

impl Cache {
    fn peers_path(&self) -> PathBuf {
        self.path.with_file_name("grammers-peers.dpapi")
    }

    fn peers(&self) -> Peers {
        let path = self.peers_path();
        read_cache(&path)
            .filter(|b| b.len() <= 128 * 1024)
            .and_then(|blob| dpapi::unprotect(&blob).ok())
            .and_then(|bytes| serde_json::from_slice::<Peers>(&bytes).ok())
            .filter(|p| p.binding == self.binding && p.refs.len() <= PEER_LIMIT)
            .unwrap_or_else(|| Peers {
                binding: self.binding,
                refs: Vec::new(),
            })
    }

    pub fn restore_peers(&self, session: &mut SessionData) {
        for (signed, hash) in self.peers().refs {
            let Some(id) = PeerId::from_bot_api_dialog_id(signed) else {
                continue;
            };
            let Some(bare) = id.bare_id() else { continue };
            if hash == 0 {
                continue;
            }
            let auth = Some(PeerAuth::from_hash(hash));
            let info = match id.kind() {
                PeerKind::User => PeerInfo::User {
                    id: bare,
                    auth,
                    bot: None,
                    is_self: None,
                },
                PeerKind::Channel => PeerInfo::Channel {
                    id: bare,
                    auth,
                    kind: None,
                },
                PeerKind::Chat => continue,
            };
            session.peer_infos.insert(id, info);
        }
    }

    pub fn save_peers(&self, refs: impl IntoIterator<Item = PeerRef>) -> Result<()> {
        let mut peers = self.peers();
        let mut dirty = false;
        for r in refs {
            let Some(id) = r.id.bot_api_dialog_id() else {
                continue;
            };
            let hash = r.auth.hash();
            if hash == 0 || r.id.kind() == PeerKind::Chat || peers.refs.contains(&(id, hash)) {
                continue;
            }
            peers.refs.retain(|(saved, _)| *saved != id);
            if peers.refs.len() >= PEER_LIMIT {
                peers.refs.remove(0);
            }
            peers.refs.push((id, hash));
            dirty = true;
        }
        if dirty {
            let bytes = serde_json::to_vec(&peers).map_err(|_| "serialize")?;
            Self::seal(&self.peers_path(), &bytes)?;
        }
        Ok(())
    }

    fn salt_path(&self) -> PathBuf {
        self.path.with_file_name("grammers-salts.dpapi")
    }

    pub fn restore_salts(&self, book: &tdl_rust::salts::SaltBook) {
        if let Some(blob) = read_cache(&self.salt_path())
            && let Ok(bytes) = dpapi::unprotect(&blob)
            && let Some(snapshot) = bytes.strip_prefix(&self.binding[..])
        {
            book.restore(snapshot);
        }
    }

    pub fn save_salts(&self, book: &tdl_rust::salts::SaltBook) -> Result<()> {
        book.save_if_changed(|snapshot| {
            let mut bytes = self.binding.to_vec();
            bytes.extend_from_slice(snapshot);
            Self::seal(&self.salt_path(), &bytes)
        })
    }

    pub fn new(profile: &Path, account: &Account) -> Result<Self> {
        let binding = Sha256::new()
            .chain_update(b"tdl-grammers-media-v1")
            .chain_update(account.api_id.to_le_bytes())
            .chain_update(account.user_id.to_le_bytes())
            .chain_update(account.dc.id.to_le_bytes())
            .chain_update(account.dc.auth_key.as_ref().ok_or("missing_key")?)
            .finalize()
            .into();
        Ok(Self {
            path: profile.join("grammers-media.dpapi"),
            home: account.dc.id,
            binding,
        })
    }

    fn load(&self) -> Keys {
        read_cache(&self.path)
            .and_then(|blob| dpapi::unprotect(&blob).ok())
            .and_then(|bytes| serde_json::from_slice::<Keys>(&bytes).ok())
            .filter(|saved| saved.binding == self.binding)
            .unwrap_or_else(|| Keys {
                binding: self.binding,
                keys: BTreeMap::new(),
            })
    }

    // Restore only keys. The client always resolves current DC addresses.
    pub fn restore(&self, session: &mut SessionData) -> Vec<i32> {
        let mut restored = Vec::new();
        for (dc, bytes) in self.load().keys {
            if dc != self.home
                && let (Some(option), Ok(key)) = (session.dc_options.get_mut(&dc), bytes.try_into())
            {
                option.auth_key = Some(key);
                restored.push(dc);
            }
        }
        restored
    }

    // Serialized by the profile lock and FilePool's initialization lock.
    pub fn save(&self, option: DcOption) -> Result<()> {
        if option.id == self.home {
            return Err("invalid_dc");
        }
        let mut saved = self.load();
        if let Some(key) = option.auth_key {
            saved.keys.insert(option.id, key.to_vec());
        } else {
            saved.keys.remove(&option.id);
        }
        let bytes = serde_json::to_vec(&saved).map_err(|_| "serialize")?;
        Self::seal(&self.path, &bytes)
    }

    fn seal(path: &Path, bytes: &[u8]) -> Result<()> {
        let encrypted = dpapi::protect(bytes)?;
        let nonce = getrandom::u64().map_err(|_| "random")?;
        let tmp = path.with_extension(format!("dpapi.{nonce:016x}.tmp"));
        let mut options = OpenOptions::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options
            .create_new(true)
            .write(true)
            .open(&tmp)
            .map_err(|_| "write_cache")?;
        let result = file.write_all(&encrypted).and_then(|_| file.sync_all());
        drop(file);
        if result.and_then(|_| fs::rename(&tmp, path)).is_err() {
            let _ = fs::remove_file(tmp);
            return Err("write_cache");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_peers_survive_restart_only_under_the_same_authorization() {
        let dir = std::env::temp_dir().join(format!("tmd-peer-cache-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let mut data = SessionData::default();
        let mut account = Account {
            api_id: 10,
            user_id: 20,
            dc: data.dc_options[&1].clone(),
        };
        account.dc.auth_key = Some([1; 256]);
        let cache = Cache::new(&dir, &account).unwrap();
        let user = PeerId::user(25).unwrap();
        let channel = PeerId::channel(444).unwrap();
        let refs = [user, channel].map(|id| PeerRef {
            id,
            auth: PeerAuth::from_hash(891237654321),
        });
        cache.save_peers(refs).unwrap();
        cache.save_peers(refs).unwrap();
        cache.restore_peers(&mut data);
        assert_eq!(data.peer_infos.len(), 2);
        assert_eq!(cache.peers().refs.len(), 2);
        for r in refs {
            assert_eq!(data.peer_infos[&r.id].auth(), Some(r.auth));
        }
        let path = cache.peers_path();
        assert!(
            !fs::read(&path)
                .unwrap()
                .windows(12)
                .any(|chunk| chunk == b"891237654321")
        );
        account.dc.auth_key = Some([2; 256]);
        assert!(Cache::new(&dir, &account).unwrap().peers().refs.is_empty());
        fs::write(&path, b"broken").unwrap();
        assert!(cache.peers().refs.is_empty());
        fs::remove_file(path).unwrap();
        fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn restore_is_bound_to_primary_authorization_and_ignores_corruption() {
        let dir = std::env::temp_dir().join(format!("tdl-dc-test-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let mut data = SessionData::default();
        let mut account = Account {
            api_id: 10,
            user_id: 20,
            dc: data.dc_options[&1].clone(),
        };
        account.dc.auth_key = Some([1; 256]);
        let cache = Cache::new(&dir, &account).unwrap();
        assert!(cache.save(account.dc.clone()).is_err());
        for dc in [2, 3] {
            let mut option = data.dc_options[&dc].clone();
            option.auth_key = Some([dc as u8; 256]);
            cache.save(option).unwrap();
        }
        let encrypted = fs::read(&cache.path).unwrap();
        assert!(!encrypted.windows(8).any(|v| v == b"2,2,2,2,"));
        account.dc.auth_key = Some([4; 256]);
        assert!(
            Cache::new(&dir, &account)
                .unwrap()
                .restore(&mut data)
                .is_empty()
        );
        assert!(data.dc_options[&2].auth_key.is_none());
        assert_eq!(cache.restore(&mut data), vec![2, 3]);
        assert!(data.dc_options[&2].auth_key == Some([2; 256]));
        assert!(data.dc_options[&3].auth_key == Some([3; 256]));
        let mut rejected = data.dc_options[&2].clone();
        rejected.auth_key = None;
        cache.save(rejected).unwrap();
        assert_eq!(cache.restore(&mut data), vec![3]);
        fs::write(&cache.path, b"damaged").unwrap();
        assert!(cache.load().keys.is_empty());
        fs::remove_file(cache.path).unwrap();
        fs::remove_dir(dir).unwrap();
    }
}
