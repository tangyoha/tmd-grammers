//! CDN transport never receives an account key. Only the source's hashes
//! authorize delivery of decrypted bytes to disk.
use crate::{
    Error, PART, Result,
    authorization::{Plan, PublicKeys},
    tl,
};
use aes::cipher::{KeyIvInit, StreamCipher};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use grammers_crypto::rsa;
use num_bigint::BigUint;
use sha1::Sha1;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use tl::Serializable;
use tokio::sync::Mutex;

fn der<'a>(bytes: &mut &'a [u8], tag: u8) -> Option<&'a [u8]> {
    let [id, first, tail @ ..] = *bytes else {
        return None;
    };
    if *id != tag {
        return None;
    }
    let (len, tail) = match *first {
        0..=127 => (*first as usize, tail),
        129 if *tail.first()? >= 128 => (tail[0] as usize, &tail[1..]),
        130 if tail.len() >= 2 && tail[0] != 0 => {
            (u16::from_be_bytes([tail[0], tail[1]]) as usize, &tail[2..])
        }
        _ => return None,
    };
    let (value, remaining) = tail.split_at_checked(len)?;
    *bytes = remaining;
    Some(value)
}
fn public_key(pem: &str) -> Option<(i64, rsa::Key)> {
    if pem.len() > 4096 {
        return None;
    }
    let pem = pem.trim();
    let (kind, spki) = if pem.starts_with("-----BEGIN RSA PUBLIC KEY-----") {
        ("RSA PUBLIC KEY", false)
    } else {
        ("PUBLIC KEY", true)
    };
    let der64 = pem
        .strip_prefix(&format!("-----BEGIN {kind}-----"))?
        .strip_suffix(&format!("-----END {kind}-----"))?;
    let raw = STANDARD
        .decode(der64.split_ascii_whitespace().collect::<String>())
        .ok()?;
    let mut remaining = raw.as_slice();
    let mut seq = der(&mut remaining, 0x30)?;
    if !remaining.is_empty() {
        return None;
    }
    if spki {
        if der(&mut seq, 0x30)? != [6, 9, 42, 134, 72, 134, 247, 13, 1, 1, 1, 5, 0] {
            return None;
        }
        let mut bits = der(&mut seq, 3)?.strip_prefix(&[0])?;
        if !seq.is_empty() {
            return None;
        }
        seq = der(&mut bits, 0x30)?;
        if !bits.is_empty() {
            return None;
        }
    }
    let n = der(&mut seq, 2)?.strip_prefix(&[0])?;
    let e = der(&mut seq, 2)?;
    if !seq.is_empty() || n.len() != 256 || n[0] & 128 == 0 || n[255] & 1 == 0 || e != [1, 0, 1] {
        return None;
    }
    let digest = Sha1::new()
        .chain_update(n.to_vec().to_bytes())
        .chain_update(e.to_vec().to_bytes())
        .finalize();
    let id = i64::from_le_bytes(digest[12..].try_into().ok()?);
    Some((
        id,
        rsa::Key::new(&BigUint::from_bytes_be(n).to_str_radix(10), "65537")?,
    ))
}
pub(crate) fn trusted(keys: &[tl::enums::CdnPublicKey], dc: i32) -> Result<PublicKeys> {
    let mut result = vec![];
    for tl::enums::CdnPublicKey::Key(k) in keys {
        if k.dc_id == dc
            && let Some(entry) = public_key(&k.public_key)
        {
            result.push(entry);
        }
    }
    if result.is_empty() {
        Err(Error::Auth)
    } else {
        Ok(result)
    }
}

type Hashes = Vec<tl::enums::FileHash>;
#[derive(Clone, Copy, PartialEq, Eq)]
struct Piece {
    len: u64,
    sha: [u8; 32],
}
#[derive(Default)]
struct Map(BTreeMap<u64, Piece>);
impl Map {
    fn add(&mut self, total: u64, hashes: Hashes) -> Result<()> {
        // No partial insertion of an invalid batch.
        let mut extra = BTreeMap::new();
        for tl::enums::FileHash::Hash(h) in hashes {
            let start = u64::try_from(h.offset).map_err(|_| Error::InvalidFile)?;
            let len = u64::try_from(h.limit).map_err(|_| Error::InvalidFile)?;
            let end = start.checked_add(len).ok_or(Error::InvalidFile)?;
            if len == 0 || end > total || start / (PART as u64) != (end - 1) / (PART as u64) {
                return Err(Error::InvalidFile);
            }
            let p = Piece {
                len,
                sha: h.hash.try_into().map_err(|_| Error::InvalidFile)?,
            };
            for map in [&self.0, &extra] {
                if let Some(previous) = map.get(&start) {
                    if *previous != p {
                        return Err(Error::InvalidFile);
                    }
                } else if map
                    .range(..start)
                    .next_back()
                    .is_some_and(|(&off, x)| off + x.len > start)
                    || map.range(start..end).next().is_some()
                {
                    return Err(Error::InvalidFile);
                }
            }
            extra.insert(start, p);
        }
        self.0.append(&mut extra);
        Ok(())
    }
    fn verify(&self, start: u64, buf: &[u8]) -> Result<bool> {
        let mut pos = 0;
        while pos < buf.len() {
            let Some(p) = self.0.get(&(start + pos as u64)) else {
                return Ok(false);
            };
            let end = pos + p.len as usize;
            let part = buf.get(pos..end).ok_or(Error::InvalidFile)?;
            if <[u8; 32]>::from(Sha256::digest(part)) != p.sha {
                return Err(Error::InvalidFile);
            }
            pos = end;
        }
        Ok(!buf.is_empty())
    }
}
fn decrypt(key: &[u8; 32], iv: &[u8; 16], offset: u64, buf: &mut [u8]) -> Result<()> {
    if !offset.is_multiple_of(16)
        || offset
            .checked_add(buf.len() as u64)
            .is_none_or(|end| end > 1u64 << 36)
    {
        return Err(Error::InvalidFile);
    }
    let mut ctr = *iv;
    let block = u32::try_from(offset / 16).map_err(|_| Error::InvalidFile)?;
    ctr[12..].copy_from_slice(&block.to_be_bytes());
    let mut aes = ctr::Ctr128BE::<aes::Aes256>::new(key.into(), (&ctr).into());
    aes.try_apply_keystream(buf).map_err(|_| Error::InvalidFile)
}

pub(crate) struct Cdn {
    pub plan: Plan,
    pub token: Vec<u8>,
    key: [u8; 32],
    iv: [u8; 16],
    total: u64,
    map: Mutex<Map>,
}
impl Cdn {
    pub fn new(
        plan: Plan,
        redirect: tl::types::upload::FileCdnRedirect,
        total: u64,
    ) -> Result<Self> {
        if redirect.file_token.is_empty()
            || redirect.file_token.len() > 4096
            || plan.route.zone != crate::wire::Zone::Cdn(redirect.dc_id)
            || !matches!(plan.trust, crate::authorization::Trust::Cdn(_))
        {
            return Err(Error::InvalidFile);
        }
        let mut map = Map::default();
        map.add(total, redirect.file_hashes)?;
        Ok(Self {
            plan,
            token: redirect.file_token,
            key: redirect
                .encryption_key
                .try_into()
                .map_err(|_| Error::InvalidFile)?,
            iv: redirect
                .encryption_iv
                .try_into()
                .map_err(|_| Error::InvalidFile)?,
            map: Mutex::new(map),
            total,
        })
    }
    pub async fn add(&self, hashes: Hashes) -> Result<()> {
        self.map.lock().await.add(self.total, hashes)
    }
    pub async fn verify(
        &self,
        offset: u64,
        buf: &mut [u8],
        fetch: impl Future<Output = Result<Hashes>>,
    ) -> Result<()> {
        if crate::expected(self.total, offset) != Some(buf.len()) {
            return Err(Error::InvalidFile);
        }
        decrypt(&self.key, &self.iv, offset, buf)?;
        let mut map = self.map.lock().await;
        if !map.verify(offset, buf)? {
            // The next waiter rechecks coverage before starting another RPC.
            map.add(self.total, fetch.await?)?;
            if !map.verify(offset, buf)? {
                return Err(Error::InvalidFile);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn hash(offset: i64, data: &[u8]) -> tl::enums::FileHash {
        tl::enums::FileHash::Hash(tl::types::FileHash {
            offset,
            limit: data.len() as i32,
            hash: Sha256::digest(data).to_vec(),
        })
    }
    #[test]
    fn out_of_order_ctr_uses_overwrite_not_addition() {
        // Independently generated with PyCryptodome AES.MODE_CTR and a 12-byte nonce.
        let key = std::array::from_fn(|i| i as u8);
        let iv = std::array::from_fn(|i| i as u8);
        for (i, ciphertext) in [
            (
                2,
                "df529f1b44d7deb241e22c03484ad740883810034b32e583ed15d867869dd8c8",
            ),
            (
                0,
                "bddd4ec9b55560cbc9f76107b61e30b9e4d3c90ed79d13b4638b0d0741179fd3",
            ),
            (
                1,
                "085b15eedbbbf91d72724c49f967c810a30ace3aa099b08e7dc0a9dcb82400bc",
            ),
        ] {
            let mut bytes = hex::decode(ciphertext).unwrap();
            decrypt(&key, &iv, i * PART as u64, &mut bytes).unwrap();
            assert_eq!(bytes, (0u8..32).collect::<Vec<_>>());
        }
        assert!(decrypt(&key, &iv, 1, &mut [0; 16]).is_err());
        assert!(decrypt(&key, &iv, 1 << 36, &mut [0; 16]).is_err());
    }
    #[test]
    fn coverage_gaps_bad_digests_and_conflicts_never_become_verified() {
        let mut m = Map::default();
        m.add(6, vec![hash(3, b"def")]).unwrap();
        assert!(!m.verify(0, b"abcdef").unwrap());
        assert!(m.add(6, vec![hash(0, b"abc"), hash(3, b"dEf")]).is_err());
        assert!(!m.verify(0, b"abcdef").unwrap());
        assert!(m.add(6, vec![hash(1, b"abcd")]).is_err());
        m.add(6, vec![hash(0, b"abc")]).unwrap();
        assert!(m.verify(0, b"abcdef").unwrap());
        assert!(m.verify(0, b"abcDef").is_err());
        assert!(m.add(6, vec![hash(5, b"ab")]).is_err());
    }
    #[test]
    fn no_cdn_trust_fallback_and_no_trailing_key_data() {
        assert!(trusted(&[], 203).is_err());
        for invalid in [
            "abc",
            "-----BEGIN RSA PUBLIC KEY-----MAACAQ==-----END RSA PUBLIC KEY-----",
        ] {
            assert!(public_key(invalid).is_none());
        }
        let mut key = vec![0x30, 0x82, 1, 0x0a, 2, 0x82, 1, 1, 0];
        key.extend_from_slice(&[0xf1; 256]);
        key.extend_from_slice(&[2, 3, 1, 0, 1]);
        let make = |key: &[u8]| {
            format!(
                "-----BEGIN RSA PUBLIC KEY-----\n{}\n-----END RSA PUBLIC KEY-----",
                STANDARD.encode(key)
            )
        };
        let trusted_key = tl::enums::CdnPublicKey::Key(tl::types::CdnPublicKey {
            dc_id: 203,
            public_key: make(&key),
        });
        assert!(trusted(std::slice::from_ref(&trusted_key), 204).is_err());
        assert_eq!(trusted(&[trusted_key], 203).unwrap().len(), 1);
        key.push(0);
        assert!(public_key(&make(&key)).is_none());
    }
}
