//! Windows DPAPI, scoped to the current Windows user.
use std::ptr::{null, null_mut};
use windows_sys::Win32::{
    Foundation::LocalFree,
    Security::Cryptography::{
        CRYPT_INTEGER_BLOB, CRYPTPROTECT_UI_FORBIDDEN, CryptProtectData, CryptUnprotectData,
    },
};

pub fn protect(bytes: &[u8]) -> super::Result<Vec<u8>> {
    transform(bytes, true)
}

pub fn unprotect(bytes: &[u8]) -> super::Result<Vec<u8>> {
    transform(bytes, false)
}

fn transform(bytes: &[u8], encrypt: bool) -> super::Result<Vec<u8>> {
    let input = CRYPT_INTEGER_BLOB {
        cbData: bytes.len().try_into().map_err(|_| "input_too_large")?,
        pbData: bytes.as_ptr().cast_mut(),
    };
    let mut output = CRYPT_INTEGER_BLOB::default();
    let flags = CRYPTPROTECT_UI_FORBIDDEN;
    // SAFETY: input is a valid read-only buffer for this call. DPAPI owns
    // the successful output until it is copied here and freed via LocalFree.
    unsafe {
        let ok = if encrypt {
            CryptProtectData(&input, null(), null(), null(), null(), flags, &mut output)
        } else {
            CryptUnprotectData(
                &input,
                null_mut(),
                null(),
                null(),
                null(),
                flags,
                &mut output,
            )
        };
        if ok == 0 || output.pbData.is_null() {
            return Err("dpapi");
        }
        let data = std::slice::from_raw_parts(output.pbData, output.cbData as usize).to_vec();
        LocalFree(output.pbData.cast());
        Ok(data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_reject_damaged_blob() {
        let sample = b"fake-session-only";
        let mut protected = protect(sample).unwrap();
        assert!(
            !protected
                .windows(sample.len())
                .any(|window| window == sample)
        );
        assert_eq!(unprotect(&protected).unwrap(), sample);
        protected.truncate(10);
        assert!(unprotect(&protected).is_err());
    }
}
