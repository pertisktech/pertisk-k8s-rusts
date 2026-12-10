//! Seal the shared control-plane certificates with the certificate key.
//!
//! The key is stretched with SHA-256 and the bundle is encrypted with
//! AES-256-GCM. A wrong key fails to open the bundle.

use std::io::Read;

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::Engine;
use k8s_phase::PhaseError;
use sha2::{Digest, Sha256};

pub fn seal(password: &str, plaintext: &[u8]) -> Result<String, PhaseError> {
    let mut nonce_bytes = [0u8; 12];
    let mut random = std::fs::File::open("/dev/urandom")
        .map_err(|err| PhaseError::new(format!("read urandom: {err}")))?;
    random
        .read_exact(&mut nonce_bytes)
        .map_err(|err| PhaseError::new(format!("read urandom: {err}")))?;
    let cipher = cipher(password)?;
    let ciphertext = cipher
        .encrypt(Nonce::from_slice(&nonce_bytes), plaintext)
        .map_err(|_| PhaseError::new("seal certificates"))?;
    let mut packed = nonce_bytes.to_vec();
    packed.extend(ciphertext);
    Ok(base64::engine::general_purpose::STANDARD.encode(packed))
}

pub fn open(password: &str, packed: &str) -> Result<Vec<u8>, PhaseError> {
    let packed = base64::engine::general_purpose::STANDARD
        .decode(packed.trim())
        .map_err(|err| PhaseError::new(format!("sealed certificates are malformed: {err}")))?;
    if packed.len() < 12 {
        return Err(PhaseError::new("sealed certificates are malformed"));
    }
    let (nonce_bytes, ciphertext) = packed.split_at(12);
    let cipher = cipher(password)?;
    cipher
        .decrypt(Nonce::from_slice(nonce_bytes), ciphertext)
        .map_err(|_| PhaseError::new("certificate key does not match"))
}

fn cipher(password: &str) -> Result<Aes256Gcm, PhaseError> {
    let key = Sha256::digest(password.as_bytes());
    Aes256Gcm::new_from_slice(key.as_slice())
        .map_err(|err| PhaseError::new(format!("certificate key: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wrong_key_does_not_open_the_bundle() {
        let sealed = seal("join-key", b"certs").unwrap();
        let opened = open("join-key", &sealed).unwrap();
        assert_eq!(opened, b"certs");
        let err = open("other-key", &sealed).unwrap_err();
        assert!(err.to_string().contains("does not match"), "{err}");
    }
}
