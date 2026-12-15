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
    seal_from(password, plaintext, "/dev/urandom")
}

fn seal_from(password: &str, plaintext: &[u8], random_path: &str) -> Result<String, PhaseError> {
    let mut nonce_bytes = [0u8; 12];
    let mut random = std::fs::File::open(random_path)
        .map_err(|err| PhaseError::new(format!("read urandom: {err}")))?;
    random
        .read_exact(&mut nonce_bytes)
        .map_err(|err| PhaseError::new(format!("read urandom: {err}")))?;
    seal_with_nonce(password, plaintext, nonce_bytes)
}

fn seal_with_nonce(
    password: &str,
    plaintext: &[u8],
    nonce_bytes: [u8; 12],
) -> Result<String, PhaseError> {
    let cipher = cipher(password)?;
    let ciphertext = encrypt_bundle(&cipher, &nonce_bytes, plaintext);
    let mut packed = nonce_bytes.to_vec();
    packed.extend(ciphertext);
    Ok(base64::engine::general_purpose::STANDARD.encode(packed))
}

fn encrypt_bundle(cipher: &Aes256Gcm, nonce_bytes: &[u8; 12], plaintext: &[u8]) -> Vec<u8> {
    // Aes256Gcm only errors on an invalid nonce length; ours is fixed at 12 bytes.
    cipher
        .encrypt(Nonce::from_slice(nonce_bytes), plaintext)
        .expect("aes-256-gcm encrypt")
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
    cipher_from_key(key.as_slice())
}

fn cipher_from_key(key: &[u8]) -> Result<Aes256Gcm, PhaseError> {
    Aes256Gcm::new_from_slice(key)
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

    #[test]
    fn open_rejects_malformed_bundles() {
        let err = open("key", "!!!not-base64!!!").unwrap_err();
        assert!(err.to_string().contains("malformed"), "{err}");

        let short = base64::engine::general_purpose::STANDARD.encode([1u8; 8]);
        let err = open("key", &short).unwrap_err();
        assert!(err.to_string().contains("malformed"), "{err}");
    }

    #[test]
    fn seal_from_reports_urandom_failures() {
        let err = seal_from("key", b"certs", "/no/such/urandom").unwrap_err();
        assert!(err.to_string().contains("urandom"), "{err}");

        let empty = std::env::temp_dir().join(format!(
            "k8s-kubeadm-empty-rand-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(&empty, []).unwrap();
        let err = seal_from("key", b"certs", empty.to_str().unwrap()).unwrap_err();
        assert!(err.to_string().contains("urandom"), "{err}");
        let _ = std::fs::remove_file(&empty);
    }

    #[test]
    fn cipher_from_key_rejects_short_keys() {
        let err = match cipher_from_key(&[0u8; 16]) {
            Ok(_) => panic!("expected short key to fail"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("certificate key"), "{err}");
    }

    #[test]
    fn seal_with_nonce_round_trips() {
        let sealed = seal_with_nonce("key", b"payload", [7u8; 12]).unwrap();
        assert_eq!(open("key", &sealed).unwrap(), b"payload");
    }
}
