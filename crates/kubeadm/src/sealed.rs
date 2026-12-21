//! Seal the shared control-plane certificates with the certificate key.
//!
//! As upstream, the certificate key is 32 random bytes written as 64 hex
//! characters and used directly as the AES-256-GCM key. Bundles sealed by
//! older releases used SHA-256 of the key text; `open` still accepts them.
//! A wrong key fails to open the bundle.

use std::io::Read;

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::Engine;
use k8s_phase::PhaseError;
use sha2::{Digest, Sha256};

pub fn generate_key() -> Result<String, PhaseError> {
    let mut key = [0u8; 32];
    random_bytes("/dev/urandom", &mut key)?;
    Ok(key.iter().map(|byte| format!("{byte:02x}")).collect())
}

pub fn seal(key: &str, plaintext: &[u8]) -> Result<String, PhaseError> {
    seal_from(key, plaintext, "/dev/urandom")
}

fn seal_from(key: &str, plaintext: &[u8], random_path: &str) -> Result<String, PhaseError> {
    let mut nonce_bytes = [0u8; 12];
    random_bytes(random_path, &mut nonce_bytes)?;
    seal_with_nonce(key, plaintext, nonce_bytes)
}

fn random_bytes(random_path: &str, out: &mut [u8]) -> Result<(), PhaseError> {
    let mut random = std::fs::File::open(random_path)
        .map_err(|err| PhaseError::new(format!("read urandom: {err}")))?;
    random
        .read_exact(out)
        .map_err(|err| PhaseError::new(format!("read urandom: {err}")))
}

fn seal_with_nonce(
    key: &str,
    plaintext: &[u8],
    nonce_bytes: [u8; 12],
) -> Result<String, PhaseError> {
    let raw = key_bytes(key).ok_or_else(|| {
        PhaseError::new(
            "certificate key must be 64 hex characters (32 random bytes); \
             omit --certificate-key to generate one",
        )
    })?;
    let cipher = cipher_from_key(&raw)?;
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

pub fn open(key: &str, packed: &str) -> Result<Vec<u8>, PhaseError> {
    let packed = base64::engine::general_purpose::STANDARD
        .decode(packed.trim())
        .map_err(|err| PhaseError::new(format!("sealed certificates are malformed: {err}")))?;
    if packed.len() < 12 {
        return Err(PhaseError::new("sealed certificates are malformed"));
    }
    let (nonce_bytes, ciphertext) = packed.split_at(12);
    let legacy = Sha256::digest(key.as_bytes());
    let candidates = key_bytes(key)
        .into_iter()
        .chain(std::iter::once(legacy.into()));
    for raw in candidates {
        if let Ok(plain) =
            cipher_from_key(&raw)?.decrypt(Nonce::from_slice(nonce_bytes), ciphertext)
        {
            return Ok(plain);
        }
    }
    Err(PhaseError::new("certificate key does not match"))
}

fn key_bytes(key: &str) -> Option<[u8; 32]> {
    let key = key.trim().as_bytes();
    if key.len() != 64 || !key.iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    let mut raw = [0u8; 32];
    for (byte, pair) in raw.iter_mut().zip(key.chunks(2)) {
        let text = std::str::from_utf8(pair).ok()?;
        *byte = u8::from_str_radix(text, 16).ok()?;
    }
    Some(raw)
}

fn cipher_from_key(key: &[u8]) -> Result<Aes256Gcm, PhaseError> {
    Aes256Gcm::new_from_slice(key)
        .map_err(|err| PhaseError::new(format!("certificate key: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    #[test]
    fn a_wrong_key_does_not_open_the_bundle() {
        let sealed = seal(KEY, b"certs").unwrap();
        let opened = open(KEY, &sealed).unwrap();
        assert_eq!(opened, b"certs");
        let err = open("other-key", &sealed).unwrap_err();
        assert!(err.to_string().contains("does not match"), "{err}");
        let other = generate_key().unwrap();
        let err = open(&other, &sealed).unwrap_err();
        assert!(err.to_string().contains("does not match"), "{err}");
    }

    #[test]
    fn generated_keys_are_random_hex() {
        let first = generate_key().unwrap();
        let second = generate_key().unwrap();
        assert_eq!(first.len(), 64);
        assert!(key_bytes(&first).is_some());
        assert_ne!(first, second);
    }

    #[test]
    fn seal_refuses_passphrases() {
        for weak in ["join-key", "", &KEY[..62], &format!("{}zz", &KEY[..62]), &format!("+{}", &KEY[..63])] {
            let err = seal(weak, b"certs").unwrap_err();
            assert!(err.to_string().contains("64 hex"), "{weak}: {err}");
        }
    }

    #[test]
    fn open_accepts_bundles_sealed_with_the_legacy_digest() {
        let nonce = [3u8; 12];
        let cipher = cipher_from_key(Sha256::digest(KEY.as_bytes()).as_slice()).unwrap();
        let mut packed = nonce.to_vec();
        packed.extend(encrypt_bundle(&cipher, &nonce, b"old"));
        let sealed = base64::engine::general_purpose::STANDARD.encode(packed);
        assert_eq!(open(KEY, &sealed).unwrap(), b"old");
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
        let err = seal_from(KEY, b"certs", "/no/such/urandom").unwrap_err();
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
        let err = seal_from(KEY, b"certs", empty.to_str().unwrap()).unwrap_err();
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
        let sealed = seal_with_nonce(KEY, b"payload", [7u8; 12]).unwrap();
        assert_eq!(open(KEY, &sealed).unwrap(), b"payload");
    }
}
