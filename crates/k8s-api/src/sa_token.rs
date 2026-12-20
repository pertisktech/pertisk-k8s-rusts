//! Signed ServiceAccount bearer tokens.
//!
//! A token is `pertisk-sa.v2.<payload>.<mac>`: base64url JSON naming the
//! ServiceAccount, then HMAC-SHA256 over that payload. The key is derived from
//! the cluster CA key, so every kube-apiserver can verify a token and nothing
//! without the CA key (kubelets, pods) can mint one. Kubelets get tokens through
//! `POST .../serviceaccounts/<name>/token`.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use hmac::{Hmac, Mac};
use serde_json::json;
use sha2::{Digest, Sha256};

pub const PREFIX: &str = "pertisk-sa.v2.";

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone)]
pub struct Signer {
    key: [u8; 32],
}

impl Signer {
    pub fn from_ca_key(ca_key_pem: &str) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(b"pertisk-sa-token-v2\0");
        hasher.update(ca_key_pem.trim().as_bytes());
        Self {
            key: hasher.finalize().into(),
        }
    }

    pub fn mint(&self, namespace: &str, name: &str) -> String {
        let issued = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let payload = URL_SAFE_NO_PAD.encode(
            json!({"ns": namespace, "sa": name, "iat": issued}).to_string(),
        );
        format!("{PREFIX}{payload}.{}", URL_SAFE_NO_PAD.encode(self.mac(&payload)))
    }

    /// The `(namespace, name)` a token was minted for, if this key signed it.
    pub fn verify(&self, token: &str) -> Option<(String, String)> {
        let (payload, mac) = token.strip_prefix(PREFIX)?.split_once('.')?;
        let mac = URL_SAFE_NO_PAD.decode(mac).ok()?;
        let mut check = self.hmac();
        check.update(payload.as_bytes());
        check.verify_slice(&mac).ok()?;
        let claims: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).ok()?).ok()?;
        let namespace = claims["ns"].as_str().filter(|s| !s.is_empty())?;
        let name = claims["sa"].as_str().filter(|s| !s.is_empty())?;
        Some((namespace.to_string(), name.to_string()))
    }

    fn hmac(&self) -> HmacSha256 {
        HmacSha256::new_from_slice(&self.key).expect("HMAC accepts any key length")
    }

    fn mac(&self, payload: &str) -> Vec<u8> {
        let mut mac = self.hmac();
        mac.update(payload.as_bytes());
        mac.finalize().into_bytes().to_vec()
    }
}

/// Unsigned `pertisk-sa:<ns>:<name>` / `pertisk-sa-<ns>` tokens are forgeable.
/// `PERTISK_ACCEPT_LEGACY_SA_TOKENS=1` keeps them working only while running
/// pods are moved to signed tokens.
pub fn legacy_accepted() -> bool {
    matches!(
        std::env::var("PERTISK_ACCEPT_LEGACY_SA_TOKENS").as_deref(),
        Ok("1" | "true" | "TRUE" | "yes")
    )
}

/// `(namespace, name)` of a legacy unsigned token.
pub fn parse_legacy(token: &str) -> Option<(String, String)> {
    if let Some(rest) = token.strip_prefix("pertisk-sa:") {
        let (namespace, name) = rest.split_once(':')?;
        if !namespace.is_empty() && !name.is_empty() {
            return Some((namespace.to_string(), name.to_string()));
        }
        return None;
    }
    let namespace = token.strip_prefix("pertisk-sa-").filter(|ns| !ns.is_empty())?;
    Some((namespace.to_string(), "default".to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn minted_tokens_verify_only_under_the_same_key() {
        let signer = Signer::from_ca_key("ca-key-a");
        let token = signer.mint("kube-system", "cilium");
        assert!(token.starts_with(PREFIX));
        assert_eq!(
            signer.verify(&token),
            Some(("kube-system".into(), "cilium".into()))
        );
        assert_eq!(Signer::from_ca_key("ca-key-b").verify(&token), None);
    }

    #[test]
    fn tampered_or_forged_tokens_are_rejected() {
        let signer = Signer::from_ca_key("ca-key");
        let token = signer.mint("default", "bob");
        let (_, mac) = token.rsplit_once('.').unwrap();
        let forged_payload = URL_SAFE_NO_PAD.encode(r#"{"ns":"kube-system","sa":"admin"}"#);
        assert_eq!(signer.verify(&format!("{PREFIX}{forged_payload}.{mac}")), None);
        assert_eq!(signer.verify(&format!("{PREFIX}{forged_payload}.")), None);
        assert_eq!(signer.verify("pertisk-sa:kube-system:admin"), None);
        assert_eq!(signer.verify(PREFIX), None);
    }

    #[test]
    fn legacy_tokens_parse() {
        assert_eq!(
            parse_legacy("pertisk-sa:kube-system:cilium"),
            Some(("kube-system".into(), "cilium".into()))
        );
        assert_eq!(
            parse_legacy("pertisk-sa-default"),
            Some(("default".into(), "default".into()))
        );
        assert_eq!(parse_legacy("pertisk-sa:"), None);
        assert_eq!(parse_legacy("pertisk-sa::name"), None);
        assert_eq!(parse_legacy("pertisk-sa:ns:"), None);
        assert_eq!(parse_legacy("pertisk-sa-"), None);
    }
}
