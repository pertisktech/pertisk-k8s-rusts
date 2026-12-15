use std::net::{SocketAddr, ToSocketAddrs};

use base64::Engine;
use serde_yaml::Value;

use crate::ApiError;

#[derive(Clone, Debug)]
pub struct Kubeconfig {
    pub server: String,
    pub ca_pem: String,
    pub cert_pem: String,
    pub key_pem: String,
    pub user: String,
}

impl Kubeconfig {
    pub fn parse(text: &str) -> Result<Self, ApiError> {
        Self::parse_with_context(text, None)
    }

    /// Load cluster/user credentials for `context`, or `current-context` when omitted.
    pub fn parse_with_context(text: &str, context: Option<&str>) -> Result<Self, ApiError> {
        let value: Value = serde_yaml::from_str(text).map_err(ApiError::message)?;
        let (cluster_name, user_name) = resolve_context(&value, context)?;
        let cluster = find_named(&value["clusters"], &cluster_name, "cluster")?
            .get("cluster")
            .ok_or_else(|| ApiError::message(format!("cluster {cluster_name} is missing cluster data")))?;
        let user = find_named(&value["users"], &user_name, "user")?;
        let server = cluster["server"]
            .as_str()
            .ok_or_else(|| ApiError::message(format!("cluster {cluster_name} is missing server")))?
            .to_string();
        let ca_pem = decode_pem(cluster["certificate-authority-data"].as_str())?;
        let cert_pem = decode_pem(user["user"]["client-certificate-data"].as_str())?;
        let key_pem = decode_pem(user["user"]["client-key-data"].as_str())?;
        let user_entry_name = user["name"].as_str().unwrap_or(&user_name).to_string();
        Ok(Self {
            server,
            ca_pem,
            cert_pem,
            key_pem,
            user: user_entry_name,
        })
    }

    pub fn socket_addr(&self) -> Result<SocketAddr, ApiError> {
        self.server
            .trim_start_matches("https://")
            .trim_start_matches("http://")
            .to_socket_addrs()
            .map_err(ApiError::message)?
            .next()
            .ok_or_else(|| ApiError::message(format!("cannot resolve {}", self.server)))
    }

    /// Loopback addresses are presented as `localhost`, which the apiserver certificate includes.
    pub fn server_name(&self) -> String {
        let host = self
            .server
            .trim_start_matches("https://")
            .trim_start_matches("http://");
        let host = host.rsplit_once(':').map(|(host, _)| host).unwrap_or(host);
        let host = host.trim_matches(['[', ']']);
        if host.parse::<std::net::IpAddr>().is_ok() {
            "localhost".to_string()
        } else {
            host.to_string()
        }
    }

    pub fn node_name(&self) -> Option<String> {
        self.user
            .strip_prefix("system:node:")
            .filter(|name| !name.is_empty())
            .map(str::to_string)
    }
}

fn resolve_context(value: &Value, context: Option<&str>) -> Result<(String, String), ApiError> {
    let contexts = value["contexts"].as_sequence();
    let chosen = match context {
        Some(name) => {
            let Some(contexts) = contexts else {
                return Err(ApiError::message(format!("context \"{name}\" does not exist")));
            };
            contexts
                .iter()
                .find(|ctx| ctx["name"].as_str() == Some(name))
                .ok_or_else(|| ApiError::message(format!("context \"{name}\" does not exist")))?
        }
        None => {
            if let Some(name) = value["current-context"].as_str().filter(|name| !name.is_empty()) {
                let Some(contexts) = contexts else {
                    return fallback_first_entries(value);
                };
                match contexts.iter().find(|ctx| ctx["name"].as_str() == Some(name)) {
                    Some(ctx) => ctx,
                    None => return fallback_first_entries(value),
                }
            } else if let Some(contexts) = contexts.and_then(|items| items.first()) {
                contexts
            } else {
                return fallback_first_entries(value);
            }
        }
    };
    let cluster = chosen["context"]["cluster"]
        .as_str()
        .ok_or_else(|| ApiError::message("kubeconfig context is missing cluster"))?
        .to_string();
    let user = chosen["context"]["user"]
        .as_str()
        .ok_or_else(|| ApiError::message("kubeconfig context is missing user"))?
        .to_string();
    Ok((cluster, user))
}

/// Single-cluster kubeconfigs (and older fixtures) may omit usable context entries.
fn fallback_first_entries(value: &Value) -> Result<(String, String), ApiError> {
    let cluster = value["clusters"][0]["name"]
        .as_str()
        .unwrap_or("")
        .to_string();
    let user = value["users"][0]["name"].as_str().unwrap_or("").to_string();
    if value["clusters"][0]["cluster"]["server"].as_str().is_none() {
        return Err(ApiError::message("kubeconfig is missing clusters[0].cluster.server"));
    }
    Ok((cluster, user))
}

fn find_named<'a>(list: &'a Value, name: &str, kind: &str) -> Result<&'a Value, ApiError> {
    if name.is_empty() {
        return list
            .as_sequence()
            .and_then(|items| items.first())
            .ok_or_else(|| ApiError::message(format!("kubeconfig has no {kind} entries")));
    }
    list.as_sequence()
        .into_iter()
        .flatten()
        .find(|item| item["name"].as_str() == Some(name))
        .ok_or_else(|| ApiError::message(format!("{kind} \"{name}\" does not exist")))
}

fn decode_pem(value: Option<&str>) -> Result<String, ApiError> {
    let Some(value) = value else {
        return Err(ApiError::message("kubeconfig is missing certificate data"));
    };
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(value.trim())
        .map_err(ApiError::message)?;
    String::from_utf8(bytes).map_err(ApiError::message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;

    fn b64(text: &str) -> String {
        base64::engine::general_purpose::STANDARD.encode(text.as_bytes())
    }

    fn sample_kubeconfig() -> String {
        let pem = b64("-----BEGIN CERT-----\nx\n-----END CERT-----\n");
        format!(
            r#"
apiVersion: v1
kind: Config
clusters:
- cluster:
    certificate-authority-data: {pem}
    server: https://10.0.0.1:6443
  name: alpha
- cluster:
    certificate-authority-data: {pem}
    server: https://10.0.0.2:6443
  name: beta
contexts:
- context:
    cluster: alpha
    user: alice
  name: alpha-ctx
- context:
    cluster: beta
    user: bob
  name: beta-ctx
current-context: alpha-ctx
users:
- name: alice
  user:
    client-certificate-data: {pem}
    client-key-data: {pem}
- name: bob
  user:
    client-certificate-data: {pem}
    client-key-data: {pem}
"#
        )
    }

    fn simple_kubeconfig(server: &str, user: &str) -> String {
        format!(
            r#"
apiVersion: v1
clusters:
- cluster:
    certificate-authority-data: {ca}
    server: {server}
  name: local
users:
- name: "{user}"
  user:
    client-certificate-data: {cert}
    client-key-data: {key}
"#,
            ca = b64("CA PEM"),
            cert = b64("CERT PEM"),
            key = b64("KEY PEM"),
        )
    }

    #[test]
    fn parse_uses_current_context() {
        let cfg = Kubeconfig::parse(&sample_kubeconfig()).unwrap();
        assert_eq!(cfg.server, "https://10.0.0.1:6443");
        assert_eq!(cfg.user, "alice");
    }

    #[test]
    fn parse_with_named_context() {
        let cfg = Kubeconfig::parse_with_context(&sample_kubeconfig(), Some("beta-ctx")).unwrap();
        assert_eq!(cfg.server, "https://10.0.0.2:6443");
        assert_eq!(cfg.user, "bob");
    }

    #[test]
    fn parse_rejects_unknown_context() {
        let err = Kubeconfig::parse_with_context(&sample_kubeconfig(), Some("missing")).unwrap_err();
        assert!(err.to_string().contains("does not exist"));
    }

    #[test]
    fn parse_reads_server_and_pems() {
        let cfg = Kubeconfig::parse(&simple_kubeconfig("https://127.0.0.1:6443", "kubernetes-admin"))
            .unwrap();
        assert_eq!(cfg.server, "https://127.0.0.1:6443");
        assert_eq!(cfg.ca_pem, "CA PEM");
        assert_eq!(cfg.cert_pem, "CERT PEM");
        assert_eq!(cfg.key_pem, "KEY PEM");
        assert_eq!(cfg.user, "kubernetes-admin");
    }

    #[test]
    fn server_name_rewrites_loopback_ip() {
        let cfg = Kubeconfig::parse(&simple_kubeconfig("https://127.0.0.1:6443", "admin")).unwrap();
        assert_eq!(cfg.server_name(), "localhost");
        let cfg = Kubeconfig::parse(&simple_kubeconfig("https://api.example:6443", "admin")).unwrap();
        assert_eq!(cfg.server_name(), "api.example");
        let cfg = Kubeconfig::parse(&simple_kubeconfig("https://[::1]:6443", "admin")).unwrap();
        assert_eq!(cfg.server_name(), "localhost");
    }

    #[test]
    fn node_name_from_system_node_user() {
        let cfg = Kubeconfig::parse(&simple_kubeconfig(
            "https://127.0.0.1:6443",
            "system:node:worker",
        ))
        .unwrap();
        assert_eq!(cfg.node_name().as_deref(), Some("worker"));
        let cfg = Kubeconfig::parse(&simple_kubeconfig("https://127.0.0.1:6443", "kubernetes-admin"))
            .unwrap();
        assert!(cfg.node_name().is_none());
        let cfg = Kubeconfig::parse(&simple_kubeconfig("https://127.0.0.1:6443", "system:node:"))
            .unwrap();
        assert!(cfg.node_name().is_none());
    }

    #[test]
    fn decode_pem_errors() {
        assert!(decode_pem(None).unwrap_err().to_string().contains("missing"));
        assert!(decode_pem(Some("!!!")).is_err());
        let bad = base64::engine::general_purpose::STANDARD.encode([0xff, 0xfe]);
        assert!(decode_pem(Some(&bad)).is_err());
        assert_eq!(decode_pem(Some(&b64("ok"))).unwrap(), "ok");
    }

    #[test]
    fn parse_rejects_missing_server() {
        let text = format!(
            r#"
clusters:
- cluster:
    certificate-authority-data: {ca}
users:
- name: admin
  user:
    client-certificate-data: {cert}
    client-key-data: {key}
"#,
            ca = b64("CA"),
            cert = b64("CERT"),
            key = b64("KEY"),
        );
        assert!(Kubeconfig::parse(&text)
            .unwrap_err()
            .to_string()
            .contains("missing"));
    }
}
