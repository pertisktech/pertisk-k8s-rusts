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
        let value: Value = serde_yaml::from_str(text).map_err(ApiError::message)?;
        let cluster = &value["clusters"][0]["cluster"];
        let user = &value["users"][0];
        let server = cluster["server"]
            .as_str()
            .ok_or_else(|| ApiError::message("kubeconfig is missing clusters[0].cluster.server"))?
            .to_string();
        let ca_pem = decode_pem(cluster["certificate-authority-data"].as_str())?;
        let cert_pem = decode_pem(user["user"]["client-certificate-data"].as_str())?;
        let key_pem = decode_pem(user["user"]["client-key-data"].as_str())?;
        let user_name = user["name"].as_str().unwrap_or("").to_string();
        Ok(Self {
            server,
            ca_pem,
            cert_pem,
            key_pem,
            user: user_name,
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

fn decode_pem(value: Option<&str>) -> Result<String, ApiError> {
    let Some(value) = value else {
        return Err(ApiError::message("kubeconfig is missing certificate data"));
    };
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(value.trim())
        .map_err(ApiError::message)?;
    String::from_utf8(bytes).map_err(ApiError::message)
}
