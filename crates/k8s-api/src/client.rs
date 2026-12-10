use std::net::SocketAddr;
use std::sync::{Arc, Once};
use std::time::Duration;

use bytes::Bytes;
use h3_quinn::quinn::{self, crypto::rustls::QuicClientConfig};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use crate::kubeconfig::Kubeconfig;
use crate::ApiError;

static CRYPTO: Once = Once::new();

pub(crate) fn install_crypto() {
    CRYPTO.call_once(|| {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });
}

#[derive(Clone, Debug)]
pub struct Client {
    pub addr: SocketAddr,
    pub server_name: String,
    pub ca_pem: String,
    pub cert_pem: String,
    pub key_pem: String,
}

impl Client {
    pub fn from_kubeconfig_file(path: &std::path::Path) -> Result<Self, ApiError> {
        let text = std::fs::read_to_string(path).map_err(|err| {
            ApiError::message(format!("read {}: {err}", path.display()))
        })?;
        let config = Kubeconfig::parse(&text)?;
        let addr = config.socket_addr()?;
        Ok(Self {
            addr,
            server_name: config.server_name(),
            ca_pem: config.ca_pem,
            cert_pem: config.cert_pem,
            key_pem: config.key_pem,
        })
    }

    pub fn request(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        timeout: Duration,
    ) -> Result<(u16, Vec<u8>), ApiError> {
        self.exchange_sync(method, path, body, &[], timeout)
    }

    pub fn pod_logs(&self, namespace: &str, name: &str) -> Result<Vec<u8>, ApiError> {
        let path = format!("/api/v1/namespaces/{namespace}/pods/{name}/log");
        let (status, body) = self.request("GET", &path, b"", Duration::from_secs(5))?;
        if status >= 400 {
            return Err(ApiError::Status {
                code: status,
                body: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        Ok(body)
    }

    pub fn port_forward(
        &self,
        namespace: &str,
        name: &str,
        port: u16,
        payload: &[u8],
    ) -> Result<Vec<u8>, ApiError> {
        let path = format!("/api/v1/namespaces/{namespace}/pods/{name}/portforward?port={port}");
        let (status, body) = self.exchange_sync(
            "POST",
            &path,
            payload,
            &[
                (crate::exec::PROTOCOL_HEADER, crate::exec::port_forward_protocol()),
                ("content-type", "application/octet-stream"),
            ],
            Duration::from_secs(5),
        )?;
        if status >= 400 {
            return Err(ApiError::Status {
                code: status,
                body: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        Ok(body)
    }

    fn exchange_sync(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        headers: &[(&str, &str)],
        timeout: Duration,
    ) -> Result<(u16, Vec<u8>), ApiError> {
        let client = self.clone();
        let method = method.to_string();
        let path = path.to_string();
        let body = body.to_vec();
        let headers: Vec<(String, String)> = headers
            .iter()
            .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
            .collect();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(ApiError::message)?;
        runtime.block_on(async move {
            let header_refs: Vec<(&str, &str)> = headers
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_str()))
                .collect();
            tokio::time::timeout(
                timeout,
                client.exchange(&method, &path, &body, &header_refs),
            )
            .await
            .map_err(|_| ApiError::Unreachable(format!("timed out talking to {}", client.addr)))?
        })
    }

    pub fn exec_pod(
        &self,
        namespace: &str,
        name: &str,
        command: &[String],
        protocol: &str,
    ) -> Result<crate::exec::ExecOutput, ApiError> {
        let path = format!(
            "/api/v1/namespaces/{namespace}/pods/{name}/exec?{}",
            crate::exec::exec_query(command)
        );
        let client = self.clone();
        let protocol = protocol.to_string();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(ApiError::message)?;
        let (status, body) = runtime.block_on(async move {
            tokio::time::timeout(
                Duration::from_secs(15),
                client.exchange(
                    "POST",
                    &path,
                    b"",
                    &[
                        (crate::exec::PROTOCOL_HEADER, protocol.as_str()),
                        ("content-type", "application/octet-stream"),
                    ],
                ),
            )
            .await
            .map_err(|_| ApiError::Unreachable(format!("timed out talking to {}", client.addr)))?
        })?;
        if status >= 400 {
            return Err(ApiError::Status {
                code: status,
                body: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        crate::exec::decode_output(&body)
    }

    pub fn get_json(&self, path: &str) -> Result<serde_json::Value, ApiError> {
        let (status, body) = self.request("GET", path, b"", Duration::from_secs(2))?;
        if status == 404 {
            return Err(ApiError::Status {
                code: status,
                body: String::from_utf8_lossy(&body).to_string(),
            });
        }
        if status >= 400 {
            return Err(ApiError::Status {
                code: status,
                body: String::from_utf8_lossy(&body).to_string(),
            });
        }
        serde_json::from_slice(&body).map_err(ApiError::message)
    }

    pub fn put_json(&self, path: &str, value: &serde_json::Value) -> Result<(u16, serde_json::Value), ApiError> {
        let body = serde_json::to_vec(value).map_err(ApiError::message)?;
        let (status, response) = self.request("PUT", path, &body, Duration::from_secs(2))?;
        if status >= 400 {
            return Err(ApiError::Status {
                code: status,
                body: String::from_utf8_lossy(&response).to_string(),
            });
        }
        let parsed = serde_json::from_slice(&response).unwrap_or(serde_json::Value::Null);
        Ok((status, parsed))
    }

    pub(crate) async fn exchange(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        headers: &[(&str, &str)],
    ) -> Result<(u16, Vec<u8>), ApiError> {
        install_crypto();
        let mut roots = rustls::RootCertStore::empty();
        for cert in load_certs(&self.ca_pem)? {
            roots.add(cert).map_err(ApiError::message)?;
        }
        let mut tls = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(load_certs(&self.cert_pem)?, load_key(&self.key_pem)?)
            .map_err(ApiError::message)?;
        tls.alpn_protocols = vec![b"h3".to_vec()];
        let mut endpoint = quinn::Endpoint::client("0.0.0.0:0".parse().expect("unspecified"))
            .map_err(|err| ApiError::Unreachable(err.to_string()))?;
        let crypto = QuicClientConfig::try_from(tls).map_err(ApiError::message)?;
        endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(crypto)));
        let connecting = endpoint
            .connect(self.addr, &self.server_name)
            .map_err(|err| ApiError::Unreachable(err.to_string()))?;
        let connection = connecting
            .await
            .map_err(|err| ApiError::Unreachable(err.to_string()))?;
        let (mut driver, mut send_request) = h3::client::new(h3_quinn::Connection::new(connection))
            .await
            .map_err(ApiError::message)?;
        let drive = async move { futures::future::poll_fn(|cx| driver.poll_close(cx)).await };
        let payload = Bytes::copy_from_slice(body);
        let method = method.to_string();
        let uri = format!("https://{}{path}", self.server_name);
        let headers: Vec<(String, String)> = headers
            .iter()
            .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
            .collect();
        let request = async move {
            let mut builder = http::Request::builder().method(method.as_str()).uri(uri);
            let mut has_type = false;
            for (name, value) in &headers {
                if name.eq_ignore_ascii_case("content-type") {
                    has_type = true;
                }
                builder = builder.header(name, value);
            }
            if !payload.is_empty() && !has_type {
                builder = builder.header("content-type", "application/json");
            }
            let request = builder.body(()).map_err(ApiError::message)?;
            let mut stream = send_request
                .send_request(request)
                .await
                .map_err(ApiError::message)?;
            if !payload.is_empty() {
                stream.send_data(payload).await.map_err(ApiError::message)?;
            }
            stream.finish().await.map_err(ApiError::message)?;
            let response = stream.recv_response().await.map_err(ApiError::message)?;
            let status = response.status().as_u16();
            let mut payload = Vec::new();
            while let Some(mut chunk) = stream.recv_data().await.map_err(ApiError::message)? {
                use bytes::Buf;
                let bytes = chunk.copy_to_bytes(chunk.remaining());
                payload.extend_from_slice(&bytes);
            }
            Ok::<_, ApiError>((status, payload))
        };
        let (result, _) = tokio::join!(request, drive);
        endpoint.close(0u32.into(), b"done");
        result
    }
}

pub(crate) fn load_certs(pem: &str) -> Result<Vec<CertificateDer<'static>>, ApiError> {
    rustls_pemfile::certs(&mut pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(ApiError::message)
}

pub(crate) fn load_key(pem: &str) -> Result<PrivateKeyDer<'static>, ApiError> {
    rustls_pemfile::private_key(&mut pem.as_bytes())
        .map_err(ApiError::message)?
        .ok_or_else(|| ApiError::message("missing private key"))
}
