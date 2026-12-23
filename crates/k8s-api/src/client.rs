use std::net::SocketAddr;
use std::sync::{Arc, Once};
use std::time::Duration;

use bytes::Bytes;
use h3_quinn::quinn::{self, crypto::rustls::QuicClientConfig};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use crate::kubeconfig::Kubeconfig;
use crate::ApiError;

static CRYPTO: Once = Once::new();

/// `PERTISK_H3_POOL=0` restores one QUIC connection per request.
fn pool_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("PERTISK_H3_POOL").map_or(true, |v| v != "0"))
}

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

static SERVER_OVERRIDE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
static REQUEST_TIMEOUT: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();

/// `kubectl --server`: use this apiserver instead of the kubeconfig's.
pub fn set_server_override(server: &str) {
    let _ = SERVER_OVERRIDE.set(server.to_string());
}

/// `kubectl --request-timeout`: replaces every per-request timeout.
pub fn set_request_timeout(timeout: Duration) {
    let _ = REQUEST_TIMEOUT.set(timeout);
}

fn pick_healthy_endpoint(primary: SocketAddr) -> SocketAddr {
    let Ok(raw) = std::env::var("PERTISK_APISERVER_ENDPOINTS") else {
        return primary;
    };
    let mut candidates: Vec<SocketAddr> = raw
        .split(',')
        .filter_map(|s| {
            let trimmed = s
                .trim()
                .trim_start_matches("https://")
                .trim_start_matches("http://");
            trimmed.parse::<SocketAddr>().ok()
        })
        .collect();
    if !candidates.contains(&primary) {
        candidates.insert(0, primary);
    }
    let timeout = Duration::from_millis(500);
    for addr in &candidates {
        if std::net::TcpStream::connect_timeout(addr, timeout).is_ok() {
            return *addr;
        }
    }
    primary
}

impl Client {
    pub fn from_kubeconfig_file(path: &std::path::Path) -> Result<Self, ApiError> {
        Self::from_kubeconfig_file_context(path, None)
    }

    pub fn from_kubeconfig_file_context(
        path: &std::path::Path,
        context: Option<&str>,
    ) -> Result<Self, ApiError> {
        let text = std::fs::read_to_string(path).map_err(|err| {
            ApiError::message(format!("read {}: {err}", path.display()))
        })?;
        let mut config = Kubeconfig::parse_with_context(&text, context)?;
        let addr = match SERVER_OVERRIDE.get() {
            Some(server) => {
                config.server = server.clone();
                config.socket_addr()?
            }
            None => pick_healthy_endpoint(config.socket_addr()?),
        };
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
        self.pod_logs_query(namespace, name, "")
    }

    /// `query` is an encoded PodLogOptions query (`container=..&tailLines=..`).
    pub fn pod_logs_query(&self, namespace: &str, name: &str, query: &str) -> Result<Vec<u8>, ApiError> {
        let mut path = format!("/api/v1/namespaces/{namespace}/pods/{name}/log");
        if !query.is_empty() {
            path.push('?');
            path.push_str(query);
        }
        let (status, body) = self.request("GET", &path, b"", Duration::from_secs(5))?;
        if status >= 400 {
            return Err(ApiError::Status {
                code: status,
                body: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        Ok(body)
    }

    /// `kubectl logs -f`: hand each chunk to `sink` until the server ends the
    /// stream or `sink` returns false.
    pub fn follow_pod_logs(
        &self,
        namespace: &str,
        name: &str,
        query: &str,
        mut sink: impl FnMut(&[u8]) -> bool,
    ) -> Result<(), ApiError> {
        let path = format!("/api/v1/namespaces/{namespace}/pods/{name}/log?{query}");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(ApiError::message)?;
        runtime.block_on(async {
            let mut stream = tokio::time::timeout(Duration::from_secs(10), self.open_watch_stream(&path, None, None))
                .await
                .map_err(|_| ApiError::Unreachable(format!("timed out talking to {}", self.addr)))??;
            if stream.status >= 400 {
                let body = stream.drain_remaining().await.unwrap_or_default();
                return Err(ApiError::Status {
                    code: stream.status,
                    body: String::from_utf8_lossy(&body).into_owned(),
                });
            }
            while let Some(chunk) = stream.next_chunk().await? {
                if !chunk.is_empty() && !sink(&chunk) {
                    break;
                }
            }
            Ok(())
        })
    }

    /// Call the API with a bearer token and no client certificate.
    pub fn request_bearer(
        &self,
        token: &str,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Result<(u16, Vec<u8>), ApiError> {
        let tls = anonymous_client_config(&self.ca_pem)?;
        let authorization = format!("Bearer {token}");
        let headers: &[(&str, &str)] = if token.is_empty() {
            &[]
        } else {
            &[("authorization", authorization.as_str())]
        };
        block_round_trip(
            self.addr,
            &self.server_name,
            tls,
            method,
            path,
            body,
            headers,
        )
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
            Duration::from_secs(30),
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
        let timeout = REQUEST_TIMEOUT.get().copied().unwrap_or(timeout);
        let client = self.clone();
        let method = method.to_string();
        let path = path.to_string();
        let body = body.to_vec();
        let headers: Vec<(String, String)> = headers
            .iter()
            .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
            .collect();
        if pool_enabled() {
            let handle = crate::h3pool::runtime().spawn(async move {
                tokio::time::timeout(timeout, client.pooled_exchange(&method, &path, &body, &headers))
                    .await
                    .map_err(|_| ApiError::Unreachable(format!("timed out talking to {}", client.addr)))?
            });
            return futures::executor::block_on(handle).map_err(ApiError::message)?;
        }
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

    fn mtls_config(&self) -> Result<rustls::ClientConfig, ApiError> {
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
        Ok(tls)
    }

    /// Unary request on the process-wide HTTP/3 connection pool. Must run on
    /// the pool runtime, which owns the pooled connections' drivers.
    async fn pooled_exchange(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        headers: &[(String, String)],
    ) -> Result<(u16, Vec<u8>), ApiError> {
        let identity = crate::h3pool::Identity {
            addr: self.addr,
            server_name: &self.server_name,
            ca_pem: &self.ca_pem,
            cert_pem: &self.cert_pem,
            key_pem: &self.key_pem,
        };
        crate::h3pool::round_trip(identity, || self.mtls_config(), method, path, body, headers).await
    }

    pub fn exec_pod(
        &self,
        namespace: &str,
        name: &str,
        command: &[String],
        protocol: &str,
    ) -> Result<crate::exec::ExecOutput, ApiError> {
        self.exec_pod_in_container(namespace, name, None, command, protocol)
    }

    pub fn exec_pod_in_container(
        &self,
        namespace: &str,
        name: &str,
        container: Option<&str>,
        command: &[String],
        protocol: &str,
    ) -> Result<crate::exec::ExecOutput, ApiError> {
        self.exec_pod_in_container_opts(namespace, name, container, command, protocol, false, false)
    }

    pub fn exec_pod_in_container_opts(
        &self,
        namespace: &str,
        name: &str,
        container: Option<&str>,
        command: &[String],
        protocol: &str,
        stdin: bool,
        tty: bool,
    ) -> Result<crate::exec::ExecOutput, ApiError> {
        let path = format!(
            "/api/v1/namespaces/{namespace}/pods/{name}/exec?{}",
            crate::exec::exec_query_options(command, container, stdin, tty)
        );
        self.open_exec_streams(&path, protocol)
    }

    /// `kubectl exec -i[t]`: stream local stdin to a live process and copy its
    /// output as it arrives. Returns the remote exit code.
    pub fn exec_pod_streaming(
        &self,
        namespace: &str,
        name: &str,
        container: Option<&str>,
        command: &[String],
        protocol: &str,
        tty: bool,
        size: (u16, u16),
    ) -> Result<u8, ApiError> {
        let path = format!(
            "/api/v1/namespaces/{namespace}/pods/{name}/exec?{}",
            crate::exec::exec_query_options(command, container, true, tty)
        );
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
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Option<Vec<u8>>>();
        std::thread::spawn(move || {
            let mut stdin = std::io::stdin().lock();
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                match std::io::Read::read(&mut stdin, &mut buf) {
                    Ok(0) | Err(_) => {
                        let _ = tx.send(None);
                        return;
                    }
                    Ok(n) => {
                        if tx.send(Some(buf[..n].to_vec())).is_err() {
                            return;
                        }
                    }
                }
            }
        });
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(ApiError::message)?;
        let addr = self.addr;
        let server_name = self.server_name.clone();
        let protocol = protocol.to_string();
        runtime.block_on(exec_live(addr, &server_name, tls, &path, &protocol, size, rx))
    }

    pub fn attach_pod(
        &self,
        namespace: &str,
        name: &str,
        protocol: &str,
    ) -> Result<crate::exec::ExecOutput, ApiError> {
        let path = format!("/api/v1/namespaces/{namespace}/pods/{name}/attach");
        self.open_exec_streams(&path, protocol)
    }

    fn open_exec_streams(&self, path: &str, protocol: &str) -> Result<crate::exec::ExecOutput, ApiError> {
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
        let addr = self.addr;
        let server_name = self.server_name.clone();
        let path = path.to_string();
        let protocol = protocol.to_string();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(ApiError::message)?;
        runtime.block_on(async move {
            // Match apiserver→kubelet exec proxy budget so interactive shells
            // are not cut off by the client first.
            tokio::time::timeout(
                Duration::from_secs(60 * 60),
                exec_channels(addr, &server_name, tls, &path, &protocol),
            )
            .await
            .map_err(|_| ApiError::Unreachable(format!("timed out talking to {addr}")))?
        })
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
        self.write_json("PUT", path, value)
    }

    pub fn post_json(&self, path: &str, value: &serde_json::Value) -> Result<(u16, serde_json::Value), ApiError> {
        self.write_json("POST", path, value)
    }

    fn write_json(
        &self,
        method: &str,
        path: &str,
        value: &serde_json::Value,
    ) -> Result<(u16, serde_json::Value), ApiError> {
        let body = serde_json::to_vec(value).map_err(ApiError::message)?;
        let (status, response) = self.request(method, path, &body, Duration::from_secs(2))?;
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
        if pool_enabled() {
            let client = self.clone();
            let method = method.to_string();
            let path = path.to_string();
            let body = body.to_vec();
            let headers: Vec<(String, String)> = headers
                .iter()
                .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
                .collect();
            return crate::h3pool::runtime()
                .spawn(async move { client.pooled_exchange(&method, &path, &body, &headers).await })
                .await
                .map_err(ApiError::message)?;
        }
        let tls = self.mtls_config()?;
        http_round_trip(self.addr, &self.server_name, tls, method, path, body, headers).await
    }

    /// Unary proxy used by `kube-api-gateway`: mTLS as the gateway identity,
    /// optional inbound `Authorization` forwarded so SA tokens stay authoritative.
    pub(crate) async fn exchange_with_auth(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        authorization: Option<&str>,
        content_type: Option<&str>,
        accept: Option<&str>,
    ) -> Result<(u16, String, Vec<u8>), ApiError> {
        let mut headers: Vec<(&str, &str)> = Vec::new();
        if let Some(auth) = authorization {
            headers.push(("authorization", auth));
        }
        if let Some(ct) = content_type {
            headers.push(("content-type", ct));
        }
        if let Some(a) = accept {
            headers.push(("accept", a));
        }
        let (status, payload) = self.exchange(method, path, body, &headers).await?;
        let ct = if payload.first() == Some(&b'{') || payload.first() == Some(&b'[') {
            "application/json"
        } else {
            "application/octet-stream"
        };
        Ok((status, ct.to_string(), payload))
    }

    /// Open a long-lived HTTP/3 watch and stream raw response chunks.
    pub(crate) async fn open_watch_stream(
        &self,
        path: &str,
        authorization: Option<&str>,
        accept: Option<&str>,
    ) -> Result<WatchProxyStream, ApiError> {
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
        endpoint.set_default_client_config(quic_client_config(crypto));
        let connection = endpoint
            .connect(self.addr, &self.server_name)
            .map_err(|err| ApiError::Unreachable(err.to_string()))?
            .await
            .map_err(|err| ApiError::Unreachable(err.to_string()))?;
        let (mut driver, mut send_request) = h3::client::new(h3_quinn::Connection::new(connection))
            .await
            .map_err(ApiError::message)?;
        let drive_task = tokio::spawn(async move {
            let _ = futures::future::poll_fn(|cx| driver.poll_close(cx)).await;
        });
        let mut builder = http::Request::builder()
            .method("GET")
            .uri(format!("https://{}{}", self.server_name, path));
        if let Some(auth) = authorization {
            builder = builder.header("authorization", auth);
        }
        if let Some(a) = accept {
            builder = builder.header("accept", a);
        }
        let request = builder.body(()).map_err(ApiError::message)?;
        let mut stream = send_request
            .send_request(request)
            .await
            .map_err(ApiError::message)?;
        stream.finish().await.map_err(ApiError::message)?;
        let response = stream.recv_response().await.map_err(ApiError::message)?;
        let status = response.status().as_u16();
        Ok(WatchProxyStream {
            status,
            stream,
            _send_request: send_request,
            _endpoint: endpoint,
            _drive: drive_task,
        })
    }

    /// Read `kube-public/cluster-info` without trusting the server certificate yet.
    /// The caller checks the CA public-key hash before using the result.
    pub fn discover_cluster_ca(addr: SocketAddr) -> Result<String, ApiError> {
        let (status, body) = block_round_trip(addr, "localhost", insecure_client_config()?, "GET", CLUSTER_INFO, b"", &[])?;
        if status >= 400 {
            return Err(ApiError::Status {
                code: status,
                body: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        let object: serde_json::Value = serde_json::from_slice(&body).map_err(ApiError::message)?;
        let kubeconfig = object["data"]["kubeconfig"]
            .as_str()
            .ok_or_else(|| ApiError::message("cluster-info is missing data.kubeconfig"))?;
        let parsed: serde_yaml::Value = serde_yaml::from_str(kubeconfig).map_err(ApiError::message)?;
        let encoded = parsed["clusters"][0]["cluster"]["certificate-authority-data"]
            .as_str()
            .ok_or_else(|| ApiError::message("cluster-info kubeconfig has no CA"))?;
        let bytes = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded.trim())
            .map_err(ApiError::message)?;
        String::from_utf8(bytes).map_err(ApiError::message)
    }

    /// Ask the apiserver to sign a kubelet client certificate for `node_name`.
    pub fn bootstrap_kubelet_cert(
        addr: SocketAddr,
        server_name: &str,
        ca_pem: &str,
        token: &str,
        node_name: &str,
    ) -> Result<(String, String, Option<(String, String)>), ApiError> {
        let body = serde_json::to_vec(&serde_json::json!({"nodeName": node_name})).map_err(ApiError::message)?;
        let authorization = format!("Bearer {token}");
        let (status, response) = block_round_trip(
            addr,
            server_name,
            anonymous_client_config(ca_pem)?,
            "POST",
            "/api/v1/bootstrap/kubelet",
            &body,
            &[("authorization", authorization.as_str())],
        )?;
        if status >= 400 {
            return Err(ApiError::Status {
                code: status,
                body: String::from_utf8_lossy(&response).into_owned(),
            });
        }
        let parsed: serde_json::Value = serde_json::from_slice(&response).map_err(ApiError::message)?;
        let cert = parsed["cert"]
            .as_str()
            .ok_or_else(|| ApiError::message("bootstrap response has no cert"))?
            .to_string();
        let key = parsed["key"]
            .as_str()
            .ok_or_else(|| ApiError::message("bootstrap response has no key"))?
            .to_string();
        let serving = match (parsed["servingCert"].as_str(), parsed["servingKey"].as_str()) {
            (Some(serving_cert), Some(serving_key)) => {
                Some((serving_cert.to_string(), serving_key.to_string()))
            }
            _ => None,
        };
        Ok((cert, key, serving))
    }

    /// Download the sealed control-plane certificate bundle with a bootstrap token.
    pub fn download_sealed_certs(
        addr: SocketAddr,
        server_name: &str,
        ca_pem: &str,
        token: &str,
    ) -> Result<String, ApiError> {
        let authorization = format!("Bearer {token}");
        let (status, response) = block_round_trip(
            addr,
            server_name,
            anonymous_client_config(ca_pem)?,
            "GET",
            "/api/v1/bootstrap/certs",
            b"",
            &[("authorization", authorization.as_str())],
        )?;
        if status >= 400 {
            return Err(ApiError::Status {
                code: status,
                body: String::from_utf8_lossy(&response).into_owned(),
            });
        }
        let parsed: serde_json::Value = serde_json::from_slice(&response).map_err(ApiError::message)?;
        parsed["encrypted"]
            .as_str()
            .map(str::to_string)
            .ok_or_else(|| ApiError::message("bootstrap certs response has no encrypted bundle"))
    }

    /// Hold one HTTP/3 connection open and read newline-delimited watch events.
    pub(crate) async fn stream_watches(
        &self,
        paths: &[String],
        notes: std::sync::mpsc::Sender<WatchNote>,
        mut stop: tokio::sync::oneshot::Receiver<()>,
    ) -> Result<(), ApiError> {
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
        endpoint.set_default_client_config(quic_client_config(crypto));
        let connection = endpoint
            .connect(self.addr, &self.server_name)
            .map_err(|err| ApiError::Unreachable(err.to_string()))?
            .await
            .map_err(|err| ApiError::Unreachable(err.to_string()))?;
        let (mut driver, mut send_request) = h3::client::new(h3_quinn::Connection::new(connection))
            .await
            .map_err(ApiError::message)?;
        let drive = std::future::poll_fn(move |cx| driver.poll_close(cx));
        tokio::pin!(drive);
        let mut joins = Vec::new();
        let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
        for path in paths {
            let mut stream = {
                let request = http::Request::builder()
                    .method("GET")
                    .uri(format!("https://{}{}", self.server_name, watch_query(path)))
                    .body(())
                    .map_err(ApiError::message)?;
                let mut opening = std::pin::pin!(send_request.send_request(request));
                loop {
                    tokio::select! {
                        _ = &mut stop => {
                            finish_readers(&endpoint, joins, &mut drive).await;
                            return Err(ApiError::message("watch stopped"));
                        }
                        result = &mut opening => break result.map_err(ApiError::message)?,
                        err = &mut drive => {
                            finish_readers(&endpoint, joins, &mut drive).await;
                            return Err(ApiError::message(format!("watch closed: {err}")));
                        }
                    }
                }
            };
            {
                let mut finishing = std::pin::pin!(stream.finish());
                loop {
                    tokio::select! {
                        _ = &mut stop => {
                            finish_readers(&endpoint, joins, &mut drive).await;
                            return Err(ApiError::message("watch stopped"));
                        }
                        result = &mut finishing => {
                            result.map_err(ApiError::message)?;
                            break;
                        }
                        err = &mut drive => {
                            finish_readers(&endpoint, joins, &mut drive).await;
                            return Err(ApiError::message(format!("watch closed: {err}")));
                        }
                    }
                }
            }
            let response = {
                let mut waiting = std::pin::pin!(stream.recv_response());
                loop {
                    tokio::select! {
                        _ = &mut stop => {
                            finish_readers(&endpoint, joins, &mut drive).await;
                            return Err(ApiError::message("watch stopped"));
                        }
                        result = &mut waiting => break result.map_err(ApiError::message)?,
                        err = &mut drive => {
                            finish_readers(&endpoint, joins, &mut drive).await;
                            return Err(ApiError::message(format!("watch closed: {err}")));
                        }
                    }
                }
            };
            let status = response.status().as_u16();
            if status >= 400 {
                let detail = watch_error_body(&mut stream).await;
                finish_readers(&endpoint, joins, &mut drive).await;
                return Err(ApiError::Status {
                    code: status,
                    body: if detail.is_empty() {
                        format!("watch {path} failed")
                    } else {
                        format!("watch {path} failed: {detail}")
                    },
                });
            }
            let task_notes = notes.clone();
            let done_tx = done_tx.clone();
            joins.push(tokio::spawn(async move {
                let result = read_watch_stream(stream, task_notes).await;
                let _ = done_tx.send(result);
            }));
            let _ = notes.send(WatchNote::Ready);
        }
        drop(done_tx);
        let failure = loop {
            tokio::select! {
                _ = &mut stop => break Err(ApiError::message("watch stopped")),
                err = &mut drive => break Err(ApiError::message(format!("watch closed: {err}"))),
                result = done_rx.recv() => {
                    break match result {
                        Some(Err(err)) => Err(err),
                        _ => Err(ApiError::message("watch closed")),
                    };
                }
            }
        };
        finish_readers(&endpoint, joins, &mut drive).await;
        failure
    }
}

const CLUSTER_INFO: &str = "/api/v1/namespaces/kube-public/configmaps/cluster-info";

fn block_round_trip(
    addr: SocketAddr,
    server_name: &str,
    tls: rustls::ClientConfig,
    method: &str,
    path: &str,
    body: &[u8],
    headers: &[(&str, &str)],
) -> Result<(u16, Vec<u8>), ApiError> {
    let server_name = server_name.to_string();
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
            Duration::from_secs(5),
            http_round_trip(
                addr,
                &server_name,
                tls,
                &method,
                &path,
                &body,
                &header_refs,
            ),
        )
        .await
        .map_err(|_| ApiError::Unreachable(format!("timed out talking to {addr}")))?
    })
}

fn insecure_client_config() -> Result<rustls::ClientConfig, ApiError> {
    install_crypto();
    let mut tls = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAnyCert))
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    Ok(tls)
}

fn anonymous_client_config(ca_pem: &str) -> Result<rustls::ClientConfig, ApiError> {
    install_crypto();
    let mut roots = rustls::RootCertStore::empty();
    for cert in load_certs(ca_pem)? {
        roots.add(cert).map_err(ApiError::message)?;
    }
    let mut tls = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    Ok(tls)
}

#[derive(Debug)]
struct AcceptAnyCert;

impl rustls::client::danger::ServerCertVerifier for AcceptAnyCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::aws_lc_rs::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

async fn http_round_trip(
    addr: SocketAddr,
    server_name: &str,
    tls: rustls::ClientConfig,
    method: &str,
    path: &str,
    body: &[u8],
    headers: &[(&str, &str)],
) -> Result<(u16, Vec<u8>), ApiError> {
    let mut endpoint = quinn::Endpoint::client("0.0.0.0:0".parse().expect("unspecified"))
        .map_err(|err| ApiError::Unreachable(err.to_string()))?;
    let crypto = QuicClientConfig::try_from(tls).map_err(ApiError::message)?;
    endpoint.set_default_client_config(quic_client_config(crypto));
    let connection = endpoint
        .connect(addr, server_name)
        .map_err(|err| ApiError::Unreachable(err.to_string()))?
        .await
        .map_err(|err| ApiError::Unreachable(err.to_string()))?;
    let (mut driver, mut send_request) = h3::client::new(h3_quinn::Connection::new(connection))
        .await
        .map_err(ApiError::message)?;
    let drive = async move { futures::future::poll_fn(|cx| driver.poll_close(cx)).await };
    let payload = Bytes::copy_from_slice(body);
    let method = method.to_string();
    let uri = format!("https://{server_name}{path}");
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
    close_endpoint(&endpoint, b"done").await;
    result
}

/// Close `endpoint` and give its driver a moment to put CONNECTION_CLOSE on the
/// wire. Callers drop a per-request runtime right after, and without this the
/// server never learns the connection ended and keeps it open.
async fn close_endpoint(endpoint: &quinn::Endpoint, reason: &[u8]) {
    endpoint.close(0u32.into(), reason);
    let _ = tokio::time::timeout(Duration::from_millis(5), endpoint.wait_idle()).await;
}

async fn exec_channels(
    addr: SocketAddr,
    server_name: &str,
    tls: rustls::ClientConfig,
    path: &str,
    protocol: &str,
) -> Result<crate::exec::ExecOutput, ApiError> {
    let mut endpoint = quinn::Endpoint::client("0.0.0.0:0".parse().expect("unspecified"))
        .map_err(|err| ApiError::Unreachable(err.to_string()))?;
    let crypto = QuicClientConfig::try_from(tls).map_err(ApiError::message)?;
    endpoint.set_default_client_config(quic_client_config(crypto));
    let connection = endpoint
        .connect(addr, server_name)
        .map_err(|err| ApiError::Unreachable(err.to_string()))?
        .await
        .map_err(|err| ApiError::Unreachable(err.to_string()))?;
    let (mut driver, mut send_request) = h3::client::new(h3_quinn::Connection::new(connection))
        .await
        .map_err(ApiError::message)?;
    let drive = async move { futures::future::poll_fn(|cx| driver.poll_close(cx)).await };
    let mut drive = std::pin::pin!(drive);
    let headers = [
        (crate::exec::PROTOCOL_HEADER, protocol),
        ("content-type", "application/octet-stream"),
    ];
    let joiner = if path.contains('?') { "&" } else { "?" };
    let (status, body) = channel_round(
        &mut send_request,
        &mut drive,
        server_name,
        "POST",
        &format!("{path}{joiner}stream=open"),
        b"",
        &headers,
    )
    .await?;
    if status >= 400 {
        close_endpoint(&endpoint, b"done").await;
        return Err(ApiError::Status {
            code: status,
            body: String::from_utf8_lossy(&body).into_owned(),
        });
    }
    let session = String::from_utf8_lossy(&body).trim().to_string();
    let base = format!("{path}{joiner}session={session}");
    let resize_stream = k8s_transport::CommandStream::Resize.id();
    let stdin_stream = k8s_transport::CommandStream::StdIn.id();
    let stdout_stream = k8s_transport::CommandStream::StdOut.id();
    let stderr_stream = k8s_transport::CommandStream::StdErr.id();
    let error_stream = k8s_transport::CommandStream::Error.id();
    let close_stream = k8s_transport::CommandStream::Close.id();
    let (_, resize) = channel_round(
        &mut send_request,
        &mut drive,
        server_name,
        "POST",
        &format!("{base}&stream={resize_stream}"),
        br#"{"width":80,"height":24}"#,
        &headers,
    )
    .await?;
    let _ = channel_round(
        &mut send_request,
        &mut drive,
        server_name,
        "POST",
        &format!("{base}&stream={stdin_stream}"),
        b"",
        &headers,
    )
    .await?;
    let (_, stdout) = channel_round(
        &mut send_request,
        &mut drive,
        server_name,
        "GET",
        &format!("{base}&stream={stdout_stream}"),
        b"",
        &headers,
    )
    .await?;
    let (_, stderr) = channel_round(
        &mut send_request,
        &mut drive,
        server_name,
        "GET",
        &format!("{base}&stream={stderr_stream}"),
        b"",
        &headers,
    )
    .await?;
    let (_, message) = channel_round(
        &mut send_request,
        &mut drive,
        server_name,
        "GET",
        &format!("{base}&stream={error_stream}"),
        b"",
        &headers,
    )
    .await?;
    let (_, close) = channel_round(
        &mut send_request,
        &mut drive,
        server_name,
        "GET",
        &format!("{base}&stream={close_stream}"),
        b"",
        &headers,
    )
    .await?;
    close_endpoint(&endpoint, b"done").await;
    Ok(crate::exec::ExecOutput {
        stdout,
        stderr,
        message: String::from_utf8_lossy(&message).into_owned(),
        code: close.first().copied().unwrap_or(1),
        resize: String::from_utf8_lossy(&resize).into_owned(),
    })
}

const STDIN_POST_MAX: usize = 1024 * 1024;

async fn exec_live(
    addr: SocketAddr,
    server_name: &str,
    tls: rustls::ClientConfig,
    path: &str,
    protocol: &str,
    (width, height): (u16, u16),
    mut input: tokio::sync::mpsc::UnboundedReceiver<Option<Vec<u8>>>,
) -> Result<u8, ApiError> {
    use std::io::Write;
    let mut endpoint = quinn::Endpoint::client("0.0.0.0:0".parse().expect("unspecified"))
        .map_err(|err| ApiError::Unreachable(err.to_string()))?;
    let crypto = QuicClientConfig::try_from(tls).map_err(ApiError::message)?;
    endpoint.set_default_client_config(quic_client_config(crypto));
    let connection = endpoint
        .connect(addr, server_name)
        .map_err(|err| ApiError::Unreachable(err.to_string()))?
        .await
        .map_err(|err| ApiError::Unreachable(err.to_string()))?;
    let (mut driver, mut send_request) = h3::client::new(h3_quinn::Connection::new(connection))
        .await
        .map_err(ApiError::message)?;
    let drive = async move { futures::future::poll_fn(|cx| driver.poll_close(cx)).await };
    let mut drive = std::pin::pin!(drive);
    let headers = [
        (crate::exec::PROTOCOL_HEADER, protocol),
        ("content-type", "application/octet-stream"),
    ];
    let joiner = if path.contains('?') { "&" } else { "?" };
    let (_, body) = channel_round(
        &mut send_request,
        &mut drive,
        server_name,
        "POST",
        &format!("{path}{joiner}stream=open"),
        b"",
        &headers,
    )
    .await?;
    let session = String::from_utf8_lossy(&body).trim().to_string();
    let base = format!("{path}{joiner}session={session}");
    let stream_path = |stream: k8s_transport::CommandStream| format!("{base}&stream={}", stream.id());
    let resize = format!(r#"{{"width":{width},"height":{height}}}"#);
    channel_round(
        &mut send_request,
        &mut drive,
        server_name,
        "POST",
        &stream_path(k8s_transport::CommandStream::Resize),
        resize.as_bytes(),
        &headers,
    )
    .await?;
    // The first stdin POST starts the process.
    let stdin_path = stream_path(k8s_transport::CommandStream::StdIn);
    channel_round(&mut send_request, &mut drive, server_name, "POST", &stdin_path, b"", &headers).await?;
    let stdout_path = stream_path(k8s_transport::CommandStream::StdOut);
    let stderr_path = stream_path(k8s_transport::CommandStream::StdErr);
    let mut input_open = true;
    let mut idle = Duration::from_millis(10);
    loop {
        let mut active = false;
        if input_open {
            let mut chunk = Vec::new();
            let mut eof = false;
            while chunk.len() < STDIN_POST_MAX {
                match input.try_recv() {
                    Ok(Some(bytes)) => chunk.extend_from_slice(&bytes),
                    Ok(None) | Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                        eof = true;
                        break;
                    }
                    Err(tokio::sync::mpsc::error::TryRecvError::Empty) => break,
                }
            }
            if !chunk.is_empty() {
                active = true;
                channel_round(&mut send_request, &mut drive, server_name, "POST", &stdin_path, &chunk, &headers)
                    .await?;
            }
            if eof {
                input_open = false;
                channel_round(
                    &mut send_request,
                    &mut drive,
                    server_name,
                    "POST",
                    &format!("{stdin_path}&eof=true"),
                    b"",
                    &headers,
                )
                .await?;
            }
        }
        let (status, out) =
            channel_round(&mut send_request, &mut drive, server_name, "GET", &stdout_path, b"", &headers).await?;
        let (_, err) =
            channel_round(&mut send_request, &mut drive, server_name, "GET", &stderr_path, b"", &headers).await?;
        if !out.is_empty() {
            active = true;
            let mut stdout = std::io::stdout().lock();
            let _ = stdout.write_all(&out);
            let _ = stdout.flush();
        }
        if !err.is_empty() {
            active = true;
            let mut stderr = std::io::stderr().lock();
            let _ = stderr.write_all(&err);
            let _ = stderr.flush();
        }
        if status == 204 {
            break;
        }
        if active {
            idle = Duration::from_millis(10);
            continue;
        }
        if input_open {
            // Wake early when the user types instead of sleeping the full idle interval.
            if let Ok(next) = tokio::time::timeout(idle, input.recv()).await {
                match next {
                    Some(Some(bytes)) => {
                        channel_round(
                            &mut send_request,
                            &mut drive,
                            server_name,
                            "POST",
                            &stdin_path,
                            &bytes,
                            &headers,
                        )
                        .await?;
                    }
                    Some(None) | None => {
                        input_open = false;
                        channel_round(
                            &mut send_request,
                            &mut drive,
                            server_name,
                            "POST",
                            &format!("{stdin_path}&eof=true"),
                            b"",
                            &headers,
                        )
                        .await?;
                    }
                }
                idle = Duration::from_millis(10);
                continue;
            }
        } else {
            tokio::time::sleep(idle).await;
        }
        idle = (idle * 2).min(Duration::from_millis(200));
    }
    let (_, close) = channel_round(
        &mut send_request,
        &mut drive,
        server_name,
        "GET",
        &stream_path(k8s_transport::CommandStream::Close),
        b"",
        &headers,
    )
    .await?;
    close_endpoint(&endpoint, b"done").await;
    Ok(close.first().copied().unwrap_or(1))
}

async fn channel_round(
    send_request: &mut h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>,
    drive: &mut std::pin::Pin<&mut impl std::future::Future<Output = impl std::fmt::Display>>,
    server_name: &str,
    method: &str,
    path: &str,
    body: &[u8],
    headers: &[(&str, &str)],
) -> Result<(u16, Vec<u8>), ApiError> {
    let payload = Bytes::copy_from_slice(body);
    let mut builder = http::Request::builder()
        .method(method)
        .uri(format!("https://{server_name}{path}"));
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let request = builder.body(()).map_err(ApiError::message)?;
    let request = async {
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
        if status >= 400 {
            return Err(ApiError::Status {
                code: status,
                body: String::from_utf8_lossy(&payload).into_owned(),
            });
        }
        Ok((status, payload))
    };
    tokio::select! {
        result = request => result,
        err = drive.as_mut() => Err(ApiError::message(format!("exec connection closed: {err}"))),
    }
}

pub(crate) enum WatchNote {
    Ready,
    Event(serde_json::Value),
    Failed(String),
}

/// Live HTTP/3 watch body for the TCP gateway to relay.
pub(crate) struct WatchProxyStream {
    pub status: u16,
    stream: h3::client::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
    /// h3 closes the connection (H3_NO_ERROR) once the last `SendRequest` is
    /// dropped, which cut every proxied watch short.
    _send_request: h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>,
    _endpoint: quinn::Endpoint,
    _drive: tokio::task::JoinHandle<()>,
}

impl WatchProxyStream {
    pub async fn next_chunk(&mut self) -> Result<Option<Bytes>, ApiError> {
        use bytes::Buf;
        match self.stream.recv_data().await.map_err(ApiError::message)? {
            Some(mut chunk) => {
                let bytes = chunk.copy_to_bytes(chunk.remaining());
                Ok(Some(bytes))
            }
            None => Ok(None),
        }
    }

    pub async fn drain_remaining(&mut self) -> Result<Vec<u8>, ApiError> {
        let mut payload = Vec::new();
        while let Some(chunk) = self.next_chunk().await? {
            payload.extend_from_slice(&chunk);
            if payload.len() > 8 * 1024 * 1024 {
                break;
            }
        }
        Ok(payload)
    }
}

fn watch_query(path: &str) -> String {
    if path.contains("watch=") {
        path.to_string()
    } else if path.contains('?') {
        format!("{path}&watch=1")
    } else {
        format!("{path}?watch=1")
    }
}

/// The `message` of a rejected watch's Status body, or its raw text.
async fn watch_error_body(
    stream: &mut h3::client::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
) -> String {
    use bytes::Buf;
    let mut body = Vec::new();
    let read = async {
        while let Ok(Some(mut chunk)) = stream.recv_data().await {
            body.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
            if body.len() > 16 * 1024 {
                break;
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(2), read).await;
    match serde_json::from_slice::<serde_json::Value>(&body) {
        Ok(status) if status["message"].is_string() => status["message"].as_str().unwrap_or_default().to_string(),
        _ => String::from_utf8_lossy(&body).trim().to_string(),
    }
}

async fn read_watch_stream(
    mut stream: h3::client::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
    notes: std::sync::mpsc::Sender<WatchNote>,
) -> Result<(), ApiError> {
    let mut buf = Vec::new();
    loop {
        let Some(mut chunk) = stream.recv_data().await.map_err(ApiError::message)? else {
            return Err(ApiError::message("watch closed"));
        };
        use bytes::Buf;
        let bytes = chunk.copy_to_bytes(chunk.remaining());
        buf.extend_from_slice(&bytes);
        if buf.len() > 8 * 1024 * 1024 {
            return Err(ApiError::message("watch event is too large"));
        }
        while let Some(pos) = buf.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = buf.drain(..=pos).collect();
            let line = &line[..line.len() - 1];
            if line.is_empty() {
                continue;
            }
            let event = serde_json::from_slice(line).map_err(ApiError::message)?;
            if notes.send(WatchNote::Event(event)).is_err() {
                return Err(ApiError::message("watch stopped"));
            }
        }
    }
}

fn quic_client_config(crypto: QuicClientConfig) -> quinn::ClientConfig {
    let mut transport = quinn::TransportConfig::default();
    transport.keep_alive_interval(Some(Duration::from_secs(10)));
    // Finite so a watch to a server that vanished without a reset (powered
    // off, partitioned) fails and is reopened instead of hanging for good.
    transport.max_idle_timeout(Some(Duration::from_secs(30).try_into().expect("30s fits IdleTimeout")));
    let mut config = quinn::ClientConfig::new(Arc::new(crypto));
    config.transport_config(Arc::new(transport));
    config
}

async fn finish_readers(
    endpoint: &quinn::Endpoint,
    joins: Vec<tokio::task::JoinHandle<()>>,
    drive: &mut std::pin::Pin<&mut impl std::future::Future>,
) {
    close_endpoint(endpoint, b"stop").await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    for mut join in joins {
        loop {
            tokio::select! {
                _ = &mut join => break,
                _ = &mut *drive => {}
                _ = tokio::time::sleep_until(deadline) => {
                    join.abort();
                    break;
                }
            }
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watch_query_adds_watch_flag() {
        assert_eq!(
            watch_query("/api/v1/pods"),
            "/api/v1/pods?watch=1"
        );
        assert_eq!(
            watch_query("/api/v1/pods?resourceVersion=5"),
            "/api/v1/pods?resourceVersion=5&watch=1"
        );
        assert_eq!(
            watch_query("/api/v1/pods?watch=true"),
            "/api/v1/pods?watch=true"
        );
        assert_eq!(
            watch_query("/api/v1/pods?foo=1&watch=1"),
            "/api/v1/pods?foo=1&watch=1"
        );
    }
}
