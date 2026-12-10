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
        http_round_trip(self.addr, &self.server_name, tls, method, path, body, headers).await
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
    ) -> Result<(String, String), ApiError> {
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
        Ok((cert, key))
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
        endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(crypto)));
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
                finish_readers(&endpoint, joins, &mut drive).await;
                return Err(ApiError::Status {
                    code: status,
                    body: format!("watch {path} failed"),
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
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(crypto)));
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
    endpoint.close(0u32.into(), b"done");
    result
}

pub(crate) enum WatchNote {
    Ready,
    Event(serde_json::Value),
    Failed(String),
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

async fn finish_readers(
    endpoint: &quinn::Endpoint,
    joins: Vec<tokio::task::JoinHandle<()>>,
    drive: &mut std::pin::Pin<&mut impl std::future::Future>,
) {
    endpoint.close(0u32.into(), b"stop");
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
