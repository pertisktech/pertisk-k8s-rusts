//! TCP HTTPS (HTTP/2 + HTTP/1.1) front that re-speaks the API over native HTTP/3.
//!
//! Go clients (Cilium, Helm, metrics-server) cannot speak QUIC. This process
//! terminates their TCP TLS and proxies each request — including long-lived
//! watches — through [`crate::Client`] to a local HTTP/3 apiserver.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::watch;

use crate::client::{install_crypto, load_certs, load_key, Client};
use crate::ApiError;

pub struct GatewayConfig {
    pub listen: SocketAddr,
    pub upstream: SocketAddr,
    pub kubeconfig: std::path::PathBuf,
    pub root_dir: std::path::PathBuf,
}

pub fn run(config: GatewayConfig) -> Result<(), ApiError> {
    install_crypto();
    let mut upstream = Client::from_kubeconfig_file(&config.kubeconfig)?;
    upstream.addr = config.upstream;

    let cert_pem = read_root(&config.root_dir, "pki/apiserver.crt")?;
    let key_pem = read_root(&config.root_dir, "pki/apiserver.key")?;
    let ca_pem = read_root(&config.root_dir, "pki/ca.crt")?;
    let tls = gateway_tls(&cert_pem, &key_pem, &ca_pem)?;
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls));

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(ApiError::message)?;
    runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind(config.listen)
            .await
            .map_err(|err| ApiError::message(format!("gateway bind {}: {err}", config.listen)))?;
        eprintln!(
            "kube-api-gateway listening on {} (TCP HTTP/2+1.1) → HTTP/3 {}",
            config.listen, config.upstream
        );
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let upstream = Arc::new(upstream);
        let accept = accept_loop(listener, acceptor, upstream, shutdown_rx);
        tokio::select! {
            _ = accept => {}
            _ = tokio::signal::ctrl_c() => {
                let _ = shutdown_tx.send(true);
            }
        }
        Ok(())
    })
}

fn read_root(root: &Path, relative: &str) -> Result<String, ApiError> {
    let path = root.join(relative);
    std::fs::read_to_string(&path)
        .map_err(|err| ApiError::message(format!("read {}: {err}", path.display())))
}

fn gateway_tls(
    cert_pem: &str,
    key_pem: &str,
    ca_pem: &str,
) -> Result<rustls::ServerConfig, ApiError> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in load_certs(ca_pem)? {
        roots.add(cert).map_err(ApiError::message)?;
    }
    let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
        .allow_unauthenticated()
        .build()
        .map_err(ApiError::message)?;
    let mut tls = rustls::ServerConfig::builder()
        .with_client_cert_verifier(verifier)
        .with_single_cert(load_certs(cert_pem)?, load_key(key_pem)?)
        .map_err(ApiError::message)?;
    tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(tls)
}

async fn accept_loop(
    listener: tokio::net::TcpListener,
    acceptor: tokio_rustls::TlsAcceptor,
    upstream: Arc<Client>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let Ok((stream, peer)) = accepted else { continue };
                let acceptor = acceptor.clone();
                let upstream = upstream.clone();
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(stream).await else { return };
                    let is_h2 = tls.get_ref().1.alpn_protocol() == Some(b"h2".as_slice());
                    if is_h2 {
                        let _ = serve_h2(upstream, tls, peer).await;
                    } else {
                        let _ = serve_h1(upstream, tls, peer).await;
                    }
                });
            }
        }
    }
}

async fn serve_h2(
    upstream: Arc<Client>,
    tls: tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    peer: SocketAddr,
) -> Result<(), ApiError> {
    let mut conn = h2::server::handshake(tls)
        .await
        .map_err(ApiError::message)?;
    while let Some(next) = conn.accept().await {
        let Ok((request, mut respond)) = next else { break };
        let upstream = upstream.clone();
        tokio::spawn(async move {
            let method = request.method().as_str().to_string();
            let path = request.uri().path().to_string();
            let query = request.uri().query().unwrap_or("").to_string();
            let authorization = request
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let content_type = request
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let accept = request
                .headers()
                .get("accept")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let target = if query.is_empty() {
                path.clone()
            } else {
                format!("{path}?{query}")
            };
            if is_streaming_upgrade(&path, &query) {
                let body = b"gateway does not proxy exec/attach/port-forward; use HTTP/3 clients\n";
                let Ok(resp) = http::Response::builder()
                    .status(501)
                    .header("content-type", "text/plain")
                    .body(())
                else {
                    return;
                };
                if let Ok(mut send) = respond.send_response(resp, false) {
                    let _ = send.send_data(Bytes::from_static(body), true);
                }
                return;
            }
            let mut body_stream = request.into_body();
            let mut body = Vec::new();
            while let Some(Ok(chunk)) = body_stream.data().await {
                if body.len() + chunk.len() <= 4 * 1024 * 1024 {
                    body.extend_from_slice(&chunk);
                }
                let _ = body_stream.flow_control().release_capacity(chunk.len());
            }
            eprintln!("[gateway H2] {method} {target} from={peer}");
            if streamed_response(&path, &query) {
                if let Err(err) = proxy_watch_h2(
                    &upstream,
                    &method,
                    &target,
                    authorization.as_deref(),
                    accept.as_deref(),
                    &mut respond,
                )
                .await
                {
                    eprintln!("[gateway H2] watch {target}: {err}");
                }
                return;
            }
            match upstream
                .exchange_with_auth(
                    &method,
                    &target,
                    &body,
                    authorization.as_deref(),
                    content_type.as_deref(),
                    accept.as_deref(),
                )
                .await
            {
                Ok((status, resp_ct, payload)) => {
                    let Ok(resp) = http::Response::builder()
                        .status(status)
                        .header("content-type", resp_ct)
                        .body(())
                    else {
                        return;
                    };
                    if let Ok(mut send) = respond.send_response(resp, payload.is_empty()) {
                        if !payload.is_empty() {
                            let _ = send.send_data(Bytes::from(payload), true);
                        }
                    }
                }
                Err(err) => {
                    let msg = err.to_string();
                    let Ok(resp) = http::Response::builder()
                        .status(502)
                        .header("content-type", "text/plain")
                        .body(())
                    else {
                        return;
                    };
                    if let Ok(mut send) = respond.send_response(resp, false) {
                        let _ = send.send_data(Bytes::from(msg), true);
                    }
                }
            }
        });
    }
    Ok(())
}

async fn proxy_watch_h2(
    upstream: &Client,
    method: &str,
    target: &str,
    authorization: Option<&str>,
    accept: Option<&str>,
    respond: &mut h2::server::SendResponse<Bytes>,
) -> Result<(), ApiError> {
    if method != "GET" {
        let Ok(resp) = http::Response::builder().status(405).body(()) else {
            return Ok(());
        };
        let _ = respond.send_response(resp, true);
        return Ok(());
    }
    let mut stream = upstream
        .open_watch_stream(target, authorization, accept)
        .await?;
    let Ok(resp) = http::Response::builder()
        .status(stream.status)
        .header("content-type", "application/json")
        .body(())
    else {
        return Ok(());
    };
    let Ok(mut send) = respond.send_response(resp, false) else {
        return Ok(());
    };
    if stream.status >= 400 {
        let body = stream.drain_remaining().await.unwrap_or_default();
        let _ = send.send_data(Bytes::from(body), true);
        return Ok(());
    }
    loop {
        match stream.next_chunk().await {
            Ok(Some(chunk)) => {
                if send.send_data(chunk, false).is_err() {
                    break;
                }
            }
            Ok(None) => break,
            Err(err) => {
                eprintln!("[gateway H2] watch stream: {err}");
                break;
            }
        }
    }
    let _ = send.send_data(Bytes::new(), true);
    Ok(())
}

async fn serve_h1(
    upstream: Arc<Client>,
    mut tls: tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    peer: SocketAddr,
) -> Result<(), ApiError> {
    let (method, raw_target, headers, content_length, mut pending) =
        read_h1_head(&mut tls).await?;
    let mut authorization = None;
    let mut content_type = None;
    let mut accept = None;
    for (k, v) in &headers {
        if k.eq_ignore_ascii_case("authorization") {
            authorization = Some(v.clone());
        } else if k.eq_ignore_ascii_case("content-type") {
            content_type = Some(v.clone());
        } else if k.eq_ignore_ascii_case("accept") {
            accept = Some(v.clone());
        }
    }
    let (path, query) = match raw_target.split_once('?') {
        Some((p, q)) => (p.to_string(), q.to_string()),
        None => (raw_target.clone(), String::new()),
    };
    let lower_path = path.to_ascii_lowercase();
    let is_exec = lower_path.ends_with("/exec") || lower_path.ends_with("/attach");
    if is_exec && crate::gateway_ws::is_websocket_upgrade(&headers) {
        let key = crate::gateway_ws::header_value(&headers, "sec-websocket-key")
            .ok_or_else(|| ApiError::message("missing Sec-WebSocket-Key"))?
            .to_string();
        let protocols = crate::gateway_ws::header_value(&headers, "sec-websocket-protocol")
            .unwrap_or("")
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>();
        eprintln!("[gateway H1] WS exec {path}?{query} from={peer}");
        return crate::gateway_ws::handle_exec_websocket(
            upstream,
            tls,
            &path,
            &query,
            &key,
            &protocols,
        )
        .await;
    }
    if is_streaming_upgrade(&path, &query) {
        let body = b"gateway does not proxy exec/attach/port-forward without WebSocket; use HTTP/3 clients or WebSocket upgrade\n";
        let header = format!(
            "HTTP/1.1 501 Not Implemented\r\ncontent-type: text/plain\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        );
        tls.write_all(header.as_bytes())
            .await
            .map_err(ApiError::message)?;
        tls.write_all(body).await.map_err(ApiError::message)?;
        return Ok(());
    }
    let want = content_length.min(4 * 1024 * 1024);
    let mut body = vec![0u8; want];
    let from_pending = pending.len().min(want);
    if from_pending > 0 {
        body[..from_pending].copy_from_slice(&pending[..from_pending]);
        pending.drain(..from_pending);
    }
    if from_pending < want {
        tls.read_exact(&mut body[from_pending..])
            .await
            .map_err(ApiError::message)?;
    }
    let target = if query.is_empty() {
        path.clone()
    } else {
        format!("{path}?{query}")
    };
    eprintln!("[gateway H1] {method} {target} from={peer}");
    if streamed_response(&path, &query) {
        // HTTP/1.1 chunked watch: stream until upstream ends.
        match upstream
            .open_watch_stream(&target, authorization.as_deref(), accept.as_deref())
            .await
        {
            Ok(mut stream) if stream.status < 400 => {
                let header = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n";
                tls.write_all(header.as_bytes())
                    .await
                    .map_err(ApiError::message)?;
                loop {
                    match stream.next_chunk().await {
                        Ok(Some(chunk)) if !chunk.is_empty() => {
                            let head = format!("{:x}\r\n", chunk.len());
                            tls.write_all(head.as_bytes())
                                .await
                                .map_err(ApiError::message)?;
                            tls.write_all(&chunk).await.map_err(ApiError::message)?;
                            tls.write_all(b"\r\n").await.map_err(ApiError::message)?;
                        }
                        Ok(Some(_)) => continue,
                        Ok(None) => break,
                        Err(_) => break,
                    }
                }
                tls.write_all(b"0\r\n\r\n")
                    .await
                    .map_err(ApiError::message)?;
            }
            Ok(mut stream) => {
                let payload = stream.drain_remaining().await.unwrap_or_default();
                write_h1_response(&mut tls, stream.status, "application/json", &payload).await?;
            }
            Err(err) => {
                let msg = err.to_string();
                write_h1_response(&mut tls, 502, "text/plain", msg.as_bytes()).await?;
            }
        }
        return Ok(());
    }
    match upstream
        .exchange_with_auth(
            &method,
            &target,
            &body,
            authorization.as_deref(),
            content_type.as_deref(),
            accept.as_deref(),
        )
        .await
    {
        Ok((status, ct, payload)) => write_h1_response(&mut tls, status, &ct, &payload).await?,
        Err(err) => {
            let msg = err.to_string();
            write_h1_response(&mut tls, 502, "text/plain", msg.as_bytes()).await?;
        }
    }
    Ok(())
}

async fn write_h1_response(
    tls: &mut tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    status: u16,
    content_type: &str,
    body: &[u8],
) -> Result<(), ApiError> {
    let reason = match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        502 => "Bad Gateway",
        _ => "Error",
    };
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    tls.write_all(header.as_bytes())
        .await
        .map_err(ApiError::message)?;
    if !body.is_empty() {
        tls.write_all(body).await.map_err(ApiError::message)?;
    }
    Ok(())
}

async fn read_h1_head(
    tls: &mut tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
) -> Result<(String, String, Vec<(String, String)>, usize, Vec<u8>), ApiError> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 1024];
    loop {
        let n = tls.read(&mut tmp).await.map_err(ApiError::message)?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.len() > 64 * 1024 {
            break;
        }
    }
    let split = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|i| i + 4)
        .unwrap_or(buf.len());
    let head = String::from_utf8_lossy(&buf[..split.min(buf.len())]);
    let pending = if split < buf.len() {
        buf[split..].to_vec()
    } else {
        Vec::new()
    };
    let head = head.trim_end_matches("\r\n\r\n");
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_string();
    let raw_target = parts.next().unwrap_or("/").to_string();
    let mut content_length = 0usize;
    let mut headers = Vec::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let k = k.trim().to_string();
            let v = v.trim().to_string();
            if k.eq_ignore_ascii_case("content-length") {
                content_length = v.parse().unwrap_or(0);
            }
            headers.push((k, v));
        }
    }
    Ok((method, raw_target, headers, content_length, pending))
}

fn watch_requested(query: &str) -> bool {
    query.split('&').any(|pair| {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        key == "watch" && matches!(value, "1" | "true" | "True" | "TRUE" | "")
    })
}

/// Watches and `logs -f` are relayed chunk by chunk instead of buffered.
fn streamed_response(path: &str, query: &str) -> bool {
    watch_requested(query) || (path.ends_with("/log") && crate::exec::query_flag(query, "follow"))
}

fn is_streaming_upgrade(path: &str, query: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    lower.ends_with("/exec")
        || lower.ends_with("/attach")
        || lower.ends_with("/portforward")
        || query.contains("stream=")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watch_requested_parses_query() {
        assert!(watch_requested("watch=1"));
        assert!(watch_requested("watch=true&resourceVersion=1"));
        assert!(watch_requested("watch="));
        assert!(!watch_requested(""));
        assert!(!watch_requested("watch=false"));
    }

    #[test]
    fn log_follow_is_streamed() {
        assert!(streamed_response("/api/v1/namespaces/default/pods/web/log", "container=app&follow=true"));
        assert!(!streamed_response("/api/v1/namespaces/default/pods/web/log", "follow=false&tailLines=5"));
        assert!(!streamed_response("/api/v1/namespaces/default/pods/web", "follow=true"));
    }

    #[test]
    fn streaming_upgrade_paths() {
        assert!(is_streaming_upgrade(
            "/api/v1/namespaces/default/pods/web/exec",
            ""
        ));
        assert!(is_streaming_upgrade(
            "/api/v1/namespaces/default/pods/web/ATTACH",
            ""
        ));
        assert!(is_streaming_upgrade(
            "/api/v1/namespaces/default/pods/web/portforward",
            ""
        ));
        assert!(is_streaming_upgrade("/anything", "stream=1"));
        assert!(!is_streaming_upgrade(
            "/api/v1/namespaces/default/pods/web",
            "watch=1"
        ));
    }
}
