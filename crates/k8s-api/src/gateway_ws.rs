//! WebSocket remotecommand bridge for TCP clients (kube-rs, Go kubectl).
//!
//! Speaks `v4.channel.k8s.io` / `v5.channel.k8s.io` over the TLS socket and
//! drives the native HTTP/3 channel protocol against the apiserver (loopback
//! Client) or in-process via a caller-supplied exchange.

use std::future::Future;
use std::sync::Arc;

use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use sha1::{Digest, Sha1};
use tokio::io::AsyncWriteExt;
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

use crate::client::Client;
use crate::exec::{self, native_protocol};
use crate::ApiError;
use k8s_transport::CommandStream;

pub async fn handle_exec_websocket(
    upstream: Arc<Client>,
    tls: tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    path: &str,
    query: &str,
    ws_key: &str,
    requested_protocols: &[String],
) -> Result<(), ApiError> {
    handle_exec_websocket_with_exchange(
        |method, full_path, body| {
            let upstream = upstream.clone();
            async move {
                upstream
                    .exchange(
                        &method,
                        &full_path,
                        &body,
                        &[
                            (exec::PROTOCOL_HEADER, native_protocol()),
                            ("content-type", "application/octet-stream"),
                        ],
                    )
                    .await
            }
        },
        tls,
        path,
        query,
        ws_key,
        requested_protocols,
    )
    .await
}

/// Same WebSocket bridge, but the channel protocol is driven by `exchange`
/// (typically in-process `handle_pod` on the apiserver TCP front).
pub async fn handle_exec_websocket_with_exchange<F, Fut>(
    mut exchange: F,
    mut tls: tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    path: &str,
    query: &str,
    ws_key: &str,
    requested_protocols: &[String],
) -> Result<(), ApiError>
where
    F: FnMut(String, String, Vec<u8>) -> Fut,
    Fut: Future<Output = Result<(u16, Vec<u8>), ApiError>>,
{
    let subprotocol = pick_subprotocol(requested_protocols);
    let accept = ws_accept_key(ws_key);
    let mut header = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n"
    );
    if let Some(proto) = &subprotocol {
        header.push_str(&format!("Sec-WebSocket-Protocol: {proto}\r\n"));
    }
    header.push_str("\r\n");
    tls.write_all(header.as_bytes())
        .await
        .map_err(ApiError::message)?;
    tls.flush().await.map_err(ApiError::message)?;

    let mut ws = WebSocketStream::from_raw_socket(tls, Role::Server, None).await;

    // Ensure interactive flags so the kubelet keeps a live CRI process.
    let mut q = query.to_string();
    if !q.contains("stdin=") {
        if !q.is_empty() {
            q.push('&');
        }
        q.push_str("stdin=true");
    }
    if !q.contains("tty=") {
        if !q.is_empty() {
            q.push('&');
        }
        q.push_str("tty=true");
    }

    let open_path = format!("{path}?{q}&stream=open");
    let (status, session_body) = exchange("POST".into(), open_path, Vec::new()).await?;
    if status >= 400 {
        let msg = String::from_utf8_lossy(&session_body);
        let mut frame = vec![CommandStream::Error.id()];
        frame.extend_from_slice(format!("open failed: {msg}").as_bytes());
        let _ = ws.send(Message::Binary(frame.into())).await;
        let _ = ws.send(Message::Close(None)).await;
        return Ok(());
    }
    let session = String::from_utf8_lossy(&session_body).trim().to_string();
    let base = format!("{path}?{q}&session={session}");

    let stdin_id = CommandStream::StdIn.id();
    let stdout_id = CommandStream::StdOut.id();
    let stderr_id = CommandStream::StdErr.id();
    let error_id = CommandStream::Error.id();
    let close_id = CommandStream::Close.id();
    let resize_id = CommandStream::Resize.id();

    let (status, body) = exchange(
        "POST".into(),
        format!("{base}&stream={stdin_id}"),
        Vec::new(),
    )
    .await?;
    if status >= 400 {
        let mut frame = vec![error_id];
        frame.extend_from_slice(&body);
        let _ = ws.send(Message::Binary(frame.into())).await;
        let _ = ws.send(Message::Close(None)).await;
        return Ok(());
    }

    let mut done = false;
    while !done {
        tokio::select! {
            msg = ws.next() => {
                match msg {
                    Some(Ok(Message::Binary(data))) if !data.is_empty() => {
                        let stream = data[0];
                        let payload = data[1..].to_vec();
                        if stream == stdin_id {
                            let _ = exchange(
                                "POST".into(),
                                format!("{base}&stream={stdin_id}"),
                                payload,
                            )
                            .await;
                        } else if stream == resize_id {
                            let _ = exchange(
                                "POST".into(),
                                format!("{base}&stream={resize_id}"),
                                payload,
                            )
                            .await;
                        } else if stream == close_id {
                            done = true;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => done = true,
                    Some(Ok(Message::Ping(p))) => {
                        let _ = ws.send(Message::Pong(p)).await;
                    }
                    Some(Ok(_)) => {}
                    Some(Err(_)) => done = true,
                }
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(40)) => {
                match exchange(
                    "GET".into(),
                    format!("{base}&stream={stdout_id}"),
                    Vec::new(),
                )
                .await
                {
                    Ok((status, body)) if status < 400 && !body.is_empty() => {
                        let mut frame = Vec::with_capacity(1 + body.len());
                        frame.push(stdout_id);
                        frame.extend_from_slice(&body);
                        if ws.send(Message::Binary(frame.into())).await.is_err() {
                            done = true;
                        }
                    }
                    Ok((status, _)) if status == 404 => done = true,
                    _ => {}
                }
            }
        }
    }

    let _ = exchange("GET".into(), format!("{base}&stream={close_id}"), Vec::new()).await;
    let _ = ws.send(Message::Close(None)).await;
    let _ = stderr_id;
    Ok(())
}

fn pick_subprotocol(requested: &[String]) -> Option<String> {
    const PREFERRED: &[&str] = &[
        "v5.channel.k8s.io",
        "v4.channel.k8s.io",
        "v3.channel.k8s.io",
        "v2.channel.k8s.io",
        "channel.k8s.io",
    ];
    for pref in PREFERRED {
        if requested.iter().any(|r| r == *pref) {
            return Some((*pref).to_string());
        }
    }
    requested.first().cloned()
}

fn ws_accept_key(key: &str) -> String {
    let mut hasher = Sha1::new();
    hasher.update(key.as_bytes());
    hasher.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    base64::engine::general_purpose::STANDARD.encode(hasher.finalize())
}

pub fn is_websocket_upgrade(headers: &[(String, String)]) -> bool {
    let mut upgrade = false;
    let mut connection_upgrade = false;
    for (k, v) in headers {
        if k.eq_ignore_ascii_case("upgrade") && v.eq_ignore_ascii_case("websocket") {
            upgrade = true;
        }
        if k.eq_ignore_ascii_case("connection")
            && v
                .to_ascii_lowercase()
                .split(',')
                .any(|p| p.trim() == "upgrade")
        {
            connection_upgrade = true;
        }
    }
    upgrade && connection_upgrade
}

pub fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}
