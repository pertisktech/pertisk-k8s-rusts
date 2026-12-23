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
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role};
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

    let interactive = exec::query_flag(query, "stdin") || exec::query_flag(query, "tty");
    let v4_status = subprotocol
        .as_deref()
        .is_some_and(|p| p.starts_with("v4.") || p.starts_with("v5."));
    // client-go pings every 5s and fails the stream if no Pong arrives within
    // 61s, so the socket must be serviced while the command runs. Run plain
    // commands as live sessions too (stdin closed at once), which also streams
    // their output instead of returning it at exit.
    let live_command = !interactive && query.split('&').any(|kv| kv.starts_with("command="));
    let query = if live_command { with_stdin(query) } else { query.to_string() };
    let query = query.as_str();

    let open_path = format!("{path}?{query}&stream=open");
    let (status, session_body) = exchange("POST".into(), open_path, Vec::new()).await?;
    if status >= 400 {
        let mut frame = vec![CommandStream::Error.id()];
        frame.extend_from_slice(&open_failure(status, &session_body));
        let _ = ws.send(Message::Binary(frame.into())).await;
        let _ = ws.send(normal_close()).await;
        return Ok(());
    }
    let session = String::from_utf8_lossy(&session_body).trim().to_string();
    let base = format!("{path}?{query}&session={session}");

    let stdin_id = CommandStream::StdIn.id();
    let stdout_id = CommandStream::StdOut.id();
    let stderr_id = CommandStream::StdErr.id();
    let error_id = CommandStream::Error.id();
    let close_id = CommandStream::Close.id();
    let resize_id = CommandStream::Resize.id();
    let stream_url = |id: u8| format!("{base}&stream={id}");

    // Starts the process: live for stdin/tty sessions, run-to-completion otherwise.
    let (status, body) = exchange("POST".into(), stream_url(stdin_id), Vec::new()).await?;
    if status >= 400 {
        let mut frame = vec![error_id];
        frame.extend_from_slice(&body);
        let _ = ws.send(Message::Binary(frame.into())).await;
        let _ = ws.send(normal_close()).await;
        return Ok(());
    }

    if interactive || live_command {
        let mut stdin_open = interactive;
        let mut eof_deadline: Option<tokio::time::Instant> = None;
        let mut exited = false;
        if live_command {
            let _ = exchange("POST".into(), format!("{}&eof=true", stream_url(stdin_id)), Vec::new()).await;
        }
        loop {
            if eof_deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                break;
            }
            tokio::select! {
                msg = ws.next() => {
                    match msg {
                        Some(Ok(Message::Binary(data))) if !data.is_empty() && stdin_open => {
                            let stream = data[0];
                            let payload = data[1..].to_vec();
                            if stream == stdin_id {
                                let _ = exchange("POST".into(), stream_url(stdin_id), payload).await;
                            } else if stream == resize_id {
                                let _ = exchange("POST".into(), stream_url(resize_id), payload).await;
                            } else if stream == close_id && payload.first() == Some(&stdin_id) {
                                // v5: the client closed its stdin; let the process see EOF.
                                let _ = exchange("POST".into(), format!("{}&eof=true", stream_url(stdin_id)), Vec::new()).await;
                                stdin_open = false;
                                eof_deadline = Some(tokio::time::Instant::now() + EXIT_AFTER_EOF);
                            }
                        }
                        Some(Ok(Message::Ping(p))) => {
                            let _ = ws.send(Message::Pong(p)).await;
                        }
                        Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                        Some(Ok(_)) => {}
                    }
                }
                _ = tokio::time::sleep(std::time::Duration::from_millis(40)) => {
                    for id in [stderr_id, stdout_id] {
                        match exchange("GET".into(), stream_url(id), Vec::new()).await {
                            Ok((200, body)) if !body.is_empty() => {
                                let mut frame = Vec::with_capacity(1 + body.len());
                                frame.push(id);
                                frame.extend_from_slice(&body);
                                if ws.send(Message::Binary(frame.into())).await.is_err() {
                                    return Ok(());
                                }
                            }
                            // 204: exited and drained; 404: the session is gone.
                            Ok((204 | 404, _)) if id == stdout_id => exited = true,
                            _ => {}
                        }
                    }
                    if exited {
                        break;
                    }
                }
            }
        }
    } else {
        for id in [stdout_id, stderr_id] {
            if let Ok((status, body)) = exchange("GET".into(), stream_url(id), Vec::new()).await {
                if status < 400 && !body.is_empty() {
                    let mut frame = Vec::with_capacity(1 + body.len());
                    frame.push(id);
                    frame.extend_from_slice(&body);
                    let _ = ws.send(Message::Binary(frame.into())).await;
                }
            }
        }
    }

    let code = match exchange("GET".into(), stream_url(close_id), Vec::new()).await {
        Ok((status, body)) if status < 400 => body.first().copied().unwrap_or(0),
        _ => 1,
    };
    if v4_status {
        let mut frame = vec![error_id];
        frame.extend_from_slice(exit_status(code).to_string().as_bytes());
        let _ = ws.send(Message::Binary(frame.into())).await;
    }
    let _ = ws.send(normal_close()).await;
    Ok(())
}

/// client-go reports any close code but 1000 (including "no status") as a stream error.
fn normal_close() -> Message {
    Message::Close(Some(CloseFrame {
        code: CloseCode::Normal,
        reason: "".into(),
    }))
}

/// `query` with any `stdin=` replaced by `stdin=true` (the server runs
/// stdin/tty sessions live).
fn with_stdin(query: &str) -> String {
    let mut parts: Vec<&str> = query
        .split('&')
        .filter(|kv| !kv.is_empty() && !kv.starts_with("stdin="))
        .collect();
    parts.push("stdin=true");
    parts.join("&")
}

/// How long an interactive process gets to exit once the client closes stdin.
const EXIT_AFTER_EOF: std::time::Duration = std::time::Duration::from_secs(120);

/// remotecommand v4+ exit status on the error channel.
fn exit_status(code: u8) -> serde_json::Value {
    if code == 0 {
        return serde_json::json!({"metadata": {}, "status": "Success"});
    }
    serde_json::json!({
        "metadata": {},
        "status": "Failure",
        "message": format!("command terminated with non-zero exit code: {code}"),
        "reason": "NonZeroExitCode",
        "details": {"causes": [{"reason": "ExitCode", "message": code.to_string()}]}
    })
}

/// Error-channel payload when the session cannot be opened. v4+ clients parse it
/// as a `Status`, so the apiserver's own Status is passed through unchanged.
fn open_failure(code: u16, body: &[u8]) -> Vec<u8> {
    if let Ok(status) = serde_json::from_slice::<serde_json::Value>(body) {
        if status["kind"] == "Status" {
            return body.to_vec();
        }
    }
    let message = String::from_utf8_lossy(body).trim().to_string();
    serde_json::to_vec(&serde_json::json!({
        "kind": "Status",
        "apiVersion": "v1",
        "metadata": {},
        "status": "Failure",
        "message": if message.is_empty() { format!("exec failed with HTTP {code}") } else { message },
        "code": code,
    }))
    .unwrap_or_default()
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_commands_are_opened_as_live_sessions() {
        assert_eq!(
            with_stdin("command=sh&command=-c&stdin=false&stdout=true"),
            "command=sh&command=-c&stdout=true&stdin=true"
        );
        assert_eq!(with_stdin("command=ls"), "command=ls&stdin=true");
        assert!(exec::query_flag(&with_stdin("command=ls&stdin=false"), "stdin"));
    }

    #[test]
    fn exit_status_matches_remotecommand_v4() {
        assert_eq!(exit_status(0)["status"], "Success");
        let failed = exit_status(2);
        assert_eq!(failed["status"], "Failure");
        assert_eq!(failed["reason"], "NonZeroExitCode");
        assert_eq!(failed["details"]["causes"][0]["message"], "2");
    }

    #[test]
    fn open_failures_are_sent_as_status() {
        let apiserver = br#"{"apiVersion":"v1","code":400,"kind":"Status","message":"pod is not running","reason":"BadRequest","status":"Failure"}"#;
        assert_eq!(open_failure(400, apiserver), apiserver.to_vec());
        let wrapped: serde_json::Value = serde_json::from_slice(&open_failure(502, b"kubelet unreachable\n")).unwrap();
        assert_eq!(wrapped["status"], "Failure");
        assert_eq!(wrapped["message"], "kubelet unreachable");
        assert_eq!(wrapped["code"], 502);
    }
}
