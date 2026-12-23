use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

use k8s_transport::{CommandStream, SessionRequest, StreamOp, PORT_FORWARD_V1, REMOTE_COMMAND_V5};

pub const PROTOCOL_HEADER: &str = "x-stream-protocol-version";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecOutput {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub message: String,
    pub code: u8,
    /// Terminal size accepted on the resize stream, `WIDTHxHEIGHT`.
    pub resize: String,
}

pub fn check_protocol(header: Option<&str>) -> Result<(), String> {
    check_stream(StreamOp::Exec, header)
}

pub fn check_port_forward(header: Option<&str>) -> Result<(), String> {
    check_stream(StreamOp::PortForward, header)
}

fn check_stream(op: StreamOp, header: Option<&str>) -> Result<(), String> {
    let protocols = header
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|protocol| !protocol.is_empty())
        .map(str::to_string)
        .collect();
    SessionRequest {
        op,
        namespace: String::new(),
        name: String::new(),
        container: None,
        protocols,
    }
    .negotiate()
    .map(|_| ())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PodAction {
    Exec,
    Attach,
    Log,
    PortForward,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecChannel {
    Open,
    StdIn,
    StdOut,
    StdErr,
    Error,
    Resize,
    Close,
}

pub struct ChannelSession {
    command: Vec<String>,
    /// From `tty=true` on the exec open query — allocate a PTY in the container.
    tty: bool,
    /// From `stdin=true` on the exec open query — keep container stdin open.
    stdin: bool,
    /// Interactive live process (WebSocket / streaming `-it`).
    live: Mutex<Option<crate::cri::LiveExec>>,
    state: Mutex<SessionState>,
    resize: Mutex<String>,
    ready: Condvar,
}

struct SessionState {
    output: Option<ExecOutput>,
    stdin_sent: bool,
    live: bool,
}

impl ChannelSession {
    pub fn new(command: Vec<String>, tty: bool, stdin: bool) -> Self {
        Self {
            command,
            tty,
            stdin,
            live: Mutex::new(None),
            state: Mutex::new(SessionState {
                output: None,
                stdin_sent: false,
                live: false,
            }),
            resize: Mutex::new(String::new()),
            ready: Condvar::new(),
        }
    }

    pub fn command(&self) -> &[String] {
        &self.command
    }

    pub fn tty(&self) -> bool {
        self.tty
    }

    pub fn stdin(&self) -> bool {
        self.stdin
    }

    pub fn is_live(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .live
    }

    pub fn interactive(&self) -> bool {
        self.tty || self.stdin
    }

    pub fn accept_stdin(&self) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.live {
            return true;
        }
        if state.stdin_sent {
            return false;
        }
        state.stdin_sent = true;
        true
    }

    pub fn set_live(&self, exec: crate::cri::LiveExec) {
        {
            let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
            state.live = true;
            state.stdin_sent = true;
        }
        *self.live.lock().unwrap_or_else(|err| err.into_inner()) = Some(exec);
    }

    pub fn with_live<R>(&self, f: impl FnOnce(&mut crate::cri::LiveExec) -> R) -> Option<R> {
        let mut guard = self.live.lock().unwrap_or_else(|err| err.into_inner());
        guard.as_mut().map(f)
    }

    pub fn take_live(&self) -> Option<crate::cri::LiveExec> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.live = false;
        self.live.lock().unwrap_or_else(|err| err.into_inner()).take()
    }

    pub fn finish(&self, mut output: ExecOutput) {
        if output.resize.is_empty() {
            output.resize = self.resize.lock().unwrap_or_else(|err| err.into_inner()).clone();
        }
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        state.output = Some(output);
        self.ready.notify_all();
    }

    /// True once stdin finished and output is available (safe to drop if Close was skipped).
    pub fn is_finished(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .output
            .is_some()
    }

    pub fn wait(&self) -> Result<ExecOutput, String> {
        let state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        // Interactive shells (and slow CRI exec) can run far longer than a few
        // seconds; the client/apiserver cancel the HTTP request when they give up.
        let (state, timeout) = self
            .ready
            .wait_timeout_while(state, Duration::from_secs(60 * 60), |state| {
                state.output.is_none()
            })
            .unwrap_or_else(|err| err.into_inner());
        if timeout.timed_out() {
            return Err("exec stream timed out waiting for the process".into());
        }
        state
            .output
            .clone()
            .ok_or_else(|| "exec stream closed without a status".into())
    }

    pub fn set_resize(&self, text: String) {
        *self.resize.lock().unwrap_or_else(|err| err.into_inner()) = text;
    }

    /// (width, height) from the last resize message.
    pub fn terminal_size(&self) -> Option<(u16, u16)> {
        let text = self.resize.lock().unwrap_or_else(|err| err.into_inner()).clone();
        let (w, h) = text.split_once('x')?;
        Some((w.trim().parse().ok()?, h.trim().parse().ok()?))
    }
}

pub fn exec_channel(query: &str) -> Result<ExecChannel, String> {
    let Some(stream) = query_value(query, "stream") else {
        return Err("exec requires stream=".into());
    };
    let id = |stream: CommandStream| stream.id().to_string();
    if stream == "open" {
        Ok(ExecChannel::Open)
    } else if stream == id(CommandStream::StdIn) {
        Ok(ExecChannel::StdIn)
    } else if stream == id(CommandStream::StdOut) {
        Ok(ExecChannel::StdOut)
    } else if stream == id(CommandStream::StdErr) {
        Ok(ExecChannel::StdErr)
    } else if stream == id(CommandStream::Error) {
        Ok(ExecChannel::Error)
    } else if stream == id(CommandStream::Resize) {
        Ok(ExecChannel::Resize)
    } else if stream == id(CommandStream::Close) {
        Ok(ExecChannel::Close)
    } else {
        Err(format!("unknown exec stream {stream}"))
    }
}

pub fn session_id(query: &str) -> Option<u64> {
    query_value(query, "session")?.parse().ok()
}

pub fn resize_text(body: &[u8]) -> Result<String, String> {
    let value: serde_json::Value = serde_json::from_slice(body).map_err(|err| err.to_string())?;
    let width = value["width"].as_u64().ok_or_else(|| "resize requires width".to_string())?;
    let height = value["height"].as_u64().ok_or_else(|| "resize requires height".to_string())?;
    Ok(format!("{width}x{height}"))
}

pub fn pod_action(path: &str) -> Option<(String, String, PodAction)> {
    let parts: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    let action = match parts.as_slice() {
        ["api", "v1", "namespaces", _, "pods", _, "exec"] => PodAction::Exec,
        ["api", "v1", "namespaces", _, "pods", _, "attach"] => PodAction::Attach,
        ["api", "v1", "namespaces", _, "pods", _, "log"] => PodAction::Log,
        ["api", "v1", "namespaces", _, "pods", _, "portforward"] => PodAction::PortForward,
        _ => return None,
    };
    Some((parts[3].to_string(), parts[5].to_string(), action))
}

pub fn query_port(query: &str) -> Option<u16> {
    query_value(query, "port")
        .or_else(|| query_value(query, "ports"))
        .and_then(|value| value.parse().ok())
}

/// Optional `container=` from an exec/attach query (Kubernetes container name).
pub fn query_container(query: &str) -> Option<String> {
    query_value(query, "container")
}

/// Kubernetes remotecommand boolean query flags (`tty=true`, `stdin=true`, …).
pub fn query_flag(query: &str, key: &str) -> bool {
    matches!(
        query_value(query, key).as_deref(),
        Some("1" | "true" | "True" | "TRUE" | "yes" | "Yes")
    )
}

pub(crate) fn query_value(query: &str, key: &str) -> Option<String> {
    query.split('&').find_map(|pair| {
        let (name, value) = pair.split_once('=')?;
        if name == key {
            Some(percent_decode(value))
        } else {
            None
        }
    })
}

/// Send `payload` to `ip:port` and collect the reply. The first byte may take a while
/// (a slow handler); after that, a short pause means the reply is complete.
pub fn forward_tcp(ip: std::net::IpAddr, port: u16, payload: &[u8]) -> Result<Vec<u8>, String> {
    use std::io::Read;
    use std::net::{SocketAddr, TcpStream};
    use std::time::Duration;
    let addr = SocketAddr::new(ip, port);
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2))
        .map_err(|err| format!("connect {addr}: {err}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(|err| err.to_string())?;
    stream
        .set_write_timeout(Some(Duration::from_millis(400)))
        .map_err(|err| err.to_string())?;
    stream.write_all(payload).map_err(|err| err.to_string())?;
    let _ = stream.shutdown(std::net::Shutdown::Write);
    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                if out.is_empty() {
                    let _ = stream.set_read_timeout(Some(Duration::from_millis(400)));
                }
                out.extend_from_slice(&buf[..n]);
            }
            Err(err) if err.kind() == std::io::ErrorKind::TimedOut || err.kind() == std::io::ErrorKind::WouldBlock => {
                break;
            }
            Err(err) => return Err(err.to_string()),
        }
        if out.len() > 1024 * 1024 {
            break;
        }
    }
    Ok(out)
}

/// The address a port-forward reaches: the pod's CNI IP, or loopback for host-network pods.
pub fn port_forward_ip(namespace: &str, pod: &str) -> std::net::IpAddr {
    let (v4, v6) = crate::cri::sandbox_network_ips(namespace, pod);
    v4.or(v6)
        .and_then(|ip| ip.parse().ok())
        .unwrap_or(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST))
}

pub fn port_forward_protocol() -> &'static str {
    PORT_FORWARD_V1
}

pub fn exec_query(command: &[String]) -> String {
    exec_query_with_container(command, None)
}

pub fn exec_query_with_container(command: &[String], container: Option<&str>) -> String {
    exec_query_options(command, container, false, false)
}

pub fn exec_query_options(
    command: &[String],
    container: Option<&str>,
    stdin: bool,
    tty: bool,
) -> String {
    let mut parts = Vec::new();
    if stdin {
        parts.push("stdin=true".into());
    }
    if tty {
        parts.push("tty=true".into());
    }
    if let Some(container) = container.filter(|name| !name.is_empty()) {
        parts.push(format!("container={}", percent_encode(container)));
    }
    parts.extend(
        command
            .iter()
            .map(|arg| format!("command={}", percent_encode(arg))),
    );
    parts.join("&")
}

pub fn commands_from_query(query: &str) -> Vec<String> {
    query
        .split('&')
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            if key == "command" {
                Some(percent_decode(value))
            } else {
                None
            }
        })
        .collect()
}

pub fn capture_output(argv: &[String], stdin: &[u8]) -> ExecOutput {
    if argv.is_empty() {
        return ExecOutput {
            stdout: Vec::new(),
            stderr: Vec::new(),
            message: "command is required".into(),
            code: 1,
            resize: String::new(),
        };
    }
    let mut child = match Command::new(&argv[0])
        .args(&argv[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(child) => child,
        Err(err) => {
            return ExecOutput {
                stdout: Vec::new(),
                stderr: Vec::new(),
                message: format!("exec: {err}"),
                code: 127,
                resize: String::new(),
            };
        }
    };
    if let Some(mut pipe) = child.stdin.take() {
        let _ = pipe.write_all(stdin);
    }
    match child.wait_with_output() {
        Ok(output) => {
            let code = output.status.code().unwrap_or(1);
            ExecOutput {
                stdout: output.stdout,
                stderr: output.stderr,
                message: String::new(),
                code: u8::try_from(code).unwrap_or(1),
                resize: String::new(),
            }
        }
        Err(err) => ExecOutput {
            stdout: Vec::new(),
            stderr: Vec::new(),
            message: err.to_string(),
            code: 1,
            resize: String::new(),
        },
    }
}

fn percent_encode(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            if let Ok(byte) = u8::from_str_radix(std::str::from_utf8(&bytes[index + 1..index + 3]).unwrap_or(""), 16) {
                out.push(byte);
                index += 3;
                continue;
            }
        }
        // Form encoding (Go url.Values, used by kubectl): `+` is a space, a
        // literal plus arrives as %2B.
        out.push(if bytes[index] == b'+' { b' ' } else { bytes[index] });
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub fn native_protocol() -> &'static str {
    REMOTE_COMMAND_V5
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands_decode_go_form_encoding() {
        assert_eq!(
            commands_from_query("command=sh&command=-c&command=set+-eux%3B+echo+a%2Bb&stdout=true"),
            ["sh", "-c", "set -eux; echo a+b"]
        );
    }

    #[test]
    fn echo_splits_stdout_from_stderr() {
        let output = capture_output(
            &["/bin/sh".into(), "-c".into(), "echo hello; echo fail >&2".into()],
            b"",
        );
        assert_eq!(output.stdout, b"hello\n");
        assert_eq!(output.stderr, b"fail\n");
        assert_eq!(output.code, 0);
        assert_eq!(resize_text(br#"{"width":80,"height":24}"#).unwrap(), "80x24");
        assert_eq!(exec_channel("stream=1").unwrap(), ExecChannel::StdOut);
        assert_eq!(exec_channel("stream=255").unwrap(), ExecChannel::Close);
    }

    #[test]
    fn spdy_is_refused_before_a_process_starts() {
        let err = check_protocol(Some("v4.channel.k8s.io")).unwrap_err();
        assert!(err.contains("SPDY"), "{err}");
    }

    #[test]
    fn query_flags_and_tty_options() {
        assert!(query_flag("tty=true&stdin=true", "tty"));
        assert!(query_flag("stdin=1", "stdin"));
        assert!(!query_flag("tty=false", "tty"));
        let q = exec_query_options(&["sh".into()], Some("c1"), true, true);
        assert!(q.contains("stdin=true"));
        assert!(q.contains("tty=true"));
        assert!(q.contains("container=c1"));
        assert!(q.contains("command=sh"));
    }
}
