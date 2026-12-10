use std::io::Write;
use std::process::{Command, Stdio};

use k8s_transport::{SessionRequest, StreamOp, PORT_FORWARD_V1, REMOTE_COMMAND_V5};

use crate::ApiError;

pub const PROTOCOL_HEADER: &str = "x-stream-protocol-version";

const STDOUT: u8 = 1;
const STDERR: u8 = 2;
const ERROR: u8 = 3;
const CLOSE: u8 = 255;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecOutput {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub message: String,
    pub code: u8,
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
    Log,
    PortForward,
}

pub fn pod_action(path: &str) -> Option<(String, String, PodAction)> {
    let parts: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    let action = match parts.as_slice() {
        ["api", "v1", "namespaces", _, "pods", _, "exec"] => PodAction::Exec,
        ["api", "v1", "namespaces", _, "pods", _, "log"] => PodAction::Log,
        ["api", "v1", "namespaces", _, "pods", _, "portforward"] => PodAction::PortForward,
        _ => return None,
    };
    Some((parts[3].to_string(), parts[5].to_string(), action))
}

pub fn query_port(query: &str) -> Option<u16> {
    query.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=')?;
        if key == "port" || key == "ports" {
            value.parse().ok()
        } else {
            None
        }
    })
}

pub fn forward_tcp(port: u16, payload: &[u8]) -> Result<Vec<u8>, String> {
    use std::io::Read;
    use std::net::{TcpStream, ToSocketAddrs};
    use std::time::Duration;
    let addr = format!("127.0.0.1:{port}")
        .to_socket_addrs()
        .map_err(|err| err.to_string())?
        .next()
        .ok_or_else(|| format!("no address for port {port}"))?;
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(400))
        .map_err(|err| format!("connect 127.0.0.1:{port}: {err}"))?;
    stream
        .set_read_timeout(Some(Duration::from_millis(400)))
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
            Ok(n) => out.extend_from_slice(&buf[..n]),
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

pub fn port_forward_protocol() -> &'static str {
    PORT_FORWARD_V1
}

pub fn exec_query(command: &[String]) -> String {
    command
        .iter()
        .map(|arg| format!("command={}", percent_encode(arg)))
        .collect::<Vec<_>>()
        .join("&")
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

pub fn run_local(argv: &[String], stdin: &[u8]) -> Vec<u8> {
    if argv.is_empty() {
        return encode(b"", b"", "command is required", 1);
    }
    let mut child = match Command::new(&argv[0])
        .args(&argv[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(child) => child,
        Err(err) => return encode(b"", b"", &format!("exec: {err}"), 127),
    };
    if let Some(mut pipe) = child.stdin.take() {
        let _ = pipe.write_all(stdin);
    }
    match child.wait_with_output() {
        Ok(output) => {
            let code = output.status.code().unwrap_or(1);
            let code = u8::try_from(code).unwrap_or(1);
            encode(&output.stdout, &output.stderr, "", code)
        }
        Err(err) => encode(b"", b"", &err.to_string(), 1),
    }
}

pub fn decode_output(bytes: &[u8]) -> Result<ExecOutput, ApiError> {
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let mut message = String::new();
    let mut code = None;
    let mut rest = bytes;
    while !rest.is_empty() {
        if rest.len() < 5 {
            return Err(ApiError::message("truncated exec frame"));
        }
        let id = rest[0];
        let len = u32::from_be_bytes(rest[1..5].try_into().unwrap()) as usize;
        rest = &rest[5..];
        if rest.len() < len {
            return Err(ApiError::message("truncated exec frame"));
        }
        let payload = &rest[..len];
        rest = &rest[len..];
        match id {
            STDOUT => stdout.extend_from_slice(payload),
            STDERR => stderr.extend_from_slice(payload),
            ERROR => message = String::from_utf8_lossy(payload).into_owned(),
            CLOSE => code = Some(*payload.first().unwrap_or(&1)),
            _ => {}
        }
    }
    let Some(code) = code else {
        return Err(ApiError::message("exec session closed without a status"));
    };
    Ok(ExecOutput {
        stdout,
        stderr,
        message,
        code,
    })
}

fn encode(stdout: &[u8], stderr: &[u8], message: &str, code: u8) -> Vec<u8> {
    let mut out = Vec::new();
    push(&mut out, STDOUT, stdout);
    push(&mut out, STDERR, stderr);
    if !message.is_empty() {
        push(&mut out, ERROR, message.as_bytes());
    }
    push(&mut out, CLOSE, &[code]);
    out
}

fn push(out: &mut Vec<u8>, id: u8, data: &[u8]) {
    let data = if data.len() > 1024 * 1024 { &data[..1024 * 1024] } else { data };
    out.push(id);
    out.extend_from_slice(&(data.len() as u32).to_be_bytes());
    out.extend_from_slice(data);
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
        out.push(bytes[index]);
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
    fn echo_is_framed_on_stdout() {
        let framed = run_local(&["echo".into(), "hello".into()], b"");
        let output = decode_output(&framed).unwrap();
        assert_eq!(output.stdout, b"hello\n");
        assert_eq!(output.code, 0);
    }

    #[test]
    fn spdy_is_refused_before_a_process_starts() {
        let err = check_protocol(Some("v4.channel.k8s.io")).unwrap_err();
        assert!(err.contains("SPDY"), "{err}");
    }
}
