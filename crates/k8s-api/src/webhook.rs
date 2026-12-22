//! Admission webhook calls over HTTPS, verified against the webhook's `caBundle`.

use std::io::{Read, Write};
use std::net::{IpAddr, SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use serde_json::Value;

/// Where an admission request goes: the TLS name and `Host` header, the
/// addresses to try in order, and the request path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Target {
    pub host: String,
    pub addrs: Vec<SocketAddr>,
    pub path: String,
}

/// `clientConfig.url`: must be `https://host[:port][/path]`.
pub(crate) fn target_from_url(url: &str) -> Result<Target, String> {
    let rest = url
        .strip_prefix("https://")
        .ok_or_else(|| format!("webhook url {url} is not https"))?;
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, "/"),
    };
    let (host, port) = split_host_port(authority)?;
    let addrs = match host.parse::<IpAddr>() {
        Ok(ip) => vec![SocketAddr::new(ip, port)],
        Err(_) => (host.as_str(), port)
            .to_socket_addrs()
            .map_err(|err| format!("resolve {host}: {err}"))?
            .collect(),
    };
    Ok(Target { host, addrs, path: path.to_string() })
}

fn split_host_port(authority: &str) -> Result<(String, u16), String> {
    if let Some(rest) = authority.strip_prefix('[') {
        let (host, tail) = rest
            .split_once(']')
            .ok_or_else(|| format!("bad host {authority}"))?;
        let port = match tail.strip_prefix(':') {
            Some(p) => p.parse().map_err(|_| format!("bad port in {authority}"))?,
            None => 443,
        };
        return Ok((host.to_string(), port));
    }
    match authority.rsplit_once(':') {
        Some((host, port)) => Ok((
            host.to_string(),
            port.parse().map_err(|_| format!("bad port in {authority}"))?,
        )),
        None => Ok((authority.to_string(), 443)),
    }
}

/// `clientConfig.service`: TLS name `<name>.<namespace>.svc`, dialled through the
/// Service's ready endpoints (the apiserver runs in the host network, where
/// ClusterIPs are not reachable).
pub(crate) fn target_from_service(
    service_ref: &Value,
    service: &Value,
    endpoints: &Value,
) -> Result<Target, String> {
    let name = service_ref["name"].as_str().unwrap_or("");
    let namespace = service_ref["namespace"].as_str().unwrap_or("");
    let port = service_ref["port"].as_u64().unwrap_or(443);
    let path = service_ref["path"].as_str().filter(|p| !p.is_empty()).unwrap_or("/");
    let svc_port = service["spec"]["ports"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|p| p["port"].as_u64() == Some(port))
        .ok_or_else(|| format!("service {namespace}/{name} has no port {port}"))?;
    let port_name = svc_port["name"].as_str().unwrap_or("");
    let mut addrs = Vec::new();
    for subset in endpoints["subsets"].as_array().into_iter().flatten() {
        let ports: Vec<&Value> = subset["ports"].as_array().into_iter().flatten().collect();
        let target_port = ports
            .iter()
            .find(|p| p["name"].as_str().unwrap_or("") == port_name)
            .or_else(|| (ports.len() == 1).then(|| &ports[0]))
            .and_then(|p| p["port"].as_u64())
            .and_then(|p| u16::try_from(p).ok());
        let Some(target_port) = target_port else { continue };
        for addr in subset["addresses"].as_array().into_iter().flatten() {
            if let Some(ip) = addr["ip"].as_str().and_then(|ip| ip.parse::<IpAddr>().ok()) {
                addrs.push(SocketAddr::new(ip, target_port));
            }
        }
    }
    if addrs.is_empty() {
        return Err(format!("service {namespace}/{name} has no ready endpoints"));
    }
    Ok(Target {
        host: format!("{name}.{namespace}.svc"),
        addrs,
        path: path.to_string(),
    })
}

/// POST `body` and return the response body of a 2xx answer. `ca_bundle` is the
/// base64 PEM from `clientConfig.caBundle`; without it the public web roots apply.
pub(crate) fn post(
    target: &Target,
    ca_bundle: Option<&str>,
    timeout: Duration,
    body: &[u8],
) -> Result<Vec<u8>, String> {
    let config = Arc::new(tls_config(ca_bundle)?);
    let server_name = match target.host.parse::<IpAddr>() {
        Ok(ip) => rustls::pki_types::ServerName::IpAddress(ip.into()),
        Err(_) => rustls::pki_types::ServerName::try_from(target.host.clone())
            .map_err(|err| format!("bad server name {}: {err}", target.host))?,
    };
    let deadline = Instant::now() + timeout;
    let mut last_err = format!("no address for {}", target.host);
    for addr in &target.addrs {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(format!("timed out after {timeout:?}"));
        }
        let tcp = match TcpStream::connect_timeout(addr, left) {
            Ok(tcp) => tcp,
            Err(err) => {
                last_err = format!("connect {addr}: {err}");
                continue;
            }
        };
        let _ = tcp.set_read_timeout(Some(left));
        let _ = tcp.set_write_timeout(Some(left));
        let conn = rustls::ClientConnection::new(config.clone(), server_name.clone())
            .map_err(|err| err.to_string())?;
        let mut tls = rustls::StreamOwned::new(conn, tcp);
        return exchange(&mut tls, target, body);
    }
    Err(last_err)
}

fn tls_config(ca_bundle: Option<&str>) -> Result<rustls::ClientConfig, String> {
    let mut roots = rustls::RootCertStore::empty();
    match ca_bundle.map(str::trim).filter(|b| !b.is_empty()) {
        Some(b64) => {
            let pem = base64::engine::general_purpose::STANDARD
                .decode(b64)
                .map_err(|err| format!("caBundle is not base64: {err}"))?;
            for cert in rustls_pemfile::certs(&mut pem.as_slice()) {
                let cert = cert.map_err(|err| format!("caBundle: {err}"))?;
                roots.add(cert).map_err(|err| format!("caBundle: {err}"))?;
            }
            if roots.is_empty() {
                return Err("caBundle holds no certificates".into());
            }
        }
        None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
    }
    rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|err| err.to_string())
        .map(|b| b.with_root_certificates(roots).with_no_client_auth())
}

fn exchange<S: Read + Write>(stream: &mut S, target: &Target, body: &[u8]) -> Result<Vec<u8>, String> {
    let head = format!(
        "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nAccept: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        target.path,
        target.host,
        body.len()
    );
    stream
        .write_all(head.as_bytes())
        .and_then(|_| stream.write_all(body))
        .and_then(|_| stream.flush())
        .map_err(|err| format!("send to {}: {err}", target.host))?;
    let mut raw = Vec::new();
    if let Err(err) = stream.read_to_end(&mut raw) {
        // Servers often close without TLS close_notify once the body is sent.
        if err.kind() != std::io::ErrorKind::UnexpectedEof || raw.is_empty() {
            return Err(format!("read from {}: {err}", target.host));
        }
    }
    parse_response(&raw)
}

fn parse_response(raw: &[u8]) -> Result<Vec<u8>, String> {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or("incomplete HTTP response")?;
    let head = String::from_utf8_lossy(&raw[..split]);
    let rest = &raw[split + 4..];
    let mut lines = head.lines();
    let code: u16 = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse().ok())
        .ok_or("bad HTTP status line")?;
    let mut chunked = false;
    let mut length = None;
    for line in lines {
        let Some((key, value)) = line.split_once(':') else { continue };
        let value = value.trim();
        if key.eq_ignore_ascii_case("transfer-encoding") && value.eq_ignore_ascii_case("chunked") {
            chunked = true;
        } else if key.eq_ignore_ascii_case("content-length") {
            length = value.parse::<usize>().ok();
        }
    }
    let body = if chunked {
        dechunk(rest)?
    } else {
        rest[..length.unwrap_or(rest.len()).min(rest.len())].to_vec()
    };
    if !(200..300).contains(&code) {
        return Err(format!("HTTP {code}: {}", String::from_utf8_lossy(&body)));
    }
    Ok(body)
}

fn dechunk(mut data: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    loop {
        let eol = data
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or("bad chunked body")?;
        let size_text = String::from_utf8_lossy(&data[..eol]);
        let size = usize::from_str_radix(size_text.split(';').next().unwrap_or("").trim(), 16)
            .map_err(|_| "bad chunk size")?;
        data = &data[eol + 2..];
        if size == 0 {
            return Ok(out);
        }
        if data.len() < size {
            return Err("truncated chunk".into());
        }
        out.extend_from_slice(&data[..size]);
        data = data.get(size + 2..).unwrap_or(&[]);
    }
}

/// HTTPS webhook on 127.0.0.1 for tests: `reply` maps each AdmissionReview
/// request to its response. Returns the URL and the base64 `caBundle`.
#[cfg(test)]
pub(crate) fn test_webhook(reply: fn(&Value) -> Value) -> (String, String) {
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let chain = vec![cert.cert.der().clone()];
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(cert.key_pair.serialize_der().into());
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .unwrap();
    let config = Arc::new(config);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for tcp in listener.incoming().flatten() {
            let conn = rustls::ServerConnection::new(config.clone()).unwrap();
            let mut tls = rustls::StreamOwned::new(conn, tcp);
            let mut raw = Vec::new();
            let mut buf = [0u8; 16384];
            let body = loop {
                match tls.read(&mut buf) {
                    Ok(0) | Err(_) => break None,
                    Ok(n) => raw.extend_from_slice(&buf[..n]),
                }
                let Some(split) = raw.windows(4).position(|w| w == b"\r\n\r\n") else { continue };
                let head = String::from_utf8_lossy(&raw[..split]).to_lowercase();
                let len = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if raw.len() >= split + 4 + len {
                    break Some(raw[split + 4..split + 4 + len].to_vec());
                }
            };
            let Some(body) = body else { continue };
            let review: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let mut response = reply(&review["request"]);
            response["uid"] = review["request"]["uid"].clone();
            let out = serde_json::to_vec(&serde_json::json!({
                "apiVersion": "admission.k8s.io/v1", "kind": "AdmissionReview", "response": response
            }))
            .unwrap();
            let _ = write!(tls, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", out.len());
            let _ = tls.write_all(&out);
            let _ = tls.flush();
            tls.conn.send_close_notify();
            let _ = tls.flush();
        }
    });
    let bundle = base64::engine::general_purpose::STANDARD.encode(cert.cert.pem());
    (format!("https://{addr}/hook"), bundle)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn url_targets() {
        let t = target_from_url("https://10.0.0.5:8443/validate").unwrap();
        assert_eq!(t.host, "10.0.0.5");
        assert_eq!(t.addrs, vec!["10.0.0.5:8443".parse().unwrap()]);
        assert_eq!(t.path, "/validate");
        let t = target_from_url("https://[fd00::1]").unwrap();
        assert_eq!(t.addrs, vec!["[fd00::1]:443".parse().unwrap()]);
        assert_eq!(t.path, "/");
        assert!(target_from_url("http://10.0.0.5/validate").is_err());
    }

    #[test]
    fn service_targets_use_ready_endpoints() {
        let service = json!({"spec": {"ports": [
            {"name": "metrics", "port": 9402},
            {"name": "https", "port": 443, "targetPort": "https"}
        ]}});
        let endpoints = json!({"subsets": [{
            "addresses": [{"ip": "10.244.3.7"}],
            "notReadyAddresses": [{"ip": "10.244.4.9"}],
            "ports": [{"name": "metrics", "port": 9402}, {"name": "https", "port": 10250}]
        }]});
        let svc_ref = json!({"name": "cert-manager-webhook", "namespace": "cert-manager", "path": "/validate"});
        let t = target_from_service(&svc_ref, &service, &endpoints).unwrap();
        assert_eq!(t.host, "cert-manager-webhook.cert-manager.svc");
        assert_eq!(t.addrs, vec!["10.244.3.7:10250".parse().unwrap()]);
        assert_eq!(t.path, "/validate");
        let err = target_from_service(&svc_ref, &service, &json!({})).unwrap_err();
        assert!(err.contains("no ready endpoints"), "{err}");
    }

    #[test]
    fn responses_with_length_chunks_and_errors() {
        let raw = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
        assert_eq!(parse_response(raw).unwrap(), b"{}");
        let raw = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\n{\"a\r\n4\r\n\":1}\r\n0\r\n\r\n";
        assert_eq!(parse_response(raw).unwrap(), b"{\"a\":1}");
        let err = parse_response(b"HTTP/1.1 500 Internal\r\nContent-Length: 4\r\n\r\nboom").unwrap_err();
        assert!(err.contains("500") && err.contains("boom"), "{err}");
    }

    fn tls_server(cert: &rcgen::CertifiedKey) -> SocketAddr {
        let chain = vec![cert.cert.der().clone()];
        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(cert.key_pair.serialize_der().into());
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .unwrap();
        let config = Arc::new(config);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for tcp in listener.incoming().flatten() {
                let conn = rustls::ServerConnection::new(config.clone()).unwrap();
                let mut tls = rustls::StreamOwned::new(conn, tcp);
                let mut buf = [0u8; 4096];
                let mut seen = Vec::new();
                while !seen.windows(2).any(|w| w == b"}}") {
                    match tls.read(&mut buf) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => seen.extend_from_slice(&buf[..n]),
                    }
                }
                let body = br#"{"response":{"allowed":false}}"#;
                let _ = write!(tls, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                let _ = tls.write_all(body);
                let _ = tls.flush();
                tls.conn.send_close_notify();
                let _ = tls.flush();
            }
        });
        addr
    }

    #[test]
    fn verifies_the_server_against_ca_bundle() {
        let cert = rcgen::generate_simple_self_signed(vec!["hook.demo.svc".into()]).unwrap();
        let addr = tls_server(&cert);
        let target = Target { host: "hook.demo.svc".into(), addrs: vec![addr], path: "/v".into() };
        let bundle = base64::engine::general_purpose::STANDARD.encode(cert.cert.pem());
        let body = post(&target, Some(&bundle), Duration::from_secs(3), br#"{"request":{}}"#).unwrap();
        assert_eq!(body, br#"{"response":{"allowed":false}}"#);

        let err = post(&target, None, Duration::from_secs(3), br#"{"request":{}}"#).unwrap_err();
        assert!(err.to_lowercase().contains("certificate"), "untrusted cert must fail: {err}");

        let wrong = Target { host: "other.demo.svc".into(), ..target };
        let err = post(&wrong, Some(&bundle), Duration::from_secs(3), br#"{"request":{}}"#).unwrap_err();
        assert!(err.to_lowercase().contains("certificate"), "name mismatch must fail: {err}");
    }
}
