//! Pull an OCI or Docker image and unpack it on the node.
//!
//! The registry call is ordinary HTTP. Loopback and IP registries are plain
//! HTTP so a test can serve an image. Every other registry is HTTPS. A 401
//! with a Bearer challenge is answered once, then the manifest is fetched again.

use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::client::install_crypto;
use crate::ApiError;

const MAX_BODY: usize = 256 * 1024 * 1024;
const MANIFEST_ACCEPT: &str = "application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json";

pub(crate) struct Pulled {
    pub rootfs: PathBuf,
    pub entrypoint: Vec<String>,
    pub cmd: Vec<String>,
}

struct Ref {
    host: String,
    port: u16,
    tls: bool,
    repo: String,
    tag: String,
}

pub(crate) fn pull(cache: &Path, image: &str) -> Result<Pulled, ApiError> {
    if image.contains('@') {
        return Err(ApiError::message(format!(
            "pull {image}: digest references are not supported"
        )));
    }
    let parsed = parse_ref(image)?;
    let dir = cache.join(cache_key(image));
    let config_path = dir.join("config.json");
    let rootfs = dir.join("rootfs");
    if config_path.is_file() && rootfs.is_dir() {
        return load_cached(&config_path, rootfs);
    }
    if rootfs.exists() {
        fs::remove_dir_all(&rootfs).map_err(ApiError::message)?;
    }
    fs::create_dir_all(&rootfs).map_err(ApiError::message)?;

    let manifest = get_bytes(image, &parsed, &format!("/v2/{}/manifests/{}", parsed.repo, parsed.tag), MANIFEST_ACCEPT)?;
    let manifest: Value = serde_json::from_slice(&manifest)
        .map_err(|err| ApiError::message(format!("pull {image}: manifest is not JSON: {err}")))?;
    let manifest = if manifest["manifests"].is_array() {
        let digest = select_manifest(image, &manifest)?;
        let body = get_bytes(image, &parsed, &format!("/v2/{}/manifests/{digest}", parsed.repo), MANIFEST_ACCEPT)?;
        serde_json::from_slice(&body)
            .map_err(|err| ApiError::message(format!("pull {image}: manifest is not JSON: {err}")))?
    } else {
        manifest
    };

    let config_digest = manifest["config"]["digest"]
        .as_str()
        .ok_or_else(|| ApiError::message(format!("pull {image}: manifest has no config digest")))?;
    let config_bytes = get_blob(image, &parsed, config_digest)?;
    let config: Value = serde_json::from_slice(&config_bytes)
        .map_err(|err| ApiError::message(format!("pull {image}: image config is not JSON: {err}")))?;
    let entrypoint = string_list(&config["config"]["Entrypoint"]);
    let cmd = string_list(&config["config"]["Cmd"]);

    let layers = manifest["layers"].as_array().cloned().unwrap_or_default();
    if layers.is_empty() {
        return Err(ApiError::message(format!("pull {image}: manifest has no layers")));
    }
    for layer in layers {
        let digest = layer["digest"]
            .as_str()
            .ok_or_else(|| ApiError::message(format!("pull {image}: layer has no digest")))?;
        let bytes = get_blob(image, &parsed, digest)?;
        let tar = maybe_gunzip(&bytes)?;
        unpack_tar(&tar, &rootfs)?;
    }

    fs::write(
        &config_path,
        serde_json::to_vec(&json!({"entrypoint": entrypoint, "cmd": cmd})).map_err(ApiError::message)?,
    )
    .map_err(ApiError::message)?;
    load_cached(&config_path, rootfs)
}

fn load_cached(config_path: &Path, rootfs: PathBuf) -> Result<Pulled, ApiError> {
    let text = fs::read(config_path).map_err(ApiError::message)?;
    let saved: Value = serde_json::from_slice(&text).map_err(ApiError::message)?;
    Ok(Pulled {
        rootfs,
        entrypoint: string_list(&saved["entrypoint"]),
        cmd: string_list(&saved["cmd"]),
    })
}

fn select_manifest(image: &str, index: &Value) -> Result<String, ApiError> {
    let manifests = index["manifests"].as_array().ok_or_else(|| {
        ApiError::message(format!("pull {image}: manifest list has no entries"))
    })?;
    let want_arch = match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => other,
    };
    let matches = |item: &Value, os: &str, arch: &str| {
        item["platform"]["os"].as_str() == Some(os) && item["platform"]["architecture"].as_str() == Some(arch)
    };
    let chosen = manifests
        .iter()
        .find(|item| matches(item, "linux", want_arch))
        .or_else(|| manifests.iter().find(|item| item["platform"]["os"].as_str() == Some("linux")))
        .or_else(|| manifests.first());
    chosen
        .and_then(|item| item["digest"].as_str())
        .map(str::to_string)
        .ok_or_else(|| ApiError::message(format!("pull {image}: manifest list has no digest")))
}

fn get_blob(image: &str, registry: &Ref, digest: &str) -> Result<Vec<u8>, ApiError> {
    let bytes = get_bytes(
        image,
        registry,
        &format!("/v2/{}/blobs/{digest}", registry.repo),
        "application/octet-stream",
    )?;
    ensure_digest(image, digest, &bytes)?;
    Ok(bytes)
}

fn ensure_digest(image: &str, digest: &str, bytes: &[u8]) -> Result<(), ApiError> {
    let Some(expected) = digest.strip_prefix("sha256:") else {
        return Err(ApiError::message(format!(
            "pull {image}: unsupported digest {digest}"
        )));
    };
    let got = sha256_hex(bytes);
    if got != expected {
        return Err(ApiError::message(format!("pull {image}: digest mismatch for {digest}")));
    }
    Ok(())
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0xf) as usize] as char);
    }
    out
}

fn get_bytes(image: &str, registry: &Ref, path: &str, accept: &str) -> Result<Vec<u8>, ApiError> {
    let url = registry.url(path);
    let (status, headers, body) = http_get(&url, accept, None)?;
    if status == 401 {
        let token = bearer_token(image, &headers)?;
        let (status, _, body) = http_get(&url, accept, Some(&token))?;
        return expect_ok(image, status, body);
    }
    expect_ok(image, status, body)
}

fn expect_ok(image: &str, status: u16, body: Vec<u8>) -> Result<Vec<u8>, ApiError> {
    if status == 200 {
        return Ok(body);
    }
    let text: String = String::from_utf8_lossy(&body).chars().take(200).collect();
    Err(ApiError::message(format!("pull {image}: HTTP {status} {text}")))
}

fn bearer_token(image: &str, headers: &[(String, String)]) -> Result<String, ApiError> {
    let challenge = header(headers, "www-authenticate").ok_or_else(|| {
        ApiError::message(format!("pull {image}: registry refused the request"))
    })?;
    let realm = auth_param(challenge, "realm").ok_or_else(|| {
        ApiError::message(format!("pull {image}: registry challenge has no realm"))
    })?;
    let mut url = realm;
    let mut query = Vec::new();
    if let Some(service) = auth_param(challenge, "service") {
        query.push(format!("service={}", query_encode(&service)));
    }
    if let Some(scope) = auth_param(challenge, "scope") {
        query.push(format!("scope={}", query_encode(&scope)));
    }
    if !query.is_empty() {
        url.push(if url.contains('?') { '&' } else { '?' });
        url.push_str(&query.join("&"));
    }
    let (status, _, body) = http_get(&url, "application/json", None)?;
    if status != 200 {
        return Err(ApiError::message(format!(
            "pull {image}: token endpoint returned HTTP {status}"
        )));
    }
    let parsed: Value = serde_json::from_slice(&body)
        .map_err(|err| ApiError::message(format!("pull {image}: token response is not JSON: {err}")))?;
    parsed["token"]
        .as_str()
        .or_else(|| parsed["access_token"].as_str())
        .map(str::to_string)
        .ok_or_else(|| ApiError::message(format!("pull {image}: token response has no token")))
}

fn auth_param(header: &str, key: &str) -> Option<String> {
    let rest = header.split_once("Bearer ").or_else(|| header.split_once("bearer "))?.1;
    for part in rest.split(',') {
        let (name, value) = part.trim().split_once('=')?;
        if name.trim() == key {
            return Some(value.trim().trim_matches('"').to_string());
        }
    }
    None
}

fn query_encode(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn http_get(url: &str, accept: &str, token: Option<&str>) -> Result<(u16, Vec<(String, String)>, Vec<u8>), ApiError> {
    http_get_redirects(url, accept, token, 0)
}

fn http_get_redirects(
    url: &str,
    accept: &str,
    token: Option<&str>,
    redirects: u8,
) -> Result<(u16, Vec<(String, String)>, Vec<u8>), ApiError> {
    if redirects > 4 {
        return Err(ApiError::message(format!("pull redirected too many times from {url}")));
    }
    let target = parse_url(url)?;
    let mut stream = connect(&target)?;
    let authorization = token
        .map(|token| format!("Authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {host}\r\nAccept: {accept}\r\n{authorization}Connection: close\r\n\r\n",
        path = target.path,
        host = target.host_header(),
    );
    stream.write_all(request.as_bytes()).map_err(ApiError::message)?;
    stream.flush().map_err(ApiError::message)?;
    let (status, headers, body) = read_response(&mut stream)?;
    if matches!(status, 301 | 302 | 303 | 307 | 308) {
        let location = header(&headers, "location")
            .ok_or_else(|| ApiError::message(format!("pull redirect from {url} has no location")))?;
        let next = if location.starts_with("http://") || location.starts_with("https://") {
            location.to_string()
        } else if let Some(path) = location.strip_prefix('/') {
            target.origin() + "/" + path
        } else {
            return Err(ApiError::message(format!("pull redirect location {location} is not supported")));
        };
        return http_get_redirects(&next, accept, token, redirects + 1);
    }
    Ok((status, headers, body))
}

struct UrlTarget {
    tls: bool,
    host: String,
    port: u16,
    path: String,
}

impl UrlTarget {
    fn host_header(&self) -> String {
        let default = if self.tls { 443 } else { 80 };
        if self.port == default {
            self.host.clone()
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    fn origin(&self) -> String {
        let scheme = if self.tls { "https" } else { "http" };
        format!("{scheme}://{}", self.host_header())
    }
}

impl Ref {
    fn url(&self, path: &str) -> String {
        let scheme = if self.tls { "https" } else { "http" };
        format!("{scheme}://{}:{port}{path}", self.host, port = self.port)
    }
}

fn connect(target: &UrlTarget) -> Result<Stream, ApiError> {
    let addr = (target.host.as_str(), target.port)
        .to_socket_addrs()
        .map_err(|err| ApiError::message(format!("resolve {}: {err}", target.host)))?
        .next()
        .ok_or_else(|| ApiError::message(format!("resolve {} returned no address", target.host)))?;
    let tcp = TcpStream::connect_timeout(&addr, Duration::from_secs(10))
        .map_err(|err| ApiError::message(format!("connect {}: {err}", target.host)))?;
    tcp.set_read_timeout(Some(Duration::from_secs(30))).ok();
    tcp.set_write_timeout(Some(Duration::from_secs(30))).ok();
    tcp.set_nodelay(true).ok();
    if !target.tls {
        return Ok(Stream::Plain(tcp));
    }
    install_crypto();
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name = rustls::pki_types::ServerName::try_from(target.host.clone())
        .map_err(|_| ApiError::message(format!("invalid registry name {}", target.host)))?;
    let connection = rustls::ClientConnection::new(std::sync::Arc::new(config), name)
        .map_err(|err| ApiError::message(format!("tls {}: {err}", target.host)))?;
    Ok(Stream::Tls(rustls::StreamOwned::new(connection, tcp)))
}

enum Stream {
    Plain(TcpStream),
    Tls(rustls::StreamOwned<rustls::ClientConnection, TcpStream>),
}

impl Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.read(buf),
            Self::Tls(stream) => stream.read(buf),
        }
    }
}

impl Write for Stream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.write(buf),
            Self::Tls(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(stream) => stream.flush(),
            Self::Tls(stream) => stream.flush(),
        }
    }
}

fn read_response<S: Read>(stream: &mut S) -> Result<(u16, Vec<(String, String)>, Vec<u8>), ApiError> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    let header_end = loop {
        if buf.windows(4).any(|window| window == b"\r\n\r\n") {
            break buf.windows(4).position(|window| window == b"\r\n\r\n").unwrap();
        }
        if buf.len() > 1024 * 1024 {
            return Err(ApiError::message("registry response headers are too large"));
        }
        let n = stream.read(&mut tmp).map_err(ApiError::message)?;
        if n == 0 {
            return Err(ApiError::message("registry closed before a response"));
        }
        buf.extend_from_slice(&tmp[..n]);
    };
    let header_text = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut body = buf[header_end + 4..].to_vec();
    let mut lines = header_text.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let status = status_line
        .split_whitespace()
        .nth(1)
        .unwrap_or("0")
        .parse::<u16>()
        .unwrap_or(0);
    let mut headers = Vec::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.push((name.trim().to_ascii_lowercase(), value.trim().to_string()));
        }
    }
    if let Some(length) = header(&headers, "content-length").and_then(|value| value.parse::<usize>().ok()) {
        while body.len() < length {
            if body.len() > MAX_BODY {
                return Err(ApiError::message("registry response is too large"));
            }
            let n = stream.read(&mut tmp).map_err(ApiError::message)?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&tmp[..n]);
        }
        body.truncate(length);
    } else if header(&headers, "transfer-encoding").is_some_and(|value| value.to_ascii_lowercase().contains("chunked")) {
        body = read_chunked(stream, body)?;
    } else {
        loop {
            if body.len() > MAX_BODY {
                return Err(ApiError::message("registry response is too large"));
            }
            let n = stream.read(&mut tmp).map_err(ApiError::message)?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&tmp[..n]);
        }
    }
    Ok((status, headers, body))
}

fn read_chunked<S: Read>(stream: &mut S, mut pending: Vec<u8>) -> Result<Vec<u8>, ApiError> {
    let mut out = Vec::new();
    loop {
        let line = read_line(stream, &mut pending)?;
        let size_text = line.split(';').next().unwrap_or("").trim();
        if size_text.is_empty() {
            continue;
        }
        let size = usize::from_str_radix(size_text, 16)
            .map_err(|_| ApiError::message(format!("bad chunk size {line}")))?;
        if size == 0 {
            break;
        }
        if out.len() + size > MAX_BODY {
            return Err(ApiError::message("registry response is too large"));
        }
        while pending.len() < size + 2 {
            let mut tmp = [0u8; 8192];
            let n = stream.read(&mut tmp).map_err(ApiError::message)?;
            if n == 0 {
                return Err(ApiError::message("truncated chunked registry response"));
            }
            pending.extend_from_slice(&tmp[..n]);
        }
        out.extend_from_slice(&pending[..size]);
        pending.drain(..size + 2);
    }
    Ok(out)
}

fn read_line<S: Read>(stream: &mut S, pending: &mut Vec<u8>) -> Result<String, ApiError> {
    loop {
        if let Some(pos) = pending.windows(2).position(|window| window == b"\r\n") {
            let line = String::from_utf8_lossy(&pending[..pos]).into_owned();
            pending.drain(..pos + 2);
            return Ok(line);
        }
        let mut tmp = [0u8; 1024];
        let n = stream.read(&mut tmp).map_err(ApiError::message)?;
        if n == 0 {
            return Err(ApiError::message("truncated chunked registry response"));
        }
        pending.extend_from_slice(&tmp[..n]);
    }
}

fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers.iter().find(|(key, _)| key == name).map(|(_, value)| value.as_str())
}

fn parse_url(url: &str) -> Result<UrlTarget, ApiError> {
    let (tls, rest) = if let Some(rest) = url.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = url.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(ApiError::message(format!("unsupported registry URL {url}")));
    };
    let (hostport, path) = match rest.split_once('/') {
        Some((hostport, path)) => (hostport, format!("/{path}")),
        None => (rest, "/".to_string()),
    };
    let (host, port) = split_host_port(hostport);
    if host.is_empty() {
        return Err(ApiError::message(format!("registry URL {url} has no host")));
    }
    let port = port.unwrap_or(if tls { 443 } else { 80 });
    Ok(UrlTarget { tls, host, port, path })
}

fn parse_ref(image: &str) -> Result<Ref, ApiError> {
    let (name, tag) = split_name_tag(image);
    let (registry, repo) = split_registry(name)?;
    let (host, port) = split_host_port(&registry);
    let tls = host != "localhost" && host.parse::<std::net::IpAddr>().is_err();
    let port = port.unwrap_or(if tls { 443 } else { 80 });
    if repo.is_empty() {
        return Err(ApiError::message(format!("pull {image}: image name has no repository")));
    }
    Ok(Ref { host, port, tls, repo, tag: tag.to_string() })
}

fn split_name_tag(image: &str) -> (&str, &str) {
    match image.rfind('/') {
        Some(slash) => match image[slash + 1..].find(':') {
            Some(colon) => {
                let colon = slash + 1 + colon;
                (&image[..colon], &image[colon + 1..])
            }
            None => (image, "latest"),
        },
        None => match image.split_once(':') {
            Some((name, tag)) => (name, tag),
            None => (image, "latest"),
        },
    }
}

fn split_registry(name: &str) -> Result<(String, String), ApiError> {
    let (first, rest) = match name.split_once('/') {
        Some((first, rest)) => (first, Some(rest)),
        None => (name, None),
    };
    let explicit = first == "localhost" || first.contains('.') || first.contains(':');
    if explicit {
        let repo = rest.unwrap_or("").to_string();
        return Ok((first.to_string(), repo));
    }
    if let Some(rest) = rest {
        return Ok(("docker.io".to_string(), format!("{first}/{rest}")));
    }
    Ok(("docker.io".to_string(), format!("library/{first}")))
}

fn split_host_port(host: &str) -> (String, Option<u16>) {
    if let Some((name, port)) = host.rsplit_once(':') {
        if !name.is_empty() && !name.contains(':') {
            if let Ok(port) = port.parse::<u16>() {
                return (name.to_string(), Some(port));
            }
        }
    }
    (host.to_string(), None)
}

fn cache_key(image: &str) -> String {
    image
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '.' || ch == '-' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

fn string_list(value: &Value) -> Vec<String> {
    value
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn maybe_gunzip(bytes: &[u8]) -> Result<Vec<u8>, ApiError> {
    if bytes.len() >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b {
        let mut decoder = flate2::read::GzDecoder::new(bytes);
        let mut out = Vec::new();
        decoder
            .read_to_end(&mut out)
            .map_err(|err| ApiError::message(format!("gunzip image layer: {err}")))?;
        return Ok(out);
    }
    Ok(bytes.to_vec())
}

fn unpack_tar(bytes: &[u8], root: &Path) -> Result<(), ApiError> {
    let mut offset = 0;
    let mut long_name = None;
    let mut pax_name = None;
    while offset + 512 <= bytes.len() {
        let header = &bytes[offset..offset + 512];
        offset += 512;
        if header.iter().all(|byte| *byte == 0) {
            break;
        }
        let size = octal(&header[124..136]) as usize;
        let typeflag = header[156];
        let padded = size.div_ceil(512) * 512;
        if offset + padded > bytes.len() {
            return Err(ApiError::message("image layer tar is truncated"));
        }
        let data = &bytes[offset..offset + size];
        offset += padded;
        let name = pax_name
            .take()
            .or_else(|| long_name.take())
            .unwrap_or_else(|| entry_name(header));
        match typeflag {
            b'L' => long_name = Some(String::from_utf8_lossy(data).trim_end_matches('\0').to_string()),
            b'x' => pax_name = pax_path(data),
            b'5' => {
                if !name.is_empty() && name != "." {
                    fs::create_dir_all(safe_join(root, &name)?).map_err(ApiError::message)?;
                }
            }
            b'0' | b'\0' => {
                if name.is_empty() {
                    continue;
                }
                let path = safe_join(root, &name)?;
                if let Some(parent) = path.parent() {
                    fs::create_dir_all(parent).map_err(ApiError::message)?;
                }
                let mut file = File::create(&path).map_err(ApiError::message)?;
                file.write_all(data).map_err(ApiError::message)?;
                let mode = octal(&header[100..108]) as u32;
                let mode = if mode == 0 { 0o644 } else { mode & 0o7777 };
                fs::set_permissions(&path, fs::Permissions::from_mode(mode)).map_err(ApiError::message)?;
            }
            b'2' => {
                if name.is_empty() {
                    continue;
                }
                let path = safe_join(root, &name)?;
                if let Some(parent) = path.parent() {
                    fs::create_dir_all(parent).map_err(ApiError::message)?;
                }
                let target = cstr(&header[157..257]);
                let _ = fs::remove_file(&path);
                std::os::unix::fs::symlink(target, &path).map_err(ApiError::message)?;
            }
            _ => {}
        }
    }
    Ok(())
}

fn pax_path(data: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(data).ok()?;
    for record in text.split('\n') {
        let (_, rest) = record.split_once(' ')?;
        let (key, value) = rest.split_once('=')?;
        if key == "path" {
            return Some(value.to_string());
        }
    }
    None
}

fn entry_name(header: &[u8]) -> String {
    let name = cstr(&header[0..100]);
    let prefix = cstr(&header[345..500]);
    let joined = if prefix.is_empty() { name } else { format!("{prefix}/{name}") };
    joined.trim_start_matches("./").to_string()
}

fn cstr(bytes: &[u8]) -> String {
    let end = bytes.iter().position(|byte| *byte == 0).unwrap_or(bytes.len());
    String::from_utf8_lossy(&bytes[..end]).trim().to_string()
}

fn octal(bytes: &[u8]) -> u64 {
    let text = std::str::from_utf8(bytes).unwrap_or("");
    let text = text.trim_matches(|ch| ch == '\0' || ch == ' ');
    u64::from_str_radix(text, 8).unwrap_or(0)
}

fn safe_join(root: &Path, name: &str) -> Result<PathBuf, ApiError> {
    let mut out = root.to_path_buf();
    for part in name.split(['/', '\\']) {
        if part.is_empty() || part == "." {
            continue;
        }
        if part == ".." {
            return Err(ApiError::message(format!("image layer path {name} escapes the rootfs")));
        }
        out.push(part);
    }
    Ok(out)
}

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn parses_a_local_registry_tag() {
        let parsed = parse_ref("127.0.0.1:9/hello:v1").unwrap();
        assert_eq!(parsed.host, "127.0.0.1");
        assert_eq!(parsed.port, 9);
        assert!(!parsed.tls);
        assert_eq!(parsed.repo, "hello");
        assert_eq!(parsed.tag, "v1");
    }

    #[test]
    fn parse_ref_docker_hub_cases() {
        let short = parse_ref("nginx").unwrap();
        assert_eq!(short.host, "docker.io");
        assert_eq!(short.port, 443);
        assert!(short.tls);
        assert_eq!(short.repo, "library/nginx");
        assert_eq!(short.tag, "latest");

        let named = parse_ref("library/nginx:1.25").unwrap();
        assert_eq!(named.host, "docker.io");
        assert_eq!(named.repo, "library/nginx");
        assert_eq!(named.tag, "1.25");

        let user = parse_ref("bitnami/nginx:latest").unwrap();
        assert_eq!(user.host, "docker.io");
        assert_eq!(user.repo, "bitnami/nginx");

        let ghcr = parse_ref("ghcr.io/org/app:v1").unwrap();
        assert_eq!(ghcr.host, "ghcr.io");
        assert_eq!(ghcr.port, 443);
        assert!(ghcr.tls);
        assert_eq!(ghcr.repo, "org/app");
        assert_eq!(ghcr.tag, "v1");

        let local = parse_ref("localhost/app").unwrap();
        assert_eq!(local.host, "localhost");
        assert_eq!(local.port, 80);
        assert!(!local.tls);
        assert_eq!(local.repo, "app");
        assert_eq!(local.tag, "latest");
    }

    #[test]
    fn sha256_hex_and_ensure_digest() {
        let bytes = b"hello";
        let hex = sha256_hex(bytes);
        assert_eq!(
            hex,
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
        ensure_digest("img", &format!("sha256:{hex}"), bytes).unwrap();
        assert!(ensure_digest("img", "sha256:deadbeef", bytes).is_err());
        assert!(ensure_digest("img", "md5:abc", bytes)
            .unwrap_err()
            .to_string()
            .contains("unsupported"));
    }

    #[test]
    fn auth_param_and_query_encode() {
        let challenge = r#"Bearer realm="https://auth.example/token",service="registry",scope="repository:lib/nginx:pull""#;
        assert_eq!(
            auth_param(challenge, "realm").as_deref(),
            Some("https://auth.example/token")
        );
        assert_eq!(auth_param(challenge, "service").as_deref(), Some("registry"));
        assert_eq!(
            auth_param(challenge, "scope").as_deref(),
            Some("repository:lib/nginx:pull")
        );
        assert!(auth_param(challenge, "missing").is_none());
        assert!(auth_param("Basic realm=x", "realm").is_none());

        assert_eq!(query_encode("abc-_.~"), "abc-_.~");
        assert_eq!(query_encode("a/b c"), "a%2Fb%20c");
    }

    #[test]
    fn select_manifest_prefers_linux_arch() {
        let want_arch = match std::env::consts::ARCH {
            "x86_64" => "amd64",
            "aarch64" => "arm64",
            other => other,
        };
        let index = json!({
            "manifests": [
                {"digest":"sha256:win","platform":{"os":"windows","architecture":"amd64"}},
                {"digest":"sha256:other","platform":{"os":"linux","architecture":"ppc64le"}},
                {"digest":format!("sha256:{want_arch}"),"platform":{"os":"linux","architecture":want_arch}},
            ]
        });
        assert_eq!(
            select_manifest("img", &index).unwrap(),
            format!("sha256:{want_arch}")
        );

        let linux_only = json!({
            "manifests": [
                {"digest":"sha256:linux","platform":{"os":"linux","architecture":"s390x"}},
            ]
        });
        assert_eq!(select_manifest("img", &linux_only).unwrap(), "sha256:linux");

        let empty = json!({"manifests":[]});
        assert!(select_manifest("img", &empty).is_err());
        assert!(select_manifest("img", &json!({})).is_err());
    }

    #[test]
    fn safe_join_rejects_escape() {
        let root = Path::new("/tmp/rootfs");
        assert_eq!(
            safe_join(root, "bin/sh").unwrap(),
            PathBuf::from("/tmp/rootfs/bin/sh")
        );
        assert_eq!(
            safe_join(root, "./etc/passwd").unwrap(),
            PathBuf::from("/tmp/rootfs/etc/passwd")
        );
        assert!(safe_join(root, "../etc/passwd")
            .unwrap_err()
            .to_string()
            .contains("escapes"));
        assert!(safe_join(root, "a/../../b")
            .unwrap_err()
            .to_string()
            .contains("escapes"));
    }

    #[test]
    fn reads_content_length_body() {
        let raw = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhelloEXTRA";
        let (status, headers, body) = read_response(&mut Cursor::new(&raw[..])).unwrap();
        assert_eq!(status, 200);
        assert_eq!(header(&headers, "content-length"), Some("5"));
        assert_eq!(body, b"hello");
    }

    #[test]
    fn reads_content_length_across_reads() {
        struct SplitRead {
            parts: Vec<&'static [u8]>,
            idx: usize,
        }
        impl Read for SplitRead {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if self.idx >= self.parts.len() {
                    return Ok(0);
                }
                let part = self.parts[self.idx];
                self.idx += 1;
                let n = part.len().min(buf.len());
                buf[..n].copy_from_slice(&part[..n]);
                Ok(n)
            }
        }
        let mut stream = SplitRead {
            parts: vec![
                b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\nhel",
                b"lo world",
            ],
            idx: 0,
        };
        let (status, _, body) = read_response(&mut stream).unwrap();
        assert_eq!(status, 200);
        assert_eq!(body, b"hello world");
    }

    #[test]
    fn decodes_a_chunked_body() {
        let raw = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n";
        let (status, _, body) = read_response(&mut &raw[..]).unwrap();
        assert_eq!(status, 200);
        assert_eq!(body, b"hello");
    }
}

