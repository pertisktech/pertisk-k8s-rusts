//! A single-node etcd v3 key-value server, and the client kube-apiserver uses
//! for it or for an external etcd cluster.
//!
//! kube-apiserver talks to it with the etcd gRPC methods `Range`, `Put`, and
//! `DeleteRange`. Keys are persisted under the data directory, so a new
//! process sees the same objects. There is no Raft and no TLS: the listener is
//! on loopback. An external cluster (`--etcd-servers`) is reached over TLS with
//! the kubeadm `apiserver-etcd-client` certificate; a dead connection fails
//! over to the next endpoint.

use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Sender};
use std::thread::JoinHandle;
use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc as async_mpsc, watch};

use crate::ApiError;

// Must exceed worst-case kv.json encode+flush under memory pressure; 5s caused
// cascading "etcd call timed out" on ordinary GETs while a flush held the lock.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) struct Server {
    addr: SocketAddr,
    shutdown: Option<watch::Sender<bool>>,
    thread: Option<JoinHandle<()>>,
    ephemeral: Option<PathBuf>,
    /// Shared with in-process Client to avoid loopback gRPC copies.
    db: std::sync::Arc<std::sync::Mutex<Db>>,
}

impl Server {
    pub(crate) fn start(dir: &Path) -> Result<Self, ApiError> {
        Self::bind(dir, "127.0.0.1:0".parse().expect("loopback"), None)
    }

    fn bind(dir: &Path, addr: SocketAddr, ephemeral: Option<PathBuf>) -> Result<Self, ApiError> {
        fs::create_dir_all(dir).map_err(ApiError::message)?;
        let dir = dir.to_path_buf();
        let db = Db::open(&dir).map_err(ApiError::message)?;
        let db = std::sync::Arc::new(std::sync::Mutex::new(db));
        let db_server = db.clone();
        let (ready_tx, ready_rx) = mpsc::channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let thread = std::thread::spawn(move || {
            // Multi-thread: flush encode/write and concurrent Range/Put RPCs no
            // longer serialize behind a single worker (still gated by Db mutex).
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("etcd-kv")
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(err) => {
                    let _ = ready_tx.send(Err(err.to_string()));
                    return;
                }
            };
            runtime.block_on(async move {
                let listener = match TcpListener::bind(addr).await {
                    Ok(listener) => listener,
                    Err(err) => {
                        let _ = ready_tx.send(Err(err.to_string()));
                        return;
                    }
                };
                let bound = match listener.local_addr() {
                    Ok(bound) => bound,
                    Err(err) => {
                        let _ = ready_tx.send(Err(err.to_string()));
                        return;
                    }
                };
                let _ = ready_tx.send(Ok(bound));
                accept_loop(listener, db_server, shutdown_rx).await;
            });
        });
        let addr = ready_rx
            .recv()
            .map_err(|err| ApiError::message(err))?
            .map_err(ApiError::message)?;
        Ok(Self {
            addr,
            shutdown: Some(shutdown_tx),
            thread: Some(thread),
            ephemeral,
            db,
        })
    }

    pub(crate) fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub(crate) fn local_client(&self) -> Client {
        Client::local(self.db.clone())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(true);
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        if let Some(dir) = self.ephemeral.take() {
            let _ = fs::remove_dir_all(dir);
        }
    }
}

pub(crate) struct Client {
    /// Remote gRPC (HA / external etcd) or in-process Db (embedded).
    inner: ClientInner,
}

enum ClientInner {
    Remote {
        jobs: async_mpsc::UnboundedSender<Job>,
        thread: Option<JoinHandle<()>>,
    },
    Local {
        db: std::sync::Arc<std::sync::Mutex<Db>>,
    },
}

struct Job {
    path: String,
    message: Vec<u8>,
    reply: Sender<Result<Vec<u8>, String>>,
}

pub(crate) struct Kv {
    pub value: Vec<u8>,
    pub mod_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Endpoint {
    host: String,
    port: u16,
    tls: bool,
}

impl Endpoint {
    fn authority(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

/// PEM paths from `--etcd-cafile`, `--etcd-certfile`, `--etcd-keyfile`.
#[derive(Clone, Debug)]
pub(crate) struct TlsFiles {
    pub ca: PathBuf,
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// Where a remote [`Client`] connects: every `--etcd-servers` member, tried in
/// order, plus the client TLS config for `https://` members.
#[derive(Clone)]
pub(crate) struct Target {
    endpoints: Vec<Endpoint>,
    tls: Option<std::sync::Arc<rustls::ClientConfig>>,
}

impl Target {
    pub(crate) fn plain(addr: SocketAddr) -> Self {
        Self {
            endpoints: vec![Endpoint {
                host: addr.ip().to_string(),
                port: addr.port(),
                tls: false,
            }],
            tls: None,
        }
    }

    /// Parse a comma-separated `--etcd-servers` value. `https://` members need
    /// `tls`; with `tls` set, members without a scheme use TLS as well.
    pub(crate) fn parse(servers: &str, tls: Option<&TlsFiles>) -> Result<Self, ApiError> {
        let endpoints = parse_endpoints(servers, tls.is_some())?;
        let tls = if endpoints.iter().any(|e| e.tls) {
            let files = tls.ok_or_else(|| {
                ApiError::message("https etcd servers need --etcd-cafile, --etcd-certfile and --etcd-keyfile")
            })?;
            Some(std::sync::Arc::new(client_tls(files)?))
        } else {
            None
        };
        Ok(Self { endpoints, tls })
    }
}

fn parse_endpoints(servers: &str, default_tls: bool) -> Result<Vec<Endpoint>, ApiError> {
    let mut endpoints = Vec::new();
    for raw in servers.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let (tls, rest) = if let Some(rest) = raw.strip_prefix("https://") {
            (true, rest)
        } else if let Some(rest) = raw.strip_prefix("http://") {
            (false, rest)
        } else {
            (default_tls, raw)
        };
        let rest = rest.trim_end_matches('/');
        let (host, port) = match rest.rsplit_once(':') {
            Some((host, port)) if !host.is_empty() && !host.ends_with(':') => (host, port),
            _ => return Err(ApiError::message(format!("etcd server '{raw}' needs host:port"))),
        };
        let port: u16 = port
            .parse()
            .map_err(|_| ApiError::message(format!("etcd server '{raw}' has an invalid port")))?;
        let host = host.trim_start_matches('[').trim_end_matches(']').to_string();
        endpoints.push(Endpoint { host, port, tls });
    }
    if endpoints.is_empty() {
        return Err(ApiError::message("--etcd-servers is empty"));
    }
    Ok(endpoints)
}

fn client_tls(files: &TlsFiles) -> Result<rustls::ClientConfig, ApiError> {
    crate::client::install_crypto();
    let read = |path: &Path| {
        fs::read_to_string(path).map_err(|err| ApiError::message(format!("read {}: {err}", path.display())))
    };
    let mut roots = rustls::RootCertStore::empty();
    for cert in crate::client::load_certs(&read(&files.ca)?)? {
        roots.add(cert).map_err(ApiError::message)?;
    }
    let mut tls = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_client_auth_cert(
            crate::client::load_certs(&read(&files.cert)?)?,
            crate::client::load_key(&read(&files.key)?)?,
        )
        .map_err(ApiError::message)?;
    tls.alpn_protocols = vec![b"h2".to_vec()];
    Ok(tls)
}

trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

struct Conn {
    send: h2::client::SendRequest<Bytes>,
    base: String,
}

async fn dial(target: &Target, endpoint: &Endpoint) -> Result<Conn, String> {
    let authority = endpoint.authority();
    let stream = tokio::time::timeout(
        CALL_TIMEOUT,
        TcpStream::connect((endpoint.host.as_str(), endpoint.port)),
    )
    .await
    .map_err(|_| format!("etcd connect to {authority} timed out"))?
    .map_err(|err| format!("etcd connect to {authority}: {err}"))?;
    stream.set_nodelay(true).ok();
    let io: Box<dyn Io> = if endpoint.tls {
        let config = target
            .tls
            .clone()
            .ok_or_else(|| format!("etcd {authority}: TLS endpoint without client TLS config"))?;
        let name = rustls::pki_types::ServerName::try_from(endpoint.host.clone())
            .map_err(|err| format!("etcd {authority}: {err}"))?;
        let tls = tokio::time::timeout(
            CALL_TIMEOUT,
            tokio_rustls::TlsConnector::from(config).connect(name, stream),
        )
        .await
        .map_err(|_| format!("etcd TLS handshake with {authority} timed out"))?
        .map_err(|err| format!("etcd TLS handshake with {authority}: {err}"))?;
        Box::new(tls)
    } else {
        Box::new(stream)
    };
    let (send, connection) = h2::client::handshake(io)
        .await
        .map_err(|err| format!("etcd handshake with {authority}: {err}"))?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let scheme = if endpoint.tls { "https" } else { "http" };
    Ok(Conn {
        send,
        base: format!("{scheme}://{authority}"),
    })
}

/// Try every endpoint once, starting at `*next`; leaves `*next` on the one
/// that answered so later reconnects prefer it.
async fn dial_any(target: &Target, next: &mut usize) -> Result<Conn, String> {
    let count = target.endpoints.len();
    let mut errors = Vec::new();
    for step in 0..count {
        let index = (*next + step) % count;
        match dial(target, &target.endpoints[index]).await {
            Ok(conn) => {
                *next = index;
                return Ok(conn);
            }
            Err(err) => errors.push(err),
        }
    }
    *next = (*next + 1) % count;
    Err(errors.join("; "))
}

impl Client {
    pub(crate) fn connect(addr: SocketAddr) -> Result<Self, ApiError> {
        Self::connect_target(Target::plain(addr))
    }

    pub(crate) fn connect_target(target: Target) -> Result<Self, ApiError> {
        let (jobs_tx, jobs_rx) = async_mpsc::unbounded_channel();
        let (ready_tx, ready_rx) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(runtime) => runtime,
                Err(err) => {
                    let _ = ready_tx.send(Err(err.to_string()));
                    return;
                }
            };
            runtime.block_on(run_client(target, jobs_rx, ready_tx));
        });
        ready_rx
            .recv()
            .map_err(|err| ApiError::message(err))?
            .map_err(ApiError::message)?;
        Ok(Self {
            inner: ClientInner::Remote {
                jobs: jobs_tx,
                thread: Some(thread),
            },
        })
    }

    pub(crate) fn local(db: std::sync::Arc<std::sync::Mutex<Db>>) -> Self {
        Self {
            inner: ClientInner::Local { db },
        }
    }

    pub(crate) fn put(&self, key: &str, value: &[u8]) -> Result<u64, String> {
        match &self.inner {
            ClientInner::Local { db } => {
                let mut db = db.lock().map_err(|e| e.to_string())?;
                let body = db.put(&encode_put(key, value))?;
                revision_of(&body)
            }
            ClientInner::Remote { .. } => {
                let body = self.call("/etcdserverpb.KV/Put", encode_put(key, value))?;
                revision_of(&body)
            }
        }
    }

    pub(crate) fn range_exact(&self, key: &str) -> Result<Option<Kv>, String> {
        match &self.inner {
            ClientInner::Local { db } => {
                let db = db.lock().map_err(|e| e.to_string())?;
                Ok(db.keys.get(key).map(|record| Kv {
                    value: record.value.as_bytes().to_vec(),
                    mod_revision: record.mod_revision,
                }))
            }
            ClientInner::Remote { .. } => {
                let mut found = self.range(key, "", false)?;
                Ok(found.pop())
            }
        }
    }

    pub(crate) fn range_prefix(&self, prefix: &str) -> Result<Vec<Kv>, String> {
        match &self.inner {
            ClientInner::Local { db } => {
                let db = db.lock().map_err(|e| e.to_string())?;
                let end = prefix_end(prefix);
                Ok(db
                    .keys
                    .range(prefix.to_string()..end)
                    .map(|(_, record)| Kv {
                        value: record.value.as_bytes().to_vec(),
                        mod_revision: record.mod_revision,
                    })
                    .collect())
            }
            ClientInner::Remote { .. } => self.range(prefix, &prefix_end(prefix), false),
        }
    }

    /// Keys + mod_revision only (no values). Use for Secret/CRD lists so helm
    /// release blobs and OpenAPI schemas are not copied over loopback (~GB/s).
    pub(crate) fn range_prefix_keys(&self, prefix: &str) -> Result<Vec<(String, u64)>, String> {
        match &self.inner {
            ClientInner::Local { db } => {
                let db = db.lock().map_err(|e| e.to_string())?;
                let end = prefix_end(prefix);
                Ok(db
                    .keys
                    .range(prefix.to_string()..end)
                    .map(|(k, record)| (k.clone(), record.mod_revision))
                    .collect())
            }
            ClientInner::Remote { .. } => {
                let body = self.call(
                    "/etcdserverpb.KV/Range",
                    encode_range(prefix, &prefix_end(prefix), true),
                )?;
                let mut found = Vec::new();
                for (field, value) in read_fields(&body)? {
                    if field != 2 {
                        continue;
                    }
                    let Field::Bytes(kv) = value else { continue };
                    let mut key = Vec::new();
                    let mut mod_revision = 0;
                    for (inner, inner_value) in read_fields(&kv)? {
                        match (inner, inner_value) {
                            (1, Field::Bytes(bytes)) => key = bytes,
                            (3, Field::Varint(revision)) => mod_revision = revision,
                            _ => {}
                        }
                    }
                    let key = String::from_utf8(key).unwrap_or_default();
                    if !key.is_empty() {
                        found.push((key, mod_revision));
                    }
                }
                Ok(found)
            }
        }
    }

    /// Current cluster-wide etcd revision (ResponseHeader.revision).
    /// Empty lists must advertise this so watches do not regress to "0".
    pub(crate) fn revision(&self) -> Result<u64, String> {
        match &self.inner {
            ClientInner::Local { db } => {
                let db = db.lock().map_err(|e| e.to_string())?;
                Ok(db.revision)
            }
            ClientInner::Remote { .. } => {
                let body = self.call(
                    "/etcdserverpb.KV/Range",
                    encode_range("\0", "", false),
                )?;
                revision_of(&body)
            }
        }
    }

    pub(crate) fn delete(&self, key: &str) -> Result<bool, String> {
        match &self.inner {
            ClientInner::Local { db } => {
                let mut db = db.lock().map_err(|e| e.to_string())?;
                let body = db.delete(&encode_delete(key))?;
                let mut deleted = 0;
                for (field, value) in read_fields(&body)? {
                    if field == 2 {
                        if let Field::Varint(count) = value {
                            deleted = count;
                        }
                    }
                }
                Ok(deleted > 0)
            }
            ClientInner::Remote { .. } => {
                let body = self.call("/etcdserverpb.KV/DeleteRange", encode_delete(key))?;
                let mut deleted = 0;
                for (field, value) in read_fields(&body)? {
                    if field == 2 {
                        if let Field::Varint(count) = value {
                            deleted = count;
                        }
                    }
                }
                Ok(deleted > 0)
            }
        }
    }

    fn range(&self, key: &str, range_end: &str, keys_only: bool) -> Result<Vec<Kv>, String> {
        let body = self.call(
            "/etcdserverpb.KV/Range",
            encode_range(key, range_end, keys_only),
        )?;
        let mut found = Vec::new();
        for (field, value) in read_fields(&body)? {
            if field != 2 {
                continue;
            }
            let Field::Bytes(kv) = value else { continue };
            let mut raw = Vec::new();
            let mut mod_revision = 0;
            for (inner, inner_value) in read_fields(&kv)? {
                match (inner, inner_value) {
                    (3, Field::Varint(revision)) => mod_revision = revision,
                    (5, Field::Bytes(bytes)) => raw = bytes,
                    _ => {}
                }
            }
            found.push(Kv {
                value: raw,
                mod_revision,
            });
        }
        Ok(found)
    }

    fn call(&self, path: &str, message: Vec<u8>) -> Result<Vec<u8>, String> {
        let ClientInner::Remote { jobs, .. } = &self.inner else {
            return Err("etcd local client cannot use gRPC call".into());
        };
        let (reply_tx, reply_rx) = mpsc::channel();
        jobs
            .send(Job {
                path: path.to_string(),
                message,
                reply: reply_tx,
            })
            .map_err(|_| "etcd client stopped".to_string())?;
        reply_rx
            .recv_timeout(CALL_TIMEOUT)
            .map_err(|_| "etcd call timed out".to_string())?
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        if let ClientInner::Remote { jobs, thread } = &mut self.inner {
            let (reply_tx, _reply_rx) = mpsc::channel();
            let _ = jobs.send(Job {
                path: String::new(),
                message: Vec::new(),
                reply: reply_tx,
            });
            if let Some(thread) = thread.take() {
                let _ = thread.join();
            }
        }
    }
}

async fn run_client(target: Target, mut jobs: async_mpsc::UnboundedReceiver<Job>, ready: Sender<Result<(), String>>) {
    let mut next = 0;
    let mut conn = match dial_any(&target, &mut next).await {
        Ok(conn) => {
            let _ = ready.send(Ok(()));
            Some(conn)
        }
        Err(err) => {
            let _ = ready.send(Err(err));
            return;
        }
    };
    while let Some(job) = jobs.recv().await {
        if job.path.is_empty() {
            break;
        }
        let reply = call_with_failover(&target, &mut conn, &mut next, &job.path, &job.message).await;
        let _ = job.reply.send(reply);
    }
}

/// A request that never left this process (the connection was already dead)
/// is retried on the other endpoints; one that was sent is not, since a `Put`
/// may have been applied.
async fn call_with_failover(
    target: &Target,
    conn: &mut Option<Conn>,
    next: &mut usize,
    path: &str,
    message: &[u8],
) -> Result<Vec<u8>, String> {
    let mut last_err = String::new();
    for _ in 0..=target.endpoints.len() {
        let current = match conn.take() {
            Some(current) => current,
            None => match dial_any(target, next).await {
                Ok(fresh) => fresh,
                Err(err) => return Err(err),
            },
        };
        let base = current.base.clone();
        match grpc_call(current.send, &base, path, message).await {
            Ok((send, body)) => {
                *conn = Some(Conn { send, base });
                return Ok(body);
            }
            Err(CallError::Sent(send, err)) => {
                *conn = send.map(|send| Conn { send, base });
                if conn.is_none() {
                    *next = (*next + 1) % target.endpoints.len();
                }
                return Err(err);
            }
            Err(CallError::NotSent(err)) => {
                eprintln!("[etcd] {base}: {err}; trying the next endpoint");
                *next = (*next + 1) % target.endpoints.len();
                last_err = err;
            }
        }
    }
    Err(last_err)
}

enum CallError {
    /// Connection was unusable before the request went out.
    NotSent(String),
    /// The request was (or may have been) delivered. `None` when the
    /// connection is broken.
    Sent(Option<h2::client::SendRequest<Bytes>>, String),
}

async fn grpc_call(
    send: h2::client::SendRequest<Bytes>,
    base: &str,
    path: &str,
    message: &[u8],
) -> Result<(h2::client::SendRequest<Bytes>, Vec<u8>), CallError> {
    let mut send = match send.ready().await {
        Ok(send) => send,
        Err(err) => return Err(CallError::NotSent(format!("etcd ready: {err}"))),
    };
    let request = match http::Request::builder()
        .method("POST")
        .version(http::Version::HTTP_2)
        .uri(format!("{base}{path}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(())
    {
        Ok(request) => request,
        Err(err) => return Err(CallError::Sent(Some(send), err.to_string())),
    };
    let (response, mut stream) = match send.send_request(request, false) {
        Ok(parts) => parts,
        Err(err) => return Err(CallError::NotSent(format!("etcd send: {err}"))),
    };
    if let Err(err) = stream.send_data(Bytes::from(grpc_frame(message)), true) {
        return Err(CallError::Sent(None, format!("etcd send: {err}")));
    }
    let response = match tokio::time::timeout(CALL_TIMEOUT, response).await {
        Ok(Ok(response)) => response,
        Ok(Err(err)) => return Err(CallError::Sent(None, format!("etcd response: {err}"))),
        Err(_) => return Err(CallError::Sent(None, "etcd response timed out".into())),
    };
    let (parts, mut body) = response.into_parts();
    if parts.status != http::StatusCode::OK {
        return Err(CallError::Sent(Some(send), format!("etcd HTTP {}", parts.status)));
    }
    if let Some(err) = grpc_error(&parts.headers) {
        return Err(CallError::Sent(Some(send), err));
    }
    let mut raw = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(err) => return Err(CallError::Sent(None, format!("etcd body: {err}"))),
        };
        let len = chunk.len();
        raw.extend_from_slice(&chunk);
        let _ = body.flow_control().release_capacity(len);
    }
    // Real etcd reports errors (e.g. "etcdserver: no leader") in trailers.
    if let Ok(Some(trailers)) = body.trailers().await {
        if let Some(err) = grpc_error(&trailers) {
            return Err(CallError::Sent(Some(send), err));
        }
    }
    match grpc_message(&raw) {
        Ok(message) => Ok((send, message)),
        Err(err) => Err(CallError::Sent(Some(send), err)),
    }
}

fn grpc_error(headers: &http::HeaderMap) -> Option<String> {
    let status = headers.get("grpc-status")?;
    if status == "0" {
        return None;
    }
    let message = headers
        .get("grpc-message")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    Some(format!("etcd grpc status {}: {message}", status.to_str().unwrap_or("?")))
}

async fn accept_loop(
    listener: TcpListener,
    db: std::sync::Arc<std::sync::Mutex<Db>>,
    mut shutdown: watch::Receiver<bool>,
) {
    // Rare flushes: encoding ~5MB kv.json under the Db mutex stalls every Range/Put
    // and surfaces as multi-second API latency / "etcd call timed out".
    let mut flush_tick = tokio::time::interval(Duration::from_secs(30));
    flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            _ = flush_tick.tick() => {
                // Clone map under the lock; serde JSON encode (~9MB) runs outside
                // so Range/Put are not stalled on CPU. Disk write stays outside too.
                let snapshot = {
                    let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
                    db.take_flush_snapshot()
                };
                if let Some((path, revision, keys)) = snapshot {
                    let write = tokio::task::spawn_blocking(move || {
                        #[derive(Serialize)]
                        struct SnapshotRef<'a> {
                            revision: u64,
                            keys: &'a BTreeMap<String, Record>,
                        }
                        let bytes = serde_json::to_vec(&SnapshotRef {
                            revision,
                            keys: &keys,
                        })
                        .map_err(|err| err.to_string())?;
                        let tmp = path.with_extension("json.tmp");
                        // Write + fsync tmp, then rename, so a reboot cannot leave
                        // an empty/truncated kv.json that crash-loops the apiserver.
                        use std::io::Write;
                        (|| -> Result<(), String> {
                            let mut f = fs::File::create(&tmp).map_err(|e| e.to_string())?;
                            f.write_all(&bytes).map_err(|e| e.to_string())?;
                            f.sync_all().map_err(|e| e.to_string())?;
                            fs::rename(&tmp, &path).map_err(|e| e.to_string())?;
                            // Best-effort sync of the parent dir after rename.
                            if let Some(parent) = path.parent() {
                                let _ = fs::File::open(parent).and_then(|d| d.sync_all());
                            }
                            Ok(())
                        })()
                    });
                    if let Err(err) = write.await.unwrap_or_else(|err| Err(err.to_string())) {
                        eprintln!("[etcd] flush write failed: {err}");
                        let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
                        db.dirty = true;
                    }
                }
            }
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else { break };
                stream.set_nodelay(true).ok();
                let db = db.clone();
                tokio::spawn(async move {
                    let Ok(mut connection) = h2::server::handshake(stream).await else { return };
                    while let Some(result) = connection.accept().await {
                        let Ok((request, respond)) = result else { break };
                        let db = db.clone();
                        tokio::spawn(async move {
                            let _ = serve_rpc(request, respond, db).await;
                        });
                    }
                });
            }
        }
    }
    let snapshot = {
        let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
        db.take_flush_snapshot()
    };
    if let Some((path, revision, keys)) = snapshot {
        let snap = Snapshot { revision, keys };
        match serde_json::to_vec(&snap) {
            Ok(bytes) => {
                let tmp = path.with_extension("json.tmp");
                use std::io::Write;
                let res = (|| -> Result<(), std::io::Error> {
                    let mut f = fs::File::create(&tmp)?;
                    f.write_all(&bytes)?;
                    f.sync_all()?;
                    fs::rename(&tmp, &path)?;
                    if let Some(parent) = path.parent() {
                        let _ = fs::File::open(parent).and_then(|d| d.sync_all());
                    }
                    Ok(())
                })();
                if let Err(err) = res {
                    eprintln!("[etcd] final flush failed: {err}");
                }
            }
            Err(err) => eprintln!("[etcd] final flush encode failed: {err}"),
        }
    }
}

async fn serve_rpc(
    request: http::Request<h2::RecvStream>,
    mut respond: h2::server::SendResponse<Bytes>,
    db: std::sync::Arc<std::sync::Mutex<Db>>,
) -> Result<(), String> {
    let path = request.uri().path().to_string();
    let (parts, mut body) = request.into_parts();
    let _ = parts;
    let mut raw = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk.map_err(|err| err.to_string())?;
        let len = chunk.len();
        raw.extend_from_slice(&chunk);
        let _ = body.flow_control().release_capacity(len);
        if raw.len() > 16 * 1024 * 1024 {
            return Err("etcd request is too large".into());
        }
    }
    let response = match grpc_message(&raw) {
        Ok(message) => {
            let mut db = db.lock().map_err(|e| e.to_string())?;
            match path.as_str() {
                "/etcdserverpb.KV/Put" => db.put(&message),
                "/etcdserverpb.KV/Range" => db.range(&message),
                "/etcdserverpb.KV/DeleteRange" => db.delete(&message),
                _ => Err(format!("unknown etcd method {path}")),
            }
        }
        Err(err) => Err(err),
    };
    let payload = match response {
        Ok(payload) => payload,
        Err(err) => {
            let _ = respond.send_response(grpc_status_response(&err), true);
            return Err(err);
        }
    };
    let mut stream = respond
        .send_response(grpc_ok_response(), false)
        .map_err(|err| err.to_string())?;
    stream
        .send_data(Bytes::from(grpc_frame(&payload)), true)
        .map_err(|err| err.to_string())?;
    Ok(())
}

struct Db {
    path: PathBuf,
    revision: u64,
    keys: BTreeMap<String, Record>,
    dirty: bool,
}

#[derive(Clone, Serialize, Deserialize)]
struct Record {
    mod_revision: u64,
    create_revision: u64,
    value: String,
}

#[derive(Serialize, Deserialize)]
struct Snapshot {
    revision: u64,
    keys: BTreeMap<String, Record>,
}

impl Db {
    fn open(dir: &Path) -> Result<Self, String> {
        let path = dir.join("kv.json");
        if !path.exists() {
            return Ok(Self {
                path,
                revision: 0,
                keys: BTreeMap::new(),
                dirty: false,
            });
        }
        let bytes = fs::read(&path).map_err(|err| format!("read {}: {err}", path.display()))?;
        // Empty/truncated file after an unclean reboot — start fresh instead of crash-looping.
        if bytes.iter().all(u8::is_ascii_whitespace) {
            eprintln!(
                "[etcd] {} is empty; starting with an empty store",
                path.display()
            );
            return Ok(Self {
                path,
                revision: 0,
                keys: BTreeMap::new(),
                dirty: false,
            });
        }
        let snapshot: Snapshot = serde_json::from_slice(&bytes)
            .map_err(|err| format!("parse {}: {err}", path.display()))?;
        Ok(Self {
            path,
            revision: snapshot.revision,
            keys: snapshot.keys,
            dirty: false,
        })
    }

    /// If dirty, clone the map and clear dirty. JSON encode + disk write happen
    /// outside the Db mutex (see accept_loop); caller must set dirty again on fail.
    fn take_flush_snapshot(&mut self) -> Option<(PathBuf, u64, BTreeMap<String, Record>)> {
        if !self.dirty {
            return None;
        }
        self.dirty = false;
        Some((self.path.clone(), self.revision, self.keys.clone()))
    }

    fn put(&mut self, message: &[u8]) -> Result<Vec<u8>, String> {
        let (key, value) = put_parts(message)?;
        let value = String::from_utf8(value).map_err(|_| "etcd value is not utf-8".to_string())?;
        self.revision += 1;
        let revision = self.revision;
        let create_revision = self
            .keys
            .get(&key)
            .map(|record| record.create_revision)
            .unwrap_or(revision);
        self.keys.insert(
            key,
            Record {
                mod_revision: revision,
                create_revision,
                value,
            },
        );
        self.dirty = true;
        Ok(encode_header_message(revision))
    }

    fn range(&self, message: &[u8]) -> Result<Vec<u8>, String> {
        let (key, range_end, keys_only) = range_parts(message)?;
        let mut out = encode_header_message(self.revision);
        // Encode directly from the map — avoid cloning every Record/String.
        if range_end.is_empty() {
            if let Some(record) = self.keys.get(&key) {
                let val = if keys_only {
                    &[][..]
                } else {
                    record.value.as_bytes()
                };
                let kv = encode_kv(&key, val, record.mod_revision);
                append_bytes(&mut out, 2, &kv);
            }
        } else {
            for (k, record) in self.keys.range(key..range_end) {
                let val = if keys_only {
                    &[][..]
                } else {
                    record.value.as_bytes()
                };
                let kv = encode_kv(k, val, record.mod_revision);
                append_bytes(&mut out, 2, &kv);
            }
        }
        Ok(out)
    }

    fn delete(&mut self, message: &[u8]) -> Result<Vec<u8>, String> {
        let key = delete_key(message)?;
        let removed = self.keys.remove(&key).is_some();
        if removed {
            self.revision += 1;
            self.dirty = true;
        }
        let mut out = encode_header_message(self.revision);
        append_varint(&mut out, 2, u64::from(removed));
        Ok(out)
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        if let Some((path, revision, keys)) = self.take_flush_snapshot() {
            let snap = Snapshot { revision, keys };
            if let Ok(bytes) = serde_json::to_vec(&snap) {
                let tmp = path.with_extension("json.tmp");
                let _ = fs::write(&tmp, &bytes).and_then(|_| fs::rename(&tmp, &path));
            }
        }
    }
}

fn encode_put(key: &str, value: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    append_bytes(&mut out, 1, key.as_bytes());
    append_bytes(&mut out, 2, value);
    out
}

fn encode_range(key: &str, range_end: &str, keys_only: bool) -> Vec<u8> {
    let mut out = Vec::new();
    append_bytes(&mut out, 1, key.as_bytes());
    if !range_end.is_empty() {
        append_bytes(&mut out, 2, range_end.as_bytes());
    }
    // RangeRequest.keys_only = field 8 (bool). etcd proto:
    // key=1 range_end=2 limit=3 revision=4 sort_order=5 sort_target=6
    // serializable=7 keys_only=8 count_only=9 ...
    if keys_only {
        append_varint(&mut out, 8, 1);
    }
    out
}

fn encode_delete(key: &str) -> Vec<u8> {
    let mut out = Vec::new();
    append_bytes(&mut out, 1, key.as_bytes());
    out
}

fn encode_header_message(revision: u64) -> Vec<u8> {
    let mut header = Vec::new();
    append_varint(&mut header, 3, revision);
    let mut out = Vec::new();
    append_bytes(&mut out, 1, &header);
    out
}

fn encode_kv(key: &str, value: &[u8], mod_revision: u64) -> Vec<u8> {
    let mut out = Vec::new();
    append_bytes(&mut out, 1, key.as_bytes());
    append_varint(&mut out, 3, mod_revision);
    append_bytes(&mut out, 5, value);
    out
}

fn put_parts(message: &[u8]) -> Result<(String, Vec<u8>), String> {
    let mut key = Vec::new();
    let mut value = Vec::new();
    for (field, part) in read_fields(message)? {
        match (field, part) {
            (1, Field::Bytes(bytes)) => key = bytes,
            (2, Field::Bytes(bytes)) => value = bytes,
            _ => {}
        }
    }
    let key = String::from_utf8(key).map_err(|_| "etcd key is not utf-8".to_string())?;
    if key.is_empty() {
        return Err("etcd key is empty".into());
    }
    Ok((key, value))
}

fn range_parts(message: &[u8]) -> Result<(String, String, bool), String> {
    let mut key = Vec::new();
    let mut range_end = Vec::new();
    let mut keys_only = false;
    for (field, part) in read_fields(message)? {
        match (field, part) {
            (1, Field::Bytes(bytes)) => key = bytes,
            (2, Field::Bytes(bytes)) => range_end = bytes,
            (8, Field::Varint(v)) => keys_only = v != 0,
            _ => {}
        }
    }
    Ok((
        String::from_utf8(key).map_err(|_| "etcd key is not utf-8".to_string())?,
        String::from_utf8(range_end).map_err(|_| "etcd range end is not utf-8".to_string())?,
        keys_only,
    ))
}

fn delete_key(message: &[u8]) -> Result<String, String> {
    Ok(range_parts(message)?.0)
}

fn revision_of(message: &[u8]) -> Result<u64, String> {
    for (field, value) in read_fields(message)? {
        if field == 1 {
            let Field::Bytes(header) = value else { continue };
            for (inner, inner_value) in read_fields(&header)? {
                if inner == 3 {
                    if let Field::Varint(revision) = inner_value {
                        return Ok(revision);
                    }
                }
            }
        }
    }
    Err("etcd response has no revision".into())
}

fn prefix_end(prefix: &str) -> String {
    let mut bytes = prefix.as_bytes().to_vec();
    while let Some(last) = bytes.pop() {
        if last < 255 {
            bytes.push(last + 1);
            break;
        }
    }
    String::from_utf8(bytes).unwrap_or_default()
}

enum Field {
    Varint(u64),
    Bytes(Vec<u8>),
}

fn read_fields(data: &[u8]) -> Result<Vec<(u32, Field)>, String> {
    let mut index = 0;
    let mut fields = Vec::new();
    while index < data.len() {
        let key = read_varint(data, &mut index).ok_or("truncated protobuf")?;
        let field = (key >> 3) as u32;
        match key & 7 {
            0 => {
                let value = read_varint(data, &mut index).ok_or("truncated varint")?;
                fields.push((field, Field::Varint(value)));
            }
            1 => {
                if index + 8 > data.len() {
                    return Err("truncated protobuf".into());
                }
                index += 8;
            }
            2 => {
                let len = read_varint(data, &mut index).ok_or("truncated length")? as usize;
                if index + len > data.len() {
                    return Err("truncated protobuf".into());
                }
                fields.push((field, Field::Bytes(data[index..index + len].to_vec())));
                index += len;
            }
            5 => {
                if index + 4 > data.len() {
                    return Err("truncated protobuf".into());
                }
                index += 4;
            }
            other => return Err(format!("unsupported protobuf wire type {other}")),
        }
    }
    Ok(fields)
}

fn read_varint(data: &[u8], index: &mut usize) -> Option<u64> {
    let mut result = 0u64;
    let mut shift = 0;
    while *index < data.len() && shift < 64 {
        let byte = data[*index];
        *index += 1;
        result |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(result);
        }
        shift += 7;
    }
    None
}

fn append_varint(out: &mut Vec<u8>, field: u32, value: u64) {
    write_varint(out, u64::from(field << 3));
    write_varint(out, value);
}

fn append_bytes(out: &mut Vec<u8>, field: u32, bytes: &[u8]) {
    write_varint(out, u64::from((field << 3) | 2));
    write_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn grpc_frame(message: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + message.len());
    out.push(0);
    out.extend_from_slice(&(message.len() as u32).to_be_bytes());
    out.extend_from_slice(message);
    out
}

fn grpc_message(frame: &[u8]) -> Result<Vec<u8>, String> {
    if frame.len() < 5 {
        return Err("truncated grpc frame".into());
    }
    let len = u32::from_be_bytes(frame[1..5].try_into().expect("4 bytes")) as usize;
    if frame.len() < 5 + len {
        return Err("truncated grpc message".into());
    }
    Ok(frame[5..5 + len].to_vec())
}

fn grpc_ok_response() -> http::Response<()> {
    http::Response::builder()
        .status(200)
        .header("content-type", "application/grpc")
        .body(())
        .expect("grpc response")
}

fn grpc_status_response(err: &str) -> http::Response<()> {
    let message = err.replace(|ch: char| !ch.is_ascii() || ch.is_control(), " ");
    http::Response::builder()
        .status(200)
        .header("content-type", "application/grpc")
        .header("grpc-status", "13")
        .header("grpc-message", message)
        .body(())
        .unwrap_or_else(|_| grpc_ok_response())
}

static EPHEMERAL_COUNT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(crate) fn ephemeral() -> Result<(Server, Client), ApiError> {
    // The counter keeps two stores started in the same clock tick apart. The
    // clock can be coarser than a microsecond, and a shared directory would
    // let one store delete the other's data.
    let count = EPHEMERAL_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "k8s-etcd-{}-{}-{count}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0)
    ));
    let server = Server::bind(&dir, "127.0.0.1:0".parse().expect("loopback"), Some(dir.clone()))?;
    let client = server.local_client();
    Ok((server, client))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_endpoints_handles_schemes_and_ipv6() {
        let eps = parse_endpoints("https://10.0.0.1:2379, http://[fd00::1]:2379,etcd-2:2379", false).unwrap();
        assert_eq!(eps.len(), 3);
        assert_eq!(eps[0], Endpoint { host: "10.0.0.1".into(), port: 2379, tls: true });
        assert_eq!(eps[1], Endpoint { host: "fd00::1".into(), port: 2379, tls: false });
        assert_eq!(eps[1].authority(), "[fd00::1]:2379");
        assert_eq!(eps[2], Endpoint { host: "etcd-2".into(), port: 2379, tls: false });
        assert!(parse_endpoints("etcd-2:2379", true).unwrap()[0].tls);
        assert!(parse_endpoints("", false).is_err());
        assert!(parse_endpoints("10.0.0.1", false).is_err());
        assert!(parse_endpoints("10.0.0.1:notaport", false).is_err());
    }

    #[test]
    fn https_servers_require_tls_files() {
        assert!(Target::parse("https://127.0.0.1:2379", None).is_err());
        assert!(Target::parse("http://127.0.0.1:2379", None).is_ok());
    }

    #[test]
    fn client_fails_over_to_a_live_endpoint() {
        let (server, _local) = ephemeral().unwrap();
        // A port nothing listens on: bind then drop.
        let dead = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let servers = format!("http://{dead},http://{}", server.addr());
        let client = Client::connect_target(Target::parse(&servers, None).unwrap()).unwrap();
        client.put("/k", b"v").unwrap();
        assert_eq!(client.range_exact("/k").unwrap().unwrap().value, b"v");
    }

    /// etcd with `--client-cert-auth`: mTLS, ALPN h2. Terminates TLS and
    /// forwards to the plaintext embedded server.
    fn mtls_proxy(upstream: SocketAddr, dir: &Path) -> (SocketAddr, TlsFiles) {
        use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair};
        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let leaf = |sans: Vec<String>, usage: ExtendedKeyUsagePurpose| {
            let key = KeyPair::generate().unwrap();
            let mut params = CertificateParams::new(sans).unwrap();
            params.extended_key_usages = vec![usage];
            let cert = params.signed_by(&key, &ca, &ca_key).unwrap();
            (cert.pem(), key.serialize_pem())
        };
        let (server_pem, server_key) = leaf(vec!["127.0.0.1".into()], ExtendedKeyUsagePurpose::ServerAuth);
        let (client_pem, client_key) = leaf(Vec::new(), ExtendedKeyUsagePurpose::ClientAuth);
        fs::write(dir.join("ca.crt"), ca.pem()).unwrap();
        fs::write(dir.join("client.crt"), &client_pem).unwrap();
        fs::write(dir.join("client.key"), &client_key).unwrap();

        crate::client::install_crypto();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca.der().clone()).unwrap();
        let verifier = rustls::server::WebPkiClientVerifier::builder(std::sync::Arc::new(roots))
            .build()
            .unwrap();
        let mut config = rustls::ServerConfig::builder()
            .with_client_cert_verifier(verifier)
            .with_single_cert(
                crate::client::load_certs(&server_pem).unwrap(),
                crate::client::load_key(&server_key).unwrap(),
            )
            .unwrap();
        config.alpn_protocols = vec![b"h2".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(async move {
                let listener = TcpListener::from_std(listener).unwrap();
                while let Ok((stream, _)) = listener.accept().await {
                    let acceptor = acceptor.clone();
                    tokio::spawn(async move {
                        let Ok(mut tls) = acceptor.accept(stream).await else { return };
                        assert_eq!(tls.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));
                        let Ok(mut plain) = TcpStream::connect(upstream).await else { return };
                        let _ = tokio::io::copy_bidirectional(&mut tls, &mut plain).await;
                    });
                }
            });
        });
        let files = TlsFiles {
            ca: dir.join("ca.crt"),
            cert: dir.join("client.crt"),
            key: dir.join("client.key"),
        };
        (addr, files)
    }

    #[test]
    fn client_speaks_mtls_to_https_endpoints() {
        let (server, _local) = ephemeral().unwrap();
        let dir = std::env::temp_dir().join(format!("etcd-mtls-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let (addr, files) = mtls_proxy(server.addr(), &dir);
        let target = Target::parse(&format!("https://{addr}"), Some(&files)).unwrap();
        let client = Client::connect_target(target).unwrap();
        let revision = client.put("/tls", b"ok").unwrap();
        let found = client.range_exact("/tls").unwrap().unwrap();
        assert_eq!(found.value, b"ok");
        assert_eq!(found.mod_revision, revision);

        // A missing client certificate fails up front, not at first request.
        let mut anonymous = files.clone();
        anonymous.cert = dir.join("missing.crt");
        assert!(Target::parse(&format!("https://{addr}"), Some(&anonymous)).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn prefix_end_advances_last_byte() {
        assert_eq!(prefix_end("abc"), "abd");
        assert_eq!(prefix_end("/registry/pods/"), "/registry/pods0");
        assert_eq!(prefix_end(""), "");
        // Increment after ASCII '/' (0x2f) yields '0' (0x30).
        assert_eq!(prefix_end("z"), "{");
    }

    #[test]
    fn varint_and_grpc_frame_round_trips() {
        let mut buf = Vec::new();
        write_varint(&mut buf, 0);
        write_varint(&mut buf, 127);
        write_varint(&mut buf, 128);
        write_varint(&mut buf, 300);
        let mut index = 0;
        assert_eq!(read_varint(&buf, &mut index), Some(0));
        assert_eq!(read_varint(&buf, &mut index), Some(127));
        assert_eq!(read_varint(&buf, &mut index), Some(128));
        assert_eq!(read_varint(&buf, &mut index), Some(300));
        assert_eq!(index, buf.len());

        let message = b"hello-etcd";
        let frame = grpc_frame(message);
        assert_eq!(frame[0], 0);
        assert_eq!(&frame[5..], message);
        assert_eq!(grpc_message(&frame).unwrap(), message);
        assert!(grpc_message(&frame[..3]).is_err());
        assert!(grpc_message(&[0, 0, 0, 0, 5, 1]).is_err());
    }

    #[test]
    fn encode_helpers_round_trip_through_decoders() {
        let put = encode_put("/k", b"v");
        assert_eq!(put_parts(&put).unwrap(), ("/k".into(), b"v".to_vec()));

        let range = encode_range("/prefix", "/prefiy", true);
        assert_eq!(
            range_parts(&range).unwrap(),
            ("/prefix".into(), "/prefiy".into(), true)
        );
        let range_plain = encode_range("/k", "", false);
        assert_eq!(
            range_parts(&range_plain).unwrap(),
            ("/k".into(), "".into(), false)
        );

        let delete = encode_delete("/gone");
        assert_eq!(delete_key(&delete).unwrap(), "/gone");

        let header = encode_header_message(99);
        assert_eq!(revision_of(&header).unwrap(), 99);

        let kv = encode_kv("/obj", b"{}", 7);
        let fields = read_fields(&kv).unwrap();
        assert!(fields.iter().any(|(f, _)| *f == 1));
        assert!(fields.iter().any(|(f, v)| matches!((f, v), (3, Field::Varint(7)))));
        assert!(fields
            .iter()
            .any(|(f, v)| matches!((f, v), (5, Field::Bytes(b)) if b == b"{}")));
    }
}
