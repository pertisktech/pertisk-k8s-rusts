use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use bytes::Bytes;
use h3::server::RequestResolver;
use h3_quinn::quinn::{self, crypto::rustls::QuicServerConfig};
use rustls::pki_types::CertificateDer;
use tokio::sync::{Semaphore, watch};

use crate::client::{install_crypto, load_certs, load_key};
use crate::exec::{self, PROTOCOL_HEADER};
use crate::store::Store;
use crate::ApiError;
use crate::Client;

#[derive(Clone)]
pub enum ExecRole {
    /// Kubelet runs the process. Each exec channel is its own HTTP/3 stream.
    Terminate,
    /// kube-apiserver checks the pod, then forwards the session to kubelet.
    Proxy {
        ca_pem: String,
        client_cert_pem: String,
        client_key_pem: String,
    },
}

pub struct ServerConfig {
    pub bind: SocketAddr,
    pub cert_pem: String,
    pub key_pem: String,
    pub client_ca_pem: String,
    pub role: ExecRole,
    /// Directory where kubelet writes pod process logs. The apiserver leaves this empty.
    pub pod_dir: Option<std::path::PathBuf>,
    /// Cluster CA key. Present on kube-apiserver so a worker can bootstrap a kubelet certificate.
    pub ca_key_pem: Option<String>,
    /// Directory for the etcd key-value file. Empty uses a temporary directory.
    pub etcd_dir: Option<std::path::PathBuf>,
}

struct Service {
    store: Store,
    role: ExecRole,
    logs: Mutex<HashMap<(String, String), Vec<u8>>>,
    exec_sessions: Mutex<HashMap<u64, Arc<exec::ChannelSession>>>,
    next_exec: AtomicU64,
    pod_dir: Option<std::path::PathBuf>,
    ca_pem: String,
    ca_key_pem: Option<String>,
    /// Mints and verifies ServiceAccount tokens; only kube-apiserver holds the CA key.
    sa_signer: Option<crate::sa_token::Signer>,
    shutdown: watch::Receiver<bool>,
}

pub struct ServerHandle {
    pub addr: SocketAddr,
    pub etcd_addr: SocketAddr,
    shutdown: Option<watch::Sender<bool>>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(true);
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

pub fn spawn_background(config: ServerConfig) -> Result<ServerHandle, ApiError> {
    spawn_background_with_tcp(config, false)
}

pub fn spawn_background_with_tcp(
    config: ServerConfig,
    allow_tcp: bool,
) -> Result<ServerHandle, ApiError> {
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let thread = std::thread::spawn(move || {
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(err) => {
                let _ = ready_tx.send(Err(ApiError::message(err)));
                return;
            }
        };
        let etcd_dir = config.etcd_dir.clone();
        let role = config.role.clone();
        let pod_dir = config.pod_dir.clone();
        let ca_pem = config.client_ca_pem.clone();
        let ca_key_pem = config.ca_key_pem.clone();
        let shutdown_for_service = shutdown_rx.clone();
        // rustls picks by server order, so h2 must come first or every client
        // offering both lands on HTTP/1.1. WebSocket exec clients (kube-rs,
        // client-go) only offer http/1.1 and still get the Upgrade path.
        let tcp_tls = if allow_tcp {
            match tls_server_config(&config, vec![b"h2".to_vec(), b"http/1.1".to_vec()]) {
                Ok(tls) => Some(tokio_rustls::TlsAcceptor::from(Arc::new(tls))),
                Err(err) => {
                    let _ = ready_tx.send(Err(err));
                    return;
                }
            }
        } else {
            None
        };
        let bound = runtime.block_on(bind(config));
        let endpoint = match bound {
            Ok(endpoint) => endpoint,
            Err(err) => {
                let _ = ready_tx.send(Err(err));
                return;
            }
        };
        let addr = match endpoint.local_addr() {
            Ok(addr) => addr,
            Err(err) => {
                let _ = ready_tx.send(Err(ApiError::message(err)));
                return;
            }
        };
        let tcp_listener = if tcp_tls.is_some() {
            match runtime.block_on(tokio::net::TcpListener::bind(addr)) {
                Ok(listener) => Some(listener),
                Err(err) => {
                    let _ = ready_tx.send(Err(ApiError::message(format!("tcp bind {addr}: {err}"))));
                    return;
                }
            }
        } else {
            None
        };
        let store = if let Ok(raw) = std::env::var("PERTISK_ETCD_SERVERS") {
            external_store(&raw)
        } else {
            match etcd_dir {
                Some(dir) => Store::open(&dir),
                None => Store::ephemeral(),
            }
        };
        let store = match store {
            Ok(store) => store,
            Err(err) => {
                let _ = ready_tx.send(Err(err));
                return;
            }
        };
        crate::authz::seed_bootstrap_roles(&store);
        crate::authz::seed_extension_apiserver_authentication(&store, &ca_pem);
        let etcd_addr = store.etcd_addr();
        let _ = ready_tx.send(Ok((addr, etcd_addr)));
        let sa_signer = ca_key_pem.as_deref().map(crate::sa_token::Signer::from_ca_key);
        let service = Arc::new(Service {
            store,
            role,
            logs: Mutex::new(HashMap::new()),
            exec_sessions: Mutex::new(HashMap::new()),
            next_exec: AtomicU64::new(1),
            pod_dir,
            ca_pem,
            ca_key_pem,
            sa_signer,
            shutdown: shutdown_for_service,
        });
        runtime.block_on(async move {
            if let (Some(listener), Some(acceptor)) = (tcp_listener, tcp_tls) {
                let tcp_service = service.clone();
                let tcp_shutdown = shutdown_rx.clone();
                tokio::spawn(tcp_accept_loop(listener, acceptor, tcp_shutdown, tcp_service));
            }
            {
                let reap_service = service.clone();
                let mut reap_shutdown = shutdown_rx.clone();
                tokio::spawn(async move {
                    let mut tick =
                        tokio::time::interval(std::time::Duration::from_secs(2));
                    let mut slow =
                        tokio::time::interval(std::time::Duration::from_secs(30));
                    let mut slow_ticks = 0u64;
                    let mut ticks = 0u64;
                    loop {
                        tokio::select! {
                            _ = tick.tick() => {
                                ticks += 1;
                                if ticks % 5 == 0 {
                                    reap_service.store.finalize_namespaces();
                                }
                                reap_service.store.reap_closed_watchers();
                                crate::store::write_coalesce_gc();
                                // Drop finished exec sessions clients abandoned without Close.
                                {
                                    let mut sessions = reap_service
                                        .exec_sessions
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner());
                                    let before = sessions.len();
                                    sessions.retain(|_, s| !s.is_finished());
                                    if before > sessions.len() {
                                        // keep map from retaining ExecOutput forever
                                    }
                                    if sessions.len() > 64 {
                                        sessions.clear();
                                    }
                                }
                            }
                            _ = slow.tick() => {
                                reap_service.store.gc_old_events();
                                // Bound in-memory exec log append buffers.
                                {
                                    let mut logs = reap_service
                                        .logs
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner());
                                    if logs.len() > 64 {
                                        logs.clear();
                                    }
                                }
                                // jemalloc (not glibc): malloc_trim is a no-op here.
                                jemalloc_purge_arenas();
                                slow_ticks += 1;
                                if slow_ticks % 2 == 1 {
                                    if let Some((allocated, resident)) = jemalloc_heap() {
                                        eprintln!(
                                            "[mem] allocated={}MiB resident={}MiB watchers={} {}",
                                            allocated >> 20,
                                            resident >> 20,
                                            reap_service.store.watcher_count(),
                                            LIVE.summary()
                                        );
                                    }
                                }
                            }
                            changed = reap_shutdown.changed() => {
                                if changed.is_err() || *reap_shutdown.borrow() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
            accept_loop(endpoint, shutdown_rx, service).await;
        });
    });
    let (addr, etcd_addr) = ready_rx
        .recv()
        .map_err(|err| ApiError::message(err))??;
    Ok(ServerHandle {
        addr,
        etcd_addr,
        shutdown: Some(shutdown_tx),
        thread: Some(thread),
    })
}

/// `PERTISK_ETCD_SERVERS` (all members, comma-separated) with the client
/// certificate from `PERTISK_ETCD_CAFILE` / `_CERTFILE` / `_KEYFILE`.
fn external_store(servers: &str) -> Result<Store, ApiError> {
    let var = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
    let tls = match (
        var("PERTISK_ETCD_CAFILE"),
        var("PERTISK_ETCD_CERTFILE"),
        var("PERTISK_ETCD_KEYFILE"),
    ) {
        (Some(ca), Some(cert), Some(key)) => Some(crate::etcd::TlsFiles {
            ca: ca.into(),
            cert: cert.into(),
            key: key.into(),
        }),
        (None, None, None) => None,
        _ => {
            return Err(ApiError::message(
                "set all of --etcd-cafile, --etcd-certfile and --etcd-keyfile, or none",
            ))
        }
    };
    let target = crate::etcd::Target::parse(servers, tls.as_ref())
        .map_err(|err| ApiError::message(format!("invalid --etcd-servers '{servers}': {err}")))?;
    // Only labels this store (coalescing cache key, etcd address log line).
    let label = SocketAddr::from(([127, 0, 0, 1], 2379));
    Store::connect_target(target, label)
}

fn tls_server_config(
    config: &ServerConfig,
    alpn: Vec<Vec<u8>>,
) -> Result<rustls::ServerConfig, ApiError> {
    install_crypto();
    let mut roots = rustls::RootCertStore::empty();
    for cert in load_certs(&config.client_ca_pem)? {
        roots.add(cert).map_err(ApiError::message)?;
    }
    let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
        .allow_unauthenticated()
        .build()
        .map_err(ApiError::message)?;
    let builder = rustls::ServerConfig::builder().with_client_cert_verifier(verifier);
    let mut tls = match (&config.role, crate::kubelet_node::serving_resolver()) {
        (ExecRole::Terminate, Some(resolver)) => builder.with_cert_resolver(resolver),
        _ => builder
            .with_single_cert(load_certs(&config.cert_pem)?, load_key(&config.key_pem)?)
            .map_err(ApiError::message)?,
    };
    tls.alpn_protocols = alpn;
    Ok(tls)
}

fn bind(config: ServerConfig) -> impl std::future::Future<Output = Result<quinn::Endpoint, ApiError>> {
    async move {
        let tls = tls_server_config(&config, vec![b"h3".to_vec()])?;
        let mut server = quinn::ServerConfig::with_crypto(Arc::new(
            QuicServerConfig::try_from(tls).map_err(ApiError::message)?,
        ));
        let mut transport = quinn::TransportConfig::default();
        // Keep-alive must be well below idle timeout so live watches stay up, but
        // idle timeout must be finite — None let dead QUIC sessions (and their
        // stream/task state) accumulate without bound under Cilium reconnects.
        transport.keep_alive_interval(Some(std::time::Duration::from_secs(20)));
        transport.max_idle_timeout(Some(
            std::time::Duration::from_secs(45)
                .try_into()
                .expect("45s idle timeout fits IdleTimeout"),
        ));
        // Default is 10 MiB of unacked data per connection; a client that stops
        // reading its watch streams pinned that much RSS per QUIC session.
        transport.send_window(4 * 1024 * 1024);
        // Clients multiplex every unary request onto one pooled connection;
        // quinn's default of 100 open streams would queue a busy controller.
        transport.max_concurrent_bidi_streams(1024u32.into());
        // quinn leaves the connection receive window unbounded, so 1024 streams
        // at the 1.25 MiB stream window could buffer >1 GiB from one client.
        transport.receive_window(quinn::VarInt::from_u32(16 * 1024 * 1024));
        transport.max_concurrent_uni_streams(16u32.into());
        // HTTP/3 here never uses QUIC datagrams; don't reserve a buffer for them.
        transport.datagram_receive_buffer_size(None);
        server.transport_config(Arc::new(transport));
        let socket = udp_socket(config.bind).map_err(ApiError::message)?;
        let runtime = quinn::default_runtime()
            .ok_or_else(|| ApiError::message("no async runtime for QUIC"))?;
        let endpoint = match config.ca_key_pem.as_deref() {
            Some(ca_key) => {
                let cid_key = ResetKey::derive(b"connection id", ca_key);
                let cid_key = u64::from_le_bytes(cid_key.0[..8].try_into().expect("8 bytes"));
                let mut endpoint =
                    quinn::EndpointConfig::new(Arc::new(ResetKey::derive(b"stateless reset", ca_key)));
                // A server only resets connection IDs its own generator would
                // have issued, so the generator's key is shared as well.
                endpoint.cid_generator(move || {
                    Box::new(quinn_proto::HashedConnectionIdGenerator::from_key(cid_key))
                });
                endpoint
            }
            None => quinn::EndpointConfig::default(),
        };
        quinn::Endpoint::new(endpoint, Some(server), socket, runtime).map_err(ApiError::message)
    }
}

/// Stateless-reset key shared by every apiserver of a cluster. With a per-process
/// key, a QUIC connection whose server went away (VIP moved, apiserver
/// restarted) gets a reset the client cannot verify and hangs until its idle
/// timeout; with the same key on every control plane it is reset at once.
struct ResetKey([u8; 32]);

impl ResetKey {
    fn derive(purpose: &[u8], ca_key_pem: &str) -> Self {
        use sha2::Digest;
        let mut hash = sha2::Sha256::new();
        hash.update(b"pertisk apiserver QUIC ");
        hash.update(purpose);
        hash.update(b"\0");
        hash.update(ca_key_pem.trim().as_bytes());
        Self(hash.finalize().into())
    }

    fn mac(&self, data: &[u8]) -> hmac::Hmac<sha2::Sha256> {
        use hmac::Mac;
        let mut mac = <hmac::Hmac<sha2::Sha256> as Mac>::new_from_slice(&self.0).expect("HMAC takes any key length");
        mac.update(data);
        mac
    }
}

impl quinn::crypto::HmacKey for ResetKey {
    fn sign(&self, data: &[u8], signature_out: &mut [u8]) {
        use hmac::Mac;
        signature_out.copy_from_slice(&self.mac(data).finalize().into_bytes());
    }

    fn signature_len(&self) -> usize {
        32
    }

    fn verify(&self, data: &[u8], signature: &[u8]) -> Result<(), quinn::crypto::CryptoError> {
        use hmac::Mac;
        self.mac(data).verify_slice(signature).map_err(|_| quinn::crypto::CryptoError)
    }
}

/// Kernel-default UDP buffers (~208 KiB) drop datagrams when watch fan-out
/// or a large LIST bursts; the kernel clamps the request to `net.core.{r,w}mem_max`.
const UDP_BUFFER_BYTES: usize = 7 * 1024 * 1024;

fn udp_socket(addr: SocketAddr) -> std::io::Result<std::net::UdpSocket> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
    if addr.is_ipv6() {
        let _ = socket.set_only_v6(false);
    }
    let _ = socket.set_recv_buffer_size(UDP_BUFFER_BYTES);
    let _ = socket.set_send_buffer_size(UDP_BUFFER_BYTES);
    socket.bind(&addr.into())?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

async fn accept_loop(
    endpoint: quinn::Endpoint,
    mut shutdown: watch::Receiver<bool>,
    service: Arc<Service>,
) {
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    endpoint.close(0u32.into(), b"shutdown");
                    // Without this the runtime drops before CONNECTION_CLOSE is
                    // sent, and clients only notice at the 45 s idle timeout.
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(1),
                        endpoint.wait_idle(),
                    )
                    .await;
                    break;
                }
            }
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else { break };
                let service = service.clone();
                tokio::spawn(async move {
                if let Ok(connection) = incoming.await {
                    let _live = Live::new(&LIVE.quic_conns);
                    let user = cert_user(&connection);
                    let _ = serve_connection(service, connection, user).await;
                }
                });
            }
        }
    }
}

async fn serve_connection(
    service: Arc<Service>,
    connection: quinn::Connection,
    user: Option<User>,
) -> Result<(), ApiError> {
    let quic = connection.clone();
    let peer = connection.remote_address().to_string();
    let mut h3_conn = h3::server::Connection::new(h3_quinn::Connection::new(connection))
        .await
        .map_err(ApiError::message)?;
    loop {
        // h3's accept does not always return once the peer has closed the QUIC
        // connection, which left one task (and its buffers) per finished client
        // request alive forever.
        let next = tokio::select! {
            next = h3_conn.accept() => next,
            _ = quic.closed() => break,
        };
        let Ok(Some(resolver)) = next else { break };
        let service = service.clone();
        let user = user.clone();
        let peer = peer.clone();
        tokio::spawn(async move {
            let _live = Live::new(&LIVE.h3_streams);
            let _ = handle_resolver(service, resolver, user, &peer).await;
        });
    }
    Ok(())
}

async fn handle_resolver<C>(
    service: Arc<Service>,
    resolver: RequestResolver<C, Bytes>,
    cert_user: Option<User>,
    peer: &str,
) -> Result<(), ApiError>
where
    C: h3::quic::Connection<Bytes>,
{
    let (request, mut stream) = resolver.resolve_request().await.map_err(ApiError::message)?;
    let mut body = Vec::new();
    while let Some(mut chunk) = stream.recv_data().await.map_err(ApiError::message)? {
        use bytes::Buf;
        if body.len() > 4 * 1024 * 1024 {
            break;
        }
        let bytes = chunk.copy_to_bytes(chunk.remaining());
        body.extend_from_slice(&bytes);
    }
    let path = request.uri().path().to_string();
    let method = request.method().as_str().to_string();
    let query = request.uri().query().unwrap_or("").to_string();
    let proto = request.version();
    let target = if query.is_empty() {
        path.clone()
    } else {
        format!("{path}?{query}")
    };
    let authorization = request
        .headers()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    // Sample access logs: full logging was tens of MB/s under UI+Cilium poll.
    if !query.contains("watch=") && should_log_access(&method) {
        let who = request_user_label(cert_user.as_ref(), authorization.as_deref(), &service);
        eprintln!("[{proto:?} QUIC] {method} {target} user={who}");
    }
    let protocol = request
        .headers()
        .get(PROTOCOL_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let accept = request
        .headers()
        .get("accept")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let request_content_type = request
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let impersonation = impersonation_headers(request.headers());
    match dispatch(
        &service,
        cert_user,
        &method,
        &path,
        &query,
        authorization.as_deref(),
        &impersonation,
        protocol.as_deref(),
        accept.as_deref(),
        request_content_type.as_deref(),
        &body,
    )
    .await
    {
        Dispatch::Bytes {
            status,
            content_type,
            body,
        } => send_bytes::<C>(&mut stream, status, content_type, &body).await,
        Dispatch::Watch {
            path,
            query,
            owner,
            node,
            partial_meta,
            drop_managed_fields,
        } => {
            serve_watch::<C>(
                service,
                stream,
                &path,
                &query,
                &owner,
                peer,
                node,
                partial_meta,
                drop_managed_fields,
            )
            .await
        }
        Dispatch::LogFollow { path, query } => serve_log_follow::<C>(service, stream, &path, &query).await,
    }
}

enum Dispatch {
    Bytes {
        status: u16,
        content_type: &'static str,
        body: Vec<u8>,
    },
    Watch {
        path: String,
        query: String,
        owner: String,
        node: Option<String>,
        partial_meta: bool,
        drop_managed_fields: bool,
    },
    /// `GET .../log?follow=true`, streamed until the container is done.
    LogFollow { path: String, query: String },
}

fn wants_partial_object_metadata(accept: Option<&str>) -> bool {
    accept
        .unwrap_or("")
        .to_ascii_lowercase()
        .contains("partialobjectmetadata")
}

fn wants_drop_managed_fields(accept: Option<&str>) -> bool {
    accept
        .unwrap_or("")
        .to_ascii_lowercase()
        .contains("drop=metadata.managedfields")
}

fn strip_managed_fields_value(value: &mut serde_json::Value) {
    if let Some(meta) = value.get_mut("metadata").and_then(|m| m.as_object_mut()) {
        meta.remove("managedFields");
    }
    if let Some(items) = value.get_mut("items").and_then(|i| i.as_array_mut()) {
        for item in items {
            if let Some(meta) = item.get_mut("metadata").and_then(|m| m.as_object_mut()) {
                meta.remove("managedFields");
            }
        }
    }
}

fn strip_managed_fields(payload: &mut Vec<u8>) {
    let Ok(mut value) = serde_json::from_slice::<serde_json::Value>(payload) else {
        return;
    };
    strip_managed_fields_value(&mut value);
    if let Ok(bytes) = serde_json::to_vec(&value) {
        *payload = bytes;
    }
}

fn maybe_drop_managed_fields(mut object: serde_json::Value, drop: bool) -> serde_json::Value {
    if drop {
        strip_managed_fields_value(&mut object);
    }
    object
}

fn to_partial_object_metadata(object: &serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "kind": "PartialObjectMetadata",
        "apiVersion": "meta.k8s.io/v1",
        "metadata": object.get("metadata").cloned().unwrap_or(serde_json::json!({}))
    })
}

fn watch_bookmark_object(
    _sample: Option<&serde_json::Value>,
    resource_version: u64,
    partial_meta: bool,
    resource_kind: &str,
    resource_api_version: &str,
    initial_events_end: bool,
) -> serde_json::Value {
    // client-go WatchList / sendInitialEvents requires this annotation ONLY on
    // the terminal BOOKMARK after the initial ADDED burst. Putting it on
    // keepalives / RV watches makes reflectors churn and leak watchers.
    let meta = if initial_events_end {
        serde_json::json!({
            "resourceVersion": resource_version.to_string(),
            "annotations": {
                "k8s.io/initial-events-end": "true"
            }
        })
    } else {
        serde_json::json!({
            "resourceVersion": resource_version.to_string()
        })
    };
    if partial_meta {
        return serde_json::json!({
            "kind": "PartialObjectMetadata",
            "apiVersion": "meta.k8s.io/v1",
            "metadata": meta
        });
    }
    // Always type the BOOKMARK as the watched resource. Empty lists used to
    // fall back to Status/v1, which Cilium rejects (`expectedType=*CiliumNode
    // actualType=*v1.Status`) so HasSynced never completes.
    let mut bookmark = serde_json::json!({
        "kind": resource_kind,
        "apiVersion": resource_api_version,
        "metadata": meta
    });
    // emberstack/reflector SecretWatcher does `item.Type.StartsWith("helm.sh")`
    // on every WatchList event, including BOOKMARK. A null Type NRE-loops the
    // session; give BOOKMARK an empty type so it is ignored harmlessly.
    if resource_kind == "Secret" {
        bookmark["type"] = serde_json::json!("");
    }
    bookmark
}

fn list_as_partial_object_metadata(mut list: serde_json::Value) -> serde_json::Value {
    list["kind"] = serde_json::json!("PartialObjectMetadataList");
    list["apiVersion"] = serde_json::json!("meta.k8s.io/v1");
    if let Some(items) = list.get_mut("items").and_then(|v| v.as_array_mut()) {
        for item in items.iter_mut() {
            *item = to_partial_object_metadata(item);
        }
    }
    list
}

async fn dispatch(
    service: &Service,
    cert_user: Option<User>,
    method: &str,
    path: &str,
    query: &str,
    authorization: Option<&str>,
    impersonation: &crate::authz::Impersonation,
    protocol: Option<&str>,
    accept: Option<&str>,
    content_type: Option<&str>,
    body: &[u8],
) -> Dispatch {
    if let ExecRole::Terminate = &service.role {
        let user = cert_user.as_ref().map(|user| (user.username.clone(), user.groups.clone()));
        if let Some((status, content_type, body)) =
            crate::kubelet_node::handle(method, path, user, bearer(authorization)).await
        {
            return Dispatch::Bytes { status, content_type, body };
        }
    }
    if method == "POST" && path == "/api/v1/bootstrap/kubelet" {
        let (status, payload) = bootstrap_kubelet(service, authorization, body);
        return Dispatch::Bytes {
            status,
            content_type: "application/json",
            body: payload,
        };
    }
    if method == "GET" && path == "/api/v1/bootstrap/certs" {
        let (status, payload) = bootstrap_certs(service, authorization);
        return Dispatch::Bytes {
            status,
            content_type: "application/json",
            body: payload,
        };
    }
    let user = if cert_user.is_some() {
        cert_user
    } else if let Some(token) = bearer(authorization) {
        match service_account_user(service, token) {
            Some(user) => Some(user),
            None if public_request(method, path) => None,
            None => {
                return Dispatch::Bytes {
                    status: 401,
                    content_type: "text/plain",
                    body: b"invalid bearer token\n".to_vec(),
                };
            }
        }
    } else {
        None
    };
    if user.is_none() && !public_request(method, path) {
        return Dispatch::Bytes {
            status: 401,
            content_type: "text/plain",
            body: b"client certificate required\n".to_vec(),
        };
    }
    let user = match (user, impersonation.requested()) {
        (Some(real), true) => {
            match crate::authz::impersonate(&service.store, &real.username, &real.groups, impersonation) {
                Ok((username, groups)) => Some(User { username, groups }),
                Err((status, body)) => {
                    return Dispatch::Bytes { status, content_type: "application/json", body };
                }
            }
        }
        (None, true) => {
            return Dispatch::Bytes {
                status: 401,
                content_type: "text/plain",
                body: b"impersonation requires an authenticated user\n".to_vec(),
            };
        }
        (user, false) => user,
    };
    if method == "POST" && path == crate::kubelet_node::SERVING_PATH {
        let (status, body) = kubelet_serving(service, user.as_ref());
        return Dispatch::Bytes {
            status,
            content_type: "application/json",
            body,
        };
    }
    if (method == "POST" || method == "GET")
        && path == "/apis/authentication.k8s.io/v1/selfsubjectreviews"
    {
        let Some(user) = user else {
            return Dispatch::Bytes {
                status: 401,
                content_type: "text/plain",
                body: b"client certificate required\n".to_vec(),
            };
        };
        return Dispatch::Bytes {
            status: 200,
            content_type: "application/json",
            body: self_subject_review(&user),
        };
    }
    if method == "POST"
        && (path == "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews"
            || path == "/apis/authorization.k8s.io/v1/subjectaccessreviews"
            || (path.starts_with("/apis/authorization.k8s.io/v1/namespaces/")
                && path.ends_with("/localsubjectaccessreviews")))
    {
        // kubectl `auth can-i` posts protobuf.
        let Some(mut req) = serde_json::from_slice::<serde_json::Value>(body)
            .ok()
            .or_else(|| crate::store::decode_k8s_protobuf(body))
        else {
            return Dispatch::Bytes {
                status: 400,
                content_type: "text/plain",
                body: b"access review body is neither JSON nor Kubernetes protobuf\n".to_vec(),
            };
        };
        let check_user = req
            .pointer("/spec/user")
            .and_then(|v| v.as_str())
            .map(String::from)
            .or_else(|| user.as_ref().map(|u| u.username.clone()))
            .unwrap_or_else(|| "system:anonymous".into());
        let check_groups: Vec<String> = req
            .pointer("/spec/groups")
            .and_then(|v| v.as_array())
            .map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect())
            .or_else(|| user.as_ref().map(|u| u.groups.clone()))
            .unwrap_or_default();
        let allowed = if let Some(attributes) = req.pointer("/spec/resourceAttributes") {
            crate::authz::review_allows(&service.store, &check_user, &check_groups, attributes)
        } else if let Some(url) = req.pointer("/spec/nonResourceAttributes/path").and_then(|v| v.as_str()) {
            crate::authz::authorize(&service.store, &check_user, &check_groups, "GET", url, "", &[]).is_ok()
        } else {
            false
        };
        req["status"] = serde_json::json!({ "allowed": allowed });
        return Dispatch::Bytes {
            status: 201,
            content_type: "application/json",
            body: serde_json::to_vec(&req).unwrap_or_default(),
        };
    }
    if method == "POST" && path == "/apis/authorization.k8s.io/v1/selfsubjectrulesreviews" {
        let mut req: serde_json::Value =
            serde_json::from_slice(body).unwrap_or_else(|_| serde_json::json!({}));
        req["status"] = serde_json::json!({
            "resourceRules": [{ "verbs": ["*"], "apiGroups": ["*"], "resources": ["*"] }],
            "nonResourceRules": [{ "verbs": ["*"], "nonResourceURLs": ["*"] }],
            "incomplete": false
        });
        return Dispatch::Bytes {
            status: 201,
            content_type: "application/json",
            body: serde_json::to_vec(&req).unwrap_or_default(),
        };
    }
    if method == "GET" && path == "/openapi/v2" {
        let accept = accept.unwrap_or("").to_ascii_lowercase();
        if accept.contains("protobuf") && !accept.contains("json") {
            return Dispatch::Bytes {
                status: 200,
                content_type: crate::store::OPENAPI_V2_PROTOBUF,
                body: crate::store::openapi_v2_protobuf(),
            };
        }
        let doc = crate::store::openapi_v2();
        return Dispatch::Bytes {
            status: 200,
            content_type: "application/json",
            body: serde_json::to_vec(&doc).unwrap_or_default(),
        };
    }
    if method == "GET" && path == "/openapi/v3" {
        let doc = crate::store::openapi_v3_index();
        return Dispatch::Bytes {
            status: 200,
            content_type: "application/json",
            body: serde_json::to_vec(&doc).unwrap_or_default(),
        };
    }
    if method == "GET" {
        if let Some(sub) = path.strip_prefix("/openapi/v3/") {
            if let Some(doc) = crate::store::openapi_v3_group(sub) {
                return Dispatch::Bytes {
                    status: 200,
                    content_type: "application/json",
                    body: serde_json::to_vec(&doc).unwrap_or_default(),
                };
            }
        }
    }
    if let Some(user) = &user {
        if let Err(body) = crate::authz::authorize(
            &service.store,
            &user.username,
            &user.groups,
            method,
            path,
            query,
            body,
        ) {
            return Dispatch::Bytes {
                status: 403,
                content_type: "application/json",
                body,
            };
        }
    }
    if method == "POST" && path == "/apis/authentication.k8s.io/v1/tokenreviews" {
        let (status, body) = token_review(service, body);
        return Dispatch::Bytes {
            status,
            content_type: "application/json",
            body,
        };
    }
    if method == "POST" {
        if let Some((namespace, name)) = token_request_target(path) {
            let (status, body) = token_request(service, namespace, name);
            return Dispatch::Bytes {
                status,
                content_type: "application/json",
                body,
            };
        }
    }
    if method == "GET" && exec::pod_action(path).is_none() && watch_requested(query) {
        let node = user.as_ref().and_then(|user| {
            crate::authz::node_identity(&user.username, &user.groups).map(str::to_string)
        });
        return Dispatch::Watch {
            path: path.to_string(),
            query: query.to_string(),
            owner: user.as_ref().map(|u| u.username.clone()).unwrap_or_default(),
            node,
            partial_meta: wants_partial_object_metadata(accept),
            drop_managed_fields: wants_drop_managed_fields(accept),
        };
    }
    if method == "GET"
        && matches!(exec::pod_action(path), Some((_, _, exec::PodAction::Log)))
        && exec::query_flag(query, "follow")
    {
        return Dispatch::LogFollow { path: path.to_string(), query: query.to_string() };
    }
    let (status, content_type, payload) = if exec::pod_action(path).is_some() {
        handle_pod(service, method, path, query, protocol, body).await
    } else {
        // Pass query through so list filters (labelSelector/fieldSelector) work.
        let store_path = if query.is_empty() {
            path.to_string()
        } else {
            format!("{path}?{query}")
        };
        let (status, mut payload) = crate::store::with_request_context(
            user.as_ref().map(|u| (u.username.as_str(), u.groups.as_slice())),
            content_type,
            || service.store.handle(method, &store_path, body),
        );
        if (200..300).contains(&status) {
            if let Some(user) = &user {
                if let Some(node) = crate::authz::node_identity(&user.username, &user.groups) {
                    payload = crate::authz::limit_node_view(&payload, node);
                }
            }
            if wants_drop_managed_fields(accept) {
                strip_managed_fields(&mut payload);
            }
            if wants_partial_object_metadata(accept) {
                if let Ok(list) = serde_json::from_slice::<serde_json::Value>(&payload) {
                    if list.get("items").is_some() {
                        payload = serde_json::to_vec(&list_as_partial_object_metadata(list))
                            .unwrap_or(payload);
                    } else if list.get("kind").is_some() {
                        payload = serde_json::to_vec(&to_partial_object_metadata(&list))
                            .unwrap_or(payload);
                    }
                }
            }
        }
        let content_type = if path == "/healthz" || path == "/readyz" || path == "/livez" {
            "text/plain"
        } else {
            "application/json"
        };
        (status, content_type, payload)
    };
    Dispatch::Bytes {
        status,
        content_type,
        body: payload,
    }
}

async fn tcp_accept_loop(
    listener: tokio::net::TcpListener,
    acceptor: tokio_rustls::TlsAcceptor,
    mut shutdown: watch::Receiver<bool>,
    service: Arc<Service>,
) {
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else { continue };
                let _ = stream.set_nodelay(true);
                let acceptor = acceptor.clone();
                let service = service.clone();
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(stream).await else { return };
                    let user = tls
                        .get_ref()
                        .1
                        .peer_certificates()
                        .and_then(|certs| certs.first())
                        .and_then(|der| user_from_der(der.as_ref()));
                    let is_h2 = tls.get_ref().1.alpn_protocol() == Some(b"h2".as_slice());
                    if is_h2 {
                        let _live = Live::new(&LIVE.h2_conns);
                        let _ = serve_h2_connection(service, tls, user).await;
                    } else {
                        let _live = Live::new(&LIVE.h1_conns);
                        let _ = serve_h1_connection(service, tls, user).await;
                    }
                });
            }
        }
    }
}

async fn serve_h2_connection(
    service: Arc<Service>,
    tls: tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    cert_user: Option<User>,
) -> Result<(), ApiError> {
    let mut conn = h2::server::handshake(tls).await.map_err(ApiError::message)?;
    while let Some(next) = conn.accept().await {
        let Ok((request, mut respond)) = next else { break };
        let service = service.clone();
        let cert_user = cert_user.clone();
        tokio::spawn(async move {
            let _live = Live::new(&LIVE.h2_streams);
            let method = request.method().as_str().to_string();
            let path = request.uri().path().to_string();
            let query = request.uri().query().unwrap_or("").to_string();
            let authorization = request
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let protocol = request
                .headers()
                .get(PROTOCOL_HEADER)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let accept = request
                .headers()
                .get("accept")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let request_content_type = request
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let impersonation = impersonation_headers(request.headers());
            let target = if query.is_empty() { path.clone() } else { format!("{path}?{query}") };
            let mut body_stream = request.into_body();
            let mut body = Vec::new();
            while let Some(Ok(chunk)) = body_stream.data().await {
                if body.len() + chunk.len() <= 4 * 1024 * 1024 {
                    body.extend_from_slice(&chunk);
                }
                let _ = body_stream.flow_control().release_capacity(chunk.len());
            }
            let who = request_user_label(cert_user.as_ref(), authorization.as_deref(), &service);
            if !query.contains("watch=") && should_log_access(&method) {
                eprintln!("[HTTP/2.0 TCP] {method} {target} user={who}");
            }
            let dispatched = dispatch(
                &service,
                cert_user,
                &method,
                &path,
                &query,
                authorization.as_deref(),
                &impersonation,
                protocol.as_deref(),
                accept.as_deref(),
                request_content_type.as_deref(),
                &body,
            )
            .await;
            let dispatched = match dispatched {
                Dispatch::LogFollow { path, query } => match start_log_follow(service.clone(), &path, &query).await {
                    FollowStart::Reply(status, content_type, body) => Dispatch::Bytes { status, content_type, body },
                    FollowStart::Stream(mut chunks) => {
                        let Ok(resp) = http::Response::builder()
                            .status(200)
                            .header("content-type", "text/plain")
                            .body(()) else { return };
                        let Ok(mut send) = respond.send_response(resp, false) else { return };
                        while let Some(chunk) = chunks.recv().await {
                            let sent = if chunk.is_empty() {
                                send.send_data(Bytes::new(), false).is_ok()
                            } else {
                                h2_send(&mut send, chunk).await
                            };
                            if !sent {
                                return;
                            }
                        }
                        let _ = send.send_data(Bytes::new(), true);
                        return;
                    }
                },
                other => other,
            };
            match dispatched {
                Dispatch::LogFollow { .. } => unreachable!("answered above"),
                Dispatch::Bytes { status, content_type, body } => {
                    let Ok(resp) = http::Response::builder()
                        .status(status)
                        .header("content-type", content_type)
                        .body(()) else { return };
                    if let Ok(mut send) = respond.send_response(resp, body.is_empty()) {
                        if !body.is_empty()
                            && h2_send(&mut send, Bytes::from(body)).await
                        {
                            let _ = send.send_data(Bytes::new(), true);
                        }
                    }
                }
                Dispatch::Watch {
                    path,
                    query,
                    owner,
                    node,
                    partial_meta,
                    drop_managed_fields,
                } => {
                    let replay = watch_replay_current_objects(&query);
                    let selectors = crate::store::Selectors::from_query(&query);
                    let (initial, list_rv, kind, api_version, mut updates) =
                        match service.store.open_watch_with_items(&path, replay, &owner, "") {
                            Ok(opened) => opened,
                            Err((code, payload)) => {
                                let mut builder = http::Response::builder()
                                    .status(code)
                                    .header("content-type", "application/json");
                                if code == 503 {
                                    builder = builder.header("retry-after", "5");
                                }
                                let Ok(resp) = builder.body(()) else { return };
                                if let Ok(mut send) = respond.send_response(resp, payload.is_empty()) {
                                    if !payload.is_empty() {
                                        let _ = send.send_data(Bytes::from(payload), true);
                                    }
                                }
                                return;
                            }
                        };
                    let Ok(resp) = http::Response::builder()
                        .status(200)
                        .header("content-type", "application/json")
                        .body(()) else { return };
                    let Ok(mut send) = respond.send_response(resp, false) else { return };
                    let sample = initial.first().cloned();
                    let mut max_rv = list_rv;
                    if replay {
                        for item in initial {
                            if node.as_deref().is_some_and(|n| !crate::authz::node_sees(&item, n)) {
                                continue;
                            }
                            if !selectors.matches(&item) {
                                continue;
                            }
                            if let Some(rv) = item["metadata"]["resourceVersion"]
                                .as_str()
                                .and_then(|s| s.parse::<u64>().ok())
                            {
                                max_rv = max_rv.max(rv);
                            }
                            let item = maybe_drop_managed_fields(item, drop_managed_fields);
                            let obj = if partial_meta {
                                to_partial_object_metadata(&item)
                            } else {
                                item
                            };
                            if !h2_send(&mut send, Bytes::from(watch_line("ADDED", &obj))).await {
                                return;
                            }
                        }
                        let bookmark = watch_bookmark_object(
                            sample.as_ref(),
                            max_rv,
                            partial_meta,
                            kind,
                            api_version,
                            true,
                        );
                        if !h2_send(&mut send, Bytes::from(watch_line("BOOKMARK", &bookmark))).await {
                            return;
                        }
                    }
                    let mut shutdown = service.shutdown.clone();
                    let deadline = tokio::time::sleep(watch_timeout(&query));
                    tokio::pin!(deadline);
                    let mut keepalive =
                        tokio::time::interval(std::time::Duration::from_secs(10));
                    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    let _ = keepalive.tick().await;
                    loop {
                        tokio::select! {
                            changed = shutdown.changed() => {
                                if changed.is_err() || *shutdown.borrow() { break; }
                            }
                            _ = &mut deadline => break,
                            _ = keepalive.tick() => {
                                let bookmark = watch_bookmark_object(
                                    None,
                                    max_rv,
                                    partial_meta,
                                    kind,
                                    api_version,
                                    false,
                                );
                                if !h2_send(&mut send, Bytes::from(watch_line("BOOKMARK", &bookmark))).await {
                                    break;
                                }
                            }
                            update = updates.recv() => {
                                match update {
                                    Some(change) => {
                                        if node.as_deref().is_some_and(|n| !crate::authz::node_sees(&change.object, n)) {
                                            continue;
                                        }
                                        if !change.matches(&path) || (!selectors.is_empty() && !selectors.matches(&change.object)) {
                                            continue;
                                        }
                                        let projected = crate::store::project_event_for_api(
                                            (*change.object).clone(),
                                            api_version,
                                        );
                                        let projected =
                                            maybe_drop_managed_fields(projected, drop_managed_fields);
                                        let obj = if partial_meta {
                                            to_partial_object_metadata(&projected)
                                        } else {
                                            projected
                                        };
                                        if let Some(rv) = obj["metadata"]["resourceVersion"]
                                            .as_str()
                                            .and_then(|s| s.parse::<u64>().ok())
                                        {
                                            max_rv = max_rv.max(rv);
                                        }
                                        if !h2_send(&mut send, Bytes::from(watch_line(change.action, &obj))).await {
                                            break;
                                        }
                                    }
                                    None => break,
                                }
                            }
                        }
                    }
                    let _ = send.send_data(Bytes::new(), true);
                }
            }
        });
    }
    Ok(())
}

/// Send `data` on an h2 stream only as fast as the peer's flow-control window
/// allows. `SendStream::send_data` alone queues without limit, so a slow or
/// stalled watch client would pin every event in apiserver memory. Returns
/// false when the stream is gone or the peer granted no window for 30s.
async fn h2_send(send: &mut h2::SendStream<Bytes>, mut data: Bytes) -> bool {
    const STALL: std::time::Duration = std::time::Duration::from_secs(30);
    while !data.is_empty() {
        send.reserve_capacity(data.len());
        let granted = tokio::time::timeout(
            STALL,
            std::future::poll_fn(|cx| send.poll_capacity(cx)),
        )
        .await;
        let n = match granted {
            Ok(Some(Ok(n))) => n,
            _ => {
                send.send_reset(h2::Reason::CANCEL);
                return false;
            }
        };
        if n == 0 {
            continue;
        }
        let chunk = data.split_to(n.min(data.len()));
        if send.send_data(chunk, false).is_err() {
            return false;
        }
    }
    true
}

async fn serve_h1_connection(
    service: Arc<Service>,
    mut tls: tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    cert_user: Option<User>,
) -> Result<(), ApiError> {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    // Keep-alive: previously every H1 request closed the TLS session, and
    // clients (log tails, anonymous watches) burned CPU on SHA512/ECDHE handshakes.
    // Bound idle reads so half-open peers cannot pin tasks forever.
    let read_timeout = std::time::Duration::from_secs(90);
    for _ in 0..128 {
    let mut reader = BufReader::new(&mut tls);
    let mut request_line = String::new();
    match tokio::time::timeout(read_timeout, reader.read_line(&mut request_line)).await {
        Ok(Ok(0)) | Err(_) => return Ok(()),
        Ok(Ok(_)) => {}
        Ok(Err(err)) => return Err(ApiError::message(err)),
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_string();
    let raw_target = parts.next().unwrap_or("/").to_string();
    let (path, query) = match raw_target.split_once('?') {
        Some((p, q)) => (p.to_string(), q.to_string()),
        None => (raw_target.clone(), String::new()),
    };
    let mut content_length = 0usize;
    let mut authorization = None;
    let mut protocol = None;
    let mut accept = None;
    let mut request_content_type = None;
    let mut connection_close = false;
    let mut headers: Vec<(String, String)> = Vec::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).await.map_err(ApiError::message)? == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            let k = k.trim().to_string();
            let v = v.trim().to_string();
            if k.eq_ignore_ascii_case("content-length") {
                content_length = v.parse().unwrap_or(0).min(4 * 1024 * 1024);
            } else if k.eq_ignore_ascii_case("authorization") {
                authorization = Some(v.clone());
            } else if k.eq_ignore_ascii_case(PROTOCOL_HEADER) {
                protocol = Some(v.clone());
            } else if k.eq_ignore_ascii_case("accept") {
                accept = Some(v.clone());
            } else if k.eq_ignore_ascii_case("content-type") {
                request_content_type = Some(v.clone());
            } else if k.eq_ignore_ascii_case("connection") {
                if v.eq_ignore_ascii_case("close") {
                    connection_close = true;
                }
            }
            headers.push((k, v));
        }
    }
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
        drop(reader);
        let who = request_user_label(cert_user.as_ref(), authorization.as_deref(), &service);
        eprintln!("[HTTP/1.1 TCP] WS exec {raw_target} user={who}");
        if let Err((status, body)) =
            authorize_exec_upgrade(&service, cert_user.as_ref(), authorization.as_deref(), &path, &query)
        {
            let header = format!(
                "HTTP/1.1 {status} {}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                if status == 401 { "Unauthorized" } else { "Forbidden" },
                body.len()
            );
            tls.write_all(header.as_bytes()).await.map_err(ApiError::message)?;
            tls.write_all(&body).await.map_err(ApiError::message)?;
            tls.flush().await.map_err(ApiError::message)?;
            return Ok(());
        }
        // Drive the channel protocol in-process (no loopback QUIC / admin.conf).
        let svc = service.clone();
        return crate::gateway_ws::handle_exec_websocket_with_exchange(
            move |method, full, body| {
                let svc = svc.clone();
                async move {
                    let (p, q) = full.split_once('?').unwrap_or((full.as_str(), ""));
                    let (status, _ct, resp) = handle_pod(
                        &svc,
                        &method,
                        p,
                        q,
                        Some(exec::native_protocol()),
                        &body,
                    )
                    .await;
                    Ok((status, resp))
                }
            },
            tls,
            &path,
            &query,
            &key,
            &protocols,
        )
        .await;
    }
    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body).await.map_err(ApiError::message)?;
    }
    // Drop BufReader so we can write on `tls` and loop for the next request.
    drop(reader);
    let impersonation = crate::authz::Impersonation::from_headers(
        headers.iter().map(|(key, value)| (key.as_str(), value.as_str())),
    );
    let who = request_user_label(cert_user.as_ref(), authorization.as_deref(), &service);
    // Match QUIC/H2: never log watch= lines (TLS-secret watch reconnect storms).
    if !query.contains("watch=") && should_log_access(&method) {
        eprintln!("[HTTP/1.1 TCP] {method} {raw_target} user={who}");
    }
    let dispatched = dispatch(
        &service,
        cert_user.clone(),
        &method,
        &path,
        &query,
        authorization.as_deref(),
        &impersonation,
        protocol.as_deref(),
        accept.as_deref(),
        request_content_type.as_deref(),
        &body,
    )
    .await;
    let dispatched = match dispatched {
        Dispatch::LogFollow { path, query } => match start_log_follow(service.clone(), &path, &query).await {
            FollowStart::Reply(status, content_type, body) => Dispatch::Bytes { status, content_type, body },
            FollowStart::Stream(mut chunks) => {
                let header = "HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n";
                tls.write_all(header.as_bytes()).await.map_err(ApiError::message)?;
                tls.flush().await.map_err(ApiError::message)?;
                // HTTP/1.1 has no empty chunk, so keepalives are skipped here.
                while let Some(chunk) = chunks.recv().await {
                    if chunk.is_empty() {
                        continue;
                    }
                    let mut framed = format!("{:x}\r\n", chunk.len()).into_bytes();
                    framed.extend_from_slice(&chunk);
                    framed.extend_from_slice(b"\r\n");
                    tls.write_all(&framed).await.map_err(ApiError::message)?;
                    tls.flush().await.map_err(ApiError::message)?;
                }
                tls.write_all(b"0\r\n\r\n").await.map_err(ApiError::message)?;
                let _ = tls.flush().await;
                return Ok(());
            }
        },
        other => other,
    };
    match dispatched {
        Dispatch::LogFollow { .. } => unreachable!("answered above"),
        Dispatch::Bytes { status, content_type, body } => {
            let conn = if connection_close {
                "close"
            } else {
                "keep-alive"
            };
            let header = format!(
                "HTTP/1.1 {status} OK\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: {conn}\r\n\r\n",
                body.len()
            );
            tls.write_all(header.as_bytes()).await.map_err(ApiError::message)?;
            tls.write_all(&body).await.map_err(ApiError::message)?;
            tls.flush().await.map_err(ApiError::message)?;
            if connection_close {
                return Ok(());
            }
            continue;
        }
        Dispatch::Watch {
            path,
            query,
            owner,
            node,
            partial_meta,
            drop_managed_fields,
        } => {
            let replay = watch_replay_current_objects(&query);
            let selectors = crate::store::Selectors::from_query(&query);
            let (initial, list_rv, kind, api_version, mut updates) =
                match service.store.open_watch_with_items(&path, replay, &owner, "") {
                    Ok(opened) => opened,
                    Err((code, payload)) => {
                        let retry = if code == 503 {
                            "retry-after: 5\r\n"
                        } else {
                            ""
                        };
                        let header = format!(
                            "HTTP/1.1 {code} Error\r\ncontent-type: application/json\r\ncontent-length: {}\r\n{retry}connection: close\r\n\r\n",
                            payload.len()
                        );
                        tls.write_all(header.as_bytes()).await.map_err(ApiError::message)?;
                        tls.write_all(&payload).await.map_err(ApiError::message)?;
                        return Ok(());
                    }
                };
            tls.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n")
                .await
                .map_err(ApiError::message)?;
            let sample = initial.first().cloned();
            let mut max_rv = list_rv;
            if replay {
                for item in initial {
                    if node.as_deref().is_some_and(|n| !crate::authz::node_sees(&item, n)) {
                        continue;
                    }
                    if !selectors.matches(&item) {
                        continue;
                    }
                    if let Some(rv) = item["metadata"]["resourceVersion"]
                        .as_str()
                        .and_then(|s| s.parse::<u64>().ok())
                    {
                        max_rv = max_rv.max(rv);
                    }
                    let item = maybe_drop_managed_fields(item, drop_managed_fields);
                    let obj = if partial_meta {
                        to_partial_object_metadata(&item)
                    } else {
                        item
                    };
                    let line = watch_line("ADDED", &obj);
                    let chunk = format!("{:x}\r\n", line.len());
                    tls.write_all(chunk.as_bytes()).await.map_err(ApiError::message)?;
                    tls.write_all(&line).await.map_err(ApiError::message)?;
                    tls.write_all(b"\r\n").await.map_err(ApiError::message)?;
                }
                {
                    let bookmark_obj = watch_bookmark_object(
                        sample.as_ref(),
                        max_rv,
                        partial_meta,
                        kind,
                        api_version,
                        true,
                    );
                    let line = watch_line("BOOKMARK", &bookmark_obj);
                    let chunk = format!("{:x}\r\n", line.len());
                    tls.write_all(chunk.as_bytes()).await.map_err(ApiError::message)?;
                    tls.write_all(&line).await.map_err(ApiError::message)?;
                    tls.write_all(b"\r\n").await.map_err(ApiError::message)?;
                }
            }
            tls.flush().await.map_err(ApiError::message)?;
            let mut shutdown = service.shutdown.clone();
            // Same as QUIC: periodic BOOKMARKs so dead peers fail send and we
            // drop the task — without this, H1 watches leak until MemoryHigh
            // reclaim stalls the accept loop and the API becomes unreachable.
            let mut keepalive = tokio::time::interval(std::time::Duration::from_secs(10));
            keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let _ = keepalive.tick().await;
            loop {
                tokio::select! {
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() { break; }
                    }
                    _ = keepalive.tick() => {
                        let bookmark_obj = watch_bookmark_object(
                            None,
                            max_rv,
                            partial_meta,
                            kind,
                            api_version,
                            false,
                        );
                        let line = watch_line("BOOKMARK", &bookmark_obj);
                        let chunk = format!("{:x}\r\n", line.len());
                        let send = async {
                            tls.write_all(chunk.as_bytes()).await?;
                            tls.write_all(&line).await?;
                            tls.write_all(b"\r\n").await?;
                            tls.flush().await
                        };
                        match tokio::time::timeout(std::time::Duration::from_secs(2), send).await {
                            Ok(Ok(())) => {}
                            _ => break,
                        }
                    }
                    update = updates.recv() => {
                        match update {
                            Some(change) => {
                                if node.as_deref().is_some_and(|n| !crate::authz::node_sees(&change.object, n)) {
                                    continue;
                                }
                                if !change.matches(&path) || (!selectors.is_empty() && !selectors.matches(&change.object)) {
                                    continue;
                                }
                                if let Some(rv) = change.object["metadata"]["resourceVersion"]
                                    .as_str()
                                    .and_then(|s| s.parse::<u64>().ok())
                                {
                                    max_rv = max_rv.max(rv);
                                }
                                let projected = maybe_drop_managed_fields(
                                    (*change.object).clone(),
                                    drop_managed_fields,
                                );
                                let obj = if partial_meta {
                                    to_partial_object_metadata(&projected)
                                } else {
                                    projected
                                };
                                let line = watch_line(change.action, &obj);
                                let chunk = format!("{:x}\r\n", line.len());
                                if tls.write_all(chunk.as_bytes()).await.is_err()
                                    || tls.write_all(&line).await.is_err()
                                    || tls.write_all(b"\r\n").await.is_err()
                                    || tls.flush().await.is_err()
                                {
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                }
            }
            let _ = tls.write_all(b"0\r\n\r\n").await;
            return Ok(());
        }
    }
    } // keep-alive request loop
    Ok(())
}

fn watch_line(kind: &str, object: &serde_json::Value) -> Vec<u8> {
    let mut line = serde_json::to_vec(&serde_json::json!({"type": kind, "object": object}))
        .unwrap_or_else(|_| b"{}".to_vec());
    line.push(b'\n');
    line
}

/// Return dirty/muzzy pages to the OS. We use jemalloc; glibc `malloc_trim` is useless here
/// and RSS was climbing past 1GiB with only ~5MiB of etcd data.
fn jemalloc_purge_arenas() -> bool {
    // 4096 is MALLCTL_ARENAS_ALL. `arena.<i>.purge` takes neither an old nor a
    // new value; passing either makes jemalloc return EINVAL without purging.
    let rc = unsafe {
        tikv_jemalloc_sys::mallctl(
            b"arena.4096.purge\0".as_ptr().cast(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            0,
        )
    };
    rc == 0
}

/// Connection and stream tasks currently alive, logged with heap stats so a
/// leak can be tied to the transport that holds it.
struct LiveCounts {
    quic_conns: std::sync::atomic::AtomicUsize,
    h3_streams: std::sync::atomic::AtomicUsize,
    h2_conns: std::sync::atomic::AtomicUsize,
    h2_streams: std::sync::atomic::AtomicUsize,
    h1_conns: std::sync::atomic::AtomicUsize,
}

static LIVE: LiveCounts = LiveCounts {
    quic_conns: std::sync::atomic::AtomicUsize::new(0),
    h3_streams: std::sync::atomic::AtomicUsize::new(0),
    h2_conns: std::sync::atomic::AtomicUsize::new(0),
    h2_streams: std::sync::atomic::AtomicUsize::new(0),
    h1_conns: std::sync::atomic::AtomicUsize::new(0),
};

impl LiveCounts {
    fn summary(&self) -> String {
        use std::sync::atomic::Ordering::Relaxed;
        format!(
            "quic={} h3_streams={} h2={} h2_streams={} h1={}",
            self.quic_conns.load(Relaxed),
            self.h3_streams.load(Relaxed),
            self.h2_conns.load(Relaxed),
            self.h2_streams.load(Relaxed),
            self.h1_conns.load(Relaxed),
        )
    }
}

/// QUIC connections the apiserver is still serving, across every server in this process.
#[doc(hidden)]
pub fn live_quic_connections() -> usize {
    LIVE.quic_conns.load(std::sync::atomic::Ordering::Relaxed)
}

struct Live(&'static std::sync::atomic::AtomicUsize);

impl Live {
    fn new(counter: &'static std::sync::atomic::AtomicUsize) -> Self {
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self(counter)
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// `(allocated, resident)` bytes as jemalloc sees them.
fn jemalloc_heap() -> Option<(usize, usize)> {
    tikv_jemalloc_ctl::epoch::advance().ok()?;
    Some((
        tikv_jemalloc_ctl::stats::allocated::read().ok()?,
        tikv_jemalloc_ctl::stats::resident::read().ok()?,
    ))
}

/// Anonymous-allowed requests. Health and version mirror upstream `system:public-info-viewer`
/// (load balancers, kube-vip and join scripts probe `/readyz` without client certs).
fn public_request(method: &str, path: &str) -> bool {
    let health = ["/healthz", "/livez", "/readyz"].iter().any(|p| {
        path == *p || path.strip_prefix(p).is_some_and(|rest| rest.starts_with('/'))
    });
    (method == "GET" && (health || path == "/version" || path == "/version/"))
        || (method == "GET" && path == "/api/v1/namespaces/kube-public/configmaps/cluster-info")
        || (method == "POST" && path == "/api/v1/bootstrap/kubelet")
        || (method == "GET" && path == "/api/v1/bootstrap/certs")
}

fn impersonation_headers(headers: &http::HeaderMap) -> crate::authz::Impersonation {
    crate::authz::Impersonation::from_headers(
        headers
            .iter()
            .filter_map(|(key, value)| Some((key.as_str(), value.to_str().ok()?))),
    )
}

#[derive(Clone, Debug)]
struct User {
    username: String,
    groups: Vec<String>,
}

/// Sample access logs (~1/100). CiliumNode PUT storms previously logged every
/// mutation and burned CPU rewriting a multi-hundred-MB apiserver.log.
fn should_log_access(_method: &str) -> bool {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    N.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % 100 == 0
}

/// Label for access logs: prefer client-cert identity, else bearer SA, else anonymous.
fn request_user_label(
    cert_user: Option<&User>,
    authorization: Option<&str>,
    service: &Service,
) -> String {
    if let Some(user) = cert_user {
        return user.username.clone();
    }
    if let Some(token) = bearer(authorization) {
        return service_account_user(service, token)
            .map(|u| u.username)
            .unwrap_or_else(|| "invalid-token".into());
    }
    "anonymous".into()
}

fn cert_user(connection: &quinn::Connection) -> Option<User> {
    let identity = connection.peer_identity()?;
    let certs = identity.downcast_ref::<Vec<CertificateDer<'static>>>()?;
    let der = certs.first()?;
    user_from_der(der.as_ref())
}

fn user_from_der(der: &[u8]) -> Option<User> {
    let (_, cert) = x509_parser::parse_x509_certificate(der).ok()?;
    let username = cert
        .subject()
        .iter_common_name()
        .next()
        .and_then(|name| name.as_str().ok())
        .unwrap_or("")
        .to_string();
    if username.is_empty() {
        return None;
    }
    let mut groups: Vec<String> = cert
        .subject()
        .iter_organization()
        .filter_map(|name| name.as_str().ok().map(str::to_string))
        .collect();
    groups.push("system:authenticated".into());
    Some(User { username, groups })
}

/// Projected SA tokens minted by `serviceaccounts/<name>/token`.
fn parse_pertisk_sa_token(service: &Service, token: &str) -> Option<User> {
    let (namespace, name) = if token.starts_with(crate::sa_token::PREFIX) {
        service.sa_signer.as_ref()?.verify(token)?
    } else if crate::sa_token::legacy_accepted() {
        crate::sa_token::parse_legacy(token)?
    } else {
        return None;
    };
    Some(User {
        username: format!("system:serviceaccount:{namespace}:{name}"),
        groups: vec![
            "system:serviceaccounts".into(),
            format!("system:serviceaccounts:{namespace}"),
            "system:authenticated".into(),
        ],
    })
}

/// The WebSocket exec/attach upgrade bypasses `dispatch`, so it authenticates
/// and authorizes here. Upstream requires `create` on pods/exec for the upgrade GET.
fn authorize_exec_upgrade(
    service: &Service,
    cert_user: Option<&User>,
    authorization: Option<&str>,
    path: &str,
    query: &str,
) -> Result<(), (u16, Vec<u8>)> {
    let user = match cert_user {
        Some(user) => Some(user.clone()),
        None => bearer(authorization).and_then(|token| service_account_user(service, token)),
    };
    let Some(user) = user else {
        return Err(status_bytes(401, "authentication required"));
    };
    crate::authz::authorize(&service.store, &user.username, &user.groups, "POST", path, query, b"")
        .map_err(|body| (403, body))
}

/// `(namespace, name)` for `/api/v1/namespaces/<ns>/serviceaccounts/<name>/token`.
fn token_request_target(path: &str) -> Option<(&str, &str)> {
    let rest = path.strip_prefix("/api/v1/namespaces/")?;
    let (namespace, rest) = rest.split_once("/serviceaccounts/")?;
    let name = rest.strip_suffix("/token")?;
    (!namespace.is_empty() && !namespace.contains('/') && !name.is_empty() && !name.contains('/'))
        .then_some((namespace, name))
}

fn token_request(service: &Service, namespace: &str, name: &str) -> (u16, Vec<u8>) {
    let Some(signer) = &service.sa_signer else {
        return status_bytes(503, "this server cannot sign ServiceAccount tokens");
    };
    // Tokens carry no expiry; report a year so clients that refresh early still do.
    let expires = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
        + 365 * 24 * 3600;
    let review = serde_json::json!({
        "apiVersion": "authentication.k8s.io/v1",
        "kind": "TokenRequest",
        "metadata": { "name": name, "namespace": namespace },
        "spec": { "audiences": [] },
        "status": {
            "token": signer.mint(namespace, name),
            "expirationTimestamp": crate::store::unix_secs_rfc3339(expires),
        }
    });
    (201, serde_json::to_vec(&review).unwrap_or_default())
}

/// Authenticate `spec.token` (not the caller) as upstream TokenReview does.
fn token_review(service: &Service, body: &[u8]) -> (u16, Vec<u8>) {
    let Ok(review) = serde_json::from_slice::<serde_json::Value>(body) else {
        return status_bytes(400, "TokenReview body must be JSON");
    };
    let token = review["spec"]["token"].as_str().unwrap_or("").trim();
    let user = (!token.is_empty())
        .then(|| service_account_user(service, token))
        .flatten();
    let status = match &user {
        Some(user) => serde_json::json!({
            "authenticated": true,
            "user": { "username": user.username, "groups": user.groups },
            "audiences": review["spec"]["audiences"].clone(),
        }),
        None => serde_json::json!({
            "authenticated": false,
            "user": {},
            "error": "invalid bearer token",
        }),
    };
    let out = serde_json::json!({
        "apiVersion": "authentication.k8s.io/v1",
        "kind": "TokenReview",
        "metadata": { "creationTimestamp": null },
        "spec": review["spec"].clone(),
        "status": status,
    });
    (201, serde_json::to_vec(&out).unwrap_or_default())
}

fn service_account_user(service: &Service, token: &str) -> Option<User> {
    // Prefer projected tokens. Do this before scanning Secrets so a
    // single malformed kubernetes.io/service-account-token Secret cannot `?`-abort the
    // whole lookup (that returned 401 invalid bearer token for every pod SA).
    if let Some(user) = parse_pertisk_sa_token(service, token) {
        return Some(user);
    }
    if token.starts_with("pertisk-sa") {
        return None;
    }
    let (status, body) = service.store.handle("GET", "/api/v1/secrets", b"");
    if status != 200 {
        return None;
    }
    let list: serde_json::Value = serde_json::from_slice(&body).ok()?;
    for item in list["items"].as_array().map(|a| a.as_slice()).unwrap_or(&[]) {
        if item["type"].as_str() != Some("kubernetes.io/service-account-token") {
            continue;
        }
        let Some(encoded) = item["data"]["token"].as_str() else {
            continue;
        };
        let Ok(stored) =
            base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded)
        else {
            continue;
        };
        if stored != token.as_bytes() {
            continue;
        }
        let namespace = item["metadata"]["namespace"].as_str().unwrap_or("default");
        let Some(name) = item["metadata"]["annotations"]["kubernetes.io/service-account.name"]
            .as_str()
        else {
            continue;
        };
        return Some(User {
            username: format!("system:serviceaccount:{namespace}:{name}"),
            groups: vec![
                "system:serviceaccounts".into(),
                format!("system:serviceaccounts:{namespace}"),
                "system:authenticated".into(),
            ],
        });
    }
    None
}

fn self_subject_review(user: &User) -> Vec<u8> {
    let body = serde_json::json!({
        "apiVersion": "authentication.k8s.io/v1",
        "kind": "SelfSubjectReview",
        "status": {
            "userInfo": {
                "username": user.username,
                "groups": user.groups
            }
        }
    });
    serde_json::to_vec(&body).unwrap_or_else(|_| b"{}".to_vec())
}

fn bootstrap_kubelet(service: &Service, authorization: Option<&str>, body: &[u8]) -> (u16, Vec<u8>) {
    if let Err(err) = authorize_bootstrap(service, authorization) {
        return err;
    }
    let request: serde_json::Value = match serde_json::from_slice(body) {
        Ok(value) => value,
        Err(err) => return status_bytes(400, &format!("invalid JSON: {err}")),
    };
    let Some(node_name) = request["nodeName"].as_str().filter(|name| !name.is_empty()) else {
        return status_bytes(400, "nodeName is required");
    };
    let Some(ca_key) = service.ca_key_pem.as_deref() else {
        return status_bytes(500, "apiserver has no CA key");
    };
    match (
        issue_kubelet_client(&service.ca_pem, ca_key, node_name),
        issue_kubelet_serving(&service.ca_pem, ca_key, Some(node_name), &[]),
    ) {
        (Ok((cert, key)), Ok((serving_cert, serving_key))) => {
            let body = serde_json::json!({
                "cert": cert,
                "key": key,
                "servingCert": serving_cert,
                "servingKey": serving_key,
            });
            (
                200,
                serde_json::to_vec(&body).unwrap_or_else(|_| b"{}".to_vec()),
            )
        }
        (Err(err), _) | (_, Err(err)) => status_bytes(500, &err.to_string()),
    }
}

/// A kubelet's serving certificate for the names and InternalIP/ExternalIP
/// addresses on its own Node, so clients that dial the node IP (metrics-server)
/// can verify it. Only the node itself may ask.
fn kubelet_serving(service: &Service, user: Option<&User>) -> (u16, Vec<u8>) {
    let Some(node) = user.and_then(|user| crate::authz::node_identity(&user.username, &user.groups)) else {
        return status_bytes(403, "only a node may request its kubelet serving certificate");
    };
    let Some(ca_key) = service.ca_key_pem.as_deref() else {
        return status_bytes(500, "apiserver has no CA key");
    };
    let (status, body) = service.store.handle("GET", &format!("/api/v1/nodes/{node}"), b"");
    if status != 200 {
        return status_bytes(404, &format!("node {node} is not registered"));
    }
    let object: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    let ips: Vec<std::net::IpAddr> = object["status"]["addresses"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|address| matches!(address["type"].as_str(), Some("InternalIP" | "ExternalIP")))
        .filter_map(|address| address["address"].as_str()?.parse().ok())
        .collect();
    match issue_kubelet_serving(&service.ca_pem, ca_key, Some(node), &ips) {
        Ok((cert, key)) => (
            200,
            serde_json::to_vec(&serde_json::json!({"cert": cert, "key": key})).unwrap_or_default(),
        ),
        Err(err) => status_bytes(500, &err.to_string()),
    }
}

fn authorize_bootstrap(service: &Service, authorization: Option<&str>) -> Result<(), (u16, Vec<u8>)> {
    let Some(token) = bearer(authorization) else {
        return Err(status_bytes(401, "bootstrap requires a bearer token"));
    };
    let Some((id, secret)) = token.split_once('.') else {
        return Err(status_bytes(401, "bootstrap token is malformed"));
    };
    if id.is_empty() || secret.is_empty() {
        return Err(status_bytes(401, "bootstrap token is malformed"));
    }
    let secret_path = format!("/api/v1/namespaces/kube-system/secrets/bootstrap-token-{id}");
    let (status, stored) = service.store.handle("GET", &secret_path, b"");
    if status != 200 {
        return Err(status_bytes(401, "bootstrap token was rejected"));
    }
    let stored: serde_json::Value = match serde_json::from_slice(&stored) {
        Ok(value) => value,
        Err(err) => return Err(status_bytes(500, &err.to_string())),
    };
    if !token_field_eq(&stored, "token-id", id)
        || !token_field_eq(&stored, "token-secret", secret)
        || !token_field_eq(&stored, "usage-bootstrap-authentication", "true")
        || !token_field_eq(&stored, "usage-bootstrap-signing", "true")
    {
        return Err(status_bytes(401, "bootstrap token was rejected"));
    }
    Ok(())
}

fn bootstrap_certs(service: &Service, authorization: Option<&str>) -> (u16, Vec<u8>) {
    if let Err(err) = authorize_bootstrap(service, authorization) {
        return err;
    }
    let (status, stored) = service.store.handle(
        "GET",
        "/api/v1/namespaces/kube-system/secrets/kubeadm-certs",
        b"",
    );
    if status != 200 {
        return status_bytes(404, "control plane certificates were not uploaded");
    }
    let stored: serde_json::Value = match serde_json::from_slice(&stored) {
        Ok(value) => value,
        Err(err) => return status_bytes(500, &err.to_string()),
    };
    let Some(encrypted) = stored["data"]["encrypted"].as_str() else {
        return status_bytes(
            404,
            "control plane certificates were not sealed with a certificate key",
        );
    };
    let body = serde_json::json!({"encrypted": encrypted});
    (
        200,
        serde_json::to_vec(&body).unwrap_or_else(|_| b"{}".to_vec()),
    )
}

fn bearer(authorization: Option<&str>) -> Option<&str> {
    let value = authorization?.trim();
    value
        .strip_prefix("Bearer ")
        .or_else(|| value.strip_prefix("bearer "))
        .map(str::trim)
        .filter(|token| !token.is_empty())
}

fn token_field_eq(secret: &serde_json::Value, field: &str, expected: &str) -> bool {
    let Some(encoded) = secret["data"][field].as_str() else {
        return false;
    };
    let Ok(bytes) = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded) else {
        return false;
    };
    bytes == expected.as_bytes()
}

fn status_bytes(code: u16, message: &str) -> (u16, Vec<u8>) {
    let body = serde_json::json!({
        "kind": "Status",
        "apiVersion": "v1",
        "status": "Failure",
        "message": message,
        "reason": crate::store::status_reason(code, message),
        "code": code
    });
    (
        code,
        serde_json::to_vec(&body).unwrap_or_else(|_| b"{}".to_vec()),
    )
}

async fn send_bytes<C>(
    stream: &mut h3::server::RequestStream<C::BidiStream, Bytes>,
    status: u16,
    content_type: &str,
    payload: &[u8],
) -> Result<(), ApiError>
where
    C: h3::quic::Connection<Bytes>,
{
    let response = http::Response::builder()
        .status(status)
        .header("content-type", content_type)
        .body(())
        .map_err(ApiError::message)?;
    stream.send_response(response).await.map_err(ApiError::message)?;
    stream
        .send_data(Bytes::copy_from_slice(payload))
        .await
        .map_err(ApiError::message)?;
    stream.finish().await.map_err(ApiError::message)?;
    Ok(())
}

fn issue_kubelet_client(ca_pem: &str, ca_key_pem: &str, node_name: &str) -> Result<(String, String), ApiError> {
    use rcgen::{CertificateParams, DnType, ExtendedKeyUsagePurpose, KeyPair};
    let ca_key = KeyPair::from_pem(ca_key_pem).map_err(ApiError::message)?;
    let ca_params = CertificateParams::from_ca_cert_pem(ca_pem).map_err(ApiError::message)?;
    let ca = ca_params.self_signed(&ca_key).map_err(ApiError::message)?;
    let key = KeyPair::generate().map_err(ApiError::message)?;
    let mut params = CertificateParams::default();
    params
        .distinguished_name
        .push(DnType::CommonName, format!("system:node:{node_name}"));
    params
        .distinguished_name
        .push(DnType::OrganizationName, "system:nodes");
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let cert = params.signed_by(&key, &ca, &ca_key).map_err(ApiError::message)?;
    Ok((cert.pem(), key.serialize_pem()))
}

fn watch_requested(query: &str) -> bool {
    query.split('&').any(|pair| {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        key == "watch" && matches!(value, "1" | "true" | "True" | "TRUE" | "")
    })
}

/// When `resourceVersion` is set and `sendInitialEvents` is not, stream only
/// new changes (kube-apiserver semantics). Replaying the full list on every
/// reconnect burns memory and makes empty-collection BOOKMARKs regress RV.
fn watch_replay_current_objects(query: &str) -> bool {
    let mut has_rv = false;
    let mut send_initial = false;
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if key == "resourceVersion" && !value.is_empty() && value != "0" {
            has_rv = true;
        }
        if key == "sendInitialEvents" && matches!(value, "1" | "true" | "True" | "TRUE") {
            send_initial = true;
        }
    }
    send_initial || !has_rv
}

fn watch_timeout(query: &str) -> std::time::Duration {
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if key == "timeoutSeconds" {
            if let Ok(secs) = value.parse::<u64>() {
                return std::time::Duration::from_secs(secs.max(1));
            }
        }
    }
    // client-go default when unset is effectively ~7-10m; keep a bound so
    // abandoned watches cannot live forever.
    std::time::Duration::from_secs(600)
}

/// Only a few sendInitialEvents replays may materialize full collections at once.
/// Parallel Secret/CRD WatchLists were each holding multi-MB Value trees.
fn watch_replay_limiter() -> &'static Semaphore {
    static LIMIT: std::sync::OnceLock<Semaphore> = std::sync::OnceLock::new();
    LIMIT.get_or_init(|| Semaphore::new(2))
}

async fn serve_watch<C>(
    service: Arc<Service>,
    mut stream: h3::server::RequestStream<C::BidiStream, Bytes>,
    path: &str,
    query: &str,
    owner: &str,
    conn: &str,
    node: Option<String>,
    partial_meta: bool,
    drop_managed_fields: bool,
) -> Result<(), ApiError>
where
    C: h3::quic::Connection<Bytes>,
{
    let mut shutdown = service.shutdown.clone();
    let replay = watch_replay_current_objects(query);
    let selectors = crate::store::Selectors::from_query(query);
    // Subscribe first without materializing items — load the snapshot only while
    // holding a replay permit so dozens of WatchLists cannot pin GB of JSON.
    let opened = service.store.open_watch_with_items(path, false, owner, conn);
    let (_empty, mut list_rv, kind, api_version, mut events) = match opened {
        Ok(opened) => opened,
        Err((status, payload)) => {
            let mut builder = http::Response::builder()
                .status(status)
                .header("content-type", "application/json");
            if status == 503 {
                builder = builder.header("retry-after", "5");
            }
            let response = builder.body(()).map_err(ApiError::message)?;
            stream.send_response(response).await.map_err(ApiError::message)?;
            stream.send_data(Bytes::from(payload)).await.map_err(ApiError::message)?;
            stream.finish().await.map_err(ApiError::message)?;
            return Ok(());
        }
    };
    let response = http::Response::builder()
        .status(200)
        .header("content-type", "application/json")
        .body(())
        .map_err(ApiError::message)?;
    stream.send_response(response).await.map_err(ApiError::message)?;
    let mut sample = None;
    let mut max_rv = list_rv;
    if replay {
        let _permit = watch_replay_limiter()
            .acquire()
            .await
            .map_err(|_| ApiError::message("watch replay limiter closed"))?;
        let (items, snap_rv, _, _) = service
            .store
            .snapshot_collection_at(path)
            .map_err(|(status, payload)| {
                ApiError::message(format!(
                    "watch snapshot failed ({status}): {}",
                    String::from_utf8_lossy(&payload)
                ))
            })?;
        list_rv = snap_rv;
        max_rv = list_rv;
        sample = items.first().cloned();
        for object in items {
            if node.as_deref().is_some_and(|name| !crate::authz::node_sees(&object, name)) {
                continue;
            }
            if !selectors.matches(&object) {
                continue;
            }
            if let Some(rv) = object["metadata"]["resourceVersion"]
                .as_str()
                .and_then(|s| s.parse::<u64>().ok())
            {
                max_rv = max_rv.max(rv);
            }
            let object = maybe_drop_managed_fields(object, drop_managed_fields);
            let object = if partial_meta {
                to_partial_object_metadata(&object)
            } else {
                object
            };
            let line = crate::store::Change {
                action: "ADDED",
                object: std::sync::Arc::new(object),
            }
            .line();
            if stream.send_data(Bytes::from(line)).await.is_err() {
                stream.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
                return Ok(());
            }
        }
        // client-go / Cilium wait for BOOKMARK after sendInitialEvents / list+watch.
        let bookmark = crate::store::Change {
            action: "BOOKMARK",
            object: std::sync::Arc::new(watch_bookmark_object(
                sample.as_ref(),
                max_rv,
                partial_meta,
                kind,
                api_version,
                true,
            )),
        }
        .line();
        if stream.send_data(Bytes::from(bookmark)).await.is_err() {
            return Ok(());
        }
    } else {
        // resourceVersion watch: still emit one BOOKMARK so the response body
        // starts (some clients retry if headers arrive with a silent stream)
        // and so lastSyncResourceVersion advances to the cluster RV.
        let bookmark = crate::store::Change {
            action: "BOOKMARK",
            object: std::sync::Arc::new(watch_bookmark_object(
                None,
                list_rv,
                partial_meta,
                kind,
                api_version,
                false,
            )),
        }
        .line();
        if stream.send_data(Bytes::from(bookmark)).await.is_err() {
            return Ok(());
        }
    }
    // Do NOT call stream.recv_data() here: handle_resolver already drained the
    // request body, so recv_data returns Ok(None) immediately and would tear
    // down every watch → client reconnect storms → multi-GB RSS.
    // Detect dead clients by periodic keepalive BOOKMARKs (send_data fails).
    let deadline = tokio::time::sleep(watch_timeout(query));
    tokio::pin!(deadline);
    let mut keepalive = tokio::time::interval(std::time::Duration::from_secs(10));
    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let _ = keepalive.tick().await; // skip immediate first tick
    let mut abandoned = false;
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            _ = &mut deadline => break,
            _ = keepalive.tick() => {
                let bookmark = crate::store::Change {
                    action: "BOOKMARK",
                    object: std::sync::Arc::new(watch_bookmark_object(
                        None,
                        list_rv,
                        partial_meta,
                        kind,
                        api_version,
                        false,
                    )),
                }
                .line();
                // Time out stuck sends — quinn may buffer to a dead peer without
                // returning Err promptly, which previously leaked watchers.
                match tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    stream.send_data(Bytes::from(bookmark)),
                )
                .await
                {
                    Ok(Ok(())) => {}
                    _ => {
                        abandoned = true;
                        break;
                    }
                }
            }
            event = events.recv() => {
                let Some(event) = event else { break };
                if !event.matches(path) {
                    continue;
                }
                if node
                    .as_deref()
                    .is_some_and(|name| !crate::authz::node_sees(&event.object, name))
                {
                    continue;
                }
                if !selectors.is_empty() && !selectors.matches(&event.object) {
                    continue;
                }
                let projected =
                    crate::store::project_event_for_api((*event.object).clone(), api_version);
                let projected = maybe_drop_managed_fields(projected, drop_managed_fields);
                let line = if partial_meta {
                    crate::store::Change {
                        action: event.action,
                        object: std::sync::Arc::new(to_partial_object_metadata(&projected)),
                    }
                    .line()
                } else {
                    crate::store::Change {
                        action: event.action,
                        object: std::sync::Arc::new(projected),
                    }
                    .line()
                };
                match tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    stream.send_data(Bytes::from(line)),
                )
                .await
                {
                    Ok(Ok(())) => {}
                    _ => {
                        abandoned = true;
                        break;
                    }
                }
            }
        }
    }
    if abandoned {
        // Dropping or finishing a stalled stream leaves every unacked byte in
        // quinn's send buffer until the (kept-alive) connection closes; a reset
        // frees it now.
        stream.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
    } else {
        let _ = stream.finish().await;
    }
    Ok(())
}

/// Empty chunks on a quiet follow stream; a failed send means the client left.
const FOLLOW_KEEPALIVE: std::time::Duration = std::time::Duration::from_secs(10);

enum FollowStart {
    Reply(u16, &'static str, Vec<u8>),
    /// Log chunks (empty ones are keepalives); closed when the logs end.
    /// Dropping the receiver stops the producer.
    Stream(tokio::sync::mpsc::Receiver<Bytes>),
}

/// Start `logs -f` on any transport.
async fn start_log_follow(service: Arc<Service>, path: &str, query: &str) -> FollowStart {
    let Some((namespace, name, _)) = exec::pod_action(path) else {
        return FollowStart::Reply(404, "text/plain", b"unknown pod subresource\n".to_vec());
    };
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    match &service.role {
        ExecRole::Terminate => {
            let options = log_options(query);
            if let Some((status, content_type, body)) = missing_previous(&namespace, &name, &options) {
                return FollowStart::Reply(status, content_type, body);
            }
            tokio::spawn(follow_local_logs(service.clone(), namespace, name, options, tx));
        }
        ExecRole::Proxy { .. } => {
            let (client, pod) = match kubelet_for_pod(&service, &namespace, &name, exec::PodAction::Log) {
                Ok(found) => found,
                Err((status, content_type, body)) => return FollowStart::Reply(status, content_type, body),
            };
            let target = format!("{path}?{query}");
            let mut upstream = match tokio::time::timeout(
                std::time::Duration::from_secs(10),
                client.open_watch_stream(&target, None, None),
            )
            .await
            {
                Ok(Ok(upstream)) => upstream,
                Ok(Err(err)) => return FollowStart::Reply(502, "text/plain", format!("kubelet: {err}\n").into_bytes()),
                Err(_) => {
                    return FollowStart::Reply(504, "text/plain", b"kubelet: timed out talking to node\n".to_vec())
                }
            };
            if upstream.status >= 400 {
                let body = upstream.drain_remaining().await.unwrap_or_default();
                return FollowStart::Reply(upstream.status, "application/json", body);
            }
            let container = log_options(query)
                .container
                .or_else(|| pod["spec"]["containers"][0]["name"].as_str().map(str::to_string))
                .unwrap_or_default();
            let restarts = container_status(&pod, &container).and_then(|s| s["restartCount"].as_u64());
            tokio::spawn(relay_kubelet_logs(service.clone(), namespace, name, container, restarts, upstream, tx));
        }
    }
    FollowStart::Stream(rx)
}

async fn send_follow_chunk<C>(stream: &mut h3::server::RequestStream<C::BidiStream, Bytes>, chunk: Bytes) -> bool
where
    C: h3::quic::Connection<Bytes>,
{
    matches!(
        tokio::time::timeout(std::time::Duration::from_secs(2), stream.send_data(chunk)).await,
        Ok(Ok(()))
    )
}

async fn send_follow_head<C>(stream: &mut h3::server::RequestStream<C::BidiStream, Bytes>) -> Result<(), ApiError>
where
    C: h3::quic::Connection<Bytes>,
{
    let response = http::Response::builder()
        .status(200)
        .header("content-type", "text/plain")
        .body(())
        .map_err(ApiError::message)?;
    stream.send_response(response).await.map_err(ApiError::message)
}

async fn serve_log_follow<C>(
    service: Arc<Service>,
    mut stream: h3::server::RequestStream<C::BidiStream, Bytes>,
    path: &str,
    query: &str,
) -> Result<(), ApiError>
where
    C: h3::quic::Connection<Bytes>,
{
    let mut chunks = match start_log_follow(service, path, query).await {
        FollowStart::Reply(status, content_type, body) => {
            return send_bytes::<C>(&mut stream, status, content_type, &body).await;
        }
        FollowStart::Stream(chunks) => chunks,
    };
    send_follow_head::<C>(&mut stream).await?;
    while let Some(chunk) = chunks.recv().await {
        if !send_follow_chunk::<C>(&mut stream, chunk).await {
            stream.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
            return Ok(());
        }
    }
    let _ = stream.finish().await;
    Ok(())
}

/// Kubelet side: the requested logs so far, then new lines as they are written.
async fn follow_local_logs(
    service: Arc<Service>,
    namespace: String,
    name: String,
    options: crate::pod_logs::LogOptions,
    chunks: tokio::sync::mpsc::Sender<Bytes>,
) {
    use crate::pod_logs::{Followed, Follower, LogOptions};
    let root = std::path::Path::new(crate::pod_logs::LOG_ROOT);
    let follower = if options.previous {
        None
    } else if let Some(host_log) = host_component_log(&namespace, &name) {
        Follower::start_host(&host_log, &options)
    } else {
        Follower::start(root, &namespace, &name, &options)
    };
    let initial = LogOptions { cut: follower.as_ref().map(Follower::cut), ..options.clone() };
    let mut initial = pod_log_bytes(&service, &namespace, &name, &initial);
    let mut budget = options.limit_bytes.unwrap_or(usize::MAX);
    initial.truncate(budget);
    budget -= initial.len();
    if !initial.is_empty() && chunks.send(Bytes::from(initial)).await.is_err() {
        return;
    }
    let Some(mut follower) = follower else { return };
    let mut shutdown = service.shutdown.clone();
    let mut tick = tokio::time::interval(std::time::Duration::from_millis(250));
    let mut last_send = std::time::Instant::now();
    while budget > 0 {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
                continue;
            }
            _ = chunks.closed() => return,
            _ = tick.tick() => {}
        }
        let chunk = match follower.poll() {
            Followed::Data(mut bytes) => {
                bytes.truncate(budget);
                budget -= bytes.len();
                Bytes::from(bytes)
            }
            Followed::Idle if last_send.elapsed() >= FOLLOW_KEEPALIVE => Bytes::new(),
            Followed::Idle => continue,
            Followed::Ended => return,
        };
        if chunks.send(chunk).await.is_err() {
            return;
        }
        last_send = std::time::Instant::now();
    }
}

fn container_status<'a>(pod: &'a serde_json::Value, container: &str) -> Option<&'a serde_json::Value> {
    ["containerStatuses", "initContainerStatuses"]
        .iter()
        .filter_map(|key| pod["status"][key].as_array())
        .flatten()
        .find(|s| s["name"].as_str() == Some(container))
}

/// Upstream ends `logs -f` when the container exits; a restart starts a new log.
fn follow_target_done(pod: Option<&serde_json::Value>, container: &str, restarts: Option<u64>) -> bool {
    let Some(pod) = pod else { return true };
    container_status(pod, container).is_some_and(|status| {
        status["state"].get("terminated").is_some() || status["restartCount"].as_u64() != restarts
    })
}

/// Apiserver side: relay the kubelet's follow stream until the container is done.
async fn relay_kubelet_logs(
    service: Arc<Service>,
    namespace: String,
    name: String,
    container: String,
    restarts: Option<u64>,
    mut upstream: crate::client::WatchProxyStream,
    chunks: tokio::sync::mpsc::Sender<Bytes>,
) {
    let pod_path = format!("/api/v1/namespaces/{namespace}/pods/{name}");
    let mut shutdown = service.shutdown.clone();
    let mut check = tokio::time::interval(std::time::Duration::from_secs(1));
    let mut last_data = std::time::Instant::now();
    let mut done_at: Option<std::time::Instant> = None;
    let quiet = std::time::Duration::from_secs(1);
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
            _ = chunks.closed() => return,
            chunk = upstream.next_chunk() => match chunk {
                Ok(Some(chunk)) => {
                    if !chunk.is_empty() {
                        last_data = std::time::Instant::now();
                    }
                    if chunks.send(chunk).await.is_err() {
                        return;
                    }
                }
                _ => return,
            },
            _ = check.tick() => {
                if done_at.is_none() {
                    let (status, body) = service.store.handle("GET", &pod_path, b"");
                    let current = (status == 200).then(|| serde_json::from_slice::<serde_json::Value>(&body).ok()).flatten();
                    if status == 404 || follow_target_done(current.as_ref(), &container, restarts) {
                        done_at = Some(std::time::Instant::now());
                    }
                }
                if done_at.is_some_and(|at| at.elapsed() >= quiet) && last_data.elapsed() >= quiet {
                    return;
                }
            }
        }
    }
}

async fn handle_pod(
    service: &Service,
    method: &str,
    path: &str,
    query: &str,
    protocol: Option<&str>,
    stdin: &[u8],
) -> (u16, &'static str, Vec<u8>) {
    let Some((namespace, name, action)) = exec::pod_action(path) else {
        return (404, "text/plain", b"unknown pod subresource\n".to_vec());
    };
    let protocol_error = match action {
        exec::PodAction::Exec | exec::PodAction::Attach => exec::check_protocol(protocol).err(),
        exec::PodAction::PortForward => exec::check_port_forward(protocol).err(),
        exec::PodAction::Log => None,
    };
    if let Some(err) = protocol_error {
        return (400, "text/plain", format!("{err}\n").into_bytes());
    }
    if let ExecRole::Terminate = &service.role {
        return terminate_pod(service, method, &namespace, &name, action, query, protocol, stdin).await;
    }
    if matches!(action, exec::PodAction::Log) && method != "GET" {
        return (405, "text/plain", b"logs require GET\n".to_vec());
    }
    if matches!(action, exec::PodAction::PortForward) && method != "POST" {
        return (405, "text/plain", b"portforward requires POST\n".to_vec());
    }
    if matches!(action, exec::PodAction::Exec | exec::PodAction::Attach)
        && method != "POST"
        && method != "GET"
    {
        return (405, "text/plain", b"exec requires POST or GET\n".to_vec());
    }
    match &service.role {
        ExecRole::Terminate => (500, "text/plain", b"unreachable\n".to_vec()),
        ExecRole::Proxy { .. } => {
            let client = match kubelet_for_pod(service, &namespace, &name, action) {
                Ok((client, _)) => client,
                Err(err) => return err,
            };
            let query = if matches!(action, exec::PodAction::Log) {
                without_query_key(query, "follow")
            } else {
                query.to_string()
            };
            let forwarded = if query.is_empty() {
                path.to_string()
            } else {
                format!("{path}?{query}")
            };
            let content = if matches!(action, exec::PodAction::Log) {
                "text/plain"
            } else {
                "application/octet-stream"
            };
            let headers: Vec<(&str, &str)> = match action {
                exec::PodAction::Exec | exec::PodAction::Attach => vec![
                    (PROTOCOL_HEADER, exec::native_protocol()),
                    ("content-type", "application/octet-stream"),
                ],
                exec::PodAction::PortForward => vec![
                    (PROTOCOL_HEADER, exec::port_forward_protocol()),
                    ("content-type", "application/octet-stream"),
                ],
                exec::PodAction::Log => Vec::new(),
            };
            // Exec/attach hold the kubelet request open for the life of the
            // remote command (interactive shells). Logs/port-forward stay short.
            let proxy_timeout = match action {
                exec::PodAction::Exec | exec::PodAction::Attach => {
                    std::time::Duration::from_secs(60 * 60)
                }
                exec::PodAction::PortForward => std::time::Duration::from_secs(120),
                exec::PodAction::Log => std::time::Duration::from_secs(30),
            };
            match tokio::time::timeout(
                proxy_timeout,
                client.exchange(method, &forwarded, stdin, &headers),
            )
            .await
            {
                Ok(Ok((status, body))) if status >= 400 && body.first() == Some(&b'{') => {
                    (status, "application/json", body)
                }
                Ok(Ok((status, body))) => (status, content, body),
                Ok(Err(err)) => (502, "text/plain", format!("kubelet: {err}\n").into_bytes()),
                Err(_) => (
                    504,
                    "text/plain",
                    b"kubelet: timed out talking to node\n".to_vec(),
                ),
            }
        }
    }
}

fn bad_request(message: &str) -> (u16, &'static str, Vec<u8>) {
    let body = serde_json::to_vec(&serde_json::json!({
        "apiVersion": "v1",
        "kind": "Status",
        "status": "Failure",
        "message": message,
        "reason": "BadRequest",
        "code": 400
    }))
    .unwrap_or_default();
    (400, "application/json", body)
}

/// Upstream serves logs of terminated containers too; only a pod whose
/// containers never started has none.
fn logs_available(pod: &serde_json::Value) -> bool {
    if pod["status"]["phase"].as_str() != Some("Pending") {
        return true;
    }
    ["containerStatuses", "initContainerStatuses"].iter().any(|key| {
        pod["status"][key].as_array().is_some_and(|statuses| {
            statuses.iter().any(|s| {
                s["state"].get("running").is_some()
                    || s["state"].get("terminated").is_some()
                    || s["lastState"].get("terminated").is_some()
            })
        })
    })
}

/// The pod and a client for the kubelet on its node, for a pod subresource.
fn kubelet_for_pod(
    service: &Service,
    namespace: &str,
    name: &str,
    action: exec::PodAction,
) -> Result<(Client, serde_json::Value), (u16, &'static str, Vec<u8>)> {
    let ExecRole::Proxy { ca_pem, client_cert_pem, client_key_pem } = &service.role else {
        return Err((500, "text/plain", b"not an apiserver\n".to_vec()));
    };
    let pod_path = format!("/api/v1/namespaces/{namespace}/pods/{name}");
    let (status, pod) = service.store.handle("GET", &pod_path, b"");
    if status == 404 {
        return Err((404, "application/json", pod));
    }
    let pod: serde_json::Value =
        serde_json::from_slice(&pod).map_err(|err| (500, "text/plain", err.to_string().into_bytes()))?;
    let usable = if matches!(action, exec::PodAction::Log) {
        logs_available(&pod)
    } else {
        pod["status"]["phase"].as_str() == Some("Running")
    };
    if !usable {
        return Err(bad_request("pod is not running"));
    }
    let Some(node_name) = pod["spec"]["nodeName"].as_str() else {
        return Err(bad_request("pod is not scheduled"));
    };
    let (status, node) = service.store.handle("GET", &format!("/api/v1/nodes/{node_name}"), b"");
    if status != 200 {
        return Err((status, "application/json", node));
    }
    let node: serde_json::Value =
        serde_json::from_slice(&node).map_err(|err| (500, "text/plain", err.to_string().into_bytes()))?;
    let Some(addr) = kubelet_addr(&node) else {
        return Err((503, "text/plain", b"node has no kubelet endpoint\n".to_vec()));
    };
    let client = Client {
        addr,
        server_name: "localhost".into(),
        ca_pem: ca_pem.clone(),
        cert_pem: client_cert_pem.clone(),
        key_pem: client_key_pem.clone(),
    };
    Ok((client, pod))
}

fn without_query_key(query: &str, key: &str) -> String {
    query
        .split('&')
        .filter(|pair| !pair.is_empty() && pair.split('=').next() != Some(key))
        .collect::<Vec<_>>()
        .join("&")
}

async fn terminate_pod(
    service: &Service,
    method: &str,
    namespace: &str,
    name: &str,
    action: exec::PodAction,
    query: &str,
    _protocol: Option<&str>,
    stdin: &[u8],
) -> (u16, &'static str, Vec<u8>) {
    match action {
        exec::PodAction::Log => {
            if method != "GET" {
                return (405, "text/plain", b"logs require GET\n".to_vec());
            }
            let options = log_options(query);
            if let Some(missing) = missing_previous(namespace, name, &options) {
                return missing;
            }
            (200, "text/plain", pod_log_bytes(service, namespace, name, &options))
        }
        exec::PodAction::PortForward => {
            if method != "POST" {
                return (405, "text/plain", b"portforward requires POST\n".to_vec());
            }
            let Some(port) = exec::query_port(query) else {
                return (400, "text/plain", b"portforward requires port=\n".to_vec());
            };
            let stdin = stdin.to_vec();
            let (namespace, name) = (namespace.to_string(), name.to_string());
            let forward = move || exec::forward_tcp(exec::port_forward_ip(&namespace, &name), port, &stdin);
            match tokio::task::spawn_blocking(forward).await {
                Ok(Ok(body)) => (200, "application/octet-stream", body),
                Ok(Err(err)) => (502, "text/plain", format!("{err}\n").into_bytes()),
                Err(err) => (500, "text/plain", format!("{err}\n").into_bytes()),
            }
        }
        exec::PodAction::Exec | exec::PodAction::Attach => {
            exec_stream(service, namespace, name, action == exec::PodAction::Attach, method, query, stdin).await
        }
    }
}

async fn exec_stream(
    service: &Service,
    namespace: &str,
    name: &str,
    attach: bool,
    method: &str,
    query: &str,
    stdin: &[u8],
) -> (u16, &'static str, Vec<u8>) {
    let channel = match exec::exec_channel(query) {
        Ok(channel) => channel,
        Err(err) => return (400, "text/plain", format!("{err}\n").into_bytes()),
    };
    if channel == exec::ExecChannel::Open {
        if method != "POST" {
            return (405, "text/plain", b"exec open requires POST\n".to_vec());
        }
        let command = exec::commands_from_query(query);
        if command.is_empty() && !attach {
            return (400, "text/plain", b"command is required\n".to_vec());
        }
        let id = service.next_exec.fetch_add(1, Ordering::Relaxed);
        let tty = exec::query_flag(query, "tty");
        let stdin = exec::query_flag(query, "stdin");
        service
            .exec_sessions
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .insert(
                id,
                Arc::new(exec::ChannelSession::new(command, tty, stdin)),
            );
        return (200, "text/plain", id.to_string().into_bytes());
    }
    let Some(id) = exec::session_id(query) else {
        return (400, "text/plain", b"exec stream requires session=\n".to_vec());
    };
    let session = {
        let sessions = service
            .exec_sessions
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let Some(session) = sessions.get(&id).cloned() else {
            return (404, "text/plain", b"exec session not found\n".to_vec());
        };
        session
    };
    match channel {
        exec::ExecChannel::Open => (500, "text/plain", b"unreachable\n".to_vec()),
        exec::ExecChannel::Resize => {
            if method != "POST" {
                return (405, "text/plain", b"resize requires POST\n".to_vec());
            }
            let text = match exec::resize_text(stdin) {
                Ok(text) => text,
                Err(err) => return (400, "text/plain", format!("{err}\n").into_bytes()),
            };
            session.set_resize(text.clone());
            (200, "text/plain", text.into_bytes())
        }
        exec::ExecChannel::StdIn => {
            if method != "POST" {
                return (405, "text/plain", b"stdin requires POST\n".to_vec());
            }
            if exec::query_flag(query, "eof") && session.is_live() {
                return match session.with_live(|live| live.close_stdin()) {
                    Some(()) => (200, "application/octet-stream", Vec::new()),
                    None => (404, "text/plain", b"live exec missing\n".to_vec()),
                };
            }
            if !session.accept_stdin() {
                return (409, "text/plain", b"stdin was already sent\n".to_vec());
            }
            // Interactive: keep a live CRI process and stream stdin/stdout.
            if session.interactive() && !session.command().is_empty() {
                if session.is_live() {
                    let body = stdin.to_vec();
                    let wrote = session.with_live(|live| live.write_stdin(&body));
                    return match wrote {
                        Some(Ok(())) => (200, "application/octet-stream", Vec::new()),
                        Some(Err(err)) => (500, "text/plain", format!("{err}\n").into_bytes()),
                        None => (404, "text/plain", b"live exec missing\n".to_vec()),
                    };
                }
                let command = session.command().to_vec();
                let body = stdin.to_vec();
                let ns = namespace.to_string();
                let pod = name.to_string();
                let container = exec::query_container(query);
                let tty = session.tty() || exec::query_flag(query, "tty");
                let size = session.terminal_size();
                let started = match tokio::task::spawn_blocking(move || {
                    crate::cri::start_exec_in_pod(
                        &ns,
                        &pod,
                        container.as_deref(),
                        &command,
                        tty,
                        size,
                    )
                })
                .await
                {
                    Ok(Ok(mut live)) => {
                        if !body.is_empty() {
                            let _ = live.write_stdin(&body);
                        }
                        Ok(live)
                    }
                    Ok(Err(err)) => Err(err),
                    Err(err) => Err(err.to_string()),
                };
                return match started {
                    Ok(live) => {
                        session.set_live(live);
                        (200, "application/octet-stream", Vec::new())
                    }
                    Err(err) => (500, "text/plain", format!("{err}\n").into_bytes()),
                };
            }
            let output = if session.command().is_empty() {
                exec::ExecOutput {
                    stdout: pod_log_bytes(service, namespace, name, &log_options(query)),
                    stderr: Vec::new(),
                    message: String::new(),
                    code: 0,
                    resize: String::new(),
                }
            } else {
                let command = session.command().to_vec();
                let body = stdin.to_vec();
                let ns = namespace.to_string();
                let pod = name.to_string();
                let container = exec::query_container(query);
                let tty = session.tty() || exec::query_flag(query, "tty");
                let interactive =
                    session.stdin() || exec::query_flag(query, "stdin") || tty;
                match tokio::task::spawn_blocking(move || {
                    crate::cri::exec_in_pod_opts(
                        &ns,
                        &pod,
                        container.as_deref(),
                        &command,
                        &body,
                        tty,
                        interactive,
                    )
                })
                .await
                {
                    Ok(output) => output,
                    Err(err) => exec::ExecOutput {
                        stdout: Vec::new(),
                        stderr: Vec::new(),
                        message: err.to_string(),
                        code: 1,
                        resize: String::new(),
                    },
                }
            };
            if !session.command().is_empty() {
                remember_output(service, namespace, name, &output);
            }
            session.finish(output);
            (200, "application/octet-stream", Vec::new())
        }
        exec::ExecChannel::StdOut
        | exec::ExecChannel::StdErr
        | exec::ExecChannel::Error
        | exec::ExecChannel::Close => {
            if method != "GET" {
                return (405, "text/plain", b"this exec stream requires GET\n".to_vec());
            }
            if session.is_live() {
                if channel == exec::ExecChannel::Close {
                    let output = match session.take_live() {
                        Some(live) => live.finish(),
                        None => exec::ExecOutput {
                            stdout: Vec::new(),
                            stderr: Vec::new(),
                            message: String::new(),
                            code: 0,
                            resize: String::new(),
                        },
                    };
                    remember_output(service, namespace, name, &output);
                    session.finish(output.clone());
                    service
                        .exec_sessions
                        .lock()
                        .unwrap_or_else(|err| err.into_inner())
                        .remove(&id);
                    return (200, "application/octet-stream", vec![output.code]);
                }
                let polled = match channel {
                    exec::ExecChannel::StdOut => session.with_live(|live| live.poll_stdout()),
                    exec::ExecChannel::StdErr => session.with_live(|live| live.poll_stderr()),
                    exec::ExecChannel::Error => Some(Ok((Vec::new(), false))),
                    _ => None,
                };
                return match polled {
                    // 204: the process exited and its output is drained.
                    Some(Ok((body, true))) if body.is_empty() => (204, "application/octet-stream", body),
                    Some(Ok((body, _done))) => (200, "application/octet-stream", body),
                    Some(Err(err)) => (500, "text/plain", format!("{err}\n").into_bytes()),
                    None => (404, "text/plain", b"live exec missing\n".to_vec()),
                };
            }
            let output = match session.wait() {
                Ok(output) => output,
                Err(err) => return (504, "text/plain", format!("{err}\n").into_bytes()),
            };
            if channel == exec::ExecChannel::Close {
                service
                    .exec_sessions
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .remove(&id);
            }
            let body = match channel {
                exec::ExecChannel::StdOut => output.stdout,
                exec::ExecChannel::StdErr => output.stderr,
                exec::ExecChannel::Error => output.message.into_bytes(),
                exec::ExecChannel::Close => vec![output.code],
                _ => Vec::new(),
            };
            (200, "application/octet-stream", body)
        }
    }
}

fn log_options(query: &str) -> crate::pod_logs::LogOptions {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    crate::pod_logs::LogOptions::from_query(query, now)
}

fn missing_previous(
    namespace: &str,
    name: &str,
    options: &crate::pod_logs::LogOptions,
) -> Option<(u16, &'static str, Vec<u8>)> {
    let root = std::path::Path::new(crate::pod_logs::LOG_ROOT);
    if !options.previous || crate::pod_logs::has_previous(root, namespace, name, options.container.as_deref()) {
        return None;
    }
    let container = options.container.as_deref().unwrap_or(name);
    Some(bad_request(&format!(
        "previous terminated container \"{container}\" in pod \"{name}\" not found"
    )))
}

fn host_component_log(namespace: &str, name: &str) -> Option<std::path::PathBuf> {
    crate::pod_logs::host_component_log(
        std::path::Path::new(crate::pod_logs::LOG_ROOT),
        std::path::Path::new(crate::pod_logs::HOST_LOG_ROOT),
        namespace,
        name,
    )
}

fn pod_log_bytes(service: &Service, namespace: &str, name: &str, options: &crate::pod_logs::LogOptions) -> Vec<u8> {
    if let Some(host_log) = host_component_log(namespace, name) {
        return crate::pod_logs::read_host_log(&host_log, options);
    }
    let mut body = Vec::new();
    if !options.previous {
        if let Some(dir) = &service.pod_dir {
            if let Ok(file) = std::fs::read(dir.join(namespace).join(name).join("log")) {
                body.extend(file);
            }
        }
    }
    body.extend(crate::pod_logs::read_pod_logs(
        std::path::Path::new(crate::pod_logs::LOG_ROOT),
        namespace,
        name,
        options,
    ));
    if options.previous {
        return body;
    }
    let logs = service.logs.lock().unwrap_or_else(|err| err.into_inner());
    if let Some(extra) = logs.get(&(namespace.to_string(), name.to_string())) {
        body.extend(extra);
    }
    body
}

fn remember_output(service: &Service, namespace: &str, name: &str, output: &exec::ExecOutput) {
    let mut logs = service.logs.lock().unwrap_or_else(|err| err.into_inner());
    let entry = logs
        .entry((namespace.to_string(), name.to_string()))
        .or_default();
    entry.extend_from_slice(&output.stdout);
    entry.extend_from_slice(&output.stderr);
    if entry.len() > 256 * 1024 {
        let drain = entry.len() - 256 * 1024;
        entry.drain(..drain);
    }
}

fn kubelet_addr(node: &serde_json::Value) -> Option<SocketAddr> {
    let port = node["status"]["daemonEndpoints"]["kubeletEndpoint"]["Port"].as_u64()?;
    let addresses = node["status"]["addresses"].as_array()?;
    // Prefer IPv4 InternalIP — dual-stack nodes list v6 too, and the kubelet
    // exec listener currently binds IPv4 (0.0.0.0).
    let ip = addresses
        .iter()
        .find_map(|address| {
            if address["type"] != "InternalIP" {
                return None;
            }
            let a = address["address"].as_str()?;
            if a.contains(':') {
                None
            } else {
                Some(a)
            }
        })
        .or_else(|| {
            addresses.iter().find_map(|address| {
                (address["type"] == "InternalIP")
                    .then(|| address["address"].as_str())
                    .flatten()
            })
        })
        .unwrap_or("127.0.0.1");
    format!("{ip}:{port}").parse().ok()
}

pub fn config_from_root(root: &std::path::Path, bind: SocketAddr) -> Result<ServerConfig, ApiError> {
    let read = |relative: &str| {
        let path = root.join(relative);
        std::fs::read_to_string(&path)
            .map_err(|err| ApiError::message(format!("read {}: {err}", path.display())))
    };
    let ca = read("pki/ca.crt")?;
    Ok(ServerConfig {
        bind,
        cert_pem: read("pki/apiserver.crt")?,
        key_pem: read("pki/apiserver.key")?,
        client_ca_pem: ca.clone(),
        role: ExecRole::Proxy {
            ca_pem: ca.clone(),
            client_cert_pem: read("pki/apiserver-kubelet-client.crt")?,
            client_key_pem: read("pki/apiserver-kubelet-client.key")?,
        },
        pod_dir: None,
        ca_key_pem: Some(read("pki/ca.key")?),
        etcd_dir: Some(root.join("etcd-data")),
    })
}

pub fn kubelet_server_config(root: &std::path::Path, bind: SocketAddr) -> Result<ServerConfig, ApiError> {
    let read = |relative: &str| {
        let path = root.join(relative);
        std::fs::read_to_string(&path)
            .map_err(|err| ApiError::message(format!("read {}: {err}", path.display())))
    };
    let ca = read("pki/ca.crt")?;
    let (cert_pem, key_pem) = match (read("pki/kubelet-serving.crt"), read("pki/kubelet-serving.key")) {
        (Ok(cert), Ok(key)) => (cert, key),
        _ => issue_kubelet_serving(&ca, &read("pki/ca.key")?, None, &[])?,
    };
    crate::kubelet_node::init(root, &cert_pem, &key_pem)?;
    Ok(ServerConfig {
        bind,
        cert_pem,
        key_pem,
        client_ca_pem: ca,
        role: ExecRole::Terminate,
        pod_dir: Some(root.join("pods")),
        ca_key_pem: None,
        etcd_dir: None,
    })
}

/// Kubelet serving certificate. `localhost`/`127.0.0.1` stay in the SANs: the
/// apiserver dials kubelets with that server name.
pub(crate) fn issue_kubelet_serving(
    ca_pem: &str,
    ca_key_pem: &str,
    node: Option<&str>,
    ips: &[std::net::IpAddr],
) -> Result<(String, String), ApiError> {
    use rcgen::{CertificateParams, DnType, ExtendedKeyUsagePurpose, KeyPair, SanType};
    let ca_key = KeyPair::from_pem(ca_key_pem).map_err(ApiError::message)?;
    let ca_params = CertificateParams::from_ca_cert_pem(ca_pem).map_err(ApiError::message)?;
    let ca = ca_params.self_signed(&ca_key).map_err(ApiError::message)?;
    let key = KeyPair::generate().map_err(ApiError::message)?;
    let mut params = CertificateParams::default();
    match node {
        Some(node) => {
            params
                .distinguished_name
                .push(DnType::CommonName, format!("system:node:{node}"));
            params
                .distinguished_name
                .push(DnType::OrganizationName, "system:nodes");
        }
        None => params.distinguished_name.push(DnType::CommonName, "kubelet"),
    }
    let mut sans = vec![SanType::DnsName("localhost".try_into().map_err(ApiError::message)?)];
    if let Some(node) = node.filter(|node| *node != "localhost") {
        sans.push(SanType::DnsName(node.to_string().try_into().map_err(ApiError::message)?));
    }
    let loopback = std::net::IpAddr::from([127, 0, 0, 1]);
    sans.push(SanType::IpAddress(loopback));
    sans.extend(ips.iter().filter(|ip| **ip != loopback).map(|ip| SanType::IpAddress(*ip)));
    params.subject_alt_names = sans;
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let cert = params.signed_by(&key, &ca, &ca_key).map_err(ApiError::message)?;
    Ok((cert.pem(), key.serialize_pem()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use std::time::Duration;

    #[test]
    fn h2_send_respects_flow_control_and_delivers_everything() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let (client_io, server_io) = tokio::io::duplex(16 * 1024);
            let payload = Bytes::from(vec![7u8; 1024 * 1024]);
            let expected = payload.len();
            let server = tokio::spawn(async move {
                let mut conn = h2::server::handshake(server_io).await.unwrap();
                let (_req, mut respond) = conn.accept().await.unwrap().unwrap();
                let task = tokio::spawn(async move {
                    let resp = http::Response::builder().status(200).body(()).unwrap();
                    let mut send = respond.send_response(resp, false).unwrap();
                    assert!(h2_send(&mut send, payload).await);
                    send.send_data(Bytes::new(), true).unwrap();
                });
                while conn.accept().await.is_some() {}
                task.await.unwrap();
            });
            let (mut client, conn) = h2::client::handshake(client_io).await.unwrap();
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let req = http::Request::builder().uri("https://x/").body(()).unwrap();
            let (resp, _) = client.send_request(req, true).unwrap();
            let mut body = resp.await.unwrap().into_body();
            let mut got = 0usize;
            while let Some(chunk) = body.data().await {
                let chunk = chunk.unwrap();
                got += chunk.len();
                let _ = body.flow_control().release_capacity(chunk.len());
            }
            assert_eq!(got, expected);
            drop(client);
            let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
        });
    }

    #[test]
    fn jemalloc_purge_and_heap_stats_succeed() {
        assert!(jemalloc_purge_arenas());
        let (allocated, resident) = jemalloc_heap().expect("jemalloc stats");
        assert!(resident >= allocated);
    }

    #[test]
    fn watch_query_helpers() {
        assert!(watch_requested("watch=1"));
        assert!(watch_requested("watch=true"));
        assert!(watch_requested("watch=True"));
        assert!(watch_requested("watch=TRUE"));
        assert!(watch_requested("watch="));
        assert!(watch_requested("resourceVersion=5&watch=1"));
        assert!(!watch_requested(""));
        assert!(!watch_requested("watch=0"));
        assert!(!watch_requested("watch=false"));

        assert!(watch_replay_current_objects(""));
        assert!(watch_replay_current_objects("resourceVersion=0"));
        assert!(watch_replay_current_objects("resourceVersion="));
        assert!(!watch_replay_current_objects("resourceVersion=5"));
        assert!(watch_replay_current_objects(
            "resourceVersion=5&sendInitialEvents=true"
        ));
        assert!(watch_replay_current_objects(
            "resourceVersion=5&sendInitialEvents=1"
        ));
        assert!(!watch_replay_current_objects(
            "resourceVersion=5&sendInitialEvents=false"
        ));

        assert_eq!(watch_timeout(""), Duration::from_secs(600));
        assert_eq!(watch_timeout("timeoutSeconds=30"), Duration::from_secs(30));
        assert_eq!(watch_timeout("timeoutSeconds=0"), Duration::from_secs(1));
        assert_eq!(
            watch_timeout("foo=1&timeoutSeconds=bogus"),
            Duration::from_secs(600)
        );
    }

    #[test]
    fn partial_object_metadata_helpers() {
        assert!(wants_partial_object_metadata(Some(
            "application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1"
        )));
        assert!(wants_partial_object_metadata(Some(
            "application/json;as=PartialObjectMetadataList"
        )));
        assert!(!wants_partial_object_metadata(Some("application/json")));
        assert!(!wants_partial_object_metadata(None));

        let object = serde_json::json!({
            "kind": "Pod",
            "apiVersion": "v1",
            "metadata": {"name": "web", "namespace": "default"},
            "spec": {"containers": []}
        });
        let partial = to_partial_object_metadata(&object);
        assert_eq!(partial["kind"], "PartialObjectMetadata");
        assert_eq!(partial["apiVersion"], "meta.k8s.io/v1");
        assert_eq!(partial["metadata"]["name"], "web");
        assert!(partial.get("spec").is_none());

        let list = list_as_partial_object_metadata(serde_json::json!({
            "kind": "PodList",
            "apiVersion": "v1",
            "items": [object]
        }));
        assert_eq!(list["kind"], "PartialObjectMetadataList");
        assert_eq!(list["apiVersion"], "meta.k8s.io/v1");
        assert_eq!(list["items"][0]["kind"], "PartialObjectMetadata");
        assert!(list["items"][0].get("spec").is_none());
    }

    #[test]
    fn watch_bookmark_and_line() {
        let bookmark = watch_bookmark_object(None, 42, false, "Pod", "v1", true);
        assert_eq!(bookmark["kind"], "Pod");
        assert_eq!(bookmark["metadata"]["resourceVersion"], "42");
        assert_eq!(
            bookmark["metadata"]["annotations"]["k8s.io/initial-events-end"],
            "true"
        );

        let keepalive = watch_bookmark_object(None, 7, false, "Pod", "v1", false);
        assert!(keepalive["metadata"].get("annotations").is_none());

        let partial = watch_bookmark_object(None, 3, true, "Pod", "v1", false);
        assert_eq!(partial["kind"], "PartialObjectMetadata");
        assert_eq!(partial["apiVersion"], "meta.k8s.io/v1");

        let secret = watch_bookmark_object(None, 1, false, "Secret", "v1", false);
        assert_eq!(secret["type"], "");

        let line = watch_line("ADDED", &serde_json::json!({"kind": "Pod"}));
        assert!(line.ends_with(b"\n"));
        let parsed: serde_json::Value = serde_json::from_slice(&line[..line.len() - 1]).unwrap();
        assert_eq!(parsed["type"], "ADDED");
        assert_eq!(parsed["object"]["kind"], "Pod");
    }

    #[test]
    fn auth_and_status_helpers() {
        assert!(public_request(
            "GET",
            "/api/v1/namespaces/kube-public/configmaps/cluster-info"
        ));
        assert!(public_request("POST", "/api/v1/bootstrap/kubelet"));
        assert!(public_request("GET", "/api/v1/bootstrap/certs"));
        assert!(!public_request("GET", "/api/v1/pods"));
        assert!(public_request("GET", "/readyz"));
        assert!(public_request("GET", "/livez/etcd"));
        assert!(public_request("GET", "/healthz"));
        assert!(public_request("GET", "/version"));
        assert!(!public_request("GET", "/readyzz"));
        assert!(!public_request("POST", "/readyz"));
        assert!(!public_request("GET", "/api/v1/nodes"));
        assert!(!public_request("POST", "/api/v1/namespaces/kube-public/configmaps/cluster-info"));

        assert_eq!(bearer(Some("Bearer tok")), Some("tok"));
        assert_eq!(bearer(Some("bearer tok")), Some("tok"));
        assert_eq!(bearer(Some("  Bearer  tok  ")), Some("tok"));
        assert_eq!(bearer(Some("Basic x")), None);
        assert_eq!(bearer(Some("Bearer ")), None);
        assert_eq!(bearer(None), None);

        let encoded = base64::engine::general_purpose::STANDARD.encode(b"abc");
        let secret = serde_json::json!({"data": {"token-id": encoded}});
        assert!(token_field_eq(&secret, "token-id", "abc"));
        assert!(!token_field_eq(&secret, "token-id", "nope"));
        assert!(!token_field_eq(&secret, "missing", "abc"));
        assert!(!token_field_eq(
            &serde_json::json!({"data": {"token-id": "!!!"}}),
            "token-id",
            "abc"
        ));

        let (code, body) = status_bytes(404, "missing");
        assert_eq!(code, 404);
        let status: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status["kind"], "Status");
        assert_eq!(status["code"], 404);
        assert_eq!(status["message"], "missing");

        let review = self_subject_review(&User {
            username: "system:serviceaccount:default:bob".into(),
            groups: vec!["system:authenticated".into()],
        });
        let body: serde_json::Value = serde_json::from_slice(&review).unwrap();
        assert_eq!(body["kind"], "SelfSubjectReview");
        assert_eq!(
            body["status"]["userInfo"]["username"],
            "system:serviceaccount:default:bob"
        );
        assert_eq!(
            body["status"]["userInfo"]["groups"],
            serde_json::json!(["system:authenticated"])
        );
    }

    #[test]
    fn only_signed_sa_tokens_authenticate() {
        let service = test_service(None);
        let token = service.sa_signer.as_ref().unwrap().mint("kube-system", "cilium");
        let user = parse_pertisk_sa_token(&service, &token).unwrap();
        assert_eq!(user.username, "system:serviceaccount:kube-system:cilium");
        assert!(user
            .groups
            .contains(&"system:serviceaccounts:kube-system".into()));

        let other_cluster = crate::sa_token::Signer::from_ca_key("other-ca").mint("kube-system", "cilium");
        assert!(parse_pertisk_sa_token(&service, &other_cluster).is_none());
        assert!(service_account_user(&service, "pertisk-sa:kube-system:cilium").is_none());
        assert!(service_account_user(&service, "pertisk-sa-default").is_none());
        assert!(parse_pertisk_sa_token(&service, "plain-token").is_none());
    }

    #[test]
    fn token_review_checks_the_submitted_token() {
        let service = test_service(None);
        let token = service.sa_signer.as_ref().unwrap().mint("monitoring", "prometheus");
        let review = |token: &str| {
            let body = serde_json::json!({"spec": {"token": token}}).to_string();
            let (status, out) = token_review(&service, body.as_bytes());
            assert_eq!(status, 201);
            serde_json::from_slice::<serde_json::Value>(&out).unwrap()
        };
        let ok = review(&token);
        assert_eq!(ok["status"]["authenticated"], true);
        assert_eq!(
            ok["status"]["user"]["username"],
            "system:serviceaccount:monitoring:prometheus"
        );
        assert_eq!(review("pertisk-sa:kube-system:admin")["status"]["authenticated"], false);
        assert_eq!(review("")["status"]["authenticated"], false);
    }

    #[test]
    fn token_request_mints_a_token_that_authenticates() {
        assert_eq!(
            token_request_target("/api/v1/namespaces/ns/serviceaccounts/sa/token"),
            Some(("ns", "sa"))
        );
        assert_eq!(token_request_target("/api/v1/namespaces/ns/serviceaccounts/sa"), None);
        assert_eq!(token_request_target("/api/v1/namespaces/ns/serviceaccounts/a/b/token"), None);

        let service = test_service(None);
        let (status, body) = token_request(&service, "ns", "sa");
        assert_eq!(status, 201);
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let token = body["status"]["token"].as_str().unwrap();
        assert_eq!(
            service_account_user(&service, token).unwrap().username,
            "system:serviceaccount:ns:sa"
        );
    }

    #[test]
    fn websocket_exec_needs_an_authorized_user() {
        let service = test_service(None);
        let path = "/api/v1/namespaces/default/pods/web/exec";
        assert_eq!(
            authorize_exec_upgrade(&service, None, None, path, "command=sh").unwrap_err().0,
            401
        );
        assert_eq!(
            authorize_exec_upgrade(&service, None, Some("Bearer pertisk-sa:kube-system:admin"), path, "")
                .unwrap_err()
                .0,
            401
        );
        let token = service.sa_signer.as_ref().unwrap().mint("default", "nobody");
        assert_eq!(
            authorize_exec_upgrade(&service, None, Some(&format!("Bearer {token}")), path, "")
                .unwrap_err()
                .0,
            403
        );
        let admin = User {
            username: "kubernetes-admin".into(),
            groups: vec!["system:masters".into()],
        };
        assert!(authorize_exec_upgrade(&service, Some(&admin), None, path, "").is_ok());
    }

    #[test]
    fn kubelet_addr_prefers_ipv4_internal_ip() {
        let node = serde_json::json!({
            "status": {
                "daemonEndpoints": {"kubeletEndpoint": {"Port": 10250}},
                "addresses": [
                    {"type": "Hostname", "address": "worker"},
                    {"type": "InternalIP", "address": "fd00::1"},
                    {"type": "InternalIP", "address": "10.0.0.5"},
                    {"type": "ExternalIP", "address": "1.2.3.4"}
                ]
            }
        });
        assert_eq!(
            kubelet_addr(&node).unwrap(),
            "10.0.0.5:10250".parse().unwrap()
        );

        // Bare IPv6 in `{ip}:{port}` is not a valid SocketAddr string, so this
        // path returns None until bracketed formatting is added.
        let v6_only = serde_json::json!({
            "status": {
                "daemonEndpoints": {"kubeletEndpoint": {"Port": 10250}},
                "addresses": [{"type": "InternalIP", "address": "fd00::2"}]
            }
        });
        assert!(kubelet_addr(&v6_only).is_none());

        let fallback = serde_json::json!({
            "status": {
                "daemonEndpoints": {"kubeletEndpoint": {"Port": 10250}},
                "addresses": [{"type": "Hostname", "address": "worker"}]
            }
        });
        assert_eq!(
            kubelet_addr(&fallback).unwrap(),
            "127.0.0.1:10250".parse().unwrap()
        );

        let no_port = serde_json::json!({"status": {"addresses": []}});
        assert!(kubelet_addr(&no_port).is_none());
    }

    fn write_test_pki(root: &std::path::Path) {
        use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair, KeyUsagePurpose};
        let pki = root.join("pki");
        std::fs::create_dir_all(&pki).unwrap();

        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::default();
        ca_params
            .distinguished_name
            .push(DnType::CommonName, "test-ca");
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let ca = ca_params.self_signed(&ca_key).unwrap();
        std::fs::write(pki.join("ca.crt"), ca.pem()).unwrap();
        std::fs::write(pki.join("ca.key"), ca_key.serialize_pem()).unwrap();

        for (name, cn) in [
            ("apiserver", "kube-apiserver"),
            ("apiserver-kubelet-client", "kube-apiserver-kubelet-client"),
        ] {
            let key = KeyPair::generate().unwrap();
            let mut params = CertificateParams::default();
            params.distinguished_name.push(DnType::CommonName, cn);
            let cert = params.signed_by(&key, &ca, &ca_key).unwrap();
            std::fs::write(pki.join(format!("{name}.crt")), cert.pem()).unwrap();
            std::fs::write(pki.join(format!("{name}.key")), key.serialize_pem()).unwrap();
        }
    }

    #[test]
    fn config_from_root_and_kubelet_server_config_read_pki() {
        let root = std::env::temp_dir().join(format!(
            "k8s-api-server-pki-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&root).unwrap();
        write_test_pki(&root);
        let bind: SocketAddr = "127.0.0.1:0".parse().unwrap();

        let apiserver = config_from_root(&root, bind).unwrap();
        assert_eq!(apiserver.bind, bind);
        assert!(apiserver.cert_pem.contains("BEGIN CERTIFICATE"));
        assert!(apiserver.key_pem.contains("BEGIN"));
        assert!(apiserver.ca_key_pem.unwrap().contains("BEGIN"));
        assert!(matches!(apiserver.role, ExecRole::Proxy { .. }));
        assert_eq!(apiserver.etcd_dir, Some(root.join("etcd-data")));

        let kubelet = kubelet_server_config(&root, bind).unwrap();
        assert!(kubelet.cert_pem.contains("BEGIN CERTIFICATE"));
        assert!(kubelet.key_pem.contains("BEGIN"));
        assert!(matches!(kubelet.role, ExecRole::Terminate));
        assert_eq!(kubelet.pod_dir, Some(root.join("pods")));
        assert!(kubelet.ca_key_pem.is_none());

        let _ = std::fs::remove_dir_all(&root);
    }

    /// A protobuf `SelfSubjectAccessReview` as `kubectl auth can-i` sends it.
    fn protobuf_access_review(namespace: &str, verb: &str, resource: &str) -> Vec<u8> {
        fn field(number: u8, bytes: &[u8]) -> Vec<u8> {
            let mut out = vec![(number << 3) | 2, bytes.len() as u8];
            out.extend_from_slice(bytes);
            out
        }
        let attributes = [field(1, namespace.as_bytes()), field(2, verb.as_bytes()), field(5, resource.as_bytes())]
            .concat();
        let review = [field(1, b""), field(2, &field(1, &attributes))].concat();
        let type_meta = [field(1, b"authorization.k8s.io/v1"), field(2, b"SelfSubjectAccessReview")].concat();
        [b"k8s\0".to_vec(), field(1, &type_meta), field(2, &review)].concat()
    }

    #[tokio::test]
    async fn can_i_answers_for_the_impersonated_user() {
        let service = test_service(None);
        let admin = User { username: "kubernetes-admin".into(), groups: vec!["system:masters".into()] };
        let path = "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews";
        let body = protobuf_access_review("default", "list", "secrets");
        let review = |impersonation: crate::authz::Impersonation| {
            let (service, admin, body) = (&service, admin.clone(), body.clone());
            async move {
                let reply = dispatch(
                    service, Some(admin), "POST", path, "", None, &impersonation, None, None,
                    Some("application/vnd.kubernetes.protobuf"), &body,
                )
                .await;
                let Dispatch::Bytes { status, body, .. } = reply else { panic!("not a plain reply") };
                assert_eq!(status, 201);
                let review: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(review["spec"]["resourceAttributes"]["resource"], "secrets");
                review["status"]["allowed"].as_bool().unwrap()
            }
        };
        assert!(review(Default::default()).await);
        let nobody = crate::authz::Impersonation { user: Some("nobody".into()), ..Default::default() };
        assert!(!review(nobody).await);
    }

    fn test_service(pod_dir: Option<std::path::PathBuf>) -> Service {
        let (_tx, rx) = watch::channel(false);
        Service {
            store: Store::default(),
            role: ExecRole::Terminate,
            logs: Mutex::new(HashMap::new()),
            exec_sessions: Mutex::new(HashMap::new()),
            next_exec: AtomicU64::new(1),
            pod_dir,
            ca_pem: String::new(),
            ca_key_pem: None,
            sa_signer: Some(crate::sa_token::Signer::from_ca_key("test-ca-key")),
            shutdown: rx,
        }
    }

    #[test]
    fn issue_certs_and_bootstrap_validation() {
        use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair, KeyUsagePurpose};
        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::default();
        ca_params
            .distinguished_name
            .push(DnType::CommonName, "test-ca");
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let ca_pem = ca.pem();
        let ca_key_pem = ca_key.serialize_pem();

        let (cert, key) = issue_kubelet_client(&ca_pem, &ca_key_pem, "worker-1").unwrap();
        assert!(cert.contains("BEGIN CERTIFICATE"));
        assert!(key.contains("BEGIN"));
        let (serving_cert, serving_key) = issue_kubelet_serving(&ca_pem, &ca_key_pem, None, &[]).unwrap();
        assert!(serving_cert.contains("BEGIN CERTIFICATE"));
        assert!(serving_key.contains("BEGIN"));

        let mut service = test_service(None);
        service.ca_pem = ca_pem.clone();
        service.ca_key_pem = Some(ca_key_pem.clone());
        assert!(authorize_bootstrap(&service, None).is_err());
        assert!(authorize_bootstrap(&service, Some("Bearer notoken")).is_err());
        assert!(authorize_bootstrap(&service, Some("Bearer id.")).is_err());
        assert!(authorize_bootstrap(&service, Some("Bearer .secret")).is_err());
        assert!(authorize_bootstrap(&service, Some("Bearer x.y")).is_err());

        let b64 = |s: &str| {
            base64::Engine::encode(&base64::engine::general_purpose::STANDARD, s.as_bytes())
        };
        let secret = format!(
            r#"{{"metadata":{{"name":"bootstrap-token-abcdef","namespace":"kube-system"}},"type":"bootstrap.kubernetes.io/token","data":{{"token-id":"{}","token-secret":"{}","usage-bootstrap-authentication":"{}","usage-bootstrap-signing":"{}"}}}}"#,
            b64("abcdef"),
            b64("0123456789abcdef"),
            b64("true"),
            b64("true"),
        );
        let (code, _) = service.store.handle(
            "PUT",
            "/api/v1/namespaces/kube-system/secrets/bootstrap-token-abcdef",
            secret.as_bytes(),
        );
        assert_eq!(code, 201);
        assert!(authorize_bootstrap(
            &service,
            Some("Bearer abcdef.0123456789abcdef")
        )
        .is_ok());

        let (code, body) =
            bootstrap_kubelet(&service, Some("Bearer abcdef.0123456789abcdef"), b"{");
        assert_eq!(code, 400);
        assert!(String::from_utf8_lossy(&body).contains("invalid JSON"));
        let (code, body) = bootstrap_kubelet(
            &service,
            Some("Bearer abcdef.0123456789abcdef"),
            br#"{"nodeName":""}"#,
        );
        assert_eq!(code, 400);
        assert!(String::from_utf8_lossy(&body).contains("nodeName"));

        let (code, body) = bootstrap_kubelet(
            &service,
            Some("Bearer abcdef.0123456789abcdef"),
            br#"{"nodeName":"worker-cov"}"#,
        );
        assert_eq!(code, 200, "{}", String::from_utf8_lossy(&body));
        let issued: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(issued["cert"].as_str().unwrap().contains("BEGIN CERTIFICATE"));
        assert!(issued["servingCert"]
            .as_str()
            .unwrap()
            .contains("BEGIN CERTIFICATE"));

        let (code, _) = bootstrap_certs(&service, None);
        assert_eq!(code, 401);
        let (code, body) =
            bootstrap_certs(&service, Some("Bearer abcdef.0123456789abcdef"));
        assert_eq!(code, 404);
        assert!(String::from_utf8_lossy(&body).contains("certificates"));
    }

    #[test]
    fn logs_of_finished_pods_and_follow_end() {
        let pod = |phase: &str, state: serde_json::Value, restarts: u64| {
            serde_json::json!({"status": {"phase": phase, "containerStatuses": [
                {"name": "app", "state": state, "lastState": {}, "restartCount": restarts}
            ]}})
        };
        let waiting = serde_json::json!({"waiting": {"reason": "ContainerCreating"}});
        let running = serde_json::json!({"running": {}});
        let exited = serde_json::json!({"terminated": {"exitCode": 1}});
        assert!(!logs_available(&pod("Pending", waiting.clone(), 0)));
        assert!(logs_available(&pod("Failed", exited.clone(), 0)));
        assert!(logs_available(&pod("Succeeded", exited.clone(), 0)));
        assert!(logs_available(&pod("Pending", exited.clone(), 0)), "init or crash-looping container ran");

        assert!(!follow_target_done(Some(&pod("Running", running.clone(), 2)), "app", Some(2)));
        assert!(follow_target_done(Some(&pod("Running", exited, 2)), "app", Some(2)));
        assert!(follow_target_done(Some(&pod("Running", running.clone(), 3)), "app", Some(2)), "restarted");
        assert!(follow_target_done(None, "app", Some(2)), "pod deleted");
        assert!(!follow_target_done(Some(&pod("Pending", waiting, 0)), "other", None));
        assert_eq!(without_query_key("container=a&follow=true&tailLines=1", "follow"), "container=a&tailLines=1");
    }

    #[test]
    fn remember_output_pod_logs_and_request_labels() {
        let root = std::env::temp_dir().join(format!(
            "k8s-api-podlogs-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let log_path = root.join("default").join("cov-web").join("log");
        std::fs::create_dir_all(log_path.parent().unwrap()).unwrap();
        std::fs::write(&log_path, b"from-file\n").unwrap();

        let service = test_service(Some(root.clone()));
        remember_output(
            &service,
            "default",
            "cov-web",
            &exec::ExecOutput {
                stdout: b"out".to_vec(),
                stderr: b"err".to_vec(),
                message: String::new(),
                code: 0,
                resize: String::new(),
            },
        );
        let logs = pod_log_bytes(&service, "default", "cov-web", &log_options(""));
        assert!(logs.windows(9).any(|w| w == b"from-file"));
        assert!(logs.windows(3).any(|w| w == b"out"));
        assert!(logs.windows(3).any(|w| w == b"err"));

        assert_eq!(
            request_user_label(Some(&User {
                username: "cert-user".into(),
                groups: vec![],
            }), None, &service),
            "cert-user"
        );
        let sa_token = service.sa_signer.as_ref().unwrap().mint("ns", "sa");
        assert_eq!(
            request_user_label(None, Some(&format!("Bearer {sa_token}")), &service),
            "system:serviceaccount:ns:sa"
        );
        assert_eq!(
            request_user_label(None, Some("Bearer bad-token"), &service),
            "invalid-token"
        );
        assert_eq!(request_user_label(None, None, &service), "anonymous");

        // Secret-backed SA token lookup.
        let token = "cov-sa-token-bytes";
        let encoded = base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            token.as_bytes(),
        );
        let secret = format!(
            r#"{{"metadata":{{"name":"cov-sa-secret","namespace":"default","annotations":{{"kubernetes.io/service-account.name":"cov-bob"}}}},"type":"kubernetes.io/service-account-token","data":{{"token":"{encoded}"}}}}"#
        );
        let (code, _) = service.store.handle(
            "PUT",
            "/api/v1/namespaces/default/secrets/cov-sa-secret",
            secret.as_bytes(),
        );
        assert_eq!(code, 201);
        let user = service_account_user(&service, token).unwrap();
        assert_eq!(user.username, "system:serviceaccount:default:cov-bob");

        let saw_true = (0..250).any(|_| should_log_access("GET"));
        assert!(saw_true);

        let _ = std::fs::remove_dir_all(&root);
    }
}
