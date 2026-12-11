use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use bytes::Bytes;
use h3::server::RequestResolver;
use h3_quinn::quinn::{self, crypto::rustls::QuicServerConfig};
use rustls::pki_types::CertificateDer;
use tokio::sync::watch;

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
        let store = match etcd_dir {
            Some(dir) => Store::open(&dir),
            None => Store::ephemeral(),
        };
        let store = match store {
            Ok(store) => store,
            Err(err) => {
                let _ = ready_tx.send(Err(err));
                return;
            }
        };
        crate::authz::seed_bootstrap_roles(&store);
        let etcd_addr = store.etcd_addr();
        let _ = ready_tx.send(Ok((addr, etcd_addr)));
        runtime.block_on(accept_loop(
            endpoint,
            shutdown_rx,
            Arc::new(Service {
                store,
                role,
                logs: Mutex::new(HashMap::new()),
                exec_sessions: Mutex::new(HashMap::new()),
                next_exec: AtomicU64::new(1),
                pod_dir,
                ca_pem,
                ca_key_pem,
                shutdown: shutdown_for_service,
            }),
        ));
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

fn bind(config: ServerConfig) -> impl std::future::Future<Output = Result<quinn::Endpoint, ApiError>> {
    async move {
        install_crypto();
        let mut roots = rustls::RootCertStore::empty();
        for cert in load_certs(&config.client_ca_pem)? {
            roots.add(cert).map_err(ApiError::message)?;
        }
        let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
            .allow_unauthenticated()
            .build()
            .map_err(ApiError::message)?;
        let mut tls = rustls::ServerConfig::builder()
            .with_client_cert_verifier(verifier)
            .with_single_cert(load_certs(&config.cert_pem)?, load_key(&config.key_pem)?)
            .map_err(ApiError::message)?;
        tls.alpn_protocols = vec![b"h3".to_vec()];
        let server = quinn::ServerConfig::with_crypto(Arc::new(
            QuicServerConfig::try_from(tls).map_err(ApiError::message)?,
        ));
        quinn::Endpoint::server(server, config.bind).map_err(ApiError::message)
    }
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
                    break;
                }
            }
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else { break };
                let service = service.clone();
                tokio::spawn(async move {
                if let Ok(connection) = incoming.await {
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
    let mut h3_conn = h3::server::Connection::new(h3_quinn::Connection::new(connection))
        .await
        .map_err(ApiError::message)?;
    while let Ok(Some(resolver)) = h3_conn.accept().await {
        let service = service.clone();
        let user = user.clone();
        tokio::spawn(async move {
            let _ = handle_resolver(service, resolver, user).await;
        });
    }
    Ok(())
}

async fn handle_resolver<C>(
    service: Arc<Service>,
    resolver: RequestResolver<C, Bytes>,
    cert_user: Option<User>,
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
    let authorization = request
        .headers()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if method == "POST" && path == "/api/v1/bootstrap/kubelet" {
        let (status, payload) = bootstrap_kubelet(&service, authorization.as_deref(), &body);
        return send_bytes::<C>(&mut stream, status, "application/json", &payload).await;
    }
    if method == "GET" && path == "/api/v1/bootstrap/certs" {
        let (status, payload) = bootstrap_certs(&service, authorization.as_deref());
        return send_bytes::<C>(&mut stream, status, "application/json", &payload).await;
    }
    let user = if cert_user.is_some() {
        cert_user
    } else if let Some(token) = bearer(authorization.as_deref()) {
        match service_account_user(&service, token) {
            Some(user) => Some(user),
            None if public_request(&method, &path) => None,
            None => {
                return send_bytes::<C>(
                    &mut stream,
                    401,
                    "text/plain",
                    b"invalid bearer token\n",
                )
                .await;
            }
        }
    } else {
        None
    };
    if user.is_none() && !public_request(&method, &path) {
        return send_bytes::<C>(&mut stream, 401, "text/plain", b"client certificate required\n").await;
    }
    if (method == "POST" || method == "GET")
        && path == "/apis/authentication.k8s.io/v1/selfsubjectreviews"
    {
        let Some(user) = user else {
            return send_bytes::<C>(&mut stream, 401, "text/plain", b"client certificate required\n").await;
        };
        return send_bytes::<C>(
            &mut stream,
            200,
            "application/json",
            &self_subject_review(&user),
        )
        .await;
    }
    if let Some(user) = &user {
        if let Err(body) = crate::authz::authorize(
            &service.store,
            &user.username,
            &user.groups,
            &method,
            &path,
            &query,
            &body,
        ) {
            return send_bytes::<C>(&mut stream, 403, "application/json", &body).await;
        }
    }
    if method == "GET" && exec::pod_action(&path).is_none() && watch_requested(&query) {
        let node = user.as_ref().and_then(|user| {
            crate::authz::node_identity(&user.username, &user.groups).map(str::to_string)
        });
        return serve_watch::<C>(service, stream, &path, node).await;
    }
    let protocol = request
        .headers()
        .get(PROTOCOL_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let (status, content_type, payload) = if exec::pod_action(&path).is_some() {
        handle_pod(&service, &method, &path, &query, protocol.as_deref(), &body).await
    } else {
        let (status, mut payload) = service.store.handle(&method, &path, &body);
        if status == 200 {
            if let Some(user) = &user {
                if let Some(node) = crate::authz::node_identity(&user.username, &user.groups) {
                    payload = crate::authz::limit_node_view(&payload, node);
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
    let response = http::Response::builder()
        .status(status)
        .header("content-type", content_type)
        .body(())
        .map_err(ApiError::message)?;
    stream.send_response(response).await.map_err(ApiError::message)?;
    stream
        .send_data(Bytes::from(payload))
        .await
        .map_err(ApiError::message)?;
    stream.finish().await.map_err(ApiError::message)?;
    Ok(())
}

fn public_request(method: &str, path: &str) -> bool {
    (method == "GET" && path == "/api/v1/namespaces/kube-public/configmaps/cluster-info")
        || (method == "POST" && path == "/api/v1/bootstrap/kubelet")
        || (method == "GET" && path == "/api/v1/bootstrap/certs")
}

#[derive(Clone, Debug)]
struct User {
    username: String,
    groups: Vec<String>,
}

fn cert_user(connection: &quinn::Connection) -> Option<User> {
    let identity = connection.peer_identity()?;
    let certs = identity.downcast_ref::<Vec<CertificateDer<'static>>>()?;
    let der = certs.first()?;
    let (_, cert) = x509_parser::parse_x509_certificate(der.as_ref()).ok()?;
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

fn service_account_user(service: &Service, token: &str) -> Option<User> {
    let (status, body) = service.store.handle("GET", "/api/v1/secrets", b"");
    if status != 200 {
        return None;
    }
    let list: serde_json::Value = serde_json::from_slice(&body).ok()?;
    for item in list["items"].as_array()? {
        if item["type"].as_str() != Some("kubernetes.io/service-account-token") {
            continue;
        }
        let encoded = item["data"]["token"].as_str()?;
        let stored = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded).ok()?;
        if stored != token.as_bytes() {
            continue;
        }
        let namespace = item["metadata"]["namespace"].as_str().unwrap_or("default");
        let name = item["metadata"]["annotations"]["kubernetes.io/service-account.name"].as_str()?;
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
        issue_kubelet_serving(&service.ca_pem, ca_key),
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

async fn serve_watch<C>(
    service: Arc<Service>,
    mut stream: h3::server::RequestStream<C::BidiStream, Bytes>,
    path: &str,
    node: Option<String>,
) -> Result<(), ApiError>
where
    C: h3::quic::Connection<Bytes>,
{
    let mut shutdown = service.shutdown.clone();
    let opened = service.store.open_watch(path);
    let (items, mut events) = match opened {
        Ok(opened) => opened,
        Err((status, payload)) => {
            let response = http::Response::builder()
                .status(status)
                .header("content-type", "application/json")
                .body(())
                .map_err(ApiError::message)?;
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
    for object in items {
        if node.as_deref().is_some_and(|name| !crate::authz::node_sees(&object, name)) {
            continue;
        }
        let line = crate::store::Change {
            action: "ADDED",
            object,
        }
        .line();
        if stream.send_data(Bytes::from(line)).await.is_err() {
            return Ok(());
        }
    }
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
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
                if stream.send_data(Bytes::from(event.line())).await.is_err() {
                    return Ok(());
                }
            }
        }
    }
    let _ = stream.finish().await;
    Ok(())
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
        ExecRole::Proxy {
            ca_pem,
            client_cert_pem,
            client_key_pem,
        } => {
            let pod_path = format!("/api/v1/namespaces/{namespace}/pods/{name}");
            let (status, pod) = service.store.handle("GET", &pod_path, b"");
            if status == 404 {
                return (404, "application/json", pod);
            }
            let pod: serde_json::Value = match serde_json::from_slice(&pod) {
                Ok(pod) => pod,
                Err(err) => return (500, "text/plain", err.to_string().into_bytes()),
            };
            if pod["status"]["phase"].as_str() != Some("Running") {
                return (409, "text/plain", b"pod is not running\n".to_vec());
            }
            let Some(node_name) = pod["spec"]["nodeName"].as_str() else {
                return (409, "text/plain", b"pod is not scheduled\n".to_vec());
            };
            let (status, node) = service.store.handle("GET", &format!("/api/v1/nodes/{node_name}"), b"");
            if status != 200 {
                return (status, "application/json", node);
            }
            let node: serde_json::Value = match serde_json::from_slice(&node) {
                Ok(node) => node,
                Err(err) => return (500, "text/plain", err.to_string().into_bytes()),
            };
            let Some(addr) = kubelet_addr(&node) else {
                return (503, "text/plain", b"node has no kubelet endpoint\n".to_vec());
            };
            let client = Client {
                addr,
                server_name: "localhost".into(),
                ca_pem: ca_pem.clone(),
                cert_pem: client_cert_pem.clone(),
                key_pem: client_key_pem.clone(),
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
            match client.exchange(method, &forwarded, stdin, &headers).await {
                Ok((status, body)) => (status, content, body),
                Err(err) => (502, "text/plain", format!("kubelet: {err}\n").into_bytes()),
            }
        }
    }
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
            (200, "text/plain", pod_log_bytes(service, namespace, name))
        }
        exec::PodAction::PortForward => {
            if method != "POST" {
                return (405, "text/plain", b"portforward requires POST\n".to_vec());
            }
            let Some(port) = exec::query_port(query) else {
                return (400, "text/plain", b"portforward requires port=\n".to_vec());
            };
            let stdin = stdin.to_vec();
            match tokio::task::spawn_blocking(move || exec::forward_tcp(port, &stdin)).await {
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
        service
            .exec_sessions
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .insert(id, Arc::new(exec::ChannelSession::new(command)));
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
            if !session.accept_stdin() {
                return (409, "text/plain", b"stdin was already sent\n".to_vec());
            }
            let output = if session.command().is_empty() {
                exec::ExecOutput {
                    stdout: pod_log_bytes(service, namespace, name),
                    stderr: Vec::new(),
                    message: String::new(),
                    code: 0,
                    resize: String::new(),
                }
            } else {
                let command = session.command().to_vec();
                let body = stdin.to_vec();
                match tokio::task::spawn_blocking(move || exec::capture_output(&command, &body)).await {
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

fn pod_log_bytes(service: &Service, namespace: &str, name: &str) -> Vec<u8> {
    let mut body = Vec::new();
    if let Some(dir) = &service.pod_dir {
        if let Ok(file) = std::fs::read(dir.join(namespace).join(name).join("log")) {
            body.extend(file);
        }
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
    let ip = node["status"]["addresses"]
        .as_array()
        .and_then(|addresses| {
            addresses.iter().find_map(|address| {
                if address["type"] == "InternalIP" {
                    address["address"].as_str()
                } else {
                    None
                }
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
        _ => issue_kubelet_serving(&ca, &read("pki/ca.key")?)?,
    };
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

fn issue_kubelet_serving(ca_pem: &str, ca_key_pem: &str) -> Result<(String, String), ApiError> {
    use rcgen::{CertificateParams, DnType, ExtendedKeyUsagePurpose, KeyPair, SanType};
    let ca_key = KeyPair::from_pem(ca_key_pem).map_err(ApiError::message)?;
    let ca_params = CertificateParams::from_ca_cert_pem(ca_pem).map_err(ApiError::message)?;
    let ca = ca_params.self_signed(&ca_key).map_err(ApiError::message)?;
    let key = KeyPair::generate().map_err(ApiError::message)?;
    let mut params = CertificateParams::default();
    params
        .distinguished_name
        .push(DnType::CommonName, "kubelet");
    params.subject_alt_names = vec![
        SanType::DnsName("localhost".try_into().map_err(ApiError::message)?),
        SanType::IpAddress(std::net::IpAddr::from([127, 0, 0, 1])),
    ];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let cert = params.signed_by(&key, &ca, &ca_key).map_err(ApiError::message)?;
    Ok((cert.pem(), key.serialize_pem()))
}
