//! Process-wide pool of HTTP/3 connections for unary API requests.
//!
//! A QUIC + mTLS handshake costs several milliseconds and a round of ECDHE and
//! signature checks on both ends; a request on an open connection is one
//! stream. Connections are keyed by server and client identity, live on a
//! dedicated runtime so they outlive the caller's runtime, and are dropped
//! from the pool as soon as QUIC reports them closed.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::{Buf, Bytes};
use h3_quinn::quinn::{self, crypto::rustls::QuicClientConfig};

use crate::ApiError;

type SendRequest = h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>;

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    addr: SocketAddr,
    server_name: String,
    identity: u64,
}

#[derive(Clone)]
struct Pooled {
    connection: quinn::Connection,
    send: SendRequest,
}

/// Connect attempts for one key are serialized so a burst of callers on a
/// cold pool shares one handshake instead of racing N of them.
type Slot = Arc<tokio::sync::Mutex<Option<Pooled>>>;

fn pool() -> &'static Mutex<HashMap<Key, Slot>> {
    static POOL: OnceLock<Mutex<HashMap<Key, Slot>>> = OnceLock::new();
    POOL.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(crate) fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("k8s-h3-client")
            .enable_all()
            .build()
            .expect("HTTP/3 client runtime")
    })
}

fn transport() -> quinn::TransportConfig {
    let mut transport = quinn::TransportConfig::default();
    transport.keep_alive_interval(Some(Duration::from_secs(10)));
    // Finite, unlike the per-request path: a pooled connection to a server
    // that vanished must fail and be replaced, not hang every later request.
    transport.max_idle_timeout(Some(
        Duration::from_secs(30).try_into().expect("30s fits IdleTimeout"),
    ));
    transport.stream_receive_window(quinn::VarInt::from_u32(8 * 1024 * 1024));
    transport
}

pub(crate) struct Identity<'a> {
    pub addr: SocketAddr,
    pub server_name: &'a str,
    pub ca_pem: &'a str,
    pub cert_pem: &'a str,
    pub key_pem: &'a str,
}

impl Identity<'_> {
    fn key(&self) -> Key {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        self.ca_pem.hash(&mut hasher);
        self.cert_pem.hash(&mut hasher);
        self.key_pem.hash(&mut hasher);
        Key {
            addr: self.addr,
            server_name: self.server_name.to_string(),
            identity: hasher.finish(),
        }
    }
}

async fn connect(
    addr: SocketAddr,
    server_name: &str,
    tls: rustls::ClientConfig,
) -> Result<Pooled, ApiError> {
    let bind: SocketAddr = if addr.is_ipv6() {
        "[::]:0".parse().expect("unspecified v6")
    } else {
        "0.0.0.0:0".parse().expect("unspecified v4")
    };
    let mut endpoint =
        quinn::Endpoint::client(bind).map_err(|err| ApiError::Unreachable(err.to_string()))?;
    let crypto = QuicClientConfig::try_from(tls).map_err(ApiError::message)?;
    let mut config = quinn::ClientConfig::new(Arc::new(crypto));
    config.transport_config(Arc::new(transport()));
    endpoint.set_default_client_config(config);
    let connection = endpoint
        .connect(addr, server_name)
        .map_err(|err| ApiError::Unreachable(err.to_string()))?
        .await
        .map_err(|err| ApiError::Unreachable(err.to_string()))?;
    let (mut driver, send) = h3::client::new(h3_quinn::Connection::new(connection.clone()))
        .await
        .map_err(ApiError::message)?;
    tokio::spawn(async move {
        let _ = futures::future::poll_fn(|cx| driver.poll_close(cx)).await;
        drop(endpoint);
    });
    Ok(Pooled { connection, send })
}

async fn checkout(
    identity: &Identity<'_>,
    tls: impl FnOnce() -> Result<rustls::ClientConfig, ApiError>,
) -> Result<Pooled, ApiError> {
    let slot = pool()
        .lock()
        .expect("h3 pool lock")
        .entry(identity.key())
        .or_default()
        .clone();
    let mut guard = slot.lock().await;
    if let Some(pooled) = guard.as_ref() {
        if pooled.connection.close_reason().is_none() {
            return Ok(pooled.clone());
        }
    }
    let pooled = connect(identity.addr, identity.server_name, tls()?).await?;
    *guard = Some(pooled.clone());
    Ok(pooled)
}

async fn evict(identity: &Identity<'_>, stale: &quinn::Connection) {
    let slot = pool().lock().expect("h3 pool lock").get(&identity.key()).cloned();
    if let Some(slot) = slot {
        let mut guard = slot.lock().await;
        if guard.as_ref().is_some_and(|p| p.connection.stable_id() == stale.stable_id()) {
            *guard = None;
        }
    }
}

enum Failure {
    /// The stream never opened, so the server did not see the request.
    BeforeSend(ApiError),
    After(ApiError),
}

async fn send_once(
    mut send: SendRequest,
    server_name: &str,
    method: &str,
    path: &str,
    body: &Bytes,
    headers: &[(String, String)],
) -> Result<(u16, Vec<u8>), Failure> {
    let mut builder = http::Request::builder()
        .method(method)
        .uri(format!("https://{server_name}{path}"));
    let mut has_type = false;
    for (name, value) in headers {
        if name.eq_ignore_ascii_case("content-type") {
            has_type = true;
        }
        builder = builder.header(name, value);
    }
    if !body.is_empty() && !has_type {
        builder = builder.header("content-type", "application/json");
    }
    let request = builder
        .body(())
        .map_err(|err| Failure::After(ApiError::message(err)))?;
    let mut stream = send
        .send_request(request)
        .await
        .map_err(|err| Failure::BeforeSend(ApiError::message(err)))?;
    let after = |err: h3::error::StreamError| Failure::After(ApiError::message(err));
    if !body.is_empty() {
        stream.send_data(body.clone()).await.map_err(after)?;
    }
    stream.finish().await.map_err(after)?;
    let response = stream.recv_response().await.map_err(after)?;
    let status = response.status().as_u16();
    let mut payload = Vec::new();
    while let Some(mut chunk) = stream.recv_data().await.map_err(after)? {
        payload.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
    }
    Ok((status, payload))
}

/// One request on a pooled connection. A request that failed before its
/// stream opened (closed or exhausted connection) is retried once on a fresh
/// connection; anything later is returned, since the server may have acted.
pub(crate) async fn round_trip(
    identity: Identity<'_>,
    tls: impl Fn() -> Result<rustls::ClientConfig, ApiError>,
    method: &str,
    path: &str,
    body: &[u8],
    headers: &[(String, String)],
) -> Result<(u16, Vec<u8>), ApiError> {
    let body = Bytes::copy_from_slice(body);
    let mut last = None;
    for _ in 0..2 {
        let pooled = checkout(&identity, &tls).await?;
        match send_once(pooled.send.clone(), identity.server_name, method, path, &body, headers).await {
            Ok(done) => return Ok(done),
            Err(Failure::BeforeSend(err)) => {
                evict(&identity, &pooled.connection).await;
                last = Some(err);
            }
            Err(Failure::After(err)) => {
                if pooled.connection.close_reason().is_some() {
                    evict(&identity, &pooled.connection).await;
                }
                return Err(err);
            }
        }
    }
    Err(last.unwrap_or_else(|| ApiError::message("HTTP/3 request failed")))
}

#[cfg(test)]
pub(crate) fn pooled_connections() -> usize {
    let slots: Vec<Slot> = pool().lock().expect("h3 pool lock").values().cloned().collect();
    slots
        .iter()
        .filter(|slot| {
            slot.try_lock()
                .map(|g| g.as_ref().is_some_and(|p| p.connection.close_reason().is_none()))
                .unwrap_or(true)
        })
        .count()
}
