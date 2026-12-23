//! The kubelet's own HTTPS endpoints, as upstream serves them on the kubelet
//! port: `/metrics/resource` (what metrics-server scrapes) and
//! `/stats/summary`. Callers are authenticated with a TokenReview (or their
//! client certificate) and authorized with a SubjectAccessReview on
//! `nodes/metrics` or `nodes/stats`, like `--authorization-mode=Webhook`.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::client::{install_crypto, load_certs, load_key};
use crate::{ApiError, Client};

/// Apiserver endpoint that re-issues a kubelet serving certificate for the
/// node's own addresses (caller: the kubelet's `system:node:<name>` cert).
pub(crate) const SERVING_PATH: &str = "/api/v1/bootstrap/kubelet-serving";

const PROMETHEUS_TEXT: &str = "text/plain; version=0.0.4; charset=utf-8";

static ROOT: OnceLock<PathBuf> = OnceLock::new();
static SERVING: OnceLock<Arc<ServingCert>> = OnceLock::new();

/// The kubelet listener's certificate, replaceable while it serves.
#[derive(Debug)]
pub(crate) struct ServingCert(RwLock<Arc<rustls::sign::CertifiedKey>>);

impl rustls::server::ResolvesServerCert for ServingCert {
    fn resolve(&self, _hello: rustls::server::ClientHello<'_>) -> Option<Arc<rustls::sign::CertifiedKey>> {
        Some(self.0.read().unwrap_or_else(|e| e.into_inner()).clone())
    }
}

fn certified_key(cert_pem: &str, key_pem: &str) -> Result<rustls::sign::CertifiedKey, ApiError> {
    install_crypto();
    let key = rustls::crypto::aws_lc_rs::sign::any_supported_type(&load_key(key_pem)?).map_err(ApiError::message)?;
    Ok(rustls::sign::CertifiedKey::new(load_certs(cert_pem)?, key))
}

/// Called once by the kubelet with its kubeadm root and current serving pair.
pub(crate) fn init(root: &Path, cert_pem: &str, key_pem: &str) -> Result<(), ApiError> {
    let _ = ROOT.set(root.to_path_buf());
    let key = Arc::new(certified_key(cert_pem, key_pem)?);
    match SERVING.get() {
        Some(slot) => *slot.0.write().unwrap_or_else(|e| e.into_inner()) = key,
        None => {
            let _ = SERVING.set(Arc::new(ServingCert(RwLock::new(key))));
        }
    }
    Ok(())
}

pub(crate) fn serving_resolver() -> Option<Arc<dyn rustls::server::ResolvesServerCert>> {
    SERVING.get().map(|slot| slot.clone() as Arc<dyn rustls::server::ResolvesServerCert>)
}

/// Make `pki/kubelet-serving.crt` name this node and its IPs (join-time
/// certificates only name `localhost`), and serve the new one without a
/// restart. Control planes sign with the local CA key; workers ask the
/// apiserver. Failures are logged and retried at most once a minute.
pub(crate) fn ensure_serving_cert(root: &Path, client: &Client, node: &str, ips: &[IpAddr]) {
    static LAST_FAILURE: Mutex<Option<Instant>> = Mutex::new(None);
    let crt_path = root.join("pki/kubelet-serving.crt");
    let current = std::fs::read_to_string(&crt_path).unwrap_or_default();
    if covers(&current, node, ips) {
        return;
    }
    {
        let last = LAST_FAILURE.lock().unwrap_or_else(|e| e.into_inner());
        if last.is_some_and(|at| at.elapsed() < Duration::from_secs(60)) {
            return;
        }
    }
    let issued = match std::fs::read_to_string(root.join("pki/ca.key")) {
        Ok(ca_key) => std::fs::read_to_string(root.join("pki/ca.crt"))
            .map_err(ApiError::message)
            .and_then(|ca| crate::server::issue_kubelet_serving(&ca, &ca_key, Some(node), ips)),
        Err(_) => request_serving_cert(client),
    };
    let result = issued.and_then(|(cert, key)| {
        write_file(&root.join("pki/kubelet-serving.key"), &key, 0o600)?;
        write_file(&crt_path, &cert, 0o644)?;
        if let Some(slot) = SERVING.get() {
            *slot.0.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(certified_key(&cert, &key)?);
        }
        Ok(())
    });
    let mut last = LAST_FAILURE.lock().unwrap_or_else(|e| e.into_inner());
    match result {
        Ok(()) => {
            *last = None;
            println!("kubelet serving certificate now names {node} and {}", join_ips(ips));
        }
        Err(err) => {
            *last = Some(Instant::now());
            eprintln!("kubelet: serving certificate: {err}");
        }
    }
}

fn join_ips(ips: &[IpAddr]) -> String {
    ips.iter().map(IpAddr::to_string).collect::<Vec<_>>().join(", ")
}

fn request_serving_cert(client: &Client) -> Result<(String, String), ApiError> {
    let (_, response) = client.post_json(SERVING_PATH, &json!({}))?;
    match (response["cert"].as_str(), response["key"].as_str()) {
        (Some(cert), Some(key)) => Ok((cert.to_string(), key.to_string())),
        _ => Err(ApiError::message("apiserver returned no serving certificate")),
    }
}

fn write_file(path: &Path, text: &str, mode: u32) -> Result<(), ApiError> {
    use std::os::unix::fs::PermissionsExt;
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, text).map_err(|err| ApiError::message(format!("write {}: {err}", tmp.display())))?;
    std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(mode)).map_err(ApiError::message)?;
    std::fs::rename(&tmp, path).map_err(|err| ApiError::message(format!("rename {}: {err}", path.display())))
}

/// Whether the PEM certificate's SANs include `node` and every IP.
fn covers(pem: &str, node: &str, ips: &[IpAddr]) -> bool {
    use x509_parser::extensions::GeneralName;
    let Ok((_, pem)) = x509_parser::pem::parse_x509_pem(pem.as_bytes()) else {
        return false;
    };
    let Ok(cert) = pem.parse_x509() else {
        return false;
    };
    let Ok(Some(san)) = cert.subject_alternative_name() else {
        return false;
    };
    let mut dns = Vec::new();
    let mut addrs = Vec::new();
    for name in &san.value.general_names {
        match name {
            GeneralName::DNSName(name) => dns.push(name.to_string()),
            GeneralName::IPAddress(bytes) => match bytes.len() {
                4 => addrs.push(IpAddr::from(<[u8; 4]>::try_from(*bytes).unwrap_or_default())),
                16 => addrs.push(IpAddr::from(<[u8; 16]>::try_from(*bytes).unwrap_or_default())),
                _ => {}
            },
            _ => {}
        }
    }
    dns.iter().any(|name| name == node) && ips.iter().all(|ip| addrs.contains(ip))
}

/// Serve a kubelet endpoint, or `None` for paths the shared dispatcher owns.
pub(crate) async fn handle(
    method: &str,
    path: &str,
    cert_user: Option<(String, Vec<String>)>,
    token: Option<&str>,
) -> Option<(u16, &'static str, Vec<u8>)> {
    let subresource = match path {
        "/metrics/resource" => "metrics",
        "/stats/summary" => "stats",
        _ => return None,
    };
    let root = ROOT.get()?.clone();
    if method != "GET" {
        return Some((405, "text/plain", b"method not allowed\n".to_vec()));
    }
    let token = token.map(str::to_string);
    let served = tokio::task::spawn_blocking(move || serve(&root, subresource, cert_user, token)).await;
    Some(served.unwrap_or_else(|err| (500, "text/plain", format!("{err}\n").into_bytes())))
}

fn serve(
    root: &Path,
    subresource: &'static str,
    cert_user: Option<(String, Vec<String>)>,
    token: Option<String>,
) -> (u16, &'static str, Vec<u8>) {
    let (client, node) = match api(root) {
        Ok(found) => found,
        Err(err) => return (503, "text/plain", format!("kubelet has no API client: {err}\n").into_bytes()),
    };
    if let Err((status, message)) = authorize(&client, &node, subresource, cert_user, token.as_deref()) {
        return (status, "text/plain", format!("{message}\n").into_bytes());
    }
    let pods = node_pods(&client, &node);
    let samples = crate::cri::container_samples().unwrap_or_default();
    match subresource {
        "metrics" => (200, PROMETHEUS_TEXT, resource_metrics(&pods, &samples, unix_millis()).into_bytes()),
        _ => (200, "application/json", serde_json::to_vec(&summary(&node, &pods, &samples)).unwrap_or_default()),
    }
}

/// The kubelet's apiserver client and node name from `kubelet.conf`.
fn api(root: &Path) -> Result<(Client, String), ApiError> {
    static CACHED: Mutex<Option<(Client, String)>> = Mutex::new(None);
    let mut cached = CACHED.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(found) = cached.as_ref() {
        return Ok(found.clone());
    }
    let path = root.join("kubelet.conf");
    let text = std::fs::read_to_string(&path).map_err(|err| ApiError::message(format!("read {}: {err}", path.display())))?;
    let node = crate::kubeconfig::Kubeconfig::parse(&text)?
        .node_name()
        .ok_or_else(|| ApiError::message("kubelet.conf user is not system:node:<name>"))?;
    let found = (Client::from_kubeconfig_file(&path)?, node);
    *cached = Some(found.clone());
    Ok(found)
}

type Decision = Result<(), (u16, String)>;

/// Upstream webhook authn/authz: allowed answers are cached for a minute,
/// denials for ten seconds.
fn authorize(
    client: &Client,
    node: &str,
    subresource: &str,
    cert_user: Option<(String, Vec<String>)>,
    token: Option<&str>,
) -> Decision {
    static CACHE: OnceLock<Mutex<HashMap<String, (Instant, Decision)>>> = OnceLock::new();
    let key = match (&cert_user, token) {
        (Some((name, groups)), _) => format!("cert|{name}|{}|{subresource}", groups.join(",")),
        (None, Some(token)) => {
            use sha2::Digest;
            format!("token|{:x}|{subresource}", sha2::Sha256::digest(token.as_bytes()))
        }
        (None, None) => return Err((401, "Unauthorized".into())),
    };
    let cache = CACHE.get_or_init(Default::default);
    if let Some((at, decision)) = cache.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
        let ttl = if decision.is_ok() { 60 } else { 10 };
        if at.elapsed() < Duration::from_secs(ttl) {
            return decision.clone();
        }
    }
    let decision = decide(client, node, subresource, cert_user, token);
    let mut cache = cache.lock().unwrap_or_else(|e| e.into_inner());
    if cache.len() > 1024 {
        cache.clear();
    }
    cache.insert(key, (Instant::now(), decision.clone()));
    decision
}

fn decide(
    client: &Client,
    node: &str,
    subresource: &str,
    cert_user: Option<(String, Vec<String>)>,
    token: Option<&str>,
) -> Decision {
    let unavailable = |err: ApiError| (503, format!("kubelet could not reach the apiserver: {err}"));
    let (username, groups) = match (cert_user, token) {
        (Some(user), _) => user,
        (None, Some(token)) => {
            let review = json!({
                "apiVersion": "authentication.k8s.io/v1",
                "kind": "TokenReview",
                "spec": {"token": token},
            });
            let (_, reviewed) = client
                .post_json("/apis/authentication.k8s.io/v1/tokenreviews", &review)
                .map_err(unavailable)?;
            if reviewed["status"]["authenticated"].as_bool() != Some(true) {
                return Err((401, "Unauthorized".into()));
            }
            let user = &reviewed["status"]["user"];
            let groups = user["groups"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|group| group.as_str().map(str::to_string))
                .collect();
            (user["username"].as_str().unwrap_or("").to_string(), groups)
        }
        (None, None) => return Err((401, "Unauthorized".into())),
    };
    let review = json!({
        "apiVersion": "authorization.k8s.io/v1",
        "kind": "SubjectAccessReview",
        "spec": {
            "user": username,
            "groups": groups,
            "resourceAttributes": {"verb": "get", "resource": "nodes", "subresource": subresource, "name": node},
        },
    });
    let (_, reviewed) = client
        .post_json("/apis/authorization.k8s.io/v1/subjectaccessreviews", &review)
        .map_err(unavailable)?;
    if reviewed["status"]["allowed"].as_bool() == Some(true) {
        Ok(())
    } else {
        Err((
            403,
            format!("Forbidden (user={username}, verb=get, resource=nodes, subresource={subresource})"),
        ))
    }
}

fn node_pods(client: &Client, node: &str) -> Vec<Value> {
    client
        .get_json(&format!("/api/v1/pods?fieldSelector=spec.nodeName%3D{node}"))
        .ok()
        .and_then(|list| list["items"].as_array().cloned())
        .unwrap_or_default()
        .into_iter()
        .filter(|pod| pod["spec"]["nodeName"].as_str() == Some(node))
        .collect()
}

/// One CRI container of a pod on this node.
struct PodContainer<'a> {
    namespace: &'a str,
    pod: &'a str,
    uid: &'a str,
    container: &'a str,
    started: Option<u64>,
    sample: &'a crate::cri::ContainerSample,
}

fn pod_containers<'a>(
    pods: &'a [Value],
    samples: &'a HashMap<String, crate::cri::ContainerSample>,
) -> Vec<PodContainer<'a>> {
    let mut out = Vec::new();
    for pod in pods {
        let namespace = pod["metadata"]["namespace"].as_str().unwrap_or("default");
        let name = pod["metadata"]["name"].as_str().unwrap_or("");
        let uid = pod["metadata"]["uid"].as_str().unwrap_or("");
        for (index, container) in pod["spec"]["containers"].as_array().into_iter().flatten().enumerate() {
            let container = container["name"].as_str().unwrap_or("app");
            let runtime_name = crate::cri::app_container_name(namespace, name, index, container);
            let Some(sample) = samples.get(&runtime_name) else {
                continue;
            };
            let started = pod["status"]["containerStatuses"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|status| status["name"].as_str() == Some(container))
                .and_then(|status| status["state"]["running"]["startedAt"].as_str())
                .and_then(crate::kubectl::parse_rfc3339_secs);
            out.push(PodContainer { namespace, pod: name, uid, container, started, sample });
        }
    }
    out
}

fn unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Cumulative busy CPU seconds of the node, from `/proc/stat`.
fn node_cpu_seconds() -> f64 {
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    let ticks = if ticks > 0 { ticks as f64 } else { 100.0 };
    crate::kubelet_sync::sample_proc_stat().map(|(busy, _)| busy as f64 / ticks).unwrap_or(0.0)
}

/// Upstream's `/metrics/resource` series, with millisecond timestamps.
fn resource_metrics(
    pods: &[Value],
    samples: &HashMap<String, crate::cri::ContainerSample>,
    now_ms: u64,
) -> String {
    let containers = pod_containers(pods, samples);
    let at = |sample: &crate::cri::ContainerSample| match sample.timestamp_nanos / 1_000_000 {
        0 => now_ms,
        ms => ms,
    };
    let labels = |c: &PodContainer| format!(r#"container="{}",namespace="{}",pod="{}""#, c.container, c.namespace, c.pod);
    let section = |name: &str, kind: &str, help: &str, text: &mut String| {
        let _ = writeln!(text, "# HELP {name} [STABLE] {help}\n# TYPE {name} {kind}");
    };
    let mut text = String::new();
    section("container_cpu_usage_seconds_total", "counter", "Cumulative cpu time consumed by the container in core-seconds", &mut text);
    for c in &containers {
        let _ = writeln!(text, "container_cpu_usage_seconds_total{{{}}} {} {}", labels(c), c.sample.cpu_core_nanos as f64 / 1e9, at(c.sample));
    }
    section("container_memory_working_set_bytes", "gauge", "Current working set of the container in bytes", &mut text);
    for c in &containers {
        let _ = writeln!(text, "container_memory_working_set_bytes{{{}}} {} {}", labels(c), c.sample.working_set_bytes, at(c.sample));
    }
    section("container_start_time_seconds", "gauge", "Start time of the container since unix epoch in seconds", &mut text);
    for c in &containers {
        if let Some(started) = c.started {
            let _ = writeln!(text, "container_start_time_seconds{{{}}} {started} {}", labels(c), at(c.sample));
        }
    }
    let (working_set_ki, _) = crate::kubelet_sync::host_memory_ki();
    section("node_cpu_usage_seconds_total", "counter", "Cumulative cpu time consumed by the node in core-seconds", &mut text);
    let _ = writeln!(text, "node_cpu_usage_seconds_total {} {now_ms}", node_cpu_seconds());
    section("node_memory_working_set_bytes", "gauge", "Current working set of the node in bytes", &mut text);
    let _ = writeln!(text, "node_memory_working_set_bytes {} {now_ms}", working_set_ki * 1024);
    let mut pod_totals: Vec<((&str, &str), (u64, u64, u64))> = Vec::new();
    for c in &containers {
        let key = (c.namespace, c.pod);
        let stamp = at(c.sample);
        match pod_totals.iter_mut().find(|(k, _)| *k == key) {
            Some((_, (cpu, mem, ts))) => {
                *cpu += c.sample.cpu_core_nanos;
                *mem += c.sample.working_set_bytes;
                *ts = (*ts).max(stamp);
            }
            None => pod_totals.push((key, (c.sample.cpu_core_nanos, c.sample.working_set_bytes, stamp))),
        }
    }
    section("pod_cpu_usage_seconds_total", "counter", "Cumulative cpu time consumed by the pod in core-seconds", &mut text);
    for ((namespace, pod), (cpu, _, ts)) in &pod_totals {
        let _ = writeln!(text, r#"pod_cpu_usage_seconds_total{{namespace="{namespace}",pod="{pod}"}} {} {ts}"#, *cpu as f64 / 1e9);
    }
    section("pod_memory_working_set_bytes", "gauge", "Current working set of the pod in bytes", &mut text);
    for ((namespace, pod), (_, mem, ts)) in &pod_totals {
        let _ = writeln!(text, r#"pod_memory_working_set_bytes{{namespace="{namespace}",pod="{pod}"}} {mem} {ts}"#);
    }
    section("resource_scrape_error", "gauge", "1 if there was an error while getting container metrics, 0 otherwise", &mut text);
    let _ = writeln!(text, "resource_scrape_error {}", u8::from(samples.is_empty() && !pods.is_empty()));
    text
}

/// Upstream `/stats/summary` with the fields metrics consumers read.
fn summary(node: &str, pods: &[Value], samples: &HashMap<String, crate::cri::ContainerSample>) -> Value {
    let now = crate::store::now_rfc3339();
    let (working_set_ki, available_ki) = crate::kubelet_sync::host_memory_ki();
    let (fs_capacity, fs_used, fs_available) = crate::kubelet_sync::node_fs_bytes().unwrap_or_default();
    let cpu_seconds = node_cpu_seconds();
    let mut by_pod: Vec<(&str, &str, &str, Vec<Value>, u64, u64, u64)> = Vec::new();
    for c in pod_containers(pods, samples) {
        let container = json!({
            "name": c.container,
            "startTime": c.started.map(|s| crate::store::unix_secs_rfc3339(s as i64)),
            "cpu": {"time": now, "usageNanoCores": c.sample.cpu_nano_cores, "usageCoreNanoSeconds": c.sample.cpu_core_nanos},
            "memory": {"time": now, "workingSetBytes": c.sample.working_set_bytes},
        });
        match by_pod.iter_mut().find(|entry| entry.0 == c.namespace && entry.1 == c.pod) {
            Some(entry) => {
                entry.3.push(container);
                entry.4 += c.sample.cpu_nano_cores;
                entry.5 += c.sample.cpu_core_nanos;
                entry.6 += c.sample.working_set_bytes;
            }
            None => by_pod.push((
                c.namespace,
                c.pod,
                c.uid,
                vec![container],
                c.sample.cpu_nano_cores,
                c.sample.cpu_core_nanos,
                c.sample.working_set_bytes,
            )),
        }
    }
    let pods: Vec<Value> = by_pod
        .into_iter()
        .map(|(namespace, name, uid, containers, nano_cores, core_nanos, working_set)| {
            json!({
                "podRef": {"name": name, "namespace": namespace, "uid": uid},
                "containers": containers,
                "cpu": {"time": now, "usageNanoCores": nano_cores, "usageCoreNanoSeconds": core_nanos},
                "memory": {"time": now, "workingSetBytes": working_set},
            })
        })
        .collect();
    json!({
        "node": {
            "nodeName": node,
            "cpu": {
                "time": now,
                "usageNanoCores": crate::kubelet_sync::detect_cpu_nano(),
                "usageCoreNanoSeconds": (cpu_seconds * 1e9) as u64,
            },
            "memory": {
                "time": now,
                "availableBytes": available_ki * 1024,
                "usageBytes": working_set_ki * 1024,
                "workingSetBytes": working_set_ki * 1024,
            },
            "fs": {"time": now, "availableBytes": fs_available, "capacityBytes": fs_capacity, "usedBytes": fs_used},
        },
        "pods": pods,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cri::ContainerSample;

    fn sample(cpu_core_nanos: u64, working_set_bytes: u64) -> ContainerSample {
        ContainerSample { cpu_core_nanos, cpu_nano_cores: 5, working_set_bytes, timestamp_nanos: 1_700_000_000_123_000_000 }
    }

    fn pods() -> Vec<Value> {
        vec![json!({
            "metadata": {"namespace": "apps", "name": "web-0", "uid": "u1"},
            "spec": {"nodeName": "wk-1", "containers": [{"name": "app"}, {"name": "sidecar"}]},
            "status": {"containerStatuses": [
                {"name": "app", "state": {"running": {"startedAt": "2026-12-23T10:00:00Z"}}}
            ]}
        })]
    }

    #[test]
    fn resource_metrics_follow_upstream_series() {
        let samples = HashMap::from([
            ("k8s-apps-web-0".to_string(), sample(2_500_000_000, 1024)),
            ("k8s-apps-web-0-sidecar".to_string(), sample(500_000_000, 512)),
        ]);
        let text = resource_metrics(&pods(), &samples, 42);
        assert!(text.contains("# TYPE container_cpu_usage_seconds_total counter\n"));
        assert!(text.contains(r#"container_cpu_usage_seconds_total{container="app",namespace="apps",pod="web-0"} 2.5 1700000000123"#));
        assert!(text.contains(r#"container_memory_working_set_bytes{container="sidecar",namespace="apps",pod="web-0"} 512 1700000000123"#));
        assert!(text.contains(r#"container_start_time_seconds{container="app",namespace="apps",pod="web-0"} 1798020000 "#));
        assert!(!text.contains(r#"container_start_time_seconds{container="sidecar""#));
        assert!(text.contains(r#"pod_cpu_usage_seconds_total{namespace="apps",pod="web-0"} 3 1700000000123"#));
        assert!(text.contains(r#"pod_memory_working_set_bytes{namespace="apps",pod="web-0"} 1536 "#));
        assert!(text.contains("\nnode_cpu_usage_seconds_total "));
        assert!(text.contains("\nnode_memory_working_set_bytes "));
        assert!(text.contains("\nresource_scrape_error 0\n"));
    }

    #[test]
    fn summary_groups_containers_by_pod() {
        let samples = HashMap::from([
            ("k8s-apps-web-0".to_string(), sample(2_000, 1024)),
            ("k8s-apps-web-0-sidecar".to_string(), sample(1_000, 512)),
        ]);
        let out = summary("wk-1", &pods(), &samples);
        assert_eq!(out["node"]["nodeName"], "wk-1");
        let pod = &out["pods"][0];
        assert_eq!(pod["podRef"], json!({"name": "web-0", "namespace": "apps", "uid": "u1"}));
        assert_eq!(pod["containers"].as_array().unwrap().len(), 2);
        assert_eq!(pod["cpu"]["usageCoreNanoSeconds"], 3_000);
        assert_eq!(pod["memory"]["workingSetBytes"], 1536);
        assert_eq!(pod["containers"][0]["startTime"], "2026-12-23T10:00:00Z");
    }

    #[test]
    fn serving_cert_coverage_checks_name_and_ips() {
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca = rcgen::CertificateParams::default();
        ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_pem = ca.self_signed(&ca_key).unwrap().pem();
        let ip: IpAddr = "10.1.1.5".parse().unwrap();
        let other: IpAddr = "10.1.1.6".parse().unwrap();
        let (old, _) = crate::server::issue_kubelet_serving(&ca_pem, &ca_key.serialize_pem(), None, &[]).unwrap();
        assert!(!covers(&old, "wk-1", &[ip]));
        let (cert, _) =
            crate::server::issue_kubelet_serving(&ca_pem, &ca_key.serialize_pem(), Some("wk-1"), &[ip]).unwrap();
        assert!(covers(&cert, "wk-1", &[ip]));
        assert!(!covers(&cert, "wk-2", &[ip]));
        assert!(!covers(&cert, "wk-1", &[ip, other]));
        assert!(covers(&cert, "localhost", &["127.0.0.1".parse().unwrap()]));
    }
}
