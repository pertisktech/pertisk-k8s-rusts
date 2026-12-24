use std::path::Path;

use serde_json::{json, Value};

use crate::store::object_path;
use crate::Client;
use crate::ApiError;

/// GOARCH spelling used by `kubernetes.io/arch` and `nodeInfo.architecture`
/// (charts select on `amd64`/`arm64`, not Rust's `x86_64`/`aarch64`).
fn go_arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        "x86" => "386",
        "powerpc64" => "ppc64le",
        "s390x" => "s390x",
        "riscv64" => "riscv64",
        other => other,
    }
}

const DEFAULT_MAX_PODS: u32 = 110;

/// Node annotation with this node's container usage, `{"<runtime name>":
/// [cpu nanocores, working set bytes]}`, served as `metrics.k8s.io` PodMetrics.
pub(crate) const CONTAINER_USAGE: &str = "metrics.pertisk.io/containers";
/// Unix seconds of [`CONTAINER_USAGE`]; older samples are not served.
pub(crate) const CONTAINER_USAGE_AT: &str = "metrics.pertisk.io/containers-at";

pub(crate) fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

static MAX_PODS_FLAG: std::sync::OnceLock<u32> = std::sync::OnceLock::new();

/// `kubelet --max-pods`; takes precedence over `maxPods` in `<root>/kubelet.yaml`.
pub fn set_max_pods(max_pods: u32) {
    let _ = MAX_PODS_FLAG.set(max_pods);
}

fn max_pods(root: &Path) -> u32 {
    if let Some(n) = MAX_PODS_FLAG.get() {
        return *n;
    }
    std::fs::read_to_string(root.join("kubelet.yaml"))
        .ok()
        .and_then(|text| config_max_pods(&text))
        .unwrap_or(DEFAULT_MAX_PODS)
}

/// Top-level `maxPods:` of a KubeletConfiguration document.
fn config_max_pods(text: &str) -> Option<u32> {
    text.lines()
        .find_map(|line| line.strip_prefix("maxPods:"))
        .and_then(|v| v.trim().trim_matches('"').parse::<u32>().ok())
        .filter(|n| *n > 0)
}

/// Register this node and publish the static pod manifests under `root/manifests`.
pub fn sync_once(root: &Path) -> Result<String, ApiError> {
    sync_inner(root, None)
}

pub fn sync_once_serving(root: &Path, kubelet_port: u16) -> Result<String, ApiError> {
    sync_inner(root, Some(kubelet_port))
}

fn sync_inner(root: &Path, kubelet_port: Option<u16>) -> Result<String, ApiError> {
    let kubeconfig = root.join("kubelet.conf");
    let client = Client::from_kubeconfig_file(&kubeconfig)?;
    let config = crate::kubeconfig::Kubeconfig::parse(&std::fs::read_to_string(&kubeconfig).map_err(|err| {
        ApiError::message(format!("read {}: {err}", kubeconfig.display()))
    })?)?;
    let node_name = config
        .node_name()
        .ok_or_else(|| ApiError::message("kubelet.conf user is not system:node:<name>"))?;
    let host_usage = host_component_usage(root, &node_name);
    let (node, ips) = upsert_node(&client, &node_name, kubelet_port, max_pods(root), host_usage)?;
    if kubelet_port.is_some() {
        crate::kubelet_node::ensure_serving_cert(root, &client, &node_name, &ips);
    }
    let pods = publish_static_pods(&client, root, &node_name)?;
    let running = crate::reconcile::mark_pods_running(&client, &node_name)?;
    let processes = crate::runtime::supervise(&root.join("pods"), &node_name, &client)?;
    Ok(format!(
        "node {node} registered; static pods: {}; {running} pods reported Running; processes: {}",
        if pods.is_empty() { "none".into() } else { pods.join(", ") },
        if processes.is_empty() { "none".into() } else { processes.join(", ") }
    ))
}

/// Returns the node name and the InternalIPs it published.
fn upsert_node(
    client: &Client,
    name: &str,
    kubelet_port: Option<u16>,
    max_pods: u32,
    host_usage: serde_json::Map<String, Value>,
) -> Result<(String, Vec<std::net::IpAddr>), ApiError> {
    let path = format!("/api/v1/nodes/{name}");
    let mut node = match client.get_json(&path) {
        Ok(node) => node,
        Err(ApiError::Status { code: 404, .. }) => json!({
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": name}
        }),
        Err(err) => return Err(err),
    };
    let labels = node["metadata"]["labels"]
        .as_object()
        .cloned()
        .unwrap_or_default();
    let mut labels = serde_json::Value::Object(labels);
    if labels.get("kubernetes.io/hostname").is_none() {
        labels["kubernetes.io/hostname"] = json!(name);
    }
    if labels.get("kubernetes.io/os").is_none() {
        labels["kubernetes.io/os"] = json!(std::env::consts::OS);
    }
    if labels.get("kubernetes.io/arch").is_none() {
        labels["kubernetes.io/arch"] = json!(go_arch());
    }
    node["metadata"]["name"] = json!(name);
    node["metadata"]["labels"] = labels;
    let mut annotations = node["metadata"]["annotations"]
        .as_object()
        .cloned()
        .unwrap_or_default();
    let (cpu_nano, mem_used_ki, mem_avail_ki, fs_cap, fs_used, fs_avail) = detect_host_metrics();
    annotations.insert("metrics.pertisk.io/cpu-nano".into(), json!(cpu_nano.to_string()));
    annotations.insert("metrics.pertisk.io/mem-used-ki".into(), json!(mem_used_ki.to_string()));
    annotations.insert("metrics.pertisk.io/mem-avail-ki".into(), json!(mem_avail_ki.to_string()));
    annotations.insert("metrics.pertisk.io/fs-cap".into(), json!(fs_cap.to_string()));
    annotations.insert("metrics.pertisk.io/fs-used".into(), json!(fs_used.to_string()));
    annotations.insert("metrics.pertisk.io/fs-avail".into(), json!(fs_avail.to_string()));
    let cri_usage = crate::cri::container_usage_by_name();
    if cri_usage.is_some() || !host_usage.is_empty() {
        let mut usage = cri_usage.unwrap_or_default();
        usage.extend(host_usage);
        annotations.insert(CONTAINER_USAGE.into(), json!(Value::Object(usage).to_string()));
        annotations.insert(CONTAINER_USAGE_AT.into(), json!(unix_now().to_string()));
    }
    node["metadata"]["annotations"] = serde_json::Value::Object(annotations);
    let mut status = json!({
        "conditions": [{
            "type": "Ready",
            "status": "True",
            "reason": "KubeletReady",
            "message": "kubelet synced over HTTP/3"
        }]
    });
    let internal_ip = detect_node_ip(client.addr);
    let mut addresses = vec![json!({"type": "InternalIP", "address": internal_ip})];
    let mut ips: Vec<std::net::IpAddr> = internal_ip.parse().into_iter().collect();
    if let Some(ipv6) = detect_node_ipv6() {
        ips.extend(ipv6.parse::<std::net::IpAddr>());
        addresses.push(json!({"type": "InternalIP", "address": ipv6}));
    }
    addresses.push(json!({"type": "Hostname", "address": name}));
    status["addresses"] = json!(addresses);
    if !node["spec"].is_object() {
        node["spec"] = json!({});
    }
    let capacity = detect_capacity(max_pods);
    status["capacity"] = capacity.clone();
    status["allocatable"] = capacity;
    status["nodeInfo"] = json!({
        "kubeletVersion": k8s_release::Info::get().git_version,
        "kubeProxyVersion": k8s_release::Info::get().git_version,
        "operatingSystem": std::env::consts::OS,
        "architecture": go_arch(),
        "osImage": detect_os_image(),
        "kernelVersion": detect_kernel_version(),
        "containerRuntimeVersion": crate::cri::node_runtime_version(),
    });
    if let Some(port) = kubelet_port {
        status["daemonEndpoints"] = json!({"kubeletEndpoint": {"Port": port}});
    }
    node["status"] = status;
    client.put_json(&path, &node)?;
    Ok((name.to_string(), ips))
}

fn detect_capacity(max_pods: u32) -> Value {
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .to_string();
    let mem_ki = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|text| {
            text.lines()
                .find(|line| line.starts_with("MemTotal:"))
                .and_then(|line| line.split_whitespace().nth(1))
                .and_then(|val| val.parse::<u64>().ok())
        })
        .unwrap_or(4 * 1024 * 1024);
    let fs_ki = node_fs_bytes()
        .map(|(cap, _, _)| cap / 1024)
        .unwrap_or(20 * 1024 * 1024);
    json!({
        "cpu": cpus,
        "memory": format!("{mem_ki}Ki"),
        "pods": max_pods.to_string(),
        "ephemeral-storage": format!("{fs_ki}Ki")
    })
}

fn detect_os_image() -> String {
    if let Ok(text) = std::fs::read_to_string("/etc/os-release") {
        for line in text.lines() {
            if let Some(val) = line.strip_prefix("PRETTY_NAME=") {
                return val.trim_matches('"').to_string();
            }
        }
    }
    std::env::consts::OS.to_string()
}

fn detect_kernel_version() -> String {
    std::fs::read_to_string("/proc/sys/kernel/osrelease")
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| "unknown".to_string())
}

pub(crate) fn detect_node_ip(apiserver: std::net::SocketAddr) -> String {
    if apiserver.ip().is_loopback() {
        return "127.0.0.1".to_string();
    }
    let Some(local) = route_source(apiserver) else {
        return "127.0.0.1".to_string();
    };
    if local != apiserver.ip() {
        return local.to_string();
    }
    // This node holds the API VIP (kube-vip adds it as a /32), so the route
    // to it sources from the VIP itself. A neighbour in the same subnet
    // resolves to the NIC's primary address instead.
    // Neighbours that are themselves local (an LB IP) route from themselves.
    if let std::net::IpAddr::V4(v4) = apiserver.ip() {
        for flip in 1..8u32 {
            let neighbour: std::net::IpAddr = std::net::Ipv4Addr::from(u32::from(v4) ^ flip).into();
            let Some(primary) = route_source(std::net::SocketAddr::new(neighbour, apiserver.port())) else {
                continue;
            };
            if primary != apiserver.ip() && primary != neighbour && !primary.is_loopback() {
                return primary.to_string();
            }
        }
    }
    local.to_string()
}

fn route_source(peer: std::net::SocketAddr) -> Option<std::net::IpAddr> {
    let bind = if peer.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" };
    let socket = std::net::UdpSocket::bind(bind).ok()?;
    socket.connect(peer).ok()?;
    Some(socket.local_addr().ok()?.ip())
}

pub(crate) fn detect_node_ipv6() -> Option<String> {
    // Prefer a real NIC global address. Skipping ULA (fc00::/7) and CNI ifaces
    // matters: advertising cilium_host fd00::… as Node InternalIP makes Cilium
    // scramble node identities and breaks ClusterIP/DNS ("no route to host").
    if let Ok(text) = std::fs::read_to_string("/proc/net/if_inet6") {
        let mut fallback: Option<String> = None;
        for line in text.lines() {
            let mut parts = line.split_whitespace();
            let hex = match parts.next() {
                Some(h) if h.len() == 32 => h,
                _ => continue,
            };
            let _idx = parts.next();
            let _prefix = parts.next();
            let scope = parts.next().unwrap_or("");
            let _flags = parts.next();
            let ifname = parts.next().unwrap_or("");
            // scope 00 = global unicast
            if scope != "00" {
                continue;
            }
            if ifname.starts_with("cilium")
                || ifname.starts_with("lxc")
                || ifname.starts_with("docker")
                || ifname.starts_with("vxlan")
                || ifname.starts_with("flannel")
                || ifname == "lo"
            {
                continue;
            }
            let mut bytes = [0u8; 16];
            let mut ok = true;
            for i in 0..16 {
                if let Ok(b) = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16) {
                    bytes[i] = b;
                } else {
                    ok = false;
                    break;
                }
            }
            if !ok {
                continue;
            }
            let addr = std::net::Ipv6Addr::from(bytes);
            if addr.is_loopback() || addr.is_unspecified() {
                continue;
            }
            // Unique Local Address (fc00::/7) — typically Cilium podCIDR, not node IP.
            if addr.octets()[0] & 0xfe == 0xfc {
                continue;
            }
            // Prefer eth*/en* host NICs.
            if ifname.starts_with("eth") || ifname.starts_with("en") {
                return Some(addr.to_string());
            }
            if fallback.is_none() {
                fallback = Some(addr.to_string());
            }
        }
        if fallback.is_some() {
            return fallback;
        }
    }
    if let Ok(socket) = std::net::UdpSocket::bind("[::]:0") {
        if socket.connect("[2001:4860:4860::8888]:80").is_ok() {
            if let Ok(local) = socket.local_addr() {
                if let std::net::IpAddr::V6(v6) = local.ip() {
                    if !v6.is_loopback() && v6.octets()[0] & 0xfe != 0xfc {
                        return Some(v6.to_string());
                    }
                }
            }
        }
    }
    None
}

/// Pods from `root/manifests`, named and annotated like their mirror pods.
fn load_static_pods(root: &Path, node_name: &str) -> Result<Vec<Value>, ApiError> {
    let entries = match std::fs::read_dir(root.join("manifests")) {
        Ok(entries) => entries,
        Err(_) => return Ok(Vec::new()),
    };
    let mut pods = Vec::new();
    for entry in entries {
        let entry = entry.map_err(ApiError::message)?;
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("yaml") {
            continue;
        }
        let text = std::fs::read_to_string(&path).map_err(ApiError::message)?;
        let mut object: Value = serde_yaml::from_str(&text).map_err(ApiError::message)?;
        if object["kind"].as_str() != Some("Pod") {
            continue;
        }
        if object["metadata"]["namespace"].as_str().unwrap_or("").is_empty() {
            object["metadata"]["namespace"] = json!("kube-system");
        }
        object["spec"]["nodeName"] = json!(node_name);
        object["metadata"]["annotations"]["kubernetes.io/config.source"] = json!("file");
        object["metadata"]["annotations"]["kubernetes.io/config.mirror"] = json!("static");
        // Mirror naming: etcd -> etcd-<node>. Shared names collide across HA
        // control-plane nodes and trip Node authz (GET/UPDATE another node's pod).
        let base = object["metadata"]["name"]
            .as_str()
            .unwrap_or("static-pod")
            .to_string();
        let name = if base.ends_with(&format!("-{node_name}")) {
            base
        } else {
            format!("{base}-{node_name}")
        };
        object["metadata"]["name"] = json!(name);
        pods.push(object);
    }
    Ok(pods)
}

/// [`CONTAINER_USAGE`] entries for the control-plane static pods the node
/// supervisor runs as host processes. Without them only the apiserver behind
/// the VIP could report its own node's components (from its local `/proc`).
fn host_component_usage(root: &Path, node_name: &str) -> serde_json::Map<String, Value> {
    let mut usage = serde_json::Map::new();
    for pod in load_static_pods(root, node_name).unwrap_or_default() {
        if !crate::runtime::host_process_managed(&pod) {
            continue;
        }
        let ns = pod["metadata"]["namespace"].as_str().unwrap_or("kube-system");
        let name = pod["metadata"]["name"].as_str().unwrap_or("");
        for (index, container) in pod["spec"]["containers"].as_array().into_iter().flatten().enumerate() {
            let cname = container["name"].as_str().unwrap_or("");
            let Some((cpu_m, rss_ki)) = crate::store::host_component_usage(cname) else {
                continue;
            };
            usage.insert(
                crate::cri::app_container_name(ns, name, index, cname),
                json!([cpu_m * 1_000_000, rss_ki * 1024]),
            );
        }
    }
    usage
}

/// Run container static pods (kube-vip) straight from the manifests, without
/// the API: on HA control planes the API endpoint is a VIP that only exists
/// once kube-vip runs.
pub fn start_static_pods(root: &Path) -> Result<Vec<String>, ApiError> {
    if crate::cri::host_runtime().is_none() {
        return Ok(Vec::new());
    }
    let kubeconfig = root.join("kubelet.conf");
    let config = crate::kubeconfig::Kubeconfig::parse(&std::fs::read_to_string(&kubeconfig).map_err(|err| {
        ApiError::message(format!("read {}: {err}", kubeconfig.display()))
    })?)?;
    let node_name = config
        .node_name()
        .ok_or_else(|| ApiError::message("kubelet.conf user is not system:node:<name>"))?;
    let mut started = Vec::new();
    for pod in load_static_pods(root, &node_name)? {
        if crate::runtime::host_process_managed(&pod) {
            continue;
        }
        let ns = pod["metadata"]["namespace"].as_str().unwrap_or("kube-system").to_string();
        let name = pod["metadata"]["name"].as_str().unwrap_or("").to_string();
        match crate::cri::inspect_app_container(&ns, &name) {
            Some(state) if state.running => continue,
            Some(_) => crate::cri::stop_pod(&ns, &name),
            None => {}
        }
        match crate::cri::start_container(&ns, &name, &pod) {
            crate::cri::StartOutcome::Started { .. } => started.push(format!("{ns}/{name}")),
            crate::cri::StartOutcome::NoRuntime => {}
            crate::cri::StartOutcome::ImagePullError(msg) | crate::cri::StartOutcome::CreateError(msg) => {
                return Err(ApiError::message(format!("static pod {ns}/{name}: {msg}")));
            }
        }
    }
    Ok(started)
}

fn publish_static_pods(client: &Client, root: &Path, node_name: &str) -> Result<Vec<String>, ApiError> {
    let node_uid = client
        .get_json(&format!("/api/v1/nodes/{node_name}"))
        .ok()
        .and_then(|n| n["metadata"]["uid"].as_str().map(str::to_string))
        .unwrap_or_default();
    let node_owner = json!([{
        "apiVersion": "v1",
        "kind": "Node",
        "name": node_name,
        "uid": node_uid,
        "controller": true
    }]);
    let mut names = Vec::new();
    for mut object in load_static_pods(root, node_name)? {
        let name = object["metadata"]["name"].as_str().unwrap_or("").to_string();
        object["metadata"]["ownerReferences"] = node_owner.clone();
        let api_path = object_path(&object).map_err(ApiError::message)?;
        match client.get_json(&api_path) {
            Ok(existing)
                if existing["spec"] == object["spec"]
                    && existing["metadata"]["ownerReferences"] == object["metadata"]["ownerReferences"] =>
            {
                names.push(name);
                continue;
            }
            Ok(mut existing) => {
                // Backfill Controlled By / config annotations without rewriting the whole pod.
                existing["metadata"]["ownerReferences"] = node_owner.clone();
                existing["metadata"]["annotations"]["kubernetes.io/config.source"] = json!("file");
                existing["metadata"]["annotations"]["kubernetes.io/config.mirror"] = json!("static");
                existing["spec"]["nodeName"] = json!(node_name);
                client.put_json(&api_path, &existing)?;
                names.push(name);
                continue;
            }
            Err(ApiError::Status { code: 404 | 403, .. }) => {}
            Err(err) => return Err(err),
        }
        client.put_json(&api_path, &object)?;
        names.push(name);
    }
    names.sort();
    Ok(names)
}

pub(crate) fn sample_proc_stat() -> Option<(u64, u64)> {
    let text = std::fs::read_to_string("/proc/stat").ok()?;
    let line = text.lines().find(|l| l.starts_with("cpu "))?;
    let vals: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .filter_map(|s| s.parse::<u64>().ok())
        .collect();
    if vals.len() < 4 {
        return None;
    }
    let idle = vals[3].saturating_add(*vals.get(4).unwrap_or(&0));
    let total: u64 = vals.iter().copied().sum();
    let busy = total.saturating_sub(idle);
    Some((busy, total))
}

pub(crate) fn detect_cpu_nano() -> u64 {
    static PREV: std::sync::OnceLock<std::sync::Mutex<Option<(u64, u64)>>> =
        std::sync::OnceLock::new();
    let lock = PREV.get_or_init(|| std::sync::Mutex::new(None));
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get() as u64)
        .unwrap_or(1);
    if let Some((busy, total)) = sample_proc_stat() {
        let mut prev = lock.lock().unwrap_or_else(|e| e.into_inner());
        let prev_sample = *prev;
        *prev = Some((busy, total));
        if let Some((p_busy, p_total)) = prev_sample {
            let d_busy = busy.saturating_sub(p_busy);
            let d_total = total.saturating_sub(p_total);
            if d_total > 0 {
                let nano = ((d_busy as f64 / d_total as f64) * (cpus as f64) * 1_000_000_000.0) as u64;
                return nano.max(1_000_000);
            }
        }
    }
    10_000_000
}

/// Node memory `(working set, available)` in KiB, as upstream (cAdvisor root on
/// cgroup v2): working set = `MemTotal - MemFree - Inactive(file)`, available =
/// `MemTotal - working set`. `MemTotal - MemAvailable` also counts the kernel's
/// watermark reserve (~160MiB on 8GiB) and reads higher than upstream `kubectl top`.
pub(crate) fn node_memory_ki(meminfo: &str) -> (u64, u64) {
    let field = |name: &str| {
        meminfo.lines().find_map(|l| {
            l.strip_prefix(name)
                .and_then(|r| r.split_whitespace().next())
                .and_then(|n| n.parse::<u64>().ok())
        })
    };
    let total = field("MemTotal:").unwrap_or(4 * 1024 * 1024);
    let free = field("MemFree:").unwrap_or(total / 4 * 3);
    let inactive_file = field("Inactive(file):").unwrap_or(0);
    let working_set = total.saturating_sub(free).saturating_sub(inactive_file);
    (working_set, total.saturating_sub(working_set))
}

pub(crate) fn host_memory_ki() -> (u64, u64) {
    node_memory_ki(&std::fs::read_to_string("/proc/meminfo").unwrap_or_default())
}

fn detect_host_metrics() -> (u64, u64, u64, u64, u64, u64) {
    let cpu_nano = detect_cpu_nano();
    let (used_ki, avail_ki) = host_memory_ki();
    let fs = node_fs_bytes().unwrap_or((
        50 * 1024 * 1024 * 1024u64,
        10 * 1024 * 1024 * 1024u64,
        40 * 1024 * 1024 * 1024u64,
    ));
    (cpu_nano, used_ki, avail_ki, fs.0, fs.1, fs.2)
}

/// `(capacity, used, available)` bytes of the node filesystem: the one holding
/// kubelet and container data, as upstream's nodefs. `/` is not it on hosts
/// that run from RAM and mount the data disk over `/var` (Pertisk KOS).
pub(crate) fn node_fs_bytes() -> Option<(u64, u64, u64)> {
    ["/var/lib/kubelet", "/var/lib/containerd", "/var", "/"]
        .iter()
        .find_map(|path| fs_bytes(path))
}

fn fs_bytes(path: &str) -> Option<(u64, u64, u64)> {
    let c_path = std::ffi::CString::new(path).ok()?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c_path.as_ptr(), &mut st) } != 0 {
        return None;
    }
    let frsize = st.f_frsize as u64;
    let cap = st.f_blocks as u64 * frsize;
    if cap == 0 {
        return None;
    }
    let used = (st.f_blocks as u64).saturating_sub(st.f_bfree as u64) * frsize;
    Some((cap, used, st.f_bavail as u64 * frsize))
}

#[cfg(test)]
mod tests {
    use super::{config_max_pods, node_memory_ki};

    #[test]
    fn kubelet_config_max_pods() {
        let yaml = "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nmaxPods: 250\n";
        assert_eq!(config_max_pods(yaml), Some(250));
        assert_eq!(config_max_pods("maxPods: \"64\"\n"), Some(64));
        assert_eq!(config_max_pods("kind: KubeletConfiguration\n"), None);
        assert_eq!(config_max_pods("maxPods: 0\n"), None);
    }

    #[test]
    fn node_memory_is_upstream_working_set() {
        // wk-2 on Pertisk KOS: MemTotal - MemAvailable = 761Mi, upstream 597Mi.
        let meminfo = "MemTotal:        8074664 kB\nMemFree:         7034160 kB\n\
            MemAvailable:    7295584 kB\nBuffers:           62392 kB\n\
            Active(file):      17408 kB\nInactive(file):   429200 kB\n";
        let (ws, avail) = node_memory_ki(meminfo);
        assert_eq!(ws, 8074664 - 7034160 - 429200);
        assert_eq!(avail, 8074664 - ws);
        assert_eq!(node_memory_ki("MemTotal: 1000 kB\nMemFree: 100 kB\n"), (900, 100));
    }
}
