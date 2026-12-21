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
    let node = upsert_node(&client, &node_name, kubelet_port)?;
    let pods = publish_static_pods(&client, root, &node_name)?;
    let running = crate::reconcile::mark_pods_running(&client, &node_name)?;
    let processes = crate::runtime::supervise(&root.join("pods"), &node_name, &client)?;
    Ok(format!(
        "node {node} registered; static pods: {}; {running} pods reported Running; processes: {}",
        if pods.is_empty() { "none".into() } else { pods.join(", ") },
        if processes.is_empty() { "none".into() } else { processes.join(", ") }
    ))
}

fn upsert_node(client: &Client, name: &str, kubelet_port: Option<u16>) -> Result<String, ApiError> {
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
    if let Some(ipv6) = detect_node_ipv6() {
        addresses.push(json!({"type": "InternalIP", "address": ipv6}));
    }
    addresses.push(json!({"type": "Hostname", "address": name}));
    status["addresses"] = json!(addresses);
    if !node["spec"].is_object() {
        node["spec"] = json!({});
    }
    if node["spec"]["podCIDRs"].as_array().map(|a| a.len()).unwrap_or(0) < 2 {
        let (v4_cidr, v6_cidr) = node_pod_cidrs(name);
        node["spec"]["podCIDR"] = json!(v4_cidr);
        node["spec"]["podCIDRs"] = json!([v4_cidr, v6_cidr]);
    }
    let capacity = detect_capacity();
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
    Ok(name.to_string())
}

fn detect_capacity() -> Value {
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
    let fs_ki = std::process::Command::new("df")
        .args(["-k", "/"])
        .output()
        .ok()
        .and_then(|out| {
            let text = String::from_utf8_lossy(&out.stdout);
            text.lines()
                .nth(1)
                .and_then(|line| line.split_whitespace().nth(1))
                .and_then(|val| val.parse::<u64>().ok())
        })
        .unwrap_or(20 * 1024 * 1024);
    json!({
        "cpu": cpus,
        "memory": format!("{mem_ki}Ki"),
        "pods": "110",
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

fn node_pod_cidrs(name: &str) -> (String, String) {
    let mut hash = 0u32;
    for byte in name.bytes() {
        hash = hash.wrapping_mul(31).wrapping_add(u32::from(byte));
    }
    let idx = (hash % 250) + 1;
    (format!("10.244.{idx}.0/24"), format!("fd00:10:244:{idx:x}::/64"))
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

fn sample_proc_stat() -> Option<(u64, u64)> {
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

fn detect_cpu_nano() -> u64 {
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

fn detect_host_metrics() -> (u64, u64, u64, u64, u64, u64) {
    let cpu_nano = detect_cpu_nano();
    let mut total_ki = 4 * 1024 * 1024u64;
    let mut avail_ki = 3 * 1024 * 1024u64;
    if let Ok(text) = std::fs::read_to_string("/proc/meminfo") {
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                if let Some(v) = rest.split_whitespace().next().and_then(|n| n.parse::<u64>().ok()) {
                    total_ki = v;
                }
            } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
                if let Some(v) = rest.split_whitespace().next().and_then(|n| n.parse::<u64>().ok()) {
                    avail_ki = v;
                }
            }
        }
    }
    let used_ki = total_ki.saturating_sub(avail_ki);
    let mut fs = (50 * 1024 * 1024 * 1024u64, 10 * 1024 * 1024 * 1024u64, 40 * 1024 * 1024 * 1024u64);
    if let Ok(out) = std::process::Command::new("df").args(["-k", "/"]).output() {
        if out.status.success() {
            let text = String::from_utf8_lossy(&out.stdout);
            if let Some(line) = text.lines().nth(1) {
                let cols: Vec<&str> = line.split_whitespace().collect();
                if cols.len() >= 4 {
                    if let (Ok(cap), Ok(used), Ok(avail)) = (
                        cols[1].parse::<u64>(),
                        cols[2].parse::<u64>(),
                        cols[3].parse::<u64>(),
                    ) {
                        fs = (cap * 1024, used * 1024, avail * 1024);
                    }
                }
            }
        }
    }
    (cpu_nano, used_ki, avail_ki, fs.0, fs.1, fs.2)
}
