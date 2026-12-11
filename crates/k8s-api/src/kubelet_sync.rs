use std::path::Path;

use serde_json::{json, Value};

use crate::store::object_path;
use crate::Client;
use crate::ApiError;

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
    node["metadata"]["name"] = json!(name);
    node["metadata"]["labels"] = labels;
    let mut status = json!({
        "conditions": [{
            "type": "Ready",
            "status": "True",
            "reason": "KubeletReady",
            "message": "kubelet synced over HTTP/3"
        }]
    });
    let internal_ip = detect_node_ip(client.addr);
    status["addresses"] = json!([
        {"type": "InternalIP", "address": internal_ip},
        {"type": "Hostname", "address": name}
    ]);
    let capacity = detect_capacity();
    status["capacity"] = capacity.clone();
    status["allocatable"] = capacity;
    status["nodeInfo"] = json!({
        "kubeletVersion": k8s_release::Info::get().git_version,
        "kubeProxyVersion": k8s_release::Info::get().git_version,
        "operatingSystem": std::env::consts::OS,
        "architecture": std::env::consts::ARCH,
        "osImage": detect_os_image(),
        "kernelVersion": detect_kernel_version(),
        "containerRuntimeVersion": format!("pertisk-rust://{}", k8s_release::Info::get().git_version),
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
    json!({
        "cpu": cpus,
        "memory": format!("{mem_ki}Ki"),
        "pods": "110",
        "ephemeral-storage": "20Gi"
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

fn detect_node_ip(apiserver: std::net::SocketAddr) -> String {
    if !apiserver.ip().is_loopback() {
        if let Ok(socket) = std::net::UdpSocket::bind("0.0.0.0:0") {
            if socket.connect(apiserver).is_ok() {
                if let Ok(local) = socket.local_addr() {
                    return local.ip().to_string();
                }
            }
        }
    }
    "127.0.0.1".to_string()
}

fn publish_static_pods(client: &Client, root: &Path, node_name: &str) -> Result<Vec<String>, ApiError> {
    let manifests = root.join("manifests");
    let entries = match std::fs::read_dir(&manifests) {
        Ok(entries) => entries,
        Err(_) => return Ok(Vec::new()),
    };
    let mut names = Vec::new();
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
        let name = object["metadata"]["name"]
            .as_str()
            .unwrap_or("static-pod")
            .to_string();
        let api_path = object_path(&object).map_err(ApiError::message)?;
        match client.get_json(&api_path) {
            Ok(existing) if existing["spec"] == object["spec"] => {
                names.push(name);
                continue;
            }
            Ok(_) | Err(ApiError::Status { code: 404, .. }) => {}
            Err(err) => return Err(err),
        }
        client.put_json(&api_path, &object)?;
        names.push(name);
    }
    names.sort();
    Ok(names)
}
