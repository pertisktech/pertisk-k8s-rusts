use std::collections::{HashMap, HashSet};
use std::path::Path;

use serde_json::{json, Value};

use crate::store::object_path;
use crate::Client;
use crate::ApiError;

pub fn controller_sync_once(kubeconfig: &Path) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    sync_controllers(&client)
}

pub fn scheduler_sync_once(kubeconfig: &Path) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    sync_scheduler(&client)
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ProxyOptions {
    /// Add each ClusterIP to the loopback interface and listen on ClusterIP:port.
    /// Needs root. Off by default, which keeps listeners on `127.0.0.1`.
    pub cluster_ip_alias: bool,
}

pub fn proxy_sync_once(kubeconfig: &Path, root: &Path, options: ProxyOptions) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let rules = sync_proxy(&client)?;
    let mut text = rules;
    if !text.ends_with('\n') {
        text.push('\n');
    }
    if options.cluster_ip_alias {
        crate::alias::sync(root, &crate::forward::cluster_ips(&text))?;
    }
    for forward in crate::forward::program(&text, options.cluster_ip_alias) {
        text.push_str(&format!(
            "FORWARD {} {} -> {}\n",
            forward.protocol.name(),
            forward.local,
            forward.backend
        ));
    }
    let path = root.join("kube-proxy-rules");
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(ApiError::message)?;
    }
    std::fs::write(&path, &text)
        .map_err(|err| ApiError::message(format!("write {}: {err}", path.display())))?;
    Ok(text)
}

pub fn sync_controllers(client: &Client) -> Result<String, ApiError> {
    let deployments = list_items(client, "/apis/apps/v1/deployments")?;
    let daemonsets = list_items(client, "/apis/apps/v1/daemonsets")?;
    let statefulsets = list_items(client, "/apis/apps/v1/statefulsets").unwrap_or_default();
    let jobs = list_items(client, "/apis/batch/v1/jobs").unwrap_or_default();
    let (all_nodes, nodes) = node_names(client)?;
    let mut deployment_pods = 0usize;
    for deployment in &deployments {
        deployment_pods += ensure_deployment_pods(client, deployment)?;
    }
    let mut daemonset_pods = 0usize;
    for daemonset in &daemonsets {
        daemonset_pods += ensure_daemonset_pods(client, daemonset, &nodes)?;
    }
    let mut statefulset_pods = 0usize;
    for statefulset in &statefulsets {
        statefulset_pods += ensure_statefulset_pods(client, statefulset)?;
    }
    let mut job_pods = 0usize;
    for job in &jobs {
        job_pods += ensure_job_pods(client, job)?;
    }
    let services = list_items(client, "/api/v1/services")?;
    let mut endpoints = 0usize;
    for service in &services {
        if ensure_endpoints(client, service)? {
            endpoints += 1;
        }
    }
    let bound_pvcs = ensure_pvc_bindings(client).unwrap_or(0);
    let gc_pods = ensure_garbage_collection(client, &deployments, &daemonsets, &statefulsets, &jobs, &all_nodes)
        .unwrap_or(0);
    let hpas = crate::hpa::ensure_hpas(client).unwrap_or_else(|err| {
        eprintln!("hpa controller: {err}");
        0
    });
    let cronjobs = ensure_cronjobs(client, &jobs).unwrap_or(0);
    let root_ca = ensure_root_ca_configmaps(client).unwrap_or_else(|err| {
        eprintln!("root-ca publisher: {err}");
        0
    });
    Ok(format!(
        "controllers: {deployment_pods} deployment pods, {daemonset_pods} daemonset pods, {statefulset_pods} statefulset pods, {job_pods} job pods, {endpoints} endpoints, {bound_pvcs} pvcs bound, {gc_pods} gc pods, {hpas} hpas, {cronjobs} cronjobs, {root_ca} root-ca configmaps"
    ))
}

pub(crate) const ROOT_CA_CONFIGMAP: &str = "kube-root-ca.crt";

/// Upstream's root-ca-cert-publisher: every active namespace carries
/// `kube-root-ca.crt` with the cluster CA under `ca.crt`. Returns how many it wrote.
fn ensure_root_ca_configmaps(client: &Client) -> Result<usize, ApiError> {
    let ca = client.ca_pem.trim();
    if ca.is_empty() {
        return Ok(0);
    }
    let ca = format!("{ca}\n");
    let namespaces = list_items(client, "/api/v1/namespaces")?;
    let existing = list_items(
        client,
        &format!("/api/v1/configmaps?fieldSelector=metadata.name%3D{ROOT_CA_CONFIGMAP}"),
    )?;
    let mut written = 0;
    for ns in &namespaces {
        if ns["status"]["phase"].as_str() == Some("Terminating") || !ns["metadata"]["deletionTimestamp"].is_null() {
            continue;
        }
        let Some(name) = ns["metadata"]["name"].as_str() else { continue };
        let current = existing
            .iter()
            .find(|cm| cm["metadata"]["namespace"].as_str() == Some(name));
        if current.is_some_and(|cm| cm["data"]["ca.crt"].as_str() == Some(ca.as_str())) {
            continue;
        }
        let path = format!("/api/v1/namespaces/{name}/configmaps/{ROOT_CA_CONFIGMAP}");
        let mut object = current.cloned().unwrap_or_else(|| {
            json!({
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {
                    "name": ROOT_CA_CONFIGMAP,
                    "namespace": name,
                    "annotations": {"kubernetes.io/description": "Contains a CA bundle that can be used to verify the kube-apiserver when using internal endpoints such as the internal service IP or kubernetes.default.svc. No other usage is guaranteed across distributions of Kubernetes clusters."}
                },
            })
        });
        object["data"] = json!({"ca.crt": ca});
        client.put_json(&path, &object)?;
        written += 1;
    }
    Ok(written)
}

pub fn sync_scheduler(client: &Client) -> Result<String, ApiError> {
    let all_nodes = list_items(client, "/api/v1/nodes")?;
    let ready: Vec<Value> = all_nodes
        .into_iter()
        .filter(|n| {
            let unsched = n["spec"]["unschedulable"].as_bool().unwrap_or(false);
            let is_ready = n["status"]["conditions"]
                .as_array()
                .map(|c| {
                    c.iter()
                        .any(|cond| cond["type"] == "Ready" && cond["status"] == "True")
                })
                .unwrap_or(false);
            is_ready && !unsched
        })
        .collect();
    if ready.is_empty() {
        return Ok("scheduler bound 0 pods".into());
    }
    let pods = list_items(client, "/api/v1/pods")?;
    let priority_classes = list_items(client, "/apis/scheduling.k8s.io/v1/priorityclasses")
        .unwrap_or_default();
    let pc_value = |pod: &Value| -> i64 {
        if let Some(p) = pod["spec"]["priority"].as_i64() {
            return p;
        }
        if let Some(pc_name) = pod["spec"]["priorityClassName"].as_str() {
            if let Some(pc) = priority_classes
                .iter()
                .find(|pc| pc["metadata"]["name"].as_str() == Some(pc_name))
            {
                return pc["value"].as_i64().unwrap_or(0);
            }
        }
        0
    };
    let mut node_used_cpu: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    let mut node_used_mem: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    let mut node_used_host_ports: std::collections::HashMap<String, std::collections::HashSet<u16>> =
        std::collections::HashMap::new();
    let mut node_pod_count: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    let mut owner_pods: HashMap<(String, String), u64> = HashMap::new();
    for pod in &pods {
        if let Some(n) = pod["spec"]["nodeName"].as_str().filter(|s| !s.is_empty()) {
            if !pod_terminated(pod) {
                *node_pod_count.entry(n.to_string()).or_default() += 1;
                if let Some(owner) = spread_owner(pod) {
                    *owner_pods.entry((owner, n.to_string())).or_default() += 1;
                }
            }
            let (c, m) = pod_requests(pod);
            *node_used_cpu.entry(n.to_string()).or_default() += c;
            *node_used_mem.entry(n.to_string()).or_default() += m;
            let ports = node_used_host_ports.entry(n.to_string()).or_default();
            for port in pod_host_ports(pod) {
                ports.insert(port);
            }
        }
    }
    let mut pending_pods: Vec<Value> = pods
        .into_iter()
        .filter(|p| p["spec"]["nodeName"].as_str().unwrap_or("").is_empty())
        .collect();
    pending_pods.sort_by(|a, b| pc_value(b).cmp(&pc_value(a)));
    let mut bound = Vec::new();
    for mut pod in pending_pods {
        let name = pod["metadata"]["name"].as_str().unwrap_or("").to_string();
        let ns = pod["metadata"]["namespace"].as_str().unwrap_or("default").to_string();
        let (req_cpu, req_mem) = pod_requests(&pod);
        let want_ports = pod_host_ports(&pod);
        let eligible: Vec<&str> = ready
            .iter()
            .filter(|n| {
                let nname = n["metadata"]["name"].as_str().unwrap_or("");
                let alloc_cpu = n["status"]["allocatable"]["cpu"]
                    .as_str()
                    .and_then(crate::cri::parse_cpu_milli)
                    .unwrap_or(u64::MAX);
                let alloc_mem = n["status"]["allocatable"]["memory"]
                    .as_str()
                    .and_then(crate::cri::parse_mem_bytes)
                    .unwrap_or(u64::MAX);
                let alloc_pods = n["status"]["allocatable"]["pods"]
                    .as_str()
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(u64::MAX);
                let used_cpu = node_used_cpu.get(nname).copied().unwrap_or(0);
                let used_mem = node_used_mem.get(nname).copied().unwrap_or(0);
                let ports_free = want_ports.iter().all(|p| {
                    !node_used_host_ports
                        .get(nname)
                        .is_some_and(|used| used.contains(p))
                });
                used_cpu.saturating_add(req_cpu) <= alloc_cpu
                    && used_mem.saturating_add(req_mem) <= alloc_mem
                    && ports_free
                    && node_pod_count.get(nname).copied().unwrap_or(0) < alloc_pods
                    && node_matches_selector(n, &pod["spec"]["nodeSelector"])
                    && pod_tolerates_taints(&pod["spec"]["tolerations"], &n["spec"]["taints"])
            })
            .filter_map(|n| n["metadata"]["name"].as_str())
            .collect();
        let owner = spread_owner(&pod);
        let Some(node) = pick_spread_node(&eligible, |node| {
            let same_owner = owner
                .as_ref()
                .and_then(|o| owner_pods.get(&(o.clone(), node.to_string())))
                .copied()
                .unwrap_or(0);
            (same_owner, node_pod_count.get(node).copied().unwrap_or(0))
        }) else {
            emit_event(
                client,
                &ns,
                "Pod",
                &name,
                "FailedScheduling",
                "0 nodes available: insufficient cpu/memory/pods, hostPort conflict, tainted, or nodeSelector mismatch",
                "default-scheduler",
            );
            continue;
        };
        if let Some(owner) = owner {
            *owner_pods.entry((owner, node.to_string())).or_default() += 1;
        }
        *node_pod_count.entry(node.to_string()).or_default() += 1;
        *node_used_cpu.entry(node.to_string()).or_default() += req_cpu;
        *node_used_mem.entry(node.to_string()).or_default() += req_mem;
        let ports = node_used_host_ports.entry(node.to_string()).or_default();
        for port in want_ports {
            ports.insert(port);
        }
        pod["spec"]["nodeName"] = json!(node);
        if pod["status"]["phase"].as_str().unwrap_or("").is_empty() {
            pod["status"]["phase"] = json!("Pending");
        }
        let path = object_path(&pod).map_err(ApiError::message)?;
        client.put_json(&path, &pod)?;
        emit_event(
            client,
            &ns,
            "Pod",
            &name,
            "Scheduled",
            &format!("Successfully assigned {ns}/{name} to {node}"),
            "default-scheduler",
        );
        bound.push(format!("{name} -> {node}"));
    }
    if bound.is_empty() {
        Ok("scheduler bound 0 pods".into())
    } else {
        Ok(format!("scheduler bound {}", bound.join(", ")))
    }
}

/// Succeeded and Failed pods no longer count against a node's `pods` capacity.
fn pod_terminated(pod: &Value) -> bool {
    matches!(pod["status"]["phase"].as_str(), Some("Succeeded" | "Failed"))
}

fn pod_requests(pod: &Value) -> (u64, u64) {
    let mut cpu = 0u64;
    let mut mem = 0u64;
    if let Some(containers) = pod["spec"]["containers"].as_array() {
        for c in containers {
            if let Some(s) = c["resources"]["requests"]["cpu"].as_str() {
                cpu = cpu.saturating_add(crate::cri::parse_cpu_milli(s).unwrap_or(0));
            }
            if let Some(s) = c["resources"]["requests"]["memory"].as_str() {
                mem = mem.saturating_add(crate::cri::parse_mem_bytes(s).unwrap_or(0));
            }
        }
    }
    (cpu, mem)
}

fn pod_host_ports(pod: &Value) -> Vec<u16> {
    let mut ports = Vec::new();
    for container in pod["spec"]["containers"]
        .as_array()
        .into_iter()
        .flatten()
        .chain(pod["spec"]["initContainers"].as_array().into_iter().flatten())
    {
        for port in container["ports"].as_array().into_iter().flatten() {
            if let Some(hp) = port["hostPort"].as_u64() {
                if (1..=65535).contains(&hp) {
                    ports.push(hp as u16);
                }
            }
        }
    }
    ports
}

fn node_matches_selector(node: &Value, selector: &Value) -> bool {
    let Some(map) = selector.as_object() else {
        return true;
    };
    let labels = node["metadata"]["labels"].as_object();
    map.iter().all(|(k, v)| {
        labels
            .and_then(|l| l.get(k))
            .and_then(|lv| lv.as_str())
            == v.as_str()
    })
}

fn pod_tolerates_taints(tolerations: &Value, taints: &Value) -> bool {
    let Some(taints) = taints.as_array() else {
        return true;
    };
    let tols = tolerations.as_array();
    for taint in taints {
        let effect = taint["effect"].as_str().unwrap_or("");
        if effect != "NoSchedule" && effect != "NoExecute" {
            continue;
        }
        let key = taint["key"].as_str().unwrap_or("");
        let value = taint["value"].as_str().unwrap_or("");
        let tolerated = tols
            .map(|list| {
                list.iter().any(|tol| {
                    let tol_effect = tol["effect"].as_str().unwrap_or("");
                    if !tol_effect.is_empty() && tol_effect != effect {
                        return false;
                    }
                    let op = tol["operator"].as_str().unwrap_or("Equal");
                    let tol_key = tol["key"].as_str().unwrap_or("");
                    if op == "Exists" {
                        tol_key.is_empty() || tol_key == key
                    } else {
                        tol_key == key && tol["value"].as_str().unwrap_or("") == value
                    }
                })
            })
            .unwrap_or(false);
        if !tolerated {
            return false;
        }
    }
    true
}

pub fn sync_proxy(client: &Client) -> Result<String, ApiError> {
    let services = list_items(client, "/api/v1/services")?;
    if services.is_empty() {
        return Ok("kube-proxy: no services\n".into());
    }
    let mut lines = Vec::new();
    for service in services {
        let namespace = service["metadata"]["namespace"].as_str().unwrap_or("default");
        let name = service["metadata"]["name"].as_str().unwrap_or("");
        let cluster_ip = service["spec"]["clusterIP"].as_str().unwrap_or("");
        let endpoints = client
            .get_json(&format!("/api/v1/namespaces/{namespace}/endpoints/{name}"))
            .unwrap_or(Value::Null);
        let ports = service["spec"]["ports"].as_array().cloned().unwrap_or_default();
        if ports.is_empty() {
            lines.push(format!(
                "SERVICE {namespace}/{name} {cluster_ip} -> {}",
                endpoint_targets(&endpoints, "TCP", 0)
            ));
            continue;
        }
        for port in ports {
            let number = port["port"].as_u64().or_else(|| port["port"].as_f64().map(|value| value as u64));
            let protocol = port["protocol"].as_str().unwrap_or("TCP");
            let cluster = match number {
                Some(port) if !cluster_ip.is_empty() => format!("{cluster_ip}:{port}/{protocol}"),
                _ => format!("{namespace}/{name}/{protocol}"),
            };
            lines.push(format!(
                "SERVICE {namespace}/{name} {cluster} -> {}",
                endpoint_targets(&endpoints, protocol, number.unwrap_or(0))
            ));
        }
    }
    lines.push(String::new());
    Ok(lines.join("\n"))
}

#[derive(Debug, PartialEq)]
enum SidecarDecision {
    Running { started_at: String },
    /// Missing from the runtime (never started, or removed): create it.
    Create,
    Restart,
    BackOff { remaining_secs: u64 },
    Terminated,
}

/// Upstream back-off: 10s doubling per restart, capped at 5m, counted from exit.
fn sidecar_decision(
    state: Option<&crate::cri::ContainerRuntimeState>,
    restarts: u64,
    restart_policy: &str,
    now_secs: u64,
) -> SidecarDecision {
    let Some(state) = state else {
        return SidecarDecision::Create;
    };
    if state.running {
        let started_at = cri_time(&state.started_at).unwrap_or_else(|| state.started_at.clone());
        return SidecarDecision::Running { started_at };
    }
    let failed = state.exit_code != Some(0);
    if !(restart_policy == "Always" || (restart_policy == "OnFailure" && failed)) {
        return SidecarDecision::Terminated;
    }
    let delay = 10u64.saturating_mul(1u64 << restarts.min(5)).min(300);
    let finished = crate::kubectl::parse_rfc3339_secs(&state.finished_at).unwrap_or(0);
    let elapsed = now_secs.saturating_sub(finished);
    if elapsed >= delay {
        SidecarDecision::Restart
    } else {
        SidecarDecision::BackOff { remaining_secs: delay - elapsed }
    }
}

/// A CRI timestamp (`2026-12-24T03:34:52.123456789Z`) at the API's second precision.
fn cri_time(t: &str) -> Option<String> {
    crate::kubectl::parse_rfc3339_secs(t).map(|s| crate::store::unix_secs_rfc3339(s as i64))
}

/// Status of app container `idx` (> 0) from its own CRI container, restarting
/// it in place when it exited; the first container keeps the pod-level path.
#[allow(clippy::too_many_arguments)]
fn sidecar_container_status(
    ns: &str,
    pod_name: &str,
    idx: usize,
    container: &Value,
    previous: &Value,
    state: Option<&crate::cri::ContainerRuntimeState>,
    restart_policy: &str,
    now_secs: u64,
    pod_ip: &str,
) -> Value {
    let cname = container["name"].as_str().unwrap_or("app");
    let image = container["image"].as_str().unwrap_or("");
    let mut restarts = previous["restartCount"].as_u64().unwrap_or(0);
    let mut last_state = match &previous["lastState"] {
        Value::Null => json!({}),
        prev => prev.clone(),
    };
    let terminated = |s: &crate::cri::ContainerRuntimeState| {
        let code = s.exit_code.unwrap_or(1);
        json!({"terminated": {
            "exitCode": code,
            "reason": if code == 0 { "Completed" } else { "Error" },
            "startedAt": s.started_at,
            "finishedAt": s.finished_at,
        }})
    };
    let (state_json, ready) = match sidecar_decision(state, restarts, restart_policy, now_secs) {
        SidecarDecision::Running { started_at } => {
            let ready = crate::cri::run_probe(&container["readinessProbe"], container, pod_ip);
            (json!({"running": {"startedAt": started_at}}), ready)
        }
        decision @ (SidecarDecision::Create | SidecarDecision::Restart) => {
            if decision == SidecarDecision::Restart {
                if let Some(s) = state {
                    last_state = terminated(s);
                }
                restarts += 1;
            }
            match crate::cri::restart_sidecar(ns, pod_name, idx, cname) {
                Ok(()) => (json!({"running": {"startedAt": crate::store::now_rfc3339()}}), false),
                Err(err) => (
                    json!({"waiting": {"reason": "CreateContainerError", "message": err}}),
                    false,
                ),
            }
        }
        SidecarDecision::BackOff { remaining_secs } => {
            if let Some(s) = state {
                last_state = terminated(s);
            }
            (
                json!({"waiting": {
                    "reason": "CrashLoopBackOff",
                    "message": format!("back-off {remaining_secs}s restarting failed container={cname} pod={pod_name}"),
                }}),
                false,
            )
        }
        SidecarDecision::Terminated => (state.map(terminated).unwrap_or_else(|| json!({})), false),
    };
    let running = state_json["running"].is_object();
    json!({
        "name": cname,
        "image": image,
        "imageID": if running { image } else { "" },
        "ready": ready,
        "started": running,
        "restartCount": restarts,
        "lastState": last_state,
        "state": state_json,
    })
}

pub fn mark_pods_running(client: &Client, node_name: &str) -> Result<usize, ApiError> {
    let pods = list_items(client, "/api/v1/pods")?;
    node_housekeeping(&pods, node_name);
    let host_ip = detect_host_ip(client.addr);
    let host_ipv6 = crate::kubelet_sync::detect_node_ipv6();
    let mut running = 0usize;
    for mut pod in pods {
        if pod["spec"]["nodeName"].as_str() != Some(node_name) {
            continue;
        }
        let ns = pod["metadata"]["namespace"].as_str().unwrap_or("default").to_string();
        let name = pod["metadata"]["name"].as_str().unwrap_or("pod").to_string();
        if pod["metadata"]["deletionTimestamp"].is_string() {
            crate::cri::stop_pod(&ns, &name);
            // Containers are down: finish the graceful delete like upstream's kubelet.
            let path = format!("/api/v1/namespaces/{ns}/pods/{name}?gracePeriodSeconds=0");
            let _ = client.request("DELETE", &path, &[], std::time::Duration::from_secs(5));
            continue;
        }
        let phase_running = pod["status"]["phase"].as_str() == Some("Running")
            && pod["status"]["podIP"].as_str().is_some()
            && pod["status"]["containerStatuses"].is_array();
        // Static pods may run from the manifest, whose sandbox UID is not the
        // mirror pod's.
        let runtime_state = match pod["metadata"]["uid"].as_str().filter(|u| !u.is_empty()) {
            Some(uid) if !crate::runtime::is_static_pod(&pod) => {
                crate::cri::inspect_pod_app_container(&ns, &name, uid)
            }
            _ => crate::cri::inspect_app_container(&ns, &name),
        };
        // Host-process static pods (etcd/apiserver/…) have no CRI container;
        // treat Running phase as already started so we do not spam Started events.
        let host_managed = crate::runtime::host_process_managed(&pod);
        let cri_running = runtime_state.as_ref().is_some_and(|s| s.running);
        // Only "already" when CRI still shows the container running (or the
        // process is host-managed). Exited containers must restart (Always).
        // Static pods may already run from the manifest (started before the API
        // was reachable); adopt them instead of recreating the container.
        let already = (phase_running || crate::runtime::is_static_pod(&pod))
            && (cri_running || host_managed);
        if already && !host_managed {
            crate::cri::refresh_service_account_token(&ns, &name, &pod);
        }
        let host_network = pod["spec"]["hostNetwork"].as_bool().unwrap_or(false);
        // Prefer live CNI addresses; never invent a second dual-stack pair.
        let (mut ip, mut ipv6) = if host_network {
            (host_ip.clone(), host_ipv6.clone().unwrap_or_default())
        } else {
            let (cni_v4, cni_v6) = crate::cri::sandbox_network_ips(&ns, &name);
            (
                cni_v4.unwrap_or_else(|| {
                    pod["status"]["podIP"]
                        .as_str()
                        .filter(|s| !s.is_empty() && !s.starts_with("10.244."))
                        .unwrap_or("")
                        .to_string()
                }),
                cni_v6.unwrap_or_default(),
            )
        };
        let started_at = pod["status"]["startTime"]
            .as_str()
            .or_else(|| pod["metadata"]["creationTimestamp"].as_str())
            .unwrap_or("2026-01-01T00:00:00Z")
            .to_string();

        let mut restart_count = pod["status"]["containerStatuses"][0]["restartCount"]
            .as_u64()
            .unwrap_or(0);
        let restart_policy = pod["spec"]["restartPolicy"].as_str().unwrap_or("Always");
        let exited = runtime_state.as_ref().is_some_and(|s| !s.running);
        let exit_code = runtime_state.as_ref().and_then(|s| s.exit_code);
        let mut last_state = match &pod["status"]["containerStatuses"][0]["lastState"] {
            Value::Null => json!({}),
            prev => prev.clone(),
        };
        let previous_start = pod["status"]["containerStatuses"][0]["state"]["running"]["startedAt"].clone();
        let mut record_restart = |count: &mut u64| {
            *count = count.saturating_add(1);
            let code = exit_code.unwrap_or(1);
            last_state = json!({"terminated": {
                "exitCode": code,
                "reason": if code == 0 { "Completed" } else { "Error" },
                "startedAt": previous_start,
                "finishedAt": crate::store::now_rfc3339(),
            }});
        };
        // Succeeded/Failed are final unless the pod restarts Always; never
        // start their containers again (e.g. once the runtime removed them).
        if restart_policy != "Always" && matches!(pod["status"]["phase"].as_str(), Some("Succeeded" | "Failed")) {
            continue;
        }

        // Static/mirror control-plane pods (etcd, kube-apiserver, …) are owned by
        // systemd/native supervise — CRI deliberately returns NoRuntime for them.
        // Do not treat that as CreateContainerError or they stay Pending forever.
        let wants_restart = exited
            && (restart_policy == "Always" || (restart_policy == "OnFailure" && exit_code != Some(0)));
        let start_error: Option<(&'static str, String)> = if host_managed || already {
            None
        } else if wants_restart {
            let backing_off = pod["status"]["containerStatuses"][0]["state"]["waiting"]["reason"].as_str()
                == Some("CrashLoopBackOff");
            let key = pod["metadata"]["uid"]
                .as_str()
                .filter(|u| !u.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| format!("{ns}/{name}"));
            let gate = {
                let mut map = crash_backoffs().lock().unwrap_or_else(|e| e.into_inner());
                restart_gate(map.entry(key).or_default(), backing_off, std::time::Instant::now())
            };
            match gate {
                RestartGate::Wait { delay, newly_exited } => {
                    if newly_exited {
                        record_restart(&mut restart_count);
                        let cname = pod["spec"]["containers"][0]["name"].as_str().unwrap_or("app");
                        emit_event(
                            client,
                            &ns,
                            "Pod",
                            &name,
                            "BackOff",
                            &format!("Back-off restarting failed container {cname} in pod {name}"),
                            "kubelet",
                        );
                    }
                    let cname = pod["spec"]["containers"][0]["name"].as_str().unwrap_or("app");
                    Some((
                        "CrashLoopBackOff",
                        format!(
                            "back-off {}s restarting failed container={cname} pod={name}",
                            delay.as_secs()
                        ),
                    ))
                }
                RestartGate::Restart => {
                    // Tear down so recreate picks up fixed env/args (e.g. $(CILIUM_DEBUG)).
                    crate::cri::stop_pod(&ns, &name);
                    start_app_container(client, &ns, &name, &pod, &mut ip, &mut ipv6, "restarted")
                }
            }
        } else if exited && restart_policy != "Always" {
            let code = exit_code.unwrap_or(-1);
            Some((
                if code == 0 { "Completed" } else { "Error" },
                format!("container exited with code {code} (restartPolicy={restart_policy})"),
            ))
        } else {
            start_app_container(client, &ns, &name, &pod, &mut ip, &mut ipv6, "started via host runtime")
        };

        let probe_ready = if start_error.is_some() {
            false
        } else {
            let first = pod["spec"]["containers"].as_array().and_then(|c| c.first());
            first
                .map(|c| crate::cri::run_probe(&c["readinessProbe"], c, &ip))
                .unwrap_or(true)
        };

        // The container's own start, not the pod's: it moves on every restart.
        let container_started_at = if host_managed {
            started_at.clone()
        } else if already {
            runtime_state
                .as_ref()
                .and_then(|s| cri_time(&s.started_at))
                .unwrap_or_else(|| started_at.clone())
        } else {
            crate::store::now_rfc3339()
        };
        let previous_statuses = pod["status"]["containerStatuses"].clone();
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let container_statuses: Vec<Value> = pod["spec"]["containers"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .map(|(idx, c)| {
                let cname = c["name"].as_str().unwrap_or("app");
                let image = c["image"].as_str().unwrap_or("");
                if idx > 0 && start_error.is_none() && !host_managed && crate::cri::host_runtime().is_some() {
                    let previous = previous_statuses
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|s| s["name"].as_str() == Some(cname))
                        .cloned()
                        .unwrap_or(Value::Null);
                    let state = crate::cri::inspect_container(&crate::cri::app_container_name(&ns, &name, idx, cname));
                    return sidecar_container_status(
                        &ns, &name, idx, c, &previous, state.as_ref(), restart_policy, now_secs, &ip,
                    );
                }
                if let Some((reason, ref msg)) = start_error {
                    let state = if matches!(reason, "Error" | "Completed") {
                        json!({
                            "terminated": {
                                "exitCode": exit_code.unwrap_or(1),
                                "reason": reason,
                                "message": msg,
                                "finishedAt": started_at
                            }
                        })
                    } else {
                        json!({
                            "waiting": {
                                "reason": reason,
                                "message": msg
                            }
                        })
                    };
                    json!({
                        "name": cname,
                        "image": image,
                        "imageID": "",
                        "ready": false,
                        "started": false,
                        "restartCount": restart_count,
                        "lastState": last_state,
                        "state": state
                    })
                } else {
                    json!({
                        "name": cname,
                        "image": image,
                        "imageID": image,
                        "ready": probe_ready,
                        "started": true,
                        "restartCount": restart_count,
                        "lastState": last_state,
                        "state": {
                            "running": {
                                "startedAt": container_started_at
                            }
                        }
                    })
                }
            })
            .collect();
        let phase = if start_error.as_ref().is_some_and(|(r, _)| *r == "Error") {
            "Failed"
        } else if start_error.as_ref().is_some_and(|(r, _)| *r == "Completed") {
            "Succeeded"
        } else if start_error.as_ref().is_some_and(|(r, _)| *r != "CrashLoopBackOff") {
            "Pending"
        } else {
            "Running"
        };
        let all_ready = probe_ready && container_statuses.iter().all(|s| s["ready"].as_bool() == Some(true));
        let ready_str = if all_ready { "True" } else { "False" };
        pod["status"]["phase"] = json!(phase);
        // Synthetic addresses only without a container runtime (simulation); a real
        // node must never publish an IP no sandbox owns, or Services route nowhere.
        if ip.is_empty() && !host_network && crate::cri::host_runtime().is_none() {
            ip = pod_ip(&name);
        }
        pod["status"]["podIP"] = json!(ip);
        let mut pod_ips = Vec::new();
        if !ip.is_empty() {
            pod_ips.push(json!({"ip": ip}));
        }
        if !ipv6.is_empty() {
            pod_ips.push(json!({"ip": ipv6}));
        }
        pod["status"]["podIPs"] = json!(pod_ips);
        pod["status"]["hostIP"] = json!(host_ip);
        let mut host_ips = vec![json!({"ip": host_ip})];
        if let Some(ref v6) = host_ipv6 {
            host_ips.push(json!({"ip": v6}));
        }
        pod["status"]["hostIPs"] = json!(host_ips);
        pod["status"]["startTime"] = json!(started_at);
        pod["status"]["qosClass"] = json!("BestEffort");
        pod["status"]["conditions"] = json!([
            {"type": "Initialized", "status": "True"},
            {"type": "Ready", "status": ready_str},
            {"type": "ContainersReady", "status": ready_str},
            {"type": "PodScheduled", "status": "True"}
        ]);
        pod["status"]["containerStatuses"] = json!(container_statuses);
        if !already && start_error.is_none() {
            running += 1;
        }
        let path = object_path(&pod).map_err(ApiError::message)?;
        client.put_json(&path, &pod)?;
        if !already && start_error.is_none() {
            let host = pod["spec"]["nodeName"].as_str().unwrap_or("");
            emit_event(
                client,
                &ns,
                "Pod",
                &name,
                "Started",
                &format!("Started pod {name} on {host}"),
                "kubelet",
            );
        }
    }
    Ok(running)
}

const POD_LOG_ROOT: &str = "/var/log/pods";

/// How long a sandbox or log dir must stay unclaimed before it is removed, so
/// one odd LIST never tears down live pods.
const NODE_ORPHAN_GRACE: std::time::Duration = std::time::Duration::from_secs(30);

/// Pods of this node that a runtime sandbox or log dir may belong to.
struct NodePods {
    uids: HashSet<String>,
    static_names: HashSet<String>,
}

impl NodePods {
    fn new(pods: &[Value], node_name: &str) -> Self {
        let mut uids = HashSet::new();
        let mut static_names = HashSet::new();
        for pod in pods.iter().filter(|p| p["spec"]["nodeName"].as_str() == Some(node_name)) {
            if let Some(uid) = pod["metadata"]["uid"].as_str().filter(|u| !u.is_empty()) {
                uids.insert(uid.to_string());
            }
            if crate::runtime::is_static_pod(pod) {
                let ns = pod["metadata"]["namespace"].as_str().unwrap_or("kube-system");
                let name = pod["metadata"]["name"].as_str().unwrap_or("");
                static_names.insert(format!("{ns}/{name}"));
            }
        }
        Self { uids, static_names }
    }

    /// Sandboxes started from a static manifest before the API was reachable
    /// carry the pod name as UID.
    fn owns(&self, namespace: &str, name: &str, uid: &str) -> bool {
        self.uids.contains(uid) || uid == name || self.static_names.contains(&format!("{namespace}/{name}"))
    }
}

/// `<ns>_<pod>_<uid>`; namespaces, pod names and UIDs never contain `_`.
fn parse_pod_log_dir(dir: &str) -> Option<(&str, &str, &str)> {
    let mut parts = dir.splitn(3, '_');
    let (ns, name, uid) = (parts.next()?, parts.next()?, parts.next()?);
    (!ns.is_empty() && !name.is_empty() && !uid.is_empty() && !uid.contains('_')).then_some((ns, name, uid))
}

/// Keys unclaimed for `NODE_ORPHAN_GRACE`. Keys no longer unclaimed are
/// forgotten.
fn expired_orphans(
    candidates: Vec<String>,
    first_seen: &mut HashMap<String, std::time::Instant>,
    now: std::time::Instant,
) -> Vec<String> {
    first_seen.retain(|k, _| candidates.contains(k));
    candidates
        .into_iter()
        .filter(|key| now.duration_since(*first_seen.entry(key.clone()).or_insert(now)) >= NODE_ORPHAN_GRACE)
        .collect()
}

fn node_orphans() -> &'static std::sync::Mutex<HashMap<String, std::time::Instant>> {
    static MAP: std::sync::OnceLock<std::sync::Mutex<HashMap<String, std::time::Instant>>> = std::sync::OnceLock::new();
    MAP.get_or_init(Default::default)
}

/// Remove runtime sandboxes and `/var/log/pods` dirs of pods no longer bound
/// to this node, like upstream's kubelet housekeeping. A pod deleted without
/// a grace period never reaches the kubelet's stop path, so its containers
/// kept running, and a new pod of the same name picked up their state.
fn node_housekeeping(pods: &[Value], node_name: &str) {
    let owned = NodePods::new(pods, node_name);
    let mut candidates = Vec::new();
    for sb in crate::cri::list_sandboxes().unwrap_or_default() {
        if !owned.owns(&sb.namespace, &sb.name, &sb.uid) {
            candidates.push(format!("sandbox {} {}/{} {}", sb.id, sb.namespace, sb.name, sb.uid));
        }
    }
    for entry in std::fs::read_dir(POD_LOG_ROOT).into_iter().flatten().flatten() {
        let dir = entry.file_name().to_string_lossy().into_owned();
        if parse_pod_log_dir(&dir).is_some_and(|(ns, name, uid)| !owned.owns(ns, name, uid)) {
            candidates.push(format!("logs {dir}"));
        }
    }
    let expired = {
        let mut seen = node_orphans().lock().unwrap_or_else(|e| e.into_inner());
        expired_orphans(candidates, &mut seen, std::time::Instant::now())
    };
    for key in expired {
        if let Some(rest) = key.strip_prefix("sandbox ") {
            let id = rest.split(' ').next().unwrap_or("");
            crate::cri::remove_sandbox(id);
        } else if let Some(dir) = key.strip_prefix("logs ") {
            let _ = std::fs::remove_dir_all(Path::new(POD_LOG_ROOT).join(dir));
        }
        eprintln!("kubelet housekeeping: removed {key}: pod no longer on this node");
    }
}

/// `spec.strategy.rollingUpdate.maxUnavailable` as a pod count (upstream default 25%,
/// percentages round down; `Recreate` tolerates none).
fn deployment_max_unavailable(deployment: &Value, replicas: u64) -> u64 {
    let strategy = &deployment["spec"]["strategy"];
    if strategy["type"].as_str() == Some("Recreate") {
        return 0;
    }
    match &strategy["rollingUpdate"]["maxUnavailable"] {
        Value::Number(n) => n.as_u64().unwrap_or(0),
        Value::String(s) => s
            .strip_suffix('%')
            .and_then(|p| p.trim().parse::<u64>().ok())
            .map(|pct| replicas * pct / 100)
            .unwrap_or(0),
        _ => replicas * 25 / 100,
    }
}

const POD_TEMPLATE_HASH: &str = "pod-template-hash";
const CONTROLLER_REVISION_HASH: &str = "controller-revision-hash";

/// Stable hash of `spec.template` (serde_json maps are sorted, so the JSON is canonical).
fn template_hash(template: &Value) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(template.to_string().as_bytes());
    digest.iter().take(5).map(|b| format!("{b:02x}")).collect()
}

#[derive(Debug, PartialEq)]
enum PodRevision {
    Current,
    /// Created before pods carried a revision label; adopted as current.
    Unlabelled,
    Outdated,
}

fn pod_revision(pod: &Value, label: &str, hash: &str, restarted_at: &str) -> PodRevision {
    let pod_restarted = pod["metadata"]["annotations"]["kubectl.kubernetes.io/restartedAt"]
        .as_str()
        .unwrap_or("");
    if pod_restarted != restarted_at {
        return PodRevision::Outdated;
    }
    match pod["metadata"]["labels"][label].as_str() {
        Some(h) if h == hash => PodRevision::Current,
        Some(_) => PodRevision::Outdated,
        None => PodRevision::Unlabelled,
    }
}

/// How many pods a rolling update may take down at once. Replacing a pod
/// that is not Ready costs nothing.
struct RollBudget {
    unavailable: u64,
    max: u64,
}

impl RollBudget {
    fn take(&mut self, pod_ready: bool) -> bool {
        if self.max == 0 {
            return false;
        }
        if !pod_ready {
            return true;
        }
        if self.unavailable < self.max {
            self.unavailable += 1;
            return true;
        }
        false
    }
}

/// Pod names are fixed per ordinal, so there is no surge: a rolling update
/// replaces at least one pod at a time even when `maxUnavailable` is 0.
fn deployment_roll_max(deployment: &Value, replicas: u64) -> u64 {
    if deployment["spec"]["strategy"]["type"].as_str() == Some("Recreate") {
        return replicas.max(1);
    }
    deployment_max_unavailable(deployment, replicas).max(1)
}

/// `updateStrategy.rollingUpdate.maxUnavailable` (default 1, percentages
/// round up); `OnDelete` never replaces pods.
fn daemonset_roll_max(daemonset: &Value, desired: u64) -> u64 {
    let strategy = &daemonset["spec"]["updateStrategy"];
    if strategy["type"].as_str() == Some("OnDelete") {
        return 0;
    }
    let max = match &strategy["rollingUpdate"]["maxUnavailable"] {
        Value::Number(n) => n.as_u64().unwrap_or(1),
        Value::String(s) => s
            .strip_suffix('%')
            .and_then(|p| p.trim().parse::<u64>().ok())
            .map(|pct| (desired * pct).div_ceil(100))
            .unwrap_or(1),
        _ => 1,
    };
    max.max(1)
}

/// One Deployment condition; keeps the previous timestamps while the status is unchanged
/// so the controller does not rewrite the object every pass.
fn deployment_condition(old_status: &Value, kind: &str, ok: bool, reason: &str, message: &str) -> Value {
    let status = if ok { "True" } else { "False" };
    let previous = old_status["conditions"]
        .as_array()
        .and_then(|c| c.iter().find(|c| c["type"] == kind));
    let now = crate::store::now_rfc3339();
    let transition = previous
        .filter(|c| c["status"] == status)
        .and_then(|c| c["lastTransitionTime"].as_str())
        .map(str::to_string)
        .unwrap_or_else(|| now.clone());
    let update = previous
        .filter(|c| c["status"] == status && c["reason"] == reason)
        .and_then(|c| c["lastUpdateTime"].as_str())
        .map(str::to_string)
        .unwrap_or(now);
    json!({
        "type": kind,
        "status": status,
        "reason": reason,
        "message": message,
        "lastTransitionTime": transition,
        "lastUpdateTime": update,
    })
}

fn ensure_deployment_pods(client: &Client, deployment: &Value) -> Result<usize, ApiError> {
    let replicas = number(&deployment["spec"]["replicas"]).unwrap_or(1);
    let namespace = namespace_of(deployment);
    let name = deployment["metadata"]["name"].as_str().unwrap_or("deploy");
    let hash = template_hash(&deployment["spec"]["template"]);
    let mut labels = template_labels(deployment, name);
    labels[POD_TEMPLATE_HASH] = json!(hash);
    let restarted_at = deployment["spec"]["template"]["metadata"]["annotations"]
        ["kubectl.kubernetes.io/restartedAt"]
        .as_str()
        .unwrap_or("");
    let pods: Vec<(String, String, Option<Value>)> = (0..replicas)
        .map(|index| {
            let pod_name = format!("{name}-{index}");
            let path = format!("/api/v1/namespaces/{namespace}/pods/{pod_name}");
            let existing = client.get_json(&path).ok();
            (pod_name, path, existing)
        })
        .collect();
    let mut budget = RollBudget {
        unavailable: pods.iter().filter(|(_, _, p)| !p.as_ref().is_some_and(pod_is_ready)).count() as u64,
        max: deployment_roll_max(deployment, replicas),
    };
    let mut created = 0usize;
    let mut ready = 0u64;
    let mut current = 0u64;
    let mut updated = 0u64;
    for (pod_name, path, existing) in pods {
        if let Some(mut existing) = existing {
            let revision = pod_revision(&existing, POD_TEMPLATE_HASH, &hash, restarted_at);
            let pod_ready = pod_is_ready(&existing);
            if revision == PodRevision::Outdated && !budget.take(pod_ready) {
                current += 1;
                ready += u64::from(pod_ready);
                continue;
            }
            if revision != PodRevision::Outdated {
                current += 1;
                updated += 1;
                let mut patch = false;
                if existing["metadata"]["ownerReferences"].is_null() {
                    existing["metadata"]["ownerReferences"] =
                        json!([owner_ref(deployment, "apps/v1", "Deployment")]);
                    patch = true;
                }
                if revision == PodRevision::Unlabelled {
                    existing["metadata"]["labels"][POD_TEMPLATE_HASH] = json!(hash);
                    patch = true;
                }
                if patch {
                    let _ = client.put_json(&path, &existing);
                }
                ready += u64::from(pod_ready);
                continue;
            }
            let _ = client.request("DELETE", &recreate_delete(&path), &[], std::time::Duration::from_secs(5));
            crate::cri::stop_pod(&namespace, &pod_name);
        }
        let mut metadata = json!({
            "name": pod_name,
            "namespace": namespace,
            "labels": labels,
            "ownerReferences": [owner_ref(deployment, "apps/v1", "Deployment")]
        });
        if !restarted_at.is_empty() {
            metadata["annotations"] = json!({
                "kubectl.kubernetes.io/restartedAt": restarted_at
            });
        }
        let pod = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": metadata,
            "spec": pod_spec_from_template(&deployment["spec"]["template"]["spec"], None),
            "status": {"phase": "Pending"}
        });
        client.put_json(&path, &pod)?;
        emit_event(
            client,
            &namespace,
            "Deployment",
            &name,
            "SuccessfulCreate",
            &format!("Created pod: {pod_name}"),
            "deployment-controller",
        );
        created += 1;
        current += 1;
        updated += 1;
    }
    let mut desired_status = json!({
        "replicas": current,
        "updatedReplicas": updated,
        "readyReplicas": ready,
        "availableReplicas": ready
    });
    if let Some(generation) = deployment["metadata"]["generation"].as_u64() {
        desired_status["observedGeneration"] = json!(generation);
    }
    let min_available = replicas.saturating_sub(deployment_max_unavailable(deployment, replicas));
    let rolled_out = updated >= replicas && ready >= replicas;
    desired_status["conditions"] = json!([
        deployment_condition(
            &deployment["status"],
            "Available",
            ready >= min_available,
            if ready >= min_available { "MinimumReplicasAvailable" } else { "MinimumReplicasUnavailable" },
            if ready >= min_available {
                "Deployment has minimum availability."
            } else {
                "Deployment does not have minimum availability."
            },
        ),
        deployment_condition(
            &deployment["status"],
            "Progressing",
            true,
            if rolled_out { "NewReplicaSetAvailable" } else { "ReplicaSetUpdated" },
            &format!("ReplicaSet \"{name}-rs\" {}.", if rolled_out { "has successfully progressed" } else { "is progressing" }),
        ),
    ]);
    if deployment["status"] != desired_status {
        let mut updated_obj = deployment.clone();
        updated_obj["status"] = desired_status.clone();
        let deploy_path = format!("/apis/apps/v1/namespaces/{namespace}/deployments/{name}");
        let _ = client.put_json(&deploy_path, &updated_obj);
    }
    let rs_name = format!("{name}-rs");
    let rs_path = format!("/apis/apps/v1/namespaces/{namespace}/replicasets/{rs_name}");
    let rs_status = json!({
        "replicas": current,
        "readyReplicas": ready,
        "availableReplicas": ready
    });
    let rs_changed = client
        .get_json(&rs_path)
        .map(|existing| existing["status"] != rs_status || existing["spec"]["replicas"] != json!(replicas))
        .unwrap_or(true);
    if rs_changed {
        let owner = owner_ref(deployment, "apps/v1", "Deployment");
        let rs = json!({
            "apiVersion": "apps/v1",
            "kind": "ReplicaSet",
            "metadata": {
                "name": rs_name,
                "namespace": namespace,
                "labels": labels,
                "ownerReferences": [owner]
            },
            "spec": {
                "replicas": replicas,
                "selector": deployment["spec"]["selector"].clone(),
                "template": deployment["spec"]["template"].clone()
            },
            "status": rs_status
        });
        let _ = client.put_json(&rs_path, &rs);
    }
    Ok(created)
}

fn ensure_statefulset_pods(client: &Client, sts: &Value) -> Result<usize, ApiError> {
    let replicas = sts["spec"]["replicas"].as_u64().unwrap_or(1);
    let namespace = namespace_of(sts);
    let name = sts["metadata"]["name"].as_str().unwrap_or("sts");
    let service_name = sts["spec"]["serviceName"].as_str().unwrap_or(name);
    let hash = template_hash(&sts["spec"]["template"]);
    let on_delete = sts["spec"]["updateStrategy"]["type"].as_str() == Some("OnDelete");
    let mut labels = template_labels(sts, name);
    labels[CONTROLLER_REVISION_HASH] = json!(hash);
    let restarted_at = sts["spec"]["template"]["metadata"]["annotations"]
        ["kubectl.kubernetes.io/restartedAt"]
        .as_str()
        .unwrap_or("");
    let vcts = sts["spec"]["volumeClaimTemplates"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let owner = owner_ref(sts, "apps/v1", "StatefulSet");
    let mut created = 0usize;
    let mut ready = 0u64;
    let mut current = 0u64;
    let mut updated_count = 0u64;
    for index in 0..replicas {
        let pod_name = format!("{name}-{index}");
        // Create per-pod PVCs from volumeClaimTemplates.
        let mut volumes = sts["spec"]["template"]["spec"]["volumes"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        for vct in &vcts {
            let vct_name = vct["metadata"]["name"].as_str().unwrap_or("data");
            let pvc_name = format!("{vct_name}-{pod_name}");
            let pvc_path = format!("/api/v1/namespaces/{namespace}/persistentvolumeclaims/{pvc_name}");
            if client.get_json(&pvc_path).is_err() {
                let pvc = json!({
                    "apiVersion": "v1",
                    "kind": "PersistentVolumeClaim",
                    "metadata": {
                        "name": pvc_name,
                        "namespace": namespace,
                        "labels": labels,
                        "ownerReferences": [owner]
                    },
                    "spec": vct["spec"].clone(),
                    "status": {"phase": "Pending"}
                });
                let _ = client.put_json(&pvc_path, &pvc);
            }
            volumes.push(json!({
                "name": vct_name,
                "persistentVolumeClaim": {"claimName": pvc_name}
            }));
        }

        let path = format!("/api/v1/namespaces/{namespace}/pods/{pod_name}");
        if let Ok(mut existing) = client.get_json(&path) {
            let revision = pod_revision(&existing, CONTROLLER_REVISION_HASH, &hash, restarted_at);
            if revision == PodRevision::Outdated && !on_delete {
                let _ = client.request("DELETE", &recreate_delete(&path), &[], std::time::Duration::from_secs(5));
                crate::cri::stop_pod(&namespace, &pod_name);
            } else {
                current += 1;
                if revision != PodRevision::Outdated {
                    updated_count += 1;
                }
                if revision == PodRevision::Unlabelled {
                    existing["metadata"]["labels"][CONTROLLER_REVISION_HASH] = json!(hash);
                    let _ = client.put_json(&path, &existing);
                }
                if pod_is_ready(&existing) {
                    ready += 1;
                    continue;
                }
                // Ordered rollout: wait until this ordinal is Ready before creating higher ones.
                break;
            }
        }
        let mut metadata = json!({
            "name": pod_name,
            "namespace": namespace,
            "labels": labels,
            "ownerReferences": [owner]
        });
        if !restarted_at.is_empty() {
            metadata["annotations"] = json!({
                "kubectl.kubernetes.io/restartedAt": restarted_at
            });
        }
        let mut spec = pod_spec_from_template(&sts["spec"]["template"]["spec"], None);
        spec["hostname"] = json!(pod_name);
        spec["subdomain"] = json!(service_name);
        spec["volumes"] = json!(volumes);
        let pod = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": metadata,
            "spec": spec,
            "status": {"phase": "Pending"}
        });
        client.put_json(&path, &pod)?;
        emit_event(
            client,
            &namespace,
            "StatefulSet",
            name,
            "SuccessfulCreate",
            &format!("Created pod: {pod_name}"),
            "statefulset-controller",
        );
        created += 1;
        current += 1;
        updated_count += 1;
        // Ordered rollout: create one ordinal per pass until Ready.
        break;
    }
    let desired_status = json!({
        "replicas": current,
        "readyReplicas": ready,
        "currentReplicas": current,
        "updatedReplicas": updated_count,
        "availableReplicas": ready
    });
    if sts["status"] != desired_status {
        let mut updated = sts.clone();
        updated["status"] = desired_status;
        let sts_path = format!("/apis/apps/v1/namespaces/{namespace}/statefulsets/{name}");
        let _ = client.put_json(&sts_path, &updated);
    }
    Ok(created)
}

fn ensure_job_pods(client: &Client, job: &Value) -> Result<usize, ApiError> {
    let completions = job["spec"]["completions"].as_u64().unwrap_or(1);
    let namespace = namespace_of(job);
    let name = job["metadata"]["name"].as_str().unwrap_or("job");
    let labels = template_labels(job, name);
    let mut created = 0usize;
    let mut active = 0u64;
    let mut succeeded = 0u64;
    let mut failed = 0u64;
    for index in 0..completions {
        let pod_name = format!("{name}-{index}");
        let path = format!("/api/v1/namespaces/{namespace}/pods/{pod_name}");
        if let Ok(existing) = client.get_json(&path) {
            match existing["status"]["phase"].as_str() {
                Some("Succeeded") => succeeded += 1,
                Some("Failed") => failed += 1,
                Some("Running" | "Pending") => active += 1,
                _ => active += 1,
            }
            continue;
        }
        let mut spec = pod_spec_from_template(&job["spec"]["template"]["spec"], None);
        // Jobs default to Never unless the template sets otherwise.
        if spec.get("restartPolicy").and_then(|v| v.as_str()).unwrap_or("").is_empty() {
            spec["restartPolicy"] = json!("Never");
        }
        let pod = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": pod_name,
                "namespace": namespace,
                "labels": labels,
                "ownerReferences": [owner_ref(job, "batch/v1", "Job")]
            },
            "spec": spec,
            "status": {"phase": "Pending"}
        });
        client.put_json(&path, &pod)?;
        emit_event(
            client,
            &namespace,
            "Job",
            name,
            "SuccessfulCreate",
            &format!("Created pod: {pod_name}"),
            "job-controller",
        );
        active += 1;
        created += 1;
    }
    let mut desired_status = json!({
        "active": active,
        "succeeded": succeeded,
        "failed": failed
    });
    if succeeded >= completions {
        let completed = job["status"]["completionTime"]
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(crate::store::now_rfc3339);
        desired_status["completionTime"] = json!(completed);
        desired_status["conditions"] = json!([{
            "type": "Complete",
            "status": "True",
            "reason": "CompletionsReached",
            "message": format!("Job completed with {succeeded}/{completions} successful pods")
        }]);
    }
    if job["status"] != desired_status {
        let mut updated = job.clone();
        updated["status"] = desired_status;
        let job_path = format!("/apis/batch/v1/namespaces/{namespace}/jobs/{name}");
        let _ = client.put_json(&job_path, &updated);
    }
    Ok(created)
}

/// Controller owner whose replicas the scheduler spreads across nodes.
fn spread_owner(pod: &Value) -> Option<String> {
    let refs = pod["metadata"]["ownerReferences"].as_array()?;
    let owner = refs
        .iter()
        .find(|r| r["controller"].as_bool() == Some(true))
        .or_else(|| refs.first())?;
    owner["uid"]
        .as_str()
        .filter(|u| !u.is_empty())
        .map(str::to_string)
        .or_else(|| Some(format!("{}/{}", owner["kind"].as_str()?, owner["name"].as_str()?)))
}

/// Upstream's default spreading, as a preference: fewest pods of the same
/// owner, then fewest pods, then name order, so losing one node does not take
/// every replica of a workload with it.
fn pick_spread_node<'a>(eligible: &[&'a str], load: impl Fn(&str) -> (u64, u64)) -> Option<&'a str> {
    eligible.iter().copied().min_by_key(|node| (load(node), *node))
}

fn owner_ref(owner: &Value, default_api: &str, default_kind: &str) -> Value {
    json!({
        "apiVersion": owner["apiVersion"].as_str().unwrap_or(default_api),
        "kind": owner["kind"].as_str().unwrap_or(default_kind),
        "name": owner["metadata"]["name"].as_str().unwrap_or(""),
        "uid": owner["metadata"]["uid"].as_str().unwrap_or(""),
        "controller": true,
        "blockOwnerDeletion": true
    })
}

fn ensure_daemonset_pods(client: &Client, daemonset: &Value, nodes: &[String]) -> Result<usize, ApiError> {
    let namespace = namespace_of(daemonset);
    let name = daemonset["metadata"]["name"].as_str().unwrap_or("daemonset");
    let hash = template_hash(&daemonset["spec"]["template"]);
    let mut labels = template_labels(daemonset, name);
    labels[CONTROLLER_REVISION_HASH] = json!(hash);
    let restarted_at = daemonset["spec"]["template"]["metadata"]["annotations"]
        ["kubectl.kubernetes.io/restartedAt"]
        .as_str()
        .unwrap_or("");
    let want_host_network = daemonset["spec"]["template"]["spec"]["hostNetwork"]
        .as_bool()
        .unwrap_or(false);
    let pods: Vec<(&String, String, String, Option<Value>)> = nodes
        .iter()
        .map(|node| {
            let pod_name = format!("{name}-{node}");
            let path = format!("/api/v1/namespaces/{namespace}/pods/{pod_name}");
            let existing = client.get_json(&path).ok();
            (node, pod_name, path, existing)
        })
        .collect();
    let mut budget = RollBudget {
        unavailable: pods.iter().filter(|(_, _, _, p)| !p.as_ref().is_some_and(pod_is_ready)).count() as u64,
        max: daemonset_roll_max(daemonset, nodes.len() as u64),
    };
    let mut created = 0usize;
    let mut ready = 0u64;
    let mut current = 0u64;
    let mut updated = 0u64;
    for (node, pod_name, path, existing) in pods {
        if let Some(mut existing) = existing {
            let missing_host_net = want_host_network
                && existing["spec"]["hostNetwork"].as_bool() != Some(true);
            let revision = if missing_host_net {
                PodRevision::Outdated
            } else {
                pod_revision(&existing, CONTROLLER_REVISION_HASH, &hash, restarted_at)
            };
            let pod_ready = pod_is_ready(&existing);
            if revision == PodRevision::Outdated && !budget.take(pod_ready) {
                current += 1;
                ready += u64::from(pod_ready);
                continue;
            }
            if revision != PodRevision::Outdated {
                current += 1;
                updated += 1;
                let mut patch = false;
                if existing["metadata"]["ownerReferences"].is_null() {
                    existing["metadata"]["ownerReferences"] =
                        json!([owner_ref(daemonset, "apps/v1", "DaemonSet")]);
                    patch = true;
                }
                if revision == PodRevision::Unlabelled {
                    existing["metadata"]["labels"][CONTROLLER_REVISION_HASH] = json!(hash);
                    patch = true;
                }
                if patch {
                    let _ = client.put_json(&path, &existing);
                }
                ready += u64::from(pod_ready);
                continue;
            }
            let _ = client.request("DELETE", &recreate_delete(&path), &[], std::time::Duration::from_secs(5));
            crate::cri::stop_pod(&namespace, &pod_name);
        }
        let mut metadata = json!({
            "name": pod_name,
            "namespace": namespace,
            "labels": labels,
            "ownerReferences": [owner_ref(daemonset, "apps/v1", "DaemonSet")]
        });
        if !restarted_at.is_empty() {
            metadata["annotations"] = json!({
                "kubectl.kubernetes.io/restartedAt": restarted_at
            });
        }
        let pod = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": metadata,
            "spec": pod_spec_from_template(
                &daemonset["spec"]["template"]["spec"],
                Some(node),
            ),
            "status": {"phase": "Pending"}
        });
        client.put_json(&path, &pod)?;
        emit_event(
            client,
            &namespace,
            "DaemonSet",
            name,
            "SuccessfulCreate",
            &format!("Created pod: {pod_name}"),
            "daemonset-controller",
        );
        created += 1;
        current += 1;
        updated += 1;
    }
    let desired = nodes.len() as u64;
    let unavailable = desired.saturating_sub(ready);
    let desired_status = json!({
        "desiredNumberScheduled": desired,
        "currentNumberScheduled": current,
        "updatedNumberScheduled": updated,
        "numberReady": ready,
        "numberAvailable": ready,
        "numberUnavailable": unavailable,
        "numberMisscheduled": 0
    });
    if daemonset["status"] != desired_status {
        let mut updated_obj = daemonset.clone();
        updated_obj["status"] = desired_status;
        let ds_path = format!("/apis/apps/v1/namespaces/{namespace}/daemonsets/{name}");
        let _ = client.put_json(&ds_path, &updated_obj);
    }
    Ok(created)
}

fn ensure_endpoints(client: &Client, service: &Value) -> Result<bool, ApiError> {
    let Some(selector) = service["spec"]["selector"].as_object() else {
        return Ok(false);
    };
    if selector.is_empty() {
        return Ok(false);
    }
    let namespace = namespace_of(service);
    let name = service["metadata"]["name"].as_str().unwrap_or("");
    let pods = list_items(client, &format!("/api/v1/namespaces/{namespace}/pods"))?;
    let mut addresses = Vec::new();
    let mut v4_endpoints = Vec::new();
    let mut v6_endpoints = Vec::new();
    for pod in &pods {
        if pod["status"]["phase"].as_str() != Some("Running") {
            continue;
        }
        if !labels_match(&pod["metadata"]["labels"], selector) {
            continue;
        }
        let pod_name = pod["metadata"]["name"].as_str().unwrap_or("");
        let node_name = pod["spec"]["nodeName"].as_str().unwrap_or("");
        let target_ref = json!({
            "kind": "Pod",
            "namespace": namespace,
            "name": pod_name
        });
        if let Some(ip) = pod["status"]["podIP"].as_str() {
            addresses.push(json!({
                "ip": ip,
                "nodeName": node_name,
                "targetRef": target_ref
            }));
        }
        let pod_ips: Vec<&str> = pod["status"]["podIPs"]
            .as_array()
            .map(|arr| arr.iter().filter_map(|e| e["ip"].as_str()).collect())
            .filter(|v: &Vec<&str>| !v.is_empty())
            .unwrap_or_else(|| pod["status"]["podIP"].as_str().into_iter().collect());
        for ip in pod_ips {
            let ep = json!({
                "addresses": [ip],
                "conditions": {"ready": true, "serving": true, "terminating": false},
                "nodeName": node_name,
                "targetRef": target_ref
            });
            if ip.contains(':') {
                v6_endpoints.push(ep);
            } else {
                v4_endpoints.push(ep);
            }
        }
    }
    // Endpoints/EndpointSlice ports are *target* ports on the pod, not Service
    // ports. Resolve numeric targetPort or named container ports.
    let resolved_ports = resolve_endpoint_ports(service, &pods);
    let subsets = json!([{
        "addresses": addresses,
        "ports": resolved_ports
    }]);
    let ep_path = format!("/api/v1/namespaces/{namespace}/endpoints/{name}");
    let changed = client
        .get_json(&ep_path)
        .map(|existing| existing["subsets"] != subsets)
        .unwrap_or(true);
    if changed {
        let endpoints = json!({
            "apiVersion": "v1",
            "kind": "Endpoints",
            "metadata": {"name": name, "namespace": namespace},
            "subsets": subsets
        });
        client.put_json(&ep_path, &endpoints)?;
    }

    let slice_ports = resolved_ports.clone();
    let owner = owner_ref(service, "v1", "Service");
    for (suffix, addr_type, eps) in [
        ("ipv4", "IPv4", v4_endpoints),
        ("ipv6", "IPv6", v6_endpoints),
    ] {
        if eps.is_empty() && addr_type == "IPv6" {
            continue;
        }
        let slice_name = format!("{name}-{suffix}");
        let slice_path = format!(
            "/apis/discovery.k8s.io/v1/namespaces/{namespace}/endpointslices/{slice_name}"
        );
        let slice_changed = client
            .get_json(&slice_path)
            .map(|existing| existing["endpoints"] != json!(eps) || existing["ports"] != json!(slice_ports))
            .unwrap_or(true);
        if slice_changed {
            let slice = json!({
                "apiVersion": "discovery.k8s.io/v1",
                "kind": "EndpointSlice",
                "metadata": {
                    "name": slice_name,
                    "namespace": namespace,
                    "labels": {
                        "kubernetes.io/service-name": name,
                        "endpointslice.kubernetes.io/managed-by": "endpointslice-controller.k8s.io"
                    },
                    "ownerReferences": [owner]
                },
                "addressType": addr_type,
                "endpoints": eps,
                "ports": slice_ports
            });
            let _ = client.put_json(&slice_path, &slice);
        }
    }
    Ok(true)
}

/// (all node names, Ready node names), sorted, from one LIST.
fn node_names(client: &Client) -> Result<(Vec<String>, Vec<String>), ApiError> {
    let mut all = Vec::new();
    let mut ready_names = Vec::new();
    for node in list_items(client, "/api/v1/nodes")? {
        let Some(name) = node["metadata"]["name"].as_str() else {
            continue;
        };
        all.push(name.to_string());
        let ready = node["status"]["conditions"]
            .as_array()
            .is_some_and(|conditions| {
                conditions.iter().any(|condition| {
                    condition["type"] == "Ready" && condition["status"] == "True"
                })
            });
        if ready {
            ready_names.push(name.to_string());
        }
    }
    all.sort();
    ready_names.sort();
    Ok((all, ready_names))
}

/// Upstream PodGC `quarantineTime`: a node can briefly vanish while it
/// re-registers.
const ORPHAN_POD_GRACE: std::time::Duration = std::time::Duration::from_secs(40);

/// Pods bound to a node that has been gone for `ORPHAN_POD_GRACE`. No
/// kubelet will ever finish their deletion. `first_seen` tracks when each
/// pod was first seen orphaned; pods whose node is back are forgotten.
fn orphaned_pods(
    pods: &[Value],
    nodes: &[String],
    first_seen: &mut HashMap<String, std::time::Instant>,
    now: std::time::Instant,
) -> Vec<(String, String)> {
    if nodes.is_empty() {
        first_seen.clear();
        return Vec::new();
    }
    let mut orphaned = Vec::new();
    let mut still = HashSet::new();
    for pod in pods {
        let node = pod["spec"]["nodeName"].as_str().unwrap_or("");
        if node.is_empty() || nodes.iter().any(|n| n == node) {
            continue;
        }
        let ns = pod["metadata"]["namespace"].as_str().unwrap_or("default");
        let name = pod["metadata"]["name"].as_str().unwrap_or("");
        let uid = pod["metadata"]["uid"].as_str().unwrap_or("");
        if name.is_empty() {
            continue;
        }
        let key = format!("{ns}/{name}/{uid}");
        let since = *first_seen.entry(key.clone()).or_insert(now);
        still.insert(key);
        if now.duration_since(since) >= ORPHAN_POD_GRACE {
            orphaned.push((ns.to_string(), name.to_string()));
        }
    }
    first_seen.retain(|k, _| still.contains(k));
    orphaned
}

fn detect_host_ip(apiserver: std::net::SocketAddr) -> String {
    crate::kubelet_sync::detect_node_ip(apiserver)
}

fn ensure_pvc_bindings(client: &Client) -> Result<usize, ApiError> {
    let mut pvs = list_items(client, "/api/v1/persistentvolumes")?;
    let pvcs = list_items(client, "/api/v1/persistentvolumeclaims")?;
    let mut bound = 0usize;
    for mut pvc in pvcs {
        let phase = pvc["status"]["phase"].as_str().unwrap_or("Pending");
        if phase == "Bound" || !pvc["spec"]["volumeName"].as_str().unwrap_or("").is_empty() {
            continue;
        }
        let pvc_ns = pvc["metadata"]["namespace"].as_str().unwrap_or("default").to_string();
        let pvc_name = pvc["metadata"]["name"].as_str().unwrap_or("").to_string();
        let want_class = pvc["spec"]["storageClassName"].as_str().unwrap_or("");
        let Some(pv) = pvs.iter_mut().find(|pv| {
            let pv_phase = pv["status"]["phase"].as_str().unwrap_or("Available");
            let pv_class = pv["spec"]["storageClassName"].as_str().unwrap_or("");
            pv_phase == "Available" && pv["spec"]["claimRef"].is_null() && pv_class == want_class
        }) else {
            continue;
        };
        let pv_name = pv["metadata"]["name"].as_str().unwrap_or("").to_string();
        pv["spec"]["claimRef"] = json!({
            "namespace": pvc_ns,
            "name": pvc_name,
            "uid": pvc["metadata"]["uid"]
        });
        pv["status"] = json!({"phase": "Bound"});
        let pv_path = format!("/api/v1/persistentvolumes/{pv_name}");
        client.put_json(&pv_path, pv)?;

        pvc["spec"]["volumeName"] = json!(pv_name);
        pvc["status"] = json!({
            "phase": "Bound",
            "accessModes": pvc["spec"]["accessModes"].clone(),
            "capacity": pv["spec"]["capacity"].clone()
        });
        let pvc_path = format!("/api/v1/namespaces/{pvc_ns}/persistentvolumeclaims/{pvc_name}");
        client.put_json(&pvc_path, &pvc)?;
        emit_event(
            client,
            &pvc_ns,
            "PersistentVolumeClaim",
            &pvc_name,
            "Bound",
            &format!("Bound claim {pvc_ns}/{pvc_name} to volume {pv_name}"),
            "kube-controller-manager",
        );
        bound += 1;
    }
    Ok(bound)
}

fn ensure_garbage_collection(
    client: &Client,
    deployments: &[Value],
    daemonsets: &[Value],
    statefulsets: &[Value],
    jobs: &[Value],
    all_nodes: &[String],
) -> Result<usize, ApiError> {
    static ORPHANS: std::sync::Mutex<Option<HashMap<String, std::time::Instant>>> =
        std::sync::Mutex::new(None);
    let pods = list_items(client, "/api/v1/pods")?;
    let mut deleted = 0usize;
    let orphaned = {
        let mut guard = ORPHANS.lock().unwrap_or_else(|e| e.into_inner());
        orphaned_pods(&pods, all_nodes, guard.get_or_insert_with(HashMap::new), std::time::Instant::now())
    };
    for (ns, name) in orphaned {
        let path = format!("/api/v1/namespaces/{ns}/pods/{name}?gracePeriodSeconds=0");
        let status = client.request("DELETE", &path, &[], std::time::Duration::from_secs(5));
        if matches!(status, Ok((code, _)) if code < 300) {
            eprintln!("pod gc: deleted {ns}/{name}: node no longer exists");
            deleted += 1;
        }
    }
    for pod in &pods {
        let Some(owners) = pod["metadata"]["ownerReferences"].as_array() else {
            continue;
        };
        if owners.is_empty() {
            continue;
        }
        let ns = pod["metadata"]["namespace"].as_str().unwrap_or("default");
        let pod_name = pod["metadata"]["name"].as_str().unwrap_or("");
        let has_live_owner = owners.iter().any(|o| {
            let kind = o["kind"].as_str().unwrap_or("");
            let oname = o["name"].as_str().unwrap_or("");
            let list = match kind {
                "Deployment" => deployments,
                "DaemonSet" => daemonsets,
                "StatefulSet" => statefulsets,
                "Job" => jobs,
                _ => return true, // unknown owner kind: do not GC
            };
            list.iter().any(|obj| {
                obj["metadata"]["namespace"].as_str().unwrap_or("default") == ns
                    && obj["metadata"]["name"].as_str() == Some(oname)
            })
        });
        if !has_live_owner && !pod_name.is_empty() {
            let path = format!("/api/v1/namespaces/{ns}/pods/{pod_name}");
            let _ = client.request("DELETE", &path, &[], std::time::Duration::from_secs(5));
            deleted += 1;
        }
    }
    for (ns, pod_name) in surplus_pods(&pods, deployments, statefulsets) {
        let path = format!("/api/v1/namespaces/{ns}/pods/{pod_name}");
        if matches!(client.request("DELETE", &path, &[], std::time::Duration::from_secs(5)), Ok((code, _)) if code < 300) {
            eprintln!("scale down: deleted {ns}/{pod_name}");
            deleted += 1;
        }
    }
    Ok(deleted)
}

/// Pods at ordinals at or above their owner's `spec.replicas`. Deployments
/// lose them all at once; a StatefulSet loses its highest ordinal only, and
/// none while one is still terminating.
fn surplus_pods(pods: &[Value], deployments: &[Value], statefulsets: &[Value]) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut sts_surplus: HashMap<(String, String), Vec<(u64, String, bool)>> = HashMap::new();
    for pod in pods {
        let ns = pod["metadata"]["namespace"].as_str().unwrap_or("default");
        let pod_name = pod["metadata"]["name"].as_str().unwrap_or("");
        let Some(owner) = pod["metadata"]["ownerReferences"]
            .as_array()
            .and_then(|o| o.iter().find(|o| o["controller"].as_bool() != Some(false)))
        else {
            continue;
        };
        let (kind, oname) = (owner["kind"].as_str().unwrap_or(""), owner["name"].as_str().unwrap_or(""));
        let list = match kind {
            "Deployment" => deployments,
            "StatefulSet" => statefulsets,
            _ => continue,
        };
        let Some(obj) = list.iter().find(|obj| {
            obj["metadata"]["namespace"].as_str().unwrap_or("default") == ns
                && obj["metadata"]["name"].as_str() == Some(oname)
        }) else {
            continue;
        };
        let Some(ordinal) = pod_name
            .strip_prefix(oname)
            .and_then(|rest| rest.strip_prefix('-'))
            .and_then(|i| i.parse::<u64>().ok())
        else {
            continue;
        };
        let replicas = number(&obj["spec"]["replicas"]).unwrap_or(1);
        if ordinal < replicas {
            continue;
        }
        let terminating = !pod["metadata"]["deletionTimestamp"].is_null();
        if kind == "Deployment" {
            if !terminating {
                out.push((ns.to_string(), pod_name.to_string()));
            }
        } else {
            sts_surplus
                .entry((ns.to_string(), oname.to_string()))
                .or_default()
                .push((ordinal, pod_name.to_string(), terminating));
        }
    }
    for ((ns, _), mut surplus) in sts_surplus {
        if surplus.iter().any(|(_, _, terminating)| *terminating) {
            continue;
        }
        surplus.sort();
        if let Some((_, pod_name, _)) = surplus.pop() {
            out.push((ns, pod_name));
        }
    }
    out.sort();
    out
}

/// `Some(true)` for a succeeded Job, `Some(false)` for a failed one.
fn job_finished(job: &Value) -> Option<bool> {
    let condition = |kind: &str| {
        job["status"]["conditions"].as_array().is_some_and(|conditions| {
            conditions
                .iter()
                .any(|c| c["type"].as_str() == Some(kind) && c["status"].as_str() == Some("True"))
        })
    };
    if condition("Complete") {
        return Some(true);
    }
    let failed = job["status"]["failed"].as_u64().unwrap_or(0);
    let active = job["status"]["active"].as_u64().unwrap_or(0);
    (condition("Failed") || (failed > 0 && active == 0)).then_some(false)
}

/// Controllers recreate a pod under the same name right after deleting it,
/// so they skip the graceful window; the node's kubelet housekeeping stops
/// the old containers.
fn recreate_delete(path: &str) -> String {
    format!("{path}?gracePeriodSeconds=0")
}

fn delete_job(client: &Client, job: &Value) {
    let ns = namespace_of(job);
    let name = job["metadata"]["name"].as_str().unwrap_or("");
    let timeout = std::time::Duration::from_secs(5);
    for index in 0..job["spec"]["completions"].as_u64().unwrap_or(1) {
        let pod = format!("/api/v1/namespaces/{ns}/pods/{name}-{index}");
        let _ = client.request("DELETE", &recreate_delete(&pod), &[], timeout);
    }
    let _ = client.request("DELETE", &format!("/apis/batch/v1/namespaces/{ns}/jobs/{name}"), &[], timeout);
}

fn job_ref(job: &Value) -> Value {
    json!({
        "apiVersion": "batch/v1",
        "kind": "Job",
        "name": job["metadata"]["name"],
        "namespace": job["metadata"]["namespace"],
        "uid": job["metadata"]["uid"],
    })
}

/// CronJob controller: start a Job for the latest scheduled time not yet run,
/// honour `concurrencyPolicy`, `startingDeadlineSeconds` and the job history
/// limits, and keep `status.active` / `lastScheduleTime` current.
fn ensure_cronjobs(client: &Client, jobs: &[Value]) -> Result<usize, ApiError> {
    let cronjobs = list_items(client, "/apis/batch/v1/cronjobs")?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let rfc3339 = |secs: u64| crate::store::unix_secs_rfc3339(secs as i64);
    let mut spawned = 0usize;
    for cj in cronjobs {
        let ns = namespace_of(&cj);
        let name = cj["metadata"]["name"].as_str().unwrap_or("cronjob");
        let uid = cj["metadata"]["uid"].as_str().unwrap_or("");
        let mut owned: Vec<&Value> = jobs
            .iter()
            .filter(|job| namespace_of(job) == ns)
            .filter(|job| {
                job["metadata"]["ownerReferences"].as_array().is_some_and(|refs| {
                    refs.iter().any(|r| {
                        r["kind"].as_str() == Some("CronJob")
                            && r["name"].as_str() == Some(name)
                            && (uid.is_empty() || r["uid"].as_str().map_or(true, |u| u == uid))
                    })
                })
            })
            .collect();
        owned.sort_by_key(|job| {
            (
                job["metadata"]["creationTimestamp"].as_str().unwrap_or("").to_string(),
                job["metadata"]["name"].as_str().unwrap_or("").to_string(),
            )
        });

        let limit = |key: &str, default: u64| cj["spec"][key].as_u64().unwrap_or(default) as usize;
        let mut kept = Vec::new();
        for (success, keep) in [
            (true, limit("successfulJobsHistoryLimit", 3)),
            (false, limit("failedJobsHistoryLimit", 1)),
        ] {
            let finished: Vec<&Value> =
                owned.iter().copied().filter(|job| job_finished(job) == Some(success)).collect();
            let excess = finished.len().saturating_sub(keep);
            for job in &finished[..excess] {
                delete_job(client, job);
            }
            kept.extend_from_slice(&finished[excess..]);
        }
        let mut active: Vec<&Value> = owned.iter().copied().filter(|job| job_finished(job).is_none()).collect();

        let mut status = if cj["status"].is_object() { cj["status"].clone() } else { json!({}) };
        let last_success = kept
            .iter()
            .filter(|job| job_finished(job) == Some(true))
            .filter_map(|job| job["status"]["completionTime"].as_str())
            .max();
        if let Some(time) = last_success {
            status["lastSuccessfulTime"] = json!(time);
        }

        let mut created: Option<Value> = None;
        let schedule = cj["spec"]["schedule"].as_str().unwrap_or("");
        let due = (!cj["spec"]["suspend"].as_bool().unwrap_or(false))
            .then(|| crate::cron::Schedule::parse(schedule))
            .flatten()
            .and_then(|schedule| {
                let since = status["lastScheduleTime"]
                    .as_str()
                    .or_else(|| cj["metadata"]["creationTimestamp"].as_str())
                    .and_then(crate::kubectl::parse_rfc3339_secs)
                    .unwrap_or(now.saturating_sub(60));
                let since = match cj["spec"]["startingDeadlineSeconds"].as_u64() {
                    Some(deadline) => since.max(now.saturating_sub(deadline + 1)),
                    None => since,
                };
                schedule.latest(now, since)
            });
        if let Some(scheduled) = due {
            let job_name = format!("{name}-{}", scheduled / 60);
            let job_path = format!("/apis/batch/v1/namespaces/{ns}/jobs/{job_name}");
            let policy = cj["spec"]["concurrencyPolicy"].as_str().unwrap_or("Allow");
            let exists = owned.iter().any(|job| job["metadata"]["name"].as_str() == Some(&job_name))
                || client.get_json(&job_path).is_ok();
            if exists {
                status["lastScheduleTime"] = json!(rfc3339(scheduled));
            } else if policy == "Forbid" && !active.is_empty() {
                // Upstream leaves lastScheduleTime alone and starts the run once
                // the active job finishes, if it is still within the deadline.
            } else {
                if policy == "Replace" {
                    for job in active.drain(..) {
                        delete_job(client, job);
                    }
                }
                let template = &cj["spec"]["jobTemplate"];
                let mut annotations = template["metadata"]["annotations"].as_object().cloned().unwrap_or_default();
                annotations.insert(
                    "batch.kubernetes.io/cronjob-scheduled-timestamp".into(),
                    json!(rfc3339(scheduled)),
                );
                let job = json!({
                    "apiVersion": "batch/v1",
                    "kind": "Job",
                    "metadata": {
                        "name": job_name,
                        "namespace": ns,
                        "labels": template["metadata"]["labels"].as_object().cloned().unwrap_or_default(),
                        "annotations": annotations,
                        "ownerReferences": [owner_ref(&cj, "batch/v1", "CronJob")]
                    },
                    "spec": template["spec"].clone()
                });
                if client.put_json(&job_path, &job).is_ok() {
                    status["lastScheduleTime"] = json!(rfc3339(scheduled));
                    created = client.get_json(&job_path).ok();
                    emit_event(
                        client,
                        &ns,
                        "CronJob",
                        name,
                        "SuccessfulCreate",
                        &format!("Created job {job_name}"),
                        "cronjob-controller",
                    );
                    spawned += 1;
                }
            }
        }
        let refs: Vec<Value> = active.iter().copied().chain(created.as_ref()).map(job_ref).collect();
        status["active"] = json!(refs);
        if status != cj["status"] {
            let mut updated = cj.clone();
            updated["status"] = status;
            let _ = client.put_json(&format!("/apis/batch/v1/namespaces/{ns}/cronjobs/{name}"), &updated);
        }
    }
    Ok(spawned)
}

/// Acquire or renew a `coordination.k8s.io/v1` Lease for HA leader election.
/// Returns `true` when `holder_id` holds the lease.
pub fn acquire_or_renew_lease(
    client: &Client,
    namespace: &str,
    name: &str,
    holder_id: &str,
    ttl_secs: u64,
) -> Result<bool, ApiError> {
    let path = format!("/apis/coordination.k8s.io/v1/namespaces/{namespace}/leases/{name}");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    match client.get_json(&path) {
        Ok(mut lease) => {
            let holder = lease["spec"]["holderIdentity"].as_str().unwrap_or("");
            let renew_epoch = lease["metadata"]["annotations"]["pertisk.io/renew-epoch"]
                .as_str()
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            if holder != holder_id && now < renew_epoch.saturating_add(ttl_secs) {
                return Ok(false);
            }
            lease["spec"]["holderIdentity"] = json!(holder_id);
            lease["spec"]["leaseDurationSeconds"] = json!(ttl_secs);
            lease["metadata"]["annotations"]["pertisk.io/renew-epoch"] = json!(now.to_string());
            // The PUT carries the resourceVersion we read, so a contender that
            // wrote in between makes this 409 instead of both claiming the lock.
            return match client.put_json(&path, &lease) {
                Ok(_) => Ok(true),
                Err(ApiError::Status { code: 409, .. }) => Ok(false),
                Err(err) => Err(err),
            };
        }
        Err(ApiError::Status { code: 404, .. }) => {}
        Err(err) => return Err(err),
    }
    let lease = json!({
        "apiVersion": "coordination.k8s.io/v1",
        "kind": "Lease",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "annotations": {
                "pertisk.io/renew-epoch": now.to_string()
            }
        },
        "spec": {
            "holderIdentity": holder_id,
            "leaseDurationSeconds": ttl_secs
        }
    });
    let collection = format!("/apis/coordination.k8s.io/v1/namespaces/{namespace}/leases");
    let body = serde_json::to_vec(&lease).map_err(ApiError::message)?;
    let (status, response) =
        client.request("POST", &collection, &body, std::time::Duration::from_secs(2))?;
    match status {
        200..=299 => Ok(true),
        409 => Ok(false),
        _ => Err(ApiError::Status {
            code: status,
            body: String::from_utf8_lossy(&response).into_owned(),
        }),
    }
}

/// Holder identity for Lease leader election: `<hostname>_<pid>`, so each
/// process on each master is distinct. `HOSTNAME` is unset under systemd and
/// for host-process static pods, and a shared fallback name let every
/// replica believe it held the lock.
pub fn leader_identity() -> String {
    let host = std::env::var("HOSTNAME")
        .ok()
        .filter(|h| !h.is_empty())
        .or_else(|| {
            std::fs::read_to_string("/proc/sys/kernel/hostname")
                .ok()
                .map(|h| h.trim().to_string())
                .filter(|h| !h.is_empty())
        })
        .unwrap_or_else(|| "unknown".into());
    format!("{host}_{}", std::process::id())
}

pub(crate) fn emit_event(
    client: &Client,
    namespace: &str,
    kind: &str,
    name: &str,
    reason: &str,
    message: &str,
    component: &str,
) {
    let event_name = format!("{name}.{}", reason.to_lowercase());
    let now = crate::store::now_rfc3339();
    let event_type = if reason.starts_with("Failed") || reason == "Unhealthy" {
        "Warning"
    } else {
        "Normal"
    };
    let event = json!({
        "apiVersion": "v1",
        "kind": "Event",
        "metadata": {
            "name": event_name,
            "namespace": namespace
        },
        "involvedObject": {
            "kind": kind,
            "name": name,
            "namespace": namespace
        },
        "type": event_type,
        "reason": reason,
        "message": message,
        "firstTimestamp": now,
        "lastTimestamp": now,
        "source": { "component": component }
    });
    let _ = client.put_json(
        &format!("/api/v1/namespaces/{namespace}/events/{event_name}"),
        &event,
    );
}

pub(crate) fn list_items(client: &Client, path: &str) -> Result<Vec<Value>, ApiError> {
    let list = client.get_json(path)?;
    Ok(list["items"].as_array().cloned().unwrap_or_default())
}

fn namespace_of(object: &Value) -> String {
    object["metadata"]["namespace"]
        .as_str()
        .unwrap_or("default")
        .to_string()
}

fn template_labels(owner: &Value, name: &str) -> Value {
    let mut labels = owner["spec"]["template"]["metadata"]["labels"]
        .as_object()
        .cloned()
        .unwrap_or_default();
    if labels.is_empty() {
        labels.insert("app".into(), json!(name));
    }
    Value::Object(labels)
}

/// Copy the full pod template spec so workloads keep hostNetwork, volumes,
/// serviceAccountName, tolerations, and probes — not only containers.
fn pod_spec_from_template(template_spec: &Value, node_name: Option<&str>) -> Value {
    let mut spec = if template_spec.is_object() {
        template_spec.clone()
    } else {
        json!({})
    };
    if let Some(node) = node_name {
        spec["nodeName"] = json!(node);
    }
    spec
}

/// Ready for workload status: Ready condition True, else all containers ready
/// while phase is Running. Phase alone is not enough (probes can fail).
pub(crate) fn pod_is_ready(pod: &Value) -> bool {
    if let Some(conditions) = pod["status"]["conditions"].as_array() {
        if let Some(ready) = conditions.iter().find(|c| c["type"] == "Ready") {
            return ready["status"] == "True";
        }
    }
    if pod["status"]["phase"].as_str() != Some("Running") {
        return false;
    }
    match pod["status"]["containerStatuses"].as_array() {
        Some(statuses) if !statuses.is_empty() => statuses.iter().all(|c| c["ready"] == true),
        _ => false,
    }
}

fn labels_match(pod_labels: &Value, selector: &serde_json::Map<String, Value>) -> bool {
    let Some(pod_labels) = pod_labels.as_object() else {
        return false;
    };
    selector.iter().all(|(key, expected)| pod_labels.get(key) == Some(expected))
}

/// Map Service.spec.ports to Endpoints ports (pod target port numbers).
fn resolve_endpoint_ports(service: &Value, matching_pods: &[Value]) -> Vec<Value> {
    let running: Vec<&Value> = matching_pods
        .iter()
        .filter(|pod| {
            pod["status"]["phase"].as_str() == Some("Running")
                && service["spec"]["selector"]
                    .as_object()
                    .is_some_and(|sel| labels_match(&pod["metadata"]["labels"], sel))
        })
        .collect();
    service["spec"]["ports"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|p| {
            let protocol = p["protocol"].as_str().unwrap_or("TCP");
            let target = resolve_target_port(&p, &running);
            json!({
                "name": p["name"].as_str().unwrap_or(""),
                "protocol": protocol,
                "port": target
            })
        })
        .collect()
}

fn resolve_target_port(service_port: &Value, pods: &[&Value]) -> u64 {
    if let Some(n) = number(&service_port["targetPort"]) {
        return n;
    }
    if let Some(name) = service_port["targetPort"].as_str() {
        for pod in pods {
            for container in pod["spec"]["containers"].as_array().into_iter().flatten() {
                for cp in container["ports"].as_array().into_iter().flatten() {
                    if cp["name"].as_str() == Some(name)
                        && cp["protocol"]
                            .as_str()
                            .unwrap_or("TCP")
                            .eq_ignore_ascii_case(service_port["protocol"].as_str().unwrap_or("TCP"))
                    {
                        if let Some(n) = number(&cp["containerPort"]) {
                            return n;
                        }
                    }
                }
            }
        }
    }
    number(&service_port["port"]).unwrap_or(0)
}

fn endpoint_targets(endpoints: &Value, protocol: &str, service_port: u64) -> String {
    let Some(addresses) = endpoints["subsets"][0]["addresses"].as_array() else {
        return "no endpoints".into();
    };
    if addresses.is_empty() {
        return "no endpoints".into();
    }
    let target_port = endpoints["subsets"][0]["ports"]
        .as_array()
        .and_then(|ports| {
            ports.iter().find(|port| {
                port["protocol"]
                    .as_str()
                    .unwrap_or("TCP")
                    .eq_ignore_ascii_case(protocol)
            })
        })
        .and_then(|port| number(&port["port"]))
        .unwrap_or(service_port);
    addresses
        .iter()
        .map(|address| {
            format!(
                "{}:{target_port}@{}",
                address["ip"].as_str().unwrap_or(""),
                address["nodeName"].as_str().unwrap_or("")
            )
        })
        .collect::<Vec<_>>()
        .join(",")
}

pub(crate) fn number(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_f64().map(|number| number as u64))
}

fn pod_ip(name: &str) -> String {
    let mut hash = 0u32;
    for byte in name.bytes() {
        hash = hash.wrapping_mul(31).wrapping_add(u32::from(byte));
    }
    format!("10.244.0.{}", (hash % 200) + 2)
}

/// Upstream kubelet crash backoff: 10s doubling to 5m, reset after 10m of uptime.
const BACKOFF_INITIAL: std::time::Duration = std::time::Duration::from_secs(10);
const BACKOFF_MAX: std::time::Duration = std::time::Duration::from_secs(300);
const BACKOFF_RESET: std::time::Duration = std::time::Duration::from_secs(600);

#[derive(Debug, Default)]
struct CrashBackoff {
    streak: u32,
    /// Set while the exited container waits for its restart.
    exited_at: Option<std::time::Instant>,
    started_at: Option<std::time::Instant>,
}

#[derive(Debug, PartialEq, Eq)]
enum RestartGate {
    Wait { delay: std::time::Duration, newly_exited: bool },
    Restart,
}

fn crash_backoffs() -> &'static std::sync::Mutex<std::collections::HashMap<String, CrashBackoff>> {
    static MAP: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, CrashBackoff>>> =
        std::sync::OnceLock::new();
    MAP.get_or_init(Default::default)
}

fn backoff_delay(streak: u32) -> std::time::Duration {
    let shift = streak.saturating_sub(1).min(10);
    (BACKOFF_INITIAL * (1u32 << shift)).min(BACKOFF_MAX)
}

/// Decide what to do with an exited container that its restartPolicy wants
/// running again. `backing_off` is the published status (survives a kubelet
/// restart, which loses this in-memory state, so the exit is not counted twice).
fn restart_gate(entry: &mut CrashBackoff, backing_off: bool, now: std::time::Instant) -> RestartGate {
    let newly_exited = entry.exited_at.is_none();
    if newly_exited {
        let ran_long = entry
            .started_at
            .is_some_and(|t| now.saturating_duration_since(t) >= BACKOFF_RESET);
        entry.streak = if ran_long { 1 } else { entry.streak.saturating_add(1).max(1) };
        entry.exited_at = Some(now);
    }
    let delay = backoff_delay(entry.streak);
    let exited_at = entry.exited_at.unwrap_or(now);
    if now.saturating_duration_since(exited_at) >= delay {
        entry.exited_at = None;
        entry.started_at = Some(now);
        return RestartGate::Restart;
    }
    RestartGate::Wait {
        delay,
        newly_exited: newly_exited && !backing_off,
    }
}

fn start_app_container(
    client: &Client,
    ns: &str,
    name: &str,
    pod: &Value,
    ip: &mut String,
    ipv6: &mut String,
    verb: &str,
) -> Option<(&'static str, String)> {
    match crate::cri::start_container(ns, name, pod) {
        crate::cri::StartOutcome::Started {
            image,
            pod_ip,
            pod_ipv6,
        } => {
            if let Some(real) = pod_ip {
                *ip = real;
            }
            if let Some(real) = pod_ipv6 {
                *ipv6 = real;
            }
            emit_event(
                client,
                ns,
                "Pod",
                name,
                "Pulled",
                &format!("Container image \"{image}\" {verb}"),
                "kubelet",
            );
            None
        }
        crate::cri::StartOutcome::ImagePullError(msg) => {
            emit_event(client, ns, "Pod", name, "Failed", &msg, "kubelet");
            Some(("ImagePullBackOff", msg))
        }
        crate::cri::StartOutcome::CreateError(msg) => {
            emit_event(client, ns, "Pod", name, "Failed", &msg, "kubelet");
            Some(("CreateContainerError", msg))
        }
        // Image pods must not be marked Running without a runtime.
        crate::cri::StartOutcome::NoRuntime => Some((
            "CreateContainerError",
            "no container runtime available for this pod".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pods_on_deleted_nodes_are_collected_after_grace() {
        let pod = |name: &str, node: &str| {
            json!({"metadata": {"namespace": "kube-system", "name": name, "uid": name},
                   "spec": {"nodeName": node}})
        };
        let pods = vec![pod("on-live", "wk-1"), pod("on-gone", "wk-4"), pod("unscheduled", "")];
        let nodes = vec!["wk-1".to_string()];
        let mut seen = HashMap::new();
        let t0 = std::time::Instant::now();
        assert!(orphaned_pods(&pods, &nodes, &mut seen, t0).is_empty(), "quarantine first");
        let later = t0 + ORPHAN_POD_GRACE;
        assert_eq!(
            orphaned_pods(&pods, &nodes, &mut seen, later),
            vec![("kube-system".to_string(), "on-gone".to_string())]
        );
        assert!(orphaned_pods(&pods, &[], &mut seen, later).is_empty(), "empty node list is not trusted");
        assert!(seen.is_empty());
        let back = vec!["wk-1".to_string(), "wk-4".to_string()];
        orphaned_pods(&pods, &nodes, &mut seen, later);
        assert!(orphaned_pods(&pods, &back, &mut seen, later).is_empty());
        assert!(seen.is_empty(), "node came back: quarantine resets");
    }

    #[test]
    fn scale_down_removes_pods_above_replicas() {
        let owner = |kind: &str, name: &str, replicas: u64| {
            json!({"kind": kind, "metadata": {"namespace": "ns", "name": name}, "spec": {"replicas": replicas}})
        };
        let pod = |name: &str, kind: &str, oname: &str, terminating: bool| {
            let mut pod = json!({"metadata": {"namespace": "ns", "name": name,
                "ownerReferences": [{"kind": kind, "name": oname, "controller": true}]}});
            if terminating {
                pod["metadata"]["deletionTimestamp"] = json!("2026-12-23T00:00:00Z");
            }
            pod
        };
        let deployments = vec![owner("Deployment", "web", 1), owner("Deployment", "dns", 0)];
        let statefulsets = vec![owner("StatefulSet", "db", 1)];
        let pods = vec![
            pod("web-0", "Deployment", "web", false),
            pod("web-1", "Deployment", "web", false),
            pod("web-2", "Deployment", "web", true),
            pod("dns-0", "Deployment", "dns", false),
            pod("web-api-3", "Deployment", "web-api", false),
            pod("db-0", "StatefulSet", "db", false),
            pod("db-1", "StatefulSet", "db", false),
            pod("db-2", "StatefulSet", "db", false),
        ];
        let ns = |n: &str| ("ns".to_string(), n.to_string());
        assert_eq!(
            surplus_pods(&pods, &deployments, &statefulsets),
            vec![ns("db-2"), ns("dns-0"), ns("web-1")],
            "deployments shed every surplus pod; statefulsets the highest ordinal first"
        );
        let mut draining = pods.clone();
        draining[7] = pod("db-2", "StatefulSet", "db", true);
        assert_eq!(
            surplus_pods(&draining, &deployments, &statefulsets),
            vec![ns("dns-0"), ns("web-1")],
            "next ordinal waits for db-2 to finish terminating"
        );
    }

    #[test]
    fn template_changes_mark_pods_outdated() {
        let template = json!({"metadata": {"labels": {"app": "x"}}, "spec": {"containers": [{"name": "c", "image": "a:1"}]}});
        let hash = template_hash(&template);
        assert_eq!(hash.len(), 10);
        assert_eq!(hash, template_hash(&template.clone()), "stable");
        let mut changed = template.clone();
        changed["spec"]["containers"][0]["env"] = json!([{"name": "K", "value": "v"}]);
        assert_ne!(hash, template_hash(&changed), "set env changes the hash");

        let pod = |labels: Value, restarted: Option<&str>| {
            let mut pod = json!({"metadata": {"labels": labels}});
            if let Some(r) = restarted {
                pod["metadata"]["annotations"] = json!({"kubectl.kubernetes.io/restartedAt": r});
            }
            pod
        };
        let label = POD_TEMPLATE_HASH;
        assert_eq!(pod_revision(&pod(json!({label: hash}), None), label, &hash, ""), PodRevision::Current);
        assert_eq!(pod_revision(&pod(json!({label: "old"}), None), label, &hash, ""), PodRevision::Outdated);
        assert_eq!(pod_revision(&pod(json!({"app": "x"}), None), label, &hash, ""), PodRevision::Unlabelled);
        assert_eq!(
            pod_revision(&pod(json!({label: hash}), Some("t1")), label, &hash, "t2"),
            PodRevision::Outdated,
            "rollout restart"
        );
    }

    #[test]
    fn rolling_updates_respect_max_unavailable() {
        let mut budget = RollBudget { unavailable: 0, max: 1 };
        assert!(budget.take(true));
        assert!(!budget.take(true), "one Ready pod down at a time");
        assert!(budget.take(false), "replacing a broken pod is free");
        let mut on_delete = RollBudget { unavailable: 0, max: 0 };
        assert!(!on_delete.take(false));

        assert_eq!(daemonset_roll_max(&json!({}), 6), 1);
        assert_eq!(daemonset_roll_max(&json!({"spec": {"updateStrategy": {"rollingUpdate": {"maxUnavailable": "34%"}}}}), 6), 3);
        assert_eq!(daemonset_roll_max(&json!({"spec": {"updateStrategy": {"rollingUpdate": {"maxUnavailable": 0}}}}), 6), 1);
        assert_eq!(daemonset_roll_max(&json!({"spec": {"updateStrategy": {"type": "OnDelete"}}}), 6), 0);

        assert_eq!(deployment_roll_max(&json!({}), 2), 1, "25% of 2 rounds to 0; no surge, so 1");
        assert_eq!(deployment_roll_max(&json!({}), 8), 2);
        assert_eq!(deployment_roll_max(&json!({"spec": {"strategy": {"type": "Recreate"}}}), 3), 3);
    }

    #[test]
    fn scheduler_spreads_replicas_of_one_owner_across_nodes() {
        let pod = json!({"metadata": {"ownerReferences": [
            {"kind": "ReplicaSet", "name": "x", "uid": "rs", "controller": false},
            {"kind": "Deployment", "name": "coredns", "uid": "dep", "controller": true}
        ]}});
        assert_eq!(spread_owner(&pod).as_deref(), Some("dep"));
        assert_eq!(spread_owner(&json!({"metadata": {}})), None);

        let eligible = ["cp-1", "cp-2", "cp-3"];
        let busy = |n: &str| match n {
            "cp-1" => 9,
            "cp-2" => 5,
            _ => 2,
        };
        let pick = |owned: &[&str]| {
            pick_spread_node(&eligible, |n| (owned.iter().filter(|o| **o == n).count() as u64, busy(n)))
        };
        assert_eq!(pick(&["cp-1"]), Some("cp-3"), "away from the replica, then least busy");
        assert_eq!(pick(&["cp-1", "cp-3"]), Some("cp-2"));
        assert_eq!(pick(&["cp-1", "cp-3", "cp-2"]), Some("cp-3"), "all hold one: least busy wins");
        assert_eq!(pick_spread_node(&["b", "a"], |_| (0, 0)), Some("a"), "ties break by name");
        assert_eq!(pick_spread_node(&[], |_| (0, 0)), None);
    }

    #[test]
    fn node_pods_own_current_uids_and_static_pods_only() {
        let pods = vec![
            json!({"metadata": {"namespace": "default", "name": "tick", "uid": "new"}, "spec": {"nodeName": "wk-1"}}),
            json!({"metadata": {"namespace": "default", "name": "elsewhere", "uid": "e"}, "spec": {"nodeName": "wk-2"}}),
            json!({"metadata": {"namespace": "kube-system", "name": "kube-vip-cp-1", "uid": "mirror",
                    "annotations": {"kubernetes.io/config.mirror": "static"}}, "spec": {"nodeName": "wk-1"}}),
        ];
        let owned = NodePods::new(&pods, "wk-1");
        assert!(owned.owns("default", "tick", "new"));
        assert!(!owned.owns("default", "tick", "old"), "earlier pod of the same name");
        assert!(!owned.owns("default", "elsewhere", "e"), "bound to another node");
        assert!(owned.owns("kube-system", "kube-vip-cp-1", "manifest-uid"), "static pod by name");
        assert!(owned.owns("kube-system", "kube-vip-cp-2", "kube-vip-cp-2"), "started from manifest before the API");
        assert!(!owned.owns("default", "gone", "g"));
    }

    #[test]
    fn pod_log_dirs_parse_namespace_name_uid() {
        assert_eq!(
            parse_pod_log_dir("default_tick_0b1c-22"),
            Some(("default", "tick", "0b1c-22"))
        );
        assert_eq!(parse_pod_log_dir("default_tick"), None);
        assert_eq!(parse_pod_log_dir("default_tick_"), None);
        assert_eq!(parse_pod_log_dir("a_b_c_d"), None);
    }

    #[test]
    fn node_orphans_are_removed_only_after_grace() {
        let mut seen = HashMap::new();
        let t0 = std::time::Instant::now();
        let both = || vec!["sandbox x".to_string(), "logs y".to_string()];
        assert!(expired_orphans(both(), &mut seen, t0).is_empty(), "quarantine first");
        let later = t0 + NODE_ORPHAN_GRACE;
        assert!(expired_orphans(vec!["logs y".into()], &mut seen, later).contains(&"logs y".to_string()));
        assert!(!seen.contains_key("sandbox x"), "claimed again: forgotten");
        assert!(expired_orphans(both(), &mut seen, later).len() == 1, "sandbox x restarts its grace");
    }

    #[test]
    fn cri_times_drop_sub_second_precision() {
        assert_eq!(cri_time("2026-12-24T03:34:52.123456789Z").as_deref(), Some("2026-12-24T03:34:52Z"));
        assert_eq!(cri_time("2026-12-24T03:34:52Z").as_deref(), Some("2026-12-24T03:34:52Z"));
        assert_eq!(cri_time(""), None);
    }

    #[test]
    fn sidecar_restarts_follow_policy_and_back_off() {
        let state = |running: bool, code: Option<i64>, finished: &str| crate::cri::ContainerRuntimeState {
            running,
            exit_code: code,
            reason: String::new(),
            started_at: "2026-12-22T10:00:00Z".into(),
            finished_at: finished.into(),
        };
        let now = crate::kubectl::parse_rfc3339_secs("2026-12-22T10:01:00Z").unwrap();
        assert_eq!(sidecar_decision(None, 0, "Always", now), SidecarDecision::Create);
        assert_eq!(
            sidecar_decision(Some(&state(true, None, "")), 3, "Always", now),
            SidecarDecision::Running { started_at: "2026-12-22T10:00:00Z".into() }
        );
        let crashed_55s_ago = state(false, Some(1), "2026-12-22T10:00:05Z");
        assert_eq!(sidecar_decision(Some(&crashed_55s_ago), 0, "Always", now), SidecarDecision::Restart);
        // 10s << 3 = 80s back-off after three restarts.
        assert_eq!(
            sidecar_decision(Some(&crashed_55s_ago), 3, "Always", now),
            SidecarDecision::BackOff { remaining_secs: 25 }
        );
        assert_eq!(
            sidecar_decision(Some(&crashed_55s_ago), 40, "Always", now),
            SidecarDecision::BackOff { remaining_secs: 245 },
            "capped at 5m"
        );
        let completed = state(false, Some(0), "2026-12-22T10:00:05Z");
        assert_eq!(sidecar_decision(Some(&completed), 0, "OnFailure", now), SidecarDecision::Terminated);
        assert_eq!(sidecar_decision(Some(&crashed_55s_ago), 0, "OnFailure", now), SidecarDecision::Restart);
        assert_eq!(sidecar_decision(Some(&crashed_55s_ago), 0, "Never", now), SidecarDecision::Terminated);
    }

    #[test]
    fn crash_backoff_doubles_caps_and_resets() {
        use std::time::{Duration, Instant};
        let t0 = Instant::now();
        let mut e = CrashBackoff::default();
        assert_eq!(
            restart_gate(&mut e, false, t0),
            RestartGate::Wait { delay: Duration::from_secs(10), newly_exited: true }
        );
        assert_eq!(
            restart_gate(&mut e, true, t0 + Duration::from_secs(5)),
            RestartGate::Wait { delay: Duration::from_secs(10), newly_exited: false }
        );
        assert_eq!(restart_gate(&mut e, true, t0 + Duration::from_secs(10)), RestartGate::Restart);
        // Crashes again quickly: 20s, then up to the 5m cap.
        let t1 = t0 + Duration::from_secs(12);
        assert_eq!(
            restart_gate(&mut e, false, t1),
            RestartGate::Wait { delay: Duration::from_secs(20), newly_exited: true }
        );
        assert_eq!(backoff_delay(6), Duration::from_secs(300));
        assert_eq!(backoff_delay(60), Duration::from_secs(300));
        // A kubelet restart mid-backoff must not count the same exit twice.
        let mut fresh = CrashBackoff::default();
        assert!(matches!(
            restart_gate(&mut fresh, true, t0),
            RestartGate::Wait { newly_exited: false, .. }
        ));
        // Ran 10 minutes since the last restart: streak resets to 10s.
        let mut long = CrashBackoff { streak: 5, exited_at: None, started_at: Some(t0) };
        assert_eq!(
            restart_gate(&mut long, false, t0 + Duration::from_secs(601)),
            RestartGate::Wait { delay: Duration::from_secs(10), newly_exited: true }
        );
    }

    #[test]
    fn pod_requests_and_host_ports() {
        let pod = json!({
            "spec": {
                "containers": [{
                    "resources": {"requests": {"cpu": "100m", "memory": "64Mi"}},
                    "ports": [{"hostPort": 80}, {"hostPort": 70000}]
                }],
                "initContainers": [{
                    "ports": [{"hostPort": 443}]
                }]
            }
        });
        assert_eq!(pod_requests(&pod), (100, 64 * 1024 * 1024));
        assert_eq!(pod_host_ports(&pod), vec![80, 443]);
        assert_eq!(pod_requests(&json!({})), (0, 0));
    }

    #[test]
    fn node_selector_and_taints() {
        let node = json!({"metadata": {"labels": {"disk": "ssd", "zone": "a"}}});
        assert!(node_matches_selector(&node, &json!({"disk": "ssd"})));
        assert!(!node_matches_selector(&node, &json!({"disk": "hdd"})));
        assert!(node_matches_selector(&node, &json!(null)));

        let taints = json!([{"key": "dedicated", "value": "gpu", "effect": "NoSchedule"}]);
        assert!(!pod_tolerates_taints(&json!([]), &taints));
        assert!(pod_tolerates_taints(
            &json!([{"key": "dedicated", "value": "gpu", "effect": "NoSchedule"}]),
            &taints
        ));
        assert!(pod_tolerates_taints(
            &json!([{"key": "dedicated", "operator": "Exists"}]),
            &taints
        ));
        assert!(pod_tolerates_taints(
            &json!([]),
            &json!([{"key": "x", "effect": "PreferNoSchedule"}])
        ));
        assert!(pod_tolerates_taints(&json!([]), &json!(null)));
    }

    #[test]
    fn labels_match_and_pod_ready() {
        let labels = json!({"app": "web", "tier": "front"});
        let mut selector = serde_json::Map::new();
        selector.insert("app".into(), json!("web"));
        assert!(labels_match(&labels, &selector));
        selector.insert("tier".into(), json!("back"));
        assert!(!labels_match(&labels, &selector));
        assert!(!labels_match(&json!(null), &selector));

        assert!(pod_is_ready(&json!({
            "status": {"conditions": [{"type": "Ready", "status": "True"}]}
        })));
        assert!(!pod_is_ready(&json!({
            "status": {"conditions": [{"type": "Ready", "status": "False"}]}
        })));
        assert!(pod_is_ready(&json!({
            "status": {
                "phase": "Running",
                "containerStatuses": [{"ready": true}, {"ready": true}]
            }
        })));
        assert!(!pod_is_ready(&json!({
            "status": {
                "phase": "Running",
                "containerStatuses": [{"ready": true}, {"ready": false}]
            }
        })));
        assert!(!pod_is_ready(&json!({"status": {"phase": "Pending"}})));
    }

    #[test]
    fn resolve_target_port_and_endpoint_targets() {
        let pods = [json!({
            "spec": {
                "containers": [{
                    "ports": [
                        {"name": "http", "containerPort": 8080, "protocol": "TCP"}
                    ]
                }]
            }
        })];
        let refs: Vec<&Value> = pods.iter().collect();
        assert_eq!(
            resolve_target_port(&json!({"targetPort": 9090}), &refs),
            9090
        );
        assert_eq!(
            resolve_target_port(
                &json!({"targetPort": "http", "protocol": "TCP", "port": 80}),
                &refs
            ),
            8080
        );
        assert_eq!(
            resolve_target_port(&json!({"port": 80}), &refs),
            80
        );

        let endpoints = json!({
            "subsets": [{
                "addresses": [
                    {"ip": "10.244.0.2", "nodeName": "worker"},
                    {"ip": "10.244.0.3", "nodeName": "worker-2"}
                ],
                "ports": [{"protocol": "TCP", "port": 8080}]
            }]
        });
        assert_eq!(
            endpoint_targets(&endpoints, "TCP", 80),
            "10.244.0.2:8080@worker,10.244.0.3:8080@worker-2"
        );
        assert_eq!(
            endpoint_targets(&json!({"subsets": [{"addresses": []}]}), "TCP", 80),
            "no endpoints"
        );
    }

    #[test]
    fn owner_ref_template_labels_pod_ip_number() {
        let owner = json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "web", "uid": "uid-1"},
            "spec": {"template": {"metadata": {"labels": {"app": "web"}}}}
        });
        let ore = owner_ref(&owner, "v1", "ReplicaSet");
        assert_eq!(ore["kind"], "Deployment");
        assert_eq!(ore["name"], "web");
        assert_eq!(ore["controller"], true);

        assert_eq!(template_labels(&owner, "web"), json!({"app": "web"}));
        assert_eq!(
            template_labels(&json!({"spec": {"template": {}}}), "fallback"),
            json!({"app": "fallback"})
        );

        assert_eq!(number(&json!(7)), Some(7));
        assert_eq!(number(&json!(7.9)), Some(7));
        assert_eq!(number(&json!("x")), None);

        let ip = pod_ip("web");
        assert!(ip.starts_with("10.244.0."));
        assert_eq!(pod_ip("web"), ip);
        assert_ne!(pod_ip("web"), pod_ip("db"));
    }

    #[test]
    fn namespace_template_spec_host_ip_and_endpoint_ports() {
        assert_eq!(
            namespace_of(&json!({"metadata": {"namespace": "kube-system"}})),
            "kube-system"
        );
        assert_eq!(namespace_of(&json!({})), "default");

        let spec = pod_spec_from_template(
            &json!({"containers": [{"name": "c"}], "hostNetwork": true}),
            Some("worker"),
        );
        assert_eq!(spec["nodeName"], "worker");
        assert_eq!(spec["hostNetwork"], true);
        assert_eq!(
            pod_spec_from_template(&json!(null), None),
            json!({})
        );

        assert_eq!(
            detect_host_ip("127.0.0.1:6443".parse().unwrap()),
            "127.0.0.1"
        );

        let pods = vec![json!({
            "metadata": {"labels": {"app": "web"}},
            "status": {"phase": "Running"},
            "spec": {
                "containers": [{
                    "ports": [{"name": "http", "containerPort": 8080, "protocol": "TCP"}]
                }]
            }
        })];
        let service = json!({
            "spec": {
                "selector": {"app": "web"},
                "ports": [
                    {"name": "http", "port": 80, "targetPort": "http", "protocol": "TCP"},
                    {"name": "metrics", "port": 9090, "targetPort": 9090, "protocol": "TCP"}
                ]
            }
        });
        let ports = resolve_endpoint_ports(&service, &pods);
        assert_eq!(ports.len(), 2);
        assert_eq!(ports[0]["port"], 8080);
        assert_eq!(ports[1]["port"], 9090);
    }
}

