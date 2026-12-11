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
    let nodes = ready_nodes(client)?;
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
    Ok(format!(
        "controllers: {deployment_pods} deployment pods, {daemonset_pods} daemonset pods, {statefulset_pods} statefulset pods, {job_pods} job pods, {endpoints} endpoints"
    ))
}

pub fn sync_scheduler(client: &Client) -> Result<String, ApiError> {
    let nodes = ready_nodes(client)?;
    let Some(node) = nodes.first() else {
        return Ok("scheduler bound 0 pods".into());
    };
    let pods = list_items(client, "/api/v1/pods")?;
    let mut bound = Vec::new();
    for mut pod in pods {
        if !pod["spec"]["nodeName"].as_str().unwrap_or("").is_empty() {
            continue;
        }
        let name = pod["metadata"]["name"].as_str().unwrap_or("").to_string();
        pod["spec"]["nodeName"] = json!(node);
        if pod["status"]["phase"].as_str().unwrap_or("").is_empty() {
            pod["status"]["phase"] = json!("Pending");
        }
        let path = object_path(&pod).map_err(ApiError::message)?;
        client.put_json(&path, &pod)?;
        let ns = pod["metadata"]["namespace"].as_str().unwrap_or("default");
        emit_event(
            client,
            ns,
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

pub fn mark_pods_running(client: &Client, node_name: &str) -> Result<usize, ApiError> {
    let pods = list_items(client, "/api/v1/pods")?;
    let host_ip = detect_host_ip(client.addr);
    let host_ipv6 = crate::kubelet_sync::detect_node_ipv6();
    let mut running = 0usize;
    for mut pod in pods {
        if pod["spec"]["nodeName"].as_str() != Some(node_name) {
            continue;
        }
        let name = pod["metadata"]["name"].as_str().unwrap_or("pod").to_string();
        let already = pod["status"]["phase"].as_str() == Some("Running")
            && pod["status"]["podIP"].as_str().is_some()
            && pod["status"]["containerStatuses"].is_array();
        let ip = pod_ip(&name);
        let ipv6 = pod_ipv6(&name);
        let started_at = pod["status"]["startTime"]
            .as_str()
            .or_else(|| pod["metadata"]["creationTimestamp"].as_str())
            .unwrap_or("2026-01-01T00:00:00Z")
            .to_string();
        let container_statuses: Vec<Value> = pod["spec"]["containers"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|c| {
                let cname = c["name"].as_str().unwrap_or("app");
                let image = c["image"].as_str().unwrap_or("");
                json!({
                    "name": cname,
                    "image": image,
                    "imageID": image,
                    "ready": true,
                    "started": true,
                    "restartCount": 0,
                    "state": {
                        "running": {
                            "startedAt": started_at
                        }
                    }
                })
            })
            .collect();
        pod["status"]["phase"] = json!("Running");
        pod["status"]["podIP"] = json!(ip);
        pod["status"]["podIPs"] = json!([{"ip": ip}, {"ip": ipv6}]);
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
            {"type": "Ready", "status": "True"},
            {"type": "ContainersReady", "status": "True"},
            {"type": "PodScheduled", "status": "True"}
        ]);
        pod["status"]["containerStatuses"] = json!(container_statuses);
        if !already {
            running += 1;
        }
        let path = object_path(&pod).map_err(ApiError::message)?;
        client.put_json(&path, &pod)?;
        if !already {
            let ns = pod["metadata"]["namespace"].as_str().unwrap_or("default");
            let pod_name = pod["metadata"]["name"].as_str().unwrap_or("");
            let host = pod["spec"]["nodeName"].as_str().unwrap_or("");
            if let Some(image) = maybe_start_container(ns, pod_name, &pod) {
                emit_event(
                    client,
                    ns,
                    "Pod",
                    pod_name,
                    "Pulled",
                    &format!("Container image \"{image}\" started via host runtime"),
                    "kubelet",
                );
            }
            emit_event(
                client,
                ns,
                "Pod",
                pod_name,
                "Started",
                &format!("Started pod {pod_name} on {host}"),
                "kubelet",
            );
        }
    }
    Ok(running)
}

fn ensure_deployment_pods(client: &Client, deployment: &Value) -> Result<usize, ApiError> {
    let replicas = number(&deployment["spec"]["replicas"]).unwrap_or(1);
    let namespace = namespace_of(deployment);
    let name = deployment["metadata"]["name"].as_str().unwrap_or("deploy");
    let labels = template_labels(deployment, name);
    let containers = deployment["spec"]["template"]["spec"]["containers"].clone();
    let restarted_at = deployment["spec"]["template"]["metadata"]["annotations"]
        ["kubectl.kubernetes.io/restartedAt"]
        .as_str()
        .unwrap_or("");
    let mut created = 0usize;
    let mut ready = 0u64;
    for index in 0..replicas {
        let pod_name = format!("{name}-{index}");
        let path = format!("/api/v1/namespaces/{namespace}/pods/{pod_name}");
        if let Ok(mut existing) = client.get_json(&path) {
            let pod_restarted = existing["metadata"]["annotations"]
                ["kubectl.kubernetes.io/restartedAt"]
                .as_str()
                .unwrap_or("");
            if pod_restarted == restarted_at {
                if existing["metadata"]["ownerReferences"].is_null() {
                    existing["metadata"]["ownerReferences"] =
                        json!([owner_ref(deployment, "apps/v1", "Deployment")]);
                    let _ = client.put_json(&path, &existing);
                }
                if existing["status"]["phase"].as_str() == Some("Running") {
                    ready += 1;
                }
                continue;
            }
            let _ = client.request("DELETE", &path, &[], std::time::Duration::from_secs(5));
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
            "spec": {"containers": containers},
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
    }
    let desired_status = json!({
        "replicas": replicas,
        "updatedReplicas": replicas,
        "readyReplicas": ready,
        "availableReplicas": ready
    });
    if deployment["status"] != desired_status {
        let mut updated = deployment.clone();
        updated["status"] = desired_status;
        let deploy_path = format!("/apis/apps/v1/namespaces/{namespace}/deployments/{name}");
        let _ = client.put_json(&deploy_path, &updated);
    }
    Ok(created)
}

fn ensure_statefulset_pods(client: &Client, sts: &Value) -> Result<usize, ApiError> {
    let replicas = sts["spec"]["replicas"].as_u64().unwrap_or(1);
    let namespace = namespace_of(sts);
    let name = sts["metadata"]["name"].as_str().unwrap_or("sts");
    let labels = template_labels(sts, name);
    let containers = sts["spec"]["template"]["spec"]["containers"].clone();
    let mut created = 0usize;
    let mut ready = 0u64;
    for index in 0..replicas {
        let pod_name = format!("{name}-{index}");
        let path = format!("/api/v1/namespaces/{namespace}/pods/{pod_name}");
        if let Ok(existing) = client.get_json(&path) {
            if existing["status"]["phase"].as_str() == Some("Running") {
                ready += 1;
            }
            continue;
        }
        let pod = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": pod_name,
                "namespace": namespace,
                "labels": labels
            },
            "spec": {"containers": containers},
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
    }
    let desired_status = json!({
        "replicas": replicas,
        "readyReplicas": ready,
        "currentReplicas": replicas,
        "updatedReplicas": replicas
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
    let containers = job["spec"]["template"]["spec"]["containers"].clone();
    let mut created = 0usize;
    let mut active = 0u64;
    let mut succeeded = 0u64;
    for index in 0..completions {
        let pod_name = format!("{name}-{index}");
        let path = format!("/api/v1/namespaces/{namespace}/pods/{pod_name}");
        if let Ok(existing) = client.get_json(&path) {
            match existing["status"]["phase"].as_str() {
                Some("Succeeded") => succeeded += 1,
                Some("Running" | "Pending") => active += 1,
                _ => {}
            }
            continue;
        }
        let pod = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": pod_name,
                "namespace": namespace,
                "labels": labels
            },
            "spec": {
                "restartPolicy": "Never",
                "containers": containers
            },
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
    let desired_status = json!({
        "active": active,
        "succeeded": succeeded
    });
    if job["status"] != desired_status {
        let mut updated = job.clone();
        updated["status"] = desired_status;
        let job_path = format!("/apis/batch/v1/namespaces/{namespace}/jobs/{name}");
        let _ = client.put_json(&job_path, &updated);
    }
    Ok(created)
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
    let labels = template_labels(daemonset, name);
    let containers = daemonset["spec"]["template"]["spec"]["containers"].clone();
    let mut created = 0usize;
    let mut ready = 0u64;
    for node in nodes {
        let pod_name = format!("{name}-{node}");
        let path = format!("/api/v1/namespaces/{namespace}/pods/{pod_name}");
        if let Ok(mut existing) = client.get_json(&path) {
            if existing["metadata"]["ownerReferences"].is_null() {
                existing["metadata"]["ownerReferences"] =
                    json!([owner_ref(daemonset, "apps/v1", "DaemonSet")]);
                let _ = client.put_json(&path, &existing);
            }
            if existing["status"]["phase"].as_str() == Some("Running") {
                ready += 1;
            }
            continue;
        }
        let pod = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": pod_name,
                "namespace": namespace,
                "labels": labels,
                "ownerReferences": [owner_ref(daemonset, "apps/v1", "DaemonSet")]
            },
            "spec": {
                "containers": containers,
                "nodeName": node
            },
            "status": {"phase": "Pending"}
        });
        client.put_json(&path, &pod)?;
        emit_event(
            client,
            &namespace,
            "DaemonSet",
            &name,
            "SuccessfulCreate",
            &format!("Created pod: {pod_name}"),
            "daemonset-controller",
        );
        created += 1;
    }
    let desired = nodes.len() as u64;
    let desired_status = json!({
        "desiredNumberScheduled": desired,
        "currentNumberScheduled": desired,
        "updatedNumberScheduled": desired,
        "numberReady": ready,
        "numberAvailable": ready,
        "numberMisscheduled": 0
    });
    if daemonset["status"] != desired_status {
        let mut updated = daemonset.clone();
        updated["status"] = desired_status;
        let ds_path = format!("/apis/apps/v1/namespaces/{namespace}/daemonsets/{name}");
        let _ = client.put_json(&ds_path, &updated);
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
    for pod in pods {
        if pod["status"]["phase"].as_str() != Some("Running") {
            continue;
        }
        let Some(ip) = pod["status"]["podIP"].as_str() else {
            continue;
        };
        if !labels_match(&pod["metadata"]["labels"], selector) {
            continue;
        }
        addresses.push(json!({
            "ip": ip,
            "nodeName": pod["spec"]["nodeName"].as_str().unwrap_or(""),
            "targetRef": {
                "kind": "Pod",
                "namespace": namespace,
                "name": pod["metadata"]["name"].as_str().unwrap_or("")
            }
        }));
    }
    let ports = service["spec"]["ports"].clone();
    let endpoints = json!({
        "apiVersion": "v1",
        "kind": "Endpoints",
        "metadata": {"name": name, "namespace": namespace},
        "subsets": [{
            "addresses": addresses,
            "ports": ports
        }]
    });
    client.put_json(
        &format!("/api/v1/namespaces/{namespace}/endpoints/{name}"),
        &endpoints,
    )?;
    Ok(true)
}

fn ready_nodes(client: &Client) -> Result<Vec<String>, ApiError> {
    let mut names = Vec::new();
    for node in list_items(client, "/api/v1/nodes")? {
        let ready = node["status"]["conditions"]
            .as_array()
            .is_some_and(|conditions| {
                conditions.iter().any(|condition| {
                    condition["type"] == "Ready" && condition["status"] == "True"
                })
            });
        if ready {
            if let Some(name) = node["metadata"]["name"].as_str() {
                names.push(name.to_string());
            }
        }
    }
    names.sort();
    Ok(names)
}

fn detect_host_ip(apiserver: std::net::SocketAddr) -> String {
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

fn maybe_start_container(namespace: &str, pod_name: &str, pod: &Value) -> Option<String> {
    crate::cri::start_container(namespace, pod_name, pod)
}

fn emit_event(
    client: &Client,
    namespace: &str,
    kind: &str,
    name: &str,
    reason: &str,
    message: &str,
    component: &str,
) {
    let event_name = format!("{name}.{}", reason.to_lowercase());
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
        "type": "Normal",
        "reason": reason,
        "message": message,
        "source": { "component": component }
    });
    let _ = client.put_json(
        &format!("/api/v1/namespaces/{namespace}/events/{event_name}"),
        &event,
    );
}

fn list_items(client: &Client, path: &str) -> Result<Vec<Value>, ApiError> {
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

fn labels_match(pod_labels: &Value, selector: &serde_json::Map<String, Value>) -> bool {
    let Some(pod_labels) = pod_labels.as_object() else {
        return false;
    };
    selector.iter().all(|(key, expected)| pod_labels.get(key) == Some(expected))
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

fn number(value: &Value) -> Option<u64> {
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

fn pod_ipv6(name: &str) -> String {
    let mut hash = 0u32;
    for byte in name.bytes() {
        hash = hash.wrapping_mul(31).wrapping_add(u32::from(byte));
    }
    format!("fd00:10:244::{:x}", (hash % 0xfe00) + 2)
}
