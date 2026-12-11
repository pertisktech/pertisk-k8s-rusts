use std::path::Path;
use std::time::Duration;

use serde::Deserialize;
use serde_json::Value;

use crate::store::object_path;
use crate::Client;
use crate::ApiError;

pub fn get(kubeconfig: &Path, resource: &str, namespace: &str, name: Option<&str>) -> Result<String, ApiError> {
    get_with_output(kubeconfig, resource, namespace, name, None)
}

pub fn get_with_output(
    kubeconfig: &Path,
    resource: &str,
    namespace: &str,
    name: Option<&str>,
    output: Option<&str>,
) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (plural, api_prefix, namespaced) = resolve_resource(resource)?;
    let path = if namespaced && namespace.is_empty() {
        // Empty namespace means every namespace (`kubectl get -A`).
        if name.is_some() {
            return Err(ApiError::message("a resource name needs a namespace; drop -A or pass -n"));
        }
        format!("{api_prefix}/{plural}")
    } else if namespaced {
        match name {
            Some(name) => format!("{api_prefix}/namespaces/{namespace}/{plural}/{name}"),
            None => format!("{api_prefix}/namespaces/{namespace}/{plural}"),
        }
    } else {
        match name {
            Some(name) => format!("{api_prefix}/{plural}/{name}"),
            None => format!("{api_prefix}/{plural}"),
        }
    };
    let object = client.get_json(&path)?;
    match output {
        Some("json") => serde_json::to_string_pretty(&object).map_err(ApiError::message),
        Some("yaml") => serde_yaml::to_string(&object).map_err(ApiError::message),
        Some("wide") => {
            if name.is_some() {
                Ok(table(&serde_json::json!({"kind": format!("{}List", object["kind"].as_str().unwrap_or("")), "items": [object]}), true))
            } else {
                Ok(table(&object, true))
            }
        }
        Some(other) => Err(ApiError::message(format!(
            "unsupported output format {other}; expected wide, json, or yaml"
        ))),
        None => {
            if name.is_some() {
                serde_yaml::to_string(&object).map_err(ApiError::message)
            } else {
                Ok(table(&object, false))
            }
        }
    }
}

pub fn watch_get(
    kubeconfig: &Path,
    resource: &str,
    namespace: &str,
    output: Option<&str>,
) -> Result<(), ApiError> {
    let initial = get_with_output(kubeconfig, resource, namespace, None, output)?;
    println!("{initial}");
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (plural, api_prefix, namespaced) = resolve_resource(resource)?;
    let path = if namespaced && !namespace.is_empty() {
        format!("{api_prefix}/namespaces/{namespace}/{plural}")
    } else {
        format!("{api_prefix}/{plural}")
    };
    let stream = client.open_watch(&path)?;
    loop {
        match stream.recv_timeout(Duration::from_secs(3600)) {
            Ok(event) => {
                let kind = event["type"].as_str().unwrap_or("EVENT");
                let obj = &event["object"];
                let ns = obj["metadata"]["namespace"].as_str().unwrap_or("");
                let name = obj["metadata"]["name"].as_str().unwrap_or("");
                let phase = obj["status"]["phase"].as_str().unwrap_or("");
                if ns.is_empty() {
                    println!("{kind:<10} {name} {phase}");
                } else {
                    println!("{kind:<10} {ns}/{name} {phase}");
                }
            }
            Err(err) if err.to_string().contains("timed out") => continue,
            Err(err) => return Err(err),
        }
    }
}

pub fn apply_file(kubeconfig: &Path, file: &Path) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let text = read_manifest_source(file)?;
    let mut lines = Vec::new();
    for doc in serde_yaml::Deserializer::from_str(&text) {
        let object = Value::deserialize(doc).map_err(ApiError::message)?;
        if object.is_null() {
            continue;
        }
        let path = object_path(&object).map_err(ApiError::message)?;
        let (status, _) = client.put_json(&path, &object)?;
        let kind = object["kind"].as_str().unwrap_or("Object");
        let name = object["metadata"]["name"].as_str().unwrap_or("");
        let verb = if status == 201 { "created" } else { "configured" };
        lines.push(format!("{kind}/{name} {verb}"));
    }
    Ok(lines.join("\n"))
}

pub fn patch_resource(
    kubeconfig: &Path,
    resource: &str,
    namespace: &str,
    name: &str,
    patch_type: &str,
    patch_json: &str,
) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (plural, api_prefix, namespaced) = resolve_resource(resource)?;
    let path = if namespaced {
        format!("{api_prefix}/namespaces/{namespace}/{plural}/{name}")
    } else {
        format!("{api_prefix}/{plural}/{name}")
    };
    let mut object = client.get_json(&path)?;
    let patch: Value = serde_json::from_str(patch_json).map_err(ApiError::message)?;
    match patch_type {
        "json" => apply_json_patch(&mut object, &patch)?,
        "merge" | "strategic" => merge_json(&mut object, &patch),
        other => return Err(ApiError::message(format!("unsupported patch type: {other}"))),
    }
    let (put_status, _) = client.put_json(&path, &object)?;
    if put_status != 200 && put_status != 201 {
        return Err(ApiError::message(format!("patch {path}: HTTP {put_status}")));
    }
    let kind = object["kind"].as_str().unwrap_or(resource);
    Ok(format!("{kind}/{name} patched"))
}

fn read_manifest_source(file: &Path) -> Result<String, ApiError> {
    let raw = file.to_string_lossy();
    if raw.starts_with("http://") || raw.starts_with("https://") {
        let output = std::process::Command::new("curl")
            .args(["-fsSL", raw.as_ref()])
            .output()
            .map_err(|err| ApiError::message(format!("fetch {raw}: {err}")))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(ApiError::message(format!("fetch {raw}: {}", stderr.trim())));
        }
        return String::from_utf8(output.stdout).map_err(ApiError::message);
    }
    std::fs::read_to_string(file)
        .map_err(|err| ApiError::message(format!("read {}: {err}", file.display())))
}

fn apply_json_patch(target: &mut Value, patch: &Value) -> Result<(), ApiError> {
    let ops = patch
        .as_array()
        .ok_or_else(|| ApiError::message("json patch must be a JSON array"))?;
    for op in ops {
        let kind = op["op"].as_str().unwrap_or("");
        let pointer = op["path"].as_str().unwrap_or("");
        let (parent_ptr, leaf) = pointer
            .rsplit_once('/')
            .ok_or_else(|| ApiError::message(format!("invalid json pointer: {pointer}")))?;
        let leaf = leaf.replace("~1", "/").replace("~0", "~");
        let parent = if parent_ptr.is_empty() {
            &mut *target
        } else {
            target
                .pointer_mut(parent_ptr)
                .ok_or_else(|| ApiError::message(format!("path not found: {parent_ptr}")))?
        };
        match kind {
            "add" | "replace" => {
                let value = op["value"].clone();
                match parent {
                    Value::Array(arr) => {
                        if leaf == "-" {
                            arr.push(value);
                        } else {
                            let idx: usize = leaf
                                .parse()
                                .map_err(|_| ApiError::message(format!("invalid array index: {leaf}")))?;
                            if kind == "add" && idx <= arr.len() {
                                arr.insert(idx, value);
                            } else if idx < arr.len() {
                                arr[idx] = value;
                            } else {
                                return Err(ApiError::message(format!("index out of bounds: {idx}")));
                            }
                        }
                    }
                    Value::Object(map) => {
                        map.insert(leaf, value);
                    }
                    _ => return Err(ApiError::message(format!("cannot patch non-container at {parent_ptr}"))),
                }
            }
            "remove" => match parent {
                Value::Array(arr) => {
                    let idx: usize = leaf
                        .parse()
                        .map_err(|_| ApiError::message(format!("invalid array index: {leaf}")))?;
                    if idx < arr.len() {
                        arr.remove(idx);
                    }
                }
                Value::Object(map) => {
                    map.remove(&leaf);
                }
                _ => {}
            },
            other => return Err(ApiError::message(format!("unsupported json patch op: {other}"))),
        }
    }
    Ok(())
}

fn merge_json(target: &mut Value, patch: &Value) {
    match (target, patch) {
        (Value::Object(t), Value::Object(p)) => {
            for (k, v) in p {
                if v.is_null() {
                    t.remove(k);
                } else {
                    merge_json(t.entry(k.clone()).or_insert(Value::Null), v);
                }
            }
        }
        (t, p) => *t = p.clone(),
    }
}

pub fn delete(kubeconfig: &Path, resource: &str, namespace: &str, name: &str) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (plural, api_prefix, namespaced) = resolve_resource(resource)?;
    let path = if namespaced {
        format!("{api_prefix}/namespaces/{namespace}/{plural}/{name}")
    } else {
        format!("{api_prefix}/{plural}/{name}")
    };
    let (status, body) = client.request("DELETE", &path, b"", Duration::from_secs(2))?;
    if status >= 400 {
        return Err(ApiError::Status {
            code: status,
            body: String::from_utf8_lossy(&body).to_string(),
        });
    }
    Ok(format!("{plural} \"{name}\" deleted"))
}

pub fn delete_file(kubeconfig: &Path, file: &Path) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let text = std::fs::read_to_string(file)
        .map_err(|err| ApiError::message(format!("read {}: {err}", file.display())))?;
    let object: Value = serde_yaml::from_str(&text).map_err(ApiError::message)?;
    let path = object_path(&object).map_err(ApiError::message)?;
    let (status, body) = client.request("DELETE", &path, b"", Duration::from_secs(2))?;
    if status >= 400 {
        return Err(ApiError::Status {
            code: status,
            body: String::from_utf8_lossy(&body).to_string(),
        });
    }
    let kind = object["kind"].as_str().unwrap_or("Object");
    let name = object["metadata"]["name"].as_str().unwrap_or("");
    Ok(format!("{kind}/{name} deleted"))
}

pub fn describe(kubeconfig: &Path, resource: &str, namespace: &str, name: &str) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (plural, api_prefix, namespaced) = resolve_resource(resource)?;
    let path = if namespaced {
        format!("{api_prefix}/namespaces/{namespace}/{plural}/{name}")
    } else {
        format!("{api_prefix}/{plural}/{name}")
    };
    let object = client.get_json(&path)?;
    let mut lines = Vec::new();
    lines.push(format!("Name:         {}", object["metadata"]["name"].as_str().unwrap_or("")));
    if let Some(ns) = object["metadata"]["namespace"].as_str() {
        lines.push(format!("Namespace:    {ns}"));
    }
    if let Some(kind) = object["kind"].as_str() {
        lines.push(format!("Kind:         {kind}"));
    }
    if let Some(labels) = object["metadata"]["labels"].as_object().filter(|m| !m.is_empty()) {
        let pairs: Vec<String> = labels
            .iter()
            .map(|(k, v)| format!("{k}={}", v.as_str().unwrap_or(&v.to_string())))
            .collect();
        lines.push(format!("Labels:       {}", pairs.join(",")));
    }
    if let Some(node) = object["spec"]["nodeName"].as_str() {
        lines.push(format!("Node:         {node}"));
    }
    if let Some(phase) = object["status"]["phase"].as_str() {
        lines.push(format!("Status:       {phase}"));
    }
    if let Some(ip) = object["status"]["podIP"].as_str() {
        lines.push(format!("IP:           {ip}"));
    }
    if let Some(cluster_ip) = object["spec"]["clusterIP"].as_str() {
        lines.push(format!("ClusterIP:    {cluster_ip}"));
    }
    if let Some(conditions) = object["status"]["conditions"].as_array().filter(|c| !c.is_empty()) {
        lines.push("Conditions:".to_string());
        for cond in conditions {
            lines.push(format!(
                "  {}: {}",
                cond["type"].as_str().unwrap_or(""),
                cond["status"].as_str().unwrap_or("")
            ));
        }
    }
    Ok(lines.join("\n"))
}

pub fn create_namespace(kubeconfig: &Path, name: &str) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let body = serde_json::json!({
        "apiVersion": "v1",
        "kind": "Namespace",
        "metadata": { "name": name }
    });
    client.put_json(&format!("/api/v1/namespaces/{name}"), &body)?;
    Ok(format!("namespace/{name} created"))
}

pub fn create_configmap(
    kubeconfig: &Path,
    namespace: &str,
    name: &str,
    literals: &[(String, String)],
) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let data: serde_json::Map<String, Value> = literals
        .iter()
        .map(|(k, v)| (k.clone(), Value::String(v.clone())))
        .collect();
    let body = serde_json::json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": { "name": name, "namespace": namespace },
        "data": data
    });
    client.put_json(&format!("/api/v1/namespaces/{namespace}/configmaps/{name}"), &body)?;
    Ok(format!("configmap/{name} created"))
}

pub fn create_secret(
    kubeconfig: &Path,
    namespace: &str,
    name: &str,
    literals: &[(String, String)],
) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let data: serde_json::Map<String, Value> = literals
        .iter()
        .map(|(k, v)| (k.clone(), Value::String(v.clone())))
        .collect();
    let body = serde_json::json!({
        "apiVersion": "v1",
        "kind": "Secret",
        "type": "Opaque",
        "metadata": { "name": name, "namespace": namespace },
        "stringData": data
    });
    client.put_json(&format!("/api/v1/namespaces/{namespace}/secrets/{name}"), &body)?;
    Ok(format!("secret/{name} created"))
}

pub fn health(kubeconfig: &Path) -> Result<(), ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (status, body) = client.request("GET", "/healthz", b"", Duration::from_millis(800))?;
    if status == 200 && String::from_utf8_lossy(&body).contains("ok") {
        Ok(())
    } else {
        Err(ApiError::Status {
            code: status,
            body: String::from_utf8_lossy(&body).to_string(),
        })
    }
}

fn resolve_resource(resource: &str) -> Result<(&'static str, &'static str, bool), ApiError> {
    let (plural, prefix, namespaced) = match resource {
        "nodes" | "node" | "no" => ("nodes", "/api/v1", false),
        "namespaces" | "namespace" | "ns" => ("namespaces", "/api/v1", false),
        "configmaps" | "configmap" | "cm" => ("configmaps", "/api/v1", true),
        "secrets" | "secret" => ("secrets", "/api/v1", true),
        "pods" | "pod" | "po" => ("pods", "/api/v1", true),
        "services" | "service" | "svc" => ("services", "/api/v1", true),
        "endpoints" | "endpoint" | "ep" => ("endpoints", "/api/v1", true),
        "events" | "event" | "ev" => ("events", "/api/v1", true),
        "deployments" | "deployment" | "deploy" => ("deployments", "/apis/apps/v1", true),
        "daemonsets" | "daemonset" | "ds" => ("daemonsets", "/apis/apps/v1", true),
        "replicasets" | "replicaset" | "rs" => ("replicasets", "/apis/apps/v1", true),
        "statefulsets" | "statefulset" | "sts" => ("statefulsets", "/apis/apps/v1", true),
        "jobs" | "job" => ("jobs", "/apis/batch/v1", true),
        "cronjobs" | "cronjob" | "cj" => ("cronjobs", "/apis/batch/v1", true),
        "customresourcedefinitions" | "customresourcedefinition" | "crd" | "crds" => {
            ("customresourcedefinitions", "/apis/apiextensions.k8s.io/v1", false)
        }
        other => return Err(ApiError::message(format!("unknown resource {other}"))),
    };
    Ok((plural, prefix, namespaced))
}

fn table(list: &Value, wide: bool) -> String {
    let items = list["items"].as_array();
    let Some(items) = items else {
        return list.to_string();
    };
    let kind = list["kind"].as_str().unwrap_or("");
    let mut lines = Vec::new();
    if kind == "NodeList" {
        if wide {
            lines.push("NAME\tSTATUS\tROLES\tVERSION\tINTERNAL-IP".to_string());
        } else {
            lines.push("NAME\tSTATUS\tROLES".to_string());
        }
        for item in items {
            if wide {
                lines.push(format!(
                    "{}\t{}\t{}\t{}\t{}",
                    item["metadata"]["name"].as_str().unwrap_or(""),
                    node_status(item),
                    node_roles(item),
                    item["status"]["nodeInfo"]["kubeletVersion"].as_str().unwrap_or("<none>"),
                    node_internal_ip(item),
                ));
            } else {
                lines.push(format!(
                    "{}\t{}\t{}",
                    item["metadata"]["name"].as_str().unwrap_or(""),
                    node_status(item),
                    node_roles(item)
                ));
            }
        }
    } else if kind == "PodList" {
        if wide {
            lines.push("NAMESPACE\tNAME\tSTATUS\tIP\tNODE".to_string());
        } else {
            lines.push("NAMESPACE\tNAME\tSTATUS\tNODE".to_string());
        }
        for item in items {
            if wide {
                lines.push(format!(
                    "{}\t{}\t{}\t{}\t{}",
                    item["metadata"]["namespace"].as_str().unwrap_or(""),
                    item["metadata"]["name"].as_str().unwrap_or(""),
                    item["status"]["phase"].as_str().unwrap_or("Pending"),
                    item["status"]["podIP"].as_str().unwrap_or("<none>"),
                    item["spec"]["nodeName"].as_str().unwrap_or("<none>")
                ));
            } else {
                lines.push(format!(
                    "{}\t{}\t{}\t{}",
                    item["metadata"]["namespace"].as_str().unwrap_or(""),
                    item["metadata"]["name"].as_str().unwrap_or(""),
                    item["status"]["phase"].as_str().unwrap_or("Pending"),
                    item["spec"]["nodeName"].as_str().unwrap_or("<none>")
                ));
            }
        }
    } else {
        lines.push("NAMESPACE\tNAME".to_string());
        for item in items {
            lines.push(format!(
                "{}\t{}",
                item["metadata"]["namespace"].as_str().unwrap_or(""),
                item["metadata"]["name"].as_str().unwrap_or("")
            ));
        }
    }
    if items.is_empty() {
        lines.push(String::new());
    }
    align_columns(&lines)
}

fn align_columns(lines: &[String]) -> String {
    let rows: Vec<Vec<&str>> = lines.iter().map(|line| line.split('\t').collect()).collect();
    let cols = rows.iter().map(Vec::len).max().unwrap_or(0);
    let mut widths = vec![0usize; cols];
    for row in &rows {
        for (i, cell) in row.iter().enumerate() {
            widths[i] = widths[i].max(cell.len());
        }
    }
    rows.iter()
        .map(|row| {
            let mut out = String::new();
            for (i, cell) in row.iter().enumerate() {
                out.push_str(cell);
                if i + 1 < row.len() {
                    let pad = widths[i].saturating_sub(cell.len()) + 3;
                    for _ in 0..pad {
                        out.push(' ');
                    }
                }
            }
            out
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn node_internal_ip(node: &Value) -> &str {
    node["status"]["addresses"]
        .as_array()
        .and_then(|addrs| {
            addrs
                .iter()
                .find(|addr| addr["type"] == "InternalIP")
                .and_then(|addr| addr["address"].as_str())
        })
        .unwrap_or("<none>")
}

fn node_status(node: &Value) -> String {
    let conditions = node["status"]["conditions"].as_array();
    let Some(conditions) = conditions else {
        return "NotReady".into();
    };
    conditions
        .iter()
        .find(|condition| condition["type"] == "Ready")
        .and_then(|condition| condition["status"].as_str())
        .map(|status| if status == "True" { "Ready" } else { "NotReady" })
        .unwrap_or("NotReady")
        .to_string()
}

fn node_roles(node: &Value) -> String {
    let Some(labels) = node["metadata"]["labels"].as_object() else {
        return "<none>".into();
    };
    let mut roles: Vec<&str> = labels
        .keys()
        .filter_map(|key| key.strip_prefix("node-role.kubernetes.io/"))
        .collect();
    roles.sort();
    if roles.is_empty() {
        "<none>".into()
    } else {
        roles.join(",")
    }
}
