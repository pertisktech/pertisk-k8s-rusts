use std::path::Path;
use std::time::Duration;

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

pub fn apply_file(kubeconfig: &Path, file: &Path) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let text = std::fs::read_to_string(file)
        .map_err(|err| ApiError::message(format!("read {}: {err}", file.display())))?;
    let object: Value = serde_yaml::from_str(&text).map_err(ApiError::message)?;
    let path = object_path(&object).map_err(ApiError::message)?;
    let (status, _) = client.put_json(&path, &object)?;
    let kind = object["kind"].as_str().unwrap_or("Object");
    let name = object["metadata"]["name"].as_str().unwrap_or("");
    let verb = if status == 201 { "created" } else { "configured" };
    Ok(format!("{kind}/{name} {verb}"))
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
        "deployments" | "deployment" | "deploy" => ("deployments", "/apis/apps/v1", true),
        "daemonsets" | "daemonset" | "ds" => ("daemonsets", "/apis/apps/v1", true),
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
    lines.join("\n")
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
