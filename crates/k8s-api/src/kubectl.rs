use std::path::Path;
use std::time::Duration;

use serde_json::Value;

use crate::store::object_path;
use crate::Client;
use crate::ApiError;

pub fn get(kubeconfig: &Path, resource: &str, namespace: &str, name: Option<&str>) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (plural, api_prefix, namespaced) = resolve_resource(resource)?;
    let path = if namespaced {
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
    if name.is_some() {
        return serde_yaml::to_string(&object).map_err(ApiError::message);
    }
    Ok(table(&object))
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

fn table(list: &Value) -> String {
    let items = list["items"].as_array();
    let Some(items) = items else {
        return list.to_string();
    };
    let kind = list["kind"].as_str().unwrap_or("");
    let mut lines = Vec::new();
    if kind == "NodeList" {
        lines.push("NAME\tSTATUS\tROLES".to_string());
        for item in items {
            lines.push(format!(
                "{}\t{}\t{}",
                item["metadata"]["name"].as_str().unwrap_or(""),
                node_status(item),
                node_roles(item)
            ));
        }
    } else if kind == "PodList" {
        lines.push("NAMESPACE\tNAME\tSTATUS\tNODE".to_string());
        for item in items {
            lines.push(format!(
                "{}\t{}\t{}\t{}",
                item["metadata"]["namespace"].as_str().unwrap_or(""),
                item["metadata"]["name"].as_str().unwrap_or(""),
                item["status"]["phase"].as_str().unwrap_or("Pending"),
                item["spec"]["nodeName"].as_str().unwrap_or("<none>")
            ));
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
