use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use serde_json::{json, Value};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

static RESOURCE_VERSION: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    api_version: String,
    namespace: String,
    kind: String,
    name: String,
}

#[derive(Clone, Copy)]
struct Resource {
    plural: &'static str,
    kind: &'static str,
    api_version: &'static str,
    namespaced: bool,
}

const RESOURCES: &[Resource] = &[
    Resource { plural: "nodes", kind: "Node", api_version: "v1", namespaced: false },
    Resource { plural: "namespaces", kind: "Namespace", api_version: "v1", namespaced: false },
    Resource { plural: "configmaps", kind: "ConfigMap", api_version: "v1", namespaced: true },
    Resource { plural: "secrets", kind: "Secret", api_version: "v1", namespaced: true },
    Resource { plural: "pods", kind: "Pod", api_version: "v1", namespaced: true },
    Resource { plural: "services", kind: "Service", api_version: "v1", namespaced: true },
    Resource { plural: "endpoints", kind: "Endpoints", api_version: "v1", namespaced: true },
    Resource { plural: "deployments", kind: "Deployment", api_version: "apps/v1", namespaced: true },
    Resource { plural: "daemonsets", kind: "DaemonSet", api_version: "apps/v1", namespaced: true },
];

#[derive(Clone)]
pub(crate) struct Change {
    pub action: &'static str,
    pub object: Value,
}

impl Change {
    pub(crate) fn matches(&self, path: &str) -> bool {
        let Some(Target::List(resource, namespace)) = route(path) else {
            return false;
        };
        if self.object["kind"] != resource.kind || self.object["apiVersion"] != resource.api_version {
            return false;
        }
        if !resource.namespaced || namespace.is_empty() {
            return true;
        }
        self.object["metadata"]["namespace"].as_str() == Some(namespace.as_str())
    }

    pub(crate) fn line(&self) -> Vec<u8> {
        let mut line = serde_json::to_vec(&json!({
            "type": self.action,
            "object": self.object
        }))
        .unwrap_or_default();
        line.push(b'\n');
        line
    }
}

#[derive(Default)]
pub struct Store {
    items: Mutex<BTreeMap<Key, Value>>,
    watchers: Mutex<Vec<UnboundedSender<Change>>>,
}

enum Target {
    Health,
    Version,
    List(Resource, String),
    One(Resource, String, String),
}

impl Store {
    pub fn handle(&self, method: &str, path: &str, body: &[u8]) -> (u16, Vec<u8>) {
        let path = path.split('?').next().unwrap_or(path);
        let Some(target) = route(path) else {
            return status(404, format!("unknown path {path}"));
        };
        match target {
            Target::Health => (200, b"ok\n".to_vec()),
            Target::Version => json_response(200, &version_body()),
            Target::List(resource, namespace) => self.collection(method, resource, &namespace, body),
            Target::One(resource, namespace, name) => {
                self.object(method, resource, &namespace, &name, body)
            }
        }
    }

    fn collection(&self, method: &str, resource: Resource, namespace: &str, body: &[u8]) -> (u16, Vec<u8>) {
        match method {
            "GET" => json_response(200, &self.list(resource, namespace)),
            "POST" => self.insert(resource, namespace, None, body, true),
            _ => status(405, format!("method {method} is not allowed")),
        }
    }

    fn object(
        &self,
        method: &str,
        resource: Resource,
        namespace: &str,
        name: &str,
        body: &[u8],
    ) -> (u16, Vec<u8>) {
        match method {
            "GET" => match self.get(resource, namespace, name) {
                Some(object) => json_response(200, &object),
                None => status(404, format!("{} {name} not found", resource.kind)),
            },
            "PUT" | "POST" => self.insert(resource, namespace, Some(name), body, false),
            "DELETE" => self.delete(resource, namespace, name),
            _ => status(405, format!("method {method} is not allowed")),
        }
    }

    fn insert(
        &self,
        resource: Resource,
        namespace: &str,
        name_from_url: Option<&str>,
        body: &[u8],
        create_only: bool,
    ) -> (u16, Vec<u8>) {
        let mut object: Value = match serde_json::from_slice(body) {
            Ok(value) => value,
            Err(err) => return status(400, format!("invalid JSON: {err}")),
        };
        if !object.is_object() {
            return status(400, "object must be a JSON object".into());
        }
        let name = name_from_url
            .map(str::to_string)
            .or_else(|| object["metadata"]["name"].as_str().map(str::to_string));
        let Some(name) = name.filter(|name| !name.is_empty()) else {
            return status(400, "metadata.name is required".into());
        };
        let namespace = if resource.namespaced {
            if namespace.is_empty() {
                return status(400, format!("{} is namespaced", resource.kind));
            }
            namespace.to_string()
        } else {
            String::new()
        };
        {
            let meta = object
                .as_object_mut()
                .expect("object")
                .entry("metadata")
                .or_insert_with(|| json!({}));
            if !meta.is_object() {
                *meta = json!({});
            }
            let meta = meta.as_object_mut().expect("metadata");
            meta.insert("name".into(), json!(name));
            if resource.namespaced {
                meta.insert("namespace".into(), json!(namespace));
            }
        }
        object["apiVersion"] = json!(resource.api_version);
        object["kind"] = json!(resource.kind);
        let key = Key {
            api_version: resource.api_version.to_string(),
            namespace: namespace.clone(),
            kind: resource.kind.to_string(),
            name: name.clone(),
        };
        let mut items = self.items.lock().expect("store");
        let existed = items.contains_key(&key);
        if create_only && existed {
            return status(409, format!("{} {name} already exists", resource.kind));
        }
        if let Some(existing) = items.get(&key) {
            if without_version(existing) == without_version(&object) {
                return json_response(200, existing);
            }
        }
        let mut created_namespace = None;
        if resource.namespaced {
            created_namespace = self.ensure_namespace_locked(&mut items, &namespace);
        }
        let action = if existed { "MODIFIED" } else { "ADDED" };
        object["metadata"]["resourceVersion"] =
            json!(RESOURCE_VERSION.fetch_add(1, Ordering::Relaxed).to_string());
        items.insert(key, object.clone());
        drop(items);
        if let Some(namespace) = created_namespace {
            self.publish("ADDED", &namespace);
        }
        self.publish(action, &object);
        json_response(if existed { 200 } else { 201 }, &object)
    }

    /// Subscribe before copying the collection so a write cannot land between
    /// the snapshot and the live stream without being queued.
    pub(crate) fn open_watch(
        &self,
        path: &str,
    ) -> Result<(Vec<Value>, UnboundedReceiver<Change>), (u16, Vec<u8>)> {
        let (resource, namespace) = match route(path) {
            Some(Target::List(resource, namespace)) => (resource, namespace),
            Some(_) => return Err(status(400, "watch requires a collection".into())),
            None => return Err(status(404, format!("unknown path {path}"))),
        };
        let events = self.subscribe();
        let list = self.list(resource, &namespace);
        let items = list["items"].as_array().cloned().unwrap_or_default();
        Ok((items, events))
    }

    fn subscribe(&self) -> UnboundedReceiver<Change> {
        let (tx, rx) = unbounded_channel();
        self.watchers.lock().expect("watchers").push(tx);
        rx
    }

    fn publish(&self, action: &'static str, object: &Value) {
        let change = Change {
            action,
            object: object.clone(),
        };
        let mut watchers = self.watchers.lock().expect("watchers");
        watchers.retain(|tx| tx.send(change.clone()).is_ok());
    }

    fn ensure_namespace_locked(&self, items: &mut BTreeMap<Key, Value>, namespace: &str) -> Option<Value> {
        let key = Key {
            api_version: "v1".into(),
            namespace: String::new(),
            kind: "Namespace".into(),
            name: namespace.to_string(),
        };
        if items.contains_key(&key) {
            return None;
        }
        let object = json!({
            "apiVersion": "v1",
            "kind": "Namespace",
            "metadata": {
                "name": namespace,
                "resourceVersion": RESOURCE_VERSION.fetch_add(1, Ordering::Relaxed).to_string()
            }
        });
        items.insert(key, object.clone());
        Some(object)
    }

    fn get(&self, resource: Resource, namespace: &str, name: &str) -> Option<Value> {
        let namespace = if resource.namespaced { namespace } else { "" };
        self.items.lock().expect("store").get(&Key {
            api_version: resource.api_version.into(),
            namespace: namespace.into(),
            kind: resource.kind.into(),
            name: name.into(),
        }).cloned()
    }

    fn delete(&self, resource: Resource, namespace: &str, name: &str) -> (u16, Vec<u8>) {
        let namespace = if resource.namespaced { namespace } else { "" };
        let removed = {
            let mut items = self.items.lock().expect("store");
            items.remove(&Key {
                api_version: resource.api_version.into(),
                namespace: namespace.into(),
                kind: resource.kind.into(),
                name: name.into(),
            })
        };
        match removed {
            Some(object) => {
                self.publish("DELETED", &object);
                json_response(200, &object)
            }
            None => status(404, format!("{} {name} not found", resource.kind)),
        }
    }

    fn list(&self, resource: Resource, namespace: &str) -> Value {
        let all_namespaces = resource.namespaced && namespace.is_empty();
        let namespace = if resource.namespaced { namespace } else { "" };
        let items = self.items.lock().expect("store");
        let mut found: Vec<Value> = items
            .iter()
            .filter(|(key, _)| {
                key.api_version == resource.api_version
                    && key.kind == resource.kind
                    && (all_namespaces || key.namespace == namespace)
            })
            .map(|(_, value)| value.clone())
            .collect();
        found.sort_by(|left, right| {
            left["metadata"]["name"]
                .as_str()
                .unwrap_or("")
                .cmp(right["metadata"]["name"].as_str().unwrap_or(""))
        });
        json!({
            "apiVersion": resource.api_version,
            "kind": format!("{}List", resource.kind),
            "items": found
        })
    }
}

fn route(path: &str) -> Option<Target> {
    let parts: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    match parts.as_slice() {
        ["healthz" | "readyz" | "livez"] => Some(Target::Health),
        ["version"] => Some(Target::Version),
        ["api", "v1", plural] => {
            let resource = find(plural, "v1")?;
            Some(Target::List(resource, String::new()))
        }
        ["api", "v1", plural, name] => {
            let resource = find(plural, "v1")?;
            if resource.namespaced {
                return None;
            }
            Some(Target::One(resource, String::new(), (*name).to_string()))
        }
        ["api", "v1", "namespaces", namespace, plural] => {
            let resource = find(plural, "v1")?;
            if !resource.namespaced {
                return None;
            }
            Some(Target::List(resource, (*namespace).to_string()))
        }
        ["api", "v1", "namespaces", namespace, plural, name] => {
            let resource = find(plural, "v1")?;
            if !resource.namespaced {
                return None;
            }
            Some(Target::One(
                resource,
                (*namespace).to_string(),
                (*name).to_string(),
            ))
        }
        ["apis", "apps", "v1", plural] => {
            let resource = find(plural, "apps/v1")?;
            Some(Target::List(resource, String::new()))
        }
        ["apis", "apps", "v1", "namespaces", namespace, plural] => {
            let resource = find(plural, "apps/v1")?;
            Some(Target::List(resource, (*namespace).to_string()))
        }
        ["apis", "apps", "v1", "namespaces", namespace, plural, name] => {
            let resource = find(plural, "apps/v1")?;
            Some(Target::One(
                resource,
                (*namespace).to_string(),
                (*name).to_string(),
            ))
        }
        _ => None,
    }
}

fn find(plural: &str, api_version: &str) -> Option<Resource> {
    RESOURCES
        .iter()
        .copied()
        .find(|resource| resource.plural == plural && resource.api_version == api_version)
}

fn version_body() -> Value {
    let info = k8s_release::Info::get();
    json!({
        "major": "1",
        "minor": "38",
        "gitVersion": info.git_version,
        "platform": info.platform
    })
}

fn without_version(value: &Value) -> Value {
    let mut copy = value.clone();
    if let Some(meta) = copy.get_mut("metadata").and_then(|meta| meta.as_object_mut()) {
        meta.remove("resourceVersion");
    }
    copy
}

fn json_response(code: u16, value: &Value) -> (u16, Vec<u8>) {
    (code, serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec()))
}

fn status(code: u16, message: String) -> (u16, Vec<u8>) {
    json_response(
        code,
        &json!({
            "kind": "Status",
            "apiVersion": "v1",
            "status": "Failure",
            "message": message,
            "code": code
        }),
    )
}

pub fn object_path(object: &Value) -> Result<String, String> {
    let kind = object["kind"].as_str().unwrap_or("");
    let api_version = object["apiVersion"].as_str().unwrap_or("v1");
    let name = object["metadata"]["name"]
        .as_str()
        .filter(|name| !name.is_empty())
        .ok_or_else(|| "metadata.name is required".to_string())?;
    let namespace = object["metadata"]["namespace"].as_str().unwrap_or("default");
    let resource = RESOURCES.iter().copied().find(|resource| {
        resource.kind == kind && (api_version == resource.api_version || api_version.is_empty())
    });
    let Some(resource) = resource else {
        return Err(format!("unsupported kind {kind}"));
    };
    if resource.namespaced {
        let prefix = if resource.api_version == "v1" {
            format!("/api/v1/namespaces/{namespace}")
        } else {
            format!("/apis/{}/namespaces/{namespace}", resource.api_version)
        };
        Ok(format!("{prefix}/{}/{name}", resource.plural))
    } else {
        Ok(format!("/api/v1/{}/{name}", resource.plural))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_round_trip_and_list() {
        let store = Store::default();
        let body = br#"{"metadata":{"name":"control-plane"},"status":{"conditions":[{"type":"Ready","status":"True"}]}}"#;
        let (code, _) = store.handle("PUT", "/api/v1/nodes/control-plane", body);
        assert_eq!(code, 201);
        let (code, listed) = store.handle("GET", "/api/v1/nodes", b"");
        assert_eq!(code, 200);
        let listed: Value = serde_json::from_slice(&listed).unwrap();
        assert_eq!(listed["items"][0]["metadata"]["name"], "control-plane");
        let (code, _) = store.handle("GET", "/healthz", b"");
        assert_eq!(code, 200);
    }

    #[test]
    fn namespaced_configmap_creates_namespace() {
        let store = Store::default();
        let body = br#"{"metadata":{"name":"kubeadm-config"},"data":{"ClusterConfiguration":"v1"}}"#;
        let (code, _) = store.handle(
            "PUT",
            "/api/v1/namespaces/kube-system/configmaps/kubeadm-config",
            body,
        );
        assert_eq!(code, 201);
        let (code, namespaces) = store.handle("GET", "/api/v1/namespaces", b"");
        assert_eq!(code, 200);
        let namespaces: Value = serde_json::from_slice(&namespaces).unwrap();
        assert_eq!(namespaces["items"][0]["metadata"]["name"], "kube-system");
    }

    #[test]
    fn identical_put_does_not_bump_resource_version_or_notify() {
        let store = Store::default();
        let (_snapshot, mut events) = store.open_watch("/api/v1/configmaps").unwrap();
        let body = br#"{"metadata":{"name":"kubeadm-config","namespace":"kube-system"}}"#;
        let (code, created) = store.handle(
            "PUT",
            "/api/v1/namespaces/kube-system/configmaps/kubeadm-config",
            body,
        );
        assert_eq!(code, 201);
        let created: Value = serde_json::from_slice(&created).unwrap();
        let version = created["metadata"]["resourceVersion"].clone();
        let mut saw_configmap = false;
        while let Ok(change) = events.try_recv() {
            if change.object["kind"] == "ConfigMap" {
                assert_eq!(change.action, "ADDED");
                saw_configmap = true;
            }
        }
        assert!(saw_configmap);
        let (code, again) = store.handle(
            "PUT",
            "/api/v1/namespaces/kube-system/configmaps/kubeadm-config",
            body,
        );
        assert_eq!(code, 200);
        let again: Value = serde_json::from_slice(&again).unwrap();
        assert_eq!(again["metadata"]["resourceVersion"], version);
        assert!(events.try_recv().is_err());
    }
}
