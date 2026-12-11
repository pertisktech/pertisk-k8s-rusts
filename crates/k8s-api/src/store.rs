use std::path::Path;
use std::sync::Mutex;

use serde_json::{json, Value};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use crate::etcd::{self, Client as EtcdClient, Server as EtcdServer};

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
    Resource { plural: "events", kind: "Event", api_version: "v1", namespaced: true },
    Resource { plural: "deployments", kind: "Deployment", api_version: "apps/v1", namespaced: true },
    Resource { plural: "daemonsets", kind: "DaemonSet", api_version: "apps/v1", namespaced: true },
    Resource { plural: "replicasets", kind: "ReplicaSet", api_version: "apps/v1", namespaced: true },
    Resource { plural: "statefulsets", kind: "StatefulSet", api_version: "apps/v1", namespaced: true },
    Resource { plural: "jobs", kind: "Job", api_version: "batch/v1", namespaced: true },
    Resource { plural: "cronjobs", kind: "CronJob", api_version: "batch/v1", namespaced: true },
    Resource {
        plural: "customresourcedefinitions",
        kind: "CustomResourceDefinition",
        api_version: "apiextensions.k8s.io/v1",
        namespaced: false,
    },
    Resource { plural: "clusterroles", kind: "ClusterRole", api_version: "rbac.authorization.k8s.io/v1", namespaced: false },
    Resource { plural: "clusterrolebindings", kind: "ClusterRoleBinding", api_version: "rbac.authorization.k8s.io/v1", namespaced: false },
    Resource { plural: "roles", kind: "Role", api_version: "rbac.authorization.k8s.io/v1", namespaced: true },
    Resource { plural: "rolebindings", kind: "RoleBinding", api_version: "rbac.authorization.k8s.io/v1", namespaced: true },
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

pub struct Store {
    etcd: EtcdClient,
    server: Option<EtcdServer>,
    gate: Mutex<()>,
    watchers: Mutex<Vec<UnboundedSender<Change>>>,
    endpoint: std::net::SocketAddr,
}

impl Default for Store {
    fn default() -> Self {
        Self::ephemeral().expect("start etcd")
    }
}

impl Store {
    /// Open the on-disk etcd data directory and serve it over gRPC.
    pub fn open(dir: &Path) -> Result<Self, crate::ApiError> {
        let server = EtcdServer::start(dir)?;
        let endpoint = server.addr();
        let etcd = EtcdClient::connect(endpoint)?;
        Ok(Self {
            etcd,
            server: Some(server),
            gate: Mutex::new(()),
            watchers: Mutex::new(Vec::new()),
            endpoint,
        })
    }

    #[cfg(test)]
    fn connect(addr: std::net::SocketAddr) -> Result<Self, crate::ApiError> {
        let etcd = EtcdClient::connect(addr)?;
        Ok(Self {
            etcd,
            server: None,
            gate: Mutex::new(()),
            watchers: Mutex::new(Vec::new()),
            endpoint: addr,
        })
    }

    pub(crate) fn ephemeral() -> Result<Self, crate::ApiError> {
        let (server, etcd) = etcd::ephemeral()?;
        let endpoint = server.addr();
        Ok(Self {
            etcd,
            server: Some(server),
            gate: Mutex::new(()),
            watchers: Mutex::new(Vec::new()),
            endpoint,
        })
    }

    pub fn etcd_addr(&self) -> std::net::SocketAddr {
        self.server.as_ref().map(EtcdServer::addr).unwrap_or(self.endpoint)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ()> {
        self.gate.lock().unwrap_or_else(|err| err.into_inner())
    }
}

enum Target {
    Health,
    Version,
    ApiVersions,
    ApiGroupList,
    ApiResourceList(String),
    List(Resource, String),
    One(Resource, String, String),
}

impl Store {
    pub fn handle(&self, method: &str, path: &str, body: &[u8]) -> (u16, Vec<u8>) {
        let _gate = self.lock();
        let path = path.split('?').next().unwrap_or(path);
        let Some(target) = route(path) else {
            return status(404, format!("unknown path {path}"));
        };
        match target {
            Target::Health => (200, b"ok\n".to_vec()),
            Target::Version => json_response(200, &version_body()),
            Target::ApiVersions => json_response(200, &api_versions_body()),
            Target::ApiGroupList => json_response(200, &api_group_list_body()),
            Target::ApiResourceList(gv) => json_response(200, &api_resource_list_body(&gv)),
            Target::List(resource, namespace) => self.collection(method, resource, &namespace, body),
            Target::One(resource, namespace, name) => {
                self.object(method, resource, &namespace, &name, body)
            }
        }
    }

    fn collection(&self, method: &str, resource: Resource, namespace: &str, body: &[u8]) -> (u16, Vec<u8>) {
        match method {
            "GET" => match self.list(resource, namespace) {
                Ok(list) => json_response(200, &list),
                Err(err) => etcd_status(err),
            },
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
                Ok(Some(object)) => json_response(200, &object),
                Ok(None) => status(404, format!("{} {name} not found", resource.kind)),
                Err(err) => etcd_status(err),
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
        let key = storage_key(resource, &namespace, &name);
        let existing = match self.etcd.range_exact(&key) {
            Ok(value) => value,
            Err(err) => return etcd_status(err),
        };
        if create_only && existing.is_some() {
            return status(409, format!("{} {name} already exists", resource.kind));
        }
        let persisted = without_version(&object);
        if let Some(existing) = &existing {
            if let Ok(stored) = serde_json::from_slice::<Value>(&existing.value) {
                if without_version(&stored) == persisted {
                    return json_response(200, &stamp(stored, existing.mod_revision));
                }
            }
        }
        let mut created_namespace = None;
        if resource.namespaced {
            match self.ensure_namespace(&namespace) {
                Ok(created) => created_namespace = created,
                Err(err) => return etcd_status(err),
            }
        }
        let bytes = match serde_json::to_vec(&persisted) {
            Ok(bytes) => bytes,
            Err(err) => return status(400, err.to_string()),
        };
        let revision = match self.etcd.put(&key, &bytes) {
            Ok(revision) => revision,
            Err(err) => return etcd_status(err),
        };
        let action = if existing.is_some() { "MODIFIED" } else { "ADDED" };
        let object = stamp(persisted, revision);
        if let Some(namespace) = created_namespace {
            self.publish("ADDED", &namespace);
        }
        self.publish(action, &object);
        json_response(if existing.is_some() { 200 } else { 201 }, &object)
    }

    fn ensure_namespace(&self, namespace: &str) -> Result<Option<Value>, String> {
        let key = format!("/registry/namespaces/{namespace}");
        if self.etcd.range_exact(&key)?.is_some() {
            return Ok(None);
        }
        let object = json!({
            "apiVersion": "v1",
            "kind": "Namespace",
            "metadata": {"name": namespace}
        });
        let bytes = serde_json::to_vec(&object).map_err(|err| err.to_string())?;
        let revision = self.etcd.put(&key, &bytes)?;
        Ok(Some(stamp(object, revision)))
    }

    fn get(&self, resource: Resource, namespace: &str, name: &str) -> Result<Option<Value>, String> {
        let namespace = if resource.namespaced { namespace } else { "" };
        let key = storage_key(resource, namespace, name);
        let Some(found) = self.etcd.range_exact(&key)? else {
            return Ok(None);
        };
        let object = serde_json::from_slice(&found.value).map_err(|err| err.to_string())?;
        Ok(Some(stamp(object, found.mod_revision)))
    }

    fn delete(&self, resource: Resource, namespace: &str, name: &str) -> (u16, Vec<u8>) {
        let namespace = if resource.namespaced { namespace } else { "" };
        let key = storage_key(resource, namespace, name);
        let object = match self.get(resource, namespace, name) {
            Ok(Some(object)) => object,
            Ok(None) => return status(404, format!("{} {name} not found", resource.kind)),
            Err(err) => return etcd_status(err),
        };
        match self.etcd.delete(&key) {
            Ok(true) => {
                self.publish("DELETED", &object);
                json_response(200, &object)
            }
            Ok(false) => status(404, format!("{} {name} not found", resource.kind)),
            Err(err) => etcd_status(err),
        }
    }

    fn list(&self, resource: Resource, namespace: &str) -> Result<Value, String> {
        let all_namespaces = resource.namespaced && namespace.is_empty();
        let namespace = if resource.namespaced && !all_namespaces {
            namespace
        } else {
            ""
        };
        let prefix = if namespace.is_empty() {
            format!("/registry/{}/", resource.plural)
        } else {
            format!("/registry/{}/{namespace}/", resource.plural)
        };
        let found = self.etcd.range_prefix(&prefix)?;
        let mut items: Vec<Value> = found
            .iter()
            .filter_map(|item| {
                let object = serde_json::from_slice::<Value>(&item.value).ok()?;
                if object["kind"] != resource.kind {
                    return None;
                }
                Some(stamp(object, item.mod_revision))
            })
            .collect();
        items.sort_by(|left, right| {
            left["metadata"]["name"]
                .as_str()
                .unwrap_or("")
                .cmp(right["metadata"]["name"].as_str().unwrap_or(""))
        });
        let max_rv = items
            .iter()
            .filter_map(|v| {
                v.pointer("/metadata/resourceVersion")
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<u64>().ok())
            })
            .max()
            .unwrap_or(0);
        Ok(json!({
            "apiVersion": resource.api_version,
            "kind": format!("{}List", resource.kind),
            "metadata": {
                "resourceVersion": max_rv.to_string()
            },
            "items": items
        }))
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
        let _gate = self.lock();
        let events = self.subscribe();
        let list = self.list(resource, &namespace).map_err(etcd_status)?;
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
}

fn route(path: &str) -> Option<Target> {
    let parts: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    match parts.as_slice() {
        ["healthz" | "readyz" | "livez"] => Some(Target::Health),
        ["version"] => Some(Target::Version),
        ["api"] => Some(Target::ApiVersions),
        ["api", "v1"] => Some(Target::ApiResourceList("v1".to_string())),
        ["apis"] => Some(Target::ApiGroupList),
        ["apis", group, version] => {
            let gv = format!("{group}/{version}");
            if RESOURCES.iter().any(|r| r.api_version == gv) {
                Some(Target::ApiResourceList(gv))
            } else {
                None
            }
        }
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
        ["apis", group, version, rest @ ..] => {
            route_resource(&format!("{group}/{version}"), rest)
        }
        _ => None,
    }
}

/// Route `<plural>`, `<plural>/<name>`, `namespaces/<ns>/<plural>`, and
/// `namespaces/<ns>/<plural>/<name>` under a given `group/version`.
fn route_resource(api_version: &str, rest: &[&str]) -> Option<Target> {
    match rest {
        [plural] => {
            let resource = find(plural, api_version)?;
            Some(Target::List(resource, String::new()))
        }
        [plural, name] => {
            let resource = find(plural, api_version)?;
            if resource.namespaced {
                return None;
            }
            Some(Target::One(resource, String::new(), (*name).to_string()))
        }
        ["namespaces", namespace, plural] => {
            let resource = find(plural, api_version)?;
            if !resource.namespaced {
                return None;
            }
            Some(Target::List(resource, (*namespace).to_string()))
        }
        ["namespaces", namespace, plural, name] => {
            let resource = find(plural, api_version)?;
            if !resource.namespaced {
                return None;
            }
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

fn api_versions_body() -> Value {
    json!({
        "kind": "APIVersions",
        "versions": ["v1"],
        "serverAddressByClientCIDRs": []
    })
}

fn api_group_list_body() -> Value {
    let mut seen = Vec::new();
    for resource in RESOURCES {
        if let Some((group, version)) = resource.api_version.split_once('/') {
            if !seen.iter().any(|(g, _)| *g == group) {
                seen.push((group, version));
            }
        }
    }
    let groups: Vec<Value> = seen
        .into_iter()
        .map(|(group, version)| {
            let gv = format!("{group}/{version}");
            json!({
                "name": group,
                "versions": [{ "groupVersion": gv, "version": version }],
                "preferredVersion": { "groupVersion": gv, "version": version }
            })
        })
        .collect();
    json!({
        "kind": "APIGroupList",
        "apiVersion": "v1",
        "groups": groups
    })
}

fn api_resource_list_body(group_version: &str) -> Value {
    let resources: Vec<Value> = RESOURCES
        .iter()
        .filter(|r| r.api_version == group_version)
        .map(|r| {
            json!({
                "name": r.plural,
                "singularName": "",
                "namespaced": r.namespaced,
                "kind": r.kind,
                "verbs": ["get", "list", "watch", "create", "update", "patch", "delete"]
            })
        })
        .collect();
    json!({
        "kind": "APIResourceList",
        "apiVersion": "v1",
        "groupVersion": group_version,
        "resources": resources
    })
}

fn storage_key(resource: Resource, namespace: &str, name: &str) -> String {
    if resource.namespaced {
        format!("/registry/{}/{namespace}/{name}", resource.plural)
    } else {
        format!("/registry/{}/{name}", resource.plural)
    }
}

fn stamp(mut object: Value, revision: u64) -> Value {
    let meta = object
        .as_object_mut()
        .expect("object")
        .entry("metadata")
        .or_insert_with(|| json!({}));
    if !meta.is_object() {
        *meta = json!({});
    }
    meta.as_object_mut()
        .expect("metadata")
        .insert("resourceVersion".into(), json!(revision.to_string()));
    object
}

fn etcd_status(err: String) -> (u16, Vec<u8>) {
    status(500, format!("etcd: {err}"))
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
    } else if resource.api_version == "v1" {
        Ok(format!("/api/v1/{}/{name}", resource.plural))
    } else {
        Ok(format!(
            "/apis/{}/{}/{name}",
            resource.api_version, resource.plural
        ))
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
    fn workload_groups_are_routed_and_listable() {
        let store = Store::default();
        let body = br#"{"metadata":{"name":"nightly","namespace":"default"}}"#;
        for path in [
            "/apis/batch/v1/namespaces/default/jobs/nightly",
            "/apis/batch/v1/namespaces/default/cronjobs/nightly",
            "/apis/apps/v1/namespaces/default/replicasets/web-1",
            "/apis/apps/v1/namespaces/default/statefulsets/db",
        ] {
            let (code, _) = store.handle("PUT", path, body);
            assert_eq!(code, 201, "{path}");
        }
        for list in [
            "/apis/batch/v1/jobs",
            "/apis/batch/v1/namespaces/default/cronjobs",
            "/apis/apps/v1/replicasets",
            "/apis/apps/v1/namespaces/default/statefulsets",
        ] {
            let (code, _) = store.handle("GET", list, b"");
            assert_eq!(code, 200, "{list}");
        }
        let (code, crds) = store.handle("GET", "/apis/apiextensions.k8s.io/v1/customresourcedefinitions", b"");
        assert_eq!(code, 200);
        let crds: Value = serde_json::from_slice(&crds).unwrap();
        assert_eq!(crds["items"].as_array().unwrap().len(), 0);
        let (code, _) = store.handle("GET", "/apis/metrics.k8s.io/v1beta1/pods", b"");
        assert_eq!(code, 404);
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

    #[test]
    fn objects_survive_a_new_client_and_an_etcd_restart() {
        let dir = std::env::temp_dir().join(format!(
            "k8s-etcd-keep-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let server = EtcdServer::start(&dir).unwrap();
        let store = Store::connect(server.addr()).unwrap();
        let (code, created) = store.handle(
            "PUT",
            "/api/v1/nodes/control-plane",
            br#"{"metadata":{"name":"control-plane"}}"#,
        );
        assert_eq!(code, 201);
        let created: Value = serde_json::from_slice(&created).unwrap();
        let version = created["metadata"]["resourceVersion"].clone();
        drop(store);
        let store = Store::connect(server.addr()).unwrap();
        let (code, body) = store.handle("GET", "/api/v1/nodes/control-plane", b"");
        assert_eq!(code, 200);
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["metadata"]["resourceVersion"], version);
        drop(store);
        drop(server);

        let server = EtcdServer::start(&dir).unwrap();
        let store = Store::connect(server.addr()).unwrap();
        let (code, body) = store.handle("GET", "/api/v1/nodes/control-plane", b"");
        assert_eq!(code, 200);
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["metadata"]["name"], "control-plane");
        assert_eq!(body["metadata"]["resourceVersion"], version);
        drop(store);
        drop(server);
        let _ = std::fs::remove_dir_all(dir);
    }
}
