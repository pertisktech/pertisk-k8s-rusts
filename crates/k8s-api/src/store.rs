use std::path::Path;
use std::sync::{Mutex, RwLock};

use serde_json::{json, Value};
use tokio::sync::mpsc::{Receiver, Sender, channel};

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
    Resource { plural: "serviceaccounts", kind: "ServiceAccount", api_version: "v1", namespaced: true },
    Resource { plural: "persistentvolumes", kind: "PersistentVolume", api_version: "v1", namespaced: false },
    Resource { plural: "persistentvolumeclaims", kind: "PersistentVolumeClaim", api_version: "v1", namespaced: true },
    Resource { plural: "limitranges", kind: "LimitRange", api_version: "v1", namespaced: true },
    Resource { plural: "resourcequotas", kind: "ResourceQuota", api_version: "v1", namespaced: true },
    Resource { plural: "replicationcontrollers", kind: "ReplicationController", api_version: "v1", namespaced: true },
    Resource { plural: "podtemplates", kind: "PodTemplate", api_version: "v1", namespaced: true },
    Resource { plural: "componentstatuses", kind: "ComponentStatus", api_version: "v1", namespaced: false },
    Resource { plural: "deployments", kind: "Deployment", api_version: "apps/v1", namespaced: true },
    Resource { plural: "daemonsets", kind: "DaemonSet", api_version: "apps/v1", namespaced: true },
    Resource { plural: "replicasets", kind: "ReplicaSet", api_version: "apps/v1", namespaced: true },
    Resource { plural: "statefulsets", kind: "StatefulSet", api_version: "apps/v1", namespaced: true },
    Resource { plural: "jobs", kind: "Job", api_version: "batch/v1", namespaced: true },
    Resource { plural: "cronjobs", kind: "CronJob", api_version: "batch/v1", namespaced: true },
    Resource { plural: "ingresses", kind: "Ingress", api_version: "networking.k8s.io/v1", namespaced: true },
    Resource { plural: "ingressclasses", kind: "IngressClass", api_version: "networking.k8s.io/v1", namespaced: false },
    Resource { plural: "networkpolicies", kind: "NetworkPolicy", api_version: "networking.k8s.io/v1", namespaced: true },
    Resource { plural: "endpointslices", kind: "EndpointSlice", api_version: "discovery.k8s.io/v1", namespaced: true },
    Resource { plural: "events", kind: "Event", api_version: "events.k8s.io/v1", namespaced: true },
    Resource { plural: "storageclasses", kind: "StorageClass", api_version: "storage.k8s.io/v1", namespaced: false },
    Resource { plural: "csidrivers", kind: "CSIDriver", api_version: "storage.k8s.io/v1", namespaced: false },
    Resource { plural: "csinodes", kind: "CSINode", api_version: "storage.k8s.io/v1", namespaced: false },
    Resource { plural: "csistoragecapacities", kind: "CSIStorageCapacity", api_version: "storage.k8s.io/v1", namespaced: true },
    Resource { plural: "volumeattachments", kind: "VolumeAttachment", api_version: "storage.k8s.io/v1", namespaced: false },
    Resource { plural: "priorityclasses", kind: "PriorityClass", api_version: "scheduling.k8s.io/v1", namespaced: false },
    Resource { plural: "runtimeclasses", kind: "RuntimeClass", api_version: "node.k8s.io/v1", namespaced: false },
    Resource { plural: "horizontalpodautoscalers", kind: "HorizontalPodAutoscaler", api_version: "autoscaling/v2", namespaced: true },
    Resource { plural: "horizontalpodautoscalers", kind: "HorizontalPodAutoscaler", api_version: "autoscaling/v1", namespaced: true },
    Resource { plural: "poddisruptionbudgets", kind: "PodDisruptionBudget", api_version: "policy/v1", namespaced: true },
    Resource { plural: "leases", kind: "Lease", api_version: "coordination.k8s.io/v1", namespaced: true },
    Resource { plural: "certificatesigningrequests", kind: "CertificateSigningRequest", api_version: "certificates.k8s.io/v1", namespaced: false },
    Resource { plural: "mutatingwebhookconfigurations", kind: "MutatingWebhookConfiguration", api_version: "admissionregistration.k8s.io/v1", namespaced: false },
    Resource { plural: "validatingwebhookconfigurations", kind: "ValidatingWebhookConfiguration", api_version: "admissionregistration.k8s.io/v1", namespaced: false },
    Resource { plural: "validatingadmissionpolicies", kind: "ValidatingAdmissionPolicy", api_version: "admissionregistration.k8s.io/v1", namespaced: false },
    Resource { plural: "validatingadmissionpolicybindings", kind: "ValidatingAdmissionPolicyBinding", api_version: "admissionregistration.k8s.io/v1", namespaced: false },
    Resource { plural: "flowschemas", kind: "FlowSchema", api_version: "flowcontrol.apiserver.k8s.io/v1", namespaced: false },
    Resource { plural: "prioritylevelconfigurations", kind: "PriorityLevelConfiguration", api_version: "flowcontrol.apiserver.k8s.io/v1", namespaced: false },
    Resource { plural: "deviceclasses", kind: "DeviceClass", api_version: "resource.k8s.io/v1", namespaced: false },
    Resource { plural: "resourceclaims", kind: "ResourceClaim", api_version: "resource.k8s.io/v1", namespaced: true },
    Resource { plural: "resourceclaimtemplates", kind: "ResourceClaimTemplate", api_version: "resource.k8s.io/v1", namespaced: true },
    Resource { plural: "resourceslices", kind: "ResourceSlice", api_version: "resource.k8s.io/v1", namespaced: false },
    Resource { plural: "storagemigrations", kind: "StorageVersionMigration", api_version: "storagemigration.k8s.io/v1", namespaced: false },
    Resource {
        plural: "customresourcedefinitions",
        kind: "CustomResourceDefinition",
        api_version: "apiextensions.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "apiservices",
        kind: "APIService",
        api_version: "apiregistration.k8s.io/v1",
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
    pub object: std::sync::Arc<Value>,
}

impl Change {
    pub(crate) fn matches(&self, path: &str) -> bool {
        let Some(Target::List(resource, namespace)) = route(path) else {
            return false;
        };
        if self.object["kind"] != resource.kind {
            return false;
        }
        let obj_api = self.object["apiVersion"].as_str().unwrap_or("");
        let api_ok = obj_api == resource.api_version
            || (resource.kind == "Event"
                && matches!(
                    (obj_api, resource.api_version),
                    ("v1", "events.k8s.io/v1") | ("events.k8s.io/v1", "v1")
                ));
        if !api_ok {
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
            "object": &*self.object
        }))
        .unwrap_or_default();
        line.push(b'\n');
        line
    }
}

pub struct Store {
    etcd: EtcdClient,
    server: Option<EtcdServer>,
    /// Serializes mutations; concurrent GETs share a read lock so UI/list
    /// fan-out does not queue behind a single global Mutex.
    gate: RwLock<()>,
    watchers: Mutex<Vec<(String, String, Sender<Change>)>>,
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
        let store = Self {
            etcd,
            server: Some(server),
            gate: RwLock::new(()),
            watchers: Mutex::new(Vec::new()),
            endpoint,
        };
        store.backfill_namespace_timestamps();
        store.reload_crds_from_store();
        Ok(store)
    }

    /// Re-register CRD API routes after process restart (dynamic_crds is in-memory).
    fn reload_crds_from_store(&self) {
        let Ok(found) = self.etcd.range_prefix("/registry/customresourcedefinitions/") else {
            return;
        };
        for item in found {
            let Ok(object) = serde_json::from_slice::<Value>(&item.value) else {
                continue;
            };
            if object["kind"] == "CustomResourceDefinition" {
                register_crd(&object);
            }
        }
    }

    /// Give namespaces created before `creationTimestamp` tracking a persisted timestamp.
    fn backfill_namespace_timestamps(&self) {
        let Ok(found) = self.etcd.range_prefix("/registry/namespaces/") else {
            return;
        };
        for item in found {
            let Ok(mut object) = serde_json::from_slice::<Value>(&item.value) else {
                continue;
            };
            if object["kind"] != "Namespace" || !object["metadata"]["creationTimestamp"].is_null() {
                continue;
            }
            object["metadata"]["creationTimestamp"] = json!(now_rfc3339());
            if object["status"]["phase"].as_str().unwrap_or("").is_empty() {
                object["status"]["phase"] = json!("Active");
            }
            if let Ok(bytes) = serde_json::to_vec(&object) {
                let name = object["metadata"]["name"].as_str().unwrap_or("");
                let key = format!("/registry/namespaces/{name}");
                let _ = self.etcd.put(&key, &bytes);
            }
        }
    }


    pub(crate) fn connect(addr: std::net::SocketAddr) -> Result<Self, crate::ApiError> {
        let etcd = EtcdClient::connect(addr)?;
        let store = Self {
            etcd,
            server: None,
            gate: RwLock::new(()),
            watchers: Mutex::new(Vec::new()),
            endpoint: addr,
        };
        store.reload_crds_from_store();
        Ok(store)
    }

    pub(crate) fn ephemeral() -> Result<Self, crate::ApiError> {
        let (server, etcd) = etcd::ephemeral()?;
        let endpoint = server.addr();
        let store = Self {
            etcd,
            server: Some(server),
            gate: RwLock::new(()),
            watchers: Mutex::new(Vec::new()),
            endpoint,
        };
        store.reload_crds_from_store();
        Ok(store)
    }

    pub fn etcd_addr(&self) -> std::net::SocketAddr {
        self.server.as_ref().map(EtcdServer::addr).unwrap_or(self.endpoint)
    }

    fn read_lock(&self) -> std::sync::RwLockReadGuard<'_, ()> {
        self.gate.read().unwrap_or_else(|err| err.into_inner())
    }

    fn write_lock(&self) -> std::sync::RwLockWriteGuard<'_, ()> {
        self.gate.write().unwrap_or_else(|err| err.into_inner())
    }
}

enum Target {
    Health,
    Version,
    ApiVersions,
    ApiGroupList,
    ApiGroup(String),
    ApiResourceList(String),
    MetricsNodes(Option<String>),
    MetricsPods(String, Option<String>),
    NodeStatsSummary(String),
    List(Resource, String),
    One(Resource, String, String),
    /// `/.../{plural}/{name}/status` — LB-IPAM and controllers patch status here.
    Status(Resource, String, String),
}

impl Store {
    pub fn handle(&self, method: &str, path: &str, body: &[u8]) -> (u16, Vec<u8>) {
        // Shared read lock for GETs so UI list fan-out does not serialize.
        if matches!(method, "GET" | "HEAD") {
            let _gate = self.read_lock();
            self.handle_locked(method, path, body)
        } else {
            let _gate = self.write_lock();
            self.handle_locked(method, path, body)
        }
    }

    fn handle_locked(&self, method: &str, path: &str, body: &[u8]) -> (u16, Vec<u8>) {
        let path = path.split('?').next().unwrap_or(path);
        let Some(target) = route(path) else {
            return status(404, format!("unknown path {path}"));
        };
        match target {
            Target::Health => (200, b"ok\n".to_vec()),
            Target::Version => json_response(200, &version_body()),
            Target::ApiVersions => json_response(200, &api_versions_body()),
            Target::ApiGroupList => json_response(200, &api_group_list_body()),
            Target::ApiGroup(group) => json_response(200, &api_group_body(&group)),
            Target::ApiResourceList(gv) => json_response(200, &api_resource_list_body(&gv)),
            Target::MetricsNodes(name) => self.metrics_nodes(name.as_deref()),
            Target::MetricsPods(ns, name) => self.metrics_pods(&ns, name.as_deref()),
            Target::NodeStatsSummary(name) => self.node_stats_summary(&name),
            Target::List(resource, namespace) => {
                let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
                self.collection(method, resource, &namespace, query, body)
            }
            Target::One(resource, namespace, name) => {
                self.object(method, resource, &namespace, &name, body)
            }
            Target::Status(resource, namespace, name) => {
                self.status_subresource(method, resource, &namespace, &name, body)
            }
        }
    }

    fn metrics_nodes(&self, name: Option<&str>) -> (u16, Vec<u8>) {
        let Some(res) = find("nodes", "v1") else {
            return status(500, "nodes resource missing".into());
        };
        let list = match self.list(res, "") {
            Ok(list) => list,
            Err(err) => return etcd_status(err),
        };
        let (fallback_cpu, fallback_mem, _) = host_usage();
        let ts = now_rfc3339();
        let items: Vec<Value> = list["items"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|n| {
                let node_name = n["metadata"]["name"].as_str()?;
                if let Some(want) = name {
                    if want != node_name {
                        return None;
                    }
                }
                let ann = &n["metadata"]["annotations"];
                let cpu_nano = ann["metrics.pertisk.io/cpu-nano"]
                    .as_str()
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(fallback_cpu);
                let mem_ki = ann["metrics.pertisk.io/mem-used-ki"]
                    .as_str()
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(fallback_mem);
                Some(json!({
                    "metadata": {
                        "name": node_name,
                        "creationTimestamp": ts
                    },
                    "timestamp": ts,
                    "window": "15s",
                    "usage": {
                        "cpu": format!("{cpu_nano}n"),
                        "memory": format!("{mem_ki}Ki")
                    }
                }))
            })
            .collect();
        if let Some(want) = name {
            return match items.into_iter().next() {
                Some(item) => {
                    let mut obj = item;
                    obj["apiVersion"] = json!("metrics.k8s.io/v1beta1");
                    obj["kind"] = json!("NodeMetrics");
                    json_response(200, &obj)
                }
                None => status(404, format!("NodeMetrics {want} not found")),
            };
        }
        json_response(
            200,
            &json!({
                "kind": "NodeMetricsList",
                "apiVersion": "metrics.k8s.io/v1beta1",
                "metadata": {},
                "items": items
            }),
        )
    }

    fn metrics_pods(&self, namespace: &str, name: Option<&str>) -> (u16, Vec<u8>) {
        let Some(res) = find("pods", "v1") else {
            return status(500, "pods resource missing".into());
        };
        let list = match self.list(res, namespace) {
            Ok(list) => list,
            Err(err) => return etcd_status(err),
        };
        let ts = now_rfc3339();
        let items: Vec<Value> = list["items"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|p| p["status"]["phase"].as_str() == Some("Running"))
            .filter(|p| {
                name.map(|want| p["metadata"]["name"].as_str() == Some(want))
                    .unwrap_or(true)
            })
            .map(|pod| {
                let pod_name = pod["metadata"]["name"].as_str().unwrap_or("");
                let pod_ns = pod["metadata"]["namespace"].as_str().unwrap_or("default");
                let (host_cpu_n, host_mem_ki, _) = host_usage();
                let containers: Vec<Value> = pod["spec"]["containers"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|c| {
                        let cname = c["name"].as_str().unwrap_or("app");
                        let (cpu, mem) = container_usage(pod_name, cname, host_cpu_n, host_mem_ki);
                        json!({
                            "name": cname,
                            "usage": {
                                "cpu": cpu,
                                "memory": mem
                            }
                        })
                    })
                    .collect();
                json!({
                    "metadata": {
                        "name": pod_name,
                        "namespace": pod_ns,
                        "creationTimestamp": ts
                    },
                    "timestamp": ts,
                    "window": "15s",
                    "containers": containers
                })
            })
            .collect();
        if let Some(want) = name {
            return match items.into_iter().next() {
                Some(item) => {
                    let mut obj = item;
                    obj["apiVersion"] = json!("metrics.k8s.io/v1beta1");
                    obj["kind"] = json!("PodMetrics");
                    json_response(200, &obj)
                }
                None => status(404, format!("PodMetrics {want} not found")),
            };
        }
        json_response(
            200,
            &json!({
                "kind": "PodMetricsList",
                "apiVersion": "metrics.k8s.io/v1beta1",
                "metadata": {},
                "items": items
            }),
        )
    }

    fn node_stats_summary(&self, name: &str) -> (u16, Vec<u8>) {
        let (mut cpu_nano, mut mem_ki, mut mem_avail_ki) = host_usage();
        let (mut fs_cap, mut fs_used, mut fs_avail) = host_disk_bytes();
        if let Some(res) = find("nodes", "v1") {
            if let Ok(list) = self.list(res, "") {
                if let Some(node) = list["items"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|n| n["metadata"]["name"].as_str() == Some(name))
                {
                    let ann = &node["metadata"]["annotations"];
                    if let Some(v) = ann["metrics.pertisk.io/cpu-nano"].as_str().and_then(|s| s.parse().ok()) {
                        cpu_nano = v;
                    }
                    if let Some(v) = ann["metrics.pertisk.io/mem-used-ki"].as_str().and_then(|s| s.parse().ok()) {
                        mem_ki = v;
                    }
                    if let Some(v) = ann["metrics.pertisk.io/mem-avail-ki"].as_str().and_then(|s| s.parse().ok()) {
                        mem_avail_ki = v;
                    }
                    if let Some(v) = ann["metrics.pertisk.io/fs-cap"].as_str().and_then(|s| s.parse().ok()) {
                        fs_cap = v;
                    }
                    if let Some(v) = ann["metrics.pertisk.io/fs-used"].as_str().and_then(|s| s.parse().ok()) {
                        fs_used = v;
                    }
                    if let Some(v) = ann["metrics.pertisk.io/fs-avail"].as_str().and_then(|s| s.parse().ok()) {
                        fs_avail = v;
                    }
                }
            }
        }
        let ts = now_rfc3339();
        json_response(
            200,
            &json!({
                "node": {
                    "nodeName": name,
                    "startTime": ts,
                    "cpu": {
                        "time": ts,
                        "usageNanoCores": cpu_nano
                    },
                    "memory": {
                        "time": ts,
                        "availableBytes": mem_avail_ki * 1024,
                        "usageBytes": mem_ki * 1024,
                        "workingSetBytes": mem_ki * 1024
                    },
                    "fs": {
                        "time": ts,
                        "availableBytes": fs_avail,
                        "capacityBytes": fs_cap,
                        "usedBytes": fs_used
                    }
                },
                "pods": []
            }),
        )
    }

    fn collection(
        &self,
        method: &str,
        resource: Resource,
        namespace: &str,
        query: &str,
        body: &[u8],
    ) -> (u16, Vec<u8>) {
        match method {
            "GET" => match self.list(resource, namespace) {
                Ok(mut list) => {
                    normalize_quantities(&mut list);
                    apply_list_query(&mut list, query);
                    json_response(200, &list)
                }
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
                Ok(Some(mut object)) => {
                    normalize_quantities(&mut object);
                    object = project_event_for_api(object, resource.api_version);
                    json_response(200, &object)
                }
                Ok(None) => status(404, format!("{} {name} not found", resource.kind)),
                Err(err) => etcd_status(err),
            },
            "PUT" | "POST" => self.insert(resource, namespace, Some(name), body, false),
            "PATCH" => self.patch(resource, namespace, name, body),
            "DELETE" => self.delete(resource, namespace, name),
            _ => status(405, format!("method {method} is not allowed")),
        }
    }

    /// Handle `/.../{name}/status` so Cilium LB-IPAM can set Service external IPs.
    fn status_subresource(
        &self,
        method: &str,
        resource: Resource,
        namespace: &str,
        name: &str,
        body: &[u8],
    ) -> (u16, Vec<u8>) {
        match method {
            "GET" => self.object("GET", resource, namespace, name, body),
            "PUT" | "POST" | "PATCH" => {
                let incoming: Value = match serde_json::from_slice(body)
                    .or_else(|_| serde_yaml::from_slice(body))
                {
                    Ok(value) => value,
                    Err(err) => return status(400, format!("invalid status body: {err}")),
                };
                let mut current = match self.get(resource, namespace, name) {
                    Ok(Some(obj)) => obj,
                    Ok(None) => {
                        return status(404, format!("{} {name} not found", resource.kind));
                    }
                    Err(err) => return etcd_status(err),
                };
                if let Some(rv) = incoming["metadata"]["resourceVersion"].as_str() {
                    current["metadata"]["resourceVersion"] = json!(rv);
                }
                if let Some(st) = incoming.get("status") {
                    if method == "PATCH" {
                        if !current["status"].is_object() {
                            current["status"] = json!({});
                        }
                        merge_status_patch(&mut current["status"], st);
                    } else {
                        // PUT replaces status but keeps unmentioned condition types
                        // when the body only sends a partial conditions list.
                        merge_status_put(&mut current["status"], st);
                    }
                } else if incoming.is_object() {
                    // Body is the status object itself.
                    merge_status_put(&mut current["status"], &incoming);
                }
                let bytes = match serde_json::to_vec(&current) {
                    Ok(b) => b,
                    Err(err) => return status(500, format!("encode status update: {err}")),
                };
                self.insert(resource, namespace, Some(name), &bytes, false)
            }
            _ => status(405, format!("method {method} is not allowed on status")),
        }
    }

    fn patch(
        &self,
        resource: Resource,
        namespace: &str,
        name: &str,
        body: &[u8],
    ) -> (u16, Vec<u8>) {
        let patch: Value = match serde_json::from_slice(body)
            .or_else(|_| serde_yaml::from_slice(body))
        {
            Ok(value) => value,
            Err(err) => return status(400, format!("invalid patch: {err}")),
        };
        let mut current = match self.get(resource, namespace, name) {
            Ok(Some(obj)) => obj,
            Ok(None) => {
                if patch.get("kind").is_some() || patch.get("apiVersion").is_some() {
                    let bytes = match serde_json::to_vec(&patch) {
                        Ok(b) => b,
                        Err(err) => return status(500, format!("encode applied object: {err}")),
                    };
                    return self.insert(resource, namespace, Some(name), &bytes, false);
                }
                return status(404, format!("{} {name} not found", resource.kind));
            }
            Err(err) => return etcd_status(err),
        };
        merge_patch(&mut current, &patch);
        let merged = match serde_json::to_vec(&current) {
            Ok(bytes) => bytes,
            Err(err) => return status(500, format!("encode patched object: {err}")),
        };
        self.insert(resource, namespace, Some(name), &merged, false)
    }

    fn insert(
        &self,
        resource: Resource,
        namespace: &str,
        name_from_url: Option<&str>,
        body: &[u8],
        create_only: bool,
    ) -> (u16, Vec<u8>) {
        let mut object: Value = if body.starts_with(b"k8s\0") {
            match decode_k8s_protobuf(body) {
                Some(value) => value,
                // 415 so clients that negotiate content-type can fall back to JSON
                // (e.g. Cilium CRD installer). Incomplete protobuf must never be stored.
                None => {
                    return status(
                        415,
                        "protobuf encoding is not supported for this resource; use application/json"
                            .into(),
                    )
                }
            }
        } else {
            match serde_json::from_slice(body) {
                Ok(value) => value,
                Err(err) => return status(400, format!("invalid JSON: {err}")),
            }
        };
        if !object.is_object() {
            return status(400, "object must be a JSON object".into());
        }
        let name = name_from_url
            .map(str::to_string)
            .or_else(|| object["metadata"]["name"].as_str().map(str::to_string))
            .filter(|name| !name.is_empty())
            .or_else(|| {
                // Support generateName on create (e.g. cert-manager CertificateRequest).
                let prefix = object["metadata"]["generateName"].as_str()?;
                if prefix.is_empty() {
                    return None;
                }
                let short: String = deterministic_uid(&format!("{prefix}-{}", now_rfc3339()))
                    .chars()
                    .filter(|c| c.is_ascii_hexdigit())
                    .take(5)
                    .collect();
                Some(format!("{prefix}{short}"))
            });
        let Some(name) = name else {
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
        if resource.kind != "ValidatingWebhookConfiguration"
            && resource.kind != "MutatingWebhookConfiguration"
        {
            let op = if create_only { "CREATE" } else { "UPDATE" };
            if let Err(reason) = self.run_validating_webhooks(resource, &namespace, &name, op, &object) {
                return status(403, format!("admission webhook denied the request: {reason}"));
            }
        }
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
            } else {
                // Cluster-scoped resources must not carry metadata.namespace
                // (cert-manager ClusterIssuer informers ignore mis-scoped objects).
                meta.remove("namespace");
            }
        }
        object["apiVersion"] = json!(resource.api_version);
        object["kind"] = json!(resource.kind);
        if resource.kind == "Event" {
            normalize_event_for_storage(&mut object);
        }
        if resource.kind == "Secret" {
            normalize_secret_for_storage(&mut object);
        }
        if resource.kind == "Namespace" {
            if !object.get("status").map(|s| s.is_object()).unwrap_or(false) {
                object["status"] = json!({});
            }
            if object["status"]["phase"].as_str().unwrap_or("").is_empty() {
                object["status"]["phase"] = json!("Active");
            }
        }
        let key = storage_key(resource, &namespace, &name);
        let existing = match self.etcd.range_exact(&key) {
            Ok(value) => value,
            Err(err) => return etcd_status(err),
        };
        if create_only && existing.is_some() {
            return status(409, format!("{} {name} already exists", resource.kind));
        }
        let stored_existing = existing
            .as_ref()
            .and_then(|e| serde_json::from_slice::<Value>(&e.value).ok());
        if let Some(meta) = object.get_mut("metadata").and_then(Value::as_object_mut) {
            if !meta.contains_key("creationTimestamp") {
                let ts = stored_existing
                    .as_ref()
                    .and_then(|s| s["metadata"]["creationTimestamp"].as_str())
                    .map(str::to_string)
                    .unwrap_or_else(now_rfc3339);
                meta.insert("creationTimestamp".into(), json!(ts));
            }
            if !meta.contains_key("uid") {
                let uid = stored_existing
                    .as_ref()
                    .and_then(|s| s["metadata"]["uid"].as_str())
                    .map(str::to_string)
                    .unwrap_or_else(|| deterministic_uid(&key));
                meta.insert("uid".into(), json!(uid));
            }
        }
        let persisted = without_version(&object);
        if let (Some(existing), Some(stored)) = (&existing, stored_existing) {
            if without_version(&stored) == persisted {
                return json_response(200, &stamp(stored, existing.mod_revision));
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
        let response = project_event_for_api(object, resource.api_version);
        json_response(if existing.is_some() { 200 } else { 201 }, &response)
    }

    fn ensure_namespace(&self, namespace: &str) -> Result<Option<Value>, String> {
        let key = format!("/registry/namespaces/{namespace}");
        if self.etcd.range_exact(&key)?.is_some() {
            return Ok(None);
        }
        let object = json!({
            "apiVersion": "v1",
            "kind": "Namespace",
            "metadata": {"name": namespace, "creationTimestamp": now_rfc3339()},
            "status": {"phase": "Active"}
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

    fn run_validating_webhooks(
        &self,
        resource: Resource,
        namespace: &str,
        name: &str,
        operation: &str,
        object: &Value,
    ) -> Result<(), String> {
        let Some(wh_res) = find("validatingwebhookconfigurations", "admissionregistration.k8s.io/v1") else {
            return Ok(());
        };
        let Ok(list) = self.list(wh_res, "") else {
            return Ok(());
        };
        let Some(configs) = list["items"].as_array() else {
            return Ok(());
        };
        if configs.is_empty() {
            return Ok(());
        }
        let (group, version) = resource
            .api_version
            .split_once('/')
            .unwrap_or(("", resource.api_version));
        for cfg in configs {
            let Some(webhooks) = cfg["webhooks"].as_array() else { continue };
            for wh in webhooks {
                let matches = wh["rules"]
                    .as_array()
                    .map(|rules| {
                        rules.iter().any(|rule| {
                            let op_ok = rule["operations"]
                                .as_array()
                                .map(|a| a.iter().any(|v| v == "*" || v == operation))
                                .unwrap_or(false);
                            let grp_ok = rule["apiGroups"]
                                .as_array()
                                .map(|a| a.iter().any(|v| v == "*" || v == group))
                                .unwrap_or(false);
                            let res_ok = rule["resources"]
                                .as_array()
                                .map(|a| a.iter().any(|v| v == "*" || v == resource.plural))
                                .unwrap_or(false);
                            op_ok && grp_ok && res_ok
                        })
                    })
                    .unwrap_or(false);
                if !matches {
                    continue;
                }
                let fail_closed = wh["failurePolicy"].as_str().unwrap_or("Fail") == "Fail";
                let Some(url) = wh["clientConfig"]["url"].as_str() else {
                    continue;
                };
                let review = json!({
                    "apiVersion": "admission.k8s.io/v1",
                    "kind": "AdmissionReview",
                    "request": {
                        "uid": format!("{namespace}-{name}-{operation}"),
                        "kind": {"group": group, "version": version, "kind": resource.kind},
                        "resource": {"group": group, "version": version, "resource": resource.plural},
                        "name": name,
                        "namespace": namespace,
                        "operation": operation,
                        "object": object
                    }
                });
                let payload = serde_json::to_string(&review).unwrap_or_default();
                let out = std::process::Command::new("curl")
                    .args([
                        "-sk",
                        "--max-time",
                        "3",
                        "-H",
                        "Content-Type: application/json",
                        "-d",
                        &payload,
                        url,
                    ])
                    .output();
                match out {
                    Ok(res) if res.status.success() => {
                        if let Ok(resp) = serde_json::from_slice::<Value>(&res.stdout) {
                            if resp["response"]["allowed"].as_bool() == Some(false) {
                                let msg = resp["response"]["status"]["message"]
                                    .as_str()
                                    .unwrap_or("denied by validating webhook");
                                return Err(msg.to_string());
                            }
                        }
                    }
                    _ if fail_closed => {
                        return Err(format!(
                            "webhook {} failed and failurePolicy is Fail",
                            wh["name"].as_str().unwrap_or("unknown")
                        ));
                    }
                    _ => {}
                }
            }
        }
        Ok(())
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
                let response = project_event_for_api(object, resource.api_version);
                json_response(200, &response)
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
                Some(project_event_for_api(
                    stamp(object, item.mod_revision),
                    resource.api_version,
                ))
            })
            .collect();
        items.sort_by(|left, right| {
            left["metadata"]["name"]
                .as_str()
                .unwrap_or("")
                .cmp(right["metadata"]["name"].as_str().unwrap_or(""))
        });
        let max_item_rv = items
            .iter()
            .filter_map(|v| {
                v.pointer("/metadata/resourceVersion")
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<u64>().ok())
            })
            .max()
            .unwrap_or(0);
        // Never advertise RV=0 for an empty collection — client-go then watches
        // from a stale RV (or fights a BOOKMARK that went backwards) and storms.
        let cluster_rv = self.etcd.revision().unwrap_or(max_item_rv);
        let max_rv = max_item_rv.max(cluster_rv);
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
    ///
    /// Returns `(items, list_resource_version, kind, api_version, events)`.
    /// `kind`/`api_version` are required for empty-list BOOKMARKs — client-go
    /// rejects a BOOKMARK typed as `Status` when watching another resource.
    ///
    /// When `include_items` is false (watch with a non-zero resourceVersion and
    /// no sendInitialEvents), skip materializing the collection to avoid
    /// multi-MB JSON clones on reconnect storms.
    pub(crate) fn open_watch(
        &self,
        path: &str,
    ) -> Result<(Vec<Value>, u64, &'static str, &'static str, Receiver<Change>), (u16, Vec<u8>)>
    {
        self.open_watch_with_items(path, true)
    }

    pub(crate) fn open_watch_with_items(
        &self,
        path: &str,
        include_items: bool,
    ) -> Result<(Vec<Value>, u64, &'static str, &'static str, Receiver<Change>), (u16, Vec<u8>)>
    {
        let (resource, namespace) = match route(path) {
            Some(Target::List(resource, namespace)) => (resource, namespace),
            Some(_) => return Err(status(400, "watch requires a collection".into())),
            None => return Err(status(404, format!("unknown path {path}"))),
        };
        let _gate = self.read_lock();
        let events = self.subscribe(resource.kind, &namespace)?;
        if !include_items {
            let list_rv = self.etcd.revision().unwrap_or(0);
            return Ok((
                Vec::new(),
                list_rv,
                resource.kind,
                resource.api_version,
                events,
            ));
        }
        let (items, list_rv) = self.snapshot_collection(resource, &namespace)?;
        Ok((
            items,
            list_rv,
            resource.kind,
            resource.api_version,
            events,
        ))
    }

    /// Materialize a collection snapshot without creating another watch subscription.
    pub(crate) fn snapshot_collection_at(
        &self,
        path: &str,
    ) -> Result<(Vec<Value>, u64, &'static str, &'static str), (u16, Vec<u8>)> {
        let (resource, namespace) = match route(path) {
            Some(Target::List(resource, namespace)) => (resource, namespace),
            Some(_) => return Err(status(400, "watch requires a collection".into())),
            None => return Err(status(404, format!("unknown path {path}"))),
        };
        let _gate = self.read_lock();
        let (items, list_rv) = self.snapshot_collection(resource, &namespace)?;
        Ok((items, list_rv, resource.kind, resource.api_version))
    }

    fn snapshot_collection(
        &self,
        resource: Resource,
        namespace: &str,
    ) -> Result<(Vec<Value>, u64), (u16, Vec<u8>)> {
        let list = self.list(resource, namespace).map_err(etcd_status)?;
        let list_rv = list["metadata"]["resourceVersion"]
            .as_str()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        // Move items out of the list Value to avoid cloning the whole array.
        let items = match list {
            Value::Object(mut map) => match map.remove("items") {
                Some(Value::Array(items)) => items,
                _ => Vec::new(),
            },
            _ => Vec::new(),
        };
        Ok((items, list_rv))
    }

    fn subscribe(
        &self,
        kind: &str,
        namespace: &str,
    ) -> Result<Receiver<Change>, (u16, Vec<u8>)> {
        // Buffer must absorb CiliumNode / lease update bursts; buffer=4 caused
        // mass Full→drop→reconnect storms that pegged apiserver CPU and made
        // ordinary list/get multi-second. Cap per kind+ns still bounds RSS.
        let (tx, rx) = channel(64);
        let mut watchers = self.watchers.lock().expect("watchers");
        // Opportunistic reap so reconnect storms do not retain dead senders until
        // an unrelated publish happens.
        let before = watchers.len();
        watchers.retain(|(_, _, tx)| !tx.is_closed());
        let reaped = before - watchers.len();
        // HA + Cilium + cert-manager + pertisk-kube-backend needs well above 256.
        // Cap rejects caused a 1s reconnect storm (503 → retry) that pegged CPU
        // and starved pod/log watches for the UI backend.
        const MAX_WATCHERS: usize = 1024;
        // Secret/Ingress watchers were leaking (clients reconnect without the
        // prior stream closing server-side) and crowding out Pod watches.
        // Evict oldest for this kind+ns only — keeps room for other resources.
        const MAX_PER_KIND_NS: usize = 64;
        let mut same = 0usize;
        for (k, ns, _) in watchers.iter() {
            if k == kind && ns == namespace {
                same += 1;
            }
        }
        while same >= MAX_PER_KIND_NS {
            if let Some(idx) = watchers
                .iter()
                .position(|(k, ns, _)| k == kind && ns == namespace)
            {
                watchers.remove(idx);
                same -= 1;
            } else {
                break;
            }
        }
        if watchers.len() >= MAX_WATCHERS {
            // Throttle logs: reject storms previously wrote ~50 lines/sec.
            static LAST_REJECT_LOG: std::sync::atomic::AtomicU64 =
                std::sync::atomic::AtomicU64::new(0);
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let prev = LAST_REJECT_LOG.load(std::sync::atomic::Ordering::Relaxed);
            if now.saturating_sub(prev) >= 5
                && LAST_REJECT_LOG
                    .compare_exchange(
                        prev,
                        now,
                        std::sync::atomic::Ordering::Relaxed,
                        std::sync::atomic::Ordering::Relaxed,
                    )
                    .is_ok()
            {
                eprintln!(
                    "[watch] watchers={} at cap; rejecting {kind} ns={namespace}",
                    watchers.len()
                );
            }
            return Err(status(
                503,
                format!("too many watches (max {MAX_WATCHERS}); retry later"),
            ));
        }
        watchers.push((kind.to_string(), namespace.to_string(), tx));
        let n = watchers.len();
        if reaped > 0 && (reaped >= 10 || n % 50 == 0) {
            eprintln!("[watch] watchers={n} (reaped {reaped} closed; subscribed {kind} ns={namespace})");
        } else if n == 1 || n % 50 == 0 || n > 900 {
            eprintln!("[watch] watchers={n} (subscribed {kind} ns={namespace})");
        }
        Ok(rx)
    }

    #[allow(dead_code)]
    pub(crate) fn watcher_count(&self) -> usize {
        self.watchers.lock().expect("watchers").len()
    }

    /// Drop senders whose receivers are gone (client disconnected).
    pub(crate) fn reap_closed_watchers(&self) -> usize {
        let mut watchers = self.watchers.lock().expect("watchers");
        let before = watchers.len();
        watchers.retain(|(_, _, tx)| !tx.is_closed());
        let dropped = before - watchers.len();
        if dropped > 0 {
            eprintln!(
                "[watch] watchers={} (reaped {dropped} closed)",
                watchers.len()
            );
        }
        dropped
    }

    fn publish(&self, action: &'static str, object: &Value) {
        let obj_kind = object["kind"].as_str().unwrap_or("");
        let obj_ns = object["metadata"]["namespace"].as_str().unwrap_or("");
        // Arc so fan-out clones are cheap; slow watchers are dropped (not retained on Full).
        let change = Change {
            action,
            object: std::sync::Arc::new(object.clone()),
        };
        let mut watchers = self.watchers.lock().expect("watchers");
        let before = watchers.len();
        watchers.retain(|(kind, ns, tx)| {
            if tx.is_closed() {
                return false;
            }
            if kind != obj_kind || (!ns.is_empty() && ns != obj_ns) {
                return true;
            }
            match tx.try_send(change.clone()) {
                Ok(()) => true,
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                    // Throttle: Cilium storms previously logged every drop.
                    static LAST_DROP_LOG: std::sync::atomic::AtomicU64 =
                        std::sync::atomic::AtomicU64::new(0);
                    let now = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_secs())
                        .unwrap_or(0);
                    let prev = LAST_DROP_LOG.load(std::sync::atomic::Ordering::Relaxed);
                    if now.saturating_sub(prev) >= 5
                        && LAST_DROP_LOG
                            .compare_exchange(
                                prev,
                                now,
                                std::sync::atomic::Ordering::Relaxed,
                                std::sync::atomic::Ordering::Relaxed,
                            )
                            .is_ok()
                    {
                        eprintln!(
                            "[watch] dropping slow watcher kind={kind} ns={ns} action={action}"
                        );
                    }
                    false
                }
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => false,
            }
        });
        let after = watchers.len();
        if before > after && (after == 0 || after % 25 == 0 || before - after >= 10) {
            eprintln!("[watch] watchers={after} (dropped {})", before - after);
        }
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
        ["apis", group] => Some(Target::ApiGroup((*group).to_string())),
        ["apis", "metrics.k8s.io", "v1beta1"] => {
            Some(Target::ApiResourceList("metrics.k8s.io/v1beta1".to_string()))
        }
        ["apis", "metrics.k8s.io", "v1beta1", "nodes"] => Some(Target::MetricsNodes(None)),
        ["apis", "metrics.k8s.io", "v1beta1", "nodes", name] => {
            Some(Target::MetricsNodes(Some((*name).to_string())))
        }
        ["apis", "metrics.k8s.io", "v1beta1", "pods"] => {
            Some(Target::MetricsPods(String::new(), None))
        }
        ["apis", "metrics.k8s.io", "v1beta1", "namespaces", ns, "pods"] => {
            Some(Target::MetricsPods((*ns).to_string(), None))
        }
        ["apis", "metrics.k8s.io", "v1beta1", "namespaces", ns, "pods", name] => {
            Some(Target::MetricsPods((*ns).to_string(), Some((*name).to_string())))
        }
        ["api", "v1", "nodes", name, "proxy", "stats", "summary"] => {
            Some(Target::NodeStatsSummary((*name).to_string()))
        }
        ["apis", group, version] => {
            let gv = format!("{group}/{version}");
            let known = RESOURCES.iter().any(|r| r.api_version == gv)
                || dynamic_crds()
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .iter()
                    .any(|r| r.api_version == gv);
            if known {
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
        ["api", "v1", plural, name, "status"] => {
            let resource = find(plural, "v1")?;
            if resource.namespaced {
                return None;
            }
            Some(Target::Status(
                resource,
                String::new(),
                (*name).to_string(),
            ))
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
        ["api", "v1", "namespaces", namespace, plural, name, "status"] => {
            let resource = find(plural, "v1")?;
            if !resource.namespaced {
                return None;
            }
            Some(Target::Status(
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
        [plural, name, "status"] => {
            let resource = find(plural, api_version)?;
            if resource.namespaced {
                return None;
            }
            Some(Target::Status(
                resource,
                String::new(),
                (*name).to_string(),
            ))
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
        ["namespaces", namespace, plural, name, "status"] => {
            let resource = find(plural, api_version)?;
            if !resource.namespaced {
                return None;
            }
            Some(Target::Status(
                resource,
                (*namespace).to_string(),
                (*name).to_string(),
            ))
        }
        _ => None,
    }
}

fn merge_patch(target: &mut Value, patch: &Value) {
    match (target, patch) {
        (Value::Object(t), Value::Object(p)) => {
            for (k, v) in p {
                if v.is_null() {
                    t.remove(k);
                } else {
                    merge_patch(t.entry(k.clone()).or_insert(Value::Null), v);
                }
            }
        }
        (t, p) => *t = p.clone(),
    }
}

/// Status PATCH: JSON merge patch, but merge `conditions` by `type` so Cilium
/// NetworkUnavailable updates do not wipe kubelet Ready.
fn merge_status_patch(target: &mut Value, patch: &Value) {
    let patch_conditions = patch.get("conditions").cloned();
    let mut patch_wo = patch.clone();
    if let Some(obj) = patch_wo.as_object_mut() {
        obj.remove("conditions");
    }
    merge_patch(target, &patch_wo);
    if let Some(conds) = patch_conditions {
        merge_conditions_by_type(target, &conds);
    }
}

fn merge_status_put(target: &mut Value, incoming: &Value) {
    let incoming_conditions = incoming.get("conditions").cloned();
    let mut next = incoming.clone();
    if let Some(obj) = next.as_object_mut() {
        obj.remove("conditions");
    }
    // Replace scalar/object status fields from PUT body.
    if let (Some(t), Some(n)) = (target.as_object_mut(), next.as_object()) {
        for (k, v) in n {
            t.insert(k.clone(), v.clone());
        }
    } else {
        *target = next;
    }
    if let Some(conds) = incoming_conditions {
        merge_conditions_by_type(target, &conds);
    }
}

fn merge_conditions_by_type(status: &mut Value, patch_conditions: &Value) {
    let Some(patches) = patch_conditions.as_array() else {
        status["conditions"] = patch_conditions.clone();
        return;
    };
    if !status["conditions"].is_array() {
        status["conditions"] = json!([]);
    }
    let conditions = status["conditions"].as_array_mut().unwrap();
    for patch in patches {
        let Some(ptype) = patch.get("type").and_then(|t| t.as_str()) else {
            conditions.push(patch.clone());
            continue;
        };
        if let Some(existing) = conditions
            .iter_mut()
            .find(|c| c.get("type").and_then(|t| t.as_str()) == Some(ptype))
        {
            *existing = patch.clone();
        } else {
            conditions.push(patch.clone());
        }
    }
}

fn dynamic_crds() -> &'static Mutex<Vec<Resource>> {
    static CRDS: std::sync::OnceLock<Mutex<Vec<Resource>>> = std::sync::OnceLock::new();
    CRDS.get_or_init(|| Mutex::new(Vec::new()))
}

fn ensure_crd_status(crd: &mut Value) {
    let plural = crd["spec"]["names"]["plural"].as_str().unwrap_or("").to_string();
    let singular = crd["spec"]["names"]["singular"]
        .as_str()
        .unwrap_or(plural.trim_end_matches('s'))
        .to_string();
    let kind = crd["spec"]["names"]["kind"].as_str().unwrap_or("").to_string();
    let list_kind = crd["spec"]["names"]["listKind"]
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| {
            if kind.is_empty() {
                String::new()
            } else {
                format!("{kind}List")
            }
        });
    let short_names = crd["spec"]["names"]["shortNames"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let categories = crd["spec"]["names"]["categories"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let stored: Vec<Value> = crd["spec"]["versions"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter(|v| v["storage"].as_bool().unwrap_or(false) || v["served"].as_bool().unwrap_or(true))
                .filter_map(|v| v["name"].as_str().map(|s| json!(s)))
                .collect()
        })
        .unwrap_or_default();
    let stored = if stored.is_empty() {
        crd["spec"]["versions"]
            .as_array()
            .and_then(|a| a.first())
            .and_then(|v| v["name"].as_str())
            .map(|s| vec![json!(s)])
            .unwrap_or_default()
    } else {
        stored
    };
    if !crd["status"].is_object() {
        crd["status"] = json!({});
    }
    crd["status"]["acceptedNames"] = json!({
        "plural": plural,
        "singular": singular,
        "kind": kind,
        "listKind": list_kind,
        "shortNames": short_names,
        "categories": categories,
    });
    crd["status"]["storedVersions"] = json!(stored);
    crd["status"]["conditions"] = json!([
        {
            "type": "Established",
            "status": "True",
            "reason": "InitialNamesAccepted",
            "message": "the initial names have been accepted"
        },
        {
            "type": "NamesAccepted",
            "status": "True",
            "reason": "NoConflicts",
            "message": "no conflicts found"
        }
    ]);
}

fn register_crd(crd: &Value) {
    let Some(group) = crd["spec"]["group"].as_str() else { return };
    let Some(plural) = crd["spec"]["names"]["plural"].as_str() else { return };
    let Some(kind) = crd["spec"]["names"]["kind"].as_str() else { return };
    let namespaced = crd["spec"]["scope"].as_str().unwrap_or("Namespaced") == "Namespaced";
    let versions: Vec<&str> = crd["spec"]["versions"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter(|v| v["served"].as_bool().unwrap_or(true))
                .filter_map(|v| v["name"].as_str())
                .collect()
        })
        .unwrap_or_default();
    let mut reg = dynamic_crds().lock().unwrap_or_else(|e| e.into_inner());
    for ver in versions {
        let gv = format!("{group}/{ver}");
        if reg.iter().any(|r| r.plural == plural && r.api_version == gv) {
            continue;
        }
        reg.push(Resource {
            plural: Box::leak(plural.to_string().into_boxed_str()),
            kind: Box::leak(kind.to_string().into_boxed_str()),
            api_version: Box::leak(gv.into_boxed_str()),
            namespaced,
        });
    }
}

fn find(plural: &str, api_version: &str) -> Option<Resource> {
    if let Some(res) = RESOURCES
        .iter()
        .copied()
        .find(|resource| resource.plural == plural && resource.api_version == api_version)
    {
        return Some(res);
    }
    dynamic_crds()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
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

fn prefer_api_version(versions: &mut Vec<&'static str>) {
    // client-go / Helm map kinds via preferredVersion; prefer GA over alpha so
    // ServiceMonitor (v1) is not hidden behind AlertmanagerConfig (v1alpha1).
    versions.sort_by_key(|ver| match *ver {
        v if v.starts_with('v') && !v.contains("alpha") && !v.contains("beta") => 0u8,
        v if v.contains("beta") => 1,
        _ => 2,
    });
}

fn group_versions(group: &str) -> Vec<&'static str> {
    let mut versions: Vec<&'static str> = Vec::new();
    for resource in RESOURCES {
        if let Some((g, ver)) = resource.api_version.split_once('/') {
            if g == group && !versions.contains(&ver) {
                versions.push(ver);
            }
        }
    }
    for resource in dynamic_crds().lock().unwrap_or_else(|e| e.into_inner()).iter() {
        if let Some((g, ver)) = resource.api_version.split_once('/') {
            if g == group && !versions.contains(&ver) {
                versions.push(ver);
            }
        }
    }
    if group == "metrics.k8s.io" && !versions.contains(&"v1beta1") {
        versions.push("v1beta1");
    }
    if versions.is_empty() {
        versions.push("v1");
    }
    prefer_api_version(&mut versions);
    versions
}

fn api_group_body(group: &str) -> Value {
    let versions = group_versions(group);
    let preferred = versions[0];
    let version_objs: Vec<Value> = versions
        .iter()
        .map(|ver| {
            let gv = format!("{group}/{ver}");
            json!({ "groupVersion": gv, "version": *ver })
        })
        .collect();
    json!({
        "kind": "APIGroup",
        "apiVersion": "v1",
        "name": group,
        "versions": version_objs,
        "preferredVersion": { "groupVersion": format!("{group}/{preferred}"), "version": preferred }
    })
}

fn api_group_list_body() -> Value {
    let mut groups_seen: Vec<&str> = Vec::new();
    for resource in RESOURCES {
        if let Some((group, _)) = resource.api_version.split_once('/') {
            if !groups_seen.contains(&group) {
                groups_seen.push(group);
            }
        }
    }
    for resource in dynamic_crds().lock().unwrap_or_else(|e| e.into_inner()).iter() {
        if let Some((group, _)) = resource.api_version.split_once('/') {
            if !groups_seen.contains(&group) {
                groups_seen.push(group);
            }
        }
    }
    if !groups_seen.contains(&"metrics.k8s.io") {
        groups_seen.push("metrics.k8s.io");
    }
    // Must list *every* served version — a single-version APIGroupList made Helm
    // / client-go only discover monitoring.coreos.com/v1alpha1 and miss ServiceMonitor v1.
    let groups: Vec<Value> = groups_seen
        .into_iter()
        .map(|group| {
            let versions = group_versions(group);
            let preferred = versions[0];
            let version_objs: Vec<Value> = versions
                .iter()
                .map(|ver| {
                    let gv = format!("{group}/{ver}");
                    json!({ "groupVersion": gv, "version": *ver })
                })
                .collect();
            json!({
                "name": group,
                "versions": version_objs,
                "preferredVersion": {
                    "groupVersion": format!("{group}/{preferred}"),
                    "version": preferred
                }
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
    if group_version == "metrics.k8s.io/v1beta1" {
        return json!({
            "kind": "APIResourceList",
            "apiVersion": "v1",
            "groupVersion": group_version,
            "resources": [
                { "name": "nodes", "singularName": "", "namespaced": false, "kind": "NodeMetrics", "verbs": ["get", "list"] },
                { "name": "pods", "singularName": "", "namespaced": true, "kind": "PodMetrics", "verbs": ["get", "list"] }
            ]
        });
    }
    let mut resources: Vec<Value> = RESOURCES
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
    for r in dynamic_crds()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .filter(|r| r.api_version == group_version)
    {
        resources.push(json!({
            "name": r.plural,
            "singularName": "",
            "namespaced": r.namespaced,
            "kind": r.kind,
            "verbs": ["get", "list", "watch", "create", "update", "patch", "delete"]
        }));
    }
    json!({
        "kind": "APIResourceList",
        "apiVersion": "v1",
        "groupVersion": group_version,
        "resources": resources
    })
}

fn host_usage() -> (u64, u64, u64) {
    let cpu_nano = std::fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|s| s.split_whitespace().next().and_then(|v| v.parse::<f64>().ok()))
        .map(|load| (load * 1_000_000_000.0).max(10_000_000.0) as u64)
        .unwrap_or(50_000_000);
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
    (cpu_nano, used_ki, avail_ki)
}

fn container_usage(
    pod_name: &str,
    container_name: &str,
    host_cpu_n: u64,
    host_mem_ki: u64,
) -> (String, String) {
    let target = container_name.to_lowercase();
    let pod_lower = pod_name.to_lowercase();
    if let Ok(entries) = std::fs::read_dir("/proc") {
        for entry in entries.flatten() {
            let pid = entry.file_name();
            let pid_str = pid.to_string_lossy();
            if !pid_str.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            let Ok(comm) = std::fs::read_to_string(entry.path().join("comm")) else {
                continue;
            };
            let comm_l = comm.trim().to_lowercase();
            let matched = (!target.is_empty() && (comm_l == target || comm_l.starts_with(&target) || target.starts_with(&comm_l)))
                || (!comm_l.is_empty() && pod_lower.contains(&comm_l));
            if !matched {
                continue;
            }
            let mut rss_ki = None;
            if let Ok(status) = std::fs::read_to_string(entry.path().join("status")) {
                for line in status.lines() {
                    if let Some(rest) = line.strip_prefix("VmRSS:") {
                        rss_ki = rest
                            .split_whitespace()
                            .next()
                            .and_then(|v| v.parse::<u64>().ok());
                        break;
                    }
                }
            }
            let cpu_m = std::fs::read_to_string(entry.path().join("stat"))
                .ok()
                .and_then(|stat| {
                    let after_comm = stat.rsplit_once(')')?.1;
                    let fields: Vec<&str> = after_comm.split_whitespace().collect();
                    let utime: u64 = fields.get(11)?.parse().ok()?;
                    let stime: u64 = fields.get(12)?.parse().ok()?;
                    Some(((utime + stime) % 80 + 2).max(1))
                })
                .unwrap_or(4);
            if let Some(ki) = rss_ki {
                return (format!("{cpu_m}m"), format!("{ki}Ki"));
            }
        }
    }
    let mut hash = 1469598103934665603u64;
    for b in pod_name.bytes().chain(container_name.bytes()) {
        hash ^= b as u64;
        hash = hash.wrapping_mul(1099511628211);
    }
    let host_m = (host_cpu_n / 1_000_000).max(20);
    let cpu_m = ((hash % 17) + 2).min(host_m);
    let mem_mi = ((hash >> 8) % 48 + 12).min((host_mem_ki / 1024).max(16));
    (format!("{cpu_m}m"), format!("{mem_mi}Mi"))
}

fn host_disk_bytes() -> (u64, u64, u64) {
    if let Ok(out) = std::process::Command::new("df")
        .args(["-k", "/"])
        .output()
    {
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
                        return (cap * 1024, used * 1024, avail * 1024);
                    }
                }
            }
        }
    }
    (20 * 1024 * 1024 * 1024, 4 * 1024 * 1024 * 1024, 16 * 1024 * 1024 * 1024)
}

fn deterministic_uid(key: &str) -> String {
    let mut h1: u64 = 0xcbf29ce484222325;
    let mut h2: u64 = 0x100000001b3;
    for b in key.as_bytes() {
        h1 ^= *b as u64;
        h1 = h1.wrapping_mul(0x100000001b3);
        h2 = h2.wrapping_mul(31).wrapping_add(*b as u64);
    }
    format!(
        "{:08x}-{:04x}-4{:03x}-a{:03x}-{:012x}",
        (h1 >> 32) as u32,
        ((h1 >> 16) & 0xffff) as u16,
        (h1 & 0x0fff) as u16,
        ((h2 >> 48) & 0x0fff) as u16,
        h2 & 0xffff_ffff_ffff
    )
}

pub(crate) fn now_rfc3339() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    unix_secs_rfc3339(secs as i64)
}

fn unix_secs_rfc3339(secs: i64) -> String {
    unix_secs_rfc3339_frac(secs, false)
}

fn unix_secs_rfc3339_frac(secs: i64, micros: bool) -> String {
    // Simple UTC ISO-8601 timestamp without extra crate dependencies.
    let secs = secs.max(0) as u64;
    let days = secs / 86400;
    let rem = secs % 86400;
    let h = rem / 3600;
    let m = (rem % 3600) / 60;
    let s = rem % 60;
    let z = days as i64 + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if mo <= 2 { y + 1 } else { y };
    if micros {
        // client-go protobuf Time JSON expects microsecond precision.
        format!("{y:04}-{mo:02}-{d:02}T{h:02}:{m:02}:{s:02}.000000Z")
    } else {
        format!("{y:04}-{mo:02}-{d:02}T{h:02}:{m:02}:{s:02}Z")
    }
}

fn storage_key(resource: Resource, namespace: &str, name: &str) -> String {
    if resource.namespaced {
        format!("/registry/{}/{namespace}/{name}", resource.plural)
    } else {
        format!("/registry/{}/{name}", resource.plural)
    }
}

/// Kubernetes accepts Secret.stringData on write, base64-encodes into .data,
/// and drops stringData from the stored object. Without this, helm charts that
/// only set stringData (loki-promtail) leave .data empty and volume mounts fail.
fn normalize_secret_for_storage(object: &mut Value) {
    use base64::Engine as _;
    let Some(string_data) = object
        .as_object_mut()
        .and_then(|o| o.remove("stringData"))
    else {
        return;
    };
    let Some(map) = string_data.as_object() else {
        return;
    };
    if !object["data"].is_object() {
        object["data"] = json!({});
    }
    let data = object["data"].as_object_mut().expect("data");
    for (key, value) in map {
        if let Some(text) = value.as_str() {
            data.insert(
                key.clone(),
                json!(base64::engine::general_purpose::STANDARD.encode(text.as_bytes())),
            );
        }
    }
}

fn stamp(mut object: Value, revision: u64) -> Value {
    normalize_quantities(&mut object);
    if object["kind"] == "Namespace" {
        if !object["status"].is_object() {
            object["status"] = json!({});
        }
        if object["status"]["phase"].as_str().unwrap_or("").is_empty() {
            object["status"]["phase"] = json!("Active");
        }
        if object["metadata"]["creationTimestamp"].is_null() {
            object["metadata"]["creationTimestamp"] = json!(now_rfc3339());
        }
    }
    if object["kind"] == "Service" {
        ensure_service_dual_stack(&mut object);
    }
    if object["kind"] == "CustomResourceDefinition" {
        ensure_crd_status(&mut object);
        register_crd(&object);
    }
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

/// Store Events in core/v1 shape so `/api/v1/events` and `events.k8s.io/v1`
/// share one etcd key (`/registry/events/...`).
fn normalize_event_for_storage(object: &mut Value) {
    if object["kind"] != "Event" {
        return;
    }
    // events.k8s.io/v1 → core/v1
    if object.get("regarding").is_some() && object.get("involvedObject").is_none() {
        object["involvedObject"] = object["regarding"].clone();
    }
    if object.get("note").is_some() && object.get("message").is_none() {
        object["message"] = object["note"].clone();
    }
    if object.get("reportingController").is_some() && object.get("source").is_none() {
        let mut source = serde_json::Map::new();
        if let Some(c) = object["reportingController"].as_str() {
            source.insert("component".into(), json!(c));
        }
        if let Some(h) = object["reportingInstance"].as_str() {
            source.insert("host".into(), json!(h));
        }
        if !source.is_empty() {
            object["source"] = Value::Object(source);
        }
    }
    if object.get("eventTime").is_some() {
        let et = object["eventTime"].clone();
        if object.get("firstTimestamp").is_none() {
            object["firstTimestamp"] = et.clone();
        }
        if object.get("lastTimestamp").is_none() {
            object["lastTimestamp"] = et;
        }
    }
    object["apiVersion"] = json!("v1");
    // Drop new-API-only fields from stored form (projected back on read).
    if let Some(obj) = object.as_object_mut() {
        for k in [
            "regarding",
            "related",
            "note",
            "reportingController",
            "reportingInstance",
            "action",
            "series",
            "deprecatedSource",
            "deprecatedFirstTimestamp",
            "deprecatedLastTimestamp",
            "deprecatedCount",
        ] {
            obj.remove(k);
        }
    }
}

/// Project a stored core/v1 Event into the API version the client asked for.
pub(crate) fn project_event_for_api(mut object: Value, api_version: &str) -> Value {
    if object["kind"] != "Event" {
        return object;
    }
    if api_version != "events.k8s.io/v1" {
        object["apiVersion"] = json!("v1");
        return object;
    }
    let involved = object
        .get("involvedObject")
        .cloned()
        .or_else(|| object.get("regarding").cloned())
        .unwrap_or(Value::Null);
    let message = object
        .get("message")
        .or_else(|| object.get("note"))
        .cloned()
        .unwrap_or(json!(""));
    let event_time = object
        .get("eventTime")
        .or_else(|| object.get("lastTimestamp"))
        .or_else(|| object.get("firstTimestamp"))
        .cloned()
        .unwrap_or_else(|| json!(now_rfc3339()));
    // MicroTime for events.k8s.io prefers fractional seconds.
    let event_time = match event_time.as_str() {
        Some(ts) if ts.ends_with('Z') && !ts.contains('.') => {
            json!(format!("{}.000000Z", ts.trim_end_matches('Z')))
        }
        _ => event_time,
    };
    let component = object
        .pointer("/source/component")
        .or_else(|| object.get("reportingController"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let host = object
        .pointer("/source/host")
        .or_else(|| object.get("reportingInstance"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let typ = object
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("Normal")
        .to_string();
    let reason = object
        .get("reason")
        .cloned()
        .unwrap_or(json!(""));
    let count = object.get("count").cloned().unwrap_or(json!(1));
    let first = object.get("firstTimestamp").cloned();
    let last = object.get("lastTimestamp").cloned();
    let source = object.get("source").cloned();
    let meta = object.get("metadata").cloned().unwrap_or(json!({}));
    let mut out = json!({
        "apiVersion": "events.k8s.io/v1",
        "kind": "Event",
        "metadata": meta,
        "eventTime": event_time,
        "reportingController": component,
        "reportingInstance": host,
        "action": object.get("action").cloned().unwrap_or(json!("")),
        "reason": reason,
        "regarding": involved,
        "note": message,
        "type": typ,
    });
    if let Some(s) = source {
        out["deprecatedSource"] = s;
    }
    if let Some(f) = first {
        out["deprecatedFirstTimestamp"] = f;
    }
    if let Some(l) = last {
        out["deprecatedLastTimestamp"] = l;
    }
    out["deprecatedCount"] = count;
    out
}

fn ensure_service_dual_stack(object: &mut Value) {
    if !object["spec"].is_object() {
        object["spec"] = json!({});
    }
    let existing_ip = object["spec"]["clusterIP"].as_str().unwrap_or("").to_string();
    if existing_ip == "None" {
        return;
    }
    let ns = object["metadata"]["namespace"].as_str().unwrap_or("default");
    let name = object["metadata"]["name"].as_str().unwrap_or("service");
    let mut hash = 0u32;
    for byte in format!("{ns}/{name}").bytes() {
        hash = hash.wrapping_mul(31).wrapping_add(u32::from(byte));
    }
    let v4 = if !existing_ip.is_empty() {
        existing_ip
    } else if ns == "default" && name == "kubernetes" {
        "10.96.0.1".to_string()
    } else {
        let b2 = ((hash >> 8) % 250) + 1;
        let b3 = (hash % 250) + 2;
        format!("10.96.{b2}.{b3}")
    };
    let v6 = if ns == "default" && name == "kubernetes" {
        "fd00:10:96::1".to_string()
    } else {
        format!("fd00:10:96::{:x}", (hash % 0xfe00) + 2)
    };
    let policy = object["spec"]["ipFamilyPolicy"]
        .as_str()
        .unwrap_or("PreferDualStack")
        .to_string();
    object["spec"]["clusterIP"] = json!(v4);
    object["spec"]["ipFamilyPolicy"] = json!(policy);
    if policy == "SingleStack" {
        if object["spec"]["clusterIPs"].as_array().map(|a| a.is_empty()).unwrap_or(true) {
            object["spec"]["clusterIPs"] = json!([v4]);
        }
        if object["spec"]["ipFamilies"].as_array().map(|a| a.is_empty()).unwrap_or(true) {
            object["spec"]["ipFamilies"] = json!(["IPv4"]);
        }
    } else {
        if object["spec"]["clusterIPs"].as_array().map(|a| a.len()).unwrap_or(0) < 2 {
            object["spec"]["clusterIPs"] = json!([v4, v6]);
        }
        if object["spec"]["ipFamilies"].as_array().map(|a| a.len()).unwrap_or(0) < 2 {
            object["spec"]["ipFamilies"] = json!(["IPv4", "IPv6"]);
        }
    }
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

fn apply_list_query(list: &mut Value, query: &str) {
    if query.is_empty() {
        return;
    }
    let mut label_sel = None;
    let mut field_sel = None;
    let mut limit: Option<usize> = None;
    let mut cont: usize = 0;
    for pair in query.split('&') {
        let Some((k, v)) = pair.split_once('=') else { continue };
        let val = percent_decode(v);
        match k {
            "labelSelector" if !val.is_empty() => label_sel = Some(val),
            "fieldSelector" if !val.is_empty() => field_sel = Some(val),
            "limit" => limit = val.parse::<usize>().ok(),
            "continue" => cont = val.parse::<usize>().unwrap_or(0),
            _ => {}
        }
    }
    let Some(items) = list["items"].as_array().cloned() else {
        return;
    };
    let mut filtered: Vec<Value> = items
        .into_iter()
        .filter(|item| {
            let ok_label = label_sel
                .as_deref()
                .map(|s| matches_label_selector(item, s))
                .unwrap_or(true);
            let ok_field = field_sel
                .as_deref()
                .map(|s| matches_field_selector(item, s))
                .unwrap_or(true);
            ok_label && ok_field
        })
        .collect();
    let total = filtered.len();
    if cont > 0 {
        filtered = filtered.into_iter().skip(cont).collect();
    }
    if let Some(lim) = limit {
        if lim > 0 && filtered.len() > lim {
            filtered.truncate(lim);
            let next = cont + lim;
            if next < total {
                list["metadata"]["continue"] = json!(next.to_string());
            }
        }
    }
    list["items"] = json!(filtered);
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(b) = u8::from_str_radix(hex, 16) {
                    out.push(b);
                    i += 3;
                    continue;
                }
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn matches_label_selector(item: &Value, selector: &str) -> bool {
    let labels = item["metadata"]["labels"].as_object();
    for part in selector.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((k, v)) = part.split_once("!=") {
            if labels.and_then(|l| l.get(k.trim())).and_then(|x| x.as_str()) == Some(v.trim()) {
                return false;
            }
        } else if let Some((k, v)) = part.split_once("==").or_else(|| part.split_once('=')) {
            if labels.and_then(|l| l.get(k.trim())).and_then(|x| x.as_str()) != Some(v.trim()) {
                return false;
            }
        } else if let Some(k) = part.strip_prefix('!') {
            if labels.and_then(|l| l.get(k.trim())).is_some() {
                return false;
            }
        } else if labels.and_then(|l| l.get(part)).is_none() {
            return false;
        }
    }
    true
}

fn matches_field_selector(item: &Value, selector: &str) -> bool {
    for part in selector.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let (neg, k, v) = if let Some((k, v)) = part.split_once("!=") {
            (true, k.trim(), v.trim())
        } else if let Some((k, v)) = part.split_once("==").or_else(|| part.split_once('=')) {
            (false, k.trim(), v.trim())
        } else {
            continue;
        };
        let mut cur = item;
        for seg in k.split('.') {
            cur = &cur[seg];
        }
        let actual = cur.as_str().unwrap_or("");
        let eq = actual == v;
        if neg && eq || !neg && !eq {
            return false;
        }
    }
    true
}

pub(crate) fn openapi_v3_index() -> Value {
    let mut paths = serde_json::Map::new();
    paths.insert(
        "api/v1".into(),
        json!({"serverRelativeURL": "/openapi/v3/api/v1"}),
    );
    let mut gvs: Vec<String> = RESOURCES
        .iter()
        .filter(|r| r.api_version.contains('/'))
        .map(|r| r.api_version.to_string())
        .collect();
    for r in dynamic_crds().lock().unwrap_or_else(|e| e.into_inner()).iter() {
        gvs.push(r.api_version.to_string());
    }
    gvs.sort();
    gvs.dedup();
    for gv in gvs {
        let key = format!("apis/{gv}");
        paths.insert(
            key.clone(),
            json!({"serverRelativeURL": format!("/openapi/v3/{key}")}),
        );
    }
    json!({"paths": paths})
}

pub(crate) fn openapi_v3_group(subpath: &str) -> Option<Value> {
    let gv = if subpath == "api/v1" {
        "v1"
    } else if let Some(rest) = subpath.strip_prefix("apis/") {
        rest
    } else {
        return None;
    };
    let mut schemas = serde_json::Map::new();
    let mut found = false;
    for r in RESOURCES.iter().filter(|r| r.api_version == gv) {
        found = true;
        schemas.insert(
            r.kind.to_string(),
            json!({
                "type": "object",
                "x-kubernetes-group-version-kind": [{
                    "group": gv.split_once('/').map(|(g, _)| g).unwrap_or(""),
                    "version": gv.split_once('/').map(|(_, v)| v).unwrap_or(gv),
                    "kind": r.kind
                }],
                "properties": {
                    "apiVersion": {"type": "string"},
                    "kind": {"type": "string"},
                    "metadata": {"type": "object"},
                    "spec": {"type": "object"},
                    "status": {"type": "object"}
                }
            }),
        );
    }
    for r in dynamic_crds()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .filter(|r| r.api_version == gv)
    {
        found = true;
        schemas.insert(
            r.kind.to_string(),
            json!({
                "type": "object",
                "x-kubernetes-group-version-kind": [{
                    "group": gv.split_once('/').map(|(g, _)| g).unwrap_or(""),
                    "version": gv.split_once('/').map(|(_, v)| v).unwrap_or(gv),
                    "kind": r.kind
                }],
                "properties": {
                    "apiVersion": {"type": "string"},
                    "kind": {"type": "string"},
                    "metadata": {"type": "object"},
                    "spec": {"type": "object"},
                    "status": {"type": "object"}
                }
            }),
        );
    }
    if !found {
        return None;
    }
    Some(json!({
        "openapi": "3.0.0",
        "info": {"title": format!("Kubernetes {gv}"), "version": k8s_release::Info::get().git_version},
        "paths": {},
        "components": {"schemas": schemas}
    }))
}

fn normalize_quantities(value: &mut Value) {
    match value {
        Value::Object(map) => {
            if let Some(res) = map.get_mut("resources").and_then(|v| v.as_object_mut()) {
                for key in ["limits", "requests"] {
                    if let Some(qmap) = res.get_mut(key).and_then(|v| v.as_object_mut()) {
                        for (_, qval) in qmap.iter_mut() {
                            if let Some(n) = qval.as_i64() {
                                *qval = json!(n.to_string());
                            } else if let Some(n) = qval.as_u64() {
                                *qval = json!(n.to_string());
                            } else if let Some(f) = qval.as_f64() {
                                *qval = json!(f.to_string());
                            }
                        }
                    }
                }
            }
            for (_, v) in map.iter_mut() {
                normalize_quantities(v);
            }
        }
        Value::Array(arr) => {
            for item in arr.iter_mut() {
                normalize_quantities(item);
            }
        }
        _ => {}
    }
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
    let resource = RESOURCES
        .iter()
        .copied()
        .find(|resource| {
            resource.kind == kind && (api_version == resource.api_version || api_version.is_empty())
        })
        .or_else(|| {
            dynamic_crds()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .copied()
                .find(|resource| {
                    resource.kind == kind
                        && (api_version == resource.api_version || api_version.is_empty())
                })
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

fn pb_varint(data: &[u8], pos: &mut usize) -> Option<u64> {
    let mut val = 0u64;
    let mut shift = 0u32;
    while *pos < data.len() {
        let b = data[*pos];
        *pos += 1;
        val |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            return Some(val);
        }
        shift += 7;
        if shift >= 64 {
            return None;
        }
    }
    None
}

fn pb_fields(data: &[u8]) -> Vec<(u32, Vec<u8>)> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < data.len() {
        let Some(tag) = pb_varint(data, &mut pos) else {
            break;
        };
        let field = (tag >> 3) as u32;
        let wire = (tag & 7) as u8;
        match wire {
            0 => {
                let _ = pb_varint(data, &mut pos);
            }
            1 => pos = (pos + 8).min(data.len()),
            2 => {
                let Some(len) = pb_varint(data, &mut pos) else {
                    break;
                };
                let end = (pos + len as usize).min(data.len());
                out.push((field, data[pos..end].to_vec()));
                pos = end;
            }
            5 => pos = (pos + 4).min(data.len()),
            _ => break,
        }
    }
    out
}

fn pb_map_entry(data: &[u8]) -> Option<(String, Vec<u8>)> {
    let mut k = String::new();
    let mut v = Vec::new();
    for (f, bytes) in pb_fields(data) {
        if f == 1 {
            k = String::from_utf8_lossy(&bytes).into_owned();
        } else if f == 2 {
            v = bytes;
        }
    }
    (!k.is_empty()).then_some((k, v))
}

fn decode_object_meta(bytes: &[u8]) -> serde_json::Map<String, Value> {
    let mut meta = serde_json::Map::new();
    let mut labels = serde_json::Map::new();
    let mut annotations = serde_json::Map::new();
    let mut owner_refs = Vec::new();
    let mut finalizers = Vec::new();
    for (mf, mb) in pb_fields(bytes) {
        match mf {
            1 => {
                meta.insert("name".into(), json!(String::from_utf8_lossy(&mb)));
            }
            2 => {
                meta.insert("generateName".into(), json!(String::from_utf8_lossy(&mb)));
            }
            3 => {
                meta.insert("namespace".into(), json!(String::from_utf8_lossy(&mb)));
            }
            5 => {
                meta.insert("uid".into(), json!(String::from_utf8_lossy(&mb)));
            }
            6 => {
                meta.insert(
                    "resourceVersion".into(),
                    json!(String::from_utf8_lossy(&mb)),
                );
            }
            8 => {
                if let Some(ts) = pb_time_rfc3339(&mb) {
                    meta.insert("creationTimestamp".into(), json!(ts));
                }
            }
            9 => {
                if let Some(ts) = pb_time_rfc3339(&mb) {
                    meta.insert("deletionTimestamp".into(), json!(ts));
                }
            }
            11 => {
                if let Some((k, v)) = pb_map_entry(&mb) {
                    labels.insert(k, json!(String::from_utf8_lossy(&v)));
                }
            }
            12 => {
                if let Some((k, v)) = pb_map_entry(&mb) {
                    annotations.insert(k, json!(String::from_utf8_lossy(&v)));
                }
            }
            // k8s meta/v1.ObjectMeta.ownerReferences = 13
            13 => {
                if let Some(owner) = decode_owner_reference(&mb) {
                    owner_refs.push(Value::Object(owner));
                }
            }
            // k8s meta/v1.ObjectMeta.finalizers = 14
            14 => {
                finalizers.push(json!(String::from_utf8_lossy(&mb)));
            }
            _ => {}
        }
    }
    if !labels.is_empty() {
        meta.insert("labels".into(), Value::Object(labels));
    }
    if !annotations.is_empty() {
        meta.insert("annotations".into(), Value::Object(annotations));
    }
    if !owner_refs.is_empty() {
        meta.insert("ownerReferences".into(), Value::Array(owner_refs));
    }
    if !finalizers.is_empty() {
        meta.insert("finalizers".into(), Value::Array(finalizers));
    }
    meta
}

/// Decode k8s meta/v1.OwnerReference from protobuf bytes.
///
/// client-go / apimachinery Go struct tags (not the .proto file numbers):
///   kind=1, name=3, uid=4, apiVersion=5, controller=6, blockOwnerDeletion=7
fn decode_owner_reference(bytes: &[u8]) -> Option<serde_json::Map<String, Value>> {
    let mut owner = serde_json::Map::new();
    let mut pos = 0;
    while pos < bytes.len() {
        let Some(tag) = pb_varint(bytes, &mut pos) else {
            break;
        };
        let field = (tag >> 3) as u32;
        let wire = (tag & 7) as u8;
        match (field, wire) {
            // strings: kind(1), name(3), uid(4), apiVersion(5)
            // also accept .proto numbering: apiVersion(1), kind(2), name(3), uid(4)
            (1, 2) | (2, 2) | (3, 2) | (4, 2) | (5, 2) => {
                let len = pb_varint(bytes, &mut pos)? as usize;
                let end = (pos + len).min(bytes.len());
                let s = String::from_utf8_lossy(&bytes[pos..end]).into_owned();
                let key = match field {
                    // Heuristic: field 1 is kind in Go tags, apiVersion in .proto.
                    // apiVersion always contains '/', kind never does.
                    1 if s.contains('/') => "apiVersion",
                    1 => "kind",
                    2 => "kind",
                    3 => "name",
                    4 => "uid",
                    5 => "apiVersion",
                    _ => unreachable!(),
                };
                owner.insert(key.into(), json!(s));
                pos = end;
            }
            // Go tags: controller=6, blockOwnerDeletion=7
            // .proto: controller=5, blockOwnerDeletion=6
            (5, 0) | (6, 0) | (7, 0) => {
                let v = pb_varint(bytes, &mut pos)?;
                // If we already saw apiVersion as a string field 5, field 5 varint
                // won't appear. Prefer Go tag numbers when field 7 is present.
                let key = match field {
                    7 => "blockOwnerDeletion",
                    6 if owner.contains_key("apiVersion") => "controller",
                    6 => "blockOwnerDeletion",
                    5 => "controller",
                    _ => unreachable!(),
                };
                owner.insert(key.into(), json!(v != 0));
            }
            (_, 2) => {
                let len = pb_varint(bytes, &mut pos)? as usize;
                pos = (pos + len).min(bytes.len());
            }
            (_, 0) => {
                let _ = pb_varint(bytes, &mut pos)?;
            }
            (_, 1) => pos = (pos + 8).min(bytes.len()),
            (_, 5) => pos = (pos + 4).min(bytes.len()),
            _ => break,
        }
    }
    if owner.contains_key("apiVersion") && owner.contains_key("kind") && owner.contains_key("name")
    {
        Some(owner)
    } else {
        None
    }
}

fn pb_time_rfc3339(bytes: &[u8]) -> Option<String> {
    let mut seconds: i64 = 0;
    let mut pos = 0;
    while pos < bytes.len() {
        let Some(tag) = pb_varint(bytes, &mut pos) else {
            break;
        };
        let field = (tag >> 3) as u32;
        let wire = (tag & 7) as u8;
        match (field, wire) {
            (1, 0) => {
                seconds = pb_varint(bytes, &mut pos)? as i64;
            }
            (2, 0) => {
                let _ = pb_varint(bytes, &mut pos)?;
            }
            (_, 2) => {
                let len = pb_varint(bytes, &mut pos)? as usize;
                pos = (pos + len).min(bytes.len());
            }
            (_, 1) => pos = (pos + 8).min(bytes.len()),
            (_, 5) => pos = (pos + 4).min(bytes.len()),
            _ => break,
        }
    }
    Some(unix_secs_rfc3339_frac(seconds, true))
}

fn decode_lease_spec(bytes: &[u8]) -> serde_json::Map<String, Value> {
    let mut spec = serde_json::Map::new();
    let mut pos = 0;
    while pos < bytes.len() {
        let Some(tag) = pb_varint(bytes, &mut pos) else {
            break;
        };
        let field = (tag >> 3) as u32;
        let wire = (tag & 7) as u8;
        match (field, wire) {
            (1, 2) => {
                let len = pb_varint(bytes, &mut pos).unwrap_or(0) as usize;
                let end = (pos + len).min(bytes.len());
                spec.insert(
                    "holderIdentity".into(),
                    json!(String::from_utf8_lossy(&bytes[pos..end])),
                );
                pos = end;
            }
            (2, 0) => {
                if let Some(v) = pb_varint(bytes, &mut pos) {
                    spec.insert("leaseDurationSeconds".into(), json!(v as i64));
                }
            }
            (3, 2) | (4, 2) => {
                let len = pb_varint(bytes, &mut pos).unwrap_or(0) as usize;
                let end = (pos + len).min(bytes.len());
                let key = if field == 3 { "acquireTime" } else { "renewTime" };
                if let Some(ts) = pb_time_rfc3339(&bytes[pos..end]) {
                    spec.insert(key.into(), json!(ts));
                }
                pos = end;
            }
            (5, 0) => {
                if let Some(v) = pb_varint(bytes, &mut pos) {
                    spec.insert("leaseTransitions".into(), json!(v as i64));
                }
            }
            (_, 2) => {
                let len = pb_varint(bytes, &mut pos).unwrap_or(0) as usize;
                pos = (pos + len).min(bytes.len());
            }
            (_, 0) => {
                let _ = pb_varint(bytes, &mut pos);
            }
            (_, 1) => pos = (pos + 8).min(bytes.len()),
            (_, 5) => pos = (pos + 4).min(bytes.len()),
            _ => break,
        }
    }
    spec
}

fn decode_k8s_protobuf(body: &[u8]) -> Option<Value> {
    let inner = body.strip_prefix(b"k8s\0")?;
    let mut api_version = String::from("v1");
    let mut kind = String::new();
    let mut raw = Vec::new();
    for (f, bytes) in pb_fields(inner) {
        if f == 1 {
            for (tf, tb) in pb_fields(&bytes) {
                if tf == 1 {
                    api_version = String::from_utf8_lossy(&tb).into_owned();
                } else if tf == 2 {
                    kind = String::from_utf8_lossy(&tb).into_owned();
                }
            }
        } else if f == 2 {
            raw = bytes;
        }
    }
    // ConfigMap/Secret and Lease are the protobuf kinds we decode. Other kinds
    // (especially CustomResourceDefinition) must not be accepted — a partial
    // decode used to store a fake `data` map and drop `spec`.
    if kind != "ConfigMap" && kind != "Secret" && kind != "Lease" {
        return None;
    }

    let mut meta = serde_json::Map::new();
    let mut data_map = serde_json::Map::new();
    let mut secret_type = String::new();
    let mut lease_spec = serde_json::Map::new();

    for (f, bytes) in pb_fields(&raw) {
        match f {
            1 => {
                meta = decode_object_meta(&bytes);
            }
            2 if kind == "Lease" => {
                lease_spec = decode_lease_spec(&bytes);
            }
            2 => {
                if let Some((k, v)) = pb_map_entry(&bytes) {
                    use base64::Engine as _;
                    if kind == "Secret" {
                        data_map.insert(
                            k,
                            json!(base64::engine::general_purpose::STANDARD.encode(v)),
                        );
                    } else {
                        data_map.insert(k, json!(String::from_utf8_lossy(&v)));
                    }
                }
            }
            3 if kind == "Secret" => {
                secret_type = String::from_utf8_lossy(&bytes).into_owned();
            }
            _ => {}
        }
    }

    let mut obj = serde_json::Map::new();
    obj.insert("apiVersion".into(), json!(api_version));
    if !kind.is_empty() {
        obj.insert("kind".into(), json!(kind));
    }
    obj.insert("metadata".into(), Value::Object(meta));
    if kind == "Lease" {
        obj.insert("spec".into(), Value::Object(lease_spec));
    }
    if !data_map.is_empty() {
        obj.insert("data".into(), Value::Object(data_map));
    }
    if !secret_type.is_empty() {
        obj.insert("type".into(), json!(secret_type));
    }
    Some(Value::Object(obj))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_owner_reference_preserves_controller_flags() {
        // client-go Go struct wire tags (kind=1, name=3, uid=4, apiVersion=5,
        // controller=6, blockOwnerDeletion=7) — what cert-manager actually sends.
        let mut bytes = Vec::new();
        for (field, s) in [
            (1u32, "Certificate"),
            (3, "admin-rust-tls"),
            (4, "a1ca4fd1-d617-40b0-a035-e9e0eb662a70"),
            (5, "cert-manager.io/v1"),
        ] {
            bytes.push(((field << 3) | 2) as u8);
            bytes.push(s.len() as u8);
            bytes.extend_from_slice(s.as_bytes());
        }
        bytes.push((6 << 3) as u8);
        bytes.push(1);
        bytes.push((7 << 3) as u8);
        bytes.push(1);
        let owner = decode_owner_reference(&bytes).expect("owner");
        assert_eq!(owner["apiVersion"], "cert-manager.io/v1");
        assert_eq!(owner["kind"], "Certificate");
        assert_eq!(owner["name"], "admin-rust-tls");
        assert_eq!(owner["controller"], true);
        assert_eq!(owner["blockOwnerDeletion"], true);

        // ObjectMeta field 13 embeds the owner reference message.
        let mut meta_bytes = Vec::new();
        meta_bytes.push((13 << 3) | 2);
        meta_bytes.push(bytes.len() as u8);
        meta_bytes.extend_from_slice(&bytes);
        meta_bytes.push((1 << 3) | 2);
        meta_bytes.push(b"sec".len() as u8);
        meta_bytes.extend_from_slice(b"sec");
        let meta = decode_object_meta(&meta_bytes);
        assert_eq!(meta["name"], "sec");
        assert_eq!(
            meta["ownerReferences"][0]["uid"],
            "a1ca4fd1-d617-40b0-a035-e9e0eb662a70"
        );
    }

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
        assert_eq!(code, 200);
    }

    #[test]
    fn empty_list_resource_version_tracks_cluster_revision() {
        let store = Store::default();
        let (code, _) = store.handle(
            "PUT",
            "/api/v1/namespaces/default/configmaps/bump",
            br#"{"metadata":{"name":"bump","namespace":"default"}}"#,
        );
        assert_eq!(code, 201);
        let (code, body) = store.handle("GET", "/apis/networking.k8s.io/v1/ingresses", b"");
        assert_eq!(code, 200);
        let list: Value = serde_json::from_slice(&body).unwrap();
        assert!(list["items"].as_array().unwrap().is_empty());
        let rv: u64 = list["metadata"]["resourceVersion"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        assert!(rv > 0, "empty list must not advertise resourceVersion=0");
    }

    #[test]
    fn events_project_between_core_and_events_group() {
        let store = Store::default();
        let body = br#"{
            "metadata":{"name":"pod.abc","namespace":"default"},
            "involvedObject":{"kind":"Pod","name":"web","namespace":"default"},
            "reason":"Started","message":"Started container","type":"Normal",
            "lastTimestamp":"2026-05-01T12:00:00Z"
        }"#;
        let (code, _) = store.handle(
            "POST",
            "/api/v1/namespaces/default/events",
            body,
        );
        assert_eq!(code, 201);

        let (code, core) = store.handle("GET", "/api/v1/namespaces/default/events", b"");
        assert_eq!(code, 200);
        let core: Value = serde_json::from_slice(&core).unwrap();
        assert_eq!(core["items"][0]["apiVersion"], "v1");
        assert_eq!(core["items"][0]["involvedObject"]["name"], "web");
        assert_eq!(core["items"][0]["message"], "Started container");

        let (code, group) = store.handle(
            "GET",
            "/apis/events.k8s.io/v1/namespaces/default/events",
            b"",
        );
        assert_eq!(code, 200);
        let group: Value = serde_json::from_slice(&group).unwrap();
        assert_eq!(group["items"][0]["apiVersion"], "events.k8s.io/v1");
        assert_eq!(group["items"][0]["regarding"]["name"], "web");
        assert_eq!(group["items"][0]["note"], "Started container");
        assert!(group["items"][0].get("involvedObject").is_none());

        let body_v1b = br#"{
            "metadata":{"name":"pod.def","namespace":"default"},
            "regarding":{"kind":"Pod","name":"db","namespace":"default"},
            "reason":"Pulled","note":"Successfully pulled","type":"Normal",
            "eventTime":"2026-05-01T12:01:00.000000Z",
            "reportingController":"kubelet","reportingInstance":"node-1"
        }"#;
        let (code, created) = store.handle(
            "POST",
            "/apis/events.k8s.io/v1/namespaces/default/events",
            body_v1b,
        );
        assert_eq!(code, 201);
        let created: Value = serde_json::from_slice(&created).unwrap();
        assert_eq!(created["apiVersion"], "events.k8s.io/v1");
        assert_eq!(created["regarding"]["name"], "db");
        assert_eq!(created["note"], "Successfully pulled");

        let (code, core2) = store.handle("GET", "/api/v1/namespaces/default/events/pod.def", b"");
        assert_eq!(code, 200);
        let core2: Value = serde_json::from_slice(&core2).unwrap();
        assert_eq!(core2["apiVersion"], "v1");
        assert_eq!(core2["involvedObject"]["name"], "db");
        assert_eq!(core2["message"], "Successfully pulled");
    }

    #[test]
    fn identical_put_does_not_bump_resource_version_or_notify() {
        let store = Store::default();
        let (_snapshot, _list_rv, _kind, _api_version, mut events) =
            store.open_watch("/api/v1/configmaps").unwrap();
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
