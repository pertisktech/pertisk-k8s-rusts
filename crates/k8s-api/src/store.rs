use std::path::Path;
use std::sync::{Mutex, RwLock};

use serde_json::{json, Value};
use tokio::sync::mpsc::{channel, Receiver, Sender};

use crate::etcd::{self, Client as EtcdClient, Server as EtcdServer};

#[derive(Clone, Copy)]
struct Resource {
    plural: &'static str,
    kind: &'static str,
    api_version: &'static str,
    namespaced: bool,
}

const RESOURCES: &[Resource] = &[
    Resource {
        plural: "nodes",
        kind: "Node",
        api_version: "v1",
        namespaced: false,
    },
    Resource {
        plural: "namespaces",
        kind: "Namespace",
        api_version: "v1",
        namespaced: false,
    },
    Resource {
        plural: "configmaps",
        kind: "ConfigMap",
        api_version: "v1",
        namespaced: true,
    },
    Resource {
        plural: "secrets",
        kind: "Secret",
        api_version: "v1",
        namespaced: true,
    },
    Resource {
        plural: "pods",
        kind: "Pod",
        api_version: "v1",
        namespaced: true,
    },
    Resource {
        plural: "services",
        kind: "Service",
        api_version: "v1",
        namespaced: true,
    },
    Resource {
        plural: "endpoints",
        kind: "Endpoints",
        api_version: "v1",
        namespaced: true,
    },
    Resource {
        plural: "events",
        kind: "Event",
        api_version: "v1",
        namespaced: true,
    },
    Resource {
        plural: "serviceaccounts",
        kind: "ServiceAccount",
        api_version: "v1",
        namespaced: true,
    },
    Resource {
        plural: "persistentvolumes",
        kind: "PersistentVolume",
        api_version: "v1",
        namespaced: false,
    },
    Resource {
        plural: "persistentvolumeclaims",
        kind: "PersistentVolumeClaim",
        api_version: "v1",
        namespaced: true,
    },
    Resource {
        plural: "limitranges",
        kind: "LimitRange",
        api_version: "v1",
        namespaced: true,
    },
    Resource {
        plural: "resourcequotas",
        kind: "ResourceQuota",
        api_version: "v1",
        namespaced: true,
    },
    Resource {
        plural: "replicationcontrollers",
        kind: "ReplicationController",
        api_version: "v1",
        namespaced: true,
    },
    Resource {
        plural: "podtemplates",
        kind: "PodTemplate",
        api_version: "v1",
        namespaced: true,
    },
    Resource {
        plural: "componentstatuses",
        kind: "ComponentStatus",
        api_version: "v1",
        namespaced: false,
    },
    Resource {
        plural: "deployments",
        kind: "Deployment",
        api_version: "apps/v1",
        namespaced: true,
    },
    Resource {
        plural: "daemonsets",
        kind: "DaemonSet",
        api_version: "apps/v1",
        namespaced: true,
    },
    Resource {
        plural: "replicasets",
        kind: "ReplicaSet",
        api_version: "apps/v1",
        namespaced: true,
    },
    Resource {
        plural: "statefulsets",
        kind: "StatefulSet",
        api_version: "apps/v1",
        namespaced: true,
    },
    Resource {
        plural: "jobs",
        kind: "Job",
        api_version: "batch/v1",
        namespaced: true,
    },
    Resource {
        plural: "cronjobs",
        kind: "CronJob",
        api_version: "batch/v1",
        namespaced: true,
    },
    Resource {
        plural: "ingresses",
        kind: "Ingress",
        api_version: "networking.k8s.io/v1",
        namespaced: true,
    },
    Resource {
        plural: "ingressclasses",
        kind: "IngressClass",
        api_version: "networking.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "networkpolicies",
        kind: "NetworkPolicy",
        api_version: "networking.k8s.io/v1",
        namespaced: true,
    },
    Resource {
        plural: "endpointslices",
        kind: "EndpointSlice",
        api_version: "discovery.k8s.io/v1",
        namespaced: true,
    },
    Resource {
        plural: "events",
        kind: "Event",
        api_version: "events.k8s.io/v1",
        namespaced: true,
    },
    Resource {
        plural: "storageclasses",
        kind: "StorageClass",
        api_version: "storage.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "csidrivers",
        kind: "CSIDriver",
        api_version: "storage.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "csinodes",
        kind: "CSINode",
        api_version: "storage.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "csistoragecapacities",
        kind: "CSIStorageCapacity",
        api_version: "storage.k8s.io/v1",
        namespaced: true,
    },
    Resource {
        plural: "volumeattachments",
        kind: "VolumeAttachment",
        api_version: "storage.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "priorityclasses",
        kind: "PriorityClass",
        api_version: "scheduling.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "runtimeclasses",
        kind: "RuntimeClass",
        api_version: "node.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "horizontalpodautoscalers",
        kind: "HorizontalPodAutoscaler",
        api_version: "autoscaling/v2",
        namespaced: true,
    },
    Resource {
        plural: "horizontalpodautoscalers",
        kind: "HorizontalPodAutoscaler",
        api_version: "autoscaling/v1",
        namespaced: true,
    },
    Resource {
        plural: "poddisruptionbudgets",
        kind: "PodDisruptionBudget",
        api_version: "policy/v1",
        namespaced: true,
    },
    Resource {
        plural: "leases",
        kind: "Lease",
        api_version: "coordination.k8s.io/v1",
        namespaced: true,
    },
    Resource {
        plural: "certificatesigningrequests",
        kind: "CertificateSigningRequest",
        api_version: "certificates.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "mutatingwebhookconfigurations",
        kind: "MutatingWebhookConfiguration",
        api_version: "admissionregistration.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "validatingwebhookconfigurations",
        kind: "ValidatingWebhookConfiguration",
        api_version: "admissionregistration.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "validatingadmissionpolicies",
        kind: "ValidatingAdmissionPolicy",
        api_version: "admissionregistration.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "validatingadmissionpolicybindings",
        kind: "ValidatingAdmissionPolicyBinding",
        api_version: "admissionregistration.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "flowschemas",
        kind: "FlowSchema",
        api_version: "flowcontrol.apiserver.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "prioritylevelconfigurations",
        kind: "PriorityLevelConfiguration",
        api_version: "flowcontrol.apiserver.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "deviceclasses",
        kind: "DeviceClass",
        api_version: "resource.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "resourceclaims",
        kind: "ResourceClaim",
        api_version: "resource.k8s.io/v1",
        namespaced: true,
    },
    Resource {
        plural: "resourceclaimtemplates",
        kind: "ResourceClaimTemplate",
        api_version: "resource.k8s.io/v1",
        namespaced: true,
    },
    Resource {
        plural: "resourceslices",
        kind: "ResourceSlice",
        api_version: "resource.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "devicetaintrules",
        kind: "DeviceTaintRule",
        api_version: "resource.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "workloads",
        kind: "Workload",
        api_version: "scheduling.k8s.io/v1",
        namespaced: true,
    },
    Resource {
        plural: "podgroups",
        kind: "PodGroup",
        api_version: "scheduling.k8s.io/v1",
        namespaced: true,
    },
    Resource {
        plural: "compositepodgroups",
        kind: "CompositePodGroup",
        api_version: "scheduling.k8s.io/v1beta1",
        namespaced: true,
    },
    Resource {
        plural: "storagemigrations",
        kind: "StorageVersionMigration",
        api_version: "storagemigration.k8s.io/v1",
        namespaced: false,
    },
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
    Resource {
        plural: "clusterroles",
        kind: "ClusterRole",
        api_version: "rbac.authorization.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "clusterrolebindings",
        kind: "ClusterRoleBinding",
        api_version: "rbac.authorization.k8s.io/v1",
        namespaced: false,
    },
    Resource {
        plural: "roles",
        kind: "Role",
        api_version: "rbac.authorization.k8s.io/v1",
        namespaced: true,
    },
    Resource {
        plural: "rolebindings",
        kind: "RoleBinding",
        api_version: "rbac.authorization.k8s.io/v1",
        namespaced: true,
    },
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
    watchers: Watchers,
    endpoint: std::net::SocketAddr,
    /// With an external etcd, every change (from any apiserver) reaches
    /// watchers through this feed instead of from the local write path.
    feed: Option<crate::etcd::WatchFeed>,
    pod_network: crate::ipam::PodNetwork,
}

type Watchers = std::sync::Arc<Mutex<Vec<Watcher>>>;

struct Watcher {
    kind: String,
    namespace: String,
    /// Username that opened the watch; only used to name cap hogs in logs.
    owner: String,
    /// QUIC peer address of the connection; empty when unknown (HTTP/1, HTTP/2).
    conn: String,
    tx: Sender<Change>,
}

/// Same-kind watches one QUIC connection may hold. Clients open a connection per
/// watch, so more means old watches were never closed.
const MAX_WATCHES_PER_CONN: usize = 16;

/// Top holders of `kind` watches in `namespace`, e.g. `system:node:a×40 admin@10.0.0.9:5000×24`.
fn watch_holders(watchers: &[Watcher], kind: &str, namespace: &str) -> String {
    let mut counts: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for w in watchers
        .iter()
        .filter(|w| w.kind == kind && w.namespace == namespace)
    {
        let holder = if w.conn.is_empty() {
            w.owner.clone()
        } else {
            format!("{}@{}", w.owner, w.conn)
        };
        *counts.entry(holder).or_default() += 1;
    }
    let mut counts: Vec<_> = counts.into_iter().collect();
    counts.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    counts
        .iter()
        .take(5)
        .map(|(owner, n)| format!("{owner}×{n}"))
        .collect::<Vec<_>>()
        .join(" ")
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
        // In-process client: avoid copying multi-MB Secret/CRD ranges over
        // loopback h2 (was hundreds of MB/s and ~1 core of memmove).
        let etcd = server.local_client();
        let store = Self {
            etcd,
            server: Some(server),
            gate: RwLock::new(()),
            watchers: Watchers::default(),
            endpoint,
            feed: None,
            pod_network: crate::ipam::PodNetwork::from_env(),
        };
        store.backfill_namespace_timestamps();
        store.compact_heavy_etcd_values();
        store.reload_crds_from_store();
        Ok(store)
    }

    /// Strip CRD OpenAPI schemas already stored in etcd (one-shot rewrite).
    /// Helm release Secrets are left intact so `helm` history/rollback still works;
    /// Secret *lists* avoid loading them via keys-only ranges.
    fn compact_heavy_etcd_values(&self) {
        let Ok(found) = self
            .etcd
            .range_prefix("/registry/customresourcedefinitions/")
        else {
            return;
        };
        let mut rewritten = 0usize;
        for item in found {
            let Ok(mut object) = serde_json::from_slice::<Value>(&item.value) else {
                continue;
            };
            if object["kind"] != "CustomResourceDefinition" {
                continue;
            }
            let before = object.clone();
            compact_crd_schema(&mut object, true);
            if object == before {
                continue;
            }
            let Ok(bytes) = serde_json::to_vec(&object) else {
                continue;
            };
            let name = object["metadata"]["name"].as_str().unwrap_or("");
            if name.is_empty() {
                continue;
            }
            let key = format!("/registry/customresourcedefinitions/{name}");
            if self.etcd.put(&key, &bytes).is_ok() {
                rewritten += 1;
            }
        }
        if rewritten > 0 {
            eprintln!("[store] compacted OpenAPI schemas out of {rewritten} CRDs in etcd");
        }
    }

    /// Re-register CRD API routes after process restart (dynamic_crds is in-memory).
    fn reload_crds_from_store(&self) {
        let Ok(found) = self
            .etcd
            .range_prefix("/registry/customresourcedefinitions/")
        else {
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
        Self::connect_target(crate::etcd::Target::plain(addr), addr)
    }

    /// Use an external etcd (`--etcd-servers`). `endpoint` only keys the
    /// write-coalescing cache and is reported as this store's etcd address.
    pub(crate) fn connect_target(
        target: crate::etcd::Target,
        endpoint: std::net::SocketAddr,
    ) -> Result<Self, crate::ApiError> {
        let etcd = EtcdClient::connect_target(target.clone())?;
        let mut store = Self {
            etcd,
            server: None,
            gate: RwLock::new(()),
            watchers: Watchers::default(),
            endpoint,
            feed: None,
            pod_network: crate::ipam::PodNetwork::from_env(),
        };
        store.reload_crds_from_store();
        let revision = store.etcd.revision().map_err(crate::ApiError::message)?;
        let watchers = store.watchers.clone();
        store.feed = Some(crate::etcd::WatchFeed::start(
            target,
            "/registry/",
            revision + 1,
            move |item| match item {
                crate::etcd::FeedItem::Event(event) => {
                    if let Some((action, object)) = feed_change(event) {
                        fan_out(&watchers, action, &object);
                    }
                }
                crate::etcd::FeedItem::Gap => {
                    // Closing every watch makes clients re-list and re-watch.
                    let mut watchers = watchers.lock().expect("watchers");
                    eprintln!(
                        "[watch] etcd watch gap; closing {} watchers",
                        watchers.len()
                    );
                    watchers.clear();
                }
            },
        )?);
        Ok(store)
    }

    pub(crate) fn ephemeral() -> Result<Self, crate::ApiError> {
        let (server, etcd) = etcd::ephemeral()?;
        let endpoint = server.addr();
        let store = Self {
            etcd,
            server: Some(server),
            gate: RwLock::new(()),
            watchers: Watchers::default(),
            endpoint,
            feed: None,
            pod_network: crate::ipam::PodNetwork::from_env(),
        };
        store.reload_crds_from_store();
        Ok(store)
    }

    pub fn etcd_addr(&self) -> std::net::SocketAddr {
        self.server
            .as_ref()
            .map(EtcdServer::addr)
            .unwrap_or(self.endpoint)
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
    Ready,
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
    /// `pods/{name}/binding` — scheduler Binding subresource.
    Binding(String, String),
    /// `pods/{name}/eviction` — policy eviction subresource.
    Eviction(String, String),
    /// `{deployments,statefulsets,replicasets}/{name}/scale` — `kubectl scale`, HPA.
    Scale(Resource, String, String),
}

const SCALABLE: [&str; 3] = ["deployments", "statefulsets", "replicasets"];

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
        // Extract query before stripping — callers may pass "/api/v1/secrets?labelSelector=…".
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let path = path.split('?').next().unwrap_or(path);
        let Some(target) = route(path) else {
            return status(404, format!("unknown path {path}"));
        };
        match target {
            Target::Health => (200, b"ok\n".to_vec()),
            Target::Ready => self.readyz(),
            Target::Version => json_response(200, &version_body()),
            Target::ApiVersions => json_response(200, &api_versions_body()),
            Target::ApiGroupList => json_response(200, &api_group_list_body()),
            Target::ApiGroup(group) => json_response(200, &api_group_body(&group)),
            Target::ApiResourceList(gv) => json_response(200, &api_resource_list_body(&gv)),
            Target::MetricsNodes(name) => self.metrics_nodes(name.as_deref()),
            Target::MetricsPods(ns, name) => self.metrics_pods(&ns, name.as_deref()),
            Target::NodeStatsSummary(name) => self.node_stats_summary(&name),
            Target::List(resource, namespace) => {
                self.collection(method, resource, &namespace, query, body)
            }
            Target::One(resource, namespace, name) => {
                self.object(method, resource, &namespace, &name, query, body)
            }
            Target::Status(resource, namespace, name) => {
                self.status_subresource(method, resource, &namespace, &name, body)
            }
            Target::Binding(namespace, name) => self.pod_binding(method, &namespace, &name, body),
            Target::Eviction(namespace, name) => {
                self.pod_eviction(method, &namespace, &name, query, body)
            }
            Target::Scale(resource, namespace, name) => {
                self.scale_subresource(method, resource, &namespace, &name, body)
            }
        }
    }

    /// `/readyz`: ready only while a linearizable read through the local etcd
    /// member succeeds, i.e. the member has quorum and has caught up. Probes share
    /// one read per second so they never pile up in the etcd client's queue.
    /// `/livez` and `/healthz` stay unconditional so an etcd outage does not get
    /// the apiserver restarted.
    fn readyz(&self) -> (u16, Vec<u8>) {
        use std::time::{Duration, Instant};
        static LAST: Mutex<Option<(Instant, Result<(), String>)>> = Mutex::new(None);
        let mut last = LAST.lock().unwrap_or_else(|e| e.into_inner());
        let fresh = last
            .as_ref()
            .is_some_and(|(at, _)| at.elapsed() < Duration::from_secs(1));
        if !fresh {
            *last = Some((
                Instant::now(),
                self.etcd.quorum_read(Duration::from_secs(3)),
            ));
        }
        match last.as_ref().map(|(_, r)| r) {
            Some(Err(err)) => (
                500,
                format!("[-]etcd failed: {err}\nreadyz check failed\n").into_bytes(),
            ),
            _ => (200, b"ok\n".to_vec()),
        }
    }

    fn metrics_nodes(&self, name: Option<&str>) -> (u16, Vec<u8>) {
        let cache_key = format!("nodes:{}", name.unwrap_or("*"));
        if let Some(hit) = metrics_cache_get(&cache_key) {
            return (200, hit);
        }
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
                    let resp = json_response(200, &obj);
                    metrics_cache_put(&cache_key, resp.1.clone());
                    resp
                }
                None => status(404, format!("NodeMetrics {want} not found")),
            };
        }
        let resp = json_response(
            200,
            &json!({
                "kind": "NodeMetricsList",
                "apiVersion": "metrics.k8s.io/v1beta1",
                "metadata": {},
                "items": items
            }),
        );
        metrics_cache_put(&cache_key, resp.1.clone());
        resp
    }

    fn metrics_pods(&self, namespace: &str, name: Option<&str>) -> (u16, Vec<u8>) {
        let cache_key = format!("pods:{namespace}:{}", name.unwrap_or("*"));
        if let Some(hit) = metrics_cache_get(&cache_key) {
            return (200, hit);
        }
        let Some(res) = find("pods", "v1") else {
            return status(500, "pods resource missing".into());
        };
        let list = match self.list(res, namespace) {
            Ok(list) => list,
            Err(err) => return etcd_status(err),
        };
        let ts = now_rfc3339();
        let usage_by_node = self.node_container_usage();
        // Control-plane static pods run as host processes, not CRI containers;
        // /proc only covers the ones on this apiserver's node.
        let local_node = local_node_name();
        let items: Vec<Value> = list["items"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|p| p["status"]["phase"].as_str() == Some("Running"))
            .filter(|p| {
                name.map(|want| p["metadata"]["name"].as_str() == Some(want))
                    .unwrap_or(true)
            })
            .filter_map(|pod| {
                let pod_name = pod["metadata"]["name"].as_str().unwrap_or("");
                let pod_ns = pod["metadata"]["namespace"].as_str().unwrap_or("default");
                let node = pod["spec"]["nodeName"].as_str().unwrap_or("");
                let on_local = local_node.as_deref() == Some(node);
                let usage = usage_by_node.get(node);
                let containers: Vec<Value> = pod["spec"]["containers"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .enumerate()
                    .filter_map(|(index, c)| {
                        let cname = c["name"].as_str().unwrap_or("app");
                        let runtime_name =
                            crate::cri::app_container_name(pod_ns, pod_name, index, cname);
                        let (cpu, mem) = match usage.and_then(|u| u.get(&runtime_name)) {
                            Some(sample) => (
                                format!("{}n", sample[0].as_u64()?),
                                format!("{}Ki", sample[1].as_u64()? / 1024),
                            ),
                            None if on_local => {
                                let (cpu_m, rss_ki) = lookup_process_usage(cname, pod_name)?;
                                (format!("{cpu_m}m"), format!("{rss_ki}Ki"))
                            }
                            None => return None,
                        };
                        Some(json!({"name": cname, "usage": {"cpu": cpu, "memory": mem}}))
                    })
                    .collect();
                (!containers.is_empty()).then(|| {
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
            })
            .collect();
        if let Some(want) = name {
            return match items.into_iter().next() {
                Some(item) => {
                    let mut obj = item;
                    obj["apiVersion"] = json!("metrics.k8s.io/v1beta1");
                    obj["kind"] = json!("PodMetrics");
                    let resp = json_response(200, &obj);
                    metrics_cache_put(&cache_key, resp.1.clone());
                    resp
                }
                None => status(404, format!("PodMetrics {want} not found")),
            };
        }
        let resp = json_response(
            200,
            &json!({
                "kind": "PodMetricsList",
                "apiVersion": "metrics.k8s.io/v1beta1",
                "metadata": {},
                "items": items
            }),
        );
        metrics_cache_put(&cache_key, resp.1.clone());
        resp
    }

    /// Kubelet-published container usage per node, skipping samples older
    /// than two minutes (a kubelet that stopped syncing).
    fn node_container_usage(
        &self,
    ) -> std::collections::HashMap<String, serde_json::Map<String, Value>> {
        let mut out = std::collections::HashMap::new();
        let Ok(nodes) = self.etcd.range_prefix("/registry/nodes/") else {
            return out;
        };
        let now = crate::kubelet_sync::unix_now();
        for kv in nodes {
            let Ok(node) = serde_json::from_slice::<Value>(&kv.value) else {
                continue;
            };
            let ann = &node["metadata"]["annotations"];
            let fresh = ann[crate::kubelet_sync::CONTAINER_USAGE_AT]
                .as_str()
                .and_then(|s| s.parse::<u64>().ok())
                .is_some_and(|at| now.saturating_sub(at) <= 120);
            let usage = ann[crate::kubelet_sync::CONTAINER_USAGE]
                .as_str()
                .and_then(|s| serde_json::from_str::<serde_json::Map<String, Value>>(s).ok());
            if let (true, Some(usage), Some(name)) =
                (fresh, usage, node["metadata"]["name"].as_str())
            {
                out.insert(name.to_string(), usage);
            }
        }
        out
    }

    fn node_stats_summary(&self, name: &str) -> (u16, Vec<u8>) {
        let cache_key = format!("stats:{name}");
        if let Some(hit) = metrics_cache_get(&cache_key) {
            return (200, hit);
        }
        let (mut cpu_nano, mut mem_ki, mut mem_avail_ki) = host_usage();
        let (mut fs_cap, mut fs_used, mut fs_avail) = host_disk_bytes();
        // Exact get — listing all nodes on every stats/summary poll was burning
        // etcd Range CPU under PertiskKube node metrics refresh.
        if let Some(res) = find("nodes", "v1") {
            if let Ok(Some(node)) = self.get(res, "", name) {
                let ann = &node["metadata"]["annotations"];
                if let Some(v) = ann["metrics.pertisk.io/cpu-nano"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                {
                    cpu_nano = v;
                }
                if let Some(v) = ann["metrics.pertisk.io/mem-used-ki"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                {
                    mem_ki = v;
                }
                if let Some(v) = ann["metrics.pertisk.io/mem-avail-ki"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                {
                    mem_avail_ki = v;
                }
                if let Some(v) = ann["metrics.pertisk.io/fs-cap"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                {
                    fs_cap = v;
                }
                if let Some(v) = ann["metrics.pertisk.io/fs-used"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                {
                    fs_used = v;
                }
                if let Some(v) = ann["metrics.pertisk.io/fs-avail"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                {
                    fs_avail = v;
                }
            }
        }
        let ts = now_rfc3339();
        let resp = json_response(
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
        );
        metrics_cache_put(&cache_key, resp.1.clone());
        resp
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
        query: &str,
        body: &[u8],
    ) -> (u16, Vec<u8>) {
        match method {
            "GET" => match self.get(resource, namespace, name) {
                Ok(Some(mut object)) => {
                    normalize_quantities(&mut object);
                    // Keep Helm release Secret `.data` intact — helm list/status
                    // decode the release blob from GET/list responses.
                    object = project_event_for_api(object, resource.api_version);
                    json_response(200, &object)
                }
                Ok(None) => status(404, format!("{} {name} not found", resource.kind)),
                Err(err) => etcd_status(err),
            },
            "PUT" | "POST" => self.insert(resource, namespace, Some(name), body, false),
            "PATCH" => self.patch(resource, namespace, name, body),
            "DELETE" => self.delete(resource, namespace, name, query, body),
            _ => status(405, format!("method {method} is not allowed")),
        }
    }

    /// POST `/api/v1/namespaces/{ns}/pods/{name}/binding` — set `spec.nodeName`.
    fn pod_binding(
        &self,
        method: &str,
        namespace: &str,
        name: &str,
        body: &[u8],
    ) -> (u16, Vec<u8>) {
        if method != "POST" {
            return status(405, format!("method {method} is not allowed"));
        }
        let Some(pods) = find("pods", "v1") else {
            return status(500, "pods resource missing".into());
        };
        let binding: Value =
            match serde_json::from_slice(body).or_else(|_| serde_yaml::from_slice(body)) {
                Ok(v) => v,
                Err(err) => return status(400, format!("invalid binding body: {err}")),
            };
        let node = binding
            .pointer("/target/name")
            .and_then(|v| v.as_str())
            .or_else(|| binding["nodeName"].as_str())
            .unwrap_or("")
            .to_string();
        if node.is_empty() {
            return status(400, "binding target.name is required".into());
        }
        let mut pod = match self.get(pods, namespace, name) {
            Ok(Some(p)) => p,
            Ok(None) => return status(404, format!("Pod {name} not found")),
            Err(err) => return etcd_status(err),
        };
        if !pod["spec"]["nodeName"].as_str().unwrap_or("").is_empty() {
            return status(409, format!("pod {name} is already assigned"));
        }
        pod["spec"]["nodeName"] = json!(node);
        match self.persist_object(pods, namespace, name, pod) {
            Ok(updated) => {
                let rv = updated["metadata"]["resourceVersion"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
                status_with_rv(201, format!("pod {name} bound to {node}"), &rv)
            }
            Err(err) => etcd_status(err),
        }
    }

    /// Name of a PodDisruptionBudget that evicting the healthy `pod` would break.
    /// No disruption controller maintains `status.disruptionsAllowed`, so the budget
    /// is computed from the live pods. Terminating pods count as expected but not
    /// healthy, so a second eviction waits for the first pod's replacement to be Ready.
    fn eviction_budget_violation(
        &self,
        namespace: &str,
        pod: &Value,
    ) -> Result<Option<String>, String> {
        if !pod_counts_for_budget(pod) || !pod_is_ready(pod) {
            return Ok(None);
        }
        let Some(pdbs) = find("poddisruptionbudgets", "policy/v1") else {
            return Ok(None);
        };
        let pdbs = self.list(pdbs, namespace)?;
        let labels = &pod["metadata"]["labels"];
        let mut pods: Option<Vec<Value>> = None;
        for pdb in pdbs["items"].as_array().into_iter().flatten() {
            let selector = &pdb["spec"]["selector"];
            if !budget_selector_matches(selector, labels) {
                continue;
            }
            if pods.is_none() {
                let all = find("pods", "v1")
                    .map(|r| self.list(r, namespace))
                    .transpose()?
                    .unwrap_or_default();
                pods = Some(all["items"].as_array().cloned().unwrap_or_default());
            }
            let covered: Vec<&Value> = pods
                .iter()
                .flatten()
                .filter(|p| pod_counts_for_budget(p))
                .filter(|p| budget_selector_matches(selector, &p["metadata"]["labels"]))
                .collect();
            let expected = covered.len() as i64;
            let healthy = covered
                .iter()
                .filter(|p| p["metadata"]["deletionTimestamp"].is_null() && pod_is_ready(p))
                .count() as i64;
            let spec = &pdb["spec"];
            let allowed = if let Some(min) = budget_count(&spec["minAvailable"], expected) {
                healthy - min
            } else if let Some(max) = budget_count(&spec["maxUnavailable"], expected) {
                max - (expected - healthy)
            } else {
                continue;
            };
            if allowed < 1 {
                return Ok(Some(
                    pdb["metadata"]["name"].as_str().unwrap_or("").to_string(),
                ));
            }
        }
        Ok(None)
    }

    /// POST `/api/v1/namespaces/{ns}/pods/{name}/eviction` — mark for deletion.
    fn pod_eviction(
        &self,
        method: &str,
        namespace: &str,
        name: &str,
        query: &str,
        body: &[u8],
    ) -> (u16, Vec<u8>) {
        if method != "POST" {
            return status(405, format!("method {method} is not allowed"));
        }
        let Some(pods) = find("pods", "v1") else {
            return status(500, "pods resource missing".into());
        };
        let eviction: Value = serde_json::from_slice(body).unwrap_or_else(|_| json!({}));
        let mut grace = eviction
            .pointer("/deleteOptions/gracePeriodSeconds")
            .and_then(|v| v.as_i64())
            .or_else(|| {
                query.split('&').find_map(|pair| {
                    let (k, v) = pair.split_once('=')?;
                    (k == "gracePeriodSeconds").then_some(v.parse::<i64>().ok())?
                })
            })
            .unwrap_or(30);
        if grace < 0 {
            grace = 0;
        }
        let mut pod = match self.get(pods, namespace, name) {
            Ok(Some(p)) => p,
            Ok(None) => return status(404, format!("Pod {name} not found")),
            Err(err) => return etcd_status(err),
        };
        if pod["metadata"]["deletionTimestamp"].as_str().is_none() {
            match self.eviction_budget_violation(namespace, &pod) {
                Ok(Some(pdb)) => {
                    return status(
                        429,
                        format!(
                            "Cannot evict pod as it would violate the pod's disruption budget. The disruption budget {pdb} needs more healthy pods"
                        ),
                    )
                }
                Ok(None) => {}
                Err(err) => return etcd_status(err),
            }
        }
        let now = now_rfc3339();
        // Shorter grace on re-delete: adopt the smaller remaining window.
        if pod["metadata"]["deletionTimestamp"].as_str().is_some() {
            let prev = pod["metadata"]["deletionGracePeriodSeconds"]
                .as_i64()
                .unwrap_or(30);
            if grace < prev {
                pod["metadata"]["deletionGracePeriodSeconds"] = json!(grace);
            }
        } else {
            pod["metadata"]["deletionTimestamp"] = json!(now);
            pod["metadata"]["deletionGracePeriodSeconds"] = json!(grace);
        }
        match self.persist_object(pods, namespace, name, pod) {
            Ok(updated) => {
                let rv = updated["metadata"]["resourceVersion"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
                status_with_rv(201, format!("eviction created for pod {name}"), &rv)
            }
            Err(err) => etcd_status(err),
        }
    }

    /// Persist without write-coalesce (binding/eviction/grace updates must apply).
    fn persist_object(
        &self,
        resource: Resource,
        namespace: &str,
        name: &str,
        mut object: Value,
    ) -> Result<Value, String> {
        let namespace = if resource.namespaced { namespace } else { "" };
        if let Some(meta) = object.get_mut("metadata").and_then(|m| m.as_object_mut()) {
            meta.insert("name".into(), json!(name));
            if resource.namespaced && !namespace.is_empty() {
                meta.insert("namespace".into(), json!(namespace));
            }
        }
        object["apiVersion"] = json!(resource.api_version);
        object["kind"] = json!(resource.kind);
        let key = storage_key(resource, namespace, name);
        let persisted = without_version(&object);
        let bytes = serde_json::to_vec(&persisted).map_err(|e| e.to_string())?;
        let revision = self.etcd.put(&key, &bytes)?;
        let updated = stamp(persisted, revision);
        self.publish("MODIFIED", &updated);
        Ok(updated)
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
            "GET" => self.object("GET", resource, namespace, name, "", body),
            "PUT" | "POST" | "PATCH" => {
                let incoming: Value =
                    match serde_json::from_slice(body).or_else(|_| serde_yaml::from_slice(body)) {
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

    /// `autoscaling/v1` Scale view of `spec.replicas`; PUT and PATCH change only that field.
    fn scale_subresource(
        &self,
        method: &str,
        resource: Resource,
        namespace: &str,
        name: &str,
        body: &[u8],
    ) -> (u16, Vec<u8>) {
        let mut current = match self.get(resource, namespace, name) {
            Ok(Some(obj)) => obj,
            Ok(None) => return status(404, format!("{} {name} not found", resource.kind)),
            Err(err) => return etcd_status(err),
        };
        match method {
            "GET" => json_response(200, &scale_view(&current)),
            "PUT" | "PATCH" => {
                let incoming: Value =
                    match serde_json::from_slice(body).or_else(|_| serde_yaml::from_slice(body)) {
                        Ok(value) => value,
                        Err(err) => return status(400, format!("invalid scale body: {err}")),
                    };
                let Some(replicas) = incoming["spec"]["replicas"].as_u64() else {
                    return status(
                        422,
                        "scale: spec.replicas must be a non-negative integer".into(),
                    );
                };
                if let Some(rv) = incoming["metadata"]["resourceVersion"].as_str() {
                    current["metadata"]["resourceVersion"] = json!(rv);
                }
                current["spec"]["replicas"] = json!(replicas);
                let bytes = match serde_json::to_vec(&current) {
                    Ok(b) => b,
                    Err(err) => return status(500, format!("encode scale update: {err}")),
                };
                let (code, stored) = self.insert(resource, namespace, Some(name), &bytes, false);
                if code >= 300 {
                    return (code, stored);
                }
                match serde_json::from_slice::<Value>(&stored) {
                    Ok(obj) => json_response(code, &scale_view(&obj)),
                    Err(_) => (code, stored),
                }
            }
            _ => status(405, format!("method {method} is not allowed on scale")),
        }
    }

    fn patch(
        &self,
        resource: Resource,
        namespace: &str,
        name: &str,
        body: &[u8],
    ) -> (u16, Vec<u8>) {
        let patch: Value =
            match serde_json::from_slice(body).or_else(|_| serde_yaml::from_slice(body)) {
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
        match request_patch_kind(&patch) {
            PatchKind::Json => {
                if let Err(err) = crate::kubectl::apply_json_patch(&mut current, &patch) {
                    return status(422, format!("json patch: {err}"));
                }
            }
            PatchKind::Merge => merge_patch(&mut current, &patch),
            PatchKind::Strategic | PatchKind::Apply => strategic_merge(&mut current, &patch),
        }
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
        // Coalesce BEFORE JSON/protobuf decode — CiliumNode bodies are large and
        // agents PUT multi-Hz; parse+escape dominated apiserver CPU (perf: ~15%
        // serde_json format_escaped_str alone).
        let body_hash = should_coalesce_writes(resource).then(|| coalesce_body_hash(body));
        if !create_only && should_coalesce_writes(resource) {
            if let Some(name) = name_from_url {
                let ns = if resource.namespaced { namespace } else { "" };
                // Scope by etcd endpoint so ephemeral stores in one process
                // (unit tests) do not share coalesce hits.
                let coalesce_key = format!("{}@{}", self.endpoint, storage_key(resource, ns, name));
                if let Some(resp) = write_coalesce_cached_response(&coalesce_key, body_hash) {
                    return resp;
                }
            }
        }
        let mut object: Value = if body.starts_with(b"k8s\0") {
            match decode_k8s_protobuf(body) {
                Some(value) => value,
                // 415 so clients that negotiate content-type can fall back to JSON
                // (e.g. Cilium CRD installer). Incomplete protobuf must never be stored.
                None => return status(
                    415,
                    "protobuf encoding is not supported for this resource; use application/json"
                        .into(),
                ),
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
        if let Err(msg) = validate_resource_object(resource, &object, create_only) {
            return status(422, msg);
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
                let short: String = unique_uid(prefix)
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
        let key = storage_key(resource, &namespace, &name);
        let coalesce_key = format!("{}@{key}", self.endpoint);
        // Skip webhooks+etcd for hot update storms (cilium.io / leases). Must run
        // before admission — cert-manager webhooks on every CiliumNode PUT were
        // a major CPU amp under multi-Hz agent writes.
        if !create_only && should_coalesce_writes(resource) {
            if let Some(resp) = write_coalesce_cached_response(&coalesce_key, body_hash) {
                return resp;
            }
        }
        if resource.kind != "ValidatingWebhookConfiguration"
            && resource.kind != "MutatingWebhookConfiguration"
        {
            let op = if create_only { "CREATE" } else { "UPDATE" };
            if let Err(reason) =
                self.run_admission_webhooks(resource, &namespace, &name, op, &mut object)
            {
                return status(
                    403,
                    format!("admission webhook denied the request: {reason}"),
                );
            }
            if !object.is_object() {
                return status(500, "admission webhook patch replaced the object".into());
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
        if resource.kind == "CustomResourceDefinition" {
            compact_crd_schema(&mut object, true);
        }
        apply_crd_defaults(&mut object);
        if resource.kind == "Namespace" {
            if !object.get("status").map(|s| s.is_object()).unwrap_or(false) {
                object["status"] = json!({});
            }
            if object["status"]["phase"].as_str().unwrap_or("").is_empty() {
                object["status"]["phase"] = json!("Active");
            }
        }
        let existing = match self.etcd.range_exact(&key) {
            Ok(value) => value,
            Err(err) => return etcd_status(err),
        };
        if create_only && existing.is_some() {
            return status(409, format!("{} {name} already exists", resource.kind));
        }
        // An update of a fetched object (it carries a resourceVersion) must not
        // resurrect it after a delete; controllers acting on stale lists did.
        let sent_version = object["metadata"]["resourceVersion"].as_str().unwrap_or("");
        if !create_only && existing.is_none() && !sent_version.is_empty() {
            return status(404, format!("{} {name} not found", resource.kind));
        }
        if resource.namespaced && existing.is_none() && self.namespace_terminating(&namespace) {
            return status(
                403,
                format!("unable to create new content in namespace {namespace} because it is being terminated"),
            );
        }
        // An update that carries a resourceVersion must carry the stored one,
        // so concurrent writers get 409 instead of silently overwriting.
        if let Some(existing) = &existing {
            let sent = object["metadata"]["resourceVersion"].as_str().unwrap_or("");
            if !sent.is_empty() && sent != existing.mod_revision.to_string() {
                return conflict(resource, &name);
            }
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
                    .unwrap_or_else(|| unique_uid(&key));
                meta.insert("uid".into(), json!(uid));
            }
        }
        if resource.kind == "Node" {
            if let Err(err) =
                self.ensure_node_pod_cidrs(&mut object, stored_existing.as_ref(), &name)
            {
                return etcd_status(err);
            }
        }
        let persisted = without_version(&object);
        if let (Some(existing), Some(stored)) = (&existing, &stored_existing) {
            if without_version(stored) == persisted {
                let resp = json_response(200, &stamp(stored.clone(), existing.mod_revision));
                if let Some(body_hash) = body_hash {
                    write_coalesce_mark(
                        &coalesce_key,
                        body_hash,
                        resp.1.clone(),
                        write_coalesce_ms(resource),
                    );
                }
                return resp;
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
        // The write gate only serializes this apiserver; another one sharing
        // etcd may have written since the read above.
        let expect = match &existing {
            Some(existing) => crate::etcd::Expect::ModRevision(existing.mod_revision),
            None => crate::etcd::Expect::Absent,
        };
        let revision = match self.etcd.put_if(&key, &bytes, expect) {
            Ok(Some(revision)) => revision,
            Ok(None) if existing.is_none() && create_only => {
                return status(409, format!("{} {name} already exists", resource.kind));
            }
            Ok(None) => return conflict(resource, &name),
            Err(err) => return etcd_status(err),
        };
        let action = if existing.is_some() {
            "MODIFIED"
        } else {
            "ADDED"
        };
        let object = stamp(persisted, revision);
        if let Some(namespace) = created_namespace {
            self.publish("ADDED", &namespace);
        }
        self.publish(action, &object);
        let response = project_event_for_api(object.clone(), resource.api_version);
        let out = json_response(if existing.is_some() { 200 } else { 201 }, &response);
        if let Some(body_hash) = body_hash {
            write_coalesce_mark(
                &coalesce_key,
                body_hash,
                out.1.clone(),
                write_coalesce_ms(resource),
            );
        }
        out
    }

    fn namespace_terminating(&self, namespace: &str) -> bool {
        self.etcd
            .range_exact(&format!("/registry/namespaces/{namespace}"))
            .ok()
            .flatten()
            .and_then(|found| serde_json::from_slice::<Value>(&found.value).ok())
            .is_some_and(|ns| ns["metadata"]["deletionTimestamp"].is_string())
    }

    /// Delete everything in a namespace being deleted. Pods bound to a node
    /// get a graceful delete so the kubelet stops their containers first (and
    /// are forced once the grace period is long past); returns how many pods
    /// are still shutting down.
    fn purge_namespace(&self, namespace: &str) -> usize {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let mut resources: Vec<Resource> = RESOURCES.to_vec();
        resources.extend(
            dynamic_crds()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .copied(),
        );
        let mut seen = std::collections::HashSet::new();
        let mut remaining = 0usize;
        for resource in resources.into_iter().filter(|r| r.namespaced) {
            let prefix = format!("/registry/{}/{namespace}/", resource.plural);
            if !seen.insert(prefix.clone()) {
                continue;
            }
            let Ok(found) = self.etcd.range_prefix(&prefix) else {
                continue;
            };
            for item in found {
                let Ok(mut object) = serde_json::from_slice::<Value>(&item.value) else {
                    continue;
                };
                let Some(name) = object["metadata"]["name"].as_str().map(str::to_string) else {
                    continue;
                };
                if resource.kind == "Pod"
                    && object["spec"]["nodeName"]
                        .as_str()
                        .is_some_and(|n| !n.is_empty())
                {
                    let grace = object["metadata"]["deletionGracePeriodSeconds"]
                        .as_u64()
                        .unwrap_or(30);
                    match object["metadata"]["deletionTimestamp"]
                        .as_str()
                        .and_then(crate::kubectl::parse_rfc3339_secs)
                    {
                        None => {
                            object["metadata"]["deletionTimestamp"] = json!(now_rfc3339());
                            object["metadata"]["deletionGracePeriodSeconds"] = json!(grace);
                            let _ = self.persist_object(resource, namespace, &name, object);
                            remaining += 1;
                            continue;
                        }
                        Some(since) if now < since + grace + 60 => {
                            remaining += 1;
                            continue;
                        }
                        Some(_) => {}
                    }
                }
                if self
                    .etcd
                    .delete(&storage_key(resource, namespace, &name))
                    .unwrap_or(false)
                {
                    self.publish("DELETED", &stamp(object, item.mod_revision));
                }
            }
        }
        remaining
    }

    /// Namespace finalizer: purge terminating namespaces and remove each one
    /// once its last pod is gone.
    pub(crate) fn finalize_namespaces(&self) {
        let Ok(found) = self.etcd.range_prefix("/registry/namespaces/") else {
            return;
        };
        for item in found {
            let Ok(ns) = serde_json::from_slice::<Value>(&item.value) else {
                continue;
            };
            let Some(name) = ns["metadata"]["name"].as_str() else {
                continue;
            };
            if ns["metadata"]["deletionTimestamp"].is_string() && self.purge_namespace(name) == 0 {
                if self
                    .etcd
                    .delete(&format!("/registry/namespaces/{name}"))
                    .unwrap_or(false)
                {
                    self.publish("DELETED", &stamp(ns.clone(), item.mod_revision));
                }
            }
        }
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

    fn get(
        &self,
        resource: Resource,
        namespace: &str,
        name: &str,
    ) -> Result<Option<Value>, String> {
        let namespace = if resource.namespaced { namespace } else { "" };
        let key = storage_key(resource, namespace, name);
        let Some(found) = self.etcd.range_exact(&key)? else {
            return Ok(None);
        };
        let object = serde_json::from_slice(&found.value).map_err(|err| err.to_string())?;
        Ok(Some(stamp(object, found.mod_revision)))
    }

    /// Mutating webhooks run first and may rewrite `object` with a JSONPatch;
    /// validating webhooks then see the result.
    fn run_admission_webhooks(
        &self,
        resource: Resource,
        namespace: &str,
        name: &str,
        operation: &str,
        object: &mut Value,
    ) -> Result<(), String> {
        // High-churn controllers (Cilium, leases, endpoints) were forking `curl`
        // and re-listing webhook configurations on every PUT — that alone
        // pegged kube-apiserver at ~140% CPU while metrics showed ~0.04 cores.
        if should_coalesce_writes(resource) {
            return Ok(());
        }
        let configs = [WebhookKind::Mutating, WebhookKind::Validating]
            .map(|kind| (kind, webhook_configs(self, kind)));
        let any_match = |op: &str| {
            configs.iter().any(|(_, cfgs)| {
                cfgs.iter().any(|cfg| {
                    cfg["webhooks"]
                        .as_array()
                        .is_some_and(|whs| whs.iter().any(|wh| webhook_matches(wh, op, resource)))
                })
            })
        };
        if !any_match(operation) && !(operation == "UPDATE" && any_match("CREATE")) {
            return Ok(());
        }
        // A PUT that creates the object is a CREATE to webhooks, as upstream;
        // cert-manager rejects an UPDATE without `oldObject`.
        let old = if operation == "UPDATE" {
            self.get(resource, namespace, name).ok().flatten()
        } else {
            None
        };
        let operation = if operation == "UPDATE" && old.is_none() {
            "CREATE"
        } else {
            operation
        };
        for (kind, cfgs) in &configs {
            let kind = *kind;
            for cfg in cfgs {
                for wh in cfg["webhooks"].as_array().into_iter().flatten() {
                    if !webhook_matches(wh, operation, resource) {
                        continue;
                    }
                    let review = admission_review(
                        resource,
                        namespace,
                        name,
                        operation,
                        object,
                        old.as_ref(),
                    );
                    let wh_name = wh["name"].as_str().unwrap_or("unknown");
                    match self.call_webhook(wh, &review) {
                        Ok(response) => {
                            if response["allowed"].as_bool() == Some(false) {
                                let msg = response["status"]["message"]
                                    .as_str()
                                    .unwrap_or(kind.denied_message());
                                return Err(msg.to_string());
                            }
                            if kind == WebhookKind::Mutating {
                                apply_webhook_patch(object, &response).map_err(|err| {
                                    format!("webhook {wh_name} returned a bad patch: {err}")
                                })?;
                            }
                        }
                        Err(err) if wh["failurePolicy"].as_str().unwrap_or("Fail") == "Fail" => {
                            return Err(format!(
                                "webhook {wh_name} failed and failurePolicy is Fail: {err}"
                            ));
                        }
                        Err(err) => {
                            eprintln!("webhook {wh_name} failed (failurePolicy Ignore): {err}")
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// The `response` of the webhook's AdmissionReview.
    fn call_webhook(&self, wh: &Value, review: &Value) -> Result<Value, String> {
        let payload = serde_json::to_vec(review).unwrap_or_default();
        let timeout = std::time::Duration::from_secs(
            wh["timeoutSeconds"].as_u64().unwrap_or(10).clamp(1, 30),
        );
        let target = self.webhook_target(&wh["clientConfig"])?;
        let body = crate::webhook::post(
            &target,
            wh["clientConfig"]["caBundle"].as_str(),
            timeout,
            &payload,
        )?;
        let reply: Value = serde_json::from_slice(&body)
            .map_err(|err| format!("bad AdmissionReview reply: {err}"))?;
        if !reply["response"].is_object() {
            return Err("AdmissionReview reply has no response".into());
        }
        Ok(reply["response"].clone())
    }

    fn webhook_target(&self, client_config: &Value) -> Result<crate::webhook::Target, String> {
        if let Some(url) = client_config["url"].as_str() {
            return crate::webhook::target_from_url(url);
        }
        let svc_ref = &client_config["service"];
        let (Some(ns), Some(svc)) = (svc_ref["namespace"].as_str(), svc_ref["name"].as_str())
        else {
            return Err("clientConfig has neither url nor service".into());
        };
        let core = |kind: &str| {
            *RESOURCES
                .iter()
                .find(|r| r.kind == kind && r.api_version == "v1")
                .expect("core kind")
        };
        let service = self
            .get(core("Service"), ns, svc)?
            .ok_or_else(|| format!("service {ns}/{svc} not found"))?;
        let endpoints = self.get(core("Endpoints"), ns, svc)?.unwrap_or(Value::Null);
        crate::webhook::target_from_service(svc_ref, &service, &endpoints)
    }

    fn delete(
        &self,
        resource: Resource,
        namespace: &str,
        name: &str,
        query: &str,
        body: &[u8],
    ) -> (u16, Vec<u8>) {
        let namespace = if resource.namespaced { namespace } else { "" };
        let key = storage_key(resource, namespace, name);
        let mut object = match self.get(resource, namespace, name) {
            Ok(Some(object)) => object,
            Ok(None) => return status(404, format!("{} {name} not found", resource.kind)),
            Err(err) => return etcd_status(err),
        };
        if resource.kind == "Namespace" && resource.api_version == "v1" {
            if PROTECTED_NAMESPACES.contains(&name) {
                return status(403, format!("namespace {name} may not be deleted"));
            }
            if self.purge_namespace(name) > 0 {
                if object["metadata"]["deletionTimestamp"].is_null() {
                    object["metadata"]["deletionTimestamp"] = json!(now_rfc3339());
                    object["spec"]["finalizers"] = json!(["kubernetes"]);
                    object["status"]["phase"] = json!("Terminating");
                    if let Ok(updated) = self.persist_object(resource, "", name, object.clone()) {
                        object = updated;
                    }
                }
                return json_response(200, &object);
            }
        }
        // Pods: graceful like upstream, so the kubelet stops the containers
        // before the object goes; shorter grace on re-delete (1.38).
        if resource.kind == "Pod" {
            let grace_opt = requested_grace(query, body);
            if object["metadata"]["deletionTimestamp"].as_str().is_some() {
                let prev = object["metadata"]["deletionGracePeriodSeconds"]
                    .as_i64()
                    .unwrap_or(30);
                let grace = grace_opt.unwrap_or(prev).max(0);
                if grace > 0 && grace < prev {
                    object["metadata"]["deletionGracePeriodSeconds"] = json!(grace);
                    match self.persist_object(resource, namespace, name, object) {
                        Ok(updated) => {
                            let rv = updated["metadata"]["resourceVersion"]
                                .as_str()
                                .unwrap_or("")
                                .to_string();
                            return status_with_rv(
                                200,
                                format!("pod {name} deletion grace shortened"),
                                &rv,
                            );
                        }
                        Err(err) => return etcd_status(err),
                    }
                }
                if grace == 0 {
                    // fall through to hard delete
                } else {
                    let rv = object["metadata"]["resourceVersion"]
                        .as_str()
                        .unwrap_or("")
                        .to_string();
                    return status_with_rv(
                        200,
                        format!("{} {name} already deleting", resource.kind),
                        &rv,
                    );
                }
            } else {
                let grace = pod_delete_grace(&object, grace_opt);
                if grace > 0 {
                    object["metadata"]["deletionTimestamp"] = json!(now_rfc3339());
                    object["metadata"]["deletionGracePeriodSeconds"] = json!(grace);
                    match self.persist_object(resource, namespace, name, object) {
                        Ok(updated) => {
                            let rv = updated["metadata"]["resourceVersion"]
                                .as_str()
                                .unwrap_or("")
                                .to_string();
                            return status_with_rv(
                                200,
                                format!("pod {name} marked for deletion"),
                                &rv,
                            );
                        }
                        Err(err) => return etcd_status(err),
                    }
                }
            }
        }
        match self.etcd.delete(&key) {
            Ok(true) => {
                self.publish("DELETED", &object);
                let rv = object["metadata"]["resourceVersion"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
                let mut response = project_event_for_api(object, resource.api_version);
                // Ensure clients see resourceVersion on the delete payload.
                if response["metadata"]["resourceVersion"]
                    .as_str()
                    .unwrap_or("")
                    .is_empty()
                    && !rv.is_empty()
                {
                    response["metadata"]["resourceVersion"] = json!(rv);
                }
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
        // Secrets/CRDs: keys-only range. Full helm release blobs (~600KB×N) and
        // CRD OpenAPI schemas (~3–4MB total) previously dominated loopback etcd
        // (hundreds of MB/s) whenever anything listed secrets or CRDs.
        let heavy_list = resource.kind == "Secret" || resource.kind == "CustomResourceDefinition";
        let mut items: Vec<Value> = if heavy_list {
            let keys = self.etcd.range_prefix_keys(&prefix)?;
            let mut out = Vec::with_capacity(keys.len());
            for (key, mod_revision) in keys {
                let Some(name) = key.rsplit('/').next() else {
                    continue;
                };
                if resource.kind == "Secret" && name.starts_with("sh.helm.release.") {
                    // Full object (labels + release blob) — helm list needs both.
                    let Some(item) = self.etcd.range_exact(&key)? else {
                        continue;
                    };
                    let mut object = match serde_json::from_slice::<Value>(&item.value) {
                        Ok(v) => v,
                        Err(_) => continue,
                    };
                    if object["kind"] != resource.kind {
                        continue;
                    }
                    out.push(project_event_for_api(
                        stamp(object, item.mod_revision),
                        resource.api_version,
                    ));
                    continue;
                }
                let Some(item) = self.etcd.range_exact(&key)? else {
                    continue;
                };
                let mut object = match serde_json::from_slice::<Value>(&item.value) {
                    Ok(v) => v,
                    Err(_) => continue,
                };
                if object["kind"] != resource.kind {
                    continue;
                }
                redact_crd_schema(&mut object);
                out.push(project_event_for_api(
                    stamp(object, item.mod_revision),
                    resource.api_version,
                ));
            }
            out
        } else {
            let found = self.etcd.range_prefix(&prefix)?;
            found
                .iter()
                .filter_map(|item| {
                    let mut object = serde_json::from_slice::<Value>(&item.value).ok()?;
                    if object["kind"] != resource.kind {
                        return None;
                    }
                    redact_crd_schema(&mut object);
                    Some(project_event_for_api(
                        stamp(object, item.mod_revision),
                        resource.api_version,
                    ))
                })
                .collect()
        };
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
    ) -> Result<
        (
            Vec<Value>,
            u64,
            &'static str,
            &'static str,
            Receiver<Change>,
        ),
        (u16, Vec<u8>),
    > {
        self.open_watch_with_items(path, true, "", "")
    }

    pub(crate) fn open_watch_with_items(
        &self,
        path: &str,
        include_items: bool,
        owner: &str,
        conn: &str,
    ) -> Result<
        (
            Vec<Value>,
            u64,
            &'static str,
            &'static str,
            Receiver<Change>,
        ),
        (u16, Vec<u8>),
    > {
        let (resource, namespace) = match route(path) {
            Some(Target::List(resource, namespace)) => (resource, namespace),
            Some(_) => return Err(status(400, "watch requires a collection".into())),
            None => return Err(status(404, format!("unknown path {path}"))),
        };
        let _gate = self.read_lock();
        let events = self.subscribe(resource.kind, &namespace, owner, conn)?;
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
        Ok((items, list_rv, resource.kind, resource.api_version, events))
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
        owner: &str,
        conn: &str,
    ) -> Result<Receiver<Change>, (u16, Vec<u8>)> {
        // Buffer must absorb CiliumNode / lease update bursts; buffer=4 caused
        // mass Full→drop→reconnect storms that pegged apiserver CPU and made
        // ordinary list/get multi-second. Cap per kind+ns still bounds RSS.
        // 64 retained Arc payloads × hundreds of watchers × hot objects → multi‑GB RSS.
        // 16 is enough for Cilium bursts; slow clients are dropped on Full (already handled).
        let (tx, rx) = channel(16);
        let mut watchers = self.watchers.lock().expect("watchers");
        // Opportunistic reap so reconnect storms do not retain dead senders until
        // an unrelated publish happens.
        let before = watchers.len();
        watchers.retain(|w| !w.tx.is_closed());
        let reaped = before - watchers.len();
        // HA + Cilium + cert-manager + pertisk-kube-backend needs well above 256.
        // Cap rejects caused a 1s reconnect storm (503 → retry) that pegged CPU
        // and starved pod/log watches for the UI backend.
        const MAX_WATCHERS: usize = 1024;
        // Per-(kind,ns) cap bounds fan-out from leaked watchers. At the cap the
        // NEW watch is refused (clients back off); evicting the oldest live one
        // instead made N+1 clients evict each other in a tight relist loop.
        // Watches end at `timeoutSeconds` (≤10m), so leaked ones free slots.
        let max_per_kind_ns: usize = match kind {
            "Secret" => 32,
            "CiliumNode" | "CiliumIdentity" | "CiliumEndpoint" | "EndpointSlice" => 48,
            _ => 64,
        };
        // A connection past its share is a client that never closes old watches;
        // its keepalives still succeed, so they would hold the cap for everyone.
        // Retire its oldest watch (it reconnects if it still cares) — only hogs
        // are evicted, so well-behaved clients never evict each other.
        let hog_oldest = |watchers: &[Watcher], conn: Option<&str>| {
            let mut counts: std::collections::HashMap<&str, (usize, usize)> =
                std::collections::HashMap::new();
            for (index, w) in watchers.iter().enumerate() {
                if w.kind != kind || w.namespace != namespace || w.conn.is_empty() {
                    continue;
                }
                if conn.is_some_and(|conn| conn != w.conn) {
                    continue;
                }
                counts.entry(w.conn.as_str()).or_insert((0, index)).0 += 1;
            }
            counts
                .into_values()
                .filter(|(count, _)| *count >= MAX_WATCHES_PER_CONN)
                .max_by_key(|(count, _)| *count)
                .map(|(_, oldest)| oldest)
        };
        let mut evicted = Vec::new();
        if !conn.is_empty() {
            if let Some(index) = hog_oldest(&watchers, Some(conn)) {
                evicted.push(watchers.remove(index));
            }
        }
        let at_cap = |watchers: &[Watcher]| {
            watchers
                .iter()
                .filter(|w| w.kind == kind && w.namespace == namespace)
                .count()
                >= max_per_kind_ns
        };
        if at_cap(&watchers) {
            if let Some(index) = hog_oldest(&watchers, None) {
                evicted.push(watchers.remove(index));
            }
        }
        if let Some(first) = evicted.first() {
            eprintln!(
                "[watch] retired {} {kind} ns={namespace} watch(es) of {}@{} (over {MAX_WATCHES_PER_CONN} on one connection)",
                evicted.len(),
                first.owner,
                first.conn
            );
        }
        drop(evicted);
        let same = watchers
            .iter()
            .filter(|w| w.kind == kind && w.namespace == namespace)
            .count();
        if same >= max_per_kind_ns || watchers.len() >= MAX_WATCHERS {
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
                let owner = if owner.is_empty() { "-" } else { owner };
                eprintln!(
                    "[watch] watchers={} ({same} {kind} ns={namespace}) at cap; rejecting user={owner}; held by {}",
                    watchers.len(),
                    watch_holders(&watchers, kind, namespace)
                );
            }
            return Err(status(
                503,
                format!(
                    "too many watches ({same}/{max_per_kind_ns} for {kind}, {}/{MAX_WATCHERS} total; held by {}); retry later",
                    watchers.len(),
                    watch_holders(&watchers, kind, namespace)
                ),
            ));
        }
        watchers.push(Watcher {
            kind: kind.to_string(),
            namespace: namespace.to_string(),
            owner: if owner.is_empty() {
                "-".to_string()
            } else {
                owner.to_string()
            },
            conn: conn.to_string(),
            tx,
        });
        let n = watchers.len();
        if reaped > 0 && (reaped >= 10 || n % 50 == 0) {
            eprintln!(
                "[watch] watchers={n} (reaped {reaped} closed; subscribed {kind} ns={namespace})"
            );
        } else if n == 1 || n % 50 == 0 || n > 900 {
            eprintln!("[watch] watchers={n} (subscribed {kind} ns={namespace})");
        }
        Ok(rx)
    }

    pub(crate) fn watcher_count(&self) -> usize {
        self.watchers.lock().expect("watchers").len()
    }

    /// Drop senders whose receivers are gone (client disconnected).
    pub(crate) fn reap_closed_watchers(&self) -> usize {
        let mut watchers = self.watchers.lock().expect("watchers");
        let before = watchers.len();
        watchers.retain(|w| !w.tx.is_closed());
        let dropped = before - watchers.len();
        if dropped > 0 {
            eprintln!(
                "[watch] watchers={} (reaped {dropped} closed)",
                watchers.len()
            );
        }
        dropped
    }

    /// Delete old Event objects when the store grows past a soft cap.
    /// Events are the bulk of key count (~400+) and never GC'd otherwise.
    pub(crate) fn gc_old_events(&self) -> usize {
        let Ok(mut key_revs) = self.etcd.range_prefix_keys("/registry/events/") else {
            return 0;
        };
        const SOFT_CAP: usize = 250;
        if key_revs.len() <= SOFT_CAP {
            return 0;
        }
        // Sort by mod_revision ascending (oldest first).
        key_revs.sort_by_key(|(_, rev)| *rev);
        let remove_n = key_revs.len().saturating_sub(SOFT_CAP / 2);
        let mut deleted = 0usize;
        for (key, _) in key_revs.into_iter().take(remove_n) {
            if self.etcd.delete(&key).unwrap_or(false) {
                deleted += 1;
            }
        }
        if deleted > 0 {
            eprintln!("[store] gc removed {deleted} old Event objects");
        }
        deleted
    }

    fn publish(&self, action: &'static str, object: &Value) {
        if self.feed.is_none() {
            fan_out(&self.watchers, action, object);
        }
    }
}

/// The watch event an etcd change becomes: the same stamped object the local
/// write path publishes.
fn feed_change(event: crate::etcd::WatchEvent) -> Option<(&'static str, Value)> {
    if event.deleted {
        let (value, revision) = event.prev?;
        let object = serde_json::from_slice(&value).ok()?;
        Some(("DELETED", stamp(object, revision)))
    } else {
        let object = serde_json::from_slice(&event.value).ok()?;
        let action = if event.create_revision == event.mod_revision {
            "ADDED"
        } else {
            "MODIFIED"
        };
        Some((action, stamp(object, event.mod_revision)))
    }
}

fn fan_out(watchers: &Mutex<Vec<Watcher>>, action: &'static str, object: &Value) {
    note_webhook_config_change(object);
    crate::authz::note_rbac_change(object);
    let obj_kind = object["kind"].as_str().unwrap_or("");
    let obj_ns = object["metadata"]["namespace"].as_str().unwrap_or("");
    // Never fan-out raw Helm release Secret payloads (500KB–1MB × N watchers).
    let mut thin = object.clone();
    redact_heavy_secret(&mut thin);
    redact_crd_schema(&mut thin);
    // Arc so fan-out clones are cheap; slow watchers are dropped (not retained on Full).
    let change = Change {
        action,
        object: std::sync::Arc::new(thin),
    };
    let mut watchers = watchers.lock().expect("watchers");
    let before = watchers.len();
    watchers.retain(|w| {
        if w.tx.is_closed() {
            return false;
        }
        if w.kind != obj_kind || (!w.namespace.is_empty() && w.namespace != obj_ns) {
            return true;
        }
        match w.tx.try_send(change.clone()) {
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
                        "[watch] dropping slow watcher kind={} ns={} user={} action={action}",
                        w.kind, w.namespace, w.owner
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

fn route(path: &str) -> Option<Target> {
    let parts: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    match parts.as_slice() {
        ["healthz" | "livez"] => Some(Target::Health),
        ["readyz"] | ["readyz", "etcd"] => Some(Target::Ready),
        ["version"] => Some(Target::Version),
        ["api"] => Some(Target::ApiVersions),
        ["api", "v1"] => Some(Target::ApiResourceList("v1".to_string())),
        ["apis"] => Some(Target::ApiGroupList),
        ["apis", group] => Some(Target::ApiGroup((*group).to_string())),
        ["apis", "metrics.k8s.io", "v1beta1"] => Some(Target::ApiResourceList(
            "metrics.k8s.io/v1beta1".to_string(),
        )),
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
        ["apis", "metrics.k8s.io", "v1beta1", "namespaces", ns, "pods", name] => Some(
            Target::MetricsPods((*ns).to_string(), Some((*name).to_string())),
        ),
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
            Some(Target::Status(resource, String::new(), (*name).to_string()))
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
        ["api", "v1", "namespaces", namespace, "pods", name, "binding"] => Some(Target::Binding(
            (*namespace).to_string(),
            (*name).to_string(),
        )),
        ["api", "v1", "namespaces", namespace, "pods", name, "eviction"] => Some(Target::Eviction(
            (*namespace).to_string(),
            (*name).to_string(),
        )),
        ["apis", group, version, rest @ ..] => route_resource(&format!("{group}/{version}"), rest),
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
            Some(Target::Status(resource, String::new(), (*name).to_string()))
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
        ["namespaces", namespace, plural, name, "scale"] if SCALABLE.contains(plural) => {
            let resource = find(plural, api_version)?;
            Some(Target::Scale(
                resource,
                (*namespace).to_string(),
                (*name).to_string(),
            ))
        }
        _ => None,
    }
}

fn scale_view(obj: &Value) -> Value {
    let selector = obj["spec"]["selector"]["matchLabels"]
        .as_object()
        .map(|labels| {
            labels
                .iter()
                .map(|(k, v)| format!("{k}={}", v.as_str().unwrap_or("")))
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_default();
    json!({
        "kind": "Scale",
        "apiVersion": "autoscaling/v1",
        "metadata": {
            "name": obj["metadata"]["name"],
            "namespace": obj["metadata"]["namespace"],
            "uid": obj["metadata"]["uid"],
            "resourceVersion": obj["metadata"]["resourceVersion"],
            "creationTimestamp": obj["metadata"]["creationTimestamp"]
        },
        "spec": {"replicas": obj["spec"]["replicas"].as_u64().unwrap_or(1)},
        "status": {
            "replicas": obj["status"]["replicas"].as_u64().unwrap_or(0),
            "selector": selector
        }
    })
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
    let plural = crd["spec"]["names"]["plural"]
        .as_str()
        .unwrap_or("")
        .to_string();
    let singular = crd["spec"]["names"]["singular"]
        .as_str()
        .unwrap_or(plural.trim_end_matches('s'))
        .to_string();
    let kind = crd["spec"]["names"]["kind"]
        .as_str()
        .unwrap_or("")
        .to_string();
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
                .filter(|v| {
                    v["storage"].as_bool().unwrap_or(false) || v["served"].as_bool().unwrap_or(true)
                })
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
    let Some(group) = crd["spec"]["group"].as_str() else {
        return;
    };
    let Some(plural) = crd["spec"]["names"]["plural"].as_str() else {
        return;
    };
    let Some(kind) = crd["spec"]["names"]["kind"].as_str() else {
        return;
    };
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
    {
        let mut defaults = crd_defaults().write().unwrap_or_else(|e| e.into_inner());
        for ver in crd["spec"]["versions"].as_array().into_iter().flatten() {
            let Some(name) = ver["name"].as_str() else {
                continue;
            };
            let kinds = defaults.entry(format!("{group}/{name}")).or_default();
            match ver
                .pointer("/schema/openAPIV3Schema")
                .and_then(defaults_skeleton)
            {
                Some(skeleton) => {
                    kinds.insert(kind.to_string(), std::sync::Arc::new(skeleton));
                }
                None => {
                    kinds.remove(kind);
                }
            }
        }
        defaults.retain(|_, kinds| !kinds.is_empty());
    }
    let mut reg = dynamic_crds().lock().unwrap_or_else(|e| e.into_inner());
    for ver in versions {
        let gv = format!("{group}/{ver}");
        if reg
            .iter()
            .any(|r| r.plural == plural && r.api_version == gv)
        {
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
    for resource in dynamic_crds()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
    {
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
    for resource in dynamic_crds()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
    {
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

/// Upstream kube-apiserver short names; kubectl resolves `deploy`, `ds`, `po`, … only
/// through discovery, so omitting them breaks common CLI usage and scripts.
fn builtin_short_names(plural: &str, api_version: &str) -> &'static [&'static str] {
    match (plural, api_version) {
        ("nodes", "v1") => &["no"],
        ("namespaces", "v1") => &["ns"],
        ("configmaps", "v1") => &["cm"],
        ("pods", "v1") => &["po"],
        ("services", "v1") => &["svc"],
        ("endpoints", "v1") => &["ep"],
        ("events", "v1") => &["ev"],
        ("serviceaccounts", "v1") => &["sa"],
        ("persistentvolumes", "v1") => &["pv"],
        ("persistentvolumeclaims", "v1") => &["pvc"],
        ("limitranges", "v1") => &["limits"],
        ("resourcequotas", "v1") => &["quota"],
        ("replicationcontrollers", "v1") => &["rc"],
        ("componentstatuses", "v1") => &["cs"],
        ("deployments", "apps/v1") => &["deploy"],
        ("daemonsets", "apps/v1") => &["ds"],
        ("replicasets", "apps/v1") => &["rs"],
        ("statefulsets", "apps/v1") => &["sts"],
        ("cronjobs", "batch/v1") => &["cj"],
        ("ingresses", "networking.k8s.io/v1") => &["ing"],
        ("networkpolicies", "networking.k8s.io/v1") => &["netpol"],
        ("storageclasses", "storage.k8s.io/v1") => &["sc"],
        ("priorityclasses", "scheduling.k8s.io/v1") => &["pc"],
        ("horizontalpodautoscalers", _) => &["hpa"],
        ("poddisruptionbudgets", "policy/v1") => &["pdb"],
        ("certificatesigningrequests", "certificates.k8s.io/v1") => &["csr"],
        ("customresourcedefinitions", "apiextensions.k8s.io/v1") => &["crd", "crds"],
        _ => &[],
    }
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
                "singularName": r.kind.to_ascii_lowercase(),
                "shortNames": builtin_short_names(r.plural, r.api_version),
                "namespaced": r.namespaced,
                "kind": r.kind,
                "verbs": ["get", "list", "watch", "create", "update", "patch", "delete"]
            })
        })
        .collect();
    if group_version == "v1" {
        resources.push(json!({
            "name": "pods/binding",
            "singularName": "",
            "namespaced": true,
            "kind": "Binding",
            "verbs": ["create"]
        }));
        resources.push(json!({
            "name": "pods/eviction",
            "singularName": "",
            "namespaced": true,
            "kind": "Eviction",
            "group": "policy",
            "version": "v1",
            "verbs": ["create"]
        }));
    }
    if group_version == "apps/v1" {
        for plural in SCALABLE {
            resources.push(json!({
                "name": format!("{plural}/scale"),
                "singularName": "",
                "namespaced": true,
                "kind": "Scale",
                "group": "autoscaling",
                "version": "v1",
                "verbs": ["get", "patch", "update"]
            }));
        }
    }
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

/// Short-TTL response cache for metrics/stats endpoints (UI polls hard).
fn metrics_response_cache() -> &'static Mutex<(
    std::time::Instant,
    std::collections::HashMap<String, Vec<u8>>,
)> {
    use std::collections::HashMap;
    use std::time::Instant;
    static CACHE: std::sync::OnceLock<Mutex<(Instant, HashMap<String, Vec<u8>>)>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(|| Mutex::new((Instant::now(), HashMap::new())))
}

fn metrics_cache_get(key: &str) -> Option<Vec<u8>> {
    use std::time::Duration;
    let mut guard = metrics_response_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if guard.0.elapsed() > Duration::from_secs(5) {
        guard.1.clear();
        guard.0 = std::time::Instant::now();
        return None;
    }
    guard.1.get(key).cloned()
}

fn metrics_cache_put(key: &str, body: Vec<u8>) {
    let mut guard = metrics_response_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if guard.1.len() > 256 {
        guard.1.clear();
        guard.0 = std::time::Instant::now();
    }
    guard.1.insert(key.to_string(), body);
}

fn host_usage() -> (u64, u64, u64) {
    use std::time::{Duration, Instant};
    struct Sample {
        at: Instant,
        cpu_nano: u64,
        used_ki: u64,
        avail_ki: u64,
    }
    static CACHE: std::sync::OnceLock<Mutex<Option<Sample>>> = std::sync::OnceLock::new();
    {
        let guard = CACHE
            .get_or_init(|| Mutex::new(None))
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(s) = guard.as_ref() {
            if s.at.elapsed() < Duration::from_secs(2) {
                return (s.cpu_nano, s.used_ki, s.avail_ki);
            }
        }
    }
    let nproc = std::thread::available_parallelism()
        .map(|n| n.get() as f64)
        .unwrap_or(4.0);
    // Prefer /proc/stat busy fraction when we have a prior sample; else loadavg.
    let cpu_nano = host_cpu_nano(nproc);
    let (used_ki, avail_ki) = crate::kubelet_sync::host_memory_ki();
    let sample = Sample {
        at: Instant::now(),
        cpu_nano,
        used_ki,
        avail_ki,
    };
    if let Ok(mut guard) = CACHE.get_or_init(|| Mutex::new(None)).lock() {
        *guard = Some(sample);
    }
    (cpu_nano, used_ki, avail_ki)
}

fn host_cpu_nano(nproc: f64) -> u64 {
    use std::time::{Duration, Instant};
    struct StatSample {
        at: Instant,
        idle: u64,
        total: u64,
    }
    static PREV: std::sync::OnceLock<Mutex<Option<StatSample>>> = std::sync::OnceLock::new();
    let (idle, total) = read_proc_stat_idle_total().unwrap_or((0, 1));
    let mut guard = PREV
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let nano = if let Some(prev) = guard.as_ref() {
        let dt = prev.at.elapsed();
        let d_total = total.saturating_sub(prev.total);
        let d_idle = idle.saturating_sub(prev.idle);
        if dt > Duration::from_millis(200) && d_total > 0 {
            let busy = 1.0 - (d_idle as f64 / d_total as f64);
            ((busy.clamp(0.0, 1.0) * nproc) * 1_000_000_000.0) as u64
        } else {
            loadavg_cpu_nano(nproc)
        }
    } else {
        loadavg_cpu_nano(nproc)
    };
    *guard = Some(StatSample {
        at: Instant::now(),
        idle,
        total,
    });
    nano.max(10_000_000)
}

fn loadavg_cpu_nano(nproc: f64) -> u64 {
    std::fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|s| {
            s.split_whitespace()
                .next()
                .and_then(|v| v.parse::<f64>().ok())
        })
        .map(|load| ((load.min(nproc) / nproc) * nproc * 1_000_000_000.0).max(10_000_000.0) as u64)
        .unwrap_or(50_000_000)
}

fn read_proc_stat_idle_total() -> Option<(u64, u64)> {
    let text = std::fs::read_to_string("/proc/stat").ok()?;
    let line = text.lines().next()?;
    let mut parts = line.split_whitespace();
    if parts.next()? != "cpu" {
        return None;
    }
    let mut vals = [0u64; 8];
    for slot in vals.iter_mut() {
        *slot = parts.next()?.parse().ok()?;
    }
    // user nice system idle iowait irq softirq steal
    let idle = vals[3] + vals[4];
    let total: u64 = vals.iter().sum();
    Some((idle, total))
}

/// Cached /proc process table with real CPU% from tick deltas (USER_HZ≈100).
/// Old code used `(utime+stime) % 80` which capped every process at ~0.08 cores
/// (UI showed kube-apiserver as 0.041 while btop showed 100%+).
fn local_node_name() -> Option<String> {
    if let Ok(name) = std::fs::read_to_string("/etc/hostname") {
        let name = name.trim();
        if !name.is_empty() {
            return Some(name.to_string());
        }
    }
    None
}

fn lookup_process_usage(container_name: &str, pod_name: &str) -> Option<(u64, u64)> {
    process_usage(container_name, pod_name, 100)
}

/// `(cpu millicores, RSS KiB)` of a host-process control-plane component on
/// this node, matched by process name only.
pub(crate) fn host_component_usage(component: &str) -> Option<(u64, u64)> {
    process_usage(component, "", 200)
}

fn process_usage(container_name: &str, pod_name: &str, min_score: u64) -> Option<(u64, u64)> {
    use std::collections::HashMap;
    use std::time::{Duration, Instant};
    struct ProcRow {
        ticks: u64,
        rss_ki: u64,
    }
    struct ProcCache {
        at: Instant,
        /// comm → (cpu_milli from last interval, rss_ki)
        usage: HashMap<String, (u64, u64)>,
        prev_ticks: HashMap<String, (Instant, u64)>,
    }
    static CACHE: std::sync::OnceLock<Mutex<ProcCache>> = std::sync::OnceLock::new();
    let mut guard = CACHE
        .get_or_init(|| {
            Mutex::new(ProcCache {
                at: Instant::now() - Duration::from_secs(10),
                usage: HashMap::new(),
                prev_ticks: HashMap::new(),
            })
        })
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if guard.at.elapsed() >= Duration::from_secs(2) {
        let mut current: HashMap<String, ProcRow> = HashMap::new();
        if let Ok(entries) = std::fs::read_dir("/proc") {
            for entry in entries.flatten() {
                let pid = entry.file_name();
                let pid_str = pid.to_string_lossy();
                if !pid_str.bytes().all(|b| b.is_ascii_digit()) {
                    continue;
                }
                let path = entry.path();
                let Ok(comm) = std::fs::read_to_string(path.join("comm")) else {
                    continue;
                };
                let comm_l = comm.trim().to_lowercase();
                if comm_l.is_empty() {
                    continue;
                }
                let mut rss_ki = 0u64;
                if let Ok(status) = std::fs::read_to_string(path.join("status")) {
                    for line in status.lines() {
                        if let Some(rest) = line.strip_prefix("VmRSS:") {
                            rss_ki = rest
                                .split_whitespace()
                                .next()
                                .and_then(|v| v.parse().ok())
                                .unwrap_or(0);
                            break;
                        }
                    }
                }
                let ticks = std::fs::read_to_string(path.join("stat"))
                    .ok()
                    .and_then(|stat| {
                        let after_comm = stat.rsplit_once(')')?.1;
                        let fields: Vec<&str> = after_comm.split_whitespace().collect();
                        let utime: u64 = fields.get(11)?.parse().ok()?;
                        let stime: u64 = fields.get(12)?.parse().ok()?;
                        Some(utime + stime)
                    })
                    .unwrap_or(0);
                // Keep the fattest RSS if duplicate comm names.
                let ent = current.entry(comm_l).or_insert(ProcRow {
                    ticks: 0,
                    rss_ki: 0,
                });
                if rss_ki >= ent.rss_ki {
                    ent.ticks = ticks;
                    ent.rss_ki = rss_ki;
                }
            }
        }
        let now = Instant::now();
        let mut usage = HashMap::new();
        let mut next_prev = HashMap::new();
        for (comm, row) in &current {
            let cpu_m = if let Some((prev_at, prev_ticks)) = guard.prev_ticks.get(comm) {
                let secs = prev_at.elapsed().as_secs_f64().max(0.2);
                let d_ticks = row.ticks.saturating_sub(*prev_ticks) as f64;
                // USER_HZ is 100 on Linux → seconds of CPU = d_ticks/100
                ((d_ticks / 100.0) / secs * 1000.0).round() as u64
            } else {
                0
            };
            usage.insert(comm.clone(), (cpu_m.max(1), row.rss_ki));
            next_prev.insert(comm.clone(), (now, row.ticks));
        }
        guard.usage = usage;
        guard.prev_ticks = next_prev;
        guard.at = now;
    }
    let target = container_name.to_lowercase();
    let pod_lower = pod_name.to_lowercase();
    // Prefer exact container/comm match, then prefix, then pod-name contains.
    let mut best: Option<(u64, u64, u64)> = None; // score, cpu_m, rss
    for (comm, (cpu_m, rss_ki)) in &guard.usage {
        let score = if !target.is_empty() && comm == &target {
            300
        } else if !target.is_empty() && (comm.starts_with(&target) || target.starts_with(comm)) {
            200
        } else if !comm.is_empty() && pod_lower.contains(comm.as_str()) {
            100
        } else {
            continue;
        };
        if score < min_score {
            continue;
        }
        let cand = (score, *cpu_m, *rss_ki);
        if best.map(|b| cand > b).unwrap_or(true) {
            best = Some(cand);
        }
    }
    best.map(|(_, cpu_m, rss_ki)| (cpu_m, rss_ki))
}

fn host_disk_bytes() -> (u64, u64, u64) {
    crate::kubelet_sync::node_fs_bytes().unwrap_or((
        20 * 1024 * 1024 * 1024,
        4 * 1024 * 1024 * 1024,
        16 * 1024 * 1024 * 1024,
    ))
}

/// A fresh UID per call. Each incarnation of an object needs its own UID:
/// a pod recreated under the same name must not look like the old one to
/// anything keyed by UID (CNI IPAM, kubelet log dirs, ownerReferences).
fn unique_uid(seed: &str) -> String {
    use std::hash::{BuildHasher, Hasher};
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut random = std::collections::hash_map::RandomState::new().build_hasher();
    random.write_u64(seq);
    deterministic_uid(&format!(
        "{seed}/{nanos}/{}/{seq}/{}",
        std::process::id(),
        random.finish()
    ))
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

pub(crate) fn unix_secs_rfc3339(secs: i64) -> String {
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

const PROTECTED_NAMESPACES: &[&str] = &["default", "kube-system", "kube-public", "kube-node-lease"];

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
    default_secret_type(object);
    let Some(string_data) = object.as_object_mut().and_then(|o| o.remove("stringData")) else {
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

/// Upstream defaults `type: Opaque`. emberstack/reflector does
/// `item.Type.StartsWith(..)` on every Secret and re-watches instantly on the
/// NRE, which filled the Secret watch cap (~750k failed watches/min).
fn default_secret_type(object: &mut Value) {
    if object["type"].as_str().unwrap_or("").is_empty() {
        object["type"] = json!("Opaque");
    }
}

fn stamp(mut object: Value, revision: u64) -> Value {
    normalize_quantities(&mut object);
    if object["kind"] == "Secret" {
        default_secret_type(&mut object);
    }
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
    } else {
        apply_crd_defaults(&mut object);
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
    let reason = object.get("reason").cloned().unwrap_or(json!(""));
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

impl Store {
    /// Node IPAM: keep a node's pod CIDRs once assigned, otherwise give it the
    /// lowest node range of the cluster pod network no other node holds. Runs
    /// under this apiserver's write gate.
    fn ensure_node_pod_cidrs(
        &self,
        node: &mut Value,
        stored: Option<&Value>,
        name: &str,
    ) -> Result<(), String> {
        let has = |v: &Value| {
            v["spec"]["podCIDRs"]
                .as_array()
                .is_some_and(|a| !a.is_empty())
        };
        if !node["spec"].is_object() {
            node["spec"] = json!({});
        }
        if let Some(stored) = stored.filter(|s| has(s)) {
            node["spec"]["podCIDR"] = stored["spec"]["podCIDR"].clone();
            node["spec"]["podCIDRs"] = stored["spec"]["podCIDRs"].clone();
            return Ok(());
        }
        let net = &self.pod_network;
        let mut used = std::collections::HashSet::new();
        for kv in self.etcd.range_prefix("/registry/nodes/")? {
            let Ok(other) = serde_json::from_slice::<Value>(&kv.value) else {
                continue;
            };
            if other["metadata"]["name"].as_str() == Some(name) {
                continue;
            }
            for cidr in other["spec"]["podCIDRs"].as_array().into_iter().flatten() {
                if let Some(n) = cidr.as_str().and_then(|c| net.index_of(c)) {
                    used.insert(n);
                }
            }
        }
        let index = match requested_pod_cidr_index(net, node) {
            Some(n) if !used.contains(&n) => n,
            _ => match net.lowest_free(&used) {
                Some(n) => n,
                None => {
                    eprintln!("node {name}: no free pod CIDR in {}", net.describe());
                    return Ok(());
                }
            },
        };
        let cidrs = net.node_cidrs(index);
        node["spec"]["podCIDR"] = json!(cidrs[0]);
        node["spec"]["podCIDRs"] = json!(cidrs);
        Ok(())
    }
}

/// Node writes that carry pod CIDRs (older kubelets set them from a name hash)
/// keep that node range when it belongs to the cluster pod network.
fn requested_pod_cidr_index(net: &crate::ipam::PodNetwork, node: &Value) -> Option<u32> {
    node["spec"]["podCIDRs"]
        .as_array()?
        .iter()
        .find_map(|c| c.as_str().and_then(|c| net.index_of(c)))
}

fn ensure_service_dual_stack(object: &mut Value) {
    if !object["spec"].is_object() {
        object["spec"] = json!({});
    }
    let existing_ip = object["spec"]["clusterIP"]
        .as_str()
        .unwrap_or("")
        .to_string();
    if existing_ip == "None" {
        return;
    }
    let ns = object["metadata"]["namespace"]
        .as_str()
        .unwrap_or("default");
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
        if object["spec"]["clusterIPs"]
            .as_array()
            .map(|a| a.is_empty())
            .unwrap_or(true)
        {
            object["spec"]["clusterIPs"] = json!([v4]);
        }
        if object["spec"]["ipFamilies"]
            .as_array()
            .map(|a| a.is_empty())
            .unwrap_or(true)
        {
            object["spec"]["ipFamilies"] = json!(["IPv4"]);
        }
    } else {
        if object["spec"]["clusterIPs"]
            .as_array()
            .map(|a| a.len())
            .unwrap_or(0)
            < 2
        {
            object["spec"]["clusterIPs"] = json!([v4, v6]);
        }
        if object["spec"]["ipFamilies"]
            .as_array()
            .map(|a| a.len())
            .unwrap_or(0)
            < 2
        {
            object["spec"]["ipFamilies"] = json!(["IPv4", "IPv6"]);
        }
    }
}

fn etcd_status(err: String) -> (u16, Vec<u8>) {
    status(500, format!("etcd: {err}"))
}

/// `gracePeriodSeconds` from the query, else from a JSON `DeleteOptions`
/// body (Go clients send their options there).
fn requested_grace(query: &str, body: &[u8]) -> Option<i64> {
    query
        .split('&')
        .find_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            (k == "gracePeriodSeconds").then_some(v.parse::<i64>().ok())?
        })
        .or_else(|| {
            serde_json::from_slice::<Value>(body)
                .ok()?
                .get("gracePeriodSeconds")?
                .as_i64()
        })
}

/// Upstream pod delete grace: unscheduled or finished pods go at once,
/// otherwise the requested grace, else `terminationGracePeriodSeconds` (30).
fn pod_delete_grace(pod: &Value, requested: Option<i64>) -> i64 {
    let unbound = pod["spec"]["nodeName"].as_str().unwrap_or("").is_empty();
    let finished = matches!(
        pod["status"]["phase"].as_str(),
        Some("Succeeded" | "Failed")
    );
    if unbound || finished {
        return 0;
    }
    requested
        .or_else(|| pod["spec"]["terminationGracePeriodSeconds"].as_i64())
        .unwrap_or(30)
        .max(0)
}

fn without_version(value: &Value) -> Value {
    let mut copy = value.clone();
    if let Some(meta) = copy
        .get_mut("metadata")
        .and_then(|meta| meta.as_object_mut())
    {
        meta.remove("resourceVersion");
        // Agents/controllers rewrite these every PUT even when the object is
        // otherwise identical; leaving them in forces etcd+watch fan-out.
        meta.remove("managedFields");
        meta.remove("generation");
    }
    copy
}

/// Drop `.data` from Helm release Secrets in watch fan-out only (list/GET keep
/// the release blob so `helm list` / `helm status` can decode it).
fn redact_heavy_secret(object: &mut Value) {
    if object["kind"].as_str() != Some("Secret") {
        return;
    }
    let name = object["metadata"]["name"].as_str().unwrap_or("");
    if !name.starts_with("sh.helm.release.") {
        return;
    }
    if let Some(obj) = object.as_object_mut() {
        obj.insert(
            "data".into(),
            json!({"pertisk.io/redacted": "aGVsbS1yZWxlYXNlLWRhdGEtb21pdHRlZA=="}),
        );
        obj.remove("stringData");
    }
}

/// Persist CRDs without full OpenAPI schemas — list/watch never need them and
/// they were ~3–4MB of every CRD collection read from etcd. Only the branches
/// that lead to a `default` survive, so custom resources still get defaulted.
/// `recover` rebuilds missing schemas from the kubectl last-applied annotation
/// (CRDs stored before defaults were kept); read paths skip that parse.
fn redact_crd_schema(object: &mut Value) {
    compact_crd_schema(object, false);
}

fn compact_crd_schema(object: &mut Value, recover: bool) {
    if object["kind"].as_str() != Some("CustomResourceDefinition") {
        return;
    }
    let applied: Option<Value> = recover
        .then(|| {
            object
                .pointer("/metadata/annotations/kubectl.kubernetes.io~1last-applied-configuration")
                .and_then(Value::as_str)
                .and_then(|text| serde_json::from_str(text).ok())
        })
        .flatten();
    let Some(versions) = object
        .pointer_mut("/spec/versions")
        .and_then(|v| v.as_array_mut())
    else {
        return;
    };
    for ver in versions {
        let name = ver["name"].as_str().unwrap_or("").to_string();
        let Some(ver) = ver.as_object_mut() else {
            continue;
        };
        let schema = ver
            .remove("schema")
            .and_then(|schema| schema.get("openAPIV3Schema").cloned())
            .or_else(|| {
                applied
                    .as_ref()?
                    .pointer("/spec/versions")?
                    .as_array()?
                    .iter()
                    .find(|v| v["name"].as_str() == Some(name.as_str()))?
                    .pointer("/schema/openAPIV3Schema")
                    .cloned()
            });
        if let Some(defaults) = schema.as_ref().and_then(defaults_skeleton) {
            ver.insert("schema".into(), json!({"openAPIV3Schema": defaults}));
        }
    }
}

/// The parts of an OpenAPI schema that carry a `default`.
fn defaults_skeleton(schema: &Value) -> Option<Value> {
    let mut out = serde_json::Map::new();
    if let Some(default) = schema.get("default") {
        out.insert("default".into(), default.clone());
        if schema["nullable"].as_bool() == Some(true) {
            out.insert("nullable".into(), json!(true));
        }
    }
    if let Some(properties) = schema["properties"].as_object() {
        let kept: serde_json::Map<String, Value> = properties
            .iter()
            .filter_map(|(key, prop)| defaults_skeleton(prop).map(|s| (key.clone(), s)))
            .collect();
        if !kept.is_empty() {
            out.insert("properties".into(), Value::Object(kept));
        }
    }
    for key in ["items", "additionalProperties"] {
        if let Some(nested) = schema
            .get(key)
            .filter(|v| v.is_object())
            .and_then(defaults_skeleton)
        {
            out.insert(key.into(), nested);
        }
    }
    (!out.is_empty()).then_some(Value::Object(out))
}

/// Structural-schema defaulting: absent (or non-nullable null) fields take
/// their `default`, then defaulting recurses into the value.
fn apply_schema_defaults(value: &mut Value, schema: &Value) {
    if let (Some(object), Some(properties)) =
        (value.as_object_mut(), schema["properties"].as_object())
    {
        for (key, prop) in properties {
            if let Some(default) = prop.get("default") {
                let nullable = prop["nullable"].as_bool() == Some(true);
                match object.get(key) {
                    None => {
                        object.insert(key.clone(), default.clone());
                    }
                    Some(Value::Null) if !nullable => {
                        object.insert(key.clone(), default.clone());
                    }
                    _ => {}
                }
            }
            if let Some(child) = object.get_mut(key) {
                apply_schema_defaults(child, prop);
            }
        }
    }
    if let (Some(items), Some(array)) = (schema.get("items"), value.as_array_mut()) {
        for item in array {
            apply_schema_defaults(item, items);
        }
    }
    if let (Some(values), Some(object)) =
        (schema.get("additionalProperties"), value.as_object_mut())
    {
        for item in object.values_mut() {
            apply_schema_defaults(item, values);
        }
    }
}

type CrdDefaults =
    std::collections::HashMap<String, std::collections::HashMap<String, std::sync::Arc<Value>>>;

/// apiVersion → kind → defaults skeleton of served CRD versions.
fn crd_defaults() -> &'static RwLock<CrdDefaults> {
    static DEFAULTS: std::sync::OnceLock<RwLock<CrdDefaults>> = std::sync::OnceLock::new();
    DEFAULTS.get_or_init(Default::default)
}

fn apply_crd_defaults(object: &mut Value) {
    let schema = {
        let (Some(api_version), Some(kind)) =
            (object["apiVersion"].as_str(), object["kind"].as_str())
        else {
            return;
        };
        let defaults = crd_defaults().read().unwrap_or_else(|e| e.into_inner());
        if defaults.is_empty() {
            return;
        }
        defaults
            .get(api_version)
            .and_then(|kinds| kinds.get(kind))
            .cloned()
    };
    if let Some(schema) = schema {
        apply_schema_defaults(object, &schema);
    }
}

/// Min interval between persisted writes for hot keys (cilium / leases / RS).
/// Cilium agents PUT multi-Hz; 2s still left ~1 core busy on JSON+etcd+watch fan-out.
fn write_coalesce_ms(resource: Resource) -> u128 {
    if resource.api_version.starts_with("cilium.io/") {
        15_000
    } else if resource.api_version == "apps/v1" && resource.kind == "ReplicaSet" {
        10_000
    } else if resource.api_version == "v1" && matches!(resource.kind, "Endpoints" | "Event") {
        10_000
    } else if resource.api_version == "v1" && resource.kind == "Pod" {
        // Kubelet status heartbeats; short window so Ready flips stay responsive.
        2_000
    } else {
        2_000
    }
}

/// Leases are deliberately absent: leader election needs every renew and
/// takeover persisted and checked against resourceVersion, and a cached 200
/// would tell a second contender it won a write that was dropped.
fn should_coalesce_writes(resource: Resource) -> bool {
    resource.api_version.starts_with("cilium.io/")
        || (resource.api_version == "v1" && matches!(resource.kind, "Endpoints" | "Event" | "Pod"))
        || (resource.api_version == "apps/v1" && resource.kind == "ReplicaSet")
}

/// Only a byte-identical repeat of the last write is answered from the cache;
/// any other body must reach etcd, or a scheduler bind or status update that
/// lands within the window is acknowledged and lost.
struct CoalesceEntry {
    at: std::time::Instant,
    ttl_ms: u128,
    body_hash: u64,
    response_body: Vec<u8>,
}

fn coalesce_body_hash(body: &[u8]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    body.hash(&mut hasher);
    hasher.finish()
}

fn write_coalesce_map() -> &'static Mutex<std::collections::HashMap<String, CoalesceEntry>> {
    static MAP: std::sync::OnceLock<Mutex<std::collections::HashMap<String, CoalesceEntry>>> =
        std::sync::OnceLock::new();
    MAP.get_or_init(|| Mutex::new(std::collections::HashMap::new()))
}

fn write_coalesce_cached_response(key: &str, body_hash: Option<u64>) -> Option<(u16, Vec<u8>)> {
    let guard = write_coalesce_map()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let entry = guard.get(key)?;
    if Some(entry.body_hash) != body_hash || entry.at.elapsed().as_millis() >= entry.ttl_ms {
        return None;
    }
    Some((200, entry.response_body.clone()))
}

fn write_coalesce_mark(key: &str, body_hash: u64, response_body: Vec<u8>, ttl_ms: u128) {
    let mut guard = write_coalesce_map()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    // Bound retained PUT response bodies (was 4096 → multi‑MB RSS under Cilium).
    if guard.len() > 512 {
        guard.clear();
    }
    guard.insert(
        key.to_string(),
        CoalesceEntry {
            at: std::time::Instant::now(),
            ttl_ms,
            body_hash,
            response_body,
        },
    );
}

/// Drop expired coalesce entries so response bodies cannot accumulate indefinitely.
pub(crate) fn write_coalesce_gc() -> usize {
    let mut guard = write_coalesce_map()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let before = guard.len();
    guard.retain(|_, e| e.at.elapsed().as_millis() < e.ttl_ms);
    before.saturating_sub(guard.len())
}

thread_local! {
    static REQUEST_USER: std::cell::RefCell<Option<(String, Vec<String>)>> = const { std::cell::RefCell::new(None) };
    static REQUEST_CONTENT_TYPE: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// Runs `f` (a synchronous `Store::handle`) with the authenticated user that
/// admission reviews report as `userInfo`.
pub(crate) fn with_request_user<R>(user: Option<(&str, &[String])>, f: impl FnOnce() -> R) -> R {
    with_request_context(user, None, f)
}

/// Like [`with_request_user`], also carrying the request `Content-Type` so
/// PATCH can tell JSON Patch, merge patch, strategic merge and apply apart.
pub(crate) fn with_request_context<R>(
    user: Option<(&str, &[String])>,
    content_type: Option<&str>,
    f: impl FnOnce() -> R,
) -> R {
    REQUEST_USER.with(|cell| {
        *cell.borrow_mut() = user.map(|(name, groups)| (name.to_string(), groups.to_vec()))
    });
    REQUEST_CONTENT_TYPE
        .with(|cell| *cell.borrow_mut() = content_type.map(str::to_ascii_lowercase));
    let out = f();
    REQUEST_USER.with(|cell| *cell.borrow_mut() = None);
    REQUEST_CONTENT_TYPE.with(|cell| *cell.borrow_mut() = None);
    out
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum PatchKind {
    Json,
    Merge,
    Strategic,
    Apply,
}

fn request_patch_kind(patch: &Value) -> PatchKind {
    let content_type = REQUEST_CONTENT_TYPE
        .with(|cell| cell.borrow().clone())
        .unwrap_or_default();
    if content_type.contains("json-patch") || patch.is_array() {
        PatchKind::Json
    } else if content_type.contains("strategic-merge-patch") {
        PatchKind::Strategic
    } else if content_type.contains("apply-patch") {
        PatchKind::Apply
    } else {
        PatchKind::Merge
    }
}

/// Key that strategic merge patch and server-side apply use to merge the
/// elements of a well-known list field; other lists are replaced atomically.
fn list_merge_key(field: &str, _patch_items: &[Value]) -> Option<&'static str> {
    Some(match field {
        "containers"
        | "initContainers"
        | "ephemeralContainers"
        | "volumes"
        | "env"
        | "imagePullSecrets"
        | "webhooks"
        | "resourceClaims" => "name",
        "volumeMounts" => "mountPath",
        "volumeDevices" => "devicePath",
        "conditions" => "type",
        "ownerReferences" => "uid",
        "hostAliases" => "ip",
        "topologySpreadConstraints" => "topologyKey",
        // TCP and UDP may share a port number (ingress HTTPS and HTTP/3 both
        // use 443). Kubernetes treats protocol as part of the port identity.
        "ports" => "port",
        _ => return None,
    })
}

fn strip_patch_directives(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .filter(|(k, _)| !k.starts_with('$'))
                .map(|(k, v)| (k.clone(), strip_patch_directives(v)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(strip_patch_directives).collect()),
        other => other.clone(),
    }
}

/// Strategic merge patch / server-side apply: like a JSON merge patch, but
/// keyed lists (containers, env, webhooks, …) merge element-by-element so a
/// patch that names one element leaves the others — and that element's
/// unmentioned fields — intact.
fn strategic_merge(target: &mut Value, patch: &Value) {
    let Value::Object(p) = patch else {
        *target = strip_patch_directives(patch);
        return;
    };
    if p.get("$patch").and_then(Value::as_str) == Some("replace") || !target.is_object() {
        *target = strip_patch_directives(patch);
        return;
    }
    let t = target.as_object_mut().expect("checked object");
    for (k, v) in p {
        if k.starts_with('$') {
            continue;
        }
        if v.is_null() {
            t.remove(k);
            continue;
        }
        match (t.get_mut(k), v) {
            (Some(Value::Array(existing)), Value::Array(items)) => match list_merge_key(k, items) {
                Some(_) if k == "ports" => merge_port_list(existing, items),
                Some(key) => merge_keyed_list(existing, items, key),
                None => *existing = items.iter().map(strip_patch_directives).collect(),
            },
            (Some(existing @ Value::Object(_)), Value::Object(_)) => strategic_merge(existing, v),
            _ => {
                t.insert(k.clone(), strip_patch_directives(v));
            }
        }
    }
}

fn port_merge_id(item: &Value) -> Option<String> {
    let protocol = item
        .get("protocol")
        .and_then(Value::as_str)
        .unwrap_or("TCP");
    if let Some(port) = item.get("containerPort") {
        return Some(format!("container:{port}:{protocol}"));
    }
    if let Some(port) = item.get("port") {
        return Some(format!("service:{port}:{protocol}"));
    }
    None
}

fn merge_port_list(existing: &mut Vec<Value>, items: &[Value]) {
    for item in items {
        let Some(id) = port_merge_id(item) else {
            existing.push(strip_patch_directives(item));
            continue;
        };
        let pos = existing
            .iter()
            .position(|entry| port_merge_id(entry).as_deref() == Some(id.as_str()));
        if item.get("$patch").and_then(Value::as_str) == Some("delete") {
            if let Some(pos) = pos {
                existing.remove(pos);
            }
            continue;
        }
        match pos {
            Some(pos) => strategic_merge(&mut existing[pos], item),
            None => existing.push(strip_patch_directives(item)),
        }
    }
}

fn merge_keyed_list(existing: &mut Vec<Value>, items: &[Value], key: &str) {
    for item in items {
        let Some(id) = item.get(key).cloned() else {
            existing.push(strip_patch_directives(item));
            continue;
        };
        let pos = existing.iter().position(|e| e.get(key) == Some(&id));
        if item.get("$patch").and_then(Value::as_str) == Some("delete") {
            if let Some(pos) = pos {
                existing.remove(pos);
            }
            continue;
        }
        match pos {
            Some(pos) => strategic_merge(&mut existing[pos], item),
            None => existing.push(strip_patch_directives(item)),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WebhookKind {
    Mutating,
    Validating,
}

impl WebhookKind {
    fn plural(self) -> &'static str {
        match self {
            Self::Mutating => "mutatingwebhookconfigurations",
            Self::Validating => "validatingwebhookconfigurations",
        }
    }

    fn denied_message(self) -> &'static str {
        match self {
            Self::Mutating => "denied by mutating webhook",
            Self::Validating => "denied by validating webhook",
        }
    }
}

/// Bumped whenever a webhook configuration changes on any apiserver (local
/// writes and the etcd feed both fan out), so the cache below is dropped at once.
static WEBHOOK_CONFIG_GENERATION: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

fn note_webhook_config_change(object: &Value) {
    if matches!(
        object["kind"].as_str(),
        Some("MutatingWebhookConfiguration" | "ValidatingWebhookConfiguration")
    ) {
        WEBHOOK_CONFIG_GENERATION.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Webhook configurations of one kind, ordered by name like upstream.
fn webhook_configs(store: &Store, kind: WebhookKind) -> Vec<Value> {
    use std::time::{Duration, Instant};
    struct Cache {
        at: Instant,
        generation: u64,
        items: Vec<Value>,
    }
    static CACHE: std::sync::OnceLock<
        Mutex<std::collections::HashMap<(usize, &'static str), Cache>>,
    > = std::sync::OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(std::collections::HashMap::new()));
    let generation = WEBHOOK_CONFIG_GENERATION.load(std::sync::atomic::Ordering::SeqCst);
    let key = (store as *const Store as usize, kind.plural());
    if let Some(hit) = cache.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
        if hit.generation == generation && hit.at.elapsed() < Duration::from_secs(30) {
            return hit.items.clone();
        }
    }
    let mut items = find(kind.plural(), "admissionregistration.k8s.io/v1")
        .and_then(|res| store.list(res, "").ok())
        .and_then(|list| list["items"].as_array().cloned())
        .unwrap_or_default();
    items.sort_by(|a, b| {
        a["metadata"]["name"]
            .as_str()
            .cmp(&b["metadata"]["name"].as_str())
    });
    cache.lock().unwrap_or_else(|e| e.into_inner()).insert(
        key,
        Cache {
            at: Instant::now(),
            generation,
            items: items.clone(),
        },
    );
    items
}

fn webhook_matches(wh: &Value, operation: &str, resource: Resource) -> bool {
    let group = resource.api_version.split_once('/').map_or("", |(g, _)| g);
    let any = |list: &Value, want: &str| {
        list.as_array()
            .is_some_and(|a| a.iter().any(|v| v == "*" || v == want))
    };
    wh["rules"].as_array().is_some_and(|rules| {
        rules.iter().any(|rule| {
            any(&rule["operations"], operation)
                && any(&rule["apiGroups"], group)
                && rule["resources"].as_array().is_some_and(|a| {
                    a.iter()
                        .any(|v| v == "*" || v == "*/*" || v == resource.plural)
                })
        })
    })
}

fn admission_review(
    resource: Resource,
    namespace: &str,
    name: &str,
    operation: &str,
    object: &Value,
    old: Option<&Value>,
) -> Value {
    let (group, version) = resource
        .api_version
        .split_once('/')
        .unwrap_or(("", resource.api_version));
    let mut request = json!({
        "uid": unique_uid(&format!("{namespace}/{name}/{operation}")),
        "kind": {"group": group, "version": version, "kind": resource.kind},
        "resource": {"group": group, "version": version, "resource": resource.plural},
        "requestKind": {"group": group, "version": version, "kind": resource.kind},
        "requestResource": {"group": group, "version": version, "resource": resource.plural},
        "name": name,
        "namespace": namespace,
        "operation": operation,
        "object": object,
        "dryRun": false
    });
    if let Some(old) = old {
        request["oldObject"] = old.clone();
    }
    REQUEST_USER.with(|cell| {
        if let Some((username, groups)) = cell.borrow().as_ref() {
            request["userInfo"] = json!({"username": username, "groups": groups});
        }
    });
    json!({"apiVersion": "admission.k8s.io/v1", "kind": "AdmissionReview", "request": request})
}

/// Applies `response.patch` (base64 JSONPatch) from a mutating webhook.
fn apply_webhook_patch(object: &mut Value, response: &Value) -> Result<(), String> {
    use base64::Engine;
    let Some(patch) = response["patch"].as_str().filter(|p| !p.is_empty()) else {
        return Ok(());
    };
    if let Some(kind) = response["patchType"].as_str() {
        if kind != "JSONPatch" {
            return Err(format!("unsupported patchType {kind}"));
        }
    }
    let raw = base64::engine::general_purpose::STANDARD
        .decode(patch)
        .map_err(|err| format!("patch is not base64: {err}"))?;
    let ops: Value =
        serde_json::from_slice(&raw).map_err(|err| format!("patch is not JSON: {err}"))?;
    crate::kubectl::apply_json_patch(object, &ops).map_err(|err| err.to_string())
}

/// `labelSelector` / `fieldSelector` from a list or watch query string.
#[derive(Debug, Default)]
pub(crate) struct Selectors {
    label: Option<String>,
    field: Option<String>,
}

impl Selectors {
    pub(crate) fn from_query(query: &str) -> Self {
        let mut out = Self::default();
        for pair in query.split('&') {
            let Some((k, v)) = pair.split_once('=') else {
                continue;
            };
            let val = percent_decode(v);
            match k {
                "labelSelector" if !val.is_empty() => out.label = Some(val),
                "fieldSelector" if !val.is_empty() => out.field = Some(val),
                _ => {}
            }
        }
        out
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.label.is_none() && self.field.is_none()
    }

    pub(crate) fn matches(&self, item: &Value) -> bool {
        self.label
            .as_deref()
            .is_none_or(|s| matches_label_selector(item, s))
            && self
                .field
                .as_deref()
                .is_none_or(|s| matches_field_selector(item, s))
    }
}

fn apply_list_query(list: &mut Value, query: &str) {
    if query.is_empty() {
        return;
    }
    let selectors = Selectors::from_query(query);
    let mut limit: Option<usize> = None;
    let mut cont: usize = 0;
    for pair in query.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        let val = percent_decode(v);
        match k {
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
        .filter(|item| selectors.matches(item))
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

pub(crate) fn percent_decode(input: &str) -> String {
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
            if labels
                .and_then(|l| l.get(k.trim()))
                .and_then(|x| x.as_str())
                == Some(v.trim())
            {
                return false;
            }
        } else if let Some((k, v)) = part.split_once("==").or_else(|| part.split_once('=')) {
            if labels
                .and_then(|l| l.get(k.trim()))
                .and_then(|x| x.as_str())
                != Some(v.trim())
            {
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

/// A policy/v1 PodDisruptionBudget selector: `matchLabels` plus `matchExpressions`;
/// an empty selector covers every pod in the namespace.
fn budget_selector_matches(selector: &Value, labels: &Value) -> bool {
    let label = |key: &str| labels.get(key).and_then(Value::as_str);
    let labels_ok = selector["matchLabels"]
        .as_object()
        .into_iter()
        .flatten()
        .all(|(k, v)| label(k) == v.as_str());
    let expressions_ok = selector["matchExpressions"]
        .as_array()
        .into_iter()
        .flatten()
        .all(|e| {
            let key = e["key"].as_str().unwrap_or("");
            let values: Vec<&str> = e["values"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            match e["operator"].as_str().unwrap_or("") {
                "In" => label(key).is_some_and(|v| values.contains(&v)),
                "NotIn" => label(key).is_none_or(|v| !values.contains(&v)),
                "Exists" => label(key).is_some(),
                "DoesNotExist" => label(key).is_none(),
                _ => false,
            }
        });
    labels_ok && expressions_ok
}

/// Pods that finished do not count toward a disruption budget.
fn pod_counts_for_budget(pod: &Value) -> bool {
    !matches!(
        pod["status"]["phase"].as_str(),
        Some("Succeeded" | "Failed")
    )
}

fn pod_is_ready(pod: &Value) -> bool {
    pod["status"]["conditions"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|c| c["type"] == "Ready" && c["status"] == "True")
}

/// `minAvailable` / `maxUnavailable` as a pod count: an integer, or a percentage of
/// `expected` rounded up (as upstream).
fn budget_count(value: &Value, expected: i64) -> Option<i64> {
    if let Some(n) = value.as_i64() {
        return Some(n);
    }
    let s = value.as_str()?.trim();
    if let Some(pct) = s.strip_suffix('%') {
        let pct: i64 = pct.trim().parse().ok()?;
        return Some((expected * pct + 99) / 100);
    }
    s.parse().ok()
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
    for r in dynamic_crds()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
    {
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
    (
        code,
        serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec()),
    )
}

/// Basic 1.38 validation for DRA / DeviceTaintRule create-or-update.
fn validate_resource_object(
    resource: Resource,
    object: &Value,
    create_only: bool,
) -> Result<(), String> {
    if resource.api_version.starts_with("resource.k8s.io/") {
        // Reject qualified names with more than one slash (e.g. a/b/c).
        if let Some(devices) = object.pointer("/spec/devices").and_then(|d| d.as_array()) {
            for device in devices {
                if let Some(attrs) = device.get("attributes").and_then(|a| a.as_object()) {
                    for key in attrs.keys() {
                        if key.matches('/').count() > 1 {
                            return Err(format!(
                                "device attribute key {key:?} must not contain more than one slash"
                            ));
                        }
                    }
                }
                if let Some(caps) = device.get("capacity").and_then(|a| a.as_object()) {
                    for key in caps.keys() {
                        if key.matches('/').count() > 1 {
                            return Err(format!(
                                "device capacity key {key:?} must not contain more than one slash"
                            ));
                        }
                    }
                }
            }
        }
    }
    if resource.kind == "DeviceTaintRule" {
        let selector = object.pointer("/spec/deviceSelector");
        match selector {
            None => {}
            Some(Value::Object(map)) if map.is_empty() => {
                // Empty selector matches every device — warn via rejection on create
                // when `all` is not explicitly true (1.38 intent).
                if create_only {
                    return Err(
                        "deviceSelector is present but empty; set all: true to match every device"
                            .into(),
                    );
                }
            }
            Some(sel) => {
                if let Some(all) = sel.get("all") {
                    if all.as_bool() == Some(false) {
                        return Err("deviceSelector.all cannot be false".into());
                    }
                    if all.as_bool() == Some(true) {
                        let extras = ["driver", "pool", "device", "selectors"];
                        if extras.iter().any(|k| sel.get(*k).is_some()) {
                            return Err(
                                "deviceSelector.all cannot be combined with other selector fields"
                                    .into(),
                            );
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// Upstream `metav1.StatusReason` for a failure code. Clients branch on it, not on
/// the code: kube-rs `get_opt` only maps 404 to `None` when the reason is `NotFound`.
pub(crate) fn status_reason(code: u16, message: &str) -> &'static str {
    match code {
        400 => "BadRequest",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "NotFound",
        405 => "MethodNotAllowed",
        406 => "NotAcceptable",
        409 if message.contains("already exists") => "AlreadyExists",
        409 => "Conflict",
        410 => "Expired",
        413 => "RequestEntityTooLarge",
        415 => "UnsupportedMediaType",
        422 => "Invalid",
        429 => "TooManyRequests",
        503 => "ServiceUnavailable",
        504 => "Timeout",
        c if c >= 500 => "InternalError",
        _ => "",
    }
}

fn status(code: u16, message: String) -> (u16, Vec<u8>) {
    let mut body = json!({
        "kind": "Status",
        "apiVersion": "v1",
        "status": if code < 400 { "Success" } else { "Failure" },
        "message": message,
        "code": code
    });
    if code >= 400 {
        body["reason"] = json!(status_reason(code, &message));
    }
    json_response(code, &body)
}

/// The 409 client-go and kube-rs leader election recognise as a lost race.
fn conflict(resource: Resource, name: &str) -> (u16, Vec<u8>) {
    let group = resource
        .api_version
        .split_once('/')
        .map(|(g, _)| g)
        .unwrap_or("");
    let qualified = if group.is_empty() {
        resource.plural.to_string()
    } else {
        format!("{}.{group}", resource.plural)
    };
    json_response(
        409,
        &json!({
            "kind": "Status",
            "apiVersion": "v1",
            "status": "Failure",
            "message": format!(
                "Operation cannot be fulfilled on {qualified} \"{name}\": the object has been modified; please apply your changes to the latest version and try again"
            ),
            "reason": "Conflict",
            "details": {"name": name, "group": group, "kind": resource.plural},
            "code": 409
        }),
    )
}

fn status_with_rv(code: u16, message: String, resource_version: &str) -> (u16, Vec<u8>) {
    let mut body = json!({
        "kind": "Status",
        "apiVersion": "v1",
        "status": if code < 400 { "Success" } else { "Failure" },
        "message": message,
        "code": code,
        "metadata": {
            "resourceVersion": resource_version
        }
    });
    if code >= 400 {
        body["reason"] = json!(status_reason(code, &message));
    }
    json_response(code, &body)
}

/// Minimal Swagger 2.0 document for `GET /openapi/v2` (lazy-built once).
pub(crate) fn openapi_v2() -> Value {
    static DOC: std::sync::OnceLock<Value> = std::sync::OnceLock::new();
    DOC.get_or_init(|| {
        let mut paths = serde_json::Map::new();
        for r in RESOURCES {
            let base = if r.api_version == "v1" {
                if r.namespaced {
                    format!("/api/v1/namespaces/{{namespace}}/{}", r.plural)
                } else {
                    format!("/api/v1/{}", r.plural)
                }
            } else if r.namespaced {
                format!(
                    "/apis/{}/namespaces/{{namespace}}/{}",
                    r.api_version, r.plural
                )
            } else {
                format!("/apis/{}/{}", r.api_version, r.plural)
            };
            let item = json!({
                "get": {
                    "description": format!("list or get {}", r.kind),
                    "produces": ["application/json"],
                    "responses": {"200": {"description": "OK"}}
                },
                "post": {
                    "description": format!("create {}", r.kind),
                    "produces": ["application/json"],
                    "responses": {"201": {"description": "Created"}}
                }
            });
            paths.insert(base, item);
        }
        paths.insert(
            "/version".into(),
            json!({
                "get": {
                    "description": "get the system Kubernetes version",
                    "produces": ["application/json"],
                    "responses": {"200": {"description": "OK"}}
                }
            }),
        );
        json!({
            "swagger": "2.0",
            "info": {
                "title": "Kubernetes",
                "version": k8s_release::Info::get().git_version
            },
            "paths": paths
        })
    })
    .clone()
}

/// Response type for the protobuf OpenAPI v2 document. Clients ask for it with
/// `Accept: application/com.github.proto-openapi.spec.v2@v1.0+protobuf`, but `@` is not
/// valid in a media type (Go `mime.ParseMediaType` rejects it), so kube-openapi answers
/// `application/octet-stream`.
pub(crate) const OPENAPI_V2_PROTOBUF: &str = "application/octet-stream";

/// `GET /openapi/v2` encoded as a gnostic `openapi_v2.Document` protobuf.
/// client-go (kubectl/helm validation) only accepts this encoding. No
/// definitions are emitted, so clients skip client-side schema validation and
/// rely on the server.
pub(crate) fn openapi_v2_protobuf() -> Vec<u8> {
    static DOC: std::sync::OnceLock<Vec<u8>> = std::sync::OnceLock::new();
    DOC.get_or_init(|| {
        fn put_varint(out: &mut Vec<u8>, mut v: u64) {
            while v >= 0x80 {
                out.push((v as u8) | 0x80);
                v >>= 7;
            }
            out.push(v as u8);
        }
        fn put_bytes(out: &mut Vec<u8>, field: u32, bytes: &[u8]) {
            put_varint(out, u64::from(field << 3 | 2));
            put_varint(out, bytes.len() as u64);
            out.extend_from_slice(bytes);
        }

        let mut info = Vec::new();
        put_bytes(&mut info, 1, b"Kubernetes");
        put_bytes(
            &mut info,
            2,
            k8s_release::Info::get().git_version.as_bytes(),
        );

        let mut doc = Vec::new();
        put_bytes(&mut doc, 1, b"2.0");
        put_bytes(&mut doc, 2, &info);
        put_bytes(&mut doc, 8, &[]);
        doc
    })
    .clone()
}

pub fn object_path(object: &Value) -> Result<String, String> {
    let kind = object["kind"].as_str().unwrap_or("");
    let api_version = object["apiVersion"].as_str().unwrap_or("v1");
    let name = object["metadata"]["name"]
        .as_str()
        .filter(|name| !name.is_empty())
        .ok_or_else(|| "metadata.name is required".to_string())?;
    let namespace = object["metadata"]["namespace"]
        .as_str()
        .unwrap_or("default");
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
                let key = if field == 3 {
                    "acquireTime"
                } else {
                    "renewTime"
                };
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

pub(crate) fn decode_k8s_protobuf(body: &[u8]) -> Option<Value> {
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
    if let Some(object) = crate::k8s_proto::decode(&api_version, &kind, &raw) {
        return Some(object);
    }
    // Kinds without an upstream schema (CustomResourceDefinition, custom
    // resources) must not be accepted — a partial decode used to store a fake
    // `data` map and drop `spec`.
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
    fn failure_statuses_carry_upstream_reasons() {
        let (code, body) = status(404, "leases \"x\" not found".into());
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!((code, body["reason"].as_str()), (404, Some("NotFound")));
        assert_eq!(
            status_reason(409, "Lease x already exists"),
            "AlreadyExists"
        );
        assert_eq!(status_reason(409, "modified"), "Conflict");
        let (_, ok) = status(200, "ok".into());
        let ok: Value = serde_json::from_slice(&ok).unwrap();
        assert!(ok.get("reason").is_none());
    }

    #[test]
    fn discovery_publishes_builtin_short_names() {
        let apps = api_resource_list_body("apps/v1");
        let deploy = apps["resources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["name"] == "deployments")
            .unwrap();
        assert_eq!(deploy["shortNames"], json!(["deploy"]));
        assert_eq!(deploy["singularName"], "deployment");
        let core = api_resource_list_body("v1");
        let pods = core["resources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["name"] == "pods")
            .unwrap();
        assert_eq!(pods["shortNames"], json!(["po"]));
    }

    /// Drop the zero values the two upstream encoders disagree on (gogo
    /// protobuf writes every non-pointer field, JSON honours omitempty).
    fn without_zero_values(value: Value) -> Value {
        match value {
            Value::Object(map) => Value::Object(
                map.into_iter()
                    .map(|(k, v)| (k, without_zero_values(v)))
                    .filter(|(_, v)| match v {
                        Value::Null | Value::Bool(false) => false,
                        Value::String(s) => !s.is_empty(),
                        Value::Number(n) => n.as_f64() != Some(0.0),
                        Value::Object(m) => !m.is_empty(),
                        Value::Array(a) => !a.is_empty(),
                        _ => true,
                    })
                    .collect(),
            ),
            Value::Array(items) => {
                Value::Array(items.into_iter().map(without_zero_values).collect())
            }
            other => other,
        }
    }

    #[test]
    fn upstream_protobuf_bodies_decode_like_upstream_json() {
        let dir =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/k8s-protobuf");
        let mut decoded = std::collections::HashMap::new();
        for name in [
            "cronjob",
            "deployment",
            "service",
            "secret",
            "configmap",
            "lease",
        ] {
            let pb = std::fs::read(dir.join(format!("{name}.pb"))).unwrap();
            let want: Value =
                serde_json::from_slice(&std::fs::read(dir.join(format!("{name}.json"))).unwrap())
                    .unwrap();
            let got = decode_k8s_protobuf(&pb).unwrap_or_else(|| panic!("{name} did not decode"));
            assert_eq!(
                without_zero_values(got.clone()),
                without_zero_values(want),
                "{name} differs from upstream JSON"
            );
            decoded.insert(name, got);
        }
        let deployment = &decoded["deployment"];
        assert_eq!(deployment["spec"]["replicas"], 0);
        assert_eq!(
            deployment["spec"]["strategy"]["rollingUpdate"]["maxSurge"],
            "25%"
        );
        assert_eq!(
            deployment["spec"]["strategy"]["rollingUpdate"]["maxUnavailable"],
            1
        );
        assert_eq!(
            deployment["metadata"]["creationTimestamp"],
            "2026-12-21T03:35:00Z"
        );
        let cronjob = &decoded["cronjob"];
        assert_eq!(cronjob["spec"]["schedule"], "41 * * * *");
        assert!(cronjob["metadata"].get("creationTimestamp").is_none());
        assert_eq!(cronjob["spec"]["jobTemplate"]["spec"]["backoffLimit"], 0);
        let container =
            &cronjob["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0];
        assert_eq!(container["resources"]["limits"]["memory"], "200Mi");
        assert_eq!(container["readinessProbe"]["httpGet"]["port"], "http");
        assert_eq!(
            container["securityContext"]["allowPrivilegeEscalation"],
            false
        );
        assert_eq!(decoded["service"]["spec"]["ports"][0]["targetPort"], 8080);
        assert_eq!(decoded["secret"]["data"]["token"], "czNjcgB0");
        assert_eq!(decoded["secret"]["data"]["empty"], "");
        assert_eq!(decoded["configmap"]["data"]["blank"], "");
        assert_eq!(decoded["configmap"]["metadata"]["annotations"]["a"], "");
        assert_eq!(
            decoded["lease"]["spec"]["renewTime"],
            "2026-12-21T03:35:01.123456Z"
        );

        let store = Store::default();
        let pb = std::fs::read(dir.join("cronjob.pb")).unwrap();
        let (status, body) = store.handle(
            "POST",
            "/apis/batch/v1/namespaces/mondoo-operator/cronjobs",
            &pb,
        );
        assert_eq!(status, 201, "{}", String::from_utf8_lossy(&body));
        let (status, body) = store.handle(
            "GET",
            "/apis/batch/v1/namespaces/mondoo-operator/cronjobs/mondoo-k8s-scan",
            b"",
        );
        assert_eq!(status, 200);
        let stored: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(stored["spec"]["schedule"], "41 * * * *");
        assert_eq!(stored["kind"], "CronJob");
    }

    #[test]
    fn lease_updates_are_checked_against_resource_version_and_never_coalesced() {
        let store = Store::default();
        let path = "/apis/coordination.k8s.io/v1/namespaces/kube-system/leases/lock";
        let (code, body) = store.handle(
            "POST",
            "/apis/coordination.k8s.io/v1/namespaces/kube-system/leases",
            br#"{"metadata":{"name":"lock"},"spec":{"holderIdentity":"a","leaseDurationSeconds":15}}"#,
        );
        assert_eq!(code, 201, "{}", String::from_utf8_lossy(&body));
        let created: Value = serde_json::from_slice(&body).unwrap();
        let rv = created["metadata"]["resourceVersion"]
            .as_str()
            .unwrap()
            .to_string();

        let renew = |holder: &str, rv: &str, at: &str| {
            store.handle(
                "PUT",
                path,
                json!({"metadata":{"name":"lock","resourceVersion":rv},"spec":{"holderIdentity":holder,"leaseDurationSeconds":15,"renewTime":at}})
                    .to_string()
                    .as_bytes(),
            )
        };
        let (code, body) = renew("a", &rv, "2026-12-19T00:00:01.000000Z");
        assert_eq!(code, 200, "{}", String::from_utf8_lossy(&body));
        let renewed: Value = serde_json::from_slice(&body).unwrap();
        let rv2 = renewed["metadata"]["resourceVersion"]
            .as_str()
            .unwrap()
            .to_string();
        assert_ne!(rv2, rv);

        let (code, body) = renew("b", &rv, "2026-12-19T00:00:02.000000Z");
        assert_eq!(code, 409, "{}", String::from_utf8_lossy(&body));
        let status: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status["reason"], "Conflict");

        // Back-to-back renews by the holder must each persist (no coalescing).
        let (code, body) = renew("a", &rv2, "2026-12-19T00:00:03.000000Z");
        assert_eq!(code, 200, "{}", String::from_utf8_lossy(&body));
        let renewed: Value = serde_json::from_slice(&body).unwrap();
        let rv3 = renewed["metadata"]["resourceVersion"]
            .as_str()
            .unwrap()
            .to_string();
        let (_, body) = store.handle("GET", path, b"");
        let stored: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(stored["spec"]["renewTime"], "2026-12-19T00:00:03.000000Z");

        let (code, _) = renew("b", &rv3, "2026-12-19T00:00:04.000000Z");
        assert_eq!(code, 200);
        let (_, body) = store.handle("GET", path, b"");
        let stored: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(stored["spec"]["holderIdentity"], "b");
    }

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
    fn mutating_then_validating_webhooks() {
        use base64::Engine;
        static SAW_OLD_OBJECT: std::sync::atomic::AtomicBool =
            std::sync::atomic::AtomicBool::new(false);
        static SAW_USER: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        static SAW_PUT_CREATE: std::sync::atomic::AtomicBool =
            std::sync::atomic::AtomicBool::new(false);
        static UPDATE_WITHOUT_OLD: std::sync::atomic::AtomicBool =
            std::sync::atomic::AtomicBool::new(false);
        let (mutate_url, mutate_ca) = crate::webhook::test_webhook(|req| {
            if req["operation"] == "CREATE" && req["userInfo"]["username"] == "jane" {
                SAW_USER.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            if req["operation"] == "UPDATE" && req["oldObject"]["metadata"]["name"] == "c1" {
                SAW_OLD_OBJECT.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            if req["operation"] == "UPDATE" && req["oldObject"].is_null() {
                UPDATE_WITHOUT_OLD.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            if req["operation"] == "CREATE" && req["name"] == "c3" {
                SAW_PUT_CREATE.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            let patch =
                json!([{"op": "add", "path": "/metadata/labels", "value": {"mutated": "yes"}}]);
            json!({
                "allowed": true,
                "patchType": "JSONPatch",
                "patch": base64::engine::general_purpose::STANDARD.encode(patch.to_string())
            })
        });
        let (validate_url, validate_ca) = crate::webhook::test_webhook(|req| {
            let ok = req["object"]["metadata"]["labels"]["mutated"] == "yes";
            json!({"allowed": ok, "status": {"message": "not mutated"}})
        });
        let config = |kind: &str, name: &str, url: &str, ca: &str| {
            json!({
                "apiVersion": "admissionregistration.k8s.io/v1",
                "kind": kind,
                "metadata": {"name": name},
                "webhooks": [{
                    "name": format!("{name}.test.io"),
                    "failurePolicy": "Fail",
                    "clientConfig": {"url": url, "caBundle": ca},
                    "rules": [{"apiGroups": [""], "apiVersions": ["v1"], "operations": ["CREATE", "UPDATE"], "resources": ["configmaps"]}]
                }]
            })
            .to_string()
        };
        let store = Store::default();
        let base = "/apis/admissionregistration.k8s.io/v1";
        let body = config(
            "ValidatingWebhookConfiguration",
            "check",
            &validate_url,
            &validate_ca,
        );
        let (code, _) = store.handle(
            "POST",
            &format!("{base}/validatingwebhookconfigurations"),
            body.as_bytes(),
        );
        assert_eq!(code, 201);
        let body = config(
            "MutatingWebhookConfiguration",
            "label",
            &mutate_url,
            &mutate_ca,
        );
        let (code, _) = store.handle(
            "POST",
            &format!("{base}/mutatingwebhookconfigurations"),
            body.as_bytes(),
        );
        assert_eq!(code, 201);

        let cms = "/api/v1/namespaces/default/configmaps";
        let groups = vec!["system:authenticated".to_string()];
        let (code, body) = with_request_user(Some(("jane", groups.as_slice())), || {
            store.handle(
                "POST",
                cms,
                br#"{"metadata":{"name":"c1"},"data":{"a":"1"}}"#,
            )
        });
        assert_eq!(code, 201, "{}", String::from_utf8_lossy(&body));
        assert!(
            SAW_USER.load(std::sync::atomic::Ordering::SeqCst),
            "review carries userInfo"
        );
        let (_, body) = store.handle("GET", &format!("{cms}/c1"), b"");
        let c1: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(c1["metadata"]["labels"]["mutated"], "yes");

        let (code, _) = store.handle(
            "PUT",
            &format!("{cms}/c1"),
            br#"{"metadata":{"name":"c1"},"data":{"a":"2"}}"#,
        );
        assert_eq!(code, 200);
        assert!(
            SAW_OLD_OBJECT.load(std::sync::atomic::Ordering::SeqCst),
            "UPDATE carries oldObject"
        );

        // kubectl apply creates with PUT: webhooks must see CREATE, not an UPDATE without oldObject.
        let (code, _) = store.handle(
            "PUT",
            &format!("{cms}/c3"),
            br#"{"metadata":{"name":"c3"}}"#,
        );
        assert_eq!(code, 201);
        assert!(
            SAW_PUT_CREATE.load(std::sync::atomic::Ordering::SeqCst),
            "PUT-create is a CREATE"
        );
        assert!(!UPDATE_WITHOUT_OLD.load(std::sync::atomic::Ordering::SeqCst));

        // Removing the mutating webhook applies to the next write, not after the cache TTL.
        let (code, _) = store.handle(
            "DELETE",
            &format!("{base}/mutatingwebhookconfigurations/label"),
            b"",
        );
        assert_eq!(code, 200);
        let (code, body) = store.handle("POST", cms, br#"{"metadata":{"name":"c2"}}"#);
        assert_eq!(code, 403);
        assert!(String::from_utf8_lossy(&body).contains("not mutated"));
        let (code, _) = store.handle(
            "DELETE",
            &format!("{base}/validatingwebhookconfigurations/check"),
            b"",
        );
        assert_eq!(code, 200);
    }

    #[test]
    fn webhook_patch_and_rule_matching() {
        use base64::Engine;
        let mut object = json!({"metadata": {"name": "x"}, "spec": {"replicas": 1}});
        let patch = base64::engine::general_purpose::STANDARD
            .encode(r#"[{"op":"replace","path":"/spec/replicas","value":3}]"#);
        apply_webhook_patch(
            &mut object,
            &json!({"patchType": "JSONPatch", "patch": patch}),
        )
        .unwrap();
        assert_eq!(object["spec"]["replicas"], 3);
        assert!(apply_webhook_patch(&mut object, &json!({"allowed": true})).is_ok());
        assert!(apply_webhook_patch(
            &mut object,
            &json!({"patchType": "MergePatch", "patch": "e30="})
        )
        .is_err());

        let deploy = find("deployments", "apps/v1").unwrap();
        let wh = json!({"rules": [{"apiGroups": ["apps"], "operations": ["CREATE"], "resources": ["deployments"]}]});
        assert!(webhook_matches(&wh, "CREATE", deploy));
        assert!(!webhook_matches(&wh, "UPDATE", deploy));
        let cm = find("configmaps", "v1").unwrap();
        assert!(!webhook_matches(&wh, "CREATE", cm));
        let any = json!({"rules": [{"apiGroups": ["*"], "operations": ["*"], "resources": ["*"]}]});
        assert!(webhook_matches(&any, "DELETE", cm));
        // cert-manager's validating webhook: every resource and subresource in its groups.
        let all = json!({"rules": [{"apiGroups": ["cert-manager.io"], "operations": ["CREATE"], "resources": ["*/*"]}]});
        let certificates = find("certificates", "cert-manager.io/v1").unwrap_or(Resource {
            plural: "certificates",
            kind: "Certificate",
            api_version: "cert-manager.io/v1",
            namespaced: true,
        });
        assert!(webhook_matches(&all, "CREATE", certificates));
        assert!(!webhook_matches(&all, "CREATE", cm));
    }

    #[test]
    fn nodes_get_unique_stable_pod_cidrs() {
        let store = Store::default();
        let cidrs = |name: &str| {
            let (_, body) = store.handle("GET", &format!("/api/v1/nodes/{name}"), b"");
            let node: Value = serde_json::from_slice(&body).unwrap();
            node["spec"]["podCIDRs"].clone()
        };
        for name in ["a", "b", "c"] {
            let body = format!(r#"{{"metadata":{{"name":"{name}"}}}}"#);
            let (code, _) = store.handle("PUT", &format!("/api/v1/nodes/{name}"), body.as_bytes());
            assert_eq!(code, 201);
        }
        assert_eq!(cidrs("a"), json!(["10.244.1.0/24", "fd00:10:244:1::/64"]));
        assert_eq!(cidrs("b"), json!(["10.244.2.0/24", "fd00:10:244:2::/64"]));
        assert_eq!(cidrs("c")[0], "10.244.3.0/24");
        // A kubelet status PUT without spec keeps the assignment.
        let (code, _) = store.handle(
            "PUT",
            "/api/v1/nodes/b",
            br#"{"metadata":{"name":"b"},"status":{}}"#,
        );
        assert_eq!(code, 200);
        assert_eq!(cidrs("b")[0], "10.244.2.0/24");
        // A freed /24 is reused by the next new node.
        let (code, _) = store.handle("DELETE", "/api/v1/nodes/a", b"");
        assert_eq!(code, 200);
        let (code, _) = store.handle("PUT", "/api/v1/nodes/d", br#"{"metadata":{"name":"d"}}"#);
        assert_eq!(code, 201);
        assert_eq!(cidrs("d")[0], "10.244.1.0/24");
        // A requested CIDR is kept when free, replaced when another node holds it,
        // and cannot change once assigned.
        let req = |name: &str, n: u8| {
            format!(
                r#"{{"metadata":{{"name":"{name}"}},"spec":{{"podCIDR":"10.244.{n}.0/24","podCIDRs":["10.244.{n}.0/24","fd00:10:244:{n:x}::/64"]}}}}"#
            )
        };
        let (code, _) = store.handle("PUT", "/api/v1/nodes/e", req("e", 131).as_bytes());
        assert_eq!(code, 201);
        assert_eq!(cidrs("e")[0], "10.244.131.0/24");
        let (code, _) = store.handle("PUT", "/api/v1/nodes/f", req("f", 2).as_bytes());
        assert_eq!(code, 201);
        assert_eq!(cidrs("f"), json!(["10.244.4.0/24", "fd00:10:244:4::/64"]));
        let (code, _) = store.handle("PUT", "/api/v1/nodes/f", req("f", 200).as_bytes());
        assert_eq!(code, 200);
        assert_eq!(cidrs("f")[0], "10.244.4.0/24");
    }

    #[test]
    fn nodes_get_pod_cidrs_from_the_configured_cluster_cidr() {
        let mut store = Store::default();
        store.pod_network = crate::ipam::PodNetwork::parse("10.42.0.0/16,fd00:42::/56").unwrap();
        let put = |name: &str, body: &str| {
            store
                .handle("PUT", &format!("/api/v1/nodes/{name}"), body.as_bytes())
                .0
        };
        let cidrs = |name: &str| {
            let (_, body) = store.handle("GET", &format!("/api/v1/nodes/{name}"), b"");
            serde_json::from_slice::<Value>(&body).unwrap()["spec"].clone()
        };
        assert_eq!(put("a", r#"{"metadata":{"name":"a"}}"#), 201);
        assert_eq!(cidrs("a")["podCIDR"], "10.42.1.0/24");
        assert_eq!(
            cidrs("a")["podCIDRs"],
            json!(["10.42.1.0/24", "fd00:42:0:1::/64"])
        );
        // A range from another network (an old kubelet's name hash) is replaced.
        let foreign = r#"{"metadata":{"name":"b"},"spec":{"podCIDRs":["10.244.7.0/24","fd00:10:244:7::/64"]}}"#;
        assert_eq!(put("b", foreign), 201);
        assert_eq!(
            cidrs("b")["podCIDRs"],
            json!(["10.42.2.0/24", "fd00:42:0:2::/64"])
        );
        // A request inside the network keeps its index, with both ranges derived from it.
        let inside = r#"{"metadata":{"name":"c"},"spec":{"podCIDRs":["10.42.9.0/24"]}}"#;
        assert_eq!(put("c", inside), 201);
        assert_eq!(
            cidrs("c")["podCIDRs"],
            json!(["10.42.9.0/24", "fd00:42:0:9::/64"])
        );
    }

    #[test]
    fn namespaced_configmap_creates_namespace() {
        let store = Store::default();
        let body =
            br#"{"metadata":{"name":"kubeadm-config"},"data":{"ClusterConfiguration":"v1"}}"#;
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
        let (code, crds) = store.handle(
            "GET",
            "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
            b"",
        );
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
        let (code, _) = store.handle("POST", "/api/v1/namespaces/default/events", body);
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

    fn next_change(rx: &mut Receiver<Change>) -> Option<Change> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match rx.try_recv() {
                Ok(change) => return Some(change),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {
                    if std::time::Instant::now() > deadline {
                        return None;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(_) => return None,
            }
        }
    }

    #[test]
    fn watch_cap_refuses_new_watchers_instead_of_evicting_live_ones() {
        let store = Store::default();
        let mut live: Vec<_> = (0..64)
            .map(|i| {
                let owner = if i < 40 { "leaky" } else { "kubelet" };
                store.subscribe("CovCapKind", "", owner, "").unwrap()
            })
            .collect();
        let (code, body) = store.subscribe("CovCapKind", "", "leaky", "").unwrap_err();
        assert_eq!(code, 503);
        let body = String::from_utf8_lossy(&body);
        assert!(body.contains("64/64 for CovCapKind"), "{body}");
        assert!(body.contains("held by leaky×40 kubelet×24"), "{body}");
        assert_eq!(
            watch_holders(&store.watchers.lock().unwrap(), "CovCapKind", ""),
            "leaky×40 kubelet×24"
        );
        assert!(
            live.iter_mut().all(|rx| matches!(
                rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            )),
            "live watchers kept"
        );

        // A closed watcher frees its slot.
        drop(live.remove(0));
        assert!(store.subscribe("CovCapKind", "", "kubelet", "").is_ok());
    }

    #[test]
    fn watch_cap_retires_the_oldest_watch_of_a_connection_hogging_it() {
        let store = Store::default();
        let hog = "10.0.0.9:5000";
        let mut held: Vec<_> = (0..64)
            .map(|_| store.subscribe("CovHogKind", "", "admin", hog).unwrap())
            .collect();
        assert_eq!(
            watch_holders(&store.watchers.lock().unwrap(), "CovHogKind", ""),
            format!("admin@{hog}×16")
        );
        // The hog itself is capped: each new watch retired its oldest one.
        let closed = held
            .iter_mut()
            .map(|rx| rx.try_recv())
            .filter(|got| {
                matches!(
                    got,
                    Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
                )
            })
            .count();
        assert_eq!(closed, 48);

        let mut others: Vec<_> = (0..48)
            .map(|i| {
                let conn = format!("10.0.0.{i}:6000");
                store.subscribe("CovHogKind", "", "admin", &conn).unwrap()
            })
            .collect();
        // At the cap, another client's new watch retires the hog's oldest one.
        let fresh = store.subscribe("CovHogKind", "", "kubelet", "").unwrap();
        assert_eq!(
            watch_holders(&store.watchers.lock().unwrap(), "CovHogKind", "")
                .split(' ')
                .next(),
            Some(format!("admin@{hog}×15").as_str())
        );
        // Well-behaved clients are never evicted, so the next one is refused.
        let (code, _) = store
            .subscribe("CovHogKind", "", "kubelet", "")
            .unwrap_err();
        assert_eq!(code, 503);
        assert!(others
            .iter_mut()
            .chain([fresh].iter_mut())
            .all(|rx| matches!(
                rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            )));
    }

    #[test]
    fn apiservers_sharing_etcd_see_each_others_writes_once() {
        let (server, _local) = crate::etcd::ephemeral().unwrap();
        let a = Store::connect(server.addr()).unwrap();
        let b = Store::connect(server.addr()).unwrap();
        let mut rx = b.subscribe("ConfigMap", "default", "test", "").unwrap();

        let (code, _) = a.handle(
            "POST",
            "/api/v1/namespaces/default/configmaps",
            br#"{"metadata":{"name":"cm"},"data":{"k":"1"}}"#,
        );
        assert_eq!(code, 201);
        let added = next_change(&mut rx).expect("write through A reaches B's watcher");
        assert_eq!(added.action, "ADDED");
        assert_eq!(added.object["metadata"]["name"], "cm");

        let (code, _) = b.handle(
            "PUT",
            "/api/v1/namespaces/default/configmaps/cm",
            br#"{"metadata":{"name":"cm"},"data":{"k":"2"}}"#,
        );
        assert_eq!(code, 200);
        let modified = next_change(&mut rx).expect("B's own write");
        assert_eq!(modified.action, "MODIFIED");
        assert_eq!(modified.object["data"]["k"], "2");

        let (code, _) = a.handle("DELETE", "/api/v1/namespaces/default/configmaps/cm", b"");
        assert_eq!(code, 200);
        let deleted = next_change(&mut rx).expect("delete through A");
        assert_eq!(deleted.action, "DELETED");
        assert_eq!(deleted.object["data"]["k"], "2");
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert!(rx.try_recv().is_err(), "each change is delivered once");
    }

    #[test]
    fn stale_resource_version_conflicts_across_apiservers() {
        let (server, _local) = crate::etcd::ephemeral().unwrap();
        let a = Store::connect(server.addr()).unwrap();
        let b = Store::connect(server.addr()).unwrap();
        let (code, created) = a.handle(
            "POST",
            "/api/v1/namespaces/default/configmaps",
            br#"{"metadata":{"name":"cm"},"data":{"k":"1"}}"#,
        );
        assert_eq!(code, 201);
        let created: Value = serde_json::from_slice(&created).unwrap();
        let read = created["metadata"]["resourceVersion"]
            .as_str()
            .unwrap()
            .to_string();

        let (code, _) = b.handle(
            "PUT",
            "/api/v1/namespaces/default/configmaps/cm",
            format!(
                r#"{{"metadata":{{"name":"cm","resourceVersion":"{read}"}},"data":{{"k":"b"}}}}"#
            )
            .as_bytes(),
        );
        assert_eq!(code, 200);
        let (code, body) = a.handle(
            "PUT",
            "/api/v1/namespaces/default/configmaps/cm",
            format!(
                r#"{{"metadata":{{"name":"cm","resourceVersion":"{read}"}},"data":{{"k":"a"}}}}"#
            )
            .as_bytes(),
        );
        assert_eq!(code, 409, "{}", String::from_utf8_lossy(&body));
        let status: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status["reason"], "Conflict");
        let (_, body) = a.handle("GET", "/api/v1/namespaces/default/configmaps/cm", b"");
        let current: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(current["data"]["k"], "b");
    }

    #[test]
    fn recreated_object_gets_new_uid_and_update_keeps_it() {
        let store = Store::default();
        let path = "/api/v1/namespaces/default/configmaps/uid-cm";
        let body = br#"{"metadata":{"name":"uid-cm","namespace":"default"},"data":{"a":"1"}}"#;
        let uid = |resp: &[u8]| {
            serde_json::from_slice::<Value>(resp).unwrap()["metadata"]["uid"]
                .as_str()
                .unwrap()
                .to_string()
        };
        let (code, first) = store.handle("PUT", path, body);
        assert_eq!(code, 201);
        let first = uid(&first);
        let (_, updated) = store.handle(
            "PUT",
            path,
            br#"{"metadata":{"name":"uid-cm","namespace":"default"},"data":{"a":"2"}}"#,
        );
        assert_eq!(uid(&updated), first);
        store.handle("DELETE", path, b"");
        let (code, second) = store.handle("PUT", path, body);
        assert_eq!(code, 201);
        assert_ne!(uid(&second), first);

        let gen = br#"{"metadata":{"generateName":"req-","namespace":"default"}}"#;
        let names: std::collections::HashSet<String> = (0..20)
            .map(|_| {
                let (_, created) =
                    store.handle("POST", "/api/v1/namespaces/default/configmaps", gen);
                serde_json::from_slice::<Value>(&created).unwrap()["metadata"]["name"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert_eq!(
            names.len(),
            20,
            "generateName within one second must not collide"
        );
    }

    #[test]
    fn secret_string_data_normalizes_and_service_gets_cluster_ip() {
        let store = Store::default();
        let body = br#"{
            "metadata":{"name":"cov-secret-sd","namespace":"default"},
            "stringData":{"token":"plain-token","user":"bob"}
        }"#;
        let (code, created) = store.handle(
            "PUT",
            "/api/v1/namespaces/default/secrets/cov-secret-sd",
            body,
        );
        assert_eq!(code, 201);
        let created: Value = serde_json::from_slice(&created).unwrap();
        assert!(created.get("stringData").is_none());
        let token = created["data"]["token"].as_str().unwrap();
        use base64::Engine as _;
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(token)
            .unwrap();
        assert_eq!(decoded, b"plain-token");
        assert_eq!(created["type"], "Opaque");
        let (_, list) = store.handle("GET", "/api/v1/secrets", b"");
        let list: Value = serde_json::from_slice(&list).unwrap();
        assert!(list["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|s| s["type"] == "Opaque"));

        let (code, svc) = store.handle(
            "PUT",
            "/api/v1/namespaces/default/services/cov-svc-ip",
            br#"{"metadata":{"name":"cov-svc-ip","namespace":"default"},"spec":{"ports":[{"port":80}]}}"#,
        );
        assert_eq!(code, 201);
        let svc: Value = serde_json::from_slice(&svc).unwrap();
        assert!(svc["spec"]["clusterIP"]
            .as_str()
            .unwrap()
            .starts_with("10.96."));
        assert!(svc["spec"]["clusterIPs"].as_array().unwrap().len() >= 1);

        let (code, headless) = store.handle(
            "PUT",
            "/api/v1/namespaces/default/services/cov-svc-none",
            br#"{"metadata":{"name":"cov-svc-none","namespace":"default"},"spec":{"clusterIP":"None","ports":[{"port":80}]}}"#,
        );
        assert_eq!(code, 201);
        let headless: Value = serde_json::from_slice(&headless).unwrap();
        assert_eq!(headless["spec"]["clusterIP"], "None");
    }

    #[test]
    fn patch_content_types_merge_keyed_lists() {
        let store = Store::default();
        let path =
            "/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations/cov-patch-kinds";
        let config = json!({
            "metadata": {"name": "cov-patch-kinds"},
            "webhooks": [
                {"name": "a.example.com", "clientConfig": {"url": "https://a.invalid/v"},
                 "rules": [{"apiGroups": ["example.com"], "apiVersions": ["v1"],
                            "operations": ["CREATE"], "resources": ["widgets"]}]},
                {"name": "b.example.com", "clientConfig": {"url": "https://b.invalid/v"}}
            ]
        });
        let (code, _) = store.handle("PUT", path, config.to_string().as_bytes());
        assert_eq!(code, 201);
        let get = |store: &Store| -> Value {
            let (code, body) = store.handle("GET", path, b"");
            assert_eq!(code, 200);
            serde_json::from_slice(&body).unwrap()
        };

        // cert-manager's cainjector: server-side apply naming only the caBundle.
        let apply = json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingWebhookConfiguration",
            "metadata": {"name": "cov-patch-kinds"},
            "webhooks": [{"name": "a.example.com", "clientConfig": {"caBundle": "Q0E="}}]
        });
        let (code, body) = with_request_context(None, Some("application/apply-patch+yaml"), || {
            store.handle("PATCH", path, apply.to_string().as_bytes())
        });
        assert_eq!(code, 200, "{}", String::from_utf8_lossy(&body));
        let obj = get(&store);
        let hooks = obj["webhooks"].as_array().unwrap();
        assert_eq!(hooks.len(), 2);
        assert_eq!(hooks[0]["clientConfig"]["caBundle"], "Q0E=");
        assert_eq!(hooks[0]["clientConfig"]["url"], "https://a.invalid/v");
        assert_eq!(hooks[0]["rules"][0]["resources"][0], "widgets");

        // Strategic merge: `$patch: delete` removes one keyed element.
        let smp = json!({"webhooks": [{"name": "b.example.com", "$patch": "delete"}]});
        let (code, _) =
            with_request_context(None, Some("application/strategic-merge-patch+json"), || {
                store.handle("PATCH", path, smp.to_string().as_bytes())
            });
        assert_eq!(code, 200);
        let obj = get(&store);
        assert_eq!(obj["webhooks"].as_array().unwrap().len(), 1);
        assert_eq!(obj["webhooks"][0]["rules"][0]["resources"][0], "widgets");

        // JSON Patch.
        let ops = json!([{"op": "replace", "path": "/webhooks/0/clientConfig/url", "value": "https://c.invalid/v"}]);
        let (code, _) = with_request_context(None, Some("application/json-patch+json"), || {
            store.handle("PATCH", path, ops.to_string().as_bytes())
        });
        assert_eq!(code, 200);
        assert_eq!(
            get(&store)["webhooks"][0]["clientConfig"]["url"],
            "https://c.invalid/v"
        );

        // HTTPS TCP and HTTP/3 UDP share port 443; a re-apply must keep both.
        let svc_path = "/api/v1/namespaces/default/services/cov-dual-port";
        let service = json!({
            "metadata": {"name": "cov-dual-port"},
            "spec": {"ports": [
                {"name": "https", "port": 443, "protocol": "TCP", "targetPort": "https"},
                {"name": "http3", "port": 443, "protocol": "UDP", "targetPort": "http3"}
            ]}
        });
        let (code, body) = store.handle(
            "POST",
            "/api/v1/namespaces/default/services",
            service.to_string().as_bytes(),
        );
        assert_eq!(code, 201, "{}", String::from_utf8_lossy(&body));
        let reapply = json!({
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": "cov-dual-port"},
            "spec": {"ports": [
                {"name": "https", "port": 443, "protocol": "TCP", "targetPort": "https"},
                {"name": "http3", "port": 443, "protocol": "UDP", "targetPort": "http3"}
            ]}
        });
        let (code, body) =
            with_request_context(None, Some("application/strategic-merge-patch+json"), || {
                store.handle("PATCH", svc_path, reapply.to_string().as_bytes())
            });
        assert_eq!(code, 200, "{}", String::from_utf8_lossy(&body));
        let (_, body) = store.handle("GET", svc_path, b"");
        let saved: Value = serde_json::from_slice(&body).unwrap();
        let ports = saved["spec"]["ports"].as_array().unwrap();
        assert_eq!(ports.len(), 2, "{ports:?}");
        assert!(ports
            .iter()
            .any(|p| p["name"] == "https" && p["protocol"] == "TCP" && p["port"] == 443));
        assert!(ports
            .iter()
            .any(|p| p["name"] == "http3" && p["protocol"] == "UDP" && p["port"] == 443));

        let deploy_path = "/apis/apps/v1/namespaces/default/deployments/cov-dual-port";
        let deploy = json!({
            "metadata": {"name": "cov-dual-port"},
            "spec": {
                "selector": {"matchLabels": {"app": "cov-dual-port"}},
                "template": {
                    "metadata": {"labels": {"app": "cov-dual-port"}},
                    "spec": {"containers": [{"name": "ingress", "image": "ingress", "ports": [
                        {"name": "https", "containerPort": 8443, "protocol": "TCP"},
                        {"name": "http3", "containerPort": 8443, "protocol": "UDP"}
                    ]}]}
                }
            }
        });
        let (code, body) = store.handle(
            "POST",
            "/apis/apps/v1/namespaces/default/deployments",
            deploy.to_string().as_bytes(),
        );
        assert_eq!(code, 201, "{}", String::from_utf8_lossy(&body));
        let (code, body) =
            with_request_context(None, Some("application/strategic-merge-patch+json"), || {
                store.handle("PATCH", deploy_path, deploy.to_string().as_bytes())
            });
        assert_eq!(code, 200, "{}", String::from_utf8_lossy(&body));
        let (_, body) = store.handle("GET", deploy_path, b"");
        let saved: Value = serde_json::from_slice(&body).unwrap();
        let ports = saved["spec"]["template"]["spec"]["containers"][0]["ports"]
            .as_array()
            .unwrap();
        assert_eq!(ports.len(), 2, "{ports:?}");
        assert!(ports
            .iter()
            .any(|p| p["name"] == "https" && p["protocol"] == "TCP"));
        assert!(ports
            .iter()
            .any(|p| p["name"] == "http3" && p["protocol"] == "UDP"));

        // JSON merge patch still replaces lists wholesale.
        let merge = json!({"webhooks": [{"name": "d.example.com"}]});
        let (code, _) = with_request_context(None, Some("application/merge-patch+json"), || {
            store.handle("PATCH", path, merge.to_string().as_bytes())
        });
        assert_eq!(code, 200);
        assert_eq!(get(&store)["webhooks"], json!([{"name": "d.example.com"}]));

        let (code, _) = store.handle("DELETE", path, b"");
        assert_eq!(code, 200);
    }

    #[test]
    fn list_query_filters_paginate_and_patch_merges() {
        let store = Store::default();
        for (name, app) in [("cov-cm-a", "web"), ("cov-cm-b", "db"), ("cov-cm-c", "web")] {
            let body = format!(
                r#"{{"metadata":{{"name":"{name}","namespace":"default","labels":{{"app":"{app}"}}}}}}"#
            );
            let (code, _) = store.handle(
                "PUT",
                &format!("/api/v1/namespaces/default/configmaps/{name}"),
                body.as_bytes(),
            );
            assert_eq!(code, 201, "{name}");
        }

        let (code, body) = store.handle(
            "GET",
            "/api/v1/namespaces/default/configmaps?labelSelector=app%3Dweb",
            b"",
        );
        assert_eq!(code, 200);
        let list: Value = serde_json::from_slice(&body).unwrap();
        let names: Vec<_> = list["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|i| i["metadata"]["name"].as_str())
            .filter(|n| n.starts_with("cov-cm-"))
            .collect();
        assert_eq!(names.len(), 2);

        let (code, body) = store.handle(
            "GET",
            "/api/v1/namespaces/default/configmaps?fieldSelector=metadata.name%3Dcov-cm-b",
            b"",
        );
        assert_eq!(code, 200);
        let list: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(list["items"][0]["metadata"]["name"], "cov-cm-b");

        let (code, body) = store.handle(
            "GET",
            "/api/v1/namespaces/default/configmaps?labelSelector=app%3Dweb&limit=1",
            b"",
        );
        assert_eq!(code, 200);
        let list: Value = serde_json::from_slice(&body).unwrap();
        let web_items: Vec<_> = list["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|i| {
                i["metadata"]["name"]
                    .as_str()
                    .unwrap_or("")
                    .starts_with("cov-cm-")
            })
            .collect();
        assert!(web_items.len() <= 1);
        if list["metadata"].get("continue").is_some() {
            let cont = list["metadata"]["continue"].as_str().unwrap();
            let (code, _) = store.handle(
                "GET",
                &format!(
                    "/api/v1/namespaces/default/configmaps?labelSelector=app%3Dweb&limit=1&continue={cont}"
                ),
                b"",
            );
            assert_eq!(code, 200);
        }

        let (code, patched) = store.handle(
            "PATCH",
            "/api/v1/namespaces/default/configmaps/cov-cm-a",
            br#"{"metadata":{"labels":{"app":"web","tier":"front"}},"data":{"k":"v"}}"#,
        );
        assert_eq!(code, 200);
        let patched: Value = serde_json::from_slice(&patched).unwrap();
        assert_eq!(patched["metadata"]["labels"]["tier"], "front");
        assert_eq!(patched["data"]["k"], "v");

        let (code, _) = store.handle(
            "DELETE",
            "/api/v1/namespaces/default/configmaps/cov-cm-c",
            b"",
        );
        assert_eq!(code, 200);
        let (code, _) = store.handle("GET", "/api/v1/namespaces/default/configmaps/cov-cm-c", b"");
        assert_eq!(code, 404);
    }

    #[test]
    fn crd_registers_and_serves_custom_resources() {
        let store = Store::default();
        let crd = br#"{
            "apiVersion":"apiextensions.k8s.io/v1",
            "kind":"CustomResourceDefinition",
            "metadata":{"name":"covwidgets.example.com"},
            "spec":{
                "group":"example.com",
                "scope":"Namespaced",
                "names":{"plural":"covwidgets","singular":"covwidget","kind":"CovWidget"},
                "versions":[{"name":"v1","served":true,"storage":true}]
            }
        }"#;
        let (code, created) = store.handle(
            "PUT",
            "/apis/apiextensions.k8s.io/v1/customresourcedefinitions/covwidgets.example.com",
            crd,
        );
        assert_eq!(code, 201);
        let created: Value = serde_json::from_slice(&created).unwrap();
        assert!(
            created["status"]["acceptedNames"]["plural"]
                .as_str()
                .unwrap_or("")
                .contains("covwidget")
                || created["status"].is_object()
        );

        let (code, _) = store.handle("GET", "/apis/example.com/v1", b"");
        assert_eq!(code, 200);

        let (code, obj) = store.handle(
            "PUT",
            "/apis/example.com/v1/namespaces/default/covwidgets/cov-w1",
            br#"{"apiVersion":"example.com/v1","kind":"CovWidget","metadata":{"name":"cov-w1","namespace":"default"},"spec":{"size":3}}"#,
        );
        assert_eq!(code, 201, "{}", String::from_utf8_lossy(&obj));
        let (code, listed) = store.handle(
            "GET",
            "/apis/example.com/v1/namespaces/default/covwidgets",
            b"",
        );
        assert_eq!(code, 200);
        let listed: Value = serde_json::from_slice(&listed).unwrap();
        assert_eq!(listed["items"][0]["metadata"]["name"], "cov-w1");
    }

    #[test]
    fn deleting_a_namespace_removes_its_contents_then_itself() {
        let store = Store::default();
        let put = |path: &str, body: &str| store.handle("PUT", path, body.as_bytes()).0;
        assert_eq!(
            put("/api/v1/namespaces/gone", r#"{"metadata":{"name":"gone"}}"#),
            201
        );
        put(
            "/api/v1/namespaces/gone/configmaps/cfg",
            r#"{"metadata":{"name":"cfg"},"data":{"a":"b"}}"#,
        );
        put(
            "/api/v1/namespaces/gone/pods/bound",
            r#"{"metadata":{"name":"bound"},"spec":{"nodeName":"worker"}}"#,
        );
        put(
            "/api/v1/namespaces/gone/pods/pending",
            r#"{"metadata":{"name":"pending"},"spec":{}}"#,
        );
        put(
            "/api/v1/namespaces/kept/configmaps/cfg",
            r#"{"metadata":{"name":"cfg"}}"#,
        );

        let (code, body) = store.handle("DELETE", "/api/v1/namespaces/gone", b"");
        assert_eq!(code, 200);
        let ns: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(ns["status"]["phase"], "Terminating");
        assert_eq!(
            store
                .handle("GET", "/api/v1/namespaces/gone/configmaps/cfg", b"")
                .0,
            404
        );
        assert_eq!(
            store
                .handle("GET", "/api/v1/namespaces/gone/pods/pending", b"")
                .0,
            404
        );
        let (_, pod) = store.handle("GET", "/api/v1/namespaces/gone/pods/bound", b"");
        let pod: Value = serde_json::from_slice(&pod).unwrap();
        assert!(pod["metadata"]["deletionTimestamp"].is_string());
        assert_eq!(
            put(
                "/api/v1/namespaces/gone/configmaps/new",
                r#"{"metadata":{"name":"new"}}"#
            ),
            403
        );
        assert_eq!(
            store
                .handle("GET", "/api/v1/namespaces/kept/configmaps/cfg", b"")
                .0,
            200
        );

        store.finalize_namespaces();
        assert_eq!(store.handle("GET", "/api/v1/namespaces/gone", b"").0, 200);
        store.handle(
            "DELETE",
            "/api/v1/namespaces/gone/pods/bound?gracePeriodSeconds=0",
            b"",
        );
        store.finalize_namespaces();
        assert_eq!(store.handle("GET", "/api/v1/namespaces/gone", b"").0, 404);

        put(
            "/api/v1/namespaces/kube-system",
            r#"{"metadata":{"name":"kube-system"}}"#,
        );
        assert_eq!(
            store
                .handle("DELETE", "/api/v1/namespaces/kube-system", b"")
                .0,
            403
        );
    }

    #[test]
    fn updates_do_not_resurrect_deleted_objects() {
        let store = Store::default();
        let path = "/apis/batch/v1/namespaces/default/jobs/gone";
        let (code, created) =
            store.handle("PUT", path, br#"{"metadata":{"name":"gone"},"spec":{}}"#);
        assert_eq!(code, 201);
        let mut fetched: Value = serde_json::from_slice(&created).unwrap();
        assert_eq!(store.handle("DELETE", path, b"").0, 200);
        fetched["status"] = json!({"active": 1});
        let (code, _) = store.handle("PUT", path, fetched.to_string().as_bytes());
        assert_eq!(code, 404);
        assert_eq!(store.handle("GET", path, b"").0, 404);
        let (code, _) = store.handle("PUT", path, br#"{"metadata":{"name":"gone"},"spec":{}}"#);
        assert_eq!(code, 201);
    }

    #[test]
    fn custom_resources_take_their_crd_schema_defaults() {
        let store = Store::default();
        let schema = json!({"openAPIV3Schema": {"type": "object", "properties": {"spec": {
            "type": "object",
            "description": "dropped from storage",
            "properties": {
                "replicas": {"type": "integer", "default": 1},
                "scanner": {"type": "object", "properties": {
                    "serviceAccountName": {"type": "string", "default": "scanner-sa"},
                    "image": {"type": "string"}
                }},
                "ports": {"type": "array", "items": {"type": "object", "properties": {
                    "protocol": {"type": "string", "default": "TCP"}
                }}},
                "mode": {"type": "string", "default": "fast"}
            }
        }}}});
        let applied = json!({"spec": {"versions": [{"name": "v1", "schema": schema}]}});
        let crd = json!({
            "apiVersion": "apiextensions.k8s.io/v1",
            "kind": "CustomResourceDefinition",
            "metadata": {
                "name": "defwidgets.example.com",
                "annotations": {"kubectl.kubernetes.io/last-applied-configuration": applied.to_string()}
            },
            "spec": {
                "group": "example.com",
                "scope": "Namespaced",
                "names": {"plural": "defwidgets", "singular": "defwidget", "kind": "DefWidget"},
                "versions": [{"name": "v1", "served": true, "storage": true}]
            }
        });
        let (code, created) = store.handle(
            "PUT",
            "/apis/apiextensions.k8s.io/v1/customresourcedefinitions/defwidgets.example.com",
            crd.to_string().as_bytes(),
        );
        assert_eq!(code, 201, "{}", String::from_utf8_lossy(&created));
        let created: Value = serde_json::from_slice(&created).unwrap();
        let stored = &created["spec"]["versions"][0]["schema"]["openAPIV3Schema"];
        assert_eq!(
            stored["properties"]["spec"]["properties"]["scanner"]["properties"]
                ["serviceAccountName"]["default"],
            "scanner-sa"
        );
        assert!(stored["properties"]["spec"]["description"].is_null());
        assert!(
            stored["properties"]["spec"]["properties"]["scanner"]["properties"]["image"].is_null()
        );

        let (code, obj) = store.handle(
            "PUT",
            "/apis/example.com/v1/namespaces/default/defwidgets/w1",
            br#"{"apiVersion":"example.com/v1","kind":"DefWidget","metadata":{"name":"w1"},"spec":{"scanner":{},"ports":[{},{"protocol":"UDP"}],"mode":null,"replicas":3}}"#,
        );
        assert_eq!(code, 201, "{}", String::from_utf8_lossy(&obj));
        let (_, got) = store.handle(
            "GET",
            "/apis/example.com/v1/namespaces/default/defwidgets/w1",
            b"",
        );
        let got: Value = serde_json::from_slice(&got).unwrap();
        assert_eq!(got["spec"]["scanner"]["serviceAccountName"], "scanner-sa");
        assert_eq!(got["spec"]["ports"][0]["protocol"], "TCP");
        assert_eq!(got["spec"]["ports"][1]["protocol"], "UDP");
        assert_eq!(got["spec"]["mode"], "fast");
        assert_eq!(got["spec"]["replicas"], 3);
    }

    #[test]
    fn object_path_project_event_and_coalesce_helpers() {
        assert_eq!(
            object_path(&json!({
                "kind":"ConfigMap",
                "apiVersion":"v1",
                "metadata":{"name":"x","namespace":"ns"}
            }))
            .unwrap(),
            "/api/v1/namespaces/ns/configmaps/x"
        );
        assert_eq!(
            object_path(&json!({
                "kind":"Node",
                "apiVersion":"v1",
                "metadata":{"name":"n1"}
            }))
            .unwrap(),
            "/api/v1/nodes/n1"
        );
        assert!(object_path(&json!({"kind":"Bogus","metadata":{"name":"x"}})).is_err());

        let core = json!({
            "kind":"Event",
            "apiVersion":"v1",
            "metadata":{"name":"e1","namespace":"default"},
            "involvedObject":{"kind":"Pod","name":"web"},
            "message":"hello",
            "reason":"Started",
            "type":"Normal",
            "source":{"component":"kubelet","host":"n1"},
            "firstTimestamp":"2026-01-01T00:00:00Z",
            "lastTimestamp":"2026-01-01T00:00:00Z",
            "count": 2
        });
        let projected = project_event_for_api(core.clone(), "events.k8s.io/v1");
        assert_eq!(projected["apiVersion"], "events.k8s.io/v1");
        assert_eq!(projected["regarding"]["name"], "web");
        assert_eq!(projected["note"], "hello");
        assert_eq!(projected["reportingController"], "kubelet");
        assert!(projected["eventTime"]
            .as_str()
            .unwrap()
            .contains(".000000Z"));
        let back = project_event_for_api(core, "v1");
        assert_eq!(back["apiVersion"], "v1");

        assert_eq!(percent_decode("a%20b+c"), "a b c");
        assert!(matches_label_selector(
            &json!({"metadata":{"labels":{"app":"web"}}}),
            "app=web,!tier"
        ));
        assert!(!matches_label_selector(
            &json!({"metadata":{"labels":{"app":"web"}}}),
            "app!=web"
        ));
        assert!(matches_field_selector(
            &json!({"metadata":{"name":"x"},"status":{"phase":"Running"}}),
            "metadata.name=x,status.phase!=Pending"
        ));
        let watch = Selectors::from_query("watch=true&fieldSelector=metadata.name%3Dpertisk-os-1");
        assert!(!watch.is_empty());
        assert!(watch.matches(&json!({"metadata":{"name":"pertisk-os-1"}})));
        assert!(!watch.matches(&json!({"metadata":{"name":"etcd-cp-1"}})));
        assert!(Selectors::from_query("watch=true").is_empty());

        let body = coalesce_body_hash(br#"{"metadata":{"name":"x"}}"#);
        write_coalesce_mark("test-key", body, b"{}".to_vec(), 60_000);
        assert!(write_coalesce_cached_response("test-key", Some(body)).is_some());
        let changed = coalesce_body_hash(br#"{"metadata":{"name":"x"},"spec":{"nodeName":"n"}}"#);
        assert!(write_coalesce_cached_response("test-key", Some(changed)).is_none());
        let _ = write_coalesce_gc();

        let mut list = json!({
            "items":[
                {"metadata":{"name":"a","labels":{"app":"web"}}},
                {"metadata":{"name":"b","labels":{"app":"db"}}},
                {"metadata":{"name":"c","labels":{"app":"web"}}}
            ]
        });
        apply_list_query(&mut list, "labelSelector=app=web&limit=1");
        assert_eq!(list["items"].as_array().unwrap().len(), 1);
        assert!(list["metadata"]["continue"].is_string());
    }

    #[test]
    fn status_patch_merges_conditions_by_type() {
        let store = Store::default();
        let (code, _) = store.handle(
            "PUT",
            "/api/v1/nodes/cov-node-status",
            br#"{"metadata":{"name":"cov-node-status"},"status":{"conditions":[{"type":"Ready","status":"True"}]}}"#,
        );
        assert_eq!(code, 201);
        let (code, body) = store.handle(
            "PATCH",
            "/api/v1/nodes/cov-node-status/status",
            br#"{"status":{"conditions":[{"type":"NetworkUnavailable","status":"False"}],"phase":"Running"}}"#,
        );
        assert_eq!(code, 200);
        let body: Value = serde_json::from_slice(&body).unwrap();
        let types: Vec<_> = body["status"]["conditions"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|c| c["type"].as_str())
            .collect();
        assert!(types.contains(&"Ready"));
        assert!(types.contains(&"NetworkUnavailable"));
    }

    #[test]
    fn namespace_gets_active_phase_and_pod_quantities_normalize() {
        let store = Store::default();
        let (code, ns) = store.handle(
            "PUT",
            "/api/v1/namespaces/cov-ns-phase",
            br#"{"metadata":{"name":"cov-ns-phase"}}"#,
        );
        assert_eq!(code, 201);
        let ns: Value = serde_json::from_slice(&ns).unwrap();
        assert_eq!(ns["status"]["phase"], "Active");
        assert!(ns["metadata"]["creationTimestamp"].as_str().is_some());

        let (code, pod) = store.handle(
            "PUT",
            "/api/v1/namespaces/default/pods/cov-pod-qty",
            br#"{
                "metadata":{"name":"cov-pod-qty","namespace":"default"},
                "spec":{"containers":[{"name":"c","resources":{"requests":{"cpu":1,"memory":64},"limits":{"cpu":2.5}}}]}
            }"#,
        );
        assert_eq!(code, 201);
        let pod: Value = serde_json::from_slice(&pod).unwrap();
        assert_eq!(
            pod["spec"]["containers"][0]["resources"]["requests"]["cpu"],
            "1"
        );
        assert_eq!(
            pod["spec"]["containers"][0]["resources"]["limits"]["cpu"],
            "2.5"
        );
    }

    #[test]
    fn openapi_v2_is_non_empty_swagger() {
        let doc = openapi_v2();
        assert_eq!(doc["swagger"], "2.0");
        assert!(doc["info"]["version"]
            .as_str()
            .unwrap_or("")
            .contains("1.38"));
        assert!(doc["paths"].as_object().unwrap().len() > 10);
    }

    #[test]
    fn openapi_v2_protobuf_encodes_swagger_and_info() {
        let doc = openapi_v2_protobuf();
        assert_eq!(&doc[..5], b"\x0a\x032.0");
        assert_eq!(doc[5], 0x12);
        assert!(doc.windows(10).any(|w| w == b"Kubernetes"));
        assert_eq!(&doc[doc.len() - 2..], b"\x42\x00");
    }

    #[test]
    fn unknown_apis_path_returns_status_json() {
        let store = Store::default();
        let (code, body) = store.handle("GET", "/apis/not.a.group/v1/things", b"");
        assert_eq!(code, 404);
        let status: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status["kind"], "Status");
        assert_eq!(status["code"], 404);
    }

    #[test]
    fn eviction_respects_pod_disruption_budgets() {
        let store = Store::default();
        let pod = |name: &str, ready: &str| {
            let body = json!({
                "metadata": {"name": name, "namespace": "web", "labels": {"app": "ing"}},
                "spec": {"containers": [{"name": "c", "image": "busybox"}]},
            });
            let (code, _) = store.handle(
                "POST",
                "/api/v1/namespaces/web/pods",
                body.to_string().as_bytes(),
            );
            assert_eq!(code, 201);
            let status = json!({
                "metadata": {"name": name, "namespace": "web"},
                "status": {"phase": "Running", "conditions": [{"type": "Ready", "status": ready}]},
            });
            let (code, _) = store.handle(
                "PATCH",
                &format!("/api/v1/namespaces/web/pods/{name}/status"),
                status.to_string().as_bytes(),
            );
            assert_eq!(code, 200);
        };
        let evict = |name: &str| {
            store
                .handle(
                    "POST",
                    &format!("/api/v1/namespaces/web/pods/{name}/eviction"),
                    b"{}",
                )
                .0
        };
        for name in ["a", "b", "c"] {
            pod(name, "True");
        }
        let (code, _) = store.handle(
            "POST",
            "/apis/policy/v1/namespaces/web/poddisruptionbudgets",
            br#"{"metadata":{"name":"ing","namespace":"web"},"spec":{"minAvailable":2,"selector":{"matchLabels":{"app":"ing"}}}}"#,
        );
        assert_eq!(code, 201);

        assert_eq!(evict("a"), 201);
        // b and c are the last 2 healthy pods; the replacement is not Ready yet.
        pod("d", "False");
        let (code, body) = store.handle("POST", "/api/v1/namespaces/web/pods/b/eviction", b"{}");
        assert_eq!(code, 429, "{}", String::from_utf8_lossy(&body));
        let status: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status["reason"], "TooManyRequests");
        // An unready pod is not protected.
        assert_eq!(evict("d"), 201);

        pod("e", "True");
        assert_eq!(evict("b"), 201);

        // maxUnavailable counts terminating pods as unavailable.
        let (code, _) = store.handle(
            "PUT",
            "/apis/policy/v1/namespaces/web/poddisruptionbudgets/ing",
            br#"{"metadata":{"name":"ing","namespace":"web"},"spec":{"maxUnavailable":"34%","selector":{"matchLabels":{"app":"ing"}}}}"#,
        );
        assert_eq!(code, 200);
        assert_eq!(evict("c"), 429);
    }

    #[test]
    fn health_endpoints_answer_ok_with_a_reachable_store() {
        let store = Store::default();
        for path in ["/healthz", "/livez", "/readyz", "/readyz/etcd"] {
            let (code, body) = store.handle("GET", path, b"");
            assert_eq!((code, body.as_slice()), (200, &b"ok\n"[..]), "{path}");
        }
    }

    #[test]
    fn budget_counts_round_percentages_up() {
        assert_eq!(budget_count(&json!(2), 5), Some(2));
        assert_eq!(budget_count(&json!("50%"), 3), Some(2));
        assert_eq!(budget_count(&json!("34%"), 3), Some(2));
        assert_eq!(budget_count(&json!(null), 3), None);
    }

    #[test]
    fn pod_binding_and_eviction_include_resource_version() {
        let store = Store::default();
        let (code, _) = store.handle(
            "POST",
            "/api/v1/namespaces/default/pods",
            br#"{"metadata":{"name":"bind-me","namespace":"default"},"spec":{"containers":[{"name":"c","image":"busybox"}]}}"#,
        );
        assert_eq!(code, 201);
        let (code, body) = store.handle(
            "POST",
            "/api/v1/namespaces/default/pods/bind-me/binding",
            br#"{"target":{"name":"node-a"}}"#,
        );
        assert_eq!(code, 201);
        let status: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status["kind"], "Status");
        assert!(!status["metadata"]["resourceVersion"]
            .as_str()
            .unwrap_or("")
            .is_empty());
        let (code, pod) = store.handle("GET", "/api/v1/namespaces/default/pods/bind-me", b"");
        assert_eq!(code, 200);
        let pod: Value = serde_json::from_slice(&pod).unwrap();
        assert_eq!(pod["spec"]["nodeName"], "node-a");

        let (code, body) = store.handle(
            "POST",
            "/api/v1/namespaces/default/pods/bind-me/eviction",
            br#"{"deleteOptions":{"gracePeriodSeconds":5}}"#,
        );
        assert_eq!(code, 201);
        let status: Value = serde_json::from_slice(&body).unwrap();
        assert!(!status["metadata"]["resourceVersion"]
            .as_str()
            .unwrap_or("")
            .is_empty());
        let (code, pod) = store.handle("GET", "/api/v1/namespaces/default/pods/bind-me", b"");
        assert_eq!(code, 200);
        let pod: Value = serde_json::from_slice(&pod).unwrap();
        assert!(pod["metadata"]["deletionTimestamp"].as_str().is_some());
        assert_eq!(pod["metadata"]["deletionGracePeriodSeconds"], 5);

        // Shorter grace on re-delete.
        let (code, body) = store.handle(
            "DELETE",
            "/api/v1/namespaces/default/pods/bind-me?gracePeriodSeconds=1",
            b"",
        );
        assert_eq!(code, 200);
        let status: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status["kind"], "Status");
        let (code, pod) = store.handle("GET", "/api/v1/namespaces/default/pods/bind-me", b"");
        assert_eq!(code, 200);
        let pod: Value = serde_json::from_slice(&pod).unwrap();
        assert_eq!(pod["metadata"]["deletionGracePeriodSeconds"], 1);
    }

    #[test]
    fn scale_subresource_reads_and_sets_replicas() {
        let store = Store::default();
        let deploy = json!({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "web"},
            "spec": {"replicas": 2, "selector": {"matchLabels": {"app": "web"}},
                     "template": {"metadata": {"labels": {"app": "web"}}, "spec": {"containers": []}}}});
        let base = "/apis/apps/v1/namespaces/default/deployments";
        assert_eq!(
            store.handle("POST", base, deploy.to_string().as_bytes()).0,
            201
        );

        let (code, body) = store.handle("GET", &format!("{base}/web/scale"), b"");
        assert_eq!(code, 200);
        let scale: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(scale["kind"], "Scale");
        assert_eq!(scale["spec"]["replicas"], 2);
        assert_eq!(scale["status"]["selector"], "app=web");

        // What `kubectl scale --replicas=0` sends.
        let (code, body) = store.handle(
            "PATCH",
            &format!("{base}/web/scale"),
            br#"{"spec":{"replicas":0}}"#,
        );
        assert_eq!(code, 200, "{}", String::from_utf8_lossy(&body));
        let (_, body) = store.handle("GET", &format!("{base}/web"), b"");
        let stored: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(stored["spec"]["replicas"], 0);
        assert_eq!(
            stored["spec"]["selector"]["matchLabels"]["app"], "web",
            "rest of the spec kept"
        );

        assert_eq!(
            store
                .handle(
                    "PATCH",
                    &format!("{base}/web/scale"),
                    br#"{"spec":{"replicas":-1}}"#
                )
                .0,
            422
        );
        assert_eq!(
            store
                .handle("GET", "/api/v1/namespaces/default/pods/web/scale", b"")
                .0,
            404,
            "pods do not scale"
        );

        let (_, body) = store.handle("GET", "/apis/apps/v1", b"");
        assert!(
            String::from_utf8_lossy(&body).contains("deployments/scale"),
            "kubectl finds it via discovery"
        );
    }

    #[test]
    fn pod_delete_is_graceful_for_running_bound_pods() {
        let store = Store::default();
        let create = |name: &str, node: &str| {
            let pod = json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name},
                "spec": {"nodeName": node, "terminationGracePeriodSeconds": 45,
                         "containers": [{"name": "c", "image": "busybox"}]}});
            let (code, _) = store.handle(
                "POST",
                "/api/v1/namespaces/default/pods",
                pod.to_string().as_bytes(),
            );
            assert_eq!(code, 201);
        };
        let get = |name: &str| {
            store.handle(
                "GET",
                &format!("/api/v1/namespaces/default/pods/{name}"),
                b"",
            )
        };
        // What Go kubectl sends for `kubectl delete pod x`.
        let go_options =
            br#"{"kind":"DeleteOptions","apiVersion":"v1","propagationPolicy":"Background"}"#;

        create("bound", "wk-1");
        assert_eq!(
            store
                .handle(
                    "DELETE",
                    "/api/v1/namespaces/default/pods/bound",
                    go_options
                )
                .0,
            200
        );
        let (code, pod) = get("bound");
        assert_eq!(code, 200, "kept until the kubelet stops it");
        let pod: Value = serde_json::from_slice(&pod).unwrap();
        assert!(pod["metadata"]["deletionTimestamp"].is_string());
        assert_eq!(pod["metadata"]["deletionGracePeriodSeconds"], 45);

        create("forced", "wk-1");
        let force = br#"{"kind":"DeleteOptions","apiVersion":"v1","gracePeriodSeconds":0}"#;
        assert_eq!(
            store
                .handle("DELETE", "/api/v1/namespaces/default/pods/forced", force)
                .0,
            200
        );
        assert_eq!(
            get("forced").0,
            404,
            "body gracePeriodSeconds=0 deletes at once"
        );

        create("unbound", "");
        assert_eq!(
            store
                .handle(
                    "DELETE",
                    "/api/v1/namespaces/default/pods/unbound",
                    go_options
                )
                .0,
            200
        );
        assert_eq!(get("unbound").0, 404, "no kubelet to wait for");
    }

    #[test]
    fn pod_delete_grace_follows_upstream_defaults() {
        let pod = |node: &str, phase: &str| json!({"spec": {"nodeName": node}, "status": {"phase": phase}});
        assert_eq!(pod_delete_grace(&pod("wk-1", "Running"), None), 30);
        assert_eq!(pod_delete_grace(&pod("wk-1", "Running"), Some(5)), 5);
        assert_eq!(pod_delete_grace(&pod("wk-1", "Running"), Some(-1)), 0);
        assert_eq!(pod_delete_grace(&pod("wk-1", "Failed"), Some(30)), 0);
        assert_eq!(pod_delete_grace(&pod("wk-1", "Succeeded"), None), 0);
        assert_eq!(pod_delete_grace(&pod("", "Pending"), Some(30)), 0);
        assert_eq!(
            requested_grace(
                "dryRun=All&gracePeriodSeconds=7",
                br#"{"gracePeriodSeconds":1}"#
            ),
            Some(7)
        );
        assert_eq!(requested_grace("", br#"{"gracePeriodSeconds":3}"#), Some(3));
        assert_eq!(requested_grace("", b""), None);
    }

    #[test]
    fn device_taint_rule_and_workload_apis_register() {
        let store = Store::default();
        let (code, body) = store.handle("GET", "/apis/resource.k8s.io/v1", b"");
        assert_eq!(code, 200);
        let list: Value = serde_json::from_slice(&body).unwrap();
        let names: Vec<_> = list["resources"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["name"].as_str())
            .collect();
        assert!(names.contains(&"devicetaintrules"));

        let (code, _) = store.handle(
            "POST",
            "/apis/resource.k8s.io/v1/devicetaintrules",
            br#"{"metadata":{"name":"all-taint"},"spec":{"deviceSelector":{}}}"#,
        );
        assert_eq!(code, 422);

        let (code, _) = store.handle(
            "POST",
            "/apis/resource.k8s.io/v1/devicetaintrules",
            br#"{"metadata":{"name":"all-taint"},"spec":{"deviceSelector":{"all":true},"taint":{"key":"k","effect":"NoSchedule"}}}"#,
        );
        assert_eq!(code, 201);

        let (code, body) = store.handle("GET", "/apis/scheduling.k8s.io/v1", b"");
        assert_eq!(code, 200);
        let list: Value = serde_json::from_slice(&body).unwrap();
        let names: Vec<_> = list["resources"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["name"].as_str())
            .collect();
        assert!(names.contains(&"workloads"));
        assert!(names.contains(&"podgroups"));

        let (code, body) = store.handle("GET", "/apis/scheduling.k8s.io/v1beta1", b"");
        assert_eq!(code, 200);
        let list: Value = serde_json::from_slice(&body).unwrap();
        let names: Vec<_> = list["resources"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["name"].as_str())
            .collect();
        assert!(names.contains(&"compositepodgroups"));
    }
}
