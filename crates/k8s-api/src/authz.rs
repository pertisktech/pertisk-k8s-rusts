//! Request authorization.
//!
//! `kubernetes-admin`, `system:masters`, and `kubeadm:cluster-admins` may do
//! anything. The controller-manager and the scheduler get the bootstrap roles
//! from [`seed_bootstrap_roles`], which allow only what their loops use. A
//! kubelet (`system:node:<name>` in `system:nodes`) may read and change that
//! node and the pods assigned to it. Every other user needs a RoleBinding or
//! ClusterRoleBinding.

use serde_json::{json, Value};

use crate::store::Store;

const RBAC: &str = "/apis/rbac.authorization.k8s.io/v1";

/// Write the controller-manager and scheduler roles and their bindings when they are
/// missing. An existing object is left alone, so an edit by an operator survives a restart.
/// Clusters seeded before a role gained a rule get that rule appended.
pub fn seed_bootstrap_roles(store: &Store) {
    for (path, object) in bootstrap_objects() {
        if store.handle("GET", &path, b"").0 == 404 {
            store.handle("PUT", &path, object.to_string().as_bytes());
        }
    }
    ensure_upgraded_rules(store);
}

/// Seed `extension-apiserver-authentication` so aggregated API clients
/// (metrics-server, …) can load request-header / client CA material.
/// Existing ConfigMap is left alone.
pub fn seed_extension_apiserver_authentication(store: &Store, client_ca_pem: &str) {
    let path = "/api/v1/namespaces/kube-system/configmaps/extension-apiserver-authentication";
    if store.handle("GET", path, b"").0 != 404 {
        return;
    }
    if client_ca_pem.trim().is_empty() {
        return;
    }
    let object = json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {
            "name": "extension-apiserver-authentication",
            "namespace": "kube-system"
        },
        "data": {
            "client-ca-file": client_ca_pem,
            "requestheader-client-ca-file": client_ca_pem,
            "requestheader-allowed-names": "[]",
            "requestheader-extra-headers-prefix": "[\"X-Remote-Extra-\"]",
            "requestheader-group-headers": "[\"X-Remote-Group\"]",
            "requestheader-username-headers": "[\"X-Remote-User\"]"
        }
    });
    store.handle("PUT", path, object.to_string().as_bytes());
}

fn bootstrap_objects() -> Vec<(String, Value)> {
    let mut objects = Vec::new();
    objects.extend(bootstrap_role(
        "system:kube-controller-manager",
        json!([
            {"apiGroups": ["apps"], "resources": ["deployments", "daemonsets", "statefulsets"], "verbs": ["get", "list", "watch", "update"]},
            {"apiGroups": ["batch"], "resources": ["jobs", "cronjobs"], "verbs": ["get", "list", "watch", "update"]},
            {"apiGroups": ["batch"], "resources": ["jobs"], "verbs": ["create", "delete"]},
            {"apiGroups": ["autoscaling"], "resources": ["horizontalpodautoscalers"], "verbs": ["get", "list", "watch", "update"]},
            {"apiGroups": ["metrics.k8s.io"], "resources": ["pods"], "verbs": ["get", "list"]},
            {"apiGroups": ["apps"], "resources": ["replicasets"], "verbs": ["get", "update"]},
            {"apiGroups": [""], "resources": ["namespaces"], "verbs": ["get", "list", "watch"]},
            {"apiGroups": [""], "resources": ["configmaps"], "verbs": ["get", "list", "watch", "create", "update"]},
            {"apiGroups": [""], "resources": ["pods"], "verbs": ["get", "list", "watch", "create", "update", "delete"]},
            {"apiGroups": [""], "resources": ["services", "nodes"], "verbs": ["get", "list", "watch"]},
            {"apiGroups": [""], "resources": ["endpoints", "events", "persistentvolumes", "persistentvolumeclaims"], "verbs": ["get", "list", "watch", "create", "update"]},
            {"apiGroups": ["discovery.k8s.io"], "resources": ["endpointslices"], "verbs": ["get", "list", "watch", "create", "update", "delete"]},
            {"apiGroups": ["coordination.k8s.io"], "resources": ["leases"], "verbs": ["get", "create", "update"]},
        ]),
    ));
    objects.extend(bootstrap_role(
        "system:kube-scheduler",
        json!([
            {"apiGroups": [""], "resources": ["pods"], "verbs": ["get", "list", "watch", "update"]},
            {"apiGroups": [""], "resources": ["nodes"], "verbs": ["get", "list", "watch"]},
            {"apiGroups": [""], "resources": ["events"], "verbs": ["create", "update"]},
            {"apiGroups": ["coordination.k8s.io"], "resources": ["leases"], "verbs": ["get", "create", "update"]},
        ]),
    ));
    // Used by aggregated API servers (metrics-server, …) to delegate authn/authz.
    objects.extend(bootstrap_role(
        "system:auth-delegator",
        json!([
            {"apiGroups": ["authentication.k8s.io"], "resources": ["tokenreviews"], "verbs": ["create"]},
            {"apiGroups": ["authorization.k8s.io"], "resources": ["subjectaccessreviews"], "verbs": ["create"]},
        ]),
    ));
    // Drop the default User binding — callers bind ServiceAccounts explicitly.
    objects.retain(|(path, _)| path != &format!("{RBAC}/clusterrolebindings/system:auth-delegator"));
    // Upstream bootstrap Role that aggregated API servers bind (RoleBinding
    // `<name>-auth-reader`) to read the request-header CA ConfigMap.
    objects.push((
        format!("{RBAC}/namespaces/kube-system/roles/extension-apiserver-authentication-reader"),
        json!({
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "Role",
            "metadata": {"name": "extension-apiserver-authentication-reader", "namespace": "kube-system"},
            "rules": [{
                "apiGroups": [""],
                "resources": ["configmaps"],
                "resourceNames": ["extension-apiserver-authentication"],
                "verbs": ["get", "list", "watch"]
            }]
        }),
    ));
    objects
}

fn ensure_upgraded_rules(store: &Store) {
    ensure_rule(
        store,
        "system:kube-scheduler",
        json!({"apiGroups": ["coordination.k8s.io"], "resources": ["leases"], "verbs": ["get", "create", "update"]}),
    );
    ensure_rule(
        store,
        "system:kube-controller-manager",
        json!({"apiGroups": ["batch"], "resources": ["jobs"], "verbs": ["create", "delete"]}),
    );
    ensure_rule(
        store,
        "system:kube-controller-manager",
        json!({"apiGroups": ["autoscaling"], "resources": ["horizontalpodautoscalers"], "verbs": ["get", "list", "watch", "update"]}),
    );
    ensure_rule(
        store,
        "system:kube-controller-manager",
        json!({"apiGroups": ["metrics.k8s.io"], "resources": ["pods"], "verbs": ["get", "list"]}),
    );
    ensure_rule(
        store,
        "system:kube-controller-manager",
        json!({"apiGroups": ["apps"], "resources": ["replicasets"], "verbs": ["get", "update"]}),
    );
    ensure_rule(
        store,
        "system:kube-controller-manager",
        json!({"apiGroups": [""], "resources": ["namespaces"], "verbs": ["get", "list", "watch"]}),
    );
    ensure_rule(
        store,
        "system:kube-controller-manager",
        json!({"apiGroups": [""], "resources": ["configmaps"], "verbs": ["get", "list", "watch", "create", "update"]}),
    );
}

/// Append `rule` to a seeded ClusterRole unless its verbs are already granted.
fn ensure_rule(store: &Store, role_name: &str, rule: Value) {
    let path = format!("{RBAC}/clusterroles/{role_name}");
    let (code, body) = store.handle("GET", &path, b"");
    if code != 200 {
        return;
    }
    let Ok(mut role) = serde_json::from_slice::<Value>(&body) else {
        return;
    };
    let Some(rules) = role.get_mut("rules").and_then(Value::as_array_mut) else {
        return;
    };
    let strings = |value: &Value| -> Vec<String> {
        value.as_array().into_iter().flatten().filter_map(|v| v.as_str().map(str::to_string)).collect()
    };
    let covered = strings(&rule["resources"]).iter().all(|resource| {
        strings(&rule["verbs"]).iter().all(|verb| {
            rules.iter().any(|existing| {
                let has = |key: &str, want: &str| strings(&existing[key]).iter().any(|v| v == want || v == "*");
                strings(&rule["apiGroups"]).iter().all(|group| has("apiGroups", group))
                    && has("resources", resource)
                    && has("verbs", verb)
            })
        })
    });
    if covered {
        return;
    }
    rules.push(rule);
    store.handle("PUT", &path, role.to_string().as_bytes());
}

fn bootstrap_role(name: &str, rules: Value) -> Vec<(String, Value)> {
    vec![
        (
            format!("{RBAC}/clusterroles/{name}"),
            json!({
                "apiVersion": "rbac.authorization.k8s.io/v1",
                "kind": "ClusterRole",
                "metadata": {"name": name},
                "rules": rules
            }),
        ),
        (
            format!("{RBAC}/clusterrolebindings/{name}"),
            json!({
                "apiVersion": "rbac.authorization.k8s.io/v1",
                "kind": "ClusterRoleBinding",
                "metadata": {"name": name},
                "subjects": [{"kind": "User", "name": name}],
                "roleRef": {"kind": "ClusterRole", "name": name}
            }),
        ),
    ]
}

struct Attrs {
    verb: String,
    group: String,
    resource: String,
    namespace: String,
    name: String,
}

pub fn authorize(
    store: &Store,
    username: &str,
    groups: &[String],
    method: &str,
    path: &str,
    query: &str,
    body: &[u8],
) -> Result<(), Vec<u8>> {
    if allowed(store, username, groups, method, path, query, body) {
        Ok(())
    } else {
        let verb = attributes(method, path, query)
            .map(|attrs| format!("{} {}", attrs.verb, attrs.resource))
            .unwrap_or_else(|| method.to_string());
        Err(forbidden(format!(
            "forbidden: User \"{username}\" cannot {verb}"
        )))
    }
}

fn allowed(
    store: &Store,
    username: &str,
    groups: &[String],
    method: &str,
    path: &str,
    query: &str,
    body: &[u8],
) -> bool {
    if non_resource(path) || cluster_admin(username, groups) {
        return true;
    }
    let Some(attrs) = attributes(method, path, query) else {
        return false;
    };
    if let Some(node) = node_identity(username, groups) {
        if node_builtin(store, node, &attrs, path, body) {
            return true;
        }
    }
    bindings_allow(store, username, groups, &attrs)
}

/// Node name from a kubelet certificate, `system:node:<name>` in `system:nodes`.
pub fn node_identity<'a>(username: &'a str, groups: &[String]) -> Option<&'a str> {
    if !groups.iter().any(|group| group == "system:nodes") {
        return None;
    }
    username
        .strip_prefix("system:node:")
        .filter(|name| !name.is_empty())
}

/// Drop pods and nodes that are not this kubelet's from a list response.
pub fn limit_node_view(bytes: &[u8], node: &str) -> Vec<u8> {
    let Ok(mut value) = serde_json::from_slice::<Value>(bytes) else {
        return bytes.to_vec();
    };
    let Some(items) = value.get_mut("items").and_then(|item| item.as_array_mut()) else {
        return bytes.to_vec();
    };
    items.retain(|object| node_sees(object, node));
    serde_json::to_vec(&value).unwrap_or_else(|_| bytes.to_vec())
}

pub fn node_sees(object: &Value, node: &str) -> bool {
    match object["kind"].as_str() {
        Some("Node") => object["metadata"]["name"].as_str() == Some(node),
        Some("Pod") => object["spec"]["nodeName"].as_str() == Some(node),
        _ => true,
    }
}

fn node_builtin(store: &Store, node: &str, attrs: &Attrs, path: &str, body: &[u8]) -> bool {
    match (attrs.group.as_str(), attrs.resource.as_str(), attrs.verb.as_str()) {
        ("", "nodes", "list" | "watch") => true,
        ("", "nodes", "get" | "update" | "patch" | "delete") => attrs.name == node,
        ("", "pods", "list" | "watch") => true,
        ("", "pods", "get") => pod_visible(store, path, node),
        ("", "pods", "update" | "patch" | "create") => pod_write(store, path, body, node),
        ("", "pods", "delete") => pod_bound(store, path, node),
        ("", "secrets" | "configmaps", "get") => {
            node_uses(store, node, &attrs.namespace, &attrs.resource, &attrs.name)
        }
        ("", "serviceaccounts/token", "create") => {
            node_uses(store, node, &attrs.namespace, "serviceaccounts", &attrs.name)
        }
        // Volume plugin: resolve PVC → PV for pods scheduled here.
        ("", "persistentvolumeclaims", "get") => {
            node_uses_pvc(store, node, &attrs.namespace, &attrs.name)
        }
        ("", "persistentvolumes", "get") => node_uses_pv(store, node, &attrs.name),
        ("", "events", "create" | "update" | "patch") => true,
        // Kubelet authn/authz of its own HTTPS endpoints (upstream `system:node`).
        ("authentication.k8s.io", "tokenreviews", "create") => true,
        ("authorization.k8s.io", "subjectaccessreviews", "create") => true,
        _ => false,
    }
}

/// Kubelet may read a PVC when a pod on this node mounts that claim.
fn node_uses_pvc(store: &Store, node: &str, namespace: &str, name: &str) -> bool {
    if namespace.is_empty() || name.is_empty() {
        return false;
    }
    let (status, body) = store.handle("GET", &format!("/api/v1/namespaces/{namespace}/pods"), b"");
    if status != 200 {
        return false;
    }
    let Ok(list) = serde_json::from_slice::<Value>(&body) else {
        return false;
    };
    list["items"].as_array().is_some_and(|pods| {
        pods.iter().any(|pod| {
            pod["spec"]["nodeName"].as_str() == Some(node)
                && pod["spec"]["volumes"].as_array().is_some_and(|volumes| {
                    volumes.iter().any(|volume| {
                        volume["persistentVolumeClaim"]["claimName"].as_str() == Some(name)
                    })
                })
        })
    })
}

/// Kubelet may read a PV when a pod on this node mounts a PVC bound to it.
fn node_uses_pv(store: &Store, node: &str, pv_name: &str) -> bool {
    if pv_name.is_empty() {
        return false;
    }
    let (status, body) = store.handle("GET", "/api/v1/pods", b"");
    if status != 200 {
        return false;
    }
    let Ok(list) = serde_json::from_slice::<Value>(&body) else {
        return false;
    };
    let Some(pods) = list["items"].as_array() else {
        return false;
    };
    for pod in pods {
        if pod["spec"]["nodeName"].as_str() != Some(node) {
            continue;
        }
        let ns = pod["metadata"]["namespace"].as_str().unwrap_or("default");
        let Some(volumes) = pod["spec"]["volumes"].as_array() else {
            continue;
        };
        for volume in volumes {
            let Some(claim) = volume["persistentVolumeClaim"]["claimName"].as_str() else {
                continue;
            };
            let path = format!("/api/v1/namespaces/{ns}/persistentvolumeclaims/{claim}");
            let (st, pvc_body) = store.handle("GET", &path, b"");
            if st != 200 {
                continue;
            }
            if let Ok(pvc) = serde_json::from_slice::<Value>(&pvc_body) {
                if pvc["spec"]["volumeName"].as_str() == Some(pv_name) {
                    return true;
                }
            }
        }
    }
    false
}

/// A kubelet may read a secret or configmap only when a pod on its node names it.
fn node_uses(store: &Store, node: &str, namespace: &str, resource: &str, name: &str) -> bool {
    if namespace.is_empty() || name.is_empty() {
        return false;
    }
    let (status, body) = store.handle("GET", &format!("/api/v1/namespaces/{namespace}/pods"), b"");
    if status != 200 {
        return false;
    }
    let Ok(list) = serde_json::from_slice::<Value>(&body) else {
        return false;
    };
    list["items"].as_array().is_some_and(|pods| {
        pods.iter().any(|pod| {
            pod["spec"]["nodeName"].as_str() == Some(node) && pod_references(pod, resource, name)
        })
    })
}

/// Whether a pod runs as this ServiceAccount, or names this secret or configmap
/// in a volume, an env var, an envFrom source, or an imagePullSecrets entry.
fn pod_references(pod: &Value, resource: &str, name: &str) -> bool {
    let spec = &pod["spec"];
    if resource == "serviceaccounts" {
        let account = spec["serviceAccountName"]
            .as_str()
            .or_else(|| spec["serviceAccount"].as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("default");
        return account == name;
    }
    let secret = resource == "secrets";
    let volume_hit = spec["volumes"].as_array().is_some_and(|volumes| {
        volumes.iter().any(|volume| {
            let projected = volume["projected"]["sources"].as_array().into_iter().flatten();
            if secret {
                volume["secret"]["secretName"].as_str() == Some(name)
                    || projected.into_iter().any(|source| source["secret"]["name"].as_str() == Some(name))
            } else {
                volume["configMap"]["name"].as_str() == Some(name)
                    || projected.into_iter().any(|source| source["configMap"]["name"].as_str() == Some(name))
            }
        })
    });
    if volume_hit {
        return true;
    }
    if secret && spec["imagePullSecrets"].as_array().is_some_and(|secrets| {
        secrets.iter().any(|secret| secret["name"].as_str() == Some(name))
    }) {
        return true;
    }
    let (key_ref, from_ref) = if secret {
        ("secretKeyRef", "secretRef")
    } else {
        ("configMapKeyRef", "configMapRef")
    };
    ["containers", "initContainers"]
        .iter()
        .filter_map(|key| spec[*key].as_array())
        .flatten()
        .any(|container| {
            container["envFrom"].as_array().is_some_and(|sources| {
                sources.iter().any(|source| source[from_ref]["name"].as_str() == Some(name))
            }) || container["env"].as_array().is_some_and(|vars| {
                vars.iter().any(|var| var["valueFrom"][key_ref]["name"].as_str() == Some(name))
            })
        })
}

fn pod_visible(store: &Store, path: &str, node: &str) -> bool {
    let (status, body) = store.handle("GET", path, b"");
    if status == 404 {
        return true;
    }
    status == 200 && pod_assigned(&body, node)
}

fn pod_write(store: &Store, path: &str, body: &[u8], node: &str) -> bool {
    if !pod_assigned(body, node) {
        return false;
    }
    let (status, existing) = store.handle("GET", path, b"");
    if status == 404 {
        return true;
    }
    status == 200 && pod_assigned(&existing, node)
}

fn pod_bound(store: &Store, path: &str, node: &str) -> bool {
    let (status, body) = store.handle("GET", path, b"");
    status == 200 && pod_assigned(&body, node)
}

fn pod_assigned(body: &[u8], node: &str) -> bool {
    serde_json::from_slice::<Value>(body)
        .ok()
        .is_some_and(|pod| pod["spec"]["nodeName"].as_str() == Some(node))
}

fn non_resource(path: &str) -> bool {
    // Upstream grants these to system:authenticated via system:discovery /
    // system:public-info-viewer. Treat them as non-resource so any
    // authenticated principal (including ServiceAccounts) can reach them.
    // Clients (csharp k8s client) often request `/version/` with a trailing slash.
    let path = path.trim_end_matches('/');
    let path = if path.is_empty() { "/" } else { path };
    if matches!(
        path,
        "/healthz"
            | "/readyz"
            | "/livez"
            | "/version"
            | "/api"
            | "/api/v1"
            | "/apis"
            | "/openapi/v2"
            | "/openapi/v3"
    ) || path.starts_with("/openapi/v3/")
    {
        return true;
    }
    // Group/version discovery only: /apis/apps or /apis/apps/v1 — not /apis/apps/v1/deployments.
    if let Some(rest) = path.strip_prefix("/apis/") {
        let segments = rest.split('/').filter(|s| !s.is_empty()).count();
        return matches!(segments, 1 | 2);
    }
    false
}

fn cluster_admin(username: &str, groups: &[String]) -> bool {
    matches!(username, "kubernetes-admin" | "kube-apiserver-kubelet-client")
        || groups
        .iter()
        .any(|group| matches!(group.as_str(), "system:masters" | "kubeadm:cluster-admins"))
}

fn bindings_allow(store: &Store, username: &str, groups: &[String], attrs: &Attrs) -> bool {
    if list_allows(
        store,
        "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings",
        username,
        groups,
        attrs,
        None,
    ) {
        return true;
    }
    // RoleBindings are namespaced; list under the request namespace (cluster-scoped
    // /rolebindings is empty for namespaced resources in this store).
    if attrs.namespace.is_empty() {
        return false;
    }
    list_allows(
        store,
        &format!(
            "/apis/rbac.authorization.k8s.io/v1/namespaces/{}/rolebindings",
            attrs.namespace
        ),
        username,
        groups,
        attrs,
        Some(attrs.namespace.as_str()),
    )
}

/// Bumped by the store's fan-out whenever a Role, ClusterRole, RoleBinding or
/// ClusterRoleBinding changes on any apiserver, so the cache below drops at once.
static RBAC_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(crate) fn note_rbac_change(object: &Value) {
    if matches!(
        object["kind"].as_str(),
        Some("Role" | "ClusterRole" | "RoleBinding" | "ClusterRoleBinding")
    ) {
        RBAC_GENERATION.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// RBAC object (or list) at `path`, parsed. Every authorized request read the
/// ClusterRoleBinding list and each bound role straight from etcd: ~1300 etcd
/// Range/s on mk-lab-p8 for ~10 req/s. Cached per store until any RBAC object
/// changes, with a TTL as a backstop.
fn rbac_get(store: &Store, path: &str) -> Option<std::sync::Arc<Value>> {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex, OnceLock};
    use std::time::{Duration, Instant};
    type Entry = (Instant, u64, Option<Arc<Value>>);
    static CACHE: OnceLock<Mutex<HashMap<(usize, String), Entry>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let generation = RBAC_GENERATION.load(std::sync::atomic::Ordering::SeqCst);
    let key = (store as *const Store as usize, path.to_string());
    if let Some((at, seen, value)) = cache.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
        if *seen == generation && at.elapsed() < Duration::from_secs(30) {
            return value.clone();
        }
    }
    let (status, body) = store.handle("GET", path, b"");
    let value = (status == 200)
        .then(|| serde_json::from_slice::<Value>(&body).ok())
        .flatten()
        .map(Arc::new);
    let mut guard = cache.lock().unwrap_or_else(|e| e.into_inner());
    if guard.len() > 4096 {
        guard.clear();
    }
    guard.insert(key, (Instant::now(), generation, value.clone()));
    value
}

fn list_allows(
    store: &Store,
    path: &str,
    username: &str,
    groups: &[String],
    attrs: &Attrs,
    only_namespace: Option<&str>,
) -> bool {
    let Some(list) = rbac_get(store, path) else {
        return false;
    };
    let Some(items) = list["items"].as_array() else {
        return false;
    };
    items.iter().any(|binding| {
        if let Some(namespace) = only_namespace {
            if namespace.is_empty() || binding["metadata"]["namespace"].as_str() != Some(namespace) {
                return false;
            }
        }
        let subjects = binding["subjects"].as_array();
        let Some(subjects) = subjects else {
            return false;
        };
        if !subjects
            .iter()
            .any(|subject| subject_matches(subject, username, groups))
        {
            return false;
        }
        let binding_namespace = binding["metadata"]["namespace"].as_str().unwrap_or("");
        role_allows(store, &binding["roleRef"], binding_namespace, attrs)
    })
}

fn subject_matches(subject: &Value, username: &str, groups: &[String]) -> bool {
    let name = subject["name"].as_str().unwrap_or("");
    match subject["kind"].as_str() {
        Some("User") => name == username,
        Some("Group") => groups.iter().any(|group| group == name),
        Some("ServiceAccount") => {
            let namespace = subject["namespace"].as_str().unwrap_or("default");
            username == format!("system:serviceaccount:{namespace}:{name}")
        }
        _ => false,
    }
}

fn role_allows(store: &Store, role_ref: &Value, binding_namespace: &str, attrs: &Attrs) -> bool {
    let name = role_ref["name"].as_str().unwrap_or("");
    if name.is_empty() {
        return false;
    }
    let path = match role_ref["kind"].as_str() {
        Some("ClusterRole") => {
            format!("/apis/rbac.authorization.k8s.io/v1/clusterroles/{name}")
        }
        Some("Role") if !binding_namespace.is_empty() => {
            format!("/apis/rbac.authorization.k8s.io/v1/namespaces/{binding_namespace}/roles/{name}")
        }
        _ => return false,
    };
    let Some(role) = rbac_get(store, &path) else {
        return false;
    };
    role["rules"].as_array().is_some_and(|rules| {
        rules.iter().any(|rule| rule_matches(rule, attrs))
    })
}

fn rule_matches(rule: &Value, attrs: &Attrs) -> bool {
    covers(rule["verbs"].as_array(), &attrs.verb)
        && covers(rule["resources"].as_array(), &attrs.resource)
        && covers(rule["apiGroups"].as_array(), &attrs.group)
        && names_cover(rule["resourceNames"].as_array(), &attrs.name)
}

/// An empty or absent `resourceNames` allows every name; otherwise the request
/// must target one of them exactly (no wildcards, never a collection).
fn names_cover(names: Option<&Vec<Value>>, want: &str) -> bool {
    match names {
        None => true,
        Some(names) if names.is_empty() => true,
        Some(names) => !want.is_empty() && names.iter().any(|name| name.as_str() == Some(want)),
    }
}

fn covers(values: Option<&Vec<Value>>, want: &str) -> bool {
    let Some(values) = values else {
        return false;
    };
    values.iter().any(|value| {
        let text = value.as_str().unwrap_or("");
        text == "*" || text == want || resource_wildcard(text, want)
    })
}

fn resource_wildcard(pattern: &str, resource: &str) -> bool {
    pattern
        .strip_suffix("/*")
        .is_some_and(|prefix| resource == prefix || resource.starts_with(&format!("{prefix}/")))
}

fn attributes(method: &str, path: &str, query: &str) -> Option<Attrs> {
    let parts: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    let (group, rest) = match parts.as_slice() {
        ["api", "v1", rest @ ..] => ("", rest),
        ["apis", group, _version, rest @ ..] => (*group, rest),
        _ => return None,
    };
    let (namespace, resource, collection, name) = match rest {
        ["namespaces", namespace, plural] => (*namespace, (*plural).to_string(), true, ""),
        ["namespaces", namespace, plural, name] => (*namespace, (*plural).to_string(), false, *name),
        ["namespaces", namespace, plural, name, sub] => {
            (*namespace, format!("{plural}/{sub}"), false, *name)
        }
        [plural] => ("", (*plural).to_string(), true, ""),
        [plural, name] => ("", (*plural).to_string(), false, *name),
        // Cluster-scoped subresources: /api/v1/nodes/x/status, /apis/cilium.io/v2/ciliumnodes/x/status
        [plural, name, sub] => ("", format!("{plural}/{sub}"), false, *name),
        _ => return None,
    };
    let verb = verb(method, collection, query);
    // Like upstream, a list/watch pinned to one object by
    // `fieldSelector=metadata.name=<n>` is checked against `resourceNames`.
    let name = match (collection, verb) {
        (true, "list" | "watch") => field_selector_name(query).unwrap_or_default(),
        _ => name.to_string(),
    };
    Some(Attrs {
        verb: verb.to_string(),
        group: group.to_string(),
        resource,
        namespace: namespace.to_string(),
        name,
    })
}

fn field_selector_name(query: &str) -> Option<String> {
    let selector = query
        .split('&')
        .find_map(|pair| pair.strip_prefix("fieldSelector="))
        .map(crate::store::percent_decode)?;
    selector.split(',').find_map(|req| {
        let value = req
            .trim()
            .strip_prefix("metadata.name==")
            .or_else(|| req.trim().strip_prefix("metadata.name="))?;
        (!value.is_empty()).then(|| value.to_string())
    })
}

fn verb(method: &str, collection: bool, query: &str) -> &'static str {
    if method == "GET" && query.split('&').any(|pair| pair == "watch=1" || pair.starts_with("watch=")) {
        return "watch";
    }
    match (method, collection) {
        ("GET", true) => "list",
        ("GET", false) => "get",
        ("POST", _) => "create",
        ("PUT", _) => "update",
        ("PATCH", _) => "patch",
        ("DELETE", _) => "delete",
        _ => "unknown",
    }
}

/// RBAC decision for a (Self)SubjectAccessReview's `resourceAttributes`. Any
/// verb works, including ones no request maps to (`impersonate`, `bind`, …).
pub fn review_allows(store: &Store, username: &str, groups: &[String], attributes: &Value) -> bool {
    let text = |key: &str| attributes[key].as_str().unwrap_or("").to_string();
    let mut resource = text("resource");
    let subresource = text("subresource");
    if !subresource.is_empty() {
        resource = format!("{resource}/{subresource}");
    }
    let attrs = Attrs {
        verb: text("verb"),
        group: text("group"),
        resource,
        namespace: text("namespace"),
        name: text("name"),
    };
    cluster_admin(username, groups) || bindings_allow(store, username, groups, &attrs)
}

/// What an `Impersonate-*` request asks for. `extra` headers are not supported.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Impersonation {
    pub user: Option<String>,
    pub groups: Vec<String>,
    pub uid: Option<String>,
}

impl Impersonation {
    pub fn from_headers<'a>(headers: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        let mut out = Self::default();
        for (key, value) in headers {
            let value = value.trim();
            if key.eq_ignore_ascii_case("impersonate-user") {
                out.user = Some(value.to_string());
            } else if key.eq_ignore_ascii_case("impersonate-group") {
                out.groups.push(value.to_string());
            } else if key.eq_ignore_ascii_case("impersonate-uid") {
                out.uid = Some(value.to_string());
            }
        }
        out
    }

    pub fn requested(&self) -> bool {
        self.user.is_some() || !self.groups.is_empty() || self.uid.is_some()
    }
}

/// Checks `impersonate` on every requested user, service account, group and
/// uid, and returns the identity to act as. `Err` is (HTTP status, Status body).
pub fn impersonate(
    store: &Store,
    username: &str,
    groups: &[String],
    request: &Impersonation,
) -> Result<(String, Vec<String>), (u16, Vec<u8>)> {
    let Some(target) = request.user.as_deref().filter(|user| !user.is_empty()) else {
        let mut body = forbidden("impersonating groups or a uid requires impersonating a user".into());
        if let Ok(mut status) = serde_json::from_slice::<Value>(&body) {
            status["reason"] = json!("BadRequest");
            status["code"] = json!(400);
            body = serde_json::to_vec(&status).unwrap_or(body);
        }
        return Err((400, body));
    };
    let service_account = target
        .strip_prefix("system:serviceaccount:")
        .and_then(|rest| rest.split_once(':'));
    let mut checks: Vec<(&str, &str, &str, &str)> = Vec::new();
    match service_account {
        Some((namespace, name)) => checks.push(("", "serviceaccounts", namespace, name)),
        None => checks.push(("", "users", "", target)),
    }
    for group in &request.groups {
        checks.push(("", "groups", "", group));
    }
    if let Some(uid) = &request.uid {
        checks.push(("authentication.k8s.io", "uids", "", uid));
    }
    for (group, resource, namespace, name) in checks {
        let attrs = Attrs {
            verb: "impersonate".into(),
            group: group.into(),
            resource: resource.into(),
            namespace: namespace.into(),
            name: name.into(),
        };
        if !cluster_admin(username, groups) && !bindings_allow(store, username, groups, &attrs) {
            let what = if namespace.is_empty() {
                format!("{resource} \"{name}\"")
            } else {
                format!("{resource} \"{name}\" in namespace \"{namespace}\"")
            };
            return Err((403, forbidden(format!("forbidden: User \"{username}\" cannot impersonate {what}"))));
        }
    }
    let mut as_groups = request.groups.clone();
    if let Some((namespace, _)) = service_account {
        if as_groups.is_empty() {
            as_groups.push("system:serviceaccounts".into());
            as_groups.push(format!("system:serviceaccounts:{namespace}"));
        }
    }
    let implicit = if target == "system:anonymous" {
        "system:unauthenticated"
    } else {
        "system:authenticated"
    };
    if !as_groups.iter().any(|group| group == implicit) {
        as_groups.push(implicit.into());
    }
    Ok((target.to_string(), as_groups))
}

fn forbidden(message: String) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "kind": "Status",
        "apiVersion": "v1",
        "status": "Failure",
        "reason": "Forbidden",
        "message": message,
        "code": 403
    }))
    .unwrap_or_else(|_| b"{}".to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(status: &[u8]) -> String {
        serde_json::from_slice::<Value>(status).unwrap()["message"].as_str().unwrap().to_string()
    }

    #[test]
    fn impersonation_needs_the_impersonate_verb_on_each_target() {
        let store = Store::default();
        let headers = [("Impersonate-User", "alice"), ("impersonate-group", "dev")];
        let request = Impersonation::from_headers(headers);
        assert_eq!(request.user.as_deref(), Some("alice"));
        assert_eq!(request.groups, ["dev"]);

        let admin = vec!["system:masters".to_string()];
        let (user, groups) = impersonate(&store, "kubernetes-admin", &admin, &request).unwrap();
        assert_eq!(user, "alice");
        assert_eq!(groups, ["dev", "system:authenticated"]);

        let bob = vec!["system:authenticated".to_string()];
        let (status, body) = impersonate(&store, "bob", &bob, &request).unwrap_err();
        assert_eq!(status, 403);
        assert_eq!(message(&body), "forbidden: User \"bob\" cannot impersonate users \"alice\"");

        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/impersonate-alice",
            br#"{"metadata":{"name":"impersonate-alice"},"rules":[{"apiGroups":[""],"resources":["users"],"resourceNames":["alice"],"verbs":["impersonate"]}]}"#,
        );
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/bob-impersonates-alice",
            br#"{"metadata":{"name":"bob-impersonates-alice"},"subjects":[{"kind":"User","name":"bob"}],"roleRef":{"kind":"ClusterRole","name":"impersonate-alice"}}"#,
        );
        let only_alice = Impersonation { user: Some("alice".into()), ..Default::default() };
        assert_eq!(
            impersonate(&store, "bob", &bob, &only_alice).unwrap(),
            ("alice".to_string(), vec!["system:authenticated".to_string()])
        );
        let (status, body) = impersonate(&store, "bob", &bob, &request).unwrap_err();
        assert_eq!(status, 403);
        assert_eq!(message(&body), "forbidden: User \"bob\" cannot impersonate groups \"dev\"");
        let carol = Impersonation { user: Some("carol".into()), ..Default::default() };
        assert_eq!(impersonate(&store, "bob", &bob, &carol).unwrap_err().0, 403);
    }

    #[test]
    fn access_reviews_check_verb_name_and_subresource() {
        let store = Store::default();
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/review-test",
            br#"{"metadata":{"name":"review-test"},"rules":[{"apiGroups":[""],"resources":["pods"],"verbs":["list"]},{"apiGroups":[""],"resources":["pods/log"],"resourceNames":["web-0"],"verbs":["get"]},{"apiGroups":[""],"resources":["users"],"verbs":["impersonate"]}]}"#,
        );
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/review-test",
            br#"{"metadata":{"name":"review-test"},"subjects":[{"kind":"User","name":"alice"}],"roleRef":{"kind":"ClusterRole","name":"review-test"}}"#,
        );
        let groups = vec!["system:authenticated".to_string()];
        let check = |attrs: Value| review_allows(&store, "alice", &groups, &attrs);
        assert!(check(json!({"verb": "list", "resource": "pods", "namespace": "default"})));
        assert!(!check(json!({"verb": "delete", "resource": "pods", "namespace": "default"})));
        assert!(!check(json!({"verb": "list", "resource": "secrets", "namespace": "default"})));
        assert!(check(json!({"verb": "get", "resource": "pods", "subresource": "log", "name": "web-0", "namespace": "default"})));
        assert!(!check(json!({"verb": "get", "resource": "pods", "subresource": "log", "name": "web-1", "namespace": "default"})));
        assert!(check(json!({"verb": "impersonate", "resource": "users", "name": "bob"})));
        assert!(review_allows(&store, "kubernetes-admin", &[], &json!({"verb": "delete", "resource": "nodes"})));
    }

    #[test]
    fn impersonating_a_service_account_adds_its_groups() {
        let store = Store::default();
        let admin = vec!["system:masters".to_string()];
        let request = Impersonation {
            user: Some("system:serviceaccount:kube-system:coredns".into()),
            ..Default::default()
        };
        let (_, groups) = impersonate(&store, "kubernetes-admin", &admin, &request).unwrap();
        assert_eq!(
            groups,
            ["system:serviceaccounts", "system:serviceaccounts:kube-system", "system:authenticated"]
        );
        let groups_only = Impersonation { groups: vec!["dev".into()], ..Default::default() };
        assert_eq!(impersonate(&store, "kubernetes-admin", &admin, &groups_only).unwrap_err().0, 400);
    }

    #[test]
    fn cluster_scoped_status_subresource_is_recognized() {
        let attrs = attributes(
            "PUT",
            "/apis/cilium.io/v2/ciliumnodes/k8s-rust-worker-2/status",
            "",
        )
        .expect("status subresource");
        assert_eq!(attrs.resource, "ciliumnodes/status");
        assert_eq!(attrs.name, "k8s-rust-worker-2");
        assert_eq!(attrs.verb, "update");
        assert_eq!(attrs.group, "cilium.io");

        let attrs = attributes("PATCH", "/api/v1/nodes/k8s-rust-worker-2/status", "")
            .expect("node status");
        assert_eq!(attrs.resource, "nodes/status");
        assert_eq!(attrs.verb, "patch");
    }

    #[test]
    fn authenticated_users_reach_discovery_and_version() {
        let store = Store::default();
        let groups = vec!["system:serviceaccounts".into(), "system:authenticated".into()];
        let user = "system:serviceaccount:kube-system:reflector";
        for path in [
            "/version",
            "/version/",
            "/api",
            "/api/v1",
            "/apis",
            "/apis/apps",
            "/apis/apps/v1",
        ] {
            assert!(
                allowed(&store, user, &groups, "GET", path, "", b""),
                "expected allow for {path}"
            );
        }
        assert!(!allowed(
            &store,
            user,
            &groups,
            "GET",
            "/apis/apps/v1/deployments",
            "",
            b""
        ));
    }

    #[test]
    fn a_service_account_needs_a_binding_and_admin_does_not() {
        let store = Store::default();
        let groups = vec!["system:serviceaccounts".into(), "system:authenticated".into()];
        let user = "system:serviceaccount:default:default";
        assert!(!allowed(
            &store,
            user,
            &groups,
            "GET",
            "/api/v1/namespaces/default/pods",
            "",
            b""
        ));
        assert!(allowed(
            &store,
            "kubernetes-admin",
            &["system:authenticated".into()],
            "PUT",
            "/api/v1/nodes/edge",
            "",
            b""
        ));
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/pod-reader",
            br#"{"metadata":{"name":"pod-reader"},"rules":[{"apiGroups":[""],"resources":["pods"],"verbs":["get","list"]}]}"#,
        );
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/read-pods",
            br#"{"metadata":{"name":"read-pods"},"subjects":[{"kind":"ServiceAccount","name":"default","namespace":"default"}],"roleRef":{"kind":"ClusterRole","name":"pod-reader"}}"#,
        );
        assert!(allowed(
            &store,
            user,
            &groups,
            "GET",
            "/api/v1/namespaces/default/pods",
            "",
            b""
        ));
        assert!(!allowed(&store, user, &groups, "PUT", "/api/v1/nodes/edge", "", b""));
        let err = authorize(&store, user, &groups, "PUT", "/api/v1/nodes/edge", "", b"").unwrap_err();
        let text = String::from_utf8(err).unwrap();
        assert!(text.contains("forbidden"), "{text}");
        assert!(text.contains("cannot update nodes"), "{text}");
    }

    #[test]
    fn auth_reader_role_is_seeded_for_aggregated_apiservers() {
        let store = Store::default();
        seed_bootstrap_roles(&store);
        let user = "system:serviceaccount:kube-system:metrics-server";
        let groups = vec!["system:serviceaccounts".into(), "system:authenticated".into()];
        let cm = "/api/v1/namespaces/kube-system/configmaps/extension-apiserver-authentication";
        assert!(!allowed(&store, user, &groups, "GET", cm, "", b""));
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/kube-system/rolebindings/metrics-server-auth-reader",
            br#"{"metadata":{"name":"metrics-server-auth-reader","namespace":"kube-system"},"subjects":[{"kind":"ServiceAccount","name":"metrics-server","namespace":"kube-system"}],"roleRef":{"kind":"Role","name":"extension-apiserver-authentication-reader"}}"#,
        );
        assert!(allowed(&store, user, &groups, "GET", cm, "", b""));
        assert!(!allowed(
            &store,
            user,
            &groups,
            "GET",
            "/api/v1/namespaces/kube-system/configmaps/coredns",
            "",
            b""
        ));
    }

    #[test]
    fn namespaced_rolebinding_grants_a_service_account() {
        let store = Store::default();
        let groups = vec!["system:serviceaccounts".into(), "system:authenticated".into()];
        let user = "system:serviceaccount:cert-manager:cert-manager-webhook";
        assert!(!allowed(
            &store,
            user,
            &groups,
            "GET",
            "/api/v1/namespaces/cert-manager/secrets",
            "",
            b""
        ));
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/cert-manager/roles/cert-manager-webhook:dynamic-serving",
            br#"{"metadata":{"name":"cert-manager-webhook:dynamic-serving","namespace":"cert-manager"},"rules":[{"apiGroups":[""],"resources":["secrets"],"verbs":["get","list","watch"]}]}"#,
        );
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/cert-manager/rolebindings/cert-manager-webhook:dynamic-serving",
            br#"{"metadata":{"name":"cert-manager-webhook:dynamic-serving","namespace":"cert-manager"},"subjects":[{"kind":"ServiceAccount","name":"cert-manager-webhook","namespace":"cert-manager"}],"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"Role","name":"cert-manager-webhook:dynamic-serving"}}"#,
        );
        assert!(allowed(
            &store,
            user,
            &groups,
            "GET",
            "/api/v1/namespaces/cert-manager/secrets",
            "",
            b""
        ));
        assert!(!allowed(
            &store,
            user,
            &groups,
            "GET",
            "/api/v1/namespaces/default/secrets",
            "",
            b""
        ));
    }

    #[test]
    fn control_plane_loops_get_only_their_bootstrap_roles() {
        let store = Store::default();
        seed_bootstrap_roles(&store);
        let groups = vec!["system:authenticated".into()];
        let can = |user: &str, method: &str, path: &str, query: &str| {
            allowed(&store, user, &groups, method, path, query, b"")
        };
        let manager = "system:kube-controller-manager";
        assert!(can(manager, "GET", "/apis/apps/v1/deployments", "watch=1"));
        assert!(can(manager, "GET", "/api/v1/pods", ""));
        assert!(can(manager, "PUT", "/api/v1/namespaces/default/pods/web-0", ""));
        assert!(can(manager, "PUT", "/api/v1/namespaces/default/endpoints/web", ""));
        assert!(can(manager, "GET", "/api/v1/nodes", ""));
        assert!(!can(manager, "GET", "/api/v1/namespaces/default/secrets", ""));
        assert!(!can(manager, "PUT", "/api/v1/nodes/worker", ""));
        assert!(can(manager, "DELETE", "/api/v1/namespaces/default/pods/web-0", ""));
        assert!(can(manager, "GET", "/apis/autoscaling/v2/horizontalpodautoscalers", ""));
        assert!(can(manager, "PUT", "/apis/autoscaling/v2/namespaces/web/horizontalpodautoscalers/web", ""));
        assert!(can(manager, "PUT", "/apis/apps/v1/namespaces/web/deployments/web", ""), "HPA rescales");
        assert!(!can(manager, "PUT", "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/x", ""));

        let scheduler = "system:kube-scheduler";
        assert!(can(scheduler, "GET", "/api/v1/pods", "watch=1"));
        assert!(can(scheduler, "GET", "/api/v1/nodes", ""));
        assert!(can(scheduler, "PUT", "/api/v1/namespaces/default/pods/web-0", ""));
        assert!(can(
            scheduler,
            "PUT",
            "/apis/coordination.k8s.io/v1/namespaces/kube-system/leases/kube-scheduler",
            ""
        ));
        assert!(!can(scheduler, "PUT", "/api/v1/namespaces/default/endpoints/web", ""));
        assert!(!can(scheduler, "PUT", "/apis/apps/v1/namespaces/default/deployments/web", ""));
        assert!(!can(scheduler, "GET", "/api/v1/namespaces/default/secrets/token", ""));
    }

    #[test]
    fn reseeding_adds_missing_scheduler_lease_verbs() {
        let store = Store::default();
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/system:kube-scheduler",
            br#"{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRole","metadata":{"name":"system:kube-scheduler"},"rules":[{"apiGroups":[""],"resources":["pods"],"verbs":["get","list","watch","update"]},{"apiGroups":[""],"resources":["nodes"],"verbs":["get","list","watch"]},{"apiGroups":[""],"resources":["events"],"verbs":["create","update"]}]}"#,
        );
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/system:kube-scheduler",
            br#"{"metadata":{"name":"system:kube-scheduler"},"subjects":[{"kind":"User","name":"system:kube-scheduler"}],"roleRef":{"kind":"ClusterRole","name":"system:kube-scheduler"}}"#,
        );
        assert!(!allowed(
            &store,
            "system:kube-scheduler",
            &["system:authenticated".into()],
            "PUT",
            "/apis/coordination.k8s.io/v1/namespaces/kube-system/leases/kube-scheduler",
            "",
            b""
        ));
        seed_bootstrap_roles(&store);
        assert!(allowed(
            &store,
            "system:kube-scheduler",
            &["system:authenticated".into()],
            "PUT",
            "/apis/coordination.k8s.io/v1/namespaces/kube-system/leases/kube-scheduler",
            "",
            b""
        ));
    }

    #[test]
    fn reseeding_lets_the_controller_manager_delete_jobs() {
        let store = Store::default();
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/system:kube-controller-manager",
            br#"{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRole","metadata":{"name":"system:kube-controller-manager"},"rules":[{"apiGroups":["batch"],"resources":["jobs","cronjobs"],"verbs":["get","list","watch","update"]}]}"#,
        );
        seed_bootstrap_roles(&store);
        let groups = vec!["system:authenticated".into()];
        let delete = |path: &str| allowed(&store, "system:kube-controller-manager", &groups, "DELETE", path, "", b"");
        assert!(delete("/apis/batch/v1/namespaces/default/jobs/scan-1"));
        assert!(!delete("/apis/batch/v1/namespaces/default/cronjobs/scan"));
        assert!(
            allowed(&store, "system:kube-controller-manager", &groups, "GET", "/apis/autoscaling/v2/horizontalpodautoscalers", "", b""),
            "upgraded clusters gain the HPA rule"
        );
        let (_, role) = store.handle(
            "GET",
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/system:kube-controller-manager",
            b"",
        );
        let before: Value = serde_json::from_slice(&role).unwrap();
        seed_bootstrap_roles(&store);
        let (_, role) = store.handle(
            "GET",
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/system:kube-controller-manager",
            b"",
        );
        let after: Value = serde_json::from_slice(&role).unwrap();
        assert_eq!(before["rules"], after["rules"]);
    }

    #[test]
    fn seeding_does_not_overwrite_an_operator_edit() {
        let store = Store::default();
        seed_bootstrap_roles(&store);
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/system:kube-scheduler",
            br#"{"metadata":{"name":"system:kube-scheduler"},"subjects":[],"roleRef":{"kind":"ClusterRole","name":"system:kube-scheduler"}}"#,
        );
        seed_bootstrap_roles(&store);
        assert!(!allowed(
            &store,
            "system:kube-scheduler",
            &["system:authenticated".into()],
            "GET",
            "/api/v1/pods",
            "",
            b""
        ));
    }

    #[test]
    fn a_kubelet_reads_only_the_secrets_and_configmaps_its_pods_use() {
        let store = Store::default();
        let groups = vec!["system:nodes".into(), "system:authenticated".into()];
        let worker = "system:node:worker";
        let pod = br#"{"metadata":{"name":"app","namespace":"default"},"spec":{"nodeName":"worker","containers":[{"name":"app","env":[{"name":"TOKEN","valueFrom":{"secretKeyRef":{"name":"app-token","key":"token"}}}],"envFrom":[{"configMapRef":{"name":"app-config"}}]}],"volumes":[{"name":"certs","secret":{"secretName":"app-certs"}}]}}"#;
        store.handle("PUT", "/api/v1/namespaces/default/pods/app", pod);
        let other = br#"{"metadata":{"name":"other","namespace":"default"},"spec":{"nodeName":"edge","containers":[{"name":"x","env":[{"name":"T","valueFrom":{"secretKeyRef":{"name":"edge-token","key":"t"}}}]}]}}"#;
        store.handle("PUT", "/api/v1/namespaces/default/pods/other", other);

        let read = |path: &str| allowed(&store, worker, &groups, "GET", path, "", b"");
        assert!(read("/api/v1/namespaces/default/secrets/app-token"));
        assert!(read("/api/v1/namespaces/default/secrets/app-certs"));
        assert!(read("/api/v1/namespaces/default/configmaps/app-config"));
        assert!(!read("/api/v1/namespaces/default/secrets/edge-token"));
        assert!(!read("/api/v1/namespaces/default/secrets/unused"));
        assert!(!read("/api/v1/namespaces/default/configmaps/app-certs"));
        assert!(!read("/api/v1/namespaces/other/secrets/app-token"));
        assert!(!allowed(&store, worker, &groups, "GET", "/api/v1/namespaces/default/secrets", "", b""));
        assert!(!allowed(
            &store,
            worker,
            &groups,
            "PUT",
            "/api/v1/namespaces/default/secrets/app-token",
            "",
            br#"{"metadata":{"name":"app-token"}}"#
        ));
    }

    #[test]
    fn a_kubelet_can_change_only_its_node_and_pods() {
        let store = Store::default();
        let groups = vec!["system:nodes".into(), "system:authenticated".into()];
        let worker = "system:node:worker";
        store.handle("PUT", "/api/v1/nodes/worker", br#"{"metadata":{"name":"worker"}}"#);
        store.handle("PUT", "/api/v1/nodes/edge", br#"{"metadata":{"name":"edge"}}"#);
        let own = br#"{"metadata":{"name":"own","namespace":"default"},"spec":{"nodeName":"worker"}}"#;
        let other = br#"{"metadata":{"name":"other","namespace":"default"},"spec":{"nodeName":"edge"}}"#;
        store.handle("PUT", "/api/v1/namespaces/default/pods/own", own);
        store.handle("PUT", "/api/v1/namespaces/default/pods/other", other);

        assert!(allowed(&store, worker, &groups, "GET", "/api/v1/nodes/worker", "", b""));
        assert!(!allowed(&store, worker, &groups, "GET", "/api/v1/nodes/edge", "", b""));
        assert!(allowed(&store, worker, &groups, "PUT", "/api/v1/nodes/worker", "", br#"{"metadata":{"name":"worker"}}"#));
        assert!(!allowed(&store, worker, &groups, "PUT", "/api/v1/nodes/edge", "", br#"{"metadata":{"name":"edge"}}"#));
        assert!(allowed(&store, worker, &groups, "GET", "/api/v1/pods", "", b""));
        assert!(allowed(&store, worker, &groups, "GET", "/api/v1/namespaces/default/pods/own", "", b""));
        assert!(!allowed(&store, worker, &groups, "GET", "/api/v1/namespaces/default/pods/other", "", b""));
        assert!(allowed(&store, worker, &groups, "PUT", "/api/v1/namespaces/default/pods/own", "", own));
        assert!(!allowed(&store, worker, &groups, "PUT", "/api/v1/namespaces/default/pods/other", "", other));
        assert!(!allowed(
            &store,
            worker,
            &groups,
            "PUT",
            "/api/v1/namespaces/default/secrets/token",
            "",
            br#"{"metadata":{"name":"token"}}"#
        ));
        assert!(node_sees(
            &serde_json::json!({"kind":"Pod","spec":{"nodeName":"worker"}}),
            "worker"
        ));
        assert!(!node_sees(
            &serde_json::json!({"kind":"Pod","spec":{"nodeName":"edge"}}),
            "worker"
        ));
    }

    #[test]
    fn limit_node_view_filters_pods_and_nodes() {
        let list = json!({
            "kind": "PodList",
            "items": [
                {"kind":"Pod","metadata":{"name":"a"},"spec":{"nodeName":"worker"}},
                {"kind":"Pod","metadata":{"name":"b"},"spec":{"nodeName":"edge"}},
                {"kind":"Node","metadata":{"name":"worker"}},
                {"kind":"Node","metadata":{"name":"edge"}},
                {"kind":"Secret","metadata":{"name":"keep"}},
            ]
        });
        let filtered: Value =
            serde_json::from_slice(&limit_node_view(list.to_string().as_bytes(), "worker")).unwrap();
        let names: Vec<_> = filtered["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["metadata"]["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["a", "worker", "keep"]);

        assert_eq!(limit_node_view(b"not-json", "worker"), b"not-json");
        let no_items = br#"{"kind":"Status"}"#;
        assert_eq!(limit_node_view(no_items, "worker"), no_items);
    }

    #[test]
    fn kubelet_may_read_pvc_and_pv_used_by_its_pods() {
        // Unique object names avoid the process-global write-coalesce cache
        // returning a prior test's PUT response without writing into this store.
        let store = Store::default();
        let groups = vec!["system:nodes".into(), "system:authenticated".into()];
        let worker = "system:node:worker";
        let pod = br#"{"metadata":{"name":"pvc-app","namespace":"default"},"spec":{"nodeName":"worker","volumes":[{"name":"data","persistentVolumeClaim":{"claimName":"pvc-data"}}]}}"#;
        store.handle("PUT", "/api/v1/namespaces/default/pods/pvc-app", pod);
        store.handle(
            "PUT",
            "/api/v1/namespaces/default/persistentvolumeclaims/pvc-data",
            br#"{"metadata":{"name":"pvc-data","namespace":"default"},"spec":{"volumeName":"pv-pvc-data"}}"#,
        );
        store.handle(
            "PUT",
            "/api/v1/persistentvolumes/pv-pvc-data",
            br#"{"metadata":{"name":"pv-pvc-data"}}"#,
        );
        assert!(allowed(
            &store,
            worker,
            &groups,
            "GET",
            "/api/v1/namespaces/default/persistentvolumeclaims/pvc-data",
            "",
            b""
        ));
        assert!(allowed(
            &store,
            worker,
            &groups,
            "GET",
            "/api/v1/persistentvolumes/pv-pvc-data",
            "",
            b""
        ));
        assert!(!allowed(
            &store,
            worker,
            &groups,
            "GET",
            "/api/v1/namespaces/default/persistentvolumeclaims/other",
            "",
            b""
        ));
        assert!(!allowed(
            &store,
            worker,
            &groups,
            "GET",
            "/api/v1/persistentvolumes/other",
            "",
            b""
        ));
    }

    #[test]
    fn group_subject_grants_cluster_role() {
        let store = Store::default();
        let groups = vec!["developers".into(), "system:authenticated".into()];
        let user = "alice";
        assert!(!allowed(
            &store,
            user,
            &groups,
            "GET",
            "/api/v1/namespaces/default/pods",
            "",
            b""
        ));
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/dev-pods",
            br#"{"metadata":{"name":"dev-pods"},"rules":[{"apiGroups":[""],"resources":["pods"],"verbs":["get","list"]}]}"#,
        );
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/devs",
            br#"{"metadata":{"name":"devs"},"subjects":[{"kind":"Group","name":"developers"}],"roleRef":{"kind":"ClusterRole","name":"dev-pods"}}"#,
        );
        assert!(allowed(
            &store,
            user,
            &groups,
            "GET",
            "/api/v1/namespaces/default/pods",
            "",
            b""
        ));
        assert!(!allowed(
            &store,
            "bob",
            &["system:authenticated".into()],
            "GET",
            "/api/v1/namespaces/default/pods",
            "",
            b""
        ));

        // RBAC reads are cached; a change must apply to the next request.
        let get_pods = |store: &Store| {
            allowed(store, user, &groups, "GET", "/api/v1/namespaces/default/pods/p", "", b"")
        };
        let (code, body) = store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/dev-pods",
            br#"{"metadata":{"name":"dev-pods"},"rules":[{"apiGroups":[""],"resources":["pods"],"verbs":["list"]}]}"#,
        );
        assert_eq!(code, 200, "{}", String::from_utf8_lossy(&body));
        assert!(!get_pods(&store), "narrowed role applies at once");
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/dev-pods",
            br#"{"metadata":{"name":"dev-pods"},"rules":[{"apiGroups":[""],"resources":["pods"],"verbs":["get","list"]}]}"#,
        );
        assert!(get_pods(&store));
        store.handle("DELETE", "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/devs", b"");
        assert!(!get_pods(&store), "revoked binding applies at once");
    }

    #[test]
    fn seed_extension_apiserver_authentication_writes_once() {
        let store = Store::default();
        seed_extension_apiserver_authentication(&store, "");
        let path = "/api/v1/namespaces/kube-system/configmaps/extension-apiserver-authentication";
        assert_eq!(store.handle("GET", path, b"").0, 404);

        seed_extension_apiserver_authentication(&store, "-----BEGIN CERTIFICATE-----\nCA\n-----END CERTIFICATE-----\n");
        let (status, body) = store.handle("GET", path, b"");
        assert_eq!(status, 200);
        let cm: Value = serde_json::from_slice(&body).unwrap();
        assert!(cm["data"]["client-ca-file"]
            .as_str()
            .unwrap()
            .contains("BEGIN CERTIFICATE"));

        seed_extension_apiserver_authentication(&store, "OTHER");
        let (_, body2) = store.handle("GET", path, b"");
        let cm2: Value = serde_json::from_slice(&body2).unwrap();
        assert_eq!(cm2["data"]["client-ca-file"], cm["data"]["client-ca-file"]);
    }

    #[test]
    fn resource_wildcards_match_subresources() {
        let store = Store::default();
        let groups = vec!["system:authenticated".into()];
        let user = "system:serviceaccount:default:controller";
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/node-status",
            br#"{"metadata":{"name":"node-status"},"rules":[{"apiGroups":[""],"resources":["nodes/*"],"verbs":["*"]}]}"#,
        );
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/node-status",
            br#"{"metadata":{"name":"node-status"},"subjects":[{"kind":"ServiceAccount","name":"controller","namespace":"default"}],"roleRef":{"kind":"ClusterRole","name":"node-status"}}"#,
        );
        assert!(allowed(
            &store,
            user,
            &groups,
            "PUT",
            "/api/v1/nodes/worker/status",
            "",
            b""
        ));
        assert!(allowed(&store, user, &groups, "GET", "/api/v1/nodes/worker", "", b""));
        assert!(!allowed(
            &store,
            user,
            &groups,
            "GET",
            "/api/v1/namespaces/default/pods",
            "",
            b""
        ));
        assert!(resource_wildcard("nodes/*", "nodes/status"));
        assert!(resource_wildcard("nodes/*", "nodes"));
        assert!(!resource_wildcard("nodes/*", "pods"));
    }

    #[test]
    fn resource_names_limit_a_rule_to_those_objects() {
        let store = Store::default();
        let groups = vec!["system:authenticated".into()];
        let user = "system:serviceaccount:default:rn-locker";
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/rn-lock",
            br#"{"metadata":{"name":"rn-lock"},"rules":[{"apiGroups":["coordination.k8s.io"],"resources":["leases"],"resourceNames":["rn-mine"],"verbs":["get","update","list","create"]}]}"#,
        );
        store.handle(
            "PUT",
            "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/rn-lock",
            br#"{"metadata":{"name":"rn-lock"},"subjects":[{"kind":"ServiceAccount","name":"rn-locker","namespace":"default"}],"roleRef":{"kind":"ClusterRole","name":"rn-lock"}}"#,
        );
        let leases = "/apis/coordination.k8s.io/v1/namespaces/default/leases";
        let can = |method: &str, path: &str| allowed(&store, user, &groups, method, path, "", b"");
        assert!(can("GET", &format!("{leases}/rn-mine")));
        assert!(can("PUT", &format!("{leases}/rn-mine")));
        assert!(!can("GET", &format!("{leases}/rn-other")));
        assert!(!can("PUT", &format!("{leases}/rn-other")));
        assert!(!can("GET", leases));
        let list = |query: &str| allowed(&store, user, &groups, "GET", leases, query, b"");
        assert!(list("fieldSelector=metadata.name%3Drn-mine"));
        assert!(list("fieldSelector=metadata.name%3D%3Drn-mine&limit=500"));
        assert!(!list("fieldSelector=metadata.name%3Drn-other"));
        assert!(!list("labelSelector=app%3Dx"));
        // No watch verb in the rule.
        assert!(!list("fieldSelector=metadata.name%3Drn-mine&watch=true"));
        assert!(!can("POST", leases));

        assert!(names_cover(None, ""));
        assert!(names_cover(Some(&vec![]), ""));
        assert!(!names_cover(Some(&vec![json!("*")]), "x"));
    }

    #[test]
    fn a_kubelet_reads_projected_volume_sources_of_its_pods() {
        let store = Store::default();
        let groups = vec!["system:nodes".into(), "system:authenticated".into()];
        store.handle(
            "PUT",
            "/api/v1/namespaces/proj/pods/scan",
            br#"{"metadata":{"name":"scan","namespace":"proj"},"spec":{"nodeName":"worker","volumes":[{"name":"config","projected":{"sources":[{"configMap":{"name":"inventory"}},{"secret":{"name":"client"}}]}}]}}"#,
        );
        let get = |path: &str| allowed(&store, "system:node:worker", &groups, "GET", path, "", b"");
        assert!(get("/api/v1/namespaces/proj/configmaps/inventory"));
        assert!(get("/api/v1/namespaces/proj/secrets/client"));
        assert!(!get("/api/v1/namespaces/proj/secrets/inventory"));
        assert!(!get("/api/v1/namespaces/proj/secrets/other"));
    }

    #[test]
    fn a_kubelet_requests_tokens_only_for_its_pods_service_accounts() {
        let store = Store::default();
        let groups = vec!["system:nodes".into(), "system:authenticated".into()];
        let worker = "system:node:worker";
        store.handle(
            "PUT",
            "/api/v1/namespaces/tok/pods/tok-app",
            br#"{"metadata":{"name":"tok-app","namespace":"tok"},"spec":{"nodeName":"worker","serviceAccountName":"tok-runner"}}"#,
        );
        store.handle(
            "PUT",
            "/api/v1/namespaces/tok/pods/tok-plain",
            br#"{"metadata":{"name":"tok-plain","namespace":"tok"},"spec":{"nodeName":"worker"}}"#,
        );
        store.handle(
            "PUT",
            "/api/v1/namespaces/tok/pods/tok-edge",
            br#"{"metadata":{"name":"tok-edge","namespace":"tok"},"spec":{"nodeName":"edge","serviceAccountName":"tok-admin"}}"#,
        );
        let token = |name: &str| {
            allowed(
                &store,
                worker,
                &groups,
                "POST",
                &format!("/api/v1/namespaces/tok/serviceaccounts/{name}/token"),
                "",
                b"{}",
            )
        };
        assert!(token("tok-runner"));
        assert!(token("default"));
        assert!(!token("tok-admin"));
        assert!(!allowed(
            &store,
            worker,
            &groups,
            "POST",
            "/api/v1/namespaces/kube-system/serviceaccounts/tok-runner/token",
            "",
            b"{}",
        ));
    }
}
