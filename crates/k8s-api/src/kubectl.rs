use std::path::Path;
use std::time::Duration;

use serde::Deserialize;
use serde_json::{json, Value};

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
    let (plural, api_prefix, namespaced) = resolve_resource_live(&client, resource)?;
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
    let show_namespace = namespaced && namespace.is_empty();
    let as_table = |wide: bool| {
        let list = if name.is_some() {
            json!({"kind": format!("{}List", object["kind"].as_str().unwrap_or("")), "items": [object.clone()]})
        } else {
            object.clone()
        };
        if list["items"].as_array().is_some_and(Vec::is_empty) {
            return if namespaced && !namespace.is_empty() {
                format!("No resources found in {namespace} namespace.")
            } else {
                "No resources found".to_string()
            };
        }
        table(&list, wide, show_namespace)
    };
    match output {
        Some("json") => serde_json::to_string_pretty(&object).map_err(ApiError::message),
        Some("yaml") => serde_yaml::to_string(&object).map_err(ApiError::message),
        Some("wide") => Ok(as_table(true)),
        Some(other) => Err(ApiError::message(format!(
            "unsupported output format {other}; expected wide, json, or yaml"
        ))),
        None => Ok(as_table(false)),
    }
}

pub fn watch_get(
    kubeconfig: &Path,
    resource: &str,
    namespace: &str,
    output: Option<&str>,
) -> Result<(), ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (plural, api_prefix, namespaced) = resolve_resource(resource)?;
    let path = if namespaced && !namespace.is_empty() {
        format!("{api_prefix}/namespaces/{namespace}/{plural}")
    } else {
        format!("{api_prefix}/{plural}")
    };
    let initial_obj = client.get_json(&path)?;
    let mut seen = std::collections::HashSet::new();
    for item in initial_obj["items"].as_array().into_iter().flatten() {
        let key = format!(
            "{}/{}/{}",
            item["metadata"]["namespace"].as_str().unwrap_or(""),
            item["metadata"]["name"].as_str().unwrap_or(""),
            item["metadata"]["resourceVersion"].as_str().unwrap_or("")
        );
        seen.insert(key);
    }
    let show_namespace = namespaced && namespace.is_empty();
    let wide = output == Some("wide");
    let lines = table_lines(&initial_obj, wide, show_namespace);
    let widths = column_widths(&lines);
    let initial = match output {
        Some("json") => serde_json::to_string_pretty(&initial_obj).map_err(ApiError::message)?,
        Some("yaml") => serde_yaml::to_string(&initial_obj).map_err(ApiError::message)?,
        _ => align_columns(&lines),
    };
    println!("{initial}");
    let mut backoff = Duration::from_millis(500);
    let mut stream = loop {
        match client.open_watch(&path) {
            Ok(stream) => break stream,
            // The apiserver caps watches per kind; wait for a slot like other clients do.
            // The watch thread reports failures as text, so match the status in the message.
            Err(err) if ["HTTP 503", "HTTP 429"].iter().any(|code| err.to_string().contains(code)) => {
                eprintln!("watch unavailable: {err}; retrying");
                std::thread::sleep(backoff);
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
            Err(err) => return Err(err),
        }
    };
    backoff = Duration::from_millis(500);
    loop {
        match stream.recv_timeout(Duration::from_secs(3600)) {
            Ok(event) => {
                let kind = event["type"].as_str().unwrap_or("EVENT");
                // BOOKMARKs are sync markers (often no timestamps / name); printing
                // them as Events yields `LAST SEEN=<unknown> TYPE=Normal`.
                if matches!(kind, "BOOKMARK" | "ERROR") {
                    continue;
                }
                let obj = &event["object"];
                let ns = obj["metadata"]["namespace"].as_str().unwrap_or("");
                let name = obj["metadata"]["name"].as_str().unwrap_or("");
                let rv = obj["metadata"]["resourceVersion"].as_str().unwrap_or("");
                let key = format!("{ns}/{name}/{rv}");
                if kind == "ADDED" && seen.contains(&key) {
                    continue;
                }
                seen.insert(key);
                let mut obj = obj.clone();
                if obj["kind"].as_str().unwrap_or("").is_empty() {
                    obj["kind"] = json!(initial_obj["kind"].as_str().unwrap_or("").trim_end_matches("List"));
                }
                let line = match output {
                    Some("json") => serde_json::to_string_pretty(&obj).map_err(ApiError::message)?,
                    Some("yaml") => format!("---\n{}", serde_yaml::to_string(&obj).map_err(ApiError::message)?),
                    _ => watch_row(&obj, wide, show_namespace, &widths),
                };
                println!("{line}");
                backoff = Duration::from_millis(500);
            }
            Err(err) if err.to_string() == "watch timed out" => continue,
            Err(err) => {
                // The server ends watches after timeoutSeconds, and QUIC connections drop;
                // resume instead of exiting. Replayed ADDED events are skipped via `seen`.
                if err.to_string() != "watch closed" {
                    eprintln!("watch interrupted: {err}; reconnecting");
                }
                loop {
                    std::thread::sleep(backoff);
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                    match client.open_watch(&path) {
                        Ok(next) => {
                            stream = next;
                            break;
                        }
                        Err(err) => eprintln!("watch reconnect failed: {err}"),
                    }
                }
            }
        }
    }
}

pub fn scale(
    kubeconfig: &Path,
    resource: &str,
    namespace: &str,
    name: &str,
    replicas: u64,
) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (plural, api_prefix, namespaced) = resolve_resource(resource)?;
    let path = if namespaced {
        format!("{api_prefix}/namespaces/{namespace}/{plural}/{name}")
    } else {
        format!("{api_prefix}/{plural}/{name}")
    };
    let mut object = client.get_json(&path)?;
    object["spec"]["replicas"] = json!(replicas);
    client.put_json(&path, &object)?;
    let kind = object["kind"].as_str().unwrap_or(resource);
    Ok(format!("{kind}/{name} scaled"))
}

pub fn rollout_restart(
    kubeconfig: &Path,
    resource: &str,
    namespace: &str,
    name: &str,
) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (plural, api_prefix, namespaced) = resolve_resource(resource)?;
    match plural {
        "deployments" | "daemonsets" | "statefulsets" => {}
        _ => {
            return Err(ApiError::message(format!(
                "rollout restart is only supported for deployment, daemonset, and statefulset (got {resource})"
            )));
        }
    }
    let path = if namespaced {
        format!("{api_prefix}/namespaces/{namespace}/{plural}/{name}")
    } else {
        format!("{api_prefix}/{plural}/{name}")
    };
    let mut object = client.get_json(&path)?;
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    object["spec"]["template"]["metadata"]["annotations"]["kubectl.kubernetes.io/restartedAt"] =
        json!(secs.to_string());
    client.put_json(&path, &object)?;
    let kind = object["kind"].as_str().unwrap_or(resource);
    Ok(format!("{kind}/{name} restarted"))
}

pub fn rollout_status(
    kubeconfig: &Path,
    resource: &str,
    namespace: &str,
    name: &str,
    watch: bool,
    timeout: Option<Duration>,
) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (plural, api_prefix, namespaced) = resolve_resource(resource)?;
    let path = if namespaced {
        format!("{api_prefix}/namespaces/{namespace}/{plural}/{name}")
    } else {
        format!("{api_prefix}/{plural}/{name}")
    };
    let deadline = timeout.map(|t| std::time::Instant::now() + t);
    let mut last = String::new();
    loop {
        let object = client.get_json(&path)?;
        let (done, message) = rollout_progress(&object, name);
        if done || !watch {
            return Ok(message);
        }
        if message != last {
            println!("{message}");
            last = message;
        }
        if deadline.is_some_and(|d| std::time::Instant::now() >= d) {
            return Err(ApiError::message("timed out waiting for the condition"));
        }
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// Upstream's rollout status checks; counters the controller omits fall back to ready counts.
fn rollout_progress(object: &Value, name: &str) -> (bool, String) {
    let kind = object["kind"].as_str().unwrap_or("");
    let status = &object["status"];
    let count = |key: &str| status[key].as_u64();
    let lower = kind.to_ascii_lowercase();
    let generation = object["metadata"]["generation"].as_u64();
    let observed = count("observedGeneration");
    if let (Some(generation), Some(observed)) = (generation, observed) {
        if observed < generation {
            return (false, format!("Waiting for {lower} spec update to be observed..."));
        }
    }
    match kind {
        "DaemonSet" => {
            let desired = count("desiredNumberScheduled").unwrap_or(0);
            let ready = count("numberReady").unwrap_or(0);
            let updated = count("updatedNumberScheduled").unwrap_or(ready);
            let available = count("numberAvailable").unwrap_or(ready);
            if updated < desired {
                return (false, format!(
                    "Waiting for daemon set \"{name}\" rollout to finish: {updated} out of {desired} new pods have been updated..."
                ));
            }
            if available < desired {
                return (false, format!(
                    "Waiting for daemon set \"{name}\" rollout to finish: {available} of {desired} updated pods are available..."
                ));
            }
            (true, format!("daemon set \"{name}\" successfully rolled out"))
        }
        "StatefulSet" => {
            let desired = object["spec"]["replicas"].as_u64().unwrap_or(1);
            let ready = count("readyReplicas").unwrap_or(0);
            let updated = count("updatedReplicas").unwrap_or(ready);
            if ready < desired {
                return (false, format!("Waiting for {desired} pods to be ready..."));
            }
            if updated < desired {
                return (false, format!(
                    "Waiting for partitioned roll out to finish: {updated} out of {desired} new pods have been updated..."
                ));
            }
            (true, format!("statefulset rolling update complete {ready} pods at revision {}...",
                status["currentRevision"].as_str().unwrap_or("")))
        }
        _ => {
            let desired = object["spec"]["replicas"].as_u64().unwrap_or(1);
            let ready = count("readyReplicas").unwrap_or(0);
            let updated = count("updatedReplicas").unwrap_or(ready);
            let total = count("replicas").unwrap_or(updated);
            let available = count("availableReplicas").unwrap_or(ready);
            if updated < desired {
                return (false, format!(
                    "Waiting for {lower} \"{name}\" rollout to finish: {updated} out of {desired} new replicas have been updated..."
                ));
            }
            if total > updated {
                return (false, format!(
                    "Waiting for {lower} \"{name}\" rollout to finish: {} old replicas are pending termination...",
                    total - updated
                ));
            }
            if available < updated {
                return (false, format!(
                    "Waiting for {lower} \"{name}\" rollout to finish: {available} of {updated} updated replicas are available..."
                ));
            }
            (true, format!("{lower} \"{name}\" successfully rolled out"))
        }
    }
}

pub fn label_or_annotate(
    kubeconfig: &Path,
    resource: &str,
    namespace: &str,
    name: &str,
    field: &str,
    updates: &[String],
) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (plural, api_prefix, namespaced) = resolve_resource(resource)?;
    let path = if namespaced {
        format!("{api_prefix}/namespaces/{namespace}/{plural}/{name}")
    } else {
        format!("{api_prefix}/{plural}/{name}")
    };
    let mut object = client.get_json(&path)?;
    let map = object["metadata"][field]
        .as_object_mut()
        .cloned()
        .unwrap_or_default();
    let mut map = map;
    for entry in updates {
        if let Some(key) = entry.strip_suffix('-') {
            map.remove(key);
        } else if let Some((k, v)) = entry.split_once('=') {
            map.insert(k.to_string(), json!(v));
        } else {
            return Err(ApiError::message(format!("invalid {field} entry: {entry} (use key=value or key-)")));
        }
    }
    object["metadata"][field] = Value::Object(map);
    client.put_json(&path, &object)?;
    let kind = object["kind"].as_str().unwrap_or(resource);
    let verb = if field == "labels" { "labeled" } else { "annotated" };
    Ok(format!("{kind}/{name} {verb}"))
}

/// Create a node debugger pod (host `/` at `/host`). Returns the pod name.
/// Used by `kubectl debug node/NAME`. With `sysadmin`, the pod is privileged.
pub fn debug_node_pod(
    kubeconfig: &Path,
    namespace: &str,
    node: &str,
    image: &str,
    profile: &str,
) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    // Confirm the node exists before scheduling the debugger.
    let _ = client.get_json(&format!("/api/v1/nodes/{node}"))?;
    let suffix = debug_suffix();
    let name = format!("node-debugger-{node}-{suffix}");
    let privileged = matches!(profile, "sysadmin" | "netadmin");
    let host_network = matches!(profile, "sysadmin" | "netadmin");
    let pod = json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "labels": {
                "app.kubernetes.io/managed-by": "kubectl-debug"
            }
        },
        "spec": {
            "nodeName": node,
            "hostPID": true,
            "hostIPC": true,
            "hostNetwork": host_network,
            "restartPolicy": "Never",
            "tolerations": [{ "operator": "Exists" }],
            "containers": [{
                "name": "debugger",
                "image": image,
                // busybox/alpine `sleep` may not accept `infinity`.
                "command": ["sleep", "365d"],
                "securityContext": { "privileged": privileged },
                "volumeMounts": [{
                    "name": "host-root",
                    "mountPath": "/host"
                }]
            }],
            "volumes": [{
                "name": "host-root",
                "hostPath": { "path": "/" }
            }]
        }
    });
    let path = format!("/api/v1/namespaces/{namespace}/pods/{name}");
    client.put_json(&path, &pod)?;
    wait_pod_running(&client, namespace, &name, Duration::from_secs(90))?;
    Ok(name)
}

fn debug_suffix() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    const ALPH: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut out = String::with_capacity(5);
    let mut n = nanos;
    for _ in 0..5 {
        out.push(ALPH[(n as usize) % ALPH.len()] as char);
        n /= ALPH.len() as u32;
        if n == 0 {
            n = nanos ^ out.len() as u32;
        }
    }
    out
}

fn wait_pod_running(
    client: &Client,
    namespace: &str,
    name: &str,
    timeout: Duration,
) -> Result<(), ApiError> {
    let path = format!("/api/v1/namespaces/{namespace}/pods/{name}");
    let start = std::time::Instant::now();
    loop {
        let pod = client.get_json(&path)?;
        let phase = pod["status"]["phase"].as_str().unwrap_or("");
        let ready = pod["status"]["containerStatuses"]
            .as_array()
            .map(|statuses| {
                !statuses.is_empty()
                    && statuses.iter().all(|status| status["ready"].as_bool() == Some(true))
            })
            .unwrap_or(false);
        if phase == "Running" && ready {
            return Ok(());
        }
        if phase == "Failed" || phase == "Succeeded" {
            return Err(ApiError::message(format!(
                "debug pod {namespace}/{name} ended in phase {phase}"
            )));
        }
        if start.elapsed() > timeout {
            return Err(ApiError::message(format!(
                "timed out waiting for debug pod {namespace}/{name} to run (phase={phase}, ready={ready})"
            )));
        }
        std::thread::sleep(Duration::from_millis(400));
    }
}

/// `kubectl run` flags beyond name and image.
#[derive(Debug, Default)]
pub struct RunOptions {
    pub port: Option<u16>,
    /// `Always`, `OnFailure` or `Never`.
    pub restart: Option<String>,
    /// `KEY=VALUE` pairs.
    pub env: Vec<String>,
    /// `k=v,k2=v2`; replaces the default `run=<name>` label.
    pub labels: Option<String>,
    /// Trailing arguments become the container command instead of its args.
    pub command: bool,
    pub args: Vec<String>,
}

pub fn run_pod_manifest(
    namespace: &str,
    name: &str,
    image: &str,
    opts: &RunOptions,
) -> Result<Value, ApiError> {
    let bad = ApiError::Message;
    let mut container = json!({ "name": name, "image": image });
    if let Some(p) = opts.port {
        container["ports"] = json!([{"containerPort": p}]);
    }
    if !opts.env.is_empty() {
        let env = opts
            .env
            .iter()
            .map(|kv| match kv.split_once('=') {
                Some((k, v)) if !k.is_empty() => Ok(json!({ "name": k, "value": v })),
                _ => Err(bad(format!("invalid env: {kv:?} (want KEY=VALUE)"))),
            })
            .collect::<Result<Vec<_>, _>>()?;
        container["env"] = json!(env);
    }
    if !opts.args.is_empty() {
        container[if opts.command { "command" } else { "args" }] = json!(opts.args);
    } else if opts.command {
        return Err(bad("--command needs a command after --".into()));
    }
    let labels = match &opts.labels {
        Some(l) => {
            let mut m = serde_json::Map::new();
            for kv in l.split(',').filter(|s| !s.is_empty()) {
                let (k, v) = kv
                    .split_once('=')
                    .ok_or_else(|| bad(format!("invalid label: {kv:?} (want k=v)")))?;
                m.insert(k.to_string(), json!(v));
            }
            Value::Object(m)
        }
        None => json!({ "run": name }),
    };
    let mut spec = json!({ "containers": [container] });
    if let Some(r) = &opts.restart {
        let policy = match r.to_ascii_lowercase().as_str() {
            "always" => "Always",
            "onfailure" => "OnFailure",
            "never" => "Never",
            _ => return Err(bad(format!("invalid --restart {r:?} (Always, OnFailure or Never)"))),
        };
        spec["restartPolicy"] = json!(policy);
    }
    Ok(json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": name, "namespace": namespace, "labels": labels },
        "spec": spec
    }))
}

pub fn run_pod(
    kubeconfig: &Path,
    namespace: &str,
    name: &str,
    image: &str,
    opts: &RunOptions,
) -> Result<String, ApiError> {
    let pod = run_pod_manifest(namespace, name, image, opts)?;
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let path = format!("/api/v1/namespaces/{namespace}/pods/{name}");
    client.put_json(&path, &pod)?;
    Ok(format!("pod/{name} created"))
}

pub fn expose_resource(
    kubeconfig: &Path,
    resource: &str,
    namespace: &str,
    name: &str,
    port: u16,
    target_port: Option<u16>,
    svc_type: &str,
) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (plural, api_prefix, _) = resolve_resource(resource)?;
    let src_path = format!("{api_prefix}/namespaces/{namespace}/{plural}/{name}");
    let src = client.get_json(&src_path)?;
    let selector = src["spec"]["selector"]["matchLabels"]
        .as_object()
        .or_else(|| src["metadata"]["labels"].as_object())
        .cloned()
        .unwrap_or_default();
    let svc = json!({
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {
            "name": name,
            "namespace": namespace
        },
        "spec": {
            "type": svc_type,
            "selector": Value::Object(selector),
            "ports": [{
                "port": port,
                "targetPort": target_port.unwrap_or(port),
                "protocol": "TCP"
            }]
        }
    });
    let path = format!("/api/v1/namespaces/{namespace}/services/{name}");
    client.put_json(&path, &svc)?;
    Ok(format!("service/{name} exposed"))
}

pub fn cordon_node(kubeconfig: &Path, node: &str, unschedulable: bool) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let path = format!("/api/v1/nodes/{node}");
    let mut object = client.get_json(&path)?;
    object["spec"]["unschedulable"] = json!(unschedulable);
    client.put_json(&path, &object)?;
    let verb = if unschedulable { "cordoned" } else { "uncordoned" };
    Ok(format!("node/{node} {verb}"))
}

pub fn cluster_info(kubeconfig: &Path) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let version = client.get_json("/version")?;
    let gv = version["gitVersion"].as_str().unwrap_or("unknown");
    Ok(format!(
        "Kubernetes control plane is running at https://{} (HTTP/3 QUIC, {gv})",
        client.addr
    ))
}

pub fn api_versions(kubeconfig: &Path) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let mut versions = vec!["v1".to_string()];
    if let Ok(groups) = client.get_json("/apis") {
        for g in groups["groups"].as_array().into_iter().flatten() {
            for v in g["versions"].as_array().into_iter().flatten() {
                if let Some(gv) = v["groupVersion"].as_str() {
                    versions.push(gv.to_string());
                }
            }
        }
    }
    versions.sort();
    Ok(versions.join("\n"))
}

pub fn api_resources(kubeconfig: &Path) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let mut lines = vec!["NAME\tAPIVERSION\tNAMESPACED\tKIND".to_string()];
    let mut gvs = vec!["/api/v1".to_string()];
    if let Ok(groups) = client.get_json("/apis") {
        for g in groups["groups"].as_array().into_iter().flatten() {
            if let Some(gv) = g["preferredVersion"]["groupVersion"].as_str() {
                gvs.push(format!("/apis/{gv}"));
            }
        }
    }
    for path in gvs {
        if let Ok(list) = client.get_json(&path) {
            let gv = list["groupVersion"].as_str().unwrap_or("");
            for r in list["resources"].as_array().into_iter().flatten() {
                let name = r["name"].as_str().unwrap_or("");
                let ns = r["namespaced"].as_bool().unwrap_or(false);
                let kind = r["kind"].as_str().unwrap_or("");
                lines.push(format!("{name}\t{gv}\t{ns}\t{kind}"));
            }
        }
    }
    Ok(align_columns(&lines))
}

pub fn auth_whoami(kubeconfig: &Path) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let body = client.get_json("/apis/authentication.k8s.io/v1/selfsubjectreviews")?;
    let user = body["status"]["userInfo"]["username"].as_str().unwrap_or("");
    let groups: Vec<&str> = body["status"]["userInfo"]["groups"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    Ok(format!("Username: {user}\nGroups:   {}", groups.join(", ")))
}

pub fn config_cmd(kubeconfig: &Path, sub: &str) -> Result<String, ApiError> {
    let text = std::fs::read_to_string(kubeconfig)
        .map_err(|err| ApiError::message(format!("read {}: {err}", kubeconfig.display())))?;
    match sub {
        "view" => Ok(text.trim_end().to_string()),
        "current-context" => {
            let doc: Value = serde_yaml::from_str(&text).map_err(ApiError::message)?;
            Ok(doc["current-context"].as_str().unwrap_or("").to_string())
        }
        "get-contexts" => {
            let doc: Value = serde_yaml::from_str(&text).map_err(ApiError::message)?;
            let current = doc["current-context"].as_str().unwrap_or("");
            let mut lines = vec!["CURRENT\tNAME\tCLUSTER\tAUTHINFO".to_string()];
            for ctx in doc["contexts"].as_array().into_iter().flatten() {
                let name = ctx["name"].as_str().unwrap_or("");
                let cluster = ctx["context"]["cluster"].as_str().unwrap_or("");
                let user = ctx["context"]["user"].as_str().unwrap_or("");
                let star = if name == current { "*" } else { "" };
                lines.push(format!("{star}\t{name}\t{cluster}\t{user}"));
            }
            Ok(align_columns(&lines))
        }
        other => Err(ApiError::message(format!("unsupported config subcommand: {other}"))),
    }
}

fn cpu_nano(raw: &str) -> Option<u64> {
    raw.strip_suffix('n')
        .and_then(|v| v.parse::<u64>().ok())
        .or_else(|| raw.strip_suffix('m').and_then(|v| v.parse::<u64>().ok()).map(|m| m * 1_000_000))
        .or_else(|| raw.parse::<u64>().ok().map(|c| c * 1_000_000_000))
}

/// Metrics API quantities are nanocores (`123n`); kubectl prints millicores (`123m`).
fn format_cpu(raw: &str) -> String {
    match cpu_nano(raw) {
        Some(n) => format!("{}m", n / 1_000_000),
        None => raw.to_string(),
    }
}

/// Usage as a whole percent of `allocatable`, like upstream `kubectl top nodes`.
fn percent_of(used: Option<u64>, allocatable: Option<u64>) -> String {
    match (used, allocatable) {
        (Some(used), Some(total)) if total > 0 => format!("{}%", used * 100 / total),
        _ => "<unknown>".into(),
    }
}

/// Metrics API memory is in Ki (`123Ki`); kubectl prints Mi (`123Mi`).
fn format_memory(raw: &str) -> String {
    match raw.strip_suffix("Ki").and_then(|v| v.parse::<u64>().ok()) {
        Some(ki) => format!("{}Mi", ki / 1024),
        None => raw.to_string(),
    }
}

pub fn top(
    kubeconfig: &Path,
    resource: &str,
    name: Option<&str>,
    namespace: Option<&str>,
    no_headers: bool,
) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let keep = |item: &Value| name.is_none_or(|n| item["metadata"]["name"].as_str() == Some(n));
    let finish = |lines: Vec<String>| {
        if lines.len() == 1 {
            if let Some(n) = name {
                return Err(ApiError::message(format!("{resource} \"{n}\" not found")));
            }
        }
        let text = align_columns(&lines);
        Ok(if no_headers {
            text.lines().skip(1).collect::<Vec<_>>().join("\n")
        } else {
            text
        })
    };
    match resource {
        "nodes" | "node" | "no" => {
            let list = client.get_json("/apis/metrics.k8s.io/v1beta1/nodes")?;
            let nodes = client.get_json("/api/v1/nodes")?;
            let allocatable = |name: &str| {
                nodes["items"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|n| n["metadata"]["name"].as_str() == Some(name))
                    .map(|n| n["status"]["allocatable"].clone())
                    .unwrap_or(Value::Null)
            };
            let mut lines =
                vec!["NAME\tCPU(cores)\tCPU(%)\tMEMORY(bytes)\tMEMORY(%)".to_string()];
            for item in list["items"].as_array().into_iter().flatten().filter(|i| keep(i)) {
                let name = item["metadata"]["name"].as_str().unwrap_or("");
                let cpu_raw = item["usage"]["cpu"].as_str().unwrap_or("0");
                let mem_raw = item["usage"]["memory"].as_str().unwrap_or("0");
                let alloc = allocatable(name);
                let cpu_pct = percent_of(
                    cpu_nano(cpu_raw).map(|n| n / 1_000_000),
                    alloc["cpu"].as_str().and_then(crate::cri::parse_cpu_milli),
                );
                let mem_pct = percent_of(
                    crate::cri::parse_mem_bytes(mem_raw),
                    alloc["memory"].as_str().and_then(crate::cri::parse_mem_bytes),
                );
                let cpu = format_cpu(cpu_raw);
                let mem = format_memory(mem_raw);
                lines.push(format!("{name}\t{cpu}\t{cpu_pct}\t{mem}\t{mem_pct}"));
            }
            finish(lines)
        }
        "pods" | "pod" | "po" => {
            let path = match namespace {
                Some(ns) => format!("/apis/metrics.k8s.io/v1beta1/namespaces/{ns}/pods"),
                None => "/apis/metrics.k8s.io/v1beta1/pods".to_string(),
            };
            let list = client.get_json(&path)?;
            let all = namespace.is_none();
            let header = "NAME\tCPU(cores)\tMEMORY(bytes)";
            let mut lines = vec![if all { format!("NAMESPACE\t{header}") } else { header.to_string() }];
            for item in list["items"].as_array().into_iter().flatten().filter(|i| keep(i)) {
                let ns = item["metadata"]["namespace"].as_str().unwrap_or("");
                let name = item["metadata"]["name"].as_str().unwrap_or("");
                let containers = item["containers"].as_array().cloned().unwrap_or_default();
                let cpu_nanos: u64 = containers
                    .iter()
                    .filter_map(|c| cpu_nano(c["usage"]["cpu"].as_str().unwrap_or("0")))
                    .sum();
                let mem_bytes: u64 = containers
                    .iter()
                    .filter_map(|c| crate::cri::parse_mem_bytes(c["usage"]["memory"].as_str().unwrap_or("0")))
                    .sum();
                let cpu = format_cpu(&format!("{cpu_nanos}n"));
                let mem = format!("{}Mi", mem_bytes / (1024 * 1024));
                lines.push(if all {
                    format!("{ns}\t{name}\t{cpu}\t{mem}")
                } else {
                    format!("{name}\t{cpu}\t{mem}")
                });
            }
            finish(lines)
        }
        other => Err(ApiError::message(format!("unsupported top resource: {other} (use nodes or pods)"))),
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
        let path = object_path_resolved(&client, &object)?;
        let (status, _) = client.put_json(&path, &object)?;
        let kind = object["kind"].as_str().unwrap_or("Object");
        let name = object["metadata"]["name"].as_str().unwrap_or("");
        let verb = if status == 201 { "created" } else { "configured" };
        lines.push(format!("{kind}/{name} {verb}"));
    }
    Ok(lines.join("\n"))
}

/// Prefer the built-in/local CRD table, then fall back to live API discovery so
/// `kubectl apply` works for server-registered CRDs (e.g. CiliumLoadBalancerIPPool).
fn object_path_resolved(client: &Client, object: &Value) -> Result<String, ApiError> {
    match object_path(object) {
        Ok(path) => Ok(path),
        Err(_) => discover_object_path(client, object),
    }
}

fn discover_object_path(client: &Client, object: &Value) -> Result<String, ApiError> {
    let kind = object["kind"].as_str().unwrap_or("");
    let api_version = object["apiVersion"].as_str().unwrap_or("v1");
    let name = object["metadata"]["name"]
        .as_str()
        .filter(|n| !n.is_empty())
        .ok_or_else(|| ApiError::message("metadata.name is required"))?;
    let namespace = object["metadata"]["namespace"].as_str().unwrap_or("default");
    if kind.is_empty() {
        return Err(ApiError::message("kind is required"));
    }
    let list_path = if let Some((group, version)) = api_version.split_once('/') {
        format!("/apis/{group}/{version}")
    } else {
        format!("/api/{api_version}")
    };
    let discovery = client.get_json(&list_path)?;
    let resource = discovery["resources"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|r| {
            r["kind"].as_str() == Some(kind)
                && r["name"]
                    .as_str()
                    .is_some_and(|n| !n.contains('/'))
        })
        .ok_or_else(|| ApiError::message(format!("unsupported kind {kind}")))?;
    let plural = resource["name"]
        .as_str()
        .ok_or_else(|| ApiError::message(format!("discovery missing name for kind {kind}")))?;
    let namespaced = resource["namespaced"].as_bool().unwrap_or(true);
    if namespaced {
        if api_version == "v1" || !api_version.contains('/') {
            Ok(format!("/api/{api_version}/namespaces/{namespace}/{plural}/{name}"))
        } else {
            Ok(format!(
                "/apis/{api_version}/namespaces/{namespace}/{plural}/{name}"
            ))
        }
    } else if api_version == "v1" || !api_version.contains('/') {
        Ok(format!("/api/{api_version}/{plural}/{name}"))
    } else {
        Ok(format!("/apis/{api_version}/{plural}/{name}"))
    }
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
    if raw == "-" {
        let mut text = String::new();
        std::io::Read::read_to_string(&mut std::io::stdin(), &mut text)
            .map_err(|err| ApiError::message(format!("read stdin: {err}")))?;
        return Ok(text);
    }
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

pub(crate) fn apply_json_patch(target: &mut Value, patch: &Value) -> Result<(), ApiError> {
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

pub fn delete_file(kubeconfig: &Path, file: &Path, ignore_not_found: bool) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let text = read_manifest_source(file)?;
    let mut lines = Vec::new();
    for doc in serde_yaml::Deserializer::from_str(&text) {
        let object = Value::deserialize(doc).map_err(ApiError::message)?;
        if object.is_null() {
            continue;
        }
        let path = object_path_resolved(&client, &object)?;
        let (status, body) = client.request("DELETE", &path, b"", Duration::from_secs(10))?;
        if status == 404 && ignore_not_found {
            continue;
        }
        if status >= 400 {
            return Err(ApiError::Status {
                code: status,
                body: String::from_utf8_lossy(&body).to_string(),
            });
        }
        let kind = object["kind"].as_str().unwrap_or("Object");
        let name = object["metadata"]["name"].as_str().unwrap_or("");
        lines.push(format!("{kind}/{name} deleted"));
    }
    Ok(lines.join("\n"))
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

pub(crate) fn resolve_resource_live(client: &Client, resource: &str) -> Result<(String, String, bool), ApiError> {
    match resolve_resource(resource) {
        Ok((plural, prefix, namespaced)) => {
            Ok((plural.to_string(), prefix.to_string(), namespaced))
        }
        Err(_) => discover_resource(client, resource),
    }
}

fn discover_resource(client: &Client, resource: &str) -> Result<(String, String, bool), ApiError> {
    let lower = resource.to_ascii_lowercase();
    let (want_name, want_group) = match lower.split_once('.') {
        Some((name, group)) if group.contains('.') || group.ends_with("io") => {
            (name.to_string(), Some(group.to_string()))
        }
        _ => (lower, None),
    };
    let groups = client.get_json("/apis")?;
    for group in groups["groups"].as_array().into_iter().flatten() {
        let group_name = group["name"].as_str().unwrap_or("");
        if let Some(ref want) = want_group {
            if group_name != want {
                continue;
            }
        }
        // `/apis` preferredVersion list can omit secondary versions (e.g. v2alpha1);
        // `/apis/{group}` returns the full served set from dynamic CRDs.
        let detail = client
            .get_json(&format!("/apis/{group_name}"))
            .unwrap_or_else(|_| group.clone());
        let versions: Vec<String> = detail["versions"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|v| v["groupVersion"].as_str().map(str::to_string))
            .collect();
        for gv in versions {
            let Ok(list) = client.get_json(&format!("/apis/{gv}")) else {
                continue;
            };
            for r in list["resources"].as_array().into_iter().flatten() {
                let name = r["name"].as_str().unwrap_or("");
                if name.contains('/') {
                    continue;
                }
                let kind = r["kind"].as_str().unwrap_or("").to_ascii_lowercase();
                if name == want_name || kind == want_name {
                    let namespaced = r["namespaced"].as_bool().unwrap_or(true);
                    return Ok((name.to_string(), format!("/apis/{gv}"), namespaced));
                }
            }
        }
    }
    Err(ApiError::message(format!("unknown resource {resource}")))
}

fn resolve_resource(resource: &str) -> Result<(&'static str, &'static str, bool), ApiError> {
    let lower = resource.to_ascii_lowercase();
    let (plural, prefix, namespaced) = match lower.as_str() {
        "nodes" | "node" | "no" => ("nodes", "/api/v1", false),
        "namespaces" | "namespace" | "ns" => ("namespaces", "/api/v1", false),
        "configmaps" | "configmap" | "cm" => ("configmaps", "/api/v1", true),
        "secrets" | "secret" => ("secrets", "/api/v1", true),
        "pods" | "pod" | "po" => ("pods", "/api/v1", true),
        "services" | "service" | "svc" => ("services", "/api/v1", true),
        "endpoints" | "endpoint" | "ep" => ("endpoints", "/api/v1", true),
        "events" | "event" | "ev" => ("events", "/api/v1", true),
        "serviceaccounts" | "serviceaccount" | "sa" => ("serviceaccounts", "/api/v1", true),
        "persistentvolumes" | "persistentvolume" | "pv" => ("persistentvolumes", "/api/v1", false),
        "persistentvolumeclaims" | "persistentvolumeclaim" | "pvc" => ("persistentvolumeclaims", "/api/v1", true),
        "limitranges" | "limitrange" | "limits" => ("limitranges", "/api/v1", true),
        "resourcequotas" | "resourcequota" | "quota" => ("resourcequotas", "/api/v1", true),
        "replicationcontrollers" | "replicationcontroller" | "rc" => ("replicationcontrollers", "/api/v1", true),
        "podtemplates" | "podtemplate" => ("podtemplates", "/api/v1", true),
        "componentstatuses" | "componentstatus" | "cs" => ("componentstatuses", "/api/v1", false),
        "deployments" | "deployment" | "deploy" => ("deployments", "/apis/apps/v1", true),
        "daemonsets" | "daemonset" | "ds" => ("daemonsets", "/apis/apps/v1", true),
        "replicasets" | "replicaset" | "rs" => ("replicasets", "/apis/apps/v1", true),
        "statefulsets" | "statefulset" | "sts" => ("statefulsets", "/apis/apps/v1", true),
        "jobs" | "job" => ("jobs", "/apis/batch/v1", true),
        "cronjobs" | "cronjob" | "cj" => ("cronjobs", "/apis/batch/v1", true),
        "ingresses" | "ingress" | "ing" => ("ingresses", "/apis/networking.k8s.io/v1", true),
        "ingressclasses" | "ingressclass" => ("ingressclasses", "/apis/networking.k8s.io/v1", false),
        "networkpolicies" | "networkpolicy" | "netpol" => ("networkpolicies", "/apis/networking.k8s.io/v1", true),
        "endpointslices" | "endpointslice" => ("endpointslices", "/apis/discovery.k8s.io/v1", true),
        "storageclasses" | "storageclass" | "sc" => ("storageclasses", "/apis/storage.k8s.io/v1", false),
        "csidrivers" | "csidriver" => ("csidrivers", "/apis/storage.k8s.io/v1", false),
        "csinodes" | "csinode" => ("csinodes", "/apis/storage.k8s.io/v1", false),
        "csistoragecapacities" | "csistoragecapacity" => ("csistoragecapacities", "/apis/storage.k8s.io/v1", true),
        "volumeattachments" | "volumeattachment" => ("volumeattachments", "/apis/storage.k8s.io/v1", false),
        "clusterroles" | "clusterrole" => ("clusterroles", "/apis/rbac.authorization.k8s.io/v1", false),
        "clusterrolebindings" | "clusterrolebinding" => ("clusterrolebindings", "/apis/rbac.authorization.k8s.io/v1", false),
        "roles" | "role" => ("roles", "/apis/rbac.authorization.k8s.io/v1", true),
        "rolebindings" | "rolebinding" => ("rolebindings", "/apis/rbac.authorization.k8s.io/v1", true),
        "priorityclasses" | "priorityclass" | "pc" => ("priorityclasses", "/apis/scheduling.k8s.io/v1", false),
        "runtimeclasses" | "runtimeclass" => ("runtimeclasses", "/apis/node.k8s.io/v1", false),
        "horizontalpodautoscalers" | "horizontalpodautoscaler" | "hpa" => ("horizontalpodautoscalers", "/apis/autoscaling/v2", true),
        "poddisruptionbudgets" | "poddisruptionbudget" | "pdb" => ("poddisruptionbudgets", "/apis/policy/v1", true),
        "leases" | "lease" => ("leases", "/apis/coordination.k8s.io/v1", true),
        "certificatesigningrequests" | "certificatesigningrequest" | "csr" => ("certificatesigningrequests", "/apis/certificates.k8s.io/v1", false),
        "mutatingwebhookconfigurations" | "mutatingwebhookconfiguration" => ("mutatingwebhookconfigurations", "/apis/admissionregistration.k8s.io/v1", false),
        "validatingwebhookconfigurations" | "validatingwebhookconfiguration" => ("validatingwebhookconfigurations", "/apis/admissionregistration.k8s.io/v1", false),
        "customresourcedefinitions" | "customresourcedefinition" | "crd" | "crds" => {
            ("customresourcedefinitions", "/apis/apiextensions.k8s.io/v1", false)
        }
        "apiservices" | "apiservice" => ("apiservices", "/apis/apiregistration.k8s.io/v1", false),
        other => return Err(ApiError::message(format!("unknown resource {other}"))),
    };
    Ok((plural, prefix, namespaced))
}

/// Render a list (or a `{kind: XList, items: [obj]}` wrapper) like upstream kubectl's
/// server-side printers: same columns, wide-only columns behind `-o wide`, and a
/// leading NAMESPACE column only for `-A`.
pub(crate) fn table(list: &Value, wide: bool, show_namespace: bool) -> String {
    if list["items"].as_array().is_none() {
        return list.to_string();
    }
    align_columns(&table_lines(list, wide, show_namespace))
}

/// Header plus one tab-separated line per item.
fn table_lines(list: &Value, wide: bool, show_namespace: bool) -> Vec<String> {
    let Some(items) = list["items"].as_array() else {
        return Vec::new();
    };
    let kind = list["kind"].as_str().unwrap_or("").trim_end_matches("List");
    let mut sorted: Vec<&Value> = items.iter().collect();
    if kind == "Event" {
        sorted.sort_by_key(|item| event_sort_key(item));
    } else {
        sorted.sort_by_key(|item| {
            let meta = &item["metadata"];
            (
                meta["namespace"].as_str().unwrap_or(""),
                meta["name"].as_str().unwrap_or(""),
            )
        });
    }
    let mut lines = Vec::new();
    let (headers, _) = object_row(kind, &Value::Null, wide);
    lines.push(join_row(show_namespace, "NAMESPACE", &headers));
    for item in sorted {
        let (_, cells) = object_row(kind, item, wide);
        let ns = item["metadata"]["namespace"].as_str().unwrap_or("");
        lines.push(join_row(show_namespace, ns, &cells));
    }
    lines
}

/// One watch event as a row aligned to the columns of the initial table.
fn watch_row(object: &Value, wide: bool, show_namespace: bool, widths: &[usize]) -> String {
    let kind = object["kind"].as_str().unwrap_or("");
    let (_, cells) = object_row(kind, object, wide);
    let ns = object["metadata"]["namespace"].as_str().unwrap_or("");
    pad_row(&join_row(show_namespace, ns, &cells), widths)
}

fn join_row<S: AsRef<str>>(show_namespace: bool, namespace: &str, cells: &[S]) -> String {
    let mut out: Vec<&str> = Vec::with_capacity(cells.len() + 1);
    if show_namespace {
        out.push(namespace);
    }
    out.extend(cells.iter().map(AsRef::as_ref));
    out.join("\t")
}

fn str_or<'a>(v: &'a Value, default: &'a str) -> &'a str {
    v.as_str().filter(|s| !s.is_empty()).unwrap_or(default)
}

fn count(v: &Value) -> String {
    v.as_u64().unwrap_or(0).to_string()
}

/// Headers and cells for one object of `kind`; `item` may be `Null` to get headers only.
fn object_row(kind: &str, item: &Value, wide: bool) -> (Vec<&'static str>, Vec<String>) {
    let meta = &item["metadata"];
    let name = meta["name"].as_str().unwrap_or("").to_string();
    let age = format_age(meta["creationTimestamp"].as_str().unwrap_or(""));
    let spec = &item["spec"];
    let status = &item["status"];
    let (mut headers, mut cells, wide_headers, wide_cells): (Vec<&str>, Vec<String>, Vec<&str>, Vec<String>) =
        match kind {
            "Node" => {
                let info = &status["nodeInfo"];
                let mut st = node_status(item);
                if spec["unschedulable"].as_bool() == Some(true) {
                    st.push_str(",SchedulingDisabled");
                }
                (
                    vec!["NAME", "STATUS", "ROLES", "AGE", "VERSION"],
                    vec![name, st, node_roles(item), age, str_or(&info["kubeletVersion"], "").into()],
                    vec!["INTERNAL-IP", "EXTERNAL-IP", "OS-IMAGE", "KERNEL-VERSION", "CONTAINER-RUNTIME"],
                    vec![
                        node_internal_ip(item).into(),
                        node_address(item, "ExternalIP"),
                        str_or(&info["osImage"], "<unknown>").into(),
                        str_or(&info["kernelVersion"], "<unknown>").into(),
                        str_or(&info["containerRuntimeVersion"], "<unknown>").into(),
                    ],
                )
            }
            "Pod" => {
                let gates = spec["readinessGates"].as_array().map(Vec::len).unwrap_or(0);
                let gates = if gates == 0 {
                    "<none>".to_string()
                } else {
                    let ready = spec["readinessGates"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|g| {
                            status["conditions"].as_array().into_iter().flatten().any(|c| {
                                c["type"] == g["conditionType"] && c["status"] == "True"
                            })
                        })
                        .count();
                    format!("{ready}/{gates}")
                };
                (
                    vec!["NAME", "READY", "STATUS", "RESTARTS", "AGE"],
                    vec![name, pod_ready_cells(item), pod_status(item), pod_restarts(item), age],
                    vec!["IP", "NODE", "NOMINATED NODE", "READINESS GATES"],
                    vec![
                        str_or(&status["podIP"], "<none>").into(),
                        str_or(&spec["nodeName"], "<none>").into(),
                        str_or(&status["nominatedNodeName"], "<none>").into(),
                        gates,
                    ],
                )
            }
            "Namespace" => (
                vec!["NAME", "STATUS", "AGE"],
                vec![name, str_or(&status["phase"], "Active").into(), age],
                vec![],
                vec![],
            ),
            "Deployment" => {
                let desired = spec["replicas"].as_u64().unwrap_or(1);
                (
                    vec!["NAME", "READY", "UP-TO-DATE", "AVAILABLE", "AGE"],
                    vec![
                        name,
                        format!("{}/{desired}", status["readyReplicas"].as_u64().unwrap_or(0)),
                        count(&status["updatedReplicas"]),
                        count(&status["availableReplicas"]),
                        age,
                    ],
                    vec!["CONTAINERS", "IMAGES", "SELECTOR"],
                    workload_wide(item, true),
                )
            }
            "ReplicaSet" => (
                vec!["NAME", "DESIRED", "CURRENT", "READY", "AGE"],
                vec![
                    name,
                    spec["replicas"].as_u64().unwrap_or(1).to_string(),
                    count(&status["replicas"]),
                    count(&status["readyReplicas"]),
                    age,
                ],
                vec!["CONTAINERS", "IMAGES", "SELECTOR"],
                workload_wide(item, true),
            ),
            "StatefulSet" => (
                vec!["NAME", "READY", "AGE"],
                vec![
                    name,
                    format!(
                        "{}/{}",
                        status["readyReplicas"].as_u64().unwrap_or(0),
                        spec["replicas"].as_u64().unwrap_or(1)
                    ),
                    age,
                ],
                vec!["CONTAINERS", "IMAGES"],
                workload_wide(item, false),
            ),
            "DaemonSet" => (
                vec!["NAME", "DESIRED", "CURRENT", "READY", "UP-TO-DATE", "AVAILABLE", "NODE SELECTOR", "AGE"],
                vec![
                    name,
                    count(&status["desiredNumberScheduled"]),
                    count(&status["currentNumberScheduled"]),
                    count(&status["numberReady"]),
                    count(&status["updatedNumberScheduled"]),
                    count(&status["numberAvailable"]),
                    key_values(&spec["template"]["spec"]["nodeSelector"]),
                    age,
                ],
                vec!["CONTAINERS", "IMAGES", "SELECTOR"],
                workload_wide(item, true),
            ),
            "Service" => (
                vec!["NAME", "TYPE", "CLUSTER-IP", "EXTERNAL-IP", "PORT(S)", "AGE"],
                vec![
                    name,
                    str_or(&spec["type"], "ClusterIP").into(),
                    str_or(&spec["clusterIP"], "<none>").into(),
                    service_external_ip(item),
                    service_ports(item),
                    age,
                ],
                vec!["SELECTOR"],
                vec![key_values(&spec["selector"])],
            ),
            "ConfigMap" => {
                let n = item["data"].as_object().map(|m| m.len()).unwrap_or(0)
                    + item["binaryData"].as_object().map(|m| m.len()).unwrap_or(0);
                (vec!["NAME", "DATA", "AGE"], vec![name, n.to_string(), age], vec![], vec![])
            }
            "Secret" => {
                let n = item["data"].as_object().map(|m| m.len()).unwrap_or(0);
                (
                    vec!["NAME", "TYPE", "DATA", "AGE"],
                    vec![name, str_or(&item["type"], "Opaque").into(), n.to_string(), age],
                    vec![],
                    vec![],
                )
            }
            "Ingress" => {
                let hosts: Vec<&str> = spec["rules"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|r| r["host"].as_str())
                    .collect();
                let ports = if spec["tls"].as_array().is_some_and(|t| !t.is_empty()) {
                    "80, 443"
                } else {
                    "80"
                };
                (
                    vec!["NAME", "CLASS", "HOSTS", "ADDRESS", "PORTS", "AGE"],
                    vec![
                        name,
                        str_or(&spec["ingressClassName"], "<none>").into(),
                        if hosts.is_empty() { "*".into() } else { hosts.join(",") },
                        lb_addresses(item).unwrap_or_default(),
                        ports.into(),
                        age,
                    ],
                    vec![],
                    vec![],
                )
            }
            "Event" => (
                vec!["LAST SEEN", "TYPE", "REASON", "OBJECT", "MESSAGE"],
                event_cells(item),
                vec![],
                vec![],
            ),
            _ => (vec!["NAME", "AGE"], vec![name, age], vec![], vec![]),
        };
    if wide {
        headers.extend(wide_headers);
        cells.extend(wide_cells);
    }
    (headers, cells)
}

fn node_address(node: &Value, kind: &str) -> String {
    node["status"]["addresses"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|a| a["type"] == kind)
        .filter_map(|a| a["address"].as_str())
        .next()
        .unwrap_or("<none>")
        .to_string()
}

fn key_values(map: &Value) -> String {
    let Some(map) = map.as_object().filter(|m| !m.is_empty()) else {
        return "<none>".into();
    };
    let mut pairs: Vec<String> = map
        .iter()
        .map(|(k, v)| format!("{k}={}", v.as_str().unwrap_or("")))
        .collect();
    pairs.sort();
    pairs.join(",")
}

/// CONTAINERS, IMAGES and (optionally) SELECTOR for workload `-o wide`.
fn workload_wide(item: &Value, with_selector: bool) -> Vec<String> {
    let containers = item["spec"]["template"]["spec"]["containers"].as_array();
    let names: Vec<&str> = containers
        .into_iter()
        .flatten()
        .filter_map(|c| c["name"].as_str())
        .collect();
    let images: Vec<&str> = containers
        .into_iter()
        .flatten()
        .filter_map(|c| c["image"].as_str())
        .collect();
    let mut cells = vec![names.join(","), images.join(",")];
    if with_selector {
        cells.push(key_values(&item["spec"]["selector"]["matchLabels"]));
    }
    cells
}

fn lb_addresses(item: &Value) -> Option<String> {
    let ingress: Vec<&str> = item["status"]["loadBalancer"]["ingress"]
        .as_array()?
        .iter()
        .filter_map(|i| i["ip"].as_str().or_else(|| i["hostname"].as_str()))
        .collect();
    (!ingress.is_empty()).then(|| ingress.join(","))
}

fn service_external_ip(svc: &Value) -> String {
    let spec = &svc["spec"];
    let external: Vec<&str> = spec["externalIPs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    match spec["type"].as_str().unwrap_or("ClusterIP") {
        "ExternalName" => str_or(&spec["externalName"], "<none>").into(),
        "LoadBalancer" => {
            let mut all: Vec<String> = lb_addresses(svc).into_iter().collect();
            all.extend(external.iter().map(|s| s.to_string()));
            if all.is_empty() {
                "<pending>".into()
            } else {
                all.join(",")
            }
        }
        _ if !external.is_empty() => external.join(","),
        _ => "<none>".into(),
    }
}

fn service_ports(svc: &Value) -> String {
    let ports: Vec<String> = svc["spec"]["ports"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|p| {
            let proto = p["protocol"].as_str().unwrap_or("TCP");
            match p["nodePort"].as_u64() {
                Some(node) => format!("{}:{node}/{proto}", p["port"]),
                None => format!("{}/{proto}", p["port"]),
            }
        })
        .collect();
    if ports.is_empty() {
        "<none>".into()
    } else {
        ports.join(",")
    }
}

/// Pod STATUS as upstream `printPod` reports it (waiting/terminated reasons, Init:…, Terminating).
pub(crate) fn pod_status(pod: &Value) -> String {
    let status = &pod["status"];
    let mut reason = str_or(&status["reason"], str_or(&status["phase"], "Pending")).to_string();
    let init_total = pod["spec"]["initContainers"].as_array().map(Vec::len).unwrap_or(0);
    let mut initializing = false;
    for (i, c) in status["initContainerStatuses"].as_array().into_iter().flatten().enumerate() {
        let state = &c["state"];
        if state["terminated"]["exitCode"].as_i64() == Some(0) {
            continue;
        }
        initializing = true;
        if state["terminated"].is_object() {
            let t = &state["terminated"];
            reason = match t["reason"].as_str().filter(|r| !r.is_empty()) {
                Some(r) => format!("Init:{r}"),
                None if t["signal"].as_i64().unwrap_or(0) != 0 => format!("Init:Signal:{}", t["signal"]),
                None => format!("Init:ExitCode:{}", t["exitCode"]),
            };
        } else if let Some(r) = state["waiting"]["reason"]
            .as_str()
            .filter(|r| !r.is_empty() && *r != "PodInitializing")
        {
            reason = format!("Init:{r}");
        } else {
            reason = format!("Init:{i}/{init_total}");
        }
        break;
    }
    if !initializing {
        let mut has_running = false;
        for c in status["containerStatuses"].as_array().into_iter().flatten().rev() {
            let state = &c["state"];
            if let Some(r) = state["waiting"]["reason"].as_str().filter(|r| !r.is_empty()) {
                reason = r.to_string();
            } else if state["terminated"].is_object() {
                let t = &state["terminated"];
                reason = match t["reason"].as_str().filter(|r| !r.is_empty()) {
                    Some(r) => r.to_string(),
                    None if t["signal"].as_i64().unwrap_or(0) != 0 => format!("Signal:{}", t["signal"]),
                    None => format!("ExitCode:{}", t["exitCode"]),
                };
            } else if state["running"].is_object() && c["ready"] == true {
                has_running = true;
            }
        }
        if reason == "Completed" && has_running {
            let ready = status["conditions"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|c| c["type"] == "Ready" && c["status"] == "True");
            reason = if ready { "Running" } else { "NotReady" }.into();
        }
    }
    if pod["metadata"]["deletionTimestamp"].is_string() {
        reason = if status["reason"] == "NodeLost" { "Unknown" } else { "Terminating" }.into();
    }
    reason
}

/// RESTARTS as upstream prints it: total restarts, plus `(5m ago)` for the latest one.
fn pod_restarts(pod: &Value) -> String {
    let mut total = 0;
    let mut last: Option<u64> = None;
    for c in pod["status"]["containerStatuses"].as_array().into_iter().flatten() {
        total += c["restartCount"].as_u64().unwrap_or(0);
        if let Some(t) = c["lastState"]["terminated"]["finishedAt"]
            .as_str()
            .and_then(parse_rfc3339_secs)
        {
            last = Some(last.map_or(t, |l| l.max(t)));
        }
    }
    match last {
        Some(t) if total > 0 => {
            let ts = format_rfc3339_secs(t);
            format!("{total} ({} ago)", format_age(&ts))
        }
        _ => total.to_string(),
    }
}

fn format_rfc3339_secs(secs: u64) -> String {
    let days = (secs / 86400) as i64;
    let rem = secs % 86400;
    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

fn event_last_seen(item: &Value) -> &str {
    item["lastTimestamp"]
        .as_str()
        .filter(|s| !s.is_empty())
        .or_else(|| item["eventTime"].as_str().filter(|s| !s.is_empty()))
        .or_else(|| item["metadata"]["creationTimestamp"].as_str())
        .unwrap_or("")
}

fn event_sort_key(item: &Value) -> u64 {
    parse_rfc3339_secs(event_last_seen(item)).unwrap_or(0)
}

fn event_cells(item: &Value) -> Vec<String> {
    let age = format_age(event_last_seen(item));
    let typ = item["type"].as_str().unwrap_or("Normal");
    let reason = item["reason"].as_str().unwrap_or("");
    let regarding = item
        .get("involvedObject")
        .or_else(|| item.get("regarding"))
        .unwrap_or(&Value::Null);
    let obj_kind = regarding["kind"].as_str().unwrap_or("");
    let obj_name = regarding["name"].as_str().unwrap_or("");
    let obj = if obj_kind.is_empty() {
        obj_name.to_string()
    } else {
        format!("{}/{obj_name}", obj_kind.to_lowercase())
    };
    let msg = item["message"]
        .as_str()
        .or_else(|| item["note"].as_str())
        .unwrap_or("");
    vec![age, typ.into(), reason.into(), obj, msg.into()]
}

fn pod_ready_cells(pod: &Value) -> String {
    let statuses = pod["status"]["containerStatuses"].as_array();
    let total = statuses
        .map(|s| s.len())
        .filter(|n| *n > 0)
        .unwrap_or_else(|| {
            pod["spec"]["containers"]
                .as_array()
                .map(|c| c.len())
                .unwrap_or(0)
        });
    let ready = statuses
        .map(|s| s.iter().filter(|c| c["ready"] == true).count())
        .unwrap_or(0);
    format!("{ready}/{total}")
}

fn format_age(rfc3339: &str) -> String {
    let Some(then) = parse_rfc3339_secs(rfc3339) else {
        return "<unknown>".to_string();
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(then);
    let diff = now.saturating_sub(then);
    if diff < 60 {
        format!("{diff}s")
    } else if diff < 3600 {
        format!("{}m", diff / 60)
    } else if diff < 86400 {
        format!("{}h", diff / 3600)
    } else {
        format!("{}d", diff / 86400)
    }
}

pub(crate) fn parse_rfc3339_secs(s: &str) -> Option<u64> {
    if s.len() < 19 {
        return None;
    }
    let y: i64 = s.get(0..4)?.parse().ok()?;
    let mo: i64 = s.get(5..7)?.parse().ok()?;
    let d: i64 = s.get(8..10)?.parse().ok()?;
    let h: i64 = s.get(11..13)?.parse().ok()?;
    let mi: i64 = s.get(14..16)?.parse().ok()?;
    let se: i64 = s.get(17..19)?.parse().ok()?;
    let y = if mo <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let mp = if mo > 2 { mo - 3 } else { mo + 9 } as u64;
    let doy = (153 * mp + 2) / 5 + d as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe as i64 - 719468;
    if days < 0 {
        return None;
    }
    Some((days as u64) * 86400 + (h as u64) * 3600 + (mi as u64) * 60 + (se as u64))
}

fn align_columns(lines: &[String]) -> String {
    let widths = column_widths(lines);
    lines
        .iter()
        .map(|line| pad_row(line, &widths))
        .collect::<Vec<_>>()
        .join("\n")
}

fn column_widths(lines: &[String]) -> Vec<usize> {
    let mut widths = Vec::new();
    for line in lines {
        for (i, cell) in line.split('\t').enumerate() {
            if widths.len() <= i {
                widths.push(0);
            }
            widths[i] = widths[i].max(cell.len());
        }
    }
    widths
}

/// Pad a tab-separated row to `widths`, three spaces between columns.
fn pad_row(line: &str, widths: &[usize]) -> String {
    let row: Vec<&str> = line.split('\t').collect();
    let mut out = String::new();
    for (i, cell) in row.iter().enumerate() {
        out.push_str(cell);
        if i + 1 < row.len() {
            let width = widths.get(i).copied().unwrap_or(0);
            out.push_str(&" ".repeat(width.saturating_sub(cell.len()) + 3));
        }
    }
    out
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_builds_restart_policy_env_labels_and_command() {
        let plain = run_pod_manifest("default", "t", "busybox", &RunOptions::default()).unwrap();
        assert_eq!(plain["metadata"]["labels"], json!({ "run": "t" }));
        assert!(plain["spec"].get("restartPolicy").is_none());

        let opts = RunOptions {
            restart: Some("never".into()),
            env: vec!["A=1".into(), "B=x=y".into()],
            labels: Some("app=t,tier=x".into()),
            args: vec!["sleep".into(), "3600".into()],
            ..Default::default()
        };
        let pod = run_pod_manifest("ns", "t", "busybox", &opts).unwrap();
        let c = &pod["spec"]["containers"][0];
        assert_eq!(pod["spec"]["restartPolicy"], "Never");
        assert_eq!(c["args"], json!(["sleep", "3600"]));
        assert!(c.get("command").is_none());
        assert_eq!(c["env"][1], json!({ "name": "B", "value": "x=y" }));
        assert_eq!(pod["metadata"]["labels"], json!({ "app": "t", "tier": "x" }));

        let cmd = RunOptions { command: true, args: vec!["sh".into()], ..Default::default() };
        let pod = run_pod_manifest("ns", "t", "busybox", &cmd).unwrap();
        assert_eq!(pod["spec"]["containers"][0]["command"], json!(["sh"]));

        for bad in [
            RunOptions { restart: Some("sometimes".into()), ..Default::default() },
            RunOptions { env: vec!["NOEQ".into()], ..Default::default() },
            RunOptions { command: true, ..Default::default() },
        ] {
            assert!(run_pod_manifest("ns", "t", "busybox", &bad).is_err());
        }
    }

    #[test]
    fn top_percent_of_allocatable() {
        assert_eq!(format_cpu("403514538n"), "403m");
        let milli = cpu_nano("403514538n").map(|n| n / 1_000_000);
        assert_eq!(percent_of(milli, crate::cri::parse_cpu_milli("2")), "20%");
        assert_eq!(
            percent_of(
                crate::cri::parse_mem_bytes("1467392Ki"),
                crate::cri::parse_mem_bytes("3952536Ki")
            ),
            "37%"
        );
        assert_eq!(percent_of(Some(1), None), "<unknown>");
    }

    #[test]
    fn resolve_resource_aliases() {
        assert_eq!(
            resolve_resource("po").unwrap(),
            ("pods", "/api/v1", true)
        );
        assert_eq!(
            resolve_resource("Nodes").unwrap(),
            ("nodes", "/api/v1", false)
        );
        assert_eq!(
            resolve_resource("deploy").unwrap(),
            ("deployments", "/apis/apps/v1", true)
        );
        assert_eq!(
            resolve_resource("crd").unwrap(),
            (
                "customresourcedefinitions",
                "/apis/apiextensions.k8s.io/v1",
                false
            )
        );
        assert_eq!(
            resolve_resource("svc").unwrap(),
            ("services", "/api/v1", true)
        );
        assert!(resolve_resource("not-a-resource").is_err());
    }

    #[test]
    fn format_cpu_and_memory() {
        assert_eq!(format_cpu("123000000n"), "123m");
        assert_eq!(format_cpu("250m"), "250m");
        assert_eq!(format_cpu("2"), "2000m");
        assert_eq!(format_cpu("bogus"), "bogus");

        assert_eq!(format_memory("2048Ki"), "2Mi");
        assert_eq!(format_memory("1024Ki"), "1Mi");
        assert_eq!(format_memory("512Mi"), "512Mi");
    }

    #[test]
    fn format_age_and_align_columns() {
        assert_eq!(format_age(""), "<unknown>");
        assert_eq!(format_age("not-a-date"), "<unknown>");

        // Far enough in the past that age should use day units.
        let age = format_age("2020-01-01T00:00:00Z");
        assert!(age.ends_with('d'), "expected day age, got {age}");

        let aligned = align_columns(&[
            "NAME\tSTATUS".to_string(),
            "a\tReady".to_string(),
            "longer\tNotReady".to_string(),
        ]);
        assert!(aligned.contains("NAME"));
        assert!(aligned.contains("longer"));
        let lines: Vec<_> = aligned.lines().collect();
        assert_eq!(lines.len(), 3);
        assert!(lines[0].starts_with("NAME"));
        assert!(lines[1].starts_with("a"));
    }

    #[test]
    fn table_formats_common_lists() {
        let nodes = json!({
            "kind": "NodeList",
            "items": [{
                "metadata": {
                    "name": "worker",
                    "creationTimestamp": "2020-01-01T00:00:00Z",
                    "labels": {"node-role.kubernetes.io/worker": ""}
                },
                "status": {
                    "conditions": [{"type": "Ready", "status": "True"}],
                    "addresses": [{"type": "InternalIP", "address": "10.0.0.1"}],
                    "nodeInfo": {
                        "kubeletVersion": "v1.0.0",
                        "osImage": "Linux",
                        "kernelVersion": "6.0",
                        "containerRuntimeVersion": "containerd"
                    }
                }
            }]
        });
        let narrow = table(&nodes, false, false);
        assert_eq!(
            narrow.lines().next().unwrap().split_whitespace().collect::<Vec<_>>(),
            ["NAME", "STATUS", "ROLES", "AGE", "VERSION"]
        );
        assert!(narrow.contains("v1.0.0"));
        assert!(narrow.contains("Ready"));
        assert!(narrow.contains("worker"));
        let wide = table(&nodes, true, false);
        assert!(wide.contains("10.0.0.1"));
        assert!(wide.starts_with("NAME"));
        assert!(wide.contains("INTERNAL-IP   EXTERNAL-IP   OS-IMAGE"));
        assert!(wide.contains("<none>"));

        let pods = json!({
            "kind": "PodList",
            "items": [{
                "metadata": {
                    "namespace": "default",
                    "name": "web",
                    "creationTimestamp": "2020-01-01T00:00:00Z"
                },
                "spec": {"nodeName": "worker", "containers": [{}]},
                "status": {
                    "phase": "Running",
                    "podIP": "10.244.0.2",
                    "containerStatuses": [{"ready": true}]
                }
            }]
        });
        let out = table(&pods, true, false);
        assert!(out.contains("web"));
        assert!(out.contains("1/1"));
        assert!(out.contains("10.244.0.2"));
        assert!(out.contains("NOMINATED NODE   READINESS GATES"));
        assert!(!out.contains("NAMESPACE"));
        let narrow = table(&pods, false, true);
        assert!(narrow.starts_with("NAMESPACE   NAME   READY   STATUS    RESTARTS   AGE"));
        assert!(!narrow.contains("10.244.0.2"));

        let empty = table(&json!({"kind": "PodList", "items": []}), false, true);
        assert!(empty.contains("NAMESPACE"));

        let fallback = table(&json!({"kind": "Status", "message": "nope"}), false, false);
        assert!(fallback.contains("nope"));
    }

    #[test]
    fn apply_json_patch_and_merge_json() {
        let mut target = json!({"metadata": {"labels": {"a": "1"}}, "spec": {"replicas": 1}});
        apply_json_patch(
            &mut target,
            &json!([
                {"op": "replace", "path": "/spec/replicas", "value": 3},
                {"op": "add", "path": "/metadata/labels/b", "value": "2"},
                {"op": "remove", "path": "/metadata/labels/a"}
            ]),
        )
        .unwrap();
        assert_eq!(target["spec"]["replicas"], 3);
        assert_eq!(target["metadata"]["labels"]["b"], "2");
        assert!(target["metadata"]["labels"].get("a").is_none());

        let mut arr = json!({"items": ["x"]});
        apply_json_patch(
            &mut arr,
            &json!([{"op": "add", "path": "/items/-", "value": "y"}]),
        )
        .unwrap();
        assert_eq!(arr["items"], json!(["x", "y"]));

        assert!(apply_json_patch(&mut target, &json!({"op": "add"})).is_err());
        assert!(apply_json_patch(
            &mut target,
            &json!([{"op": "move", "path": "/spec/replicas"}])
        )
        .is_err());

        let mut merged = json!({"a": 1, "nested": {"b": 2, "c": 3}});
        merge_json(
            &mut merged,
            &json!({"nested": {"b": 9, "c": null}, "d": 4}),
        );
        assert_eq!(merged["a"], 1);
        assert_eq!(merged["nested"]["b"], 9);
        assert!(merged["nested"].get("c").is_none());
        assert_eq!(merged["d"], 4);
    }

    #[test]
    fn table_event_namespace_and_workload_lists() {
        let ns = json!({
            "kind": "NamespaceList",
            "items": [{
                "metadata": {"name": "default", "creationTimestamp": "2020-01-01T00:00:00Z"},
                "status": {"phase": "Active"}
            }]
        });
        let out = table(&ns, false, false);
        assert!(out.contains("default"));
        assert!(out.contains("Active"));

        let events = json!({
            "kind": "EventList",
            "items": [{
                "metadata": {"namespace": "default", "creationTimestamp": "2020-01-01T00:00:00Z"},
                "lastTimestamp": "2020-01-02T00:00:00Z",
                "type": "Warning",
                "reason": "Failed",
                "involvedObject": {"kind": "Pod", "name": "web"},
                "message": "boom"
            }]
        });
        let out = table(&events, false, false);
        assert!(out.contains("Warning"));
        assert!(out.contains("Failed"));
        assert!(out.contains("pod/web"));
        assert!(out.contains("boom"));
        assert_eq!(
            event_last_seen(&events["items"][0]),
            "2020-01-02T00:00:00Z"
        );
        assert!(out.starts_with("LAST SEEN"));
        let lines = table_lines(&events, false, true);
        let widths = column_widths(&lines);
        let mut event = events["items"][0].clone();
        event["kind"] = json!("Event");
        event["metadata"]["namespace"] = json!("dev");
        let row = watch_row(&event, false, true, &widths);
        let header = align_columns(&lines);
        let header = header.lines().next().unwrap();
        assert_eq!(row.find("Warning"), header.find("TYPE"), "{header}\n{row}");
        event["metadata"]["namespace"] = json!("kube-system");
        assert!(watch_row(&event, false, true, &widths).starts_with("kube-system   "));

        let ds = json!({
            "kind": "DaemonSetList",
            "items": [{
                "metadata": {
                    "namespace": "kube-system",
                    "name": "agent",
                    "creationTimestamp": "2020-01-01T00:00:00Z"
                },
                "status": {
                    "desiredNumberScheduled": 2,
                    "currentNumberScheduled": 2,
                    "numberReady": 1,
                    "updatedNumberScheduled": 2,
                    "numberAvailable": 1
                }
            }]
        });
        assert!(table(&ds, false, false).contains("agent"));

        let deploy = json!({
            "kind": "DeploymentList",
            "items": [{
                "metadata": {
                    "namespace": "default",
                    "name": "web",
                    "creationTimestamp": "2020-01-01T00:00:00Z"
                },
                "spec": {"replicas": 3},
                "status": {
                    "readyReplicas": 2,
                    "updatedReplicas": 2,
                    "availableReplicas": 2
                }
            }]
        });
        let out = table(&deploy, false, false);
        assert!(out.contains("2/3"));

        let sts = json!({
            "kind": "StatefulSetList",
            "items": [{
                "metadata": {
                    "namespace": "default",
                    "name": "db",
                    "creationTimestamp": "2020-01-01T00:00:00Z"
                },
                "spec": {"replicas": 2},
                "status": {"readyReplicas": 1}
            }]
        });
        assert!(table(&sts, false, false).contains("1/2"));

        let generic = json!({
            "kind": "SecretList",
            "items": [{"metadata": {"namespace": "ns", "name": "tok"}}]
        });
        assert!(table(&generic, false, false).contains("tok"));
    }

    #[test]
    fn pod_status_and_restarts_follow_upstream() {
        let crash = json!({
            "status": {"phase": "Running", "containerStatuses": [{
                "restartCount": 3,
                "state": {"waiting": {"reason": "CrashLoopBackOff"}},
                "lastState": {"terminated": {"finishedAt": "2020-01-01T00:00:00Z"}}
            }]}
        });
        assert_eq!(pod_status(&crash), "CrashLoopBackOff");
        assert!(pod_restarts(&crash).starts_with("3 ("));
        assert!(pod_restarts(&crash).ends_with(" ago)"));

        let init = json!({
            "spec": {"initContainers": [{}, {}]},
            "status": {"phase": "Pending", "initContainerStatuses": [
                {"state": {"terminated": {"exitCode": 0}}},
                {"state": {"running": {}}}
            ]}
        });
        assert_eq!(pod_status(&init), "Init:1/2");

        let done = json!({"status": {"phase": "Succeeded", "containerStatuses": [
            {"state": {"terminated": {"reason": "Completed", "exitCode": 0}}}
        ]}});
        assert_eq!(pod_status(&done), "Completed");
        assert_eq!(pod_restarts(&done), "0");

        let deleting = json!({"metadata": {"deletionTimestamp": "x"}, "status": {"phase": "Running"}});
        assert_eq!(pod_status(&deleting), "Terminating");
        assert_eq!(format_rfc3339_secs(1_577_836_800), "2020-01-01T00:00:00Z");
    }

    #[test]
    fn node_and_pod_ready_helpers() {
        let node = json!({
            "metadata": {
                "labels": {
                    "node-role.kubernetes.io/control-plane": "",
                    "node-role.kubernetes.io/master": ""
                }
            },
            "status": {
                "conditions": [{"type": "Ready", "status": "True"}],
                "addresses": [{"type": "InternalIP", "address": "10.0.0.9"}]
            }
        });
        assert_eq!(node_status(&node), "Ready");
        assert_eq!(node_roles(&node), "control-plane,master");
        assert_eq!(node_internal_ip(&node), "10.0.0.9");
        assert_eq!(
            node_status(&json!({"status": {"conditions": []}})),
            "NotReady"
        );
        assert_eq!(node_roles(&json!({})), "<none>");

        assert_eq!(
            pod_ready_cells(&json!({
                "spec": {"containers": [{}, {}]},
                "status": {"containerStatuses": [{"ready": true}, {"ready": false}]}
            })),
            "1/2"
        );
        assert_eq!(
            pod_ready_cells(&json!({"spec": {"containers": [{}]}})),
            "0/1"
        );

        assert!(parse_rfc3339_secs("2020-01-01T00:00:00Z").is_some());
        assert!(parse_rfc3339_secs("short").is_none());

        assert_eq!(
            resolve_resource("hpa").unwrap(),
            ("horizontalpodautoscalers", "/apis/autoscaling/v2", true)
        );
        assert_eq!(
            resolve_resource("pdb").unwrap(),
            ("poddisruptionbudgets", "/apis/policy/v1", true)
        );
        assert_eq!(
            resolve_resource("ing").unwrap(),
            ("ingresses", "/apis/networking.k8s.io/v1", true)
        );
    }
}
