//! kubectl verbs that take several targets, selectors or a deadline: get, wait,
//! delete, drain, taint, set env and certificate approve/deny.

use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::kubectl::{resolve_resource_live, table};
use crate::{ApiError, Client};

const POLL: Duration = Duration::from_millis(500);

/// One `kind` or `kind/name` argument after resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub kind: String,
    pub name: Option<String>,
}

/// `pods`, `pods a b`, `deploy,svc`, `pod/a svc/b`.
pub fn parse_targets(args: &[String]) -> Result<Vec<Target>, ApiError> {
    let Some(first) = args.first() else {
        return Err(ApiError::message("you must specify the type of resource"));
    };
    if first.contains('/') {
        return args
            .iter()
            .map(|arg| match arg.split_once('/') {
                Some((kind, name)) if !kind.is_empty() && !name.is_empty() => Ok(Target {
                    kind: kind.to_string(),
                    name: Some(name.to_string()),
                }),
                _ => Err(ApiError::message(format!(
                    "arguments in resource/name form must have a single resource and name: {arg}"
                ))),
            })
            .collect();
    }
    let kinds: Vec<&str> = first.split(',').filter(|k| !k.is_empty()).collect();
    if args.len() == 1 {
        return Ok(kinds
            .into_iter()
            .map(|kind| Target {
                kind: kind.to_string(),
                name: None,
            })
            .collect());
    }
    if kinds.len() > 1 {
        return Err(ApiError::message("you may only specify a single resource type with names"));
    }
    args[1..]
        .iter()
        .map(|name| {
            if name.contains('/') {
                Err(ApiError::message(format!(
                    "there is no need to specify a resource type as a separate argument when passing arguments in resource/name form: {name}"
                )))
            } else {
                Ok(Target {
                    kind: kinds[0].to_string(),
                    name: Some(name.clone()),
                })
            }
        })
        .collect()
}

#[derive(Debug, Clone)]
struct Resolved {
    plural: String,
    prefix: String,
    namespaced: bool,
}

impl Resolved {
    fn lookup(client: &Client, kind: &str) -> Result<Self, ApiError> {
        let (plural, prefix, namespaced) = resolve_resource_live(client, kind)?;
        Ok(Self {
            plural,
            prefix,
            namespaced,
        })
    }

    /// Empty `namespace` lists across all namespaces.
    fn collection(&self, namespace: &str) -> String {
        if self.namespaced && !namespace.is_empty() {
            format!("{}/namespaces/{namespace}/{}", self.prefix, self.plural)
        } else {
            format!("{}/{}", self.prefix, self.plural)
        }
    }

    fn object(&self, namespace: &str, name: &str) -> String {
        if self.namespaced {
            format!("{}/namespaces/{namespace}/{}/{name}", self.prefix, self.plural)
        } else {
            format!("{}/{}/{name}", self.prefix, self.plural)
        }
    }

    fn group(&self) -> &str {
        group_of(&self.prefix)
    }

    /// `deployments.apps` / `pods` — how upstream names the resource in messages.
    fn qualified_plural(&self) -> String {
        match self.group() {
            "" => self.plural.clone(),
            group => format!("{}.{group}", self.plural),
        }
    }
}

fn group_of(prefix: &str) -> &str {
    prefix
        .strip_prefix("/apis/")
        .and_then(|rest| rest.split('/').next())
        .unwrap_or("")
}

/// `pod/x`, `deployment.apps/x` (`-o name`, wait and drain output).
fn qualified_name(object: &Value, fallback_group: &str) -> String {
    let kind = object["kind"].as_str().unwrap_or("").to_ascii_lowercase();
    let group = object["apiVersion"]
        .as_str()
        .and_then(|v| v.split_once('/').map(|(g, _)| g))
        .unwrap_or(fallback_group);
    let name = object["metadata"]["name"].as_str().unwrap_or("");
    if group.is_empty() {
        format!("{kind}/{name}")
    } else {
        format!("{kind}.{group}/{name}")
    }
}

pub(crate) fn query_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for b in value.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn selector_query(label: Option<&str>, field: Option<&str>) -> String {
    let mut parts = Vec::new();
    if let Some(label) = label.filter(|s| !s.is_empty()) {
        parts.push(format!("labelSelector={}", query_escape(label)));
    }
    if let Some(field) = field.filter(|s| !s.is_empty()) {
        parts.push(format!("fieldSelector={}", query_escape(field)));
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!("?{}", parts.join("&"))
    }
}

fn is_not_found(err: &ApiError) -> bool {
    matches!(err, ApiError::Status { code: 404, .. })
}

fn list_items(list: &Value) -> Vec<Value> {
    let kind = list["kind"].as_str().unwrap_or("").trim_end_matches("List").to_string();
    let api_version = list["apiVersion"].clone();
    list["items"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|item| {
            let mut item = item.clone();
            if item["kind"].as_str().unwrap_or("").is_empty() && !kind.is_empty() {
                item["kind"] = json!(kind);
            }
            if item["apiVersion"].is_null() && !api_version.is_null() {
                item["apiVersion"] = api_version.clone();
            }
            item
        })
        .collect()
}

pub struct GetOptions<'a> {
    pub targets: &'a [String],
    /// Empty means every namespace.
    pub namespace: &'a str,
    pub output: Option<&'a str>,
    pub selector: Option<&'a str>,
    pub field_selector: Option<&'a str>,
    pub no_headers: bool,
    pub ignore_not_found: bool,
}

/// One table per resource type, in argument order.
struct Group {
    resolved: Resolved,
    list_kind: String,
    items: Vec<Value>,
}

pub fn get(kubeconfig: &Path, opts: &GetOptions) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let targets = parse_targets(opts.targets)?;
    let query = selector_query(opts.selector, opts.field_selector);
    let mut groups: Vec<Group> = Vec::new();
    let mut single: Option<Value> = None;
    let only_named = targets.len() == 1 && targets[0].name.is_some();
    for target in &targets {
        let resolved = Resolved::lookup(&client, &target.kind)?;
        let (list_kind, items) = match &target.name {
            Some(name) => {
                if resolved.namespaced && opts.namespace.is_empty() {
                    return Err(ApiError::message("a resource name needs a namespace; drop -A or pass -n"));
                }
                match client.get_json(&resolved.object(opts.namespace, name)) {
                    Ok(object) => {
                        let kind = format!("{}List", object["kind"].as_str().unwrap_or(""));
                        if only_named {
                            single = Some(object.clone());
                        }
                        (kind, vec![object])
                    }
                    Err(err) if is_not_found(&err) && opts.ignore_not_found => continue,
                    Err(err) => return Err(err),
                }
            }
            None => {
                let list = client.get_json(&format!("{}{query}", resolved.collection(opts.namespace)))?;
                (list["kind"].as_str().unwrap_or("List").to_string(), list_items(&list))
            }
        };
        match groups.iter_mut().find(|g| g.resolved.plural == resolved.plural && g.resolved.prefix == resolved.prefix) {
            Some(group) => group.items.extend(items),
            None => groups.push(Group {
                resolved,
                list_kind,
                items,
            }),
        }
    }
    let all_items: Vec<Value> = groups.iter().flat_map(|g| g.items.iter().cloned()).collect();
    let data = match single {
        Some(object) => object,
        None => json!({"apiVersion": "v1", "kind": "List", "metadata": {"resourceVersion": ""}, "items": all_items}),
    };
    let output = opts.output.unwrap_or("");
    if let Some(template) = output.strip_prefix("jsonpath=").or_else(|| output.strip_prefix("template=")) {
        return crate::jsonpath::render(template, &data);
    }
    match output {
        "json" => return serde_json::to_string_pretty(&data).map_err(ApiError::message),
        "yaml" => return serde_yaml::to_string(&data).map_err(ApiError::message),
        "name" => {
            let names: Vec<String> = groups
                .iter()
                .flat_map(|g| g.items.iter().map(|item| qualified_name(item, g.resolved.group())))
                .collect();
            return Ok(names.join("\n"));
        }
        "" | "wide" => {}
        other => {
            return Err(ApiError::message(format!(
                "unsupported output format {other}; expected wide, json, yaml, name or jsonpath=…"
            )))
        }
    }
    if all_items.is_empty() {
        let namespaced = groups.iter().any(|g| g.resolved.namespaced);
        if !opts.ignore_not_found {
            match opts.namespace {
                ns if namespaced && !ns.is_empty() => eprintln!("No resources found in {ns} namespace."),
                _ => eprintln!("No resources found"),
            }
        }
        return Ok(String::new());
    }
    let mut tables = Vec::new();
    for group in groups.into_iter().filter(|g| !g.items.is_empty()) {
        let show_namespace = group.resolved.namespaced && opts.namespace.is_empty();
        let list = json!({"kind": group.list_kind, "items": group.items});
        let text = table(&list, output == "wide", show_namespace);
        tables.push(if opts.no_headers {
            text.lines().skip(1).collect::<Vec<_>>().join("\n")
        } else {
            text
        });
    }
    Ok(tables.join("\n\n"))
}

/// `kubectl get --raw PATH`.
pub fn get_raw(kubeconfig: &Path, path: &str) -> Result<Vec<u8>, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (status, body) = client.request("GET", path, b"", Duration::from_secs(30))?;
    if status >= 400 {
        return Err(ApiError::Status {
            code: status,
            body: String::from_utf8_lossy(&body).into_owned(),
        });
    }
    Ok(body)
}

/// Named objects plus everything a kind-only target selects (`-l` or `--all`).
fn expand_targets(
    client: &Client,
    targets: &[Target],
    namespace: &str,
    selector: Option<&str>,
    all: bool,
) -> Result<Vec<(Resolved, String, String)>, ApiError> {
    let mut out = Vec::new();
    for target in targets {
        let resolved = Resolved::lookup(client, &target.kind)?;
        match &target.name {
            Some(name) => out.push((resolved, namespace.to_string(), name.clone())),
            None => {
                if selector.is_none() && !all {
                    return Err(ApiError::message(format!(
                        "resource(s) were provided, but no name was specified for {}; pass names, -l or --all",
                        target.kind
                    )));
                }
                let list = client.get_json(&format!(
                    "{}{}",
                    resolved.collection(namespace),
                    selector_query(selector, None)
                ))?;
                for item in list_items(&list) {
                    let ns = item["metadata"]["namespace"].as_str().unwrap_or(namespace).to_string();
                    let name = item["metadata"]["name"].as_str().unwrap_or("").to_string();
                    out.push((resolved.clone(), ns, name));
                }
            }
        }
    }
    Ok(out)
}

#[derive(Debug, Clone, PartialEq)]
pub enum WaitFor {
    Delete,
    Condition { kind: String, status: String },
    JsonPath { expr: String, value: Option<String> },
}

impl WaitFor {
    /// `delete`, `condition=Ready`, `condition=Ready=false`, `jsonpath='{.status.phase}'=Running`.
    pub fn parse(spec: &str) -> Result<Self, ApiError> {
        if spec.eq_ignore_ascii_case("delete") {
            return Ok(Self::Delete);
        }
        if let Some(cond) = spec.strip_prefix("condition=") {
            let (kind, status) = match cond.split_once('=') {
                Some((kind, status)) => (kind, status),
                None => (cond, "True"),
            };
            if kind.is_empty() {
                return Err(ApiError::message("--for=condition= needs a condition name"));
            }
            return Ok(Self::Condition {
                kind: kind.to_string(),
                status: status.to_string(),
            });
        }
        if let Some(rest) = spec.strip_prefix("jsonpath=") {
            let rest = rest.trim_matches('\'');
            let close = rest.rfind('}').ok_or_else(|| ApiError::message("--for=jsonpath needs {…}"))?;
            let expr = rest[..=close].trim_matches('\'').to_string();
            let value = rest[close + 1..]
                .trim_start_matches('\'')
                .strip_prefix('=')
                .map(|v| v.trim_matches(['\'', '"']).to_string());
            return Ok(Self::JsonPath { expr, value });
        }
        Err(ApiError::message(format!(
            "unrecognized --for={spec}; use delete, condition=NAME[=VALUE] or jsonpath={{…}}[=VALUE]"
        )))
    }

    fn met(&self, object: &Value) -> Result<bool, ApiError> {
        match self {
            Self::Delete => Ok(false),
            Self::Condition { kind, status } => Ok(object["status"]["conditions"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|c| {
                    c["type"].as_str().is_some_and(|t| t.eq_ignore_ascii_case(kind))
                        && c["status"].as_str().is_some_and(|s| s.eq_ignore_ascii_case(status))
                })),
            Self::JsonPath { expr, value } => {
                let found = crate::jsonpath::select(expr, object)?;
                Ok(match value {
                    Some(want) => found.iter().any(|v| crate::jsonpath::scalar_text(v) == *want),
                    None => found.iter().any(|v| !v.is_null()),
                })
            }
        }
    }

    fn verb(&self) -> &'static str {
        match self {
            Self::Delete => "deleted",
            _ => "condition met",
        }
    }
}

pub struct WaitOptions<'a> {
    pub targets: &'a [String],
    pub namespace: &'a str,
    pub selector: Option<&'a str>,
    pub all: bool,
    pub condition: &'a WaitFor,
    pub timeout: Duration,
}

/// `kubectl wait`. A missing object counts as "not yet" until the deadline, except
/// for `--for=delete` where it is the goal.
pub fn wait(kubeconfig: &Path, opts: &WaitOptions) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let targets = parse_targets(opts.targets)?;
    let objects = expand_targets(&client, &targets, opts.namespace, opts.selector, opts.all)?;
    if objects.is_empty() {
        return Err(ApiError::message("no matching resources found"));
    }
    let deadline = Instant::now() + opts.timeout;
    let mut lines = Vec::new();
    for (resolved, ns, name) in objects {
        let path = resolved.object(&ns, &name);
        loop {
            let done = match client.get_json(&path) {
                Ok(object) => {
                    if opts.condition.met(&object)? {
                        lines.push(format!("{} {}", qualified_name(&object, resolved.group()), opts.condition.verb()));
                        true
                    } else {
                        false
                    }
                }
                Err(err) if is_not_found(&err) => {
                    if *opts.condition == WaitFor::Delete {
                        lines.push(format!("{}/{name} {}", resolved.qualified_plural(), opts.condition.verb()));
                        true
                    } else {
                        false
                    }
                }
                Err(ApiError::Unreachable(_)) if Instant::now() < deadline => false,
                Err(err) => return Err(err),
            };
            if done {
                break;
            }
            if Instant::now() >= deadline {
                return Err(ApiError::message(format!(
                    "timed out waiting for the condition on {}/{name}",
                    resolved.qualified_plural()
                )));
            }
            std::thread::sleep(POLL);
        }
    }
    Ok(lines.join("\n"))
}

pub struct DeleteOptions<'a> {
    pub targets: &'a [String],
    pub namespace: &'a str,
    pub selector: Option<&'a str>,
    pub all: bool,
    pub ignore_not_found: bool,
    pub wait: bool,
    pub timeout: Option<Duration>,
    pub grace_period: Option<i64>,
    pub force: bool,
}

pub fn delete(kubeconfig: &Path, opts: &DeleteOptions) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let targets = parse_targets(opts.targets)?;
    let objects = expand_targets(&client, &targets, opts.namespace, opts.selector, opts.all)?;
    let grace = match (opts.force, opts.grace_period) {
        (true, None) => Some(0),
        (_, Some(g)) if g >= 0 => Some(g),
        _ => None,
    };
    let query = grace.map(|g| format!("?gracePeriodSeconds={g}")).unwrap_or_default();
    let body = grace
        .map(|g| json!({"kind": "DeleteOptions", "apiVersion": "v1", "gracePeriodSeconds": g}).to_string())
        .unwrap_or_default();
    let mut lines = Vec::new();
    let mut pending = Vec::new();
    for (resolved, ns, name) in objects {
        let path = resolved.object(&ns, &name);
        let (status, resp) = client.request("DELETE", &format!("{path}{query}"), body.as_bytes(), Duration::from_secs(10))?;
        if status == 404 {
            if opts.ignore_not_found {
                continue;
            }
            return Err(ApiError::Status {
                code: 404,
                body: String::from_utf8_lossy(&resp).into_owned(),
            });
        }
        if status >= 400 {
            return Err(ApiError::Status {
                code: status,
                body: String::from_utf8_lossy(&resp).into_owned(),
            });
        }
        let uid = serde_json::from_slice::<Value>(&resp)
            .ok()
            .and_then(|v| v["metadata"]["uid"].as_str().map(str::to_string));
        lines.push(format!("{} \"{name}\" deleted", singular_qualified(&resolved, &resp)));
        pending.push((path, uid));
    }
    if opts.wait {
        let timeout = opts
            .timeout
            .unwrap_or_else(|| Duration::from_secs(60 + grace.unwrap_or(30).max(0) as u64));
        wait_gone(&client, &pending, timeout)?;
    }
    Ok(lines.join("\n"))
}

/// `pod`, `deployment.apps` — upstream's delete message uses the lower-case kind.
fn singular_qualified(resolved: &Resolved, response: &[u8]) -> String {
    let kind = serde_json::from_slice::<Value>(response)
        .ok()
        .and_then(|v| v["kind"].as_str().filter(|k| *k != "Status").map(str::to_ascii_lowercase))
        .unwrap_or_else(|| resolved.plural.trim_end_matches('s').to_string());
    match resolved.group() {
        "" => kind,
        group => format!("{kind}.{group}"),
    }
}

/// Poll until every path 404s or now holds an object with a different uid.
fn wait_gone(client: &Client, pending: &[(String, Option<String>)], timeout: Duration) -> Result<(), ApiError> {
    let deadline = Instant::now() + timeout;
    for (path, uid) in pending {
        loop {
            match client.get_json(path) {
                Err(err) if is_not_found(&err) => break,
                Ok(object) if uid.is_some() && object["metadata"]["uid"].as_str() != uid.as_deref() => break,
                Ok(_) | Err(ApiError::Unreachable(_)) => {}
                Err(err) => return Err(err),
            }
            if Instant::now() >= deadline {
                return Err(ApiError::message(format!("timed out waiting for {path} to be deleted")));
            }
            std::thread::sleep(POLL);
        }
    }
    Ok(())
}

pub struct DrainOptions {
    pub ignore_daemonsets: bool,
    pub delete_emptydir_data: bool,
    pub force: bool,
    pub grace_period: Option<i64>,
    pub timeout: Option<Duration>,
    pub disable_eviction: bool,
    pub pod_selector: Option<String>,
}

#[derive(Debug, Default, PartialEq)]
struct DrainPlan {
    evict: Vec<(String, String)>,
    warnings: Vec<String>,
    errors: Vec<String>,
}

fn controller_kind(pod: &Value) -> Option<String> {
    pod["metadata"]["ownerReferences"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|r| r["controller"].as_bool() == Some(true))
        .and_then(|r| r["kind"].as_str().map(str::to_string))
}

fn plan_drain(pods: &[Value], opts: &DrainOptions) -> DrainPlan {
    let mut plan = DrainPlan::default();
    let (mut daemonsets, mut unmanaged, mut local, mut blocked_ds, mut blocked_unmanaged, mut blocked_local) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for pod in pods {
        let ns = pod["metadata"]["namespace"].as_str().unwrap_or("default").to_string();
        let name = pod["metadata"]["name"].as_str().unwrap_or("").to_string();
        let id = format!("{ns}/{name}");
        if pod["metadata"]["annotations"]["kubernetes.io/config.mirror"].is_string() {
            continue;
        }
        if !pod["metadata"]["deletionTimestamp"].is_null() {
            continue;
        }
        let finished = matches!(pod["status"]["phase"].as_str(), Some("Succeeded" | "Failed"));
        let controller = controller_kind(pod);
        if !finished && controller.as_deref() == Some("DaemonSet") {
            if opts.ignore_daemonsets {
                daemonsets.push(id);
            } else {
                blocked_ds.push(id);
            }
            continue;
        }
        if !finished && controller.is_none() {
            if opts.force {
                unmanaged.push(id.clone());
            } else {
                blocked_unmanaged.push(id);
                continue;
            }
        }
        let has_empty_dir = pod["spec"]["volumes"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|v| v.get("emptyDir").is_some());
        if !finished && has_empty_dir {
            if opts.delete_emptydir_data {
                local.push(id.clone());
            } else {
                blocked_local.push(id);
                continue;
            }
        }
        plan.evict.push((ns, name));
    }
    for (list, text) in [
        (&daemonsets, "ignoring DaemonSet-managed Pods"),
        (&unmanaged, "deleting Pods that declare no controller"),
        (&local, "deleting Pods with local storage"),
    ] {
        if !list.is_empty() {
            plan.warnings.push(format!("{text}: {}", list.join(", ")));
        }
    }
    for (list, text) in [
        (&blocked_ds, "cannot delete DaemonSet-managed Pods (use --ignore-daemonsets to ignore)"),
        (&blocked_unmanaged, "cannot delete Pods that declare no controller (use --force to override)"),
        (&blocked_local, "cannot delete Pods with local storage (use --delete-emptydir-data to override)"),
    ] {
        if !list.is_empty() {
            plan.errors.push(format!("{text}: {}", list.join(", ")));
        }
    }
    plan
}

/// `kubectl drain NODE`: cordon, evict what may be evicted, wait for it to go.
/// Progress goes to stdout/stderr as it happens.
pub fn drain(kubeconfig: &Path, node: &str, opts: &DrainOptions) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let node_path = format!("/api/v1/nodes/{node}");
    let mut object = client.get_json(&node_path)?;
    if object["spec"]["unschedulable"].as_bool() != Some(true) {
        object["spec"]["unschedulable"] = json!(true);
        client.put_json(&node_path, &object)?;
        println!("node/{node} cordoned");
    } else {
        println!("node/{node} already cordoned");
    }
    let mut query = format!("?fieldSelector={}", query_escape(&format!("spec.nodeName={node}")));
    if let Some(sel) = opts.pod_selector.as_deref().filter(|s| !s.is_empty()) {
        query.push_str(&format!("&labelSelector={}", query_escape(sel)));
    }
    let pods = client.get_json(&format!("/api/v1/pods{query}"))?;
    let pods: Vec<Value> = list_items(&pods)
        .into_iter()
        .filter(|p| p["spec"]["nodeName"].as_str() == Some(node))
        .collect();
    let plan = plan_drain(&pods, opts);
    if !plan.errors.is_empty() {
        return Err(ApiError::message(format!(
            "unable to drain node {node:?} due to error: {}, continuing command...\nThere are pending nodes to be drained:\n {node}",
            plan.errors.join(", ")
        )));
    }
    for warning in &plan.warnings {
        eprintln!("Warning: {warning}");
    }
    let deadline = opts.timeout.map(|t| Instant::now() + t);
    let mut pending = Vec::new();
    for (ns, name) in &plan.evict {
        println!("evicting pod {ns}/{name}");
        let path = format!("/api/v1/namespaces/{ns}/pods/{name}");
        let uid = client
            .get_json(&path)
            .ok()
            .and_then(|p| p["metadata"]["uid"].as_str().map(str::to_string));
        loop {
            let (status, body) = if opts.disable_eviction {
                let query = opts.grace_period.map(|g| format!("?gracePeriodSeconds={g}")).unwrap_or_default();
                client.request("DELETE", &format!("{path}{query}"), b"", Duration::from_secs(10))?
            } else {
                let mut eviction = json!({
                    "apiVersion": "policy/v1",
                    "kind": "Eviction",
                    "metadata": {"name": name, "namespace": ns},
                });
                if let Some(g) = opts.grace_period {
                    eviction["deleteOptions"] = json!({"gracePeriodSeconds": g});
                }
                let body = serde_json::to_vec(&eviction).map_err(ApiError::message)?;
                client.request("POST", &format!("{path}/eviction"), &body, Duration::from_secs(10))?
            };
            match status {
                200..=299 | 404 => break,
                429 => {
                    eprintln!("error when evicting pods/{name} -n {ns} (will retry after 5s): Cannot evict pod as it would violate the pod's disruption budget.");
                    if deadline.is_some_and(|d| Instant::now() >= d) {
                        return Err(ApiError::message(format!("drain did not complete within the timeout: {ns}/{name}")));
                    }
                    std::thread::sleep(Duration::from_secs(5));
                }
                _ => {
                    return Err(ApiError::Status {
                        code: status,
                        body: String::from_utf8_lossy(&body).into_owned(),
                    })
                }
            }
        }
        pending.push((path, uid, name.clone()));
    }
    let remaining = deadline
        .map(|d| d.saturating_duration_since(Instant::now()))
        .unwrap_or(Duration::from_secs(24 * 3600));
    for (path, uid, name) in &pending {
        wait_gone(&client, &[(path.clone(), uid.clone())], remaining)
            .map_err(|_| ApiError::message(format!("drain did not complete within the timeout: pod {name}")))?;
        println!("pod/{name} evicted");
    }
    Ok(format!("node/{node} drained"))
}

#[derive(Debug, Clone, PartialEq)]
pub struct TaintSpec {
    pub key: String,
    pub value: Option<String>,
    pub effect: Option<String>,
    pub remove: bool,
}

const EFFECTS: [&str; 3] = ["NoSchedule", "PreferNoSchedule", "NoExecute"];

impl TaintSpec {
    pub fn looks_like_spec(arg: &str) -> bool {
        arg.contains('=') || arg.contains(':') || arg.ends_with('-')
    }

    /// `key=value:Effect`, `key:Effect`, `key-`, `key:Effect-`, `key=value:Effect-`.
    pub fn parse(spec: &str) -> Result<Self, ApiError> {
        let (body, remove) = match spec.strip_suffix('-') {
            Some(body) => (body, true),
            None => (spec, false),
        };
        let (kv, effect) = match body.rsplit_once(':') {
            Some((kv, effect)) => (kv, Some(effect.to_string())),
            None => (body, None),
        };
        if let Some(effect) = effect.as_deref() {
            if !EFFECTS.contains(&effect) {
                return Err(ApiError::message(format!(
                    "invalid taint effect: {effect}, unsupported taint effect"
                )));
            }
        }
        if !remove && effect.is_none() {
            return Err(ApiError::message(format!("invalid taint spec: {spec}, an effect is required")));
        }
        let (key, value) = match kv.split_once('=') {
            Some((k, v)) => (k.to_string(), Some(v.to_string())),
            None => (kv.to_string(), None),
        };
        if key.is_empty() {
            return Err(ApiError::message(format!("invalid taint spec: {spec}")));
        }
        Ok(Self {
            key,
            value,
            effect,
            remove,
        })
    }
}

/// Returns whether anything changed.
fn apply_taints(node: &mut Value, specs: &[TaintSpec], overwrite: bool, now: &str) -> Result<bool, ApiError> {
    let name = node["metadata"]["name"].as_str().unwrap_or("").to_string();
    let mut taints: Vec<Value> = node["spec"]["taints"].as_array().cloned().unwrap_or_default();
    let mut changed = false;
    for spec in specs {
        if spec.remove {
            let before = taints.len();
            taints.retain(|t| {
                !(t["key"].as_str() == Some(&spec.key)
                    && spec.effect.as_deref().is_none_or(|e| t["effect"].as_str() == Some(e)))
            });
            if taints.len() == before {
                return Err(ApiError::message(format!("taint {:?} not found", spec.key)));
            }
            changed = true;
            continue;
        }
        let effect = spec.effect.clone().unwrap_or_default();
        let mut taint = json!({"key": spec.key, "effect": effect});
        if let Some(value) = spec.value.as_deref().filter(|v| !v.is_empty()) {
            taint["value"] = json!(value);
        }
        if effect == "NoExecute" {
            taint["timeAdded"] = json!(now);
        }
        match taints
            .iter_mut()
            .find(|t| t["key"].as_str() == Some(&spec.key) && t["effect"].as_str() == Some(&effect))
        {
            Some(existing) => {
                if existing["value"].as_str().unwrap_or("") == spec.value.as_deref().unwrap_or("") {
                    continue;
                }
                if !overwrite {
                    return Err(ApiError::message(format!(
                        "node {name} already has {} taint(s) with same effect(s) and --overwrite is false",
                        spec.key
                    )));
                }
                *existing = taint;
                changed = true;
            }
            None => {
                taints.push(taint);
                changed = true;
            }
        }
    }
    node["spec"]["taints"] = if taints.is_empty() { Value::Null } else { json!(taints) };
    if taints.is_empty() {
        if let Some(spec) = node["spec"].as_object_mut() {
            spec.remove("taints");
        }
    }
    Ok(changed)
}

/// `kubectl taint nodes NAME… | --all | -l SEL  SPEC…`.
pub fn taint(
    kubeconfig: &Path,
    nodes: &[String],
    all: bool,
    selector: Option<&str>,
    specs: &[TaintSpec],
    overwrite: bool,
) -> Result<String, ApiError> {
    if specs.is_empty() {
        return Err(ApiError::message("at least one taint update is required"));
    }
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let names: Vec<String> = if all || selector.is_some() {
        let list = client.get_json(&format!("/api/v1/nodes{}", selector_query(selector, None)))?;
        list_items(&list)
            .iter()
            .filter_map(|n| n["metadata"]["name"].as_str().map(str::to_string))
            .collect()
    } else {
        nodes.to_vec()
    };
    if names.is_empty() {
        return Err(ApiError::message("no nodes selected; pass node names, --all or -l"));
    }
    let now = crate::store::now_rfc3339();
    let all_removals = specs.iter().all(|s| s.remove);
    let all_adds = specs.iter().all(|s| !s.remove);
    let mut lines = Vec::new();
    for name in names {
        let path = format!("/api/v1/nodes/{name}");
        let mut node = client.get_json(&path)?;
        if apply_taints(&mut node, specs, overwrite, &now)? {
            client.put_json(&path, &node)?;
        }
        let verb = if all_removals {
            "untainted"
        } else if all_adds {
            "tainted"
        } else {
            "modified"
        };
        lines.push(format!("node/{name} {verb}"));
    }
    Ok(lines.join("\n"))
}

/// Pod spec inside a workload (`spec.template.spec`, CronJob's job template, or a pod).
fn pod_spec_mut(object: &mut Value) -> Option<&mut Value> {
    match object["kind"].as_str().unwrap_or("") {
        "Pod" => Some(&mut object["spec"]),
        "CronJob" => Some(&mut object["spec"]["jobTemplate"]["spec"]["template"]["spec"]),
        _ => Some(&mut object["spec"]["template"]["spec"]),
    }
}

/// Returns whether anything changed.
fn apply_env(object: &mut Value, container: Option<&str>, updates: &[String]) -> Result<bool, ApiError> {
    let mut sets = Vec::new();
    let mut removes = Vec::new();
    for update in updates {
        if let Some((k, v)) = update.split_once('=') {
            if k.is_empty() {
                return Err(ApiError::message(format!("invalid env: {update}")));
            }
            sets.push((k.to_string(), v.to_string()));
        } else if let Some(k) = update.strip_suffix('-') {
            removes.push(k.to_string());
        } else {
            return Err(ApiError::message(format!("invalid env: {update} (use KEY=VALUE or KEY-)")));
        }
    }
    let spec = pod_spec_mut(object).ok_or_else(|| ApiError::message("object has no pod template"))?;
    let mut matched = false;
    let mut changed = false;
    for list in ["initContainers", "containers"] {
        let Some(containers) = spec[list].as_array_mut() else { continue };
        for c in containers.iter_mut() {
            let name = c["name"].as_str().unwrap_or("");
            if let Some(want) = container.filter(|w| *w != "*") {
                if want != name {
                    continue;
                }
            } else if list == "initContainers" {
                continue;
            }
            matched = true;
            let mut env: Vec<Value> = c["env"].as_array().cloned().unwrap_or_default();
            for key in &removes {
                let before = env.len();
                env.retain(|e| e["name"].as_str() != Some(key));
                changed |= env.len() != before;
            }
            for (key, value) in &sets {
                match env.iter_mut().find(|e| e["name"].as_str() == Some(key)) {
                    Some(existing) => {
                        if existing["value"].as_str() != Some(value) || existing.get("valueFrom").is_some() {
                            *existing = json!({"name": key, "value": value});
                            changed = true;
                        }
                    }
                    None => {
                        env.push(json!({"name": key, "value": value}));
                        changed = true;
                    }
                }
            }
            if env.is_empty() {
                if let Some(map) = c.as_object_mut() {
                    map.remove("env");
                }
            } else {
                c["env"] = json!(env);
            }
        }
    }
    if !matched {
        return Err(ApiError::message(match container {
            Some(c) => format!("unable to find container named {c:?}"),
            None => "no containers found".to_string(),
        }));
    }
    Ok(changed)
}

/// `kubectl set env TYPE/NAME… [-c NAME] KEY=VALUE… KEY-…`.
pub fn set_env(
    kubeconfig: &Path,
    targets: &[String],
    namespace: &str,
    container: Option<&str>,
    updates: &[String],
) -> Result<String, ApiError> {
    if updates.is_empty() {
        return Err(ApiError::message("at least one environment variable update is required"));
    }
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let targets = parse_targets(targets)?;
    let mut lines = Vec::new();
    for target in targets {
        let name = target
            .name
            .clone()
            .ok_or_else(|| ApiError::message("set env needs TYPE/NAME or TYPE NAME"))?;
        let resolved = Resolved::lookup(&client, &target.kind)?;
        let path = resolved.object(namespace, &name);
        let mut object = client.get_json(&path)?;
        if object["kind"].as_str() == Some("Pod") {
            return Err(ApiError::message("pods are immutable; set env on the owning workload"));
        }
        let changed = apply_env(&mut object, container, updates)?;
        if changed {
            client.put_json(&path, &object)?;
        }
        let verb = if changed { "env updated" } else { "env unchanged" };
        lines.push(format!("{} {verb}", qualified_name(&object, resolved.group())));
    }
    Ok(lines.join("\n"))
}

/// `kubectl certificate approve|deny NAME…`.
pub fn certificate(kubeconfig: &Path, approve: bool, names: &[String], force: bool) -> Result<String, ApiError> {
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let (kind, reason, message, verb) = if approve {
        ("Approved", "KubectlApprove", "This CSR was approved by kubectl certificate approve.", "approved")
    } else {
        ("Denied", "KubectlDeny", "This CSR was denied by kubectl certificate deny.", "denied")
    };
    let now = crate::store::now_rfc3339();
    let mut lines = Vec::new();
    for name in names {
        let path = format!("/apis/certificates.k8s.io/v1/certificatesigningrequests/{name}");
        let mut csr = client.get_json(&path)?;
        let conditions = csr["status"]["conditions"].as_array().cloned().unwrap_or_default();
        let opposite = if approve { "Denied" } else { "Approved" };
        if conditions.iter().any(|c| c["type"].as_str() == Some(opposite)) && !force {
            return Err(ApiError::message(format!(
                "certificatesigningrequest {name} is already {}",
                opposite.to_ascii_lowercase()
            )));
        }
        if conditions.iter().any(|c| c["type"].as_str() == Some(kind)) {
            lines.push(format!("certificatesigningrequest.certificates.k8s.io/{name} {verb}"));
            continue;
        }
        let mut conditions = conditions;
        conditions.push(json!({
            "type": kind,
            "status": "True",
            "reason": reason,
            "message": message,
            "lastUpdateTime": now,
            "lastTransitionTime": now,
        }));
        csr["status"]["conditions"] = json!(conditions);
        let (status, _) = client.put_json(&format!("{path}/approval"), &csr)?;
        if status == 404 || status == 405 {
            client.put_json(&path, &csr)?;
        }
        lines.push(format!("certificatesigningrequest.certificates.k8s.io/{name} {verb}"));
    }
    Ok(lines.join("\n"))
}

/// Pod to read logs from for `TYPE/NAME` (deployment, statefulset, daemonset, job, replicaset, service).
pub fn workload_pod(kubeconfig: &Path, namespace: &str, target: &str) -> Result<String, ApiError> {
    let Some((kind, name)) = target.split_once('/') else {
        return Ok(target.to_string());
    };
    let client = Client::from_kubeconfig_file(kubeconfig)?;
    let resolved = Resolved::lookup(&client, kind)?;
    if resolved.plural == "pods" {
        return Ok(name.to_string());
    }
    let object = client.get_json(&resolved.object(namespace, name))?;
    let selector = if resolved.plural == "services" {
        json!({"matchLabels": object["spec"]["selector"]})
    } else {
        object["spec"]["selector"].clone()
    };
    let label_selector = label_selector_text(&selector)
        .ok_or_else(|| ApiError::message(format!("{target} has no pod selector")))?;
    let pods = client.get_json(&format!(
        "/api/v1/namespaces/{namespace}/pods{}",
        selector_query(Some(&label_selector), None)
    ))?;
    let mut pods: Vec<Value> = list_items(&pods)
        .into_iter()
        .filter(|p| p["metadata"]["deletionTimestamp"].is_null())
        .collect();
    pods.sort_by_key(|p| {
        (
            p["status"]["phase"].as_str() != Some("Running"),
            p["metadata"]["name"].as_str().unwrap_or("").to_string(),
        )
    });
    pods.first()
        .and_then(|p| p["metadata"]["name"].as_str().map(str::to_string))
        .ok_or_else(|| ApiError::message(format!("no pods found for {target}")))
}

/// LabelSelector object → `a=b,c in (d,e),!f` query text.
fn label_selector_text(selector: &Value) -> Option<String> {
    let mut parts = Vec::new();
    for (k, v) in selector["matchLabels"].as_object().into_iter().flatten() {
        parts.push(format!("{k}={}", v.as_str().unwrap_or("")));
    }
    for expr in selector["matchExpressions"].as_array().into_iter().flatten() {
        let key = expr["key"].as_str().unwrap_or("");
        let values: Vec<&str> = expr["values"].as_array().into_iter().flatten().filter_map(|v| v.as_str()).collect();
        match expr["operator"].as_str().unwrap_or("") {
            "In" => parts.push(format!("{key} in ({})", values.join(","))),
            "NotIn" => parts.push(format!("{key} notin ({})", values.join(","))),
            "Exists" => parts.push(key.to_string()),
            "DoesNotExist" => parts.push(format!("!{key}")),
            _ => {}
        }
    }
    (!parts.is_empty()).then(|| parts.join(","))
}

/// `30s`, `10m`, `1h30m`, `500ms`, bare seconds; `0` means no limit (None).
pub fn parse_duration(text: &str) -> Result<Option<Duration>, ApiError> {
    let text = text.trim();
    if text.is_empty() || text == "0" {
        return Ok(None);
    }
    if let Ok(secs) = text.parse::<u64>() {
        return Ok(Some(Duration::from_secs(secs)));
    }
    let mut total = Duration::ZERO;
    let mut number = String::new();
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c.is_ascii_digit() || c == '.' {
            number.push(c);
            continue;
        }
        let mut unit = c.to_string();
        if c == 'm' && chars.peek() == Some(&'s') {
            unit.push(chars.next().unwrap_or('s'));
        }
        let value: f64 = number
            .parse()
            .map_err(|_| ApiError::message(format!("invalid duration {text:?}")))?;
        number.clear();
        let secs = match unit.as_str() {
            "ms" => value / 1000.0,
            "s" => value,
            "m" => value * 60.0,
            "h" => value * 3600.0,
            _ => return Err(ApiError::message(format!("invalid duration unit in {text:?}"))),
        };
        total += Duration::from_secs_f64(secs);
    }
    if !number.is_empty() {
        return Err(ApiError::message(format!("invalid duration {text:?}: missing unit")));
    }
    Ok((!total.is_zero()).then_some(total))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    #[test]
    fn targets_accept_every_kubectl_form() {
        let t = parse_targets(&s(&["pods"])).unwrap();
        assert_eq!(t, vec![Target { kind: "pods".into(), name: None }]);
        let t = parse_targets(&s(&["deploy,svc"])).unwrap();
        assert_eq!(t.len(), 2);
        let t = parse_targets(&s(&["pod", "a", "b"])).unwrap();
        assert_eq!(t[1], Target { kind: "pod".into(), name: Some("b".into()) });
        let t = parse_targets(&s(&["pod/a", "svc/b"])).unwrap();
        assert_eq!(t[1], Target { kind: "svc".into(), name: Some("b".into()) });
        assert!(parse_targets(&s(&["pod", "svc/b"])).is_err());
        assert!(parse_targets(&s(&["pod,svc", "a"])).is_err());
        assert!(parse_targets(&[]).is_err());
    }

    #[test]
    fn wait_for_specs() {
        assert_eq!(WaitFor::parse("delete").unwrap(), WaitFor::Delete);
        assert_eq!(
            WaitFor::parse("condition=Ready").unwrap(),
            WaitFor::Condition { kind: "Ready".into(), status: "True".into() }
        );
        assert_eq!(
            WaitFor::parse("condition=Ready=false").unwrap(),
            WaitFor::Condition { kind: "Ready".into(), status: "false".into() }
        );
        let jp = WaitFor::parse("jsonpath='{.status.phase}'=Running").unwrap();
        assert_eq!(jp, WaitFor::JsonPath { expr: "{.status.phase}".into(), value: Some("Running".into()) });
        let obj = json!({"status": {"phase": "Running", "conditions": [{"type": "Available", "status": "True"}]}});
        assert!(jp.met(&obj).unwrap());
        assert!(WaitFor::parse("condition=available").unwrap().met(&obj).unwrap());
        assert!(!WaitFor::parse("condition=Ready").unwrap().met(&obj).unwrap());
        assert!(WaitFor::parse("bogus").is_err());
    }

    #[test]
    fn durations() {
        assert_eq!(parse_duration("10m").unwrap(), Some(Duration::from_secs(600)));
        assert_eq!(parse_duration("1h30m").unwrap(), Some(Duration::from_secs(5400)));
        assert_eq!(parse_duration("500ms").unwrap(), Some(Duration::from_millis(500)));
        assert_eq!(parse_duration("45").unwrap(), Some(Duration::from_secs(45)));
        assert_eq!(parse_duration("0").unwrap(), None);
        assert_eq!(parse_duration("0s").unwrap(), None);
        assert!(parse_duration("10x").is_err());
        assert!(parse_duration("10").is_ok());
    }

    #[test]
    fn taint_specs_and_application() {
        let add = TaintSpec::parse("dedicated=gpu:NoSchedule").unwrap();
        assert_eq!(add.value.as_deref(), Some("gpu"));
        assert!(TaintSpec::parse("dedicated=gpu").is_err());
        assert!(TaintSpec::parse("k:Bogus").is_err());
        let rm = TaintSpec::parse("dedicated-").unwrap();
        assert!(rm.remove && rm.effect.is_none());

        let mut node = json!({"metadata": {"name": "n1"}, "spec": {}});
        assert!(apply_taints(&mut node, &[add.clone()], false, "t").unwrap());
        assert!(!apply_taints(&mut node, &[add], false, "t").unwrap());
        let other = TaintSpec::parse("dedicated=cpu:NoSchedule").unwrap();
        assert!(apply_taints(&mut node, &[other.clone()], false, "t").is_err());
        assert!(apply_taints(&mut node, &[other], true, "t").unwrap());
        assert_eq!(node["spec"]["taints"][0]["value"], "cpu");
        assert!(apply_taints(&mut node, &[rm.clone()], false, "t").unwrap());
        assert!(node["spec"].get("taints").is_none());
        assert!(apply_taints(&mut node, &[rm], false, "t").is_err());
    }

    #[test]
    fn env_updates_containers() {
        let mut deploy = json!({"kind": "Deployment", "spec": {"template": {"spec": {
            "initContainers": [{"name": "init"}],
            "containers": [{"name": "a", "env": [{"name": "X", "value": "1"}]}, {"name": "b"}]}}}});
        assert!(apply_env(&mut deploy, None, &s(&["X=2", "Y=3"])).unwrap());
        let containers = &deploy["spec"]["template"]["spec"]["containers"];
        assert_eq!(containers[0]["env"], json!([{"name": "X", "value": "2"}, {"name": "Y", "value": "3"}]));
        assert_eq!(containers[1]["env"], json!([{"name": "X", "value": "2"}, {"name": "Y", "value": "3"}]));
        assert!(deploy["spec"]["template"]["spec"]["initContainers"][0].get("env").is_none());
        assert!(!apply_env(&mut deploy, Some("a"), &s(&["X=2"])).unwrap());
        assert!(apply_env(&mut deploy, Some("b"), &s(&["X-", "Y-"])).unwrap());
        assert!(deploy["spec"]["template"]["spec"]["containers"][1].get("env").is_none());
        assert!(apply_env(&mut deploy, Some("zzz"), &s(&["X=1"])).is_err());
        assert!(apply_env(&mut deploy, None, &s(&["bad"])).is_err());
    }

    #[test]
    fn drain_plan_classifies_pods() {
        let pod = |name: &str, owner: Option<&str>, extra: Value| {
            let mut p = json!({"metadata": {"name": name, "namespace": "ns"}, "spec": {}, "status": {"phase": "Running"}});
            if let Some(kind) = owner {
                p["metadata"]["ownerReferences"] = json!([{"kind": kind, "controller": true}]);
            }
            merge(&mut p, &extra);
            p
        };
        fn merge(a: &mut Value, b: &Value) {
            if let (Some(a), Some(b)) = (a.as_object_mut(), b.as_object()) {
                for (k, v) in b {
                    merge(a.entry(k.clone()).or_insert(Value::Null), v);
                }
            } else if !b.is_null() {
                *a = b.clone();
            }
        }
        let pods = vec![
            pod("rs", Some("ReplicaSet"), Value::Null),
            pod("ds", Some("DaemonSet"), Value::Null),
            pod("bare", None, Value::Null),
            pod("mirror", None, json!({"metadata": {"annotations": {"kubernetes.io/config.mirror": "static"}}})),
            pod("cache", Some("ReplicaSet"), json!({"spec": {"volumes": [{"name": "c", "emptyDir": {}}]}})),
            pod("done", None, json!({"status": {"phase": "Succeeded"}})),
        ];
        let strict = DrainOptions {
            ignore_daemonsets: false,
            delete_emptydir_data: false,
            force: false,
            grace_period: None,
            timeout: None,
            disable_eviction: false,
            pod_selector: None,
        };
        let plan = plan_drain(&pods, &strict);
        assert_eq!(plan.errors.len(), 3);
        let lenient = DrainOptions {
            ignore_daemonsets: true,
            delete_emptydir_data: true,
            force: true,
            ..strict
        };
        let plan = plan_drain(&pods, &lenient);
        assert!(plan.errors.is_empty());
        let names: Vec<&str> = plan.evict.iter().map(|(_, n)| n.as_str()).collect();
        assert_eq!(names, vec!["rs", "bare", "cache", "done"]);
        assert_eq!(plan.warnings.len(), 3);
    }

    #[test]
    fn selectors_render_and_escape() {
        let sel = json!({"matchLabels": {"app": "web"}, "matchExpressions": [
            {"key": "tier", "operator": "In", "values": ["a", "b"]},
            {"key": "legacy", "operator": "DoesNotExist"}]});
        assert_eq!(label_selector_text(&sel).unwrap(), "app=web,tier in (a,b),!legacy");
        assert_eq!(selector_query(Some("app=web"), Some("spec.nodeName=n1")),
            "?labelSelector=app%3Dweb&fieldSelector=spec.nodeName%3Dn1");
        assert_eq!(selector_query(None, None), "");
        assert!(label_selector_text(&json!({})).is_none());
    }
}
