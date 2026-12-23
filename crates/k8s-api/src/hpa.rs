//! HorizontalPodAutoscaler controller (autoscaling/v2), following upstream's
//! replica calculator and scaling behavior:
//!
//! - `Resource` and `ContainerResource` metrics for `cpu` / `memory`, as
//!   `Utilization` (percent of requests) or `AverageValue`, read from
//!   `metrics.k8s.io`. Other metric types are reported as invalid.
//! - 10% tolerance; pods without metrics count as at target usage when
//!   scaling down and as idle when scaling up; for CPU, unready pods are left
//!   out and only counted (as idle) when scaling up.
//! - `spec.behavior`: stabilization windows (scale down 300s by default) and
//!   `Pods` / `Percent` policies (default up: +4 pods or +100% per 15s;
//!   default down: -100% per 15s).
//!
//! Recommendations and scale events live in this controller-manager's memory,
//! as upstream; a new leader starts with empty history.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::reconcile::{emit_event, list_items, number, pod_is_ready};
use crate::{ApiError, Client};

const TOLERANCE: f64 = 0.1;
/// Upstream `--horizontal-pod-autoscaler-sync-period`.
const SYNC_PERIOD: Duration = Duration::from_secs(15);
const DEFAULT_SCALE_DOWN_WINDOW: u64 = 300;
const DEFAULT_CPU_UTILIZATION: u64 = 80;

#[derive(Default)]
struct History {
    last_sync: Option<Instant>,
    /// Unnormalized recommendations, newest last.
    recommendations: Vec<(Instant, u64)>,
    /// Applied replica changes (`+n` up, `-n` down).
    events: Vec<(Instant, i64)>,
}

fn histories() -> &'static Mutex<HashMap<String, History>> {
    static STATE: std::sync::OnceLock<Mutex<HashMap<String, History>>> = std::sync::OnceLock::new();
    STATE.get_or_init(Default::default)
}

pub(crate) fn ensure_hpas(client: &Client) -> Result<usize, ApiError> {
    let hpas = list_items(client, "/apis/autoscaling/v2/horizontalpodautoscalers")?;
    let now = Instant::now();
    let mut state = histories().lock().expect("hpa state");
    let live: Vec<String> = hpas.iter().map(hpa_key).collect();
    state.retain(|key, _| live.contains(key));
    let mut updated = 0usize;
    for hpa in hpas {
        let history = state.entry(hpa_key(&hpa)).or_default();
        if history.last_sync.is_some_and(|at| now.duration_since(at) < SYNC_PERIOD) {
            continue;
        }
        history.last_sync = Some(now);
        if reconcile_hpa(client, hpa, history, now) {
            updated += 1;
        }
    }
    Ok(updated)
}

fn hpa_key(hpa: &Value) -> String {
    format!(
        "{}/{}/{}",
        hpa["metadata"]["namespace"].as_str().unwrap_or("default"),
        hpa["metadata"]["name"].as_str().unwrap_or(""),
        hpa["metadata"]["uid"].as_str().unwrap_or("")
    )
}

/// Returns true when the HPA status was rewritten.
fn reconcile_hpa(client: &Client, mut hpa: Value, history: &mut History, now: Instant) -> bool {
    let ns = hpa["metadata"]["namespace"].as_str().unwrap_or("default").to_string();
    let hpa_name = hpa["metadata"]["name"].as_str().unwrap_or("").to_string();
    let target_kind = hpa["spec"]["scaleTargetRef"]["kind"].as_str().unwrap_or("").to_string();
    let target_name = hpa["spec"]["scaleTargetRef"]["name"].as_str().unwrap_or("").to_string();
    let target_path = match target_kind.as_str() {
        "Deployment" => format!("/apis/apps/v1/namespaces/{ns}/deployments/{target_name}"),
        "StatefulSet" => format!("/apis/apps/v1/namespaces/{ns}/statefulsets/{target_name}"),
        "ReplicaSet" => format!("/apis/apps/v1/namespaces/{ns}/replicasets/{target_name}"),
        _ => return false,
    };
    let event = |reason: &str, message: &str| {
        emit_event(client, &ns, "HorizontalPodAutoscaler", &hpa_name, reason, message, "horizontal-pod-autoscaler")
    };
    let mut target = match client.get_json(&target_path) {
        Ok(target) => target,
        Err(err) => {
            let message = format!("the HPA controller was unable to get the target's current scale: {err}");
            event("FailedGetScale", &message);
            let conditions = vec![condition("AbleToScale", false, "FailedGetScale", &message)];
            let status = status_with(&hpa, None, None, Vec::new(), conditions, None);
            return write_status(client, &mut hpa, status);
        }
    };
    let current = number(&target["spec"]["replicas"]).unwrap_or(1);
    let min_r = number(&hpa["spec"]["minReplicas"]).unwrap_or(1).max(1);
    let max_r = number(&hpa["spec"]["maxReplicas"]).unwrap_or(10).max(min_r);

    if current == 0 {
        let conditions = vec![
            condition("AbleToScale", true, "SucceededGetScale", "the HPA controller was able to get the target's current scale"),
            condition("ScalingActive", false, "ScalingDisabled", "scaling is disabled since the replica count of the target is zero"),
        ];
        let status = status_with(&hpa, Some(0), Some(0), Vec::new(), conditions, None);
        return write_status(client, &mut hpa, status);
    }

    let pods = selected_pods(client, &ns, &target);
    let usage = pod_usage(client, &ns);
    let mut proposal: Option<(u64, String)> = None;
    let mut current_metrics = Vec::new();
    let mut invalid = Vec::new();
    for spec in metric_specs(&hpa) {
        match evaluate(&spec, current, &pods, &usage) {
            Ok((replicas, status)) => {
                current_metrics.push(status);
                if proposal.as_ref().is_none_or(|(best, _)| replicas > *best) {
                    proposal = Some((replicas, spec.as_ref().map(MetricSpec::describe).unwrap_or_default()));
                }
            }
            Err(err) => invalid.push(err),
        }
    }
    let mut conditions = vec![condition("AbleToScale", true, "SucceededGetScale", "the HPA controller was able to get the target's current scale")];
    let metrics_ok = proposal.is_some();
    if let Some(err) = invalid.first() {
        event("FailedGetResourceMetric", err);
    }
    conditions.push(match (&proposal, invalid.first()) {
        (Some(_), _) => condition("ScalingActive", true, "ValidMetricFound", "the HPA was able to successfully calculate a replica count from the metrics"),
        (None, Some(err)) => condition("ScalingActive", false, "FailedGetResourceMetric", err),
        (None, None) => condition("ScalingActive", false, "FailedGetResourceMetric", "no metrics to scale on"),
    });

    // Without a usable metric, or with an invalid one and a scale-down
    // proposal, keep the replicas (but still enforce the bounds).
    let (raw, reason) = match proposal {
        Some((replicas, _)) if !invalid.is_empty() && replicas < current => (current, "invalid metrics".to_string()),
        Some((replicas, metric)) => (replicas, metric),
        None => (current, "no metrics".to_string()),
    };
    let behavior = Behavior::from_spec(&hpa["spec"]["behavior"]);
    let (desired, limited) = if current > max_r {
        (max_r, Some(("TooManyReplicas", "the desired replica count is more than the maximum replica count")))
    } else if current < min_r {
        (min_r, Some(("TooFewReplicas", "the desired replica count is less than the minimum replica count")))
    } else if metrics_ok {
        normalize(raw, current, min_r, max_r, &behavior, history, now)
    } else {
        (current, None)
    };
    conditions.push(match limited {
        Some((reason, message)) => condition("ScalingLimited", true, reason, message),
        None => condition("ScalingLimited", false, "DesiredWithinRange", "the desired count is within the acceptable range"),
    });

    let mut scaled_at = None;
    if desired != current {
        target["spec"]["replicas"] = json!(desired);
        match client.put_json(&target_path, &target) {
            Ok((code, body)) if code >= 300 => {
                let message = format!("New size: {desired}; {code} {}", body["message"].as_str().unwrap_or(""));
                event("FailedRescale", &message);
                conditions[0] = condition("AbleToScale", false, "FailedUpdateScale", &message);
            }
            Err(err) => {
                let message = format!("New size: {desired}; {err}");
                event("FailedRescale", &message);
                conditions[0] = condition("AbleToScale", false, "FailedUpdateScale", &message);
            }
            Ok(_) => {
                history.events.push((now, desired as i64 - current as i64));
                let why = if desired > current { "above" } else { "below" };
                event(
                    "SuccessfulRescale",
                    &format!("New size: {desired}; reason: {reason} {why} target"),
                );
                conditions[0] = condition("AbleToScale", true, "SucceededRescale", &format!("the HPA controller was able to update the target scale to {desired}"));
                scaled_at = Some(crate::store::now_rfc3339());
            }
        }
    }
    let status = status_with(&hpa, Some(current), Some(desired), current_metrics, conditions, scaled_at);
    write_status(client, &mut hpa, status)
}

#[derive(Debug, Clone, PartialEq)]
enum Target {
    Utilization(u64),
    AverageValue(u64),
}

#[derive(Debug, Clone, PartialEq)]
struct MetricSpec {
    resource: String,
    /// `ContainerResource`: only this container counts.
    container: Option<String>,
    target: Target,
}

impl MetricSpec {
    fn describe(&self) -> String {
        let what = match &self.container {
            Some(c) => format!("{} resource of container {c}", self.resource),
            None => format!("{} resource", self.resource),
        };
        match self.target {
            Target::Utilization(_) => format!("{what} utilization (percentage of request)"),
            Target::AverageValue(_) => what,
        }
    }
}

/// `spec.metrics`, or the v1 `targetCPUUtilizationPercentage`, or upstream's
/// default of 80% CPU. Unsupported entries become `Err` and are reported.
fn metric_specs(hpa: &Value) -> Vec<Result<MetricSpec, String>> {
    let Some(metrics) = hpa["spec"]["metrics"].as_array().filter(|m| !m.is_empty()) else {
        let percent = number(&hpa["spec"]["targetCPUUtilizationPercentage"]).unwrap_or(DEFAULT_CPU_UTILIZATION);
        return vec![Ok(MetricSpec { resource: "cpu".into(), container: None, target: Target::Utilization(percent) })];
    };
    metrics
        .iter()
        .map(|m| {
            let kind = m["type"].as_str().unwrap_or("");
            let (source, container) = match kind {
                "Resource" => (&m["resource"], None),
                "ContainerResource" => (
                    &m["containerResource"],
                    Some(m["containerResource"]["container"].as_str().unwrap_or("").to_string()),
                ),
                other => return Err(format!("metric type {other} is not supported (only Resource and ContainerResource)")),
            };
            let resource = source["name"].as_str().unwrap_or("").to_string();
            if resource != "cpu" && resource != "memory" {
                return Err(format!("resource {resource} is not supported (only cpu and memory)"));
            }
            let target = &source["target"];
            let target = match target["type"].as_str().unwrap_or("") {
                "Utilization" => Target::Utilization(
                    number(&target["averageUtilization"]).filter(|n| *n > 0).ok_or("Utilization target without averageUtilization")?,
                ),
                "AverageValue" => Target::AverageValue(
                    target["averageValue"]
                        .as_str()
                        .and_then(|q| quantity(&resource, q))
                        .filter(|n| *n > 0)
                        .ok_or("AverageValue target without a valid averageValue")?,
                ),
                other => return Err(format!("{other} targets are not supported for resource metrics")),
            };
            Ok(MetricSpec { resource, container, target })
        })
        .collect()
}

/// CPU in millicores, memory in bytes.
fn quantity(resource: &str, raw: &str) -> Option<u64> {
    let raw = raw.trim();
    if resource == "cpu" {
        if let Some(n) = raw.strip_suffix('n') {
            return n.parse::<u64>().ok().map(|n| n / 1_000_000);
        }
        if let Some(u) = raw.strip_suffix('u') {
            return u.parse::<u64>().ok().map(|u| u / 1_000);
        }
        return crate::cri::parse_cpu_milli(raw);
    }
    crate::cri::parse_mem_bytes(raw)
}

#[derive(Debug, Clone)]
struct PodInfo {
    name: String,
    ready: bool,
    /// Container name → requests (`cpu` millicores, `memory` bytes).
    requests: Vec<(String, Option<u64>, Option<u64>)>,
}

fn selected_pods(client: &Client, ns: &str, target: &Value) -> Vec<PodInfo> {
    let selector = &target["spec"]["selector"];
    list_items(client, &format!("/api/v1/namespaces/{ns}/pods"))
        .unwrap_or_default()
        .into_iter()
        .filter(|pod| selector_matches(selector, &pod["metadata"]["labels"]))
        .filter(|pod| pod["metadata"]["deletionTimestamp"].is_null())
        .filter(|pod| !matches!(pod["status"]["phase"].as_str(), Some("Failed" | "Succeeded")))
        .map(|pod| PodInfo {
            name: pod["metadata"]["name"].as_str().unwrap_or("").to_string(),
            ready: pod_is_ready(&pod),
            requests: pod["spec"]["containers"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|c| {
                    let req = &c["resources"]["requests"];
                    (
                        c["name"].as_str().unwrap_or("").to_string(),
                        req["cpu"].as_str().and_then(|q| quantity("cpu", q)).or_else(|| req["cpu"].as_u64().map(|c| c * 1000)),
                        req["memory"].as_str().and_then(|q| quantity("memory", q)).or_else(|| req["memory"].as_u64()),
                    )
                })
                .collect(),
        })
        .collect()
}

/// `matchLabels` plus `matchExpressions` (`In`, `NotIn`, `Exists`, `DoesNotExist`).
/// An empty selector matches nothing, as for workloads.
fn selector_matches(selector: &Value, labels: &Value) -> bool {
    let label = |key: &str| labels.get(key).and_then(Value::as_str);
    let match_labels = selector["matchLabels"].as_object();
    let expressions = selector["matchExpressions"].as_array();
    if match_labels.is_none_or(|m| m.is_empty()) && expressions.is_none_or(|e| e.is_empty()) {
        return false;
    }
    let labels_ok = match_labels
        .into_iter()
        .flatten()
        .all(|(k, v)| label(k) == v.as_str());
    let expressions_ok = expressions.into_iter().flatten().all(|e| {
        let key = e["key"].as_str().unwrap_or("");
        let values: Vec<&str> = e["values"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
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

/// Pod name → container name → (`cpu` millicores, `memory` bytes).
type Usage = HashMap<String, HashMap<String, (u64, u64)>>;

fn pod_usage(client: &Client, ns: &str) -> Result<Usage, String> {
    let items = list_items(client, &format!("/apis/metrics.k8s.io/v1beta1/namespaces/{ns}/pods"))
        .map_err(|err| format!("unable to get metrics for resource: {err}"))?;
    Ok(items
        .iter()
        .map(|item| {
            let containers = item["containers"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|c| {
                    let cpu = c["usage"]["cpu"].as_str().and_then(|q| quantity("cpu", q)).unwrap_or(0);
                    let mem = c["usage"]["memory"].as_str().and_then(|q| quantity("memory", q)).unwrap_or(0);
                    (c["name"].as_str().unwrap_or("").to_string(), (cpu, mem))
                })
                .collect();
            (item["metadata"]["name"].as_str().unwrap_or("").to_string(), containers)
        })
        .collect())
}

/// Replica proposal for one metric, plus its `status.currentMetrics` entry.
fn evaluate(
    spec: &Result<MetricSpec, String>,
    current: u64,
    pods: &[PodInfo],
    usage: &Result<Usage, String>,
) -> Result<(u64, Value), String> {
    let spec = spec.as_ref().map_err(Clone::clone)?;
    let usage = usage.as_ref().map_err(Clone::clone)?;
    if pods.is_empty() {
        return Err("no pods match the target's selector".into());
    }
    let pick = |(cpu, mem): (u64, u64)| if spec.resource == "cpu" { cpu } else { mem };
    let wanted = |container: &str| spec.container.as_deref().is_none_or(|c| c == container);
    let mut samples = Vec::new();
    for pod in pods {
        let request = pod
            .requests
            .iter()
            .filter(|(name, _, _)| wanted(name))
            .map(|(_, cpu, mem)| if spec.resource == "cpu" { *cpu } else { *mem })
            .try_fold(0u64, |sum, r| r.map(|r| sum + r));
        let used = usage.get(&pod.name).map(|containers| {
            containers.iter().filter(|(name, _)| wanted(name)).map(|(_, u)| pick(*u)).sum::<u64>()
        });
        if matches!(spec.target, Target::Utilization(_)) && request.is_none_or(|r| r == 0) {
            return Err(format!("missing request for {} in pod {}", spec.resource, pod.name));
        }
        samples.push(Sample {
            ready: pod.ready || spec.resource != "cpu",
            used,
            request: request.unwrap_or(0),
        });
    }
    let (replicas, average) = replicas_for(current, &samples, &spec.target)?;
    let mut current_value = json!({});
    match spec.target {
        Target::Utilization(_) => {
            current_value["averageUtilization"] = json!(average.utilization);
            current_value["averageValue"] = json!(format_quantity(&spec.resource, average.value));
        }
        Target::AverageValue(_) => current_value["averageValue"] = json!(format_quantity(&spec.resource, average.value)),
    }
    let status = match &spec.container {
        Some(container) => json!({"type": "ContainerResource", "containerResource": {"name": spec.resource, "container": container, "current": current_value}}),
        None => json!({"type": "Resource", "resource": {"name": spec.resource, "current": current_value}}),
    };
    Ok((replicas, status))
}

fn format_quantity(resource: &str, value: u64) -> String {
    if resource == "cpu" {
        format!("{value}m")
    } else {
        value.to_string()
    }
}

#[derive(Debug, Clone, Copy)]
struct Sample {
    ready: bool,
    used: Option<u64>,
    /// Sum of the counted containers' requests (0 when unset).
    request: u64,
}

#[derive(Debug, PartialEq)]
struct Average {
    utilization: u64,
    value: u64,
}

/// Upstream `GetResourceReplicas` / `GetRawResourceReplicas`.
fn replicas_for(current: u64, samples: &[Sample], target: &Target) -> Result<(u64, Average), String> {
    let measured: Vec<(u64, u64)> = samples
        .iter()
        .filter(|s| s.ready)
        .filter_map(|s| s.used.map(|u| (u, s.request)))
        .collect();
    if measured.is_empty() {
        return Err("did not receive metrics for targeted pods (pods might be unready)".into());
    }
    let missing: Vec<u64> = samples.iter().filter(|s| s.ready && s.used.is_none()).map(|s| s.request).collect();
    let unready: Vec<u64> = samples.iter().filter(|s| !s.ready).map(|s| s.request).collect();

    let ratio_of = |rows: &[(u64, u64)]| -> f64 {
        let used: u64 = rows.iter().map(|(u, _)| u).sum();
        match target {
            Target::Utilization(percent) => {
                let requested: u64 = rows.iter().map(|(_, r)| r).sum();
                used as f64 * 100.0 / requested.max(1) as f64 / *percent as f64
            }
            Target::AverageValue(value) => used as f64 / (*value as f64 * rows.len() as f64),
        }
    };
    let used: u64 = measured.iter().map(|(u, _)| u).sum();
    let requested: u64 = measured.iter().map(|(_, r)| r).sum();
    let average = Average {
        utilization: (used * 100).checked_div(requested).unwrap_or(0),
        value: used / measured.len() as u64,
    };
    let ratio = ratio_of(&measured);
    let rebalance_unready = !unready.is_empty() && ratio > 1.0;
    if !rebalance_unready && missing.is_empty() {
        if (ratio - 1.0).abs() <= TOLERANCE {
            return Ok((current, average));
        }
        return Ok(((ratio * measured.len() as f64).ceil() as u64, average));
    }
    let mut rows = measured.clone();
    for request in &missing {
        // Missing pods: at target when scaling down, idle when scaling up.
        let assumed = match target {
            _ if ratio >= 1.0 => 0,
            Target::Utilization(percent) => request * percent / 100,
            Target::AverageValue(value) => *value,
        };
        rows.push((assumed, *request));
    }
    if rebalance_unready {
        rows.extend(unready.iter().map(|r| (0, *r)));
    }
    let new_ratio = ratio_of(&rows);
    if (new_ratio - 1.0).abs() <= TOLERANCE || (ratio < 1.0 && new_ratio > 1.0) || (ratio > 1.0 && new_ratio < 1.0) {
        return Ok((current, average));
    }
    let replicas = (new_ratio * rows.len() as f64).ceil() as u64;
    if (new_ratio < 1.0 && replicas > current) || (new_ratio > 1.0 && replicas < current) {
        return Ok((current, average));
    }
    Ok((replicas, average))
}

#[derive(Debug, Clone, PartialEq)]
enum Policy {
    Pods(u64),
    Percent(u64),
}

#[derive(Debug, Clone, PartialEq)]
struct Rules {
    window: u64,
    /// `(policy, periodSeconds)`.
    policies: Vec<(Policy, u64)>,
    /// `Max` (default), `Min` or `Disabled`.
    select: String,
}

#[derive(Debug, Clone, PartialEq)]
struct Behavior {
    up: Rules,
    down: Rules,
}

impl Behavior {
    fn from_spec(spec: &Value) -> Self {
        let rules = |v: &Value, window: u64, policies: Vec<(Policy, u64)>| Rules {
            window: number(&v["stabilizationWindowSeconds"]).unwrap_or(window),
            policies: v["policies"]
                .as_array()
                .filter(|p| !p.is_empty())
                .map(|list| {
                    list.iter()
                        .filter_map(|p| {
                            let value = number(&p["value"])?;
                            let period = number(&p["periodSeconds"]).unwrap_or(15).max(1);
                            match p["type"].as_str()? {
                                "Pods" => Some((Policy::Pods(value), period)),
                                "Percent" => Some((Policy::Percent(value), period)),
                                _ => None,
                            }
                        })
                        .collect()
                })
                .unwrap_or(policies),
            select: v["selectPolicy"].as_str().unwrap_or("Max").to_string(),
        };
        Self {
            up: rules(&spec["scaleUp"], 0, vec![(Policy::Pods(4), 15), (Policy::Percent(100), 15)]),
            down: rules(&spec["scaleDown"], DEFAULT_SCALE_DOWN_WINDOW, vec![(Policy::Percent(100), 15)]),
        }
    }
}

/// Upstream `normalizeDesiredReplicasWithBehaviors`: stabilize the
/// recommendation over the windows, then cap the change by the policies and
/// the min/max bounds. Returns the replicas and the `ScalingLimited` reason.
fn normalize(
    raw: u64,
    current: u64,
    min_r: u64,
    max_r: u64,
    behavior: &Behavior,
    history: &mut History,
    now: Instant,
) -> (u64, Option<(&'static str, &'static str)>) {
    let within = |at: Instant, secs: u64| now.duration_since(at) <= Duration::from_secs(secs);
    let mut up = raw;
    let mut down = raw;
    for (at, value) in &history.recommendations {
        if within(*at, behavior.up.window) {
            up = up.min(*value);
        }
        if within(*at, behavior.down.window) {
            down = down.max(*value);
        }
    }
    let keep = behavior.up.window.max(behavior.down.window);
    history.recommendations.retain(|(at, _)| within(*at, keep));
    history.recommendations.push((now, raw));
    let longest = behavior.up.policies.iter().chain(&behavior.down.policies).map(|(_, p)| *p).max().unwrap_or(15);
    history.events.retain(|(at, _)| within(*at, longest));

    let stabilized = current.max(up).min(down);
    if stabilized > current {
        let limit = scale_up_limit(current, &behavior.up, &history.events, now).max(current);
        let (allowed, reason) = if limit < max_r {
            (limit, ("ScaleUpLimit", "the desired replica count is increasing faster than the maximum scale rate"))
        } else {
            (max_r, ("TooManyReplicas", "the desired replica count is more than the maximum replica count"))
        };
        if stabilized > allowed {
            return (allowed, Some(reason));
        }
        (stabilized, None)
    } else if stabilized < current {
        let limit = scale_down_limit(current, &behavior.down, &history.events, now).min(current);
        let (allowed, reason) = if limit > min_r {
            (limit, ("ScaleDownLimit", "the desired replica count is decreasing faster than the maximum scale rate"))
        } else {
            (min_r, ("TooFewReplicas", "the desired replica count is less than the minimum replica count"))
        };
        if stabilized < allowed {
            return (allowed, Some(reason));
        }
        (stabilized, None)
    } else {
        (current, None)
    }
}

fn changes_within(events: &[(Instant, i64)], now: Instant, period: u64, up: bool) -> u64 {
    events
        .iter()
        .filter(|(at, _)| now.duration_since(*at) <= Duration::from_secs(period))
        .map(|(_, delta)| *delta)
        .filter(|delta| if up { *delta > 0 } else { *delta < 0 })
        .map(i64::unsigned_abs)
        .sum()
}

fn scale_up_limit(current: u64, rules: &Rules, events: &[(Instant, i64)], now: Instant) -> u64 {
    if rules.select == "Disabled" {
        return current;
    }
    let limits = rules.policies.iter().map(|(policy, period)| {
        let start = current.saturating_sub(changes_within(events, now, *period, true));
        match policy {
            Policy::Pods(n) => start + n,
            Policy::Percent(p) => (start as f64 * (1.0 + *p as f64 / 100.0)).ceil() as u64,
        }
    });
    let limit = if rules.select == "Min" { limits.min() } else { limits.max() };
    limit.unwrap_or(current)
}

fn scale_down_limit(current: u64, rules: &Rules, events: &[(Instant, i64)], now: Instant) -> u64 {
    if rules.select == "Disabled" {
        return current;
    }
    let limits = rules.policies.iter().map(|(policy, period)| {
        let start = current + changes_within(events, now, *period, false);
        match policy {
            Policy::Pods(n) => start.saturating_sub(*n),
            Policy::Percent(p) => (start as f64 * (1.0 - *p as f64 / 100.0)).max(0.0) as u64,
        }
    });
    let limit = if rules.select == "Min" { limits.max() } else { limits.min() };
    limit.unwrap_or(current)
}

fn condition(kind: &str, ok: bool, reason: &str, message: &str) -> Value {
    json!({
        "type": kind,
        "status": if ok { "True" } else { "False" },
        "reason": reason,
        "message": message,
    })
}

fn status_with(
    hpa: &Value,
    current: Option<u64>,
    desired: Option<u64>,
    current_metrics: Vec<Value>,
    conditions: Vec<Value>,
    scaled_at: Option<String>,
) -> Value {
    let old = &hpa["status"];
    let now = crate::store::now_rfc3339();
    let conditions: Vec<Value> = conditions
        .into_iter()
        .map(|mut c| {
            let previous = old["conditions"]
                .as_array()
                .and_then(|list| list.iter().find(|p| p["type"] == c["type"]));
            c["lastTransitionTime"] = match previous {
                Some(p) if p["status"] == c["status"] => p["lastTransitionTime"].clone(),
                _ => json!(now),
            };
            c
        })
        .collect();
    let mut status = json!({
        "currentReplicas": current.or_else(|| number(&old["currentReplicas"])).unwrap_or(0),
        "desiredReplicas": desired.or_else(|| number(&old["desiredReplicas"])).unwrap_or(0),
        "conditions": conditions,
    });
    if let Some(generation) = hpa["metadata"]["generation"].as_i64() {
        status["observedGeneration"] = json!(generation);
    }
    if !current_metrics.is_empty() {
        status["currentMetrics"] = json!(current_metrics);
    }
    match scaled_at {
        Some(at) => status["lastScaleTime"] = json!(at),
        None if !old["lastScaleTime"].is_null() => status["lastScaleTime"] = old["lastScaleTime"].clone(),
        None => {}
    }
    status
}

fn write_status(client: &Client, hpa: &mut Value, status: Value) -> bool {
    if hpa["status"] == status {
        return false;
    }
    hpa["status"] = status;
    let ns = hpa["metadata"]["namespace"].as_str().unwrap_or("default").to_string();
    let name = hpa["metadata"]["name"].as_str().unwrap_or("").to_string();
    let path = format!("/apis/autoscaling/v2/namespaces/{ns}/horizontalpodautoscalers/{name}");
    match client.put_json(&path, hpa) {
        Ok((code, body)) if code >= 300 => {
            eprintln!("hpa {ns}/{name}: status: {code} {}", body["message"].as_str().unwrap_or(""));
            false
        }
        Err(err) => {
            eprintln!("hpa {ns}/{name}: status: {err}");
            false
        }
        Ok(_) => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ready(used: u64, request: u64) -> Sample {
        Sample { ready: true, used: Some(used), request }
    }

    #[test]
    fn utilization_scales_to_the_target_ratio() {
        let target = Target::Utilization(50);
        // 3 pods at 90% of a 100m request against 50% → ceil(3 * 1.8) = 6.
        let (n, avg) = replicas_for(3, &[ready(90, 100), ready(90, 100), ready(90, 100)], &target).unwrap();
        assert_eq!((n, avg), (6, Average { utilization: 90, value: 90 }));
        // Within the 10% tolerance nothing changes.
        assert_eq!(replicas_for(3, &[ready(53, 100), ready(52, 100), ready(54, 100)], &target).unwrap().0, 3);
        // Idle pods scale down.
        assert_eq!(replicas_for(4, &[ready(5, 100), ready(5, 100), ready(5, 100), ready(5, 100)], &target).unwrap().0, 1);
    }

    #[test]
    fn missing_and_unready_pods_damp_the_change() {
        let target = Target::Utilization(50);
        let missing = Sample { ready: true, used: None, request: 100 };
        // Scale up: the pod without metrics counts as idle: (100+100+0)/300 / 0.5 = 1.33 → 4.
        assert_eq!(replicas_for(3, &[ready(100, 100), ready(100, 100), missing], &target).unwrap().0, 4);
        // Scale down: it counts as at target: (10+10+50)/300 / 0.5 = 0.47 → 2.
        assert_eq!(replicas_for(3, &[ready(10, 100), ready(10, 100), missing], &target).unwrap().0, 2);
        // Unready CPU pods are ignored when scaling down…
        let unready = Sample { ready: false, used: Some(500), request: 100 };
        assert_eq!(replicas_for(3, &[ready(10, 100), ready(10, 100), unready], &target).unwrap().0, 1);
        // …and count as idle when scaling up: (60+60+0)/300 / 0.5 = 0.8 is a
        // direction change, so the replicas stay.
        assert_eq!(replicas_for(3, &[ready(60, 100), ready(60, 100), unready], &target).unwrap().0, 3);
        assert!(replicas_for(3, &[unready], &target).is_err());
    }

    #[test]
    fn average_value_targets_use_raw_usage() {
        let target = Target::AverageValue(200 * 1024 * 1024);
        let mi = |n: u64| n * 1024 * 1024;
        let samples = [ready(mi(400), 0), ready(mi(400), 0)];
        let (n, avg) = replicas_for(2, &samples, &target).unwrap();
        assert_eq!((n, avg.value), (4, mi(400)));
    }

    #[test]
    fn metric_specs_cover_v2_v1_and_default() {
        let hpa = json!({"spec": {"metrics": [
            {"type": "Resource", "resource": {"name": "cpu", "target": {"type": "Utilization", "averageUtilization": 60}}},
            {"type": "ContainerResource", "containerResource": {"name": "memory", "container": "app", "target": {"type": "AverageValue", "averageValue": "256Mi"}}},
            {"type": "Pods", "pods": {}}
        ]}});
        let specs = metric_specs(&hpa);
        assert_eq!(specs[0], Ok(MetricSpec { resource: "cpu".into(), container: None, target: Target::Utilization(60) }));
        assert_eq!(
            specs[1],
            Ok(MetricSpec { resource: "memory".into(), container: Some("app".into()), target: Target::AverageValue(256 * 1024 * 1024) })
        );
        assert!(specs[2].is_err());
        let v1 = metric_specs(&json!({"spec": {"targetCPUUtilizationPercentage": 70}}));
        assert_eq!(v1[0].as_ref().unwrap().target, Target::Utilization(70));
        assert_eq!(metric_specs(&json!({"spec": {}}))[0].as_ref().unwrap().target, Target::Utilization(80));
        assert_eq!(quantity("cpu", "250000000n"), Some(250));
        assert_eq!(quantity("cpu", "1.5"), Some(1500));
    }

    #[test]
    fn evaluate_needs_requests_for_utilization_and_sums_containers() {
        let pods = vec![PodInfo {
            name: "web-0".into(),
            ready: true,
            requests: vec![("app".into(), Some(100), None), ("side".into(), Some(100), None)],
        }];
        let usage: Usage = [("web-0".to_string(), [("app".to_string(), (180, 0)), ("side".to_string(), (20, 0))].into())].into();
        let cpu = Ok(MetricSpec { resource: "cpu".into(), container: None, target: Target::Utilization(50) });
        let (n, status) = evaluate(&cpu, 1, &pods, &Ok(usage.clone())).unwrap();
        assert_eq!(n, 2);
        assert_eq!(status["resource"]["current"]["averageUtilization"], 100);
        let app_only = Ok(MetricSpec { resource: "cpu".into(), container: Some("app".into()), target: Target::Utilization(50) });
        assert_eq!(evaluate(&app_only, 1, &pods, &Ok(usage.clone())).unwrap().0, 4);
        let memory = Ok(MetricSpec { resource: "memory".into(), container: None, target: Target::Utilization(50) });
        assert!(evaluate(&memory, 1, &pods, &Ok(usage)).unwrap_err().contains("missing request for memory"));
    }

    #[test]
    fn selectors_support_labels_and_expressions() {
        let labels = json!({"app": "web", "tier": "front"});
        assert!(selector_matches(&json!({"matchLabels": {"app": "web"}}), &labels));
        assert!(!selector_matches(&json!({"matchLabels": {"app": "db"}}), &labels));
        assert!(selector_matches(&json!({"matchExpressions": [{"key": "tier", "operator": "In", "values": ["front", "back"]}]}), &labels));
        assert!(!selector_matches(&json!({"matchExpressions": [{"key": "tier", "operator": "DoesNotExist"}]}), &labels));
        assert!(!selector_matches(&json!({}), &labels));
    }

    #[test]
    fn scale_down_waits_for_the_stabilization_window() {
        let behavior = Behavior::from_spec(&Value::Null);
        let mut history = History::default();
        let start = Instant::now();
        // A high recommendation 60s ago keeps the replicas up.
        history.recommendations.push((start, 6));
        let now = start + Duration::from_secs(60);
        assert_eq!(normalize(2, 6, 1, 10, &behavior, &mut history, now).0, 6);
        // After the 300s window the low recommendations win.
        let later = start + Duration::from_secs(301);
        assert_eq!(normalize(2, 6, 1, 10, &behavior, &mut history, later).0, 2);
        // A zero window scales down at once.
        let fast = Behavior::from_spec(&json!({"scaleDown": {"stabilizationWindowSeconds": 0}}));
        assert_eq!(normalize(2, 6, 1, 10, &fast, &mut History::default(), now).0, 2);
    }

    #[test]
    fn scale_up_is_rate_limited_by_the_policies() {
        let behavior = Behavior::from_spec(&Value::Null);
        let now = Instant::now();
        // Default: max(+4 pods, +100%) per 15s from 3 → 7.
        let (n, limited) = normalize(20, 3, 1, 50, &behavior, &mut History::default(), now);
        assert_eq!((n, limited.map(|l| l.0)), (7, Some("ScaleUpLimit")));
        // Changes in the current period count against the limit: 3 → 7 just
        // happened, so the period started at 3 and 7 is still the cap.
        let mut history = History { events: vec![(now, 4)], ..Default::default() };
        assert_eq!(normalize(20, 7, 1, 50, &behavior, &mut history, now + Duration::from_secs(5)).0, 7);
        // maxReplicas caps first when lower.
        let (n, limited) = normalize(20, 3, 1, 5, &behavior, &mut History::default(), now);
        assert_eq!((n, limited.map(|l| l.0)), (5, Some("TooManyReplicas")));
        let one_pod = Behavior::from_spec(&json!({"scaleUp": {"policies": [{"type": "Pods", "value": 1, "periodSeconds": 60}]}}));
        assert_eq!(normalize(20, 3, 1, 50, &one_pod, &mut History::default(), now).0, 4);
        let disabled = Behavior::from_spec(&json!({"scaleUp": {"selectPolicy": "Disabled"}}));
        assert_eq!(normalize(20, 3, 1, 50, &disabled, &mut History::default(), now).0, 3);
    }
}
