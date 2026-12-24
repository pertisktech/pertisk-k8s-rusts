//! Host container runtimes (containerd, CRI-O, Docker, Podman).
//!
//! The kubelet reports the runtime that is really running on the node in
//! `status.nodeInfo.containerRuntimeVersion`, and pods that name an image are
//! started through that same runtime. When no external runtime is running the
//! node falls back to the built-in native runner in `runtime.rs`.

use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use serde_json::{json, Value};

use crate::exec::ExecOutput;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Runtime {
    Containerd,
    CriO,
    Docker,
    Podman,
}

impl Runtime {
    /// URL scheme used in `containerRuntimeVersion`, matching the Kubernetes convention.
    pub fn scheme(self) -> &'static str {
        match self {
            Runtime::Containerd => "containerd",
            Runtime::CriO => "cri-o",
            Runtime::Docker => "docker",
            Runtime::Podman => "podman",
        }
    }

    fn from_name(name: &str) -> Option<Self> {
        match name {
            "containerd" => Some(Runtime::Containerd),
            "cri-o" | "crio" => Some(Runtime::CriO),
            "docker" => Some(Runtime::Docker),
            "podman" => Some(Runtime::Podman),
            _ => None,
        }
    }

    /// The systemd unit that must be active for this runtime to count as running.
    /// Podman is daemonless, so it has no unit and is detected by its binary.
    fn unit(self) -> Option<&'static str> {
        match self {
            Runtime::Containerd => Some("containerd"),
            Runtime::CriO => Some("crio"),
            Runtime::Docker => Some("docker"),
            Runtime::Podman => None,
        }
    }

    /// Binaries the start hook needs for this runtime.
    fn binaries(self) -> &'static [&'static str] {
        match self {
            Runtime::Containerd => &["containerd", "ctr", "crictl"],
            Runtime::CriO => &["crio", "crictl"],
            Runtime::Docker => &["docker"],
            Runtime::Podman => &["podman"],
        }
    }
}

pub struct Host {
    pub runtime: Runtime,
    pub version: String,
}

/// Find the container runtime this node runs.
///
/// `PERTISK_CRI=off` disables the hook. `PERTISK_CRI=<name>` forces one runtime
/// (`containerd`, `cri-o`, `docker`, `podman`) and only checks that its binaries
/// exist. Unset, the first running runtime wins, in the order CRI-O, containerd,
/// Docker, Podman.
pub fn host_runtime() -> Option<Host> {
    let forced_env = std::env::var("PERTISK_CRI").ok();
    if forced_env.as_deref() == Some("off") {
        return None;
    }
    let forced = forced_env.as_deref().and_then(Runtime::from_name);
    let candidates = match forced {
        Some(rt) => vec![rt],
        None => vec![Runtime::CriO, Runtime::Containerd, Runtime::Docker, Runtime::Podman],
    };
    candidates.into_iter().find_map(|rt| {
        let usable = if forced.is_some() {
            rt.binaries().iter().all(|bin| has_binary(bin))
        } else {
            is_running(rt)
        };
        if !usable {
            return None;
        }
        let version = version_of(rt)?;
        Some(Host { runtime: rt, version })
    })
}

/// The value for `status.nodeInfo.containerRuntimeVersion`.
pub fn node_runtime_version() -> String {
    match host_runtime() {
        Some(host) => format!("{}://{}", host.runtime.scheme(), host.version),
        None => format!("pertisk-rust://{}", k8s_release::Info::get().git_version),
    }
}

fn is_running(rt: Runtime) -> bool {
    rt.binaries().iter().all(|bin| has_binary(bin))
        && rt.unit().map(unit_active).unwrap_or(true)
}

fn has_binary(name: &str) -> bool {
    std::env::var_os("PATH")
        .map(|path| std::env::split_paths(&path).any(|dir| dir.join(name).is_file()))
        .unwrap_or(false)
}

fn unit_active(unit: &str) -> bool {
    Command::new("systemctl")
        .args(["is-active", "--quiet", unit])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn version_of(rt: Runtime) -> Option<String> {
    let (bin, args): (&str, &[&str]) = match rt {
        Runtime::Containerd => ("ctr", &["--version"]),
        Runtime::CriO => ("crio", &["--version"]),
        Runtime::Docker => ("docker", &["--version"]),
        Runtime::Podman => ("podman", &["--version"]),
    };
    let out = Command::new(bin).args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    parse_version(&String::from_utf8_lossy(&out.stdout))
}

/// Pull the first version-looking token out of a `--version` line, such as
/// `Docker version 24.0.7, build afdd53b` or `crio version 1.37.5`.
pub fn parse_version(text: &str) -> Option<String> {
    text.split_whitespace()
        .map(|t| t.trim_start_matches('v').trim_end_matches(','))
        .find(|t| t.chars().next().is_some_and(|c| c.is_ascii_digit()) && t.contains('.'))
        .map(str::to_string)
}

/// Outcome of attempting to start a pod's container through the host runtime.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartOutcome {
    /// No external container runtime is active; caller falls back to native runner.
    NoRuntime,
    /// Container started successfully.
    Started {
        image: String,
        /// Primary IPv4 from CNI (if any).
        pod_ip: Option<String>,
        /// Primary IPv6 from CNI (if any).
        pod_ipv6: Option<String>,
    },
    /// Image pull failed (surface as `ImagePullBackOff`).
    ImagePullError(String),
    /// Sandbox or container create/start failed (surface as `CreateContainerError`).
    CreateError(String),
}

/// Start the first container of a pod through the host runtime.
pub fn start_container(namespace: &str, pod_name: &str, pod: &Value) -> StartOutcome {
    let Some(host) = host_runtime() else {
        return StartOutcome::NoRuntime;
    };
    // Host-network static pods (etcd, kube-apiserver, …) run as native
    // binaries. Creating CRI sandboxes for them remounts cgroup2 with a
    // private SELinux label and hits "Same superblock, different security
    // settings", then fails pulling official registry.k8s.io images.
    if crate::runtime::host_process_managed(pod) {
        return StartOutcome::NoRuntime;
    }
    let Some(image) = pod["spec"]["containers"]
        .as_array()
        .and_then(|c| c.first())
        .and_then(|c| c["image"].as_str())
    else {
        return StartOutcome::NoRuntime;
    };
    let cname = format!("k8s-{namespace}-{pod_name}");
    match host.runtime {
        Runtime::Podman => {
            if run_ok("podman", &["run", "-d", "--replace", "--name", &cname, image]) {
                StartOutcome::Started {
                    image: image.to_string(),
                    pod_ip: None,
                    pod_ipv6: None,
                }
            } else {
                StartOutcome::CreateError(format!("podman run failed for {image}"))
            }
        }
        // containerd and CRI-O both speak CRI; use crictl so sandboxes get CNI.
        Runtime::Containerd | Runtime::CriO => {
            start_cri(namespace, pod_name, pod, image, &cname)
        }
        Runtime::Docker => {
            let _ = run_ok("docker", &["rm", "-f", &cname]);
            if !run_ok("docker", &["pull", image]) {
                return StartOutcome::ImagePullError(format!("docker pull failed for {image}"));
            }
            if run_ok("docker", &["run", "-d", "--name", &cname, image]) {
                StartOutcome::Started {
                    image: image.to_string(),
                    pod_ip: None,
                    pod_ipv6: None,
                }
            } else {
                StartOutcome::CreateError(format!("docker run failed for {image}"))
            }
        }
    }
}

/// Stop and remove a pod's containers and sandbox on the host runtime.
pub fn stop_pod(namespace: &str, pod_name: &str) {
    let Some(host) = host_runtime() else {
        return;
    };
    let cname = format!("k8s-{namespace}-{pod_name}");
    match host.runtime {
        Runtime::CriO | Runtime::Containerd => remove_sandboxes_named(namespace, pod_name),
        Runtime::Podman => {
            let _ = run_ok("podman", &["rm", "-f", &cname]);
        }
        Runtime::Docker => {
            let _ = run_ok("docker", &["rm", "-f", &cname]);
        }
    }
}

/// Returns true when `/etc/cni/net.d` contains at least one CNI configuration file.
pub fn has_cni_config() -> bool {
    fs::read_dir("/etc/cni/net.d")
        .ok()
        .map(|entries| {
            entries.flatten().any(|e| {
                let name = e.file_name();
                let s = name.to_string_lossy();
                s.ends_with(".conf") || s.ends_with(".conflist") || s.ends_with(".json")
            })
        })
        .unwrap_or(false)
}

/// Start a pod via CRI (`crictl`) for CRI-O or containerd: create (or reuse) a
/// pod sandbox (CNI), pull images, run init containers to completion, then
/// start the first app container.
fn start_cri(namespace: &str, pod_name: &str, pod: &Value, image: &str, cname: &str) -> StartOutcome {
    let dir: PathBuf = std::env::temp_dir()
        .join("pertisk-cri")
        .join(format!("{namespace}-{pod_name}"));
    if let Err(err) = fs::create_dir_all(&dir) {
        return StartOutcome::CreateError(format!("create pod dir: {err}"));
    }
    let uid = pod_uid(pod, pod_name);
    let host_network = pod["spec"]["hostNetwork"].as_bool().unwrap_or(false);
    if !host_network && !has_cni_config() {
        // Upstream NetworkPluginNotReady: wait for the CNI (e.g. kcni's DaemonSet)
        // instead of starting the pod without a network.
        return StartOutcome::CreateError(
            "network is not ready: no CNI configuration in /etc/cni/net.d".into(),
        );
    }
    let use_cni = !host_network;
    let privileged_sandbox = pod_needs_privileged_sandbox(pod);
    // Write CRI logs into the kubelet layout so hostPath mounts of
    // `/var/log/pods` (promtail, etc.) see real files — not dangling
    // symlinks into /tmp/pertisk-cri outside that bind mount.
    let log_dir = pod_log_dir(namespace, pod_name, uid);
    if let Err(err) = fs::create_dir_all(&log_dir) {
        return StartOutcome::CreateError(format!("create log dir: {err}"));
    }
    let sandbox_path = dir.join("sandbox.json");
    let mut sandbox = sandbox_config_for(namespace, pod_name, uid, &log_dir, use_cni, privileged_sandbox);
    apply_pod_dns(&mut sandbox, pod, namespace, use_cni);
    if host_pid(pod) {
        sandbox["linux"]["security_context"]["namespace_options"]["pid"] = json!(NAMESPACE_MODE_NODE);
    }
    if let Err(err) = write_json(&sandbox_path, &sandbox) {
        return StartOutcome::CreateError(format!("write sandbox config: {err}"));
    }

    let init_containers = pod["spec"]["initContainers"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let mut images_to_pull = vec![image.to_string()];
    let app_containers = pod["spec"]["containers"].as_array().cloned().unwrap_or_default();
    for img in init_containers.iter().chain(app_containers.iter().skip(1)).filter_map(|c| c["image"].as_str()) {
        if !images_to_pull.iter().any(|i| i == img) {
            images_to_pull.push(img.to_string());
        }
    }
    for img in &images_to_pull {
        // Prefer a local image. Registry pulls often fail with Docker Hub
        // rate-limit / HTML bodies ("manifest is not JSON") even when the
        // image is already present in containerd.
        if image_present_locally(img) {
            continue;
        }
        if run_ok("crictl", &["pull", img]) || run_ok("ctr", &["-n", "k8s.io", "images", "pull", img])
        {
            continue;
        }
        // Last chance: pull may have partially failed after layers existed.
        if image_present_locally(img) {
            continue;
        }
        return StartOutcome::ImagePullError(format!(
            "failed to pull {img}: not present locally and registry pull failed"
        ));
    }

    // Drop a reused sandbox when it no longer matches the pod: CRI-O needs a
    // privileged sandbox for privileged containers, and hostNetwork pods must
    // not keep a prior CNI (POD-network) sandbox — otherwise Promtail etc. stay
    // unreachable on the host and cannot reach the apiserver.
    let mut reuse = reusable_sandbox(namespace, pod_name, uid);
    if let Some(old) = reuse.as_deref() {
        let priv_mismatch = privileged_sandbox && !sandbox_is_privileged(old);
        let net_mismatch = sandbox_uses_pod_network(old) != use_cni;
        if priv_mismatch || net_mismatch {
            let _ = run_ok("crictl", &["stopp", old]);
            let _ = run_ok("crictl", &["rmp", "-f", old]);
            reuse = None;
        }
    }
    let Some(pod_id) = reuse.or_else(|| run_pod_sandbox(&sandbox_path))
    else {
        let detail = capture_err("crictl", &["runp", &sandbox_path.to_string_lossy()]);
        return StartOutcome::CreateError(format!("crictl runp failed: {detail}"));
    };
    crate::pod_logs::archive_pod(&log_dir);

    let volume_roots = prepare_volume_roots(&dir, namespace, pod);
    for (idx, init) in init_containers.iter().enumerate() {
        let init_name = init["name"].as_str().unwrap_or("init");
        let cri_name = format!("init-{idx}-{init_name}");
        // Name reservation is global (name_pod_ns_uid_attempt), not per-sandbox.
        // Drop leftovers from prior sandboxes before create.
        remove_containers_named(&cri_name);
        let init_image = init["image"].as_str().unwrap_or(image);
        let mounts = with_hosts_mount(
            with_serviceaccount_mount(mounts_for_container(init, &volume_roots), &volume_roots),
            &dir,
            pod,
        );
        let container_path = dir.join(format!("init-{idx}.json"));
        if let Err(err) = write_json(
            &container_path,
            &container_config_for(&cri_name, init_image, init, pod, &mounts),
        ) {
            return StartOutcome::CreateError(format!("write init config: {err}"));
        }
        let Some(container_id) = create_container_in_pod(&pod_id, &container_path, &sandbox_path) else {
            let detail = capture_err(
                "crictl",
                &[
                    "create",
                    &pod_id,
                    &container_path.to_string_lossy(),
                    &sandbox_path.to_string_lossy(),
                ],
            );
            return StartOutcome::CreateError(format!(
                "crictl create failed for init {init_name}: {detail}"
            ));
        };
        if !run_ok("crictl", &["start", &container_id]) {
            return StartOutcome::CreateError(format!("crictl start failed for init {init_name}"));
        }
        if let Err(msg) = wait_container_exit(&container_id, 120) {
            return StartOutcome::CreateError(format!("init {init_name}: {msg}"));
        }
    }

    remove_containers_named(cname);
    let first = pod["spec"]["containers"].as_array().and_then(|c| c.first());
    let mounts = with_hosts_mount(
        with_serviceaccount_mount(
            first
                .map(|c| mounts_for_container(c, &volume_roots))
                .unwrap_or_else(|| prepare_pod_mounts(&dir, namespace, pod)),
            &volume_roots,
        ),
        &dir,
        pod,
    );
    let container_path = dir.join("container.json");
    let cfg = match first {
        Some(c) => container_config_for(cname, image, c, pod, &mounts),
        None => container_config_with_mounts(cname, image, pod, &mounts),
    };
    if let Err(err) = write_json(&container_path, &cfg) {
        return StartOutcome::CreateError(format!("write container config: {err}"));
    }
    let Some(container_id) = create_container_in_pod(&pod_id, &container_path, &sandbox_path) else {
        let detail = capture_err(
            "crictl",
            &[
                "create",
                &pod_id,
                &container_path.to_string_lossy(),
                &sandbox_path.to_string_lossy(),
            ],
        );
        return StartOutcome::CreateError(format!("crictl create failed for {image}: {detail}"));
    };
    if !run_ok("crictl", &["start", &container_id]) {
        return StartOutcome::CreateError(format!("crictl start failed for {image}"));
    }
    for (idx, container) in app_containers.iter().enumerate().skip(1) {
        let name = container["name"].as_str().unwrap_or("container");
        let mounts = with_hosts_mount(
            with_serviceaccount_mount(mounts_for_container(container, &volume_roots), &volume_roots),
            &dir,
            pod,
        );
        let cri_name = app_container_name(namespace, pod_name, idx, name);
        let cfg = container_config_for(&cri_name, container["image"].as_str().unwrap_or(image), container, pod, &mounts);
        let config_path = dir.join(format!("container-{idx}.json"));
        if let Err(err) = write_json(&config_path, &cfg) {
            return StartOutcome::CreateError(format!("write container {name} config: {err}"));
        }
        if let Err(err) = create_and_start(&pod_id, &cri_name, &config_path, &sandbox_path) {
            return StartOutcome::CreateError(format!("container {name}: {err}"));
        }
    }
    // Keep a copy under /tmp/pertisk-cri for kubectl logs readers that still
    // look there; hard-link when possible so both paths share the CRI file.
    mirror_logs_to_cri_dir(&log_dir, &dir, pod);
    let (pod_ip, pod_ipv6) = if use_cni {
        inspect_sandbox_ips(&pod_id)
    } else {
        (None, None)
    };
    StartOutcome::Started {
        image: image.to_string(),
        pod_ip,
        pod_ipv6,
    }
}

fn mirror_logs_to_cri_dir(log_dir: &Path, cri_dir: &Path, pod: &Value) {
    let link_or_copy = |src: &Path, dst: &Path| {
        if !src.exists() {
            return;
        }
        let _ = fs::remove_file(dst);
        if fs::hard_link(src, dst).is_err() {
            let _ = fs::copy(src, dst);
        }
    };
    if let Some(inits) = pod["spec"]["initContainers"].as_array() {
        for (idx, init) in inits.iter().enumerate() {
            let init_name = init["name"].as_str().unwrap_or("init");
            let src = log_dir.join(init_name).join("0.log");
            let dst = cri_dir.join(format!("init-{idx}-{init_name}.log"));
            link_or_copy(&src, &dst);
        }
    }
    if let Some(containers) = pod["spec"]["containers"].as_array() {
        for (idx, container) in containers.iter().enumerate() {
            let cname = container["name"].as_str().unwrap_or("container");
            let src = log_dir.join(cname).join("0.log");
            let ns = pod["metadata"]["namespace"].as_str().unwrap_or("");
            let pod_name = pod["metadata"]["name"].as_str().unwrap_or("");
            let dst = if idx == 0 {
                cri_dir.join(format!("k8s-{ns}-{pod_name}.log"))
            } else {
                cri_dir.join(format!("k8s-{ns}-{pod_name}-{cname}.log"))
            };
            link_or_copy(&src, &dst);
        }
    }
}

fn create_and_start(pod_id: &str, cri_name: &str, config_path: &Path, sandbox_path: &Path) -> Result<String, String> {
    remove_containers_named(cri_name);
    let Some(id) = create_container_in_pod(pod_id, config_path, sandbox_path) else {
        let detail = capture_err(
            "crictl",
            &["create", pod_id, &config_path.to_string_lossy(), &sandbox_path.to_string_lossy()],
        );
        return Err(format!("crictl create failed: {detail}"));
    };
    if !run_ok("crictl", &["start", &id]) {
        return Err("crictl start failed".into());
    }
    Ok(id)
}

/// Recreate app container `index` (> 0) of a running pod in its existing
/// sandbox from the config written when the pod started.
pub fn restart_sidecar(namespace: &str, pod_name: &str, index: usize, container: &str) -> Result<(), String> {
    let dir = std::env::temp_dir().join("pertisk-cri").join(format!("{namespace}-{pod_name}"));
    let config_path = dir.join(format!("container-{index}.json"));
    if index == 0 || !config_path.is_file() {
        return Err(format!("no saved config for container {container}"));
    }
    let pod_id = existing_sandbox(namespace, pod_name).ok_or("pod sandbox is gone")?;
    let cri_name = app_container_name(namespace, pod_name, index, container);
    crate::pod_logs::archive_container(Path::new(crate::pod_logs::LOG_ROOT), namespace, pod_name, container);
    create_and_start(&pod_id, &cri_name, &config_path, &dir.join("sandbox.json")).map(|_| ())
}

/// CRI name of the app container at `index`. The first keeps the historical
/// `k8s-<ns>-<pod>` so pods running before an upgrade are adopted.
pub fn app_container_name(namespace: &str, pod_name: &str, index: usize, container: &str) -> String {
    if index == 0 {
        format!("k8s-{namespace}-{pod_name}")
    } else {
        format!("k8s-{namespace}-{pod_name}-{container}")
    }
}

/// `crictl --name` takes an unanchored regex: `k8s-ns-web` also lists
/// `k8s-ns-web-2` and that pod's sidecars.
fn exact_name_filter(name: &str) -> String {
    let mut out = String::from("^");
    for c in name.chars() {
        if !(c.is_ascii_alphanumeric() || c == '-' || c == '_') {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('$');
    out
}

/// Newest container with exactly this CRI metadata name.
fn container_id(name: &str) -> Option<String> {
    capture("crictl", &["ps", "-a", "--name", &exact_name_filter(name), "-q"])
}

/// Remove every container matching CRI metadata name (all sandboxes).
fn remove_containers_named(name: &str) {
    let out = Command::new("crictl")
        .args(["ps", "-a", "--name", &exact_name_filter(name), "-q"])
        .output();
    let Ok(out) = out else {
        return;
    };
    for id in String::from_utf8_lossy(&out.stdout).lines() {
        let id = id.trim();
        if !id.is_empty() {
            let _ = run_ok("crictl", &["rm", "-f", id]);
        }
    }
}

/// `crictl create`, clearing a stale name reservation once on conflict.
/// On CRI-O "image not found", force a pull from the container config and retry.
fn create_container_in_pod(pod_id: &str, container_path: &Path, sandbox_path: &Path) -> Option<String> {
    let cpath = container_path.to_string_lossy();
    let spath = sandbox_path.to_string_lossy();
    if let Some(id) = capture("crictl", &["create", pod_id, &cpath, &spath]) {
        return Some(id);
    }
    let detail = capture_err("crictl", &["create", pod_id, &cpath, &spath]);
    if detail.contains("is reserved") || detail.contains("FailedPrecondition") {
        if let Some(id) = reserved_container_id_from_err(&detail) {
            let _ = run_ok("crictl", &["rm", "-f", &id]);
        }
        // Also drop by metadata name from the config file if present.
        if let Ok(cfg) = fs::read_to_string(container_path) {
            if let Ok(v) = serde_json::from_str::<Value>(&cfg) {
                if let Some(name) = v["metadata"]["name"].as_str() {
                    remove_containers_named(name);
                }
            }
        }
        return capture("crictl", &["create", pod_id, &cpath, &spath]);
    }
    // CRI-O: create before layers are visible → "failed to resolve image … not found".
    // Re-pull from the config image and try once more.
    if detail.contains("failed to resolve image")
        || detail.contains("not found")
        || detail.contains("ImageNotFound")
    {
        if let Ok(cfg) = fs::read_to_string(container_path) {
            if let Ok(v) = serde_json::from_str::<Value>(&cfg) {
                if let Some(img) = v["image"]["image"].as_str() {
                    let _ = run_ok("crictl", &["pull", img]);
                    let _ = run_ok("ctr", &["-n", "k8s.io", "images", "pull", img]);
                    return capture("crictl", &["create", pod_id, &cpath, &spath]);
                }
            }
        }
    }
    None
}

fn reserved_container_id_from_err(detail: &str) -> Option<String> {
    // "... is reserved for \"<64-hex>\""
    let marker = "is reserved for \"";
    let start = detail.find(marker)? + marker.len();
    let rest = &detail[start..];
    let end = rest.find('"')?;
    let id = &rest[..end];
    if id.len() >= 12 {
        Some(id.to_string())
    } else {
        None
    }
}

fn wait_container_exit(container_id: &str, timeout_secs: u64) -> Result<(), String> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(timeout_secs);
    loop {
        let out = Command::new("crictl")
            .args(["inspect", "-o", "json", container_id])
            .output()
            .map_err(|e| e.to_string())?;
        if out.status.success() {
            if let Ok(v) = serde_json::from_slice::<Value>(&out.stdout) {
                let state = v["status"]["state"].as_str().unwrap_or("");
                if state == "CONTAINER_EXITED" || state.contains("EXITED") {
                    let code = v["status"]["exitCode"].as_i64().unwrap_or(-1);
                    if code == 0 {
                        return Ok(());
                    }
                    return Err(format!("exited with code {code}"));
                }
            }
        }
        if std::time::Instant::now() >= deadline {
            return Err("timed out waiting for exit".into());
        }
        std::thread::sleep(std::time::Duration::from_millis(400));
    }
}

/// Look up CNI IPv4/IPv6 for an existing sandbox by pod name.
pub fn sandbox_network_ips(namespace: &str, pod_name: &str) -> (Option<String>, Option<String>) {
    match existing_sandbox(namespace, pod_name) {
        Some(id) => inspect_sandbox_ips(&id),
        None => (None, None),
    }
}

fn inspect_sandbox_ips(pod_id: &str) -> (Option<String>, Option<String>) {
    let out = Command::new("crictl")
        .args(["inspectp", "-o", "json", pod_id])
        .output();
    let Ok(out) = out else {
        return (None, None);
    };
    if !out.status.success() {
        return (None, None);
    }
    let Ok(v) = serde_json::from_slice::<Value>(&out.stdout) else {
        return (None, None);
    };
    let mut v4 = v["status"]["network"]["ip"]
        .as_str()
        .filter(|s| !s.is_empty() && !s.contains(':'))
        .map(str::to_string);
    let mut v6 = None;
    if let Some(extra) = v["status"]["network"]["additionalIps"].as_array() {
        for entry in extra {
            let Some(ip) = entry["ip"].as_str().filter(|s| !s.is_empty()) else {
                continue;
            };
            if ip.contains(':') {
                if v6.is_none() {
                    v6 = Some(ip.to_string());
                }
            } else if v4.is_none() {
                v4 = Some(ip.to_string());
            }
        }
    }
    // Some runtimes put the primary in `ip` as IPv6.
    if v4.is_none() {
        if let Some(ip) = v["status"]["network"]["ip"].as_str().filter(|s| s.contains(':')) {
            v6 = v6.or_else(|| Some(ip.to_string()));
        }
    }
    // Prefer CNI result when status.network is incomplete.
    if v4.is_none() || v6.is_none() {
        if let Some(ifaces) = v["info"]["cniResult"]["Interfaces"].as_object() {
            for (name, iface) in ifaces {
                if name == "lo" {
                    continue;
                }
                let Some(cfgs) = iface["IPConfigs"].as_array() else {
                    continue;
                };
                for cfg in cfgs {
                    let Some(ip) = cfg["IP"].as_str().filter(|s| !s.is_empty()) else {
                        continue;
                    };
                    if ip.contains(':') {
                        if v6.is_none() {
                            v6 = Some(ip.to_string());
                        }
                    } else if v4.is_none() {
                        v4 = Some(ip.to_string());
                    }
                }
            }
        }
    }
    (v4, v6)
}

fn prepare_pod_mounts(dir: &Path, namespace: &str, pod: &Value) -> Vec<Value> {
    let roots = prepare_volume_roots(dir, namespace, pod);
    let first = pod["spec"]["containers"].as_array().and_then(|c| c.first());
    let mut mounts = first
        .map(|c| mounts_for_container(c, &roots))
        .unwrap_or_default();
    if let Some(sa) = roots.get("__serviceaccount__") {
        mounts.insert(
            0,
            json!({
                "container_path": "/var/run/secrets/kubernetes.io/serviceaccount",
                "host_path": sa.to_string_lossy(),
                "readonly": true,
                "selinux_relabel": false
            }),
        );
    }
    mounts
}

fn pod_service_account(pod: &Value) -> &str {
    pod["spec"]["serviceAccountName"]
        .as_str()
        .or_else(|| pod["spec"]["serviceAccount"].as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("default")
}

/// Signed token for the pod's ServiceAccount from kube-apiserver (TokenRequest).
fn request_service_account_token(namespace: &str, account: &str) -> Result<String, String> {
    let client = kube_local_client().ok_or("no kubelet kubeconfig")?;
    let (_, response) = client
        .post_json(
            &format!("/api/v1/namespaces/{namespace}/serviceaccounts/{account}/token"),
            &json!({
                "apiVersion": "authentication.k8s.io/v1",
                "kind": "TokenRequest",
                "spec": {}
            }),
        )
        .map_err(|err| err.to_string())?;
    response["status"]["token"]
        .as_str()
        .filter(|token| token.starts_with(crate::sa_token::PREFIX))
        .map(str::to_string)
        .ok_or_else(|| "TokenRequest returned no signed token".to_string())
}

/// Write `token` (and a kubeconfig using it) into the projected SA directory.
/// Falls back to the legacy unsigned form when the apiserver cannot be asked,
/// which it accepts only with PERTISK_ACCEPT_LEGACY_SA_TOKENS.
fn write_service_account_token(sa_dir: &Path, namespace: &str, pod: &Value) -> bool {
    let account = pod_service_account(pod);
    let (token, signed) = match request_service_account_token(namespace, account) {
        Ok(token) => (token, true),
        Err(err) => {
            eprintln!("serviceaccount token for {namespace}/{account}: {err}");
            (format!("pertisk-sa:{namespace}:{account}"), false)
        }
    };
    let _ = fs::write(sa_dir.join("token"), &token);
    // Helm / some clients ignore in-cluster env and require a kubeconfig file
    // (Config::infer falls back to ~/.kube/config and errors if neither works).
    if let Some((host, port)) = detect_apiserver_endpoint() {
        let kubeconfig = format!(
            r#"apiVersion: v1
kind: Config
clusters:
- cluster:
    certificate-authority: /var/run/secrets/kubernetes.io/serviceaccount/ca.crt
    server: https://{host}:{port}
  name: pertisk
contexts:
- context:
    cluster: pertisk
    user: sa
  name: pertisk
current-context: pertisk
users:
- name: sa
  user:
    token: {token}
"#
        );
        let _ = fs::write(sa_dir.join("kubeconfig"), kubeconfig);
    }
    signed
}

/// Replace a running pod's unsigned token in place; the directory is
/// bind-mounted, so the container sees the new file without a restart.
pub fn refresh_service_account_token(namespace: &str, pod_name: &str, pod: &Value) {
    let sa_dir = std::env::temp_dir()
        .join("pertisk-cri")
        .join(format!("{namespace}-{pod_name}"))
        .join("serviceaccount");
    let Ok(current) = fs::read_to_string(sa_dir.join("token")) else {
        return;
    };
    if current.starts_with(crate::sa_token::PREFIX) {
        return;
    }
    if write_service_account_token(&sa_dir, namespace, pod) {
        eprintln!("serviceaccount token for {namespace}/{pod_name} replaced with a signed token");
    }
}

/// `chmod -R <who>+rw?X` without a `chmod` binary (KOS rootfs has none): OR
/// `bits` into every mode, plus `exec_bits` on directories and already-executable files.
fn grant_mode_recursive(path: &Path, bits: u32, exec_bits: u32) {
    use std::os::unix::fs::PermissionsExt;
    let Ok(meta) = fs::symlink_metadata(path) else {
        return;
    };
    if meta.file_type().is_symlink() {
        return;
    }
    let mode = meta.permissions().mode() & 0o7777;
    let mut want = mode | bits;
    if meta.is_dir() || mode & 0o111 != 0 {
        want |= exec_bits;
    }
    if want != mode {
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(want));
    }
    if meta.is_dir() {
        for entry in fs::read_dir(path).into_iter().flatten().flatten() {
            grant_mode_recursive(&entry.path(), bits, exec_bits);
        }
    }
}

/// `chown -R :gid` without a `chown` binary.
fn chown_group_recursive(path: &Path, gid: u32) {
    let _ = std::os::unix::fs::lchown(path, None, Some(gid));
    if fs::symlink_metadata(path).is_ok_and(|m| m.is_dir()) {
        for entry in fs::read_dir(path).into_iter().flatten().flatten() {
            chown_group_recursive(&entry.path(), gid);
        }
    }
}

/// Materialize host paths for every pod volume (emptyDir, hostPath, …) once so
/// init and app containers share the same directories.
fn prepare_volume_roots(dir: &Path, namespace: &str, pod: &Value) -> HashMap<String, PathBuf> {
    let mut roots = HashMap::new();
    let sa_dir = dir.join("serviceaccount");
    if fs::create_dir_all(&sa_dir).is_ok() {
        let _ = fs::write(sa_dir.join("namespace"), namespace);
        if let Ok(ca) = fs::read("/etc/kubernetes/pki/ca.crt") {
            let _ = fs::write(sa_dir.join("ca.crt"), ca);
        } else if let Some(ca_pem) = extract_kubelet_ca_pem() {
            let _ = fs::write(sa_dir.join("ca.crt"), ca_pem);
        }
        write_service_account_token(&sa_dir, namespace, pod);
        // Containers often run non-root; projected SA files must be readable.
        // Use shared MCS level s0 (not a private :Z category) so every sandbox
        // can read the token — private labels cause "permission denied".
        grant_mode_recursive(&sa_dir, 0o444, 0o111);
        let _ = run_ok(
            "chcon",
            &[
                "-R",
                "-u",
                "system_u",
                "-r",
                "object_r",
                "-t",
                "container_file_t",
                "-l",
                "s0",
                &sa_dir.to_string_lossy(),
            ],
        );
        roots.insert("__serviceaccount__".into(), sa_dir);
    }
    let volumes = pod["spec"]["volumes"].as_array().cloned().unwrap_or_default();
    for vol in volumes {
        let Some(vname) = vol["name"].as_str() else {
            continue;
        };
        if let Some(hp) = vol["hostPath"]["path"].as_str() {
            let path = PathBuf::from(hp);
            let _ = fs::create_dir_all(&path);
            roots.insert(vname.to_string(), path);
        } else if vol["emptyDir"].is_object()
            || vol["projected"].is_object()
            || vol["configMap"].is_object()
            || vol["secret"].is_object()
            || vol["downwardAPI"].is_object()
        {
            let ed = dir.join("volumes").join(vname);
            if fs::create_dir_all(&ed).is_ok() {
                grant_mode_recursive(&ed, 0o666, 0o111);
                let _ = run_ok(
                    "chcon",
                    &[
                        "-R",
                        "-u",
                        "system_u",
                        "-r",
                        "object_r",
                        "-t",
                        "container_file_t",
                        "-l",
                        "s0",
                        &ed.to_string_lossy(),
                    ],
                );
                materialize_projection(&ed, namespace, pod, &vol);
                roots.insert(vname.to_string(), ed);
            }
        } else if let Some(nfs) = vol["nfs"].as_object() {
            if let (Some(server), Some(path)) = (
                nfs.get("server").and_then(|v| v.as_str()),
                nfs.get("path").and_then(|v| v.as_str()),
            ) {
                let target = dir.join("volumes").join(vname);
                if fs::create_dir_all(&target).is_ok() {
                    let src = format!("{server}:{path}");
                    let _ = run_ok("mount", &["-t", "nfs", &src, &target.to_string_lossy()]);
                    roots.insert(vname.to_string(), target);
                }
            }
        } else if let Some(csi) = vol["csi"].as_object() {
            if let Some(driver) = csi.get("driver").and_then(|v| v.as_str()) {
                let uid = pod["metadata"]["uid"].as_str().unwrap_or("pod");
                let target = PathBuf::from(format!(
                    "/var/lib/kubelet/pods/{uid}/volumes/kubernetes.io~csi/{vname}/mount"
                ));
                if fs::create_dir_all(&target).is_ok() {
                    let sock = format!("/var/lib/kubelet/plugins/{driver}/csi.sock");
                    if Path::new(&sock).exists() && has_binary("csc") {
                        let endpoint = format!("unix://{sock}");
                        let _ = run_ok(
                            "csc",
                            &[
                                "node",
                                "publish",
                                "--endpoint",
                                &endpoint,
                                "--target-path",
                                &target.to_string_lossy(),
                                vname,
                            ],
                        );
                    }
                    roots.insert(vname.to_string(), target);
                }
            }
        } else if let Some(pvc) = vol["persistentVolumeClaim"].as_object() {
            if let Some(claim) = pvc.get("claimName").and_then(|v| v.as_str()) {
                let uid = pod["metadata"]["uid"].as_str().unwrap_or("pod");
                let target = PathBuf::from(format!(
                    "/var/lib/kubelet/pods/{uid}/volumes/kubernetes.io~pvc/{claim}"
                ));
                let _ = fs::create_dir_all(&target);
                // Resolve PVC → PV and mount backed storage (NFS/hostPath).
                // Without this, pods only get an empty local directory.
                if let Some(client) = kube_local_client() {
                    if let Ok(pvc_obj) = client.get_json(&format!(
                        "/api/v1/namespaces/{namespace}/persistentvolumeclaims/{claim}"
                    )) {
                        if let Some(pv_name) = pvc_obj["spec"]["volumeName"].as_str() {
                            if let Ok(pv) =
                                client.get_json(&format!("/api/v1/persistentvolumes/{pv_name}"))
                            {
                                mount_persistent_volume(&pv, &target);
                            }
                        }
                    }
                }
                // Match pod fsGroup so non-root containers can write (NFS often
                // ignores fsGroup; explicit chown covers static NFS PVs).
                if let Some(gid) = pod["spec"]["securityContext"]["fsGroup"].as_u64() {
                    chown_group_recursive(&target, gid as u32);
                    grant_mode_recursive(&target, 0o060, 0o010);
                }
                roots.insert(vname.to_string(), target);
            }
        }
    }
    roots
}

fn mounts_for_container(container: &Value, roots: &HashMap<String, PathBuf>) -> Vec<Value> {
    let mut mounts = Vec::new();
    for vm in container["volumeMounts"].as_array().cloned().unwrap_or_default() {
        let Some(vname) = vm["name"].as_str() else { continue };
        let Some(mount_path) = vm["mountPath"].as_str() else { continue };
        let Some(host) = roots.get(vname) else { continue };
        let readonly = vm["readOnly"].as_bool().unwrap_or(false);
        let _ = fs::create_dir_all(host);
        mounts.push(json!({
            "container_path": mount_path.trim_end_matches('/'),
            "host_path": host.to_string_lossy(),
            "readonly": readonly,
            "selinux_relabel": false
        }));
    }
    resolve_overlapping_mounts(mounts)
}

/// CRI-O fails create when a parent path is mounted read-only and a child
/// hostPath needs `mkdir` under it (`Read-only file system`). Fold parent
/// emptyDir/config contents into the host tree and drop the parent mount.
///
/// When the parent and children already share one host tree (e.g. Cilium's
/// `/var/run/cilium` hostPath plus `/var/run/cilium/envoy/sockets`), keep the
/// parent mount. Dropping it left the agent with a private `/var/run/cilium`
/// so `cilium.sock` never appeared on the host and CNI ADD timed out.
fn resolve_overlapping_mounts(mounts: Vec<Value>) -> Vec<Value> {
    let normalized: Vec<(String, PathBuf, Value)> = mounts
        .into_iter()
        .filter_map(|m| {
            let path = m["container_path"].as_str()?.trim_end_matches('/').to_string();
            let host = PathBuf::from(m["host_path"].as_str()?);
            Some((path, host, m))
        })
        .collect();
    let mut keep = Vec::new();
    for (path, host, mount) in &normalized {
        let child_entries: Vec<&(String, PathBuf, Value)> = normalized
            .iter()
            .filter(|(other, _, _)| other != path && other.starts_with(&format!("{path}/")))
            .collect();
        if child_entries.is_empty() {
            keep.push(mount.clone());
            continue;
        }
        // RW parents (Cilium `/var/run/cilium` hostPath) must stay mounted even
        // when children bind files/dirs under them — including mounts whose host
        // path is a sibling (`/var/run/cilium.pid` → `.../cilium.pid`). Dropping
        // the parent left a private container dir so `cilium.sock` never reached
        // the host and CNI ADD timed out.
        let readonly = mount["readonly"].as_bool().unwrap_or(false);
        if !readonly {
            keep.push(mount.clone());
            continue;
        }
        // RO parent overlaps children (configMap/emptyDir vs hostPath sockets).
        // Copy parent files into the shared host dir and re-bind each file so
        // the container still sees them without a RO parent mount that blocks
        // CRI-O mkdir for child hostPaths.
        for (_, child_host, _) in &child_entries {
            if let Some(shared) = child_host.parent() {
                let _ = fs::create_dir_all(shared);
                let _ = copy_dir_contents(host, shared);
                if let Ok(entries) = fs::read_dir(host) {
                    for entry in entries.flatten() {
                        let name = entry.file_name();
                        let name_str = name.to_string_lossy();
                        if entry.path().is_dir() {
                            continue;
                        }
                        let host_file = shared.join(&*name);
                        let container_file = format!("{path}/{name_str}");
                        if normalized.iter().any(|(p, _, _)| p == &container_file) {
                            continue;
                        }
                        keep.push(json!({
                            "container_path": container_file,
                            "host_path": host_file.to_string_lossy(),
                            "readonly": mount["readonly"].as_bool().unwrap_or(true),
                            "selinux_relabel": false
                        }));
                    }
                }
            }
        }
    }
    keep
}

fn copy_dir_contents(src: &Path, dst: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dst)?;
    if !src.is_dir() {
        return Ok(());
    }
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let to = dst.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir_contents(&entry.path(), &to)?;
        } else {
            let _ = fs::copy(entry.path(), &to);
        }
    }
    Ok(())
}

/// `/etc/hosts` for pods with `spec.hostAliases`: the host's (hostNetwork) or a
/// localhost-only base, plus the alias lines.
fn hosts_file_contents(pod: &Value) -> Option<String> {
    let aliases = pod["spec"]["hostAliases"].as_array().filter(|a| !a.is_empty())?;
    let mut out = if pod["spec"]["hostNetwork"].as_bool().unwrap_or(false) {
        fs::read_to_string("/etc/hosts").unwrap_or_default()
    } else {
        String::new()
    };
    if out.is_empty() {
        out.push_str("127.0.0.1\tlocalhost\n::1\tlocalhost ip6-localhost ip6-loopback\n");
    }
    if !out.ends_with('\n') {
        out.push('\n');
    }
    out.push_str("# Entries added by HostAliases.\n");
    for alias in aliases {
        let Some(ip) = alias["ip"].as_str() else {
            continue;
        };
        let names: Vec<&str> = alias["hostnames"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|h| h.as_str())
            .collect();
        if !names.is_empty() {
            out.push_str(&format!("{ip}\t{}\n", names.join("\t")));
        }
    }
    Some(out)
}

fn with_hosts_mount(mut mounts: Vec<Value>, dir: &Path, pod: &Value) -> Vec<Value> {
    let Some(contents) = hosts_file_contents(pod) else {
        return mounts;
    };
    let path = dir.join("etc-hosts");
    if fs::write(&path, contents).is_err() || mounts.iter().any(|m| m["container_path"] == "/etc/hosts") {
        return mounts;
    }
    mounts.push(json!({
        "container_path": "/etc/hosts",
        "host_path": path.to_string_lossy(),
        "readonly": false,
        "selinux_relabel": false
    }));
    mounts
}

fn with_serviceaccount_mount(
    mut mounts: Vec<Value>,
    roots: &HashMap<String, PathBuf>,
) -> Vec<Value> {
    if let Some(sa) = roots.get("__serviceaccount__") {
        if !mounts
            .iter()
            .any(|m| m["container_path"] == "/var/run/secrets/kubernetes.io/serviceaccount")
        {
            mounts.insert(
                0,
                json!({
                    "container_path": "/var/run/secrets/kubernetes.io/serviceaccount",
                    "host_path": sa.to_string_lossy(),
                    "readonly": true,
                    "selinux_relabel": false
                }),
            );
        }
    }
    mounts
}

fn resolve_env_value(env: &Value, pod: &Value) -> String {
    if let Some(v) = env["value"].as_str() {
        return v.to_string();
    }
    let vf = &env["valueFrom"];
    if let Some(field) = vf["fieldRef"]["fieldPath"].as_str() {
        return match field {
            "metadata.name" => pod["metadata"]["name"].as_str().unwrap_or("").to_string(),
            "metadata.namespace" => pod["metadata"]["namespace"].as_str().unwrap_or("").to_string(),
            "metadata.uid" => pod["metadata"]["uid"].as_str().unwrap_or("").to_string(),
            "spec.nodeName" => pod["spec"]["nodeName"].as_str().unwrap_or("").to_string(),
            "status.podIP" => pod["status"]["podIP"].as_str().unwrap_or("").to_string(),
            "status.hostIP" => pod["status"]["hostIP"].as_str().unwrap_or("").to_string(),
            _ => String::new(),
        };
    }
    if let Some(cm) = vf["configMapKeyRef"].as_object() {
        let optional = cm.get("optional").and_then(|v| v.as_bool()).unwrap_or(false);
        let Some(name) = cm.get("name").and_then(|v| v.as_str()) else {
            return String::new();
        };
        let Some(key) = cm.get("key").and_then(|v| v.as_str()) else {
            return String::new();
        };
        let ns = pod["metadata"]["namespace"].as_str().unwrap_or("default");
        return read_configmap_key(ns, name, key).unwrap_or_else(|| {
            if optional {
                String::new()
            } else {
                String::new()
            }
        });
    }
    if let Some(sec) = vf["secretKeyRef"].as_object() {
        let Some(name) = sec.get("name").and_then(|v| v.as_str()) else {
            return String::new();
        };
        let Some(key) = sec.get("key").and_then(|v| v.as_str()) else {
            return String::new();
        };
        let ns = pod["metadata"]["namespace"].as_str().unwrap_or("default");
        return read_secret_key(ns, name, key).unwrap_or_default();
    }
    String::new()
}

fn kube_local_client() -> Option<crate::Client> {
    crate::Client::from_kubeconfig_file(Path::new("/etc/kubernetes/kubelet.conf"))
        .or_else(|_| crate::Client::from_kubeconfig_file(Path::new("/etc/kubernetes/admin.conf")))
        .ok()
}

/// Mount a PersistentVolume's backend onto `target` (NFS or hostPath).
/// Idempotent: skips when `target` is already a mountpoint.
fn mount_persistent_volume(pv: &Value, target: &Path) {
    if is_mountpoint(target) {
        return;
    }
    let _ = fs::create_dir_all(target);
    if let Some(nfs) = pv["spec"]["nfs"].as_object() {
        if let (Some(server), Some(path)) = (
            nfs.get("server").and_then(|v| v.as_str()),
            nfs.get("path").and_then(|v| v.as_str()),
        ) {
            let src = format!("{server}:{path}");
            // Prefer nfs4 (matches typical Alma/RHEL exports); fall back to nfs.
            if !run_ok("mount", &["-t", "nfs4", &src, &target.to_string_lossy()]) {
                let _ = run_ok("mount", &["-t", "nfs", &src, &target.to_string_lossy()]);
            }
        }
        return;
    }
    if let Some(hp) = pv["spec"]["hostPath"]["path"].as_str() {
        let src = PathBuf::from(hp);
        let _ = fs::create_dir_all(&src);
        let _ = run_ok(
            "mount",
            &[
                "--bind",
                &src.to_string_lossy(),
                &target.to_string_lossy(),
            ],
        );
    }
}

fn is_mountpoint(path: &Path) -> bool {
    let Ok(s) = fs::read_to_string("/proc/self/mountinfo") else {
        return false;
    };
    let needle = format!(" {}", path.to_string_lossy());
    s.lines().any(|line| {
        line.split_whitespace()
            .nth(4)
            .map(|mp| mp == path.to_string_lossy())
            .unwrap_or(false)
            || line.contains(&format!("{needle} "))
    })
}

fn read_configmap_key(namespace: &str, name: &str, key: &str) -> Option<String> {
    let client = kube_local_client()?;
    let cm = client
        .get_json(&format!("/api/v1/namespaces/{namespace}/configmaps/{name}"))
        .ok()?;
    cm["data"][key].as_str().map(str::to_string)
}

fn read_secret_key(namespace: &str, name: &str, key: &str) -> Option<String> {
    let client = kube_local_client()?;
    let secret = client
        .get_json(&format!("/api/v1/namespaces/{namespace}/secrets/{name}"))
        .ok()?;
    let b64 = secret["data"][key].as_str()?;
    let out = Command::new("base64")
        .args(["-d"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .ok()
        .and_then(|mut child| {
            use std::io::Write;
            if let Some(mut stdin) = child.stdin.take() {
                let _ = stdin.write_all(b64.as_bytes());
            }
            child.wait_with_output().ok()
        })?;
    if out.status.success() {
        String::from_utf8(out.stdout).ok()
    } else {
        None
    }
}

fn expand_env_refs(raw: &str, envs: &[Value]) -> String {
    let mut out = raw.to_string();
    for env in envs {
        let Some(key) = env["key"].as_str() else { continue };
        let value = env["value"].as_str().unwrap_or("");
        out = out.replace(&format!("$({key})"), value);
        out = out.replace(&format!("${{{key}}}"), value);
    }
    out
}

/// Keys of a ConfigMap (`data` and base64 `binaryData`).
fn configmap_files(namespace: &str, name: &str) -> Option<Vec<(String, Vec<u8>)>> {
    use base64::Engine as _;
    let cm = kube_local_client()?
        .get_json(&format!("/api/v1/namespaces/{namespace}/configmaps/{name}"))
        .ok()?;
    let mut files = Vec::new();
    for (key, value) in cm["data"].as_object().into_iter().flatten() {
        if let Some(text) = value.as_str() {
            files.push((key.clone(), text.as_bytes().to_vec()));
        }
    }
    for (key, value) in cm["binaryData"].as_object().into_iter().flatten() {
        if let Some(bytes) = value
            .as_str()
            .and_then(|b64| base64::engine::general_purpose::STANDARD.decode(b64.trim()).ok())
        {
            files.push((key.clone(), bytes));
        }
    }
    Some(files)
}

/// Keys of a Secret. Prefer `.data` (base64); `.stringData` covers objects
/// stored before the apiserver normalized it on write.
fn secret_files(namespace: &str, name: &str) -> Option<Vec<(String, Vec<u8>)>> {
    use base64::Engine as _;
    let secret = kube_local_client()?
        .get_json(&format!("/api/v1/namespaces/{namespace}/secrets/{name}"))
        .ok()?;
    let mut files: Vec<(String, Vec<u8>)> = Vec::new();
    for (key, value) in secret["data"].as_object().into_iter().flatten() {
        if let Some(bytes) = value
            .as_str()
            .and_then(|b64| base64::engine::general_purpose::STANDARD.decode(b64.trim()).ok())
        {
            files.push((key.clone(), bytes));
        }
    }
    for (key, value) in secret["stringData"].as_object().into_iter().flatten() {
        if files.iter().any(|(k, _)| k == key) {
            continue;
        }
        if let Some(text) = value.as_str() {
            files.push((key.clone(), text.as_bytes().to_vec()));
        }
    }
    Some(files)
}

/// A projection path must stay inside the volume.
fn volume_relative(path: &str) -> Option<&Path> {
    let path = Path::new(path);
    let safe = !path.as_os_str().is_empty()
        && path
            .components()
            .all(|part| matches!(part, std::path::Component::Normal(_)));
    safe.then_some(path)
}

fn write_volume_file(target: &Path, path: &str, bytes: &[u8]) {
    let Some(relative) = volume_relative(path) else {
        return;
    };
    let file = target.join(relative);
    if let Some(parent) = file.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let _ = fs::write(file, bytes);
}

/// Write ConfigMap/Secret keys as upstream does: every key, or with `items`
/// only the listed keys at their `path`.
fn project_keys(target: &Path, files: &[(String, Vec<u8>)], items: Option<&Vec<Value>>) {
    match items.filter(|items| !items.is_empty()) {
        None => {
            for (key, bytes) in files {
                write_volume_file(target, key, bytes);
            }
        }
        Some(items) => {
            for item in items {
                let (Some(key), Some(path)) = (item["key"].as_str(), item["path"].as_str()) else {
                    continue;
                };
                if let Some((_, bytes)) = files.iter().find(|(k, _)| k == key) {
                    write_volume_file(target, path, bytes);
                }
            }
        }
    }
}

/// Downward API `fieldRef.fieldPath` values a file can project.
fn downward_field(pod: &Value, field_path: &str) -> Option<String> {
    let map_lines = |map: &Value| {
        let mut lines: Vec<String> = map
            .as_object()
            .into_iter()
            .flatten()
            .map(|(k, v)| format!("{k}={}", serde_json::to_string(v.as_str().unwrap_or("")).unwrap_or_default()))
            .collect();
        lines.sort();
        lines.join("\n")
    };
    let text = |pointer: &str| pod.pointer(pointer).and_then(Value::as_str).map(str::to_string);
    match field_path {
        "metadata.name" => text("/metadata/name"),
        "metadata.namespace" => text("/metadata/namespace"),
        "metadata.uid" => text("/metadata/uid"),
        "metadata.labels" => Some(map_lines(&pod["metadata"]["labels"])),
        "metadata.annotations" => Some(map_lines(&pod["metadata"]["annotations"])),
        "spec.nodeName" => text("/spec/nodeName"),
        "spec.serviceAccountName" => Some(pod_service_account(pod).to_string()),
        "status.podIP" => text("/status/podIP"),
        "status.hostIP" => text("/status/hostIP"),
        other => {
            let key = other
                .strip_prefix("metadata.labels['")
                .map(|k| ("labels", k))
                .or_else(|| other.strip_prefix("metadata.annotations['").map(|k| ("annotations", k)))?;
            let name = key.1.strip_suffix("']")?;
            pod["metadata"][key.0][name].as_str().map(str::to_string)
        }
    }
}

fn project_downward(target: &Path, pod: &Value, items: Option<&Vec<Value>>) {
    for item in items.into_iter().flatten() {
        let (Some(path), Some(field)) = (item["path"].as_str(), item["fieldRef"]["fieldPath"].as_str()) else {
            continue;
        };
        if let Some(value) = downward_field(pod, field) {
            write_volume_file(target, path, value.as_bytes());
        }
    }
}

/// Fill a configMap, secret, downwardAPI or projected volume directory.
fn materialize_projection(target: &Path, namespace: &str, pod: &Value, volume: &Value) {
    let source = |kind: &str, spec: &Value| match kind {
        "configMap" => spec["name"]
            .as_str()
            .and_then(|name| configmap_files(namespace, name))
            .map(|files| project_keys(target, &files, spec["items"].as_array())),
        "secret" => spec["secretName"]
            .as_str()
            .or_else(|| spec["name"].as_str())
            .and_then(|name| secret_files(namespace, name))
            .map(|files| project_keys(target, &files, spec["items"].as_array())),
        "downwardAPI" => {
            project_downward(target, pod, spec["items"].as_array());
            Some(())
        }
        "serviceAccountToken" => {
            let path = spec["path"].as_str().unwrap_or("token");
            match request_service_account_token(namespace, pod_service_account(pod)) {
                Ok(token) => write_volume_file(target, path, token.as_bytes()),
                Err(err) => eprintln!("projected serviceAccountToken for {namespace}: {err}"),
            }
            Some(())
        }
        _ => Some(()),
    };
    for kind in ["configMap", "secret", "downwardAPI"] {
        if volume[kind].is_object() {
            source(kind, &volume[kind]);
        }
    }
    for item in volume["projected"]["sources"].as_array().into_iter().flatten() {
        for kind in ["configMap", "secret", "downwardAPI", "serviceAccountToken"] {
            if item[kind].is_object() {
                source(kind, &item[kind]);
            }
        }
    }
}

fn resolve_probe_port(port_val: Option<&Value>, container: &Value) -> Option<u16> {
    let val = port_val?;
    if let Some(n) = val.as_u64() {
        return (n > 0 && n <= 65535).then_some(n as u16);
    }
    if let Some(name) = val.as_str() {
        if let Ok(n) = name.parse::<u16>() {
            return (n > 0).then_some(n);
        }
        if let Some(ports) = container["ports"].as_array() {
            for p in ports {
                if p["name"].as_str() == Some(name) {
                    if let Some(cp) = p["containerPort"].as_u64() {
                        return (cp > 0 && cp <= 65535).then_some(cp as u16);
                    }
                }
            }
        }
    }
    None
}

/// Parse a kubelet env-file (`KEY=value` lines).
///
/// Matches Kubernetes 1.38: reject a hash immediately after a closing single
/// quote (`KEY='value'#suffix`). A space/tab before `#` starts a comment.
pub fn parse_env_file(contents: &str) -> Result<Vec<(String, String)>, String> {
    let mut out = Vec::new();
    for (idx, raw) in contents.lines().enumerate() {
        let line_no = idx + 1;
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, rest)) = line.split_once('=') else {
            return Err(format!("env file line {line_no}: missing '='"));
        };
        let key = key.trim();
        if key.is_empty() {
            return Err(format!("env file line {line_no}: empty key"));
        }
        let value = parse_env_file_value(rest, line_no)?;
        out.push((key.to_string(), value));
    }
    Ok(out)
}

fn parse_env_file_value(rest: &str, line_no: usize) -> Result<String, String> {
    let rest = rest.trim_start();
    if let Some(inner) = rest.strip_prefix('\'') {
        let Some(end) = inner.find('\'') else {
            return Err(format!("env file line {line_no}: unclosed single quote"));
        };
        let value = &inner[..end];
        let after = &inner[end + 1..];
        if after.starts_with('#') {
            return Err(format!(
                "env file line {line_no}: hash immediately after closing quote is not allowed"
            ));
        }
        if after.is_empty()
            || after.starts_with(|c: char| c == ' ' || c == '\t')
        {
            return Ok(value.to_string());
        }
        return Err(format!(
            "env file line {line_no}: unexpected trailing characters after quoted value"
        ));
    }
    if let Some(inner) = rest.strip_prefix('"') {
        let Some(end) = inner.find('"') else {
            return Err(format!("env file line {line_no}: unclosed double quote"));
        };
        return Ok(inner[..end].to_string());
    }
    // Unquoted: `#` starts a comment when at the start or after space/tab.
    let mut end = rest.len();
    for (i, ch) in rest.char_indices() {
        if ch == '#'
            && (i == 0 || rest[..i].ends_with(|c: char| c == ' ' || c == '\t'))
        {
            end = i;
            break;
        }
    }
    Ok(rest[..end].trim_end().to_string())
}

/// Evaluate a Kubernetes `Probe` (`tcpSocket`, `httpGet`, `grpc`, or `exec`) against `pod_ip`.
/// Returns `true` when the probe succeeds or is empty/unsupported.
pub fn run_probe(probe: &Value, container: &Value, pod_ip: &str) -> bool {
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpStream};
    use std::time::Duration;

    if !probe.is_object() {
        return true;
    }
    let effective_ip = if has_cni_config() { pod_ip } else { "127.0.0.1" };
    let timeout = Duration::from_secs(probe["timeoutSeconds"].as_u64().unwrap_or(2).max(1));
    if let Some(tcp) = probe["tcpSocket"].as_object() {
        let Some(port) = resolve_probe_port(tcp.get("port"), container) else {
            return true;
        };
        let host = tcp.get("host").and_then(|v| v.as_str()).unwrap_or(effective_ip);
        let addr_str = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        if let Ok(addr) = addr_str.parse::<SocketAddr>() {
            return TcpStream::connect_timeout(&addr, timeout).is_ok();
        }
        return false;
    }
    if let Some(grpc) = probe["grpc"].as_object() {
        let Some(port) = resolve_probe_port(grpc.get("port"), container) else {
            return true;
        };
        let host = grpc
            .get("host")
            .and_then(|v| v.as_str())
            .unwrap_or(effective_ip);
        let addr_str = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        let Ok(addr) = addr_str.parse::<SocketAddr>() else {
            return false;
        };
        // Best-effort: TLS mode still requires a listening port; full gRPC health
        // check needs runtime materials we may not have.
        let use_tls = grpc
            .get("mode")
            .and_then(|v| v.as_str())
            .map(|s| s.eq_ignore_ascii_case("TLS"))
            .unwrap_or(false);
        let _ = use_tls;
        return TcpStream::connect_timeout(&addr, timeout).is_ok();
    }
    if let Some(http) = probe["httpGet"].as_object() {
        let Some(port) = resolve_probe_port(http.get("port"), container) else {
            return true;
        };
        let path = http.get("path").and_then(|v| v.as_str()).unwrap_or("/");
        let host = http.get("host").and_then(|v| v.as_str()).unwrap_or(effective_ip);
        let is_https = http
            .get("scheme")
            .and_then(|v| v.as_str())
            .map(|s| s.eq_ignore_ascii_case("HTTPS"))
            .unwrap_or(false);
        let use_h2c = http
            .get("protocol")
            .and_then(|v| v.as_str())
            .map(|s| s.eq_ignore_ascii_case("HTTP2"))
            .unwrap_or(false);
        let addr_str = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        let Ok(addr) = addr_str.parse::<SocketAddr>() else {
            return false;
        };
        let Ok(mut stream) = TcpStream::connect_timeout(&addr, timeout) else {
            return false;
        };
        if is_https {
            return true;
        }
        let _ = stream.set_read_timeout(Some(timeout));
        let _ = stream.set_write_timeout(Some(timeout));
        if use_h2c {
            // HTTP/2 cleartext: send a preface + SETTINGS; accept TCP connect + write.
            // Full HPACK response parsing is not required for readiness gating here.
            const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
            let settings = [
                0x00, 0x00, 0x00, // length
                0x04, // SETTINGS
                0x00, // flags
                0x00, 0x00, 0x00, 0x00, // stream id
            ];
            if stream.write_all(PREFACE).is_err() || stream.write_all(&settings).is_err() {
                return false;
            }
            let mut buf = [0u8; 9];
            return stream.read(&mut buf).is_ok();
        }
        let mut req = format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n");
        if let Some(headers) = http.get("httpHeaders").and_then(|v| v.as_array()) {
            for h in headers {
                let Some(name) = h.get("name").and_then(|v| v.as_str()) else {
                    continue;
                };
                let value = h.get("value").and_then(|v| v.as_str()).unwrap_or("");
                req.push_str(&format!("{name}: {value}\r\n"));
            }
        }
        req.push_str("\r\n");
        if stream.write_all(req.as_bytes()).is_err() {
            return false;
        }
        let mut buf = [0u8; 64];
        let Ok(n) = stream.read(&mut buf) else {
            return false;
        };
        let line = String::from_utf8_lossy(&buf[..n]);
        let code = line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        return (200..400).contains(&code);
    }
    true
}

/// A CRI pod sandbox as reported by `crictl pods -o json`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PodSandbox {
    id: String,
    uid: String,
    ready: bool,
}

/// Sandboxes whose metadata name and namespace match exactly. `crictl pods
/// --name` is a regex filter, so `web-1` would also list `web-10`.
fn pod_sandboxes(namespace: &str, pod_name: &str) -> Vec<PodSandbox> {
    let mut args = vec!["pods", "--name", pod_name, "-o", "json"];
    if !namespace.is_empty() {
        args.extend_from_slice(&["--namespace", namespace]);
    }
    let Ok(out) = Command::new("crictl").args(&args).output() else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    parse_pod_sandboxes(&out.stdout, namespace, pod_name)
}

fn parse_pod_sandboxes(json: &[u8], namespace: &str, pod_name: &str) -> Vec<PodSandbox> {
    let Ok(v) = serde_json::from_slice::<Value>(json) else {
        return Vec::new();
    };
    v["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| {
            item["metadata"]["name"].as_str() == Some(pod_name)
                && (namespace.is_empty() || item["metadata"]["namespace"].as_str() == Some(namespace))
        })
        .filter_map(|item| {
            Some(PodSandbox {
                id: item["id"].as_str()?.to_string(),
                uid: item["metadata"]["uid"].as_str().unwrap_or("").to_string(),
                ready: item["state"].as_str() == Some("SANDBOX_READY"),
            })
        })
        .collect()
}

/// The Ready sandbox for a pod name. A NotReady sandbox has been stopped and its
/// CNI network torn down, so its last IP must not be reported or reused.
fn existing_sandbox(namespace: &str, pod_name: &str) -> Option<String> {
    pod_sandboxes(namespace, pod_name)
        .into_iter()
        .find(|sb| sb.ready)
        .map(|sb| sb.id)
}

/// Keep only a Ready sandbox owned by `uid` and remove every other sandbox with
/// this pod name. Reusing a NotReady sandbox, or one left by an earlier pod of
/// the same name, skips `runp`, so CNI ADD never runs and the containers start
/// in a network namespace with no interfaces.
fn reusable_sandbox(namespace: &str, pod_name: &str, uid: &str) -> Option<String> {
    let (keep, remove) = split_reusable(pod_sandboxes(namespace, pod_name), uid);
    for sb in remove {
        let _ = run_ok("crictl", &["stopp", &sb.id]);
        let _ = run_ok("crictl", &["rmp", "-f", &sb.id]);
    }
    keep.map(|sb| sb.id)
}

fn split_reusable(sandboxes: Vec<PodSandbox>, uid: &str) -> (Option<PodSandbox>, Vec<PodSandbox>) {
    let mut keep = None;
    let mut remove = Vec::new();
    for sb in sandboxes {
        if keep.is_none() && sb.ready && sb.uid == uid {
            keep = Some(sb);
        } else {
            remove.push(sb);
        }
    }
    (keep, remove)
}

/// `crictl runp`, clearing a stale sandbox name reservation once on conflict.
fn run_pod_sandbox(sandbox_path: &Path) -> Option<String> {
    let spath = sandbox_path.to_string_lossy();
    if let Some(id) = capture("crictl", &["runp", &spath]) {
        return Some(id);
    }
    let detail = capture_err("crictl", &["runp", &spath]);
    if !(detail.contains("is reserved") || detail.contains("FailedPrecondition")) {
        return None;
    }
    if let Some(id) = reserved_container_id_from_err(&detail) {
        let _ = run_ok("crictl", &["stopp", &id]);
        let _ = run_ok("crictl", &["rmp", "-f", &id]);
    }
    // Also drop by metadata name/namespace from the sandbox config.
    if let Ok(cfg) = fs::read_to_string(sandbox_path) {
        if let Ok(v) = serde_json::from_str::<Value>(&cfg) {
            let name = v["metadata"]["name"].as_str().unwrap_or("");
            let ns = v["metadata"]["namespace"].as_str().unwrap_or("");
            if !name.is_empty() {
                remove_sandboxes_named(ns, name);
            }
        }
    }
    capture("crictl", &["runp", &spath])
}

/// A pod sandbox on this node's CRI runtime.
#[derive(Debug, Clone, PartialEq)]
pub struct SandboxRef {
    pub id: String,
    pub namespace: String,
    pub name: String,
    pub uid: String,
}

/// Every pod sandbox on a CRI runtime (containerd / CRI-O); `None` when there
/// is none or `crictl` fails, so callers never act on a partial view.
pub fn list_sandboxes() -> Option<Vec<SandboxRef>> {
    let host = host_runtime()?;
    if !matches!(host.runtime, Runtime::CriO | Runtime::Containerd) {
        return None;
    }
    let out = Command::new("crictl").args(["pods", "-o", "json"]).output().ok()?;
    if !out.status.success() {
        return None;
    }
    parse_sandbox_refs(&out.stdout)
}

fn parse_sandbox_refs(json: &[u8]) -> Option<Vec<SandboxRef>> {
    let v: Value = serde_json::from_slice(json).ok()?;
    Some(
        v["items"]
            .as_array()?
            .iter()
            .filter_map(|item| {
                let meta = &item["metadata"];
                Some(SandboxRef {
                    id: item["id"].as_str()?.to_string(),
                    namespace: meta["namespace"].as_str().unwrap_or("").to_string(),
                    name: meta["name"].as_str()?.to_string(),
                    uid: meta["uid"].as_str().unwrap_or("").to_string(),
                })
            })
            .collect(),
    )
}

/// Stop and remove one sandbox and its containers.
pub fn remove_sandbox(id: &str) {
    let _ = run_ok("crictl", &["stopp", id]);
    let _ = run_ok("crictl", &["rmp", "-f", id]);
}

fn remove_sandboxes_named(namespace: &str, pod_name: &str) {
    for sb in pod_sandboxes(namespace, pod_name) {
        let _ = run_ok("crictl", &["stopp", &sb.id]);
        let _ = run_ok("crictl", &["rmp", "-f", &sb.id]);
    }
}

/// CRI `PodSandboxConfig` for a pod. Uses host network when `use_cni` is false
/// (no CNI plugin installed or `spec.hostNetwork: true`), or pod network when
/// CNI is configured.
pub fn sandbox_config(namespace: &str, pod_name: &str, uid: &str, log_dir: &Path) -> Value {
    sandbox_config_with_cni(namespace, pod_name, uid, log_dir, false)
}

pub fn sandbox_config_with_cni(
    namespace: &str,
    pod_name: &str,
    uid: &str,
    log_dir: &Path,
    use_cni: bool,
) -> Value {
    sandbox_config_for(namespace, pod_name, uid, log_dir, use_cni, false)
}

fn sandbox_config_for(
    namespace: &str,
    pod_name: &str,
    uid: &str,
    log_dir: &Path,
    use_cni: bool,
    privileged: bool,
) -> Value {
    let net_mode = if use_cni { NAMESPACE_MODE_POD } else { NAMESPACE_MODE_NODE };
    let mut security = json!({
        "namespace_options": {"network": net_mode}
    });
    if privileged {
        // Required by CRI-O before any privileged container can be created.
        // Do not force host pid/ipc here — that mismatches the default POD
        // pid namespace CRI-O assigns to containers and fails create.
        security["privileged"] = json!(true);
    }
    let mut cfg = json!({
        "metadata": {"name": pod_name, "namespace": namespace, "uid": uid, "attempt": 1},
        "log_directory": log_dir.to_string_lossy(),
        "linux": {
            "security_context": security
        }
    });
    // Host-network sandboxes share the host UTS namespace (containerd/runc).
    // Setting hostname there fails with:
    // "unable to set hostname without a private UTS namespace".
    if use_cni {
        cfg["hostname"] = json!(pod_name);
        // ClusterFirst DNS (default for non-hostNetwork pods). Without this,
        // containerd copies the host resolv.conf and cluster Service names
        // (e.g. `loki`) fail against LAN DNS.
        cfg["dns_config"] = json!({
            "servers": ["10.96.0.10"],
            "searches": [
                format!("{namespace}.svc.cluster.local"),
                "svc.cluster.local",
                "cluster.local"
            ],
            "options": ["ndots:5"]
        });
    }
    cfg
}

/// Apply `spec.dnsPolicy` / `spec.dnsConfig` to the sandbox `dns_config`.
///
/// `Default` must inherit the node resolvers: CoreDNS forwards to its own
/// `/etc/resolv.conf`, so pointing it at the cluster DNS is a forwarding loop.
fn apply_pod_dns(sandbox: &mut Value, pod: &Value, namespace: &str, use_cni: bool) {
    let spec = &pod["spec"];
    let policy = spec["dnsPolicy"].as_str().unwrap_or("ClusterFirst");
    let strings = |v: &Value| -> Vec<Value> {
        v.as_array()
            .into_iter()
            .flatten()
            .filter(|s| s.as_str().is_some_and(|s| !s.is_empty()))
            .cloned()
            .collect()
    };
    let options: Vec<Value> = spec["dnsConfig"]["options"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|o| {
            let name = o["name"].as_str().filter(|n| !n.is_empty())?;
            Some(json!(match o["value"].as_str() {
                Some(v) => format!("{name}:{v}"),
                None => name.to_string(),
            }))
        })
        .collect();
    let extra_servers = strings(&spec["dnsConfig"]["nameservers"]);
    let extra_searches = strings(&spec["dnsConfig"]["searches"]);
    let cluster_first = match policy {
        "ClusterFirstWithHostNet" => true,
        "ClusterFirst" => use_cni,
        _ => false,
    };
    if cluster_first {
        let mut servers = vec![json!("10.96.0.10")];
        servers.extend(extra_servers);
        let mut searches = vec![
            json!(format!("{namespace}.svc.cluster.local")),
            json!("svc.cluster.local"),
            json!("cluster.local"),
        ];
        searches.extend(extra_searches);
        let mut opts = vec![json!("ndots:5")];
        opts.extend(options);
        sandbox["dns_config"] = json!({"servers": servers, "searches": searches, "options": opts});
    } else if policy == "None" {
        sandbox["dns_config"] =
            json!({"servers": extra_servers, "searches": extra_searches, "options": options});
    } else if let Some(obj) = sandbox.as_object_mut() {
        obj.remove("dns_config");
    }
}

fn pod_needs_privileged_sandbox(pod: &Value) -> bool {
    let needs = |c: &Value| {
        let sc = &c["securityContext"];
        if sc["privileged"].as_bool() == Some(true) {
            return true;
        }
        if sc["seLinuxOptions"]["type"].as_str() == Some("spc_t") {
            return true;
        }
        sc["capabilities"]["add"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|v| v.as_str())
            .any(|cap| {
                matches!(
                    cap,
                    "SYS_ADMIN" | "SYS_PTRACE" | "SYS_MODULE" | "NET_ADMIN" | "NET_RAW"
                )
            })
    };
    pod["spec"]["containers"]
        .as_array()
        .into_iter()
        .flatten()
        .any(needs)
        || pod["spec"]["initContainers"]
            .as_array()
            .into_iter()
            .flatten()
            .any(needs)
}

fn sandbox_is_privileged(pod_id: &str) -> bool {
    let Some(v) = inspect_sandbox_json(pod_id) else {
        return false;
    };
    v["info"]["runtimeSpec"]["linux"]["privileged"].as_bool() == Some(true)
        || v["status"]["annotations"]["io.kubernetes.cri-o.Privileged"].as_str() == Some("true")
        || format!("{v}").contains("\"privileged\":true")
        || format!("{v}").contains("\"privileged\": true")
}

/// True when the sandbox is on the CNI/POD network (`NamespaceMode::POD` or a
/// non-empty pod IP). Host-network sandboxes use `NamespaceMode::NODE`.
fn sandbox_uses_pod_network(pod_id: &str) -> bool {
    let Some(v) = inspect_sandbox_json(pod_id) else {
        // Fail open toward recreating when we cannot inspect.
        return true;
    };
    let mode = v["status"]["linux"]["namespaces"]["options"]["network"]
        .as_u64()
        .or_else(|| v["status"]["linux"]["namespaces"]["options"]["Network"].as_u64());
    if mode == Some(u64::from(NAMESPACE_MODE_NODE)) {
        return false;
    }
    if mode == Some(u64::from(NAMESPACE_MODE_POD)) {
        return true;
    }
    // Fall back: CNI sandboxes report a pod IP; host-network often leave it empty.
    let ip = v["status"]["network"]["ip"]
        .as_str()
        .or_else(|| v["status"]["network"]["IP"].as_str())
        .unwrap_or("")
        .trim();
    !ip.is_empty()
}

fn inspect_sandbox_json(pod_id: &str) -> Option<Value> {
    let out = Command::new("crictl")
        .args(["inspectp", "-o", "json", pod_id])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    serde_json::from_slice(&out.stdout).ok()
}

/// Static pods from manifests have no uid; their name stands in for it.
fn pod_uid<'a>(pod: &'a Value, pod_name: &'a str) -> &'a str {
    pod["metadata"]["uid"]
        .as_str()
        .filter(|uid| !uid.is_empty())
        .unwrap_or(pod_name)
}

/// `PodSandboxConfig.log_directory`: `/var/log/pods/<ns>_<pod>_<uid>`.
fn pod_log_dir(namespace: &str, pod_name: &str, uid: &str) -> PathBuf {
    PathBuf::from("/var/log/pods").join(format!("{namespace}_{pod_name}_{uid}"))
}

/// CRI `NamespaceMode::POD` and `NamespaceMode::NODE`.
const NAMESPACE_MODE_POD: u32 = 0;
const NAMESPACE_MODE_NODE: u32 = 2;

/// CRI `ContainerConfig` for the first container of a pod.
pub fn container_config(cname: &str, image: &str, pod: &Value) -> Value {
    container_config_with_mounts(cname, image, pod, &[])
}

pub fn container_config_with_mounts(cname: &str, image: &str, pod: &Value, mounts: &[Value]) -> Value {
    let first = pod["spec"]["containers"].as_array().and_then(|c| c.first());
    match first {
        Some(c) => container_config_for(cname, image, c, pod, mounts),
        None => json!({
            "metadata": {"name": cname, "attempt": 1},
            "image": {"image": image},
            "mounts": mounts,
            "log_path": "container/0.log",
            "linux": {}
        }),
    }
}

fn container_config_for(
    cname: &str,
    image: &str,
    container: &Value,
    pod: &Value,
    mounts: &[Value],
) -> Value {
    let mut envs: Vec<Value> = container["env"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|e| {
                    let key = e["name"].as_str()?;
                    let value = resolve_env_value(e, pod);
                    Some(json!({"key": key, "value": value}))
                })
                .collect()
        })
        .unwrap_or_default();
    if let Some((host, port)) = detect_apiserver_endpoint() {
        for (k, v) in [
            ("KUBERNETES_SERVICE_HOST", host.as_str()),
            ("KUBERNETES_SERVICE_PORT", port.as_str()),
            ("KUBERNETES_SERVICE_PORT_HTTPS", port.as_str()),
        ] {
            if !envs.iter().any(|e| e["key"].as_str() == Some(k)) {
                envs.push(json!({"key": k, "value": v}));
            }
        }
    }
    // Point Helm / kube::Config::infer fallback at the projected SA kubeconfig.
    if !envs
        .iter()
        .any(|e| e["key"].as_str() == Some("KUBECONFIG"))
    {
        envs.push(json!({
            "key": "KUBECONFIG",
            "value": "/var/run/secrets/kubernetes.io/serviceaccount/kubeconfig"
        }));
    }
    // Expand $(VAR) in command/args the way the kubelet does before CRI.
    let expand = |key: &str| -> Vec<Value> {
        container[key]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str())
                    .map(|s| json!(expand_env_refs(s, &envs)))
                    .collect()
            })
            .unwrap_or_default()
    };
    let linux = build_linux_container(container, pod);
    // Relative to PodSandboxConfig.log_directory. CRI-O's conmon does not create
    // the container dir (containerd does), so it must match the sandbox's exactly.
    let k8s_container = container["name"].as_str().unwrap_or(cname);
    let pod_name = pod["metadata"]["name"].as_str().unwrap_or("");
    let _ = fs::create_dir_all(
        pod_log_dir(
            pod["metadata"]["namespace"].as_str().unwrap_or(""),
            pod_name,
            pod_uid(pod, pod_name),
        )
        .join(k8s_container),
    );
    json!({
        "metadata": {"name": cname, "attempt": 1},
        "image": {"image": image},
        "command": expand("command"),
        "args": expand("args"),
        "envs": envs,
        "mounts": mounts,
        "log_path": format!("{k8s_container}/0.log"),
        "linux": linux
    })
}

/// Runtime state of one CRI container.
#[derive(Clone, Debug)]
pub struct ContainerRuntimeState {
    pub running: bool,
    pub exit_code: Option<i64>,
    pub reason: String,
    pub started_at: String,
    pub finished_at: String,
}

/// State of the first app container of a pod, if any.
pub fn inspect_app_container(namespace: &str, pod_name: &str) -> Option<ContainerRuntimeState> {
    inspect_container(&format!("k8s-{namespace}-{pod_name}"))
}

/// State of the first app container in a sandbox of pod `uid`. Containers of
/// an earlier pod with the same name are ignored: their exit code would
/// otherwise mark the new pod Failed before it ever starts.
pub fn inspect_pod_app_container(namespace: &str, pod_name: &str, uid: &str) -> Option<ContainerRuntimeState> {
    let filter = exact_name_filter(&format!("k8s-{namespace}-{pod_name}"));
    pod_sandboxes(namespace, pod_name)
        .into_iter()
        .filter(|sb| sb.uid == uid)
        .find_map(|sb| capture("crictl", &["ps", "-a", "--pod", &sb.id, "--name", &filter, "-q"]))
        .and_then(|id| inspect_container_id(&id))
}

pub fn inspect_container(cri_name: &str) -> Option<ContainerRuntimeState> {
    inspect_container_id(&container_id(cri_name)?)
}

fn inspect_container_id(id: &str) -> Option<ContainerRuntimeState> {
    let out = Command::new("crictl")
        .args(["inspect", "-o", "json", id])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let v: Value = serde_json::from_slice(&out.stdout).ok()?;
    let state = v["status"]["state"].as_str().unwrap_or("");
    let exit_code = v["status"]["exitCode"].as_i64();
    let reason = v["status"]["reason"].as_str().unwrap_or("").to_string();
    let running = state == "CONTAINER_RUNNING" || state.contains("RUNNING");
    let time = |key: &str| {
        v["status"][key]
            .as_str()
            .filter(|t| !t.starts_with("0001-") && !t.starts_with("1970-"))
            .unwrap_or("")
            .to_string()
    };
    Some(ContainerRuntimeState {
        running,
        exit_code,
        reason,
        started_at: time("startedAt"),
        finished_at: time("finishedAt"),
    })
}

/// Run `argv` inside the pod container (CRI / Docker / Podman). Used by kubelet
/// `kubectl exec` — never run the command on the host.
pub fn exec_in_pod(
    namespace: &str,
    pod_name: &str,
    container: Option<&str>,
    argv: &[String],
    stdin: &[u8],
) -> ExecOutput {
    exec_in_pod_with_tty(namespace, pod_name, container, argv, stdin, false)
}

/// Like [`exec_in_pod`], with remotecommand `stdin` / `tty` flags.
/// `tty` allocates a PTY so interactive shells get job control (without it,
/// `bash -il` prints "Inappropriate ioctl for device" / "no job control").
pub fn exec_in_pod_with_tty(
    namespace: &str,
    pod_name: &str,
    container: Option<&str>,
    argv: &[String],
    stdin: &[u8],
    tty: bool,
) -> ExecOutput {
    exec_in_pod_opts(namespace, pod_name, container, argv, stdin, tty, tty)
}

pub fn exec_in_pod_opts(
    namespace: &str,
    pod_name: &str,
    container: Option<&str>,
    argv: &[String],
    stdin: &[u8],
    tty: bool,
    interactive: bool,
) -> ExecOutput {
    if argv.is_empty() {
        return ExecOutput {
            stdout: Vec::new(),
            stderr: Vec::new(),
            message: "command is required".into(),
            code: 1,
            resize: String::new(),
        };
    }
    let cname = resolve_runtime_container_name(namespace, pod_name, container);
    let Some(host) = host_runtime() else {
        return ExecOutput {
            stdout: Vec::new(),
            stderr: Vec::new(),
            message: "no container runtime on this node".into(),
            code: 127,
            resize: String::new(),
        };
    };
    match host.runtime {
        Runtime::Containerd | Runtime::CriO => {
            exec_via_crictl(&cname, argv, stdin, tty, interactive)
        }
        Runtime::Docker => exec_via_engine("docker", &cname, argv, stdin, tty, interactive),
        Runtime::Podman => exec_via_engine("podman", &cname, argv, stdin, tty, interactive),
    }
}

fn resolve_runtime_container_name(
    namespace: &str,
    pod_name: &str,
    container: Option<&str>,
) -> String {
    // Main app containers are created as `k8s-<ns>-<pod>`. Init containers use
    // `init-<idx>-<name>`; accept that form when `container=` matches.
    if let Some(c) = container {
        if c.starts_with("init-") || c.starts_with("k8s-") {
            return c.to_string();
        }
        let sidecar = format!("k8s-{namespace}-{pod_name}-{c}");
        if container_id(&sidecar).is_some() {
            return sidecar;
        }
    }
    format!("k8s-{namespace}-{pod_name}")
}

fn exec_via_crictl(
    cname: &str,
    argv: &[String],
    stdin: &[u8],
    tty: bool,
    interactive: bool,
) -> ExecOutput {
    let Some(id) = container_id(cname) else {
        return ExecOutput {
            stdout: Vec::new(),
            stderr: Vec::new(),
            message: format!("container {cname} not found"),
            code: 127,
            resize: String::new(),
        };
    };
    let mut cmd = Command::new("crictl");
    cmd.arg("exec");
    // Interactive shells need -i even when the initial stdin body is empty;
    // -t allocates a PTY so bash can set the process group / job control.
    if interactive || tty || !stdin.is_empty() {
        cmd.arg("-i");
    }
    if tty {
        cmd.arg("-t");
    }
    cmd.arg(&id);
    cmd.args(argv);
    run_exec_command(cmd, stdin)
}

fn exec_via_engine(
    bin: &str,
    cname: &str,
    argv: &[String],
    stdin: &[u8],
    tty: bool,
    interactive: bool,
) -> ExecOutput {
    let mut cmd = Command::new(bin);
    cmd.arg("exec");
    if interactive || tty || !stdin.is_empty() {
        cmd.arg("-i");
    }
    if tty {
        cmd.arg("-t");
    }
    cmd.arg(cname);
    cmd.args(argv);
    run_exec_command(cmd, stdin)
}

fn run_exec_command(mut cmd: Command, stdin: &[u8]) -> ExecOutput {
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(err) => {
            return ExecOutput {
                stdout: Vec::new(),
                stderr: Vec::new(),
                message: format!("exec: {err}"),
                code: 127,
                resize: String::new(),
            };
        }
    };
    if let Some(mut pipe) = child.stdin.take() {
        let _ = pipe.write_all(stdin);
    }
    match child.wait_with_output() {
        Ok(output) => {
            let mut stderr = output.stderr;
            let reported = strip_crictl_exit(&mut stderr);
            let code = u8::try_from(output.status.code().unwrap_or(1)).unwrap_or(1);
            ExecOutput {
                stdout: output.stdout,
                stderr,
                message: String::new(),
                code: if code != 0 { reported.unwrap_or(code) } else { code },
                resize: String::new(),
            }
        }
        Err(err) => ExecOutput {
            stdout: Vec::new(),
            stderr: Vec::new(),
            message: err.to_string(),
            code: 1,
            resize: String::new(),
        },
    }
}

/// Long-lived container exec used for interactive shells (WebSocket / `-it`).
pub struct LiveExec {
    child: Child,
    /// Pipes, or the PTY master (stdin and stdout) when a TTY was requested.
    stdin: Option<fs::File>,
    stdout: Option<fs::File>,
    stderr: Option<fs::File>,
    stdout_buf: Vec<u8>,
    stderr_buf: Vec<u8>,
    exit_code: Option<u8>,
    /// Command exit code reported by crictl on stderr (crictl itself exits 1).
    reported_code: Option<u8>,
}

impl LiveExec {
    pub fn write_stdin(&mut self, data: &[u8]) -> Result<(), String> {
        let Some(stdin) = self.stdin.as_mut() else {
            return Ok(());
        };
        // A PTY master shares O_NONBLOCK with its non-blocking reader clone.
        let mut rest = data;
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !rest.is_empty() {
            match stdin.write(rest) {
                Ok(0) => return Err("stdin closed".into()),
                Ok(n) => rest = &rest[n..],
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    if std::time::Instant::now() >= deadline {
                        return Err("stdin write timed out".into());
                    }
                    let mut drained = Vec::new();
                    if let Some(out) = self.stdout.as_mut() {
                        let _ = read_available(out, &mut drained);
                    }
                    self.stdout_buf.extend_from_slice(&drained);
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(err) => return Err(err.to_string()),
            }
        }
        Ok(())
    }

    pub fn close_stdin(&mut self) {
        self.stdin.take();
    }

    /// Read any pending stdout (non-blocking). Returns whether the process has exited.
    pub fn poll_stdout(&mut self) -> Result<(Vec<u8>, bool), String> {
        self.pump()?;
        let out = std::mem::take(&mut self.stdout_buf);
        Ok((out, self.exit_code.is_some()))
    }

    pub fn poll_stderr(&mut self) -> Result<(Vec<u8>, bool), String> {
        self.pump()?;
        let out = std::mem::take(&mut self.stderr_buf);
        Ok((out, self.exit_code.is_some()))
    }

    pub fn finish(mut self) -> ExecOutput {
        let _ = self.pump();
        if self.exit_code.is_none() {
            let _ = self.child.kill();
            if let Ok(status) = self.child.wait() {
                self.exit_code = Some(u8::try_from(status.code().unwrap_or(1)).unwrap_or(1));
            }
        }
        let _ = self.pump();
        ExecOutput {
            stdout: std::mem::take(&mut self.stdout_buf),
            stderr: std::mem::take(&mut self.stderr_buf),
            message: String::new(),
            code: self.exit_code.unwrap_or(1),
            resize: String::new(),
        }
    }

    fn pump(&mut self) -> Result<(), String> {
        self.drain();
        if self.exit_code.is_none() {
            match self.child.try_wait() {
                Ok(Some(status)) => {
                    // Final drain after exit.
                    std::thread::sleep(Duration::from_millis(20));
                    self.drain();
                    let code = u8::try_from(status.code().unwrap_or(1)).unwrap_or(1);
                    self.exit_code = Some(if code != 0 {
                        self.reported_code.unwrap_or(code)
                    } else {
                        code
                    });
                }
                Ok(None) => {}
                Err(err) => return Err(err.to_string()),
            }
        }
        Ok(())
    }

    fn drain(&mut self) {
        if let Some(stdout) = self.stdout.as_mut() {
            let _ = read_available(stdout, &mut self.stdout_buf);
        }
        if let Some(stderr) = self.stderr.as_mut() {
            let _ = read_available(stderr, &mut self.stderr_buf);
        }
        if let Some(code) = strip_crictl_exit(&mut self.stderr_buf) {
            self.reported_code = Some(code);
        }
    }
}

/// `crictl exec` exits 1 whenever the command fails and reports the real code
/// on its own stderr (`level=error msg="execing command in container <id>:
/// command terminated with exit code N"`). Removes that line from the
/// command's stderr and returns N.
fn strip_crictl_exit(stderr: &mut Vec<u8>) -> Option<u8> {
    const MARK: &str = "command terminated with exit code ";
    let text = String::from_utf8_lossy(stderr);
    if !text.contains(MARK) {
        return None;
    }
    let mut code = None;
    let mut kept = String::with_capacity(text.len());
    for line in text.split_inclusive('\n') {
        let crictl = line.contains("execing command in container") && line.contains(MARK);
        if !crictl {
            kept.push_str(line);
            continue;
        }
        let digits: String = line[line.find(MARK).unwrap_or(0) + MARK.len()..]
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        code = digits.parse::<u8>().ok().or(code);
    }
    if code.is_some() {
        *stderr = kept.into_bytes();
    }
    code
}

fn read_available(reader: &mut impl Read, out: &mut Vec<u8>) -> std::io::Result<()> {
    let mut buf = [0u8; 4096];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => out.extend_from_slice(&buf[..n]),
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
        if out.len() > 4 * 1024 * 1024 {
            break;
        }
    }
    Ok(())
}

/// Start an interactive exec that stays alive for streaming stdin/stdout.
pub fn start_exec_in_pod(
    namespace: &str,
    pod_name: &str,
    container: Option<&str>,
    argv: &[String],
    tty: bool,
    size: Option<(u16, u16)>,
) -> Result<LiveExec, String> {
    if argv.is_empty() {
        return Err("command is required".into());
    }
    let cname = resolve_runtime_container_name(namespace, pod_name, container);
    let Some(host) = host_runtime() else {
        return Err("no container runtime on this node".into());
    };
    let mut cmd = match host.runtime {
        Runtime::Containerd | Runtime::CriO => {
            let id = container_id(&cname).ok_or_else(|| format!("container {cname} not found"))?;
            let mut cmd = Command::new("crictl");
            cmd.arg("exec").arg("-i");
            if tty {
                cmd.arg("-t");
            }
            cmd.arg(&id);
            cmd.args(argv);
            cmd
        }
        Runtime::Docker | Runtime::Podman => {
            let bin = if host.runtime == Runtime::Docker {
                "docker"
            } else {
                "podman"
            };
            let mut cmd = Command::new(bin);
            cmd.arg("exec").arg("-i");
            if tty {
                cmd.arg("-t");
            }
            cmd.arg(&cname);
            cmd.args(argv);
            cmd
        }
    };
    // `crictl exec -t` refuses piped stdin, so a TTY session gets a PTY for
    // stdin/stdout; crictl's own stderr stays a pipe for its exit-code line.
    let pty = if tty { Some(open_pty(size.unwrap_or((80, 24)))?) } else { None };
    cmd.stderr(Stdio::piped());
    match &pty {
        Some((_, slave)) => {
            let input = slave.try_clone().map_err(|err| format!("pty: {err}"))?;
            let output = slave.try_clone().map_err(|err| format!("pty: {err}"))?;
            cmd.stdin(Stdio::from(input)).stdout(Stdio::from(output));
            unsafe {
                use std::os::unix::process::CommandExt;
                cmd.pre_exec(|| {
                    if libc::setsid() < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    libc::ioctl(0, libc::TIOCSCTTY as _, 0);
                    Ok(())
                });
            }
        }
        None => {
            cmd.stdin(Stdio::piped()).stdout(Stdio::piped());
        }
    }
    let mut child = cmd.spawn().map_err(|err| format!("exec: {err}"))?;
    let to_file = |fd: std::os::fd::OwnedFd| fs::File::from(fd);
    let (stdin, stdout) = match pty {
        Some((master, slave)) => {
            drop(slave);
            let reader = master.try_clone().map_err(|err| format!("pty: {err}"))?;
            (Some(master), Some(reader))
        }
        None => (
            child.stdin.take().map(|s| to_file(s.into())),
            child.stdout.take().map(|s| to_file(s.into())),
        ),
    };
    let stderr = child.stderr.take().map(|s| to_file(s.into()));
    // Non-blocking output so poll_stdout does not stall the HTTP handler.
    if let Some(out) = stdout.as_ref() {
        set_nonblocking(out)?;
    }
    if let Some(err) = stderr.as_ref() {
        set_nonblocking(err)?;
    }
    Ok(LiveExec {
        child,
        stdin,
        stdout,
        stderr,
        stdout_buf: Vec::new(),
        stderr_buf: Vec::new(),
        exit_code: None,
        reported_code: None,
    })
}

/// (master, slave) of a new pseudo-terminal sized `width`x`height`.
fn open_pty((width, height): (u16, u16)) -> Result<(fs::File, fs::File), String> {
    use std::os::fd::FromRawFd;
    let master = unsafe { libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC) };
    if master < 0 {
        return Err(format!("posix_openpt: {}", std::io::Error::last_os_error()));
    }
    let master = unsafe { fs::File::from_raw_fd(master) };
    let fd = std::os::fd::AsRawFd::as_raw_fd(&master);
    if unsafe { libc::grantpt(fd) } != 0 || unsafe { libc::unlockpt(fd) } != 0 {
        return Err(format!("unlockpt: {}", std::io::Error::last_os_error()));
    }
    #[cfg(target_os = "linux")]
    let path = {
        let mut name = [0 as libc::c_char; 128];
        if unsafe { libc::ptsname_r(fd, name.as_mut_ptr(), name.len()) } != 0 {
            return Err(format!("ptsname: {}", std::io::Error::last_os_error()));
        }
        unsafe { std::ffi::CStr::from_ptr(name.as_ptr()) }
            .to_string_lossy()
            .into_owned()
    };
    #[cfg(not(target_os = "linux"))]
    let path = {
        let name = unsafe { libc::ptsname(fd) };
        if name.is_null() {
            return Err(format!("ptsname: {}", std::io::Error::last_os_error()));
        }
        unsafe { std::ffi::CStr::from_ptr(name) }.to_string_lossy().into_owned()
    };
    use std::os::unix::fs::OpenOptionsExt;
    let slave = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOCTTY)
        .open(&path)
        .map_err(|err| format!("open {path}: {err}"))?;
    let ws = libc::winsize {
        ws_row: height,
        ws_col: width,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    unsafe { libc::ioctl(fd, libc::TIOCSWINSZ as _, &ws) };
    Ok((master, slave))
}

#[cfg(unix)]
fn set_nonblocking<T: std::os::unix::io::AsRawFd>(io: &T) -> Result<(), String> {
    let fd = io.as_raw_fd();
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err("fcntl F_GETFL failed".into());
    }
    let res = unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) };
    if res < 0 {
        return Err("fcntl F_SETFL O_NONBLOCK failed".into());
    }
    Ok(())
}

#[cfg(not(unix))]
fn set_nonblocking<T>(_io: &T) -> Result<(), String> {
    Ok(())
}

fn extract_kubelet_ca_pem() -> Option<Vec<u8>> {
    let text = fs::read_to_string("/etc/kubernetes/kubelet.conf").ok()?;
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("certificate-authority-data:") {
            let b64 = rest.trim().trim_matches('"');
            if let Ok(out) = Command::new("base64").args(["-d"]).stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped()).spawn().and_then(|mut child| {
                use std::io::Write;
                if let Some(mut stdin) = child.stdin.take() {
                    let _ = stdin.write_all(b64.as_bytes());
                }
                child.wait_with_output()
            }) {
                if out.status.success() && !out.stdout.is_empty() {
                    return Some(out.stdout);
                }
            }
        }
    }
    None
}

fn detect_apiserver_endpoint() -> Option<(String, String)> {
    let text = fs::read_to_string("/etc/kubernetes/kubelet.conf").ok()?;
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("server:") {
            let url = rest
                .trim()
                .trim_matches('"')
                .trim_start_matches("https://")
                .trim_start_matches("http://");
            if let Some((h, p)) = url.rsplit_once(':') {
                let host = h.trim_matches(|c| c == '[' || c == ']').to_string();
                let port = p.trim_end_matches('/').to_string();
                if !host.is_empty() && !port.is_empty() {
                    return Some((host, port));
                }
            }
        }
    }
    None
}

fn build_linux_container(container: &Value, pod: &Value) -> Value {
    let mut linux = serde_json::Map::new();
    let mut res = serde_json::Map::new();
    if let Some(limits) = container["resources"]["limits"].as_object() {
        if let Some(cpu) = limits.get("cpu").and_then(|v| v.as_str()) {
            if let Some(milli) = parse_cpu_milli(cpu) {
                let period: u64 = 100_000;
                let quota = ((milli * period) / 1000).max(1000);
                res.insert("cpu_period".into(), json!(period));
                res.insert("cpu_quota".into(), json!(quota));
            }
        }
        if let Some(mem) = limits.get("memory").and_then(|v| v.as_str()) {
            if let Some(bytes) = parse_mem_bytes(mem) {
                res.insert("memory_limit_in_bytes".into(), json!(bytes));
            }
        }
    }
    if !res.is_empty() {
        linux.insert("resources".into(), Value::Object(res));
    }
    let mut security = serde_json::Map::new();
    let sc = container["securityContext"].as_object();
    let mut privileged = sc
        .and_then(|s| s.get("privileged"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    // HostPath writers / nsenter (cilium mount-cgroup) need a privileged container.
    if !privileged
        && sc
            .and_then(|s| s.get("capabilities"))
            .and_then(|c| c.get("add"))
            .and_then(|a| a.as_array())
            .is_some_and(|add| {
                add.iter()
                    .filter_map(|v| v.as_str())
                    .any(|c| matches!(c, "SYS_ADMIN" | "SYS_PTRACE" | "SYS_MODULE"))
            })
    {
        privileged = true;
    }
    if sc
        .and_then(|s| s.get("seLinuxOptions"))
        .and_then(|o| o.get("type"))
        .and_then(|t| t.as_str())
        == Some("spc_t")
    {
        privileged = true;
    }
    if privileged {
        // Privileged implies all capabilities; do not also drop ALL.
        security.insert("privileged".into(), json!(true));
    } else if let Some(caps) = sc.and_then(|s| s.get("capabilities")).and_then(|v| v.as_object())
    {
        let mut out = serde_json::Map::new();
        if let Some(add) = caps.get("add").and_then(|v| v.as_array()) {
            out.insert(
                "add_capabilities".into(),
                json!(add.iter().filter_map(|v| v.as_str()).collect::<Vec<_>>()),
            );
        }
        if let Some(drop) = caps.get("drop").and_then(|v| v.as_array()) {
            out.insert(
                "drop_capabilities".into(),
                json!(drop.iter().filter_map(|v| v.as_str()).collect::<Vec<_>>()),
            );
        }
        if !out.is_empty() {
            security.insert("capabilities".into(), Value::Object(out));
        }
    }
    let pod_sc = pod["spec"]["securityContext"].as_object();
    if pod_sc
        .and_then(|s| s.get("seccompProfile"))
        .and_then(|p| p.get("type"))
        .and_then(|t| t.as_str())
        == Some("Unconfined")
        || sc
            .and_then(|s| s.get("seccompProfile"))
            .and_then(|p| p.get("type"))
            .and_then(|t| t.as_str())
            == Some("Unconfined")
    {
        security.insert("seccomp_profile_path".into(), json!("unconfined"));
    }
    if let Some(selinux) = sc.and_then(|s| s.get("seLinuxOptions")).and_then(|v| v.as_object()) {
        let mut opts = serde_json::Map::new();
        for (src, dst) in [
            ("user", "user"),
            ("role", "role"),
            ("type", "type"),
            ("level", "level"),
        ] {
            if let Some(v) = selinux.get(src).and_then(|v| v.as_str()) {
                opts.insert(dst.into(), json!(v));
            }
        }
        if !opts.is_empty() {
            security.insert("selinux_options".into(), Value::Object(opts));
        }
    }
    if host_pid(pod) {
        security.insert("namespace_options".into(), json!({"pid": NAMESPACE_MODE_NODE}));
    }
    if !security.is_empty() {
        linux.insert("security_context".into(), Value::Object(security));
    }
    Value::Object(linux)
}

fn host_pid(pod: &Value) -> bool {
    pod["spec"]["hostPID"].as_bool().unwrap_or(false)
}

/// `crictl stats` of the running containers: runtime name →
/// `[cpu nanocores, memory working set bytes]`.
pub(crate) fn container_usage_by_name() -> Option<serde_json::Map<String, Value>> {
    let out = Command::new("crictl").args(["stats", "-o", "json"]).output().ok()?;
    if !out.status.success() {
        return None;
    }
    parse_container_stats(&serde_json::from_slice(&out.stdout).ok()?)
}

fn parse_container_stats(stats: &Value) -> Option<serde_json::Map<String, Value>> {
    let value = |v: &Value| v["value"].as_str().and_then(|s| s.parse::<u64>().ok()).or_else(|| v["value"].as_u64());
    let mut out = serde_json::Map::new();
    for entry in stats["stats"].as_array()? {
        let Some(name) = entry["attributes"]["metadata"]["name"].as_str() else {
            continue;
        };
        let (Some(cpu), Some(mem)) = (
            value(&entry["cpu"]["usageNanoCores"]),
            value(&entry["memory"]["workingSetBytes"]),
        ) else {
            continue;
        };
        out.insert(name.to_string(), json!([cpu, mem]));
    }
    Some(out)
}

/// One `crictl stats` sample of a running container.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct ContainerSample {
    pub cpu_core_nanos: u64,
    pub cpu_nano_cores: u64,
    pub working_set_bytes: u64,
    pub timestamp_nanos: u64,
}

/// `crictl stats` keyed by runtime container name, with the cumulative CPU
/// time the kubelet's `/metrics/resource` serves.
pub(crate) fn container_samples() -> Option<HashMap<String, ContainerSample>> {
    let out = Command::new("crictl").args(["stats", "-o", "json"]).output().ok()?;
    if !out.status.success() {
        return None;
    }
    Some(parse_container_samples(&serde_json::from_slice(&out.stdout).ok()?))
}

fn parse_container_samples(stats: &Value) -> HashMap<String, ContainerSample> {
    let value = |v: &Value| v["value"].as_str().and_then(|s| s.parse::<u64>().ok()).or_else(|| v["value"].as_u64());
    let stamp = |v: &Value| v.as_str().and_then(|s| s.parse::<u64>().ok()).or_else(|| v.as_u64());
    let mut out = HashMap::new();
    for entry in stats["stats"].as_array().into_iter().flatten() {
        let Some(name) = entry["attributes"]["metadata"]["name"].as_str() else {
            continue;
        };
        let (Some(cpu_core_nanos), Some(working_set_bytes)) = (
            value(&entry["cpu"]["usageCoreNanoSeconds"]),
            value(&entry["memory"]["workingSetBytes"]),
        ) else {
            continue;
        };
        out.insert(
            name.to_string(),
            ContainerSample {
                cpu_core_nanos,
                cpu_nano_cores: value(&entry["cpu"]["usageNanoCores"]).unwrap_or(0),
                working_set_bytes,
                timestamp_nanos: stamp(&entry["cpu"]["timestamp"]).unwrap_or(0),
            },
        );
    }
    out
}

pub(crate) fn parse_cpu_milli(raw: &str) -> Option<u64> {
    let s = raw.trim();
    if let Some(m) = s.strip_suffix('m') {
        m.parse::<u64>().ok()
    } else if let Ok(f) = s.parse::<f64>() {
        Some((f * 1000.0) as u64)
    } else {
        None
    }
}

pub(crate) fn parse_mem_bytes(raw: &str) -> Option<u64> {
    let s = raw.trim();
    let (num, mult) = if let Some(n) = s.strip_suffix("Ki") {
        (n, 1024u64)
    } else if let Some(n) = s.strip_suffix("Mi") {
        (n, 1024 * 1024)
    } else if let Some(n) = s.strip_suffix("Gi") {
        (n, 1024 * 1024 * 1024)
    } else if let Some(n) = s.strip_suffix('K') {
        (n, 1000)
    } else if let Some(n) = s.strip_suffix('M') {
        (n, 1_000_000)
    } else if let Some(n) = s.strip_suffix('G') {
        (n, 1_000_000_000)
    } else {
        (s, 1)
    };
    num.parse::<u64>().ok().map(|v| v.saturating_mul(mult))
}

fn write_json(path: &Path, value: &Value) -> std::io::Result<()> {
    let bytes = serde_json::to_vec_pretty(value).map_err(std::io::Error::other)?;
    fs::write(path, bytes)
}

fn image_present_locally(image: &str) -> bool {
    if run_ok("crictl", &["inspecti", "-q", image]) {
        return true;
    }
    // Do NOT use `ctr images check name==…`: containerd exits 0 even when the
    // filter matches nothing, which skipped pulls and made CreateContainer
    // fail with "failed to resolve image … not found".
    if ctr_image_listed(image) {
        return true;
    }
    // Also match un-prefixed names (grafana/promtail:3.5.1 vs docker.io/...).
    let alt = if image.starts_with("docker.io/") {
        image.trim_start_matches("docker.io/").to_string()
    } else if !image.contains('/') {
        return false;
    } else {
        format!("docker.io/{image}")
    };
    run_ok("crictl", &["inspecti", "-q", &alt]) || ctr_image_listed(&alt)
}

/// True only when `ctr -n k8s.io images ls` prints a line for this ref.
fn ctr_image_listed(image: &str) -> bool {
    let out = Command::new("ctr")
        .args(["-n", "k8s.io", "images", "ls", &format!("name=={image}")])
        .output();
    let Ok(out) = out else {
        return false;
    };
    if !out.status.success() {
        return false;
    }
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .any(|line| {
            let line = line.trim();
            !line.is_empty() && !line.starts_with("REF") && line.contains(image)
        })
}

fn run_ok(bin: &str, args: &[&str]) -> bool {
    Command::new(bin)
        .args(args)
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

/// Run a command and return its first non-empty stdout line, if it succeeded.
fn capture(bin: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(bin).args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .map(str::to_string)
}

fn capture_err(bin: &str, args: &[&str]) -> String {
    match Command::new(bin).args(args).output() {
        Ok(out) => {
            let err = String::from_utf8_lossy(&out.stderr);
            let out_s = String::from_utf8_lossy(&out.stdout);
            let lines: Vec<&str> = err
                .lines()
                .chain(out_s.lines())
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .collect();
            lines
                .iter()
                .rev()
                .find(|l| {
                    let lower = l.to_ascii_lowercase();
                    lower.contains("error")
                        || lower.contains("failed")
                        || lower.contains("denied")
                        || lower.contains("invalid")
                })
                .or_else(|| lines.last())
                .copied()
                .unwrap_or("unknown error")
                .to_string()
        }
        Err(err) => err.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crictl_exit_line_gives_the_command_exit_code() {
        let mut stderr = b"err\ntime=\"2026-12-23T04:17:15Z\" level=error msg=\"execing command in container b8213a43: command terminated with exit code 3\"\n".to_vec();
        assert_eq!(strip_crictl_exit(&mut stderr), Some(3));
        assert_eq!(stderr, b"err\n");
        let mut plain = b"command terminated with exit code 9 (my app said so)\n".to_vec();
        assert_eq!(strip_crictl_exit(&mut plain), None, "only crictl's own line is consumed");
        assert_eq!(plain, b"command terminated with exit code 9 (my app said so)\n");
    }

    #[test]
    fn container_names_are_matched_exactly() {
        assert_eq!(app_container_name("ns", "web", 0, "app"), "k8s-ns-web");
        assert_eq!(app_container_name("ns", "web", 1, "side"), "k8s-ns-web-side");
        assert_eq!(exact_name_filter("k8s-ns-web"), "^k8s-ns-web$");
        assert_eq!(exact_name_filter("k8s-ns-web.v1"), "^k8s-ns-web\\.v1$");
    }

    fn sb(id: &str, uid: &str, ready: bool) -> PodSandbox {
        PodSandbox {
            id: id.into(),
            uid: uid.into(),
            ready,
        }
    }

    #[test]
    fn parse_pod_sandboxes_matches_exact_name_and_namespace() {
        let out = json!({"items": [
            {"id": "a", "metadata": {"name": "web-1", "namespace": "ns", "uid": "u1"}, "state": "SANDBOX_READY"},
            {"id": "b", "metadata": {"name": "web-10", "namespace": "ns", "uid": "u2"}, "state": "SANDBOX_READY"},
            {"id": "c", "metadata": {"name": "web-1", "namespace": "other", "uid": "u3"}, "state": "SANDBOX_READY"},
            {"id": "d", "metadata": {"name": "web-1", "namespace": "ns", "uid": "u0"}, "state": "SANDBOX_NOTREADY"}
        ]});
        let got = parse_pod_sandboxes(out.to_string().as_bytes(), "ns", "web-1");
        assert_eq!(got, vec![sb("a", "u1", true), sb("d", "u0", false)]);
    }

    #[test]
    fn parse_pod_sandboxes_tolerates_bad_output() {
        assert!(parse_pod_sandboxes(b"not json", "ns", "web-1").is_empty());
        assert!(parse_pod_sandboxes(b"{}", "ns", "web-1").is_empty());
    }

    #[test]
    fn parse_sandbox_refs_lists_every_pod_and_rejects_bad_output() {
        let out = json!({"items": [
            {"id": "a", "metadata": {"name": "web-1", "namespace": "ns", "uid": "u1"}},
            {"id": "b", "metadata": {"name": "kube-vip-cp-1", "namespace": "kube-system"}},
            {"metadata": {"name": "no-id", "namespace": "ns", "uid": "u3"}}
        ]});
        let refs = parse_sandbox_refs(out.to_string().as_bytes()).unwrap();
        let summary: Vec<_> = refs.iter().map(|r| (r.id.as_str(), r.name.as_str(), r.uid.as_str())).collect();
        assert_eq!(summary, vec![("a", "web-1", "u1"), ("b", "kube-vip-cp-1", "")]);
        assert!(parse_sandbox_refs(b"not json").is_none());
        assert!(parse_sandbox_refs(b"{}").is_none(), "no items: not an empty node");
    }

    #[test]
    fn reuses_ready_sandbox_of_same_pod() {
        let (keep, remove) = split_reusable(vec![sb("a", "u1", true)], "u1");
        assert_eq!(keep, Some(sb("a", "u1", true)));
        assert!(remove.is_empty());
    }

    #[test]
    fn notready_sandbox_is_recreated() {
        let (keep, remove) = split_reusable(vec![sb("a", "u1", false)], "u1");
        assert_eq!(keep, None);
        assert_eq!(remove, vec![sb("a", "u1", false)]);
    }

    #[test]
    fn sandbox_of_previous_pod_with_same_name_is_removed() {
        let (keep, remove) = split_reusable(vec![sb("old", "u0", true), sb("new", "u1", true)], "u1");
        assert_eq!(keep, Some(sb("new", "u1", true)));
        assert_eq!(remove, vec![sb("old", "u0", true)]);
    }

    #[test]
    fn host_pid_sets_node_pid_namespace() {
        let container = json!({"name": "c", "image": "busybox"});
        let pod = json!({"spec": {"hostPID": true, "containers": [container.clone()]}});
        let linux = build_linux_container(&container, &pod);
        assert_eq!(linux["security_context"]["namespace_options"]["pid"], 2);
        let plain = json!({"spec": {"containers": [container.clone()]}});
        assert!(build_linux_container(&container, &plain)["security_context"]["namespace_options"].is_null());
    }

    #[test]
    fn host_aliases_become_hosts_entries() {
        assert!(hosts_file_contents(&json!({"spec": {}})).is_none());
        let pod = json!({"spec": {
            "hostAliases": [{"ip": "127.0.0.1", "hostnames": ["kubernetes", "api"]}]
        }});
        let hosts = hosts_file_contents(&pod).unwrap();
        assert!(hosts.starts_with("127.0.0.1\tlocalhost\n"));
        assert!(hosts.ends_with("127.0.0.1\tkubernetes\tapi\n"));
    }

    #[test]
    fn projected_keys_follow_items_and_stay_in_the_volume() {
        let dir = std::env::temp_dir().join(format!("pertisk-projection-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let files = vec![
            ("config".to_string(), b"cfg".to_vec()),
            ("inventory".to_string(), b"inv".to_vec()),
        ];
        let items = serde_json::json!([
            {"key": "config", "path": "mondoo.yml"},
            {"key": "inventory", "path": "sub/inventory.yml"},
            {"key": "config", "path": "../escape"},
            {"key": "missing", "path": "missing"}
        ]);
        project_keys(&dir, &files, items.as_array());
        assert_eq!(fs::read(dir.join("mondoo.yml")).unwrap(), b"cfg");
        assert_eq!(fs::read(dir.join("sub/inventory.yml")).unwrap(), b"inv");
        assert!(!dir.join("config").exists());
        assert!(!dir.join("missing").exists());
        assert!(!dir.parent().unwrap().join("escape").exists());

        project_keys(&dir, &files, None);
        assert_eq!(fs::read(dir.join("inventory")).unwrap(), b"inv");
        assert!(volume_relative("/etc/passwd").is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn downward_api_fields() {
        let pod = serde_json::json!({
            "metadata": {"name": "web-0", "namespace": "apps", "labels": {"b": "2", "a": "1"}},
            "spec": {"nodeName": "worker-1"}
        });
        assert_eq!(downward_field(&pod, "metadata.name").as_deref(), Some("web-0"));
        assert_eq!(downward_field(&pod, "metadata.labels").as_deref(), Some("a=\"1\"\nb=\"2\""));
        assert_eq!(downward_field(&pod, "metadata.labels['b']").as_deref(), Some("2"));
        assert_eq!(downward_field(&pod, "spec.nodeName").as_deref(), Some("worker-1"));
        assert_eq!(downward_field(&pod, "spec.serviceAccountName").as_deref(), Some("default"));
    }

    #[test]
    fn parses_each_runtime_version_line() {
        assert_eq!(parse_version("Docker version 24.0.7, build afdd53b").as_deref(), Some("24.0.7"));
        assert_eq!(parse_version("crio version 1.37.5\n").as_deref(), Some("1.37.5"));
        assert_eq!(parse_version("podman version 5.0.0").as_deref(), Some("5.0.0"));
        assert_eq!(
            parse_version("ctr github.com/containerd/containerd/v2 v2.0.1").as_deref(),
            Some("2.0.1")
        );
        assert_eq!(parse_version("no version here"), None);
    }

    #[test]
    fn scheme_matches_kubernetes_convention() {
        assert_eq!(Runtime::CriO.scheme(), "cri-o");
        assert_eq!(Runtime::Containerd.scheme(), "containerd");
        assert_eq!(Runtime::from_name("crio"), Some(Runtime::CriO));
        assert_eq!(Runtime::from_name("bogus"), None);
    }

    #[test]
    fn sandbox_config_carries_pod_identity() {
        let cfg = sandbox_config("default", "web-0", "uid-1", Path::new("/tmp/x"));
        assert_eq!(cfg["metadata"]["name"], "web-0");
        assert_eq!(cfg["metadata"]["namespace"], "default");
        assert_eq!(cfg["metadata"]["uid"], "uid-1");
        assert_eq!(cfg["log_directory"], "/tmp/x");
        assert_eq!(cfg["linux"]["security_context"]["namespace_options"]["network"], 2);
        assert!(cfg.get("hostname").is_none());
    }

    #[test]
    fn grant_mode_recursive_matches_chmod_symbolic_x() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("pertisk-grant-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("sub")).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
        fs::write(dir.join("sub/data"), "x").unwrap();
        fs::set_permissions(dir.join("sub/data"), fs::Permissions::from_mode(0o600)).unwrap();
        grant_mode_recursive(&dir, 0o666, 0o111);
        let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir), 0o777);
        assert_eq!(mode(&dir.join("sub")), 0o777);
        assert_eq!(mode(&dir.join("sub/data")), 0o666);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn pod_dns_follows_dns_policy() {
        let base = || sandbox_config_with_cni("kube-system", "p", "u", Path::new("/tmp/x"), true);

        let mut cfg = base();
        apply_pod_dns(&mut cfg, &json!({"spec": {"dnsPolicy": "Default"}}), "kube-system", true);
        assert!(cfg.get("dns_config").is_none(), "Default inherits node resolv.conf");

        let mut cfg = base();
        apply_pod_dns(&mut cfg, &json!({"spec": {}}), "kube-system", true);
        assert_eq!(cfg["dns_config"]["servers"], json!(["10.96.0.10"]));
        assert_eq!(cfg["dns_config"]["searches"][0], "kube-system.svc.cluster.local");

        let mut cfg = base();
        let pod = json!({"spec": {"dnsPolicy": "None", "dnsConfig": {
            "nameservers": ["1.1.1.1"], "searches": ["example.com"],
            "options": [{"name": "ndots", "value": "2"}, {"name": "edns0"}]
        }}});
        apply_pod_dns(&mut cfg, &pod, "kube-system", true);
        assert_eq!(
            cfg["dns_config"],
            json!({"servers": ["1.1.1.1"], "searches": ["example.com"], "options": ["ndots:2", "edns0"]})
        );

        let mut cfg = sandbox_config_with_cni("ns", "p", "u", Path::new("/tmp/x"), false);
        apply_pod_dns(&mut cfg, &json!({"spec": {"hostNetwork": true}}), "ns", false);
        assert!(cfg.get("dns_config").is_none());
        apply_pod_dns(
            &mut cfg,
            &json!({"spec": {"hostNetwork": true, "dnsPolicy": "ClusterFirstWithHostNet"}}),
            "ns",
            false,
        );
        assert_eq!(cfg["dns_config"]["servers"], json!(["10.96.0.10"]));
    }

    #[test]
    fn sandbox_config_sets_hostname_only_for_pod_network() {
        let host = sandbox_config_with_cni("default", "web-0", "uid-1", Path::new("/tmp/x"), false);
        assert!(host.get("hostname").is_none());
        let pod = sandbox_config_with_cni("default", "web-0", "uid-1", Path::new("/tmp/x"), true);
        assert_eq!(pod["hostname"], "web-0");
        assert_eq!(pod["linux"]["security_context"]["namespace_options"]["network"], 0);
    }

    #[test]
    fn reserved_id_parsed_from_sandbox_error() {
        let err = r#"rpc error: code = FailedPrecondition desc = failed to reserve sandbox name "coredns-0_kube-system_uid_1": name "coredns-0_kube-system_uid_1" is reserved for "b9a7ebe6795363ad9e2549e5903c82e525d76d92d27e2470c6ee11a2e6ad632e""#;
        assert_eq!(
            reserved_container_id_from_err(err).as_deref(),
            Some("b9a7ebe6795363ad9e2549e5903c82e525d76d92d27e2470c6ee11a2e6ad632e")
        );
    }

    #[test]
    fn container_config_copies_command_and_args() {
        let pod = json!({"spec": {"containers": [{
            "name": "app",
            "image": "nginx:1.27",
            "command": ["/bin/sh", "-c"],
            "args": ["sleep 1"]
        }]}});
        let cfg = container_config("k8s-default-web-0", "nginx:1.27", &pod);
        assert_eq!(cfg["image"]["image"], "nginx:1.27");
        assert_eq!(cfg["command"], json!(["/bin/sh", "-c"]));
        assert_eq!(cfg["args"], json!(["sleep 1"]));
        assert_eq!(cfg["log_path"], "app/0.log");
    }

    #[test]
    fn static_pod_log_dir_uses_name_as_uid() {
        let static_pod = json!({"metadata": {"name": "kube-vip-cp-1", "namespace": "kube-system"}});
        let uid = pod_uid(&static_pod, "kube-vip-cp-1");
        assert_eq!(uid, "kube-vip-cp-1");
        assert_eq!(
            pod_log_dir("kube-system", "kube-vip-cp-1", uid),
            PathBuf::from("/var/log/pods/kube-system_kube-vip-cp-1_kube-vip-cp-1")
        );
        let empty_uid = json!({"metadata": {"name": "p", "uid": ""}});
        assert_eq!(pod_uid(&empty_uid, "p"), "p");
        let api_pod = json!({"metadata": {"name": "web", "uid": "abc"}});
        assert_eq!(pod_uid(&api_pod, "web"), "abc");
    }

    #[test]
    fn container_stats_keep_usage_by_runtime_name() {
        let stats = json!({"stats": [
            {"attributes": {"metadata": {"name": "k8s-web-a"}},
             "cpu": {"usageNanoCores": {"value": "1100593"}},
             "memory": {"workingSetBytes": {"value": "75173888"}}},
            {"attributes": {"metadata": {"name": "k8s-web-starting"}}, "cpu": {}, "memory": {}}
        ]});
        let usage = parse_container_stats(&stats).unwrap();
        assert_eq!(usage.len(), 1);
        assert_eq!(usage["k8s-web-a"], json!([1100593, 75173888]));
    }

    #[test]
    fn container_samples_keep_cumulative_cpu() {
        let stats = json!({"stats": [
            {"attributes": {"metadata": {"name": "k8s-default-web-0"}},
             "cpu": {"timestamp": "1798031510873662680", "usageCoreNanoSeconds": {"value": "8390000"},
                     "usageNanoCores": {"value": "120"}},
             "memory": {"workingSetBytes": {"value": "217088"}}},
            {"attributes": {"metadata": {"name": "k8s-default-starting"}}, "cpu": {}, "memory": {}}
        ]});
        let samples = parse_container_samples(&stats);
        assert_eq!(samples.len(), 1);
        assert_eq!(
            samples["k8s-default-web-0"],
            ContainerSample {
                cpu_core_nanos: 8_390_000,
                cpu_nano_cores: 120,
                working_set_bytes: 217_088,
                timestamp_nanos: 1_798_031_510_873_662_680,
            }
        );
    }

    #[test]
    fn parse_cpu_milli_and_mem_bytes() {
        assert_eq!(parse_cpu_milli("250m"), Some(250));
        assert_eq!(parse_cpu_milli("1"), Some(1000));
        assert_eq!(parse_cpu_milli("0.5"), Some(500));
        assert_eq!(parse_cpu_milli("bogus"), None);

        assert_eq!(parse_mem_bytes("1Ki"), Some(1024));
        assert_eq!(parse_mem_bytes("2Mi"), Some(2 * 1024 * 1024));
        assert_eq!(parse_mem_bytes("1Gi"), Some(1024 * 1024 * 1024));
        assert_eq!(parse_mem_bytes("3K"), Some(3000));
        assert_eq!(parse_mem_bytes("4M"), Some(4_000_000));
        assert_eq!(parse_mem_bytes("5G"), Some(5_000_000_000));
        assert_eq!(parse_mem_bytes("128"), Some(128));
        assert_eq!(parse_mem_bytes("xMi"), None);
    }

    #[test]
    fn expand_env_refs_and_resolve_env_value() {
        let envs = vec![
            json!({"key": "FOO", "value": "bar"}),
            json!({"key": "NUM", "value": "7"}),
        ];
        assert_eq!(expand_env_refs("x-$(FOO)-${NUM}-y", &envs), "x-bar-7-y");
        assert_eq!(expand_env_refs("plain", &envs), "plain");

        let pod = json!({
            "metadata": {"name": "web", "namespace": "ns", "uid": "u1"},
            "spec": {"nodeName": "worker"},
            "status": {"podIP": "10.244.0.2", "hostIP": "10.0.0.1"}
        });
        assert_eq!(
            resolve_env_value(&json!({"name": "A", "value": "literal"}), &pod),
            "literal"
        );
        assert_eq!(
            resolve_env_value(
                &json!({"name": "N", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}}),
                &pod
            ),
            "web"
        );
        assert_eq!(
            resolve_env_value(
                &json!({"name": "NS", "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace"}}}),
                &pod
            ),
            "ns"
        );
        assert_eq!(
            resolve_env_value(
                &json!({"name": "IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}}),
                &pod
            ),
            "10.244.0.2"
        );
        assert_eq!(
            resolve_env_value(
                &json!({"name": "X", "valueFrom": {"fieldRef": {"fieldPath": "metadata.labels['app']"}}}),
                &pod
            ),
            ""
        );
        assert_eq!(resolve_env_value(&json!({"name": "empty"}), &pod), "");
    }

    #[test]
    fn privileged_sandbox_detection_and_linux_resources() {
        assert!(!pod_needs_privileged_sandbox(&json!({
            "spec": {"containers": [{"name": "a"}]}
        })));
        assert!(pod_needs_privileged_sandbox(&json!({
            "spec": {"containers": [{"securityContext": {"privileged": true}}]}
        })));
        assert!(pod_needs_privileged_sandbox(&json!({
            "spec": {"initContainers": [{
                "securityContext": {"capabilities": {"add": ["NET_ADMIN"]}}
            }]}
        })));
        assert!(pod_needs_privileged_sandbox(&json!({
            "spec": {"containers": [{
                "securityContext": {"seLinuxOptions": {"type": "spc_t"}}
            }]}
        })));

        let privileged = sandbox_config_for(
            "default",
            "web",
            "uid",
            Path::new("/tmp/x"),
            true,
            true,
        );
        assert_eq!(
            privileged["linux"]["security_context"]["privileged"],
            true
        );
        assert_eq!(privileged["hostname"], "web");

        let pod = json!({
            "metadata": {"name": "web", "namespace": "default", "uid": "u"},
            "spec": {
                "containers": [{
                    "name": "app",
                    "resources": {"limits": {"cpu": "500m", "memory": "64Mi"}},
                    "securityContext": {
                        "capabilities": {"add": ["NET_RAW"], "drop": ["ALL"]},
                        "seccompProfile": {"type": "Unconfined"}
                    },
                    "command": ["echo", "$(FOO)"],
                    "env": [{"name": "FOO", "value": "hi"}]
                }]
            }
        });
        let cfg = container_config("k8s-default-web", "busybox", &pod);
        assert_eq!(cfg["linux"]["resources"]["cpu_period"], 100_000);
        assert_eq!(cfg["linux"]["resources"]["cpu_quota"], 50_000);
        assert_eq!(
            cfg["linux"]["resources"]["memory_limit_in_bytes"],
            64 * 1024 * 1024
        );
        assert_eq!(cfg["command"], json!(["echo", "hi"]));
        assert_eq!(
            cfg["linux"]["security_context"]["seccomp_profile_path"],
            "unconfined"
        );

        let sysadmin = container_config(
            "c",
            "img",
            &json!({"spec": {"containers": [{
                "name": "a",
                "securityContext": {"capabilities": {"add": ["SYS_ADMIN"]}}
            }]}}),
        );
        assert_eq!(
            sysadmin["linux"]["security_context"]["privileged"],
            true
        );
    }

    #[test]
    fn mounts_overlap_serviceaccount_and_probe_port() {
        let dir = std::env::temp_dir().join(format!(
            "cri-mounts-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let parent = dir.join("parent");
        let child = dir.join("child");
        std::fs::create_dir_all(&parent).unwrap();
        std::fs::create_dir_all(&child).unwrap();
        std::fs::write(parent.join("cfg"), b"data").unwrap();

        let mut roots = HashMap::new();
        roots.insert("cfg".into(), parent.clone());
        roots.insert("sock".into(), child.clone());
        roots.insert("__serviceaccount__".into(), dir.join("sa"));
        std::fs::create_dir_all(dir.join("sa")).unwrap();

        let container = json!({
            "volumeMounts": [
                {"name": "cfg", "mountPath": "/etc/app", "readOnly": true},
                {"name": "sock", "mountPath": "/etc/app/sockets"}
            ]
        });
        let mounts = mounts_for_container(&container, &roots);
        // RO parent with child mount is folded away; child remains.
        assert!(mounts
            .iter()
            .any(|m| m["container_path"] == "/etc/app/sockets"));
        assert!(!mounts
            .iter()
            .any(|m| m["container_path"] == "/etc/app"));

        let with_sa = with_serviceaccount_mount(mounts.clone(), &roots);
        assert_eq!(
            with_sa[0]["container_path"],
            "/var/run/secrets/kubernetes.io/serviceaccount"
        );
        let again = with_serviceaccount_mount(with_sa.clone(), &roots);
        assert_eq!(again.len(), with_sa.len());

        // RW parent with children is kept.
        let rw = resolve_overlapping_mounts(vec![
            json!({
                "container_path": "/run/cilium",
                "host_path": parent.to_string_lossy(),
                "readonly": false
            }),
            json!({
                "container_path": "/run/cilium/sock",
                "host_path": child.to_string_lossy(),
                "readonly": false
            }),
        ]);
        assert!(rw
            .iter()
            .any(|m| m["container_path"] == "/run/cilium"));

        let empty = prepare_pod_mounts(
            &dir.join("pod"),
            "default",
            &json!({
                "spec": {
                    "serviceAccountName": "bob",
                    "volumes": [
                        {"name": "ed", "emptyDir": {}},
                        {"name": "hp", "hostPath": {"path": dir.join("hp").to_string_lossy()}}
                    ],
                    "containers": [{
                        "volumeMounts": [
                            {"name": "ed", "mountPath": "/data"},
                            {"name": "hp", "mountPath": "/host"}
                        ]
                    }]
                }
            }),
        );
        assert!(empty
            .iter()
            .any(|m| m["container_path"]
                == "/var/run/secrets/kubernetes.io/serviceaccount"));
        assert!(empty.iter().any(|m| m["container_path"] == "/data"));
        assert!(empty.iter().any(|m| m["container_path"] == "/host"));
        let token = std::fs::read_to_string(dir.join("pod/serviceaccount/token")).unwrap();
        assert_eq!(token, "pertisk-sa:default:bob");

        let c = json!({"ports": [{"name": "http", "containerPort": 8080}]});
        assert_eq!(resolve_probe_port(Some(&json!(80)), &c), Some(80));
        assert_eq!(resolve_probe_port(Some(&json!("8080")), &c), Some(8080));
        assert_eq!(resolve_probe_port(Some(&json!("http")), &c), Some(8080));
        assert_eq!(resolve_probe_port(Some(&json!(0)), &c), None);
        assert_eq!(resolve_probe_port(None, &c), None);

        assert!(run_probe(&json!(null), &c, "127.0.0.1"));
        assert!(run_probe(&json!({}), &c, "127.0.0.1"));

        let parsed = parse_env_file("FOO=bar\nBAZ='qux'\n# comment\n").unwrap();
        assert_eq!(parsed, vec![("FOO".into(), "bar".into()), ("BAZ".into(), "qux".into())]);
        assert!(parse_env_file("KEY='value'#suffix\n")
            .unwrap_err()
            .contains("hash immediately after"));
        assert!(parse_env_file("KEY='value' # ok\n").is_ok());

        // HTTP2 / gRPC probe shapes are recognized (connect may fail offline).
        let _ = run_probe(
            &json!({"httpGet": {"port": 9, "path": "/", "protocol": "HTTP2"}}),
            &c,
            "127.0.0.1",
        );
        let _ = run_probe(
            &json!({"grpc": {"port": 9, "mode": "TLS"}}),
            &c,
            "127.0.0.1",
        );

        assert_eq!(
            resolve_runtime_container_name("ns", "pod", None),
            "k8s-ns-pod"
        );
        assert_eq!(
            resolve_runtime_container_name("ns", "pod", Some("init-0-setup")),
            "init-0-setup"
        );
        assert_eq!(
            resolve_runtime_container_name("ns", "pod", Some("app")),
            "k8s-ns-pod"
        );
        assert!(reserved_container_id_from_err("short \"abc\"").is_none());

        let src = dir.join("copy-src");
        let dst = dir.join("copy-dst");
        std::fs::create_dir_all(src.join("sub")).unwrap();
        std::fs::write(src.join("a"), b"1").unwrap();
        std::fs::write(src.join("sub/b"), b"2").unwrap();
        copy_dir_contents(&src, &dst).unwrap();
        assert_eq!(std::fs::read(dst.join("a")).unwrap(), b"1");
        assert_eq!(std::fs::read(dst.join("sub/b")).unwrap(), b"2");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
