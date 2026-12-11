//! Host container runtimes (containerd, CRI-O, Docker, Podman).
//!
//! The kubelet reports the runtime that is really running on the node in
//! `status.nodeInfo.containerRuntimeVersion`, and pods that name an image are
//! started through that same runtime. When no external runtime is running the
//! node falls back to the built-in native runner in `runtime.rs`.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{json, Value};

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
            Runtime::Containerd => &["ctr"],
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
    Started { image: String, pod_ip: Option<String> },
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
                StartOutcome::Started { image: image.to_string(), pod_ip: None }
            } else {
                StartOutcome::CreateError(format!("podman run failed for {image}"))
            }
        }
        Runtime::Containerd => {
            if !run_ok("ctr", &["-n", "k8s.io", "images", "pull", image]) {
                return StartOutcome::ImagePullError(format!("ctr pull failed for {image}"));
            }
            if run_ok("ctr", &["-n", "k8s.io", "run", "-d", image, &cname]) {
                StartOutcome::Started { image: image.to_string(), pod_ip: None }
            } else {
                StartOutcome::CreateError(format!("ctr run failed for {image}"))
            }
        }
        Runtime::Docker => {
            let _ = run_ok("docker", &["rm", "-f", &cname]);
            if !run_ok("docker", &["pull", image]) {
                return StartOutcome::ImagePullError(format!("docker pull failed for {image}"));
            }
            if run_ok("docker", &["run", "-d", "--name", &cname, image]) {
                StartOutcome::Started { image: image.to_string(), pod_ip: None }
            } else {
                StartOutcome::CreateError(format!("docker run failed for {image}"))
            }
        }
        Runtime::CriO => start_crio(namespace, pod_name, pod, image, &cname),
    }
}

/// Stop and remove a pod's containers and sandbox on the host runtime.
pub fn stop_pod(namespace: &str, pod_name: &str) {
    let Some(host) = host_runtime() else {
        return;
    };
    let cname = format!("k8s-{namespace}-{pod_name}");
    match host.runtime {
        Runtime::CriO => {
            if let Some(pod_id) = existing_sandbox(namespace, pod_name) {
                let _ = run_ok("crictl", &["stopp", &pod_id]);
                let _ = run_ok("crictl", &["rmp", "-f", &pod_id]);
            }
        }
        Runtime::Podman => {
            let _ = run_ok("podman", &["rm", "-f", &cname]);
        }
        Runtime::Docker => {
            let _ = run_ok("docker", &["rm", "-f", &cname]);
        }
        Runtime::Containerd => {
            let _ = run_ok("ctr", &["-n", "k8s.io", "tasks", "kill", "-s", "SIGTERM", &cname]);
            let _ = run_ok("ctr", &["-n", "k8s.io", "containers", "rm", &cname]);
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

/// Start a pod on CRI-O with `crictl`: create (or reuse) a pod sandbox, pull the
/// image, then create and start the container inside that sandbox.
fn start_crio(namespace: &str, pod_name: &str, pod: &Value, image: &str, cname: &str) -> StartOutcome {
    let dir: PathBuf = std::env::temp_dir()
        .join("pertisk-cri")
        .join(format!("{namespace}-{pod_name}"));
    if let Err(err) = fs::create_dir_all(&dir) {
        return StartOutcome::CreateError(format!("create pod dir: {err}"));
    }
    let uid = pod["metadata"]["uid"].as_str().unwrap_or(pod_name);
    let host_network = pod["spec"]["hostNetwork"].as_bool().unwrap_or(false);
    let use_cni = !host_network && has_cni_config();
    let sandbox_path = dir.join("sandbox.json");
    if let Err(err) = write_json(
        &sandbox_path,
        &sandbox_config_with_cni(namespace, pod_name, uid, &dir, use_cni),
    ) {
        return StartOutcome::CreateError(format!("write sandbox config: {err}"));
    }

    let Some(pod_id) = existing_sandbox(namespace, pod_name).or_else(|| {
        capture("crictl", &["runp", &sandbox_path.to_string_lossy()])
    }) else {
        return StartOutcome::CreateError("crictl runp failed".to_string());
    };
    if !run_ok("crictl", &["inspecti", "-q", image]) && !run_ok("crictl", &["pull", image]) {
        return StartOutcome::ImagePullError(format!("crictl pull failed for {image}"));
    }

    // Replace any container left over from an earlier start of this pod.
    if let Some(old) = capture("crictl", &["ps", "-a", "--pod", &pod_id, "--name", cname, "-q"]) {
        let _ = run_ok("crictl", &["rm", "-f", &old]);
    }

    let mounts = prepare_pod_mounts(&dir, namespace, pod);
    let container_path = dir.join("container.json");
    if let Err(err) = write_json(&container_path, &container_config_with_mounts(cname, image, pod, &mounts)) {
        return StartOutcome::CreateError(format!("write container config: {err}"));
    }
    let Some(container_id) = capture(
        "crictl",
        &[
            "create",
            &pod_id,
            &container_path.to_string_lossy(),
            &sandbox_path.to_string_lossy(),
        ],
    ) else {
        return StartOutcome::CreateError(format!("crictl create failed for {image}"));
    };
    if !run_ok("crictl", &["start", &container_id]) {
        return StartOutcome::CreateError(format!("crictl start failed for {image}"));
    }
    let pod_ip = if use_cni { inspect_sandbox_ip(&pod_id) } else { None };
    StartOutcome::Started { image: image.to_string(), pod_ip }
}

fn inspect_sandbox_ip(pod_id: &str) -> Option<String> {
    let out = Command::new("crictl")
        .args(["inspectp", "-o", "json", pod_id])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let v: Value = serde_json::from_slice(&out.stdout).ok()?;
    v["status"]["network"]["ip"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn prepare_pod_mounts(dir: &Path, namespace: &str, pod: &Value) -> Vec<Value> {
    let mut mounts = Vec::new();
    // Project ServiceAccount namespace, ca.crt, and token files for in-cluster clients.
    let sa_dir = dir.join("serviceaccount");
    if fs::create_dir_all(&sa_dir).is_ok() {
        let _ = fs::write(sa_dir.join("namespace"), namespace);
        if let Ok(ca) = fs::read("/etc/kubernetes/pki/ca.crt") {
            let _ = fs::write(sa_dir.join("ca.crt"), ca);
        } else if let Some(ca_pem) = extract_kubelet_ca_pem() {
            let _ = fs::write(sa_dir.join("ca.crt"), ca_pem);
        }
        let sa_name = pod["spec"]["serviceAccountName"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or("default");
        let token = format!("pertisk-sa:{namespace}:{sa_name}");
        let _ = fs::write(sa_dir.join("token"), &token);
        mounts.push(json!({
            "container_path": "/var/run/secrets/kubernetes.io/serviceaccount",
            "host_path": sa_dir.to_string_lossy(),
            "readonly": true,
            "selinux_relabel": true
        }));
    }
    let volumes = pod["spec"]["volumes"].as_array().cloned().unwrap_or_default();
    let vol_mounts = pod["spec"]["containers"]
        .as_array()
        .and_then(|c| c.first())
        .and_then(|c| c["volumeMounts"].as_array())
        .cloned()
        .unwrap_or_default();
    for vm in vol_mounts {
        let Some(vname) = vm["name"].as_str() else { continue };
        let Some(mount_path) = vm["mountPath"].as_str() else { continue };
        let readonly = vm["readOnly"].as_bool().unwrap_or(false);
        let Some(vol) = volumes.iter().find(|v| v["name"].as_str() == Some(vname)) else {
            continue;
        };
        if let Some(hp) = vol["hostPath"]["path"].as_str() {
            mounts.push(json!({
                "container_path": mount_path,
                "host_path": hp,
                "readonly": readonly,
                "selinux_relabel": false
            }));
        } else if vol["emptyDir"].is_object() {
            let ed = dir.join("volumes").join(vname);
            if fs::create_dir_all(&ed).is_ok() {
                mounts.push(json!({
                    "container_path": mount_path,
                    "host_path": ed.to_string_lossy(),
                    "readonly": readonly,
                    "selinux_relabel": true
                }));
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
                    mounts.push(json!({
                        "container_path": mount_path,
                        "host_path": target.to_string_lossy(),
                        "readonly": readonly || nfs.get("readOnly").and_then(|v| v.as_bool()).unwrap_or(false),
                        "selinux_relabel": false
                    }));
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
                    mounts.push(json!({
                        "container_path": mount_path,
                        "host_path": target.to_string_lossy(),
                        "readonly": readonly || csi.get("readOnly").and_then(|v| v.as_bool()).unwrap_or(false),
                        "selinux_relabel": false
                    }));
                }
            }
        } else if let Some(pvc) = vol["persistentVolumeClaim"].as_object() {
            if let Some(claim) = pvc.get("claimName").and_then(|v| v.as_str()) {
                let uid = pod["metadata"]["uid"].as_str().unwrap_or("pod");
                let target = PathBuf::from(format!(
                    "/var/lib/kubelet/pods/{uid}/volumes/kubernetes.io~pvc/{claim}"
                ));
                if fs::create_dir_all(&target).is_ok() {
                    mounts.push(json!({
                        "container_path": mount_path,
                        "host_path": target.to_string_lossy(),
                        "readonly": readonly || pvc.get("readOnly").and_then(|v| v.as_bool()).unwrap_or(false),
                        "selinux_relabel": false
                    }));
                }
            }
        }
    }
    mounts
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

/// Evaluate a Kubernetes `Probe` (`tcpSocket`, `httpGet`, or `exec`) against `pod_ip`.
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
        let req = format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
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

fn existing_sandbox(namespace: &str, pod_name: &str) -> Option<String> {
    capture(
        "crictl",
        &["pods", "--name", pod_name, "--namespace", namespace, "--state", "ready", "-q"],
    )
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
    let net_mode = if use_cni { NAMESPACE_MODE_POD } else { NAMESPACE_MODE_NODE };
    json!({
        "metadata": {"name": pod_name, "namespace": namespace, "uid": uid, "attempt": 1},
        "hostname": pod_name,
        "log_directory": log_dir.to_string_lossy(),
        "linux": {
            "security_context": {
                "namespace_options": {"network": net_mode}
            }
        }
    })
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
    let strings = |key: &str| -> Vec<Value> {
        first
            .and_then(|c| c[key].as_array())
            .map(|a| a.iter().filter_map(|v| v.as_str().map(|s| json!(s))).collect())
            .unwrap_or_default()
    };
    let mut envs: Vec<Value> = first
        .and_then(|c| c["env"].as_array())
        .map(|a| {
            a.iter()
                .filter_map(|e| {
                    let key = e["name"].as_str()?;
                    let value = e["value"].as_str().unwrap_or("");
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
    let linux = build_linux_resources(first);
    json!({
        "metadata": {"name": cname, "attempt": 1},
        "image": {"image": image},
        "command": strings("command"),
        "args": strings("args"),
        "envs": envs,
        "mounts": mounts,
        "log_path": "0.log",
        "linux": linux
    })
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

fn build_linux_resources(container: Option<&Value>) -> Value {
    let Some(limits) = container.and_then(|c| c["resources"]["limits"].as_object()) else {
        return json!({});
    };
    let mut res = serde_json::Map::new();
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
    if res.is_empty() {
        json!({})
    } else {
        json!({"resources": res})
    }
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

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(cfg["log_path"], "0.log");
    }
}
