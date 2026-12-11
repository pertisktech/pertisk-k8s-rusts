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

/// Start the first container of a pod through the host runtime. Returns the
/// image name on success, or `None` when no runtime is available or the start fails.
pub fn start_container(namespace: &str, pod_name: &str, pod: &Value) -> Option<String> {
    let host = host_runtime()?;
    let image = pod["spec"]["containers"]
        .as_array()
        .and_then(|c| c.first())
        .and_then(|c| c["image"].as_str())?;
    let cname = format!("k8s-{namespace}-{pod_name}");
    let started = match host.runtime {
        Runtime::Podman => run_ok("podman", &["run", "-d", "--replace", "--name", &cname, image]),
        Runtime::Containerd => {
            run_ok("ctr", &["-n", "k8s.io", "images", "pull", image])
                && run_ok("ctr", &["-n", "k8s.io", "run", "-d", image, &cname])
        }
        Runtime::Docker => {
            let _ = run_ok("docker", &["rm", "-f", &cname]);
            run_ok("docker", &["pull", image]) && run_ok("docker", &["run", "-d", "--name", &cname, image])
        }
        Runtime::CriO => start_crio(namespace, pod_name, pod, image, &cname),
    };
    started.then(|| image.to_string())
}

/// Start a pod on CRI-O with `crictl`: create (or reuse) a pod sandbox, pull the
/// image, then create and start the container inside that sandbox.
fn start_crio(namespace: &str, pod_name: &str, pod: &Value, image: &str, cname: &str) -> bool {
    let dir: PathBuf = std::env::temp_dir()
        .join("pertisk-cri")
        .join(format!("{namespace}-{pod_name}"));
    if fs::create_dir_all(&dir).is_err() {
        return false;
    }
    let uid = pod["metadata"]["uid"].as_str().unwrap_or(pod_name);
    let sandbox_path = dir.join("sandbox.json");
    if write_json(&sandbox_path, &sandbox_config(namespace, pod_name, uid, &dir)).is_err() {
        return false;
    }

    let Some(pod_id) = existing_sandbox(namespace, pod_name).or_else(|| {
        capture("crictl", &["runp", &sandbox_path.to_string_lossy()])
    }) else {
        return false;
    };
    if !run_ok("crictl", &["pull", image]) {
        return false;
    }

    // Replace any container left over from an earlier start of this pod.
    if let Some(old) = capture("crictl", &["ps", "-a", "--pod", &pod_id, "--name", cname, "-q"]) {
        let _ = run_ok("crictl", &["rm", "-f", &old]);
    }

    let container_path = dir.join("container.json");
    if write_json(&container_path, &container_config(cname, image, pod)).is_err() {
        return false;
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
        return false;
    };
    run_ok("crictl", &["start", &container_id])
}

fn existing_sandbox(namespace: &str, pod_name: &str) -> Option<String> {
    capture(
        "crictl",
        &["pods", "--name", pod_name, "--namespace", namespace, "--state", "ready", "-q"],
    )
}

/// CRI `PodSandboxConfig` for a pod. The sandbox shares the node's network
/// namespace, the same as the native runner, so CRI-O does not need a CNI plugin.
pub fn sandbox_config(namespace: &str, pod_name: &str, uid: &str, log_dir: &Path) -> Value {
    json!({
        "metadata": {"name": pod_name, "namespace": namespace, "uid": uid, "attempt": 1},
        "hostname": pod_name,
        "log_directory": log_dir.to_string_lossy(),
        "linux": {
            "security_context": {
                "namespace_options": {"network": NAMESPACE_MODE_NODE}
            }
        }
    })
}

/// CRI `NamespaceMode::NODE`.
const NAMESPACE_MODE_NODE: u32 = 2;

/// CRI `ContainerConfig` for the first container of a pod.
pub fn container_config(cname: &str, image: &str, pod: &Value) -> Value {
    let first = pod["spec"]["containers"].as_array().and_then(|c| c.first());
    let strings = |key: &str| -> Vec<Value> {
        first
            .and_then(|c| c[key].as_array())
            .map(|a| a.iter().filter_map(|v| v.as_str().map(|s| json!(s))).collect())
            .unwrap_or_default()
    };
    json!({
        "metadata": {"name": cname, "attempt": 1},
        "image": {"image": image},
        "command": strings("command"),
        "args": strings("args"),
        "log_path": "0.log",
        "linux": {}
    })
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
