use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

use serde_json::Value;

use crate::Client;
use crate::ApiError;

/// Start container commands for pods bound to this node.
///
/// Host-network pods are left alone so static control-plane pods do not fight
/// the processes already listening on the node. Every other command is started
/// off the host network: a new user and network namespace on Linux, with
/// loopback brought up, and a profile that denies network access on macOS. Pods with no command are skipped
/// because this kubelet does not pull images. A pid file means the command
/// already ran; `restartPolicy: Always` starts it again after it exits.
pub fn supervise(pod_dir: &Path, node_name: &str, client: &Client) -> Result<Vec<String>, ApiError> {
    let pods = client.get_json("/api/v1/pods")?;
    let mut started = Vec::new();
    for pod in pods["items"].as_array().cloned().unwrap_or_default() {
        if pod["spec"]["nodeName"].as_str() != Some(node_name) {
            continue;
        }
        if pod["spec"]["hostNetwork"] == true {
            continue;
        }
        let namespace = pod["metadata"]["namespace"].as_str().unwrap_or("default");
        let name = pod["metadata"]["name"].as_str().unwrap_or("");
        if name.is_empty() {
            continue;
        }
        let restart = pod["spec"]["restartPolicy"].as_str().unwrap_or("Always");
        let Some(containers) = pod["spec"]["containers"].as_array() else {
            continue;
        };
        for container in containers {
            let argv = container_argv(container);
            if argv.is_empty() {
                continue;
            }
            let container_name = container["name"].as_str().unwrap_or("container");
            if launch(pod_dir, namespace, name, container_name, &argv, restart)? {
                started.push(format!("{namespace}/{name}"));
            }
        }
    }
    Ok(started)
}

fn launch(
    pod_dir: &Path,
    namespace: &str,
    name: &str,
    container: &str,
    argv: &[String],
    restart: &str,
) -> Result<bool, ApiError> {
    let dir = pod_dir.join(namespace).join(name);
    fs::create_dir_all(&dir).map_err(ApiError::message)?;
    let pid_path = dir.join(format!("{container}.pid"));
    if let Ok(text) = fs::read_to_string(&pid_path) {
        if let Ok(pid) = text.trim().parse::<u32>() {
            if pid > 0 && process_alive(pid) {
                return Ok(false);
            }
            if restart != "Always" {
                return Ok(false);
            }
        }
    }
    let log_path = dir.join("log");
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .map_err(ApiError::message)?;
    let stderr = log.try_clone().map_err(ApiError::message)?;
    match spawn_off_host_network(&dir, argv, log, stderr) {
        Ok(mut child) => {
            let pid = child.id();
            fs::write(&pid_path, pid.to_string()).map_err(ApiError::message)?;
            std::thread::spawn(move || {
                let _ = child.wait();
            });
            Ok(true)
        }
        Err(err) => {
            let mut file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&log_path)
                .map_err(ApiError::message)?;
            writeln!(file, "failed to start {}: {err}", argv[0]).map_err(ApiError::message)?;
            fs::write(&pid_path, "0").map_err(ApiError::message)?;
            Ok(false)
        }
    }
}

fn spawn_off_host_network(
    dir: &Path,
    argv: &[String],
    stdout: fs::File,
    stderr: fs::File,
) -> Result<std::process::Child, std::io::Error> {
    let mut command = isolated_command(argv)?;
    command
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .spawn()
}

fn isolated_command(argv: &[String]) -> Result<Command, std::io::Error> {
    #[cfg(target_os = "macos")]
    {
        let mut command = Command::new("/usr/bin/sandbox-exec");
        command
            .arg("-p")
            .arg(MACOS_OFF_HOST_NETWORK)
            .arg("--")
            .arg(&argv[0])
            .args(&argv[1..]);
        return Ok(command);
    }
    #[cfg(target_os = "linux")]
    {
        // The shell runs inside the new namespace, raises loopback, then replaces itself.
        let mut command = Command::new("unshare");
        command
            .args(["--user", "--net", "--map-root-user", "--", "/bin/sh", "-c"])
            .arg("ip link set lo up 2>/dev/null || true; exec \"$@\"")
            .arg("pod")
            .args(argv);
        return Ok(command);
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = argv;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "pod network isolation is implemented for linux and macos",
        ))
    }
}

#[cfg(target_os = "macos")]
const MACOS_OFF_HOST_NETWORK: &str = "(version 1)\n(allow default)\n(deny network*)\n";

fn container_argv(container: &Value) -> Vec<String> {
    let mut argv = string_list(&container["command"]);
    argv.extend(string_list(&container["args"]));
    argv
}

fn string_list(value: &Value) -> Vec<String> {
    value
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn process_alive(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pod_process_cannot_reach_a_host_listener() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let dir = std::env::temp_dir().join(format!(
            "k8s-netns-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let log_path = dir.join("log");
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .unwrap();
        let stderr = log.try_clone().unwrap();
        let script = format!(
            "if echo >/dev/tcp/127.0.0.1/{port}; then echo open; else echo blocked; fi"
        );
        let argv = vec!["/bin/bash".to_string(), "-c".to_string(), script];
        let mut child = spawn_off_host_network(&dir, &argv, log, stderr).unwrap();
        let _ = child.wait();
        let text = fs::read_to_string(&log_path).unwrap();
        assert!(
            text.contains("blocked") && !text.contains("open"),
            "host listener on {port} was reachable from the pod process: {text}"
        );
        drop(listener);
        let _ = fs::remove_dir_all(&dir);
    }
}
