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
/// the processes already listening on the node. Pods with no command are skipped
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
    match Command::new(&argv[0])
        .args(&argv[1..])
        .current_dir(&dir)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(stderr))
        .spawn()
    {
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
