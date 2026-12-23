use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

use serde_json::Value;

use crate::Client;
use crate::ApiError;

/// Start container commands for pods bound to this node.
///
/// A host-network pod runs on the host network. Its command is not started when
/// a listen port parsed from that command is already accepting connections, so
/// a static etcd or kube-apiserver does not fight a process bound to the same
/// port. Every other command is started off the host network: a new user and
/// network namespace on Linux, with loopback brought up, and a profile that
/// denies network access on macOS. A pod that only names an image is pulled
/// and started from that image's entrypoint. Linux chroots into the unpacked
/// root. macOS runs an entrypoint file the host can execute, such as a shell
/// script stored in the image. A pid file means the command already ran;
/// `restartPolicy: Always` starts it again after it exits.
pub fn supervise(pod_dir: &Path, node_name: &str, client: &Client) -> Result<Vec<String>, ApiError> {
    let pods = client.get_json("/api/v1/pods")?;
    let mut started = Vec::new();
    // When containerd/CRI-O/Docker is up, workload pods are started by
    // `cri::start_container`. Native supervise must not also HTTP-pull their
    // images (Docker Hub rate-limits → "manifest is not JSON" spam).
    let cri_handles_workloads = crate::cri::host_runtime().is_some();
    for pod in pods["items"].as_array().cloned().unwrap_or_default() {
        if pod["spec"]["nodeName"].as_str() != Some(node_name) {
            continue;
        }
        if cri_handles_workloads && !host_process_managed(&pod) {
            continue;
        }
        let host_network = pod["spec"]["hostNetwork"] == true;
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
            let container_name = container["name"].as_str().unwrap_or("container");
            if host_process_managed(&pod) && !owns_pid(pod_dir, namespace, name, container_name) {
                if let Some(pid) = string_list(&container["command"])
                    .first()
                    .and_then(|bin| running_binary_pid(bin))
                {
                    note_once(
                        pod_dir,
                        namespace,
                        name,
                        &format!("skipped: already running as pid {pid} (host supervisor)"),
                    )?;
                    continue;
                }
            }
            if start_container(
                pod_dir,
                namespace,
                name,
                container_name,
                container,
                restart,
                host_network,
            )? {
                started.push(format!("{namespace}/{name}"));
            }
        }
    }
    Ok(started)
}

fn start_container(
    pod_dir: &Path,
    namespace: &str,
    name: &str,
    container_name: &str,
    container: &Value,
    restart: &str,
    host_network: bool,
) -> Result<bool, ApiError> {
    if host_network {
        let occupied = occupied_listen_addrs(container);
        if !occupied.is_empty() {
            let ports = occupied
                .iter()
                .map(|addr| addr.to_string())
                .collect::<Vec<_>>()
                .join(", ");
            note_once(
                pod_dir,
                namespace,
                name,
                &format!("skipped: {ports} is already bound"),
            )?;
            return Ok(false);
        }
    }
    let command = string_list(&container["command"]);
    let args = string_list(&container["args"]);
    let (argv, rootfs) = if !command.is_empty() {
        let mut argv = command;
        argv.extend(args);
        (argv, None)
    } else {
        let image = container["image"].as_str().unwrap_or("");
        if image.is_empty() {
            return Ok(false);
        }
        match crate::images::pull(&image_cache(pod_dir), image) {
            Ok(pulled) => {
                let mut argv = pulled.entrypoint;
                if args.is_empty() {
                    argv.extend(pulled.cmd);
                } else {
                    argv.extend(args);
                }
                if argv.is_empty() {
                    note(
                        pod_dir,
                        namespace,
                        name,
                        &format!("image {image} has no entrypoint or command"),
                    )?;
                    return Ok(false);
                }
                (argv, Some(pulled.rootfs))
            }
            Err(err) => {
                note(pod_dir, namespace, name, &format!("failed to pull {image}: {err}"))?;
                return Ok(false);
            }
        }
    };
    launch(
        pod_dir,
        namespace,
        name,
        container_name,
        &argv,
        rootfs.as_deref(),
        restart,
        host_network,
    )
}

fn image_cache(pod_dir: &Path) -> std::path::PathBuf {
    if pod_dir.file_name().and_then(|name| name.to_str()) == Some("pods") {
        if let Some(parent) = pod_dir.parent() {
            return parent.join("images");
        }
    }
    pod_dir.join("images")
}

fn note(pod_dir: &Path, namespace: &str, name: &str, message: &str) -> Result<(), ApiError> {
    let dir = pod_dir.join(namespace).join(name);
    fs::create_dir_all(&dir).map_err(ApiError::message)?;
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("log"))
        .map_err(ApiError::message)?;
    writeln!(file, "{message}").map_err(ApiError::message)?;
    Ok(())
}

/// Like [`note`], but skip the write when it would repeat the log's last line.
/// Sync re-checks every few seconds, so a port that stays occupied otherwise
/// appends the same line forever.
fn note_once(pod_dir: &Path, namespace: &str, name: &str, message: &str) -> Result<(), ApiError> {
    use std::io::{Read, Seek, SeekFrom};
    let path = pod_dir.join(namespace).join(name).join("log");
    if let Ok(mut file) = fs::File::open(&path) {
        let len = file.metadata().map(|m| m.len()).unwrap_or(0);
        let tail_len = (message.len() as u64 + 2).min(len);
        let mut tail = Vec::new();
        if file.seek(SeekFrom::Start(len - tail_len)).is_ok()
            && file.read_to_end(&mut tail).is_ok()
        {
            let tail = String::from_utf8_lossy(&tail);
            if tail.trim_end_matches('\n').rsplit('\n').next() == Some(message) {
                return Ok(());
            }
        }
    }
    note(pod_dir, namespace, name, message)
}

/// The pid file `launch` wrote for this container points at a live process.
fn owns_pid(pod_dir: &Path, namespace: &str, name: &str, container: &str) -> bool {
    fs::read_to_string(pod_dir.join(namespace).join(name).join(format!("{container}.pid")))
        .ok()
        .and_then(|text| text.trim().parse::<u32>().ok())
        .is_some_and(|pid| pid > 0 && process_alive(pid))
}

/// A live process whose executable has the same file name as `bin`, e.g. a
/// control-plane component the OS supervisor (pertiskd, systemd) already runs.
/// Without this the kubelet starts a second copy from the static-pod manifest.
fn running_binary_pid(bin: &str) -> Option<u32> {
    let want = Path::new(bin).file_name()?;
    for entry in fs::read_dir("/proc").ok()?.flatten() {
        let Some(pid) = entry.file_name().to_str().and_then(|s| s.parse::<u32>().ok()) else {
            continue;
        };
        if pid == std::process::id() {
            continue;
        }
        if fs::read_link(entry.path().join("exe"))
            .ok()
            .is_some_and(|exe| exe.file_name() == Some(want))
        {
            return Some(pid);
        }
    }
    None
}

fn launch(
    pod_dir: &Path,
    namespace: &str,
    name: &str,
    container: &str,
    argv: &[String],
    rootfs: Option<&Path>,
    restart: &str,
    host_network: bool,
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
    let spawned = if host_network {
        spawn_on_host_network(&dir, argv, rootfs, log, stderr)
    } else {
        spawn_off_host_network(&dir, argv, rootfs, log, stderr)
    };
    match spawned {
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

fn spawn_on_host_network(
    dir: &Path,
    argv: &[String],
    rootfs: Option<&Path>,
    stdout: fs::File,
    stderr: fs::File,
) -> Result<std::process::Child, std::io::Error> {
    let rewritten = match rootfs {
        Some(rootfs) if !cfg!(target_os = "linux") => Some(place_on_rootfs(rootfs, argv)),
        _ => None,
    };
    let argv = rewritten.as_deref().unwrap_or(argv);
    Command::new(&argv[0])
        .args(&argv[1..])
        .current_dir(rootfs.unwrap_or(dir))
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .spawn()
}

/// True when this pod is already owned by a host process (static manifests /
/// mirror pods). The CRI hook must not create sandboxes for these — that
/// remounts cgroup2 under conflicting SELinux labels and tries to pull
/// official kube images.
///
/// Do NOT treat ordinary hostNetwork workloads (Grafana, etc.) as managed
/// just because a listen port is listed — that returned `NoRuntime` and the
/// kubelet still marked the pod Running with no container.
///
/// Only the control-plane components the node supervises natively count;
/// other static pods (kube-vip) run through CRI like any workload.
pub(crate) fn host_process_managed(pod: &Value) -> bool {
    is_static_pod(pod)
        && pod["spec"]["containers"]
            .as_array()
            .and_then(|c| c.first())
            .is_some_and(|c| {
                let name = c["name"].as_str().unwrap_or("");
                let image = c["image"].as_str().unwrap_or("");
                let base = image.rsplit('/').next().unwrap_or("");
                let base = base.split([':', '@']).next().unwrap_or("");
                HOST_COMPONENTS.contains(&name) || HOST_COMPONENTS.contains(&base)
            })
}

pub(crate) const HOST_COMPONENTS: &[&str] = &[
    "etcd",
    "kube-apiserver",
    "kube-controller-manager",
    "kube-scheduler",
];

/// Static (manifest file) pod or its API mirror.
pub(crate) fn is_static_pod(pod: &Value) -> bool {
    let ann = &pod["metadata"]["annotations"];
    ann["kubernetes.io/config.source"].as_str() == Some("file")
        || ann["kubernetes.io/config.mirror"].is_string()
}

fn occupied_listen_addrs(container: &Value) -> Vec<std::net::SocketAddr> {
    listen_addrs(container)
        .into_iter()
        .filter(|addr| port_in_use(*addr))
        .collect()
}

fn port_in_use(addr: std::net::SocketAddr) -> bool {
    let probe = if addr.ip().is_unspecified() {
        std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), addr.port())
    } else {
        addr
    };
    std::net::TcpStream::connect_timeout(&probe, std::time::Duration::from_millis(50)).is_ok()
}

fn listen_addrs(container: &Value) -> Vec<std::net::SocketAddr> {
    let mut argv = string_list(&container["command"]);
    argv.extend(string_list(&container["args"]));
    if argv.is_empty() {
        return Vec::new();
    }
    let binary = argv[0].rsplit(['/', '\\']).next().unwrap_or("");
    let mut bind = "127.0.0.1".to_string();
    let mut ports = Vec::new();
    let mut urls = Vec::new();
    let mut saw_port = false;
    let mut index = 1;
    while index < argv.len() {
        if let Some(value) = flag_value(&argv, &mut index, "--bind-address") {
            bind = match value.as_str() {
                "0.0.0.0" | "::" | "" => "127.0.0.1".to_string(),
                other => other.to_string(),
            };
        } else if let Some(value) = flag_value(&argv, &mut index, "--secure-port") {
            saw_port = true;
            if let Ok(port) = value.parse::<u16>() {
                if port > 0 {
                    ports.push(port);
                }
            }
        } else if let Some(value) = flag_value(&argv, &mut index, "--listen-client-urls") {
            push_listen_urls(&mut urls, &value);
        } else if let Some(value) = flag_value(&argv, &mut index, "--listen-peer-urls") {
            push_listen_urls(&mut urls, &value);
        }
        index += 1;
    }
    if ports.is_empty() && !saw_port && urls.is_empty() {
        if let Some(port) = default_secure_port(binary) {
            ports.push(port);
        }
    }
    let mut addrs = urls;
    for port in ports {
        if let Some(addr) = parse_host_port(&format!("{bind}:{port}")) {
            addrs.push(addr);
        }
    }
    addrs.sort();
    addrs.dedup();
    addrs
}

fn push_listen_urls(urls: &mut Vec<std::net::SocketAddr>, value: &str) {
    for url in value.split(',') {
        if let Some(addr) = parse_url_addr(url.trim()) {
            urls.push(addr);
        }
    }
}

fn default_secure_port(binary: &str) -> Option<u16> {
    match binary {
        "kube-apiserver" => Some(6443),
        "kube-controller-manager" => Some(10257),
        "kube-scheduler" => Some(10259),
        _ => None,
    }
}

fn flag_value(args: &[String], index: &mut usize, name: &str) -> Option<String> {
    let arg = args.get(*index)?;
    if let Some(value) = arg.strip_prefix(&format!("{name}=")) {
        return Some(value.to_string());
    }
    if arg == name {
        let value = args.get(*index + 1)?.clone();
        *index += 1;
        return Some(value);
    }
    None
}

fn parse_url_addr(url: &str) -> Option<std::net::SocketAddr> {
    let rest = url.split("://").nth(1).unwrap_or(url);
    parse_host_port(rest)
}

fn parse_host_port(text: &str) -> Option<std::net::SocketAddr> {
    let text = text.split('/').next()?.trim();
    if let Ok(addr) = text.parse::<std::net::SocketAddr>() {
        return Some(localhost_if_unspecified(addr));
    }
    let (host, port) = text.rsplit_once(':')?;
    let port: u16 = port.parse().ok()?;
    let host = host.trim_matches(|c| c == '[' || c == ']');
    let ip = match host {
        "localhost" | "" | "0.0.0.0" | "::" => std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        other => other.parse().ok()?,
    };
    Some(std::net::SocketAddr::new(ip, port))
}

fn localhost_if_unspecified(addr: std::net::SocketAddr) -> std::net::SocketAddr {
    if addr.ip().is_unspecified() {
        std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), addr.port())
    } else {
        addr
    }
}

fn spawn_off_host_network(
    dir: &Path,
    argv: &[String],
    rootfs: Option<&Path>,
    stdout: fs::File,
    stderr: fs::File,
) -> Result<std::process::Child, std::io::Error> {
    let rewritten = match rootfs {
        Some(rootfs) if !cfg!(target_os = "linux") => Some(place_on_rootfs(rootfs, argv)),
        _ => None,
    };
    let argv = rewritten.as_deref().unwrap_or(argv);
    let mut command = isolated_command(argv, rootfs)?;
    let cwd = if cfg!(target_os = "linux") {
        dir
    } else {
        rootfs.unwrap_or(dir)
    };
    command
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .spawn()
}

fn place_on_rootfs(rootfs: &Path, argv: &[String]) -> Vec<String> {
    argv.iter()
        .map(|arg| {
            let relative = arg.strip_prefix('/').unwrap_or(arg);
            if relative.is_empty() {
                return arg.clone();
            }
            let host = rootfs.join(relative);
            if host.is_file() {
                host.display().to_string()
            } else {
                arg.clone()
            }
        })
        .collect()
}

fn isolated_command(argv: &[String], rootfs: Option<&Path>) -> Result<Command, std::io::Error> {
    #[cfg(target_os = "macos")]
    {
        let mut command = Command::new("/usr/bin/sandbox-exec");
        let _ = rootfs;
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
        // With an image, it chroots into the unpacked root first.
        let mut command = Command::new("unshare");
        if let Some(rootfs) = rootfs {
            command
                .args(["--user", "--net", "--map-root-user", "--", "/bin/sh", "-c"])
                .arg("ip link set lo up 2>/dev/null || true; root=$1; shift; cd \"$root\" || exit 1; if [ -x /usr/sbin/chroot ]; then exec /usr/sbin/chroot \"$root\" \"$@\"; else exec chroot \"$root\" \"$@\"; fi")
                .arg("pod")
                .arg(rootfs)
                .args(argv);
        } else {
            command
                .args(["--user", "--net", "--map-root-user", "--", "/bin/sh", "-c"])
                .arg("ip link set lo up 2>/dev/null || true; exec \"$@\"")
                .arg("pod")
                .args(argv);
        }
        return Ok(command);
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (argv, rootfs);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "pod network isolation is implemented for linux and macos",
        ))
    }
}

#[cfg(target_os = "macos")]
const MACOS_OFF_HOST_NETWORK: &str = "(version 1)\n(allow default)\n(deny network*)\n";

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
        let mut child = spawn_off_host_network(&dir, &argv, None, log, stderr).unwrap();
        let _ = child.wait();
        let text = fs::read_to_string(&log_path).unwrap();
        assert!(
            text.contains("blocked") && !text.contains("open"),
            "host listener on {port} was reachable from the pod process: {text}"
        );
        drop(listener);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn image_only_pod_runs_the_entrypoint_from_its_rootfs() {
        let script = b"#!/bin/sh\necho from-image\n";
        let layer = tar_file("hello", 0o755, script);
        let config = br#"{"architecture":"arm64","os":"linux","config":{"Entrypoint":["/hello"]}}"#;
        let layer_digest = crate::images::sha256_hex(&layer);
        let config_digest = crate::images::sha256_hex(config);
        let manifest = format!(
            "{{\"schemaVersion\":2,\"config\":{{\"digest\":\"sha256:{config_digest}\",\"size\":{}}},\"layers\":[{{\"digest\":\"sha256:{layer_digest}\",\"size\":{}}}]}}",
            config.len(),
            layer.len()
        );
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let routes = std::collections::HashMap::from([
            (format!("/v2/hello/manifests/v1"), manifest.into_bytes()),
            (format!("/v2/hello/blobs/sha256:{config_digest}"), config.to_vec()),
            (format!("/v2/hello/blobs/sha256:{layer_digest}"), layer),
        ]);
        std::thread::spawn(move || {
            for _ in 0..3 {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                stream.set_read_timeout(Some(std::time::Duration::from_secs(2))).ok();
                let Some(path) = request_path(&mut stream) else {
                    continue;
                };
                let body = routes.get(&path).cloned().unwrap_or_default();
                let status = if routes.contains_key(&path) { "200 OK" } else { "404 Not Found" };
                let header = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(header.as_bytes());
                let _ = stream.write_all(&body);
            }
        });

        let pod_dir = std::env::temp_dir().join(format!(
            "k8s-image-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&pod_dir).unwrap();
        let image = format!("127.0.0.1:{port}/hello:v1");
        let container = serde_json::json!({"name": "hello", "image": image});
        let started = start_container(&pod_dir, "default", "hello", "hello", &container, "Never", false).unwrap();
        assert!(started, "image was not started");
        let log_path = pod_dir.join("default").join("hello").join("log");
        let mut text = String::new();
        for _ in 0..40 {
            text = fs::read_to_string(&log_path).unwrap_or_default();
            if text.contains("from-image") {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        let rootfs = image_cache(&pod_dir)
            .join(format!("127.0.0.1_{port}_hello_v1"))
            .join("rootfs")
            .join("hello");
        let stored = fs::read_to_string(&rootfs).unwrap_or_default();
        assert!(
            stored.contains("echo from-image"),
            "rootfs script missing at {}: {stored}",
            rootfs.display()
        );
        assert!(
            text.contains("from-image"),
            "entrypoint output was {text}"
        );
        let _ = fs::remove_dir_all(&pod_dir);
        let _ = fs::remove_dir_all(image_cache(&pod_dir));
    }

    #[test]
    fn control_plane_ports_come_from_flags_and_defaults() {
        let apiserver = serde_json::json!({
            "command": ["kube-apiserver", "--secure-port=6443"]
        });
        assert_eq!(
            listen_addrs(&apiserver),
            vec!["127.0.0.1:6443".parse().unwrap()]
        );
        let etcd = serde_json::json!({
            "command": [
                "etcd",
                "--listen-client-urls=https://127.0.0.1:2379",
                "--listen-peer-urls=https://127.0.0.1:2380"
            ]
        });
        assert_eq!(
            listen_addrs(&etcd),
            vec![
                "127.0.0.1:2379".parse().unwrap(),
                "127.0.0.1:2380".parse().unwrap()
            ]
        );
        let manager = serde_json::json!({
            "command": ["kube-controller-manager", "--bind-address=127.0.0.1"]
        });
        assert_eq!(
            listen_addrs(&manager),
            vec!["127.0.0.1:10257".parse().unwrap()]
        );
        let scheduler = serde_json::json!({
            "command": ["kube-scheduler", "--bind-address=127.0.0.1"]
        });
        assert_eq!(
            listen_addrs(&scheduler),
            vec!["127.0.0.1:10259".parse().unwrap()]
        );
    }

    #[test]
    fn static_host_network_pod_is_host_process_managed() {
        let pod = serde_json::json!({
            "metadata": {
                "annotations": {
                    "kubernetes.io/config.source": "file",
                    "kubernetes.io/config.mirror": "static"
                }
            },
            "spec": {
                "hostNetwork": true,
                "containers": [{"name": "kube-apiserver", "image": "registry.k8s.io/kube-apiserver:v1.38.0"}]
            }
        });
        assert!(host_process_managed(&pod));
        let workload = serde_json::json!({
            "metadata": {"annotations": {}},
            "spec": {
                "hostNetwork": false,
                "containers": [{"name": "app", "image": "nginx"}]
            }
        });
        assert!(!host_process_managed(&workload));
        let kube_vip = serde_json::json!({
            "metadata": {"annotations": {"kubernetes.io/config.source": "file"}},
            "spec": {
                "hostNetwork": true,
                "containers": [{"name": "kube-vip", "image": "ghcr.io/kube-vip/kube-vip:v0.8.9"}]
            }
        });
        assert!(is_static_pod(&kube_vip));
        assert!(!host_process_managed(&kube_vip));
    }

    #[test]
    fn host_network_pod_skips_a_bound_port_and_runs_when_the_port_is_free() {
        let bound = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let bound_port = bound.local_addr().unwrap().port();
        let reachable = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let reachable_port = reachable.local_addr().unwrap().port();
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let free_port = free.local_addr().unwrap().port();
        drop(free);

        let pod_dir = std::env::temp_dir().join(format!(
            "k8s-hostnet-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&pod_dir).unwrap();
        let skipped = serde_json::json!({
            "name": "kube-apiserver",
            "command": ["/bin/bash", "-c", "echo started", format!("--secure-port={bound_port}")]
        });
        let started = start_container(
            &pod_dir,
            "kube-system",
            "kube-apiserver",
            "kube-apiserver",
            &skipped,
            "Never",
            true,
        )
        .unwrap();
        assert!(!started);
        let skip_log = fs::read_to_string(
            pod_dir
                .join("kube-system")
                .join("kube-apiserver")
                .join("log"),
        )
        .unwrap();
        assert!(
            skip_log.contains(&format!("127.0.0.1:{bound_port} is already bound")),
            "{skip_log}"
        );
        assert!(!skip_log.contains("started"), "{skip_log}");
        assert!(!start_container(
            &pod_dir,
            "kube-system",
            "kube-apiserver",
            "kube-apiserver",
            &skipped,
            "Never",
            true,
        )
        .unwrap());
        let again = fs::read_to_string(
            pod_dir
                .join("kube-system")
                .join("kube-apiserver")
                .join("log"),
        )
        .unwrap();
        assert_eq!(again.matches("is already bound").count(), 1, "{again}");
        assert!(!pod_dir
            .join("kube-system")
            .join("kube-apiserver")
            .join("kube-apiserver.pid")
            .exists());

        let script = format!(
            "if echo >/dev/tcp/127.0.0.1/{reachable_port}; then echo open; else echo blocked; fi"
        );
        let running = serde_json::json!({
            "name": "etcd",
            "command": ["/bin/bash", "-c", script, format!("--secure-port={free_port}")]
        });
        assert!(start_container(
            &pod_dir,
            "kube-system",
            "etcd",
            "etcd",
            &running,
            "Never",
            true
        )
        .unwrap());
        let log_path = pod_dir.join("kube-system").join("etcd").join("log");
        let mut text = String::new();
        for _ in 0..40 {
            text = fs::read_to_string(&log_path).unwrap_or_default();
            if text.contains("open") || text.contains("blocked") {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        assert!(
            text.contains("open") && !text.contains("blocked"),
            "host-network pod could not reach 127.0.0.1:{reachable_port}: {text}"
        );
        drop(bound);
        drop(reachable);
        let _ = fs::remove_dir_all(&pod_dir);
    }

    fn tar_file(name: &str, mode: u32, content: &[u8]) -> Vec<u8> {
        let mut header = [0u8; 512];
        header[..name.len()].copy_from_slice(name.as_bytes());
        write_octal(&mut header[100..108], mode as u64);
        write_octal(&mut header[124..136], content.len() as u64);
        header[156] = b'0';
        header[257..262].copy_from_slice(b"ustar");
        let mut out = header.to_vec();
        out.extend_from_slice(content);
        let pad = (512 - (content.len() % 512)) % 512;
        out.extend(std::iter::repeat(0).take(pad));
        out
    }

    fn write_octal(slot: &mut [u8], value: u64) {
        let text = format!("{:0width$o}", value, width = slot.len() - 1);
        slot[..text.len()].copy_from_slice(text.as_bytes());
    }

    fn request_path(stream: &mut std::net::TcpStream) -> Option<String> {
        use std::io::Read;
        let mut buf = Vec::new();
        let mut tmp = [0u8; 1024];
        while !buf.windows(4).any(|window| window == b"\r\n\r\n") {
            let n = stream.read(&mut tmp).ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
            if buf.len() > 65536 {
                return None;
            }
        }
        let text = String::from_utf8_lossy(&buf);
        let line = text.lines().next()?;
        line.split_whitespace().nth(1).map(str::to_string)
    }
}
