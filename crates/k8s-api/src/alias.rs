//! ClusterIP aliases on the loopback interface, used only when kube-proxy runs
//! with `--cluster-ip-alias`. Adding an address needs root.
//!
//! The addresses this process has added are recorded in `kube-proxy-aliases`
//! under the root directory. A later sync removes any recorded address it no
//! longer wants, so a crash does not leave stale aliases behind for long.

use std::collections::BTreeSet;
use std::net::Ipv4Addr;
use std::path::Path;
use std::process::Command;

use crate::ApiError;

const STATE_FILE: &str = "kube-proxy-aliases";

/// Make `wanted` the set of loopback aliases. Returns the first failure, if any.
pub fn sync(root: &Path, wanted: &BTreeSet<Ipv4Addr>) -> Result<(), ApiError> {
    std::fs::create_dir_all(root).map_err(|err| ApiError::message(format!("create {}: {err}", root.display())))?;
    sync_with(root, wanted, run)
}

/// Remove every alias recorded by an earlier sync. Used when kube-proxy stops.
pub fn remove_all(root: &Path) {
    let path = root.join(STATE_FILE);
    for ip in read_state(&path) {
        let _ = run(&remove_command(ip));
    }
    let _ = std::fs::remove_file(&path);
}

fn sync_with(
    root: &Path,
    wanted: &BTreeSet<Ipv4Addr>,
    mut run: impl FnMut(&[String]) -> Result<(), String>,
) -> Result<(), ApiError> {
    let path = root.join(STATE_FILE);
    let recorded = read_state(&path);
    let mut present = BTreeSet::new();
    let mut failure = None;
    for ip in wanted {
        // Always try the add. After a reboot the state file can name an alias that is gone.
        match run(&add_command(*ip)) {
            Ok(()) => {
                present.insert(*ip);
            }
            Err(err) if err.contains("File exists") => {
                present.insert(*ip);
            }
            Err(err) => {
                failure.get_or_insert(format!("add {ip} to the loopback interface: {err}"));
            }
        }
    }
    for ip in recorded.difference(wanted) {
        let _ = run(&remove_command(*ip));
    }
    write_state(&path, &present)?;
    match failure {
        Some(message) => Err(ApiError::message(format!(
            "{message}; kube-proxy needs root to add ClusterIPs to the loopback interface"
        ))),
        None => Ok(()),
    }
}

fn read_state(path: &Path) -> BTreeSet<Ipv4Addr> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| line.trim().parse().ok())
        .collect()
}

fn write_state(path: &Path, present: &BTreeSet<Ipv4Addr>) -> Result<(), ApiError> {
    let text: String = present.iter().map(|ip| format!("{ip}\n")).collect();
    std::fs::write(path, text).map_err(|err| ApiError::message(format!("write {}: {err}", path.display())))
}

#[cfg(target_os = "macos")]
fn add_command(ip: Ipv4Addr) -> Vec<String> {
    ["ifconfig", "lo0", "alias", &ip.to_string(), "255.255.255.255"]
        .map(String::from)
        .to_vec()
}

#[cfg(target_os = "macos")]
fn remove_command(ip: Ipv4Addr) -> Vec<String> {
    ["ifconfig", "lo0", "-alias", &ip.to_string()]
        .map(String::from)
        .to_vec()
}

#[cfg(not(target_os = "macos"))]
fn add_command(ip: Ipv4Addr) -> Vec<String> {
    ["ip", "addr", "add", &format!("{ip}/32"), "dev", "lo"]
        .map(String::from)
        .to_vec()
}

#[cfg(not(target_os = "macos"))]
fn remove_command(ip: Ipv4Addr) -> Vec<String> {
    ["ip", "addr", "del", &format!("{ip}/32"), "dev", "lo"]
        .map(String::from)
        .to_vec()
}

fn run(args: &[String]) -> Result<(), String> {
    let output = Command::new(&args[0])
        .args(&args[1..])
        .output()
        .map_err(|err| format!("{}: {err}", args[0]))?;
    if output.status.success() {
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    if !stderr.is_empty() {
        return Err(stderr);
    }
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if !stdout.is_empty() {
        return Err(stdout);
    }
    Err(format!("exit status {}", output.status))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_root(name: &str) -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!("k8s-alias-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        root
    }

    fn ips(list: &[&str]) -> BTreeSet<Ipv4Addr> {
        list.iter().map(|ip| ip.parse().unwrap()).collect()
    }

    #[test]
    fn adds_wanted_addresses_and_removes_recorded_ones() {
        let root = temp_root("sync");
        std::fs::write(root.join(STATE_FILE), "10.96.0.9\n10.96.0.10\n").unwrap();
        let mut commands = Vec::new();
        sync_with(&root, &ips(&["10.96.0.10", "10.96.0.20"]), |args| {
            commands.push(args.join(" "));
            Ok(())
        })
        .unwrap();
        let joined = commands.join("\n");
        assert!(joined.contains("10.96.0.20"), "{joined}");
        assert!(joined.contains("10.96.0.10"), "{joined}");
        assert!(joined.contains("10.96.0.9"), "{joined}");
        let state = std::fs::read_to_string(root.join(STATE_FILE)).unwrap();
        assert_eq!(read_state(&root.join(STATE_FILE)), ips(&["10.96.0.10", "10.96.0.20"]), "{state}");
    }

    #[test]
    fn a_failed_add_is_reported_and_not_recorded() {
        let root = temp_root("fail");
        let result = sync_with(&root, &ips(&["10.96.0.10"]), |_| {
            Err("ifconfig: Operation not permitted".into())
        });
        let text = result.unwrap_err().to_string();
        assert!(text.contains("10.96.0.10"), "{text}");
        assert!(text.contains("needs root"), "{text}");
        assert!(read_state(&root.join(STATE_FILE)).is_empty());
    }

    #[test]
    fn an_alias_that_already_exists_counts_as_present() {
        let root = temp_root("exists");
        sync_with(&root, &ips(&["10.96.0.10"]), |_| {
            Err("RTNETLINK answers: File exists".into())
        })
        .unwrap();
        assert_eq!(read_state(&root.join(STATE_FILE)), ips(&["10.96.0.10"]));
    }

    #[test]
    fn read_write_state_round_trip() {
        let root = temp_root("state");
        let path = root.join(STATE_FILE);
        let wanted = ips(&["10.96.0.1", "10.96.0.2"]);
        write_state(&path, &wanted).unwrap();
        assert_eq!(read_state(&path), wanted);
        assert!(read_state(&root.join("missing")).is_empty());
    }

    #[test]
    fn add_remove_command_argv_shape() {
        let ip: Ipv4Addr = "10.96.0.10".parse().unwrap();
        let add = add_command(ip);
        let remove = remove_command(ip);
        #[cfg(target_os = "macos")]
        {
            assert_eq!(
                add.iter().map(String::as_str).collect::<Vec<_>>(),
                ["ifconfig", "lo0", "alias", "10.96.0.10", "255.255.255.255"]
            );
            assert_eq!(
                remove.iter().map(String::as_str).collect::<Vec<_>>(),
                ["ifconfig", "lo0", "-alias", "10.96.0.10"]
            );
        }
        #[cfg(not(target_os = "macos"))]
        {
            assert_eq!(
                add.iter().map(String::as_str).collect::<Vec<_>>(),
                ["ip", "addr", "add", "10.96.0.10/32", "dev", "lo"]
            );
            assert_eq!(
                remove.iter().map(String::as_str).collect::<Vec<_>>(),
                ["ip", "addr", "del", "10.96.0.10/32", "dev", "lo"]
            );
        }
    }
}
