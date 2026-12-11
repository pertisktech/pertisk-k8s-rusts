use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::time::Duration;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "kubectl", about = "Talk to the native HTTP/3 Kubernetes API")]
struct Cli {
    /// kubeconfig path. Defaults to $KUBECONFIG, then ~/.kube/config, then kubernetes/admin.conf.
    #[arg(long)]
    kubeconfig: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print the kubectl and API release versions.
    Version,
    /// List or describe objects.
    Get {
        resource: String,
        name: Option<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        /// List namespaced objects in every namespace.
        #[arg(short = 'A', long)]
        all_namespaces: bool,
        /// Watch for changes over an HTTP/3 watch stream.
        #[arg(short = 'w', long)]
        watch: bool,
        #[arg(short = 'o', long)]
        output: Option<String>,
    },
    /// Create or replace an object from a YAML file or HTTP/HTTPS URL.
    Apply {
        #[arg(short = 'f', long)]
        filename: PathBuf,
    },
    /// Patch a resource using JSON Patch, merge patch, or strategic merge patch.
    Patch {
        resource: String,
        name: String,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(long = "type", default_value = "strategic")]
        patch_type: String,
        #[arg(short = 'p', long = "patch")]
        patch: String,
    },
    /// Delete an object by resource/name or from a YAML file.
    Delete {
        resource: Option<String>,
        name: Option<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(short = 'f', long)]
        filename: Option<PathBuf>,
    },
    /// Show details of a specific resource.
    Describe {
        resource: String,
        name: String,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
    },
    /// Create a namespace, configmap, or secret.
    Create {
        #[command(subcommand)]
        target: CreateCommand,
    },
    /// Print the log kubelet recorded for a pod.
    Logs {
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        pod: String,
    },
    /// Copy bytes to a port on the kubelet host that owns the pod.
    PortForward {
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        pod: String,
        /// LOCAL:REMOTE, or a single port used for both.
        ports: String,
    },
    /// Run a command in a pod via the apiserver, which proxies it to kubelet.
    Exec {
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        pod: String,
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },
}

#[derive(Subcommand)]
enum CreateCommand {
    /// Create a namespace.
    #[command(alias = "ns")]
    Namespace { name: String },
    /// Create a configmap from literal key=value pairs.
    #[command(alias = "cm")]
    Configmap {
        name: String,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(long = "from-literal")]
        from_literal: Vec<String>,
    },
    /// Create a secret from literal key=value pairs.
    Secret {
        /// Secret type (e.g. generic).
        kind: String,
        name: String,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(long = "from-literal")]
        from_literal: Vec<String>,
    },
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("--version") || args.first().map(String::as_str) == Some("-V")
    {
        println!("{}", k8s_component::version_text(k8s_component::Component::Kubectl));
        return;
    }
    let cli = Cli::parse();
    let kubeconfig = cli
        .kubeconfig
        .or_else(resolve_kubeconfig_env)
        .or_else(default_kubeconfig)
        .unwrap_or_else(|| PathBuf::from("kubernetes/admin.conf"));
    let result = match cli.command {
        Command::Version => {
            println!(
                "{}",
                k8s_component::version_text(k8s_component::Component::Kubectl)
            );
            return;
        }
        Command::Get {
            resource,
            name,
            namespace,
            all_namespaces,
            watch,
            output,
        } => {
            let namespace = if all_namespaces { "" } else { namespace.as_str() };
            if watch {
                if let Err(err) = k8s_api::watch_get(&kubeconfig, &resource, namespace, output.as_deref()) {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
                return;
            }
            k8s_api::get_with_output(&kubeconfig, &resource, namespace, name.as_deref(), output.as_deref())
        }
        Command::Apply { filename } => k8s_api::apply_file(&kubeconfig, &filename),
        Command::Patch {
            resource,
            name,
            namespace,
            patch_type,
            patch,
        } => k8s_api::patch_resource(&kubeconfig, &resource, &namespace, &name, &patch_type, &patch),
        Command::Delete {
            resource,
            name,
            namespace,
            filename,
        } => match (filename, resource, name) {
            (Some(file), _, _) => k8s_api::delete_file(&kubeconfig, &file),
            (None, Some(resource), Some(name)) => {
                k8s_api::delete(&kubeconfig, &resource, &namespace, &name)
            }
            _ => Err(k8s_api::ApiError::message(
                "delete requires either -f <file> or <resource> <name>",
            )),
        },
        Command::Describe {
            resource,
            name,
            namespace,
        } => k8s_api::describe(&kubeconfig, &resource, &namespace, &name),
        Command::Create { target } => match target {
            CreateCommand::Namespace { name } => k8s_api::create_namespace(&kubeconfig, &name),
            CreateCommand::Configmap {
                name,
                namespace,
                from_literal,
            } => parse_literals(&from_literal)
                .and_then(|pairs| k8s_api::create_configmap(&kubeconfig, &namespace, &name, &pairs)),
            CreateCommand::Secret {
                kind: _,
                name,
                namespace,
                from_literal,
            } => parse_literals(&from_literal)
                .and_then(|pairs| k8s_api::create_secret(&kubeconfig, &namespace, &name, &pairs)),
        },
        Command::Logs { namespace, pod } => {
            let client = match k8s_api::Client::from_kubeconfig_file(&kubeconfig) {
                Ok(client) => client,
                Err(err) => {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
            };
            match client.pod_logs(&namespace, &pod) {
                Ok(body) => {
                    let _ = std::io::Write::write_all(&mut std::io::stdout(), &body);
                    return;
                }
                Err(err) => {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
            }
        }
        Command::PortForward {
            namespace,
            pod,
            ports,
        } => {
            let (local, remote) = match parse_forward(&ports) {
                Ok(ports) => ports,
                Err(err) => {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
            };
            if let Err(err) = listen_forward(&kubeconfig, &namespace, &pod, local, remote) {
                eprintln!("kubectl: {err}");
                std::process::exit(1);
            }
            return;
        }
        Command::Exec {
            namespace,
            pod,
            command,
        } => {
            let client = match k8s_api::Client::from_kubeconfig_file(&kubeconfig) {
                Ok(client) => client,
                Err(err) => {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
            };
            match client.exec_pod(&namespace, &pod, &command, k8s_api::native_exec_protocol()) {
                Ok(output) => {
                    let _ = std::io::Write::write_all(&mut std::io::stdout(), &output.stdout);
                    let _ = std::io::Write::write_all(&mut std::io::stderr(), &output.stderr);
                    if !output.message.is_empty() {
                        eprintln!("{}", output.message);
                    }
                    std::process::exit(output.code.into());
                }
                Err(err) => {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
            }
        }
    };
    match result {
        Ok(text) => println!("{text}"),
        Err(err) => {
            eprintln!("kubectl: {err}");
            std::process::exit(1);
        }
    }
}

fn parse_literals(items: &[String]) -> Result<Vec<(String, String)>, k8s_api::ApiError> {
    items
        .iter()
        .map(|item| {
            let (k, v) = item
                .split_once('=')
                .ok_or_else(|| k8s_api::ApiError::message(format!("invalid --from-literal {item}; expected key=value")))?;
            Ok((k.to_string(), v.to_string()))
        })
        .collect()
}

fn parse_forward(spec: &str) -> Result<(u16, u16), String> {
    if let Some((local, remote)) = spec.split_once(':') {
        Ok((
            local.parse().map_err(|err: std::num::ParseIntError| format!("local port: {err}"))?,
            remote.parse().map_err(|err: std::num::ParseIntError| format!("remote port: {err}"))?,
        ))
    } else {
        let port = spec
            .parse()
            .map_err(|err: std::num::ParseIntError| format!("port: {err}"))?;
        Ok((port, port))
    }
}

fn listen_forward(
    kubeconfig: &std::path::Path,
    namespace: &str,
    pod: &str,
    local: u16,
    remote: u16,
) -> Result<(), String> {
    let listener = TcpListener::bind(("127.0.0.1", local)).map_err(|err| err.to_string())?;
    let addr = listener.local_addr().map_err(|err| err.to_string())?;
    eprintln!("Forwarding from {addr} -> 127.0.0.1:{remote}");
    let client = k8s_api::Client::from_kubeconfig_file(kubeconfig).map_err(|err| err.to_string())?;
    for incoming in listener.incoming() {
        let mut socket = incoming.map_err(|err| err.to_string())?;
        let _ = socket.set_read_timeout(Some(Duration::from_secs(2)));
        let mut payload = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            match socket.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => payload.extend_from_slice(&buf[..n]),
                Err(err)
                    if err.kind() == std::io::ErrorKind::TimedOut
                        || err.kind() == std::io::ErrorKind::WouldBlock =>
                {
                    break;
                }
                Err(err) => return Err(err.to_string()),
            }
            if payload.len() > 1024 * 1024 {
                break;
            }
        }
        let response = client
            .port_forward(namespace, pod, remote, &payload)
            .map_err(|err| err.to_string())?;
        socket.write_all(&response).map_err(|err| err.to_string())?;
    }
    Ok(())
}

/// Default kubeconfig when neither `--kubeconfig` nor `$KUBECONFIG` is set:
/// `~/.kube/config` if present, otherwise nothing (caller falls back to the kubeadm path).
fn default_kubeconfig() -> Option<PathBuf> {
    let home = std::env::var_os("HOME").filter(|v| !v.is_empty())?;
    let path = PathBuf::from(home).join(".kube").join("config");
    path.exists().then_some(path)
}

fn resolve_kubeconfig_env() -> Option<PathBuf> {
    let raw = std::env::var_os("KUBECONFIG")?;
    let existing: Vec<PathBuf> = std::env::split_paths(&raw)
        .filter(|p| !p.as_os_str().is_empty() && p.exists())
        .collect();
    existing
        .iter()
        .find(|p| {
            std::fs::read_to_string(p)
                .map(|s| s.contains("clusters:"))
                .unwrap_or(false)
        })
        .or_else(|| existing.first())
        .cloned()
}
