use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::time::Duration;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "kubectl", about = "Talk to the native HTTP/3 Kubernetes API")]
struct Cli {
    /// kubeconfig path. Defaults to $KUBECONFIG, then ~/.kube/config, then kubernetes/admin.conf.
    #[arg(long, global = true)]
    kubeconfig: Option<PathBuf>,
    /// The name of the kubeconfig context to use.
    /// Global so IDE/tooling forms like `kubectl exec --context NAME ...` parse.
    #[arg(long, global = true)]
    context: Option<String>,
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
    /// Display CPU and memory usage for nodes or pods.
    Top {
        resource: String,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(short = 'A', long = "all-namespaces")]
        all_namespaces: bool,
    },
    /// Scale a Deployment or StatefulSet.
    Scale {
        resource: String,
        name: String,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(long)]
        replicas: u64,
    },
    /// Manage rollout of a workload (restart, status).
    Rollout {
        #[command(subcommand)]
        action: RolloutCommand,
    },
    /// Update labels on a resource.
    Label {
        resource: String,
        name: String,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(required = true)]
        labels: Vec<String>,
    },
    /// Update annotations on a resource.
    Annotate {
        resource: String,
        name: String,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(required = true)]
        annotations: Vec<String>,
    },
    /// Create and run a particular image in a pod.
    Run {
        name: String,
        #[arg(long)]
        image: String,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(long)]
        port: Option<u16>,
    },
    /// Expose a resource as a new Kubernetes Service.
    Expose {
        resource: String,
        name: String,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(long)]
        port: u16,
        #[arg(long = "target-port")]
        target_port: Option<u16>,
        #[arg(long = "type", default_value = "ClusterIP")]
        svc_type: String,
    },
    /// Mark node as unschedulable.
    Cordon { node: String },
    /// Mark node as schedulable.
    Uncordon { node: String },
    /// Display cluster control-plane info.
    ClusterInfo,
    /// Print supported API resources on the server.
    ApiResources,
    /// Print supported API versions on the server.
    ApiVersions,
    /// Inspect kubeconfig (view, current-context, get-contexts).
    Config { action: String },
    /// Inspect authentication (whoami).
    Auth { action: String },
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
        /// Container name. Defaults to the only container, or the first container when unset.
        #[arg(short = 'c', long)]
        container: Option<String>,
        /// Pass stdin to the container (accepted for kubectl compatibility).
        #[arg(short = 'i', long = "stdin", default_value_t = false)]
        stdin: bool,
        /// Allocate a TTY (accepted for kubectl compatibility).
        #[arg(short = 't', long = "tty", default_value_t = false)]
        tty: bool,
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },
    /// Create an ephemeral debug pod on a node (`node/NAME`) and optionally attach.
    Debug {
        /// Target, e.g. `node/k8s-rust-master`.
        target: String,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(long, default_value = "busybox")]
        image: String,
        /// Debugging profile: `legacy`, `general`, `netadmin`, or `sysadmin`.
        #[arg(long, default_value = "legacy")]
        profile: String,
        #[arg(short = 'i', long = "stdin", default_value_t = false)]
        stdin: bool,
        #[arg(short = 't', long = "tty", default_value_t = false)]
        tty: bool,
        /// Quiet: skip the "Creating debugging pod …" banner (IDE/tooling).
        #[arg(short = 'q', long = "quiet", default_value_t = false)]
        quiet: bool,
        /// Attach and run the command after the pod is Ready (default true).
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        attach: bool,
        /// Delete the debug pod when the session ends (default true).
        #[arg(long = "rm", default_value_t = true, action = clap::ArgAction::Set)]
        rm: bool,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },
}

#[derive(Subcommand)]
enum RolloutCommand {
    Restart {
        resource: String,
        name: Option<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
    },
    Status {
        resource: String,
        name: Option<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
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
    // Upstream kubectl accepts globals anywhere; clap only sees them before the
    // subcommand unless marked global. Hoist common IDE forms like
    // `kubectl -n kube-system exec ...` so -n is not rejected as an unknown top-level flag.
    let args = hoist_global_flags(args);
    let cli = Cli::parse_from(std::iter::once(String::from("kubectl")).chain(args));
    let kubeconfig = cli
        .kubeconfig
        .or_else(resolve_kubeconfig_env)
        .or_else(default_kubeconfig)
        .unwrap_or_else(|| PathBuf::from("kubernetes/admin.conf"));
    let kubeconfig = match apply_context_override(&kubeconfig, cli.context.as_deref()) {
        Ok(path) => path,
        Err(err) => {
            eprintln!("kubectl: {err}");
            std::process::exit(1);
        }
    };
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
        Command::Top {
            resource,
            namespace,
            all_namespaces,
        } => {
            let ns = if all_namespaces { None } else { Some(namespace.as_str()) };
            k8s_api::top(&kubeconfig, &resource, ns)
        }
        Command::Scale {
            resource,
            name,
            namespace,
            replicas,
        } => k8s_api::scale(&kubeconfig, &resource, &namespace, &name, replicas),
        Command::Rollout { action } => match action {
            RolloutCommand::Restart {
                resource,
                name,
                namespace,
            } => match name.or_else(|| resource.split_once('/').map(|(_, n)| n.to_string())) {
                Some(nm) => {
                    let res = resource.split('/').next().unwrap_or(&resource);
                    k8s_api::rollout_restart(&kubeconfig, res, &namespace, &nm)
                }
                None => Err(k8s_api::ApiError::message(
                    "expected <resource>/<name> or <resource> <name>",
                )),
            },
            RolloutCommand::Status {
                resource,
                name,
                namespace,
            } => match name.or_else(|| resource.split_once('/').map(|(_, n)| n.to_string())) {
                Some(nm) => {
                    let res = resource.split('/').next().unwrap_or(&resource);
                    k8s_api::rollout_status(&kubeconfig, res, &namespace, &nm)
                }
                None => Err(k8s_api::ApiError::message(
                    "expected <resource>/<name> or <resource> <name>",
                )),
            },
        },
        Command::Label {
            resource,
            name,
            namespace,
            labels,
        } => k8s_api::label_or_annotate(&kubeconfig, &resource, &namespace, &name, "labels", &labels),
        Command::Annotate {
            resource,
            name,
            namespace,
            annotations,
        } => k8s_api::label_or_annotate(
            &kubeconfig,
            &resource,
            &namespace,
            &name,
            "annotations",
            &annotations,
        ),
        Command::Run {
            name,
            image,
            namespace,
            port,
        } => k8s_api::run_pod(&kubeconfig, &namespace, &name, &image, port),
        Command::Expose {
            resource,
            name,
            namespace,
            port,
            target_port,
            svc_type,
        } => k8s_api::expose_resource(
            &kubeconfig,
            &resource,
            &namespace,
            &name,
            port,
            target_port,
            &svc_type,
        ),
        Command::Cordon { node } => k8s_api::cordon_node(&kubeconfig, &node, true),
        Command::Uncordon { node } => k8s_api::cordon_node(&kubeconfig, &node, false),
        Command::ClusterInfo => k8s_api::cluster_info(&kubeconfig),
        Command::ApiResources => k8s_api::api_resources(&kubeconfig),
        Command::ApiVersions => k8s_api::api_versions(&kubeconfig),
        Command::Config { action } => k8s_api::config_cmd(&kubeconfig, &action),
        Command::Auth { action } => match action.as_str() {
            "whoami" => k8s_api::auth_whoami(&kubeconfig),
            other => Err(k8s_api::ApiError::message(format!("unsupported auth subcommand: {other}"))),
        },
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
            container,
            stdin,
            tty,
            command,
        } => {
            let client = match k8s_api::Client::from_kubeconfig_file(&kubeconfig) {
                Ok(client) => client,
                Err(err) => {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
            };
            match client.exec_pod_in_container_opts(
                &namespace,
                &pod,
                container.as_deref(),
                &command,
                k8s_api::native_exec_protocol(),
                stdin || tty,
                tty,
            ) {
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
        Command::Debug {
            target,
            namespace,
            image,
            profile,
            stdin: debug_stdin,
            tty: debug_tty,
            quiet,
            attach,
            rm,
            command,
        } => {
            let Some(node) = target.strip_prefix("node/") else {
                eprintln!(
                    "kubectl: debug currently supports node/NAME only (got {target})"
                );
                std::process::exit(1);
            };
            if node.is_empty() {
                eprintln!("kubectl: debug node/NAME requires a node name");
                std::process::exit(1);
            }
            let pod_name = match k8s_api::debug_node_pod(
                &kubeconfig,
                &namespace,
                node,
                &image,
                &profile,
            ) {
                Ok(name) => name,
                Err(err) => {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
            };
            if !quiet {
                eprintln!(
                    "Creating debugging pod {pod_name} with container debugger on node {node}."
                );
            }
            if !attach {
                println!("{pod_name}");
                return;
            }
            let command = if command.is_empty() {
                vec!["sh".into()]
            } else {
                command
            };
            let client = match k8s_api::Client::from_kubeconfig_file(&kubeconfig) {
                Ok(client) => client,
                Err(err) => {
                    eprintln!("kubectl: {err}");
                    if rm {
                        let _ = k8s_api::delete(&kubeconfig, "pod", &namespace, &pod_name);
                    }
                    std::process::exit(1);
                }
            };
            let exec_result = client.exec_pod_in_container_opts(
                &namespace,
                &pod_name,
                Some("debugger"),
                &command,
                k8s_api::native_exec_protocol(),
                true,
                debug_tty || debug_stdin,
            );
            if rm {
                let _ = k8s_api::delete(&kubeconfig, "pod", &namespace, &pod_name);
            }
            match exec_result {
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

/// Move `-n` / `--namespace` that appear before the subcommand to just after it.
/// Upstream kubectl accepts `kubectl -n ns exec ...`; clap rejects unknown top-level `-n`.
fn hoist_global_flags(args: Vec<String>) -> Vec<String> {
    const COMMANDS: &[&str] = &[
        "version",
        "get",
        "top",
        "scale",
        "rollout",
        "label",
        "annotate",
        "run",
        "expose",
        "cordon",
        "uncordon",
        "cluster-info",
        "api-resources",
        "api-versions",
        "config",
        "auth",
        "apply",
        "patch",
        "delete",
        "describe",
        "create",
        "logs",
        "port-forward",
        "exec",
        "debug",
        "help",
    ];
    let Some(cmd_idx) = args.iter().position(|a| COMMANDS.contains(&a.as_str())) else {
        return args;
    };

    let mut before = Vec::new();
    let mut moved_ns = Vec::new();
    let mut i = 0;
    while i < cmd_idx {
        let arg = &args[i];
        if arg == "-n" || arg == "--namespace" {
            moved_ns.push(arg.clone());
            if i + 1 < cmd_idx && !args[i + 1].starts_with('-') {
                moved_ns.push(args[i + 1].clone());
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if let Some(value) = arg.strip_prefix("--namespace=") {
            moved_ns.push("--namespace".into());
            moved_ns.push(value.to_string());
            i += 1;
            continue;
        }
        before.push(arg.clone());
        i += 1;
    }

    let mut out = before;
    out.push(args[cmd_idx].clone());
    out.extend(moved_ns);
    out.extend(args[cmd_idx + 1..].iter().cloned());
    out
}

/// Default kubeconfig when neither `--kubeconfig` nor `$KUBECONFIG` is set:
/// `~/.kube/config` if present, otherwise nothing (caller falls back to the kubeadm path).
fn default_kubeconfig() -> Option<PathBuf> {
    let home = std::env::var_os("HOME").filter(|v| !v.is_empty())?;
    let path = PathBuf::from(home).join(".kube").join("config");
    path.exists().then_some(path)
}

/// When `--context` is set, write a short-lived kubeconfig with that current-context so every
/// library path that only takes a file path still selects the right cluster/user.
fn apply_context_override(path: &std::path::Path, context: Option<&str>) -> Result<PathBuf, String> {
    let Some(context) = context.filter(|name| !name.is_empty()) else {
        return Ok(path.to_path_buf());
    };
    let text = std::fs::read_to_string(path).map_err(|err| format!("read {}: {err}", path.display()))?;
    let mut doc: serde_yaml::Value =
        serde_yaml::from_str(&text).map_err(|err| format!("parse {}: {err}", path.display()))?;
    let exists = doc["contexts"]
        .as_sequence()
        .into_iter()
        .flatten()
        .any(|ctx| ctx["name"].as_str() == Some(context));
    if !exists {
        return Err(format!("context \"{context}\" does not exist"));
    }
    doc["current-context"] = serde_yaml::Value::String(context.to_string());
    let out = std::env::temp_dir().join(format!(
        "kubectl-{}-{}.yaml",
        std::process::id(),
        context.replace(['/', '\\', ':'], "_")
    ));
    let rendered = serde_yaml::to_string(&doc).map_err(|err| format!("serialize kubeconfig: {err}"))?;
    std::fs::write(&out, rendered).map_err(|err| format!("write {}: {err}", out.display()))?;
    Ok(out)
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
