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
    /// API server address (`https://host:port`), overriding the kubeconfig cluster.
    #[arg(short = 's', long, global = true)]
    server: Option<String>,
    /// Per-request timeout (`30s`, `1m`); `0` keeps the built-in timeouts.
    #[arg(long = "request-timeout", global = true)]
    request_timeout: Option<String>,
    /// Log verbosity (accepted for kubectl compatibility).
    #[arg(short = 'v', long = "v", global = true, hide = true)]
    verbosity: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print the kubectl and API release versions.
    Version,
    /// List or describe objects: `TYPE[,TYPE]`, `TYPE NAME…` or `TYPE/NAME…`.
    Get {
        targets: Vec<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        /// List namespaced objects in every namespace.
        #[arg(short = 'A', long)]
        all_namespaces: bool,
        /// Watch for changes over an HTTP/3 watch stream.
        #[arg(short = 'w', long)]
        watch: bool,
        /// wide, json, yaml, name or jsonpath=TEMPLATE.
        #[arg(short = 'o', long)]
        output: Option<String>,
        #[arg(short = 'l', long)]
        selector: Option<String>,
        #[arg(long = "field-selector")]
        field_selector: Option<String>,
        #[arg(long = "no-headers")]
        no_headers: bool,
        #[arg(long = "ignore-not-found", num_args = 0..=1, require_equals = true,
              default_missing_value = "true", default_value_t = false, action = clap::ArgAction::Set)]
        ignore_not_found: bool,
        /// GET this API path and print the response body.
        #[arg(long)]
        raw: Option<String>,
    },
    /// Display CPU and memory usage for nodes or pods.
    Top {
        resource: String,
        name: Option<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(short = 'A', long = "all-namespaces")]
        all_namespaces: bool,
        #[arg(long = "no-headers")]
        no_headers: bool,
    },
    /// Scale a Deployment or StatefulSet (`TYPE NAME` or `TYPE/NAME`).
    Scale {
        resource: String,
        name: Option<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(long)]
        replicas: u64,
    },
    /// Wait for a condition on one or more resources.
    Wait {
        targets: Vec<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(short = 'A', long = "all-namespaces")]
        all_namespaces: bool,
        #[arg(short = 'l', long)]
        selector: Option<String>,
        #[arg(long)]
        all: bool,
        /// delete, condition=NAME[=VALUE] or jsonpath={…}[=VALUE].
        #[arg(long = "for")]
        for_: String,
        #[arg(long, default_value = "30s")]
        timeout: String,
    },
    /// Cordon a node and evict its pods.
    Drain {
        node: String,
        #[arg(long = "ignore-daemonsets")]
        ignore_daemonsets: bool,
        #[arg(long = "delete-emptydir-data", alias = "delete-local-data")]
        delete_emptydir_data: bool,
        #[arg(long)]
        force: bool,
        /// Seconds each pod gets to terminate; negative uses the pod's own value.
        #[arg(long = "grace-period", default_value_t = -1, allow_negative_numbers = true)]
        grace_period: i64,
        /// Give up after this long (`0` waits forever).
        #[arg(long, default_value = "0")]
        timeout: String,
        #[arg(long = "disable-eviction")]
        disable_eviction: bool,
        #[arg(long = "pod-selector")]
        pod_selector: Option<String>,
    },
    /// Approve or deny certificate signing requests.
    Certificate {
        #[command(subcommand)]
        action: CertificateCommand,
    },
    /// Add or remove node taints: `KEY[=VALUE]:EFFECT`, `KEY[:EFFECT]-`.
    Taint {
        /// `nodes NAME… SPEC…`, `node/NAME SPEC…`, or `nodes --all SPEC…`.
        #[arg(required = true)]
        args: Vec<String>,
        #[arg(long)]
        all: bool,
        #[arg(short = 'l', long)]
        selector: Option<String>,
        #[arg(long)]
        overwrite: bool,
    },
    /// Set fields on workloads.
    Set {
        #[command(subcommand)]
        action: SetCommand,
    },
    /// Manage rollout of a workload (restart, status).
    Rollout {
        #[command(subcommand)]
        action: RolloutCommand,
    },
    /// Update labels on a resource: `TYPE NAME KEY=VAL… KEY-…` or `TYPE/NAME …`.
    Label {
        #[arg(required = true)]
        args: Vec<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        /// Existing values are always replaced; accepted for kubectl compatibility.
        #[arg(long)]
        overwrite: bool,
    },
    /// Update annotations on a resource: `TYPE NAME KEY=VAL… KEY-…` or `TYPE/NAME …`.
    Annotate {
        #[arg(required = true)]
        args: Vec<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(long)]
        overwrite: bool,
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
        /// Pod restart policy: Always, OnFailure or Never.
        #[arg(long)]
        restart: Option<String>,
        /// Environment variable KEY=VALUE (repeatable).
        #[arg(long)]
        env: Vec<String>,
        /// Pod labels k=v,k2=v2 (default run=<name>).
        #[arg(short = 'l', long)]
        labels: Option<String>,
        /// Use the arguments after -- as the container command, not its args.
        #[arg(long)]
        command: bool,
        #[arg(last = true)]
        args: Vec<String>,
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
    /// Create or replace objects from a YAML file, HTTP/HTTPS URL, or `-` for stdin.
    Apply {
        #[arg(short = 'f', long)]
        filename: PathBuf,
        /// Accepted for kubectl compatibility; the server validates objects.
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        validate: Option<String>,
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
    /// Delete objects: `TYPE NAME…`, `TYPE/NAME…`, `TYPE -l SEL`, `TYPE --all`, or `-f FILE`.
    Delete {
        targets: Vec<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(short = 'A', long = "all-namespaces")]
        all_namespaces: bool,
        #[arg(short = 'f', long)]
        filename: Option<PathBuf>,
        #[arg(short = 'l', long)]
        selector: Option<String>,
        #[arg(long)]
        all: bool,
        #[arg(long = "ignore-not-found", num_args = 0..=1, require_equals = true,
              default_missing_value = "true", default_value_t = false, action = clap::ArgAction::Set)]
        ignore_not_found: bool,
        /// Wait for the objects to be gone before returning.
        #[arg(long, num_args = 0..=1, require_equals = true,
              default_missing_value = "true", default_value_t = true, action = clap::ArgAction::Set)]
        wait: bool,
        #[arg(long)]
        timeout: Option<String>,
        #[arg(long = "grace-period", default_value_t = -1, allow_negative_numbers = true)]
        grace_period: i64,
        #[arg(long)]
        force: bool,
        /// Same as --grace-period=1.
        #[arg(long)]
        now: bool,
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
        #[arg(short = 'c', long)]
        container: Option<String>,
        /// Lines from the end of the log; -1 shows everything.
        #[arg(long, default_value_t = -1, allow_negative_numbers = true)]
        tail: i64,
        /// Only lines newer than this duration (5s, 2m, 3h).
        #[arg(long)]
        since: Option<String>,
        /// Only lines at or after this RFC3339 time.
        #[arg(long = "since-time")]
        since_time: Option<String>,
        #[arg(long = "limit-bytes")]
        limit_bytes: Option<u64>,
        #[arg(long)]
        timestamps: bool,
        /// Keep streaming new lines until the container exits.
        #[arg(short = 'f', long)]
        follow: bool,
        /// Logs of the previous instance of a restarted container.
        #[arg(short = 'p', long)]
        previous: bool,
    },
    /// Forward local ports to a pod, or to a pod selected by a service or workload.
    PortForward {
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        /// TYPE/NAME (pod, service, deployment, replicaset, statefulset, daemonset) or a pod name.
        resource: String,
        /// [LOCAL:]REMOTE pairs. A single port is used for both; `:REMOTE` picks a free local port.
        #[arg(required = true)]
        ports: Vec<String>,
        /// Local addresses to listen on, comma separated.
        #[arg(long, value_delimiter = ',', default_value = "localhost")]
        address: Vec<String>,
        /// Accepted for kubectl compatibility.
        #[arg(long = "pod-running-timeout")]
        pod_running_timeout: Option<String>,
    },
    /// Run a command in a pod via the apiserver, which proxies it to kubelet.
    Exec {
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        pod: String,
        /// Container name. Defaults to the only container, or the first container when unset.
        #[arg(short = 'c', long)]
        container: Option<String>,
        /// Stream local stdin to the container.
        #[arg(short = 'i', long = "stdin", default_value_t = false)]
        stdin: bool,
        /// Allocate a TTY; the local terminal is put in raw mode.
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
        /// Keep polling until the rollout finishes.
        #[arg(short = 'w', long, num_args = 0..=1, require_equals = true,
              default_missing_value = "true", default_value_t = true, action = clap::ArgAction::Set)]
        watch: bool,
        #[arg(long, default_value = "0")]
        timeout: String,
    },
}

#[derive(Subcommand)]
enum CertificateCommand {
    Approve {
        #[arg(required = true)]
        names: Vec<String>,
        #[arg(long)]
        force: bool,
    },
    Deny {
        #[arg(required = true)]
        names: Vec<String>,
        #[arg(long)]
        force: bool,
    },
}

#[derive(Subcommand)]
enum SetCommand {
    /// `set env TYPE/NAME [-c CONTAINER] KEY=VALUE… KEY-…`.
    Env {
        #[arg(required = true)]
        args: Vec<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(short = 'c', long = "containers")]
        containers: Option<String>,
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
    if let Some(server) = cli.server.as_deref().filter(|s| !s.is_empty()) {
        k8s_api::set_server_override(server);
    }
    if let Some(raw) = cli.request_timeout.as_deref() {
        match k8s_api::kubectl_ops::parse_duration(raw) {
            Ok(Some(timeout)) => k8s_api::set_request_timeout(timeout),
            Ok(None) => {}
            Err(err) => fail(err),
        }
    }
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
            targets,
            namespace,
            all_namespaces,
            watch,
            output,
            selector,
            field_selector,
            no_headers,
            ignore_not_found,
            raw,
        } => {
            if let Some(path) = raw {
                match k8s_api::kubectl_ops::get_raw(&kubeconfig, &path) {
                    Ok(body) => {
                        let _ = std::io::stdout().write_all(&body);
                        return;
                    }
                    Err(err) => fail(err),
                }
            }
            let namespace = if all_namespaces { "" } else { namespace.as_str() };
            if watch {
                let resource = targets.first().cloned().unwrap_or_default();
                if let Err(err) = k8s_api::watch_get(&kubeconfig, &resource, namespace, output.as_deref()) {
                    fail(err);
                }
                return;
            }
            k8s_api::kubectl_ops::get(
                &kubeconfig,
                &k8s_api::kubectl_ops::GetOptions {
                    targets: &targets,
                    namespace,
                    output: output.as_deref(),
                    selector: selector.as_deref(),
                    field_selector: field_selector.as_deref(),
                    no_headers,
                    ignore_not_found,
                },
            )
        }
        Command::Top {
            resource,
            name,
            namespace,
            all_namespaces,
            no_headers,
        } => {
            let ns = if all_namespaces { None } else { Some(namespace.as_str()) };
            let (resource, name) = split_type_name(&resource, name);
            k8s_api::top(&kubeconfig, &resource, name.as_deref(), ns, no_headers)
        }
        Command::Scale {
            resource,
            name,
            namespace,
            replicas,
        } => match split_type_name(&resource, name) {
            (resource, Some(name)) => k8s_api::scale(&kubeconfig, &resource, &namespace, &name, replicas),
            _ => Err(k8s_api::ApiError::message("expected <resource>/<name> or <resource> <name>")),
        },
        Command::Wait {
            targets,
            namespace,
            all_namespaces,
            selector,
            all,
            for_,
            timeout,
        } => k8s_api::kubectl_ops::WaitFor::parse(&for_).and_then(|condition| {
            let timeout = k8s_api::kubectl_ops::parse_duration(&timeout)?
                .unwrap_or(Duration::from_secs(7 * 24 * 3600));
            let namespace = if all_namespaces { "" } else { namespace.as_str() };
            k8s_api::kubectl_ops::wait(
                &kubeconfig,
                &k8s_api::kubectl_ops::WaitOptions {
                    targets: &targets,
                    namespace,
                    selector: selector.as_deref(),
                    all,
                    condition: &condition,
                    timeout,
                },
            )
        }),
        Command::Drain {
            node,
            ignore_daemonsets,
            delete_emptydir_data,
            force,
            grace_period,
            timeout,
            disable_eviction,
            pod_selector,
        } => k8s_api::kubectl_ops::parse_duration(&timeout).and_then(|timeout| {
            let node = node.strip_prefix("node/").or_else(|| node.strip_prefix("nodes/")).unwrap_or(&node);
            k8s_api::kubectl_ops::drain(
                &kubeconfig,
                node,
                &k8s_api::kubectl_ops::DrainOptions {
                    ignore_daemonsets,
                    delete_emptydir_data,
                    force,
                    grace_period: (grace_period >= 0).then_some(grace_period),
                    timeout,
                    disable_eviction,
                    pod_selector,
                },
            )
        }),
        Command::Certificate { action } => match action {
            CertificateCommand::Approve { names, force } => {
                k8s_api::kubectl_ops::certificate(&kubeconfig, true, &names, force)
            }
            CertificateCommand::Deny { names, force } => {
                k8s_api::kubectl_ops::certificate(&kubeconfig, false, &names, force)
            }
        },
        Command::Taint {
            args,
            all,
            selector,
            overwrite,
        } => taint_args(&args).and_then(|(nodes, specs)| {
            k8s_api::kubectl_ops::taint(&kubeconfig, &nodes, all, selector.as_deref(), &specs, overwrite)
        }),
        Command::Set { action } => match action {
            SetCommand::Env {
                args,
                namespace,
                containers,
            } => {
                let split = args.iter().position(|a| a.contains('=') || a.ends_with('-')).unwrap_or(args.len());
                k8s_api::kubectl_ops::set_env(
                    &kubeconfig,
                    &args[..split],
                    &namespace,
                    containers.as_deref(),
                    &args[split..],
                )
            }
        },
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
                watch,
                timeout,
            } => match split_type_name(&resource, name) {
                (res, Some(nm)) => k8s_api::kubectl_ops::parse_duration(&timeout).and_then(|timeout| {
                    k8s_api::rollout_status(&kubeconfig, &res, &namespace, &nm, watch, timeout)
                }),
                _ => Err(k8s_api::ApiError::message(
                    "expected <resource>/<name> or <resource> <name>",
                )),
            },
        },
        Command::Label {
            args,
            namespace,
            overwrite: _,
        } => label_args(&args).and_then(|(objects, updates)| {
            each_object(&objects, |res, name| {
                k8s_api::label_or_annotate(&kubeconfig, res, &namespace, name, "labels", &updates)
            })
        }),
        Command::Annotate {
            args,
            namespace,
            overwrite: _,
        } => label_args(&args).and_then(|(objects, updates)| {
            each_object(&objects, |res, name| {
                k8s_api::label_or_annotate(&kubeconfig, res, &namespace, name, "annotations", &updates)
            })
        }),
        Command::Run {
            name,
            image,
            namespace,
            port,
            restart,
            env,
            labels,
            command,
            args,
        } => k8s_api::run_pod(
            &kubeconfig,
            &namespace,
            &name,
            &image,
            &k8s_api::RunOptions {
                port,
                restart,
                env,
                labels,
                command,
                args,
            },
        ),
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
        Command::Apply { filename, validate: _ } => k8s_api::apply_file(&kubeconfig, &filename),
        Command::Patch {
            resource,
            name,
            namespace,
            patch_type,
            patch,
        } => k8s_api::patch_resource(&kubeconfig, &resource, &namespace, &name, &patch_type, &patch),
        Command::Delete {
            targets,
            namespace,
            all_namespaces,
            filename,
            selector,
            all,
            ignore_not_found,
            wait,
            timeout,
            grace_period,
            force,
            now,
        } => match filename {
            Some(file) => k8s_api::delete_file(&kubeconfig, &file, ignore_not_found),
            None => timeout
                .as_deref()
                .map(k8s_api::kubectl_ops::parse_duration)
                .transpose()
                .map(Option::flatten)
                .and_then(|timeout| {
                    let grace = if now { 1 } else { grace_period };
                    let namespace = if all_namespaces { "" } else { namespace.as_str() };
                    k8s_api::kubectl_ops::delete(
                        &kubeconfig,
                        &k8s_api::kubectl_ops::DeleteOptions {
                            targets: &targets,
                            namespace,
                            selector: selector.as_deref(),
                            all,
                            ignore_not_found,
                            wait,
                            timeout,
                            grace_period: (grace >= 0).then_some(grace),
                            force,
                        },
                    )
                }),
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
        Command::Logs {
            namespace,
            pod,
            container,
            tail,
            since,
            since_time,
            limit_bytes,
            timestamps,
            follow,
            previous,
        } => {
            let mut query = match logs_query(
                container.as_deref(),
                tail,
                since.as_deref(),
                since_time.as_deref(),
                limit_bytes,
                timestamps,
            ) {
                Ok(query) => query,
                Err(err) => {
                    eprintln!("error: {err}");
                    std::process::exit(1);
                }
            };
            for (set, flag) in [(previous, "previous=true"), (follow, "follow=true")] {
                if set {
                    if !query.is_empty() {
                        query.push('&');
                    }
                    query.push_str(flag);
                }
            }
            let client = match k8s_api::Client::from_kubeconfig_file(&kubeconfig) {
                Ok(client) => client,
                Err(err) => {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
            };
            let pod = match k8s_api::kubectl_ops::workload_pod(&kubeconfig, &namespace, &pod) {
                Ok(pod) => pod,
                Err(err) => fail(err),
            };
            let pod = pod.as_str();
            if follow {
                let mut stdout = std::io::stdout();
                let result = client.follow_pod_logs(&namespace, pod, &query, |chunk| {
                    use std::io::Write;
                    stdout.write_all(chunk).and_then(|_| stdout.flush()).is_ok()
                });
                if let Err(err) = result {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
                return;
            }
            match client.pod_logs_query(&namespace, pod, &query) {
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
            resource,
            ports,
            address,
            pod_running_timeout: _,
        } => {
            if let Err(err) = port_forward(&kubeconfig, &namespace, &resource, &ports, &address) {
                eprintln!("error: {err}");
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
            let pod = match k8s_api::kubectl_ops::workload_pod(&kubeconfig, &namespace, &pod) {
                Ok(pod) => pod,
                Err(err) => fail(err),
            };
            if stdin || tty {
                let raw = (tty && stdin && terminal::is_tty(0)).then(terminal::RawMode::enable).flatten();
                let result = client.exec_pod_streaming(
                    &namespace,
                    &pod,
                    container.as_deref(),
                    &command,
                    k8s_api::native_exec_protocol(),
                    tty,
                    terminal::size(),
                );
                drop(raw);
                match result {
                    Ok(code) => std::process::exit(code.into()),
                    Err(err) => fail(err),
                }
            }
            match client.exec_pod_in_container_opts(
                &namespace,
                &pod,
                container.as_deref(),
                &command,
                k8s_api::native_exec_protocol(),
                false,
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
        Ok(text) if text.is_empty() => {}
        Ok(text) => println!("{text}"),
        Err(err) => fail(err),
    }
}

/// Print like upstream (`Error from server (NotFound): …`) and exit 1.
fn fail(err: k8s_api::ApiError) -> ! {
    match &err {
        k8s_api::ApiError::Status { code, body } => {
            let status: serde_json::Value = serde_json::from_str(body).unwrap_or_default();
            let message = status["message"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| body.trim().to_string());
            let reason = status["reason"].as_str().map(str::to_string).unwrap_or_else(|| match code {
                400 => "BadRequest".into(),
                401 => "Unauthorized".into(),
                403 => "Forbidden".into(),
                404 => "NotFound".into(),
                409 => "Conflict".into(),
                422 => "Invalid".into(),
                _ => format!("HTTP {code}"),
            });
            eprintln!("Error from server ({reason}): {message}");
        }
        other => eprintln!("error: {other}"),
    }
    std::process::exit(1);
}

/// `TYPE NAME` or `TYPE/NAME` → (TYPE, NAME).
fn split_type_name(resource: &str, name: Option<String>) -> (String, Option<String>) {
    match (name, resource.split_once('/')) {
        (Some(name), _) => (resource.to_string(), Some(name)),
        (None, Some((kind, name))) => (kind.to_string(), Some(name.to_string())),
        (None, None) => (resource.to_string(), None),
    }
}

fn is_update(arg: &str) -> bool {
    arg.contains('=') || arg.ends_with('-')
}

/// `label TYPE NAME… UPDATES` / `label TYPE/NAME… UPDATES` → ([(type, name)], updates).
fn label_args(args: &[String]) -> Result<(Vec<(String, String)>, Vec<String>), k8s_api::ApiError> {
    let split = args.iter().position(|a| is_update(a)).unwrap_or(args.len());
    let (objects, updates) = args.split_at(split);
    if updates.is_empty() {
        return Err(k8s_api::ApiError::message("at least one label update is required"));
    }
    let targets = k8s_api::kubectl_ops::parse_targets(objects)?;
    let objects = targets
        .into_iter()
        .map(|t| {
            t.name
                .map(|name| (t.kind.clone(), name))
                .ok_or_else(|| k8s_api::ApiError::message(format!("a name is required for {}", t.kind)))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((objects, updates.to_vec()))
}

fn each_object(
    objects: &[(String, String)],
    mut f: impl FnMut(&str, &str) -> Result<String, k8s_api::ApiError>,
) -> Result<String, k8s_api::ApiError> {
    let mut lines = Vec::new();
    for (kind, name) in objects {
        lines.push(f(kind, name)?);
    }
    Ok(lines.join("\n"))
}

/// `taint nodes A B SPEC…` / `taint node/A SPEC…` / `taint nodes --all SPEC…`.
fn taint_args(
    args: &[String],
) -> Result<(Vec<String>, Vec<k8s_api::kubectl_ops::TaintSpec>), k8s_api::ApiError> {
    use k8s_api::kubectl_ops::TaintSpec;
    let split = args
        .iter()
        .position(|a| !a.contains('/') && TaintSpec::looks_like_spec(a))
        .unwrap_or(args.len());
    let (objects, specs) = args.split_at(split);
    let mut nodes = Vec::new();
    match objects.first() {
        Some(first) if first.contains('/') => {
            for obj in objects {
                let (kind, name) = obj.split_once('/').unwrap_or(("node", obj));
                if !matches!(kind, "node" | "nodes" | "no") {
                    return Err(k8s_api::ApiError::message(format!("taint only applies to nodes, not {kind}")));
                }
                nodes.push(name.to_string());
            }
        }
        Some(kind) if matches!(kind.as_str(), "node" | "nodes" | "no") => nodes.extend(objects[1..].iter().cloned()),
        Some(kind) => return Err(k8s_api::ApiError::message(format!("taint only applies to nodes, not {kind}"))),
        None => return Err(k8s_api::ApiError::message("expected `taint nodes NAME KEY=VALUE:EFFECT`")),
    }
    let specs = specs.iter().map(|s| TaintSpec::parse(s)).collect::<Result<Vec<_>, _>>()?;
    Ok((nodes, specs))
}

mod terminal {
    pub fn is_tty(fd: i32) -> bool {
        unsafe { libc::isatty(fd) == 1 }
    }

    /// (width, height) of the controlling terminal, 80x24 when unknown.
    pub fn size() -> (u16, u16) {
        let mut ws: libc::winsize = unsafe { std::mem::zeroed() };
        for fd in [1, 0, 2] {
            if unsafe { libc::ioctl(fd, libc::TIOCGWINSZ, &mut ws) } == 0 && ws.ws_col > 0 {
                return (ws.ws_col, ws.ws_row);
            }
        }
        (80, 24)
    }

    /// Restores the saved termios when dropped.
    pub struct RawMode(libc::termios);

    impl RawMode {
        pub fn enable() -> Option<Self> {
            let mut saved: libc::termios = unsafe { std::mem::zeroed() };
            if unsafe { libc::tcgetattr(0, &mut saved) } != 0 {
                return None;
            }
            let mut raw = saved;
            unsafe {
                libc::cfmakeraw(&mut raw);
                libc::tcsetattr(0, libc::TCSANOW, &raw);
            }
            Some(Self(saved))
        }
    }

    impl Drop for RawMode {
        fn drop(&mut self) {
            unsafe {
                libc::tcsetattr(0, libc::TCSANOW, &self.0);
            }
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LocalPort {
    /// A bare spec: listen on the number given (or the resolved remote port for a name).
    Same,
    /// `:REMOTE` or `0:REMOTE`: let the OS pick.
    Any,
    Port(u16),
}

fn parse_forward(spec: &str) -> Result<(LocalPort, String), String> {
    let (local, remote) = match spec.split_once(':') {
        Some(("", remote)) => (LocalPort::Any, remote),
        Some((local, remote)) => {
            let port: u16 = local
                .parse()
                .map_err(|_| format!("invalid local port {local:?} in {spec:?}"))?;
            (if port == 0 { LocalPort::Any } else { LocalPort::Port(port) }, remote)
        }
        None => (LocalPort::Same, spec),
    };
    if remote.is_empty() || remote == "0" {
        return Err(format!("invalid remote port in {spec:?}"));
    }
    if remote.parse::<u16>().is_err() && !remote.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
        return Err(format!("invalid remote port {remote:?} in {spec:?}"));
    }
    Ok((local, remote.to_string()))
}

fn listen_addresses(addresses: &[String]) -> Result<Vec<std::net::IpAddr>, String> {
    let mut out = Vec::new();
    for raw in addresses.iter().map(|a| a.trim()).filter(|a| !a.is_empty()) {
        if raw == "localhost" {
            out.push(std::net::Ipv4Addr::LOCALHOST.into());
            out.push(std::net::Ipv6Addr::LOCALHOST.into());
            continue;
        }
        let ip = raw
            .parse()
            .map_err(|_| format!("{raw} is not a valid IP address or localhost"))?;
        out.push(ip);
    }
    if out.is_empty() {
        out.push(std::net::Ipv4Addr::LOCALHOST.into());
    }
    out.dedup();
    Ok(out)
}

fn workload_path(namespace: &str, kind: &str, name: &str) -> Option<(String, &'static str)> {
    let (path, kind) = match kind.to_ascii_lowercase().as_str() {
        "pod" | "pods" | "po" => (format!("/api/v1/namespaces/{namespace}/pods/{name}"), "pod"),
        "service" | "services" | "svc" => {
            (format!("/api/v1/namespaces/{namespace}/services/{name}"), "service")
        }
        "deployment" | "deployments" | "deploy" => {
            (format!("/apis/apps/v1/namespaces/{namespace}/deployments/{name}"), "workload")
        }
        "replicaset" | "replicasets" | "rs" => {
            (format!("/apis/apps/v1/namespaces/{namespace}/replicasets/{name}"), "workload")
        }
        "statefulset" | "statefulsets" | "sts" => {
            (format!("/apis/apps/v1/namespaces/{namespace}/statefulsets/{name}"), "workload")
        }
        "daemonset" | "daemonsets" | "ds" => {
            (format!("/apis/apps/v1/namespaces/{namespace}/daemonsets/{name}"), "workload")
        }
        _ => return None,
    };
    Some((path, kind))
}

fn selector_matches(selector: &serde_json::Value, labels: &serde_json::Value) -> bool {
    let label = |key: &str| labels.get(key).and_then(|v| v.as_str());
    let labels_ok = selector["matchLabels"]
        .as_object()
        .into_iter()
        .flatten()
        .all(|(key, want)| label(key) == want.as_str());
    let expressions_ok = selector
        .get("matchExpressions")
        .and_then(|e| e.as_array())
        .into_iter()
        .flatten()
        .all(|expr| {
            let key = expr["key"].as_str().unwrap_or_default();
            let values: Vec<&str> = expr["values"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|v| v.as_str())
                .collect();
            match expr["operator"].as_str().unwrap_or_default() {
                "In" => label(key).is_some_and(|v| values.contains(&v)),
                "NotIn" => !label(key).is_some_and(|v| values.contains(&v)),
                "Exists" => label(key).is_some(),
                "DoesNotExist" => label(key).is_none(),
                _ => false,
            }
        });
    labels_ok && expressions_ok
}

fn pick_pod(pods: &serde_json::Value, selector: &serde_json::Value) -> Option<serde_json::Value> {
    let mut matching: Vec<&serde_json::Value> = pods["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|pod| pod["metadata"]["deletionTimestamp"].is_null())
        .filter(|pod| selector_matches(selector, &pod["metadata"]["labels"]))
        .collect();
    matching.sort_by_key(|pod| {
        (
            pod["status"]["phase"].as_str() != Some("Running"),
            pod["metadata"]["name"].as_str().unwrap_or_default().to_string(),
        )
    });
    matching.first().map(|pod| (*pod).clone())
}

fn container_port(pod: &serde_json::Value, name: &str) -> Option<u16> {
    pod["spec"]["containers"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|c| c["ports"].as_array().into_iter().flatten())
        .find(|p| p["name"].as_str() == Some(name))
        .and_then(|p| p["containerPort"].as_u64())
        .and_then(|p| u16::try_from(p).ok())
}

/// Map REMOTE to a pod port: through the service's targetPort when forwarding to a service,
/// and through named container ports otherwise.
fn resolve_remote_port(
    pod: &serde_json::Value,
    service: Option<&serde_json::Value>,
    remote: &str,
) -> Result<u16, String> {
    let pod_name = pod["metadata"]["name"].as_str().unwrap_or_default();
    let Some(service) = service else {
        return remote
            .parse()
            .ok()
            .or_else(|| container_port(pod, remote))
            .ok_or_else(|| format!("pod {pod_name} does not have a named port {remote:?}"));
    };
    let svc_name = service["metadata"]["name"].as_str().unwrap_or_default();
    let port = service["spec"]["ports"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|p| {
            p["name"].as_str() == Some(remote)
                || remote.parse::<u64>().ok().is_some_and(|n| p["port"].as_u64() == Some(n))
        })
        .ok_or_else(|| format!("Service {svc_name} does not have a service port {remote}"))?;
    match &port["targetPort"] {
        serde_json::Value::Number(n) => n
            .as_u64()
            .and_then(|n| u16::try_from(n).ok())
            .ok_or_else(|| format!("Service {svc_name} has an invalid targetPort {n}")),
        serde_json::Value::String(name) => name
            .parse()
            .ok()
            .or_else(|| container_port(pod, name))
            .ok_or_else(|| format!("pod {pod_name} does not have a named port {name:?}")),
        _ => port["port"]
            .as_u64()
            .and_then(|n| u16::try_from(n).ok())
            .ok_or_else(|| format!("Service {svc_name} has an invalid port")),
    }
}

fn port_forward(
    kubeconfig: &std::path::Path,
    namespace: &str,
    resource: &str,
    specs: &[String],
    addresses: &[String],
) -> Result<(), String> {
    let client = k8s_api::Client::from_kubeconfig_file(kubeconfig).map_err(|err| err.to_string())?;
    let (kind, name) = resource.split_once('/').unwrap_or(("pod", resource));
    let (path, kind) = workload_path(namespace, kind, name)
        .ok_or_else(|| format!("cannot port-forward to {kind}; use pod, service, deployment, replicaset, statefulset or daemonset"))?;
    let object = client.get_json(&path).map_err(|err| match err {
        k8s_api::ApiError::Status { code: 404, .. } => format!("{resource} not found in namespace {namespace}"),
        other => other.to_string(),
    })?;
    let (pod, service) = if kind == "pod" {
        (object, None)
    } else {
        let selector = if kind == "service" {
            serde_json::json!({ "matchLabels": object["spec"]["selector"] })
        } else {
            object["spec"]["selector"].clone()
        };
        let empty = |field: &str| selector[field].as_object().map_or(true, |m| m.is_empty())
            && selector[field].as_array().map_or(true, |a| a.is_empty());
        if empty("matchLabels") && empty("matchExpressions") {
            return Err(format!("{resource} has no pod selector"));
        }
        let pods = client
            .get_json(&format!("/api/v1/namespaces/{namespace}/pods"))
            .map_err(|err| err.to_string())?;
        let pod = pick_pod(&pods, &selector).ok_or_else(|| format!("no pods found for {resource}"))?;
        (pod, (kind == "service").then_some(object))
    };
    if matches!(pod["status"]["phase"].as_str(), Some("Succeeded" | "Failed")) {
        return Err(format!(
            "cannot forward to pod {} in phase {}",
            pod["metadata"]["name"].as_str().unwrap_or_default(),
            pod["status"]["phase"].as_str().unwrap_or_default()
        ));
    }
    let pod_name = pod["metadata"]["name"].as_str().unwrap_or(name).to_string();
    let ips = listen_addresses(addresses)?;

    let mut workers = Vec::new();
    for spec in specs {
        let (local, remote_spec) = parse_forward(spec)?;
        let remote = resolve_remote_port(&pod, service.as_ref(), &remote_spec)?;
        let mut port = match local {
            LocalPort::Port(port) => port,
            LocalPort::Any => 0,
            LocalPort::Same => remote_spec.parse().unwrap_or(remote),
        };
        let mut bound = 0;
        for ip in &ips {
            let listener = match TcpListener::bind((*ip, port)) {
                Ok(listener) => listener,
                Err(err) if ip.is_ipv6() && ips.len() > 1 => {
                    eprintln!("Unable to listen on [{ip}]:{port}: {err}");
                    continue;
                }
                Err(err) => return Err(format!("unable to listen on {ip}:{port}: {err}")),
            };
            let addr = listener.local_addr().map_err(|err| err.to_string())?;
            port = addr.port();
            println!("Forwarding from {addr} -> {remote}");
            bound += 1;
            let client = client.clone();
            let namespace = namespace.to_string();
            let pod_name = pod_name.clone();
            workers.push(std::thread::spawn(move || {
                serve_forward(listener, client, namespace, pod_name, remote)
            }));
        }
        if bound == 0 {
            return Err(format!("unable to listen on any address for port {port}"));
        }
    }
    let _ = std::io::stdout().flush();
    for worker in workers {
        let _ = worker.join();
    }
    Ok(())
}

fn serve_forward(
    listener: TcpListener,
    client: k8s_api::Client,
    namespace: String,
    pod: String,
    remote: u16,
) {
    let local = listener.local_addr().map(|a| a.port()).unwrap_or_default();
    for incoming in listener.incoming() {
        let socket = match incoming {
            Ok(socket) => socket,
            Err(err) => {
                eprintln!("error accepting connection on port {local}: {err}");
                continue;
            }
        };
        println!("Handling connection for {local}");
        let _ = std::io::stdout().flush();
        let client = client.clone();
        let namespace = namespace.clone();
        let pod = pod.clone();
        std::thread::spawn(move || {
            if let Err(err) = forward_connection(socket, &client, &namespace, &pod, remote) {
                eprintln!("error forwarding port {remote} to pod {pod}: {err}");
            }
        });
    }
}

fn forward_connection(
    mut socket: std::net::TcpStream,
    client: &k8s_api::Client,
    namespace: &str,
    pod: &str,
    remote: u16,
) -> Result<(), String> {
    // Wait for the client to speak, then treat a short pause as the end of its request.
    let _ = socket.set_read_timeout(Some(Duration::from_secs(10)));
    let mut payload = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        match socket.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                if payload.is_empty() {
                    let _ = socket.set_read_timeout(Some(Duration::from_millis(150)));
                }
                payload.extend_from_slice(&buf[..n]);
            }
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
    let _ = socket.shutdown(std::net::Shutdown::Write);
    Ok(())
}

/// Move `-n` / `--namespace` / `--address` that appear before the subcommand to just after it.
/// Upstream kubectl accepts `kubectl -n ns --address 127.0.0.1 port-forward ...`; clap rejects
/// unknown top-level flags.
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
        "wait",
        "drain",
        "certificate",
        "taint",
        "set",
        "help",
    ];
    let Some(cmd_idx) = args.iter().position(|a| COMMANDS.contains(&a.as_str())) else {
        return args;
    };

    let mut before = Vec::new();
    let mut moved = Vec::new();
    let mut i = 0;
    while i < cmd_idx {
        let arg = &args[i];
        if arg == "-n" || arg == "--namespace" || arg == "--address" {
            moved.push(arg.clone());
            if i + 1 < cmd_idx && !args[i + 1].starts_with('-') {
                moved.push(args[i + 1].clone());
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if arg.starts_with("--namespace=") || arg.starts_with("--address=") {
            moved.push(arg.clone());
            i += 1;
            continue;
        }
        before.push(arg.clone());
        i += 1;
    }

    let mut out = before;
    out.push(args[cmd_idx].clone());
    out.extend(moved);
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

/// PodLogOptions query for `kubectl logs` flags.
fn logs_query(
    container: Option<&str>,
    tail: i64,
    since: Option<&str>,
    since_time: Option<&str>,
    limit_bytes: Option<u64>,
    timestamps: bool,
) -> Result<String, String> {
    if since.is_some() && since_time.is_some() {
        return Err("at most one of --since or --since-time may be specified".into());
    }
    let mut pairs: Vec<String> = Vec::new();
    if let Some(c) = container.filter(|c| !c.is_empty()) {
        pairs.push(format!("container={}", query_escape(c)));
    }
    if tail >= 0 {
        pairs.push(format!("tailLines={tail}"));
    }
    if let Some(since) = since {
        let secs = parse_go_duration_secs(since).ok_or_else(|| format!("invalid --since {since:?}"))?;
        pairs.push(format!("sinceSeconds={}", secs.max(1)));
    }
    if let Some(time) = since_time {
        pairs.push(format!("sinceTime={}", query_escape(time)));
    }
    if let Some(limit) = limit_bytes.filter(|n| *n > 0) {
        pairs.push(format!("limitBytes={limit}"));
    }
    if timestamps {
        pairs.push("timestamps=true".into());
    }
    Ok(pairs.join("&"))
}

fn query_escape(value: &str) -> String {
    value
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// Go `time.ParseDuration` subset kubectl accepts for `--since` (`90s`, `5m`, `1h30m`).
fn parse_go_duration_secs(value: &str) -> Option<u64> {
    let mut total = 0f64;
    let mut rest = value.trim();
    if rest.is_empty() {
        return None;
    }
    while !rest.is_empty() {
        let split = rest.find(|c: char| !(c.is_ascii_digit() || c == '.'))?;
        let (number, tail) = rest.split_at(split);
        let number: f64 = number.parse().ok()?;
        let unit_len = tail.find(|c: char| c.is_ascii_digit() || c == '.').unwrap_or(tail.len());
        let (unit, next) = tail.split_at(unit_len);
        let factor = match unit {
            "ns" => 1e-9,
            "us" | "µs" => 1e-6,
            "ms" => 1e-3,
            "s" => 1.0,
            "m" => 60.0,
            "h" => 3600.0,
            _ => return None,
        };
        total += number * factor;
        rest = next;
    }
    Some(total.ceil() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn logs_flags_become_pod_log_options() {
        assert_eq!(logs_query(None, -1, None, None, None, false).unwrap(), "");
        assert_eq!(
            logs_query(Some("app"), 20, Some("1h30m"), None, Some(4096), true).unwrap(),
            "container=app&tailLines=20&sinceSeconds=5400&limitBytes=4096&timestamps=true"
        );
        assert_eq!(
            logs_query(None, 0, None, Some("2026-12-22T10:00:00Z"), None, false).unwrap(),
            "tailLines=0&sinceTime=2026-12-22T10%3A00%3A00Z"
        );
        assert!(logs_query(None, -1, Some("5m"), Some("2026-12-22T10:00:00Z"), None, false).is_err());
        assert!(logs_query(None, -1, Some("5 minutes"), None, None, false).is_err());
        assert_eq!(parse_go_duration_secs("500ms"), Some(1));
        assert_eq!(parse_go_duration_secs("90s"), Some(90));
    }

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn address_and_namespace_before_port_forward_are_hoisted() {
        let hoisted = hoist_global_flags(args(&[
            "-n", "apps", "--address", "127.0.0.1", "port-forward", "service/web", "8080:80",
        ]));
        assert_eq!(
            hoisted,
            args(&["port-forward", "-n", "apps", "--address", "127.0.0.1", "service/web", "8080:80"])
        );
        let cli = Cli::try_parse_from(std::iter::once("kubectl".to_string()).chain(hoisted)).unwrap();
        let Command::PortForward { namespace, resource, ports, address, .. } = cli.command else {
            panic!("expected port-forward");
        };
        assert_eq!((namespace.as_str(), resource.as_str()), ("apps", "service/web"));
        assert_eq!(ports, args(&["8080:80"]));
        assert_eq!(address, args(&["127.0.0.1"]));
    }

    #[test]
    fn port_specs_follow_kubectl() {
        assert_eq!(parse_forward("8080:80").unwrap(), (LocalPort::Port(8080), "80".into()));
        assert_eq!(parse_forward("5432").unwrap(), (LocalPort::Same, "5432".into()));
        assert_eq!(parse_forward(":80").unwrap(), (LocalPort::Any, "80".into()));
        assert_eq!(parse_forward("0:http").unwrap(), (LocalPort::Any, "http".into()));
        assert!(parse_forward("x:80").is_err());
        assert!(parse_forward("8080:").is_err());
        assert!(parse_forward("8080:a b").is_err());
    }

    #[test]
    fn addresses_expand_localhost_and_reject_names() {
        let ips = listen_addresses(&args(&["localhost", "0.0.0.0"])).unwrap();
        assert_eq!(ips.len(), 3);
        assert!(listen_addresses(&args(&["example.com"])).is_err());
    }

    #[test]
    fn services_pick_a_running_selected_pod_and_map_target_ports() {
        let pods = json!({"items": [
            {"metadata": {"name": "web-b", "labels": {"app": "web"}}, "status": {"phase": "Pending"}},
            {"metadata": {"name": "web-c", "labels": {"app": "web"}}, "status": {"phase": "Running"},
             "spec": {"containers": [{"ports": [{"name": "http", "containerPort": 8080}]}]}},
            {"metadata": {"name": "web-a", "labels": {"app": "web"}, "deletionTimestamp": "x"},
             "status": {"phase": "Running"}},
            {"metadata": {"name": "db", "labels": {"app": "db"}}, "status": {"phase": "Running"}},
        ]});
        let selector = json!({"matchLabels": {"app": "web"}});
        let pod = pick_pod(&pods, &selector).unwrap();
        assert_eq!(pod["metadata"]["name"], "web-c");

        let service = json!({"metadata": {"name": "web"}, "spec": {"ports": [
            {"name": "http", "port": 80, "targetPort": "http"},
            {"name": "admin", "port": 9000, "targetPort": 9001},
            {"name": "plain", "port": 7000},
        ]}});
        assert_eq!(resolve_remote_port(&pod, Some(&service), "80").unwrap(), 8080);
        assert_eq!(resolve_remote_port(&pod, Some(&service), "admin").unwrap(), 9001);
        assert_eq!(resolve_remote_port(&pod, Some(&service), "7000").unwrap(), 7000);
        let err = resolve_remote_port(&pod, Some(&service), "443").unwrap_err();
        assert!(err.contains("does not have a service port 443"), "{err}");
        assert_eq!(resolve_remote_port(&pod, None, "http").unwrap(), 8080);
        assert!(resolve_remote_port(&pod, None, "grpc").is_err());
    }

    #[test]
    fn workload_selectors_support_match_expressions() {
        let labels = json!({"app": "web", "tier": "front"});
        assert!(selector_matches(
            &json!({"matchLabels": {"app": "web"},
                    "matchExpressions": [{"key": "tier", "operator": "In", "values": ["front"]}]}),
            &labels
        ));
        assert!(!selector_matches(
            &json!({"matchExpressions": [{"key": "tier", "operator": "DoesNotExist"}]}),
            &labels
        ));
        assert!(workload_path("ns", "deploy", "web").unwrap().0.ends_with("/deployments/web"));
        assert!(workload_path("ns", "job", "x").is_none());
    }
}
