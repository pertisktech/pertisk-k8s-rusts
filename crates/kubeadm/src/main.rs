use std::path::PathBuf;

use clap::{Parser, Subcommand};
use kubeadm::{execute, EtcdBackend, RunOptions, Workflow, DEFAULT_KUBERNETES_VERSION};

#[derive(Parser)]
#[command(name = "kubeadm", about = "Native Kubernetes cluster bootstrap")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print the kubeadm and Kubernetes release versions.
    Version,
    /// Bootstrap a control-plane node.
    Init(WorkflowArgs),
    /// Join a node to the cluster.
    Join {
        /// API server `host:port`. Defaults to the advertise address and bind port.
        endpoint: Option<String>,
        #[command(flatten)]
        args: WorkflowArgs,
    },
    /// Revert kubeadm changes on this host.
    Reset(WorkflowArgs),
    /// Upgrade a control plane or node.
    Upgrade {
        #[command(subcommand)]
        target: UpgradeTarget,
    },
}

#[derive(Subcommand)]
enum UpgradeTarget {
    Apply(WorkflowArgs),
    Node(WorkflowArgs),
}

#[derive(Parser, Debug)]
struct WorkflowArgs {
    /// Walk every selected phase and do not mutate the host.
    #[arg(long)]
    dry_run: bool,
    /// Print the phase list and exit.
    #[arg(long)]
    phases: bool,
    /// Kubernetes release to bootstrap. Must be v1.x and not newer than this kubeadm.
    #[arg(long, default_value = DEFAULT_KUBERNETES_VERSION)]
    kubernetes_version: String,
    /// Phase paths to run, comma-separated. `certs/all` runs the certs group.
    #[arg(long, value_delimiter = ',', num_args = 1..)]
    filter: Vec<String>,
    /// Phase paths to skip, comma-separated. Skip wins over filter.
    #[arg(long, value_delimiter = ',', num_args = 1..)]
    skip_phases: Vec<String>,
    /// Directory that receives pki/, manifests/, and kubeconfigs. Layout matches /etc/kubernetes.
    #[arg(long, default_value = "kubernetes")]
    root_dir: PathBuf,
    /// Node name used in kubelet and etcd certificates.
    #[arg(long, default_value = "control-plane")]
    node_name: String,
    /// Address advertised by kube-apiserver.
    #[arg(long, default_value = "127.0.0.1")]
    apiserver_advertise_address: String,
    /// Secure port of kube-apiserver.
    #[arg(long, default_value_t = 6443)]
    apiserver_bind_port: u16,
    /// Shared API address (VIP or load balancer, `host[:port]`) written into
    /// kubeconfigs and join commands. Default: this node's advertise address.
    #[arg(long)]
    control_plane_endpoint: Option<String>,
    /// Extra apiserver certificate SANs, comma-separated.
    #[arg(long, value_delimiter = ',', num_args = 1..)]
    apiserver_cert_extra_sans: Vec<String>,
    /// Service CIDR. The Kubernetes service address is the first address in the range.
    #[arg(long, default_value = "10.96.0.0/12")]
    service_cidr: String,
    /// Image repository for control-plane static pods.
    #[arg(long, default_value = "registry.k8s.io")]
    image_repository: String,
    /// Join this node as another control plane.
    #[arg(long)]
    control_plane: bool,
    /// Key that decrypts certificates uploaded by `kubeadm init`.
    #[arg(long)]
    certificate_key: Option<String>,
    /// Bootstrap token from `kubeadm init`.
    #[arg(long)]
    token: Option<String>,
    /// CA public-key hash printed by `kubeadm init`, including the `sha256:` prefix.
    #[arg(long)]
    discovery_token_ca_cert_hash: Option<String>,
    /// Datastore for the local etcd static Pod: `etcd` (default) or `slatedb` (lab / new clusters).
    #[arg(long, default_value = "etcd")]
    etcd_backend: String,
    /// slatedb-etcd member id (`--id`). Ignored for stock etcd.
    #[arg(long, default_value_t = 1)]
    etcd_member_id: u64,
    /// slatedb-etcd `--cluster-id`.
    #[arg(long, default_value = "pertisk")]
    etcd_cluster_id: String,
    /// S3 bucket for slatedb-etcd shared state (required when `--etcd-backend=slatedb`).
    #[arg(long, default_value = "")]
    etcd_s3_bucket: String,
    /// S3 endpoint URL for slatedb-etcd (required when `--etcd-backend=slatedb`).
    #[arg(long, default_value = "")]
    etcd_s3_endpoint: String,
    #[arg(long, default_value = "us-east-1")]
    etcd_s3_region: String,
    #[arg(long, default_value = "slatedb-etcd")]
    etcd_s3_prefix: String,
    /// Permit HTTP to an isolated object store (lab only).
    #[arg(long, default_value_t = false)]
    etcd_s3_allow_http: bool,
    #[arg(long, default_value = "")]
    etcd_s3_access_key: String,
    #[arg(long, default_value = "")]
    etcd_s3_secret_key: String,
    /// slatedb-etcd peers as `ID=host:port` (repeatable). Empty → single local peer.
    #[arg(long, value_delimiter = ',', num_args = 0..)]
    etcd_peers: Vec<String>,
    /// Override slatedb-etcd image (digest recommended). Empty → pinned image in GATES.md.
    #[arg(long, default_value = "")]
    etcd_image: String,
}

fn main() {
    let cli = Cli::parse();
    let code = match cli.command {
        Command::Version => {
            println!(
                "{}",
                k8s_component::version_text(k8s_component::Component::Kubeadm)
            );
            0
        }
        Command::Init(args) => workflow(Workflow::Init, args),
        Command::Join { endpoint, mut args } => {
            if let Some(endpoint) = endpoint {
                if let Err(err) = apply_endpoint(&mut args, &endpoint) {
                    eprintln!("kubeadm join: {err}");
                    std::process::exit(1);
                }
            }
            workflow(Workflow::Join, args)
        }
        Command::Reset(args) => workflow(Workflow::Reset, args),
        Command::Upgrade { target } => match target {
            UpgradeTarget::Apply(args) => workflow(Workflow::UpgradeApply, args),
            UpgradeTarget::Node(args) => workflow(Workflow::UpgradeNode, args),
        },
    };
    std::process::exit(code);
}

/// `kubeadm join <endpoint>`: the endpoint is the cluster's API address. A
/// joining control plane that passes `--apiserver-advertise-address` keeps
/// its own address; otherwise (workers) the endpoint stands in for it.
fn apply_endpoint(args: &mut WorkflowArgs, endpoint: &str) -> Result<(), String> {
    if args.control_plane_endpoint.is_none() {
        args.control_plane_endpoint = Some(endpoint.to_string());
    }
    if args.apiserver_advertise_address != kubeadm::DEFAULT_ADVERTISE_ADDRESS {
        return Ok(());
    }
    if let Some(rest) = endpoint.strip_prefix('[') {
        let (host, port) = rest
            .split_once("]:")
            .ok_or_else(|| format!("invalid API server address {endpoint}"))?;
        args.apiserver_advertise_address = host.to_string();
        args.apiserver_bind_port = port
            .parse()
            .map_err(|_| format!("invalid API server port in {endpoint}"))?;
        return Ok(());
    }
    let Some((host, port)) = endpoint.rsplit_once(':') else {
        args.apiserver_advertise_address = endpoint.to_string();
        return Ok(());
    };
    if host.is_empty() {
        return Err(format!("invalid API server address {endpoint}"));
    }
    args.apiserver_advertise_address = host.to_string();
    args.apiserver_bind_port = port
        .parse()
        .map_err(|_| format!("invalid API server port in {endpoint}"))?;
    Ok(())
}

fn workflow(workflow: Workflow, args: WorkflowArgs) -> i32 {
    if args.phases {
        println!("{}", workflow.runner().help(workflow.name()));
        return 0;
    }
    if !args.dry_run {
        println!("root: {}", args.root_dir.display());
    }
    let etcd_backend = match EtcdBackend::parse(&args.etcd_backend) {
        Ok(backend) => backend,
        Err(err) => {
            eprintln!("kubeadm {}: {err}", workflow.name());
            return 1;
        }
    };
    let options = RunOptions {
        dry_run: args.dry_run,
        kubernetes_version: args.kubernetes_version.clone(),
        root: args.root_dir,
        node_name: args.node_name,
        advertise_address: args.apiserver_advertise_address,
        bind_port: args.apiserver_bind_port,
        control_plane_endpoint: args.control_plane_endpoint.unwrap_or_default(),
        apiserver_cert_extra_sans: args.apiserver_cert_extra_sans,
        service_cidr: args.service_cidr,
        image_repository: args.image_repository,
        token: args.token.unwrap_or_default(),
        discovery_hash: args.discovery_token_ca_cert_hash.unwrap_or_default(),
        control_plane: args.control_plane,
        certificate_key: args.certificate_key.unwrap_or_default(),
        etcd_backend,
        etcd_member_id: args.etcd_member_id,
        etcd_cluster_id: args.etcd_cluster_id,
        etcd_s3_bucket: args.etcd_s3_bucket,
        etcd_s3_endpoint: args.etcd_s3_endpoint,
        etcd_s3_region: args.etcd_s3_region,
        etcd_s3_prefix: args.etcd_s3_prefix,
        etcd_s3_allow_http: args.etcd_s3_allow_http,
        etcd_s3_access_key: args.etcd_s3_access_key,
        etcd_s3_secret_key: args.etcd_s3_secret_key,
        etcd_peers: args.etcd_peers,
        etcd_image: args.etcd_image,
    ..Default::default()
};
    match execute(workflow, options, &args.filter, &args.skip_phases) {
        Ok(ran) => {
            let mode = if args.dry_run { "dry-run" } else { "ran" };
            println!("{mode} {} ({})", workflow.name(), args.kubernetes_version);
            for phase in ran {
                println!("  {phase}");
            }
            0
        }
        Err(err) => {
            eprintln!("kubeadm {}: {err}", workflow.name());
            1
        }
    }
}
