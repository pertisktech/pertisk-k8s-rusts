use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;
use k8s_api::{config_from_root, ServerConfig};

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[derive(Parser)]
#[command(name = "kube-apiserver", about = "Native Kubernetes API on HTTP/3")]
struct Cli {
    /// Directory written by kubeadm init. Certificates are read from pki/.
    #[arg(long, default_value = "kubernetes")]
    root_dir: PathBuf,
    /// UDP address for the HTTP/3 listener (and TCP when --allow-tcp is set).
    #[arg(long, default_value = "127.0.0.1:6443")]
    bind: SocketAddr,
    /// Also serve HTTPS (HTTP/2 + HTTP/1.1) on TCP at the same address for standard clients.
    #[arg(long)]
    allow_tcp: bool,
    /// External etcd v3 members, comma-separated (e.g.
    /// https://10.1.1.39:2379,https://10.1.1.40:2379). Requests fail over to
    /// the next member when a connection dies.
    #[arg(long)]
    etcd_servers: Option<String>,
    /// CA that signed the etcd server certificates (kubeadm: pki/etcd/ca.crt).
    #[arg(long)]
    etcd_cafile: Option<PathBuf>,
    /// Client certificate for etcd (kubeadm: pki/apiserver-etcd-client.crt).
    #[arg(long)]
    etcd_certfile: Option<PathBuf>,
    /// Client key for etcd (kubeadm: pki/apiserver-etcd-client.key).
    #[arg(long)]
    etcd_keyfile: Option<PathBuf>,
    /// Pod network, `v4[,v6]`. Each node gets a /24 (and a /64) from it; every
    /// apiserver of the cluster must use the same value.
    #[arg(long, default_value = k8s_api::ipam::DEFAULT_CLUSTER_CIDR)]
    cluster_cidr: String,
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--version" || arg == "-V" || arg == "version") {
        println!(
            "{}",
            k8s_component::version_text(k8s_component::Component::KubeApiserver)
        );
        return;
    }
    let cli = Cli::parse();
    if let Err(err) = k8s_api::ipam::PodNetwork::parse(&cli.cluster_cidr) {
        eprintln!("kube-apiserver: --cluster-cidr: {err}");
        std::process::exit(2);
    }
    std::env::set_var(k8s_api::ipam::CLUSTER_CIDR_ENV, &cli.cluster_cidr);
    if let Some(ref servers) = cli.etcd_servers {
        std::env::set_var("PERTISK_ETCD_SERVERS", servers);
    }
    for (name, path) in [
        ("PERTISK_ETCD_CAFILE", &cli.etcd_cafile),
        ("PERTISK_ETCD_CERTFILE", &cli.etcd_certfile),
        ("PERTISK_ETCD_KEYFILE", &cli.etcd_keyfile),
    ] {
        if let Some(path) = path {
            std::env::set_var(name, path);
        }
    }
    let config = match config_from_root(&cli.root_dir, cli.bind) {
        Ok(config) => config,
        Err(err) => {
            eprintln!("kube-apiserver: {err}");
            eprintln!("run kubeadm init --root-dir {} first", cli.root_dir.display());
            std::process::exit(1);
        }
    };
    if let Err(err) = serve(config, cli.allow_tcp) {
        eprintln!("kube-apiserver: {err}");
        std::process::exit(1);
    }
}

fn serve(config: ServerConfig, allow_tcp: bool) -> Result<(), k8s_api::ApiError> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(k8s_api::ApiError::message)?;
    runtime.block_on(async move {
        let bind = config.bind;
        let handle = k8s_api::spawn_background_with_tcp(config, allow_tcp)?;
        eprintln!("kube-apiserver listening on {} (HTTP/3)", handle.addr);
        if allow_tcp {
            eprintln!("kube-apiserver listening on {} (TCP HTTP/2 + HTTP/1.1)", handle.addr);
        }
        eprintln!("etcd listening on {} (gRPC)", handle.etcd_addr);
        if handle.addr != bind && bind.port() != 0 {
            eprintln!("kube-apiserver: bound {} instead of {bind}", handle.addr);
        }
        tokio::signal::ctrl_c().await.map_err(k8s_api::ApiError::message)?;
        eprintln!("kube-apiserver shutting down");
        drop(handle);
        Ok(())
    })
}
