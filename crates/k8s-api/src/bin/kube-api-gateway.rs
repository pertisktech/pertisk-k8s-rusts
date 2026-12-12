use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;

#[derive(Parser)]
#[command(
    name = "kube-api-gateway",
    about = "TCP HTTP/2+1.1 front that proxies Go clients onto the native HTTP/3 API"
)]
struct Cli {
    /// Directory with pki/apiserver.{crt,key} and pki/ca.crt (same as kube-apiserver).
    #[arg(long, default_value = "/etc/kubernetes")]
    root_dir: PathBuf,
    /// TCP listen address for Go clients (HTTPS).
    #[arg(long, default_value = "[::]:6443")]
    listen: SocketAddr,
    /// Local HTTP/3 apiserver address.
    #[arg(long, default_value = "127.0.0.1:6443")]
    upstream: SocketAddr,
    /// Kubeconfig used for upstream mTLS (admin or dedicated gateway identity).
    #[arg(long, default_value = "/etc/kubernetes/admin.conf")]
    kubeconfig: PathBuf,
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args
        .iter()
        .any(|arg| arg == "--version" || arg == "-V" || arg == "version")
    {
        println!("kube-api-gateway {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    let cli = Cli::parse();
    if let Err(err) = k8s_api::run_gateway(k8s_api::GatewayConfig {
        listen: cli.listen,
        upstream: cli.upstream,
        kubeconfig: cli.kubeconfig,
        root_dir: cli.root_dir,
    }) {
        eprintln!("kube-api-gateway: {err}");
        std::process::exit(1);
    }
}
