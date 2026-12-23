use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;

#[derive(Parser)]
#[command(name = "kubelet", about = "Register this node and its static pods over HTTP/3")]
struct Cli {
    /// Directory written by kubeadm init.
    #[arg(long, default_value = "kubernetes")]
    root_dir: PathBuf,
    /// Sync once and exit. Without this flag, kubelet watches pods and nodes.
    #[arg(long)]
    once: bool,
    /// Seconds to wait before reopening watches after the API disconnects.
    #[arg(long, default_value_t = 10)]
    sync_interval: u64,
    /// Pods this node accepts (node `pods` capacity). Overrides `maxPods` in
    /// `<root-dir>/kubelet.yaml`; default 110.
    #[arg(long)]
    max_pods: Option<u32>,
}



fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--version" || arg == "-V" || arg == "version") {
        println!("{}", k8s_component::version_text(k8s_component::Component::Kubelet));
        return;
    }
    let cli = Cli::parse();
    if let Err(code) = run(cli) {
        std::process::exit(code);
    }
}

fn run(cli: Cli) -> Result<(), i32> {
    if let Some(n) = cli.max_pods.filter(|n| *n > 0) {
        k8s_api::kubelet_set_max_pods(n);
    }
    let exec_server = listen(&cli.root_dir);
    let port = exec_server.as_ref().map(|server| server.addr.port());
    if cli.once {
        return report(sync(&cli.root_dir, port));
    }
    // Sync on a single timer loop (10s minimum) to keep CPU metrics deltas
    // accurate and avoid concurrent syncs or self-triggering watch loops.
    loop {
        match k8s_api::kubelet_start_static_pods(&cli.root_dir) {
            Ok(started) if !started.is_empty() => println!("static pods started: {}", started.join(", ")),
            Ok(_) => {}
            Err(err) => eprintln!("kubelet: {err}"),
        }
        match sync(&cli.root_dir, port) {
            Ok(message) => println!("{message}"),
            Err(err) => eprintln!("kubelet: {err}"),
        }
        let rotated = k8s_api::kubelet_rotate_logs(&cli.root_dir);
        if rotated > 0 {
            println!("rotated {rotated} container log(s)");
        }
        std::thread::sleep(Duration::from_secs(cli.sync_interval.max(10)));
    }
}

/// The kubelet port: HTTP/3 for the apiserver's exec/logs proxy and HTTPS on
/// TCP for `/metrics/resource` and `/stats/summary` (metrics-server), on one
/// port number advertised as `daemonEndpoints.kubeletEndpoint`. Binds all
/// interfaces so the apiserver can reach this node's InternalIP (loopback-only
/// made remote `kubectl logs` hang).
fn listen(root: &std::path::Path) -> Option<k8s_api::ServerHandle> {
    let mut last_error = String::new();
    for _ in 0..5 {
        let port = std::net::TcpListener::bind("0.0.0.0:0")
            .and_then(|listener| listener.local_addr())
            .map(|addr| addr.port())
            .unwrap_or(0);
        let config = match k8s_api::kubelet_server_config(root, ([0, 0, 0, 0], port).into()) {
            Ok(config) => config,
            Err(err) => {
                eprintln!("kubelet: exec listener: {err}");
                return None;
            }
        };
        match k8s_api::spawn_background_with_tcp(config, true) {
            Ok(server) => {
                eprintln!("kubelet listening on {} (HTTP/3, HTTPS)", server.addr);
                return Some(server);
            }
            Err(err) => last_error = err.to_string(),
        }
    }
    eprintln!("kubelet: exec listener: {last_error}");
    None
}

fn sync(root: &std::path::Path, port: Option<u16>) -> Result<String, k8s_api::ApiError> {
    match port {
        Some(port) => k8s_api::kubelet_sync_serving(root, port),
        None => k8s_api::kubelet_sync_once(root),
    }
}

fn report(result: Result<String, k8s_api::ApiError>) -> Result<(), i32> {
    match result {
        Ok(message) => {
            println!("{message}");
            Ok(())
        }
        Err(err) => {
            eprintln!("kubelet: {err}");
            Err(1)
        }
    }
}
