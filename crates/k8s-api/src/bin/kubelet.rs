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
    // Bind on all interfaces so the apiserver can proxy logs/exec to this
    // node's InternalIP:Port (loopback-only made remote `kubectl logs` hang).
    let exec_server = match k8s_api::kubelet_server_config(
        &cli.root_dir,
        "0.0.0.0:0".parse().expect("any"),
    ) {
        Ok(config) => match k8s_api::spawn_background(config) {
            Ok(server) => {
                eprintln!("kubelet exec listening on {} (HTTP/3)", server.addr);
                Some(server)
            }
            Err(err) => {
                eprintln!("kubelet: exec listener: {err}");
                None
            }
        },
        Err(err) => {
            eprintln!("kubelet: exec listener: {err}");
            None
        }
    };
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
