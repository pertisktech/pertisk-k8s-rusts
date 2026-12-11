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
    let exec_server = match k8s_api::kubelet_server_config(
        &cli.root_dir,
        "127.0.0.1:0".parse().expect("loopback"),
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
    let heartbeat_root = cli.root_dir.clone();
    std::thread::spawn(move || loop {
        std::thread::sleep(Duration::from_secs(10));
        let _ = sync(&heartbeat_root, port);
    });
    // Sync on a timer only. Watching our own Node/Pod objects re-triggered a
    // sync on every write, which turned into a hot loop that pinned the CPU.
    loop {
        std::thread::sleep(Duration::from_secs(cli.sync_interval.max(10)));
        match sync(&cli.root_dir, port) {
            Ok(message) => println!("{message}"),
            Err(err) => eprintln!("kubelet: {err}"),
        }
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
