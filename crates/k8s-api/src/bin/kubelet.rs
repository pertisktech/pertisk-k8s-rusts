use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;

#[derive(Parser)]
#[command(name = "kubelet", about = "Register this node and its static pods over HTTP/3")]
struct Cli {
    /// Directory written by kubeadm init.
    #[arg(long, default_value = "kubernetes")]
    root_dir: PathBuf,
    /// Sync once and exit. Without this flag, kubelet repeats the sync until interrupted.
    #[arg(long)]
    once: bool,
    /// Seconds between syncs when --once is not set.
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
    loop {
        let synced = match port {
            Some(port) => k8s_api::kubelet_sync_serving(&cli.root_dir, port),
            None => k8s_api::kubelet_sync_once(&cli.root_dir),
        };
        match synced {
            Ok(message) => println!("{message}"),
            Err(err) => {
                eprintln!("kubelet: {err}");
                if cli.once {
                    return Err(1);
                }
            }
        }
        if cli.once {
            return Ok(());
        }
        std::thread::sleep(Duration::from_secs(cli.sync_interval));
    }
}
