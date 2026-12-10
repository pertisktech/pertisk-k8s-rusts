use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;

#[derive(Parser)]
#[command(
    name = "kube-controller-manager",
    about = "Create pods for Deployments and DaemonSets, and Endpoints for Services"
)]
struct Cli {
    #[arg(long, default_value = "kubernetes/admin.conf")]
    kubeconfig: PathBuf,
    #[arg(long)]
    once: bool,
    #[arg(long, default_value_t = 10)]
    sync_interval: u64,
}

fn main() {
    if version_requested() {
        println!(
            "{}",
            k8s_component::version_text(k8s_component::Component::KubeControllerManager)
        );
        return;
    }
    let cli = Cli::parse();
    loop {
        match k8s_api::controller_sync_once(&cli.kubeconfig) {
            Ok(message) => println!("{message}"),
            Err(err) => {
                eprintln!("kube-controller-manager: {err}");
                if cli.once {
                    std::process::exit(1);
                }
            }
        }
        if cli.once {
            return;
        }
        std::thread::sleep(Duration::from_secs(cli.sync_interval));
    }
}

fn version_requested() -> bool {
    std::env::args().skip(1).any(|arg| arg == "--version" || arg == "-V" || arg == "version")
}
