use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;

#[derive(Parser)]
#[command(name = "kube-scheduler", about = "Bind pods that have no node to a Ready node")]
struct Cli {
    #[arg(long, default_value = "kubernetes/admin.conf")]
    kubeconfig: PathBuf,
    #[arg(long)]
    once: bool,
    #[arg(long, default_value_t = 10)]
    sync_interval: u64,
}

fn main() {
    if std::env::args().skip(1).any(|arg| arg == "--version" || arg == "-V" || arg == "version") {
        println!("{}", k8s_component::version_text(k8s_component::Component::KubeScheduler));
        return;
    }
    let cli = Cli::parse();
    loop {
        match k8s_api::scheduler_sync_once(&cli.kubeconfig) {
            Ok(message) => println!("{message}"),
            Err(err) => {
                eprintln!("kube-scheduler: {err}");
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
