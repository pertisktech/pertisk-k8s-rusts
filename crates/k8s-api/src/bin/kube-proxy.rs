use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;

#[derive(Parser)]
#[command(
    name = "kube-proxy",
    about = "Write service forwarding rules from Endpoints"
)]
struct Cli {
    #[arg(long, default_value = "kubernetes/admin.conf")]
    kubeconfig: PathBuf,
    #[arg(long, default_value = "kubernetes")]
    root_dir: PathBuf,
    #[arg(long)]
    once: bool,
    #[arg(long, default_value_t = 10)]
    sync_interval: u64,
}

fn main() {
    if std::env::args().skip(1).any(|arg| arg == "--version" || arg == "-V" || arg == "version") {
        println!("{}", k8s_component::version_text(k8s_component::Component::KubeProxy));
        return;
    }
    let cli = Cli::parse();
    loop {
        match k8s_api::proxy_sync_once(&cli.kubeconfig, &cli.root_dir) {
            Ok(message) => print!("{message}"),
            Err(err) => {
                eprintln!("kube-proxy: {err}");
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
