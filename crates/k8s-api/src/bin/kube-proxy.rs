use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;

#[derive(Parser)]
#[command(
    name = "kube-proxy",
    about = "Forward TCP services and write kube-proxy-rules"
)]
struct Cli {
    #[arg(long, default_value = "kubernetes/admin.conf")]
    kubeconfig: PathBuf,
    #[arg(long, default_value = "kubernetes")]
    root_dir: PathBuf,
    /// Write rules once and exit. Without this flag, rewrite them on watch events.
    #[arg(long)]
    once: bool,
    /// Seconds to wait before reopening watches after the API disconnects.
    #[arg(long, default_value_t = 10)]
    sync_interval: u64,
}

const WATCHES: &[&str] = &["/api/v1/services", "/api/v1/endpoints"];

fn main() {
    if std::env::args().skip(1).any(|arg| arg == "--version" || arg == "-V" || arg == "version") {
        println!("{}", k8s_component::version_text(k8s_component::Component::KubeProxy));
        return;
    }
    let cli = Cli::parse();
    if cli.once {
        match k8s_api::proxy_sync_once(&cli.kubeconfig, &cli.root_dir) {
            Ok(message) => print!("{message}"),
            Err(err) => {
                eprintln!("kube-proxy: {err}");
                std::process::exit(1);
            }
        }
        return;
    }
    loop {
        match k8s_api::Client::from_kubeconfig_file(&cli.kubeconfig) {
            Ok(client) => {
                eprintln!("kube-proxy watching the API");
                if let Err(err) = client.follow(WATCHES, |_client| {
                    let message = k8s_api::proxy_sync_once(&cli.kubeconfig, &cli.root_dir)?;
                    print!("{message}");
                    Ok(())
                }) {
                    eprintln!("kube-proxy: {err}");
                }
            }
            Err(err) => eprintln!("kube-proxy: {err}"),
        }
        std::thread::sleep(Duration::from_secs(cli.sync_interval));
    }
}
