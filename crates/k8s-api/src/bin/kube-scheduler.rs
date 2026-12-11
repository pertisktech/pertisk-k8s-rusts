use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;

#[derive(Parser)]
#[command(name = "kube-scheduler", about = "Bind pods that have no node to a Ready node")]
struct Cli {
    #[arg(long, default_value = "kubernetes/admin.conf")]
    kubeconfig: PathBuf,
    /// Bind once and exit. Without this flag, bind when a pod or node watch event arrives.
    #[arg(long)]
    once: bool,
    /// Seconds to wait before reopening watches after the API disconnects.
    #[arg(long, default_value_t = 10)]
    sync_interval: u64,
    /// Enable coordination.k8s.io/v1 Lease leader election for HA multi-master setups.
    #[arg(long)]
    leader_elect: bool,
}

const WATCHES: &[&str] = &["/api/v1/pods", "/api/v1/nodes"];

fn main() {
    if std::env::args().skip(1).any(|arg| arg == "--version" || arg == "-V" || arg == "version") {
        println!("{}", k8s_component::version_text(k8s_component::Component::KubeScheduler));
        return;
    }
    let cli = Cli::parse();
    if cli.once {
        match k8s_api::scheduler_sync_once(&cli.kubeconfig) {
            Ok(message) => println!("{message}"),
            Err(err) => {
                eprintln!("kube-scheduler: {err}");
                std::process::exit(1);
            }
        }
        return;
    }
    loop {
        match k8s_api::Client::from_kubeconfig_file(&cli.kubeconfig) {
            Ok(client) => {
                eprintln!("kube-scheduler watching the API");
                if let Err(err) = client.follow(WATCHES, |client| {
                    if cli.leader_elect {
                        let holder = std::env::var("HOSTNAME").unwrap_or_else(|_| "kube-scheduler".into());
                        if !k8s_api::acquire_or_renew_lease(client, "kube-system", "kube-scheduler", &holder, 15)? {
                            return Ok(());
                        }
                    }
                    let message = k8s_api::sync_scheduler(client)?;
                    if message != "scheduler bound 0 pods" {
                        println!("{message}");
                    }
                    Ok(())
                }) {
                    eprintln!("kube-scheduler: {err}");
                }
            }
            Err(err) => eprintln!("kube-scheduler: {err}"),
        }
        std::thread::sleep(Duration::from_secs(cli.sync_interval));
    }
}
