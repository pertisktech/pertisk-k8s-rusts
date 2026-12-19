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
    /// Sync once from a list and exit. Without this flag, reconcile on HTTP/3 watches.
    #[arg(long)]
    once: bool,
    /// Seconds to wait before reopening watches after the API disconnects.
    #[arg(long, default_value_t = 10)]
    sync_interval: u64,
    /// Enable coordination.k8s.io/v1 Lease leader election for HA multi-master setups.
    #[arg(long)]
    leader_elect: bool,
}

const WATCHES: &[&str] = &[
    "/apis/apps/v1/deployments",
    "/apis/apps/v1/daemonsets",
    "/apis/apps/v1/statefulsets",
    "/apis/batch/v1/jobs",
    "/api/v1/services",
];

fn main() {
    if version_requested() {
        println!(
            "{}",
            k8s_component::version_text(k8s_component::Component::KubeControllerManager)
        );
        return;
    }
    let cli = Cli::parse_from(k8s_api::filter_component_args(std::env::args()));
    if cli.once {
        match k8s_api::controller_sync_once(&cli.kubeconfig) {
            Ok(message) => println!("{message}"),
            Err(err) => {
                eprintln!("kube-controller-manager: {err}");
                std::process::exit(1);
            }
        }
        return;
    }
    let resync_kubeconfig = cli.kubeconfig.clone();
    let resync_leader = cli.leader_elect;
    let resync_secs = cli.sync_interval.max(10);
    std::thread::spawn(move || loop {
        std::thread::sleep(Duration::from_secs(resync_secs));
        if let Ok(client) = k8s_api::Client::from_kubeconfig_file(&resync_kubeconfig) {
            if resync_leader {
                let holder = std::env::var("HOSTNAME").unwrap_or_else(|_| "controller-manager".into());
                if !k8s_api::acquire_or_renew_lease(&client, "kube-system", "kube-controller-manager", &holder, 15).unwrap_or(false) {
                    continue;
                }
            }
            let _ = k8s_api::sync_controllers(&client);
        }
    });
    loop {
        match k8s_api::Client::from_kubeconfig_file(&cli.kubeconfig) {
            Ok(client) => {
                eprintln!("kube-controller-manager watching the API");
                if let Err(err) = client.follow(WATCHES, |client| {
                    if cli.leader_elect {
                        let holder = std::env::var("HOSTNAME").unwrap_or_else(|_| "controller-manager".into());
                        if !k8s_api::acquire_or_renew_lease(client, "kube-system", "kube-controller-manager", &holder, 15)? {
                            return Ok(());
                        }
                    }
                    let message = k8s_api::sync_controllers(client)?;
                    println!("{message}");
                    Ok(())
                }) {
                    eprintln!("kube-controller-manager: {err}");
                }
            }
            Err(err) => eprintln!("kube-controller-manager: {err}"),
        }
        std::thread::sleep(Duration::from_secs(cli.sync_interval));
    }
}

fn version_requested() -> bool {
    std::env::args().skip(1).any(|arg| arg == "--version" || arg == "-V" || arg == "version")
}
