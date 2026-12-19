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
    let cli = Cli::parse_from(k8s_api::filter_component_args(std::env::args()));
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
                // Periodic sync covers watch timeouts/disconnects that otherwise
                // leave pods Pending forever.
                let interval = Duration::from_secs(cli.sync_interval.max(5));
                let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                let stop_tick = stop.clone();
                let kubeconfig = cli.kubeconfig.clone();
                let leader_elect = cli.leader_elect;
                let ticker = std::thread::spawn(move || {
                    while !stop_tick.load(std::sync::atomic::Ordering::Relaxed) {
                        std::thread::sleep(interval);
                        if stop_tick.load(std::sync::atomic::Ordering::Relaxed) {
                            break;
                        }
                        if let Ok(client) = k8s_api::Client::from_kubeconfig_file(&kubeconfig) {
                            if leader_elect {
                                let holder = std::env::var("HOSTNAME")
                                    .unwrap_or_else(|_| "kube-scheduler".into());
                                match k8s_api::acquire_or_renew_lease(
                                    &client,
                                    "kube-system",
                                    "kube-scheduler",
                                    &holder,
                                    15,
                                ) {
                                    Ok(true) => {}
                                    Ok(false) => continue,
                                    Err(_) => continue,
                                }
                            }
                            if let Ok(message) = k8s_api::sync_scheduler(&client) {
                                if message != "scheduler bound 0 pods" {
                                    println!("{message}");
                                }
                            }
                        }
                    }
                });
                let follow_err = client.follow(WATCHES, |client| {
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
                });
                stop.store(true, std::sync::atomic::Ordering::Relaxed);
                let _ = ticker.join();
                if let Err(err) = follow_err {
                    eprintln!("kube-scheduler: {err}");
                }
            }
            Err(err) => eprintln!("kube-scheduler: {err}"),
        }
        std::thread::sleep(Duration::from_secs(cli.sync_interval));
    }
}
