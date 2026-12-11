use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;

#[derive(Parser)]
#[command(
    name = "kube-proxy",
    about = "Forward TCP and UDP services and write kube-proxy-rules"
)]
struct Cli {
    #[arg(long, default_value = "kubernetes/admin.conf")]
    kubeconfig: PathBuf,
    #[arg(long, default_value = "kubernetes")]
    root_dir: PathBuf,
    /// Write rules once and exit. Without this flag, rewrite them on watch events.
    #[arg(long, conflicts_with = "cluster_ip_alias")]
    once: bool,
    /// Add each ClusterIP to the loopback interface and listen on ClusterIP:port. Needs root.
    /// The aliases are removed when kube-proxy gets Ctrl-C or SIGTERM.
    #[arg(long)]
    cluster_ip_alias: bool,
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
    let options = k8s_api::ProxyOptions {
        cluster_ip_alias: cli.cluster_ip_alias,
    };
    if cli.once {
        match k8s_api::proxy_sync_once(&cli.kubeconfig, &cli.root_dir, options) {
            Ok(message) => print!("{message}"),
            Err(err) => {
                eprintln!("kube-proxy: {err}");
                std::process::exit(1);
            }
        }
        return;
    }
    if cli.cluster_ip_alias {
        remove_aliases_on_stop(cli.root_dir.clone());
    }
    loop {
        match k8s_api::Client::from_kubeconfig_file(&cli.kubeconfig) {
            Ok(client) => {
                eprintln!("kube-proxy watching the API");
                if let Err(err) = client.follow(WATCHES, |_client| {
                    let message = k8s_api::proxy_sync_once(&cli.kubeconfig, &cli.root_dir, options)?;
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

/// Wait for Ctrl-C or SIGTERM on a helper thread, then remove the ClusterIP aliases and exit.
fn remove_aliases_on_stop(root: PathBuf) {
    std::thread::spawn(move || {
        let runtime = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(err) => {
                eprintln!("kube-proxy: cannot watch for stop signals: {err}");
                return;
            }
        };
        runtime.block_on(async {
            let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = async {
                    match terminate.as_mut() {
                        Some(signal) => { signal.recv().await; }
                        None => std::future::pending::<()>().await,
                    }
                } => {}
            }
        });
        k8s_api::remove_cluster_ip_aliases(&root);
        eprintln!("kube-proxy removed ClusterIP aliases");
        std::process::exit(0);
    });
}
