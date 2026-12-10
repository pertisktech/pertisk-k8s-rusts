use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::time::Duration;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "kubectl", about = "Talk to the native HTTP/3 Kubernetes API")]
struct Cli {
    /// kubeconfig written by kubeadm. Defaults to kubernetes/admin.conf.
    #[arg(long, default_value = "kubernetes/admin.conf")]
    kubeconfig: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print the kubectl and API release versions.
    Version,
    /// List or describe objects.
    Get {
        resource: String,
        name: Option<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
    },
    /// Create or replace an object from a YAML file.
    Apply {
        #[arg(short = 'f', long)]
        filename: PathBuf,
    },
    /// Print the log kubelet recorded for a pod.
    Logs {
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        pod: String,
    },
    /// Copy bytes to a port on the kubelet host that owns the pod.
    PortForward {
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        pod: String,
        /// LOCAL:REMOTE, or a single port used for both.
        ports: String,
    },
    /// Run a command in a pod via the apiserver, which proxies it to kubelet.
    Exec {
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        pod: String,
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("--version") || args.first().map(String::as_str) == Some("-V")
    {
        println!("{}", k8s_component::version_text(k8s_component::Component::Kubectl));
        return;
    }
    let cli = Cli::parse();
    let result = match cli.command {
        Command::Version => {
            println!(
                "{}",
                k8s_component::version_text(k8s_component::Component::Kubectl)
            );
            return;
        }
        Command::Get {
            resource,
            name,
            namespace,
        } => k8s_api::get(&cli.kubeconfig, &resource, &namespace, name.as_deref()),
        Command::Apply { filename } => k8s_api::apply_file(&cli.kubeconfig, &filename),
        Command::Logs { namespace, pod } => {
            let client = match k8s_api::Client::from_kubeconfig_file(&cli.kubeconfig) {
                Ok(client) => client,
                Err(err) => {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
            };
            match client.pod_logs(&namespace, &pod) {
                Ok(body) => {
                    let _ = std::io::Write::write_all(&mut std::io::stdout(), &body);
                    return;
                }
                Err(err) => {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
            }
        }
        Command::PortForward {
            namespace,
            pod,
            ports,
        } => {
            let (local, remote) = match parse_forward(&ports) {
                Ok(ports) => ports,
                Err(err) => {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
            };
            if let Err(err) = listen_forward(&cli.kubeconfig, &namespace, &pod, local, remote) {
                eprintln!("kubectl: {err}");
                std::process::exit(1);
            }
            return;
        }
        Command::Exec {
            namespace,
            pod,
            command,
        } => {
            let client = match k8s_api::Client::from_kubeconfig_file(&cli.kubeconfig) {
                Ok(client) => client,
                Err(err) => {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
            };
            match client.exec_pod(&namespace, &pod, &command, k8s_api::native_exec_protocol()) {
                Ok(output) => {
                    let _ = std::io::Write::write_all(&mut std::io::stdout(), &output.stdout);
                    let _ = std::io::Write::write_all(&mut std::io::stderr(), &output.stderr);
                    if !output.message.is_empty() {
                        eprintln!("{}", output.message);
                    }
                    std::process::exit(output.code.into());
                }
                Err(err) => {
                    eprintln!("kubectl: {err}");
                    std::process::exit(1);
                }
            }
        }
    };
    match result {
        Ok(text) => println!("{text}"),
        Err(err) => {
            eprintln!("kubectl: {err}");
            std::process::exit(1);
        }
    }
}

fn parse_forward(spec: &str) -> Result<(u16, u16), String> {
    if let Some((local, remote)) = spec.split_once(':') {
        Ok((
            local.parse().map_err(|err: std::num::ParseIntError| format!("local port: {err}"))?,
            remote.parse().map_err(|err: std::num::ParseIntError| format!("remote port: {err}"))?,
        ))
    } else {
        let port = spec
            .parse()
            .map_err(|err: std::num::ParseIntError| format!("port: {err}"))?;
        Ok((port, port))
    }
}

fn listen_forward(
    kubeconfig: &std::path::Path,
    namespace: &str,
    pod: &str,
    local: u16,
    remote: u16,
) -> Result<(), String> {
    let listener = TcpListener::bind(("127.0.0.1", local)).map_err(|err| err.to_string())?;
    let addr = listener.local_addr().map_err(|err| err.to_string())?;
    eprintln!("Forwarding from {addr} -> 127.0.0.1:{remote}");
    let client = k8s_api::Client::from_kubeconfig_file(kubeconfig).map_err(|err| err.to_string())?;
    for incoming in listener.incoming() {
        let mut socket = incoming.map_err(|err| err.to_string())?;
        let _ = socket.set_read_timeout(Some(Duration::from_secs(2)));
        let mut payload = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            match socket.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => payload.extend_from_slice(&buf[..n]),
                Err(err)
                    if err.kind() == std::io::ErrorKind::TimedOut
                        || err.kind() == std::io::ErrorKind::WouldBlock =>
                {
                    break;
                }
                Err(err) => return Err(err.to_string()),
            }
            if payload.len() > 1024 * 1024 {
                break;
            }
        }
        let response = client
            .port_forward(namespace, pod, remote, &payload)
            .map_err(|err| err.to_string())?;
        socket.write_all(&response).map_err(|err| err.to_string())?;
    }
    Ok(())
}
