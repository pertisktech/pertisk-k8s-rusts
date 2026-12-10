use std::io::Read;
use std::path::Path;

use k8s_phase::PhaseError;

use crate::kubeconfig;
use crate::layout::{self, ensure_safe_root, write_text, RunOptions};
use crate::manifests;
use crate::pki;
use crate::Plan;

const GROUPS: &[&str] = &[
    "certs",
    "kubeconfig",
    "etcd",
    "control-plane",
    "upload-config",
    "kubelet-finalize",
    "addon",
    "control-plane-prepare",
    "control-plane-join",
];

pub fn run(plan: &Plan, path: &str) -> Result<(), PhaseError> {
    if path == "preflight" {
        return preflight(plan);
    }
    if plan.options.dry_run {
        return Ok(());
    }
    let upgrade = matches!(
        plan.workflow,
        crate::Workflow::UpgradeApply | crate::Workflow::UpgradeNode
    );
    if GROUPS.contains(&path) && !upgrade {
        return Ok(());
    }
    let options = &plan.options;
    match path {
        "certs/ca" => pki::kubernetes_ca(options),
        "certs/apiserver" => pki::apiserver(options),
        "certs/apiserver-kubelet-client" => pki::apiserver_kubelet_client(options),
        "certs/front-proxy-ca" => pki::front_proxy_ca(options),
        "certs/front-proxy-client" => pki::front_proxy_client(options),
        "certs/etcd-ca" => pki::etcd_ca(options),
        "certs/etcd-server" => pki::etcd_server(options),
        "certs/etcd-peer" => pki::etcd_peer(options),
        "certs/etcd-healthcheck-client" => pki::etcd_healthcheck_client(options),
        "certs/apiserver-etcd-client" => pki::apiserver_etcd_client(options),
        "certs/sa" => pki::service_account(options),
        "kubeconfig/admin" => kubeconfig::admin(options),
        "kubeconfig/super-admin" => kubeconfig::super_admin(options),
        "kubeconfig/kubelet" => kubeconfig::kubelet(options),
        "kubeconfig/controller-manager" => kubeconfig::controller_manager(options),
        "kubeconfig/scheduler" => kubeconfig::scheduler(options),
        "etcd/local" => manifests::etcd(options),
        "control-plane/apiserver" => manifests::apiserver(options),
        "control-plane/controller-manager" => manifests::controller_manager(options),
        "control-plane/scheduler" => manifests::scheduler(options),
        "kubelet-start" => {
            manifests::kubelet_config(options, false)?;
            if plan.workflow == crate::Workflow::Join {
                crate::cluster::bootstrap_worker(options)?;
            }
            Ok(())
        }
        "wait-control-plane" => crate::cluster::wait_for_api(options),
        "upload-config/kubeadm" => {
            manifests::cluster_configuration(options)?;
            crate::cluster::upload_kubeadm_config(options)
        }
        "upload-config/kubelet" => crate::cluster::upload_kubelet_config(options),
        "upload-certs" => crate::cluster::upload_certs(options),
        "mark-control-plane" => crate::cluster::mark_control_plane(options),
        "bootstrap-token" => {
            write_token(options)?;
            crate::cluster::upload_bootstrap_token_best_effort(options)
        }
        "kubelet-finalize/enable-client-cert-rotation" => manifests::kubelet_config(options, true),
        "addon/coredns" => {
            manifests::coredns(options)?;
            crate::cluster::apply_addon(options, "coredns.yaml")
        }
        "addon/kube-proxy" => {
            manifests::kube_proxy(options)?;
            crate::cluster::apply_addon(options, "kube-proxy.yaml")
        }
        "show-join-command" => show_join(options),
        "kubelet-wait-bootstrap" => {
            k8s_api::kubelet_sync_once(&options.root).map_err(|err| PhaseError::new(err.to_string()))?;
            Ok(())
        }
        "control-plane-prepare/download-certs" => crate::cluster::download_certs(options),
        "control-plane-prepare/certs" => prepare_control_plane_certs(options),
        "control-plane-prepare/kubeconfig" => prepare_control_plane_kubeconfig(options),
        "control-plane-prepare/control-plane" => prepare_control_plane_manifests(options),
        "check-etcd" => crate::cluster::check_etcd(options),
        "etcd-join" => crate::cluster::join_etcd(options),
        "control-plane-join/etcd" => crate::cluster::confirm_etcd_member(options),
        "control-plane-join/mark-control-plane" => crate::cluster::mark_control_plane(options),
        "remove-etcd-member" => remove_tree(&options.root.join("etcd-data")),
        "cleanup-node" => cleanup(options),
        "control-plane" => upgrade_control_plane(plan),
        "upload-config" => {
            manifests::cluster_configuration(options)?;
            crate::cluster::upload_kubeadm_config(options)
        }
        "kubeconfig" => upgrade_kubeconfig(plan),
        "kubelet-config" => {
            manifests::kubelet_config(options, true)?;
            if options.root.join("admin.conf").is_file() {
                crate::cluster::upload_kubelet_config(options)
            } else if plan.workflow == crate::Workflow::UpgradeApply {
                Err(PhaseError::new("kubelet-config: admin.conf is missing"))
            } else {
                Ok(())
            }
        }
        "addon" => upgrade_addon(plan),
        "post-upgrade" => {
            let version = layout::image_tag(&options.kubernetes_version);
            let line = format!("upgraded to {version}\n");
            write_text(&options.root.join("upgrade"), &line, false)?;
            println!("upgraded to {version}");
            Ok(())
        }
        other => Err(PhaseError::new(format!(
            "{other}: native action is not implemented"
        ))),
    }
}

fn preflight(plan: &Plan) -> Result<(), PhaseError> {
    if plan.requested.major() != 1 {
        return Err(PhaseError::new("preflight: kubernetes major must be 1"));
    }
    if plan.options.dry_run {
        return Ok(());
    }
    ensure_safe_root(&plan.options.root)?;
    if plan.workflow == crate::Workflow::Join
        && (plan.options.token.trim().is_empty() || plan.options.discovery_hash.trim().is_empty())
    {
        return Err(PhaseError::new(
            "preflight: pass --token and --discovery-token-ca-cert-hash",
        ));
    }
    if plan.workflow == crate::Workflow::Join && plan.options.node_name.trim().is_empty() {
        return Err(PhaseError::new("preflight: pass --node-name for the worker"));
    }
    if plan.workflow == crate::Workflow::Join
        && plan.options.control_plane
        && plan.options.certificate_key.trim().is_empty()
    {
        return Err(PhaseError::new(
            "preflight: pass --certificate-key to join a control plane",
        ));
    }
    if matches!(
        plan.workflow,
        crate::Workflow::UpgradeApply | crate::Workflow::UpgradeNode
    ) {
        return upgrade_preflight(plan);
    }
    if matches!(plan.workflow, crate::Workflow::Init | crate::Workflow::Join) {
        std::fs::create_dir_all(&plan.options.root).map_err(|err| {
            PhaseError::new(format!(
                "create {}: {err}",
                plan.options.root.display()
            ))
        })?;
    }
    Ok(())
}

fn write_token(options: &RunOptions) -> Result<(), PhaseError> {
    let path = options.root.join("bootstrap-token");
    if path.is_file() {
        return Ok(());
    }
    let token = format!("{}.{}", token_part(6), token_part(16));
    write_text(&path, &token, true)
}

fn show_join(options: &RunOptions) -> Result<(), PhaseError> {
    let token = layout::read_to_string(&options.root.join("bootstrap-token"))?;
    let hash = pki::ca_cert_hash(options)?;
    let command = format!(
        "kubeadm join {} --token {} --discovery-token-ca-cert-hash {}",
        options.api_server(),
        token.trim(),
        hash
    );
    let mut text = command.clone();
    if let Ok(key) = layout::read_to_string(&options.root.join("certificate-key")) {
        let key = key.trim();
        if !key.is_empty() {
            text.push('\n');
            text.push_str(&command);
            text.push_str(" --control-plane --certificate-key ");
            text.push_str(key);
        }
    }
    write_text(&options.root.join("join"), &format!("{text}\n"), false)?;
    println!("{text}");
    Ok(())
}

fn token_part(len: usize) -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let bytes = random_bytes(len);
    bytes
        .into_iter()
        .map(|byte| ALPHABET[(byte as usize) % ALPHABET.len()] as char)
        .collect()
}

fn random_bytes(len: usize) -> Vec<u8> {
    let mut bytes = vec![0u8; len];
    let mut file = std::fs::File::open("/dev/urandom").expect("urandom");
    file.read_exact(&mut bytes).expect("urandom");
    bytes
}

fn prepare_control_plane_certs(options: &RunOptions) -> Result<(), PhaseError> {
    pki::apiserver(options)?;
    pki::apiserver_kubelet_client(options)?;
    pki::front_proxy_client(options)?;
    pki::etcd_server(options)?;
    pki::etcd_peer(options)?;
    pki::etcd_healthcheck_client(options)?;
    pki::apiserver_etcd_client(options)?;
    pki::service_account(options)
}

fn prepare_control_plane_kubeconfig(options: &RunOptions) -> Result<(), PhaseError> {
    kubeconfig::admin(options)?;
    kubeconfig::super_admin(options)?;
    kubeconfig::controller_manager(options)?;
    kubeconfig::scheduler(options)
}

fn prepare_control_plane_manifests(options: &RunOptions) -> Result<(), PhaseError> {
    manifests::etcd(options)?;
    manifests::apiserver(options)?;
    manifests::controller_manager(options)?;
    manifests::scheduler(options)
}

fn upgrade_preflight(plan: &Plan) -> Result<(), PhaseError> {
    ensure_safe_root(&plan.options.root)?;
    let config = plan.options.root.join("kubeadm-config.yaml");
    let kubelet = plan.options.root.join("kubelet.conf");
    if plan.workflow == crate::Workflow::UpgradeApply && !config.is_file() {
        return Err(PhaseError::new(
            "preflight: run kubeadm init before upgrade apply",
        ));
    }
    if plan.workflow == crate::Workflow::UpgradeNode && !config.is_file() && !kubelet.is_file() {
        return Err(PhaseError::new("preflight: this node has no kubelet.conf"));
    }
    if config.is_file() {
        let current = cluster_version(&config)?;
        if plan.requested.less_than(&current) {
            return Err(PhaseError::new(format!(
                "preflight: cannot downgrade from {current} to {}",
                plan.requested
            )));
        }
        if plan.requested.minor() > current.minor().saturating_add(1) {
            return Err(PhaseError::new(format!(
                "preflight: cannot skip minor versions from {current} to {}",
                plan.requested
            )));
        }
    }
    Ok(())
}

fn cluster_version(path: &Path) -> Result<k8s_release::Version, PhaseError> {
    let text = std::fs::read_to_string(path)
        .map_err(|err| PhaseError::new(format!("read {}: {err}", path.display())))?;
    for line in text.lines() {
        let Some(value) = line.trim().strip_prefix("kubernetesVersion:") else {
            continue;
        };
        return k8s_release::parse(value.trim()).map_err(|err| {
            PhaseError::new(format!(
                "preflight: kubernetesVersion in {} is invalid: {err}",
                path.display()
            ))
        });
    }
    Err(PhaseError::new(format!(
        "preflight: {} has no kubernetesVersion",
        path.display()
    )))
}

fn upgrade_control_plane(plan: &Plan) -> Result<(), PhaseError> {
    let options = &plan.options;
    if plan.workflow == crate::Workflow::UpgradeNode
        && !options.root.join("manifests/kube-apiserver.yaml").is_file()
    {
        return Ok(());
    }
    manifests::etcd(options)?;
    manifests::apiserver(options)?;
    manifests::controller_manager(options)?;
    manifests::scheduler(options)?;
    Ok(())
}

fn upgrade_kubeconfig(plan: &Plan) -> Result<(), PhaseError> {
    if plan.workflow == crate::Workflow::UpgradeNode {
        if !plan.options.root.join("kubelet.conf").is_file() {
            return Err(PhaseError::new("kubeconfig: kubelet.conf is missing"));
        }
        return kubeconfig::kubelet(&plan.options);
    }
    kubeconfig::admin(&plan.options)?;
    kubeconfig::super_admin(&plan.options)?;
    kubeconfig::kubelet(&plan.options)?;
    kubeconfig::controller_manager(&plan.options)?;
    kubeconfig::scheduler(&plan.options)?;
    Ok(())
}

fn upgrade_addon(plan: &Plan) -> Result<(), PhaseError> {
    manifests::coredns(&plan.options)?;
    manifests::kube_proxy(&plan.options)?;
    if plan.options.root.join("admin.conf").is_file() {
        crate::cluster::apply_addon(&plan.options, "coredns.yaml")?;
        crate::cluster::apply_addon(&plan.options, "kube-proxy.yaml")?;
        return Ok(());
    }
    if plan.workflow == crate::Workflow::UpgradeApply {
        return Err(PhaseError::new("addon: admin.conf is missing"));
    }
    Ok(())
}

fn cleanup(options: &RunOptions) -> Result<(), PhaseError> {
    ensure_safe_root(&options.root)?;
    for relative in [
        "pki",
        "manifests",
        "addons",
        "etcd-data",
        "admin.conf",
        "super-admin.conf",
        "kubelet.conf",
        "controller-manager.conf",
        "scheduler.conf",
        "kubelet.yaml",
        "kubeadm-config.yaml",
        "bootstrap-token",
        "join",
        "certificate-key",
        "etcd-member",
    ] {
        remove_tree(&options.root.join(relative))?;
    }
    Ok(())
}

fn remove_tree(path: &Path) -> Result<(), PhaseError> {
    if !path.exists() {
        return Ok(());
    }
    let result = if path.is_dir() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    };
    result.map_err(|err| PhaseError::new(format!("remove {}: {err}", path.display())))
}
