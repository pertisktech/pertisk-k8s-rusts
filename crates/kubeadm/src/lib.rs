//! Native kubeadm workflows.
//!
//! Phase order follows `k8s.io/kubernetes/cmd/kubeadm/app/cmd`. `init` writes
//! the control-plane PKI, kubeconfigs, and static pod manifests under the
//! root directory. Phases that upload objects wait for kube-apiserver to
//! accept connections. `reset` removes the local files this command wrote.

mod actions;
mod cluster;
mod kubeconfig;
mod layout;
mod manifests;
mod pki;
mod sealed;

use std::sync::Mutex;

use k8s_phase::{clean_name, Phase, PhaseError, RunData, Runner};
use k8s_release::{highest_supported_version, parse, Version};

pub use layout::{EtcdBackend, RunOptions, DEFAULT_ADVERTISE_ADDRESS, SLATEDB_ETCD_IMAGE};

pub const DEFAULT_KUBERNETES_VERSION: &str = concat!("v", env!("CARGO_PKG_VERSION"));

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Workflow {
    Init,
    Join,
    Reset,
    UpgradeApply,
    UpgradeNode,
}

impl Workflow {
    pub fn name(self) -> &'static str {
        match self {
            Self::Init => "init",
            Self::Join => "join",
            Self::Reset => "reset",
            Self::UpgradeApply => "upgrade apply",
            Self::UpgradeNode => "upgrade node",
        }
    }

    pub fn runner(self) -> Runner {
        let mut runner = Runner::new();
        for phase in self.phases() {
            runner.append_phase(phase);
        }
        runner
    }

    fn phases(self) -> Vec<Phase> {
        match self {
            Self::Init => init_phases(),
            Self::Join => join_phases(),
            Self::Reset => reset_phases(),
            Self::UpgradeApply => upgrade_apply_phases(),
            Self::UpgradeNode => upgrade_node_phases(),
        }
    }
}

/// Shared plan so the caller can read which phases ran after `Runner::run`.
pub struct Plan {
    pub workflow: Workflow,
    pub options: RunOptions,
    pub requested: Version,
    pub ran: Mutex<Vec<String>>,
}

pub fn execute(
    workflow: Workflow,
    options: RunOptions,
    filter: &[String],
    skip: &[String],
) -> Result<Vec<String>, PhaseError> {
    let requested = parse(&options.kubernetes_version).map_err(|err| {
        PhaseError::new(format!(
            "invalid kubernetes version {:?}: {err}",
            options.kubernetes_version
        ))
    })?;
    if requested.major() != 1 {
        return Err(PhaseError::new(format!(
            "kubernetes version {requested} must be v1.x"
        )));
    }
    let supported = supported_release(&[DEFAULT_KUBERNETES_VERSION])?;
    if requested.minor() > supported.minor() {
        return Err(PhaseError::new(format!(
            "kubernetes version {requested} is newer than this kubeadm ({supported})"
        )));
    }

    let mut runner = workflow.runner();
    let plan = std::sync::Arc::new(Plan {
        workflow,
        options,
        requested,
        ran: Mutex::new(Vec::new()),
    });
    let mut expanded = Vec::with_capacity(filter.len());
    for phase in filter {
        expanded.push(runner.expand_selector(phase)?);
    }
    runner.options.filter_phases = expanded;
    runner.options.skip_phases = skip.to_vec();
    bind_plan(&mut runner.phases, "", plan.clone());
    runner.set_run_data(RunData::new(plan.clone()));
    runner.run(&[])?;
    let ran = plan.ran.lock().expect("plan").clone();
    Ok(ran)
}

fn supported_release(candidates: &[&str]) -> Result<Version, PhaseError> {
    highest_supported_version(candidates).map_err(|err| {
        PhaseError::new(format!("release library has no supported version: {err}"))
    })
}

fn run_bound_phase(data: &RunData, path: &str) -> Result<(), PhaseError> {
    let plan = data
        .downcast_ref::<std::sync::Arc<Plan>>()
        .ok_or_else(|| PhaseError::new("workflow plan missing"))?;
    plan.ran.lock().expect("plan").push(path.to_string());
    actions::run(plan, path)
}

fn bind_plan(phases: &mut [Phase], prefix: &str, plan: std::sync::Arc<Plan>) {
    for phase in phases {
        let cleaned = clean_name(&phase.name);
        let path = if prefix.is_empty() {
            cleaned.clone()
        } else {
            format!("{prefix}/{cleaned}")
        };
        if phase.run_all_siblings {
            phase.run = None;
            phase.run_if = None;
        } else {
            let path_for_run = path.clone();
            phase.run = Some(std::sync::Arc::new(move |data: &RunData| {
                run_bound_phase(data, &path_for_run)
            }));
            if plan.workflow == Workflow::Join && worker_phase_skipped(&path) {
                let plan_for_if = plan.clone();
                phase.run_if = Some(std::sync::Arc::new(move |_data: &RunData| {
                    Ok(plan_for_if.options.control_plane)
                }));
            }
        }
        bind_plan(&mut phase.phases, &path, plan.clone());
    }
}

fn worker_phase_skipped(path: &str) -> bool {
    matches!(
        path,
        "control-plane-prepare"
            | "check-etcd"
            | "etcd-join"
            | "control-plane-join"
            | "wait-control-plane"
    ) || path.starts_with("control-plane-prepare/")
        || path.starts_with("control-plane-join/")
}

fn group(name: &str, short: &str, children: Vec<Phase>) -> Phase {
    let mut phase = Phase::new(name, short);
    phase.phases = children;
    phase
}

fn step(name: &str, short: &str) -> Phase {
    Phase::new(name, short)
}

fn siblings(name: &str, short: &str) -> Phase {
    let mut phase = Phase::new(name, short);
    phase.run_all_siblings = true;
    phase
}

fn init_phases() -> Vec<Phase> {
    vec![
        step("preflight", "Run control-plane pre-flight checks"),
        group(
            "certs",
            "Certificate generation",
            vec![
                siblings("all", "Generate all certificates"),
                step("ca", "Generate the self-signed Kubernetes CA"),
                step("apiserver", "Generate the API server serving certificate"),
                step("apiserver-kubelet-client", "Generate the certificate for the API server to connect to kubelet"),
                step("front-proxy-ca", "Generate the front proxy CA"),
                step("front-proxy-client", "Generate the front proxy client certificate"),
                step("etcd-ca", "Generate the etcd CA"),
                step("etcd-server", "Generate the certificate for serving etcd"),
                step("etcd-peer", "Generate the certificate for etcd nodes to communicate"),
                step("etcd-healthcheck-client", "Generate the certificate for liveness probes to healthcheck etcd"),
                step("apiserver-etcd-client", "Generate the certificate the apiserver uses to access etcd"),
                step("sa", "Generate a private key for signing service account tokens"),
            ],
        ),
        group(
            "kubeconfig",
            "Generate all kubeconfig files necessary to establish the control plane",
            vec![
                siblings("all", "Generate all kubeconfig files"),
                step("admin", "Generate a kubeconfig file for the admin"),
                step("super-admin", "Generate a kubeconfig file for the super admin"),
                step("kubelet", "Generate a kubeconfig file for the kubelet"),
                step("controller-manager", "Generate a kubeconfig file for the controller manager"),
                step("scheduler", "Generate a kubeconfig file for the scheduler"),
            ],
        ),
        group(
            "etcd",
            "Generate static Pod manifest file for local etcd",
            vec![step("local", "Generate the static Pod manifest for a local etcd member")],
        ),
        group(
            "control-plane",
            "Generate static Pod manifest files for the control plane",
            vec![
                siblings("all", "Generate all static Pod manifest files"),
                step("apiserver", "Generate the kube-apiserver static Pod manifest"),
                step("controller-manager", "Generate the kube-controller-manager static Pod manifest"),
                step("scheduler", "Generate the kube-scheduler static Pod manifest"),
            ],
        ),
        step("kubelet-start", "Write kubelet settings and start the kubelet"),
        step("wait-control-plane", "Wait for the control plane to start"),
        group(
            "upload-config",
            "Upload the kubeadm and kubelet configuration to a ConfigMap",
            vec![
                siblings("all", "Upload all configuration"),
                step("kubeadm", "Upload the kubeadm ClusterConfiguration"),
                step("kubelet", "Upload the kubelet configuration"),
            ],
        ),
        step("upload-certs", "Upload certificates to kubeadm-certs"),
        step("mark-control-plane", "Mark a node as a control-plane"),
        step("bootstrap-token", "Generate bootstrap tokens"),
        group(
            "kubelet-finalize",
            "Update kubelet settings after TLS bootstrap",
            vec![
                siblings("all", "Run all kubelet-finalize phases"),
                step("enable-client-cert-rotation", "Enable kubelet client certificate rotation"),
            ],
        ),
        group(
            "addon",
            "Install required addons for passing conformance tests",
            vec![
                siblings("all", "Install all addons"),
                step("coredns", "Install the CoreDNS addon"),
                step("kube-proxy", "Install the kube-proxy addon"),
            ],
        ),
        step("show-join-command", "Show the join command"),
    ]
}

fn join_phases() -> Vec<Phase> {
    vec![
        step("preflight [api-server-endpoint]", "Run join pre-flight checks"),
        group(
            "control-plane-prepare",
            "Prepare the machine for serving a control plane",
            vec![
                siblings("all [api-server-endpoint]", "Prepare all control-plane files"),
                step("download-certs [api-server-endpoint]", "Download certificates shared among control-plane nodes"),
                step("certs [api-server-endpoint]", "Generate the certificates for the new control plane"),
                step("kubeconfig [api-server-endpoint]", "Generate the kubeconfig for the new control plane"),
                step("control-plane", "Generate the manifests for the new control plane"),
            ],
        ),
        step("check-etcd", "Check that the etcd cluster is healthy"),
        step("kubelet-start [api-server-endpoint]", "Write kubelet settings and start the kubelet"),
        step("etcd-join", "Join etcd"),
        step("kubelet-wait-bootstrap", "Wait for the kubelet to bootstrap itself"),
        group(
            "control-plane-join",
            "Join a machine as a control plane instance",
            vec![
                siblings("all", "Join all control-plane components"),
                step("etcd", "Add a new local etcd member"),
                step("mark-control-plane", "Mark a node as a control-plane"),
            ],
        ),
        step("wait-control-plane", "Wait for the control plane to start"),
    ]
}

fn reset_phases() -> Vec<Phase> {
    vec![
        step("preflight", "Run reset pre-flight checks"),
        step("remove-etcd-member", "Remove a local etcd member"),
        step("cleanup-node", "Run cleanup node"),
    ]
}

fn upgrade_apply_phases() -> Vec<Phase> {
    vec![
        step("preflight", "Run upgrade pre-flight checks"),
        step("control-plane", "Upgrade the control plane"),
        step("upload-config", "Upload the kubeadm and kubelet configuration"),
        step("kubeconfig", "Upgrade kubeconfig files"),
        step("kubelet-config", "Upgrade the kubelet configuration"),
        step("bootstrap-token", "Configure bootstrap token"),
        step("addon", "Upgrade addons"),
        step("post-upgrade", "Run post-upgrade tasks"),
    ]
}

fn upgrade_node_phases() -> Vec<Phase> {
    vec![
        step("preflight", "Run node upgrade pre-flight checks"),
        step("control-plane", "Upgrade the control plane instance deployed on this node"),
        step("kubeconfig", "Upgrade kubeconfig files"),
        step("kubelet-config", "Upgrade the kubelet configuration"),
        step("addon", "Upgrade addons"),
        step("post-upgrade", "Run post-upgrade tasks"),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dry(version: &str) -> RunOptions {
        RunOptions {
            dry_run: true,
            kubernetes_version: version.to_string(),
            ..RunOptions::default()
        }
    }

    #[test]
    fn init_dry_run_walks_nested_phases_and_skips_sibling_markers() {
        let ran = execute(Workflow::Init, dry("v1.38.0"), &[], &["addon".into()]).unwrap();
        assert_eq!(ran.first().map(String::as_str), Some("preflight"));
        assert!(ran.contains(&"certs/ca".to_string()));
        assert!(ran.contains(&"kubeconfig/admin".to_string()));
        assert!(ran.contains(&"control-plane/apiserver".to_string()));
        assert!(ran.contains(&"show-join-command".to_string()));
        assert!(ran.iter().all(|phase| !phase.contains("/all") && phase != "all"));
        assert!(ran.iter().all(|phase| phase != "addon" && !phase.starts_with("addon/")));
    }

    #[test]
    fn selecting_all_runs_the_parent_group() {
        let ran = execute(
            Workflow::Init,
            dry("v1.38.0"),
            &["certs/all".into()],
            &[],
        )
        .unwrap();
        assert!(ran.contains(&"certs".to_string()));
        assert!(ran.contains(&"certs/sa".to_string()));
        assert!(!ran.iter().any(|phase| phase == "preflight"));
    }

    #[test]
    fn join_requires_a_token_and_a_certificate_key() {
        let mut options = dry("v1.38.0");
        options.dry_run = false;
        options.root = std::env::temp_dir().join(format!("k8s-kubeadm-join-{}", std::process::id()));
        let err = execute(Workflow::Join, options.clone(), &[], &[]).unwrap_err();
        assert!(err.to_string().contains("--token"), "{err}");
        options.token = "abcdef.0123456789abcdef".into();
        options.discovery_hash = "sha256:0123".into();
        options.control_plane = true;
        let err = execute(Workflow::Join, options, &[], &[]).unwrap_err();
        assert!(err.to_string().contains("--certificate-key"), "{err}");
    }

    #[test]
    fn worker_join_uses_the_token_and_registers_the_node() {
        let root = std::env::temp_dir().join(format!(
            "k8s-kubeadm-join-api-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let port = {
            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            socket.local_addr().unwrap().port()
        };
        let options = RunOptions {
            dry_run: false,
            root: root.clone(),
            bind_port: port,
            ..RunOptions::default()
};
        let skip = [
            "wait-control-plane",
            "upload-config",
            "upload-certs",
            "mark-control-plane",
            "addon",
        ]
        .map(str::to_string);
        execute(Workflow::Init, options.clone(), &[], &skip).unwrap();
        let server = k8s_api::spawn_background(
            k8s_api::config_from_root(&root, format!("127.0.0.1:{port}").parse().unwrap()).unwrap(),
        )
        .unwrap();
        execute(
            Workflow::Init,
            options.clone(),
            &[
                "wait-control-plane".into(),
                "upload-config".into(),
                "upload-certs".into(),
                "mark-control-plane".into(),
                "bootstrap-token".into(),
                "addon".into(),
            ],
            &[],
        )
        .unwrap();
        let token = std::fs::read_to_string(root.join("bootstrap-token")).unwrap();
        let hash = crate::pki::ca_cert_hash(&options).unwrap();
        let worker = root.join("worker");
        let mut mismatch = options.clone();
        mismatch.root = worker.join("bad-hash");
        mismatch.node_name = "worker".into();
        mismatch.token = token.trim().to_string();
        mismatch.discovery_hash = "sha256:0000".into();
        let err = execute(Workflow::Join, mismatch, &[], &[]).unwrap_err();
        assert!(err.to_string().contains("does not match"), "{err}");

        let mut join_options = options.clone();
        join_options.root = worker.clone();
        join_options.node_name = "worker".into();
        join_options.token = token.trim().to_string();
        join_options.discovery_hash = hash;
        let ran = execute(Workflow::Join, join_options, &[], &[]).unwrap();
        assert!(ran.contains(&"kubelet-start".to_string()), "{ran:?}");
        assert!(ran.contains(&"kubelet-wait-bootstrap".to_string()), "{ran:?}");
        assert!(
            ran.iter().all(|phase| {
                !phase.starts_with("control-plane")
                    && phase != "check-etcd"
                    && phase != "etcd-join"
                    && phase != "wait-control-plane"
            }),
            "{ran:?}"
        );
        let kubelet_conf = std::fs::read_to_string(worker.join("kubelet.conf")).unwrap();
        assert!(kubelet_conf.contains("system:node:worker"), "{kubelet_conf}");
        let nodes = k8s_api::get(&root.join("admin.conf"), "nodes", "default", None).unwrap();
        assert!(
            nodes.lines().any(|l| l.split_whitespace().take(3).collect::<Vec<_>>() == ["worker", "Ready", "<none>"]),
            "{nodes}"
        );
        drop(server);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn control_plane_join_downloads_certs_and_marks_the_node() {
        let root = std::env::temp_dir().join(format!(
            "k8s-kubeadm-cp-join-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let port = {
            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            socket.local_addr().unwrap().port()
        };
        let options = RunOptions {
            dry_run: false,
            root: root.clone(),
            bind_port: port,
            certificate_key: "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90".into(),
            ..RunOptions::default()
};
        let skip = [
            "wait-control-plane",
            "upload-config",
            "upload-certs",
            "mark-control-plane",
            "addon",
        ]
        .map(str::to_string);
        execute(Workflow::Init, options.clone(), &[], &skip).unwrap();
        let server = k8s_api::spawn_background(
            k8s_api::config_from_root(&root, format!("127.0.0.1:{port}").parse().unwrap()).unwrap(),
        )
        .unwrap();
        execute(
            Workflow::Init,
            options.clone(),
            &["upload-certs".into(), "bootstrap-token".into()],
            &[],
        )
        .unwrap();
        let token = std::fs::read_to_string(root.join("bootstrap-token")).unwrap();
        let hash = crate::pki::ca_cert_hash(&options).unwrap();
        let joined = root.join("control-plane-2");
        let mut wrong = options.clone();
        wrong.root = joined.join("wrong-key");
        wrong.node_name = "control-plane-2".into();
        wrong.token = token.trim().to_string();
        wrong.discovery_hash = hash.clone();
        wrong.control_plane = true;
        wrong.certificate_key = "wrong-key".into();
        let err = execute(Workflow::Join, wrong, &[], &[]).unwrap_err();
        assert!(err.to_string().contains("does not match"), "{err}");

        let mut join_options = options.clone();
        join_options.root = joined.clone();
        join_options.node_name = "control-plane-2".into();
        join_options.token = token.trim().to_string();
        join_options.discovery_hash = hash;
        join_options.control_plane = true;
        let ran = execute(Workflow::Join, join_options, &[], &[]).unwrap();
        assert!(
            ran.contains(&"control-plane-prepare/download-certs".to_string()),
            "{ran:?}"
        );
        assert!(ran.contains(&"control-plane-prepare/certs".to_string()), "{ran:?}");
        assert!(ran.contains(&"etcd-join".to_string()), "{ran:?}");
        assert!(
            ran.contains(&"control-plane-join/mark-control-plane".to_string()),
            "{ran:?}"
        );
        assert!(ran.contains(&"wait-control-plane".to_string()), "{ran:?}");
        let ca = std::fs::read(root.join("pki/ca.crt")).unwrap();
        assert_eq!(std::fs::read(joined.join("pki/ca.crt")).unwrap(), ca);
        assert!(joined.join("pki/ca.key").is_file());
        assert!(joined.join("pki/apiserver.crt").is_file());
        let etcd = std::fs::read_to_string(joined.join("manifests/etcd.yaml")).unwrap();
        assert!(etcd.contains("initial-cluster-state=existing"), "{etcd}");
        assert!(etcd.contains("--name=control-plane-2"), "{etcd}");
        let kubelet_conf = std::fs::read_to_string(joined.join("kubelet.conf")).unwrap();
        assert!(
            kubelet_conf.contains("system:node:control-plane-2"),
            "{kubelet_conf}"
        );
        let nodes = k8s_api::get(&root.join("admin.conf"), "nodes", "default", None).unwrap();
        assert!(
            nodes.lines().any(|l| l.split_whitespace().take(3).collect::<Vec<_>>() == ["control-plane-2", "Ready", "control-plane"]),
            "{nodes}"
        );
        drop(server);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn init_writes_control_plane_files_and_reset_removes_them() {
        let root = std::env::temp_dir().join(format!(
            "k8s-kubeadm-init-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let options = RunOptions {
            dry_run: false,
            root: root.clone(),
            ..RunOptions::default()
};
        let skip = [
            "wait-control-plane",
            "upload-config",
            "upload-certs",
            "mark-control-plane",
            "addon",
        ]
        .map(str::to_string);
        let ran = execute(Workflow::Init, options.clone(), &[], &skip).unwrap();
        assert!(ran.contains(&"certs/ca".to_string()));
        assert!(ran.contains(&"show-join-command".to_string()));
        let ca = std::fs::read(root.join("pki/ca.crt")).unwrap();
        assert!(ca.starts_with(b"-----BEGIN CERTIFICATE-----"));
        assert!(root.join("pki/ca.key").is_file());
        assert!(root.join("pki/apiserver.crt").is_file());
        assert!(root.join("pki/etcd/server.crt").is_file());
        assert!(root.join("pki/sa.pub").is_file());
        let admin = std::fs::read_to_string(root.join("admin.conf")).unwrap();
        assert!(admin.contains("kubernetes-admin"));
        assert!(admin.contains("certificate-authority-data"));
        let manifest = std::fs::read_to_string(root.join("manifests/kube-apiserver.yaml")).unwrap();
        assert!(manifest.contains(&format!("kube-apiserver:{DEFAULT_KUBERNETES_VERSION}")));
        let join = std::fs::read_to_string(root.join("join")).unwrap();
        assert!(join.contains("kubeadm join 127.0.0.1:6443"));
        assert!(join.contains("--discovery-token-ca-cert-hash sha256:"));

        let again = std::fs::read(root.join("pki/ca.crt")).unwrap();
        execute(Workflow::Init, options.clone(), &["certs/ca".into()], &[]).unwrap();
        assert_eq!(again, std::fs::read(root.join("pki/ca.crt")).unwrap());

        execute(Workflow::Reset, options, &[], &[]).unwrap();
        assert!(!root.join("pki/ca.crt").exists());
        assert!(!root.join("admin.conf").exists());
        assert!(!root.join("manifests/kube-apiserver.yaml").exists());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn rejects_a_release_newer_than_this_kubeadm() {
        let err = execute(Workflow::Init, dry("v1.39.0"), &[], &[]).unwrap_err();
        assert!(err.to_string().contains("newer"), "{err}");
    }

    #[test]
    fn init_uploads_and_kubelet_is_visible_to_kubectl() {
        let root = std::env::temp_dir().join(format!(
            "k8s-kubeadm-api-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let port = {
            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            socket.local_addr().unwrap().port()
        };
        let options = RunOptions {
            dry_run: false,
            root: root.clone(),
            bind_port: port,
            ..RunOptions::default()
};
        let skip = [
            "wait-control-plane",
            "upload-config",
            "upload-certs",
            "mark-control-plane",
            "addon",
        ]
        .map(str::to_string);
        execute(Workflow::Init, options.clone(), &[], &skip).unwrap();

        let server = k8s_api::spawn_background(
            k8s_api::config_from_root(&root, format!("127.0.0.1:{port}").parse().unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(server.addr.port(), port);

        execute(
            Workflow::Init,
            options,
            &[
                "wait-control-plane".into(),
                "upload-config".into(),
                "upload-certs".into(),
                "mark-control-plane".into(),
                "bootstrap-token".into(),
                "addon".into(),
            ],
            &[],
        )
        .unwrap();
        let synced = k8s_api::kubelet_sync_once(&root).unwrap();
        assert!(synced.contains("control-plane"), "{synced}");
        let nodes = k8s_api::get(&root.join("admin.conf"), "nodes", "default", None).unwrap();
        assert!(
            nodes.lines().any(|l| l.split_whitespace().take(3).collect::<Vec<_>>() == ["control-plane", "Ready", "control-plane"]),
            "{nodes}"
        );
        let pods = k8s_api::get(&root.join("admin.conf"), "pods", "kube-system", None).unwrap();
        assert!(pods.contains("kube-apiserver"), "{pods}");
        let configmaps =
            k8s_api::get(&root.join("admin.conf"), "configmaps", "kube-system", None).unwrap();
        assert!(configmaps.contains("kubeadm-config"), "{configmaps}");
        drop(server);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn upgrade_apply_moves_one_minor_and_node_follows() {
        let root = std::env::temp_dir().join(format!(
            "k8s-kubeadm-upgrade-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let port = {
            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            socket.local_addr().unwrap().port()
        };
        let mut options = RunOptions {
            dry_run: false,
            root: root.clone(),
            bind_port: port,
            kubernetes_version: "v1.36.0".into(),
            ..RunOptions::default()
};
        let skip = [
            "wait-control-plane",
            "upload-config",
            "upload-certs",
            "mark-control-plane",
            "addon",
        ]
        .map(str::to_string);
        execute(Workflow::Init, options.clone(), &[], &skip).unwrap();
        let manifest = root.join("manifests/kube-apiserver.yaml");
        let before = std::fs::read_to_string(&manifest).unwrap();
        assert!(before.contains("kube-apiserver:v1.36.0"), "{before}");

        let server = k8s_api::spawn_background(
            k8s_api::config_from_root(&root, format!("127.0.0.1:{port}").parse().unwrap()).unwrap(),
        )
        .unwrap();
        execute(
            Workflow::Init,
            options.clone(),
            &["upload-config".into()],
            &[],
        )
        .unwrap();

        options.kubernetes_version = "v1.38.0".into();
        let err = execute(Workflow::UpgradeApply, options.clone(), &[], &[]).unwrap_err();
        assert!(err.to_string().contains("cannot skip minor"), "{err}");
        assert!(std::fs::read_to_string(&manifest)
            .unwrap()
            .contains("kube-apiserver:v1.36.0"));

        options.kubernetes_version = "v1.37.0".into();
        execute(Workflow::UpgradeApply, options.clone(), &[], &[]).unwrap();
        assert!(std::fs::read_to_string(&manifest)
            .unwrap()
            .contains("kube-apiserver:v1.37.0"));

        options.kubernetes_version = "v1.38.0".into();
        let ran = execute(Workflow::UpgradeApply, options.clone(), &[], &[]).unwrap();
        assert!(ran.contains(&"control-plane".to_string()), "{ran:?}");
        assert!(ran.contains(&"post-upgrade".to_string()), "{ran:?}");
        let manifest = std::fs::read_to_string(&manifest).unwrap();
        assert!(manifest.contains("kube-apiserver:v1.38.0"), "{manifest}");
        let recorded = std::fs::read_to_string(root.join("upgrade")).unwrap();
        assert!(recorded.contains("upgraded to v1.38.0"), "{recorded}");
        let client = k8s_api::Client::from_kubeconfig_file(&root.join("admin.conf")).unwrap();
        let config = client
            .get_json("/api/v1/namespaces/kube-system/configmaps/kubeadm-config")
            .unwrap();
        let body = config["data"]["ClusterConfiguration"].as_str().unwrap_or("");
        assert!(body.contains("kubernetesVersion: v1.38.0"), "{body}");

        options.kubernetes_version = "v1.37.0".into();
        let err = execute(Workflow::UpgradeApply, options.clone(), &[], &[]).unwrap_err();
        assert!(err.to_string().contains("cannot downgrade"), "{err}");

        options.kubernetes_version = "v1.38.0".into();
        execute(Workflow::UpgradeNode, options, &[], &[]).unwrap();
        let kubelet = std::fs::read_to_string(root.join("kubelet.yaml")).unwrap();
        assert!(kubelet.contains("rotateCertificates: true"), "{kubelet}");
        drop(server);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn help_lists_the_init_workflow() {
        let mut runner = Workflow::Init.runner();
        let help = runner.help("init");
        assert!(help.contains("preflight"));
        assert!(help.contains("/ca"));
        assert!(!help.contains("/all"));
    }

    #[test]
    fn workflow_names_and_phase_trees() {
        assert_eq!(Workflow::Init.name(), "init");
        assert_eq!(Workflow::Join.name(), "join");
        assert_eq!(Workflow::Reset.name(), "reset");
        assert_eq!(Workflow::UpgradeApply.name(), "upgrade apply");
        assert_eq!(Workflow::UpgradeNode.name(), "upgrade node");

        let init = Workflow::Init.phases();
        assert!(init.iter().any(|p| p.name == "preflight"));
        assert!(init.iter().any(|p| p.name == "certs"));
        assert!(init.iter().any(|p| p.name == "show-join-command"));

        let join = Workflow::Join.phases();
        assert!(join.iter().any(|p| p.name.starts_with("preflight")));
        assert!(join.iter().any(|p| p.name == "control-plane-prepare"));

        let reset = Workflow::Reset.phases();
        assert_eq!(
            reset.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
            ["preflight", "remove-etcd-member", "cleanup-node"]
        );

        let apply = Workflow::UpgradeApply.phases();
        assert!(apply.iter().any(|p| p.name == "control-plane"));
        assert!(apply.iter().any(|p| p.name == "post-upgrade"));

        let node = Workflow::UpgradeNode.phases();
        assert!(node.iter().any(|p| p.name == "kubelet-config"));
        assert!(node.iter().any(|p| p.name == "addon"));
    }

    #[test]
    fn execute_rejects_invalid_and_non_v1_versions() {
        let err = execute(Workflow::Init, dry("not-a-version"), &[], &[]).unwrap_err();
        assert!(err.to_string().contains("invalid kubernetes version"), "{err}");

        let err = execute(Workflow::Init, dry("v2.0.0"), &[], &[]).unwrap_err();
        assert!(err.to_string().contains("must be v1.x"), "{err}");

        let err = supported_release(&[]).unwrap_err();
        assert!(err.to_string().contains("no supported version"), "{err}");

        let err = run_bound_phase(&RunData::new(0u8), "preflight").unwrap_err();
        assert!(err.to_string().contains("workflow plan missing"), "{err}");
    }

    #[test]
    fn join_and_reset_dry_runs_cover_phase_filters() {
        let ran = execute(Workflow::Join, dry("v1.38.0"), &[], &[]).unwrap();
        assert!(ran.contains(&"preflight".to_string()), "{ran:?}");
        assert!(ran.contains(&"kubelet-start".to_string()), "{ran:?}");
        assert!(
            ran.iter().all(|phase| {
                !phase.starts_with("control-plane-prepare")
                    && phase != "check-etcd"
                    && phase != "etcd-join"
                    && !phase.starts_with("control-plane-join")
                    && phase != "wait-control-plane"
            }),
            "{ran:?}"
        );

        let mut control = dry("v1.38.0");
        control.control_plane = true;
        let ran = execute(Workflow::Join, control, &[], &["wait-control-plane".into()]).unwrap();
        assert!(
            ran.contains(&"control-plane-prepare/download-certs".to_string()),
            "{ran:?}"
        );
        assert!(ran.contains(&"etcd-join".to_string()), "{ran:?}");
        assert!(!ran.iter().any(|p| p == "wait-control-plane"), "{ran:?}");

        let ran = execute(Workflow::Reset, dry("v1.38.0"), &[], &[]).unwrap();
        assert_eq!(
            ran,
            vec![
                "preflight".to_string(),
                "remove-etcd-member".to_string(),
                "cleanup-node".to_string()
            ]
        );

        let ran = execute(
            Workflow::UpgradeApply,
            dry("v1.38.0"),
            &["post-upgrade".into()],
            &[],
        )
        .unwrap();
        assert_eq!(ran, vec!["post-upgrade".to_string()]);
    }

    #[test]
    fn show_join_includes_control_plane_certificate_key() {
        let root = std::env::temp_dir().join(format!(
            "k8s-kubeadm-join-cmd-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let options = RunOptions {
            dry_run: false,
            root: root.clone(),
            certificate_key: "shared-control-plane-key".into(),
            ..RunOptions::default()
};
        let skip = [
            "wait-control-plane",
            "upload-config",
            "upload-certs",
            "mark-control-plane",
            "addon",
        ]
        .map(str::to_string);
        execute(Workflow::Init, options.clone(), &[], &skip).unwrap();
        layout::write_text(
            &root.join("certificate-key"),
            "shared-control-plane-key\n",
            true,
        )
        .unwrap();
        execute(
            Workflow::Init,
            options,
            &["show-join-command".into()],
            &[],
        )
        .unwrap();
        let join = std::fs::read_to_string(root.join("join")).unwrap();
        assert!(join.contains("--control-plane --certificate-key shared-control-plane-key"), "{join}");
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(root.join("join")).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        let _ = std::fs::remove_dir_all(&root);
    }

    fn plan(workflow: Workflow, options: RunOptions) -> Plan {
        let requested = parse(&options.kubernetes_version).unwrap();
        Plan {
            workflow,
            options,
            requested,
            ran: Mutex::new(Vec::new()),
        }
    }

    #[test]
    fn actions_cover_upgrade_and_preflight_edge_cases() {
        let root = std::env::temp_dir().join(format!(
            "k8s-kubeadm-actions-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();

        let mut options = RunOptions {
            dry_run: false,
            root: root.clone(),
            ..RunOptions::default()
};

        let err = actions::run(&plan(Workflow::Init, options.clone()), "not-a-phase").unwrap_err();
        assert!(err.to_string().contains("not implemented"), "{err}");

        let mut bad_major = plan(Workflow::Init, options.clone());
        bad_major.requested = parse("v2.0.0").unwrap();
        let err = actions::run(&bad_major, "preflight").unwrap_err();
        assert!(err.to_string().contains("major must be 1"), "{err}");

        let blocker = root.join("as-file");
        std::fs::write(&blocker, "x").unwrap();
        let mut blocked = options.clone();
        blocked.root = blocker.join("child");
        let err = actions::run(&plan(Workflow::Init, blocked), "preflight").unwrap_err();
        assert!(err.to_string().contains("create"), "{err}");

        let mut join = options.clone();
        join.token = "abcdef.0123456789abcdef".into();
        join.discovery_hash = "sha256:0123".into();
        join.node_name = String::new();
        let err = actions::run(&plan(Workflow::Join, join), "preflight").unwrap_err();
        assert!(err.to_string().contains("--node-name"), "{err}");

        let apply = plan(Workflow::UpgradeApply, options.clone());
        let err = actions::run(&apply, "preflight").unwrap_err();
        assert!(err.to_string().contains("run kubeadm init"), "{err}");

        let node = plan(Workflow::UpgradeNode, options.clone());
        let err = actions::run(&node, "preflight").unwrap_err();
        assert!(err.to_string().contains("kubelet.conf"), "{err}");

        layout::write_text(
            &root.join("kubeadm-config.yaml"),
            "apiVersion: kubeadm.k8s.io/v1beta4\nkind: ClusterConfiguration\n",
            false,
        )
        .unwrap();
        let err = actions::run(&plan(Workflow::UpgradeApply, options.clone()), "preflight")
            .unwrap_err();
        assert!(err.to_string().contains("no kubernetesVersion"), "{err}");

        layout::write_text(
            &root.join("kubeadm-config.yaml"),
            "kubernetesVersion: not-semver\n",
            false,
        )
        .unwrap();
        let err = actions::run(&plan(Workflow::UpgradeApply, options.clone()), "preflight")
            .unwrap_err();
        assert!(err.to_string().contains("invalid"), "{err}");

        layout::write_text(
            &root.join("kubeadm-config.yaml"),
            "kubernetesVersion: v1.38.0\n",
            false,
        )
        .unwrap();
        actions::run(&plan(Workflow::UpgradeApply, options.clone()), "preflight").unwrap();

        let err = actions::run(
            &plan(Workflow::UpgradeApply, options.clone()),
            "kubelet-config",
        )
        .unwrap_err();
        assert!(err.to_string().contains("admin.conf is missing"), "{err}");

        actions::run(
            &plan(Workflow::UpgradeNode, options.clone()),
            "kubelet-config",
        )
        .unwrap();
        assert!(root.join("kubelet.yaml").is_file());

        let err = actions::run(&plan(Workflow::UpgradeApply, options.clone()), "addon").unwrap_err();
        assert!(err.to_string().contains("admin.conf is missing"), "{err}");
        actions::run(&plan(Workflow::UpgradeNode, options.clone()), "addon").unwrap();

        actions::run(
            &plan(Workflow::UpgradeNode, options.clone()),
            "control-plane",
        )
        .unwrap();

        let err = actions::run(&plan(Workflow::UpgradeNode, options.clone()), "kubeconfig")
            .unwrap_err();
        assert!(err.to_string().contains("kubelet.conf is missing"), "{err}");

        pki::kubernetes_ca(&options).unwrap();
        layout::write_text(&root.join("kubelet.conf"), "placeholder\n", true).unwrap();
        // Replace placeholder with a real kubelet conf after CA exists.
        let _ = std::fs::remove_file(root.join("kubelet.conf"));
        kubeconfig::kubelet(&options).unwrap();
        actions::run(&plan(Workflow::UpgradeNode, options.clone()), "kubeconfig").unwrap();

        actions::run(
            &plan(Workflow::UpgradeApply, options.clone()),
            "post-upgrade",
        )
        .unwrap();
        assert!(std::fs::read_to_string(root.join("upgrade"))
            .unwrap()
            .contains(&format!("upgraded to {DEFAULT_KUBERNETES_VERSION}")));

        options.root = std::path::PathBuf::from("/");
        let err = actions::run(&plan(Workflow::Init, options), "preflight").unwrap_err();
        assert!(err.to_string().contains("refusing"), "{err}");

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn cluster_helpers_fail_without_live_apiserver_where_possible() {
        let root = std::env::temp_dir().join(format!(
            "k8s-kubeadm-cluster-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("manifests")).unwrap();
        let mut options = RunOptions {
            dry_run: false,
            root: root.clone(),
            ..RunOptions::default()
};

        let err = cluster::download_certs(&options).unwrap_err();
        assert!(err.to_string().contains("--certificate-key"), "{err}");

        layout::write_text(
            &options.manifest("etcd.yaml"),
            "initial-cluster-state=new\n",
            false,
        )
        .unwrap();
        let err = cluster::confirm_etcd_member(&options).unwrap_err();
        assert!(err.to_string().contains("not joining"), "{err}");

        options.certificate_key = "key".into();
        options.token = String::new();
        options.discovery_hash = String::new();
        let err = cluster::download_certs(&options).unwrap_err();
        assert!(err.to_string().contains("--token"), "{err}");

        // Unreadable ClusterConfiguration hits the read-error path in upgrade preflight.
        let config = root.join("kubeadm-config.yaml");
        layout::write_text(&config, "kubernetesVersion: v1.38.0\n", false).unwrap();
        let mut perms = std::fs::metadata(&config).unwrap().permissions();
        use std::os::unix::fs::PermissionsExt;
        perms.set_mode(0o000);
        std::fs::set_permissions(&config, perms).unwrap();
        let err = actions::run(
            &plan(
                Workflow::UpgradeApply,
                RunOptions {
                    dry_run: false,
                    root: root.clone(),
                    ..RunOptions::default()
                },
            ),
            "preflight",
        )
        .unwrap_err();
        assert!(err.to_string().contains("read"), "{err}");
        let mut perms = std::fs::metadata(&config).unwrap().permissions();
        perms.set_mode(0o644);
        std::fs::set_permissions(&config, perms).unwrap();

        std::fs::create_dir_all(root.join("addons")).unwrap();
        layout::write_text(&root.join("addons/coredns.yaml"), ": not yaml\n", false).unwrap();
        // Point admin.conf at a closed port so wait/upload helpers exercise unreachable paths.
        pki::kubernetes_ca(&options).unwrap();
        options.bind_port = {
            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            socket.local_addr().unwrap().port()
        };
        let _ = std::fs::remove_file(root.join("admin.conf"));
        kubeconfig::admin(&options).unwrap();
        let err = cluster::apply_addon(&options, "coredns.yaml").unwrap_err();
        assert!(err.to_string().contains("parse"), "{err}");

        let err = cluster::wait_for_api(&options).unwrap_err();
        assert!(err.to_string().contains("wait-control-plane"), "{err}");

        let err = cluster::check_etcd(&options).unwrap_err();
        assert!(err.to_string().contains("check-etcd"), "{err}");

        let _ = std::fs::remove_dir_all(&root);
    }
}
