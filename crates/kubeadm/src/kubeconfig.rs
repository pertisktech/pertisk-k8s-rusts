use base64::Engine;

use crate::layout::{write_text, RunOptions};
use crate::pki;
use k8s_phase::PhaseError;

pub fn admin(options: &RunOptions) -> Result<(), PhaseError> {
    write_client(
        options,
        "admin.conf",
        "kubernetes-admin",
        &["kubeadm:cluster-admins"],
    )
}

pub fn super_admin(options: &RunOptions) -> Result<(), PhaseError> {
    write_client(
        options,
        "super-admin.conf",
        "kubernetes-super-admin",
        &["system:masters"],
    )
}

pub fn kubelet(options: &RunOptions) -> Result<(), PhaseError> {
    write_client(
        options,
        "kubelet.conf",
        &format!("system:node:{}", options.node_name),
        &["system:nodes"],
    )
}

pub fn controller_manager(options: &RunOptions) -> Result<(), PhaseError> {
    write_client(
        options,
        "controller-manager.conf",
        "system:kube-controller-manager",
        &[],
    )
}

pub fn scheduler(options: &RunOptions) -> Result<(), PhaseError> {
    write_client(options, "scheduler.conf", "system:kube-scheduler", &[])
}

fn write_client(
    options: &RunOptions,
    file_name: &str,
    user: &str,
    organizations: &[&str],
) -> Result<(), PhaseError> {
    let path = options.root.join(file_name);
    if path.is_file() {
        return Ok(());
    }
    let ca = std::fs::read(&options.pki("ca.crt")).map_err(|err| {
        PhaseError::new(format!(
            "read {}: {err}; run the certs/ca phase first",
            options.pki("ca.crt").display()
        ))
    })?;
    let (cert, key) = pki::client_pem(options, user, organizations)?;
    let server = format!("https://{}", options.api_server());
    let yaml = document(&[
        "apiVersion: v1".into(),
        "kind: Config".into(),
        "clusters:".into(),
        "- cluster:".into(),
        format!("    certificate-authority-data: {}", b64(&ca)),
        format!("    server: {server}"),
        "  name: kubernetes".into(),
        "contexts:".into(),
        "- context:".into(),
        "    cluster: kubernetes".into(),
        format!("    user: {user}"),
        format!("  name: {user}@kubernetes"),
        format!("current-context: {user}@kubernetes"),
        "users:".into(),
        format!("- name: {user}"),
        "  user:".into(),
        format!("    client-certificate-data: {}", b64(cert.as_bytes())),
        format!("    client-key-data: {}", b64(key.as_bytes())),
    ]);
    write_text(&path, &yaml, true)
}

pub fn kubelet_material(
    options: &RunOptions,
    ca_pem: &str,
    cert_pem: &str,
    key_pem: &str,
) -> Result<(), PhaseError> {
    let path = options.root.join("kubelet.conf");
    if path.is_file() {
        return Ok(());
    }
    let user = format!("system:node:{}", options.node_name);
    let server = format!("https://{}", options.api_server());
    let yaml = document(&[
        "apiVersion: v1".into(),
        "kind: Config".into(),
        "clusters:".into(),
        "- cluster:".into(),
        format!("    certificate-authority-data: {}", b64(ca_pem.as_bytes())),
        format!("    server: {server}"),
        "  name: kubernetes".into(),
        "contexts:".into(),
        "- context:".into(),
        "    cluster: kubernetes".into(),
        format!("    user: {user}"),
        format!("  name: {user}@kubernetes"),
        format!("current-context: {user}@kubernetes"),
        "users:".into(),
        format!("- name: {user}"),
        "  user:".into(),
        format!("    client-certificate-data: {}", b64(cert_pem.as_bytes())),
        format!("    client-key-data: {}", b64(key_pem.as_bytes())),
    ]);
    write_text(&path, &yaml, true)
}

fn document(lines: &[String]) -> String {
    let mut yaml = lines.join("\n");
    yaml.push('\n');
    yaml
}

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}
