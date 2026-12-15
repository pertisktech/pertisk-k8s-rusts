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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layout::{write_text, RunOptions};
    use crate::pki;

    fn scratch(label: &str) -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!(
            "k8s-kubeadm-kubeconfig-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        root
    }

    #[test]
    fn admin_requires_the_cluster_ca() {
        let root = scratch("missing-ca");
        let options = RunOptions {
            root: root.clone(),
            ..RunOptions::default()
        };
        let err = admin(&options).unwrap_err();
        assert!(err.to_string().contains("certs/ca"), "{err}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn kubelet_material_skips_when_the_file_exists() {
        let root = scratch("material");
        let options = RunOptions {
            root: root.clone(),
            ..RunOptions::default()
        };
        pki::kubernetes_ca(&options).unwrap();
        write_text(&options.root.join("kubelet.conf"), "already\n", true).unwrap();
        kubelet_material(&options, "ca", "cert", "key").unwrap();
        assert_eq!(
            std::fs::read_to_string(options.root.join("kubelet.conf")).unwrap(),
            "already\n"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn kubelet_material_writes_a_client_config() {
        let root = scratch("write-material");
        let options = RunOptions {
            root: root.clone(),
            node_name: "worker".into(),
            advertise_address: "10.0.0.1".into(),
            bind_port: 8443,
            ..RunOptions::default()
        };
        kubelet_material(&options, "-----BEGIN CERTIFICATE-----\nCA\n-----END CERTIFICATE-----\n", "cert", "key")
            .unwrap();
        let conf = std::fs::read_to_string(options.root.join("kubelet.conf")).unwrap();
        assert!(conf.contains("system:node:worker"), "{conf}");
        assert!(conf.contains("https://10.0.0.1:8443"), "{conf}");
        let _ = std::fs::remove_dir_all(&root);
    }
}
