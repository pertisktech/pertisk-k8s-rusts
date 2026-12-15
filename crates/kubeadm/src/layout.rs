use std::path::{Path, PathBuf};

use k8s_phase::PhaseError;

pub const DEFAULT_ROOT: &str = "kubernetes";
pub const DEFAULT_NODE_NAME: &str = "control-plane";
pub const DEFAULT_ADVERTISE_ADDRESS: &str = "127.0.0.1";
pub const DEFAULT_BIND_PORT: u16 = 6443;
pub const DEFAULT_SERVICE_CIDR: &str = "10.96.0.0/12";
pub const DEFAULT_IMAGE_REPOSITORY: &str = "registry.k8s.io";
pub const ETCD_VERSION: &str = "3.7.3-0";
pub const COREDNS_VERSION: &str = "v1.15.0";

#[derive(Debug, Clone)]
pub struct RunOptions {
    pub dry_run: bool,
    pub kubernetes_version: String,
    pub root: PathBuf,
    pub node_name: String,
    pub advertise_address: String,
    pub bind_port: u16,
    pub service_cidr: String,
    pub image_repository: String,
    /// Bootstrap token `kubeadm join` presents to the apiserver.
    pub token: String,
    /// `sha256:` discovery hash of the cluster CA public key.
    pub discovery_hash: String,
    /// Join this node as another control plane.
    pub control_plane: bool,
    /// Decrypts the certificates uploaded by `kubeadm init`.
    pub certificate_key: String,
}

impl Default for RunOptions {
    fn default() -> Self {
        Self {
            dry_run: false,
            kubernetes_version: crate::DEFAULT_KUBERNETES_VERSION.to_string(),
            root: PathBuf::from(DEFAULT_ROOT),
            node_name: DEFAULT_NODE_NAME.to_string(),
            advertise_address: DEFAULT_ADVERTISE_ADDRESS.to_string(),
            bind_port: DEFAULT_BIND_PORT,
            service_cidr: DEFAULT_SERVICE_CIDR.to_string(),
            image_repository: DEFAULT_IMAGE_REPOSITORY.to_string(),
            token: String::new(),
            discovery_hash: String::new(),
            control_plane: false,
            certificate_key: String::new(),
        }
    }
}

impl RunOptions {
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn pki(&self, relative: &str) -> PathBuf {
        self.root.join("pki").join(relative)
    }

    pub fn manifest(&self, name: &str) -> PathBuf {
        self.root.join("manifests").join(name)
    }

    pub fn api_server(&self) -> String {
        let host = &self.advertise_address;
        if host.contains(':') {
            format!("[{host}]:{}", self.bind_port)
        } else {
            format!("{host}:{}", self.bind_port)
        }
    }

    pub fn image(&self, name: &str, tag: &str) -> String {
        format!("{}/{name}:{tag}", self.image_repository)
    }
}

pub fn image_tag(version: &str) -> String {
    if version.starts_with('v') {
        version.to_string()
    } else {
        format!("v{version}")
    }
}

/// First usable address of an IPv4 service CIDR. `10.96.0.0/12` becomes `10.96.0.1`.
/// Dual-stack lists (`v4,v6`) use the first (IPv4) CIDR.
pub fn kubernetes_service_ip(cidr: &str) -> String {
    let cidr = cidr.split(',').next().unwrap_or(cidr).trim();
    let Some((address, _)) = cidr.split_once('/') else {
        return "10.96.0.1".to_string();
    };
    let Ok(ip) = address.parse::<std::net::Ipv4Addr>() else {
        return "10.96.0.1".to_string();
    };
    let octets = ip.octets();
    format!(
        "{}.{}.{}.{}",
        octets[0],
        octets[1],
        octets[2],
        octets[3].saturating_add(1)
    )
}

pub fn ensure_safe_root(root: &Path) -> Result<(), PhaseError> {
    if root.as_os_str().is_empty() || root == Path::new("/") || root == Path::new(".") {
        return Err(PhaseError::new(format!(
            "refusing to use {} as the Kubernetes directory",
            root.display()
        )));
    }
    Ok(())
}

pub fn write_text(path: &Path, contents: &str, secret: bool) -> Result<(), PhaseError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|err| {
            PhaseError::new(format!("create {}: {err}", parent.display()))
        })?;
    }
    if secret {
        write_secret(path, contents)
    } else {
        std::fs::write(path, contents)
            .map_err(|err| PhaseError::new(format!("write {}: {err}", path.display())))
    }
}

fn write_secret(path: &Path, contents: &str) -> Result<(), PhaseError> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .map_err(|err| PhaseError::new(format!("open {}: {err}", path.display())))?;
    write_all_at(path, &mut file, contents.as_bytes())
}

fn write_all_at(path: &Path, file: &mut impl std::io::Write, contents: &[u8]) -> Result<(), PhaseError> {
    file.write_all(contents)
        .map_err(|err| PhaseError::new(format!("write {}: {err}", path.display())))
}

pub fn read_to_string(path: &Path) -> Result<String, PhaseError> {
    std::fs::read_to_string(path)
        .map_err(|err| PhaseError::new(format!("read {}: {err}", path.display())))
}

pub fn both_exist(left: &Path, right: &Path) -> bool {
    left.is_file() && right.is_file()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(label: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!(
            "k8s-kubeadm-layout-{label}-{}-{}",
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
    fn run_options_paths_and_api_server_formatting() {
        let mut options = RunOptions::default();
        assert_eq!(options.root(), Path::new(DEFAULT_ROOT));
        assert_eq!(options.pki("ca.crt"), PathBuf::from("kubernetes/pki/ca.crt"));
        assert_eq!(
            options.manifest("etcd.yaml"),
            PathBuf::from("kubernetes/manifests/etcd.yaml")
        );
        assert_eq!(options.api_server(), "127.0.0.1:6443");
        assert_eq!(
            options.image("etcd", "3.7.3-0"),
            "registry.k8s.io/etcd:3.7.3-0"
        );

        options.advertise_address = "2001:db8::1".into();
        assert_eq!(options.api_server(), "[2001:db8::1]:6443");
    }

    #[test]
    fn image_tag_and_service_ip_helpers() {
        assert_eq!(image_tag("v1.38.0"), "v1.38.0");
        assert_eq!(image_tag("1.38.0"), "v1.38.0");
        assert_eq!(kubernetes_service_ip("10.96.0.0/12"), "10.96.0.1");
        assert_eq!(kubernetes_service_ip("10.96.0.0/12,fd00::/108"), "10.96.0.1");
        assert_eq!(kubernetes_service_ip("not-a-cidr"), "10.96.0.1");
        assert_eq!(kubernetes_service_ip("fd00::/108"), "10.96.0.1");
    }

    #[test]
    fn ensure_safe_root_rejects_dangerous_paths() {
        assert!(ensure_safe_root(Path::new("kubernetes")).is_ok());
        for bad in ["", "/", "."] {
            let err = ensure_safe_root(Path::new(bad)).unwrap_err();
            assert!(err.to_string().contains("refusing"), "{err}");
        }
    }

    #[test]
    fn write_text_and_both_exist() {
        let root = scratch("write");
        let plain = root.join("plain.txt");
        let secret = root.join("secret/key.pem");
        write_text(&plain, "hello\n", false).unwrap();
        write_text(&secret, "private\n", true).unwrap();
        assert_eq!(read_to_string(&plain).unwrap(), "hello\n");
        assert_eq!(read_to_string(&secret).unwrap(), "private\n");
        assert!(both_exist(&plain, &secret));
        assert!(!both_exist(&plain, &root.join("missing")));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn write_text_reports_filesystem_errors() {
        let root = scratch("fs-err");
        std::fs::create_dir_all(&root).unwrap();
        let blocker = root.join("blocker");
        std::fs::write(&blocker, "file").unwrap();
        let err = write_text(&blocker.join("child.txt"), "x", false).unwrap_err();
        assert!(err.to_string().contains("create"), "{err}");

        std::fs::create_dir_all(root.join("as-dir")).unwrap();
        let err = write_text(&root.join("as-dir"), "x", false).unwrap_err();
        assert!(err.to_string().contains("write"), "{err}");

        let err = write_secret(&root.join("as-dir"), "secret").unwrap_err();
        assert!(err.to_string().contains("open"), "{err}");

        struct FailWrite;
        impl std::io::Write for FailWrite {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("disk full"))
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let err = write_all_at(Path::new("secret.pem"), &mut FailWrite, b"x").unwrap_err();
        assert!(err.to_string().contains("write"), "{err}");
        let _ = std::fs::remove_dir_all(&root);
    }
}
