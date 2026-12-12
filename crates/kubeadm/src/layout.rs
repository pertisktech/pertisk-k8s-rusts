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
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .map_err(|err| PhaseError::new(format!("open {}: {err}", path.display())))?;
    file.write_all(contents.as_bytes())
        .map_err(|err| PhaseError::new(format!("write {}: {err}", path.display())))
}

pub fn read_to_string(path: &Path) -> Result<String, PhaseError> {
    std::fs::read_to_string(path)
        .map_err(|err| PhaseError::new(format!("read {}: {err}", path.display())))
}

pub fn both_exist(left: &Path, right: &Path) -> bool {
    left.is_file() && right.is_file()
}
