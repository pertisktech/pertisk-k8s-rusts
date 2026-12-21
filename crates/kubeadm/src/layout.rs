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
/// Pinned digests: see `examples/slatedb-etcd/GATES.md`.
pub const SLATEDB_ETCD_IMAGE: &str =
    "ghcr.io/slatedb/slatedb-etcd@sha256:ef9a2a5467cab3c6f5031be99bedb0f373316ca4c3a048b8b738affb66600d23";

/// Datastore binary written into the etcd static Pod.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EtcdBackend {
    /// Stock etcd (registry.k8s.io/etcd).
    #[default]
    Etcd,
    /// slatedb-etcd (Rust etcd v3 API + shared S3 state). Lab / new clusters only.
    Slatedb,
}

impl EtcdBackend {
    pub fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "etcd" | "stock" | "go" => Ok(Self::Etcd),
            "slatedb" | "slatedb-etcd" | "rust" => Ok(Self::Slatedb),
            other => Err(format!(
                "unknown --etcd-backend {other:?}; expected etcd or slatedb"
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct RunOptions {
    pub dry_run: bool,
    pub kubernetes_version: String,
    pub root: PathBuf,
    pub node_name: String,
    pub advertise_address: String,
    pub bind_port: u16,
    /// `host:port` every kubeconfig and join targets (a VIP or load balancer
    /// for several control planes). Empty → this node's advertise address.
    pub control_plane_endpoint: String,
    /// Extra apiserver certificate SANs (IPs or DNS names).
    pub apiserver_cert_extra_sans: Vec<String>,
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
    /// Stock etcd (default) or slatedb-etcd.
    pub etcd_backend: EtcdBackend,
    /// Numeric member ID for slatedb-etcd (`--id`).
    pub etcd_member_id: u64,
    /// Shared `--cluster-id` for slatedb-etcd.
    pub etcd_cluster_id: String,
    /// S3 bucket (required when `etcd_backend` is Slatedb).
    pub etcd_s3_bucket: String,
    /// S3 endpoint URL (required when `etcd_backend` is Slatedb).
    pub etcd_s3_endpoint: String,
    pub etcd_s3_region: String,
    pub etcd_s3_prefix: String,
    pub etcd_s3_allow_http: bool,
    pub etcd_s3_access_key: String,
    pub etcd_s3_secret_key: String,
    /// Repeatable `ID=host:port` peer map for slatedb-etcd. Empty → local single peer.
    pub etcd_peers: Vec<String>,
    /// Override image reference for slatedb-etcd (digest recommended).
    pub etcd_image: String,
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
            control_plane_endpoint: String::new(),
            apiserver_cert_extra_sans: Vec::new(),
            service_cidr: DEFAULT_SERVICE_CIDR.to_string(),
            image_repository: DEFAULT_IMAGE_REPOSITORY.to_string(),
            token: String::new(),
            discovery_hash: String::new(),
            control_plane: false,
            certificate_key: String::new(),
            etcd_backend: EtcdBackend::Etcd,
            etcd_member_id: 1,
            etcd_cluster_id: "pertisk".into(),
            etcd_s3_bucket: String::new(),
            etcd_s3_endpoint: String::new(),
            etcd_s3_region: "us-east-1".into(),
            etcd_s3_prefix: "slatedb-etcd".into(),
            etcd_s3_allow_http: false,
            etcd_s3_access_key: String::new(),
            etcd_s3_secret_key: String::new(),
            etcd_peers: Vec::new(),
            etcd_image: String::new(),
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

    /// The cluster's API address: `--control-plane-endpoint` when set (a
    /// bare host gets the bind port), else this node's advertise address.
    pub fn api_server(&self) -> String {
        let endpoint = self.control_plane_endpoint.trim();
        if !endpoint.is_empty() {
            let (host, port) = split_host_port(endpoint);
            return join_host_port(host, port.unwrap_or(self.bind_port));
        }
        join_host_port(&self.advertise_address, self.bind_port)
    }

    /// Host part of [`Self::api_server`] (for certificate SANs).
    pub fn api_server_host(&self) -> String {
        split_host_port(&self.api_server()).0.to_string()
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
    service_ip_at(cidr, 1)
}

/// Cluster DNS (`kube-dns`) address: the tenth IPv4 service address, as upstream
/// kubeadm. `10.96.0.0/12` becomes `10.96.0.10`.
pub fn cluster_dns_ip(cidr: &str) -> String {
    service_ip_at(cidr, 10)
}

fn service_ip_at(cidr: &str, offset: u32) -> String {
    let fallback = std::net::Ipv4Addr::from(u32::from(std::net::Ipv4Addr::new(10, 96, 0, 0)) + offset);
    let cidr = cidr.split(',').next().unwrap_or(cidr).trim();
    let Some((address, _)) = cidr.split_once('/') else {
        return fallback.to_string();
    };
    let Ok(ip) = address.parse::<std::net::Ipv4Addr>() else {
        return fallback.to_string();
    };
    std::net::Ipv4Addr::from(u32::from(ip).saturating_add(offset)).to_string()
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
    use std::os::unix::fs::PermissionsExt;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))
        .map_err(|err| PhaseError::new(format!("chmod {}: {err}", path.display())))?;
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

/// `host[:port]`, `[v6]:port`, or a bare IPv6 address.
pub fn split_host_port(text: &str) -> (&str, Option<u16>) {
    if let Some(rest) = text.strip_prefix('[') {
        if let Some((host, port)) = rest.split_once("]:") {
            return (host, port.parse().ok());
        }
        return (rest.trim_end_matches(']'), None);
    }
    match text.rsplit_once(':') {
        Some((host, port)) if !host.contains(':') => (host, port.parse().ok()),
        _ => (text, None),
    }
}

fn join_host_port(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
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
    fn control_plane_endpoint_overrides_advertise_address() {
        let mut options = RunOptions {
            advertise_address: "10.0.0.12".into(),
            ..RunOptions::default()
        };
        options.control_plane_endpoint = "10.0.0.100".into();
        assert_eq!(options.api_server(), "10.0.0.100:6443");
        options.control_plane_endpoint = "lb.example:7443".into();
        assert_eq!(options.api_server(), "lb.example:7443");
        assert_eq!(options.api_server_host(), "lb.example");
        options.control_plane_endpoint = "[fd00::100]:6443".into();
        assert_eq!(options.api_server(), "[fd00::100]:6443");
        assert_eq!(options.api_server_host(), "fd00::100");
        options.control_plane_endpoint = "fd00::100".into();
        assert_eq!(options.api_server(), "[fd00::100]:6443");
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
        assert_eq!(cluster_dns_ip("10.96.0.0/12"), "10.96.0.10");
        assert_eq!(cluster_dns_ip("172.20.0.0/16,fd00::/108"), "172.20.0.10");
        assert_eq!(cluster_dns_ip("fd00::/108"), "10.96.0.10");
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
