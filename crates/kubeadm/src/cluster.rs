use std::time::Duration;

use base64::Engine;
use k8s_api::{ApiError, Client};
use k8s_phase::PhaseError;
use serde_json::json;

use crate::layout::{read_to_string, RunOptions};

pub fn wait_for_api(options: &RunOptions) -> Result<(), PhaseError> {
    let client = admin_client(options)?;
    let mut last = String::from("kube-apiserver did not answer");
    for _ in 0..20 {
        match classify_healthz(client.request("GET", "/healthz", b"", Duration::from_millis(500)))?
        {
            Healthz::Ready => return Ok(()),
            Healthz::Retry(message) => last = message,
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(PhaseError::new(format!(
        "wait-control-plane: {last}. Start kube-apiserver --root-dir {} and run init again.",
        options.root.display()
    )))
}

#[derive(Debug)]
enum Healthz {
    Ready,
    Retry(String),
}

fn classify_healthz(result: Result<(u16, Vec<u8>), ApiError>) -> Result<Healthz, PhaseError> {
    match result {
        Ok((200, body)) if String::from_utf8_lossy(&body).contains("ok") => Ok(Healthz::Ready),
        Ok((status, body)) => Ok(Healthz::Retry(format!(
            "HTTP {status}: {}",
            String::from_utf8_lossy(&body)
        ))),
        Err(ApiError::Unreachable(err)) => Ok(Healthz::Retry(err)),
        Err(err) => Err(phase(err)),
    }
}

pub fn upload_kubeadm_config(options: &RunOptions) -> Result<(), PhaseError> {
    let text = read_to_string(&options.root.join("kubeadm-config.yaml"))?;
    put_configmap(options, "kubeadm-config", "ClusterConfiguration", &text)
}

pub fn upload_kubelet_config(options: &RunOptions) -> Result<(), PhaseError> {
    let text = read_to_string(&options.root.join("kubelet.yaml"))?;
    put_configmap(options, "kubelet-config", "kubelet", &text)
}

const SHARED_CERTS: &[&str] = &[
    "ca.crt",
    "ca.key",
    "apiserver.crt",
    "apiserver.key",
    "apiserver-kubelet-client.crt",
    "apiserver-kubelet-client.key",
    "front-proxy-ca.crt",
    "front-proxy-ca.key",
    "front-proxy-client.crt",
    "front-proxy-client.key",
    "etcd/ca.crt",
    "etcd/ca.key",
    "etcd/server.crt",
    "etcd/server.key",
    "etcd/peer.crt",
    "etcd/peer.key",
    "etcd/healthcheck-client.crt",
    "etcd/healthcheck-client.key",
    "apiserver-etcd-client.crt",
    "apiserver-etcd-client.key",
    "sa.pub",
    "sa.key",
];

const NODE_LOCAL_CERTS: &[&str] = &[
    "apiserver.crt",
    "apiserver.key",
    "etcd/server.crt",
    "etcd/server.key",
    "etcd/peer.crt",
    "etcd/peer.key",
];

pub fn upload_certs(options: &RunOptions) -> Result<(), PhaseError> {
    let mut files = serde_json::Map::new();
    for relative in SHARED_CERTS {
        let bytes = std::fs::read(options.pki(relative)).map_err(|err| {
            PhaseError::new(format!("read {}: {err}", options.pki(relative).display()))
        })?;
        files.insert(
            (*relative).to_string(),
            json!(base64::engine::general_purpose::STANDARD.encode(bytes)),
        );
    }
    let key = match options.certificate_key.trim() {
        "" => crate::sealed::generate_key()?,
        given => given.to_string(),
    };
    let plain = serde_json::to_vec(&files).map_err(|err| PhaseError::new(err.to_string()))?;
    let sealed = crate::sealed::seal(&key, &plain)
        .map_err(|err| PhaseError::new(format!("upload-certs: {err}")))?;
    let mut data = serde_json::Map::new();
    data.insert("encrypted".into(), json!(sealed));
    crate::layout::write_text(&options.root.join("certificate-key"), &format!("{key}\n"), true)?;
    put_secret(options, "kubeadm-certs", "Opaque", data)
}

pub fn download_certs(options: &RunOptions) -> Result<(), PhaseError> {
    let key = options.certificate_key.trim();
    if key.is_empty() {
        return Err(PhaseError::new(
            "control-plane-prepare/download-certs: pass --certificate-key",
        ));
    }
    let (addr, server_name, ca) = discover_verified_ca(options)?;
    let sealed = Client::download_sealed_certs(addr, &server_name, &ca, options.token.trim())
        .map_err(phase)?;
    install_sealed_certs(options, key, &sealed, &ca)
}

fn install_sealed_certs(
    options: &RunOptions,
    key: &str,
    sealed: &str,
    discovery_ca: &str,
) -> Result<(), PhaseError> {
    let plain = crate::sealed::open(key, sealed).map_err(|err| {
        PhaseError::new(format!("control-plane-prepare/download-certs: {err}"))
    })?;
    let files: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(&plain).map_err(|err| {
            PhaseError::new(format!(
                "control-plane-prepare/download-certs: sealed certificates are malformed: {err}"
            ))
        })?;
    for (relative, value) in &files {
        if NODE_LOCAL_CERTS.contains(&relative.as_str()) {
            continue;
        }
        let Some(encoded) = value.as_str() else {
            return Err(PhaseError::new(format!(
                "control-plane-prepare/download-certs: {relative} is missing"
            )));
        };
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded.trim())
            .map_err(|err| {
                PhaseError::new(format!(
                    "control-plane-prepare/download-certs: {relative}: {err}"
                ))
            })?;
        let text = String::from_utf8(bytes).map_err(|err| {
            PhaseError::new(format!(
                "control-plane-prepare/download-certs: {relative}: {err}"
            ))
        })?;
        crate::layout::write_text(
            &options.pki(relative),
            &text,
            relative.ends_with(".key"),
        )?;
    }
    let written = crate::layout::read_to_string(&options.pki("ca.crt"))?;
    if crate::pki::certificate_hash(&written)? != crate::pki::certificate_hash(discovery_ca)? {
        return Err(PhaseError::new(
            "control-plane-prepare/download-certs: downloaded CA does not match discovery",
        ));
    }
    Ok(())
}

pub fn check_etcd(options: &RunOptions) -> Result<(), PhaseError> {
    let client = admin_client(options)?;
    let mut last = String::from("kube-apiserver did not answer");
    for _ in 0..10 {
        match classify_healthz(client.request("GET", "/healthz", b"", Duration::from_millis(500)))?
        {
            Healthz::Ready => return Ok(()),
            Healthz::Retry(message) => last = message,
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(PhaseError::new(format!(
        "check-etcd: {last}; etcd is not healthy"
    )))
}

pub fn join_etcd(options: &RunOptions) -> Result<(), PhaseError> {
    let client = admin_client(options)?;
    let path = "/api/v1/namespaces/kube-system/configmaps/etcd-members";
    let object = etcd_members_object(client.get_json(path), &options.node_name)?;
    client.put_json(path, &object).map_err(phase)?;
    crate::layout::write_text(
        &options.root.join("etcd-member"),
        &format!("{}\n", options.node_name),
        false,
    )
}

fn etcd_members_object(
    existing: Result<serde_json::Value, ApiError>,
    node_name: &str,
) -> Result<serde_json::Value, PhaseError> {
    let mut object = match existing {
        Ok(object) => object,
        Err(ApiError::Status { code: 404, .. }) => json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "etcd-members", "namespace": "kube-system"},
            "data": {}
        }),
        Err(err) => return Err(phase(err)),
    };
    object["data"][node_name] = json!("existing");
    Ok(object)
}

pub fn confirm_etcd_member(options: &RunOptions) -> Result<(), PhaseError> {
    let manifest = read_to_string(&options.manifest("etcd.yaml"))?;
    if !manifest.contains("--initial-cluster-state=existing") {
        return Err(PhaseError::new(
            "control-plane-join/etcd: etcd manifest is not joining an existing cluster",
        ));
    }
    let object = admin_client(options)?
        .get_json("/api/v1/namespaces/kube-system/configmaps/etcd-members")
        .map_err(phase)?;
    if !etcd_member_recorded(&object, &options.node_name) {
        return Err(PhaseError::new(
            "control-plane-join/etcd: etcd member was not recorded",
        ));
    }
    Ok(())
}

fn etcd_member_recorded(object: &serde_json::Value, node_name: &str) -> bool {
    object["data"][node_name].as_str() == Some("existing")
}

pub fn upload_bootstrap_token_best_effort(options: &RunOptions) -> Result<(), PhaseError> {
    let client = admin_client(options)?;
    match bootstrap_healthz(client.request("GET", "/healthz", b"", Duration::from_millis(400)))? {
        BootstrapHealthz::Skip => Ok(()),
        BootstrapHealthz::Upload => upload_bootstrap_token(options),
    }
}

#[derive(Debug)]
enum BootstrapHealthz {
    Skip,
    Upload,
}

fn bootstrap_healthz(result: Result<(u16, Vec<u8>), ApiError>) -> Result<BootstrapHealthz, PhaseError> {
    match result {
        Err(ApiError::Unreachable(_)) => Ok(BootstrapHealthz::Skip),
        Err(err) => Err(phase(err)),
        Ok((status, _)) if status >= 400 => Err(PhaseError::new(format!(
            "bootstrap-token: healthz returned HTTP {status}"
        ))),
        Ok(_) => Ok(BootstrapHealthz::Upload),
    }
}

pub fn upload_bootstrap_token(options: &RunOptions) -> Result<(), PhaseError> {
    let token = read_to_string(&options.root.join("bootstrap-token"))?;
    let Some((id, secret)) = token.trim().split_once('.') else {
        return Err(PhaseError::new("bootstrap token is malformed"));
    };
    let mut data = serde_json::Map::new();
    data.insert("token-id".into(), json!(b64(id.as_bytes())));
    data.insert("token-secret".into(), json!(b64(secret.as_bytes())));
    data.insert(
        "usage-bootstrap-authentication".into(),
        json!(b64(b"true")),
    );
    data.insert("usage-bootstrap-signing".into(), json!(b64(b"true")));
    put_secret(
        options,
        &format!("bootstrap-token-{id}"),
        "bootstrap.kubernetes.io/token",
        data,
    )?;
    upload_cluster_info(options)
}

pub fn upload_cluster_info(options: &RunOptions) -> Result<(), PhaseError> {
    let ca = std::fs::read(options.pki("ca.crt")).map_err(|err| {
        PhaseError::new(format!("read {}: {err}", options.pki("ca.crt").display()))
    })?;
    let server = format!("https://{}", options.api_server());
    let kubeconfig = format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- cluster:\n    certificate-authority-data: {}\n    server: {server}\n  name: \"\"\ncontexts: []\ncurrent-context: \"\"\npreferences: {{}}\n",
        base64::engine::general_purpose::STANDARD.encode(ca)
    );
    let object = json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": "cluster-info", "namespace": "kube-public"},
        "data": {"kubeconfig": kubeconfig}
    });
    admin_client(options)?
        .put_json(
            "/api/v1/namespaces/kube-public/configmaps/cluster-info",
            &object,
        )
        .map_err(phase)?;
    Ok(())
}

pub fn bootstrap_worker(options: &RunOptions) -> Result<(), PhaseError> {
    let kubeconfig_path = options.root.join("kubelet.conf");
    if kubeconfig_path.is_file() {
        return Ok(());
    }
    let (addr, server_name, ca) = discover_verified_ca(options)?;
    let (cert, key, serving) = Client::bootstrap_kubelet_cert(
        addr,
        &server_name,
        &ca,
        options.token.trim(),
        &options.node_name,
    )
    .map_err(phase)?;
    crate::layout::write_text(&options.pki("ca.crt"), &ca, false)?;
    if let Some((serving_cert, serving_key)) = serving {
        crate::layout::write_text(&options.pki("kubelet-serving.crt"), &serving_cert, false)?;
        crate::layout::write_text(&options.pki("kubelet-serving.key"), &serving_key, true)?;
    }
    crate::kubeconfig::kubelet_material(options, &ca, &cert, &key)
}

fn discover_verified_ca(options: &RunOptions) -> Result<(std::net::SocketAddr, String, String), PhaseError> {
    let token = options.token.trim();
    if token.is_empty() || options.discovery_hash.trim().is_empty() {
        return Err(PhaseError::new(
            "join: pass --token and --discovery-token-ca-cert-hash",
        ));
    }
    let addr: std::net::SocketAddr = options.api_server().parse().map_err(|err| {
        PhaseError::new(format!("join: API server address {}: {err}", options.api_server()))
    })?;
    let ca = Client::discover_cluster_ca(addr).map_err(phase)?;
    let got = crate::pki::certificate_hash(&ca)?;
    if !got.eq_ignore_ascii_case(options.discovery_hash.trim()) {
        return Err(PhaseError::new(format!(
            "join: discovery token CA certificate hash {got} does not match {}",
            options.discovery_hash.trim()
        )));
    }
    Ok((addr, tls_server_name(&options.advertise_address), ca))
}

fn tls_server_name(advertise_address: &str) -> String {
    if advertise_address.parse::<std::net::IpAddr>().is_ok() {
        "localhost".to_string()
    } else {
        advertise_address.to_string()
    }
}

pub fn mark_control_plane(options: &RunOptions) -> Result<(), PhaseError> {
    let client = admin_client(options)?;
    let path = format!("/api/v1/nodes/{}", options.node_name);
    let mut node = load_or_empty_node(client.get_json(&path), &options.node_name)?;
    node["metadata"]["labels"]["node-role.kubernetes.io/control-plane"] = json!("");
    node["metadata"]["name"] = json!(options.node_name);
    // Match upstream kubeadm: keep regular workloads off control-plane nodes.
    if !node["spec"].is_object() {
        node["spec"] = json!({});
    }
    let mut taints = node["spec"]["taints"].as_array().cloned().unwrap_or_default();
    if !has_control_plane_taint(&taints) {
        taints.push(json!({
            "key": "node-role.kubernetes.io/control-plane",
            "effect": "NoSchedule"
        }));
    }
    node["spec"]["taints"] = json!(taints);
    client.put_json(&path, &node).map_err(phase)?;
    Ok(())
}

fn has_control_plane_taint(taints: &[serde_json::Value]) -> bool {
    taints.iter().any(|t| {
        t["key"].as_str() == Some("node-role.kubernetes.io/control-plane")
            && t["effect"].as_str() == Some("NoSchedule")
    })
}

fn load_or_empty_node(
    existing: Result<serde_json::Value, ApiError>,
    node_name: &str,
) -> Result<serde_json::Value, PhaseError> {
    match existing {
        Ok(node) => Ok(node),
        Err(ApiError::Status { code: 404, .. }) => Ok(json!({
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": node_name}
        })),
        Err(err) => Err(phase(err)),
    }
}

pub fn apply_addon(options: &RunOptions, file_name: &str) -> Result<(), PhaseError> {
    let path = options.root.join("addons").join(file_name);
    let text = read_to_string(&path)?;
    let mut objects = Vec::new();
    for document in serde_yaml::Deserializer::from_str(&text) {
        let object = <serde_json::Value as serde::Deserialize>::deserialize(document)
            .map_err(|err| PhaseError::new(format!("parse {}: {err}", path.display())))?;
        if !object.is_null() {
            objects.push(object);
        }
    }
    let client = admin_client(options)?;
    for object in &objects {
        let api_path = k8s_api::object_path(object).map_err(PhaseError::new)?;
        client.put_json(&api_path, object).map_err(phase)?;
    }
    Ok(())
}

fn put_configmap(options: &RunOptions, name: &str, key: &str, text: &str) -> Result<(), PhaseError> {
    let object = json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": name, "namespace": "kube-system"},
        "data": {key: text}
    });
    admin_client(options)?
        .put_json(
            &format!("/api/v1/namespaces/kube-system/configmaps/{name}"),
            &object,
        )
        .map_err(phase)?;
    Ok(())
}

fn put_secret(
    options: &RunOptions,
    name: &str,
    secret_type: &str,
    data: serde_json::Map<String, serde_json::Value>,
) -> Result<(), PhaseError> {
    let object = json!({
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {"name": name, "namespace": "kube-system"},
        "type": secret_type,
        "data": data
    });
    admin_client(options)?
        .put_json(
            &format!("/api/v1/namespaces/kube-system/secrets/{name}"),
            &object,
        )
        .map_err(phase)?;
    Ok(())
}

fn admin_client(options: &RunOptions) -> Result<Client, PhaseError> {
    Client::from_kubeconfig_file(&options.root.join("admin.conf")).map_err(phase)
}

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

#[inline(never)]
fn phase(err: impl std::fmt::Display) -> PhaseError {
    PhaseError::new(err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layout::RunOptions;
    use crate::pki;
    use crate::sealed;

    const TEST_KEY: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";

    fn scratch(label: &str) -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!(
            "k8s-kubeadm-cluster-unit-{label}-{}-{}",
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
    fn classify_healthz_covers_retry_and_hard_errors() {
        assert!(matches!(
            classify_healthz(Ok((200, b"ok".to_vec()))).unwrap(),
            Healthz::Ready
        ));
        match classify_healthz(Ok((503, b"nope".to_vec()))).unwrap() {
            Healthz::Retry(message) => assert!(message.contains("HTTP 503"), "{message}"),
            Healthz::Ready => panic!("expected retry"),
        }
        match classify_healthz(Err(ApiError::Unreachable("down".into()))).unwrap() {
            Healthz::Retry(message) => assert_eq!(message, "down"),
            Healthz::Ready => panic!("expected retry"),
        }
        let err = classify_healthz(Err(ApiError::Message("tls".into()))).unwrap_err();
        assert!(err.to_string().contains("tls"), "{err}");
    }

    #[test]
    fn tls_server_name_uses_localhost_for_ips() {
        assert_eq!(tls_server_name("127.0.0.1"), "localhost");
        assert_eq!(tls_server_name("control.example"), "control.example");
    }

    #[test]
    fn install_sealed_certs_validates_bundle_contents() {
        let root = scratch("sealed");
        let options = RunOptions {
            root: root.clone(),
            ..RunOptions::default()
};
        pki::kubernetes_ca(&options).unwrap();
        let ca = std::fs::read_to_string(options.pki("ca.crt")).unwrap();

        let err = install_sealed_certs(&options, TEST_KEY, "!!!", &ca).unwrap_err();
        assert!(err.to_string().contains("malformed") || err.to_string().contains("does not match"), "{err}");

        let sealed = sealed::seal(TEST_KEY, b"not-json").unwrap();
        let err = install_sealed_certs(&options, TEST_KEY, &sealed, &ca).unwrap_err();
        assert!(err.to_string().contains("malformed"), "{err}");

        let sealed = sealed::seal(TEST_KEY, br#"{"ca.crt": null}"#).unwrap();
        let err = install_sealed_certs(&options, TEST_KEY, &sealed, &ca).unwrap_err();
        assert!(err.to_string().contains("missing"), "{err}");

        let sealed = sealed::seal(TEST_KEY, br#"{"ca.crt": "!!!"}"#).unwrap();
        let err = install_sealed_certs(&options, TEST_KEY, &sealed, &ca).unwrap_err();
        assert!(err.to_string().contains("ca.crt"), "{err}");

        let bad_utf8 = base64::engine::general_purpose::STANDARD.encode([0xff, 0xfe]);
        let sealed = sealed::seal(TEST_KEY,
            format!(r#"{{"ca.crt":"{bad_utf8}"}}"#).as_bytes(),
        )
        .unwrap();
        let err = install_sealed_certs(&options, TEST_KEY, &sealed, &ca).unwrap_err();
        assert!(err.to_string().contains("ca.crt"), "{err}");

        let other = scratch("other-ca");
        let other_opts = RunOptions {
            root: other.clone(),
            ..RunOptions::default()
};
        pki::kubernetes_ca(&other_opts).unwrap();
        let other_ca = std::fs::read_to_string(other_opts.pki("ca.crt")).unwrap();
        let encoded = base64::engine::general_purpose::STANDARD.encode(other_ca.as_bytes());
        let sealed = sealed::seal(TEST_KEY,
            format!(r#"{{"ca.crt":"{encoded}"}}"#).as_bytes(),
        )
        .unwrap();
        let err = install_sealed_certs(&options, TEST_KEY, &sealed, &ca).unwrap_err();
        assert!(err.to_string().contains("does not match"), "{err}");

        // Node-local entries are skipped; matching CA installs cleanly.
        let encoded = base64::engine::general_purpose::STANDARD.encode(ca.as_bytes());
        let sealed = sealed::seal(TEST_KEY,
            format!(
                r#"{{"ca.crt":"{encoded}","apiserver.crt":"{encoded}","ca.key":"{encoded}"}}"#
            )
            .as_bytes(),
        )
        .unwrap();
        install_sealed_certs(&options, TEST_KEY, &sealed, &ca).unwrap();
        assert!(!options.pki("apiserver.crt").is_file());
        assert!(options.pki("ca.key").is_file());

        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&other);
    }

    #[test]
    fn upload_certs_requires_local_pki_files() {
        let root = scratch("upload-certs");
        let options = RunOptions {
            root: root.clone(),
            ..RunOptions::default()
};
        std::fs::create_dir_all(options.pki("")).unwrap();
        let err = upload_certs(&options).unwrap_err();
        assert!(err.to_string().contains("read"), "{err}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn upload_certs_refuses_passphrase_keys_before_writing_anything() {
        let root = scratch("upload-certs-weak");
        let options = RunOptions {
            root: root.clone(),
            certificate_key: "control-plane-join-key".into(),
            ..RunOptions::default()
        };
        for relative in SHARED_CERTS {
            crate::layout::write_text(&options.pki(relative), "pem\n", false).unwrap();
        }
        let err = upload_certs(&options).unwrap_err();
        assert!(err.to_string().contains("64 hex"), "{err}");
        assert!(!root.join("certificate-key").exists());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn bootstrap_helpers_cover_local_validation() {
        let root = scratch("bootstrap");
        let options = RunOptions {
            root: root.clone(),
            advertise_address: "not a host".into(),
            token: "abcdef.0123456789abcdef".into(),
            discovery_hash: "sha256:0123".into(),
            ..RunOptions::default()
};
        crate::layout::write_text(&root.join("kubelet.conf"), "present\n", true).unwrap();
        bootstrap_worker(&options).unwrap();

        let err = discover_verified_ca(&options).unwrap_err();
        assert!(err.to_string().contains("API server address"), "{err}");

        crate::layout::write_text(&root.join("bootstrap-token"), "not-a-token\n", true).unwrap();
        let err = upload_bootstrap_token(&options).unwrap_err();
        assert!(err.to_string().contains("malformed"), "{err}");

        let err = upload_cluster_info(&options).unwrap_err();
        assert!(err.to_string().contains("read"), "{err}");

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn phase_wrapper_formats_display() {
        let err = phase("wrapped");
        assert_eq!(err.to_string(), "wrapped");
    }

    #[test]
    fn confirm_etcd_member_requires_a_recorded_member() {
        let root = scratch("confirm-etcd");
        let port = {
            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            socket.local_addr().unwrap().port()
        };
        let options = RunOptions {
            dry_run: false,
            root: root.clone(),
            bind_port: port,
            node_name: "cp-2".into(),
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
        crate::execute(crate::Workflow::Init, options.clone(), &[], &skip).unwrap();
        let server = k8s_api::spawn_background(
            k8s_api::config_from_root(&root, format!("127.0.0.1:{port}").parse().unwrap()).unwrap(),
        )
        .unwrap();
        let mut seed = options.clone();
        seed.node_name = "other".into();
        join_etcd(&seed).unwrap();
        crate::layout::write_text(
            &options.manifest("etcd.yaml"),
            "--initial-cluster-state=existing\n",
            false,
        )
        .unwrap();
        let err = confirm_etcd_member(&options).unwrap_err();
        assert!(err.to_string().contains("was not recorded"), "{err}");
        drop(server);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn etcd_and_node_helpers_cover_error_branches() {
        let created = etcd_members_object(
            Err(ApiError::Status {
                code: 404,
                body: "missing".into(),
            }),
            "cp-2",
        )
        .unwrap();
        assert_eq!(created["data"]["cp-2"], json!("existing"));
        assert!(etcd_member_recorded(&created, "cp-2"));
        assert!(!etcd_member_recorded(&json!({"data": {}}), "cp-2"));

        let err = etcd_members_object(Err(ApiError::Message("boom".into())), "cp-2").unwrap_err();
        assert!(err.to_string().contains("boom"), "{err}");

        let updated = etcd_members_object(Ok(created), "cp-3").unwrap();
        assert_eq!(updated["data"]["cp-3"], json!("existing"));

        let node = load_or_empty_node(
            Err(ApiError::Status {
                code: 404,
                body: "missing".into(),
            }),
            "worker",
        )
        .unwrap();
        assert_eq!(node["metadata"]["name"], json!("worker"));
        let err = load_or_empty_node(Err(ApiError::Message("denied".into())), "worker").unwrap_err();
        assert!(err.to_string().contains("denied"), "{err}");

        assert!(!has_control_plane_taint(&[]));
        assert!(has_control_plane_taint(&[json!({
            "key": "node-role.kubernetes.io/control-plane",
            "effect": "NoSchedule"
        })]));

        assert!(matches!(
            bootstrap_healthz(Err(ApiError::Unreachable("down".into()))).unwrap(),
            BootstrapHealthz::Skip
        ));
        assert!(matches!(
            bootstrap_healthz(Ok((200, b"ok".to_vec()))).unwrap(),
            BootstrapHealthz::Upload
        ));
        let err = bootstrap_healthz(Ok((503, b"no".to_vec()))).unwrap_err();
        assert!(err.to_string().contains("HTTP 503"), "{err}");
        let err = bootstrap_healthz(Err(ApiError::Message("tls".into()))).unwrap_err();
        assert!(err.to_string().contains("tls"), "{err}");
    }
}
