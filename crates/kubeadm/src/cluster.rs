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
        match client.request("GET", "/healthz", b"", Duration::from_millis(500)) {
            Ok((200, body)) if String::from_utf8_lossy(&body).contains("ok") => return Ok(()),
            Ok((status, body)) => {
                last = format!("HTTP {status}: {}", String::from_utf8_lossy(&body));
            }
            Err(ApiError::Unreachable(err)) => last = err,
            Err(err) => return Err(phase(err)),
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(PhaseError::new(format!(
        "wait-control-plane: {last}. Start kube-apiserver --root-dir {} and run init again.",
        options.root.display()
    )))
}

pub fn upload_kubeadm_config(options: &RunOptions) -> Result<(), PhaseError> {
    let text = read_to_string(&options.root.join("kubeadm-config.yaml"))?;
    put_configmap(options, "kubeadm-config", "ClusterConfiguration", &text)
}

pub fn upload_kubelet_config(options: &RunOptions) -> Result<(), PhaseError> {
    let text = read_to_string(&options.root.join("kubelet.yaml"))?;
    put_configmap(options, "kubelet-config", "kubelet", &text)
}

pub fn upload_certs(options: &RunOptions) -> Result<(), PhaseError> {
    let mut data = serde_json::Map::new();
    for relative in [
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
    ] {
        let bytes = std::fs::read(options.pki(relative)).map_err(|err| {
            PhaseError::new(format!("read {}: {err}", options.pki(relative).display()))
        })?;
        let key = relative.replace('/', "-");
        data.insert(
            key,
            json!(base64::engine::general_purpose::STANDARD.encode(bytes)),
        );
    }
    put_secret(options, "kubeadm-certs", "Opaque", data)
}

pub fn upload_bootstrap_token_best_effort(options: &RunOptions) -> Result<(), PhaseError> {
    let client = admin_client(options)?;
    match client.request("GET", "/healthz", b"", Duration::from_millis(400)) {
        Err(ApiError::Unreachable(_)) => Ok(()),
        Err(err) => Err(phase(err)),
        Ok((status, _)) if status >= 400 => {
            Err(PhaseError::new(format!("bootstrap-token: healthz returned HTTP {status}")))
        }
        Ok(_) => upload_bootstrap_token(options),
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
    let token = options.token.trim();
    if token.is_empty() || options.discovery_hash.trim().is_empty() {
        return Err(PhaseError::new(
            "join: pass --token and --discovery-token-ca-cert-hash",
        ));
    }
    let addr: std::net::SocketAddr = options.api_server().parse().map_err(|err| {
        PhaseError::new(format!("join: API server address {}: {err}", options.api_server()))
    })?;
    let ca = k8s_api::Client::discover_cluster_ca(addr).map_err(phase)?;
    let got = crate::pki::certificate_hash(&ca)?;
    if !got.eq_ignore_ascii_case(options.discovery_hash.trim()) {
        return Err(PhaseError::new(format!(
            "join: discovery token CA certificate hash {got} does not match {}",
            options.discovery_hash.trim()
        )));
    }
    let server_name = if options.advertise_address.parse::<std::net::IpAddr>().is_ok() {
        "localhost".to_string()
    } else {
        options.advertise_address.clone()
    };
    let (cert, key) = k8s_api::Client::bootstrap_kubelet_cert(
        addr,
        &server_name,
        &ca,
        token,
        &options.node_name,
    )
    .map_err(phase)?;
    crate::layout::write_text(&options.pki("ca.crt"), &ca, false)?;
    crate::kubeconfig::kubelet_material(options, &ca, &cert, &key)
}

pub fn mark_control_plane(options: &RunOptions) -> Result<(), PhaseError> {
    let client = admin_client(options)?;
    let path = format!("/api/v1/nodes/{}", options.node_name);
    let mut node = match client.get_json(&path) {
        Ok(node) => node,
        Err(ApiError::Status { code: 404, .. }) => json!({
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": options.node_name}
        }),
        Err(err) => return Err(phase(err)),
    };
    node["metadata"]["labels"]["node-role.kubernetes.io/control-plane"] = json!("");
    node["metadata"]["name"] = json!(options.node_name);
    client.put_json(&path, &node).map_err(phase)?;
    Ok(())
}

pub fn apply_addon(options: &RunOptions, file_name: &str) -> Result<(), PhaseError> {
    let path = options.root.join("addons").join(file_name);
    let text = read_to_string(&path)?;
    let object: serde_json::Value = serde_yaml::from_str(&text).map_err(|err| {
        PhaseError::new(format!("parse {}: {err}", path.display()))
    })?;
    let api_path = k8s_api::object_path(&object).map_err(PhaseError::new)?;
    admin_client(options)?
        .put_json(&api_path, &object)
        .map_err(phase)?;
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

fn phase(err: impl std::fmt::Display) -> PhaseError {
    PhaseError::new(err.to_string())
}
