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
    let key = options.certificate_key.trim();
    if !key.is_empty() {
        let plain = serde_json::to_vec(&files).map_err(|err| PhaseError::new(err.to_string()))?;
        let sealed = crate::sealed::seal(key, &plain)?;
        let mut data = serde_json::Map::new();
        data.insert("encrypted".into(), json!(sealed));
        crate::layout::write_text(&options.root.join("certificate-key"), &format!("{key}\n"), true)?;
        return put_secret(options, "kubeadm-certs", "Opaque", data);
    }
    let mut data = serde_json::Map::new();
    for (relative, value) in files {
        data.insert(relative.replace('/', "-"), value);
    }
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
    let plain = crate::sealed::open(key, &sealed).map_err(|err| {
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
    if crate::pki::certificate_hash(&written)? != crate::pki::certificate_hash(&ca)? {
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
        "check-etcd: {last}; etcd is not healthy"
    )))
}

pub fn join_etcd(options: &RunOptions) -> Result<(), PhaseError> {
    let client = admin_client(options)?;
    let path = "/api/v1/namespaces/kube-system/configmaps/etcd-members";
    let mut object = match client.get_json(path) {
        Ok(object) => object,
        Err(ApiError::Status { code: 404, .. }) => json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "etcd-members", "namespace": "kube-system"},
            "data": {}
        }),
        Err(err) => return Err(phase(err)),
    };
    object["data"][&options.node_name] = json!("existing");
    client.put_json(path, &object).map_err(phase)?;
    crate::layout::write_text(
        &options.root.join("etcd-member"),
        &format!("{}\n", options.node_name),
        false,
    )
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
    if object["data"][&options.node_name].as_str() != Some("existing") {
        return Err(PhaseError::new(
            "control-plane-join/etcd: etcd member was not recorded",
        ));
    }
    Ok(())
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
    let server_name = if options.advertise_address.parse::<std::net::IpAddr>().is_ok() {
        "localhost".to_string()
    } else {
        options.advertise_address.clone()
    };
    Ok((addr, server_name, ca))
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
    // Match upstream kubeadm: keep regular workloads off control-plane nodes.
    if !node["spec"].is_object() {
        node["spec"] = json!({});
    }
    let mut taints = node["spec"]["taints"].as_array().cloned().unwrap_or_default();
    let already = taints.iter().any(|t| {
        t["key"].as_str() == Some("node-role.kubernetes.io/control-plane")
            && t["effect"].as_str() == Some("NoSchedule")
    });
    if !already {
        taints.push(json!({
            "key": "node-role.kubernetes.io/control-plane",
            "effect": "NoSchedule"
        }));
    }
    node["spec"]["taints"] = json!(taints);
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
