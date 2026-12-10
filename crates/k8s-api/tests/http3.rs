use std::net::SocketAddr;
use std::time::Duration;

use k8s_api::{Client, ExecRole, ServerConfig};
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose, SanType,
};

#[test]
fn healthz_and_node_over_http3() {
    let material = certs();
    let server = k8s_api::spawn_background(ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        cert_pem: material.server_cert,
        key_pem: material.server_key,
        client_ca_pem: material.ca_cert.clone(),
        role: ExecRole::Terminate,
        pod_dir: None,
        ca_key_pem: None,
        etcd_dir: None,
    })
    .unwrap();
    let client = Client {
        addr: server.addr,
        server_name: "localhost".into(),
        ca_pem: material.ca_cert,
        cert_pem: material.client_cert,
        key_pem: material.client_key,
    };
    let (status, body) = client
        .request("GET", "/healthz", b"", Duration::from_secs(3))
        .unwrap();
    assert_eq!(status, 200);
    assert!(String::from_utf8_lossy(&body).contains("ok"));
    let (status, _) = client
        .put_json(
            "/api/v1/nodes/edge",
            &serde_json::json!({"metadata":{"name":"edge"}}),
        )
        .unwrap();
    assert_eq!(status, 201);
    let node = client.get_json("/api/v1/nodes/edge").unwrap();
    assert_eq!(node["metadata"]["name"], "edge");
    assert_ne!(server.addr, SocketAddr::from(([127, 0, 0, 1], 1)));
}

#[test]
fn deployment_is_scheduled_and_proxied() {
    let material = certs();
    let server = k8s_api::spawn_background(ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        cert_pem: material.server_cert,
        key_pem: material.server_key,
        client_ca_pem: material.ca_cert.clone(),
        role: ExecRole::Terminate,
        pod_dir: None,
        ca_key_pem: None,
        etcd_dir: None,
    })
    .unwrap();
    let client = Client {
        addr: server.addr,
        server_name: "localhost".into(),
        ca_pem: material.ca_cert,
        cert_pem: material.client_cert,
        key_pem: material.client_key,
    };
    client
        .put_json(
            "/api/v1/nodes/control-plane",
            &serde_json::json!({
                "metadata": {"name": "control-plane"},
                "status": {"conditions": [{"type": "Ready", "status": "True"}]}
            }),
        )
        .unwrap();
    client
        .put_json(
            "/apis/apps/v1/namespaces/kube-system/deployments/coredns",
            &serde_json::json!({
                "metadata": {"name": "coredns", "namespace": "kube-system"},
                "spec": {
                    "replicas": 1,
                    "selector": {"matchLabels": {"k8s-app": "kube-dns"}},
                    "template": {
                        "metadata": {"labels": {"k8s-app": "kube-dns"}},
                        "spec": {"containers": [{"name": "coredns", "image": "registry.k8s.io/coredns:v1.15.0"}]}
                    }
                }
            }),
        )
        .unwrap();
    client
        .put_json(
            "/api/v1/namespaces/kube-system/services/kube-dns",
            &serde_json::json!({
                "metadata": {"name": "kube-dns", "namespace": "kube-system"},
                "spec": {
                    "clusterIP": "10.96.0.10",
                    "selector": {"k8s-app": "kube-dns"},
                    "ports": [{"port": 53, "protocol": "UDP"}]
                }
            }),
        )
        .unwrap();

    let created = k8s_api::sync_controllers(&client).unwrap();
    assert!(created.contains("1 deployment"), "{created}");
    let bound = k8s_api::sync_scheduler(&client).unwrap();
    assert!(bound.contains("coredns-0 -> control-plane"), "{bound}");
    assert_eq!(k8s_api::mark_pods_running(&client, "control-plane").unwrap(), 1);
    k8s_api::sync_controllers(&client).unwrap();
    let rules = k8s_api::sync_proxy(&client).unwrap();
    assert!(rules.contains("10.96.0.10:53/UDP"), "{rules}");
    assert!(rules.contains("control-plane"), "{rules}");
    let pod = client
        .get_json("/api/v1/namespaces/kube-system/pods/coredns-0")
        .unwrap();
    assert_eq!(pod["status"]["phase"], "Running");
    assert_eq!(pod["spec"]["nodeName"], "control-plane");
}

#[test]
fn exec_is_proxied_to_kubelet_over_v5() {
    let material = certs();
    let kubelet = k8s_api::spawn_background(ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        cert_pem: material.server_cert.clone(),
        key_pem: material.server_key.clone(),
        client_ca_pem: material.ca_cert.clone(),
        role: ExecRole::Terminate,
        pod_dir: None,
        ca_key_pem: None,
        etcd_dir: None,
    })
    .unwrap();
    let api = k8s_api::spawn_background(ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        cert_pem: material.server_cert,
        key_pem: material.server_key,
        client_ca_pem: material.ca_cert.clone(),
        role: ExecRole::Proxy {
            ca_pem: material.ca_cert.clone(),
            client_cert_pem: material.client_cert.clone(),
            client_key_pem: material.client_key.clone(),
        },
        pod_dir: None,
        ca_key_pem: None,
        etcd_dir: None,
    })
    .unwrap();
    let client = Client {
        addr: api.addr,
        server_name: "localhost".into(),
        ca_pem: material.ca_cert,
        cert_pem: material.client_cert,
        key_pem: material.client_key,
    };
    client
        .put_json(
            "/api/v1/nodes/control-plane",
            &serde_json::json!({
                "metadata": {"name": "control-plane"},
                "status": {
                    "conditions": [{"type": "Ready", "status": "True"}],
                    "addresses": [{"type": "InternalIP", "address": "127.0.0.1"}],
                    "daemonEndpoints": {"kubeletEndpoint": {"Port": kubelet.addr.port()}}
                }
            }),
        )
        .unwrap();
    client
        .put_json(
            "/api/v1/namespaces/default/pods/netshoot",
            &serde_json::json!({
                "metadata": {"name": "netshoot", "namespace": "default"},
                "spec": {"nodeName": "control-plane"},
                "status": {"phase": "Running"}
            }),
        )
        .unwrap();
    let refused = client
        .exec_pod("default", "netshoot", &["echo".into(), "nope".into()], "v4.channel.k8s.io")
        .unwrap_err();
    assert!(refused.to_string().contains("SPDY"), "{refused}");
    let output = client
        .exec_pod(
            "default",
            "netshoot",
            &["echo".into(), "hello".into()],
            "v5.channel.k8s.io",
        )
        .unwrap();
    assert_eq!(output.stdout, b"hello\n");
    assert_eq!(output.stderr, b"");
    assert_eq!(output.code, 0);
    assert_eq!(output.resize, "80x24");
    let split = client
        .exec_pod(
            "default",
            "netshoot",
            &[
                "/bin/sh".into(),
                "-c".into(),
                "echo out; echo err >&2".into(),
            ],
            "v5.channel.k8s.io",
        )
        .unwrap();
    assert_eq!(split.stdout, b"out\n");
    assert_eq!(split.stderr, b"err\n");
    assert_eq!(split.code, 0);
    let logs = client.pod_logs("default", "netshoot").unwrap();
    assert_eq!(logs, b"hello\nout\nerr\n");
    let attached = client
        .attach_pod("default", "netshoot", "v5.channel.k8s.io")
        .unwrap();
    assert_eq!(attached.stdout, b"hello\nout\nerr\n");
    assert_eq!(attached.code, 0);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut request = Vec::new();
        let mut buf = [0u8; 64];
        loop {
            match std::io::Read::read(&mut socket, &mut buf) {
                Ok(0) => break,
                Ok(n) => request.extend_from_slice(&buf[..n]),
                Err(_) => break,
            }
        }
        let _ = std::io::Write::write_all(&mut socket, b"pong\n");
        let _ = request;
    });
    let forwarded = client
        .port_forward("default", "netshoot", port, b"ping\n")
        .unwrap();
    assert_eq!(forwarded, b"pong\n");
}

#[test]
fn kubelet_runs_a_pod_command_and_logs_it() {
    let material = certs();
    let pod_dir = std::env::temp_dir().join(format!(
        "k8s-pods-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let kubelet = k8s_api::spawn_background(ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        cert_pem: material.server_cert.clone(),
        key_pem: material.server_key.clone(),
        client_ca_pem: material.ca_cert.clone(),
        role: ExecRole::Terminate,
        pod_dir: Some(pod_dir.clone()),
        ca_key_pem: None,
        etcd_dir: None,
    })
    .unwrap();
    let api = k8s_api::spawn_background(ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        cert_pem: material.server_cert,
        key_pem: material.server_key,
        client_ca_pem: material.ca_cert.clone(),
        role: ExecRole::Proxy {
            ca_pem: material.ca_cert.clone(),
            client_cert_pem: material.client_cert.clone(),
            client_key_pem: material.client_key.clone(),
        },
        pod_dir: None,
        ca_key_pem: None,
        etcd_dir: None,
    })
    .unwrap();
    let client = Client {
        addr: api.addr,
        server_name: "localhost".into(),
        ca_pem: material.ca_cert,
        cert_pem: material.client_cert,
        key_pem: material.client_key,
    };
    client
        .put_json(
            "/api/v1/nodes/control-plane",
            &serde_json::json!({
                "metadata": {"name": "control-plane"},
                "status": {
                    "conditions": [{"type": "Ready", "status": "True"}],
                    "addresses": [{"type": "InternalIP", "address": "127.0.0.1"}],
                    "daemonEndpoints": {"kubeletEndpoint": {"Port": kubelet.addr.port()}}
                }
            }),
        )
        .unwrap();
    client
        .put_json(
            "/api/v1/namespaces/default/pods/echo",
            &serde_json::json!({
                "metadata": {"name": "echo", "namespace": "default"},
                "spec": {
                    "nodeName": "control-plane",
                    "restartPolicy": "Never",
                    "containers": [{
                        "name": "echo",
                        "image": "local",
                        "command": ["echo", "from-pod"]
                    }]
                },
                "status": {"phase": "Running"}
            }),
        )
        .unwrap();
    let started = k8s_api::supervise_pods(&pod_dir, "control-plane", &client).unwrap();
    assert_eq!(started, vec!["default/echo".to_string()]);
    let mut logs = Vec::new();
    for _ in 0..20 {
        logs = client.pod_logs("default", "echo").unwrap();
        if logs == b"from-pod\n" {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(logs, b"from-pod\n");
    let again = k8s_api::supervise_pods(&pod_dir, "control-plane", &client).unwrap();
    assert!(again.is_empty(), "{again:?}");
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert_eq!(client.pod_logs("default", "echo").unwrap(), b"from-pod\n");
    let _ = std::fs::remove_dir_all(&pod_dir);
}

#[test]
fn watch_is_a_long_lived_http3_stream() {
    let material = certs();
    let server = k8s_api::spawn_background(ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        cert_pem: material.server_cert,
        key_pem: material.server_key,
        client_ca_pem: material.ca_cert.clone(),
        role: ExecRole::Terminate,
        pod_dir: None,
        ca_key_pem: None,
        etcd_dir: None,
    })
    .unwrap();
    let client = Client {
        addr: server.addr,
        server_name: "localhost".into(),
        ca_pem: material.ca_cert,
        cert_pem: material.client_cert,
        key_pem: material.client_key,
    };
    let watch = client.open_watch("/api/v1/pods").unwrap();
    let pod = serde_json::json!({
        "metadata": {"name": "echo", "namespace": "default"}
    });
    client
        .put_json("/api/v1/namespaces/default/pods/echo", &pod)
        .unwrap();
    let added = watch.recv_timeout(Duration::from_secs(3)).unwrap();
    assert_eq!(added["type"], "ADDED");
    assert_eq!(added["object"]["metadata"]["name"], "echo");
    let (code, _) = client
        .put_json("/api/v1/namespaces/default/pods/echo", &pod)
        .unwrap();
    assert_eq!(code, 200);
    assert!(watch.recv_timeout(Duration::from_millis(400)).is_err());
    client
        .put_json(
            "/api/v1/namespaces/default/pods/echo",
            &serde_json::json!({
                "metadata": {"name": "echo", "namespace": "default", "labels": {"app": "echo"}}
            }),
        )
        .unwrap();
    let modified = watch.recv_timeout(Duration::from_secs(3)).unwrap();
    assert_eq!(modified["type"], "MODIFIED");
    let (code, _) = client
        .request(
            "DELETE",
            "/api/v1/namespaces/default/pods/echo",
            b"",
            Duration::from_secs(2),
        )
        .unwrap();
    assert_eq!(code, 200);
    let deleted = watch.recv_timeout(Duration::from_secs(3)).unwrap();
    assert_eq!(deleted["type"], "DELETED");
    assert_eq!(deleted["object"]["metadata"]["name"], "echo");
}

#[test]
fn scheduler_binds_a_pod_when_its_watch_fires() {
    let material = certs();
    let server = k8s_api::spawn_background(ServerConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        cert_pem: material.server_cert,
        key_pem: material.server_key,
        client_ca_pem: material.ca_cert.clone(),
        role: ExecRole::Terminate,
        pod_dir: None,
        ca_key_pem: None,
        etcd_dir: None,
    })
    .unwrap();
    let client = Client {
        addr: server.addr,
        server_name: "localhost".into(),
        ca_pem: material.ca_cert,
        cert_pem: material.client_cert,
        key_pem: material.client_key,
    };
    client
        .put_json(
            "/api/v1/nodes/control-plane",
            &serde_json::json!({
                "metadata": {"name": "control-plane"},
                "status": {"conditions": [{"type": "Ready", "status": "True"}]}
            }),
        )
        .unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let watcher = client.clone();
    let thread = std::thread::spawn(move || {
        watcher.follow(&["/api/v1/pods", "/api/v1/nodes"], |client| {
            let message = k8s_api::sync_scheduler(client)?;
            let _ = tx.send(message);
            Ok(())
        })
    });
    rx.recv_timeout(Duration::from_secs(5))
        .expect("scheduler did not reconcile from the watch");
    client
        .put_json(
            "/api/v1/namespaces/default/pods/echo",
            &serde_json::json!({
                "metadata": {"name": "echo", "namespace": "default"},
                "spec": {"containers": [{"name": "echo", "image": "local"}]},
                "status": {"phase": "Pending"}
            }),
        )
        .unwrap();
    let mut node_name = String::new();
    for _ in 0..40 {
        if let Ok(pod) = client.get_json("/api/v1/namespaces/default/pods/echo") {
            if let Some(name) = pod["spec"]["nodeName"].as_str() {
                if !name.is_empty() {
                    node_name = name.to_string();
                    break;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(node_name, "control-plane");
    drop(server);
    let _ = thread.join();
}

struct Material {
    ca_cert: String,
    server_cert: String,
    server_key: String,
    client_cert: String,
    client_key: String,
}

fn certs() -> Material {
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_name = DistinguishedName::new();
    ca_name.push(DnType::CommonName, "kubernetes");
    let mut ca_params = CertificateParams::default();
    ca_params.distinguished_name = ca_name;
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
    ];
    let ca = ca_params.self_signed(&ca_key).unwrap();

    let server_key = KeyPair::generate().unwrap();
    let mut server_name = DistinguishedName::new();
    server_name.push(DnType::CommonName, "kube-apiserver");
    let mut server_params = CertificateParams::default();
    server_params.distinguished_name = server_name;
    server_params.subject_alt_names = vec![SanType::DnsName("localhost".try_into().unwrap())];
    server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let server = server_params
        .signed_by(&server_key, &ca, &ca_key)
        .unwrap();

    let client_key = KeyPair::generate().unwrap();
    let mut client_name = DistinguishedName::new();
    client_name.push(DnType::CommonName, "kubernetes-admin");
    let mut client_params = CertificateParams::default();
    client_params.distinguished_name = client_name;
    client_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let client = client_params
        .signed_by(&client_key, &ca, &ca_key)
        .unwrap();

    Material {
        ca_cert: ca.pem(),
        server_cert: server.pem(),
        server_key: server_key.serialize_pem(),
        client_cert: client.pem(),
        client_key: client_key.serialize_pem(),
    }
}
