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

/// UDP relay standing in for a VIP: forwards the client to `target`, which the
/// test can switch to another apiserver mid-connection.
fn vip_relay(target: SocketAddr) -> (SocketAddr, std::sync::Arc<std::sync::Mutex<SocketAddr>>) {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let target = std::sync::Arc::new(std::sync::Mutex::new(target));
    let current = target.clone();
    std::thread::spawn(move || {
        let mut buf = [0u8; 65536];
        let Ok((len, client)) = socket.recv_from(&mut buf) else { return };
        let _ = socket.send_to(&buf[..len], *current.lock().unwrap());
        while let Ok((len, from)) = socket.recv_from(&mut buf) {
            let to = if from == client { *current.lock().unwrap() } else { client };
            let _ = socket.send_to(&buf[..len], to);
        }
    });
    (addr, target)
}

/// After the relay moves to another apiserver, does the open watch fail
/// within `wait` (true) or still look alive (false)?
fn watch_fails_after_vip_move(second_ca_key: Option<String>, wait: Duration) -> bool {
    let material = certs();
    let server = |ca_key_pem: Option<String>| {
        k8s_api::spawn_background(ServerConfig {
            bind: "127.0.0.1:0".parse().unwrap(),
            cert_pem: material.server_cert.clone(),
            key_pem: material.server_key.clone(),
            client_ca_pem: material.ca_cert.clone(),
            role: ExecRole::Terminate,
            pod_dir: None,
            ca_key_pem,
            etcd_dir: None,
        })
        .unwrap()
    };
    let first = server(Some(material.ca_key.clone()));
    let second = server(second_ca_key.or_else(|| Some(material.ca_key.clone())));
    let (vip, target) = vip_relay(first.addr);
    let client = Client {
        addr: vip,
        server_name: "localhost".into(),
        ca_pem: material.ca_cert.clone(),
        cert_pem: material.client_cert.clone(),
        key_pem: material.client_key.clone(),
    };
    let watch = client.open_watch("/api/v1/pods").unwrap();
    assert!(next_change(&watch, Duration::from_millis(300)).is_err(), "no events yet");
    *target.lock().unwrap() = second.addr;
    let deadline = std::time::Instant::now() + wait;
    while std::time::Instant::now() < deadline {
        match watch.recv_timeout(Duration::from_millis(200)) {
            Err(err) if err.to_string().contains("timed out") => {}
            Err(_) => return true,
            Ok(_) => {}
        }
    }
    false
}

/// Held by tests that keep QUIC connections open across
/// `finished_requests_release_their_quic_connections`' process-wide count.
static QUIC_COUNT: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[test]
fn watch_is_reset_when_the_vip_moves_to_another_apiserver() {
    let _count = QUIC_COUNT.lock().unwrap_or_else(|e| e.into_inner());
    // Within one client keep-alive (10s) of the move; the idle timeout is 30s.
    assert!(watch_fails_after_vip_move(None, Duration::from_secs(15)));
    // An apiserver of another cluster cannot reset it, so the watch hangs on.
    let other_cluster = certs().ca_key;
    assert!(!watch_fails_after_vip_move(Some(other_cluster), Duration::from_secs(15)));
}

#[test]
fn finished_requests_release_their_quic_connections() {
    let _count = QUIC_COUNT.lock().unwrap_or_else(|e| e.into_inner());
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
    for _ in 0..20 {
        let (status, _) = client
            .request("GET", "/healthz", b"", Duration::from_secs(3))
            .unwrap();
        assert_eq!(status, 200);
    }
    // Concurrent callers on a pooled connection multiplex streams instead of
    // opening a QUIC connection each.
    let threads: Vec<_> = (0..16)
        .map(|_| {
            let client = client.clone();
            std::thread::spawn(move || {
                for _ in 0..5 {
                    let (status, _) = client
                        .request("GET", "/healthz", b"", Duration::from_secs(3))
                        .unwrap();
                    assert_eq!(status, 200);
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while k8s_api::live_quic_connections() > 2 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        k8s_api::live_quic_connections() <= 2,
        "{} QUIC connections still open after their requests finished",
        k8s_api::live_quic_connections()
    );
}

#[test]
fn certificate_and_service_account_token_are_users() {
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
        .request(
            "POST",
            "/apis/authentication.k8s.io/v1/selfsubjectreviews",
            b"{}",
            Duration::from_secs(3),
        )
        .unwrap();
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let review: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(review["status"]["userInfo"]["username"], "kubernetes-admin");
    assert!(review["status"]["userInfo"]["groups"]
        .as_array()
        .unwrap()
        .iter()
        .any(|group| group == "system:authenticated"));

    client
        .put_json(
            "/api/v1/namespaces/default/secrets/default-token",
            &serde_json::json!({
                "metadata": {
                    "name": "default-token",
                    "namespace": "default",
                    "annotations": {"kubernetes.io/service-account.name": "default"}
                },
                "type": "kubernetes.io/service-account-token",
                "data": {"token": "c2EtdG9rZW4="}
            }),
        )
        .unwrap();
    let (status, body) = client
        .request_bearer(
            "sa-token",
            "POST",
            "/apis/authentication.k8s.io/v1/selfsubjectreviews",
            b"{}",
        )
        .unwrap();
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let review: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        review["status"]["userInfo"]["username"],
        "system:serviceaccount:default:default"
    );
    let groups = review["status"]["userInfo"]["groups"].to_string();
    assert!(groups.contains("system:serviceaccounts:default"), "{groups}");

    let (status, body) = client
        .request_bearer(
            "wrong-token",
            "GET",
            "/api/v1/nodes",
            b"",
        )
        .unwrap();
    assert_eq!(status, 401, "{}", String::from_utf8_lossy(&body));
    assert!(String::from_utf8_lossy(&body).contains("invalid bearer token"));
    let (status, body) = client
        .request_bearer("", "GET", "/api/v1/nodes", b"")
        .unwrap();
    assert_eq!(status, 401, "{}", String::from_utf8_lossy(&body));
    assert!(String::from_utf8_lossy(&body).contains("client certificate required"));

    let (status, body) = client
        .request_bearer("sa-token", "GET", "/api/v1/namespaces/default/pods", b"")
        .unwrap();
    assert_eq!(status, 403, "{}", String::from_utf8_lossy(&body));
    assert!(String::from_utf8_lossy(&body).contains("forbidden"));
    client
        .put_json(
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/pod-reader",
            &serde_json::json!({
                "metadata": {"name": "pod-reader"},
                "rules": [{
                    "apiGroups": [""],
                    "resources": ["pods"],
                    "verbs": ["get", "list"]
                }]
            }),
        )
        .unwrap();
    client
        .put_json(
            "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/read-pods",
            &serde_json::json!({
                "metadata": {"name": "read-pods"},
                "subjects": [{
                    "kind": "ServiceAccount",
                    "name": "default",
                    "namespace": "default"
                }],
                "roleRef": {"kind": "ClusterRole", "name": "pod-reader"}
            }),
        )
        .unwrap();
    let (status, _) = client
        .request_bearer("sa-token", "GET", "/api/v1/namespaces/default/pods", b"")
        .unwrap();
    assert_eq!(status, 200);
    let (status, body) = client
        .request_bearer(
            "sa-token",
            "PUT",
            "/api/v1/nodes/edge",
            br#"{"metadata":{"name":"edge"}}"#,
        )
        .unwrap();
    assert_eq!(status, 403, "{}", String::from_utf8_lossy(&body));
    let (status, _) = client
        .put_json(
            "/api/v1/nodes/edge",
            &serde_json::json!({"metadata":{"name":"edge"}}),
        )
        .unwrap();
    assert_eq!(status, 201);
}

#[test]
fn hpa_min_replicas_scale_a_deployment_without_replicas() {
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
    let deploy = "/apis/apps/v1/namespaces/web/deployments/ingress";
    client
        .put_json(
            deploy,
            &serde_json::json!({
                "metadata": {"name": "ingress", "namespace": "web"},
                "spec": {
                    "selector": {"matchLabels": {"app": "ingress"}},
                    "template": {
                        "metadata": {"labels": {"app": "ingress"}},
                        "spec": {"containers": [{"name": "proxy", "image": "proxy:1"}]}
                    }
                }
            }),
        )
        .unwrap();
    // What the pertisk-ingress chart renders (autoscaling.enabled: Deployment has no replicas).
    client
        .put_json(
            "/apis/autoscaling/v2/namespaces/web/horizontalpodautoscalers/ingress",
            &serde_json::json!({
                "apiVersion": "autoscaling/v2",
                "kind": "HorizontalPodAutoscaler",
                "metadata": {"name": "ingress", "namespace": "web"},
                "spec": {
                    "scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": "ingress"},
                    "minReplicas": 3,
                    "maxReplicas": 10,
                    "metrics": [{"type": "Resource", "resource": {"name": "cpu",
                        "target": {"type": "Utilization", "averageUtilization": 75}}}]
                }
            }),
        )
        .unwrap();

    let summary = k8s_api::sync_controllers(&client).unwrap();
    assert!(summary.contains("1 hpas"), "{summary}");
    let deployment = client.get_json(deploy).unwrap();
    assert_eq!(deployment["spec"]["replicas"], 3, "raised to minReplicas");
    k8s_api::sync_controllers(&client).unwrap();
    for i in 0..3 {
        client
            .get_json(&format!("/api/v1/namespaces/web/pods/ingress-{i}"))
            .unwrap_or_else(|e| panic!("ingress-{i}: {e:?}"));
    }
    let hpa = client
        .get_json("/apis/autoscaling/v2/namespaces/web/horizontalpodautoscalers/ingress")
        .unwrap();
    assert_eq!(hpa["status"]["desiredReplicas"], 3, "{hpa}");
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
    report_running(&client, "kube-system", "coredns-0", "10.244.0.5");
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
    // The kubelet only runs exec inside the pod's container, never on the host.
    // Without a container runtime the v5 streams still carry its status back
    // through the apiserver proxy.
    let output = client
        .exec_pod(
            "default",
            "netshoot",
            &["echo".into(), "hello".into()],
            "v5.channel.k8s.io",
        )
        .unwrap();
    assert_eq!(output.stdout, b"");
    assert_eq!(output.code, 127);
    assert_eq!(output.message, "no container runtime on this node");
    assert_eq!(output.resize, "80x24");
    assert_eq!(client.pod_logs("default", "netshoot").unwrap(), b"");
    let attached = client
        .attach_pod("default", "netshoot", "v5.channel.k8s.io")
        .unwrap();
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
    let added = next_change(&watch, Duration::from_secs(3)).unwrap();
    assert_eq!(added["type"], "ADDED");
    assert_eq!(added["object"]["metadata"]["name"], "echo");
    let (code, _) = client
        .put_json("/api/v1/namespaces/default/pods/echo", &pod)
        .unwrap();
    assert_eq!(code, 200);
    assert!(next_change(&watch, Duration::from_millis(400)).is_err());
    client
        .put_json(
            "/api/v1/namespaces/default/pods/echo",
            &serde_json::json!({
                "metadata": {"name": "echo", "namespace": "default", "labels": {"app": "echo"}}
            }),
        )
        .unwrap();
    let modified = next_change(&watch, Duration::from_secs(3)).unwrap();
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
    let deleted = next_change(&watch, Duration::from_secs(3)).unwrap();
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

#[test]
fn scheduler_respects_node_pods_capacity() {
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
            "/api/v1/nodes/tiny",
            &serde_json::json!({
                "metadata": {"name": "tiny"},
                "status": {
                    "conditions": [{"type": "Ready", "status": "True"}],
                    "allocatable": {"pods": "1"}
                }
            }),
        )
        .unwrap();
    for name in ["one", "two"] {
        client
            .put_json(
                &format!("/api/v1/namespaces/default/pods/{name}"),
                &serde_json::json!({
                    "metadata": {"name": name, "namespace": "default"},
                    "spec": {"containers": [{"name": "c", "image": "local"}]},
                    "status": {"phase": "Pending"}
                }),
            )
            .unwrap();
    }
    let node_of = |name: &str| {
        client.get_json(&format!("/api/v1/namespaces/default/pods/{name}")).unwrap()["spec"]["nodeName"]
            .as_str()
            .unwrap_or("")
            .to_string()
    };
    k8s_api::sync_scheduler(&client).unwrap();
    let bound: Vec<_> = ["one", "two"].into_iter().filter(|n| node_of(n) == "tiny").collect();
    assert_eq!(bound.len(), 1, "a node with pods=1 took {bound:?}");

    let mut done = client
        .get_json(&format!("/api/v1/namespaces/default/pods/{}", bound[0]))
        .unwrap();
    done["status"]["phase"] = serde_json::json!("Succeeded");
    client
        .put_json(&format!("/api/v1/namespaces/default/pods/{}", bound[0]), &done)
        .unwrap();
    k8s_api::sync_scheduler(&client).unwrap();
    assert!(["one", "two"].iter().all(|n| node_of(n) == "tiny"));
}

#[test]
fn a_kubelet_sees_only_its_node_and_pods() {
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
    let admin = Client {
        addr: server.addr,
        server_name: "localhost".into(),
        ca_pem: material.ca_cert.clone(),
        cert_pem: material.client_cert,
        key_pem: material.client_key,
    };
    let kubelet = Client {
        addr: server.addr,
        server_name: "localhost".into(),
        ca_pem: material.ca_cert,
        cert_pem: material.node_cert,
        key_pem: material.node_key,
    };
    admin
        .put_json(
            "/api/v1/nodes/worker",
            &serde_json::json!({"metadata": {"name": "worker"}}),
        )
        .unwrap();
    admin
        .put_json(
            "/api/v1/nodes/edge",
            &serde_json::json!({"metadata": {"name": "edge"}}),
        )
        .unwrap();
    admin
        .put_json(
            "/api/v1/namespaces/default/pods/own",
            &serde_json::json!({
                "metadata": {"name": "own", "namespace": "default"},
                "spec": {"nodeName": "worker", "containers": [{"name": "app"}]}
            }),
        )
        .unwrap();
    admin
        .put_json(
            "/api/v1/namespaces/default/pods/other",
            &serde_json::json!({
                "metadata": {"name": "other", "namespace": "default"},
                "spec": {"nodeName": "edge", "containers": [{"name": "app"}]}
            }),
        )
        .unwrap();

    let pods = kubelet.get_json("/api/v1/pods").unwrap();
    let names: Vec<&str> = pods["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|pod| pod["metadata"]["name"].as_str().unwrap_or(""))
        .collect();
    assert_eq!(names, ["own"]);
    let nodes = kubelet.get_json("/api/v1/nodes").unwrap();
    let names: Vec<&str> = nodes["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|node| node["metadata"]["name"].as_str().unwrap_or(""))
        .collect();
    assert_eq!(names, ["worker"]);

    let (status, body) = kubelet
        .request(
            "PUT",
            "/api/v1/nodes/edge",
            br#"{"metadata":{"name":"edge"}}"#,
            Duration::from_secs(3),
        )
        .unwrap();
    assert_eq!(status, 403, "{}", String::from_utf8_lossy(&body));
    let (status, _) = kubelet
        .put_json(
            "/api/v1/nodes/worker",
            &serde_json::json!({"metadata": {"name": "worker"}}),
        )
        .unwrap();
    assert!(status == 200 || status == 201, "{status}");
    let (status, body) = kubelet
        .request(
            "PUT",
            "/api/v1/namespaces/default/pods/other",
            br#"{"metadata":{"name":"other","namespace":"default"},"spec":{"nodeName":"edge"}}"#,
            Duration::from_secs(3),
        )
        .unwrap();
    assert_eq!(status, 403, "{}", String::from_utf8_lossy(&body));
}

#[test]
fn control_plane_loops_run_under_their_own_identities() {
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
    let as_user = |cert: &str, key: &str| Client {
        addr: server.addr,
        server_name: "localhost".into(),
        ca_pem: material.ca_cert.clone(),
        cert_pem: cert.into(),
        key_pem: key.into(),
    };
    let admin = as_user(&material.client_cert, &material.client_key);
    let manager = as_user(&material.manager_cert, &material.manager_key);
    let scheduler = as_user(&material.scheduler_cert, &material.scheduler_key);

    admin
        .put_json(
            "/api/v1/nodes/control-plane",
            &serde_json::json!({
                "metadata": {"name": "control-plane"},
                "status": {"conditions": [{"type": "Ready", "status": "True"}]}
            }),
        )
        .unwrap();
    admin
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
    admin
        .put_json(
            "/api/v1/namespaces/kube-system/services/kube-dns",
            &serde_json::json!({
                "metadata": {"name": "kube-dns", "namespace": "kube-system"},
                "spec": {
                    "clusterIP": "10.96.0.10",
                    "selector": {"k8s-app": "kube-dns"},
                    "ports": [{"port": 53, "protocol": "TCP"}]
                }
            }),
        )
        .unwrap();

    let created = k8s_api::sync_controllers(&manager).unwrap();
    assert!(created.contains("1 deployment"), "{created}");
    let bound = k8s_api::sync_scheduler(&scheduler).unwrap();
    assert!(bound.contains("coredns-0 -> control-plane"), "{bound}");
    report_running(&admin, "kube-system", "coredns-0", "10.244.0.5");
    k8s_api::sync_controllers(&manager).unwrap();
    let endpoints = admin
        .get_json("/api/v1/namespaces/kube-system/endpoints/kube-dns")
        .unwrap();
    assert!(endpoints["subsets"][0]["addresses"][0]["ip"].as_str().is_some(), "{endpoints}");

    let denied = |result: Result<serde_json::Value, k8s_api::ApiError>| match result {
        Ok(_) => 200,
        Err(k8s_api::ApiError::Status { code, .. }) => code,
        Err(err) => panic!("{err}"),
    };
    let put_denied = |result: Result<(u16, serde_json::Value), k8s_api::ApiError>| match result {
        Ok((status, _)) => status,
        Err(k8s_api::ApiError::Status { code, .. }) => code,
        Err(err) => panic!("{err}"),
    };
    assert_eq!(
        put_denied(manager.put_json(
            "/api/v1/nodes/control-plane",
            &serde_json::json!({"metadata": {"name": "control-plane"}, "spec": {"unschedulable": true}}),
        )),
        403
    );
    assert_eq!(denied(manager.get_json("/api/v1/namespaces/kube-system/secrets")), 403);
    assert_eq!(
        put_denied(scheduler.put_json(
            "/api/v1/namespaces/kube-system/endpoints/kube-dns",
            &serde_json::json!({"metadata": {"name": "kube-dns", "namespace": "kube-system"}}),
        )),
        403
    );
    assert_eq!(denied(scheduler.get_json("/api/v1/namespaces/kube-system/secrets")), 403);
}

/// Next watch event that is not a BOOKMARK. The apiserver sends one when the
/// watch opens and every 10 s as a keepalive.
fn next_change(
    watch: &k8s_api::WatchStream,
    timeout: Duration,
) -> Result<serde_json::Value, k8s_api::ApiError> {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let event = watch.recv_timeout(remaining)?;
        if event["type"] != "BOOKMARK" {
            return Ok(event);
        }
    }
}

/// Publish the status a kubelet writes once the container runs.
/// `mark_pods_running` needs a container runtime on the test host, so the
/// controller tests report it directly.
fn report_running(client: &Client, namespace: &str, name: &str, ip: &str) {
    let path = format!("/api/v1/namespaces/{namespace}/pods/{name}");
    let mut pod = client.get_json(&path).unwrap();
    pod["status"] = serde_json::json!({
        "phase": "Running",
        "podIP": ip,
        "podIPs": [{"ip": ip}],
        "conditions": [{"type": "Ready", "status": "True"}],
        "containerStatuses": [{"name": "coredns", "ready": true, "started": true,
            "restartCount": 0, "state": {"running": {}}}]
    });
    let (status, body) = client.put_json(&format!("{path}/status"), &pod).unwrap();
    assert_eq!(status, 200, "{body}");
}

struct Material {
    ca_cert: String,
    ca_key: String,
    server_cert: String,
    server_key: String,
    client_cert: String,
    client_key: String,
    node_cert: String,
    node_key: String,
    manager_cert: String,
    manager_key: String,
    scheduler_cert: String,
    scheduler_key: String,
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

    let node_key = KeyPair::generate().unwrap();
    let mut node_name = DistinguishedName::new();
    node_name.push(DnType::CommonName, "system:node:worker");
    node_name.push(DnType::OrganizationName, "system:nodes");
    let mut node_params = CertificateParams::default();
    node_params.distinguished_name = node_name;
    node_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let node = node_params.signed_by(&node_key, &ca, &ca_key).unwrap();

    let sign_client = |common_name: &str| {
        let key = KeyPair::generate().unwrap();
        let mut name = DistinguishedName::new();
        name.push(DnType::CommonName, common_name);
        let mut params = CertificateParams::default();
        params.distinguished_name = name;
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        let cert = params.signed_by(&key, &ca, &ca_key).unwrap();
        (cert.pem(), key.serialize_pem())
    };
    let (manager_cert, manager_key) = sign_client("system:kube-controller-manager");
    let (scheduler_cert, scheduler_key) = sign_client("system:kube-scheduler");

    Material {
        ca_cert: ca.pem(),
        ca_key: ca_key.serialize_pem(),
        server_cert: server.pem(),
        server_key: server_key.serialize_pem(),
        client_cert: client.pem(),
        client_key: client_key.serialize_pem(),
        node_cert: node.pem(),
        node_key: node_key.serialize_pem(),
        manager_cert,
        manager_key,
        scheduler_cert,
        scheduler_key,
    }
}
