use crate::layout::{
    cluster_dns_ip, image_tag, write_text, EtcdBackend, RunOptions, ETCD_VERSION,
    SLATEDB_ETCD_IMAGE,
};
use k8s_phase::PhaseError;

pub fn etcd(options: &RunOptions) -> Result<(), PhaseError> {
    match options.etcd_backend {
        EtcdBackend::Etcd => etcd_stock(options),
        EtcdBackend::Slatedb => etcd_slatedb(options),
    }
}

fn etcd_stock(options: &RunOptions) -> Result<(), PhaseError> {
    let peer = format!("https://{}:2380", options.advertise_address);
    let client = format!("https://{}:2379", options.advertise_address);
    let name = format!("--name={}", options.node_name);
    let advertise_client = format!("--advertise-client-urls={client}");
    let listen_peer = format!("--listen-peer-urls={peer}");
    let initial_advertise = format!("--initial-advertise-peer-urls={peer}");
    let initial_cluster = format!("--initial-cluster={}={peer}", options.node_name);
    let state = if options.control_plane {
        "--initial-cluster-state=existing"
    } else {
        "--initial-cluster-state=new"
    };
    let certs_host = options.pki("etcd").display().to_string();
    let data_host = options.root.join("etcd-data").display().to_string();
    let pod = static_pod(
        "etcd",
        &options.image("etcd", ETCD_VERSION),
        &[
            "etcd",
            &name,
            "--listen-client-urls=https://127.0.0.1:2379",
            &advertise_client,
            &listen_peer,
            &initial_advertise,
            &initial_cluster,
            state,
            "--data-dir=/var/lib/etcd",
            "--cert-file=/etc/kubernetes/pki/etcd/server.crt",
            "--key-file=/etc/kubernetes/pki/etcd/server.key",
            "--trusted-ca-file=/etc/kubernetes/pki/etcd/ca.crt",
            "--client-cert-auth=true",
            "--peer-cert-file=/etc/kubernetes/pki/etcd/peer.crt",
            "--peer-key-file=/etc/kubernetes/pki/etcd/peer.key",
            "--peer-trusted-ca-file=/etc/kubernetes/pki/etcd/ca.crt",
            "--peer-client-cert-auth=true",
        ],
        &[],
        &[
            (
                "etcd-certs",
                &certs_host,
                "/etc/kubernetes/pki/etcd",
                true,
                "DirectoryOrCreate",
            ),
            (
                "etcd-data",
                &data_host,
                "/var/lib/etcd",
                false,
                "DirectoryOrCreate",
            ),
        ],
    );
    write_text(&options.manifest("etcd.yaml"), &pod, false)
}

fn etcd_slatedb(options: &RunOptions) -> Result<(), PhaseError> {
    if options.etcd_s3_bucket.trim().is_empty() || options.etcd_s3_endpoint.trim().is_empty() {
        return Err(PhaseError::new(
            "--etcd-backend=slatedb requires --etcd-s3-bucket and --etcd-s3-endpoint",
        ));
    }
    if options.etcd_member_id == 0 {
        return Err(PhaseError::new("--etcd-member-id must be nonzero"));
    }

    let image = if options.etcd_image.trim().is_empty() {
        SLATEDB_ETCD_IMAGE.to_string()
    } else {
        options.etcd_image.clone()
    };

    // TLS requires a separate peer listener; default single-node map uses :2380 for Raft.
    let peer_default = format!("{}=127.0.0.1:2380", options.etcd_member_id);
    let peers: Vec<String> = if options.etcd_peers.is_empty() {
        vec![peer_default]
    } else {
        options.etcd_peers.clone()
    };
    let client_peer = format!(
        "{}=https://127.0.0.1:2379",
        options.etcd_member_id
    );

    let id = format!("--id={}", options.etcd_member_id);
    let name = format!("--name={}", options.node_name);
    let cluster_id = format!("--cluster-id={}", options.etcd_cluster_id);
    let bucket = format!("--s3-bucket={}", options.etcd_s3_bucket);
    let endpoint = format!("--s3-endpoint={}", options.etcd_s3_endpoint);
    let region = format!("--s3-region={}", options.etcd_s3_region);
    let prefix = format!("--s3-prefix={}", options.etcd_s3_prefix);
    let client_peer_flag = format!("--client-peer={client_peer}");
    let peer_flags: Vec<String> = peers.iter().map(|p| format!("--peer={p}")).collect();

    let mut command: Vec<&str> = vec![
        "slatedb-etcd",
        &id,
        &name,
        "--listen=127.0.0.1:2379",
        "--peer-listen=127.0.0.1:2380",
        "--dir=/var/lib/etcd",
        &cluster_id,
        &bucket,
        &endpoint,
        &region,
        &prefix,
        &client_peer_flag,
        "--cert-file=/etc/kubernetes/pki/etcd/server.crt",
        "--key-file=/etc/kubernetes/pki/etcd/server.key",
        "--trusted-ca-file=/etc/kubernetes/pki/etcd/ca.crt",
        "--client-cert-auth=true",
        "--peer-cert-file=/etc/kubernetes/pki/etcd/peer.crt",
        "--peer-key-file=/etc/kubernetes/pki/etcd/peer.key",
        "--peer-trusted-ca-file=/etc/kubernetes/pki/etcd/ca.crt",
    ];
    if options.etcd_s3_allow_http {
        command.push("--s3-allow-http");
    }
    for peer in &peer_flags {
        command.push(peer);
    }

    let mut env: Vec<(&str, &str)> = Vec::new();
    if !options.etcd_s3_access_key.is_empty() {
        env.push(("AWS_ACCESS_KEY_ID", options.etcd_s3_access_key.as_str()));
        env.push(("AWS_SECRET_ACCESS_KEY", options.etcd_s3_secret_key.as_str()));
        env.push(("AWS_EC2_METADATA_DISABLED", "true"));
    }

    let certs_host = options.pki("etcd").display().to_string();
    let data_host = options.root.join("etcd-data").display().to_string();
    let pod = static_pod(
        "etcd",
        &image,
        &command,
        &env,
        &[
            (
                "etcd-certs",
                &certs_host,
                "/etc/kubernetes/pki/etcd",
                true,
                "DirectoryOrCreate",
            ),
            (
                "etcd-data",
                &data_host,
                "/var/lib/etcd",
                false,
                "DirectoryOrCreate",
            ),
        ],
    );
    write_text(&options.manifest("etcd.yaml"), &pod, false)
}

pub fn apiserver(options: &RunOptions) -> Result<(), PhaseError> {
    let advertise = format!("--advertise-address={}", options.advertise_address);
    let port = format!("--secure-port={}", options.bind_port);
    let service_cidr = format!("--service-cluster-ip-range={}", options.service_cidr);
    let pki_host = options.root.join("pki").display().to_string();
    let pod = static_pod(
        "kube-apiserver",
        &options.image("kube-apiserver", &image_tag(&options.kubernetes_version)),
        &[
            "kube-apiserver",
            &advertise,
            &port,
            "--allow-privileged=true",
            "--authorization-mode=Node,RBAC",
            "--client-ca-file=/etc/kubernetes/pki/ca.crt",
            "--enable-admission-plugins=NodeRestriction",
            "--etcd-cafile=/etc/kubernetes/pki/etcd/ca.crt",
            "--etcd-certfile=/etc/kubernetes/pki/apiserver-etcd-client.crt",
            "--etcd-keyfile=/etc/kubernetes/pki/apiserver-etcd-client.key",
            "--etcd-servers=https://127.0.0.1:2379",
            "--kubelet-client-certificate=/etc/kubernetes/pki/apiserver-kubelet-client.crt",
            "--kubelet-client-key=/etc/kubernetes/pki/apiserver-kubelet-client.key",
            "--kubelet-preferred-address-types=InternalIP,ExternalIP,Hostname",
            "--service-account-issuer=https://kubernetes.default.svc.cluster.local",
            "--service-account-key-file=/etc/kubernetes/pki/sa.pub",
            "--service-account-signing-key-file=/etc/kubernetes/pki/sa.key",
            &service_cidr,
            "--service-node-port-range=30000-32767",
            "--tls-cert-file=/etc/kubernetes/pki/apiserver.crt",
            "--tls-private-key-file=/etc/kubernetes/pki/apiserver.key",
            "--requestheader-client-ca-file=/etc/kubernetes/pki/front-proxy-ca.crt",
            "--requestheader-allowed-names=front-proxy-client",
            "--requestheader-extra-headers-prefix=X-Remote-Extra-",
            "--requestheader-group-headers=X-Remote-Group",
            "--requestheader-username-headers=X-Remote-User",
            "--proxy-client-cert-file=/etc/kubernetes/pki/front-proxy-client.crt",
            "--proxy-client-key-file=/etc/kubernetes/pki/front-proxy-client.key",
        ],
        &[],
        &[(
            "k8s-certs",
            &pki_host,
            "/etc/kubernetes/pki",
            true,
            "DirectoryOrCreate",
        )],
    );
    write_text(&options.manifest("kube-apiserver.yaml"), &pod, false)
}

pub fn controller_manager(options: &RunOptions) -> Result<(), PhaseError> {
    let pki_host = options.root.join("pki").display().to_string();
    let kubeconfig_host = options
        .root
        .join("controller-manager.conf")
        .display()
        .to_string();
    let pod = static_pod(
        "kube-controller-manager",
        &options.image(
            "kube-controller-manager",
            &image_tag(&options.kubernetes_version),
        ),
        &[
            "kube-controller-manager",
            "--authentication-kubeconfig=/etc/kubernetes/controller-manager.conf",
            "--authorization-kubeconfig=/etc/kubernetes/controller-manager.conf",
            "--bind-address=127.0.0.1",
            "--client-ca-file=/etc/kubernetes/pki/ca.crt",
            "--cluster-name=kubernetes",
            "--cluster-signing-cert-file=/etc/kubernetes/pki/ca.crt",
            "--cluster-signing-key-file=/etc/kubernetes/pki/ca.key",
            "--controllers=*,bootstrapsigner,tokencleaner",
            "--kubeconfig=/etc/kubernetes/controller-manager.conf",
            "--leader-elect=true",
            "--requestheader-client-ca-file=/etc/kubernetes/pki/front-proxy-ca.crt",
            "--root-ca-file=/etc/kubernetes/pki/ca.crt",
            "--service-account-private-key-file=/etc/kubernetes/pki/sa.key",
            "--use-service-account-credentials=true",
        ],
        &[],
        &[
            (
                "k8s-certs",
                &pki_host,
                "/etc/kubernetes/pki",
                true,
                "DirectoryOrCreate",
            ),
            (
                "kubeconfig",
                &kubeconfig_host,
                "/etc/kubernetes/controller-manager.conf",
                true,
                "File",
            ),
        ],
    );
    write_text(&options.manifest("kube-controller-manager.yaml"), &pod, false)
}

pub fn scheduler(options: &RunOptions) -> Result<(), PhaseError> {
    let kubeconfig_host = options.root.join("scheduler.conf").display().to_string();
    let pod = static_pod(
        "kube-scheduler",
        &options.image("kube-scheduler", &image_tag(&options.kubernetes_version)),
        &[
            "kube-scheduler",
            "--authentication-kubeconfig=/etc/kubernetes/scheduler.conf",
            "--authorization-kubeconfig=/etc/kubernetes/scheduler.conf",
            "--bind-address=127.0.0.1",
            "--kubeconfig=/etc/kubernetes/scheduler.conf",
            "--leader-elect=true",
        ],
        &[],
        &[(
            "kubeconfig",
            &kubeconfig_host,
            "/etc/kubernetes/scheduler.conf",
            true,
            "File",
        )],
    );
    write_text(&options.manifest("kube-scheduler.yaml"), &pod, false)
}

pub fn kubelet_config(options: &RunOptions, rotate_certificates: bool) -> Result<(), PhaseError> {
    let dns = cluster_dns_ip(&options.service_cidr);
    let yaml = document(&[
        "apiVersion: kubelet.config.k8s.io/v1beta1".into(),
        "kind: KubeletConfiguration".into(),
        "authentication:".into(),
        "  anonymous:".into(),
        "    enabled: false".into(),
        "  webhook:".into(),
        "    enabled: true".into(),
        "  x509:".into(),
        format!("    clientCAFile: {}", options.pki("ca.crt").display()),
        "authorization:".into(),
        "  mode: Webhook".into(),
        "cgroupDriver: systemd".into(),
        "clusterDNS:".into(),
        format!("- {dns}"),
        "clusterDomain: cluster.local".into(),
        format!("rotateCertificates: {rotate_certificates}"),
        "serverTLSBootstrap: true".into(),
        format!("staticPodPath: {}", options.root.join("manifests").display()),
    ]);
    write_text(&options.root.join("kubelet.yaml"), &yaml, false)
}

pub fn cluster_configuration(options: &RunOptions) -> Result<(), PhaseError> {
    let etcd_lines = match options.etcd_backend {
        EtcdBackend::Etcd => vec![
            "etcd:".into(),
            "  local:".into(),
            format!("    imageTag: {ETCD_VERSION}"),
        ],
        EtcdBackend::Slatedb => {
            let image = if options.etcd_image.trim().is_empty() {
                SLATEDB_ETCD_IMAGE
            } else {
                options.etcd_image.as_str()
            };
            vec![
                "etcd:".into(),
                "  local:".into(),
                format!("    imageRepository: {image}"),
                "    # backend: slatedb-etcd (see examples/slatedb-etcd/GATES.md)".into(),
            ]
        }
    };
    let mut lines = vec![
        "apiVersion: kubeadm.k8s.io/v1beta4".into(),
        "kind: ClusterConfiguration".into(),
        format!("kubernetesVersion: {}", image_tag(&options.kubernetes_version)),
        format!("imageRepository: {}", options.image_repository),
        format!("controlPlaneEndpoint: {}", options.api_server()),
        "networking:".into(),
        "  dnsDomain: cluster.local".into(),
        format!("  serviceSubnet: {}", options.service_cidr),
    ];
    lines.extend(etcd_lines);
    write_text(&options.root.join("kubeadm-config.yaml"), &document(&lines), false)
}

/// Upstream kubeadm's CoreDNS addon: RBAC, Corefile, Deployment and the `kube-dns`
/// Service on the address the kubelet hands pods as `clusterDNS`.
const COREDNS_ADDON: &str = r#"apiVersion: v1
kind: ServiceAccount
metadata:
  name: coredns
  namespace: kube-system
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: system:coredns
rules:
- apiGroups: [""]
  resources: [endpoints, services, pods, namespaces]
  verbs: [list, watch]
- apiGroups: [discovery.k8s.io]
  resources: [endpointslices]
  verbs: [list, watch]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: system:coredns
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: system:coredns
subjects:
- kind: ServiceAccount
  name: coredns
  namespace: kube-system
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: coredns
  namespace: kube-system
data:
  Corefile: |
    .:53 {
        errors
        health {
           lameduck 5s
        }
        ready
        kubernetes __DOMAIN__ in-addr.arpa ip6.arpa {
           pods insecure
           fallthrough in-addr.arpa ip6.arpa
           ttl 30
        }
        prometheus :9153
        # Public resolvers first. Lab DNS can NXDOMAIN names such as
        # sid.ns.cloudflare.com, which cert-manager DNS-01 must resolve.
        forward . 1.1.1.1 8.8.8.8 /etc/resolv.conf {
           max_concurrent 1000
        }
        cache 30
        loop
        reload
        loadbalance
    }
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: coredns
  namespace: kube-system
  labels:
    k8s-app: kube-dns
spec:
  replicas: 2
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxUnavailable: 1
  selector:
    matchLabels:
      k8s-app: kube-dns
  template:
    metadata:
      labels:
        k8s-app: kube-dns
    spec:
      priorityClassName: system-cluster-critical
      serviceAccountName: coredns
      tolerations:
      - key: CriticalAddonsOnly
        operator: Exists
      - key: node-role.kubernetes.io/control-plane
        effect: NoSchedule
      nodeSelector:
        kubernetes.io/os: linux
      containers:
      - name: coredns
        image: __IMAGE__
        imagePullPolicy: IfNotPresent
        args: [-conf, /etc/coredns/Corefile]
        resources:
          limits:
            memory: 170Mi
          requests:
            cpu: 100m
            memory: 70Mi
        volumeMounts:
        - name: config-volume
          mountPath: /etc/coredns
          readOnly: true
        ports:
        - containerPort: 53
          name: dns
          protocol: UDP
        - containerPort: 53
          name: dns-tcp
          protocol: TCP
        - containerPort: 9153
          name: metrics
          protocol: TCP
        livenessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 60
          timeoutSeconds: 5
          failureThreshold: 5
        readinessProbe:
          httpGet:
            path: /ready
            port: 8181
        securityContext:
          allowPrivilegeEscalation: false
          capabilities:
            add: [NET_BIND_SERVICE]
            drop: [ALL]
          readOnlyRootFilesystem: true
      dnsPolicy: Default
      volumes:
      - name: config-volume
        configMap:
          name: coredns
          items:
          - key: Corefile
            path: Corefile
---
apiVersion: v1
kind: Service
metadata:
  name: kube-dns
  namespace: kube-system
  labels:
    k8s-app: kube-dns
    kubernetes.io/cluster-service: "true"
    kubernetes.io/name: CoreDNS
spec:
  selector:
    k8s-app: kube-dns
  clusterIP: __DNS_IP__
  ports:
  - name: dns
    port: 53
    protocol: UDP
  - name: dns-tcp
    port: 53
    protocol: TCP
  - name: metrics
    port: 9153
    protocol: TCP
"#;

pub fn coredns(options: &RunOptions) -> Result<(), PhaseError> {
    let image = options.image("coredns/coredns", "v1.12.0");
    let yaml = COREDNS_ADDON
        .replace("__IMAGE__", &image)
        .replace("__DNS_IP__", &cluster_dns_ip(&options.service_cidr))
        .replace("__DOMAIN__", "cluster.local");
    write_text(&options.root.join("addons").join("coredns.yaml"), &yaml, false)
}

pub fn kube_proxy(options: &RunOptions) -> Result<(), PhaseError> {
    let image = options.image("kube-proxy", &image_tag(&options.kubernetes_version));
    let yaml = document(&[
        "apiVersion: apps/v1".into(),
        "kind: DaemonSet".into(),
        "metadata:".into(),
        "  name: kube-proxy".into(),
        "  namespace: kube-system".into(),
        "  labels:".into(),
        "    k8s-app: kube-proxy".into(),
        "spec:".into(),
        "  selector:".into(),
        "    matchLabels:".into(),
        "      k8s-app: kube-proxy".into(),
        "  template:".into(),
        "    metadata:".into(),
        "      labels:".into(),
        "        k8s-app: kube-proxy".into(),
        "    spec:".into(),
        "      containers:".into(),
        "      - name: kube-proxy".into(),
        format!("        image: {image}"),
        "      hostNetwork: true".into(),
    ]);
    write_text(&options.root.join("addons").join("kube-proxy.yaml"), &yaml, false)
}

fn static_pod(
    name: &str,
    image: &str,
    command: &[&str],
    env: &[(&str, &str)],
    volumes: &[(&str, &str, &str, bool, &str)],
) -> String {
    let mut lines = vec![
        "apiVersion: v1".into(),
        "kind: Pod".into(),
        "metadata:".into(),
        format!("  name: {name}"),
        "  namespace: kube-system".into(),
        "  labels:".into(),
        format!("    component: {name}"),
        "    tier: control-plane".into(),
        "spec:".into(),
        "  containers:".into(),
        format!("  - name: {name}"),
        format!("    image: {image}"),
        "    command:".into(),
    ];
    for arg in command {
        lines.push(format!("    - {}", yaml_quote(arg)));
    }
    if !env.is_empty() {
        lines.push("    env:".into());
        for (key, value) in env {
            lines.push(format!("    - name: {key}"));
            lines.push(format!("      value: {}", yaml_quote(value)));
        }
    }
    lines.push("    volumeMounts:".into());
    for (volume_name, _host, mount, read_only, _) in volumes {
        lines.push(format!("    - mountPath: {mount}"));
        lines.push(format!("      name: {volume_name}"));
        lines.push(format!("      readOnly: {read_only}"));
    }
    lines.push("  hostNetwork: true".into());
    lines.push("  priorityClassName: system-node-critical".into());
    lines.push("  volumes:".into());
    for (volume_name, host, _mount, _read_only, host_type) in volumes {
        lines.push(format!("  - name: {volume_name}"));
        lines.push("    hostPath:".into());
        lines.push(format!("      path: {}", yaml_quote(host)));
        lines.push(format!("      type: {host_type}"));
    }
    document(&lines)
}

fn yaml_quote(value: &str) -> String {
    if value.contains([':', '#', '{', '}', '[', ']']) {
        format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
    } else {
        value.to_string()
    }
}

fn document(lines: &[String]) -> String {
    let mut yaml = lines.join("\n");
    yaml.push('\n');
    yaml
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layout::EtcdBackend;
    use std::path::PathBuf;

    fn scratch(label: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!(
            "k8s-kubeadm-manifests-{label}-{}-{}",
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
    fn slatedb_etcd_manifest_uses_pinned_image_and_s3_flags() {
        let root = scratch("slatedb");
        let mut options = RunOptions {
            root: root.clone(),
            etcd_backend: EtcdBackend::Slatedb,
            etcd_s3_bucket: "slatedb-etcd".into(),
            etcd_s3_endpoint: "http://127.0.0.1:9000".into(),
            etcd_s3_allow_http: true,
            etcd_s3_access_key: "demo".into(),
            etcd_s3_secret_key: "secret".into(),
            ..Default::default()
        };
        etcd(&options).unwrap();
        let yaml = std::fs::read_to_string(options.manifest("etcd.yaml")).unwrap();
        assert!(yaml.contains(SLATEDB_ETCD_IMAGE), "{yaml}");
        assert!(yaml.contains("slatedb-etcd"), "{yaml}");
        assert!(yaml.contains("--s3-bucket=slatedb-etcd"), "{yaml}");
        assert!(yaml.contains("--s3-allow-http"), "{yaml}");
        assert!(yaml.contains("AWS_ACCESS_KEY_ID"), "{yaml}");
        assert!(yaml.contains("--peer=1=127.0.0.1:2380"), "{yaml}");
        assert!(yaml.contains("--peer-listen=127.0.0.1:2380"), "{yaml}");

        options.etcd_s3_bucket.clear();
        let err = etcd(&options).unwrap_err();
        assert!(err.to_string().contains("--etcd-s3-bucket"), "{err}");
        let _ = std::fs::remove_dir_all(&root);
    }
}
