use crate::layout::{
    image_tag, kubernetes_service_ip, write_text, RunOptions, COREDNS_VERSION, ETCD_VERSION,
};
use k8s_phase::PhaseError;

pub fn etcd(options: &RunOptions) -> Result<(), PhaseError> {
    let peer = format!("https://{}:2380", options.advertise_address);
    let client = format!("https://{}:2379", options.advertise_address);
    let pod = static_pod(
        "etcd",
        &options.image("etcd", ETCD_VERSION),
        &[
            "etcd",
            &format!("--name={}", options.node_name),
            "--listen-client-urls=https://127.0.0.1:2379",
            &format!("--advertise-client-urls={client}"),
            &format!("--listen-peer-urls={peer}"),
            &format!("--initial-advertise-peer-urls={peer}"),
            &format!("--initial-cluster={}={peer}", options.node_name),
            if options.control_plane {
                "--initial-cluster-state=existing"
            } else {
                "--initial-cluster-state=new"
            },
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
        &[
            (
                "etcd-certs",
                &options.pki("etcd").display().to_string(),
                "/etc/kubernetes/pki/etcd",
                true,
                "DirectoryOrCreate",
            ),
            (
                "etcd-data",
                &options.root.join("etcd-data").display().to_string(),
                "/var/lib/etcd",
                false,
                "DirectoryOrCreate",
            ),
        ],
    );
    write_text(&options.manifest("etcd.yaml"), &pod, false)
}

pub fn apiserver(options: &RunOptions) -> Result<(), PhaseError> {
    let pod = static_pod(
        "kube-apiserver",
        &options.image("kube-apiserver", &image_tag(&options.kubernetes_version)),
        &[
            "kube-apiserver",
            &format!("--advertise-address={}", options.advertise_address),
            &format!("--secure-port={}", options.bind_port),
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
            &format!("--service-account-issuer=https://kubernetes.default.svc.cluster.local"),
            "--service-account-key-file=/etc/kubernetes/pki/sa.pub",
            "--service-account-signing-key-file=/etc/kubernetes/pki/sa.key",
            &format!("--service-cluster-ip-range={}", options.service_cidr),
            &format!("--service-node-port-range=30000-32767"),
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
        &[(
            "k8s-certs",
            &options.root.join("pki").display().to_string(),
            "/etc/kubernetes/pki",
            true,
            "DirectoryOrCreate",
        )],
    );
    write_text(&options.manifest("kube-apiserver.yaml"), &pod, false)
}

pub fn controller_manager(options: &RunOptions) -> Result<(), PhaseError> {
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
            &format!("--cluster-name=kubernetes"),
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
        &[
            (
                "k8s-certs",
                &options.root.join("pki").display().to_string(),
                "/etc/kubernetes/pki",
                true,
                "DirectoryOrCreate",
            ),
            (
                "kubeconfig",
                &options
                    .root
                    .join("controller-manager.conf")
                    .display()
                    .to_string(),
                "/etc/kubernetes/controller-manager.conf",
                true,
                "File",
            ),
        ],
    );
    write_text(&options.manifest("kube-controller-manager.yaml"), &pod, false)
}

pub fn scheduler(options: &RunOptions) -> Result<(), PhaseError> {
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
        &[(
            "kubeconfig",
            &options.root.join("scheduler.conf").display().to_string(),
            "/etc/kubernetes/scheduler.conf",
            true,
            "File",
        )],
    );
    write_text(&options.manifest("kube-scheduler.yaml"), &pod, false)
}

pub fn kubelet_config(options: &RunOptions, rotate_certificates: bool) -> Result<(), PhaseError> {
    let dns = kubernetes_service_ip(&options.service_cidr);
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
    let yaml = document(&[
        "apiVersion: kubeadm.k8s.io/v1beta4".into(),
        "kind: ClusterConfiguration".into(),
        format!("kubernetesVersion: {}", image_tag(&options.kubernetes_version)),
        format!("imageRepository: {}", options.image_repository),
        format!("controlPlaneEndpoint: {}", options.api_server()),
        "networking:".into(),
        "  dnsDomain: cluster.local".into(),
        format!("  serviceSubnet: {}", options.service_cidr),
        "etcd:".into(),
        "  local:".into(),
        format!("    imageTag: {ETCD_VERSION}"),
    ]);
    write_text(&options.root.join("kubeadm-config.yaml"), &yaml, false)
}

pub fn coredns(options: &RunOptions) -> Result<(), PhaseError> {
    let image = options.image("coredns/coredns", "v1.12.0");
    let yaml = document(&[
        "apiVersion: apps/v1".into(),
        "kind: Deployment".into(),
        "metadata:".into(),
        "  name: coredns".into(),
        "  namespace: kube-system".into(),
        "  labels:".into(),
        "    k8s-app: kube-dns".into(),
        "spec:".into(),
        "  selector:".into(),
        "    matchLabels:".into(),
        "      k8s-app: kube-dns".into(),
        "  template:".into(),
        "    metadata:".into(),
        "      labels:".into(),
        "        k8s-app: kube-dns".into(),
        "    spec:".into(),
        "      containers:".into(),
        "      - name: coredns".into(),
        format!("        image: {image}"),
    ]);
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
