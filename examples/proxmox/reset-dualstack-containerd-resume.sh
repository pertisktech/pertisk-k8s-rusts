#!/usr/bin/env bash
# Resume after binaries are distributed: containerd -> reset -> init -> join -> cilium
set -euo pipefail

NODES_CP=(10.1.1.39 10.1.1.209 10.1.1.14)
NODES_W=(10.1.1.122 10.1.1.111 10.1.1.142)
ALL=("${NODES_CP[@]}" "${NODES_W[@]}")
NAMES_CP=(k8s-rust-master k8s-rust-master-1 k8s-rust-master-2)
NAMES_W=(k8s-rust-worker k8s-rust-worker-1 k8s-rust-worker-2)
SERVICE_CIDR="10.96.0.0/12,fd00:10:96::/112"
CERT_KEY="0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
SSH=(ssh -o ConnectTimeout=25 -o StrictHostKeyChecking=no -o BatchMode=yes)
SCP=(scp -o ConnectTimeout=25 -o StrictHostKeyChecking=no -q)
ssh_n() { "${SSH[@]}" "almalinux@$1" "${@:2}"; }

install_runtime() {
  local ip=$1
  echo "--- containerd $ip ---"
  ssh_n "$ip" "set -e
    sudo dnf install -y containerd 2>&1 | tail -n 6
    sudo mkdir -p /etc/containerd /var/log/k8s-rust /etc/kubernetes
    containerd config default | sudo tee /etc/containerd/config.toml >/dev/null
    sudo sed -i 's/SystemdCgroup = false/SystemdCgroup = true/' /etc/containerd/config.toml || true
    sudo systemctl enable --now containerd
    sudo systemctl disable --now crio 2>/dev/null || true
    sudo tee /etc/crictl.yaml >/dev/null <<'EOF'
runtime-endpoint: unix:///run/containerd/containerd.sock
image-endpoint: unix:///run/containerd/containerd.sock
timeout: 20
pull-image-on-create: false
EOF
    sudo tee /etc/systemd/system/kube-apiserver.service >/dev/null <<'EOF'
[Unit]
Description=Kubernetes API Server (pertisk-k8s-rusts)
After=network-online.target
Wants=network-online.target
[Service]
ExecStart=/usr/local/bin/kube-apiserver --root-dir /etc/kubernetes --bind [::]:6443
Restart=always
RestartSec=2
StandardOutput=append:/var/log/k8s-rust/kube-apiserver.log
StandardError=append:/var/log/k8s-rust/kube-apiserver.log
[Install]
WantedBy=multi-user.target
EOF
    sudo tee /etc/systemd/system/kube-api-gateway.service >/dev/null <<'EOF'
[Unit]
Description=Kubernetes API TCP gateway (HTTP/2 to HTTP/3)
After=kube-apiserver.service
Wants=kube-apiserver.service
[Service]
ExecStart=/usr/local/bin/kube-api-gateway --root-dir /etc/kubernetes --listen [::]:6443 --upstream 127.0.0.1:6443 --kubeconfig /etc/kubernetes/admin.conf
Restart=always
RestartSec=2
StandardOutput=append:/var/log/k8s-rust/kube-api-gateway.log
StandardError=append:/var/log/k8s-rust/kube-api-gateway.log
[Install]
WantedBy=multi-user.target
EOF
    sudo tee /etc/systemd/system/kube-controller-manager.service >/dev/null <<'EOF'
[Unit]
Description=Kubernetes Controller Manager (pertisk-k8s-rusts)
After=kube-apiserver.service
Wants=kube-apiserver.service
[Service]
ExecStart=/usr/local/bin/kube-controller-manager --kubeconfig /etc/kubernetes/controller-manager.conf
Restart=always
RestartSec=2
StandardOutput=append:/var/log/k8s-rust/kube-controller-manager.log
StandardError=append:/var/log/k8s-rust/kube-controller-manager.log
[Install]
WantedBy=multi-user.target
EOF
    sudo tee /etc/systemd/system/kube-scheduler.service >/dev/null <<'EOF'
[Unit]
Description=Kubernetes Scheduler (pertisk-k8s-rusts)
After=kube-apiserver.service
Wants=kube-apiserver.service
[Service]
ExecStart=/usr/local/bin/kube-scheduler --kubeconfig /etc/kubernetes/scheduler.conf
Restart=always
RestartSec=2
StandardOutput=append:/var/log/k8s-rust/kube-scheduler.log
StandardError=append:/var/log/k8s-rust/kube-scheduler.log
[Install]
WantedBy=multi-user.target
EOF
    sudo tee /etc/systemd/system/kubelet.service >/dev/null <<'EOF'
[Unit]
Description=Kubernetes Kubelet (pertisk-k8s-rusts)
After=network-online.target containerd.service
Wants=network-online.target containerd.service
[Service]
Environment=PERTISK_CRI=containerd
Environment=PATH=/usr/local/bin:/usr/bin:/bin
ExecStart=/usr/local/bin/kubelet --root-dir /etc/kubernetes
Restart=always
RestartSec=2
StandardOutput=append:/var/log/k8s-rust/kubelet.log
StandardError=append:/var/log/k8s-rust/kubelet.log
[Install]
WantedBy=multi-user.target
EOF
    sudo systemctl daemon-reload
    systemctl is-active containerd
    sudo /usr/local/bin/crictl info >/dev/null
    echo crictl_ok
  "
}

echo "== install containerd =="
for ip in "${ALL[@]}"; do install_runtime "$ip"; done

reset_node() {
  local ip=$1
  echo "--- reset $ip ---"
  ssh_n "$ip" "set -e
    sudo systemctl stop kubelet kube-api-gateway kube-apiserver kube-controller-manager kube-scheduler 2>/dev/null || true
    sudo /usr/local/bin/kubeadm reset --root-dir /etc/kubernetes 2>&1 | tail -n 8 || true
    sudo rm -rf /etc/kubernetes/pki /etc/kubernetes/manifests /etc/kubernetes/*.conf \
      /etc/kubernetes/addons /etc/kubernetes/etcd-data /etc/kubernetes/bootstrap-token \
      /etc/kubernetes/certificate-key /etc/kubernetes/kubeadm-config.yaml /etc/kubernetes/kubelet.yaml \
      /var/lib/kubelet/pods /tmp/pertisk-cri /var/run/cilium /sys/fs/bpf/cilium 2>/dev/null || true
    sudo rm -f /etc/cni/net.d/* 2>/dev/null || true
    for id in \$(sudo /usr/local/bin/crictl pods -q 2>/dev/null); do sudo /usr/local/bin/crictl stopp \"\$id\" >/dev/null 2>&1; sudo /usr/local/bin/crictl rmp -f \"\$id\" >/dev/null 2>&1; done || true
    for id in \$(sudo /usr/local/bin/crictl ps -aq 2>/dev/null); do sudo /usr/local/bin/crictl rm -f \"\$id\" >/dev/null 2>&1; done || true
    for d in cilium_host cilium_net cilium_vxlan; do sudo ip link del \"\$d\" 2>/dev/null || true; done
    echo reset_done
  "
}

echo "== reset =="
for ip in "${ALL[@]}"; do reset_node "$ip"; done

echo "== kubeadm init (files) =="
ssh_n 10.1.1.39 "sudo /usr/local/bin/kubeadm init \
  --root-dir /etc/kubernetes \
  --node-name k8s-rust-master \
  --apiserver-advertise-address 10.1.1.39 \
  --service-cidr '$SERVICE_CIDR' \
  --certificate-key '$CERT_KEY' \
  --skip-phases wait-control-plane,upload-config,upload-certs,mark-control-plane,addon 2>&1 | tee /tmp/kubeadm-init1.log | tail -n 30"

ssh_n 10.1.1.39 'sudo systemctl enable --now kube-apiserver kube-api-gateway; sleep 5; systemctl is-active kube-apiserver kube-api-gateway; curl -sk --max-time 5 https://127.0.0.1:6443/healthz; echo'

echo "== kubeadm init (upload) =="
ssh_n 10.1.1.39 "sudo /usr/local/bin/kubeadm init \
  --root-dir /etc/kubernetes \
  --node-name k8s-rust-master \
  --apiserver-advertise-address 10.1.1.39 \
  --service-cidr '$SERVICE_CIDR' \
  --certificate-key '$CERT_KEY' \
  --skip-phases addon/kube-proxy 2>&1 | tee /tmp/kubeadm-init2.log | tail -n 50"

JOIN_META=$(ssh_n 10.1.1.39 'TOKEN=$(sudo cat /etc/kubernetes/bootstrap-token | tr -d "\n")
HASH=$(grep -oE "sha256:[a-f0-9]+" /tmp/kubeadm-init2.log | head -1)
if [ -z "$HASH" ]; then
  HASH=$(sudo openssl x509 -pubkey -in /etc/kubernetes/pki/ca.crt 2>/dev/null | openssl rsa -pubin -outform der 2>/dev/null | sha256sum | awk "{print \"sha256:\"\$1}")
fi
echo TOKEN=$TOKEN
echo HASH=$HASH
sudo systemctl enable --now kube-controller-manager kube-scheduler kubelet
sleep 4
systemctl is-active kubelet kube-controller-manager kube-scheduler || true
')
echo "$JOIN_META"
TOKEN=$(echo "$JOIN_META" | awk -F= '/^TOKEN=/{print $2}')
HASH=$(echo "$JOIN_META" | awk -F= '/^HASH=/{print $2}')
test -n "$TOKEN" && test -n "$HASH"

echo "== join control planes =="
for i in 1 2; do
  ip=${NODES_CP[$i]}
  name=${NAMES_CP[$i]}
  echo "--- CP $name $ip ---"
  ssh_n "$ip" "sudo /usr/local/bin/kubeadm join 10.1.1.39:6443 \
    --root-dir /etc/kubernetes \
    --node-name $name \
    --apiserver-advertise-address $ip \
    --control-plane \
    --token $TOKEN \
    --discovery-token-ca-cert-hash $HASH \
    --certificate-key $CERT_KEY 2>&1 | tee /tmp/join-cp.log | tail -n 35"
  ssh_n "$ip" 'sudo systemctl enable --now kube-apiserver kube-api-gateway kube-controller-manager kube-scheduler kubelet
    sleep 3
    systemctl is-active kubelet || true
    if [ -f /etc/kubernetes/pki/apiserver.crt ]; then systemctl is-active kube-apiserver kube-api-gateway; else echo no_apiserver_crt; fi'
done

echo "== join workers =="
for i in 0 1 2; do
  ip=${NODES_W[$i]}
  name=${NAMES_W[$i]}
  echo "--- W $name $ip ---"
  ssh_n "$ip" "sudo /usr/local/bin/kubeadm join 10.1.1.39:6443 \
    --root-dir /etc/kubernetes \
    --node-name $name \
    --token $TOKEN \
    --discovery-token-ca-cert-hash $HASH 2>&1 | tee /tmp/join-w.log | tail -n 25"
  ssh_n "$ip" 'sudo systemctl enable --now kubelet; sleep 2; systemctl is-active kubelet'
done

sleep 12
echo "== nodes =="
ssh_n 10.1.1.39 'sudo env KUBECONFIG=/etc/kubernetes/admin.conf /usr/local/bin/kubectl get nodes -owide'

echo "== install cilium =="
ssh_n 10.1.1.39 'set -e
  if ! command -v helm >/dev/null; then
    curl -fsSL https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | bash
  fi
  helm repo add cilium https://helm.cilium.io/ 2>/dev/null || true
  helm repo update cilium 2>&1 | tail -n 3
  helm show crds cilium/cilium --version 1.20.5 > /tmp/cilium-crds.yaml
  sudo env KUBECONFIG=/etc/kubernetes/admin.conf kubectl apply --validate=false -f /tmp/cilium-crds.yaml 2>&1 | tail -n 30
  sudo env KUBECONFIG=/etc/kubernetes/admin.conf helm upgrade --install cilium cilium/cilium --version 1.20.5 \
    --namespace kube-system \
    --set ipv4.enabled=true \
    --set ipv6.enabled=true \
    --set ipam.mode=cluster-pool \
    --set "ipam.operator.clusterPoolIPv4PodCIDRList={10.0.0.0/8}" \
    --set ipam.operator.clusterPoolIPv4MaskSize=24 \
    --set "ipam.operator.clusterPoolIPv6PodCIDRList={fd00::/80}" \
    --set ipam.operator.clusterPoolIPv6MaskSize=120 \
    --set kubeProxyReplacement=true \
    --set k8sServiceHost=10.1.1.39 \
    --set k8sServicePort=6443 \
    --set operator.replicas=1 \
    --set operator.skipCRDCreation=true \
    --set hubble.enabled=false \
    --set hubble.relay.enabled=false \
    --set hubble.ui.enabled=false \
    2>&1 | tee /tmp/cilium-helm.log | tail -n 50
'

echo "== wait cilium =="
for n in $(seq 1 48); do
  out=$(ssh_n 10.1.1.39 'sudo env KUBECONFIG=/etc/kubernetes/admin.conf kubectl get ds -n kube-system 2>/dev/null; sudo env KUBECONFIG=/etc/kubernetes/admin.conf kubectl get pods -n kube-system 2>/dev/null | head -25')
  echo "[$n] $out" | tail -n 20
  if echo "$out" | grep -E 'cilium[[:space:]]+6[[:space:]]+6[[:space:]]+6' >/dev/null; then
    echo CILIUM_READY
    break
  fi
  sleep 10
done

ssh_n 10.1.1.39 '
  sudo env KUBECONFIG=/etc/kubernetes/admin.conf kubectl get nodes -owide
  sudo env KUBECONFIG=/etc/kubernetes/admin.conf kubectl get ds -n kube-system
  sudo env KUBECONFIG=/etc/kubernetes/admin.conf kubectl get deploy -n kube-system
  sudo env KUBECONFIG=/etc/kubernetes/admin.conf kubectl get pods -n kube-system
  sudo cp /etc/kubernetes/admin.conf /home/almalinux/admin.conf
  sudo chown almalinux:almalinux /home/almalinux/admin.conf
'
"${SCP[@]}" almalinux@10.1.1.39:/home/almalinux/admin.conf /Users/nat/.kube/rust-k8s/rust-k8s-proxmox.yaml
echo DONE
