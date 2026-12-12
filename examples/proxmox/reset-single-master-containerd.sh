#!/usr/bin/env bash
# Single control-plane (NOT HA): master 10.1.1.39 + workers 122/111/142.
# Runtime: containerd + runc. CNI: Cilium dual-stack.
set -euo pipefail

MASTER=10.1.1.39
MASTER_NAME=k8s-rust-master
WORKERS=(10.1.1.122 10.1.1.111 10.1.1.142)
WORKER_NAMES=(k8s-rust-worker k8s-rust-worker-1 k8s-rust-worker-2)
# Extra VMs listed under master in vm.md but unused when not HA
EXTRA=(10.1.1.209 10.1.1.14)
ALL=("$MASTER" "${WORKERS[@]}" "${EXTRA[@]}")
SERVICE_CIDR="10.96.0.0/12,fd00:10:96::/112"
SSH=(ssh -o ConnectTimeout=25 -o StrictHostKeyChecking=no -o BatchMode=yes)
SCP=(scp -o ConnectTimeout=25 -o StrictHostKeyChecking=no -q)

ssh_n() { "${SSH[@]}" "almalinux@$1" "${@:2}"; }

fix_runtime() {
  local ip=$1
  echo "--- runtime $ip ---"
  ssh_n "$ip" 'set -e
    sudo dnf install -y containerd runc 2>&1 | tail -n 5
    sudo mkdir -p /etc/containerd /var/log/k8s-rust /etc/kubernetes
    containerd config default | sudo tee /etc/containerd/config.toml >/dev/null
    # cgroupfs path style (kubelet/sandbox use /k8s.io/... not systemd slice)
    sudo sed -i "s/SystemdCgroup = true/SystemdCgroup = false/" /etc/containerd/config.toml || true
    grep -n SystemdCgroup /etc/containerd/config.toml || true
    sudo systemctl disable --now crio 2>/dev/null || true
    sudo systemctl enable --now containerd
    sudo tee /etc/crictl.yaml >/dev/null <<EOF
runtime-endpoint: unix:///run/containerd/containerd.sock
image-endpoint: unix:///run/containerd/containerd.sock
timeout: 20
pull-image-on-create: false
EOF
    sudo tee /etc/systemd/system/kube-apiserver.service >/dev/null <<EOF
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
    sudo tee /etc/systemd/system/kube-api-gateway.service >/dev/null <<EOF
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
    sudo tee /etc/systemd/system/kube-controller-manager.service >/dev/null <<EOF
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
    sudo tee /etc/systemd/system/kube-scheduler.service >/dev/null <<EOF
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
    sudo tee /etc/systemd/system/kubelet.service >/dev/null <<EOF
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
    sudo systemctl restart containerd
    sleep 1
    systemctl is-active containerd
    which runc
    sudo /usr/local/bin/crictl info >/dev/null
    echo ok
  '
}

reset_node() {
  local ip=$1
  echo "--- reset $ip ---"
  ssh_n "$ip" 'set -e
    sudo systemctl stop kubelet kube-api-gateway kube-apiserver kube-controller-manager kube-scheduler 2>/dev/null || true
    sudo /usr/local/bin/kubeadm reset --root-dir /etc/kubernetes 2>&1 | tail -n 5 || true
    sudo rm -rf /etc/kubernetes/pki /etc/kubernetes/manifests /etc/kubernetes/*.conf \
      /etc/kubernetes/addons /etc/kubernetes/etcd-data /etc/kubernetes/bootstrap-token \
      /etc/kubernetes/certificate-key /etc/kubernetes/kubeadm-config.yaml /etc/kubernetes/kubelet.yaml \
      /var/lib/kubelet/pods /tmp/pertisk-cri /var/run/cilium /sys/fs/bpf/cilium 2>/dev/null || true
    sudo rm -f /etc/cni/net.d/* 2>/dev/null || true
    for id in $(sudo /usr/local/bin/crictl pods -q 2>/dev/null); do
      sudo /usr/local/bin/crictl stopp "$id" >/dev/null 2>&1 || true
      sudo /usr/local/bin/crictl rmp -f "$id" >/dev/null 2>&1 || true
    done
    for id in $(sudo /usr/local/bin/crictl ps -aq 2>/dev/null); do
      sudo /usr/local/bin/crictl rm -f "$id" >/dev/null 2>&1 || true
    done
    for d in cilium_host cilium_net cilium_vxlan; do sudo ip link del "$d" 2>/dev/null || true; done
    echo reset_done
  '
}

echo "== fix runtime (containerd cgroupfs + runc) =="
for ip in "${ALL[@]}"; do fix_runtime "$ip"; done

echo "== reset all =="
for ip in "${ALL[@]}"; do reset_node "$ip"; done

echo "== kubeadm init on single master $MASTER =="
ssh_n "$MASTER" "sudo /usr/local/bin/kubeadm init \
  --root-dir /etc/kubernetes \
  --node-name $MASTER_NAME \
  --apiserver-advertise-address $MASTER \
  --service-cidr '$SERVICE_CIDR' \
  --skip-phases wait-control-plane,upload-config,upload-certs,mark-control-plane,addon 2>&1 | tee /tmp/kubeadm-init1.log | tail -n 20"

ssh_n "$MASTER" 'sudo systemctl enable --now kube-apiserver kube-api-gateway; sleep 5; systemctl is-active kube-apiserver kube-api-gateway; curl -sk --max-time 5 https://127.0.0.1:6443/healthz; echo'

ssh_n "$MASTER" "sudo /usr/local/bin/kubeadm init \
  --root-dir /etc/kubernetes \
  --node-name $MASTER_NAME \
  --apiserver-advertise-address $MASTER \
  --service-cidr '$SERVICE_CIDR' \
  --skip-phases addon/kube-proxy 2>&1 | tee /tmp/kubeadm-init2.log | tail -n 40"

JOIN_META=$(ssh_n "$MASTER" 'TOKEN=$(sudo cat /etc/kubernetes/bootstrap-token | tr -d "\n")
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

echo "== join workers only (no HA control-plane) =="
for i in 0 1 2; do
  ip=${WORKERS[$i]}
  name=${WORKER_NAMES[$i]}
  echo "--- worker $name $ip ---"
  ssh_n "$ip" "sudo /usr/local/bin/kubeadm join ${MASTER}:6443 \
    --root-dir /etc/kubernetes \
    --node-name $name \
    --token $TOKEN \
    --discovery-token-ca-cert-hash $HASH 2>&1 | tee /tmp/join-w.log | tail -n 20"
  ssh_n "$ip" 'sudo systemctl enable --now kubelet; sleep 2; systemctl is-active kubelet'
done

sleep 8
echo "== nodes =="
ssh_n "$MASTER" 'sudo env KUBECONFIG=/etc/kubernetes/admin.conf /usr/local/bin/kubectl get nodes -owide'

echo "== cilium CRDs + helm =="
ssh_n "$MASTER" 'set -e
  export PATH=/usr/local/bin:$PATH
  sudo cp /etc/kubernetes/admin.conf /home/almalinux/admin.conf
  sudo chown almalinux:almalinux /home/almalinux/admin.conf
  export KUBECONFIG=/home/almalinux/admin.conf
  if ! command -v helm >/dev/null; then
    curl -fsSL https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | bash
  fi
  helm repo add cilium https://helm.cilium.io/ 2>/dev/null || true
  helm repo update cilium >/dev/null
  rm -rf /tmp/cilium-crds && mkdir -p /tmp/cilium-crds
  python3 - <<PY
import json, urllib.request, pathlib
out = pathlib.Path("/tmp/cilium-crds")
base = "https://api.github.com/repos/cilium/cilium/contents/pkg/k8s/apis/cilium.io/client/crds"
for ver in ("v2", "v2alpha1"):
    with urllib.request.urlopen(f"{base}/{ver}?ref=v1.20.5") as r:
        items = json.load(r)
    for x in items:
        if not x["name"].endswith(".yaml"):
            continue
        data = urllib.request.urlopen(x["download_url"]).read()
        (out / x["name"]).write_bytes(data)
        print("crd", x["name"], len(data))
PY
  cat /tmp/cilium-crds/*.yaml > /tmp/cilium-crds-all.yaml
  kubectl apply -f /tmp/cilium-crds-all.yaml 2>&1 | tail -n 30
  helm uninstall cilium -n kube-system 2>/dev/null || true
  kubectl delete secret -n kube-system --selector=owner=helm,name=cilium 2>/dev/null || true
  helm install cilium cilium/cilium --version 1.20.5 \
    --namespace kube-system \
    --set ipv4.enabled=true \
    --set ipv6.enabled=true \
    --set ipam.mode=cluster-pool \
    --set "ipam.operator.clusterPoolIPv4PodCIDRList={10.0.0.0/8}" \
    --set ipam.operator.clusterPoolIPv4MaskSize=24 \
    --set "ipam.operator.clusterPoolIPv6PodCIDRList={fd00::/108}" \
    --set ipam.operator.clusterPoolIPv6MaskSize=120 \
    --set kubeProxyReplacement=true \
    --set k8sServiceHost='"$MASTER"' \
    --set k8sServicePort=6443 \
    --set operator.replicas=1 \
    --set operator.skipCRDCreation=true \
    --set hubble.enabled=false \
    --set hubble.relay.enabled=false \
    --set hubble.ui.enabled=false \
    2>&1 | tee /tmp/cilium-helm.log | tail -n 40
'

echo "== wait cilium (4 nodes: 1 master + 3 workers) =="
for n in $(seq 1 40); do
  out=$(ssh_n "$MASTER" 'sudo env KUBECONFIG=/etc/kubernetes/admin.conf kubectl get ds -n kube-system 2>/dev/null; sudo env KUBECONFIG=/etc/kubernetes/admin.conf kubectl get pods -n kube-system 2>/dev/null | head -30')
  echo "[$n]"
  echo "$out" | tail -n 25
  if echo "$out" | grep -E 'cilium[[:space:]]+4[[:space:]]+4[[:space:]]+4' >/dev/null; then
    echo CILIUM_READY
    break
  fi
  sleep 10
done

ssh_n "$MASTER" '
  sudo env KUBECONFIG=/etc/kubernetes/admin.conf kubectl get nodes -owide
  sudo env KUBECONFIG=/etc/kubernetes/admin.conf kubectl get ds,deploy -n kube-system
  sudo env KUBECONFIG=/etc/kubernetes/admin.conf kubectl get pods -n kube-system
  sudo cp /etc/kubernetes/admin.conf /home/almalinux/admin.conf
  sudo chown almalinux:almalinux /home/almalinux/admin.conf
'
"${SCP[@]}" almalinux@${MASTER}:/home/almalinux/admin.conf /Users/nat/.kube/rust-k8s/rust-k8s-proxmox.yaml
echo DONE
