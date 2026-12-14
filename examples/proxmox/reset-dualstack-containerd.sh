#!/usr/bin/env bash
# HA dual-stack: 3 masters + 3 workers (examples/proxmox/vm.md).
# Runtime: containerd + runc (cgroupfs). CNI: Cilium dual-stack.
set -euo pipefail

ROOT=/Users/nat/projects/pertisk-tech/pertisk-k8s-rusts
NODES_CP=(10.1.1.39 10.1.1.209 10.1.1.14)
NODES_W=(10.1.1.122 10.1.1.111 10.1.1.142)
ALL=("${NODES_CP[@]}" "${NODES_W[@]}")
NAMES_CP=(k8s-rust-master k8s-rust-master-1 k8s-rust-master-2)
NAMES_W=(k8s-rust-worker k8s-rust-worker-1 k8s-rust-worker-2)
PRIMARY=${NODES_CP[0]}
SERVICE_CIDR="10.96.0.0/12,fd00:10:96::/112"
CERT_KEY="0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
SSH=(ssh -o ConnectTimeout=25 -o StrictHostKeyChecking=no -o BatchMode=yes)
SCP=(scp -o ConnectTimeout=25 -o StrictHostKeyChecking=no -q)

ssh_n() { "${SSH[@]}" "almalinux@$1" "${@:2}"; }

echo "== sync sources + build on primary =="
rsync -az --exclude target --exclude .git -e 'ssh -o ConnectTimeout=25 -o StrictHostKeyChecking=no' \
  "$ROOT/" "almalinux@${PRIMARY}:/home/almalinux/pertisk-k8s-rusts/"
ssh_n "$PRIMARY" 'set -e
  cd ~/pertisk-k8s-rusts && source ~/.cargo/env
  cargo build --release -p kubeadm --bin kubeadm 2>&1 | tail -n 5
  cargo build --release -p k8s-api \
    --bin kube-apiserver --bin kube-api-gateway --bin kubelet --bin kube-controller-manager \
    --bin kube-scheduler --bin kubectl 2>&1 | tail -n 8
  for b in kubeadm kube-apiserver kube-api-gateway kubelet kube-controller-manager kube-scheduler kubectl; do
    sudo install -m 0755 target/release/$b /usr/local/bin/$b
    sudo restorecon /usr/local/bin/$b 2>/dev/null || true
  done
  # sanity: hostname omitted for host-net sandboxes
  strings /usr/local/bin/kubelet | grep -q "unable to set hostname" || true
'

echo "== distribute binaries =="
tmpdir=$(mktemp -d)
BINS=(kubeadm kube-apiserver kube-api-gateway kubelet kube-controller-manager kube-scheduler kubectl crictl)
for b in "${BINS[@]}"; do
  "${SCP[@]}" "almalinux@${PRIMARY}:/usr/local/bin/$b" "$tmpdir/$b"
done
for ip in "${NODES_CP[@]:1}" "${NODES_W[@]}"; do
  for b in "${BINS[@]}"; do
    "${SCP[@]}" "$tmpdir/$b" "almalinux@$ip:/tmp/$b.new"
  done
  ssh_n "$ip" 'for b in kubeadm kube-apiserver kube-api-gateway kubelet kube-controller-manager kube-scheduler kubectl crictl; do
    sudo install -m 0755 /tmp/$b.new /usr/local/bin/$b
    sudo restorecon /usr/local/bin/$b 2>/dev/null || true
    rm -f /tmp/$b.new
  done'
  echo "bins -> $ip"
done
rm -rf "$tmpdir"

fix_runtime() {
  local ip=$1
  echo "--- runtime $ip ---"
  ssh_n "$ip" 'set -e
    sudo dnf install -y containerd runc 2>&1 | tail -n 5
    sudo mkdir -p /etc/containerd /var/log/k8s-rust /etc/kubernetes
    containerd config default | sudo tee /etc/containerd/config.toml >/dev/null
    # kubelet/sandbox uses cgroupfs paths (/k8s.io/...), not systemd slices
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
ExecStart=/usr/local/bin/kube-apiserver --root-dir /etc/kubernetes --bind [::]:6443 --allow-tcp
Restart=always
RestartSec=2
CPUQuota=200%
MemoryMax=3G
MemoryHigh=2500M
StandardOutput=append:/var/log/k8s-rust/kube-apiserver.log
StandardError=append:/var/log/k8s-rust/kube-apiserver.log
[Install]
WantedBy=multi-user.target
EOF
    # kube-api-gateway (H2→H3) is installed but left disabled: watch fan-out
    # pegged primary CPU/RAM. Re-enable only after connection pooling lands.
    sudo tee /etc/systemd/system/kube-api-gateway.service >/dev/null <<EOF
[Unit]
Description=Kubernetes API TCP gateway (HTTP/2 to HTTP/3) — DISABLED by default
After=kube-apiserver.service
Wants=kube-apiserver.service
[Service]
ExecStart=/usr/local/bin/kube-api-gateway --root-dir /etc/kubernetes --listen [::]:6443 --upstream 127.0.0.1:6443 --kubeconfig /etc/kubernetes/admin.conf
Restart=always
RestartSec=2
CPUQuota=100%
MemoryMax=1G
StandardOutput=append:/var/log/k8s-rust/kube-api-gateway.log
StandardError=append:/var/log/k8s-rust/kube-api-gateway.log
[Install]
WantedBy=multi-user.target
EOF
    sudo systemctl disable kube-api-gateway 2>/dev/null || true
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

echo "== kubeadm init (files) on $PRIMARY =="
ssh_n "$PRIMARY" "sudo /usr/local/bin/kubeadm init \
  --root-dir /etc/kubernetes \
  --node-name ${NAMES_CP[0]} \
  --apiserver-advertise-address $PRIMARY \
  --service-cidr '$SERVICE_CIDR' \
  --certificate-key '$CERT_KEY' \
  --skip-phases wait-control-plane,upload-config,upload-certs,mark-control-plane,addon 2>&1 | tee /tmp/kubeadm-init1.log | tail -n 25"

ssh_n "$PRIMARY" 'sudo systemctl enable --now kube-apiserver; sudo systemctl disable --now kube-api-gateway 2>/dev/null || true; sleep 5; systemctl is-active kube-apiserver; curl -sk --max-time 5 https://127.0.0.1:6443/healthz; echo'

echo "== kubeadm init (upload) =="
ssh_n "$PRIMARY" "sudo /usr/local/bin/kubeadm init \
  --root-dir /etc/kubernetes \
  --node-name ${NAMES_CP[0]} \
  --apiserver-advertise-address $PRIMARY \
  --service-cidr '$SERVICE_CIDR' \
  --certificate-key '$CERT_KEY' \
  --skip-phases addon/kube-proxy 2>&1 | tee /tmp/kubeadm-init2.log | tail -n 40"

JOIN_META=$(ssh_n "$PRIMARY" 'TOKEN=$(sudo cat /etc/kubernetes/bootstrap-token | tr -d "\n")
HASH=$(grep -oE "sha256:[a-f0-9]+" /tmp/kubeadm-init2.log | head -1)
# CA is EC — use openssl pkey, not rsa
if [ -z "$HASH" ] || [ "$HASH" = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" ]; then
  HASH=$(sudo openssl x509 -in /etc/kubernetes/pki/ca.crt -pubkey -noout 2>/dev/null \
    | openssl pkey -pubin -outform der 2>/dev/null | sha256sum | awk "{print \"sha256:\"\$1}")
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
# refuse empty-hash (broken openssl rsa on EC certs)
test "$HASH" != "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

echo "== join control planes (HA) =="
for i in 1 2; do
  ip=${NODES_CP[$i]}
  name=${NAMES_CP[$i]}
  echo "--- CP $name $ip ---"
  # Skip kubelet-wait-bootstrap: node identity cannot GET unbound static pods (403).
  # Remaining CP phases (mark-control-plane / wait) still run.
  ssh_n "$ip" "sudo /usr/local/bin/kubeadm join ${PRIMARY}:6443 \
    --root-dir /etc/kubernetes \
    --node-name $name \
    --apiserver-advertise-address $ip \
    --control-plane \
    --token $TOKEN \
    --discovery-token-ca-cert-hash $HASH \
    --certificate-key $CERT_KEY \
    --skip-phases kubelet-wait-bootstrap 2>&1 | tee /tmp/join-cp.log | tail -n 40"
  ssh_n "$ip" 'sudo systemctl enable --now kube-apiserver kube-controller-manager kube-scheduler kubelet
    sudo systemctl disable --now kube-api-gateway 2>/dev/null || true
    sleep 4
    systemctl is-active kubelet kube-apiserver kube-controller-manager kube-scheduler || true
    # ensure control-plane role if join marked it
    sudo env KUBECONFIG=/etc/kubernetes/admin.conf kubectl get node "$(hostname)" -o wide 2>/dev/null || true
  '
done

echo "== join workers =="
for i in 0 1 2; do
  ip=${NODES_W[$i]}
  name=${NAMES_W[$i]}
  echo "--- W $name $ip ---"
  ssh_n "$ip" "sudo /usr/local/bin/kubeadm join ${PRIMARY}:6443 \
    --root-dir /etc/kubernetes \
    --node-name $name \
    --token $TOKEN \
    --discovery-token-ca-cert-hash $HASH 2>&1 | tee /tmp/join-w.log | tail -n 20"
  ssh_n "$ip" 'sudo systemctl enable --now kubelet; sleep 2; systemctl is-active kubelet'
done

sleep 10
echo "== nodes =="
ssh_n "$PRIMARY" 'sudo env KUBECONFIG=/etc/kubernetes/admin.conf /usr/local/bin/kubectl get nodes -owide'

echo "== cilium CRDs + helm =="
ssh_n "$PRIMARY" 'set -e
  export PATH=/usr/local/bin:$PATH
  sudo cp /etc/kubernetes/admin.conf /home/almalinux/admin.conf
  sudo chown almalinux:almalinux /home/almalinux/admin.conf
  export KUBECONFIG=/home/almalinux/admin.conf
  # fix CoreDNS image if old addon path leaked
  if [ -f /etc/kubernetes/addons/coredns.yaml ]; then
    sudo sed -i "s|registry.k8s.io/coredns:v1.15.0|registry.k8s.io/coredns/coredns:v1.12.0|g" /etc/kubernetes/addons/coredns.yaml || true
    kubectl apply -f /etc/kubernetes/addons/coredns.yaml 2>&1 | tail -n 5 || true
  fi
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
  # Match pertisk-vms CRI-O Cilium settings for fair runtime compare.
  helm install cilium cilium/cilium --version 1.20.5 \
    --namespace kube-system \
    --set ipv4.enabled=true \
    --set ipv6.enabled=true \
    --set ipam.mode=kubernetes \
    --set kubeProxyReplacement=true \
    --set bpf.masquerade=true \
    --set routingMode=tunnel \
    --set tunnelProtocol=vxlan \
    --set cni.exclusive=true \
    --set cni.install=true \
    --set envoy.enabled=false \
    --set l7Proxy=false \
    --set loadBalancer.l7.backend=none \
    --set k8sServiceHost='"$PRIMARY"' \
    --set k8sServicePort=6443 \
    --set operator.replicas=2 \
    --set operator.skipCRDCreation=true \
    --set hubble.enabled=false \
    --set hubble.relay.enabled=false \
    --set hubble.ui.enabled=false \
    2>&1 | tee /tmp/cilium-helm.log | tail -n 40
'

echo "== wait cilium (6 nodes) =="
for n in $(seq 1 48); do
  out=$(ssh_n "$PRIMARY" 'export KUBECONFIG=/home/almalinux/admin.conf
    kubectl get nodes -owide 2>/dev/null
    kubectl get ds -n kube-system 2>/dev/null
    kubectl get pods -n kube-system 2>/dev/null | head -40')
  echo "[$n]"
  echo "$out" | tail -n 35
  if echo "$out" | grep -E 'cilium[[:space:]]+6[[:space:]]+6[[:space:]]+6' >/dev/null; then
    echo CILIUM_READY
    break
  fi
  sleep 10
done

ssh_n "$PRIMARY" '
  export KUBECONFIG=/home/almalinux/admin.conf
  kubectl get nodes -owide
  kubectl get ds -n kube-system
  kubectl get pods -n kube-system -owide
  sudo cp /etc/kubernetes/admin.conf /home/almalinux/admin.conf
  sudo chown almalinux:almalinux /home/almalinux/admin.conf
'
"${SCP[@]}" "almalinux@${PRIMARY}:/home/almalinux/admin.conf" /Users/nat/.kube/rust-k8s/rust-k8s-proxmox.yaml
echo DONE
