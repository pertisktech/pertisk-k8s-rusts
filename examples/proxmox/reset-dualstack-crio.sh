#!/usr/bin/env bash
# HA dual-stack: 3 masters + 3 workers (examples/proxmox/vm.md).
# Runtime: CRI-O + CNI. CNI: Cilium dual-stack eBPF (kube-proxy replacement).
set -euo pipefail

ROOT=/Users/nat/projects/pertisk-tech/pertisk-k8s-rusts
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
NODES_CP=(10.1.1.39 10.1.1.209 10.1.1.14)
NODES_W=(10.1.1.122 10.1.1.111 10.1.1.142)
ALL=("${NODES_CP[@]}" "${NODES_W[@]}")
NAMES_CP=(k8s-rust-master k8s-rust-master-1 k8s-rust-master-2)
NAMES_W=(k8s-rust-worker k8s-rust-worker-1 k8s-rust-worker-2)
PRIMARY=${NODES_CP[0]}
SERVICE_CIDR="10.96.0.0/12,fd00:10:96::/112"
CERT_KEY="0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
CRIO_VER=1.37
CRICTL_VER=v1.37.0
CILIUM_VER=1.20.5
SSH=(ssh -o ConnectTimeout=25 -o StrictHostKeyChecking=accept-new -o BatchMode=yes)
SCP=(scp -o ConnectTimeout=25 -o StrictHostKeyChecking=accept-new -q)

ssh_n() { "${SSH[@]}" "almalinux@$1" "${@:2}"; }

BINS=(kubeadm kube-apiserver kube-api-gateway kubelet kube-controller-manager kube-scheduler kubectl)

echo "== sync sources + build on primary =="
rsync -az --exclude target --exclude .git -e 'ssh -o ConnectTimeout=25 -o StrictHostKeyChecking=accept-new' \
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
'

echo "== ensure crictl on primary =="
ssh_n "$PRIMARY" "set -e
  if ! test -x /usr/local/bin/crictl; then
    curl -fsSL -o /tmp/crictl.tgz \
      https://github.com/kubernetes-sigs/cri-tools/releases/download/${CRICTL_VER}/crictl-${CRICTL_VER}-linux-amd64.tar.gz
    tar -xzf /tmp/crictl.tgz -C /tmp crictl
    sudo install -m 0755 /tmp/crictl /usr/local/bin/crictl
  fi
  crictl --version || true
"

echo "== distribute binaries =="
tmpdir=$(mktemp -d)
trap 'rm -rf "$tmpdir"' EXIT
for b in "${BINS[@]}" crictl; do
  "${SCP[@]}" "almalinux@${PRIMARY}:/usr/local/bin/$b" "$tmpdir/$b"
done
ls -la "$tmpdir"

for ip in "${ALL[@]}"; do
  echo "--- copy bins to $ip ---"
  for b in "${BINS[@]}" crictl; do
    "${SCP[@]}" "$tmpdir/$b" "almalinux@$ip:/tmp/$b.new"
  done
  "${SCP[@]}" "$SCRIPT_DIR/remote-fix-crio.sh" "almalinux@$ip:/tmp/remote-fix-crio.sh"
  ssh_n "$ip" 'set -e
    for b in kubeadm kube-apiserver kube-api-gateway kubelet kube-controller-manager kube-scheduler kubectl crictl; do
      sudo install -m 0755 /tmp/$b.new /usr/local/bin/$b
      sudo restorecon /usr/local/bin/$b 2>/dev/null || true
      rm -f /tmp/$b.new
    done
    chmod +x /tmp/remote-fix-crio.sh
    kubeadm version 2>/dev/null | head -1 || true
    crictl --version 2>/dev/null || true'
  echo "bins -> $ip"
done

fix_runtime() {
  local ip=$1
  echo "--- runtime (cri-o) $ip ---"
  ssh_n "$ip" "CRIO_VER=$CRIO_VER bash /tmp/remote-fix-crio.sh"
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

echo "== fix runtime (CRI-O + CNI plugins) =="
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
systemctl is-active kubelet kube-controller-manager kube-scheduler crio || true
')
echo "$JOIN_META"
TOKEN=$(echo "$JOIN_META" | awk -F= '/^TOKEN=/{print $2}')
HASH=$(echo "$JOIN_META" | awk -F= '/^HASH=/{print $2}')
test -n "$TOKEN" && test -n "$HASH"
test "$HASH" != "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

echo "== join control planes (HA) =="
for i in 1 2; do
  ip=${NODES_CP[$i]}
  name=${NAMES_CP[$i]}
  echo "--- CP $name $ip ---"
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
    systemctl is-active kubelet kube-apiserver kube-controller-manager kube-scheduler crio || true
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
  ssh_n "$ip" 'sudo systemctl enable --now kubelet; sleep 2; systemctl is-active kubelet crio'
done

sleep 10
echo "== nodes =="
ssh_n "$PRIMARY" 'sudo env KUBECONFIG=/etc/kubernetes/admin.conf /usr/local/bin/kubectl get nodes -owide'

echo "== cilium CRDs + helm (dual-stack eBPF) =="
ssh_n "$PRIMARY" "set -e
  export PATH=/usr/local/bin:\$PATH
  sudo cp /etc/kubernetes/admin.conf /home/almalinux/admin.conf
  sudo chown almalinux:almalinux /home/almalinux/admin.conf
  export KUBECONFIG=/home/almalinux/admin.conf
  if [ -f /etc/kubernetes/addons/coredns.yaml ]; then
    sudo sed -i 's|registry.k8s.io/coredns:v1.15.0|registry.k8s.io/coredns/coredns:v1.12.0|g' /etc/kubernetes/addons/coredns.yaml || true
    kubectl apply -f /etc/kubernetes/addons/coredns.yaml 2>&1 | tail -n 5 || true
  fi
  if ! command -v helm >/dev/null; then
    curl -fsSL https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | bash
  fi
  helm repo add cilium https://helm.cilium.io/ 2>/dev/null || true
  helm repo update cilium >/dev/null
  rm -rf /tmp/cilium-crds && mkdir -p /tmp/cilium-crds
  python3 - <<'PY'
import json, urllib.request, pathlib
out = pathlib.Path('/tmp/cilium-crds')
base = 'https://api.github.com/repos/cilium/cilium/contents/pkg/k8s/apis/cilium.io/client/crds'
ver = '${CILIUM_VER}'
for api in ('v2', 'v2alpha1'):
    with urllib.request.urlopen(f'{base}/{api}?ref=v{ver}') as r:
        items = json.load(r)
    for x in items:
        if not x['name'].endswith('.yaml'):
            continue
        data = urllib.request.urlopen(x['download_url']).read()
        (out / x['name']).write_bytes(data)
        print('crd', x['name'], len(data))
PY
  cat /tmp/cilium-crds/*.yaml > /tmp/cilium-crds-all.yaml
  kubectl apply -f /tmp/cilium-crds-all.yaml 2>&1 | tail -n 30
  helm uninstall cilium -n kube-system 2>/dev/null || true
  kubectl delete secret -n kube-system --selector=owner=helm,name=cilium 2>/dev/null || true
  helm install cilium cilium/cilium --version ${CILIUM_VER} \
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
    --set k8sServiceHost=${PRIMARY} \
    --set k8sServicePort=6443 \
    --set operator.replicas=2 \
    --set operator.skipCRDCreation=true \
    --set hubble.enabled=false \
    --set hubble.relay.enabled=false \
    --set hubble.ui.enabled=false \
    2>&1 | tee /tmp/cilium-helm.log | tail -n 40
"

echo "== wait cilium (6 nodes) =="
for n in $(seq 1 60); do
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
  kubectl get nodes -o custom-columns=NAME:.metadata.name,RUNTIME:.status.nodeInfo.containerRuntimeVersion,OS:.status.nodeInfo.osImage
  sudo cp /etc/kubernetes/admin.conf /home/almalinux/admin.conf
  sudo chown almalinux:almalinux /home/almalinux/admin.conf
'
mkdir -p /Users/nat/.kube/rust-k8s
"${SCP[@]}" "almalinux@${PRIMARY}:/home/almalinux/admin.conf" /Users/nat/.kube/rust-k8s/rust-k8s-proxmox.yaml
echo "kubeconfig -> /Users/nat/.kube/rust-k8s/rust-k8s-proxmox.yaml"
echo DONE
