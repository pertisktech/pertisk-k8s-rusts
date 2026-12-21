#!/usr/bin/env bash
# Build + distribute + restart control-plane bins without wiping the cluster.
# Use this after exec/TTY/WebSocket fixes instead of a full reset-dualstack-*.sh.
set -euo pipefail

ROOT=/Users/nat/projects/pertisk-tech/pertisk-k8s-rusts
NODES_CP=(10.1.1.39 10.1.1.209 10.1.1.14)
NODES_W=(10.1.1.134 10.1.1.111 10.1.1.142)
ALL=("${NODES_CP[@]}" "${NODES_W[@]}")
PRIMARY=${NODES_CP[0]}
SSH=(ssh -o ConnectTimeout=25 -o StrictHostKeyChecking=no -o BatchMode=yes)
SCP=(scp -o ConnectTimeout=25 -o StrictHostKeyChecking=no -q)

ssh_n() { "${SSH[@]}" "almalinux@$1" "${@:2}"; }

BINS=(kube-apiserver kube-api-gateway kubelet kube-controller-manager kube-scheduler kubectl)

echo "== sync + build on primary ${PRIMARY} =="
rsync -az --exclude target --exclude .git -e 'ssh -o ConnectTimeout=25 -o StrictHostKeyChecking=no' \
  "$ROOT/" "almalinux@${PRIMARY}:/home/almalinux/pertisk-k8s-rusts/"
ssh_n "$PRIMARY" 'set -e
  cd ~/pertisk-k8s-rusts && source ~/.cargo/env
  cargo build --release -p k8s-api \
    --bin kube-apiserver --bin kube-api-gateway --bin kubelet \
    --bin kube-controller-manager --bin kube-scheduler --bin kubectl 2>&1 | tail -n 12
  for b in kube-apiserver kube-api-gateway kubelet kube-controller-manager kube-scheduler kubectl; do
    sudo install -m 0755 target/release/$b /usr/local/bin/$b
    sudo restorecon /usr/local/bin/$b 2>/dev/null || true
  done
'

echo "== distribute binaries =="
tmpdir=$(mktemp -d)
trap 'rm -rf "$tmpdir"' EXIT
for b in "${BINS[@]}"; do
  "${SCP[@]}" "almalinux@${PRIMARY}:/usr/local/bin/$b" "$tmpdir/$b"
done
for ip in "${ALL[@]}"; do
  [[ "$ip" == "$PRIMARY" ]] && continue
  for b in "${BINS[@]}"; do
    "${SCP[@]}" "$tmpdir/$b" "almalinux@$ip:/tmp/$b.new"
  done
  ssh_n "$ip" 'for b in kube-apiserver kube-api-gateway kubelet kube-controller-manager kube-scheduler kubectl; do
    sudo install -m 0755 /tmp/$b.new /usr/local/bin/$b
    sudo restorecon /usr/local/bin/$b 2>/dev/null || true
    rm -f /tmp/$b.new
  done'
  echo "bins -> $ip"
done

echo "== restart apiserver + kubelet on all nodes =="
for ip in "${ALL[@]}"; do
  ssh_n "$ip" 'set -e
    # Keep gateway disabled; apiserver --allow-tcp serves WS exec directly.
    sudo systemctl disable --now kube-api-gateway 2>/dev/null || true
    if systemctl is-enabled --quiet kube-apiserver 2>/dev/null; then
      sudo systemctl restart kube-apiserver
      sleep 2
      # Workers carry a kube-apiserver unit that never starts; under set -e a
      # non-zero is-active would skip the kubelet restart below.
      systemctl is-active kube-apiserver || true
      curl -sk --max-time 5 https://127.0.0.1:6443/healthz || true
      echo
      for unit in kube-controller-manager kube-scheduler; do
        if systemctl is-enabled --quiet "$unit" 2>/dev/null; then
          sudo systemctl restart "$unit" || true
        fi
      done
    fi
    sudo systemctl restart kubelet || true
    sleep 2
    systemctl is-active kubelet || true
  ' || true
  echo "restarted $ip"
done

echo "== done (proxmox roll-bins) =="
echo "Retry pertisk-kube-app pod/node shells against this cluster."
