#!/usr/bin/env bash
# Build on proxmox primary (or BIN_SRC), distribute to pertisk-vms, restart
# apiserver+kubelet — no full cluster wipe. Pair with examples/proxmox/roll-bins.sh
# when you also need to rebuild on 10.1.1.39 first.
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
ROOT=/Users/nat/projects/pertisk-tech/pertisk-k8s-rusts
BIN_SRC=${BIN_SRC:-10.1.1.39}
BUILD_FIRST=${BUILD_FIRST:-1}
NODES_CP=(10.1.1.12 10.1.1.242 10.1.1.15)
# Workers as of cluster: worker-1=.11 worker-2=.16 worker-3=.13
NODES_W=(10.1.1.11 10.1.1.16 10.1.1.13)
ALL=("${NODES_CP[@]}" "${NODES_W[@]}")
SSH=(ssh -o ConnectTimeout=25 -o StrictHostKeyChecking=accept-new -o BatchMode=yes)
SCP=(scp -o ConnectTimeout=25 -o StrictHostKeyChecking=accept-new -q)

ssh_n() { "${SSH[@]}" "almalinux@$1" "${@:2}"; }

BINS=(kube-apiserver kube-api-gateway kubelet kube-controller-manager kube-scheduler kubectl)

if [[ "$BUILD_FIRST" == "1" ]]; then
  echo "== build on BIN_SRC ${BIN_SRC} (via proxmox roll-bins build half) =="
  rsync -az --exclude target --exclude .git -e 'ssh -o ConnectTimeout=25 -o StrictHostKeyChecking=no' \
    "$ROOT/" "almalinux@${BIN_SRC}:/home/almalinux/pertisk-k8s-rusts/"
  ssh_n "$BIN_SRC" 'set -e
    cd ~/pertisk-k8s-rusts && source ~/.cargo/env
    cargo build --release -p k8s-api \
      --bin kube-apiserver --bin kube-api-gateway --bin kubelet \
      --bin kube-controller-manager --bin kube-scheduler --bin kubectl 2>&1 | tail -n 12
    for b in kube-apiserver kube-api-gateway kubelet kube-controller-manager kube-scheduler kubectl; do
      sudo install -m 0755 target/release/$b /usr/local/bin/$b
      sudo restorecon /usr/local/bin/$b 2>/dev/null || true
    done
  '
fi

echo "== collect binaries from $BIN_SRC =="
tmpdir=$(mktemp -d)
trap 'rm -rf "$tmpdir"' EXIT
for b in "${BINS[@]}"; do
  "${SCP[@]}" "almalinux@${BIN_SRC}:/usr/local/bin/$b" "$tmpdir/$b"
done

echo "== distribute + restart on pertisk-vms =="
for ip in "${ALL[@]}"; do
  echo "--- $ip ---"
  for b in "${BINS[@]}"; do
    "${SCP[@]}" "$tmpdir/$b" "almalinux@$ip:/tmp/$b.new"
  done
  ssh_n "$ip" 'set -e
    for b in kube-apiserver kube-api-gateway kubelet kube-controller-manager kube-scheduler kubectl; do
      sudo install -m 0755 /tmp/$b.new /usr/local/bin/$b
      sudo restorecon /usr/local/bin/$b 2>/dev/null || true
      rm -f /tmp/$b.new
    done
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
done

echo "== done (pertisk-vms roll-bins) =="
echo "Retry pertisk-kube-app pod/node shells against this cluster."
# silence unused SCRIPT_DIR when not sourcing helpers
: "${SCRIPT_DIR}"
