#!/usr/bin/env bash
# Hit the API every 0.1s and sample master CPU/RSS.
# Usage: INTERVAL=0.1 DURATION=60 ./examples/proxmox/stress-api-0.1s.sh
set -euo pipefail

INTERVAL="${INTERVAL:-0.1}"
DURATION="${DURATION:-60}"
MASTER="${MASTER:-10.1.1.39}"
KUBECONFIG="${KUBECONFIG:-$HOME/.kube/rust-k8s/rust-k8s-proxmox.yaml}"
export KUBECONFIG

echo "stress: interval=${INTERVAL}s duration=${DURATION}s kubeconfig=$KUBECONFIG"
echo "paths: /healthz, nodes, pods -A (round-robin)"

ssh_sample() {
  ssh -o ConnectTimeout=4 -o BatchMode=yes "almalinux@${MASTER}" \
    'printf "load=%s api_cpu=%s api_rss_kb=%s gw_cpu=%s gw_rss_kb=%s\n" \
      "$(awk "{print \$1}" /proc/loadavg)" \
      "$(ps -o pcpu= -C kube-apiserver 2>/dev/null | head -1 | tr -d " ")" \
      "$(ps -o rss= -C kube-apiserver 2>/dev/null | head -1 | tr -d " ")" \
      "$(ps -o pcpu= -C kube-api-gateway 2>/dev/null | head -1 | tr -d " ")" \
      "$(ps -o rss= -C kube-api-gateway 2>/dev/null | head -1 | tr -d " ")"' \
    2>/dev/null || echo "sample: master unreachable"
}

PATHS=(
  "get nodes"
  "get pods -A"
  "get ns"
  "version"
)

ok=0
fail=0
start=$(date +%s)
next_sample=$start
i=0

ssh_sample
echo "--- stress start ---"

while true; do
  now=$(date +%s)
  if (( now - start >= DURATION )); then
    break
  fi
  cmd=${PATHS[$((i % ${#PATHS[@]}))]}
  i=$((i + 1))
  t0=$(date +%s%N)
  if kubectl $cmd >/dev/null 2>&1; then
    ok=$((ok + 1))
  else
    fail=$((fail + 1))
  fi
  t1=$(date +%s%N)
  elapsed_ms=$(( (t1 - t0) / 1000000 ))

  if (( now >= next_sample )); then
    echo "[t=$((now - start))s] ok=$ok fail=$fail last_ms=$elapsed_ms $(ssh_sample)"
    next_sample=$((now + 5))
  fi

  # sleep remaining of INTERVAL (best-effort)
  python3 - "$INTERVAL" "$elapsed_ms" <<'PY' 2>/dev/null || sleep "$INTERVAL"
import sys, time
interval = float(sys.argv[1])
elapsed_ms = float(sys.argv[2])
remain = interval - elapsed_ms / 1000.0
if remain > 0:
    time.sleep(remain)
PY
done

echo "--- stress done ---"
echo "ok=$ok fail=$fail rate≈$(python3 -c "print(round(($ok+$fail)/max($DURATION,1),1))")/s"
ssh_sample
