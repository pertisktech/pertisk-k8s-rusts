#!/usr/bin/env bash
# Soft soak against the lab compose stack. Lab only — not a conformance suite.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/examples/slatedb-etcd/compose.yaml")
PREFIX="pertisk/soak-$(date -u +%Y%m%dT%H%M%SZ)"

run() { "${COMPOSE[@]}" "$@"; }
ect1() { run exec -T member-1 etcdctl "$@"; }

echo "==> ensure stack is up"
run up -d --wait

echo "==> health"
ect1 endpoint health

echo "==> baseline put/get"
ect1 put "$PREFIX/hello" world
test "$(ect1 get "$PREFIX/hello" --print-value-only)" = "world"

echo "==> write load (200 puts)"
for i in $(seq 1 200); do
  ect1 put "$PREFIX/k-$i" "v-$i" >/dev/null
done

echo "==> stop member-3 (minority)"
run stop member-3
sleep 2

echo "==> writes while member-3 down"
for i in $(seq 201 250); do
  ect1 put "$PREFIX/k-$i" "v-$i" >/dev/null
done
# Only probe surviving members; full ETCDCTL_ENDPOINTS includes the stopped peer.
run exec -T -e ETCDCTL_ENDPOINTS=127.0.0.1:2379,127.0.0.1:2381 member-1 \
  etcdctl endpoint health

echo "==> restart member-3"
run start member-3
# Wait until all three report healthy again.
for _ in $(seq 1 30); do
  if ect1 endpoint health >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
ect1 endpoint health

echo "==> verify keys after rejoin"
test "$(ect1 get "$PREFIX/k-250" --print-value-only)" = "v-250"
test "$(ect1 get "$PREFIX/hello" --print-value-only)" = "world"

if [[ "${SOAK_PAUSE_OBJECT_STORE:-}" == "1" ]]; then
  echo "==> brief object-store pause (RustFS stop/start)"
  run stop rustfs
  sleep 5
  # committed raft data should still serve reads from members
  ect1 get "$PREFIX/hello" --print-value-only >/dev/null || true
  run start rustfs
  run up -d --wait
  sleep 5
  ect1 endpoint health
  test "$(ect1 get "$PREFIX/hello" --print-value-only)" = "world"
fi

echo "soak OK ($PREFIX)"
