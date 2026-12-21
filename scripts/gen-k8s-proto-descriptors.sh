#!/usr/bin/env bash
# Regenerate crates/k8s-api/proto/k8s-api.binpb, the FileDescriptorSet the
# apiserver uses to decode `application/vnd.kubernetes.protobuf` request bodies
# for built-in kinds. Rerun after bumping the upstream Kubernetes version.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
STAGING=${K8S_STAGING:-/Users/nat/projects/kubernetes/base-k8s-go/kubernetes/staging/src}
OUT="$ROOT/crates/k8s-api/proto/k8s-api.binpb"

cd "$STAGING"
protos=$(find k8s.io/api k8s.io/apimachinery -name generated.proto | sort)
mkdir -p "$(dirname "$OUT")"
# shellcheck disable=SC2086 # proto paths contain no spaces
protoc -I . --include_imports -o "$OUT" $protos 2>&1 | grep -v "is unused" || true
echo "wrote $OUT ($(wc -c < "$OUT") bytes)"
