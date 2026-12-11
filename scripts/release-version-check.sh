#!/usr/bin/env bash
# Fail if a release tag does not match Cargo.toml.
# Usage: release-version-check.sh <tag>
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CARGO_TOML="$ROOT/Cargo.toml"

cargo_version() {
  awk -F'"' '/^version[[:space:]]*=/ { print $2; exit }' "$CARGO_TOML"
}

# 0.1.0 and v0.1.0 are the same release. Cargo.toml stores the number without v.
release_number() {
  local value="$1"
  value="${value#v}"
  printf '%s' "$value"
}

TAG="${1:-${K8S_RELEASE_TAG:-}}"
[[ -n "$TAG" ]] || { echo "usage: release-version-check.sh <tag>" >&2; exit 1; }
[[ "$TAG" =~ ^v?[0-9]+\.[0-9]+\.[0-9]+$ ]] || {
  echo "tag must be MAJOR.MINOR.PATCH or vMAJOR.MINOR.PATCH (got $TAG)" >&2
  exit 1
}

PKG_VER="$(release_number "$TAG")"
CARGO_VER="$(cargo_version)"
[[ -n "$CARGO_VER" ]] || { echo "could not read version from Cargo.toml" >&2; exit 1; }

if [[ "$PKG_VER" != "$CARGO_VER" ]]; then
  echo "Cargo.toml version $CARGO_VER does not match tag $TAG (expected $PKG_VER)" >&2
  exit 1
fi

echo "release-version-check ok: tag=$TAG cargo=$CARGO_VER"
