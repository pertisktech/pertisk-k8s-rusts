#!/usr/bin/env bash
# Set the workspace version from a release tag so the tag is the only place a
# release number has to be written. Cargo.toml and Cargo.lock are rewritten in
# place (CI checkout); binaries then report the tag through CARGO_PKG_VERSION.
# Usage: release-version-check.sh <tag>
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CARGO_TOML="$ROOT/Cargo.toml"

cargo_version() {
  awk -F'"' '
    /^\[/ { section = $0 }
    section == "[workspace.package]" && /^version[[:space:]]*=/ { print $2; exit }
  ' "$CARGO_TOML"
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
[[ -n "$CARGO_VER" ]] || { echo "could not read [workspace.package] version from Cargo.toml" >&2; exit 1; }

if [[ "$PKG_VER" != "$CARGO_VER" ]]; then
  tmp="$(mktemp)"
  awk -v ver="$PKG_VER" '
    /^\[/ { section = $0 }
    section == "[workspace.package]" && !done && /^version[[:space:]]*=/ {
      print "version = \"" ver "\""; done = 1; next
    }
    { print }
  ' "$CARGO_TOML" >"$tmp"
  mv "$tmp" "$CARGO_TOML"
  (cd "$ROOT" && cargo update --workspace --offline 2>/dev/null || cargo update --workspace)
  [[ "$(cargo_version)" == "$PKG_VER" ]] || { echo "failed to set Cargo.toml version to $PKG_VER" >&2; exit 1; }
fi

echo "release-version-check ok: tag=$TAG cargo=$PKG_VER (was $CARGO_VER)"
