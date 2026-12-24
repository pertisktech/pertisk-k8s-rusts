#!/usr/bin/env bash
# Build all pertisk-k8s-rusts release binaries for one Linux arch.
#
# Usage: scripts/release-build.sh <amd64|arm64>
#
# The arch that matches this machine is a normal cargo build when the host
# glibc is not newer than K8S_GLIBC; otherwise, and for the other arch, it is
# cargo-zigbuild against glibc K8S_GLIBC, so one self-hosted runner can publish
# both tag assets. pertisk-kos ships glibc 2.36 and EL9 mgmt hosts 2.34, so a
# binary linked against a newer glibc does not start there.
#
# Env:
#   K8S_RELEASE_OUT          Directory that receives the binaries (default: dist/<arch>)
#   K8S_GLIBC                Newest glibc the binaries may need (default: 2.34)
#   ZIG_VERSION              Zig used for the cross build (default: 0.17.1)
#   CARGO_ZIGBUILD_VERSION   cargo-zigbuild release (default: 0.24.1)
set -euo pipefail

ARCH="${1:?usage: release-build.sh amd64|arm64}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="${K8S_RELEASE_OUT:-$ROOT/dist/$ARCH}"

BINS=(
  kubeadm
  kube-apiserver
  kube-api-gateway
  kube-controller-manager
  kube-scheduler
  kubelet
  kube-proxy
  kubectl
)

case "$ARCH" in
  amd64) TARGET=x86_64-unknown-linux-gnu ;;
  arm64) TARGET=aarch64-unknown-linux-gnu ;;
  *)
    echo "unsupported arch: $ARCH (use amd64 or arm64)" >&2
    exit 1
    ;;
esac

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64|Linux-amd64)
    HOST=amd64
    ZIG_ARCH=x86_64
    ;;
  Linux-aarch64|Linux-arm64)
    HOST=arm64
    ZIG_ARCH=aarch64
    ;;
  *)
    echo "release-build.sh runs on Linux x86_64 or aarch64 (found $(uname -s) $(uname -m))" >&2
    exit 1
    ;;
esac

assert_elf_arch() {
  local bin="$1"
  local arch="$2"
  local hdr
  command -v readelf >/dev/null 2>&1 || {
    echo "readelf is required to check the $arch binary" >&2
    exit 1
  }
  hdr="$(readelf -h "$bin")"
  case "$arch" in
    amd64)
      grep -q 'X86-64' <<<"$hdr" || {
        echo "expected an x86-64 ELF for $bin, got:" >&2
        echo "$hdr" >&2
        exit 1
      }
      ;;
    arm64)
      grep -q 'AArch64' <<<"$hdr" || {
        echo "expected an AArch64 ELF for $bin, got:" >&2
        echo "$hdr" >&2
        exit 1
      }
      ;;
  esac
}

install_cross_tools() {
  local zig_version="${ZIG_VERSION:-0.17.1}"
  local zb_version="${CARGO_ZIGBUILD_VERSION:-0.24.1}"
  local prefix="${HOME}/.local"
  local bindir="${prefix}/bin"
  local tmp url alt dest zb_target
  mkdir -p "$bindir"
  export PATH="${bindir}:${PATH}"
  hash -r

  if ! zig version 2>/dev/null | grep -qx "$zig_version"; then
    tmp="$(mktemp)"
    url="https://ziglang.org/download/${zig_version}/zig-${ZIG_ARCH}-linux-${zig_version}.tar.xz"
    alt="https://github.com/ziglang/zig/releases/download/${zig_version}/zig-${ZIG_ARCH}-linux-${zig_version}.tar.xz"
    echo "downloading zig ${zig_version}"
    if ! curl -fsSL --retry 5 --retry-delay 2 -o "$tmp" "$url"; then
      curl -fsSL --retry 5 --retry-delay 2 -o "$tmp" "$alt"
    fi
    dest="${prefix}/zig-linux-${ZIG_ARCH}-${zig_version}"
    rm -rf "$dest"
    mkdir -p "$dest"
    tar -xJf "$tmp" -C "$dest" --strip-components=1
    rm -f "$tmp"
    ln -sfn "${dest}/zig" "${bindir}/zig"
    hash -r
  fi
  export CARGO_ZIGBUILD_ZIG_PATH
  CARGO_ZIGBUILD_ZIG_PATH="$(command -v zig)"
  echo "zig $(zig version)"

  local zb_stamp="${bindir}/cargo-zigbuild.version"
  if [[ ! -x "${bindir}/cargo-zigbuild" ]] || [[ "$(cat "$zb_stamp" 2>/dev/null || true)" != "$zb_version" ]]; then
    case "$ZIG_ARCH" in
      x86_64) zb_target=x86_64-unknown-linux-gnu ;;
      aarch64) zb_target=aarch64-unknown-linux-gnu ;;
    esac
    tmp="$(mktemp -d)"
    echo "downloading cargo-zigbuild ${zb_version}"
    curl -fsSL --retry 5 --retry-delay 2 \
      -o "$tmp/zb.tar.xz" \
      "https://github.com/rust-cross/cargo-zigbuild/releases/download/v${zb_version}/cargo-zigbuild-${zb_target}.tar.xz"
    tar -xJf "$tmp/zb.tar.xz" -C "$tmp"
    install -m 755 "$tmp"/cargo-zigbuild-*/cargo-zigbuild "${bindir}/cargo-zigbuild"
    rm -rf "$tmp"
    printf '%s\n' "$zb_version" >"$zb_stamp"
    hash -r
  fi
  echo "cargo-zigbuild ${zb_version}"
}

# Newest GLIBC_x.y symbol version an ELF needs (empty when none).
needed_glibc() {
  readelf --dyn-syms -W "$1" | grep -oE 'GLIBC_[0-9]+\.[0-9]+(\.[0-9]+)?' |
    sed 's/^GLIBC_//' | sort -uV | tail -1
}

# True when version $1 <= $2.
version_le() {
  [[ "$(printf '%s\n%s\n' "$1" "$2" | sort -V | head -1)" == "$1" ]]
}

GLIBC="${K8S_GLIBC:-2.34}"

# Newest glibc any built binary needs, e.g. 2.39.
built_glibc() {
  local name need newest=""
  for name in "${BINS[@]}"; do
    need="$(needed_glibc "$ROOT/target/${TARGET}/release/${name}")"
    [[ -z "$need" ]] && continue
    if [[ -z "$newest" ]] || ! version_le "$need" "$newest"; then
      newest="$need"
    fi
  done
  printf '%s' "$newest"
}

zigbuild() {
  command -v cmake >/dev/null 2>&1 || {
    echo "cmake is required to build aws-lc for ${TARGET} with cargo-zigbuild" >&2
    exit 1
  }
  install_cross_tools
  echo "zigbuild ${TARGET} against glibc ${GLIBC}"
  cargo zigbuild --locked --release --target "${TARGET}.${GLIBC}" --bins
}

cd "$ROOT"
rustup target add "$TARGET"

if [[ "$ARCH" == "$HOST" ]]; then
  echo "native build ${TARGET}"
  cargo build --locked --release --target "$TARGET" --bins
  need="$(built_glibc)"
  if [[ -n "$need" ]] && ! version_le "$need" "$GLIBC"; then
    echo "native binaries need glibc ${need} (host glibc); rebuilding for ${GLIBC}"
    zigbuild
  fi
else
  zigbuild
fi

mkdir -p "$OUT"
for name in "${BINS[@]}"; do
  bin="$ROOT/target/${TARGET}/release/${name}"
  [[ -x "$bin" ]] || {
    echo "missing binary at $bin" >&2
    exit 1
  }
  assert_elf_arch "$bin" "$ARCH"
  need="$(needed_glibc "$bin")"
  if [[ -n "$need" ]] && ! version_le "$need" "$GLIBC"; then
    echo "$name needs glibc ${need}, newer than K8S_GLIBC=${GLIBC}" >&2
    exit 1
  fi
  cp "$bin" "$OUT/$name"
  chmod 755 "$OUT/$name"
  # pertisk-kos runs these from an initramfs held in RAM. Stripping here rather
  # than in the release profile keeps macOS proc-macro dylibs loadable.
  if command -v strip >/dev/null 2>&1 && [[ "$(uname -s)" == "Linux" ]]; then
    strip "$OUT/$name" 2>/dev/null || true
  fi
done

echo "wrote ${#BINS[@]} binaries to $OUT ($ARCH)"
