# k8s-rust-apps

Native Kubernetes components in Rust targeting Kubernetes `v1.38.0`. The API, watches, exec, attach, logs, and port-forward run over **HTTP/3 (QUIC over UDP)** with no TCP fallback. These binaries do not wrap Go `kubeadm`, `kubelet`, or `kube-apiserver`.

## Crates

| Crate | Role |
| --- | --- |
| `k8s-release` | Release versions, emulation / minimum compatibility, feature stages (alpha, beta, GA) |
| `k8s-phase` | Ordered nested workflows used by `kubeadm` |
| `k8s-transport` | HTTP/3 for the API and watches; WebTransport (`v5.channel.k8s.io`, `portforward.k8s.io`) for streams |
| `k8s-api` | HTTP/3 API plus `kube-apiserver`, `kubelet`, `kubectl`, `kube-controller-manager`, `kube-scheduler`, and `kube-proxy` |
| `k8s-component` | Shared version and identity for all native binaries |
| `kubeadm` | `init`, `join`, `reset`, and `upgrade` phase graphs |

## Features

- **HTTP/3 API & etcd persistence (`kube-apiserver`)**:
  - Serves the Kubernetes API on HTTP/3 (`UDP/6443`, `ALPN: h3`) with mTLS client certificates and service-account bearer tokens (`SelfSubjectReview`).
  - Long-lived HTTP/3 watches (`?watch=1`); identical updates do not emit a new event.
  - Persists objects in a single-node etcd v3 store over gRPC under `<root-dir>/etcd-data/kv.json`.
  - Refuses SPDY remotecommand.
- **RBAC & Node Authorization**:
  - Enforces `Role`, `ClusterRole`, `RoleBinding`, and `ClusterRoleBinding`.
  - Seeds bounded bootstrap `ClusterRole`s and bindings at startup for `system:kube-controller-manager` and `system:kube-scheduler` without overwriting operator edits.
  - Restricts `system:node:<name>` kubelets to their own node, pods assigned to that node, and only secrets/configmaps referenced by those pods.
- **Cluster Lifecycle (`kubeadm`)**:
  - `init`: writes PKI, kubeconfigs, static pod manifests, kubelet config, and join command under `--root-dir` (default `kubernetes/`); second run uploads config, certs, bootstrap token, node labels, and addons.
  - `join`: worker join verifies `--discovery-token-ca-cert-hash`, exchanges `--token` for a kubelet client + serving certificate, and registers the node; `--control-plane --certificate-key` downloads sealed certs and marks the node.
  - `reset`, `upgrade apply` (one minor version at a time), and `upgrade node`.
- **Control Plane & Node Loops**:
  - `kube-controller-manager`: reconciles Deployment replicas, DaemonSet pods on Ready nodes, and Service Endpoints.
  - `kube-scheduler`: binds unscheduled pods to Ready nodes.
  - `kubelet`: registers the node, publishes static pods, supervises pod `command` processes off the host network (Linux network namespace + `chroot` for pulled OCI images; macOS sandboxed execution), skips host-network static pod ports already bound, and serves HTTP/3 exec/attach/logs/port-forward.
  - `kube-proxy`: userspace TCP and per-client UDP forwarding (30s idle timeout) recorded in `kube-proxy-rules`; opt-in `--cluster-ip-alias` (requires root) adds `/32` ClusterIPs to `lo` / `lo0`, binds `ClusterIP:port`, and removes aliases on Ctrl-C / SIGTERM.
- **Native `kubectl` over HTTP/3**:
  - Reads `--kubeconfig` or `$KUBECONFIG` (defaults to `kubernetes/admin.conf`).
  - `version`, `get` (`-n`, `-A` / `--all-namespaces`, `-o wide|json|yaml`), `apply -f`, `create` (`namespace`/`ns`, `configmap`/`cm`, `secret`), `describe`, `delete` (`<resource> <name>` or `-f`), `logs`, `exec` (multi-stream `v5.channel.k8s.io`), and `port-forward` (`portforward.k8s.io`).

## Quick Start

```bash
cargo test
cargo run -p kubeadm -- init --root-dir kubernetes \
  --skip-phases wait-control-plane,upload-config,upload-certs,mark-control-plane,addon
cargo run -p k8s-api --bin kube-apiserver -- --root-dir kubernetes
cargo run -p kubeadm -- init --root-dir kubernetes
cargo run -p k8s-api --bin kubelet -- --root-dir kubernetes --once
cargo run -p k8s-api --bin kube-controller-manager -- --kubeconfig kubernetes/controller-manager.conf --once
cargo run -p k8s-api --bin kube-scheduler -- --kubeconfig kubernetes/scheduler.conf --once
cargo run -p k8s-api --bin kubelet -- --root-dir kubernetes --once
cargo run -p k8s-api --bin kube-controller-manager -- --kubeconfig kubernetes/controller-manager.conf --once
cargo run -p k8s-api --bin kube-proxy -- --kubeconfig kubernetes/admin.conf --root-dir kubernetes --once

export KUBECONFIG=kubernetes/admin.conf
cargo run -p k8s-api --bin kubectl -- get nodes -owide
cargo run -p k8s-api --bin kubectl -- get pods -A -owide
cargo run -p k8s-api --bin kubectl -- exec -n kube-system etcd echo hello
cargo run -p k8s-api --bin kubectl -- logs -n kube-system etcd
cargo run -p k8s-api --bin kubectl -- port-forward -n kube-system etcd 8080:80
```

## Releases

Tagged releases (`v*.*.*` / `*.*.*`) build individual Linux binaries for `amd64` and `arm64` (`kubectl`, `kubeadm`, `kubelet`, `kube-apiserver`, `kube-controller-manager`, `kube-scheduler`, `kube-proxy`) with `.sha256` checksums via `.github/workflows/release.yml`.
