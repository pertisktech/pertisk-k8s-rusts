# k8s-rust-apps

Native Kubernetes components in Rust. The Go tree at `../k8s-go-apps` is the behavior reference. These binaries do not wrap `kubeadm`, `kubelet`, or `kube-apiserver`.

| Crate | Role |
| --- | --- |
| `k8s-release` | Release versions, emulation / minimum compatibility, feature phase (alpha, beta, GA) |
| `k8s-phase` | Ordered nested workflows used by kubeadm |
| `k8s-transport` | HTTP/3 for the API and watches. WebTransport for exec, attach, logs, and port-forward |
| `k8s-api` | HTTP/3 API plus `kube-apiserver`, `kubelet`, `kubectl`, `kube-controller-manager`, `kube-scheduler`, and `kube-proxy` |
| `k8s-component` | Shared identity for the native binaries |
| `kubeadm` | `init`, `join`, `reset`, `upgrade` phase graphs |

`kubeadm init` writes certificates, kubeconfigs, and static pod manifests under `--root-dir` (default `kubernetes/`). Start `kube-apiserver` with those certificates, then run init again so it can upload config, certificates, addons, and `kube-public/cluster-info`. `kubeadm join HOST:PORT --token TOKEN --discovery-token-ca-cert-hash sha256:... --node-name worker --root-dir kubernetes-worker` checks that hash, then asks the apiserver to sign a kubelet certificate and registers the node. Control-plane join is still unimplemented. `kubelet --once` registers the node, publishes static pods, and marks bound pods Running. `kube-controller-manager` creates Deployment and DaemonSet pods and Service Endpoints. `kube-scheduler` binds pods that have no node. `kube-proxy` writes `kube-proxy-rules` from those Endpoints. Without `--once`, those three and `kubelet` watch the HTTP/3 API and reconcile when an object changes. Identical updates do not emit a new event. Kubelet starts a pod's `command` off the host network and writes stdout to `pods/<namespace>/<name>/log`. Linux puts that process in a new network namespace. macOS starts it with network access denied. Host-network pods, including the static control-plane pods, are not started, and pods with only an image are skipped. `kubectl exec` opens a `v5.channel.k8s.io` session on HTTP/3. The apiserver proxies it to the kubelet, which runs that command on the host. `kubectl logs` returns the pod process output plus exec output. `kubectl port-forward` uses `portforward.k8s.io` and dials a port on the kubelet host. SPDY remotecommand is refused.

```bash
cargo test
cargo run -p kubeadm -- init --root-dir kubernetes \
  --skip-phases wait-control-plane,upload-config,upload-certs,mark-control-plane,addon
cargo run -p k8s-api --bin kube-apiserver -- --root-dir kubernetes
cargo run -p kubeadm -- init --root-dir kubernetes
cargo run -p k8s-api --bin kubelet -- --root-dir kubernetes --once
cargo run -p k8s-api --bin kube-controller-manager -- --kubeconfig kubernetes/admin.conf --once
cargo run -p k8s-api --bin kube-scheduler -- --kubeconfig kubernetes/admin.conf --once
cargo run -p k8s-api --bin kubelet -- --root-dir kubernetes --once
cargo run -p k8s-api --bin kube-controller-manager -- --kubeconfig kubernetes/admin.conf --once
cargo run -p k8s-api --bin kube-proxy -- --kubeconfig kubernetes/admin.conf --root-dir kubernetes --once
cargo run -p k8s-api --bin kubectl -- --kubeconfig kubernetes/admin.conf get pods -n kube-system
cargo run -p k8s-api --bin kubectl -- --kubeconfig kubernetes/admin.conf exec -n kube-system etcd echo hello
cargo run -p k8s-api --bin kubectl -- --kubeconfig kubernetes/admin.conf logs -n kube-system etcd
cargo run -p k8s-api --bin kubectl -- --kubeconfig kubernetes/admin.conf port-forward -n kube-system etcd 8080:80
```
