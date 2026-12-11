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

`kubeadm init` writes certificates, kubeconfigs, and static pod manifests under `--root-dir` (default `kubernetes/`). Start `kube-apiserver` with those certificates, then run init again so it can upload config, certificates, addons, and `kube-public/cluster-info`. The apiserver stores those objects in etcd over gRPC, under `etcd-data` in the root, so a restarted apiserver keeps them. A client certificate is a user named by its subject. A service-account token secret is also a user, and `SelfSubjectReview` reports which one called. Other users need a Role or ClusterRole binding before they can read or change objects. A kubelet certificate `system:node:<name>` can change that node and the pods assigned to it. It can read a secret or configmap only when one of those pods names it. `kubeadm join HOST:PORT --token TOKEN --discovery-token-ca-cert-hash sha256:... --node-name worker --root-dir kubernetes-worker` checks that hash, then asks the apiserver to sign a kubelet certificate and registers the node. `kubeadm join HOST:PORT --control-plane --certificate-key KEY` downloads the certificates init sealed with that key, writes this node's control-plane files, and marks the node. `kubeadm upgrade apply` rewrites control-plane manifests and uploads the ClusterConfiguration, one minor version at a time. `kubeadm upgrade node` rewrites the local kubelet configuration. `kubelet --once` registers the node, publishes static pods, and marks bound pods Running. `kube-controller-manager` creates Deployment and DaemonSet pods and Service Endpoints. `kube-scheduler` binds pods that have no node. `kube-proxy` writes `kube-proxy-rules` and listens on `127.0.0.1` for each TCP service, copying bytes to the first endpoint. For each UDP service it relays datagrams to the first endpoint, with a separate upstream socket per client so replies return to the right client. With `--cluster-ip-alias` it also adds each ClusterIP to the loopback interface (`lo0` on macOS, `lo` on Linux) and listens on ClusterIP:port instead of `127.0.0.1`. That needs root, and the aliases are removed on Ctrl-C or SIGTERM. Without `--once`, those three and `kubelet` watch the HTTP/3 API and reconcile when an object changes. Identical updates do not emit a new event. Kubelet starts a pod's `command` off the host network and writes stdout to `pods/<namespace>/<name>/log`. A pod that only names an image is pulled and started from that image's entrypoint. Linux puts the process in a new network namespace and chroots into the image. macOS starts it with network access denied and runs an entrypoint the host can execute, such as a shell script in the image. Host-network static pods run on the host network when every listen port in the command is free. A port that is already bound is left to the existing process, and the skip is written to the pod log. `kubectl exec` opens a `v5.channel.k8s.io` session on one QUIC connection. Stdin, stdout, stderr, error, resize, and close each use their own HTTP/3 stream. The apiserver proxies those streams to the kubelet, which runs the command on the host. An attach session reads the pod log on the stdout stream. `kubectl logs` returns the pod process output plus exec output. `kubectl port-forward` uses `portforward.k8s.io` and dials a port on the kubelet host. SPDY remotecommand is refused.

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
