# Progress

Updated 2026-12-10. Status is against [plan.md](plan.md).

`kubernetes/` is now a live single-node cluster on this machine. `kube-apiserver` is listening on `127.0.0.1:6443` and `kubelet` is syncing. The directory is gitignored because it holds private keys. `kubectl logs -n default echo` returned `from-pod`.

## Done

| Area | What works |
| --- | --- |
| Release and phases | Version parsing, emulation, feature gates, and the kubeadm phase runner |
| `kubeadm init` | Certificates, kubeconfigs, static pods, kubelet config, bootstrap token, join line. Root defaults to `kubernetes/` |
| `kubeadm reset` | Deletes the files init wrote |
| API upload | With kube-apiserver listening, a second init uploads config, certs, the token, node labels, and addons |
| `kube-apiserver` | HTTP/3, mTLS, in-memory objects |
| `kubectl` | `get`, `apply`, `exec`, `logs`, `port-forward` |
| `kubelet` | Node registration, static pod manifests, Ready condition, exec listener, pod `command` processes and their logs |
| Controllers | Deployment replicas, DaemonSet pods on Ready nodes, Endpoints for Services with a selector |
| Scheduler | Binds an unscheduled pod to the first Ready node |
| kube-proxy | Writes `kube-proxy-rules` (`clusterIP:port -> podIP@node`) |

`cargo test --workspace` covers the phase graphs, init/reset, an HTTP/3 round trip, scheduling, exec proxying, logs, port-forward, and a pod process whose log is `from-pod`.

## Partial

| Area | Limit |
| --- | --- |
| Pod processes | The command runs in `pods/<namespace>/<name>/`, off the host network. Linux uses a new user and network namespace. macOS denies network access because it has no network namespace. No container image. Host-network pods are not started |
| Exec | v5 framing on one HTTP/3 request. The command is a host process, not the pod's filesystem |
| Logs | Pod process output plus exec stdout/stderr. No container log rotation |
| Port-forward | Dials `127.0.0.1` on the kubelet machine |
| kube-proxy | Rules file only. It does not change the host packet filter |
| Datastore | Process memory. Nothing is stored in etcd |
| Loops | Without `--once`, controller manager, scheduler, kubelet, and kube-proxy watch the API. `--once` still lists and reconciles a single time |
| Join and upgrade | A worker join checks the CA hash, exchanges the bootstrap token for a kubelet certificate, and registers the node. Control-plane join and both upgrade workflows still return "native action is not implemented" |
| This checkout | `kubernetes/` exists locally and is gitignored. Stopping the apiserver or kubelet process drops the API and the exec listener until they are started again |

## Not started

- etcd gRPC datastore
- Control-plane join and both upgrade workflows
- Container images; a pod with only an image is still skipped
- One QUIC stream per exec channel
- Host packet forwarding for Services

## Next

1. Pull and run container images.
2. Replace the in-memory store with etcd, then implement upgrade.
3. Program host forwarding from the kube-proxy rules.
