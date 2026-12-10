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
| `kube-apiserver` | HTTP/3, mTLS, objects stored in etcd over gRPC |
| `kubectl` | `get`, `apply`, `exec`, `logs`, `port-forward` |
| `kubelet` | Node registration, static pod manifests, Ready condition, exec listener, pod `command` processes and their logs |
| Controllers | Deployment replicas, DaemonSet pods on Ready nodes, Endpoints for Services with a selector |
| Scheduler | Binds an unscheduled pod to the first Ready node |
| kube-proxy | Userspace TCP forwarding to the first endpoint, recorded in `kube-proxy-rules` |

`cargo test --workspace` covers the phase graphs, init/reset, an HTTP/3 round trip, scheduling, exec proxying, logs, port-forward, and a pod process whose log is `from-pod`.

## Partial

| Area | Limit |
| --- | --- |
| Pod processes | A `command` runs off the host network. An image-only pod is pulled, unpacked, and started from its entrypoint. Linux chroots into that root. macOS runs a script from the unpacked root; a Linux binary in the image does not run here. A host-network pod runs on the host network when its listen ports are free. A port that is already bound is left alone and the skip is written to the pod log |
| Exec | Each v5 channel is its own HTTP/3 stream on one QUIC connection: stdin, stdout, stderr, error, resize, and close. Attach reads the pod log on the stdout stream. The command is still a host process |
| Logs | Pod process output plus exec stdout/stderr. No container log rotation |
| Port-forward | Dials `127.0.0.1` on the kubelet machine |
| kube-proxy | Userspace TCP forwarding. Each TCP service listens on `127.0.0.1` and copies bytes to the first endpoint. The rules file lists those listeners. UDP is recorded and not forwarded. ClusterIPs are not added to a local interface |
| Datastore | Single-node etcd v3 `Range`/`Put`/`DeleteRange` over gRPC. Keys persist in `etcd-data/kv.json`. No TLS and no Raft. Restarting kube-apiserver keeps the objects |
| Loops | Without `--once`, controller manager, scheduler, kubelet, and kube-proxy watch the API. `--once` still lists and reconciles a single time |
| Join and upgrade | A worker join checks the CA hash, exchanges the bootstrap token for a kubelet certificate, and registers the node. A control-plane join uses `--certificate-key` to download the sealed certificates, writes this node's certs and static pods, records an etcd member, and labels the node `control-plane`. `upgrade apply` moves one minor version at a time and uploads the new configuration. `upgrade node` rewrites the local kubelet configuration |
| This checkout | `kubernetes/` exists locally and is gitignored. Stopping the apiserver or kubelet process drops the API and the exec listener until they are started again |

## Next

1. Authentication beyond a certificate signed by the cluster CA.
