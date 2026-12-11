# Task plan

Native Kubernetes in this repo. The Go tree at `../k8s-go-apps` is the behavior reference. Binaries do not wrap the Go `kubeadm`, `kubelet`, or `kube-apiserver`.

Target release is Kubernetes 1.38. The API is HTTP/3. Exec, logs, and port-forward use the v5 and port-forward stream protocols on that connection. etcd stays gRPC when a real datastore is added. SPDY remotecommand is refused.

## 1. Foundations

- [x] `k8s-release`: semantic versions, emulation, minimum compatibility, feature stages
- [x] `k8s-phase`: ordered nested workflows without cobra
- [x] `k8s-transport`: HTTP/3, WebTransport, and v5 stream names
- [x] Component identity for every binary

## 2. kubeadm init and reset

- [x] Phase graphs for init, join, reset, upgrade apply, and upgrade node
- [x] Init writes PKI, kubeconfigs, static pod manifests, kubelet config, and the join command under `--root-dir` (default `kubernetes/`)
- [x] Idempotent certificates and kubeconfigs; reset deletes what init wrote
- [x] Upload config, certificates, the bootstrap token, control-plane labels, and addon manifests when kube-apiserver is listening
- [x] Join: a worker uses the token and CA hash, then kubelet registers. `--control-plane --certificate-key` downloads the sealed certificates, writes this node's control-plane files, and marks the node
- [x] Upgrade apply and upgrade node

## 3. HTTP/3 API

- [x] `kube-apiserver` serves an in-memory API on HTTP/3 with client certificates
- [x] Nodes, namespaces, pods, services, endpoints, configmaps, secrets, deployments, daemonsets
- [x] `kubectl get` and `kubectl apply`
- [x] Watches as long-lived HTTP/3 streams
- [x] Replace the in-memory store with etcd over gRPC
- [x] Authentication: a client certificate is the user named by its subject, and a service-account token secret is `system:serviceaccount:<namespace>:<name>`. `SelfSubjectReview` reports the caller
- [x] Authorization: Role and ClusterRole bindings allow or deny the caller. `kubernetes-admin`, `system:masters`, and `kubeadm:cluster-admins` may do anything. The controller-manager and scheduler have bootstrap ClusterRoles that allow only what their loops use. `system:node:<name>` may change that node and the pods assigned to it, and read only the secrets and configmaps those pods name

## 4. Control plane loops

- [x] Controller manager creates Deployment and DaemonSet pods and Service Endpoints
- [x] Scheduler binds pods that have no node to a Ready node
- [x] kube-proxy writes `kube-proxy-rules` from Endpoints
- [x] Controllers, scheduler, kubelet, and kube-proxy follow watches instead of `--once`
- [x] kube-proxy programs host forwarding, not only a rules file

## 5. Kubelet and node streams

- [x] Kubelet registers the node, publishes static pods, and marks bound pods Running
- [x] Kubelet listens on HTTP/3 and records that port on the node
- [x] `kubectl exec` proxies `v5.channel.k8s.io` to kubelet
- [x] `kubectl logs` and `kubectl port-forward` (`portforward.k8s.io`)
- [x] Kubelet starts a pod `command` in `pods/<namespace>/<name>/` and stores its output
- [x] Run that process in its own network namespace, not on the host network
- [x] Pull a container image and run its entrypoint from the unpacked root
- [x] Start host-network static pods (etcd, kube-apiserver, controller-manager, scheduler) without fighting a process that is already bound to the same port
- [x] Attach, resize, and separate QUIC streams per channel (stdin, stdout, stderr, error, resize, close)

## 6. A cluster you can start from this checkout

The example `kubectl logs` needs files that only `kubeadm init` writes. A fresh tree has no `kubernetes/` directory.

- [x] `kubeadm init` into `kubernetes/`, then start `kube-apiserver` on the certificates it wrote
- [x] Second init (or a resume) uploads config and addons once the apiserver answers `/healthz`
- [x] `kubelet` without `--once`, then `kubectl get pods` and `kubectl logs` against a pod that has a `command`

## Suggested order

1. Bring up `kubernetes/` so the commands in the README run on this machine.
2. HTTP/3 watches, then point the controller manager, scheduler, kubelet, and kube-proxy at them.
3. Worker join.
4. Pod network namespace and image execution.
5. etcd, then upgrade.
