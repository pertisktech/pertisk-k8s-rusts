# k8s-rust-apps

Native Kubernetes components in Rust, targeting Kubernetes `v1.38.0`. Each binary is a Rust implementation of its Kubernetes role. The API, watches, exec, attach, logs, and port-forward run over **HTTP/3 (QUIC over UDP)**. An optional `--allow-tcp` flag adds an HTTPS listener (HTTP/2 and HTTP/1.1) on the same address for standard clients such as Helm, Cilium, and Go `kubectl`.

## Architecture

```mermaid
flowchart LR
    operator["Operator"]
    kubeadm["kubeadm<br/>init, join, reset, upgrade"]
    kubectl["kubectl"]

    subgraph control["Control plane node"]
        apiserver["kube-apiserver<br/>HTTP/3 on UDP, optional HTTPS on TCP"]
        etcd["etcd v3 store<br/>stock or slatedb-etcd"]
        cm["kube-controller-manager"]
        sched["kube-scheduler"]
    end

    subgraph node["Node"]
        kubelet["kubelet<br/>exec listener on HTTP/3"]
        proxy["kube-proxy<br/>TCP and UDP forwarding"]
        cri["CRI runtime<br/>CRI-O, containerd, Docker, Podman"]
        procs["Native pod processes<br/>own network namespace"]
    end

    operator --> kubeadm
    operator --> kubectl
    kubeadm -- "writes PKI, kubeconfigs, static pods" --> control
    kubeadm -- "join: token and CA hash" --> node
    kubectl -- "HTTP/3 requests and v5 streams" --> apiserver
    apiserver -- "persists objects" --> etcd
    cm -- "watch, reconcile, lease" --> apiserver
    sched -- "watch, bind pods, lease" --> apiserver
    kubelet -- "register node, watch pods, report status" --> apiserver
    proxy -- "watch Services and Endpoints" --> apiserver
    apiserver -- "exec, logs, port-forward proxied to kubelet" --> kubelet
    kubelet -- "start containers" --> cri
    kubelet -- "run commands" --> procs
    proxy -- "forward to endpoints" --> procs
```

The API server stores objects in etcd. Controllers, the scheduler, the kubelet, and kube-proxy each watch the API over long-lived HTTP/3 streams. The API server proxies `exec`, `logs`, and `port-forward` to the kubelet that owns the pod.

## Crates

| Crate | Role |
| --- | --- |
| `k8s-release` | Release versions, emulation and minimum compatibility, feature stages (alpha, beta, GA) |
| `k8s-phase` | Ordered nested workflows used by `kubeadm` |
| `k8s-transport` | ALPN and subprotocol names: `h3` for the API, `v5.channel.k8s.io` and `portforward.k8s.io` for streams |
| `k8s-api` | The API server, kubelet, kubectl, controller manager, scheduler, kube-proxy, and their shared client and server code |
| `k8s-component` | Version and identity text for each native binary |
| `kubeadm` | `init`, `join`, `reset`, and `upgrade` phase graphs |

## Binaries

| Binary | Purpose | Key flags |
| --- | --- | --- |
| `kube-apiserver` | Serves the API on HTTP/3 and stores objects | `--root-dir` (default `kubernetes`), `--bind` (default `127.0.0.1:6443`), `--allow-tcp`, `--etcd-servers` |
| `kubelet` | Registers the node, publishes static pods, runs pod workloads, serves exec and logs | `--root-dir`, `--once`, `--sync-interval` |
| `kube-controller-manager` | Runs the workload and endpoint controllers | `--kubeconfig`, `--once`, `--sync-interval` |
| `kube-scheduler` | Binds unscheduled pods to Ready nodes | `--kubeconfig`, `--once`, `--sync-interval` |
| `kube-proxy` | Forwards Service traffic and writes `kube-proxy-rules` | `--kubeconfig`, `--root-dir`, `--once`, `--cluster-ip-alias`, `--sync-interval` |
| `kubectl` | Talks to the API over HTTP/3 | `--kubeconfig` (defaults to `$KUBECONFIG`, then `~/.kube/config`, then `kubernetes/admin.conf`) |
| `kubeadm` | Bootstraps, joins, resets, and upgrades a cluster | `init`, `join`, `reset`, `upgrade apply`, `upgrade node`, `version`, `--skip-phases`, `--etcd-backend=etcd\|slatedb` |

Each Kubernetes binary prints its version with `--version`. `kubeadm version` prints the kubeadm and Kubernetes release versions.

## Features

### API server

- Serves the API on HTTP/3 (`ALPN: h3`, UDP). `--allow-tcp` also serves HTTPS over HTTP/2 and HTTP/1.1 on the same port.
- Serves resources in the `v1`, `apps/v1`, `batch/v1`, `networking.k8s.io/v1`, `storage.k8s.io/v1`, `rbac.authorization.k8s.io/v1`, `admissionregistration.k8s.io/v1`, `apiextensions.k8s.io/v1`, `apiregistration.k8s.io/v1`, `autoscaling/v1` and `v2`, `policy/v1`, `coordination.k8s.io/v1`, `scheduling.k8s.io/v1`, `certificates.k8s.io/v1`, `discovery.k8s.io/v1`, `flowcontrol.apiserver.k8s.io/v1`, `resource.k8s.io/v1`, and `metrics.k8s.io/v1beta1` groups.
- Discovery, `/openapi/v2`, and `/openapi/v3` documents.
- Answers `TokenReview` and `SelfSubjectReview`.
- Decodes Kubernetes protobuf (`k8s\0`) request bodies so Helm can write Secrets.
- Long-lived watches (`?watch=1`) filtered by kind and namespace. Identical updates do not produce a new event.
- Persists objects in a single-node etcd v3 store served over gRPC, under `<root-dir>/etcd-data/kv.json`. Set `--etcd-servers` (or `PERTISK_ETCD_SERVERS`) to use an external etcd v3 endpoint. Optional kubeadm `--etcd-backend=slatedb` writes a slatedb-etcd static Pod (lab / new clusters; see `examples/slatedb-etcd/`).
- Refuses the SPDY remotecommand protocol and serves only the v5 channel protocol.

### Authentication and authorization

- **Client certificates:** the certificate's common name is the username and its organizations are the groups.
- **Service-account tokens:** a `kubernetes.io/service-account-token` secret authenticates `system:serviceaccount:<namespace>:<name>` without a client certificate.
- **`SelfSubjectReview`:** returns the caller's username and groups.
- **RBAC:** enforces `Role`, `ClusterRole`, `RoleBinding`, and `ClusterRoleBinding`. Other users need a binding for each request they make.
- **Built-in admins:** `kubernetes-admin`, `system:masters`, and `kubeadm:cluster-admins` may do anything.
- **Bootstrap ClusterRoles:** the API server writes bounded ClusterRoles and bindings for `system:kube-controller-manager` and `system:kube-scheduler` at startup, and it does not overwrite operator edits.
- **Node authorization:** a kubelet certificate `system:node:<name>` may:
  - get and update its own node;
  - list and watch nodes and pods, with other nodes and pods hidden;
  - create, update, and delete only the pods assigned to its node;
  - get a secret or configmap only when a pod on its node names it in a volume, env, envFrom, or imagePullSecrets. It cannot list secrets.
- **Bootstrap endpoints:** joining nodes use a bootstrap token for the kubelet bootstrap and for downloading sealed control-plane certificates.

### Cluster lifecycle (`kubeadm`)

- **`init`:** writes the CA, leaf certificates, kubeconfigs, static pod manifests, kubelet configuration, bootstrap token, and join command under `--root-dir` (default `kubernetes/`). A second run, once the API server listens, uploads the cluster configuration, certificates, token, node labels, and addon manifests.
- **`--skip-phases`:** skips phases by name, for example `addon/kube-proxy` when Cilium replaces kube-proxy.
- **`join`:** a worker verifies `--discovery-token-ca-cert-hash`, exchanges `--token` for a kubelet client and serving certificate, and registers the node.
- **Control-plane `join`:** `--control-plane --certificate-key KEY` downloads the sealed certificates (AES-256-GCM), writes this node's control-plane files, records an etcd member, and labels the node `control-plane`.
- **`reset`:** deletes the files `init` and `join` wrote.
- **`upgrade apply` and `upgrade node`:** move one minor version at a time. Downgrades and skipped minors are refused.

### Controllers and scheduler

- **Leader election:** `kube-controller-manager` and `kube-scheduler` acquire and renew a `coordination.k8s.io/v1` Lease before they act.
- **Workloads:** reconcile `Deployment`, `ReplicaSet`, `DaemonSet`, `StatefulSet` (with `volumeClaimTemplates`), `Job`, and `CronJob`, with `ownerReferences`.
- **Rollouts:** `rollout restart` sets `restartedAt` on the pod template.
- **Garbage collection:** removes pods whose owner no longer exists.
- **Services:** maintains `Endpoints` and `EndpointSlice` for Services with a selector.
- **Scheduling:** binds unscheduled pods to Ready nodes, honoring node taints and pod tolerations.
- **Autoscaling objects:** `HorizontalPodAutoscaler` (`autoscaling/v2`) is served and the controller clamps replica counts to `[minReplicas, maxReplicas]` (bounds only; not metrics-driven yet).
- **Admission:** validating webhooks run on writes. A request a webhook rejects returns `403`. Mutating webhook configurations are stored, and their webhooks are not called yet.

### Kubelet

- Registers the node with its IPv4 and IPv6 `InternalIP` addresses and dual-stack `spec.podCIDRs`.
- Reports real root-filesystem capacity for `ephemeral-storage`, and node CPU and memory from `/proc`.
- Publishes static pod manifests from `<root-dir>/manifests`.
- Marks bound pods `Running` and reports dual-stack `status.podIPs` and `status.hostIPs`.
- Runs pods in one of two ways:
  - **Container runtime:** when a host runtime is detected, it starts containers and pod sandboxes through the CRI runtime (`crictl`). Detection checks CRI-O, containerd, Docker, and Podman in that order. `PERTISK_CRI=off` disables it, and `PERTISK_CRI=<name>` forces one runtime.
  - **Native process:** a pod with a `command` runs as a supervised process with its own network namespace (Linux `unshare`, macOS `sandbox-exec` with network denied). Each pod keeps its log in `pods/<namespace>/<name>/`.
- Pulls container images from OCI and Docker registries (loopback and IP registries over plain HTTP, others over HTTPS). Runs the image entrypoint from the unpacked root.
- Runs readiness probes (`tcpSocket`, `httpGet` including `protocol: HTTP2` / h2c, `grpc` with optional `mode: TLS`, and `exec`) and reports each pod's `Ready` condition from them. Named probe ports are resolved.
- Skips a host-network static pod whose listen port is already bound, and writes that skip to the pod log.
- Serves exec, attach, logs, and port-forward over HTTP/3 on its own listener, recorded on the node's `daemonEndpoints`.

### kube-proxy

- **TCP:** each TCP Service listens on `127.0.0.1` and copies bytes to its first endpoint.
- **UDP:** each UDP Service listens on `127.0.0.1` and relays datagrams to its first endpoint, with one upstream socket per client and a 30-second idle timeout.
- **Rules file:** writes the listeners to `kube-proxy-rules`.
- **`--cluster-ip-alias`** (needs root): adds each ClusterIP to the loopback interface, listens on `ClusterIP:port`, and records the aliases in `kube-proxy-aliases`. It removes them on Ctrl-C or SIGTERM.

### Networking

- **Dual-stack Services:** Services receive `spec.clusterIPs` for IPv4 and IPv6 with `ipFamilyPolicy: PreferDualStack`. Headless Services (`clusterIP: None`) and `SingleStack` are respected.
- **Pod IPs:** dual-stack `podIPs` and `hostIPs` are reported on pod status.

### Streams: exec, attach, logs, port-forward

- Each v5 channel (stdin, stdout, stderr, error, resize, close) is its own HTTP/3 request stream on one QUIC connection. The subprotocol is `v5.channel.k8s.io`.
- The API server proxies each stream to the kubelet that owns the pod.
- Attach reads the pod's log on the stdout stream.
- Port-forward uses `portforward.k8s.io` and dials `127.0.0.1` on the kubelet host.

### kubectl

- **Reading:** `version`, `get` (`-n`, `-A`, `-w` with reconnect, `-o wide|json|yaml`, and the resource aliases `pv`, `pvc`, `sc`, `ing`, `netpol`, `hpa`, `pdb`, `csr`, `apiservice`), `describe`, `api-resources`, `api-versions`, `cluster-info`, `config view`, `config current-context`, `config get-contexts`, and `auth whoami`. Global `--context` selects a named kubeconfig context.
- **Writing:** `apply -f` (a file or an HTTP/HTTPS URL), `create namespace|configmap|secret`, `delete` (by resource and name, or with `-f`), `patch` (JSON patch, merge patch, or strategic merge), `label`, `annotate`, `run`, `expose`, and `scale` for Deployments and StatefulSets.
- **Operations:** `rollout restart|status` for a deployment, `cordon`, `uncordon`, `top nodes|pods` (from the `metrics.k8s.io/v1beta1` API).
- **Pods:** `logs`, `exec` (`-i`/`-t`, `-c`, multi-stream v5), and `port-forward` (`LOCAL:REMOTE` or a single port).

### Metrics

- The API server serves `metrics.k8s.io/v1beta1` for nodes and pods. `kubectl top` reads it.
- The kubelet reads node CPU and memory from `/proc`.

## Known limits

- The built-in etcd is a single node with no TLS and no Raft. Use an external etcd v3 endpoint through `--etcd-servers` for multi-master clusters.
- Exec, attach, logs, and port-forward use HTTP/3 request streams with the v5 channel names (`v5.channel.k8s.io`). With `--allow-tcp`, kube-rs / Go clients can Upgrade to WebSocket remotecommand on the same port. They do not use WebTransport sessions.
- SPDY remotecommand clients are refused. OpenAPI v2 is a minimal Swagger document; OpenAPI v3 schemas are stub fields only. See `tasks/k8s-1.38-gap-matrix.md`.
- Port-forward dials `127.0.0.1` on the kubelet host.
- Pod logs have no rotation.
- On macOS, a pod's image runs its entrypoint only when the host can execute it, such as a shell script in the image. A Linux binary from an image does not run there.
- HPA scaling is bounds-only (not metrics-driven). Mutating webhooks are stored but not called. DRA / Workload APIs are store-backed without full scheduler plugins.
- `--cluster-ip-alias` needs root to add loopback aliases. Its alias path is checked for the non-root error path only.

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

The first `kubeadm init` writes the files. The apiserver starts on them. The second `init` uploads the cluster configuration. The `--once` runs each reconcile one pass. Without `--once`, each component watches the API and reconciles on each event.

## Make targets

| Target | Does |
| --- | --- |
| `make build` | Builds all binaries in release mode into `target/release/` |
| `make build-debug` | Builds all binaries in debug mode |
| `make install` | Installs the binaries to `PREFIX` (default `~/.local/bin`) |
| `make test` | Runs `cargo test --workspace` |

`scripts/smoke-test.sh` runs a check against a live cluster: nodes and their dual-stack addresses, and the workloads and services it creates.

## Releases

Pushing a version tag builds the Linux binaries for `amd64` and `arm64` (`kubectl`, `kubeadm`, `kubelet`, `kube-apiserver`, `kube-controller-manager`, `kube-scheduler`, `kube-proxy`) with a `.sha256` checksum for each, via `.github/workflows/release.yml`.
