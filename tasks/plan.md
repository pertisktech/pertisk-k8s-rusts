# Task plan

Native Kubernetes in this repo. The Go tree at `../k8s-go-apps` is the behavior reference. Binaries do not wrap the Go `kubeadm`, `kubelet`, or `kube-apiserver`.

Target release is Kubernetes 1.38 (see [k8s-1.38-gap-matrix.md](k8s-1.38-gap-matrix.md)). The API is HTTP/3. With `--allow-tcp`, kube-apiserver also serves HTTP/2 and HTTP/1.1 over TLS on the same port for stock clients (Cilium, cert-manager, client-go, kube-rs). Exec, logs, and port-forward use the v5 and port-forward stream protocols. SPDY remotecommand is refused.

Checked against the code and the two live clusters (pertisk-vms on CRI-O, Proxmox on containerd) on 2026-12-19. `[~]` means present with a limit that is written next to it.

## 1. Foundations

- [x] `k8s-release`: semantic versions, emulation, minimum compatibility, feature stages
- [x] `k8s-phase`: ordered nested workflows without cobra
- [x] `k8s-transport`: HTTP/3, WebTransport, and v5 stream names
- [x] Component identity for every binary
- [x] Stock kubeadm flags (`--leader-elect=true`, `--bind-address`, `--authentication-kubeconfig`, ...) are accepted and filtered by `compat_cli`, so static pod manifests do not crash the binaries

## 2. kubeadm init and reset

- [x] Phase graphs for init, join, reset, upgrade apply, and upgrade node
- [x] Init writes PKI, kubeconfigs, static pod manifests, kubelet config, and the join command under `--root-dir` (default `kubernetes/`)
- [x] Idempotent certificates and kubeconfigs; reset deletes what init wrote
- [x] Upload config, certificates, the bootstrap token, control-plane labels, and addon manifests when kube-apiserver is listening
- [~] Join: a worker uses the token and CA hash, then kubelet registers. `--control-plane --certificate-key` downloads the sealed certificates, writes this node's control-plane files, and marks the node. It records an etcd member, but there is no Raft, so a joined master does not share the first master's data (see section 7)
- [x] Upgrade apply and upgrade node

## 3. HTTP/3 API

- [x] `kube-apiserver` serves the API on HTTP/3 with client certificates
- [x] Core, apps, batch, discovery, coordination, scheduling, storage, RBAC, admission, autoscaling, resource (DRA) groups, and CRDs
- [x] `kubectl get` and `kubectl apply`
- [x] Watches as long-lived HTTP/3 streams, with 10s keepalive BOOKMARKs and a `timeoutSeconds` deadline
- [x] TCP fallback (`--allow-tcp`): HTTP/2 with flow control (`h2_send`) and HTTP/1.1 keep-alive, including chunked watches
- [~] Datastore: a built-in single-node etcd v3 server (`Range`/`Put`/`DeleteRange` over gRPC on loopback) persisted to `etcd-data/kv.json`. No Raft, no TLS, no revision history. `--etcd-servers` / `PERTISK_ETCD_SERVERS` connects only the first listed endpoint, in plaintext, and no cluster uses it
- [x] Optimistic concurrency for `coordination.k8s.io` Leases: a PUT with a stale `resourceVersion` returns 409 Conflict, and Lease writes are never coalesced
- [ ] Optimistic concurrency for every other resource (stale `resourceVersion` on PUT is accepted today)
- [x] Authentication: a client certificate is the user named by its subject, and a service-account token secret is `system:serviceaccount:<namespace>:<name>`. `SelfSubjectReview` reports the caller
- [x] Authorization: Role and ClusterRole bindings allow or deny the caller. `kubernetes-admin`, `system:masters`, and `kubeadm:cluster-admins` may do anything. The controller-manager and scheduler have bootstrap ClusterRoles that allow only what their loops use (both include `get`/`create`/`update` on `leases`, re-added at startup if missing). `system:node:<name>` may change that node and the pods assigned to it, and read only the secrets and configmaps those pods name
- [x] HTTP/3 performance (tuned after `../pertisk-proxy` `src/h3/quinn_server.rs`): unary client requests share one pooled QUIC connection per server and identity (`h3pool.rs`, `PERTISK_H3_POOL=0` restores per-request connections); the server allows 1024 concurrent streams per connection and binds UDP with 7 MiB buffers (`/etc/sysctl.d/99-pertisk-quic.conf` raises `rmem_max`/`wmem_max` on masters). `cargo run --release -p k8s-api --example h3bench -- <kubeconfig>` measures it: a small GET went from 8.7 ms to 0.31 ms, and server CPU per request from 1.5 ms to 0.05 ms
- [ ] Pooled client for watches and exec (each `follow()` / exec still opens its own QUIC connection). Unary requests from every binary (kubelet, kube-proxy, kubectl, kube-api-gateway, controller-manager, scheduler) use the pool on all 12 nodes since 2026-12-19
- [x] Memory: finished per-request QUIC connections are closed; the server leaves a connection's accept loop when QUIC closes; a stalled watch stream is reset instead of left buffered; QUIC `send_window` is 4 MiB; jemalloc arenas are purged every 30s and `[mem]` (heap plus live QUIC/h3/h2/h1 counts) is logged every minute

## 4. Control plane loops

- [x] Controller manager: Deployment (via ReplicaSet), DaemonSet, StatefulSet, Job, CronJob, HPA, PV/PVC binding, garbage collection, Endpoints and EndpointSlices
- [x] Scheduler binds pods that have no node to a Ready node (taints, nodeSelector, requests, priority)
- [x] kube-proxy writes `kube-proxy-rules` from Endpoints
- [x] Controllers, scheduler, kubelet, and kube-proxy follow watches instead of `--once`
- [x] kube-proxy programs host forwarding, not only a rules file (userspace TCP/UDP; ClusterIP aliases are opt-in)
- [x] Leader election with `--leader-elect`: holder identity is `<hostname>_<pid>`, renewal every 10s with a 15s TTL, conflicts mean "not leader", creation uses POST so two candidates cannot both create the Lease
- [x] Node IPAM (2026-12-22): the store assigns `spec.podCIDR(s)` when a Node is written. Stored CIDRs never change; requested CIDRs (older kubelets send a name hash) are kept only if no other node holds them; otherwise the lowest free `10.244.N.0/24` + `fd00:10:244:N::/64`. The hash in `kubelet_sync` is gone. Verified on mk-lab-p8 (OS 0.1.4): a Node asking for a taken /24 got `10.244.1.0/24`. Cluster CIDR is fixed, not taken from kubeadm `podSubnet`
- [x] Node pod capacity (2026-12-22): `kubelet --max-pods N` (else top-level `maxPods` in `<root>/kubelet.yaml`, else 110) sets `capacity/allocatable.pods` (was hardcoded 110); the scheduler counts non-terminated pods per node and skips full nodes (`FailedScheduling … insufficient cpu/memory/pods`). Integration test `scheduler_respects_node_pods_capacity`; verified on mk-lab-p8 via KOS `maxPods: 120`
- [x] Validating admission webhooks over verified TLS (2026-12-22): `webhook.rs` replaces `curl -sk`. rustls with `clientConfig.caBundle` (webpki roots when empty), `clientConfig.service` resolved through the Service's ready Endpoints (TLS name `<name>.<ns>.svc`; the apiserver cannot reach ClusterIPs from the host network), `timeoutSeconds` (default 10, max 30), HTTP/1.1 with Content-Length or chunked replies. Failures with `failurePolicy: Ignore` are logged. Verified on mk-lab-p8 (OS 0.1.6): CA ok → denial honoured, wrong CA → `UnknownIssuer`
- [x] Mutating admission webhooks (2026-12-22): every write runs mutating then validating webhooks (configs sorted by name, cached 30s and invalidated on any webhook config change). The AdmissionReview carries uid, kind/resource, `dryRun`, `oldObject` on UPDATE and `userInfo` from the authenticated user. Base64 JSONPatch replies are applied before validation; a patch that yields a non-object is a 500. Rules match `*`, `*/*` or the plural. Tests `mutating_then_validating_webhooks`, `webhook_patch_and_rule_matching`
- [x] RBAC `resourceNames` on list/watch (2026-12-22): a `fieldSelector=metadata.name=X` list/watch is authorized as a request for X, like upstream. cert-manager's webhook watches its CA secret this way and was refused before
- [x] PATCH honours `Content-Type` (2026-12-22): `json-patch+json` (or an array body) is applied as JSON Patch; `merge-patch+json` stays a JSON merge patch; `strategic-merge-patch+json` and `apply-patch+yaml` merge known keyed lists (containers, env, volumes, volumeMounts, ports, webhooks, conditions, ownerReferences, …) by their key and honour `$patch: replace|delete`. Before, every PATCH was a merge patch, so cert-manager's cainjector apply (only `caBundle`) wiped the webhook `rules` and `service`. Server-side apply has no field ownership (managed fields, conflicts, removal of fields a manager dropped). Test `patch_content_types_merge_keyed_lists`
- [x] cert-manager v1.21.1 on mk-lab-p8 (OS 0.1.10): webhook Available, caBundles injected with rules intact, a Certificate without `issuerRef.name` is denied by the validating webhook, CertificateRequests get `spec.username` from the mutating webhook, a self-signed Certificate goes Ready
- [x] A PUT that creates an object is a CREATE to admission webhooks (2026-12-22): it was sent as UPDATE without `oldObject`, and cert-manager failed with "there is no content to decode" (`kubectl-rs apply` creates with PUT). Covered in `mutating_then_validating_webhooks`
- [x] Watch cap no longer evicts live watchers (2026-12-22): at the per-(kind, namespace) cap the oldest live watcher was dropped, so N+1 cluster-wide Event watchers evicted each other in a tight list-and-watch loop (2263 turns in 5000 log lines on mk-lab-p8, etcd leader ~0.7 cores). Now the new watch gets 503 + Retry-After; caps raised to Secret 32, Cilium kinds 48, others 64. Test `watch_cap_refuses_new_watchers_instead_of_evicting_live_ones`
- [x] RBAC reads cached (2026-12-22): every non-admin request LISTed all ClusterRoleBindings (and the namespace's RoleBindings) and GOT each bound role from etcd, ~1300 etcd Range/s on mk-lab-p8 for a light cluster. `authz::rbac_get` caches parsed objects per (store, path); any Role/ClusterRole/(Cluster)RoleBinding change in `fan_out` (local or etcd feed, so every apiserver) bumps a generation and drops it at once; 30s TTL backstop. Test: `group_subject_grants_cluster_role` narrows a role and deletes a binding and expects the next request to see it
- [ ] Kubelet node authorization still LISTs pods per request (`/api/v1/namespaces/{ns}/pods` for secret/configmap reads, `/api/v1/pods` for PV reads). Use the pod index or a cache if it shows up in etcd load
- [x] Secrets default `type: Opaque` (2026-12-22): cert-manager created two Secrets without `type`; emberstack/reflector NREs on `item.Type.StartsWith(..)`, re-watches with no backoff, fills the Secret watch cap with its own not-yet-pruned streams and then spins on 503s (~750k failed watches/min, ~1 core on its node, 1.9 GB log). Defaulted on write (`normalize_secret_for_storage`) and on every read/watch event (`stamp`), so already-stored Secrets are fixed too
- [x] Every object incarnation gets a fresh UID (OS 0.1.19, 2026-12-23): the UID was a hash of the etcd key, so a pod deleted and recreated under the same name (`pertisk-relay-0`, DaemonSet pods) kept its UID, and kcni released the new pod's IP on the old pod's DELETED event. `unique_uid` (key + nanos + counter + random seed) on create; updates keep the stored UID. `generateName` suffixes and admission review UIDs were second-resolution and collided within a second; now unique too. Test `recreated_object_gets_new_uid_and_update_keeps_it`
- [x] PodGC for pods on deleted nodes (OS 0.1.20, 2026-12-23): they stayed `Running` forever (kcni pods of removed wk-4/wk-5 on mk-lab-p8 were force-deleted by hand). The controller-manager's pod GC now force-deletes (`gracePeriodSeconds=0`, no kubelet will confirm) pods whose `spec.nodeName` has been missing for 40s (upstream `quarantineTime`); an empty node list is never trusted. Nodes are LISTed once per sync for both this and DaemonSets. Test `pods_on_deleted_nodes_are_collected_after_grace`; lab: a pod bound to `ghost-node` was collected after 46s
- [x] `kubeadm` lib tests `init_uploads_and_kubelet_is_visible_to_kubectl`, `worker_join_uses_the_token_and_registers_the_node`, `control_plane_join_downloads_certs_and_marks_the_node` failed: they matched whole `get nodes` rows against NAME/STATUS/ROLES, written before AGE/VERSION columns were added. Now compare the first three columns; 48/48 pass
- [ ] Access log samples 1 in 100 requests (`should_log_access`) with no timestamps; rates have to be measured by line deltas over a window
- [ ] Something holds 64 cluster-wide Event watches on mk-lab-p8 (cap hit, ~50 rejects per 2000 log lines). Watch requests are not access-logged, so the client is unknown; log the user on watch open/reject to find it
  - [x] Diagnostics (OS 0.1.23, 2026-12-23): each watcher records its username. The throttled cap-reject line now reads `rejecting user=X; held by A×40 B×24` (top 5 holders of that kind+ns), and slow-watcher drops include `user=`. Test `watch_cap_refuses_new_watchers_instead_of_evicting_live_ones` checks the tally
  - Finding so far: rejects are bursts, not a steady leak. On cp-2, 220 rejects (159 cluster-wide Secret at cap 32, 61 Event at cap 64) all came during the OS 0.1.21 rollout: watchers jumped ~50→334 while the VIP moved, right after `kubernetes-admin` LISTs of services/statefulsets/events. Idle control planes hold 0–200 watchers. Not seen during the 0.1.23 or 0.1.24 rollouts. Likely clients re-watching onto the new VIP holder before their old QUIC streams are reaped. Next reject will name the holders
- [x] Exec open failures (e.g. pod not running) reach kubectl as a `Status` on the error channel (OS 0.1.24). The gateway sent `open failed: {json}`, which v4+ clients can't parse ("error stream protocol error: invalid character 'o'"). It now passes the apiserver Status through, or wraps plain text in one. Test `open_failures_are_sent_as_status`; lab: exec into a Pending pod prints `error: pod is not running`
- [ ] The apiserver never compacts etcd (upstream compacts every 5m). QUIC-KOS now runs etcd with `--auto-compaction-mode=periodic --auto-compaction-retention=5m`; other deployments need the same flag or an apiserver-side compactor
- [ ] Webhook `namespaceSelector`, `objectSelector`, `matchConditions` and `reinvocationPolicy` are ignored (every matching webhook is called)

## 5. Kubelet and node streams

- [x] Kubelet registers the node, publishes static pods, and marks bound pods Running
- [x] Kubelet listens on HTTP/3 and records that port on the node
- [x] `kubectl exec` proxies `v5.channel.k8s.io` to kubelet, plus WebSocket exec over HTTP/1.1
- [x] `kubectl logs` and `kubectl port-forward` (`portforward.k8s.io`)
- [x] `logs -f` / `--previous` (OS 0.1.25–0.1.26): `pod_logs.rs` archives a container's logs to `previous/` before it is recreated (`archive_pod` in the CRI start path, `archive_container` in `restart_sidecar`) and has a `Follower` that tails the open `0.log` after a cut-off initial read (`LogOptions.cut`). `server.rs` `start_log_follow` returns a chunk channel (kubelet: `follow_local_logs`; apiserver: `relay_kubelet_logs`, which ends when the container terminates/restarts via the store), pumped by the HTTP/3, HTTP/2 and HTTP/1.1 listeners; `logs_available` serves logs of finished pods. Gateway `streamed_response`, `Client::follow_pod_logs`, kubectl `-f`/`-p`. Log reads use only the newest `<ns>_<pod>_<uid>` dir. Tests: `restart_archives_logs_for_previous`, `follow_continues_exactly_where_the_initial_read_stopped`, `only_the_current_pod_instance_is_read`, `logs_of_finished_pods_and_follow_end`, `log_follow_is_streamed`
- [x] Kubelet starts a pod `command` in `pods/<namespace>/<name>/` and stores its output
- [x] Run that process in its own network namespace, not on the host network
- [x] Pull a container image and run its entrypoint from the unpacked root
- [x] CRI runtimes: CRI-O and containerd (`PERTISK_CRI`), CNI pod networking, probes, restarts, volumes (hostPath, emptyDir, NFS, CSI, PVC)
- [x] Start host-network static pods (etcd, kube-apiserver, controller-manager, scheduler) without fighting a process that is already bound to the same port; the "already bound" skip is written to the pod log once, not on every sync
- [x] Attach, resize, and separate QUIC streams per channel (stdin, stdout, stderr, error, resize, close)
- [x] Exec `command=` query decodes `+` as a space (Go `url.Values`); `kubectl exec -- sh -c "a b"` used to run `a+b`
- [x] Long or silent `kubectl exec` no longer dies at 61s (OS 0.1.21–0.1.22). `gateway_ws.rs` opens every exec as a live session (`with_stdin`, `eof=true` when the client sent no stdin) and keeps reading the WebSocket for Ping/Close; `EXIT_AFTER_EOF` applies only to interactive sessions. `cri.rs` `strip_crictl_exit` removes crictl's `command terminated with exit code N` line and reports N instead of crictl's 1. Tests `plain_commands_are_opened_as_live_sessions` and `crictl_exit_line_gives_the_command_exit_code`
- [ ] Exec polling cost: every running exec makes 2 GETs to kubelet every 40ms (stdout + stderr). Fine for a few sessions, but should become a streamed response
- [x] Node metrics (`metrics.k8s.io`, `stats/summary`, `ephemeral-storage`): disk is the filesystem holding `/var/lib/kubelet` / `/var/lib/containerd` (statvfs), not `/`. On Pertisk KOS `/` is the RAM rootfs and the data disk is mounted over `/var`
- [x] Rust `kubectl top nodes` prints `CPU(%)` and `MEMORY(%)` of allocatable, like upstream
- [x] Pod sandbox DNS follows `dnsPolicy` / `dnsConfig` (`Default` = node resolvers, `None`, `ClusterFirst`, `ClusterFirstWithHostNet`). CoreDNS used to get the cluster DNS as upstream and crash-loop on `plugin/loop`
- [x] TCP listener (`--allow-tcp`) parity so `kube-api-gateway` is not needed: anonymous `GET /healthz|/livez|/readyz|/version` (upstream `system:public-info-viewer`), protobuf OpenAPI v2 served as `application/octet-stream` (the `@` Accept name is not a valid Content-Type for Go), label/field selectors on HTTP/2 and HTTP/1.1 watches. `kube-api-gateway` forwards every request as its own kubeconfig identity and accepts clients without certs; do not expose it
- [x] kubectl `get` tables match upstream printers (columns, `-o wide`, `-A` NAMESPACE, pod STATUS/RESTARTS, ordering, empty message); pertisk-quic-kos mgmt uses it because the apiserver has no server-side Table
- [x] Kubelet volume perms without host `chmod`/`chown` (KOS rootfs has neither): emptyDir 0777, SA a+rX, fsGroup g+rwX via std. Fixes non-root pods writing emptyDir (metrics-server)
- [x] Kubelet publishes `containerStatuses[].lastState.terminated` on restart
- [x] Kubelet `supervise` skips a host-managed static pod (etcd, apiserver, controller-manager, scheduler) whose binary is already running under the OS supervisor; before, controller-manager/scheduler (no bound port to detect) ran twice on pertisk-kos control planes
- [x] Seed upstream Role `kube-system/extension-apiserver-authentication-reader` (metrics-server panicked: cannot get configmaps)
- [x] Node memory usage is upstream's working set (`MemTotal - MemFree - Inactive(file)`, cAdvisor root on cgroup v2), not `MemTotal - MemAvailable`, which adds the kernel watermark reserve (~160MiB on 8GiB) and read higher than `kubectl top` on upstream nodes
- [x] `scripts/release-build.sh` strips Linux release binaries (`strip` in the build container); not via `[profile.release] strip`, which breaks proc-macro dylibs on macOS. Pertisk KOS keeps every shipped byte in RAM
- [ ] Kubelet HTTPS server: `/metrics/resource` + `/stats/summary` on `status.daemonEndpoints.kubeletEndpoint.Port` (metrics-server gets connection refused today)
- [x] Kubelet restart backoff (2026-12-22): exited `Always`/`OnFailure` containers wait 10s doubling to 5m (reset after 10m up) before the restart, status `waiting: CrashLoopBackOff` with the upstream message, phase stays Running, `BackOff` event once per crash; the exited container is kept until restart so its logs stay readable. Verified on mk-lab-p8 (OS 0.1.2): 10s/20s/40s/80s, Rust kubectl STATUS `CrashLoopBackOff`, RESTARTS `4 (1m ago)`
- [ ] Kubelet serving cert SANs are `localhost`/`127.0.0.1` only (CN `kubelet`); add node name + node IPs (needed with the HTTPS server item above)

## 6. A cluster you can start from this checkout

The example `kubectl logs` needs files that only `kubeadm init` writes. A fresh tree has no `kubernetes/` directory.

- [x] `kubeadm init` into `kubernetes/`, then start `kube-apiserver` on the certificates it wrote
- [x] Second init (or a resume) uploads config and addons once the apiserver answers `/healthz`
- [x] `kubelet` without `--once`, then `kubectl get pods` and `kubectl logs` against a pod that has a `command`

## 7. Multi-master HA (open)

Both live clusters have three masters, but only the first one serves the API. Every kubeconfig (admin, kubelet, controller-manager, scheduler) points at 10.1.1.12 on pertisk-vms and 10.1.1.39 on Proxmox. The other four kube-apiservers run with their own nearly empty `kv.json` (about 5.5 KB) and get no traffic. Controller-manager and scheduler HA works because every replica talks to that one apiserver. If the first master goes down, the cluster's API and its data are gone until it comes back.

- [x] Controller-manager and scheduler leader election across masters (section 4)
- [~] Client endpoint failover: `PERTISK_APISERVER_ENDPOINTS` makes clients probe a list of apiservers over TCP and pick the first that answers. It is not set on any node, and failing over would reach an apiserver with different data
- [~] Replicated datastore: `--etcd-servers` against a real etcd cluster
  - [x] All members, `https://` with `--etcd-cafile/--etcd-certfile/--etcd-keyfile` (kubeadm `apiserver-etcd-client`), ALPN h2; a dead connection fails over to the next member (`etcd::Target`)
  - [x] Watches across apiservers: with an external etcd, an etcd `Watch` on `/registry/` (`etcd::WatchFeed`) is the only publisher, so every apiserver's watchers see every write once. A compaction gap closes all watchers so clients re-list; the feed resumes at `compact_revision`
  - [x] Embedded etcd serves `Watch` (replay from a 4096-change history) and `Txn` (EQUAL on create/mod revision, puts) so all of this is unit-tested without a real etcd
  - [ ] Verify against real etcd 3.5/3.6 (stacked, 3 members): mTLS, `Watch` with `prev_kv`, `Txn`, member loss
- [ ] A control-plane endpoint that moves between masters (VIP or load balancer) in kubeconfigs, instead of the first master's address
- [ ] Remove the duplicate controller-manager and scheduler on masters: each master runs both a systemd unit and a kubelet static pod for each. Both now pass `--leader-elect`, so this costs processes, not correctness

## 8. Verification

- [x] `cargo test -p k8s-api --lib` (157 tests)
- [x] `cargo test -p k8s-api --test http3` (10 tests). The write-coalescing cache answered any PUT within 2 s of the last write to a Pod / Endpoints / ReplicaSet / cilium.io object with the cached 200 and dropped it (lost scheduler binds and status updates); it now only coalesces byte-identical bodies. Server shutdown flushes `CONNECTION_CLOSE` so watches end at once instead of at the 45 s idle timeout. Tests updated for deliberate changes: watches open with a BOOKMARK, exec never runs on the host, `mark_pods_running` needs a container runtime
- [x] `scripts/smoke-test.sh` against a live cluster

## Suggested order

1. ~~Fix the 5 failing `http3` integration tests so regressions show up.~~ Done (section 8).
2. Replicated datastore, then a moving control-plane endpoint (section 7).
3. ~~`resourceVersion` conflicts for every resource, not only Leases.~~ Done: client-sent stale `resourceVersion` → 409 for every resource; the main write path is a `Txn` compare on the `mod_revision` it read. Still blind: the status-subresource writes and the internal `update` helper (`etcd.put`), and deletes are unconditional.
4. Drop the duplicate systemd controller-manager and scheduler on masters.
5. Remaining 1.38 items in [k8s-1.38-gap-matrix.md](k8s-1.38-gap-matrix.md) and [no-official-k8s-plan.md](no-official-k8s-plan.md).
