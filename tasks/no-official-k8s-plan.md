# Standalone Parity Plan (No Official Kubernetes Needed)

Goal: close the remaining gaps between `pertisk-k8s-rusts` and upstream Kubernetes so production workloads, Helm charts, operators, CNI, and CSI run natively with zero dependency on official Go Kubernetes binaries.

## 1. Kubelet CRI & Pod Lifecycle (Priority: High)

- [x] **Real container status reporting**: only report `Running` / `Ready=True` when the CRI container is actually running; surface `ImagePullBackOff`, `CreateContainerError`, and `Failed` events in `status.containerStatuses` and `Events`.
- [x] **Pod network CNI integration**: auto-detect `/etc/cni/net.d` and use `NAMESPACE_MODE_POD` (0) when CNI is configured (falling back to `NAMESPACE_MODE_NODE` only for `hostNetwork: true` or no CNI); read real pod IP from `crictl inspectp`.
- [x] **Probes & restart policies**: execute `livenessProbe` and `readinessProbe` (`httpGet`, `tcpSocket`), update `Ready` condition and `containerStatuses[0].ready`, and restart containers on liveness failure when `restartPolicy != Never` (incrementing `restartCount` and emitting `Unhealthy` events).
- [x] **Graceful termination & cleanup**: stop and remove CRI containers and sandboxes (`stop_pod`) when pods have `deletionTimestamp` (initContainers + SIGTERM grace period remaining).
- [x] **Env, Volumes & ServiceAccount projection**: pass `env`, `hostPath`, and `emptyDir` mounts plus `/var/run/secrets/kubernetes.io/serviceaccount/{namespace,ca.crt}` into CRI container configs (`configMap`/`secret`/`downwardAPI` projection remaining).

## 2. Storage & CSI Support (Priority: High)

- [x] **PV/PVC binding controller**: match `Pending` `PersistentVolumeClaim` to `Available` `PersistentVolume` by `storageClassName`, bind `claimRef`/`volumeName`, set `Bound` phase, and emit `Bound` events.
- [x] **CSI & PVC volume mounts in `kubelet`**: discover `/var/lib/kubelet/plugins/<driver>/csi.sock`, publish CSI volumes via `csc node publish` into `/var/lib/kubelet/pods/<uid>/volumes/kubernetes.io~csi/<vol>/mount`, and bind-mount CSI and PVC paths into CRI containers.
- [x] **In-tree NFS & local volume mounts**: mount `nfs` volumes (`mount -t nfs <server>:<path>`) and `hostPath`/`emptyDir` volumes into CRI container specs.

## 3. High Availability & Multi-Master etcd (Priority: High)

- [ ] **External / multi-master etcd support (`--etcd-servers`)**: `kube-apiserver` accepts `--etcd-servers <host:port>` (or `PERTISK_ETCD_SERVERS`), but connects only the first endpoint, in plaintext, and no live cluster uses it. The built-in etcd has no Raft, so each master keeps its own `kv.json` (see `tasks/plan.md` section 7).
- [x] **Leader election (`coordination.k8s.io/v1` `Lease`)**: implemented `acquire_or_renew_lease` and wired `--leader-elect` into both `kube-controller-manager` and `kube-scheduler` for HA multi-master failover.
- [ ] **Control-plane endpoint failover**: `Client::from_kubeconfig_file` probes `PERTISK_APISERVER_ENDPOINTS` (dual-stack IPv4 + IPv6) over TCP and selects the first that answers. Not set on any node, and until the datastore is replicated a failover would reach an apiserver with different data.

## 4. Scheduler & Policy Enforcement (Priority: Medium)

- [x] **Taints & tolerations**: enforce `NoSchedule` and `NoExecute` taints plus `spec.unschedulable` and round-robin spread in `kube-scheduler` (emitting `FailedScheduling` when no node matches).
- [x] **Resource requests & limits**: track allocated CPU/memory per node against `status.allocatable` in `kube-scheduler`, filter out nodes without sufficient capacity, and pass `resources.limits` (`cpu_period`/`cpu_quota`, `memory_limit_in_bytes`) to CRI.
- [x] **Node selector**: evaluate `spec.nodeSelector` against node `metadata.labels` in `kube-scheduler` (`nodeAffinity` / `podAffinity` / `topologySpreadConstraints` remaining).
- [x] **PriorityClass scheduling order**: resolve `scheduling.k8s.io/v1` `PriorityClass` / `spec.priority` in `kube-scheduler` and schedule higher-priority pods first (`PDB` eviction enforcement remaining).

## 5. API Server Completeness & Ecosystem Compatibility (Priority: Medium)

- [x] **Idempotent endpoint & scheduler loops**: skip `PUT` in `ensure_endpoints` / `EndpointSlice` when unchanged and suppress idle `kube-scheduler` logging.
- [x] **CustomResourceDefinitions (CRDs)**: dynamically register, discover (`/apis` and `/apis/<group>/<version>`), store, and serve get/list/watch/create/update/patch/delete for any `apiextensions.k8s.io/v1` `CustomResourceDefinition` (required by Cilium, cert-manager, Prometheus Operator, etc.).
- [x] **Admission webhooks**: evaluate `ValidatingWebhookConfiguration` rules on object mutations (`AdmissionReview` v1) via `run_validating_webhooks`.
- [x] **OpenAPI v3 schemas**: serve `/openapi/v3` index and per-group `/openapi/v3/api/v1` + `/openapi/v3/apis/<group>/<version>` OpenAPI 3.0.0 schemas for all built-in groups and registered CRDs.
- [x] **OpenAPI v2 (1.38)**: serve a minimal Swagger 2.0 document at `/openapi/v2` (lazy-built).
- [x] **JSON Status 404 / delete+binding+eviction resourceVersion / ManagedFields Accept drop** (1.38 alignment pass).
- [x] **DRA DeviceTaintRule + Workload/PodGroup/CompositePodGroup APIs** registered for CRUD/discovery (scheduler gang/TAS/DRA plugins still deferred — see `tasks/k8s-1.38-gap-matrix.md`).
- [x] **Probe HTTP2/gRPC + env-file quote reject + shorter re-delete grace** (1.38 kubelet/CRI slice).
- [ ] **Remaining vs stock 1.38 (deferred):** node/pod affinity & topologySpread; full DRA allocator / TAS; metrics-driven HPA; mutating webhooks; CEL/OIDC/ML-DSA; watch-cache stall resume.
- [x] **Field & label selectors + pagination**: support `labelSelector` (`=`, `==`, `!=`, key existence), `fieldSelector` (dotted paths with `=`, `==`, `!=`), and `limit`/`continue` pagination on list requests.
- [x] **EndpointSlices (`discovery.k8s.io/v1`)**: generate and maintain dual-stack `EndpointSlice` objects (`addressType: IPv4` and `IPv6`, with `kubernetes.io/service-name` label and `ownerReferences`) alongside `Endpoints`.

## 6. Workload Controllers & Autoscaling (Priority: Medium)

- [x] **ReplicaSet under Deployment**: create and maintain owned `apps/v1` `ReplicaSet`s (`<deploy>-rs`) with `ownerReferences` and synced `status` (`maxUnavailable`/`maxSurge` & `rollout undo` remaining).
- [x] **StatefulSet ordered rollout & volumeClaimTemplates**: sequential ordinal pod creation (`0..N-1`), headless `hostname`/`subdomain` DNS, `ownerReferences`, and per-pod PVC creation from `volumeClaimTemplates`.
- [x] **Job & CronJob**: Job pod reconciliation plus `CronJob` controller (`ensure_cronjobs`) spawning `batch/v1` Jobs with `ownerReferences` and honoring `spec.suspend`.
- [x] **Garbage collection**: cascade-delete orphaned pods whose `ownerReferences` (`Deployment`, `DaemonSet`, `StatefulSet`, `Job`) no longer exist (`metadata.finalizers` blocking remaining).
- [x] **HorizontalPodAutoscaler (`autoscaling/v2`)**: reconcile `HorizontalPodAutoscaler` against `Deployment`/`StatefulSet` targets, enforce `[minReplicas, maxReplicas]` bounds, emit `SuccessfulRescale` events, and update `status.currentReplicas`/`desiredReplicas`.

## 7. Operations & Verification (Priority: Low)

- [x] **Persistent journald & log rotation**: enabled persistent `/var/log/journal` and `/etc/logrotate.d/k8s-rust` (`maxsize 20M`, `rotate 7`, `copytruncate`) across all 5 cluster nodes.
- [x] **Conformance & smoke suite**: added `scripts/smoke-test.sh` verifying dual-stack node `InternalIP`s, `podCIDRs`, Services, Pods, namespaces, and `kube-system` health against a live cluster.
