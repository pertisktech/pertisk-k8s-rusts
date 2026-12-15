# slatedb-etcd acceptance gates

**Do not replace production etcd on pertisk-vms / proxmox until every gate below is green against the pinned binary.**

Upstream project: [slatedb/slatedb-etcd](https://github.com/slatedb/slatedb-etcd). Evidence lives in that repo (`COMPATIBILITY.md`, `results/kubernetes/`). This file freezes digests and pass/fail criteria for pertisk.

## Pinned images

| Component | Reference | Digest |
| --- | --- | --- |
| slatedb-etcd | `ghcr.io/slatedb/slatedb-etcd:sha-4ccf57c` (commit `4ccf57c8708e76ebc405fcbab04adcb4f1e3c8f0`) | `sha256:ef9a2a5467cab3c6f5031be99bedb0f373316ca4c3a048b8b738affb66600d23` |
| RustFS (object store) | `rustfs/rustfs:1.0.6` | `sha256:ee717072290bec9b11abfc0365f8310b00df1cd9b3639943edae47bdef05044a` |

Prefer digest pulls in lab and kubeadm:

```text
ghcr.io/slatedb/slatedb-etcd@sha256:ef9a2a5467cab3c6f5031be99bedb0f373316ca4c3a048b8b738affb66600d23
rustfs/rustfs@sha256:ee717072290bec9b11abfc0365f8310b00df1cd9b3639943edae47bdef05044a
```

Compose override:

```sh
export SLATEDB_ETCD_IMAGE=ghcr.io/slatedb/slatedb-etcd@sha256:ef9a2a5467cab3c6f5031be99bedb0f373316ca4c3a048b8b738affb66600d23
export RUSTFS_IMAGE=rustfs/rustfs@sha256:ee717072290bec9b11abfc0365f8310b00df1cd9b3639943edae47bdef05044a
```

Rolling binary upgrades and mixed members are unsupported upstream. Bump digests only with a wipe/rebuild plan.

## Gate checklist

| Gate | Source / how to verify | Pass criteria |
| --- | --- | --- |
| etcd v3 compat milestone | Upstream `COMPATIBILITY.md` + CI reports | Leaf suites green; no Auth/Cluster/Maintenance skips that K8s needs |
| K8s etcd3 store + watch cache | Upstream `results/kubernetes/README.md` / `scripts/check-compat.py --suite downstream` | 55 + 53 cases pass vs etcd 3.6.5 |
| K8s integration packages | Upstream `results/kubernetes/integration.md` | Parity with etcd on large-request error path (#225); no service-only fails on pinned SHA |
| k3s Ready | Upstream compose `--profile kubernetes` or this lab | Node Ready; CoreDNS up; sample Deployment serves |
| Multi-node conformance | Sonobuoy `[Conformance]` on **≥2** nodes | No datastore-caused fails (node-count-only fails OK to re-run) |
| Member fault soak | Lab: stop one member under write load | Acknowledged puts survive; cluster healthy after rejoin |
| Object-store brief outage | Lab: pause RustFS ~30s then resume | Cluster recovers; no silent data loss of committed writes |
| Large-object path | Put/create Secrets/CRDs near your production sizes | No spurious `too many pending requests` / wrong gRPC codes |
| Backup / restore | Native snapshot export + `--restore-snapshot` | New cluster restores keys; `etcdutl` not required |
| Digests pinned | This file + `compose.yaml` + kubeadm defaults | Lab and `--etcd-backend=slatedb` use the table above |

## Hard blockers (still true on this pin)

1. Every cluster needs an S3-compatible store (no member-local-only mode).
2. No in-place migrate from etcd bbolt data dirs — fresh members only.
3. Native backups are not bbolt; do not use `etcdutl snapshot restore`.
4. Lease remaining TTL is not checkpointed; a new leader resets surviving leases to full TTL.
5. Upstream marks the project early-development; storage format can change without migration.

## Production cutover policy

- Default kubeadm path remains **stock etcd** (`--etcd-backend=etcd`).
- Enable `--etcd-backend=slatedb` only for **new** or disposable clusters after this checklist is signed off.
- Existing pertisk-vms / proxmox HA control planes stay on Go etcd until Phase 1 lab soak and runbooks are exercised end-to-end.
