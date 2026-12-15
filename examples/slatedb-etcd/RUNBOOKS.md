# slatedb-etcd runbooks (S3 checkpoint model)

Applies to the lab stack in this directory and to kubeadm `--etcd-backend=slatedb` clusters. Upstream detail: [operations](https://github.com/slatedb/slatedb-etcd/blob/main/docs/operations.md), [administration](https://github.com/slatedb/slatedb-etcd/blob/main/docs/administration.md).

## Model reminder

- Quorum durability is on each member's **local Raft log** (`--dir`).
- One **shared SlateDB** lives in the S3 bucket; the leader checkpoints asynchronously.
- Replacing a follower is primarily “new empty `--dir` + same cluster/S3 binding + join,” not streaming a bbolt snapshot from the leader.
- **Do not** treat live `shared/state` object copies as a complete backup.

## Backup (native snapshot)

Native images are **not** bbolt. `etcdutl snapshot restore` will not work.

### From the lab compose network

```sh
# On a host that can reach a member (loopback ports published):
etcdctl --endpoints=http://127.0.0.1:12379 snapshot save /tmp/pertisk-lab.snapshot
```

Or build upstream's exporter (`tests/compat/cmd/slatedb-snapshot`) and pass `--endpoints`, TLS files, and `--output`.

Protect the file (mode 0600): it contains key values, auth material, and lease metadata.

### What a backup preserves

One applied state boundary (pinned view). Unflushed leader state that still depends only on Raft logs may not be in the object store yet; the Snapshot RPC / `etcdctl snapshot save` path is the supported export.

## Restore (new cluster only)

1. Provision a **new** empty data directory on every member.
2. Use a **new** `--cluster-id` (or accept that restore replaces membership and invalidates old tokens).
3. Start each member once with `--restore-snapshot=/path/to/backup` and the **same** peer / client-peer map and S3 settings.
4. Remove `--restore-snapshot` from subsequent restart commands.
5. Verify: `etcdctl endpoint health`, sample key gets, member list, auth if enabled.

Do not mix restored members with leftover Raft dirs from the old cluster.

## Replace a failed member

1. Confirm quorum on the remaining members (`etcdctl endpoint health` / `endpoint status`).
2. `etcdctl member remove <hex-id>` for the failed member (from a healthy member).
3. On the replacement host: empty `--dir`, same S3 bucket/prefix/cluster binding, new or reused numeric `--id` per membership API.
4. `etcdctl member add` (learner then promote, or follow upstream join docs), then start `slatedb-etcd` with `--join` and a fresh directory as required by the version you pinned.
5. Wait until the new member reports healthy and has caught up (checkpoint read from S3 + Raft).

If the object store is unreachable for a long time, catch-up stalls even when Raft peers are fine — restore object-store connectivity before blaming the member binary.

## Object-store outage

Short outages: committed writes remain in Raft logs; reads of applied state continue. Long outages: checkpoint publish / follower catch-up via S3 fail. Alert on apply lag and overlay memory (`docs/operations.md` metrics). After RustFS/MinIO returns, confirm health and a successful put/get.

## Quota / NOSPACE

Quota counts **logical** bytes. Compact and delete until under quota, then disarm the alarm. No etcd-style defrag of a bbolt file is required for free-space accounting (defrag still rewrites SSTs; it does not promise instant object shrinkage).

## Digests and upgrades

Pin images from [GATES.md](GATES.md). Upstream does not support rolling mixed versions. To change digests: backup → new empty dirs + restore (or rebuild empty lab with `docker compose down -v`).
