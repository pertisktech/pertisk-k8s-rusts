# slatedb-etcd lab (pertisk)

Disposable three-member [slatedb-etcd](https://github.com/slatedb/slatedb-etcd) cluster with RustFS for pertisk experiments. **Not for production HA.** See [GATES.md](GATES.md) and [RUNBOOKS.md](RUNBOOKS.md).

## Quick start

From the repo root:

```sh
docker compose -f examples/slatedb-etcd/compose.yaml up -d --wait
docker compose -f examples/slatedb-etcd/compose.yaml exec member-1 \
  etcdctl endpoint health
docker compose -f examples/slatedb-etcd/compose.yaml exec member-1 \
  etcdctl put pertisk/lab ok
docker compose -f examples/slatedb-etcd/compose.yaml exec member-2 \
  etcdctl get pertisk/lab
```

Client ports on the host loopback: `127.0.0.1:12379`, `:12381`, `:12383` (mapped from in-container `2379`/`2381`/`2383` so a local etcd on `:2379` does not collide).

## Throwaway Kubernetes (k3s)

```sh
docker compose -f examples/slatedb-etcd/compose.yaml --profile kubernetes up -d --wait
docker compose -f examples/slatedb-etcd/compose.yaml exec k3s kubectl get nodes
```

## Soak script

```sh
./examples/slatedb-etcd/soak.sh
```

The script checks health, writes under load, stops `member-3`, continues writes, restarts the member, and verifies keys. Optional object-store pause is documented in the script.

## kubeadm (optional backend)

Stock etcd remains the default. For a **new** lab control plane only:

```sh
kubeadm init \
  --etcd-backend=slatedb \
  --etcd-s3-endpoint=http://127.0.0.1:9000 \
  --etcd-s3-bucket=slatedb-etcd \
  --etcd-s3-allow-http \
  --etcd-s3-access-key=slatedb-demo \
  --etcd-s3-secret-key=slatedb-demo-secret \
  --etcd-cluster-id=pertisk-lab \
  --etcd-member-id=1
```

Point kube-apiserver at `https://127.0.0.1:2379` as today. Wipe/rebuild when changing digests.

## Tear down

```sh
docker compose -f examples/slatedb-etcd/compose.yaml --profile kubernetes down -v
```
