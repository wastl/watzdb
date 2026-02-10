# WatzDB Helm chart

This chart deploys a single WatzDB cluster consisting of:
- `watzmann` (coordinator) as a Deployment (default 2 replicas)
- `watzlet` (data shards) as a StatefulSet with persistent volumes (default 5 replicas)

Each cluster is identified by `clusterId`. You can install multiple clusters by installing the chart multiple times with different release names and/or different `clusterId` values.

## Prerequisites
- Container image that contains the statically linked `/watzmann` and `/watzlet` binaries.
  - See the root `Dockerfile` and build instructions in the repository.
- Kubernetes >= 1.22 and Helm >= 3.0

## Installing one cluster
```
helm install watzdb-c1 ./charts/watzdb \
  --set clusterId=1 \
  --set image.repository=watzdb/watzdb \
  --set image.tag=latest
```

## Installing three clusters (each with 5 watzlets and 2 watzmanns)
```
helm install watzdb-c1 ./charts/watzdb --set clusterId=1
helm install watzdb-c2 ./charts/watzdb --set clusterId=2
helm install watzdb-c3 ./charts/watzdb --set clusterId=3
```
The default replicas already match the requested setup:
- `.Values.watzmann.replicas = 2`
- `.Values.watzlet.replicas = 5`

You can override replicas if needed:
```
helm install watzdb-c1 ./charts/watzdb \
  --set clusterId=1 \
  --set watzmann.replicas=2 \
  --set watzlet.replicas=5
```

## Accessing services
- Watzmann gRPC: `watzdb-cX-watzmann:<grpcPort>`
- Watzmann UI (HTTP): `watzdb-cX-watzmann:<httpPort>`
- Watzmann metrics: `watzdb-cX-watzmann:<promPort>`
- Watzlet headless service: `watzdb-cX-watzlet` (per-pod DNS under this headless service)

Port-forward UI example:
```
kubectl port-forward deploy/watzdb-c1-watzmann 8080:8000
open http://localhost:8080
```

## Persistence
By default, each `watzlet` replica gets a `ReadWriteOnce` PVC with size `1Gi`. Override via:
```
--set watzlet.storage.size=10Gi
--set watzlet.storage.storageClassName=fast-ssd
```

## Configuration via CLI args
The chart uses CLI flags equivalent to the local `scripts/launch_cluster.sh` mapping:
- watzmann: `--port`, `--http_port`, `--prom_port`, `--server_id`
- watzlet: `--port`, `--prom_port`, `--db_path=/data`, `--shard_id`, `--server_id`, `--raft_endpoint=0.0.0.0:<raftPort>`

Extra arguments can be injected with `watzmann.extraArgs` and `watzlet.extraArgs` arrays.
