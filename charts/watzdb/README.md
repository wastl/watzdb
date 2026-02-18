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
- Metrics endpoint is served on the same port: `/metrics`
- Watzlet headless service: `watzdb-cX-watzlet` (per-pod DNS under this headless service)
- Watzup Proxy: `watzdb-cX-watzup:<grpcPort>`

Port-forward UI example:
```
kubectl port-forward deploy/watzdb-c1-watzmann 8080:8000
open http://localhost:8080
```

## Persistence and External Storage
The chart supports persistent storage for all components using a shared NFS server:
- `watzmann` and `watzlet` use `StatefulSet`'s `volumeClaimTemplates` to create per-pod PVCs from a common `StorageClass`.
- `watzup` uses a shared `PersistentVolumeClaim`.

The `StorageClass` (named `watzdb-nfs`) uses the `nfs.csi.k8s.io` provisioner and is configured with:
- NFS Server: `Values.nfs.server`
- NFS Share: `Values.nfs.share`
- Subdirectory: `Values.nfs.baseSubDir` + Release Name

Inside the container, `/data` is the mount point. All relevant data is organized in subdirectories:
- `watzmann`: `/data/watzmann-<task_id>/{logs, raft.log}`
- `watzlet`: `/data/watzlet-<task_id>/{logs, raft.log, rocksdb/}`
- `watzup`: `/data/watzup-<task_id>/{logs}`

To configure the NFS server:
```yaml
nfs:
  server: 192.168.178.2
  share: /mnt/data4
  baseSubDir: /watzdb
```

This ensures that even if pods are rescheduled, they can find their data on the NFS share based on the task name and ID.

## Configuration via CLI args
The chart passes only the necessary flags:
- watzmann: `--server_id`, `--config`, `--log_dir`
- watzlet: `--shard_id`, `--config`, `--log_dir`
- watzup: `--watzup_id`, `--config`, `--log_dir`

Extra arguments can be injected with `watzmann.extraArgs`, `watzlet.extraArgs`, and `watzup.extraArgs` arrays.
