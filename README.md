# WatzDB

WatzDB is a distributed key/value database written in C++20 that supports **sharding** (based on configurable key prefixes) and **RAFT-based replication** across multiple clusters. Clients are available in C++, Java, Go, Python, and JavaScript.

## Description

WatzDB stores key/value pairs and distributes them across **shards** based on a configurable key prefix length. Each shard is replicated across multiple nodes using the RAFT consensus algorithm, providing fault tolerance. Multiple independent clusters can be deployed, each being an identical replica of the others — enabling geographic distribution or additional redundancy.

Key design decisions:
- **Sharding**: Keys are routed to shards by hashing a prefix of the key (configurable `prefix_len`). All clusters have the same number of shards.
- **Replication**: Each shard runs a RAFT group. Writes go to the RAFT leader; reads can be served by any replica.
- **Storage**: Each shard replica uses [RocksDB](https://rocksdb.org/) as its local storage engine.
- **Coordination**: Watzmann nodes track cluster topology and route client requests to the correct shard.
- **Proxy**: Watzup nodes act as a load-balancing proxy and entry point for clients. Watzup looks up shard routing from Watzmann, then connects **directly to the target Watzlet** for data operations.
- **SQL layer**: Watzup includes a built-in SQL engine that translates SQL statements (CREATE TABLE, INSERT, SELECT with JOINs, aggregates, ORDER BY, GROUP BY) into key/value operations on the underlying shards.
- **Observability**: All services expose Prometheus metrics and an HTTP status/UI endpoint.

## Architecture

![WatzDB Architecture](https://kroki.io/d2/svg/eNp1kc1uwjAQhO95ipFPiaqkAVoJ5dAL7Q2hFir1wsWKtyHCtSPbQVCUd6_zQ0oleluvZj_Pzh64sRnOASCmca7VZ1n0T8DuyeW7DM7U5BtN0ATBQpakXAbWF1sVFuvXBbTB-mXzHjGc7Y5XlEEfuGyCD-6-68rL-8LLK6OPJ9xh87YEqaJUFG1Vx8ge03Q2QQdCNk_nKevmv7hSA6EtPSPX2ohScee_vYfTlZa6OEUsCDY7boQd1JIc-gbCFEmSYBVPWot-ma6femFXIN2qJXFBxjtbUyXLnFvmZc_atTQ_yzCu5ujomgtjNTI8_CZlTA3xE8ZAwkmE6-jYkNVFNGwdTiMYXTuC1HpfV7-R_KXNItjOhewNcCFMewx3kpRYZ_SeYsGtv-Zjc_VTH08yphE-RBClodx15tg_0tUt6Q89gbX0)

> **Request flow:**
> 1. Client sends a **gRPC or REST** request to **Watzup**.
> 2. Watzup asks **Watzmann** which Watzlet node is the RAFT leader for the target shard.
> 3. Watzup connects **directly to that Watzlet leader** and forwards the request.
> 4. For SQL, Watzup's SQL engine translates the statement into key/value operations first, then follows steps 1–3 for each operation.

**Services:**

| Service | Role | Default replicas |
|---------|------|-----------------|
| **Watzlet** | Storage node. Stores key/value data in RocksDB. Participates in a per-shard RAFT group. | 3 per shard (2 replicas + 1 witness) |
| **Watzmann** | Coordinator. Knows the cluster topology, routes requests to the correct shard leader. Exposes a web UI and status API. | 2–3 per cluster |
| **Watzup** | Entry point. Looks up shard routes from Watzmann, then connects **directly to Watzlet** for data RPCs. Also hosts the SQL engine. | 2 per cluster |

Each **cluster** is an independent deployment of the full shard set. **Watzlet shards are replicated within a cluster** (RAFT group per shard: leader + replicas + optional witness). **Multiple clusters are identical in structure** and serve as cross-cluster replicas, enabling geographic distribution or additional redundancy.

## SQL Layer

WatzDB includes a SQL engine hosted in **Watzup** that lets clients issue SQL statements over gRPC instead of raw key/value calls. The SQL engine is implemented in `services/common/sql/` and is shared between Watzup (coordinator) and Watzlet (storage node) via the `IStorageBackend` interface.

### Supported statements

| Statement | Notes |
|-----------|-------|
| `CREATE TABLE <name> (col type [PRIMARY KEY], ...)` | Defines a table schema. Columns can be typed (`INT`, `STRING`, `FLOAT`, `BOOL`). |
| `CREATE SEQUENCE <name> [START n] [INCREMENT n]` | Auto-increment sequence for primary key generation. |
| `INSERT INTO <table> (cols) VALUES (...)` | Inserts a row. If a column uses a sequence, the PK is auto-generated. |
| `SELECT ... FROM <table> [JOIN ...] [WHERE ...] [GROUP BY ...] [ORDER BY ...] [LIMIT n]` | Full SELECT with optional JOIN, WHERE, GROUP BY, ORDER BY, LIMIT. |

### Supported SELECT features

- **Projections**: plain columns, `*`, aliases
- **Aggregates**: `COUNT(*)`, `SUM`, `AVG`, `MIN`, `MAX`, `FIRST`, `LAST`
- **Scalar functions**: `substr`, `concat`, `strfmt`, `upper`, `lower`, `length`
- **Arithmetic / bitwise expressions**: `+`, `-`, `*`, `/`, `%`, `**`, `&`, `|`, `^`
- **WHERE expressions**: `=`, `!=`, `<`, `<=`, `>`, `>=`, `AND`, `OR`, `LIKE`, `REGEXP`, `NOT LIKE`, `NOT REGEXP`
- **JOIN**: `INNER JOIN`, `LEFT JOIN`, `RIGHT JOIN` on a single join column pair
- **ORDER BY** (ASC/DESC), **GROUP BY**, **LIMIT**

### How it works

Table schemas and sequence state are stored as special keys in the WatzDB key/value store itself (no separate metadata service). When Watzup receives a SQL request:
1. The **SQL parser** (`services/common/sql/`) parses the SQL string into a `SqlStatement` protobuf.
2. The **SQL engine** resolves the schema, expands the statement into key/value `Get`/`Put`/`Scan` operations.
3. These operations are dispatched through `WatzupStorageBackend`, which routes each operation to the correct shard via the normal Watzup proxy path (route lookup from Watzmann → direct gRPC to Watzlet).

### Using SQL via the gRPC API

SQL is exposed through the `ExecuteSql` RPC on the Watzup service (see [`proto/watzup.proto`](proto/watzup.proto)):

```protobuf
// Request
SqlRequest { string sql = 1; }

// Response
SqlResponse {
  repeated Row rows = 1;   // for SELECT
  Status status = 2;
}
```

Example using the C++ client or any gRPC client:
```sql
CREATE TABLE employees (id INT PRIMARY KEY, name STRING, dept STRING);
INSERT INTO employees (id, name, dept) VALUES (1, 'Alice', 'Engineering');
SELECT name, dept FROM employees WHERE dept = 'Engineering' ORDER BY name;
```

You can also import CSV data into a table using the `import_csv_cpp` tool:
```bash
./cmake-build-debug/import_csv_cpp --endpoint=localhost:50031 \
  --table=departments --file=testdata/departments.csv
```

## Requirements

- **C++20** compiler (GCC 12+ or Clang 15+ recommended)
- **CMake** ≥ 3.20
- **Kubernetes** ≥ 1.22 + **Helm** ≥ 3.0 (for production deployment)
- **Docker** (for building container images)
- Dependencies are fetched automatically via CMake's `FetchContent`:
  - [Abseil](https://abseil.io/) — logging, flags, strings, concurrency
  - [NuRaft](https://github.com/eBay/NuRaft) — RAFT consensus
  - [RocksDB](https://rocksdb.org/) — embedded storage
  - [gRPC](https://grpc.io/) / [Protobuf](https://protobuf.dev/) — RPC and serialization
  - [Prometheus cpp client](https://github.com/jupp0r/prometheus-cpp) — metrics
  - [CivetWeb](https://github.com/civetweb/civetweb) — embedded HTTP server

## Building

### Debug Build
```bash
cmake -B cmake-build-debug -DCMAKE_BUILD_TYPE=Debug
cmake --build cmake-build-debug -j
```

### Release Build (Recommended for Deployment)
For deployment, build statically linked binaries to simplify packaging:
```bash
cmake -S . -B cmake-build-release -DCMAKE_BUILD_TYPE=Release -DWATZDB_STATIC_LINK=ON
cmake --build cmake-build-release --target watzmann watzlet watzup -j
```
> **Note:** Full static linkage depends on your toolchain and the availability of static system libraries (e.g., glibc, OpenSSL).

### Building Specific Targets
```bash
# Only the server binaries
cmake --build cmake-build-debug --target watzlet watzmann watzup -j

# A specific client
cmake --build cmake-build-debug --target watzdb_cpp_client -j
```

## Testing

Tests are organized into unit tests and integration tests.

### Unit Tests
```bash
cmake --build cmake-build-debug --target WatzletTests WatzmannTests WatzupTests RaftTests -j
./cmake-build-debug/WatzletTests
./cmake-build-debug/WatzmannTests
./cmake-build-debug/WatzupTests
./cmake-build-debug/RaftTests
```

Other unit test targets: `CacheTests`, `ConfigTests`, `SqlTests`, `SqlParserTests`, `StatusTests`.

### Integration Tests
```bash
cmake --build cmake-build-debug --target watzdb_single_cluster_integration_test -j
./cmake-build-debug/watzdb_single_cluster_integration_test

# Multi-cluster
cmake --build cmake-build-debug --target watzdb_multi_cluster_integration_test -j
./cmake-build-debug/watzdb_multi_cluster_integration_test
```

Other integration test targets: `watzmann_basic_integration_test`, `watzmann_raft_integration_test`, `watzup_basic_integration_test`, `watzdb_reliability_integration_test`, `health_check_integration_test`, `table_isolation_integration_test`, `WatzletStreamingIntegrationTests`.

For more details on writing and running tests, see [tests/README.md](tests/README.md).

## Configuration

All services share a single **global configuration file** in [Protocol Buffer text format](https://protobuf.dev/reference/protobuf/textformat-spec/) (`.textproto`). The schema is defined in [`proto/config.proto`](proto/config.proto).

A minimal example with 3 clusters, each with 5 shards and 2 Watzmann nodes:

```protobuf
# config/sample_global.textproto
prefix_len: 3   # first 3 characters of the key determine the shard

clusters {
  cluster_id: "c1"
  watzmann_endpoints: "127.0.0.1:50061"
  watzmann_endpoints: "127.0.0.1:50062"
  num_shards: 5
}
clusters {
  cluster_id: "c2"
  watzmann_endpoints: "127.0.0.1:50161"
  watzmann_endpoints: "127.0.0.1:50162"
  num_shards: 5
}
```

**Key configuration fields:**

| Field | Description |
|-------|-------------|
| `prefix_len` | Number of key characters used for shard routing |
| `clusters[].watzmann_endpoints` | gRPC addresses of Watzmann nodes |
| `clusters[].num_shards` | Number of shards in the cluster |
| `watzmann.rpc.port` | gRPC port |
| `watzmann.web.port` | HTTP UI / status / metrics port |
| `watzmann.prometheus.port` | Dedicated Prometheus metrics port (optional) |
| `watzlet.rpc.port` | gRPC port |
| `watzlet.db_path` | Path to RocksDB data directory |
| `watzlet.role` | `REPLICA` or `WITNESS` |
| `*.raft.raft_endpoint` | RAFT peer address |
| `*.raft.log_mode` | `DISK` or `IN_MEMORY` |
| `*.raft.log_path` | Path for RAFT log (when `log_mode: DISK`) |

Each service is started with `--config=<path>` pointing to this shared file, plus its own identity flag (`--server_id`, `--shard_id`, `--watzup_id`).

## Deployment

### Docker

Build a minimal distroless image (expects statically linked binaries from the release build):
```bash
# Copy binaries to project root
cp cmake-build-release/watzmann .
cp cmake-build-release/watzlet .
cp cmake-build-release/watzup .

# Build and push
docker build -t <your-repo>/watzdb:latest .
docker push <your-repo>/watzdb:latest
```

### Kubernetes (Helm)

A Helm chart is provided in [`charts/watzdb`](charts/watzdb/README.md). Each Helm release deploys **one cluster** (Watzmann + Watzlets + Watzup).

**Prerequisites:**
- Kubernetes ≥ 1.22, Helm ≥ 3.0
- An NFS server for persistent storage (configured via `nfs.server`, `nfs.share`, `nfs.baseSubDir`)

#### Single Cluster
```bash
helm install watzdb-c1 ./charts/watzdb \
  --set clusterId=1 \
  --set image.repository=<your-repo>/watzdb \
  --set image.tag=latest \
  --set nfs.server=192.168.1.10 \
  --set nfs.share=/mnt/data
```

#### Multiple Clusters (e.g., for cross-cluster replication)
```bash
helm install watzdb-c1 ./charts/watzdb --set clusterId=1
helm install watzdb-c2 ./charts/watzdb --set clusterId=2
helm install watzdb-c3 ./charts/watzdb --set clusterId=3
```
Defaults: **5 watzlets** and **2 watzmanns** per cluster. Override with `--set watzlet.replicas=N` and `--set watzmann.replicas=N`.

#### Accessing Services in Kubernetes
```bash
# Port-forward the Watzmann UI
kubectl port-forward deploy/watzdb-c1-watzmann 8080:8000
open http://localhost:8080

# Port-forward Watzup (client entry point)
kubectl port-forward deploy/watzdb-c1-watzup 50031:50031
```

**Service DNS names inside the cluster:**
- Watzmann gRPC: `watzdb-c1-watzmann:<grpcPort>`
- Watzup gRPC: `watzdb-c1-watzup:<grpcPort>`
- Watzlet (headless): `watzdb-c1-watzlet`

**Persistent storage** is provisioned automatically via the `watzdb-nfs` StorageClass. Data is stored under `<nfs.baseSubDir>/<release-name>/` on the NFS share, organized by pod:
- Watzmann: `/data/watzmann-<id>/{logs, raft.log}`
- Watzlet: `/data/watzlet-<id>/{logs, raft.log, rocksdb/}`
- Watzup: `/data/watzup-<id>/{logs}`

For full Helm values reference, see [charts/watzdb/README.md](charts/watzdb/README.md).

### Running Locally (for development)

The `scripts/launch_cluster.sh` script starts a full cluster (5 watzlets, 3 watzmanns, 2 watzups) locally using the debug build:
```bash
# Start cluster 0 (Watzmann UI: http://localhost:8000)
./scripts/launch_cluster.sh 0

# Run three clusters simultaneously
./scripts/launch_cluster.sh 0 &
./scripts/launch_cluster.sh 1 &
./scripts/launch_cluster.sh 2 &
```
Each cluster uses a unique port range (`50000 + cluster_index * 1000`). Logs are written to `/tmp/watzdb_c<N>/`.

## Clients

All clients connect to a **Watzup** (or Watzmann) gRPC endpoint.

### C++
```bash
# Put a value
./cmake-build-debug/watzdb_cpp_client localhost:50031 put mykey myvalue

# Get a value
./cmake-build-debug/watzdb_cpp_client localhost:50031 get mykey
```
Source: [`clients/cpp/`](clients/cpp/)

### Java
Located in [`clients/java/`](clients/java/). Build with Maven:
```bash
cd clients/java
mvn clean install
```

### Go
Located in [`clients/go/`](clients/go/). Generate protos and run:
```bash
cd clients/go
protoc --go_out=. --go-grpc_out=. ../../proto/*.proto
go run main.go
```

### Python
Located in [`clients/python/`](clients/python/).

### JavaScript
Located in [`clients/blog-js/`](clients/blog-js/). See its [README](clients/blog-js/README.md) for details.

## Monitoring

All services expose metrics and status information over HTTP.

| Endpoint | Service | Description |
|----------|---------|-------------|
| `http://<watzmann-host>:8080/` | Watzmann | Web UI (HTML dashboard) |
| `http://<watzmann-host>:8080/` + `Accept: application/json` | Watzmann | Status API (JSON) |
| `http://<watzmann-host>:8080/metrics` | Watzmann | Prometheus metrics |
| `http://<watzmann-host>:9092/metrics` | Watzmann | Dedicated Prometheus port |
| `http://<watzlet-host>:<webPort>/metrics` | Watzlet | Prometheus metrics per shard replica |
| `http://<watzup-host>:<webPort>/` | Watzup | Proxy status UI |

**In a local cluster** (started with `launch_cluster.sh 0`):
- Watzmann UI: `http://localhost:8000`
- Watzup UI: `http://localhost:8100`
- Metrics: `http://localhost:8000/metrics`

**In Kubernetes**, port-forward to access:
```bash
kubectl port-forward deploy/watzdb-c1-watzmann 8080:8000
# Then open http://localhost:8080
```

Prometheus can scrape all `/metrics` endpoints directly. In Kubernetes, configure scraping via the service DNS names listed in the [Deployment](#deployment) section.
