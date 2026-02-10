# WatzDB

Distributed key/value database with sharding and RAFT replication.

## Components

- **Watzlet**: Storage node (RocksDB + RAFT).
- **Watzmann**: Metadata and Lookup service.
- **Clients**: C++, Java, Go.

## Building

### Standard Build
```bash
cmake -B build
cmake --build build
```

### Statically Linked Build (Recommended for Deployment)
To simplify deployment, you can build statically linked binaries:
```bash
cmake -S . -B cmake-build-release -DCMAKE_BUILD_TYPE=Release -DWATZDB_STATIC_LINK=ON
cmake --build cmake-build-release --target watzmann watzlet -j
```
*Note: Fully static linkage depends on your toolchain and availability of static libraries (e.g., glibc/OpenSSL).*

## Deployment

### Docker
Building a minimal distroless image (expects statically linked binaries):
```bash
# Copy binaries to root
cp cmake-build-release/watzmann .
cp cmake-build-release/watzlet .

# Build and push
docker build -t <your-repo>/watzdb:latest .
docker push <your-repo>/watzdb:latest
```

### Kubernetes (Helm)
A Helm chart is provided in `charts/watzdb`.

#### Installing a Cluster
```bash
helm install watzdb-c1 ./charts/watzdb \
  --set clusterId=1 \
  --set image.repository=<your-repo>/watzdb \
  --set image.tag=latest
```

#### Installing Multiple Clusters
Each install is an independent cluster. Defaults are 5 watzlets and 2 watzmanns.
```bash
helm install watzdb-c1 ./charts/watzdb --set clusterId=1
helm install watzdb-c2 ./charts/watzdb --set clusterId=2
helm install watzdb-c3 ./charts/watzdb --set clusterId=3
```

For more details, see [charts/watzdb/README.md](charts/watzdb/README.md).

## Running a sample cluster locally

```bash
# Starts Cluster 1 (Watzmann UI: http://localhost:8010)
./scripts/launch_cluster.sh 1
```

To run multiple clusters on the same machine:
```bash
./scripts/launch_cluster.sh 1 &
./scripts/launch_cluster.sh 2 &
./scripts/launch_cluster.sh 3 &
```
Each cluster will use a unique set of ports for gRPC, HTTP, Prometheus, and RAFT.

## Clients

### C++
```bash
./build/watzdb_cpp_client localhost:50061 put mykey myvalue
./build/watzdb_cpp_client localhost:50061 get mykey
```

### Java
Located in `clients/java`. Build with Maven:
```bash
mvn clean install
```

### Go
Located in `clients/go`. Generate protos and run:
```bash
protoc --go_out=. --go-grpc_out=. ../../proto/*.proto
go run main.go
```

## Monitoring
- Watzmann UI: `http://localhost:8080` (HTML)
- Watzmann Status API: `http://localhost:8080` (with `Accept: application/json` header)
- Prometheus metrics:
  - Watzmann: `http://localhost:8080/metrics` or `http://localhost:9092`
  - Watzlets: `http://localhost:9091` (and up)
