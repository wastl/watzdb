# WatzDB

Distributed key/value database with sharding and RAFT replication.

## Components

- **Watzlet**: Storage node (RocksDB + RAFT).
- **Watzmann**: Metadata and Lookup service.
- **Clients**: C++, Java, Go.

## Building

```bash
cmake -B build
cmake --build build
```

## Running a sample cluster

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
