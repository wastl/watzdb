#!/bin/bash

# This script brings up a sample cluster with 5 watzlet slices and 2 watzmann masters.
# Usage: ./launch_cluster.sh <cluster_id> [base_port]
# cluster_id: unique ID for the cluster (1, 2, 3...)
# base_port: starting port for gRPC (default: 50000 + cluster_id * 100)

CLUSTER_ID=${1:-1}
BASE_PORT=${2:-$((50000 + CLUSTER_ID * 100))}
BUILD_DIR="cmake-build-debug"

# Port mapping:
# Watzmann gRPC: BASE_PORT + 61 ... 63
# Watzmann HTTP: 8000 + CLUSTER_ID * 10 + 0 ... 2
# Watzmann Prom: 9000 + CLUSTER_ID * 10 + 0 ... 2
# Watzmann RAFT: 6100 + CLUSTER_ID * 10 + 0 ... 2
# Watzlet gRPC:  BASE_PORT + 51 ... 55
# Watzlet Prom:  9100 + CLUSTER_ID * 10 + 0 ... 4
# Watzlet RAFT:  6000 + CLUSTER_ID * 10 + 0 ... 4
# Watzup gRPC:   BASE_PORT + 71 ... 72

echo "Starting Cluster $CLUSTER_ID..."

# Start 3 Watzmanns
for i in {0..2}
do
  port=$((BASE_PORT + 61 + i))
  http_port=$((8000 + CLUSTER_ID * 10 + i))
  prom_port=$((9000 + CLUSTER_ID * 10 + i))
  raft_port=$((6100 + CLUSTER_ID * 10 + i))
  echo "Watzmann $i (gRPC: $port, HTTP: $http_port, Prom: $prom_port, RAFT: $raft_port)"
  ./${BUILD_DIR}/watzmann --rpc_port=$port --web_port=$http_port --prom_port=$prom_port --server_id=$((i+1)) --raft_endpoint="localhost:$raft_port" &
done

sleep 2

# Watzmann leader address for watzlets to report to
WM_LEADER=$((BASE_PORT + 61))

echo "Starting 5 Watzlets for Cluster $CLUSTER_ID..."
for i in {0..4}
do
  port=$((BASE_PORT + 51 + i))
  prom_port=$((9100 + CLUSTER_ID * 10 + i))
  raft_port=$((6000 + CLUSTER_ID * 10 + i))
  db_path="/tmp/watzdb_c${CLUSTER_ID}/shard_$i"
  mkdir -p $db_path
  echo "  Watzlet $i (gRPC: $port, Prom: $prom_port, RAFT: $raft_port)"
  ./${BUILD_DIR}/watzlet --rpc_port=$port --prom_port=$prom_port --db_path=$db_path --shard_id=$i --server_id=$((i+1)) --raft_endpoint="localhost:$raft_port" --watzmann_addr="localhost:$WM_LEADER" &
done

echo "Starting 2 Watzup proxies for Cluster $CLUSTER_ID..."
for i in {0..1}
do
  port=$((BASE_PORT + 71 + i))
  web_port=$((8100 + CLUSTER_ID * 10 + i))
  echo "  Watzup $i (gRPC: $port, HTTP: $web_port)"
  # Watzup needs a config. Since we don't have a file, it might use defaults or we should provide one.
  # For now, let's just start it.
  ./${BUILD_DIR}/watzup --rpc_port=$port --web_port=$web_port &
done

echo "Cluster $CLUSTER_ID up."
echo "Watzmann UI 1: http://localhost:$((8000 + CLUSTER_ID * 10))"
echo "Watzup UI 1:   http://localhost:$((8100 + CLUSTER_ID * 10))"

trap "kill 0" EXIT
wait
