#!/bin/bash

# This script brings up a sample cluster with 5 watzlet slices and 2 watzmann masters.
# Usage: ./launch_cluster.sh <cluster_id> [base_port]
# cluster_id: unique ID for the cluster (1, 2, 3...)
# base_port: starting port for gRPC (default: 50000 + cluster_id * 100)

CLUSTER_ID=${1:-1}
BASE_PORT=${2:-$((50000 + CLUSTER_ID * 100))}
BUILD_DIR="cmake-build-debug"

# Port mapping:
# Watzmann gRPC: BASE_PORT + 61, BASE_PORT + 62
# Watzmann HTTP: 8000 + CLUSTER_ID * 10, 8000 + CLUSTER_ID * 10 + 1
# Watzmann Prom: 9000 + CLUSTER_ID * 10, 9000 + CLUSTER_ID * 10 + 1
# Watzlet gRPC:  BASE_PORT + 51 ... 55
# Watzlet Prom:  9000 + CLUSTER_ID * 10 + 2 ... 6
# Watzlet RAFT:  6000 + CLUSTER_ID * 10 + 0 ... 4

WM_GRPC1=$((BASE_PORT + 61))
WM_GRPC2=$((BASE_PORT + 62))
WM_HTTP1=$((8000 + CLUSTER_ID * 10))
WM_HTTP2=$((8000 + CLUSTER_ID * 10 + 1))
WM_PROM1=$((9000 + CLUSTER_ID * 10))
WM_PROM2=$((9000 + CLUSTER_ID * 10 + 1))

echo "Starting Cluster $CLUSTER_ID..."
echo "Watzmann 1 (gRPC: $WM_GRPC1, HTTP: $WM_HTTP1, Prom: $WM_PROM1)"
./${BUILD_DIR}/watzmann --port=$WM_GRPC1 --http_port=$WM_HTTP1 --prom_port=$WM_PROM1 &

echo "Watzmann 2 (gRPC: $WM_GRPC2, HTTP: $WM_HTTP2, Prom: $WM_PROM2)"
./${BUILD_DIR}/watzmann --port=$WM_GRPC2 --http_port=$WM_HTTP2 --prom_port=$WM_PROM2 &

sleep 2

echo "Starting 5 Watzlets for Cluster $CLUSTER_ID..."
for i in {0..4}
do
  port=$((BASE_PORT + 51 + i))
  prom_port=$((9000 + CLUSTER_ID * 10 + 2 + i))
  raft_port=$((6000 + CLUSTER_ID * 10 + i))
  db_path="/tmp/watzdb_c${CLUSTER_ID}/shard_$i"
  mkdir -p $db_path
  echo "  Watzlet $i (gRPC: $port, Prom: $prom_port, RAFT: $raft_port)"
  ./${BUILD_DIR}/watzlet --port=$port --prom_port=$prom_port --db_path=$db_path --shard_id=$i --server_id=$CLUSTER_ID --raft_endpoint="localhost:$raft_port" &
done

echo "Cluster $CLUSTER_ID up."
echo "Watzmann UI 1: http://localhost:$WM_HTTP1"
echo "Watzmann UI 2: http://localhost:$WM_HTTP2"

trap "kill 0" EXIT
wait
