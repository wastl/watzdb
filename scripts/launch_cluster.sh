#!/bin/bash

# This script brings up a sample cluster with 5 watzlet slices, 3 watzmann masters, and 2 watzups.
# Usage: ./launch_cluster.sh <cluster_id> [base_port]
# cluster_id: unique ID for the cluster (1, 2, 3...)
# base_port: starting port for gRPC (default: 50000 + cluster_id * 100)

CLUSTER_ID=${1:-1}
BASE_PORT=${2:-$((50000 + CLUSTER_ID * 100))}
BUILD_DIR="cmake-build-debug"
LOG_BASE="/tmp/watzdb_c${CLUSTER_ID}"

# Generate GlobalConfig textproto
CONFIG_FILE="/tmp/watzdb_cluster_${CLUSTER_ID}.textproto"
cat > $CONFIG_FILE <<EOF
clusters {
  cluster_id: "${CLUSTER_ID}"
EOF

for i in {0..2}
do
  port=$((BASE_PORT + 61 + i))
  echo "  watzmann_endpoints: \"localhost:$port\"" >> $CONFIG_FILE
done

cat >> $CONFIG_FILE <<EOF
  num_shards: 5
}
prefix_len: 3
EOF

echo "Starting Cluster $CLUSTER_ID with config $CONFIG_FILE..."

# Port mapping:
# Watzmann gRPC: BASE_PORT + 61 ... 63
# Watzmann HTTP: 8000 + CLUSTER_ID * 10 + 0 ... 2
# Watzmann Prom: 9000 + CLUSTER_ID * 10 + 0 ... 2
# Watzmann RAFT: 6100 + CLUSTER_ID * 10 + 0 ... 2
# Watzlet gRPC:  BASE_PORT + 51 ... 55
# Watzlet HTTP:  8200 + CLUSTER_ID * 10 + 0 ... 4
# Watzlet Prom:  9100 + CLUSTER_ID * 10 + 0 ... 4
# Watzlet RAFT:  6000 + CLUSTER_ID * 10 + 0 ... 4
# Watzup gRPC:   BASE_PORT + 71 ... 72
# Watzup HTTP:   8100 + CLUSTER_ID * 10 + 0 ... 1
# Watzup Prom:   9200 + CLUSTER_ID * 10 + 0 ... 1

# Start 3 Watzmanns
for i in {0..2}
do
  port=$((BASE_PORT + 61 + i))
  http_port=$((8000 + CLUSTER_ID * 10 + i))
  prom_port=$((9000 + CLUSTER_ID * 10 + i))
  raft_port=$((6100 + CLUSTER_ID * 10 + i))
  log_dir="${LOG_BASE}/watzmann_$i"
  mkdir -p "$log_dir"
  echo "Watzmann $i (gRPC: $port, HTTP: $http_port, Prom: $prom_port, RAFT: $raft_port, Log: $log_dir)"
  ./${BUILD_DIR}/watzmann --config=$CONFIG_FILE --rpc_port=$port --web_port=$http_port --prom_port=$prom_port --server_id=$((i+1)) --raft_endpoint="localhost:$raft_port" --log_dir="$log_dir" &
  sleep 2
done

sleep 5

# Watzmann leader address for tasks to report to (discovery now uses config, but let's keep it for compatibility if needed)
WM_LEADER="localhost:$((BASE_PORT + 61))"

echo "Starting 5 Watzlets for Cluster $CLUSTER_ID..."
for i in {0..4}
do
  port=$((BASE_PORT + 51 + i))
  web_port=$((8200 + CLUSTER_ID * 10 + i))
  prom_port=$((9100 + CLUSTER_ID * 10 + i))
  raft_port=$((6000 + CLUSTER_ID * 10 + i))
  db_path="${LOG_BASE}/shard_$i"
  log_dir="${LOG_BASE}/watzlet_$i"
  mkdir -p $db_path "$log_dir"
  echo "  Watzlet $i (gRPC: $port, HTTP: $web_port, Prom: $prom_port, RAFT: $raft_port, Log: $log_dir)"
  ./${BUILD_DIR}/watzlet --config=$CONFIG_FILE --rpc_port=$port --web_port=$web_port --prom_port=$prom_port --db_path=$db_path --shard_id=$i --server_id=$((i+1)) --raft_endpoint="localhost:$raft_port" --watzmann_addr="$WM_LEADER" --heartbeat_interval=5 --log_dir="$log_dir" &
  sleep 2
done

echo "Starting 2 Watzup proxies for Cluster $CLUSTER_ID..."
for i in {0..1}
do
  port=$((BASE_PORT + 71 + i))
  web_port=$((8100 + CLUSTER_ID * 10 + i))
  prom_port=$((9200 + CLUSTER_ID * 10 + i))
  log_dir="${LOG_BASE}/watzup_$i"
  mkdir -p "$log_dir"
  echo "  Watzup $i (gRPC: $port, HTTP: $web_port, Prom: $prom_port, Log: $log_dir)"
  ./${BUILD_DIR}/watzup --config=$CONFIG_FILE --rpc_port=$port --web_port=$web_port --prom_port=$prom_port --cluster_id=$CLUSTER_ID --watzup_id=$i --heartbeat_interval=5 --log_dir="$log_dir" &
done

echo "Cluster $CLUSTER_ID up."
echo "Watzmann UI 1: http://localhost:$((8000 + CLUSTER_ID * 10))"
echo "Watzup UI 1:   http://localhost:$((8100 + CLUSTER_ID * 10))"

trap "kill 0" EXIT
wait
