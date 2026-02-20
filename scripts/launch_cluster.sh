#!/bin/bash

# This script brings up a sample cluster with 5 watzlet slices, 3 watzmann masters, and 2 watzups.
# Usage: ./launch_cluster.sh <cluster_index> [base_port]
# cluster_index: index of the cluster in the configuration (0, 1, 2)
# base_port: starting port for gRPC (default: 50000 + cluster_index * 1000)

CLUSTER_ID=${1:-0}
BASE_PORT=${2:-$((50000 + CLUSTER_ID * 1000))}
BUILD_DIR="cmake-build-debug"
LOG_BASE="/tmp/watzdb_c${CLUSTER_ID}"

# Generate GlobalConfig textproto
CONFIG_FILE="/tmp/watzdb_global.textproto"
cat > $CONFIG_FILE <<EOF
prefix_len: 3
EOF

for c in {0..2}
do
  BASE_C_PORT=$((50000 + c * 1000))
  cat >> $CONFIG_FILE <<EOF
clusters {
EOF
  for i in {0..2}
  do
    port=$((BASE_C_PORT + 61 + i))
    echo "  watzmann { rpc { port: $port } web { port: $((8000 + c * 10 + i)) } hostname: \"localhost\" raft { raft_endpoint: \"localhost:$((6100 + c * 10 + i))\" log_mode: DISK log_path: \"${LOG_BASE}_c${c}/watzmann_${i}/raft.bin\" } }" >> $CONFIG_FILE
  done

  for i in {0..4}
  do
    echo "  shards {" >> $CONFIG_FILE
    for j in {0..2}
    do
      role="REPLICA"
      if [ $j -eq 2 ]; then role="WITNESS"; fi
      echo "    watzlet { rpc { port: $((BASE_C_PORT + 11 + i*3 + j)) } web { port: $((8200 + c * 50 + i*3 + j)) } db_path: \"${LOG_BASE}_c${c}/shard_${i}/watzlet_${j}\" role: $role hostname: \"localhost\" raft { raft_endpoint: \"localhost:$((6000 + c * 50 + i*3 + j))\" log_mode: DISK log_path: \"${LOG_BASE}_c${c}/watzlet_${i}_${j}/raft.bin\" } heartbeat_interval_sec: 5 }" >> $CONFIG_FILE
    done
    echo "  }" >> $CONFIG_FILE
  done

  for i in {0..1}
  do
    echo "  watzup { rpc { port: $((BASE_C_PORT + 31 + i)) } web { port: $((8100 + c * 10 + i)) } hostname: \"localhost\" heartbeat_interval_sec: 5 }" >> $CONFIG_FILE
  done

  cat >> $CONFIG_FILE <<EOF
}
EOF
done

echo "Starting Cluster $CLUSTER_ID with config $CONFIG_FILE..."

# Port mapping for selected cluster:
BASE_C_PORT=$((50000 + CLUSTER_ID * 1000))

# Start 3 Watzmanns
for i in {0..2}
do
  port=$((BASE_C_PORT + 61 + i))
  log_dir="${LOG_BASE}_c${CLUSTER_ID}/watzmann_$i"
  mkdir -p "$log_dir"
  echo "Watzmann $i (gRPC: $port, Log: $log_dir)"
  ./${BUILD_DIR}/watzmann --config=$CONFIG_FILE --cluster_id=$CLUSTER_ID --server_id=$i --log_dir="$log_dir" &
  sleep 2
done

sleep 10

echo "Starting 5 shards with 3 Watzlets each for Cluster $CLUSTER_ID..."
for i in {0..4}
do
  for j in {0..2}
  do
    port=$((BASE_C_PORT + 11 + i*3 + j))
    log_dir="${LOG_BASE}_c${CLUSTER_ID}/watzlet_${i}_${j}"
    mkdir -p "$log_dir"
    echo "  Shard $i Watzlet $j (gRPC: $port, Log: $log_dir)"
    ./${BUILD_DIR}/watzlet --config=$CONFIG_FILE --cluster_id=$CLUSTER_ID --shard_id=$i --watzlet_index=$j --log_dir="$log_dir" &
    sleep 1
  done
done

# Start 2 Watzup proxies for Cluster $CLUSTER_ID
for i in {0..1}
do
  port=$((BASE_C_PORT + 31 + i))
  log_dir="${LOG_BASE}_c${CLUSTER_ID}/watzup_$i"
  mkdir -p "$log_dir"
  echo "  Watzup $i (gRPC: $port, Log: $log_dir)"
  ./${BUILD_DIR}/watzup --config=$CONFIG_FILE --cluster_id=$CLUSTER_ID --watzup_id=$i --log_dir="$log_dir" &
done

echo "Cluster $CLUSTER_ID up."
echo "Watzmann UI 1: http://localhost:$((8000 + CLUSTER_ID * 10))"
echo "Watzup UI 1:   http://localhost:$((8100 + CLUSTER_ID * 10))"
echo "Metrics 1:     http://localhost:$((8000 + CLUSTER_ID * 10))/metrics"

# Kill all background jobs on exit
cleanup() {
  echo "Shutting down cluster $CLUSTER_ID..."
  # Kill all background jobs belonging to this shell
  # We use SIGTERM first, then wait a bit and SIGKILL if needed
  PIDS=$(jobs -p)
  if [ -n "$PIDS" ]; then
    kill $PIDS 2>/dev/null
    # Wait up to 5 seconds for graceful shutdown
    for i in {1..50}; do
      if ! kill -0 $PIDS 2>/dev/null; then
        break
      fi
      sleep 0.1
    done
    # Force kill any remaining
    kill -9 $PIDS 2>/dev/null
  fi
}

trap cleanup EXIT
wait
