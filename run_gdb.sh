#!/bin/bash
cat > gdb_commands.txt <<EOF
catch throw
run --rpc_port=50061 --web_port=8080 --prom_port=9092 --server_id=1 --raft_endpoint="none"
backtrace
info threads
thread apply all backtrace
continue
EOF
gdb -batch -x gdb_commands.txt --args ./cmake-build-debug/watzmann > gdb_output.txt 2>&1 &
WATZMANN_PID=$!
sleep 3
./cmake-build-debug/watzlet --shard_id=0 --server_id=1 --raft_endpoint="none" --watzmann_addr="localhost:50061" --heartbeat_interval=1 &
WATZLET_PID=$!
sleep 10
kill $WATZLET_PID $WATZMANN_PID
wait $WATZMANN_PID $WATZLET_PID 2>/dev/null
cat gdb_output.txt
