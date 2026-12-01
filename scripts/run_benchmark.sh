#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
ROOT_DIR=$(cd -- "$SCRIPT_DIR/.." && pwd)
RAFTKV_ROOT=${RAFTKV_ROOT:-"$ROOT_DIR/../KV-store"}
RAFTPD_ROOT=${RAFTPD_ROOT:-"$ROOT_DIR/../RaftPD"}
PROXY_BUILD_DIR=${PROXY_BUILD_DIR:-"$ROOT_DIR/build"}
KV_BUILD_DIR=${KV_BUILD_DIR:-"$RAFTKV_ROOT/build"}
PD_BUILD_DIR=${PD_BUILD_DIR:-"$RAFTPD_ROOT/build"}

PROXY_BIN=${PROXY_BIN:-"$PROXY_BUILD_DIR/raftproxy"}
FULL_CLUSTER_TEST_BIN=${FULL_CLUSTER_TEST_BIN:-"$PROXY_BUILD_DIR/full_cluster_txn_test"}
KV_SERVER_BIN=${KV_SERVER_BIN:-"$KV_BUILD_DIR/raftkv_server"}
KV_CLI_BIN=${KV_CLI_BIN:-"$KV_BUILD_DIR/raftkv_cli"}
PD_SERVER_BIN=${PD_SERVER_BIN:-"$PD_BUILD_DIR/raftpd_server"}
AGENT_BIN=${AGENT_BIN:-"$PD_BUILD_DIR/pd_kv_agent"}
REDIS_CLI_BIN=${REDIS_CLI_BIN:-redis-cli}
REDIS_BENCHMARK_BIN=${REDIS_BENCHMARK_BIN:-redis-benchmark}

PD_PORT_BASE=${PD_PORT_BASE:-19001}
KV_PORT_BASE=${KV_PORT_BASE:-20001}
PROXY_PORT=${PROXY_PORT:-16379}
WAIT_TIMEOUT_SECONDS=${WAIT_TIMEOUT_SECONDS:-45}
BENCHMARK_REQUESTS=${BENCHMARK_REQUESTS:-100000}
BENCHMARK_CLIENTS=${BENCHMARK_CLIENTS:-100}
BENCHMARK_PIPELINE=${BENCHMARK_PIPELINE:-16}
BENCHMARK_FAULT_DELAY_SECONDS=${BENCHMARK_FAULT_DELAY_SECONDS:-1}
TXN_WORKERS=${TXN_WORKERS:-4}
POST_FAULT_TRANSACTIONS=${POST_FAULT_TRANSACTIONS:-4}
AUTO_BUILD=${AUTO_BUILD:-1}

while (($# > 0)); do
  case "$1" in
    --proxy-bin)
      PROXY_BIN=$2
      shift 2
      ;;
    --test-bin)
      FULL_CLUSTER_TEST_BIN=$2
      shift 2
      ;;
    --build-dir)
      PROXY_BUILD_DIR=$2
      shift 2
      ;;
    --kv-build-dir)
      KV_BUILD_DIR=$2
      shift 2
      ;;
    --pd-build-dir)
      PD_BUILD_DIR=$2
      shift 2
      ;;
    --no-build)
      AUTO_BUILD=0
      shift
      ;;
    --help|-h)
      sed -n '2,80p' "$0"
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [[ "$AUTO_BUILD" == "1" ]]; then
  if [[ ! -f "$KV_BUILD_DIR/CMakeCache.txt" ]]; then
    cmake -S "$RAFTKV_ROOT" -B "$KV_BUILD_DIR" -G Ninja
  fi
  if [[ ! -f "$PD_BUILD_DIR/CMakeCache.txt" ]]; then
    cmake -S "$RAFTPD_ROOT" -B "$PD_BUILD_DIR" -G Ninja
  fi
  if [[ ! -f "$PROXY_BUILD_DIR/CMakeCache.txt" ]]; then
    cmake -S "$ROOT_DIR" -B "$PROXY_BUILD_DIR" -G Ninja
  fi
  cmake --build "$KV_BUILD_DIR" \
    --target raftkv_server raftkv_cli >/dev/null
  cmake --build "$PD_BUILD_DIR" \
    --target raftpd_server pd_kv_agent >/dev/null
  cmake --build "$PROXY_BUILD_DIR" \
    --target raftproxy full_cluster_txn_test >/dev/null
fi

for binary in \
  "$PROXY_BIN" "$FULL_CLUSTER_TEST_BIN" "$KV_SERVER_BIN" \
  "$KV_CLI_BIN" "$PD_SERVER_BIN" "$AGENT_BIN"; do
  if [[ ! -x "$binary" ]]; then
    echo "binary is not executable: $binary" >&2
    exit 2
  fi
done
if ! command -v "$REDIS_CLI_BIN" >/dev/null 2>&1 ||
   ! command -v "$REDIS_BENCHMARK_BIN" >/dev/null 2>&1; then
  echo "redis-cli and redis-benchmark are required" >&2
  exit 2
fi

if [[ -n "${RUN_DIR:-}" ]]; then
  if [[ -d "$RUN_DIR" &&
        -n "$(find "$RUN_DIR" -mindepth 1 -maxdepth 1 -print -quit)" ]]; then
    echo "RUN_DIR must be empty: $RUN_DIR" >&2
    exit 2
  fi
  mkdir -p "$RUN_DIR"
else
  mkdir -p "$PROXY_BUILD_DIR"
  RUN_DIR=$(mktemp -d "$PROXY_BUILD_DIR/raftproxy-f6.2.XXXXXX")
fi

PD_DATA_DIR="$RUN_DIR/pd-data"
KV_DATA_DIR="$RUN_DIR/kv-data"
LOG_DIR="$RUN_DIR/logs"
WORK_DIR="$RUN_DIR/work"
PID_DIR="$RUN_DIR/pids"
mkdir -p "$PD_DATA_DIR" "$KV_DATA_DIR" \
  "$LOG_DIR" "$WORK_DIR" "$PID_DIR"

declare -A PD_PIDS=()
declare -A KV_PIDS=()
AGENT_PID=""
PROXY_PID=""
TEST_PID=""
BENCH_PID=""
CLEANED=0

timestamp() {
  date -u +"%Y-%m-%dT%H:%M:%SZ"
}

log() {
  echo "[$(timestamp)] $*"
}

die() {
  echo "[$(timestamp)] ERROR: $*" >&2
  echo "run directory: $RUN_DIR" >&2
  exit 1
}

port_is_used() {
  local port=$1
  (echo >"/dev/tcp/127.0.0.1/$port") >/dev/null 2>&1
}

pd_port() {
  echo $((PD_PORT_BASE + $1 - 1))
}

kv_port() {
  echo $((KV_PORT_BASE + $1 - 1))
}

pd_endpoint() {
  echo "127.0.0.1:$(pd_port "$1")"
}

kv_endpoint() {
  echo "127.0.0.1:$(kv_port "$1")"
}

owned_process() {
  local pid=$1
  local marker=$2
  [[ -n "$pid" && -r "/proc/$pid/cmdline" ]] || return 1
  tr '\0' '\n' <"/proc/$pid/cmdline" |
    grep -Fq -- "$marker"
}

stop_pid() {
  local pid=$1
  local marker=$2
  if owned_process "$pid" "$marker"; then
    kill -TERM "$pid" 2>/dev/null || true
  fi
}

cleanup() {
  if (( CLEANED )); then
    return
  fi
  CLEANED=1
  stop_pid "$TEST_PID" "$FULL_CLUSTER_TEST_BIN"
  stop_pid "$BENCH_PID" "$REDIS_BENCHMARK_BIN"
  stop_pid "$PROXY_PID" "raftproxy"
  stop_pid "$AGENT_PID" "$AGENT_BIN"
  local node_id
  for node_id in 1 2 3; do
    stop_pid "${KV_PIDS[$node_id]:-}" \
      "--data-dir=$KV_DATA_DIR/node$node_id"
  done
  for node_id in 1 2 3; do
    stop_pid "${PD_PIDS[$node_id]:-}" \
      "--data-dir=$PD_DATA_DIR/node$node_id"
  done
}
trap cleanup EXIT INT TERM

for node_id in 1 2 3; do
  if port_is_used "$(pd_port "$node_id")"; then
    die "PD port $(pd_port "$node_id") is already in use"
  fi
  if port_is_used "$(kv_port "$node_id")"; then
    die "KV port $(kv_port "$node_id") is already in use"
  fi
done
if port_is_used "$PROXY_PORT"; then
  die "Proxy port $PROXY_PORT is already in use"
fi

PD_PEERS=""
PD_ENDPOINTS=""
for node_id in 1 2 3; do
  [[ -z "$PD_PEERS" ]] || PD_PEERS+=","
  PD_PEERS+="$node_id@$(pd_endpoint "$node_id")"
  [[ -z "$PD_ENDPOINTS" ]] || PD_ENDPOINTS+=","
  PD_ENDPOINTS+="$(pd_endpoint "$node_id")"
done
KV_PEERS=""
for node_id in 1 2 3; do
  [[ -z "$KV_PEERS" ]] || KV_PEERS+=","
  KV_PEERS+="$node_id@$(kv_endpoint "$node_id")"
done

start_pd() {
  local node_id=$1
  local data_dir="$PD_DATA_DIR/node$node_id"
  mkdir -p "$data_dir"
  "$PD_SERVER_BIN" \
    --node-id="$node_id" \
    --listen="$(pd_endpoint "$node_id")" \
    --peers="$PD_PEERS" \
    --data-dir="$data_dir" \
    --max-replicas=3 \
    --schedule-interval-ms=100 \
    --store-heartbeat-timeout-ms=1500 \
    --max-pending-operators=64 \
    --tso-lease-window-ms=3000 \
    --balance-tolerance=1 \
    --max-region-size-bytes=1073741824 \
    --max-region-write-qps=0 \
    >"$LOG_DIR/pd-$node_id.log" 2>&1 &
  PD_PIDS[$node_id]=$!
  echo "${PD_PIDS[$node_id]}" >"$PID_DIR/pd-$node_id.pid"
}

start_kv() {
  local node_id=$1
  local data_dir="$KV_DATA_DIR/node$node_id"
  mkdir -p "$data_dir"
  "$KV_SERVER_BIN" \
    --id="$node_id" \
    --addr="$(kv_endpoint "$node_id")" \
    --listen-ip=127.0.0.1 \
    --peers="$KV_PEERS" \
    --voters=1,2,3 \
    --data-dir="$data_dir" \
    --rpc-io-threads=2 \
    >"$LOG_DIR/kv-$node_id.log" 2>&1 &
  KV_PIDS[$node_id]=$!
  echo "${KV_PIDS[$node_id]}" >"$PID_DIR/kv-$node_id.pid"
}

kv_status_line() {
  local endpoint=$1
  local output_file=$2
  printf 'status\n' >"$WORK_DIR/status.cmd"
  "$KV_CLI_BIN" \
    --endpoints="$endpoint" \
    --commands="$WORK_DIR/status.cmd" \
    --timeout-ms=500 \
    --max-retries=1 >"$output_file" 2>&1
}

find_kv_leaders() {
  local output_file=$1
  : >"$output_file"
  local node_id
  for node_id in 1 2 3; do
    [[ -n "${KV_PIDS[$node_id]:-}" ]] || continue
    local node_output="$WORK_DIR/kv-$node_id.leader"
    if kv_status_line "$(kv_endpoint "$node_id")" "$node_output"; then
      if grep -Fq "role=leader" "$node_output"; then
        echo "$node_id" >>"$output_file"
      fi
    fi
  done
}

wait_for_kv_cluster() {
  local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    find_kv_leaders "$WORK_DIR/leaders"
    if [[ "$(wc -l <"$WORK_DIR/leaders")" == "1" ]]; then
      return 0
    fi
    sleep 0.2
  done
  return 1
}

wait_for_new_kv_leader() {
  local old_leader=$1
  local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    find_kv_leaders "$WORK_DIR/leaders"
    if [[ "$(wc -l <"$WORK_DIR/leaders")" == "1" ]]; then
      local new_leader
      new_leader=$(head -n 1 "$WORK_DIR/leaders")
      if [[ "$new_leader" != "$old_leader" ]]; then
        echo "$new_leader"
        return 0
      fi
    fi
    sleep 0.2
  done
  return 1
}

wait_for_file() {
  local path=$1
  local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    [[ -f "$path" ]] && return 0
    sleep 0.05
  done
  return 1
}

proxy_command() {
  "$REDIS_CLI_BIN" \
    -h 127.0.0.1 -p "$PROXY_PORT" --raw "$@" 2>/dev/null
}

wait_for_proxy() {
  local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
  local key="raftproxy:f6.2:ready"
  while (( SECONDS < deadline )); do
    if [[ "$(proxy_command SET "$key" ready 2>/dev/null || true)" == "OK" ]] &&
       [[ "$(proxy_command GET "$key" 2>/dev/null || true)" == "ready" ]]; then
      return 0
    fi
    sleep 0.2
  done
  return 1
}

wait_for_proxy_after_fault() {
  local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
  local key="raftproxy:f6.2:post-fault"
  while (( SECONDS < deadline )); do
    if [[ "$(proxy_command SET "$key" ok 2>/dev/null || true)" == "OK" ]] &&
       [[ "$(proxy_command GET "$key" 2>/dev/null || true)" == "ok" ]]; then
      return 0
    fi
    sleep 0.2
  done
  return 1
}

log "starting F6.2 cluster in $RUN_DIR"
for node_id in 1 2 3; do
  start_pd "$node_id"
done
for node_id in 1 2 3; do
  start_kv "$node_id"
done
wait_for_kv_cluster || die "RaftKV cluster did not become ready"

"$AGENT_BIN" \
  --pd-endpoints="$PD_ENDPOINTS" \
  --kv-nodes="1@$(kv_endpoint 1),2@$(kv_endpoint 2),3@$(kv_endpoint 3)" \
  --region-id=1 \
  --interval-ms=200 \
  --timeout-ms=1000 \
  --capacity-bytes=1073741824 \
  >"$LOG_DIR/agent.log" 2>&1 &
AGENT_PID=$!
echo "$AGENT_PID" >"$PID_DIR/agent.pid"

"$PROXY_BIN" \
  --pd="$(pd_endpoint 1)" \
  --listen-ip=127.0.0.1 \
  --port="$PROXY_PORT" \
  --rate-capacity=10000000 \
  --rate-refill=10000000 \
  --lock-ttl-ms=3000 \
  >"$LOG_DIR/proxy.log" 2>&1 &
PROXY_PID=$!
echo "$PROXY_PID" >"$PID_DIR/proxy.pid"

wait_for_proxy || die "RaftProxy did not become ready"
log "3-node RaftPD, 3-voter RaftKV, Agent and RaftProxy are ready"

READY_MARKER="$WORK_DIR/fault-ready"
DONE_MARKER="$WORK_DIR/fault-done"
"$FULL_CLUSTER_TEST_BIN" \
  --host=127.0.0.1 \
  --port="$PROXY_PORT" \
  --fault-ready="$READY_MARKER" \
  --fault-done="$DONE_MARKER" \
  --workers="$TXN_WORKERS" \
  --post-fault-transactions="$POST_FAULT_TRANSACTIONS" \
  --timeout-seconds="$WAIT_TIMEOUT_SECONDS" \
  >"$LOG_DIR/full-cluster-transactions.log" 2>&1 &
TEST_PID=$!
echo "$TEST_PID" >"$PID_DIR/full-cluster-transactions.pid"
wait_for_file "$READY_MARKER" ||
  die "transaction workload did not reach the fault barrier"

"$REDIS_BENCHMARK_BIN" \
  -h 127.0.0.1 \
  -p "$PROXY_PORT" \
  -t set,get \
  -P "$BENCHMARK_PIPELINE" \
  -c "$BENCHMARK_CLIENTS" \
  -n "$BENCHMARK_REQUESTS" \
  --csv \
  >"$LOG_DIR/redis-benchmark.log" 2>&1 &
BENCH_PID=$!
echo "$BENCH_PID" >"$PID_DIR/redis-benchmark.pid"
sleep "$BENCHMARK_FAULT_DELAY_SECONDS"
if ! kill -0 "$BENCH_PID" 2>/dev/null; then
  die "redis-benchmark finished before fault injection"
fi

find_kv_leaders "$WORK_DIR/leaders-before-fault"
[[ "$(wc -l <"$WORK_DIR/leaders-before-fault")" == "1" ]] ||
  die "could not identify the RaftKV leader"
FAILED_LEADER=$(head -n 1 "$WORK_DIR/leaders-before-fault")
FAILED_PID=${KV_PIDS[$FAILED_LEADER]:-}
kill -9 "$FAILED_PID"
wait "$FAILED_PID" 2>/dev/null || true
KV_PIDS[$FAILED_LEADER]=""
log "kill -9 RaftKV leader node$FAILED_LEADER pid=$FAILED_PID"

NEW_LEADER=$(wait_for_new_kv_leader "$FAILED_LEADER") ||
  die "RaftKV did not elect a new leader"
log "RaftKV leader failover passed: node$FAILED_LEADER -> node$NEW_LEADER"
touch "$DONE_MARKER"

if wait "$TEST_PID"; then
  TEST_PID=""
else
  die "full cluster transaction test failed"
fi
if wait "$BENCH_PID"; then
  BENCH_PID=""
else
  die "redis-benchmark failed"
fi
wait_for_proxy_after_fault ||
  die "Proxy did not recover after RaftKV leader failover"

BENCHMARK_LINES=$(tr '\r' '\n' <"$LOG_DIR/redis-benchmark.log" |
  grep -E '^"(SET|GET|MSET|MGET)",' || true)
[[ -n "$BENCHMARK_LINES" ]] ||
  die "redis-benchmark did not produce SET/GET QPS and latency"

{
  echo "F6.2 benchmark report"
  echo "failed_kv_leader=node$FAILED_LEADER"
  echo "new_kv_leader=node$NEW_LEADER"
  echo "redis_benchmark=-t set,get -P $BENCHMARK_PIPELINE -c $BENCHMARK_CLIENTS -n $BENCHMARK_REQUESTS"
  echo "$BENCHMARK_LINES"
} | tee "$WORK_DIR/report.txt"

log "F6.2 PASS"
log "transaction log: $LOG_DIR/full-cluster-transactions.log"
log "benchmark log: $LOG_DIR/redis-benchmark.log"
log "run directory: $RUN_DIR"
