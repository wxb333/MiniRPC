#!/usr/bin/env bash
# Start a dedicated loopback Echo server and run one benchmark against it.
# Usage: scripts/bench_echo.sh [minirpc_bench options...]
# Example: scripts/bench_echo.sh --connections 1 --concurrency 8 \
#            --requests 5000 --message-bytes 64 --json-out bench/results/c1_q8.json
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD="${MINIRPC_BUILD_DIR:-$ROOT/build}"
PORT="${MINIRPC_BENCH_PORT:-51100}"
WORKERS="${MINIRPC_BENCH_SERVER_WORKERS:-4}"
QUEUE="${MINIRPC_BENCH_SERVER_QUEUE:-16384}"
INFLIGHT="${MINIRPC_BENCH_SERVER_INFLIGHT:-4096}"
LOG="$ROOT/.tmp/bench-echo-server.log"
mkdir -p "$ROOT/.tmp" "$ROOT/bench/results"
: > "$LOG"

"$BUILD/minirpc_echo_server" \
  --port "$PORT" --workers "$WORKERS" --queue "$QUEUE" \
  --max-inflight "$INFLIGHT" > "$LOG" 2>&1 &
pid=$!
cleanup() {
  kill -TERM "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}
trap cleanup EXIT

ready=0
for _ in $(seq 1 100); do
  if grep -q '^READY ' "$LOG"; then ready=1; break; fi
  sleep 0.05
done
if [ "$ready" -ne 1 ]; then
  echo "BENCH_SERVER_NOT_READY"
  cat "$LOG"
  exit 2
fi

"$BUILD/minirpc_bench" --port "$PORT" --server-workers "$WORKERS" "$@"
