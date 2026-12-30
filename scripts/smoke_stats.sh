#!/usr/bin/env bash
# Cross-process StatsService smoke test; verifies the documented answer for
# [2, 4, 6, 8] and prints the server-observed request ID.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD="${MINIRPC_BUILD_DIR:-$ROOT/build}"
PORT="${MINIRPC_STATS_PORT:-51052}"
LOG="$ROOT/.tmp/smoke-stats-server.log"
mkdir -p "$ROOT/.tmp"
: > "$LOG"

"$BUILD/minirpc_stats_server" --port "$PORT" --log-requests > "$LOG" 2>&1 &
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
  echo "SERVER_NOT_READY"
  cat "$LOG"
  exit 2
fi

"$BUILD/minirpc_stats_client" --port "$PORT" --values "2,4,6,8" --timeout-ms 1500
echo "--- server log ---"
cat "$LOG"
