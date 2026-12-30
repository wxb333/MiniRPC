#!/usr/bin/env bash
# First real cross-process smoke test. Safe to run repeatedly; only manages
# the server child process it starts itself.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD="${MINIRPC_BUILD_DIR:-$ROOT/build}"
PORT="${MINIRPC_SMOKE_PORT:-51051}"
LOG="$ROOT/.tmp/smoke-echo-server.log"
mkdir -p "$ROOT/.tmp"
: > "$LOG"

"$BUILD/minirpc_echo_server" --port "$PORT" --log-requests > "$LOG" 2>&1 &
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

"$BUILD/minirpc_echo_client" --port "$PORT" --message "hello-minirpc" --timeout-ms 1500
echo "--- server log ---"
cat "$LOG"
