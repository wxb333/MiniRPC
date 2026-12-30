#!/usr/bin/env bash
# One-command automated demonstration. minirpc_demo itself starts and cleans up
# real EchoService child processes and performs all five scenarios over TCP.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD="${MINIRPC_BUILD_DIR:-$ROOT/build}"
if [ ! -x "$BUILD/minirpc_demo" ]; then
  echo "minirpc_demo not found at $BUILD; run scripts/build.sh first" >&2
  exit 2
fi
exec "$BUILD/minirpc_demo" "$@"
