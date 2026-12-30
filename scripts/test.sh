#!/usr/bin/env bash
# Run all CTest targets built by scripts/build.sh.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD="${MINIRPC_BUILD_DIR:-$ROOT/build}"
if [ ! -f "$BUILD/CTestTestfile.cmake" ]; then
  echo "no CTest build found at $BUILD; run scripts/build.sh first" >&2
  exit 2
fi
cd "$BUILD"
exec ctest --output-on-failure -j1 "$@"
