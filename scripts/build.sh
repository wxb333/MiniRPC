#!/usr/bin/env bash
# Configure and build MiniRPC. Must run inside Linux (or WSL) with the
# project-local dependencies prepared by scripts/bootstrap_deps.sh.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="${MINIRPC_BUILD_DIR:-$ROOT/build}"
BUILD_TYPE="${MINIRPC_BUILD_TYPE:-Release}"
JOBS="${MINIRPC_JOBS:-$(nproc)}"
BUILD_TESTS="${MINIRPC_BUILD_TESTS:-ON}"
BUILD_EXAMPLES="${MINIRPC_BUILD_EXAMPLES:-ON}"
BUILD_BENCH="${MINIRPC_BUILD_BENCH:-ON}"

CONFIGURE_ARGS=(
  -S "$ROOT" -B "$BUILD_DIR"
  -DCMAKE_BUILD_TYPE="$BUILD_TYPE"
  -DMINIRPC_BUILD_TESTS="$BUILD_TESTS"
  -DMINIRPC_BUILD_EXAMPLES="$BUILD_EXAMPLES"
  -DMINIRPC_BUILD_BENCH="$BUILD_BENCH"
)
if [ -n "${MINIRPC_CXX_FLAGS:-}" ]; then
  CONFIGURE_ARGS+=( "-DCMAKE_CXX_FLAGS=${MINIRPC_CXX_FLAGS}" )
fi
if [ -n "${MINIRPC_LINK_FLAGS:-}" ]; then
  CONFIGURE_ARGS+=( "-DCMAKE_EXE_LINKER_FLAGS=${MINIRPC_LINK_FLAGS}" )
fi

echo "[build] configure $BUILD_DIR ($BUILD_TYPE)"
cmake "${CONFIGURE_ARGS[@]}"
echo "[build] compile with $JOBS jobs"
cmake --build "$BUILD_DIR" -j "$JOBS"
echo "[build] done: $BUILD_DIR"
