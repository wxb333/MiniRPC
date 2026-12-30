#!/usr/bin/env bash
# Build tests/examples with AddressSanitizer+UndefinedBehaviorSanitizer or
# ThreadSanitizer and run CTest. These are separate build directories.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE="${1:-asan}"
JOBS="${MINIRPC_JOBS:-$(nproc)}"

case "$MODE" in
  asan)
    BUILD_DIR="$ROOT/build-asan"
    FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer -g -O1"
    LINK_FLAGS="-fsanitize=address,undefined"
    ;;
  tsan)
    BUILD_DIR="$ROOT/build-tsan"
    FLAGS="-fsanitize=thread -fno-omit-frame-pointer -g -O1"
    LINK_FLAGS="-fsanitize=thread"
    ;;
  *)
    echo "usage: $0 [asan|tsan]" >&2
    exit 2
    ;;
esac

cmake -S "$ROOT" -B "$BUILD_DIR" \
  -DCMAKE_BUILD_TYPE=Debug \
  -DMINIRPC_BUILD_TESTS=ON -DMINIRPC_BUILD_EXAMPLES=ON \
  -DMINIRPC_BUILD_BENCH=OFF \
  -DCMAKE_CXX_FLAGS="$FLAGS" \
  -DCMAKE_EXE_LINKER_FLAGS="$LINK_FLAGS"
cmake --build "$BUILD_DIR" -j "$JOBS"

cd "$BUILD_DIR"
if [ "$MODE" = "asan" ]; then
  export ASAN_OPTIONS="${ASAN_OPTIONS:-detect_leaks=1:halt_on_error=1}"
  export UBSAN_OPTIONS="${UBSAN_OPTIONS:-print_stacktrace=1:halt_on_error=1}"
else
  export TSAN_OPTIONS="${TSAN_OPTIONS:-halt_on_error=1:report_signal_unsafe=0}"
fi
# On this WSL kernel GCC 9's ASan runtime crashes during startup when the
# kernel's high-entropy ASLR is active. Disable ASLR for this process tree
# only (no sysctl/global change) so the sanitizer runtime can map its shadow.
setarch "$(uname -m)" -R ctest --output-on-failure -j1
