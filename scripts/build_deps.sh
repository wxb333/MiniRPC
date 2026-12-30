#!/usr/bin/env bash
# Build the pinned, project-local C++ dependencies. Run inside the Linux workspace.
# Nothing is installed outside .deps/install (or .deps/build).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEPS="$ROOT/.deps"
SRC="$DEPS/src"
BUILD="$DEPS/build"
PREFIX="$DEPS/install"
JOBS="${MINIRPC_JOBS:-$(nproc)}"
export TMPDIR="$DEPS/tmp"
mkdir -p "$BUILD" "$PREFIX" "$TMPDIR"

what="${1:-all}"

build_gtest() {
  if [ -f "$PREFIX/lib/libgtest.a" ]; then
    echo "[deps] gtest already installed"; return
  fi
  echo "[deps] configuring GoogleTest 1.12.1"
  cmake -S "$SRC/googletest" -B "$BUILD/googletest" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_STANDARD=17 \
    -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
    -DCMAKE_INSTALL_PREFIX="$PREFIX" \
    -DBUILD_GMOCK=OFF -DINSTALL_GTEST=ON
  cmake --build "$BUILD/googletest" --target install -- -j"$JOBS"
}

build_protobuf() {
  if [ -x "$PREFIX/bin/protoc" ] && [ -f "$PREFIX/lib/libprotobuf.a" ]; then
    echo "[deps] protobuf already installed"; return
  fi
  echo "[deps] configuring Protobuf 3.21.12"
  cmake -S "$SRC/protobuf" -B "$BUILD/protobuf" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_STANDARD=17 \
    -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
    -DCMAKE_INSTALL_PREFIX="$PREFIX" \
    -Dprotobuf_BUILD_TESTS=OFF -Dprotobuf_BUILD_EXAMPLES=OFF \
    -Dprotobuf_BUILD_SHARED_LIBS=OFF -Dprotobuf_BUILD_PROTOC_BINARIES=ON \
    -Dprotobuf_WITH_ZLIB=OFF
  cmake --build "$BUILD/protobuf" --target install -- -j"$JOBS"
}

build_muduo() {
  if [ -f "$PREFIX/lib/libmuduo_net.a" ] && [ -f "$PREFIX/lib/libmuduo_base.a" ]; then
    echo "[deps] muduo core already installed"; return
  fi
  if [ ! -f "$DEPS/boost/boost/version.hpp" ]; then
    echo "[deps] Boost headers are missing at $DEPS/boost" >&2
    echo "[deps] run: python3 scripts/fetch_boost.py, then extract boost/ headers there" >&2
    return 1
  fi
  python3 "$ROOT/scripts/patch_muduo.py" "$SRC/muduo"
  echo "[deps] configuring Muduo v1.0.9 (core base/net targets only)"
  cmake -S "$SRC/muduo" -B "$BUILD/muduo" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_BUILD_NO_EXAMPLES=ON \
    -DCMAKE_INSTALL_PREFIX="$PREFIX" \
    -DBoost_INCLUDE_DIR="$DEPS/boost" -DBoost_NO_SYSTEM_PATHS=ON \
    -DBoost_USE_STATIC_LIBS=ON \
    -DProtobuf_INCLUDE_DIR="$PREFIX/include" \
    -DProtobuf_LIBRARY="$PREFIX/lib/libprotobuf.a" \
    -DProtobuf_PROTOC_EXECUTABLE="$PREFIX/bin/protoc"
  cmake --build "$BUILD/muduo" --target muduo_base muduo_net -- -j"$JOBS"
  cp -a "$SRC/muduo/muduo" "$PREFIX/include/"
  cp -f "$BUILD/muduo/lib/libmuduo_base.a" "$PREFIX/lib/"
  cp -f "$BUILD/muduo/lib/libmuduo_net.a" "$PREFIX/lib/"
}

case "$what" in
  gtest) build_gtest ;;
  protobuf) build_protobuf ;;
  muduo) build_muduo ;;
  all) build_gtest; build_protobuf; build_muduo ;;
  *) echo "usage: $0 [all|gtest|protobuf|muduo]" >&2; exit 2 ;;
esac

echo "[deps] done: $what"
