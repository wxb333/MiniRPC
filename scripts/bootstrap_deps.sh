#!/usr/bin/env bash
# Reproducibly fetch/build all pinned dependencies under .deps.
# Run inside the Linux (WSL) workspace. Git and the Boost download need
# outbound network access; use HTTPS_PROXY/HTTP_PROXY if a proxy is required.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEPS="$ROOT/.deps"
mkdir -p "$DEPS/src" "$DEPS/downloads" "$DEPS/install" "$DEPS/tmp"

clone_pinned() {
  local name="$1" url="$2" tag="$3" expected="$4"
  local dir="$DEPS/src/$name"
  if [ ! -d "$dir/.git" ]; then
    echo "[bootstrap] clone $name $tag"
    git clone --depth 1 --branch "$tag" "$url" "$dir"
  fi
  local actual
  actual="$(git -C "$dir" rev-parse HEAD)"
  if [ "$actual" != "$expected" ]; then
    echo "[bootstrap] $name commit mismatch: got $actual expected $expected" >&2
    exit 1
  fi
  echo "[bootstrap] $name commit=$actual"
}

clone_pinned muduo \
  https://github.com/chenshuo/muduo.git v1.0.9 \
  85334ee51e5745e508302c86e70d6a6bebce1069
clone_pinned protobuf \
  https://github.com/protocolbuffers/protobuf.git v3.21.12 \
  f0dc78d7e6e331b8c6bb2d5283e06aa26883ca7c
clone_pinned googletest \
  https://github.com/google/googletest.git release-1.12.1 \
  58d77fa8070e8cec2dc1ed015d66b454c8d78850

python3 "$ROOT/scripts/fetch_boost.py"
if [ ! -f "$DEPS/boost/boost/version.hpp" ]; then
  mkdir -p "$DEPS/boost"
  tar -xjf "$DEPS/downloads/boost_1_65_1.tar.bz2" -C "$DEPS/boost" \
    --strip-components=1 boost_1_65_1/boost boost_1_65_1/LICENSE_1_0.txt
fi

bash "$ROOT/scripts/build_deps.sh" all
echo "[bootstrap] dependencies ready under $DEPS/install"
