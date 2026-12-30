#!/usr/bin/env python3
"""Apply the minimal, reproducible build fixes for Muduo v1.0.9.

The project does not vendor Muduo. These edits are applied only to the
git-ignored checkout under .deps/src/muduo so that the pinned source builds
with the documented Ubuntu 20.04 g++ 9.4 / Boost 1.65.1 toolchain and uses the
standard std::string ABI expected by C++17 callers.
"""
import pathlib
import sys


def patch(path: pathlib.Path, old: str, new: str, marker: str) -> None:
    text = path.read_text(encoding="utf-8")
    if marker in text:
        print("already patched:", path.name)
        return
    if old not in text:
        raise SystemExit("expected text not found in %s: %r" % (path, old))
    path.write_text(text.replace(old, new, 1), encoding="utf-8")
    print("patched:", path.name)


def main() -> int:
    root = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else ".deps/src/muduo")
    root = root.resolve()
    patch(
        root / "CMakeLists.txt",
        " -Werror\n",
        " # Dependency-only: do not turn newer Boost/compiler diagnostics into errors.\n -Wno-error\n",
        "-Wno-error",
    )
    patch(
        root / "CMakeLists.txt",
        " # -DMUDUO_STD_STRING\n",
        " -DMUDUO_STD_STRING\n",
        "\n -DMUDUO_STD_STRING\n",
    )
    patch(
        root / "muduo/net/SocketsOps.cc",
        "#include <sys/socket.h>\n#include <unistd.h>\n",
        "#include <sys/socket.h>\n#include <sys/uio.h>  // readv/writev; glibc no longer includes it transitively\n#include <unistd.h>\n",
        "#include <sys/uio.h>",
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
