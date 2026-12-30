#!/usr/bin/env python3
"""Download the pinned Boost headers-only source archive into .deps/downloads.

Boost is only needed in the build environment because Muduo v1.0.9 uses
Boost headers. The archive is kept out of version control.
"""
import hashlib
import os
import shutil
import sys
import time
import urllib.request

VERSION = "1.65.1"
URL = "https://archives.boost.io/release/1.65.1/source/boost_1_65_1.tar.bz2"
SIZE = 82594767
# Filled in after the first verified download; never trust an unpinned archive.
SHA256 = "9807a5d16566c57fd74fb522764e0b134a8bbe6b6e8967b83afefd30dcd3be81"


def main() -> int:
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    out_dir = os.path.join(root, ".deps", "downloads")
    os.makedirs(out_dir, exist_ok=True)
    dst = os.path.join(out_dir, "boost_1_65_1.tar.bz2")
    if os.path.isfile(dst) and os.path.getsize(dst) == SIZE:
        print("exists:", dst)
    else:
        part = dst + ".part"
        req = urllib.request.Request(URL, headers={"User-Agent": "MiniRPC-deps/1.0"})
        print("downloading:", URL, flush=True)
        start = time.time()
        with urllib.request.urlopen(req, timeout=90) as response, open(part, "wb") as handle:
            total = int(response.headers.get("Content-Length", "0"))
            done = 0
            next_report = 10 * 1024 * 1024
            while True:
                chunk = response.read(1024 * 1024)
                if not chunk:
                    break
                handle.write(chunk)
                done += len(chunk)
                if done >= next_report:
                    print("  %d/%d MiB (%.1fs)" % (done // (1024 * 1024), total // (1024 * 1024), time.time() - start), flush=True)
                    next_report += 10 * 1024 * 1024
        if os.path.getsize(part) != SIZE:
            print("unexpected size:", os.path.getsize(part), "expected", SIZE, file=sys.stderr)
            return 2
        os.replace(part, dst)
    digest = hashlib.sha256()
    with open(dst, "rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    actual = digest.hexdigest()
    print("sha256:", actual)
    if SHA256 and actual != SHA256:
        print("sha256 mismatch", file=sys.stderr)
        return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
