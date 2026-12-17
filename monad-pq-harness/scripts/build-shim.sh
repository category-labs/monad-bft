#!/usr/bin/env bash
# build-shim.sh [out.so]: the LD_PRELOAD write-failure shim for `pq-spike disk`
set -euo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
out=${1:-target/pq-fail-writes.so}
"${CC:-gcc}" -O2 -shared -fPIC -Wall -o "$out" "$here/shim/fail_writes.c" -ldl
echo "$out"
