#!/usr/bin/env bash
# usage: scripts/nightly.sh [libtest args]

set -uo pipefail

crate_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
repo_dir=$(cd "$crate_dir/.." && pwd)
target_dir=${CARGO_TARGET_DIR:-$repo_dir/target}
summary=${PQ_HARNESS_NIGHTLY_SUMMARY:-$target_dir/pq-harness-nightly-summary.txt}
admission_dir=${PQ_HARNESS_ADMISSION_DIR:-${TMPDIR:-/tmp}/pq-harness-$(id -u)}
warnings=$admission_dir/warnings.jsonl
mkdir -p "$target_dir/nightly-logs" "$(dirname "$summary")"
log_dir=$(mktemp -d "$target_dir/nightly-logs/XXXXXX")
log=$log_dir/cross-backend.log
cd "$repo_dir" || exit 1

PQ_CROSS_BACKEND=1 cargo test --profile harness -p monad-pq-harness --all-features \
    --test scenarios -- "$@" >"$log" 2>&1 &
cargo_pid=$!
stat=$(cat "/proc/$cargo_pid/stat")
read -ra fields <<<"${stat##*) }"
run="$cargo_pid@${fields[19]}"
if [ -n "${GITHUB_RUN_ID:-}" ]; then
    run="$GITHUB_RUN_ID-${GITHUB_RUN_ATTEMPT:-}-${GITHUB_JOB:-}"
fi
wait "$cargo_pid"
status=$?

{
    echo "== pq-harness nightly $(date -u +%Y-%m-%dT%H:%M:%SZ) $(git rev-parse --short HEAD); log $log"
    echo "cross-backend: exit $status; $(grep '^test result' "$log" | tail -n 1)"
    grep -E '^---- .* stdout ----$' "$log" | sed -E 's/^---- (.*) stdout ----$/  failed: \1/'
    echo "warnings and fidelity notes:"
    if [ -f "$warnings" ]; then
        grep -F "\"run\":\"$run\"" "$warnings"
    fi
} >>"$summary"
echo "summary appended to $summary"
exit "$status"
