#!/usr/bin/env bash
#
# N PQ validators on loopback, one process each, proposing from their
# mempools; runs until ctrl-c or for --secs, then checks cross-node
# agreement over the ledger dirs and logs (check.py).
#
# usage: swarm.sh [-n N] [--secs S] [--dir DIR] [--no-build]
#   -n N       validators (default 4)
#   --secs S   stop after S seconds (default: until ctrl-c)
#   --dir DIR  run dir (default: a new mktemp dir); per node: node-<i>.toml,
#              node-<i>.log, ledger-<i>/, persist-<i>/; summary.json
#   --no-build use the binaries already in the cargo target dir
# timing env: see common.sh
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

nodes=4
secs=
run_dir=
build=1
while (($#)); do
    case $1 in
        -n) nodes=$2; shift ;;
        --secs) secs=$2; shift ;;
        --dir) run_dir=$2; shift ;;
        --no-build) build=0 ;;
        *) die "unknown argument $1" ;;
    esac
    shift
done
[[ $nodes =~ ^[1-9][0-9]*$ ]] || die "-n needs a positive count"
run_dir=${run_dir:-$(mktemp -d "${TMPDIR:-/tmp}/pq-swarm.XXXXXX")}
mkdir -p "$run_dir"
run_dir=$(cd "$run_dir" && pwd)

((build)) && build_bins validator
bin=$(target_bin)
[[ -x $bin/monad-pq-validator ]] || die "missing $bin/monad-pq-validator; run without --no-build"

finish() {
    local status=$?
    trap - EXIT INT TERM
    stop_all
    if ((status == 0 || status == 130)); then
        python3 -I "$scripts_dir/check.py" --run-dir "$run_dir" --nodes "$nodes" || status=1
    fi
    log "run dir $run_dir"
    exit "$status"
}
trap finish EXIT
trap 'exit 130' INT TERM

write_configs "$nodes"
export RUST_LOG=${RUST_LOG:-info}
for ((i = 0; i < nodes; i++)); do start_node "$i"; done
wait_bound "$nodes"
log "running $nodes validator(s), logs in $run_dir${secs:+, for ${secs}s}"
until=$((SECONDS + ${secs:-999999999}))
while ((SECONDS < until)); do
    alive
    sleep 1
done
