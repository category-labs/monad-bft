#!/usr/bin/env bash
#
# End-to-end check of N PQ validators on loopback with the mcp rpc and
# explorer: submits txs through the explorer (POST /api/tx), the rpc
# (POST /tx) and over udp to every validator (mcp-tx --node, sender id the
# validator's own and another's), then checks (check.py) that every tx is in
# every node's ledger exactly once with latency < 1 s, and cross-node
# agreement. With --restart K, then kill -9s node K, restarts it on its
# persist dir and checks its ledger resumes without a gap.
#
# usage: e2e.sh [-n N] [--restart K] [--http-count C] [--udp-count C] [--dir DIR] [--no-build]
#   -n N          validators (1, 4 or 8; default 4)
#   --restart K   kill -9 and restart node K after the tx check (needs N >= 4)
#   --http-count  txs per http path (default 20); --udp-count: per validator (default 6)
#   --udp-bound-ms  latency bound of the direct udp paths (default 1000, as the
#                 others). With N > num_lanes (5) a validator without a lane
#                 holds a direct tx until its next tenure, up to ~3 s at N=8
#                 (findings.md F-udp-laneless): a node does not forward a tx,
#                 so set the bound for that at N=8.
# Result: <dir>/summary.json (after the restart: summary-restart.json too).
# timing env: see common.sh
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

nodes=4
restart=
http_count=20
udp_count=6
udp_bound=()
run_dir=
build=1
while (($#)); do
    case $1 in
        -n) nodes=$2; shift ;;
        --restart) restart=$2; shift ;;
        --http-count) http_count=$2; shift ;;
        --udp-count) udp_count=$2; shift ;;
        --udp-bound-ms) udp_bound=(--udp-bound-ms "$2"); shift ;;
        --dir) run_dir=$2; shift ;;
        --no-build) build=0 ;;
        *) die "unknown argument $1" ;;
    esac
    shift
done
[[ $nodes =~ ^[1-9][0-9]*$ ]] || die "-n needs a positive count"
[[ -z $restart ]] || ((nodes >= 4 && restart < nodes)) || die "--restart needs N >= 4 and K < N"
run_dir=${run_dir:-$(mktemp -d "${TMPDIR:-/tmp}/pq-e2e.XXXXXX")}
mkdir -p "$run_dir"
run_dir=$(cd "$run_dir" && pwd)

((build)) && build_bins all
bin=$(target_bin)
for b in monad-pq-node monad-mcp-rpc monad-mcp-explorer mcp-tx; do
    [[ -x $bin/$b ]] || die "missing $bin/$b; run without --no-build"
done

finish() {
    local status=$?
    trap - EXIT INT TERM
    stop_all
    log "run dir $run_dir"
    exit "$status"
}
trap finish EXIT
trap 'exit 130' INT TERM

write_configs "$nodes"
export RUST_LOG=${RUST_LOG:-info}
for ((i = 0; i < nodes; i++)); do start_node "$i"; done
wait_bound "$nodes"

rpc_port=$(free_port)
explorer_port=$(free_port)
rpc_url=http://127.0.0.1:$rpc_port
explorer_url=http://127.0.0.1:$explorer_port
# node 0's config: id, validator set, schedule, ledger; it ignores [pq]
start rpc "$bin/monad-mcp-rpc" --http-addr "127.0.0.1:$rpc_port" --node-config "$run_dir/node-0.toml"
start explorer "$bin/monad-mcp-explorer" --ledger-dir "$run_dir/ledger-0" \
    --http-addr "127.0.0.1:$explorer_port" --rpc-url "$rpc_url"
wait_for 15 "rpc health" sh -c "curl -sf '$rpc_url/health' | jq -e '.ok == true'"
wait_for 15 "explorer config" curl -sf "$explorer_url/api/config"
wait_for 30 "the explorer to index 10 blocks" \
    sh -c "curl -sf '$explorer_url/api/stats' | jq -e '.indexing.complete and .totals.blocks >= 10'"
for ((i = 0; i < nodes; i++)); do
    wait_for 30 "node $i to finalize 10 blocks" finalized_at_least 10 "$run_dir/ledger-$i"
done
# past the ramp-up (lane j opens j rotations of 5 + z slots after genesis)
# a recent block of node 0 has a proposer on every lane it can fill
lanes=$((nodes < num_lanes ? nodes : num_lanes))
lanes_occupied() {
    local b
    for b in $(ls "$run_dir/ledger-0/blocks" | grep -E '^[0-9]{12}$' | tail -n 20); do
        jq -e "[.lanes[].proposer | select(. != null)] | length >= $lanes" \
            "$run_dir/ledger-0/blocks/$b/meta.json" && return 0
    done
    return 1
}
ramp_s=$(((lanes - 1) * (5 + ${rotation_slack:-3}) * slot_ms / 1000))
wait_for $((30 + ramp_s)) "a block with $lanes lanes occupied" lanes_occupied
log "stack up: $nodes node(s), explorer $explorer_url, rpc $rpc_url"

# the submissions span 1.2 proposer cycles (N rotations of 5 + z slots), so
# the rpc routes to every validator and every validator's tenure gap shows
total=$((2 * http_count + udp_count * nodes))
interval_ms=$((nodes * (5 + ${rotation_slack:-3}) * slot_ms * 6 / 5 / total))
((interval_ms >= 37)) || interval_ms=37
node_args=(--interval-ms "$interval_ms")
for ((i = 0; i < nodes; i++)); do node_args+=(--node "127.0.0.1:${tx_ports[i]}"); done
status=0
python3 -I "$scripts_dir/submit.py" --rpc "$rpc_url" --explorer "$explorer_url" \
    --mcp-tx "$bin/mcp-tx" "${node_args[@]}" --http-count "$http_count" --udp-count "$udp_count" \
    --out "$run_dir/txs.jsonl" || { log "FAIL: some submissions were refused"; status=1; }
alive

extra=$(jq -cn --argjson d "$delta_ms" --argjson s "$slot_ms" --argjson l "$lead_ms" \
    --argjson r "$repeat_ms" --argjson k "$num_lanes" \
    '{params: {delta_ms: $d, slot_interval_ms: $s, propose_before_deadline_ms: $l, repeater_first_gap_ms: $r, num_lanes: $k}}')
python3 -I "$scripts_dir/check.py" --run-dir "$run_dir" --nodes "$nodes" --txs "$run_dir/txs.jsonl" \
    --explorer "$explorer_url" --wait 15 --extra "$extra" "${udp_bound[@]}" || status=1

if [[ -n $restart ]]; then
    last_slot() { ls "$run_dir/ledger-$1/blocks" | grep -E '^[0-9]{12}$' | tail -n 1 | sed 's/^0*//;s/^$/0/'; }
    before=$(last_slot "$restart")
    log "kill -9 node $restart at ledger slot $before"
    kill -KILL "${pid_of[node-$restart]}"
    wait "${pid_of[node-$restart]}" 2> /dev/null || true
    unset "pid_of[node-$restart]"
    sleep "${PQ_DOWN_SECS:-3}"
    target=$(($(last_slot 0) + 20))
    log "restarting node $restart; waiting for its ledger to reach slot $target"
    start_node "$restart"
    resumed() { (($(last_slot "$restart") >= target)); }
    if wait_for_restart=$( (wait_for 30 "node $restart to resume its ledger" resumed) 2>&1); then
        log "node $restart resumed: ledger at slot $(last_slot "$restart")"
        restart_ok=true
    else
        log "$wait_for_restart"
        restart_ok=false
        status=1
    fi
    extra=$(jq -c --argjson k "$restart" --argjson b "$before" --argjson t "$target" --argjson ok "$restart_ok" \
        '. + {restart: {node: $k, ledger_slot_before_kill: $b, target_slot: $t, resumed: $ok}}' <<< "$extra")
    python3 -I "$scripts_dir/check.py" --run-dir "$run_dir" --nodes "$nodes" --txs "$run_dir/txs.jsonl" \
        --wait 5 --extra "$extra" --summary summary-restart.json "${udp_bound[@]}" || status=1
fi
exit "$status"
