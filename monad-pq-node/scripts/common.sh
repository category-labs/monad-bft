# Shared by single.sh, swarm.sh and e2e.sh: build, free ports, per-node
# configs and process control for PQ validators on loopback. Source it.
#
# Timing (loopback RTT is ~0.1 ms, so delta is a safety margin, not a
# network bound): delta 50 ms and slot_interval 100 ms, as the mcp explorer
# e2e; propose_before_deadline 200 ms (two slots of lead, the mcp demo's
# value: 500 adds ~400 ms per tx); the repeater at 2 delta (the [pq]
# default, well under Coda's 5 delta view timeout). Override with
# PQ_DELTA_MS, PQ_SLOT_MS, PQ_LEAD_MS, PQ_REPEAT_MS, PQ_ROTATION_SLACK
# (0 leaves one lane always vacant: e2e.sh's all-lanes wait then times out
# at N >= 5).
#
# The slots run on a fixed schedule: slot s has the deadline genesis_deadline
# + s * slot_interval and opens a lead before it. The [pq] defaults follow
# delta and the seal lead: clock skew 2 delta (100 ms), open lead
# max(delta, propose_before_deadline + clock skew) (300 ms), gate width B
# the bound that never holds a slot back after a fault (19 slots at N = 4),
# book window max(2 B, 1024). Set PQ_SKEW_MS ([pq].clock_skew_ms),
# PQ_OPEN_LEAD_MS ([pq].lead_ms), PQ_GATE_WIDTH ([pq].concurrency) or
# PQ_BOOK_WINDOW ([pq].book_window) to override them; a node refuses a
# config whose B * slot_interval is below the open lead + delta, whose book
# window is below 2 B, or whose open lead is below the seal lead. Run dirs default to $TMPDIR (/tmp is tmpfs here, so fsync is
# free); pass --dir on a disk to measure with real fsyncs.

scripts_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd "$scripts_dir/../.." && pwd)

delta_ms=${PQ_DELTA_MS:-50}
slot_ms=${PQ_SLOT_MS:-100}
lead_ms=${PQ_LEAD_MS:-200}
repeat_ms=${PQ_REPEAT_MS:-$((2 * delta_ms))}
num_lanes=${PQ_LANES:-5}
rotation_slack=${PQ_ROTATION_SLACK:-}

log() { printf '[pq %s] %s\n' "$(date +%T)" "$*" >&2; }
die() {
    log "error: $*"
    exit 1
}

# builds the validator (and with "all" the rpc, explorer and mcp-tx)
build_bins() {
    local what=${1:-validator} out="$run_dir/build.log"
    local crates=(-p monad-pq-node)
    [[ $what == all ]] && crates+=(-p monad-mcp-rpc -p monad-mcp-explorer)
    log "building ${crates[*]}"
    (cd "$repo" && cargo build "${crates[@]}" --bins > "$out" 2>&1) || {
        tail -n 40 "$out" >&2
        die "build failed, see $out"
    }
}

target_bin() {
    local target=${CARGO_TARGET_DIR:-$(cd "$repo" && cargo metadata --format-version 1 --no-deps | jq -r .target_directory)}
    echo "$target/debug"
}

in_use() { ss -Hltun "sport = :$1" | grep -q .; }
taken=()
free_port() {
    local p
    while :; do
        p=$((20000 + RANDOM % 40000))
        [[ " ${taken[*]} " == *" $p "* ]] && continue
        in_use "$p" && continue
        taken+=("$p")
        echo "$p"
        return
    done
}

# write_configs <nodes>: node-<i>.toml in $run_dir, one genesis for all
write_configs() {
    local nodes=$1 i v
    udp_ports=()
    tx_ports=()
    for ((i = 0; i < nodes; i++)); do
        udp_ports+=("$(free_port)")
        tx_ports+=("$(free_port)")
    done
    local genesis_delay_ms=${PQ_GENESIS_DELAY_MS:-$((3000 + 500 * (nodes - 1)))}
    genesis=$(($(date +%s%N) / 1000000 + genesis_delay_ms))
    for ((i = 0; i < nodes; i++)); do
        mkdir -p "$run_dir/ledger-$i" "$run_dir/persist-$i"
        {
            cat << EOF
node_id = $i
proposal_key_pair = $i
cadence_key_pair = $i
genesis_deadline = $genesis
EOF
            for ((v = 0; v < nodes; v++)); do
                cat << EOF

[[validators]]
node_id = $v
stake = 1
chorus_pubkey = $v
address = "127.0.0.1:${udp_ports[v]}"
tx_address = "127.0.0.1:${tx_ports[v]}"
EOF
            done
            cat << EOF

[network]
port = ${udp_ports[i]}

[cadence]
delta = $delta_ms
slot_interval = $slot_ms

[proposal]
num_lanes = $num_lanes
propose_before_deadline = $lead_ms
withhold_before_deadline = 0
source = "mempool"

[ledger]
dir = "$run_dir/ledger-$i"
EOF
            if [[ -n $rotation_slack ]]; then
                printf '\n[leader_election]\nrotation_slack = %s\n' "$rotation_slack"
            fi
            cat << EOF

[pq]
repeater_interval_ms = $repeat_ms
persist_dir = "$run_dir/persist-$i"
EOF
            [[ -n ${PQ_SKEW_MS:-} ]] && echo "clock_skew_ms = $PQ_SKEW_MS"
            [[ -n ${PQ_OPEN_LEAD_MS:-} ]] && echo "lead_ms = $PQ_OPEN_LEAD_MS"
            [[ -n ${PQ_GATE_WIDTH:-} ]] && echo "concurrency = $PQ_GATE_WIDTH"
            [[ -n ${PQ_BOOK_WINDOW:-} ]] && echo "book_window = $PQ_BOOK_WINDOW"
            true
        } > "$run_dir/node-$i.toml"
    done
    log "genesis in ${genesis_delay_ms} ms, $nodes node(s), configs in $run_dir"
}

# name -> pid, for services started with start
declare -A pid_of=()
start() {
    local name=$1
    shift
    "$@" >> "$run_dir/$name.log" 2>&1 &
    pid_of[$name]=$!
}

start_node() {
    start "node-$1" "$bin/monad-pq-node" "$run_dir/node-$1.toml"
}

stop_all() {
    local name pid
    for name in "${!pid_of[@]}"; do kill -TERM "${pid_of[$name]}" 2> /dev/null || true; done
    for name in "${!pid_of[@]}"; do
        pid=${pid_of[$name]}
        for _ in $(seq 50); do kill -0 "$pid" 2> /dev/null || break; sleep 0.1; done
        kill -KILL "$pid" 2> /dev/null || true
        wait "$pid" 2> /dev/null || true
    done
    pid_of=()
}

alive() {
    local name
    for name in "${!pid_of[@]}"; do
        kill -0 "${pid_of[$name]}" 2> /dev/null || die "$name exited early, see $run_dir/$name.log"
    done
}

# wait_for <secs> <what> <command...>
wait_for() {
    local secs=$1 what=$2
    shift 2
    local until=$((SECONDS + secs))
    until "$@" > /dev/null 2>&1; do
        alive
        ((SECONDS < until)) || die "timed out after ${secs}s waiting for $what"
        sleep 0.1
    done
}

plain_log() { sed -E 's/\x1b\[[0-9;]*m//g' "$run_dir/$1.log"; }

# udp has no handshake: a node is up once it logs its bound socket
wait_bound() {
    local i
    for ((i = 0; i < $1; i++)); do
        wait_for 15 "node $i to bind udp" grep -q "udp bound" "$run_dir/node-$i.log"
    done
}

block_count() { ls "$1/blocks" 2> /dev/null | grep -cE '^[0-9]{12}$' || true; }
finalized_at_least() { (($(block_count "$2") >= $1)); }
