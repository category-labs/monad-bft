#!/usr/bin/env bash
#
# Sourced by swarm.sh and e2e.sh: writes a pq node.toml with the local demo
# values of the design (§8.3). The file is also a monad-mcp-node NodeConfig,
# so the unchanged monad-mcp-rpc reads it.
#
#   write_pq_config <out> <node_id> <genesis_ms> <ledger_dir> <port_0> ... <port_n-1>
#
# Overrides (env): PQ_DELTA_MS (50), PQ_SLOT_MS (100), PQ_PROPOSE_MS (100),
# PQ_WITHHOLD_MS (90), PQ_ROTATION_SLACK (95; 995 for a lone validator), PQ_CONCURRENCY (derived),
# PQ_RETRANSMIT_MS (= delta), PQ_DECODE_GRACE_MS (= delta / 2),
# PQ_SOURCE (mempool), PQ_RELEASE_CHUNKS (vote), PQ_EARLY_VOTE (true),
# PQ_RPC_RESEND_MS (500), PQ_SIGNATURE (stub; ml-dsa-44 uses keys derived
# from node ids, for test networks only).

write_pq_config() {
    local out=$1 id=$2 genesis=$3 ledger=$4
    shift 4
    local ports=("$@")
    local delta=${PQ_DELTA_MS:-50}
    # a lone validator cannot cover its lane's 5-slot rotation vacancy: rotate every 1000 slots, not 100
    local slack=${PQ_ROTATION_SLACK:-$((${#ports[@]} == 1 ? 995 : 95))}
    local v
    {
        cat << EOF
node_id = $id
proposal_key_pair = $id
cadence_key_pair = $id
genesis_deadline = $genesis
EOF
        for v in "${!ports[@]}"; do
            cat << EOF

[[validators]]
node_id = $v
stake = 1
chorus_pubkey = $v
address = "127.0.0.1:${ports[v]}"
EOF
        done
        cat << EOF

[network]
port = ${ports[id]}

[cadence]
delta = $delta
slot_interval = ${PQ_SLOT_MS:-100}

[da]
completed_slot_retention = 50

[proposal]
source = "${PQ_SOURCE:-mempool}"
num_lanes = 5
propose_before_deadline = ${PQ_PROPOSE_MS:-100}
withhold_before_deadline = ${PQ_WITHHOLD_MS:-90}

[leader_election]
rotation_slack = $slack

[ledger]
dir = "$ledger"

[quantum]
signature = "${PQ_SIGNATURE:-stub}"
retransmit_interval = ${PQ_RETRANSMIT_MS:-$delta}
decode_grace = ${PQ_DECODE_GRACE_MS:-$((delta / 2))}
release_chunks = "${PQ_RELEASE_CHUNKS:-vote}"
early_vote = ${PQ_EARLY_VOTE:-true}
EOF
        if [ -n "${PQ_CONCURRENCY:-}" ]; then
            printf '\n[quantum.schedule]\nconcurrency = %s\n' "$PQ_CONCURRENCY"
        fi
        if [ "${PQ_SOURCE:-mempool}" = mempool ]; then
            printf '\n[rpc]\nresend_after_ms = %s\nlatency = "latency.toml"\n' "${PQ_RPC_RESEND_MS:-500}"
        fi
    } > "$out"
    # without a matrix the rpc's resends ignore the last leader and keep hitting a dead one
    if [ "${PQ_SOURCE:-mempool}" = mempool ]; then
        write_uniform_latency "$(dirname "$out")/latency.toml" "${#ports[@]}"
    fi
}

write_uniform_latency() {
    local out=$1 n=$2 i j row rows=()
    for ((i = 0; i < n; i++)); do
        row=()
        for ((j = 0; j < n; j++)); do row+=("$( ((i == j)) && echo 0.0 || echo 1.0)"); done
        rows+=("[$(IFS=,; echo "${row[*]}")]")
    done
    printf 'rtt_ms = [%s]\n' "$(IFS=,; echo "${rows[*]}")" > "$out"
}
