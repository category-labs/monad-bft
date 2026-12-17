#!/usr/bin/env bash
# concurrency.sh <runs-at-once> <rounds> <out.jsonl> [pq-spike args...]
# Runs <runs-at-once> pq-spike processes concurrently, <rounds> times, and
# appends each run's summary (one JSON per line, tagged with k and round).
set -euo pipefail
k=$1 rounds=$2 out=$3
shift 3
bin=${PQ_SPIKE:-target/harness/pq-spike}
args=("$@")
[ ${#args[@]} -eq 0 ] && args=(clean)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
for ((r = 0; r < rounds; r++)); do
    pids=()
    for ((i = 0; i < k; i++)); do
        "$bin" "${args[@]}" > "$tmp/$r-$i.json" 2> "$tmp/$r-$i.err" &
        pids+=($!)
    done
    for p in "${pids[@]}"; do wait "$p" || true; done
    for ((i = 0; i < k; i++)); do
        if [ -s "$tmp/$r-$i.json" ]; then
            python3 -c 'import json,sys; s=json.load(open(sys.argv[1])); s["k"]=int(sys.argv[2]); s["round"]=int(sys.argv[3]); print(json.dumps(s))' "$tmp/$r-$i.json" "$k" "$r" >> "$out"
        else
            python3 -c 'import json,sys; print(json.dumps({"k":int(sys.argv[1]),"round":int(sys.argv[2]),"failed":open(sys.argv[3]).read()[-2000:]}))' "$k" "$r" "$tmp/$r-$i.err" >> "$out"
        fi
    done
    sleep "${PQ_SPIKE_COOLDOWN:-5}"
done
