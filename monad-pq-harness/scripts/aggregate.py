#!/usr/bin/env python3
"""aggregate.py <runs.jsonl>: per concurrency level k, the distribution of
per-run results, and a port-isolation check across concurrent runs."""
import json
import statistics
import sys
from collections import defaultdict


def q(values, p):
    values = sorted(values)
    return values[round((len(values) - 1) * p)] if values else float("nan")


runs = [json.loads(line) for line in open(sys.argv[1])]
by_k = defaultdict(list)
for run in runs:
    by_k[(run.get("tokio_worker_threads"), run["k"])].append(run)

print("workers k  runs fail lat_p50(med) lat_p99(max) coda(max) bot  canary_p99(max) canary_max(max) "
      "mux_lag_p99(max) mux_lag_max(max) mux_kdrop node_kdrop bad_runs(agree|exit|clean-short) cpu_s/run load1_end(max)")
for (workers, k), group in sorted(by_k.items(), key=lambda x: (str(x[0][0]), x[0][1])):
    ok = [r for r in group if "failed" not in r]
    fail = len(group) - len(ok)
    if not ok:
        print(workers, k, len(group), fail)
        continue
    lat50 = [r["finality_latency_ms"]["p50"] for r in ok]
    lat99 = [r["finality_latency_ms"]["p99"] for r in ok]
    fb = [r["coda_rate"] or 0 for r in ok]
    bot = [r["bot_lane_rate"] or 0 for r in ok]
    c99 = [r["child_canary_lag_us"]["p99"] for r in ok]
    cmax = [r["child_canary_lag_us"]["max"] for r in ok]
    m99 = [r["mux"]["release_lag_us"]["p99"] for r in ok if r.get("mux")]
    mmax = [r["mux"]["release_lag_us"]["max"] for r in ok if r.get("mux")]
    mk = sum(r["mux"]["kernel_drops_mux_sockets"] for r in ok if r.get("mux"))
    nk = sum(sum(r["kernel_drops_node_sockets"]) for r in ok)
    viol = sum(
        bool(r["agreement"]["disagreeing_slots"])
        or r["exited_with_error"] > 0
        or (r.get("label") == "clean" and r["agreement"]["slots_finalized_by_all"] < r["slots"])
        for r in ok
    )
    cpu = statistics.mean(sum(r["cpu_seconds"].values()) for r in ok)
    load = max(float(r["load_end"].split()[0]) for r in ok)
    print(f"{workers} {k:>3} {len(group):>4} {fail:>4} {statistics.median(lat50):8.2f} {max(lat99):8.2f} "
          f"{max(fb):8.3f} {statistics.mean(bot):.3f} {max(c99):9.0f} {max(cmax):9.0f} "
          f"{max(m99) if m99 else float('nan'):9.0f} {max(mmax) if mmax else float('nan'):9.0f} {mk} {nk} {viol} {cpu:6.2f} {load:6.2f}")

collisions = 0
rounds = defaultdict(list)
for run in runs:
    if "failed" not in run:
        rounds[(run.get("tokio_worker_threads"), run["k"], run["round"])].append(run)
for key, group in rounds.items():
    seen = {}
    for i, run in enumerate(group):
        leases = run.get("leases", {})
        for port in leases.get("node_ports", []) + [int(a.rsplit(":", 1)[1]) for a in leases.get("wire_addresses", [])]:
            if port in seen and seen[port] != i:
                collisions += 1
            seen[port] = i
failed = sum(1 for r in runs if "failed" in r)
print(f"port isolation: {len(runs)} runs, {failed} failed, {collisions} port collisions between concurrent runs")
