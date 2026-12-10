#!/usr/bin/env python3
"""Checks a PQ swarm run dir (stdlib only).

Agreement: every node's ledger holds a contiguous slot sequence, and for
every slot on all nodes the per-lane pids (meta.json) are identical; the
`finalized slot=N block=..` log lines agree across nodes for common slots;
no log has `panicked`.

With --txs (jsonl from submit.py): waits until every tx is in every node's
ledger, checks it landed exactly once per node (and once in the explorer's
index with --explorer), and measures latency = finalized_at_ns (meta.json
of that node) - the tx's sent_at_ns (decoded from lane-<l>.rlp, stamped by
the client), per submission path. Writes <run-dir>/summary.json.
"""

import argparse
import glob
import json
import math
import os
import re
import sys
import time
import urllib.request

ANSI = re.compile(r"\x1b\[[0-9;]*m")
FINALIZED = re.compile(r"\bfinalized\b.*?\bslot=(\d+)\b.*?\bblock=\"?([+-]+)")


# ---------------------------------------------------------------- rlp


def rlp_item(buf, i):
    """(is_list, payload_start, end) of the item at buf[i]."""
    b = buf[i]
    if b < 0x80:
        return False, i, i + 1
    if b < 0xB8:
        return False, i + 1, i + 1 + b - 0x80
    if b < 0xC0:
        n = b - 0xB7
        length = int.from_bytes(buf[i + 1 : i + 1 + n], "big")
        return False, i + 1 + n, i + 1 + n + length
    if b < 0xF8:
        return True, i + 1, i + 1 + b - 0xC0
    n = b - 0xF7
    length = int.from_bytes(buf[i + 1 : i + 1 + n], "big")
    return True, i + 1 + n, i + 1 + n + length


def rlp_list(buf, start, end):
    items, i = [], start
    while i < end:
        is_list, s, e = rlp_item(buf, i)
        items.append((is_list, s, e))
        i = e
    return items


def rlp_uint(buf, s, e):
    return int.from_bytes(buf[s:e], "big")


def decode_sealed_batch(buf):
    """(sealed_at_ns, [stamps per tx]) of rlp[sealed_at_ns, Vec<Tx>]."""
    _, s, e = rlp_item(buf, 0)
    (_, s0, e0), (_, s1, e1) = rlp_list(buf, s, e)
    txs = []
    for _, ts, te in rlp_list(buf, s1, e1):
        f = rlp_list(buf, ts, te)
        txs.append(
            {
                "sent_at_ns": rlp_uint(buf, *f[3][1:]),
                "rpc_received_at_ns": rlp_uint(buf, *f[4][1:]),
                "mempool_admitted_at_ns": rlp_uint(buf, *f[5][1:]),
            }
        )
    return rlp_uint(buf, s0, e0), txs


# ------------------------------------------------------------- ledgers


class Ledger:
    """One node's ledger dir, read incrementally (block dirs are renamed in whole)."""

    def __init__(self, path):
        self.path = path
        self.blocks = {}  # slot -> meta.json + timeline
        self.txs = {}  # hash -> [inclusion]
        # (slot, lane, json txs, rlp txs, meta tx_count) that disagree
        self.mismatches = []

    def refresh(self):
        for d in sorted(glob.glob(os.path.join(self.path, "blocks", "[0-9]" * 12))):
            slot = int(os.path.basename(d))
            if slot in self.blocks:
                continue
            with open(os.path.join(d, "meta.json")) as f:
                meta = json.load(f)
            timeline = {}
            tl = os.path.join(d, "timeline.json")
            if os.path.exists(tl):
                with open(tl) as f:
                    timeline = json.load(f)
            meta["fast_block_at_ns"] = timeline.get("fast_block_at_ns")
            self.blocks[slot] = meta
            for lane in meta["lanes"]:
                if lane["pid"] is None:
                    continue
                n = lane["lane"]
                with open(os.path.join(d, f"lane-{n}.json")) as f:
                    hashes = [tx["hash"] for tx in json.load(f).get("txs", [])]
                with open(os.path.join(d, f"lane-{n}.rlp"), "rb") as f:
                    sealed_at, stamps = decode_sealed_batch(f.read())
                if len(hashes) != len(stamps) or len(hashes) != lane["tx_count"]:
                    self.mismatches.append((slot, n, len(hashes), len(stamps), lane["tx_count"]))
                for pos, (h, st) in enumerate(zip(hashes, stamps)):
                    self.txs.setdefault(h, []).append(
                        dict(st, slot=slot, lane=n, pos=pos, sealed_at_ns=sealed_at)
                    )


def pct(values, p):
    if not values:
        return None
    v = sorted(values)
    # nearest rank
    k = min(len(v) - 1, max(0, math.ceil(p * len(v) / 100) - 1))
    return v[k]


def stats_ms(ns_values):
    ms = [x / 1e6 for x in ns_values]
    return {
        "count": len(ms),
        "p50_ms": round(pct(ms, 50), 1) if ms else None,
        "p95_ms": round(pct(ms, 95), 1) if ms else None,
        "max_ms": round(max(ms), 1) if ms else None,
    }


# ------------------------------------------------------------- checks


def check_agreement(ledgers, failures, max_lag_slots):
    slot_sets = [set(l.blocks) for l in ledgers]
    tip = max((max(s) for s in slot_sets if s), default=None)
    for i, (l, slots) in enumerate(zip(ledgers, slot_sets)):
        if slots and max(slots) < tip - max_lag_slots:
            failures.append(f"node {i}: stalled, last slot {max(slots)} vs tip {tip}")
        if l.mismatches:
            failures.append(f"node {i}: lane json/rlp/meta tx counts differ, e.g. {l.mismatches[:3]}")
    per_node = []
    for i, (l, slots) in enumerate(zip(ledgers, slot_sets)):
        lo, hi = (min(slots), max(slots)) if slots else (None, None)
        gaps = sorted(set(range(lo, hi + 1)) - slots) if slots else []
        per_node.append({"node": i, "blocks": len(slots), "first": lo, "last": hi, "gaps": gaps[:20]})
        if not slots:
            failures.append(f"node {i}: empty ledger")
        elif gaps:
            failures.append(f"node {i}: ledger not contiguous, missing {len(gaps)} slot(s) e.g. {gaps[:5]}")
    common = sorted(set.intersection(*slot_sets)) if slot_sets else []
    mismatched = []
    for slot in common:
        pids = [tuple(lane["pid"] for lane in l.blocks[slot]["lanes"]) for l in ledgers]
        if any(p != pids[0] for p in pids):
            mismatched.append(slot)
    if mismatched:
        failures.append(f"per-lane pids differ across nodes at {len(mismatched)} slot(s), e.g. {mismatched[:5]}")
    paths = {}
    for l in ledgers:
        for m in l.blocks.values():
            paths[m["path"]] = paths.get(m["path"], 0) + 1
    return {
        "nodes": per_node,
        "common_slots": len(common),
        "common_range": [common[0], common[-1]] if common else None,
        "pid_mismatches": mismatched[:50],
        "ledger_paths": paths,
        "agree": not mismatched and all(not n["gaps"] for n in per_node),
    }


def check_logs(run_dir, nodes, failures):
    blocks = []
    for i in range(nodes):
        seen = {}
        with open(os.path.join(run_dir, f"node-{i}.log"), errors="replace") as f:
            for line in f:
                m = FINALIZED.search(ANSI.sub("", line))
                if not m:
                    continue
                slot, shape = int(m.group(1)), m.group(2)
                if seen.get(slot, shape) != shape:
                    failures.append(f"node {i} logged slot {slot} twice with different blocks")
                seen[slot] = shape
        blocks.append(seen)
    common = sorted(set.intersection(*(set(b) for b in blocks))) if blocks else []
    differ = [s for s in common if any(b[s] != blocks[0][s] for b in blocks)]
    if differ:
        failures.append(f"'finalized' log lines differ across nodes at {len(differ)} slot(s), e.g. {differ[:5]}")
    panics = []
    for log in sorted(glob.glob(os.path.join(run_dir, "*.log"))):
        with open(log, errors="replace") as f:
            if "panicked" in f.read():
                panics.append(os.path.basename(log))
    if panics:
        failures.append(f"panicked in {panics}")
    return {
        "logged_slots": [len(b) for b in blocks],
        "common_logged_slots": len(common),
        "log_mismatches": differ[:50],
        "panics": panics,
    }


def http_json(url):
    try:
        with urllib.request.urlopen(url, timeout=5) as r:
            return json.load(r)
    except Exception:
        return None


def check_txs(args, ledgers, failures):
    with open(args.txs) as f:
        sent = [json.loads(line) for line in f if line.strip()]
    hashes = {t["hash"] for t in sent}
    deadline = time.time() + args.wait
    while True:
        for l in ledgers:
            l.refresh()
        missing = [h for h in hashes if any(h not in l.txs for l in ledgers)]
        if not missing or time.time() > deadline:
            break
        time.sleep(0.2)
    explorer_bad = []
    if args.explorer:
        for t in sent:
            view = None
            until = time.time() + 10
            while view is None and time.time() < until:
                view = http_json(f"{args.explorer}/api/tx/{t['hash']}")
                if view is None:
                    time.sleep(0.2)
            if view is None or len(view.get("inclusions", [])) != 1:
                explorer_bad.append(t["hash"])
        if explorer_bad:
            failures.append(f"{len(explorer_bad)} tx(s) not indexed exactly once by the explorer")

    def bound_ms(path):
        if path.startswith("udp") and args.udp_bound_ms is not None:
            return args.udp_bound_ms
        return args.bound_ms

    by_path = {}
    worst = []
    for t in sent:
        row = by_path.setdefault(
            t["path"],
            {"sent": 0, "landed": 0, "lat0": [], "latmax": [], "lat_script": [],
             "admit": [], "seal": [], "seal_to_final": [], "duplicates": 0, "missing": 0},
        )
        row["sent"] += 1
        incl = [l.txs.get(t["hash"], []) for l in ledgers]
        if any(len(x) == 0 for x in incl):
            row["missing"] += 1
            continue
        if any(len(x) != 1 for x in incl):
            row["duplicates"] += 1
        row["landed"] += 1
        lats = []
        for l, x in zip(ledgers, incl):
            fin = l.blocks[x[0]["slot"]]["finalized_at_ns"]
            lats.append(fin - x[0]["sent_at_ns"])
        first = incl[0][0]
        row["lat0"].append(lats[0])
        row["latmax"].append(max(lats))
        row["lat_script"].append(ledgers[0].blocks[first["slot"]]["finalized_at_ns"] - t["client_ns"])
        if first["mempool_admitted_at_ns"]:
            row["admit"].append(first["mempool_admitted_at_ns"] - first["sent_at_ns"])
        row["seal"].append(first["sealed_at_ns"] - first["sent_at_ns"])
        row["seal_to_final"].append(ledgers[0].blocks[first["slot"]]["finalized_at_ns"] - first["sealed_at_ns"])
        worst.append((max(lats), t["hash"], t["path"], t.get("target"), first["slot"], first["lane"]))

    paths = {}
    for name, row in by_path.items():
        paths[name] = {
            "sent": row["sent"],
            "landed": row["landed"],
            "missing": row["missing"],
            "duplicates": row["duplicates"],
            "latency_node0": stats_ms(row["lat0"]),
            "latency_worst_node": stats_ms(row["latmax"]),
            "latency_script_clock_node0": stats_ms(row["lat_script"]),
            "breakdown_node0": {
                "sent_to_admitted": stats_ms(row["admit"]),
                "sent_to_sealed": stats_ms(row["seal"]),
                "sealed_to_finalized": stats_ms(row["seal_to_final"]),
            },
        }
        if row["missing"]:
            failures.append(f"{name}: {row['missing']} of {row['sent']} tx(s) never landed on every node")
        if row["duplicates"]:
            failures.append(f"{name}: {row['duplicates']} tx(s) landed more than once")
        paths[name]["bound_ms"] = bound_ms(name)
        if row["latmax"] and max(row["latmax"]) >= bound_ms(name) * 1_000_000:
            failures.append(f"{name}: max latency {max(row['latmax']) / 1e6:.0f} ms >= {bound_ms(name)} ms")
    worst.sort(reverse=True)
    return {
        "paths": paths,
        "slowest": [
            {"latency_ms": round(w[0] / 1e6, 1), "hash": w[1], "path": w[2], "target": w[3], "slot": w[4], "lane": w[5]}
            for w in worst[:10]
        ],
        "explorer_bad": explorer_bad,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--nodes", type=int, required=True)
    ap.add_argument("--txs")
    ap.add_argument("--explorer")
    ap.add_argument("--wait", type=float, default=10)
    ap.add_argument("--bound-ms", type=int, default=1000)
    # a node whose ledger ends this far below the highest one is stalled
    ap.add_argument("--max-lag-slots", type=int, default=30)
    # a direct udp tx waits for its validator's next lane tenure (F-udp-laneless)
    ap.add_argument("--udp-bound-ms", type=int)
    ap.add_argument("--extra", help="json merged into the summary")
    ap.add_argument("--summary", default="summary.json", help="file name in the run dir")
    args = ap.parse_args()

    ledgers = [Ledger(os.path.join(args.run_dir, f"ledger-{i}")) for i in range(args.nodes)]
    failures = []
    summary = {"nodes": args.nodes}
    if args.extra:
        summary.update(json.loads(args.extra))
    if args.txs:
        summary["txs"] = check_txs(args, ledgers, failures)
    for l in ledgers:
        l.refresh()
    summary["agreement"] = check_agreement(ledgers, failures, args.max_lag_slots)
    summary["logs"] = check_logs(args.run_dir, args.nodes, failures)
    summary["failures"] = failures
    summary["ok"] = not failures
    with open(os.path.join(args.run_dir, args.summary), "w") as f:
        json.dump(summary, f, indent=2)

    a = summary["agreement"]
    print(f"agreement: {a['common_slots']} common slots {a['common_range']}, "
          f"pid mismatches {len(a['pid_mismatches'])}, ledger paths {a['ledger_paths']}")
    for n in a["nodes"]:
        print(f"  node {n['node']}: {n['blocks']} blocks [{n['first']}..{n['last']}] gaps {len(n['gaps'])}")
    lg = summary["logs"]
    print(f"logs: {lg['common_logged_slots']} common 'finalized' slots, "
          f"mismatches {len(lg['log_mismatches'])}, panics {lg['panics']}")
    if "txs" in summary:
        for name, p in summary["txs"]["paths"].items():
            l0, lw = p["latency_node0"], p["latency_worst_node"]
            print(f"  {name:<10} sent {p['sent']:>3} landed {p['landed']:>3} dup {p['duplicates']} | "
                  f"node0 p50 {l0['p50_ms']} p95 {l0['p95_ms']} max {l0['max_ms']} ms | "
                  f"worst-node max {lw['max_ms']} ms")
    for f in failures:
        print(f"FAIL: {f}")
    print("OK" if not failures else "FAILED")
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
