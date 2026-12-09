import json, os, sys

run = sys.argv[1]
blocks = os.path.join(run, "ledger-0", "blocks")
where = {}
for d in sorted(os.listdir(blocks)):
    bd = os.path.join(blocks, d)
    meta_rlp = os.path.join(bd, "meta.rlp")
    if not os.path.exists(meta_rlp):
        continue
    mtime_ns = os.stat(meta_rlp).st_mtime_ns
    for f in os.listdir(bd):
        if f.startswith("lane-") and f.endswith(".json"):
            lane = json.load(open(os.path.join(bd, f)))
            for tx in lane["txs"]:
                where[tx["hash"]] = (lane["slot"], lane["lane"], lane["proposer"], mtime_ns)

stats = {}
for line in open(os.path.join(run, "txs.jsonl")):
    t = json.loads(line)
    if not t["path"].startswith("udp"):
        continue
    target = int(t["target"].split()[1])
    slot, lane, proposer, mtime = where[t["hash"]]
    s = stats.setdefault(t["path"], {"n": 0, "forwarded": 0, "disk_max_ms": 0.0})
    s["n"] += 1
    s["forwarded"] += proposer != target
    s["disk_max_ms"] = max(s["disk_max_ms"], (mtime - t["client_ns"]) / 1e6)
print(json.dumps(stats))
