#!/usr/bin/env python3
"""Submits txs three ways, interleaved, and writes one jsonl line per tx:
{path, hash, client_ns, target}.

  explorer   POST <explorer>/api/tx (the explorer forwards to the rpc)
  rpc        POST <rpc>/tx
  udp_self   mcp-tx send --node <validator i> --sender-id i
  udp_other  mcp-tx send --node <validator i> --sender-id (i+1) mod n

The http bodies carry sent_at_ns = the client clock just before the request;
mcp-tx stamps its own sent_at_ns just before the datagram.
"""

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.request


def post(url, body):
    req = urllib.request.Request(
        url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=5) as r:
        return json.load(r)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rpc", required=True)
    ap.add_argument("--explorer", required=True)
    ap.add_argument("--mcp-tx", required=True)
    ap.add_argument("--node", action="append", default=[], help="udp address of validator i, in id order")
    ap.add_argument("--http-count", type=int, default=20, help="txs per http path")
    ap.add_argument("--udp-count", type=int, default=6, help="txs per validator, half self, half other id")
    ap.add_argument("--interval-ms", type=int, default=37)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    n = len(args.node)
    sender = "0x" + os.urandom(20).hex()
    nonce = time.time_ns() // 1000
    plan = []
    for k in range(args.http_count):
        plan += [("explorer", None), ("rpc", None)]
    for k in range(args.udp_count):
        for i in range(n):
            plan.append(("udp_self" if k % 2 == 0 or n == 1 else "udp_other", i))
    # spread each path evenly over the whole window
    totals, seen, keyed = {}, {}, []
    for path, _ in plan:
        totals[path] = totals.get(path, 0) + 1
    for path, target in plan:
        k = seen.get(path, 0)
        seen[path] = k + 1
        keyed.append(((k + 0.5) / totals[path], path, target))
    plan = [(path, target) for _, path, target in sorted(keyed, key=lambda x: x[0])]

    errors = 0
    with open(args.out, "w") as out:
        for path, target in plan:
            nonce += 1
            payload = f"pq-e2e {path} {target} {nonce}"
            client_ns = time.time_ns()
            try:
                if path in ("explorer", "rpc"):
                    url = f"{args.explorer}/api/tx" if path == "explorer" else f"{args.rpc}/tx"
                    view = post(url, {"sender": sender, "nonce": nonce, "payload_utf8": payload, "sent_at_ns": client_ns})
                    # SubmitView flattens the TxView
                    tx_hash = view["tx_hash"]
                    target = f"leader {view.get('leader')} slot {view.get('target_slot')} lane {view.get('target_lane')}"
                else:
                    sender_id = target if path == "udp_self" else (target + 1) % n
                    result = subprocess.run(
                        [args.mcp_tx, "send", "--node", args.node[target], "--sender-id", str(sender_id),
                         "--sender", sender, "--nonce", str(nonce), "--payload", payload],
                        check=True, capture_output=True, text=True,
                    )
                    tx_hash = json.loads(result.stdout.splitlines()[-1])["tx_hash"]
                    target = f"node {target} as {sender_id}"
            except Exception as e:  # recorded, the check counts it as not landed
                errors += 1
                print(f"submit {path} {target}: {e}", file=sys.stderr)
                continue
            out.write(json.dumps({"path": path, "hash": tx_hash, "client_ns": client_ns, "target": target}) + "\n")
            time.sleep(args.interval_ms / 1000)
    print(f"submitted {len(plan) - errors} of {len(plan)} txs", file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
