#!/usr/bin/env python3
"""Figures of the stall scenarios (S4, S5) that do not depend on the slot numbering.

    stall.py DIR            one column per record of DIR
    stall.py DIR_A DIR_B    records matched by file name, A / B side by side
    stall.py DIR_A DIR_B DIR_C ...   the same with one column per directory

The suite measures latency, on-time and recovery against the natural deadline
D_s = genesis + s * tau. A node whose slot deadlines move after a stall (a window
agreement) and a node that keeps the deadlines and decides the stalled slots empty
(the fixed schedule) cannot be compared by those figures. This script derives, from
the `phases` checkpoints of a record, quantities in virtual time that mean the same
for both: blocks emitted, proposals disseminated and traffic as functions of the time
since the heal.

It needs `sample` checkpoints for the time series (EVAL_SAMPLE_MS, best 100) and
should be run on records taken without EVAL_CATCHUP_STEP_MS: the catch-up probe takes
no sample for the time it ran past, and when it does not finish within its 10 s the
`heal+5s` checkpoint that follows holds the state at heal + 10 s. Without samples only
the named checkpoints are used and the time-series rows are empty.

Definitions (per record; n validators, all correct in S4):
  emitted(t)    ledger_records / n at checkpoint t: the mean number of blocks a
                validator has emitted
  due(t)        slots with D_s <= t
  behind(t)     due(t) - emitted(t), in slots; times tau it is how far the chain is
                behind the natural schedule
  proposals(t)  da-signed-header messages sent / (n - 1): proposals disseminated (a
                proxy for payload entering the chain; a disseminated proposal can
                still lose its lane)
  non-empty(t)  emitted(t) - slots.empty once emitted(t) has passed
                timing.last_empty_slot (exact from then on); before that a lower
                bound, printed with ">="
"""
import json
import sys
from pathlib import Path

OFFSETS_S = [1, 2, 5, 10, 30, 60]
WINDOW = ("window-coda", "window-finalized")
RANGE = ("range-vote", "range-path-vote", "range-finalized")


def load(path):
    with open(path) as f:
        return json.loads(f.readline())


def tot(d):
    return sum(d.values())


def pick(d, kinds):
    return sum(d.get(k, 0) for k in kinds)


class Series:
    """The checkpoints of a record in time order; the last state at or before t."""

    def __init__(self, r):
        self.r = r
        self.n = r["params"]["n"]
        self.tau = r["params"]["tau_ms"]
        ph = [p for p in r["phases"] if p["label"] != "catch-up-step"]
        self.named = {p["label"]: p for p in ph if p["label"] != "sample"}
        self.sampled = any(p["label"] == "sample" for p in ph)
        # a named checkpoint taken after the catch-up probe ran past it is not the
        # state at its time: keep the samples and the fault / heal / end checkpoints
        keep = [p for p in ph if p["label"] in ("sample", "fault", "heal", "end", "boot", "crash")]
        if not self.sampled:
            keep = ph
        self.pts = sorted(keep, key=lambda p: p["at_ms"])
        self.step = None
        ts = [p["at_ms"] for p in self.pts if p["label"] == "sample"]
        if len(ts) > 1:
            self.step = min(b - a for a, b in zip(ts, ts[1:]) if b > a)

    def at(self, t):
        best = None
        for p in self.pts:
            if p["at_ms"] <= t + 1e-6:
                best = p
            else:
                break
        return best

    def exact(self, t):
        p = self.at(t)
        if p is None:
            return None
        gap = self.step if self.step else 0
        return p if t - p["at_ms"] <= gap + 1e-6 and (self.step or abs(t - p["at_ms"]) < 1e-6) else None

    def emitted(self, p):
        return p["ledger_records"] / self.n

    def proposals(self, p):
        return p["sent_messages"].get("da-signed-header", 0) / (self.n - 1)

    def due(self, t):
        genesis = 200.0
        return int((t - genesis) // self.tau) + 1


def fmt(x, d=1):
    if x is None:
        return "-"
    if isinstance(x, str):
        return x
    return f"{x:.{d}f}"


def figures(r):
    s = Series(r)
    n, tau = s.n, s.tau
    rec = r.get("recovery") or {}
    heal = rec.get("heal_ms")
    out = []

    def row(name, value):
        out.append((name, value))

    row("n, signature, scheme", f"{n}, {r['params']['sig']}, {r['params']['da_scheme']}")
    row("virtual time of the run s", fmt(r["virtual_s"]))
    sl, ln = r["slots"], r["lanes"]
    row("measured slots emitted by all / non-empty / empty (end)", f"{sl['finalized_all']} / {sl['nonempty']} / {sl['empty']}")
    row("lanes committed / lost of correct proposers (end)", f"{ln['committed']} / {ln['lost_correct']} of {ln['occupied_correct']}")
    row("last empty slot", fmt(r["timing"].get("last_empty_slot"), 0))
    if heal is None:
        return out
    end = s.pts[-1]
    row("behind the natural schedule at the end: slots, ms",
        f"{s.due(end['at_ms']) - s.emitted(end):.1f}, {(s.due(end['at_ms']) - s.emitted(end)) * tau:.0f}")
    ph = s.exact(heal)
    e0 = s.emitted(ph) if ph else None
    p0 = s.proposals(ph) if ph else None
    last_empty = r["timing"].get("last_empty_slot")
    for off in OFFSETS_S + ["end"]:
        t = end["at_ms"] if off == "end" else heal + off * 1000
        if t > end["at_ms"] + 1e-6:
            continue
        p = end if off == "end" else (s.exact(t) if s.sampled else None)
        label = "end" if off == "end" else f"heal + {off} s"
        if p is None or e0 is None:
            row(f"{label}: emitted since heal / behind / non-empty total / proposals since heal", "-")
            continue
        em = s.emitted(p)
        ne = em - sl["empty"]
        passed = last_empty is None or em >= last_empty + 1
        row(f"{label}: emitted since heal / behind / non-empty total / proposals since heal",
            f"{em - e0:.1f} / {s.due(t) - em:.1f} / {'' if passed else '>= '}{max(ne, 0):.1f} / {s.proposals(p) - p0:.0f}")
    if s.sampled and e0 is not None:
        after = [p for p in s.pts if p["at_ms"] >= heal - 1e-6 and p["label"] in ("sample", "end")]
        first_prop = next((p["at_ms"] - heal for p in after if s.proposals(p) > p0 + 0.5), None)
        row("first proposal disseminated after the heal, ms (sample step)", f"{fmt(first_prop, 0)} ({fmt(s.step, 0)})")
        first_emit = next((p["at_ms"] - heal for p in after if s.emitted(p) >= e0 + 1), None)
        row("first block emitted after the heal (mean node), ms", fmt(first_emit, 0))
        if last_empty is not None:
            t_le = next((p["at_ms"] - heal for p in after if s.emitted(p) >= last_empty + 2), None)
            row("last empty slot passed (every later block non-empty), ms after the heal", fmt(t_le, 0))
        # steady production: the first sample from which, in each of the next 5 s,
        # at least 9.5 blocks are emitted and proposals flow at 90 % of the final rate
        tail = [p for p in s.pts if p["at_ms"] >= end["at_ms"] - 10_000 - 1e-6]
        rate_p = (s.proposals(tail[-1]) - s.proposals(tail[0])) / max((tail[-1]["at_ms"] - tail[0]["at_ms"]) / 1000, 1e-9)
        steady = None
        for p in after:
            t = p["at_ms"]
            if t + 5000 > end["at_ms"]:
                break
            ok = True
            for k in range(5):
                a, b = s.exact(t + k * 1000), s.exact(t + (k + 1) * 1000)
                if a is None or b is None or s.emitted(b) - s.emitted(a) < 9.5 or s.proposals(b) - s.proposals(a) < 0.9 * rate_p:
                    ok = False
                    break
            if ok:
                steady = t - heal
                break
        row("steady production from, ms after the heal (10 blocks/s, proposals at 90 % of the final rate)", fmt(steady, 0))
        row("proposals per second at the end of the run", fmt(rate_p, 1))
    # traffic by interval
    fault = s.named.get("fault")
    marks = []
    if fault and ph:
        marks.append(("stall", fault, ph))
    if s.sampled and ph:
        prev, prev_name = ph, "heal"
        for off in (1, 5, 30):
            p = s.exact(heal + off * 1000)
            if p is not None and heal + off * 1000 <= end["at_ms"]:
                marks.append((f"{prev_name} to heal + {off} s", prev, p))
                prev, prev_name = p, f"heal + {off} s"
        marks.append((f"{prev_name} to end", prev, end))
    for name, a, b in marks:
        dt = (b["at_ms"] - a["at_ms"]) / 1000
        if dt <= 0:
            continue
        db = tot(b["sent_bytes"]) - tot(a["sent_bytes"])
        dm = tot(b["sent_messages"]) - tot(a["sent_messages"])

        def share(kinds):
            m = pick(b["sent_messages"], kinds) - pick(a["sent_messages"], kinds)
            y = pick(b["sent_bytes"], kinds) - pick(a["sent_bytes"], kinds)
            return f"{100 * m / max(dm, 1):.1f} / {100 * y / max(db, 1):.1f}"

        row(f"{name}: Mbit/s, msgs/s per node", f"{db * 8 / dt / n / 1e6:.2f}, {dm / dt / n:.0f}")
        row(f"{name}: window-* / range-* / coda share, % msgs / % bytes",
            f"{share(WINDOW)} ; {share(RANGE)} ; {share(('coda',))}")
    row("Coda: ledger records by path coda, views", f"{r['paths'].get('coda', 0)}, {r['coda_views']}")
    row("highest Coda view at a node", str(max((x.get("max_coda_view") or 0) for x in r["nodes"])))
    row("peak memory of the simulator GB", fmt(max(p.get("hwm_kb", 0) for p in r["phases"]) / 1048576, 2))
    return out


def main(argv):
    dirs = [Path(a) for a in argv]
    if not dirs:
        sys.exit(__doc__)
    names = sorted({p.name for d in dirs for p in d.glob("*.json")})
    for name in names:
        recs = [load(d / name) if (d / name).exists() else None for d in dirs]
        if not any(r and r.get("recovery") for r in recs):
            continue
        cols = [dict(figures(r)) if r else {} for r in recs]
        order = [k for k, _ in figures(next(r for r in recs if r))]
        for c in cols:
            for k in c:
                if k not in order:
                    order.append(k)
        print(f"\n### {name}\n")
        heads = [(r or {}).get("label") or d.name or str(d) for r, d in zip(recs, dirs)]
        if len(set(heads)) < len(heads):
            # two directories of one label (EVAL_LABEL): tell them apart by directory
            heads = [f"{h} ({d})" for h, d in zip(heads, dirs)]
        print("| figure | " + " | ".join(heads) + " |")
        print("|---|" + "---|" * len(dirs))
        for k in order:
            print(f"| {k} | " + " | ".join(c.get(k, "-") for c in cols) + " |")


if __name__ == "__main__":
    main(sys.argv[1:])
