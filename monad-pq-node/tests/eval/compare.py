#!/usr/bin/env python3
"""Tabulate one result directory of the pq eval suite, or diff two.

    compare.py DIR            one markdown table, one row per run
    compare.py BASE NEW       one table, a cell `base → new` where they differ
    compare.py A B C ...      one table, a cell `a / b / c` where they differ

A run is identified by its file name (scenario, n, signature model, seed);
runs present on one side only are listed at the end.
"""

import json
import sys
from pathlib import Path

# (column, path into the record); a path is a list of keys
METRICS = [
    ("fin all", ["slots", "finalized_all"]),
    ("of", ["slots", "scheduled"]),
    ("non-empty", ["slots", "nonempty"]),
    ("on time", ["slots", "on_time_all"]),
    ("fast %", ["path_fraction", "fast"]),
    ("coda %", ["path_fraction", "coda"]),
    ("gadget %", ["path_fraction", "gadget"]),
    ("sync %", ["path_fraction", "chain-sync"]),
    ("gaps", ["gaps_max"]),
    ("missing", ["missing_max"]),
    ("lat p50", ["latency_ms", "p50"]),
    ("lat p99", ["latency_ms", "p99"]),
    ("lat max", ["latency_ms", "max"]),
    ("commit p50", ["commit_latency_ms", "p50"]),
    ("commit p99", ["commit_latency_ms", "p99"]),
    ("recovery ms", ["recovery", "recovery_ms"]),
    ("resume ms", ["recovery", "resume_ms"]),
    ("1st on-time ms", ["recovery", "first_on_time_ms"]),
    ("max open", ["max_open"]),
    ("jumps", ["cap_jumps_max"]),
    ("msgs/slot", ["traffic", "total", "sent_messages_per_slot"]),
    ("KB/slot", ["traffic", "total", "sent_bytes_per_slot"]),
    ("wall s", ["wall_ms"]),
]

# smaller is better for these; the diff marks a change in the bad direction
LOWER_IS_BETTER = {
    "gaps", "missing", "lat p50", "lat p99", "lat max", "commit p50",
    "commit p99", "recovery ms", "resume ms", "1st on-time ms", "max open",
    "jumps", "msgs/slot", "KB/slot", "wall s",
}


def load(directory):
    runs = {}
    for path in sorted(Path(directory).glob("*.json")):
        with open(path) as f:
            runs[path.stem] = json.loads(f.readline())
    return runs


def get(record, path):
    value = record
    for key in path:
        if not isinstance(value, dict) or key not in value:
            return None
        value = value[key]
    if path == ["wall_ms"] and value is not None:
        value = value / 1000.0
    if path[-1] == "sent_bytes_per_slot" and value is not None:
        value = value / 1024.0
    return value


def fmt(value):
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:.0f}" if value == int(value) and abs(value) >= 10 else f"{value:.1f}"
    return str(value)


def table(runs):
    print("| run | " + " | ".join(name for name, _ in METRICS) + " |")
    print("|---" * (len(METRICS) + 1) + "|")
    for key, record in runs.items():
        cells = [fmt(get(record, path)) for _, path in METRICS]
        print(f"| {key} | " + " | ".join(cells) + " |")


def cell(name, a, b):
    if fmt(a) == fmt(b):
        return fmt(a)
    mark = ""
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        worse = (b > a) == (name in LOWER_IS_BETTER)
        mark = " ▲" if worse else ""
    return f"{fmt(a)} → {fmt(b)}{mark}"


def diff(base, new):
    print("| run | " + " | ".join(name for name, _ in METRICS) + " |")
    print("|---" * (len(METRICS) + 1) + "|")
    for key in sorted(set(base) & set(new)):
        cells = [cell(name, get(base[key], path), get(new[key], path)) for name, path in METRICS]
        print(f"| {key} | " + " | ".join(cells) + " |")
    only = sorted(set(base) ^ set(new))
    if only:
        print()
        for key in only:
            side = "base" if key in base else "new"
            print(f"- only in {side}: {key}")
    print()
    print("`a → b`: base → new; ▲ marks a change for the worse (wall time included).")


def side_by_side(dirs):
    sets = [load(d) for d in dirs]
    print("| run | " + " | ".join(name for name, _ in METRICS) + " |")
    print("|---" * (len(METRICS) + 1) + "|")
    common = set(sets[0]).intersection(*sets[1:])
    for key in sorted(common):
        cells = []
        for _, path in METRICS:
            values = [fmt(get(runs[key], path)) for runs in sets]
            cells.append(values[0] if len(set(values)) == 1 else " / ".join(values))
        print(f"| {key} | " + " | ".join(cells) + " |")
    print()
    for d, runs in zip(dirs, sets):
        for key in sorted(set(runs) - common):
            print(f"- not in every directory: {key} (in {d})")
    print("`a / b / c`: the directories in the order given; one value where all agree.")


def main():
    if len(sys.argv) == 2:
        table(load(sys.argv[1]))
    elif len(sys.argv) == 3:
        diff(load(sys.argv[1]), load(sys.argv[2]))
    elif len(sys.argv) > 3:
        side_by_side(sys.argv[1:])
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
