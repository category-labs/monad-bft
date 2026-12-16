# Abstract check of the epoch rule for a fixed slot schedule
# (docs/pq-fixed-schedule-epochs.md, section 3). Self-contained, standard library only.
# Usage: python3 epoch_rule_model.py <number of random logs>; 1000 logs take a few minutes.
# Log: one bool per slot (True = block). Blocks numbered from 0 over non-empty slots.
# Boundary block of epoch e (e >= 1): block number e*L - 1, in slot b_e.
# Epoch e+1 starts at slot S = align_up(b_e + D, A).
import random, sys

def truth(log, L, D, A):
    """epoch of every slot, start slots, and per-block (number, slot, header_epoch, snapshot?)"""
    starts = {1: 0}
    n = 0
    bounds = []          # slots of boundary blocks
    for s, blk in enumerate(log):
        if blk:
            if n % L == L - 1:
                e = n // L + 1
                starts[e + 1] = -(-(s + D) // A) * A
                bounds.append(s)
            n += 1
    def epoch_of(s):
        return max(e for e, st in starts.items() if st <= s)
    return starts, epoch_of

def known_epoch(log, cap, s, L, D, A, refine):
    """What a validator whose halted prefix is log[:cap] may conclude about slot s (None = unknown)."""
    starts, _ = truth(log[:cap], L, D, A)      # starts derivable from the prefix
    e = max(e for e, st in starts.items() if st <= s)
    # is a further boundary with start <= s possible in the unknown part?
    n = sum(log[:cap])
    need = L - (n % L)                         # blocks still needed to complete the next boundary
    # earliest slot the next boundary block can be in: cap + need - 1
    earliest_start = -(-(cap + need - 1 + D) // A) * A
    if refine:
        return e if earliest_start > s else None
    # plain rule: every slot <= s - D halted
    return e if cap > s - D else None

def check(seed):
    r = random.Random(seed)
    L = r.randint(2, 12); A = r.choice([a for a in (1, 1, 2, 3, 5) if a < L]); D = r.randint(1, L - A)
    B = r.randint(1, D)
    N = 400
    # bursts of blocks and of empty slots (stalls)
    log = []
    while len(log) < N:
        log += [r.random() < r.choice([0.0, 0.3, 0.9, 1.0])] * 1 if r.random() < 0.7 else [False] * r.randint(1, 4 * L)
    log = log[:N]
    starts, epoch_of = truth(log, L, D, A)
    # 1. knowledge is sound, monotone, and covers the gate window and D slots
    for cap in range(0, N, 3):
        prev = None
        for s in range(cap, min(N, cap + 6 * L + D)):
            for refine in (False, True):
                k = known_epoch(log, cap, s, L, D, A, refine)
                assert k is None or k == epoch_of(s), (seed, cap, s, k, epoch_of(s))
            if s < cap + D:
                assert known_epoch(log, cap, s, L, D, A, False) is not None
            if s < cap + B:
                assert known_epoch(log, cap, s, L, D, A, False) is not None
            # refined knows at least what plain knows
            assert known_epoch(log, cap, s, L, D, A, True) is not None or known_epoch(log, cap, s, L, D, A, False) is None
    # 2. block level: header epoch steps by one; snapshot and epoch change alternate, snapshot first
    n = 0; last = 1; events = []
    for s, blk in enumerate(log):
        if not blk: continue
        he = epoch_of(s)
        assert he in (last, last + 1), (seed, "epoch skipped", s, he, last)
        if he == last + 1: events.append("change")
        if n % L == L - 1: events.append("snapshot")
        # block-number epoch never runs more than one ahead of the header epoch
        assert n // L + 1 in (he, he + 1), (seed, s, n, he)
        last = he; n += 1
    for i, ev in enumerate(events):
        assert ev == ("snapshot" if i % 2 == 0 else "change"), (seed, events[:8], L, D, A)
    return len(events)

tot = 0
for seed in range(int(sys.argv[1])):
    tot += check(seed)
print("ok", tot, "boundary events")

# counter-check: D >= L breaks the alternation
def bad():
    L, D, A = 3, 5, 1
    log = [True] * 40
    starts, epoch_of = truth(log, L, D, A)
    n = 0; ev = []; last = 1
    for s, blk in enumerate(log):
        he = epoch_of(s)
        if he != last: ev.append("change")
        if n % L == L - 1: ev.append("snapshot")
        last = he; n += 1
    return ev[:6]
print("D >= L:", bad())
