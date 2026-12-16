# Fixed slot schedule: evaluation against the baseline

This report measures the Quantum Cadence node with the fixed slot schedule
(`docs/pq-fixed-schedule.md`) on the evaluation suite (`monad-pq-node/tests/eval/`, parameters
and metrics in its `README.md`) and compares every figure with the node without it, measured
here with the same suite, the same network model and the same commands.

**Revisions.** Both sides are built on the same base, `mcp-dev` at 1a94a07eb (2026-12-19), and
every figure of this report was measured on it (2026-12-20).

**Not measured again since.** The base has since rewritten Coda (one instance per lane, a view
timeout of 4Δ, one `coda` message kind), the slot consensus (a data deadline of D + 2Δ in
Step 3) and the windowed conductor (the deadlines of a window are now agreed on). The fixed
schedule is carried onto that base, but no figure here was taken on it: both columns are of the
earlier code, and M is not the conductor the fixed schedule replaces today. The Coda figures
(§4, the `coda-vote1` and `coda-vote2` counts, the 5Δ view timeout) are the most likely to move.

- *Baseline* (column "M"): `mcp-dev` at 1a94a07eb as it is, with the windowed conductor.
- *Fixed schedule* (column "P"): the same base with the fixed slot schedule on top.

`docs/pq-eval-baseline.md` holds reference figures of the node that were not taken for this
report. It is not the baseline of this report: M is measured here.

The records are under `docs/pq-eval-data/fixed-schedule/` (P) and
`docs/pq-eval-data/fixed-schedule/baseline/` (M), named by the suite
(`<scenario>--n<n>-<sig>-seed<seed>.json`); seeds 2 and 3 of P are in `post-heal/`, the withhold
test in `post-heal/withhold150/`. `python3 monad-pq-node/tests/eval/compare.py
docs/pq-eval-data/fixed-schedule/baseline docs/pq-eval-data/fixed-schedule` tabulates both.

## Summary

Columns M (baseline) / P (fixed schedule); seed 1 unless stated; times in ms from the heal.

| scenario | M | P |
|---|---|---|
| S1 n = 32 / 190, ML-DSA-sized: on time, latency p50 / p99, Mbit/s | 100 %, 4.0 / 107.6, 17.9 / 100 %, 14.4 / 115.6, 83.6 | identical |
| S4 n = 32, K = 300, stub: recovery, first on time | 2 053.9, 2 689.0 | **1 590.0, 2 187.2** |
| S4 n = 32, K = 2 000: recovery | 3 615.1 | **586.6** |
| S4 n = 32, K = 10 000: recovery | 16 144.1 | **1 392.3** |
| S4 n = 190, K = 300, stub: recovery | 1 967.4 | **1 429.4** |
| S4 n = 190, K = 300, ML-DSA-sized: recovery, first on time | 18 897.2, none within 90 s (overloaded uplink) | **689.1, 994.0** |
| S5 n = 32, K = 300, stub, seeds 1 / 2 / 3: recovery | 5 882.1 / 6 796.6 / 4 108.8 | 6 365.6 / 5 592.8 / 7 815.1 |
| S5 n = 190, K = 300, stub / ML-DSA-sized: recovery | 5 210.1 / 4 394.5 | 5 211.6 / **5 245.0** |
| S6 coda-mute-leader: non-empty, on time of 300 | 27, 177 | **23, 162** |
| S8 restart / late join: recovery | 546.9 / 893.0 | 548.5 / 889.4 |

- **Gains.** Full-stall recovery no longer grows with K, the stall costs a
  third of the messages, and the n = 190 stall with ML-DSA-sized votes, which on M never
  returns to the slot clock, recovers in 0.7 s.
- **Regressions and surprises, to be checked further** (one seed each unless stated, none traced):
  S5 at n = 190 with ML-DSA-sized votes is 0.85 s (19 %) slower than M (§5); S5 at n = 32 is slower
  in two of three seeds (mean 6.6 against 5.6 s, wide spread; §5); S6 with a selective Coda leader
  has 15 fewer on-time slots (§6); after a stall P enters the base's seal–Coda loop in more runs
  than M (S4 seed 2 to the end of the run: 101 Coda slots and 1 925 lost lanes against none and
  1 384; §4.4); the Coda burst after a heal (PF-18) is twice to four times M's at K = 300, and the
  memory peak of the n = 190 stub stall is 14.9 against 8.7 GB (§4.3, §8).

## 1. Setup

**Network.** The global WAN (`EVAL_NETWORK=global`): ten public-internet regions, stake heavy in
Europe and North America (`eu_na_heavy`), Δ = 200 ms, τ = 100 ms, jitter up to 3 ms, clock
offsets normal(0, 4 ms) per validator, a 1 Gbit/s serial uplink per validator, no loss. 5 lanes,
seal lead L = Δ, repeater interval 2Δ backing off to 4Δ. Times are virtual time. All runs on
seed 1, except S4 and S5 at n = 32, K = 300, stub votes, on the grid, which were run on seeds 1,
2 and 3 on both sides (§4.4, §5).

**Fixed-schedule parameters.** The node's defaults, as recorded in every record's `params`:

| n | gate width B (`gate_width`) | book window W (`book_window`) | open lead (`open_lead_ms`) | clock-skew bound (`clock_skew_bound_ms`) |
|---|---|---|---|---|
| 32 | 236 | 1 024 | 600 ms | 400 ms |
| 190 | 1 190 | 2 380 | 600 ms | 400 ms |

B is ⌈(lead + Λ)/τ⌉ with the bound Λ of the design (§11). The
baseline's records have no such parameters; its window holds 120 slots, and its `max_open`
reads 120 (115 in one S6 variant) in every run, including the steady state, so `max_open` is
not comparable between the two sides. (`params.lead_ms` = 200 ms in the records is the seal
lead L, not the open lead.)

**What the model includes and leaves out.** The caveats of `docs/pq-eval-baseline.md` ("What the
figures include") apply to both sides:

- The DA is the real `monad-mcp-da` v2 stack. With `d33` (all n = 32 runs and S1 at n = 190)
  chunks carry the encoded data. With `d33_hollow` (the S4 and S5 runs at n = 190) the uplink
  charges the real sizes but **the byte meters of `da-chunk` and `da-signed-header` read low**
  (98 and 2 562 bytes per message instead of 1 440 and 2 786).
- Proposals are small: at most 4 KiB per lane, part of the lanes empty. The traffic figures are
  those of consensus and control traffic, not of block throughput.
- Signatures are a size model only. With `EVAL_SIG=ml-dsa-44-sized`, `vote`, `path-vote` and, on
  P only, `range-vote` and `range-path-vote` carry 2 420 bytes of signature (one per message: a
  range message has one signature for its whole run). `Finalized`, `RangeFinalized`, Coda
  messages and Chain Sync and State Sync votes carry none. No CPU time is charged for signing,
  verifying or encoding; there is no count of signature operations.
- Not modelled: transport authentication, packet headers, fragmentation (an ML-DSA-sized vote
  would not fit one datagram), downlink capacity, bursty loss, time-varying routes.

**Terms.**

- *Heal*: the end of the fault (S4, S5) or the boot (S8); it is GST.
- *Recovery*: the time from the heal until every correct node has emitted every slot due by the
  heal (`recovery.recovery_ms`).
- *On time*: a slot is on time when every correct node emitted it within 4Δ = 800 ms of its
  deadline (`slots.on_time_all`).
- *First on time*: the time from the heal until every correct node emitted the first slot due
  after the heal that is non-empty and on time (`recovery.first_on_time_ms`, slot
  `first_on_time_slot`). It includes the proposer's chaining gate (a proposer seals slot r only
  once slot r − 5 is closed by a chain cert; suite README, "Empty slots"), so it is not a
  measure of the fixed schedule alone.
- *Stall traffic*: bytes and messages sent between the `fault` and `heal` checkpoints of
  `phases`, divided by the duration and by n.
- *Empty slots after the heal*: `slots.empty` less the K slots due during the fault. The records
  hold no per-slot list, so this is exact if every slot of the fault is empty and is otherwise
  low by at most the 4 slots that had proposals when the stall began. (The "empty slots after
  heal" column of `docs/pq-eval-baseline.md` was derived differently and is not compared.)
- *Coda slots after the backlog*: (`paths.coda` − `recovery.backlog_paths.coda`) / n, the slots
  due after the heal that some node decided through Coda, counted per node.

## 2. The base under both sides

Both sides share everything but Cadence's orchestration of slots. Three properties of the base
matter for reading the figures:

- **Step 3 of the slot protocol.** Every candidate root is pinned, and the fallback waits for a
  data deadline of D + 3Δ. The bound Λ behind the gate width counts this wait (design §11).
- **The transport is below the simulation.** The suite connects the nodes at the level of wire
  messages, addressed by node id. The base's transport (authenticated sessions, fragments for a
  message above one datagram, the paced dataplane with a queue per priority) is not run: no
  handshake after a long silence, no session header, no fragment and no loss of one is in any
  figure, on either side. The uplink of the model has the node's priority classes.
- **Transactions are not messages of the node.** A transaction enters at the mempool's ingress
  of a validator and is never sent on to another validator, so a stall moves none. The suite
  proposes random payloads.

The seal–Coda loop (F-seal-coda-loop, §4.4) and the stall that M does not recover from at
n = 190 with ML-DSA-sized votes (F-repeat-overload, §4.1) are properties of the base.

## 3. Steady state (S1)

`d33`, ML-DSA-sized votes, no faults.

| n | figure | M | P |
|---|---|---|---|
| 32 | slots, on time, fast path | 300, 100 %, 100 % | 300, 100 %, 100 % |
| 32 | latency p50 / p99 / max ms | 4.0 / 107.6 / 109.5 | 4.0 / 107.6 / 109.5 |
| 32 | Mbit/s per node | 17.9 (17.942) | 17.9 (17.942) |
| 32 | peak memory | 0.66 GB | 0.65 GB |
| 190 | slots, on time, fast path | 60, 100 %, 100 % | 60, 100 %, 100 % |
| 190 | latency p50 / p99 / max ms | 14.4 / 115.6 / 117.8 | 14.4 / 115.6 / 117.8 |
| 190 | Mbit/s per node | 83.6 (83.576) | 83.6 (83.576) |
| 190 | peak memory | 13.8 GB | 13.8 GB |

Bytes sent by kind, bytes % / messages %, identical on both sides:

| kind | n = 32 | n = 190 |
|---|---|---|
| `vote` | 35.4 / 16.3 | 45.6 / 19.6 |
| `path-vote` | 35.5 / 16.2 | 45.5 / 19.4 |
| `da-chunk` | 20.5 / 16.8 | 3.8 / 2.9 |
| `da-signed-header` | 5.0 / 2.1 | 0.9 / 0.4 |
| `finalized` | 2.0 / 16.2 | 2.1 / 19.2 |
| `state-vote` | 1.0 / 16.2 | 1.3 / 19.2 |
| `chain-vote` | 0.5 / 16.2 | 0.7 / 19.2 |

Every figure is the same on both sides and the same as in `docs/pq-eval-baseline.md`. In steady
state every slot opens at its start and halts long before the gate binds: at most 8 slots are
open at once on P (`max_open` 8 against B = 236 and 1 190), no slot is declined (`declined_max`
0), and no range message is sent, so the wire traffic is that of the per-slot protocol. Both
n = 32 records have 24 `da-pull` messages (0.0 %). Records:
`S1-steady--n32-ml-dsa-44-sized-seed1.json`,
`S1-steady--n190-ml-dsa-44-sized-seed1.json` (both directories).

## 4. Full stall (S4)

The network splits into two halves, neither with a quorum, for K slots from slot 50, then heals.

### 4.1 Recovery

| n | K | votes | recovery ms: M / P | first on time ms (slot): M / P | heal slot | empty slots after heal: M / P | Coda slots after the backlog: M / P |
|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 2 053.9 / **1 590.0** | 2 689.0 (371) / **2 187.2 (366)** | 350 | 44 / 40 | 29 / 30 |
| 32 | 300, heal +50 ms | stub | 1 144.4 / **841.9** | 1 737.3 (362) / **1 238.8 (357)** | 351 | 35 / 31 | 29 / 30 |
| 32 | 300 | ML-DSA-sized | 2 191.8 / **1 583.8** | 2 487.7 (373) / **2 187.8 (366)** | 350 | 17 / **40** | 0 / **30** |
| 32 | 300, heal +50 ms | ML-DSA-sized | not run / 887.7 | not run / 965.6 (358) | 351 | not run / 2 | not run / 0 |
| 32 | 2 000 | stub | 3 615.1 / **586.6** | 4 187.1 (2 086) / **761.8 (2 056)** | 2 050 | 111 / 0 | 81 / 0 |
| 32 | 10 000 | stub | 16 144.1 / **1 392.3** | 17 089.4 (10 215) / **1 987.9 (10 064)** | 10 050 | 168 / 42 | 9 / 34 |
| 190 | 300 | stub | 1 967.4 / **1 429.4** | 2 593.3 (370) / **2 093.1 (365)** | 350 | 23 / 19 | 9 / 10 |
| 190 | 300 | ML-DSA-sized | 18 897.2 / **689.1** | none within 90 s / **994.0 (358)** | 350 | 344, and 550 slots never finalized / 2 | 0 / 0 |

All n = 32 runs use `d33`, the n = 190 runs `d33_hollow`.

Every run reached `recovery_ms` with `backlog_missing` 0, no gap and no missing slot at any
node, and agreement held.

**Recovery no longer grows with the length of the stall.** M needs 2.1, 3.6 and 16.1 s for
K = 300, 2 000 and 10 000; P needs 1.6, 0.6 and 1.4 s. The backlog is decided as the design
predicts: every slot of the stall that a validator did not open is declined at its deadline, its
all-⊥ vote travels in one range message, and the whole backlog is a few range messages per
validator and kind after the heal (§1, §7 of the design). At n = 32 the gate is full during the
stall (`max_open` = B = 236 at every node); each node declined 68 to 77 slots at K = 300, 1 526 at
K = 2 000 and 7 623 to 7 628 at K = 10 000 (`declined`), and the backlog went over the fast path
(`backlog_paths` at K = 300: fast 9 456, Coda 128 = 4 slots, the same on M). Recovery is not
monotonic in K on P (0.59 s at K = 2 000 against 1.59 s at K = 300); see §4.4.

**What still grows with K** is Chain Sync and State Sync: both send one vote per slot and peer,
so the bytes a node sends from the heal until it is caught up are 2.8 MB at K = 300, 7.1 MB at
K = 2 000 and 37.7 MB at K = 10 000 (P, n = 32, stub), of which `state-vote` and `chain-vote` are
91 % at K = 10 000. Inferred: this per-slot cost, not Cadence, is what remains linear in K; at
n = 190 it would be about 220 MB per node for K = 10 000 (not measured).

**The n = 190 stall with ML-DSA-sized votes.** On P the backlog of 350 slots is emitted 689 ms
after the heal, the first non-empty on-time slot follows after 994 ms (slot 358), 2 slots after
the heal are empty, and the mean rate is 275 Mbit/s per node in the 0.70 s from heal to caught up
and 83.2 Mbit/s per node from heal + 5 s to the end, which is the S1 rate at this size (83.6).
Peak memory is 14.8 GB and flat after the catch-up (`phases[].hwm_kb` 14.80 GB at caught up
and at the end). At n = 190 the gate never binds (B = 1 190 > the 350 slots of the backlog;
`max_open` 308, nothing declined); every all-⊥ vote cast after a slot's deadline goes into a
range, and a run has one live range message in the repeater, so the repeats do not grow with the
backlog. M does not return to normal operation within 90 s: its backlog is emitted 18.9 s after
the heal, the 350 slots finalized after it are empty but for at most 6 and none is on time, 550
of the 900 slots after the heal are never finalized, the validators send 1.04 Gbit/s each from
the heal to the end against a 1 Gbit/s uplink, and the simulator's memory grows to 36.9 GB. This
is F-repeat-overload, which the fixed schedule resolves at production size.

**Empty slots after the heal** are mostly not near the heal at n = 32 on the grid: they come from
the seal–Coda loop of the base (§4.4), which P enters in more of these runs than M does: in the
ML-DSA-sized run on the grid P has 30 Coda slots after the backlog and 40 empty slots, M none and
17. Off the grid the stub run enters it on both sides and the ML-DSA-sized run on P does not.

### 4.2 Traffic during the stall

From `phases` (`fault` to `heal`).

| n | K | votes | M: Mbit/s, msgs/s per node | P: Mbit/s, msgs/s per node | messages by kind on P |
|---|---|---|---|---|---|
| 32 | 300 | stub | 0.67, 2 057 | 0.43, 699 | `range-vote` 44 %, `vote` 29 %, `chain-vote` 7 %, `path-vote` 6 %, `state-vote` 4 %, `finalized` 3 %, Coda 6 % |
| 32 | 300, heal +50 ms | stub | 0.67, 2 059 | 0.43, 702 | as above |
| 32 | 300 | ML-DSA-sized | 37.4, 2 057 | 11.05, 699 | as above; bytes: `range-vote` 53 %, `vote` 37 %, `path-vote` 8 % |
| 32 | 300, heal +50 ms | ML-DSA-sized | not run | 11.06, 702 | as above |
| 32 | 2 000 | stub | 0.62, 2 074 | 0.38, 685 | `range-vote` 45 %, `vote` 29 % |
| 32 | 10 000 | stub | 0.61, 2 076 | 0.37, 683 | `range-vote` 45 %, `vote` 28 % |
| 190 | 300 | stub | 3.37, 12 023 | 1.89, 3 736 | `range-vote` 50 %, `vote` 33 %, `path-vote` 7 %, `state-vote` 5 %, `chain-vote` 5 % |
| 190 | 300 | ML-DSA-sized | 227.4, 12 013 | 66.5, 3 735 | as above; bytes: `range-vote` 54 %, `vote` 38 %, `path-vote` 8 % |

The message rate during a stall is a third of M's at both sizes and does not depend on K (699,
685, 683 messages per second and node for K = 300, 2 000, 10 000). On M 91 % of the messages
during the stall are `vote` repeats. The `range-vote` rate is 9.8 messages per second and peer on
P, one per deadline to every validator, as the design states (§7: a run that grows every τ is
sent again, and replaces its predecessor in the repeater). The ratio between ML-DSA-sized and
stub votes is 26 at n = 32 and 35 at n = 190 on P (M: 56 and 67).

At n = 190 with ML-DSA-sized votes the stall still costs P 66.5 Mbit/s per node: 36 Mbit/s of
range votes (one 2 425-byte message per τ to 189 peers) and about 25 Mbit/s of per-slot votes.
Inferred, not traced: the per-slot votes are the repeats, at the back-off limit of 4Δ, of the
votes of the few slots that had proposals when the stall began (about 5 slots: the rate matches
5 slots × 189 peers × 1.25 repeats per second × 2 562 bytes). FS-10 of the prototype (a stall
signs and broadcasts one grown `RangeVote` per deadline) is the remaining cost; it is linear in n
and in the signature size and constant in K.

### 4.3 After the heal: a burst of Coda messages (PF-18)

From the heal to caught up (`phases`), both sides:

| run | side | heal to caught up | Mbit/s per node | msgs/s per node | Coda share of messages / bytes | `coda-vote1` / `coda-vote2` sends |
|---|---|---|---|---|---|---|
| n = 32, K = 300, stub | M | 2.06 s | 12.0 | 35 754 | 27 % / 13 % | 446 276 / 192 293 |
| | P | 1.60 s | 14.1 | 41 796 | 81 % / 34 % | 932 356 / 784 579 |
| n = 32, K = 300, stub, +50 ms | M | 1.16 s | 19.4 | 50 683 | 26 % / 10 % | 338 985 / 148 955 |
| | P | 0.86 s | 23.6 | 45 207 | 69 % / 19 % | 463 822 / 397 482 |
| n = 32, K = 300, ML-DSA-sized | M | 2.20 s | 260.3 | 36 773 | 25 % / 1 % | 447 299 / 187 798 |
| | P | 1.60 s | 34.1 | 41 317 | 80 % / 14 % | 932 418 / 760 430 |
| n = 32, K = 2 000, stub | M | 3.62 s | 26.0 | 96 594 | 26 % / 13 % | 2 014 535 / 899 713 |
| | P | 0.60 s | 94.9 | 184 282 | 25 % / 7 % | 471 727 / 406 100 |
| n = 32, K = 10 000, stub | M | 16.1 s (no `caught-up` checkpoint; heal to heal + 5 s instead) | 53.1 | 210 442 | 26 % / 13 % | 6 086 912 / 2 714 949 (first 5 s) |
| | P | 1.40 s | 215.3 | 510 881 | 19 % / 6 % | 2 366 416 / 1 963 385 |
| n = 190, K = 300, stub | M | 1.98 s | 63.8 | 228 949 | 26 % / 14 % | 15 854 265 / 5 970 510 |
| | P | 1.44 s | 85.1 | 359 921 | 85 % / 51 % | 42 431 256 / 41 062 140 |
| n = 190, K = 300, ML-DSA-sized | M | not caught up (recovery 18.9 s, then overloaded); heal to heal + 5 s | 2 924 offered | 307 502 | 23 % / 0 % | 41 801 697 / 23 215 437 (first 5 s) |
| | P | 0.70 s | 275.1 | 415 234 | 76 % / 16 % | 21 237 552 / 20 806 443 |

M's 2 924 Mbit/s in the ML-DSA-sized run at n = 190 counts the bytes handed to the uplink,
which carries 1 Gbit/s; the rest queues (inferred from the uplink model). The three seeds of §4.4
give the same counts within 1 % (`coda-vote1`) and 6 % (`coda-vote2`) on each side (M: 440 448 to
446 586
`coda-vote1`, 189 348 to 199 113 `coda-vote2`; P: 930 682 to 932 480 and 784 579 to 832 877).

**P sends about twice M's `coda-vote1` and four times M's `coda-vote2`** in this phase after a
300-slot stall at n = 32. The
cause is from a trace that was not repeated on this base (PF-18 in `docs/pq-fixed-schedule-findings.md`; S4, n = 32,
K = 300, stub, seed 1): a slot of the backlog that the gate opened during the stall (up to B per
node) starts Coda in the same handler call in which it finalizes on the fast path. At the heal
the votes of the other half arrive; in one call the node casts its path vote (fast ⊥ on every
lane), finalizes the empty metablock on the fast path, finds the clean sets of path votes (Step 4
of the slot protocol) and, since the time is past D + 2Δ, starts Coda. Its own fast finalization
does not stop the slot's progress; only a quorum of `Finalized` halts the slot. In the trace, over
233 slots of the backlog and 32 nodes, 7 456 Coda starts were counted, 7 312 of them in the call
of the node's own fast finalization and 128 in the 4 slots that had proposals when the stall
began; each fresh message is repeated until the agreed cap passes its slot. The send counts above are
within 2 % of those of the traced run, so the mechanism is taken to be the same (inferred). M sends a burst of half that size; its source was not traced.

Where the backlog is long the comparison turns: at K = 2 000 and 10 000 M's burst is larger than
P's in absolute counts, because M's catch-up lasts 3.6 and 16.1 s and repeats its Coda messages
through it.

**Bound.** On P the burst scales with the number of slots open during the stall, at most B (236
at n = 32, 1 190 at n = 190), and happens once per heal. At n = 190 with stub votes P sends 83
million `coda-vote1` and
`coda-vote2` messages in 1.44 s, about 2 300 per ordered pair of validators and 3.8 times M's
22 million in 1.98 s; no Coda message is sent during the stall at n = 190 on either side. A stall
longer than the 300 slots measured here would give P a burst up to four times this size
(inferred, not measured). The messages are small (14 to 53 bytes), and the uplink was not the
limit in any run. The memory peak of P's n = 190 stub run (§8) coincides with the burst
(inferred).

### 4.4 After the heal: Coda slots and empty slots well after the backlog (F-seal-coda-loop)

| run | side | Coda slots after the backlog | empty slots after heal | last empty slot (heal slot) | slots opened late per node, last |
|---|---|---|---|---|---|
| S4 n = 32, K = 300, stub | M / P | 29 / 30 | 44 / 40 | 539 / 540 (350) | 269 to 270, 369 / 2 to 4, 366 |
| S4 n = 32, K = 300, stub, +50 ms | M / P | 29 / 30 | 35 / 31 | 535 / 536 (351) | 260 to 261, 360 / 1 to 3, 357 |
| S4 n = 32, K = 300, ML-DSA-sized | M / P | 0 / 30 | 17 / 40 | 372 / 540 (350) | 270 to 271, 370 / 3 to 4, 366 |
| S4 n = 32, K = 300, ML-DSA-sized, +50 ms | P | 0 | 2 | 357 (351) | 1 to 2, 357 |
| S4 n = 32, K = 2 000, stub | M / P | 81 / 0 | 111 / 0 | 2 331 / 2 055 (2 050) | 1 985 to 1 986, 2 085 / 242 to 243, 2 055 |
| S4 n = 32, K = 10 000, stub | M / P | 9 / 34 | 168 / 42 | 10 268 / 10 267 (10 050) | 10 113 to 10 114, 10 213 / 2 149 to 2 155, 10 064 |
| S4 n = 190, K = 300, stub | M / P | 9 / 10 | 23 / 19 | 418 / 419 (350) | 268 to 269, 368 / 0 |
| S4 n = 190, K = 300, ML-DSA-sized | M / P | 0 / 0 | 344 / 2 (M: 550 slots never finalized) | 699 / 357 (350) | 700, 799 / 0 |
| S5 n = 32, K = 300, stub, ML-DSA-sized and +50 ms | M / P | 31 / 31 in each | 31 / 31 | 537 / 537 (350 or 351) | 0 to 2 / 0 to 3, 351 or 352 |
| S5 n = 32, K = 1 000; P also K = 2 000 | M / P | 0 / 0 | 0 / 0 | none | 0 to 3 |

(M opens every slot of its window late after a stall, hence the large "opened late" counts on its
side; they are not comparable with P's.)

**The mechanism, from a trace that was not repeated on this base** (F-seal-coda-loop in `docs/pq-node-api/findings.md`;
PF-19 in `docs/pq-fixed-schedule-findings.md`; S4, n = 32, K = 300, stub, seed 1, on both sides).
Terms: the *agreed cap* is the slot below which every slot is closed by a chain cert; a proposer
*seals* its proposal for a lane at D − L (D the slot's deadline, L = 200 ms) and then
disseminates it; *D_r* is the deadline of slot r.

1. Once one slot r is decided through Coda, which happens at about D_r + 490 to 590 ms (Coda
   starts at D_r + 2Δ = D_r + 400 ms), the chain cert that passes r arrives at about D_r + 540
   to 640 ms.
2. A proposer seals slot s only once the agreed cap is at least s − 4 (the chaining gate; suite
   README, "Empty slots"). Slot r + 5 (deadline D_r + 500 ms) therefore cannot be sealed before
   its deadline and is empty.
3. Slot r + 6 (deadline D_r + 600 ms) is sealed at about D − 60 to D + 40 ms instead of
   D − 200 ms. Its signed headers arrive within −48 to +80 ms of the deadline (median +3 ms), so
   the votes cast at the deadline split per lane between the proposal and ⊥ (for example 18 for
   the proposal and 14 for ⊥, 3 and 29, 16 and 16; the quorum is 22). Neither side reaches a
   quorum, the slot goes to Coda, and step 1 repeats with r + 6 in place of r.

The loop ends only when a late seal happens to land with fewer than 11 or more than 21 voters in
time on every lane. Steady state never enters it: it needs a first Coda slot. The seal times are
inferred from the arrival of signed headers and chain certs; there is no direct log of a seal.
The records show the signature of the traced mechanism: the loop's runs
end at the same slots on both sides (539/540, 535/536, 537/537), and its Coda messages continue
past heal + 5 s (23 343 `coda-vote1` from heal + 5 s to the end on M, 23 808 on P, seed 1).

**Seeds 1 to 3** (S4, n = 32, K = 300, stub, on the grid; seed 1 of each side is the record in its
main directory, seeds 2 and 3 are under `baseline/` for M and `post-heal/` for P):

| seed | side | Coda path entries (`paths.coda`) | Coda slots after the backlog | last empty slot | `slots.empty` | recovery ms | first on time ms (slot) |
|---|---|---|---|---|---|---|---|
| 1 | M | 1 056 | 29 | 539 | 344 | 2 053.9 | 2 689.0 (371) |
| 1 | P | 1 088 | 30 | 540 | 340 | 1 590.0 | 2 187.2 (366) |
| 2 | M | 128 | 0 | 369 | 314 | 1 970.7 | 2 234.3 (370) |
| 2 | P | **3 360** | **101** | **944** | **409** | 1 488.5 | 2 092.8 (365) |
| 3 | M | 128 | 0 | 370 | 315 | 2 066.5 | 2 284.3 (371) |
| 3 | P | 256 | 4 | 384 | 314 | 1 586.0 | 2 187.5 (366) |
| 1, withhold 150 ms | P | 128 | 0 | 366 | 311 | 1 590.0 | 1 886.7 (367) |

A Coda path entry is one node deciding one slot through Coda; 128 of them (4 slots × 32 nodes) are
the backlog slots that had proposals when the stall began, in every run. The run ends at slot 950.

**P enters the loop where M does not.** M enters it in seed 1 only, while P enters it in seeds 1
and 2 and briefly in 3; in seed 2 P stays in it to the end of the run (one slot in six empty, one in six
through Coda for about 60 s, `lanes.lost_correct` 1 925 against M's 1 384, 97 216 `coda-vote1`
sends after heal + 5 s against none on M). Over the six S4 runs at n = 32 with a 300-slot stall
on the grid or off it (seeds 1 to 3, +50 ms, ML-DSA-sized, ML-DSA-sized +50 ms), P enters the loop
in five (one of them briefly), M in two of five. The loop is the base's; what differs is whether a
first late seal lands where it can split the votes. Inferred, not traced: P's first non-empty
on-time slot after a stall at n = 32 comes 5 to 7 slots earlier than M's (slots 365 and 366
against 370 to 373), so its first seals after the heal are made while the agreed cap is still
moving through the end of the backlog, which gives the loop more chances to start. Not a safety
issue; it costs lanes after a heal.

**S5** enters the loop on both sides alike: seed 1 (stub, ML-DSA-sized and +50 ms) has 31 Coda
slots after the backlog and last empty slot 537 on M and P; seeds 2 and 3 have none on either.

**Withhold test.** With `EVAL_WITHHOLD_MS=150` (a seal with less than 150 ms of lead left is
withheld instead of disseminated, so a late seal leaves its lane empty rather than splitting the
votes), S4 seed 1 on P has no Coda slot after the backlog (`paths.coda` 128), last empty slot 366,
`slots.empty` 311, recovery unchanged at 1 590.0 ms and first on time 1 886.7 ms (slot 367), against
2 187.2 ms (slot 366) without it. Its Coda burst after the heal is unchanged (932 356 / 784 579),
which separates the two effects: the burst is PF-18, the later Coda slots are the loop. Options,
none implemented, are listed with the finding: a default withhold margin near the longest one-way
delay (it costs proposals that would have made it in time), or a planner that skips seals with too
little lead (the planner is in a crate outside this work).

**First on time.** The design states that the first slot whose start lies after the heal (slot
357 with the open lead of 600 ms and a heal at slot 350) is proposed and decided on time. On P the
first slot that is non-empty and on time is 357 or 358 off the grid and at n = 190 with
ML-DSA-sized votes, but 365 or 366 on the grid at n = 32 and 365 at n = 190 with stub votes. Two
mechanisms contribute; both are inferred from the records, not traced:

- At n = 32 the gate is full during the stall (`max_open` = B), so after the heal slot s can
  open only once the cap has passed s − B, that is once the oldest slots of the backlog have
  halted. Slots up to 366 were opened after their deadline (`last_opened_late_slot` 366); in the
  runs on the grid one slot of the backlog went to Coda view 2 at every node (`coda_views` "2":
  32), which costs a view timeout of 5Δ, and these runs recover 0.7 s later than those off the
  grid.
- The proposer's chaining gate: slot r is sealed only once slot r − 5 is closed by a chain cert,
  which comes after the backlog is decided. At n = 190 with stub votes no slot was opened late,
  but one backlog slot also went to view 2 (`coda_views` "2": 190), recovery took 1.43 s, and the
  first non-empty on-time slot is 365.

M's first on-time slot is later in every run: by 5 to 7 slots after a 300-slot stall (370 to 373
on the grid, 362 off it), by 30 at K = 2 000 and by 151 at K = 10 000.

## 5. Minority cut off (S5)

The f most remote validators are cut off for K slots while the rest keep finalizing, then
reconnect. Bytes: bytes sent per node from the heal until caught up (`phases`, divided by n).

| n | K | votes | recovery ms: M / P | catch-up | bytes per node: M / P | peak memory: M / P |
|---|---|---|---|---|---|---|
| 32 | 300 | stub, seed 1 | 5 882.1 / **6 365.6** | Chain Sync | 29.2 MB / 29.6 MB | 1.1 GB (three-seed process) / 1.0 GB |
| 32 | 300 | stub, seed 2 | 6 796.6 / 5 592.8 | Chain Sync | 29.6 MB / 28.6 MB | 1.1 GB / 1.1 GB (three-seed processes) |
| 32 | 300 | stub, seed 3 | 4 108.8 / **7 815.1** | Chain Sync | 28.4 MB / 31.8 MB | as seed 2 |
| 32 | 300, heal +50 ms | stub | 4 845.9 / 3 849.0 | Chain Sync | 28.1 MB / 27.5 MB | 1.0 GB / 1.0 GB |
| 32 | 300 | ML-DSA-sized | 5 758.1 / 5 551.4 | Chain Sync | 41.2 MB / 38.1 MB | 1.0 GB / 1.0 GB |
| 32 | 1 000 | stub | 23 083.1 / 20 690.4 | Chain Sync | not reached (no `caught-up` checkpoint) | 1.4 GB / 1.4 GB |
| 32 | 2 000 | stub | not run / 39 304.7 | Chain Sync | not reached | not run / 2.8 GB |
| 190 | 300 | stub | 5 210.1 / 5 211.6 | Chain Sync | 130.5 MB / 130.3 MB | 6.0 GB / 6.0 GB |
| 190 | 300 | ML-DSA-sized | 4 394.5 / **5 245.0** | Chain Sync | 174.6 MB / 179.4 MB | 6.0 GB / 6.0 GB |

The first on-time slot equals the recovery in every S5 run (the cut-off nodes are the last to
emit). No run left a gap or a missing slot; agreement held. At K = 2 000 the run used 2 000 slots
after the heal.

**Catch-up goes through Chain Sync on both sides, and so costs the same bytes.** Every cut-off
node took its backlog from Chain Sync with one cap jump (`backlog_paths` at n = 32, K = 300, stub:
chain-sync 2 980 on P, 2 995 on M, for the 10 cut-off nodes). This is PF-N2: the majority's
repeats end at its own `CapAgreed`, so nothing of the missed slots is repeated to the minority
and the fixed schedule's range messages do not carry the catch-up. The bytes are within 12 % of
each other in every row and dominated by `proposal-resp` (82 % of the bytes of that phase at
n = 32, stub, on P; 83 % on M).

**Recovery: no consistent difference at n = 32, but a wide spread.** P is shorter in four of the
six n = 32 rows with both sides (seed 2, +50 ms, ML-DSA-sized, K = 1 000) and longer in two
(seed 1 by 0.48 s, seed 3 by 3.7 s). Over seeds 1 to 3 the mean is 5.60 s on M and 6.59 s on P; the spread across
seeds is 2.7 s on M and 2.2 s on P. **This is the one place where P reads worse than M at n = 32,
and it is not settled by three seeds** (`S5-minority_K300--n32-stub-seed3.json` in `post-heal/`
against the same file in `baseline/`). The cause was not traced. Inferred: what the fixed schedule
changes in S5 is the traffic during the cut-off and the minority's state at the heal, not the
catch-up path, and the differences are of the scale of this scenario's seed sensitivity.

**At n = 190 with ML-DSA-sized votes P is 0.85 s slower than M** (5 245.0 against 4 394.5 ms,
+19 %; first on-time slot 395 against 386; `S5-minority_K300--n190-ml-dsa-44-sized-seed1.json` in
both directories). With stub votes the two are equal (5 211.6 against 5 210.1 ms, slot 395 on
both). On M the ML-DSA-sized run is
0.8 s faster than its own stub run, on P both take 5.2 s. During the catch-up P sends 2.7 % more
bytes (179.4 against 174.6 MB per node) at a lower rate (273 against 318 Mbit/s per node). The
cause was not traced, and it is one seed: the n = 32 seeds show spreads of 2.2 to 2.7 s in this
scenario, so this is a candidate regression to be checked on more seeds at n = 190, not an
established one.

**Traffic during the cut-off** (all validators, `fault` to `heal`): 3.60 Mbit/s per node on M and
3.53 on P at n = 32 with stub votes, 23.3 and 15.0 with ML-DSA-sized votes, and 5.85 and 5.36
at n = 190 with stub votes, 128.6 and 75.3 with ML-DSA-sized votes.
Inferred: the cut-off minority has no quorum, so its slots decide nothing; on P it casts its
all-⊥ votes after each deadline in one growing range per deadline instead of repeating per-slot
votes for every open slot.

**Gate width.** The cut-off nodes reach `max_open` 237 or 238 at n = 32, one or two above B = 236
(`S5-minority_K300--n32-stub-seed1.json`, `S5-minority_K1000--n32-stub-seed1.json`). The suite counts materialized slots as open without
telling them apart (README, `max_open`; PF-N1: materialized slots are not counted against B), and
those nodes report 2 or 3 slots opened after their deadline (`opened_late`). Inferred: the excess
is one or two materialized slots; the record does not separate them.

## 6. Silent proposers, mute validators, a selective Coda leader (S6)

n = 32, stub votes, `d33`, 300 slots, f = 10 faulty validators. Columns M / P.

| variant | non-empty slots | on time | fast / Coda / gadget % | latency p50 / p99 / max ms | lanes lost (of correct-occupied) | Coda view 2 entries | Mbit/s per node |
|---|---|---|---|---|---|---|---|
| proposers | 287 / 287 | 300 / 300 | 100 / 0 / 0 both | 101.8 / 187.3 / 188.8 both | 0 / 0 of 831 | 0 / 0 | 4.67 / 4.66 |
| mute | 89 / 89 | 184 / 184 | 65.2 / 32.3 / 2.5 and 65.3 / 32.1 / 2.6 | 545.5 / 954.5 / 957.6 and 544.6 / 954.1 / 958.1 | 617 / 617 of 831 | 0 / 0 | 1.67 / 1.61 |
| coda-mute-leader | 27 / **23** | 177 / **162** | 70.3 / 26.2 / 3.4 and 73.6 / 22.5 / 3.9 | 541.8 / 2 235.6 / 2 338.0 and **634.5** / 2 245.6 / 2 337.7 | 813 / 818 of 846 | 103 / **189** | 1.31 / 1.09 |

- *proposers*: every slot is on time over the fast path on both sides. The latency p50 of about τ
  (against 4.0 ms in S1) is expected: a slot with a ⊥ lane cannot be voted early, so its votes are
  cast at the deadline.
- *mute*: with 10 of 32 validators silent, the 22 correct ones are exactly a quorum, so every
  correct vote is needed. A third of the slots go through Coda and 211 of 300 are empty on both
  sides; by the suite's chaining gate a Coda slot costs about its duration in empty slots.
- *coda-mute-leader*: **P has 15 fewer on-time slots than M (162 against 177) and 4 fewer
  non-empty ones**, its latency p50 is 93 ms higher, and 189 Coda records reached view 2 against
  103 on M (`coda_views`). The cause was not traced. Inferred: in this variant the
  leader's slots go to Coda, and on P a slot open when it finalizes keeps its Coda instance
  running (PF-18), which may push more instances into a second view; the record cannot confirm
  it (one seed, no per-slot record).

On P no slot was declined, opened late or jumped in any variant (`declined_max` 0, `opened_late` 0,
`cap_jumps_max` 0) and `max_open` stays at 17 or below against B = 236: the gate does not bind.
The range messages do take part: the empty-outcome messages that opened slots cast after their
deadline travel as ranges, which are 27 % of the messages (3 % of the bytes) in *mute* and 29 %
(6 %) in *coda-mute-leader*, and 2 % in *proposers*. Records:
`S6-silent_proposers--n32-stub-seed1.json`, `S6-silent_mute--n32-stub-seed1.json`,
`S6-silent_coda-mute-leader--n32-stub-seed1.json`.

## 7. Restart and late join (S8)

n = 32, stub votes, `d33`, 300 slots after the boot. The affected validator is validator 31.
Columns M / P.

| variant | recovery ms | first on time ms (slot) | gaps / missing | slots from Chain Sync at the node | `cap_jumps` | slots opened late at the node | blocks emitted again | on time |
|---|---|---|---|---|---|---|---|---|
| restart (crash at slot 100, boot at slot 130, from its stores) | 546.9 / 548.5 | 546.9 (130) / 548.5 (130) | 0 / 0 both | 29 / 29 | 1 / 1 | 30 / 30 | 101 / 101 | 403 / 403 of 430 |
| late join (first boot at slot 100, empty stores) | 893.0 / 889.4 | 969.1 (102) / 889.4 (101) | 0 / 0 both | 102 / 100 | 1 / 1 | 100 / 100 | 0 / 0 | 298 / 299 of 400 |

Both sides rejoin within a second of the boot with no gap and no missing slot, and the figures
agree within 4 ms, except that P's late joiner is on time from slot 101, M's from slot 102. On P
`max_open` at the affected node is 37 (restart) and 108 (late join), below B = 236; the other
validators have at most 8 slots open. Between the boot and heal + 5 s the late join run sends 62
`range-vote` messages, two to each of 31 peers, which fits PF-N5 (the joiner signs and sends one
range over all past slots before its first chain cert); 31 were also sent before the boot, so the
attribution is inferred. M sends no range message.

## 8. Memory and wall time

Peak resident memory of the process (the largest `phases[].hwm_kb` of the job's records) and
wall time per job (the sum of its records' `wall_ms`; n = 32 jobs ran four at a time on 3 threads
each, n = 190 jobs alone on 16 threads). The S6 and S8 jobs run three and two scenarios in one
process, the seed jobs three seeds; their peak is that of the process.

| job | peak memory: M / P | wall time: M / P |
|---|---|---|
| S1 n = 32 | 0.66 / 0.65 GB | 18 / 19 s |
| S1 n = 190 | 13.8 / 13.8 GB | 34 / 34 s |
| S4 n = 32, K = 300 (stub, stub +50 ms, ML-DSA-sized; P also ML-DSA-sized +50 ms) | 1.02 to 1.03 / 1.04 to 1.06 GB | 46 to 48 / 42 to 47 s |
| S4 n = 32, K = 300, seeds 1 to 3 | 1.09 / 1.09 GB | 141 / 145 s |
| S4 n = 32, K = 2 000 | 1.58 / 1.69 GB | 83 / 78 s |
| S4 n = 32, K = 10 000 | 3.83 / 2.81 GB | 257 / 269 s |
| S4 n = 190, stub | 8.7 / **14.9 GB** | 319 / 354 s |
| S4 n = 190, ML-DSA-sized | 36.9, growing / 14.8 GB | 1 213 s / 604 s |
| S5 n = 32, K = 300 (stub, +50 ms, ML-DSA-sized) | 1.03 / 1.03 GB | 34 to 52 / 51 to 57 s |
| S5 n = 32, K = 300, seeds 1 to 3 | 1.13 / 1.12 GB | 154 / 167 s |
| S5 n = 32, K = 1 000 | 1.39 / 1.40 GB | 76 / 109 s |
| S5 n = 32, K = 2 000 | not run / 2.78 GB | not run / 257 s |
| S5 n = 190 (stub, ML-DSA-sized) | 6.0 / 6.0 GB | 234 to 237 / 233 to 236 s |
| S6 n = 32 | 0.52 / 0.50 GB | 24 / 40 s |
| S8 n = 32 | 0.77 / 0.76 GB | 34 / 54 s |

**P's S4 run at n = 190 with stub votes peaks at 14.9 GB against 8.7 GB on M**
(`S4-stall_K300--n190-stub-seed1.json`). The record places the growth in
the catch-up: P's high-water mark is 3.72 GB at the heal and 14.57 GB at caught up, 1.44 s later,
and moves little afterwards; M's is 2.36 GB at the heal and 7.63 GB at caught up. Inferred, not
traced at n = 190: the difference is the Coda burst of §4.3 (83 million messages on P against 22
million on M in that phase) held in the simulator's queues. This is simulator memory, not a
measure of a node's memory, but it sets what a run at n = 190 needs: 15 GB for a 300-slot stall
with either signature size. M's ML-DSA-sized run at n = 190 grows to 36.9 GB (the overloaded
uplink's queues); P's peaks at 14.8 GB and is flat after the catch-up. Memory still grows with K
at n = 32 (P: 1.0, 1.7,
2.8 GB for K = 300, 2 000, 10 000), less than on M at K = 10 000 (3.8 GB).

Wall times depend on the load of the host and are given for planning only.

## 9. Open slots against the gate width

| scenario | n | B | `max_open` on P |
|---|---|---|---|
| S1 | 32 / 190 | 236 / 1 190 | 8 / 8 |
| S4 | 32 | 236 | 236 at every node (the gate is full during the stall) |
| S4 | 190 | 1 190 | 308 with stub and with ML-DSA-sized votes (300 stall slots plus the steady-state 8; the gate never binds) |
| S5 | 32 | 236 | 237 to 238 at the cut-off nodes (see §5), 8 or 9 at the others |
| S5 | 190 | 1 190 | 307 at the cut-off nodes |
| S6 | 32 | 236 | 9, 16, 17 |
| S8 | 32 | 236 | 37 (restart), 108 (late join), at the affected node |

The gate binds only in a stall longer than B·τ: at n = 32 that is 23.6 s, so every stall run at
n = 32 declines, while at n = 190 (119 s) a 300-slot stall declines nothing and the backlog is
decided entirely by opened slots whose late empty-outcome messages travel as ranges. The
book-and-decline path at n = 190 is therefore not measured by these runs (see §11). B shows
only where the gate is full: `max_open` 236 at n = 32 in S4, 237 to 238 at the cut-off nodes in
S5.

## 10. How to reproduce

Build the test binary once per side (`cargo test --release -p monad-pq-node --test eval --no-run`,
M from a checkout of `mcp-dev` at 1a94a07eb, P from this branch) and run it under a memory cap. Common to all
runs: `EVAL_NETWORK=global EVAL_SEEDS=1 EVAL_CATCHUP_STEP_MS=20`, `EVAL_LABEL=baseline` (M) or
`fixed-schedule` (P), a directory in `EVAL_OUT`, and the test filter with `--exact --nocapture
--test-threads 1`.

| rows | test | parameters |
|---|---|---|
| S1 | `scenarios::s1_steady` | `EVAL_SIG=ml-dsa-44-sized`, and `EVAL_N=32 EVAL_SLOTS=300` or `EVAL_N=190 EVAL_SLOTS=60 MCP_SIM_THREADS=16` |
| S4, n = 32 | `scenarios::s4_stall` | `EVAL_N=32 EVAL_STALL_K=<K> EVAL_POST_SLOTS=600` |
| S5, n = 32 | `scenarios::s5_minority` | `EVAL_N=32 EVAL_STALL_K=<K> EVAL_POST_SLOTS=600` (2 000 at K = 2 000) |
| S4 and S5, n = 190 | as above | `EVAL_N=190 EVAL_STALL_K=300 EVAL_POST_SLOTS=300 MCP_SIM_THREADS=16 PQ_SIM_SCHEME=d33_hollow` (`EVAL_POST_SLOTS=900` for S4 with ML-DSA-sized votes; on M under `timeout 5400`) |
| S6 | `scenarios::s6_silent_and_mute` | `EVAL_N=32` |
| S8 | `scenarios::s8_restart_and_late_join` | `EVAL_N=32` |
| ML-DSA-sized | | add `EVAL_SIG=ml-dsa-44-sized` |
| heal +50 ms | | add `EVAL_HEAL_OFFSET_MS=50` |
| seeds | `s4_stall`, `s5_minority` | `EVAL_N=32 EVAL_STALL_K=300 EVAL_POST_SLOTS=600 EVAL_SEEDS=1,2,3`, both sides |
| withhold test | `s4_stall` | as above with `EVAL_SEEDS=1 EVAL_WITHHOLD_MS=150`, P only |

The n = 32 jobs ran four at a time with `MCP_SIM_THREADS=3`; results do not depend on the engine
or the thread count (`params.engine` records it). The n = 190 jobs ran one at a time. The gate
width, open lead, clock-skew bound and book window are the node's defaults and are not set.
Records are deterministic: a rerun with these parameters must reproduce every field apart from
wall time, memory and the engine field (checked here: seed 1 of the seed job reproduces the
single-seed record of S4).

**Jobs run on P only, and why.** M's suite has every knob P's has that these jobs use
(`EVAL_HEAL_OFFSET_MS`, `EVAL_WITHHOLD_MS`, `EVAL_CATCHUP_STEP_MS`); the jobs below were left out
of M's set to bound the run time, not for want of a knob: S4 n = 32 K = 300 ML-DSA-sized +50 ms,
S5 n = 32 K = 2 000 and the withhold test. The withhold test is a test of the loop's cause, which
needs one side only.

## 11. Limits of this evaluation

- **Seeds.** Seed 1 only, except S4 and S5 at n = 32, K = 300, stub votes, on the grid: seeds 1,
  2 and 3 on both sides. Fault scenarios vary strongly with the seed (S5 at n = 32, K = 300: 4.1
  to 6.8 s on M and 5.6 to 7.8 s on P), and n = 32 has one vote of slack under f faults. Single-seed
  differences of less than about 1 s in S5 and the S6 coda-mute-leader difference are not settled.
- **n = 190 runs the fault scenarios on `d33_hollow`**: their DA byte meters read low. At n = 190
  the stall is shorter than B·τ, so the decline book and the gate's limit are not exercised at
  production size; a stall of more than 1 190 slots (about 2 minutes) at n = 190 would be needed.
- **No rerun of S3 (loss), S7 (equivocation) or S9 (scale)**; S6 and S8 were run at n = 32 only.
- **The traces were not repeated on this base** (PF-18's Coda-start counts, the seal–Coda
  loop's slot-by-slot mechanism). Only their signatures in the records were checked (send counts,
  Coda slots, last empty slots, the withhold test); why P enters the loop in more runs than M
  (§4.4) was not traced.
- **The transport is not modelled** (§2): sessions, handshakes after a silence, fragments and
  the paced dataplane are below the suite, on both sides.
- **The prototype's own evaluation** of the fixed schedule on the earlier PQ stack is not
  comparable figure by figure: it used its own catch-up and a different stand-in for the network
  and the node.
- **Signature time is not charged**: no CPU time for signing, verifying or encoding. A range vote
  is signed once per deadline and per run during a stall; that cost is not in these figures, nor
  is the verification of received ranges.
- No per-slot record: the empty-slot counts after the heal are derived (§1), the time and slot of
  each Coda decision after the heal are not in the records, and peak per-node rates are not
  available (`EVAL_SAMPLE_MS` was not set).
- Explanations marked "inferred" were not traced in the code or by a dedicated run.
