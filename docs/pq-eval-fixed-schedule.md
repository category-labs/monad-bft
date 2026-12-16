# Fixed slot schedule: evaluation against the baseline

This report measures the Quantum Cadence node with the fixed slot schedule
(`docs/pq-fixed-schedule.md`) on the evaluation suite (`monad-pq-node/tests/eval/`, parameters
and metrics in its `README.md`) and compares every figure with the baseline of
`docs/pq-eval-baseline.md`, which was measured with the same suite, the same network model and
the same commands on the code before the change (the windowed conductor). The records are under
`docs/pq-eval-data/fixed-schedule/` and are named by the suite (`<scenario>--n<n>-<sig>-seed<seed>.json`).
Each baseline figure is quoted exactly from the row of the baseline document named in the table.

## 1. Setup

**Network.** The global WAN (`EVAL_NETWORK=global`): ten public-internet regions, stake heavy in
Europe and North America (`eu_na_heavy`), Δ = 200 ms, τ = 100 ms, jitter up to 3 ms, clock
offsets normal(0, 4 ms) per validator, a 1 Gbit/s serial uplink per validator, no loss. 5 lanes,
seal lead L = Δ, repeater interval 2Δ backing off to 4Δ. Times are virtual time. All runs on
seed 1, except the S4 run at n = 32 with stub votes on the grid, which was also run on seeds 2
and 3, on this code and on the baseline code (§3.4).

**Fixed-schedule parameters.** The node's defaults, as recorded in every record's `params`:

| n | gate width B (`gate_width`) | book window W (`book_window`) | open lead (`open_lead_ms`) | clock-skew bound (`clock_skew_bound_ms`) |
|---|---|---|---|---|
| 32 | 232 | 1 024 | 600 ms | 400 ms |
| 190 | 1 186 | 2 372 | 600 ms | 400 ms |

These equal the values computed in §11 of the design. (`params.lead_ms` = 200 ms in the records
is the seal lead L, not the open lead.)

**What the model includes and leaves out.** The caveats of the baseline apply unchanged
(`docs/pq-eval-baseline.md`, "What the figures include"):

- The DA is the real `monad-mcp-da` v2 stack. With `d33` (all n = 32 runs and S1 at n = 190)
  chunks carry the encoded data. With `d33_hollow` (the S4 and S5 runs at n = 190) the uplink
  charges the real sizes but **the byte meters of `da-chunk` and `da-signed-header` read low**
  (98 and 2 562 bytes per message instead of 1 440 and 2 786).
- Proposals are small: at most 4 KiB per lane, part of the lanes empty. The traffic figures are
  those of consensus and control traffic, not of block throughput.
- Signatures are a size model only. With `EVAL_SIG=ml-dsa-44-sized`, `vote`, `path-vote` and, new
  with this change, `range-vote` and `range-path-vote` carry 2 420 bytes of signature (one per
  message: a range message has one signature for its whole run). `Finalized`, `RangeFinalized`,
  Coda messages and Chain Sync and State Sync votes carry none. No CPU time is charged for
  signing, verifying or encoding; there is no count of signature operations.
- Not modelled: transport authentication, packet headers, fragmentation (an ML-DSA-sized vote
  would not fit one datagram), downlink capacity, bursty loss, time-varying routes.

**Terms.**

- *Heal*: the end of the fault (S4, S5) or the boot (S8); it is GST.
- *Recovery*: the time from the heal until every correct node has emitted every slot due by the
  heal (`recovery.recovery_ms`).
- *On time*: a slot is on time when every correct node emitted it within 4Δ = 800 ms of its
  deadline (`slots.on_time_all`).
- *First on time*: the time from the heal until every correct node emitted the first slot due
  after the heal that is non-empty and on time (`recovery.first_on_time_ms`). It includes the
  proposer's chaining gate (a proposer seals slot r only once slot r − 5 is closed by a chain
  cert; suite README, "Empty slots"), so it is not a measure of the fixed schedule alone.
- *Stall traffic*: bytes and messages sent between the `fault` and `heal` checkpoints of
  `phases`, divided by the duration and by n, as in the baseline.
- *Empty slots after the heal*: `slots.empty` less the slots due during the fault. The records
  hold no per-slot list, so this is exact if every slot of the stall is empty and is otherwise
  low by at most the 4 slots of the backlog that went through Coda.
- *Coda slots after the backlog*: (`paths.coda` − `recovery.backlog_paths.coda`) / n, the slots
  due after the heal that some node decided through Coda, counted per node.

## 2. Steady state (S1)

`d33`, ML-DSA-sized votes, no faults. Baseline rows: "Steady state (S1)", n = 32 and n = 190.

| n | figure | baseline | fixed schedule |
|---|---|---|---|
| 32 | slots, on time, fast path | 300, 100 %, 100 % | 300, 100 %, 100 % |
| 32 | latency p50 / p99 / max ms | 4.0 / 107.6 / 109.5 | 4.0 / 107.6 / 109.5 |
| 32 | Mbit/s per node | 17.9 | 17.9 (17.942) |
| 32 | peak memory | 0.7 GB | 0.6 GB |
| 190 | slots, on time, fast path | 60, 100 %, 100 % | 60, 100 %, 100 % |
| 190 | latency p50 / p99 / max ms | 14.4 / 115.6 / 117.8 | 14.4 / 115.6 / 117.8 |
| 190 | Mbit/s per node | 83.6 | 83.6 (83.576) |
| 190 | peak memory | 13.7 GB | 13.7 GB |

Bytes sent by kind (baseline table "Bytes sent by kind"), bytes % / messages %:

| kind | n = 32 baseline | n = 32 here | n = 190 baseline | n = 190 here |
|---|---|---|---|---|
| `vote` | 35.4 / 16.3 | 35.4 / 16.3 | 45.6 / 19.6 | 45.6 / 19.6 |
| `path-vote` | 35.5 / 16.2 | 35.5 / 16.2 | 45.5 / 19.4 | 45.5 / 19.4 |
| `da-chunk` | 20.5 / 16.8 | 20.5 / 16.8 | 3.8 / 2.9 | 3.8 / 2.9 |
| `da-signed-header` | 5.0 / 2.1 | 5.0 / 2.1 | 0.9 / 0.4 | 0.9 / 0.4 |
| `finalized` | 2.0 / 16.2 | 2.0 / 16.2 | 2.1 / 19.2 | 2.1 / 19.2 |
| `state-vote` | 1.0 / 16.2 | 1.0 / 16.2 | 1.3 / 19.2 | 1.3 / 19.2 |
| `chain-vote` | 0.5 / 16.2 | 0.5 / 16.2 | 0.7 / 19.2 | 0.7 / 19.2 |

Every figure the baseline gives for S1 is reproduced to its last digit; the memory figures
differ by rounding of a nondeterministic value. In steady state every slot opens at its start
and halts long before the gate binds: at most 8 slots are open at once (`max_open` 8 against
B = 232 and 1 186), no slot is declined (`declined_max` 0), and no range message is sent (no
`range-*` kind in either record), so the wire traffic is that of the per-slot protocol. The
n = 32 record also has 24 `da-pull` messages (0.0 %); the baseline table does not list the kind,
and its records are not in the tree, so whether it had them is not known. Records:
`S1-steady--n32-ml-dsa-44-sized-seed1.json`, `S1-steady--n190-ml-dsa-44-sized-seed1.json`.

## 3. Full stall (S4)

The network splits into two halves, neither with a quorum, for K slots from slot 50, then heals.
Baseline rows: "Global stall (S4)", the row with the same n, K, votes and heal offset.

### 3.1 Recovery

| n | K | votes | DA | recovery ms: baseline / here | first on time ms: baseline / here | first on-time slot (heal slot) | empty slots after heal: baseline / here |
|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | `d33` | 2 054.7 / **1 591.7** | 2 688.0 / **2 187.3** | 366 (350) | 189 / 39 |
| 32 | 300, heal +50 ms | stub | `d33` | 1 143.7 / **884.7** | 1 738.5 / **965.3** | 358 (351) | 184 / 1 |
| 32 | 300 | ML-DSA-sized | `d33` | 2 188.7 / **1 584.2** | 2 487.5 / **2 189.2** | 366 (350) | 22 / **40** |
| 32 | 300, heal +50 ms | ML-DSA-sized | `d33` | no baseline row / 843.2 | no baseline row / 1 239.0 | 357 (351) | no baseline row / 30 |
| 32 | 2 000 | stub | `d33` | 3 617.7 / **637.8** | 4 188.3 / **1 186.7** | 2 056 (2 050) | 281 / 3 |
| 32 | 10 000 | stub | `d33` | 16 143.9 / **1 395.6** | 17 088.1 / **1 987.9** | 10 064 (10 050) | 218 / 42 |
| 190 | 300 | stub | `d33_hollow` | 1 967.3 / **1 429.3** | 2 593.0 / **2 093.3** | 365 (350) | 68 / 18 |
| 190 | 300 | ML-DSA-sized | `d33_hollow` | 18 903.1 / **682.0** | none within 90 s / **1 020.1** | 358 (350) | all / 2 |

Every run reached `recovery_ms` with `backlog_missing` 0, no gap and no missing slot at any
node, and agreement held.

**Recovery no longer grows with the length of the stall.** The baseline needs 2.1, 3.6 and
16.1 s for K = 300, 2 000 and 10 000; the fixed schedule needs 1.6, 0.6 and 1.4 s. The backlog
is decided as the design predicts: every slot of the stall that a validator did not open is
declined at its deadline, its all-⊥ vote travels in one range message, and the whole backlog is
a few range messages per validator and kind after the heal (§1, §7 of the design). The records
show it: at n = 32 the gate is full during the stall (`max_open` = B = 232 at every node), each
node declined 80 or 81 slots at K = 300, 1 535 or 1 536 at K = 2 000 and 7 663 to 7 665 at
K = 10 000 (`declined`: halted without being opened), and
the backlog went over the fast path (`backlog_paths`: fast 9 456, Coda 128 = 4 slots, at
K = 300). The recovery times are not monotonic in K (0.64 s at K = 2 000 against 1.59 s at
K = 300); see §3.4.

**What still grows with K** is Chain Sync and State Sync: both send one vote per slot and peer,
so the bytes a node sends from the heal until it is caught up are 2.9 MB at K = 300, 7.2 MB at
K = 2 000 and 37.7 MB at K = 10 000 (n = 32, stub), of which `state-vote` and `chain-vote` are
91 % at K = 10 000 (10 000 slots × 31 peers × (76 + 40) bytes ≈ 36 MB). Inferred: this per-slot
cost, not Cadence, is what remains linear in K; at n = 190 it would be about 220 MB per node for
K = 10 000 (not measured).

**The n = 190 stall with ML-DSA-sized votes now recovers.** The baseline did not return to normal
operation within 90 s (every slot after the heal empty, 550 slots open at the end, 1.03 Gbit/s
per validator against a 1 Gbit/s uplink, memory growing to 37 GB). Here the backlog of 350 slots
is emitted 682 ms after the heal, the first non-empty on-time slot follows after 1 020 ms (slot
358), 2 slots after the heal are empty, and the mean rate is 275 Mbit/s per node in the 0.70 s
from heal to caught up and 83.2 Mbit/s per node from heal + 5 s to the end, which is the S1 rate
at this size (83.6). Peak memory is 15.0 GB and flat after the catch-up (`phases[].hwm_kb` 14.93
GB at caught up and at the end). This is F-repeat-overload resolved at production size, which
PF-N7 had shown only at n = 4 on a narrow uplink. The cause is the one the design gives: at
n = 190 the gate never binds (B = 1 186 > the 350 slots of the backlog; `max_open` 308, nothing
declined), every all-⊥ vote cast after a slot's deadline goes into a range, and a run has one
live range message in the repeater, so the repeats do not grow with the backlog.

**Empty slots after the heal** read 39 against the baseline document's 189 (n = 32, stub, on
the grid), 1 against 184 (off the grid), 3 against 281 (K = 2 000), 18 against 68 (n = 190,
stub). **These comparisons are not reliable.** The baseline code's record of the first row,
rerun for §3.4, reproduces the baseline document's recovery and first-on-time times exactly
but has `slots.empty` 344 against 339 here, that is 44 against 39 by the derivation of §1; the
baseline document does not state how its 189 was derived. The other baseline figures in this
column could not be checked, since their records are not in the tree. The row that reads worse,
n = 32 with ML-DSA-sized votes on the grid (40 against 22,
`S4-stall_K300--n32-ml-dsa-44-sized-seed1.json`, `slots.empty` 340), is subject to the same
doubt. Most of the empty slots on the grid at n = 32 are not near the heal: §3.4 traces them to
a loop of the base that the fixed schedule leaves unchanged.

### 3.2 Traffic during the stall

From `phases` (`fault` to `heal`). Baseline column "stall: Mbit/s, msgs/s per node".

| n | K | votes | baseline Mbit/s, msgs/s | here Mbit/s, msgs/s | messages by kind here |
|---|---|---|---|---|---|
| 32 | 300 | stub | 0.67, 2 057 | 0.43, 699 | `range-vote` 44 %, `vote` 29 %, `chain-vote` 7 %, `path-vote` 6 %, `state-vote` 4 %, `finalized` 3 %, Coda 6 % |
| 32 | 300, heal +50 ms | stub | 0.67, 2 059 | 0.43, 702 | as above |
| 32 | 300 | ML-DSA-sized | 37.4, 2 057 | 11.05, 699 | as above; bytes: `range-vote` 53 %, `vote` 37 %, `path-vote` 8 % |
| 32 | 300, heal +50 ms | ML-DSA-sized | no baseline row | 11.06, 702 | as above |
| 32 | 2 000 | stub | 0.62, 2 074 | 0.38, 685 | `range-vote` 45 %, `vote` 29 % |
| 32 | 10 000 | stub | 0.61, 2 076 | 0.37, 683 | `range-vote` 45 %, `vote` 28 % |
| 190 | 300 | stub | 3.37, 12 023 | 1.89, 3 736 | `range-vote` 50 %, `vote` 33 %, `path-vote` 7 %, `state-vote` 5 %, `chain-vote` 5 % |
| 190 | 300 | ML-DSA-sized | 227.4, 12 013 | 66.5, 3 735 | as above; bytes: `range-vote` 54 %, `vote` 38 %, `path-vote` 8 % |

The message rate during a stall is a third of the baseline's at both sizes and does not depend on
K (699, 685, 683 messages per second and node for K = 300, 2 000, 10 000). The `range-vote`
rate is 9.8 messages per second and peer at both n, one per deadline to every validator, as the
design states (§7: a run that grows every τ is sent again, and replaces its predecessor in the
repeater). The ratio between ML-DSA-sized and stub votes is 26 at n = 32 and 35 at n = 190
(baseline 56 and 67).

At n = 190 with ML-DSA-sized votes the stall still costs 66.5 Mbit/s per node: 36 Mbit/s of
range votes (one 2 425-byte message per τ to 189 peers) and about 25 Mbit/s of per-slot votes.
Inferred, not traced: the per-slot votes are the repeats, at the back-off limit of 4Δ, of the
votes of the few slots that had proposals when the stall began (about 5 slots: the rate matches
5 slots × 189 peers × 1.25 repeats per second × 2 562 bytes; the 4 backlog slots that went
through Coda are of this kind). FS-10 of the prototype (a stall signs and broadcasts one grown
`RangeVote` per deadline) is the remaining cost; it is linear in n and in the signature size and
constant in K.

### 3.3 After the heal: a burst of Coda messages

In the phase from the heal to caught up, Coda messages are most of what is sent, although only
4 slots of the backlog are decided through Coda:

| run | heal to caught up | Mbit/s per node | msgs/s per node | Coda share of messages / bytes |
|---|---|---|---|---|
| n = 32, K = 300, stub | 1.60 s | 14.6 | 41 809 | 80 % / 33 % |
| n = 32, K = 300, stub, +50 ms | 0.90 s | 23.0 | 42 688 | 68 % / 19 % |
| n = 32, K = 10 000, stub | 1.40 s | 215.3 | 509 054 | 19 % / 7 % |
| n = 190, K = 300, stub | 1.44 s | 85.5 | 360 942 | 85 % / 50 % |
| n = 190, K = 300, ML-DSA-sized | 0.70 s | 275.3 | 417 038 | 76 % / 17 % |

At n = 190, stub, the nodes send 84 million `coda-vote1` and `coda-vote2` messages in 1.44 s,
about 2 300 per ordered pair of validators. No Coda message is sent during the stall at n = 190.
The messages are small (14 to 53 bytes), so the byte share is lower, and the uplink was not the
limit in any run.

**Cause (traced at n = 32, K = 300, stub, seed 1; PF-18 in
`docs/pq-fixed-schedule-findings.md`).** A slot of the backlog that the gate opened during the
stall (up to B per node; 232 at n = 32) starts Coda in the same handler call in which it
finalizes on the fast path. At the heal the votes of the other half arrive. In one handler call
the node casts its path vote (fast ⊥ on every lane), finalizes the empty metablock on the fast
path, finds the clean sets of path votes (Step 4 of the slot protocol) and, since the time is
past D + 2Δ (D the slot's deadline, D + 2Δ the earliest start of Coda), starts Coda. Its own
fast finalization does not stop the slot's progress; only a quorum of `Finalized` halts the
slot. Counted over 233 slots of the backlog and the 32 nodes:

| figure | count |
|---|---|
| Coda starts | 7 456 |
| of these, in the same handler call as the node's own fast finalization | 7 312 |
| after the node's own fast finalization, in a later call | 16 |
| in a slot that had proposals when the stall began (4 slots × 32 nodes), the real Coda slots | 128 |
| fresh Coda messages: `coda-vote1` / `coda-vote2` / `coda-echo` | 7 488 / 6 502 / 192 |

Each fresh message is repeated until the agreed cap (the slot below which every slot is closed
by a chain cert) passes its slot, about 1.6 s after the heal, which gives 916 484 `coda-vote1`
and 793 228 `coda-vote2` sends from the heal to caught up (`phases`). This is broader than the
open item of design §15 on slots "opened late": it applies to every slot that is open during the
stall and is decided fast after it.

**The baseline has a smaller burst of the same kind.** The baseline code's records of this run
(`post-heal/baseline/`, below) send 446 276 `coda-vote1` and 191 580 `coda-vote2` from the heal
to caught up (2.06 s), half and a quarter of the counts here. Its window holds at most 8 open
slots per node in steady state, but where its burst comes from was not traced, so whether it is
the same mechanism on fewer slots is not known.

**Bound.** The burst scales with the number of slots open during the stall, at most B (232 at
n = 32, 1 186 at n = 190), and happens once per heal. At n = 190 a stall longer than the 300
slots measured here would give a burst up to four times this size (inferred, not measured).
The memory peak of the n = 190 stub run (§7) coincides with it (inferred).

### 3.4 After the heal: Coda slots and empty slots well after the backlog

| run | Coda slots after the backlog | empty slots after heal | last empty slot (heal slot) | slots opened late per node, last |
|---|---|---|---|---|
| S4 n = 32, K = 300, stub | 29 | 39 | 539 (350) | 2 to 4, 366 |
| S4 n = 32, K = 300, stub, +50 ms | 0 | 1 | 357 (351) | 1 to 2, 357 |
| S4 n = 32, K = 300, ML-DSA-sized | 30 | 40 | 540 (350) | 3 to 4, 366 |
| S4 n = 32, K = 300, ML-DSA-sized, +50 ms | 30 | 30 | 536 (351) | 1 to 3, 357 |
| S4 n = 32, K = 2 000, stub | 3 | 3 | 2 073 (2 050) | 236 to 238, 2 055 |
| S4 n = 32, K = 10 000, stub | 34 | 42 | 10 267 (10 050) | 2 116 to 2 119, 10 064 |
| S4 n = 190, K = 300, stub | 9 | 18 | 418 (350) | 0 |
| S4 n = 190, K = 300, ML-DSA-sized | 0 | 2 | 357 (350) | 0 |
| S5 n = 32, K = 300 (all three variants) | 31 | 31 | 537 (350 or 351) | 0 to 3, 351 or 352 |
| S5 n = 32, K = 1 000 and 2 000; S5 n = 190 | 0 | 0 | none | 0 to 3 |

In six of the seven n = 32 runs with a 300-slot fault (S4 and S5 alike, stub and ML-DSA-sized,
on and off the grid) about 30 slots after the backlog go through Coda and about as many are
empty, spread over the 190 slots after the heal: the last empty slot is 536 to 540, and the Coda
messages continue past heal + 5 s (`phases`: 23 343 `coda-vote1` from heal + 5 s to the end in
the stub run on the grid, none in the run off the grid). These slots are on time (Coda latency
p50 505 ms) but lose their lanes (`lanes.lost_after_heal` 259 on the grid against 30 off the
grid). The S1 run with the same seed, placement and clock offsets has no Coda slot.

**Cause: a loop of period 6 slots between the proposer's chaining gate and Coda, in the base.**
Traced on S4, n = 32, K = 300, stub, seed 1 (F-seal-coda-loop in
`docs/pq-node-api/findings.md`; PF-19 in `docs/pq-fixed-schedule-findings.md`). Terms: the
*agreed cap* is the slot below which every slot is closed by a chain cert; a proposer *seals*
its proposal for a lane at D − L (D the slot's deadline, L = 200 ms) and then disseminates it;
*D_r* is the deadline of slot r.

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

In seed 1 slots 365 + 6k are empty at all 32 nodes and slots 366 + 6k go through Coda at all 32.
The loop ends only when a late seal happens to land with fewer than 11 or more than 21 voters
in time on every lane. Steady state never enters it: it needs a first Coda slot. The times of
the seals are inferred from the arrival of the signed headers and of the chain certs; there is
no direct log of a seal.

**It is a property of the base, not of the fixed schedule.** The same commands on the baseline
code and on two more seeds (records in `docs/pq-eval-data/fixed-schedule/post-heal/`; seed 1 of
this code is the record in the parent directory):

| seed | Coda path entries (`paths.coda`), here / baseline | Coda slots after the backlog | last empty slot | `slots.empty` | recovery ms | first on time ms (slot) |
|---|---|---|---|---|---|---|
| 1 | 1 056 / 1 056 | 29 / 29 | 539 / 539 | 339 / 344 | 1 591.7 / 2 054.7 | 2 187.3 (366) / 2 688.0 (371) |
| 2 | 3 360 / 3 328 | 101 / 100 | 944 / 949 | 409 / 414 | 1 488.7 / 1 969.9 | 2 094.5 (365) / 2 590.8 (370) |
| 3 | 256 / 128 | 4 / 0 | 384 / 370 | 314 / 315 | 1 586.0 / 2 066.4 | 2 187.2 (366) / 2 284.2 (371) |

A Coda path entry is one node deciding one slot through Coda; 128 of them (4 slots × 32 nodes)
are slots of the backlog in every run. The run ends at slot 950, so in seed 2 the loop does not
end within the run: after a single fault one slot in six stays empty and one goes through Coda
for the rest of the run, on both versions. In seed 3 this code has four Coda slots after the
backlog and the baseline none: the loop was entered briefly here and not there, which is the
chance of where the first late seal lands, not a mechanism of the fixed schedule (inferred from
the mechanism above; seed 3 was not traced slot by slot). The baseline's recovery is 0.4 to
0.5 s longer in every seed, which is the gain of §3.1. Coda messages from heal + 5 s to the end
are equal on both versions (23 343 `coda-vote1` in seed 1, 97 216 in seed 2, none in seed 3).

S5, n = 32, K = 300, stub, seed 1 shows the same pattern from slots 352, 357 and 358: 31 Coda
slots, last empty slot 537.

**Test of the cause.** With `EVAL_WITHHOLD_MS=150` (a seal with less than 150 ms of lead left is
withheld instead of disseminated, so a late seal leaves its lane empty rather than splitting the
votes), S4 seed 1 on this code has no Coda slot after the backlog (`paths.coda` 128), last empty
slot 366, `slots.empty` 311, recovery unchanged at 1 591.7 ms and first on time 2 014.4 ms
(slot 367) (`post-heal/withhold150/`). Options, none implemented, are listed with the finding:
a default withhold margin near the longest one-way delay (it costs proposals that would have
made it in time), or a planner that skips seals with too little lead (the planner is in a crate
outside this work).

**First on time.** The design states that the first slot whose start lies after the heal (slot
357 with the open lead of 600 ms and a heal at slot 350) is proposed and decided on time. The
first slot that is non-empty and on time is 357 or 358 off the grid and at n = 190 with
ML-DSA-sized votes, but 365 or 366 on the grid at n = 32 and at n = 190 with stub votes.
Two mechanisms contribute; both are inferred from the records, not traced:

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

The K = 10 000 run does not fit the first point (no view 2, recovery 1.40 s); its catch-up is
dominated by 37.7 MB per node of Chain Sync and State Sync votes (§3.1), and 2 117 declined slots
per node were opened late as the cap moved through the backlog, because the book decides nothing
beyond cap + W (W = 1 024).

## 4. Minority cut off (S5)

The f most remote validators are cut off for K slots while the rest keep finalizing, then
reconnect. Baseline rows: "Minority cut-off (S5)", same n, K, votes and heal offset. Bytes:
bytes sent per node from the heal until caught up (`phases`, divided by n). Where the
`caught-up` checkpoint lies after `heal+5s`, the `heal+5s` entry holds the state at the
caught-up time (the catch-up probe had run past it; the difference of the two entries is zero),
and the bytes are read up to it.

| n | K | votes | recovery ms: baseline / here | catch-up | bytes per node: baseline / here | first on time ms | peak memory: baseline / here |
|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 6 363.0 / **4 803.1** | Chain Sync | 29.5 MB / 28.4 MB | 4 803.1 | 1.0 GB / 1.0 GB |
| 32 | 300, heal +50 ms | stub | 4 842.6 / **3 846.6** | Chain Sync | 28.1 MB / 27.5 MB | 3 846.6 | 1.0 GB / 1.0 GB |
| 32 | 300 | ML-DSA-sized | 5 658.5 / 5 662.7 | Chain Sync | 40.9 MB / 40.3 MB | 5 662.7 | 1.0 GB / 1.0 GB |
| 32 | 1 000 | stub | 20 077.0 / **18 478.3** | Chain Sync | not given / not reached (no `caught-up` checkpoint) | 18 478.3 | 1.4 GB / 1.4 GB |
| 32 | 2 000 | stub | 67 193.0 (seed 1) / **42 211.7** | Chain Sync | not given / not reached | 42 211.7 | 2.0 to 2.8 GB / 2.8 GB |
| 190 | 300 | stub | 7 054.8 / **5 204.7** | Chain Sync | 132.9 MB / 130.2 MB | 5 204.7 | 5.9 GB / 5.9 GB |
| 190 | 300 | ML-DSA-sized | 4 874.3 / **5 254.6** | Chain Sync | 179.7 MB / 178.8 MB | 5 254.6 | 5.9 GB / 5.9 GB |

No run left a gap or a missing slot; agreement held. At K = 2 000 the run used 2 000 slots
after the heal, as the baseline's seed 1 row did.

**Catch-up goes through Chain Sync on both versions, and so costs the same bytes.** The path
shares show it: every cut-off node took its backlog from Chain Sync with one cap jump
(`paths` of a cut-off node at K = 300: chain-sync 298, `cap_jumps` 1, `closed_uncommitted` 298;
`backlog_paths` chain-sync 2 980 against fast 38 and gadget 20 for the 10 cut-off nodes). This
is PF-N2: the majority's repeats end at its own `CapAgreed`, so nothing of the missed slots is
repeated to the minority and the fixed schedule's range messages do not carry the catch-up. The
bytes per node from the heal to caught up are within 4 % of the baseline's, dominated by
`proposal-resp` (85 % of the bytes of that phase at n = 32 stub, 91 % at n = 190 stub; baseline:
65 % of all bytes of the n = 190 stub run).

**Recovery is shorter in four rows and longer in one.** With stub votes it is 1.0 to 1.9 s
shorter at K = 300 and 1.6 s shorter at K = 1 000; at K = 2 000 seed 1 it is 25 s shorter, but
the baseline shows a spread of 54 to 67 s between seeds there. With ML-DSA-sized votes it is
equal at n = 32 (+4 ms) and **380 ms longer at n = 190** (5 254.6 against 4 874.3 ms, +7.8 %;
`S5-minority_K300--n190-ml-dsa-44-sized-seed1.json`). The cause was not traced; on one seed it
cannot be told apart from seed variation. Inferred: what the fixed schedule changes in S5 is the
traffic during the cut-off (below) and the minority's state at the heal, not the catch-up path,
so a gain is expected only where the baseline's catch-up was slowed by that traffic.

**Traffic during the cut-off** (all validators, `fault` to `heal`; baseline: "the majority's
traffic during the cut-off", means over all validators): 3.53 Mbit/s per node at n = 32 and 5.36
at n = 190 with stub votes (baseline 3.6 and 5.9), 15.0 and 75.3 with ML-DSA-sized votes
(baseline 23.3 and 128.6). Inferred: the cut-off minority has no quorum, so its slots decide
nothing; it casts its all-⊥ votes after each deadline in one growing range per deadline instead
of repeating per-slot votes for every open slot (`range-vote`: 16 % of the bytes of that phase
at n = 190 with ML-DSA-sized votes; two thirds of the run's `range-vote` messages were dropped,
most of them by the partition).

**Coda after the heal** (§3.4): all three K = 300 runs at n = 32 decide 31 slots after the heal
through Coda and have 31 empty slots, the last at slot 537; K = 1 000, K = 2 000 and both n = 190
runs have none. This is the loop of the base traced in §3.4 (F-seal-coda-loop), entered here
from slots 352, 357 and 358. The baseline document gives no figure to compare with.

**Gate width.** The cut-off nodes reach `max_open` 233 or 234 at n = 32, one or two above
B = 232 (`S5-minority_K300--n32-stub-seed1.json`, `S5-minority_K1000--n32-stub-seed1.json`). The
suite counts materialized slots as open without telling them apart (README, `max_open`; PF-N1:
materialized slots are not counted against B), and those nodes report 2 or 3 slots opened after
their deadline (`opened_late`). Inferred: the excess is one or two materialized slots; the record
does not separate them.

## 5. Silent proposers, mute validators, a selective Coda leader (S6)

**The baseline has no S6 rows** (its "Limits" section lists S3 and S6 to S9 as not part of it);
these figures are new data with nothing to compare against. n = 32, stub votes, `d33`, 300
slots, f = 10 faulty validators.

| variant | non-empty slots | on time | fast / Coda / gadget % | latency p50 / p99 / max ms | commit latency p50 / p99 ms | lanes lost (of correct-occupied) | `max_open` | Mbit/s per node |
|---|---|---|---|---|---|---|---|---|
| proposers (f proposers never disseminate) | 287 | 300 | 100 / 0 / 0 | 101.8 / 187.3 / 188.8 | 101.8 / 187.3 | 0 of 831 | 9 | 4.7 |
| mute (f validators send nothing) | 89 | 184 | 65.3 / 32.1 / 2.6 | 544.6 / 954.1 / 958.1 | 295.5 / 954.1 | 617 of 831 | 16 | 1.6 |
| coda-mute-leader | 22 | 161 | 72.9 / 23.2 / 3.9 | 636.9 / 2 245.6 / 2 336.5 | 296.3 / 2 245.6 | 820 of 846 | 17 | 1.1 |

- *proposers*: every slot is on time over the fast path. The latency p50 of about τ (against
  4.0 ms in S1) is expected: a slot with a ⊥ lane cannot be voted early, so its votes are cast
  at the deadline (the node votes early only once every lane is positive; suite README).
- *mute*: with 10 of 32 validators silent, the 22 correct ones are exactly a quorum, so every
  correct vote is needed (the baseline's note that n = 32 has one vote of slack under f faults).
  A third of the slots go through Coda and 211 of 300 are empty; by the suite's chaining gate a
  Coda slot costs about its duration in empty slots.
- *coda-mute-leader*: 278 of 300 slots are empty and 820 of 846 correct-occupied lanes are lost.
  This is the scenario built to force Coda; whether the windowed conductor did better is not
  known.

In all three variants no slot was declined, opened late or jumped (`declined_max` 0,
`opened_late` 0, `cap_jumps_max` 0) and `max_open` stays at 17 or below against B = 232: the gate
does not bind. The range messages do take part: the empty-outcome messages that opened slots
cast after their deadline travel as ranges, which are 27 % of the messages (3 % of the bytes)
in *mute* and 29 % (6 %) in *coda-mute-leader*, where most slots are empty, and 2 % in
*proposers*. Records: `S6-silent_proposers--n32-stub-seed1.json`,
`S6-silent_mute--n32-stub-seed1.json`, `S6-silent_coda-mute-leader--n32-stub-seed1.json`.

## 6. Restart and late join (S8)

**The baseline has no S8 rows**; these figures are new data. n = 32, stub votes, `d33`, 300
slots after the boot. The affected validator is validator 31.

| variant | recovery ms | first on time ms (slot) | gaps / missing | slots from Chain Sync at the node | `cap_jumps` | slots opened late, `max_open` at the node | blocks emitted again | on time |
|---|---|---|---|---|---|---|---|---|
| restart (crash at slot 100, boot at slot 130, from its stores) | 549.8 | 549.8 (130) | 0 / 0 | 29 | 1 | 30, 37 | 101 | 403 of 430 |
| late join (first boot at slot 100, empty stores) | 887.0 | 887.0 (101) | 0 / 0 | 100 | 1 | 100, 108 | 0 | 299 of 400 |

Both rejoin within a second of the boot with no gap and no missing slot. The restarted node opens
the 30 slots it missed late, takes 29 of them from Chain Sync after one cap jump and decides the
rest itself (`backlog_paths` fast 18, gadget 1); it emits 101 blocks again from its stores
(`reemitted`). The late joiner opens every past slot late (100, below B = 232) and takes all
100 from Chain Sync. Between the boot and heal + 5 s 62 `range-vote` messages were sent, two
to each of 31 peers, which fits PF-N5 (the joiner signs and sends one range over all past
slots before its first chain cert); the record does not attribute messages to senders, and 31
`range-vote` messages were also sent before the boot, so the attribution is inferred. The other
validators are unaffected: at most 8 slots open at any of them, no Coda.

## 7. Memory and wall time

Peak resident memory of the process (`/usr/bin/time`, maximum resident set) and wall time per
job. The S6 and S8 jobs run three and two scenarios in one process; their peak is that of the
process. Baseline: the "peak memory" columns of its tables.

| job | peak memory: baseline / here | wall time |
|---|---|---|
| S1 n = 32 | 0.7 GB / 0.6 GB | 11 s |
| S1 n = 190 | 13.7 GB / 13.7 GB | 54 s |
| S4 n = 32, K = 300 (stub, stub +50 ms, ML-DSA-sized, ML-DSA-sized +50 ms) | 1.0 GB / 1.0 GB each | 35 to 51 s |
| S4 n = 32, K = 2 000 | 1.6 GB / 1.7 GB | 68 s |
| S4 n = 32, K = 10 000 | 3.9 GB / 2.9 GB | 229 s |
| S4 n = 190, stub | 8.7 GB / **15.0 GB** | 413 s |
| S4 n = 190, ML-DSA-sized | 37.1 GB, growing / 15.0 GB, flat | 603 s |
| S5 n = 32, K = 300 (three variants) | 1.0 GB / 1.0 GB | 49 s |
| S5 n = 32, K = 1 000 | 1.4 GB / 1.4 GB | 97 s |
| S5 n = 32, K = 2 000 | 2.0 to 2.8 GB / 2.8 GB | 245 s |
| S5 n = 190 (stub, ML-DSA-sized) | 5.9 GB / 5.9 GB | 234 to 237 s |
| S6 n = 32 | no baseline / 0.5 GB | 35 s |
| S8 n = 32 | no baseline / 0.7 GB | 55 s |

**The S4 run at n = 190 with stub votes peaks at 15.0 GB against 8.7 GB in the baseline**
(`S4-stall_K300--n190-stub-seed1.json`). The record places the growth in the catch-up: the
high-water mark is 3.76 GB at the heal and 14.61 GB at caught up, 1.44 s later, and moves little
afterwards. Inferred, not traced at n = 190: it is the Coda burst of §3.3 (84 million messages
in that phase, whose cause was traced at n = 32) held in the simulator's queues. This is
simulator memory, not a measure of a node's memory, but it sets what a run at n = 190 needs:
15 GB for a 300-slot stall with either signature size. The ML-DSA-sized run, which in the
baseline grew without bound, now peaks at the same 15.0 GB. Memory still grows with K at n = 32
(1.0, 1.7, 2.9 GB for K = 300, 2 000, 10 000; at the heal 0.42, 0.47, 0.69 GB, the rest after
it), less than in the baseline at K = 10 000.

## 8. Open slots against the gate width

| scenario | n | B | `max_open` |
|---|---|---|---|
| S1 | 32 / 190 | 232 / 1 186 | 8 / 8 |
| S4 | 32 | 232 | 232 at every node (the gate is full during the stall) |
| S4 | 190 | 1 186 | 308 (300 stall slots plus the steady-state 8; the gate never binds) |
| S5 | 32 | 232 | 233 to 234 at the cut-off nodes (see §4), 8 or 9 at the others |
| S5 | 190 | 1 186 | 307 at the cut-off nodes |
| S6 | 32 | 232 | 9, 16, 17 |
| S8 | 32 | 232 | 37 (restart), 108 (late join), at the affected node |

The gate binds only in a stall longer than B·τ: at n = 32 that is 23.2 s, so every stall run at
n = 32 declines, while at n = 190 (118.6 s) a 300-slot stall declines nothing and the backlog is
decided entirely by opened slots whose late empty-outcome messages travel as ranges. The
book-and-decline path at n = 190 is therefore not measured by these runs (see §10).

## 9. How to reproduce

Build the test binary once (`cargo test --release -p monad-pq-node --test eval --no-run`) and
run it under a memory cap. Common to all runs: `EVAL_NETWORK=global EVAL_SEEDS=1
EVAL_CATCHUP_STEP_MS=20 EVAL_LABEL=fixed-schedule`, a directory in `EVAL_OUT`, and the test
filter with `--exact --nocapture --test-threads 1`.

| rows | test | parameters |
|---|---|---|
| S1 | `scenarios::s1_steady` | `EVAL_SIG=ml-dsa-44-sized`, and `EVAL_N=32 EVAL_SLOTS=300` or `EVAL_N=190 EVAL_SLOTS=60 MCP_SIM_THREADS=16` |
| S4, n = 32 | `scenarios::s4_stall` | `EVAL_N=32 EVAL_STALL_K=<K> EVAL_POST_SLOTS=600` |
| S5, n = 32 | `scenarios::s5_minority` | `EVAL_N=32 EVAL_STALL_K=<K> EVAL_POST_SLOTS=600` (2 000 at K = 2 000) |
| S4 and S5, n = 190 | as above | `EVAL_N=190 EVAL_STALL_K=300 EVAL_POST_SLOTS=300 MCP_SIM_THREADS=16 PQ_SIM_SCHEME=d33_hollow` (`EVAL_POST_SLOTS=900` for S4 with ML-DSA-sized votes) |
| S6 | `scenarios::s6_silent_and_mute` | `EVAL_N=32` |
| S8 | `scenarios::s8_restart_and_late_join` | `EVAL_N=32` |
| ML-DSA-sized | | add `EVAL_SIG=ml-dsa-44-sized` |
| heal +50 ms | | add `EVAL_HEAL_OFFSET_MS=50` |
| §3.4, seeds | `scenarios::s4_stall` | `EVAL_N=32 EVAL_STALL_K=300 EVAL_POST_SLOTS=600` with `EVAL_SEEDS=1,2,3`, on this code and on the baseline code |
| §3.4, withhold test | `scenarios::s4_stall` | as above with `EVAL_SEEDS=1 EVAL_WITHHOLD_MS=150` |

The n = 32 jobs ran four at a time with `MCP_SIM_THREADS=3`; results do not depend on the engine
or the thread count (`params.engine` records it). The n = 190 jobs ran one at a time; each needs
about 15 GB (S4) or 6 GB (S5) and 4 to 10 minutes on 16 cores. The gate width, open lead,
clock-skew bound and book window are the node's defaults and are not set. Records are
deterministic: a rerun with these parameters must reproduce every field apart from wall time,
memory and the engine field. `python3 monad-pq-node/tests/eval/compare.py
docs/pq-eval-data/fixed-schedule` tabulates them. The records of §3.4 under `post-heal/` carry
the label `diag` (this code) and `baseline` (the baseline code) instead of `fixed-schedule`;
the seed 1 run of this code under that label differs from the record in the parent directory
only in label, wall time and memory, and is not stored twice.

## 10. Limits of this evaluation

- **One seed** (seed 1) for every row but one: S4 at n = 32, K = 300, stub votes, on the grid,
  has seeds 1, 2 and 3 on this code and on the baseline code (§3.4). The baseline shows seed
  spreads of tens of percent in fault scenarios (S5 at K = 2 000: 54 to 67 s), and n = 32 has
  one vote of slack under f faults. The regression at S5 n = 190 with ML-DSA-sized votes
  (+380 ms) needs a second seed before it is read as a property of the code. The Coda slots
  after the heal at n = 32 are traced to the base (§3.4); how often the loop is entered and how
  long it lasts varies strongly with the seed (0 to 101 Coda slots after the backlog in three
  seeds).
- **n = 190 runs the fault scenarios on `d33_hollow`**: their DA byte meters read low, as in the
  baseline. At n = 190 the stall is shorter than B·τ, so the decline book and the gate's limit
  are not exercised at production size; a stall of more than 1 186 slots (about 2 minutes) at
  n = 190 would be needed.
- **No rerun of S3 (loss), S7 (equivocation) or S9 (scale)**; S6 and S8 were run at n = 32 only
  and have no baseline to compare with.
- **The prototype's own evaluation** of the fixed schedule on the earlier PQ stack is not
  comparable figure by figure: it used its own catch-up (`Status` beacons and serving instead of
  Chain Sync and State Sync) and a different stand-in for the network and the node.
- **Signature time is not charged**: no CPU time for signing, verifying or encoding. A range
  vote is signed once per deadline and per run during a stall; that cost is not in these
  figures, nor is the verification of received ranges.
- No per-slot record: the empty-slot counts after the heal are derived (§1), the time and slot of
  each Coda decision after the heal are not in the records (the trace of §3.4 was made from the
  runs' logs, not from the records), and peak per-node rates are not available
  (`EVAL_SAMPLE_MS` was not set).
- The baseline's own records are not in the tree, except the three S4 runs at n = 32, K = 300,
  stub, rerun on the baseline code for §3.4 (`post-heal/baseline/`). For every other row the
  comparison is limited to the figures the baseline document states, and per-kind and per-phase
  traffic after the heal cannot be compared. The baseline document's "empty slots after heal"
  does not match the derivation of §1 on the one record that allows a check (§3.1).
- Explanations marked "inferred" were not traced in the code or by a dedicated run.
