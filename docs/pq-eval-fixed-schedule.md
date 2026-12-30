# Fixed slot schedule: three-way evaluation against the window conductor

This report measures three versions of the Quantum Cadence node on the evaluation suite
(`monad-pq-node/tests/eval/`, parameters and metrics in its `README.md`), with the same suite,
the same network model, the same seeds and the same commands.

**Revisions.** All three are built on `mcp-dev` at d6da7fb8f, and every figure of this report
was measured on it (2026-12-29).

- **M**, the *window conductor*: `mcp-dev` at d6da7fb8f as it is. Slots are grouped in windows
  of 100. The validators agree on the first deadline of every window after the first by a
  Coda-based agreement (message kinds `window-coda` and `window-finalized`); a window opens
  when its agreement halts, and a validator gives its input once it has completed the window
  before past its sync boundary of 80 slots. At most 120 slots are open.
- **M+**, the *window conductor with the two changes*: the remote branch
  `mcp-dev-claude-sync-fallback`, three commits on d6da7fb8f. The first is a prerequisite in
  the repeater (a keyed message replaces its predecessors). The other two are the changes:
  1. Cumulative sync votes. A chain vote and a state vote count for every cap below them, and
     Chain Sync and State Sync cast one vote per run of slots that chains or executes in one
     step, not one per slot (F-cs-cumulative and F-ss-cumulative in
     `docs/pq-node-api/findings.md`).
  2. The fallback on demand. A validator that finalized a slot before it started Coda starts
     Coda for that slot only when a Coda message of another validator asks for it
     (P-fallback-on-demand in the same file).

  The rule of change 2 is not applied to the Coda of the window deadline agreement. That
  agreement has one instance per window, and a validator that has not finalized a window may
  be unable to give its input, so nobody is sure to ask.
- **P**, the *fixed schedule* (`docs/pq-fixed-schedule.md`): d6da7fb8f with the fixed slot
  schedule and the same two changes. Slot s has the deadline `D_s = 200 ms + s·τ` for good; a
  slot that is not open at its deadline is declined and decided empty.

The two changes are in components of the base (Chain Sync, State Sync, the slot consensus), not
in a conductor. M against M+ shows what they buy on the window conductor. M+ against P compares
the two conductors with the same components below them.

Earlier versions of this report compared two versions only (M and P), and before that an
earlier conductor on an earlier base; none of the figures of the latter is kept.
`docs/pq-eval-baseline.md` holds reference figures of the node that were not taken for this
report. It is not the baseline of this report: M is measured here.

**Records.** Under `docs/pq-eval-data/fixed-schedule/`, in `M/`, `Mplus/` and `P/` with the
same file names (`<scenario>--n<n>-<sig>-seed<seed>.json`) and the same sub-directories:

| directory | runs |
|---|---|
| `M/`, `Mplus/`, `P/` | S1, S3, S5 to S8, and S4 with 600 slots after the heal (300 at n = 190 with stub votes, 900 with ML-DSA-sized votes) |
| `long/` | S4 with 600 + K slots after the heal (n = 190: 600) |
| `series/` | the runs of `long/` with `EVAL_SAMPLE_MS` and without the catch-up probe, for the time series of §4 (and S4 at n = 190 with ML-DSA-sized votes, 900 slots after the heal); thinned, see §10 |
| `series-K2000-seeds23/` | the `series/` run at K = 2 000 on seeds 2 and 3 (§4.5); thinned |
| `series-withhold150/`, `withhold150/` | S4 with `EVAL_WITHHOLD_MS=150`, with samples and without |
| `sampled/` | S4 with `EVAL_SAMPLE_MS=1000` and the catch-up probe |
| `s1-n190-300slots-hollow/` | S1 at n = 190 for 300 slots on `d33_hollow`, with a warm-up checkpoint |

With `D=docs/pq-eval-data/fixed-schedule`, `python3 monad-pq-node/tests/eval/compare.py $D/M
$D/Mplus $D/P` tabulates the suite's figures of the three, and
`python3 monad-pq-node/tests/eval/stall.py $D/M/series $D/Mplus/series $D/P/series` the figures
of §4. Either script also takes two of the directories.

In every table a cell `a / b / c` is M / M+ / P. A cell with one value holds for all three.

## Summary

M and M+ answer a full stall in the same way, P in another, and the suite's latency, on-time
and recovery figures of S4 measure that difference between the conductors and nothing else
(§2). The table gives what can be compared. n = 32, K = 300, stub votes, seed 1 unless stated.

| quantity | M | M+ | P | section |
|---|---|---|---|---|
| steady state: on time, latency p50 / p99 ms (n = 32, ML-DSA-sized) | 100 %, 4.0 / 107.5 | 100 %, 4.0 / 107.5 | 100 %, 4.0 / 107.6 | §3 |
| steady state: messages per second and validator at n = 190 | 12 718, of them 22.8 % for the window agreement | 12 718, of them 22.8 % | 9 824 | §3 |
| stall: Mbit/s, messages per second and validator | 0.68, 2 055 | 0.62, 2 014 | 0.38, 656 | §4.3 |
| stall at n = 190, ML-DSA-sized: Mbit/s per validator | 227.4 | 227.4 | 66.5 | §4.3 |
| `coda` messages sent during the stall, K = 300 / 2 000 / 10 000 | 38 688 / 249 984 / 1 241 984 | 0 / 0 / 0 | 0 / 0 / 0 | §4.4 |
| empty slots a stall of K slots leaves (no seal–Coda loop) | 46 to 49 | 46 to 49 | K − 1 to K + 2 | §4.1 |
| slot numbers behind the natural schedule after the stall | K·τ − 4.3 s for good: 25.8 s, 195.7 s, 995.7 s for K = 300, 2 000, 10 000 | the same | none | §4.1 |
| first signed header sent after the heal | within 100 ms | within 100 ms | within 100 ms | §4.2 |
| non-empty blocks 60 s after the heal, seeds 1 / 2 / 3 | 574 / 605 / 646 | 574 / 605 / 646 | 611 / 648 / 646 | §4.2 |
| the first second after the heal, stub votes: Mbit/s per validator, K = 300 / 2 000 / 10 000 | 15.0 / 15.0 / 15.1 | 12.6 / 13.1 / 13.1 | 14.5 / 14.2 / 11.8 | §4.3 |
| the same in messages per second and validator | 16 962 / 14 194 / 14 299 | 10 967 / 9 234 / 9 245 | 4 256 / 4 150 / 6 126 | §4.3 |
| the same with ML-DSA-sized votes, K = 300, n = 32 / 190: Mbit/s per validator | 115 / 1 003 (the uplink carries 1 000) | 114 / 990 | 36 / 169 | §4.3, §4.6 |
| the same with stub votes at n = 190, K = 300: Mbit/s per validator | 62 | 45 | 39 | §4.6 |
| `coda` messages sent in the first second after the heal | 186 806 | 35 898 | 36 394 | §4.4 |
| `chain-vote` and `state-vote` messages per validator in the first second after the heal | 1 668 | 217 | 403 | §4.3 |
| S4 configurations of nine that enter the seal–Coda loop | 7 | 6 | 6 (three of them for 2.5 to 7 s) | §4.5 |
| stall at n = 190, ML-DSA-sized: non-empty blocks 60 s after the heal | 582 | 640 | 639 | §4.6 |
| S5 recovery at n = 32, seeds 1 / 2 / 3, ms | 4 806 / 7 434 / 4 264 | 4 799 / 5 492 / 3 821 | 5 934 / 5 492 / 3 810 | §5 |
| S5 recovery at n = 190, stub / ML-DSA-sized, ms | 4 395 / 4 403 | 4 390 / 4 388 | 5 210 / 5 227 | §5 |
| S3 with 10 % loss: non-empty slots, on time of 300, latency p99 ms | 221, 300, 573 | 202, 298, 616 | 223, 300, 573 | §3 |
| simulator memory, S4 at n = 190, stub / ML-DSA-sized | 5.8 / 9.1 GB | 5.6 / 8.6 GB | 5.0 / 8.0 GB | §8 |

### What the two changes buy on the window conductor (M → M+)

- **No change** in steady state: latency, on-time and bytes are equal, and M+ sends one message
  more per slot at n = 32 (7 145 against 7 144). No change in what a stall costs: the same 46 to
  49 empty slots, the same permanent shift of the slot numbers, the same messages of the window
  agreement. No change in S1, S3 with 1 % loss, S6 *proposers*, S7 and S8.
- **Better: `coda` messages.** None during a stall (M: 38 688 at K = 300 and 1.24 million at
  K = 10 000, growing with K). In the first second after the heal 0.12 to 0.28 of M's (35 898
  against 186 806 in seed 1; 1.7 against 8.4 million at n = 190 with stub votes).
- **Better: sync votes after the heal.** `chain-vote` and `state-vote` messages per validator in
  the first second after the heal are 0.11 to 0.17 of M's at K = 300 (217 against 1 668 in
  seed 1) and 0.31 to 0.32 at K = 2 000 and 10 000. At n = 190 with ML-DSA-sized votes, where
  one block is emitted in that second, they are equal (434).
- **Better: the first second after the heal in total.** 0.60 to 0.69 of M's messages in all
  nine S4 configurations, and 0.73 to 0.87 of its bytes with stub votes (12.6 against
  15.0 Mbit/s per validator in seed 1; 45 against 62 at n = 190).
- **Not better: the first second with ML-DSA-sized votes.** 114 against 115 Mbit/s per validator
  at n = 32 and 990 against 1 003 at n = 190. 95 to 97 % of those bytes at n = 190 are `vote`
  and `path-vote` messages of the open window, which neither change touches. At n = 190 M+
  emits one block in that second, as M does.
- **Better in one run: the seal–Coda loop at n = 190 with ML-DSA-sized votes.** M enters it for
  33 s (61 Coda slots, 104 empty slots); M+ does not (4 and 46) and has 640 non-empty blocks
  60 s after the heal against 582. One seed; why M+ stays out was not traced. In the other
  eight S4 configurations and at K = 2 000 on seeds 2 and 3 M+ is in the loop exactly where M
  is, with the same Coda slots and empty slots to within one.
- **Mixed, one seed each: S5 recovery.** Shorter in seed 2 (5.49 against 7.43 s), in seed 3
  (3.82 against 4.26 s) and at K = 2 000 (57.8 against 82.7 s); equal within 16 ms in the other
  runs at K = 300; longer at K = 1 000 (15.65 against 14.96 s). Not traced.
- **Worse, one seed, not traced: S3 with 10 % loss.** 202 non-empty slots against 221, 298 of
  300 slots on time against 300, latency p50 / p99 / max 379.0 / 615.8 / 931.9 ms against
  304.4 / 573.3 / 633.0 ms, 608 lanes lost against 455, and Coda records in views 1 and 2 (11
  and 19) where M has none beyond view 0. P, which has the same two changes, reads like M in
  this run (§3).
- **Worse, one seed, not traced: S6.** *mute*: latency p50 492.8 against 482.9 ms (P: 492.7).
  *coda-mute-leader*: 255 slots on time against 265, latency p50 483.7 against 457.3 ms, p99
  1 368.0 against 1 362.5 ms, 810 lanes lost against 807 (P: 266, 455.8, 1 363.1, 803).
- **Memory.** Equal within 4 % except the stall runs at n = 190, where M+ needs less (5.6
  against 5.8 GB with stub votes, 8.6 against 9.1 GB with ML-DSA-sized votes).

### What remains different between M+ and P

With the two changes on both sides the differences are those of the conductors.

- **Empty slots against a permanent shift.** A stall costs M+ 46 to 49 empty slots whatever its
  length and moves every later deadline by the stall's length less 4.3 s, for good. It costs P
  one empty slot per slot of the stall, and no deadline moves.
- **Steady state.** Latency, on-time and paths are equal. M+ sends the messages of the window
  agreement in addition: 14.4 % of its messages at n = 32 and 22.8 % at n = 190 (12 718 against
  9 824 messages per second and validator); in bytes 0.2 to 3.1 %.
- **Traffic during a stall.** P sends a third of M+'s messages (656 against 2 014 per second and
  validator at n = 32; 3 736 against 12 023 at n = 190) and 0.56 to 0.62 of its bytes with stub
  votes, 0.29 with ML-DSA-sized votes (66.5 against 227.4 Mbit/s per validator at n = 190). On
  M+ 93 to 95 % of the messages of a stall are `vote` repeats of the open window.
- **The first second after the heal.** P sends 0.37 to 0.45 of M+'s messages at n = 32 and
  K ≤ 2 000, 0.66 at K = 10 000 and 0.29 to 0.30 at n = 190. In bytes with stub votes P sends
  more at n = 32 and K ≤ 2 000 (1.08 to 1.16 of M+'s; the excess is DA, the proposals of the
  slots after the heal) and less at K = 10 000 (0.90) and at n = 190 (0.87). With ML-DSA-sized
  votes P sends 36 against 114 Mbit/s per validator at n = 32 and 169 against 990 at n = 190,
  where M+'s validators come within 1 % of their uplink for that second and emit one block in
  it. `coda` messages are equal within 26 % (0.80 to 1.17 of M+'s).
- **Recovery of production.** All three send signed headers within 100 ms of the heal and emit
  10 blocks per second from one second on (M and M+ at n = 190 with ML-DSA-sized votes emit
  one block in the first second). Non-empty blocks 60 s after the heal are equal within 4
  where neither is in the seal–Coda loop for long (seed 3; n = 190 with either signature
  size; the withhold margin; K = 2 000 on seed 3); elsewhere P has 26 to 76 more, and the
  difference follows the loop.
- **The seal–Coda loop** (F-seal-coda-loop). Each enters it in 6 of the 9 S4 configurations, P
  in three of them for 2.5 to 7 s. P is in it alone in seed 3 (3.8 s) and at n = 190 with
  ML-DSA-sized votes (7 s); M+ alone in seed 2 and off the grid, and at K = 2 000 apart from
  P's 2.5 s. In seed 1 it costs M+ 70 and P 37 empty slots. The loop is the base's, and which
  runs enter it was not traced.
- **S5.** Recovery at n = 32, K = 300: equal in seeds 2 and 3 and off the grid (within 11 ms);
  M+ is 1.1 s shorter in seed 1 and 0.6 s shorter with ML-DSA-sized votes. At n = 190 M+
  recovers 0.8 s sooner (one seed per signature size). At K = 1 000 M+ is 14.8 s shorter, at
  K = 2 000 P is 7.0 s shorter (one seed each). During the cut-off P sends two thirds of M+'s
  messages.
- **S3, S6, S7, S8.** S3 with 1 % loss, S6 *proposers*, S6 *mute*, S7 and S8 are equal. In S3
  with 10 % loss and in S6 *coda-mute-leader* M+ is worse than P (one seed, not traced; see
  above). M+ sends 15 to 31 % more messages per slot than P in S6 and S7.
- **Memory of the simulator.** Equal within 6 % without a stall and in the stall runs at n = 32,
  K = 300. P needs more for the long stalls (2.3 against 2.1 GB at K = 2 000 and 7.2 against
  6.4 GB at K = 10 000 in the `long/` runs) and less at n = 190 (5.0 against 5.6 GB with stub
  votes, 8.0 against 8.6 GB with ML-DSA-sized votes).

### Where each is better

| | M → M+ | M+ against P |
|---|---|---|
| equal | steady state; empty slots and shift after a stall; window-agreement messages; S1, S3 at 1 %, S6 *proposers*, S7, S8; the stall traffic within 9 % of the bytes and 2 % of the messages; the loop in 10 of 11 runs | steady-state latency, on-time and bytes; first signed header after a heal; `coda` messages after a heal; payload over equal time without the loop; S3 at 1 %, S6 *proposers* and *mute*, S7, S8; S5 catch-up bytes; S5 recovery in seeds 2 and 3 |
| better | M+: `coda` messages during and after a stall; sync votes after a heal; messages and stub-vote bytes of the first second; the loop at n = 190 with ML-DSA-sized votes (one seed); memory at n = 190 | P: messages in steady state; traffic during a stall; messages of the first second after the heal; bytes of that second with ML-DSA-sized votes and at n = 190; the slot number stays a function of time; memory at n = 190. M+: empty slots after a stall; S5 recovery at n = 190 (one seed per signature size); memory at K = 2 000 and 10 000 |
| worse | M+: S3 at 10 % loss; S6 *mute* and *coda-mute-leader* latency; S5 at K = 1 000 (one seed each, not traced) | M+ against P: S3 at 10 % loss, S6 *coda-mute-leader* (one seed each, not traced) |
| mixed | S5 recovery | the seal–Coda loop; S5 recovery at K = 300 seed 1, K = 1 000 and K = 2 000; stub-vote bytes of the first second after the heal |
| not comparable | none: M and M+ number the slots in the same way, and every figure compares | `recovery_ms`, `latency_ms`, `on_time_all`, `missing` and `first_on_time` of S4 (§2, §4.7); `max_open` |

## 1. Setup

**Network.** The global WAN (`EVAL_NETWORK=global`): ten public-internet regions, stake heavy in
Europe and North America (`eu_na_heavy`: 45 % of the validators in Europe (Frankfurt, Amsterdam,
London), 40 % in North America (New York, Chicago, Los Angeles) and 15 % at the edge (Singapore,
Tokyo, Sydney, São Paulo); the longest one-way delay is 187.5 ms, Singapore to São Paulo),
Δ = 200 ms, τ = 100 ms, jitter up to 3 ms, clock
offsets normal(0, 4 ms) per validator, a 1 Gbit/s serial uplink per validator, no loss (S3 adds
it). 5 lanes, seal lead L = Δ, repeater interval 2Δ backing off to 4Δ. Times are virtual time.
All runs on seed 1, except S4 and S5 at n = 32, K = 300, stub votes, and the time series of S4
at K = 2 000, which were run on seeds 1, 2 and 3 on all three versions.

**Jobs.** 35 jobs per version with identical parameters (§10), 10 more per version for the time
series of §4, and one more for the time series at K = 2 000 on seeds 2 and 3. Every job of the
three versions exited 0 under a memory cap of 24 GB; none was shrunk. No run panicked or failed
the agreement check; no record has a gap, an invalid proposal or a vote equivocation.
`backlog_missing` is 0 in every record but the two S4 runs of M and of M+ at K = 2 000 and
10 000 with 600 slots after the heal, which end before the slot numbers due by the heal have had
their turn (§2); their `long/` runs have 0.

**Fixed-schedule parameters.** The node's defaults, as recorded in every P record's `params`:

| n | gate width B (`gate_width`) | book window W (`book_window`) | open lead (`open_lead_ms`) | clock-skew bound (`clock_skew_bound_ms`) |
|---|---|---|---|---|
| 32 | 236 | 1 024 | 600 ms | 400 ms |
| 190 | 1 190 | 2 380 | 600 ms | 400 ms |

The records of M and M+ have no such parameters; they have at most 120 slots open, and their
`max_open` reads 100 to 120 in every run, the steady state included (200 at the late joiner of
S8). (`params.lead_ms` = 200 ms in the records is the seal lead L, not the open lead.)

**What the model includes and leaves out.** The caveats of `docs/pq-eval-baseline.md` ("What the
figures include") apply to all three:

- The DA is the real `monad-mcp-da` v2 stack. With `d33` (all n = 32 runs and S1 at n = 190 for
  60 slots) chunks carry the encoded data. With `d33_hollow` (S4 and S5 at n = 190, S1 at n = 190
  for 300 slots) the uplink charges the real sizes but the byte meters of `da-chunk` and
  `da-signed-header` read low.
- Proposals are small: at most 4 KiB per lane, part of the lanes empty. The traffic figures are
  those of consensus and control traffic, not of block throughput.
- Signatures are a size model only. With `EVAL_SIG=ml-dsa-44-sized`, `vote`, `path-vote` and, on
  P, `range-vote` and `range-path-vote` carry 2 420 bytes of signature (one per message).
  `Finalized`, `RangeFinalized`, Coda messages, the window agreement's messages and Chain Sync
  and State Sync votes carry none. No CPU time is charged for signing, verifying or encoding.
- Not modelled: transport authentication, packet headers, fragmentation, downlink capacity,
  bursty loss, time-varying routes. The suite connects the nodes at the level of wire messages.

**Terms.**

- *Heal*: the end of the fault (S4, S5) or the boot (S8).
- *Natural deadline*: `D_s = 200 ms + s·τ`. The suite measures against it on all three.
- *Emitted*: a validator emits a block when Chain Sync hands the slot, in slot order and with
  its payloads, to the ledger. *Blocks emitted* at a time is `ledger_records / n` of the
  checkpoint at that time, the mean over the validators.
- *Behind the natural schedule*: the slots with `D_s` at or before a time, less the blocks
  emitted by then; times τ it is a duration.
- *Proposals disseminated*: `da-signed-header` messages sent, divided by n − 1 (a proposer sends
  its signed header to every other validator once). A proxy for payload entering the chain.
- *Empty slot*: finalized with every lane ⊥ (`slots.empty`). *Coda slots*: ledger records with
  path Coda divided by n (`paths.coda / n`).
- *Seal–Coda loop*: F-seal-coda-loop of `docs/pq-node-api/findings.md` (§4.5).

## 2. What is comparable

**What each conductor does with a full stall.** During a stall neither half has a quorum, so no
slot is decided on any version.

- On P the clock keeps opening slots until B are open and declines every later one at its
  deadline. After the heal the K slots of the stall are decided empty, from a few range
  messages, within 0.5 to 1.3 s; the slot due at the heal is the next one worked on. The stall
  costs K slot numbers; no deadline moves.
- On M and M+ the window that was open when the stall began (slots 0 to 99, the stall beginning
  at slot 50) stays open; no later window gets a deadline, since its agreement needs a quorum.
  After the heal the rest of that window, whose deadlines have passed, is decided (48 or 49
  blocks within the first second, 46 to 49 of the window's slots empty), and the next windows
  get their first deadlines by agreement, after the heal. The slot that the natural schedule
  has due at the heal is produced about a stall length later. No slot number is skipped and no
  slot stays undecided; every deadline after the stall is later than `D_s`.

**M against M+: every figure compares.** The two number the slots in the same way and shift the
deadlines by the same amount (25.8 to 25.9 s after a 300-slot stall on both, §4.1), so the
suite's own figures of S4 can be read side by side for them (§4.7), as can every figure of §4.

**M and M+ against P: consequence for the suite's figures.** `latency_ms`, `on_time_all`,
`first_on_time`, `missing` and `recovery_ms` are taken against `D_s`. On the window conductor
after a stall of K slots every later slot is (K·τ − 4.3 s) late by that measure, so its
`latency_ms` p50 is the shift (25.8 s after a 30 s stall), `on_time_all` counts the 51 slots
before the fault, `first_on_time` is never reached, `recovery_ms` is the time until slot numbers
0 to `heal_slot` are emitted, which is the shift, and `missing` counts slots whose turn has not
come when the run ends. None of this says that the window conductor produces blocks late or
slowly: it produces 10 blocks per second again within a second of the heal (§4.2). On P the
same fields read well because the K empty slots count as emitted and on time once the backlog
is decided; `recovery_ms` there is the time to decide K empty slots. Neither set describes how
fast payload is finalized again.

**Quantities that mean the same on all three**, derived from the `phases` checkpoints
(`stall.py`, suite README "Stalls on two slot numberings"):

| quantity | source | comparable |
|---|---|---|
| blocks emitted as a function of time since the heal | `ledger_records / n` at samples | yes |
| proposals disseminated as a function of time | `da-signed-header` sends / (n − 1) | yes, as a proxy: a disseminated proposal can still lose its lane |
| non-empty blocks at a time | blocks emitted − `slots.empty`, once the emitted blocks have passed `timing.last_empty_slot` | yes from that time on; a lower bound before |
| time of the first signed header sent after the heal | first sample with a new `da-signed-header` | yes, to the sample step of 100 ms; it does not tell a proposal for a slot of the backlog from a later one |
| time from which production is steady | first sample from which each of the next 5 s has at least 9.5 blocks and proposals at 90 % of the run's final rate | yes |
| empty slots, lanes committed and lost at the end of runs of equal virtual length | `slots.empty`, `lanes` | yes, with one bias: the suite classifies slots below the measured count only. P emits 20 or 21 blocks more in the 2 s tail of a run, which are in "blocks emitted" and in no other count; the blocks of M and M+ all have slot numbers below it |
| traffic per interval, shares by kind | `sent_bytes`, `sent_messages` at checkpoints | yes |
| Coda slots, highest Coda view | `paths.coda`, `coda_views`, `nodes[].max_coda_view` | yes |
| how far the slot numbers are behind the natural schedule | slots due − blocks emitted | yes; it is what the window conductor loses and P does not |
| simulator memory | `/usr/bin/time`, `phases[].hwm_kb` | a rough proxy only: it is the memory of one process that simulates n validators and their message queues |

**Not available.** The records have no per-slot list and no seal times: there is no latency from
seal to emission, no time of the first non-empty block as such, and no count of lanes over time.
The time by which the last empty slot is passed and the proposals disseminated stand in for
them. The suite's Rust code was not changed to add them, so that all three run the same suite.

**A defect of one checkpoint.** With the catch-up probe (`EVAL_CATCHUP_STEP_MS`, set in the jobs
of the main set, as in the suite's documented use) the `heal+5s` checkpoint is taken after the
probe. The probe runs until the backlog is emitted or for 10 s. On the S4 runs of M and M+, and
on all three in S5 at K = 1 000 and 2 000, it runs the full 10 s, and `heal+5s` then holds the
state at heal + 10 s. The figures of §4 are therefore from the `series/` runs, taken without the
probe; they reproduce every other field of the `long/` records.

Scenarios without a moved deadline (S1, S3, S5, S6, S7, S8) are compared by the suite's own
figures.

## 3. Steady state and loss (S1, S3)

No faults.

| run | slots, on time, fast path | latency p50 / p99 / max, ms | Mbit/s per validator | messages per slot | `window-*` share on M and on M+: messages / bytes |
|---|---|---|---|---|---|
| n = 32, stub, `d33`, 300 slots | 300, 100 %, 100 % | 3.4 / 107.1 / 108.9 ; 3.4 / 107.1 / 108.9 ; 3.4 / 107.2 / 108.5 | 6.052 / 6.052 / 6.017 | 7 144 / 7 145 / 6 118 | 14.4 % / 0.59 % |
| n = 32, ML-DSA-sized, `d33`, 300 slots | 300, 100 %, 100 % | 4.0 / 107.5 / 109.5 ; 4.0 / 107.5 / 109.5 ; 4.0 / 107.6 / 109.5 | 17.978 / 17.978 / 17.942 | 7 144 / 7 145 / 6 118 | 14.4 % / 0.20 % |
| n = 190, ML-DSA-sized, `d33`, 60 slots | 60, 100 %, 100 % | 14.4 / 115.6 / 117.8 | 83.577 / 83.577 / 83.576 | 185 098 / 185 098 / 184 440 | 0.4 % / 0.00 % (60 slots: less than one window) |

Steady rate at n = 190 over 200 slots after a warm-up of 100 (`d33_hollow`, the `warmup` and
`measured` checkpoints of `s1-n190-300slots-hollow/`):

| votes | Mbit/s per validator | messages per second and validator | of them `window-coda`, `window-finalized` (M ; M+) | `window-*` share on M ; M+: messages / bytes | latency p50 / p99 / max, ms |
|---|---|---|---|---|---|
| stub | 10.62 / 10.62 / 10.30 | 12 718 / 12 718 / 9 824 | 2 390, 505 | 22.8 % / 3.07 % | -0.4 / 110.7 / 116.6 ; -0.4 / 110.7 / 116.6 ; -0.4 / 110.7 / 116.5 |
| ML-DSA-sized | 83.30 / 83.30 / 82.99 | 12 689 / 12 689 / 9 832 | 2 354, 503 | 22.5 % / 0.39 % | 2.9 / 114.1 / 121.8 |

- **M and M+ are equal** in every figure of these runs but one: M+ sends 7 145 messages per slot
  at n = 32 where M sends 7 144.
- **Against P**, latency, on-time and path figures are equal. Every message kind other than the
  two of the window agreement has the same count per slot on all three (n = 32, stub: `vote`
  995, `path-vote` 993, `finalized`, `chain-vote` and `state-vote` 992, `da-chunk` 1 027,
  `da-signed-header` 129 per slot). M and M+ send in addition 828 `window-coda` and 198
  `window-finalized` messages per slot at n = 32 and 2 895 messages per second and validator at
  n = 190: the cost of agreeing on the deadlines of each window. In bytes it is 0.33 Mbit/s per
  validator at n = 190 with stub votes. On P no slot is declined (`declined_max` 0), at most 8
  slots are open at once against B = 236 and 1 190, and no range message is sent.
- The cumulative sync votes do not show in steady state: a slot chains and executes by itself,
  and each costs one chain vote and one state vote on all three.

**Loss (S3)**, n = 32, stub votes, 300 slots:

| scenario | non-empty slots | on time | fast / Coda / gadget % | latency p50 / p99 / max, ms | lanes lost (of correct-occupied) | Coda records by highest view | Mbit/s per validator | messages per slot |
|---|---|---|---|---|---|---|---|---|
| S3, loss 1 % | 300 / 300 / 300 | 300 / 300 / 300 | 96.4 / 0.0 / 3.6 ; 96.6 / 0.0 / 3.4 ; 96.2 / 0.0 / 3.8 | 8.6 / 305.1 / 433.5 ; 8.4 / 305.2 / 434.4 ; 9.3 / 306.6 / 433.9 | 0 / 0 / 0 of 1236 | none ; none ; none | 6.281 / 6.271 / 6.257 | 7190 / 7190 / 6185 |
| S3, loss 10 % | 221 / 202 / 223 | 300 / 298 / 300 | 63.0 / 19.0 / 18.0 ; 59.8 / 25.4 / 14.8 ; 61.7 / 20.1 / 18.3 | 304.4 / 573.3 / 633.0 ; 379.0 / 615.8 / 931.9 ; 308.5 / 573.3 / 644.8 | 455 / 608 / 451 of 1236 | 0: 1824, none: 1 ; 0: 2413, 1: 11, 2: 19 ; 0: 1924, none: 1 | 5.984 / 5.386 / 5.994 | 8435 / 8062 / 7053 |

- **1 % loss.** The three are equal (latency p50 8.6 / 8.4 / 9.3 ms).
- **10 % loss: M and P are equal within what one seed shows, M+ is worse.** M and P have 221 and
  223 non-empty slots, every slot on time, a latency p99 of 573.3 ms, 455 and 451 lanes lost,
  and no Coda record beyond view 0. M+ has 202 non-empty slots, 298 slots on time, a latency
  p50 / p99 / max of 379.0 / 615.8 / 931.9 ms, 608 lanes lost, 25.4 % of the records on the
  Coda path (19.0 % on M, 20.1 % on P) and Coda records in views 1 and 2 (11 and 19). Its
  latency on the fast path is higher as well (`latency_ms_by_path.fast` p50 304.6 ms against
  207.8 on M and 212.5 on P). One seed, not traced. P carries the same two changes and does not
  show it, so the records do not say whether a change, its port to the window conductor or the
  seed is the cause.
- Messages per slot at 10 % loss: 8 435 / 8 062 / 7 053. On P 12.8 % of the messages of that
  run are range messages (an all-⊥ vote cast after the deadline travels as a range).

## 4. Full stall (S4)

The network splits into two halves, neither with a quorum, for K slots from slot 50, then heals.
All figures of §4.1 to §4.6 are from the `series/` records.

### 4.1 What a stall costs

| n | K | votes | seed | run, s | blocks emitted (mean per validator) | empty slots | non-empty slots | behind the natural schedule at the end, s | lanes committed | lanes lost of correct-occupied | Coda slots (highest view) | last empty slot |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 127.2 | 1013 / 1013 / 1271 | 119 / 119 / 339 | 894 / 894 / 911 | 25.8 / 25.8 / 0.0 | 3732 / 3732 / 3856 | 619 of 4351 / 619 of 4351 / 1537 of 5393 | 76 (1) / 76 (1) / 43 (1) | 283 / 283 / 539 |
| 32 | 300 | stub | 2 | 127.2 | 1013 / 1012 / 1270 | 88 / 87 / 302 | 925 / 925 / 948 | 25.8 / 25.9 / 0.1 | 3899 / 3894 / 4063 | 452 of 4351 / 453 of 4347 / 1330 of 5393 | 46 (2) / 45 (2) / 4 (2) | 328 / 327 / 357 |
| 32 | 300 | stub | 3 | 127.2 | 1012 / 1012 / 1270 | 47 / 47 / 305 | 966 / 966 / 945 | 25.9 / 25.9 / 0.1 | 4139 / 4139 / 4049 | 212 of 4351 / 212 of 4351 / 1344 of 5393 | 4 (1) / 4 (1) / 9 (1) | 102 / 102 / 385 |
| 32 | 300 (+50 ms) | stub | 1 | 127.2 | 1012 / 1012 / 1271 | 119 / 119 / 301 | 894 / 894 / 949 | 25.9 / 25.9 / 0.0 | 3734 / 3734 / 4074 | 617 of 4351 / 617 of 4351 / 1319 of 5393 | 76 (1) / 76 (0) / 4 (0) | 283 / 283 / 356 |
| 32 | 300 | ML-DSA | 1 | 127.2 | 1013 / 1013 / 1271 | 116 / 117 / 339 | 897 / 896 / 911 | 25.8 / 25.8 / 0.0 | 3741 / 3742 / 3856 | 610 of 4351 / 609 of 4351 / 1537 of 5393 | 73 (1) / 74 (1) / 43 (1) | 284 / 284 / 539 |
| 32 | 2 000 | stub | 1 | 467.2 | 2714 / 2714 / 4671 | 119 / 119 / 2002 | 2595 / 2595 / 2648 | 195.7 / 195.7 / 0.0 | 11177 / 11178 / 11497 | 617 of 11794 / 616 of 11794 / 8771 of 20268 | 76 (0) / 76 (0) / 7 (0) | 283 / 283 / 2072 |
| 32 | 10 000 | stub | 1 | 2067.2 | 10714 / 10714 / 20670 | 119 / 119 / 10049 | 10595 / 10595 / 10601 | 995.7 / 995.7 / 0.1 | 46178 / 46178 / 46257 | 616 of 46794 / 616 of 46794 / 44011 of 90268 | 76 (0) / 76 (0) / 46 (0) | 283 / 283 / 10264 |
| 190 | 300 | stub | 1 | 97.2 | 712 / 712 / 971 | 46 / 46 / 301 | 666 / 666 / 649 | 25.9 / 25.9 / 0.0 | 2825 / 2825 / 2754 | 210 of 3035 / 210 of 3035 / 1326 of 4080 | 4 (1) / 4 (1) / 4 (1) | 101 / 101 / 356 |
| 190 | 300 | ML-DSA | 1 | 127.2 | 1007 / 1007 / 1271 | 104 / 46 / 312 | 903 / 961 / 938 | 26.4 / 26.4 / 0.0 | 3774 / 4115 / 4007 | 551 of 4325 / 210 of 4325 / 1386 of 5393 | 61 (1) / 4 (1) / 15 (1) | 419 / 101 / 417 |

- **M+ is M here.** Empty slots, Coda slots, the shift and the lanes are the same to within one
  slot in eight of the nine rows. The exception is n = 190 with ML-DSA-sized votes, where M
  enters the seal–Coda loop and M+ does not (§4.5): 46 empty slots against 104, 4 115 lanes
  committed against 3 774.
- **Empty slots.** M and M+: 46 to 49 where they do not enter the seal–Coda loop (seed 3,
  n = 190, the withhold margin of §4.5), and 87 to 119 where they do; the number does not
  depend on K (119 at K = 300, 2 000 and 10 000 in seed 1). P: the slots of the stall and a
  few more: 301 and 302 where it does not enter the loop (seed 2, the heal off the grid,
  n = 190 with stub votes, the withhold margin), 305, 312 and 2 002 where it is in it for 2.5 to
  7 s, and 339 and 10 049 where it stays in it for about 20 s. The window conductor is better
  by about K − 47 slot numbers that carry payload instead of nothing.
- **The slot numbering.** After the stall the blocks of M and M+ are behind the natural schedule
  by 25.8 to 25.9 s at K = 300, 195.7 s at K = 2 000 and 995.7 s at K = 10 000, and stay there
  to the end of each run (K·τ less 4.3 s; ML-DSA-sized votes at n = 190: 26.4 s). P is behind
  by the latency of one block. A consumer that reads the time from the slot number is off by
  the sum of all stalls on the window conductor; on P it is not.
- **Payload over equal time.** Blocks emitted differ between the window conductor and P by the
  K empty ones; the non-empty slots at the end differ by −21 to +55 (P − M) and by −23 to +55
  (P − M+), with a tail bias of 20 to 21 against P (§2), the lanes committed by −90 to +340
  and by −108 to +340. The sign follows the seal–Coda loop:
  the version that is in it alone, or with more Coda slots, has fewer (§4.5). §4.2 has the
  counts at equal times after the heal, which have no tail bias.

### 4.2 Production after the heal

Cells with three groups are M ; M+ ; P.

| n | K | votes | seed | first proposal after the heal, ms | blocks emitted since heal at +1 / +5 / +30 s | behind at +5, +30 s, slots | proposals since heal at +1 / +5 / +30 s / end | last empty slot passed, s | steady production from, s | non-empty blocks at +30, +60 s |
|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 100 | 48/86/341 ; 48/86/341 ; 304/344/599 | 263, 258 ; 263, 258 ; 5, 1 | 203/295/1127/3841 ; 202/294/1126/3841 ; 221/347/1307/4021 | 19.4 / 19.4 / 19.2 | 18.5 / 18.7 / 17.7 | 274, 574 ; 274, 574 ; 311, 611 |
| 32 | 300 | stub | 2 | 100 | 48/86/342 ; 48/86/341 ; 309/349/599 | 263, 258 ; 263, 259 ; 0, 0 | 175/315/1239/3953 ; 161/317/1238/3952 ; 182/359/1452/4168 | 23.8 / 23.8 / 1.0 | 22.2 / 22.2 / 0.0 | 305, 605 ; 305, 605 ; 349, 648 |
| 32 | 300 | stub | 3 | 100 | 49/92/342 ; 49/92/342 ; 305/350/600 | 258, 258 ; 258, 258 ; 0, 0 | 169/346/1440/4155 ; 169/346/1439/4154 ; 174/333/1428/4144 | 1.2 / 1.2 / 3.8 | 0.0 / 0.0 / 2.2 | 346, 646 ; 346, 646 ; 346, 646 |
| 32 | 300 (+50 ms) | stub | 1 | 150 | 48/86/340 ; 48/86/340 ; 309/349/599 | 263, 259 ; 263, 259 ; 1, 1 | 202/296/1123/3837 ; 201/296/1123/3837 ; 224/404/1497/4210 | 19.4 / 19.4 / 0.8 | 18.8 / 18.8 / 0.1 | 273, 573 ; 273, 573 ; 349, 649 |
| 32 | 300 | ML-DSA | 1 | 100 | 48/86/341 ; 48/86/341 ; 304/344/599 | 263, 258 ; 263, 258 ; 5, 1 | 203/299/1141/3855 ; 203/305/1141/3856 ; 224/350/1311/4024 | 19.5 / 19.5 / 19.2 | 18.6 / 18.6 / 17.7 | 277, 577 ; 276, 576 ; 311, 611 |
| 32 | 2 000 | stub | 1 | 100 | 48/87/342 ; 49/87/342 ; 2005/2049/2298 | 1962, 1957 ; 1962, 1957 ; 0, 1 | 210/296/1131/11287 ; 210/296/1131/11288 ; 219/390/1486/11641 | 19.3 / 19.3 / 2.5 | 18.6 / 18.6 / 0.0 | 275, 575 ; 275, 575 ; 348, 649 |
| 32 | 10 000 | stub | 1 | 1000 | 49/87/342 ; 48/87/342 ; 7235/10048/10299 | 9962, 9957 ; 9962, 9957 ; 2, 1 | 211/296/1131/46307 ; 211/295/1130/46308 ; 198/341/1268/46445 | 20.0 / 20.0 / 22.0 | 19.0 / 19.0 / 21.0 | 275, 575 ; 275, 575 ; 301, 601 |
| 190 | 300 | stub | 1 | 100 | 49/91/341 ; 49/91/341 ; 309/350/600 | 259, 259 ; 259, 259 ; 0, 0 | 1013/1194/2287/3687 ; 1013/1194/2287/3687 ; 1034/1209/2303/3703 | 1.3 / 1.3 / 0.9 | 0.0 / 0.0 / 0.0 | 346, 646 ; 346, 646 ; 350, 650 |
| 190 | 300 | ML-DSA | 1 | 100 | 1/83/333 ; 1/86/335 ; 306/348/600 | 267, 267 ; 264, 265 ; 2, 0 | 1016/1142/2006/4692 ; 1028/1190/2283/4997 ; 1114/1251/2332/5046 | 33.6 / 1.8 / 7.0 | 33.3 / 0.2 / 6.0 | >= 280, 582 ; 340, 640 ; 339, 639 |

- **All three resume at once.** A signed header is sent within the first sample after the heal
  (100 ms; 150 ms for the heal 50 ms off the grid, 1 000 ms where the sample step is 1 s), and
  from one second after the heal all emit 10 blocks per second. The exception is the window
  conductor at n = 190 with ML-DSA-sized votes: M and M+ emit one block in the first second
  (§4.6).
- **The backlog.** In the first second M and M+ emit 48 or 49 blocks (the slots of the open
  window that are past their deadlines), P emits the K blocks of the stall and the first ones
  after it (304 to 309 at K = 300; 2 005 at K = 2 000; 7 235 of 10 000 at K = 10 000, where the
  backlog takes 1.3 s).
- **Steady production** starts when the seal–Coda loop ends, on every version. It starts at the
  heal in the runs that do not enter the loop (M and M+ in seed 3 and at n = 190 with stub
  votes, M+ at n = 190 with ML-DSA-sized votes after 0.2 s; P in seed 2, off the grid and at
  n = 190 with stub votes) and on P at K = 2 000; after 2.2 s on P in seed 3; after 6.0 s on P
  at n = 190 with ML-DSA-sized votes; after 17.7 to 21.0 s in P's other three runs; after 18.5
  to 22.2 s in the other runs of M and M+ at n = 32, and after 33.3 s on M at n = 190 with
  ML-DSA-sized votes. Where a window conductor and P both stay in the loop they pass their last
  empty slot at about the same time (19.4 / 19.4 / 19.2 s in seed 1, 19.5 / 19.5 / 19.2 s with
  ML-DSA-sized votes, 20.0 / 20.0 / 22.0 s at K = 10 000).
- **Non-empty blocks at heal + 60 s** (exact on all three, the last empty slot being passed):
  M and M+ have the same count to within one in eight rows (574, 605, 646, 573, 577 / 576, 575,
  575, 646) and 582 against 640 at n = 190 with ML-DSA-sized votes. P has 611, 648, 646, 649,
  611, 649, 601, 650 and 639. Without the loop on either side a window conductor and P are
  equal within 4 (seed 3 from heal + 30 s on; n = 190 with stub votes; M+ at n = 190 with
  ML-DSA-sized votes: 640 against 639; the withhold test of §4.5: 644 / 644 / 648).

### 4.3 Traffic

Mbit/s per validator, with the messages per second and validator in parentheses:

| n | K | votes | seed | stall | heal→+1 s | +1→+5 s | +5→+30 s | +30 s→end |
|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 0.68 / 0.62 / 0.38 (2055 / 2014 / 656) | 14.99 / 12.64 / 14.54 (16962 / 10967 / 4256) | 4.46 / 4.36 / 5.14 (4176 / 4018 / 2118) | 5.49 / 5.42 / 5.86 (3326 / 3218 / 1980) | 6.37 / 6.37 / 6.31 (2454 / 2454 / 1928) |
| 32 | 300 | stub | 2 | 0.69 / 0.63 / 0.39 (2055 / 2015 / 656) | 14.61 / 10.87 / 12.62 (17322 / 11915 / 5002) | 6.08 / 6.36 / 6.48 (3891 / 3759 / 1944) | 5.92 / 5.81 / 6.35 (3260 / 3103 / 1930) | 6.39 / 6.39 / 6.34 (2455 / 2456 / 1928) |
| 32 | 300 | stub | 3 | 0.69 / 0.63 / 0.39 (2077 / 2035 / 657) | 13.60 / 10.95 / 12.03 (17632 / 10858 / 4019) | 6.60 / 6.60 / 5.97 (3727 / 3731 / 2026) | 6.45 / 6.45 / 6.33 (3049 / 3049 / 1928) | 6.46 / 6.46 / 6.40 (2451 / 2450 / 1933) |
| 32 | 300 (+50 ms) | stub | 1 | 0.68 / 0.62 / 0.38 (2057 / 2015 / 657) | 15.99 / 13.05 / 15.15 (18361 / 10965 / 4139) | 4.37 / 4.27 / 6.25 (4148 / 3980 / 1902) | 5.48 / 5.42 / 6.36 (3323 / 3215 / 1932) | 6.36 / 6.36 / 6.31 (2456 / 2456 / 1928) |
| 32 | 300 | ML-DSA | 1 | 37.43 / 37.36 / 10.97 (2055 / 2014 / 656) | 114.93 / 113.74 / 36.43 (17111 / 10926 / 4307) | 23.36 / 22.87 / 22.15 (4188 / 3945 / 2118) | 21.02 / 21.26 / 20.43 (3308 / 3217 / 1980) | 18.31 / 18.32 / 18.26 (2453 / 2453 / 1928) |
| 32 | 2 000 | stub | 1 | 0.63 / 0.57 / 0.33 (2074 / 2035 / 645) | 15.00 / 13.11 / 14.21 (14194 / 9234 / 4150) | 4.27 / 4.18 / 6.34 (4174 / 3985 / 2000) | 5.50 / 5.43 / 6.34 (3309 / 3197 / 1925) | 6.45 / 6.45 / 6.38 (2453 / 2453 / 1934) |
| 32 | 10 000 | stub | 1 | 0.62 / 0.57 / 0.32 (2076 / 2038 / 644) | 15.07 / 13.14 / 11.83 (14299 / 9245 / 6126) | 4.27 / 4.17 / 5.58 (4159 / 4008 / 2202) | 5.50 / 5.43 / 5.76 (3308 / 3198 / 1999) | 6.46 / 6.46 / 6.40 (2453 / 2454 / 1934) |
| 190 | 300 | stub | 1 | 3.37 / 3.37 / 1.89 (12023 / 12023 / 3736) | 61.99 / 45.37 / 39.35 (133720 / 89622 / 26764) | 15.41 / 15.36 / 10.53 (55100 / 55012 / 10002) | 12.96 / 12.96 / 10.38 (32788 / 32789 / 9844) | 10.83 / 10.83 / 10.40 (13515 / 13515 / 9859) |
| 190 | 300 | ML-DSA | 1 | 227.41 / 227.41 / 66.48 (12013 / 12013 / 3735) | 1002.85 / 990.30 / 169.30 (122106 / 81927 / 23943) | 151.44 / 108.43 / 112.75 (66152 / 57582 / 10805) | 115.98 / 85.77 / 86.18 (35141 / 33644 / 9968) | 85.85 / 83.74 / 83.24 (13546 / 13470 / 9858) |

Shares of the messages (of the bytes) in percent: `window-*` on M / M+ ; `range-*` on P ;
`coda` on M / M+ / P:

| n | K | votes | seed | stall | heal→+1 s | +1→+5 s | +5→+30 s | +30 s→end |
|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 0.0 (0.0) / 0.0 (0.0) ; 46.4 (10.9) ; 2.0 (8.1) / 0.0 (0.0) / 0.0 (0.0) | 5.9 (0.7) / 9.1 (0.9) ; 14.0 (0.5) ; 34.4 (16.6) / 10.2 (7.9) / 26.7 (7.0) | 40.6 (4.2) / 42.3 (4.3) ; 11.9 (0.6) ; 12.7 (14.3) / 13.0 (14.6) / 14.9 (7.7) | 33.1 (2.3) / 34.2 (2.3) ; 5.9 (0.3) ; 8.4 (6.2) / 8.7 (6.2) / 7.4 (3.1) | 21.5 (1.0) / 21.5 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) / 0.0 (0.0) |
| 32 | 300 | stub | 2 | 0.0 (0.0) / 0.0 (0.0) ; 46.4 (10.5) ; 2.0 (7.9) / 0.0 (0.0) / 0.0 (0.0) | 6.3 (0.8) / 7.8 (1.0) ; 15.4 (0.7) ; 35.0 (16.5) / 14.3 (10.1) / 34.6 (8.8) | 43.3 (3.1) / 45.4 (3.0) ; 0.0 (0.0) ; 5.5 (4.3) / 5.1 (3.7) / 0.0 (0.0) | 34.7 (2.2) / 36.5 (2.2) ; 0.0 (0.0) ; 5.5 (3.6) / 5.8 (3.6) / 0.0 (0.0) | 21.5 (1.0) / 21.5 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) / 0.0 (0.0) |
| 32 | 300 | stub | 3 | 0.0 (0.0) / 0.0 (0.0) ; 46.4 (10.6) ; 2.0 (8.0) / 0.0 (0.0) / 0.0 (0.0) | 5.5 (0.8) / 9.0 (1.0) ; 15.0 (0.6) ; 37.2 (20.0) / 11.0 (8.4) / 29.2 (7.6) | 45.2 (2.8) / 45.2 (2.8) ; 6.3 (0.3) ; 0.1 (0.0) / 0.0 (0.0) / 7.5 (3.2) | 36.7 (2.0) / 36.7 (2.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) / 0.0 (0.0) | 21.1 (1.0) / 21.1 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) / 0.0 (0.0) |
| 32 | 300 (+50 ms) | stub | 1 | 0.0 (0.0) / 0.0 (0.0) ; 46.3 (10.9) ; 2.0 (8.0) / 0.0 (0.0) / 0.0 (0.0) | 4.8 (0.6) / 8.0 (0.8) ; 15.5 (0.5) ; 36.2 (18.1) / 7.4 (6.5) / 16.9 (5.6) | 40.9 (4.3) / 42.7 (4.4) ; 0.0 (0.0) ; 12.4 (14.1) / 12.7 (14.3) / 0.0 (0.0) | 33.0 (2.3) / 34.2 (2.3) ; 0.0 (0.0) ; 8.5 (6.2) / 8.8 (6.3) / 0.0 (0.0) | 21.5 (1.0) / 21.5 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) / 0.0 (0.0) |
| 32 | 300 | ML-DSA | 1 | 0.0 (0.0) / 0.0 (0.0) ; 46.4 (53.8) ; 2.0 (0.1) / 0.0 (0.0) / 0.0 (0.0) | 5.8 (0.1) / 9.0 (0.1) ; 13.8 (21.0) ; 34.8 (2.2) / 10.1 (0.9) / 27.4 (2.9) | 40.5 (0.8) / 42.8 (0.8) ; 11.9 (15.3) ; 12.6 (2.7) / 12.4 (2.6) / 14.9 (1.8) | 33.3 (0.6) / 34.1 (0.6) ; 5.9 (7.8) ; 8.1 (1.5) / 8.6 (1.6) / 7.4 (0.9) | 21.5 (0.4) / 21.4 (0.4) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) / 0.0 (0.0) |
| 32 | 2 000 | stub | 1 | 0.0 (0.0) / 0.0 (0.0) ; 47.9 (13.3) ; 1.9 (8.4) / 0.0 (0.0) / 0.0 (0.0) | 10.3 (1.1) / 15.9 (1.2) ; 14.1 (0.5) ; 28.6 (12.0) / 6.9 (5.3) / 18.0 (5.8) | 40.0 (4.4) / 41.7 (4.4) ; 3.6 (0.1) ; 13.7 (15.9) / 14.0 (16.3) / 3.3 (1.1) | 32.9 (2.2) / 33.9 (2.3) ; 0.0 (0.0) ; 8.3 (6.0) / 8.6 (6.1) / 0.0 (0.0) | 21.2 (1.0) / 21.2 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) / 0.0 (0.0) |
| 32 | 10 000 | stub | 1 | 0.0 (0.0) / 0.0 (0.0) ; 48.1 (13.7) ; 1.9 (8.5) / 0.0 (0.0) / 0.0 (0.0) | 10.3 (1.1) / 15.9 (1.2) ; 34.9 (2.0) ; 28.3 (11.9) / 6.9 (5.3) / 10.4 (5.9) | 40.1 (4.3) / 41.6 (4.5) ; 14.8 (0.7) ; 13.7 (16.0) / 13.9 (16.3) / 10.0 (5.6) | 32.9 (2.2) / 34.0 (2.3) ; 7.2 (0.3) ; 8.3 (6.0) / 8.6 (6.1) / 8.9 (3.8) | 21.2 (1.1) / 21.2 (1.1) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) / 0.0 (0.0) |
| 190 | 300 | stub | 1 | 0.0 (0.0) / 0.0 (0.0) ; 49.7 (13.6) ; 0.0 (0.0) / 0.0 (0.0) / 0.0 (0.0) | 19.1 (4.6) / 28.5 (6.3) ; 15.5 (1.2) ; 33.1 (31.6) / 9.8 (18.0) / 32.7 (20.7) | 81.5 (32.6) / 81.6 (32.7) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) / 0.0 (0.0) | 69.9 (19.9) / 69.9 (19.9) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) / 0.0 (0.0) | 27.2 (4.2) / 27.2 (4.2) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) / 0.0 (0.0) |
| 190 | 300 | ML-DSA | 1 | 0.0 (0.0) / 0.0 (0.0) ; 49.7 (54.1) ; 0.0 (0.0) / 0.0 (0.0) / 0.0 (0.0) | 0.0 (0.0) / 0.0 (0.0) ; 17.3 (30.9) ; 40.6 (2.1) / 11.5 (0.8) / 31.2 (4.1) | 67.9 (3.3) / 77.9 (4.6) ; 11.3 (15.1) ; 9.2 (2.3) / 1.4 (0.6) / 16.1 (1.9) | 66.6 (2.3) / 70.8 (3.1) ; 0.9 (1.3) ; 4.5 (1.6) / 0.0 (0.0) / 1.0 (0.1) | 26.1 (0.5) / 26.8 (0.5) ; 0.0 (0.0) ; 0.6 (0.1) / 0.0 (0.0) / 0.0 (0.0) |

- **During the stall M+ sends what M sends, less the `coda` messages.** 2 014 against 2 055
  messages per second and validator at n = 32 and 0.62 against 0.68 Mbit/s with stub votes;
  with ML-DSA-sized votes 37.4 Mbit/s on both. At n = 190, where M sends no `coda` message
  during the stall either, the two are equal (12 023 messages per second and validator, 3.37
  and 227.4 Mbit/s). On M 91 % of the messages of the stall (95 % at n = 190) are `vote` repeats
  of the open window, on M+ 93 % (95 %). The window agreement sends nothing during a stall.
- **During the stall P sends a third of that** (656 messages per second and validator at n = 32,
  3 736 at n = 190) and 0.56 to 0.62 of M+'s bytes with stub votes, 0.29 with ML-DSA-sized votes
  (11.0 against 37.4 Mbit/s at n = 32; 66.5 against 227.4 at n = 190). On P 46 to 50 % of the
  messages are `range-vote` (one grown range per deadline and peer) and 30 to 33 % `vote` (the
  slots open when the stall began). None of the three depends on K.
- **The first second after the heal: M+ sends 0.60 to 0.69 of M's messages.** 10 967 against
  16 962 per second and validator at K = 300, 9 234 against 14 194 at K = 2 000, 9 245 against
  14 299 at K = 10 000, 89 622 against 133 720 at n = 190. The table below shows where they go:
  `coda` 1 122 against 5 838 (the fallback on demand) and `chain-vote` and `state-vote` 217
  against 1 668 (the cumulative votes: `state-vote` 103 against 1 524, `chain-vote` 114
  against 144; the window conductor emits 48 blocks in that second, and M casts a state vote
  for each); `vote`, `path-vote`, `finalized`, DA and the window agreement are unchanged. In bytes it is 0.73 to 0.87 of M's with stub votes (12.6 against
  15.0 Mbit/s per validator in seed 1).
- **The first second after the heal: P sends 0.29 to 0.45 of M+'s messages** (0.66 at
  K = 10 000): 4 256 against 10 967 at K = 300. What P does not send are the per-slot `vote`,
  `path-vote` and `finalized` messages of an open window (990 against 7 693 per validator) and
  the window agreement's (1 002). In bytes with stub votes at n = 32 P sends 1.08 to 1.16 of
  M+'s at K ≤ 2 000 (14.5 against 12.6 Mbit/s at K = 300) and 0.90 at K = 10 000: P's second
  has more DA (12.1 against 9.7 Mbit/s at K = 300; 221 against 202 proposals disseminated),
  the proposals of the slots after the heal. At n = 190 with stub votes P sends 0.87 of M+'s
  bytes (39.4 against 45.4).
- **The total of the first second does not grow with K on any version.** With stub votes at
  n = 32 it is 15.0, 15.0 and 15.1 Mbit/s per validator on M, 12.6, 13.1 and 13.1 on M+ and
  14.5, 14.2 and 11.8 on P for K = 300, 2 000 and 10 000. From the heal to + 5 s a validator
  sends 4.1, 4.0 and 4.0 MB on M, 3.8, 3.7 and 3.7 MB on M+ and 4.4, 5.0 and 4.3 MB on P. On
  all three most of the bytes are DA (64 % on M, 76 % on M+ and 83 % on P at K = 300).
- **What still grows with K on P is small.** At K = 10 000 the first second has 2 000
  `chain-vote` and `state-vote` messages per validator (403 at K = 300) and 2 136 range
  messages (596): together 1.2 of 11.8 Mbit/s. The backlog is emitted in runs: the slot
  consensus decides a decline range of at most `book_window` (1 024) slots past the agreed cap,
  so a stall of K slots is emitted in about K / 1 024 steps, and each step costs one chain
  vote, one state vote and the ranges of the slots the gate opens next (the link from the
  counts to the steps is inferred, not traced). The gate opens up to B further past slots late
  after each step: a node opened 3, 242 and 2 153 slots late for K = 300, 2 000 and 10 000.
  These slots are decided on the fast path and send no Coda message, and `vote`, `path-vote`
  and `finalized` do not grow either (990, 976, 429). On M+ the sync votes of the first second
  are 217, 547 and 558 per validator for the three K.
- **With ML-DSA-sized votes the first second costs the window conductor more, with or without
  the changes**: 115 / 114 / 36 Mbit/s per validator at n = 32 and 1 003 / 990 / 169 at n = 190
  (§4.6). At n = 190, 95 % of M's and 97 % of M+'s bytes of that second are `vote` and
  `path-vote`, which carry a signature per slot; P's all-⊥ messages for the backlog are ranges
  with one signature each.
- The uplink (1 Gbit/s) is the limit for one second in two runs: M and M+ at n = 190 with
  ML-DSA-sized votes (1 003 and 990 Mbit/s per validator).
- **From 1 s after the heal** the byte rates of the three are within a factor of 1.5 of each
  other. M and M+ send more messages than P: the window agreement is 40 to 45 % of the messages
  of either from + 1 to + 5 s and 33 to 37 % from + 5 to + 30 s at n = 32 (68 to 82 % and 67 to
  71 % at n = 190), against 21 % in the rest of the run (26 to 27 % at n = 190).
- **Afterwards** (heal + 30 s to the end) the rates are the steady ones: 6.4 / 6.4 / 6.3 Mbit/s
  and 2 454 / 2 454 / 1 928 messages per second and validator at n = 32.

The first second after the heal by kind, n = 32, stub votes, seed 1 (`series/`):

| per validator, heal to + 1 s: messages (Mbit/s) | M, K = 300 | M, K = 2 000 | M, K = 10 000 | M+, K = 300 | M+, K = 2 000 | M+, K = 10 000 | P, K = 300 | P, K = 2 000 | P, K = 10 000 |
|---|---|---|---|---|---|---|---|---|---|
| all kinds | 16 962 (14.99) | 14 194 (15.00) | 14 299 (15.07) | 10 967 (12.64) | 9 234 (13.11) | 9 245 (13.14) | 4 256 (14.54) | 4 150 (14.21) | 6 126 (11.83) |
| DA (`da-chunk`, `da-signed-header`) | 655 (9.66) | 727 (10.57) | 730 (10.61) | 654 (9.65) | 730 (10.60) | 732 (10.63) | 851 (12.10) | 830 (11.84) | 642 (9.47) |
| `vote`, `path-vote`, `finalized` | 7 518 (1.68) | 5 933 (1.41) | 5 963 (1.41) | 7 693 (1.69) | 5 574 (1.31) | 5 567 (1.32) | 990 (1.09) | 976 (1.06) | 429 (0.42) |
| `coda` | 5 838 (2.49) | 4 060 (1.80) | 4 053 (1.80) | 1 122 (1.00) | 637 (0.70) | 640 (0.70) | 1 137 (1.02) | 749 (0.82) | 639 (0.70) |
| `chain-vote`, `state-vote` | 1 668 (0.95) | 1 725 (0.96) | 1 807 (0.99) | 217 (0.10) | 547 (0.24) | 558 (0.25) | 403 (0.17) | 733 (0.33) | 2 000 (0.92) |
| `range-*` | 0 (0.00) | 0 (0.00) | 0 (0.00) | 0 (0.00) | 0 (0.00) | 0 (0.00) | 596 (0.07) | 584 (0.06) | 2 136 (0.24) |
| `window-*` | 1 005 (0.11) | 1 469 (0.16) | 1 467 (0.16) | 1 002 (0.11) | 1 467 (0.16) | 1 469 (0.16) | 0 (0.00) | 0 (0.00) | 0 (0.00) |
| heal to + 5 s, all kinds: messages (MB) | 33 666 (4.10) | 30 889 (4.01) | 30 936 (4.02) | 27 040 (3.76) | 25 175 (3.73) | 25 279 (3.73) | 12 727 (4.39) | 12 149 (4.95) | 14 935 (4.27) |
| slots opened late per node (`opened_late`, mean over the run) | 3 | 3 | 3 | 3 | 3 | 3 | 3 | 242 | 2153 |

### 4.4 Coda after the heal (PF-18, P-fallback-on-demand)

`coda` messages sent (the new Coda has one message kind):

| n | K | votes | seed | stall | heal→+1 s | +1→+5 s | +5→+30 s | +30 s→end |
|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 38688 / 0 / 0 | 186806 / 35898 / 36394 | 67890 / 66867 / 40517 | 224595 / 224471 / 116870 | 0 / 0 / 0 |
| 32 | 300 | stub | 2 | 38688 / 0 / 0 | 193781 / 54591 / 55366 | 27404 / 24583 / 0 | 144739 / 143375 / 0 | 0 / 0 / 0 |
| 32 | 300 | stub | 3 | 38998 / 0 / 0 | 209684 / 38099 / 37541 | 372 / 0 / 19375 | 0 / 0 / 0 | 0 / 0 / 0 |
| 32 | 300 (+50 ms) | stub | 1 | 38688 / 0 / 0 | 201841 / 24738 / 21297 | 65906 / 64697 / 0 | 226672 / 226641 / 0 | 0 / 0 / 0 |
| 32 | 300 | ML-DSA | 1 | 38688 / 0 / 0 | 190526 / 35278 / 37758 | 67456 / 62558 / 40517 | 213342 / 221464 / 116963 | 0 / 0 / 0 |
| 32 | 2 000 | stub | 1 | 249984 / 0 / 0 | 129921 / 20398 / 23963 | 73098 / 71455 / 8525 | 220255 / 219976 / 0 | 0 / 0 / 0 |
| 32 | 10 000 | stub | 1 | 1241984 / 0 / 0 | 129704 / 20491 / 20460 | 72726 / 71300 / 28241 | 219976 / 220007 / 141639 | 0 / 0 / 0 |
| 190 | 300 | stub | 1 | 0 / 0 / 0 | 8397648 / 1670571 / 1663578 | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |
| 190 | 300 | ML-DSA | 1 | 0 / 0 / 0 | 9423540 / 1783215 / 1418445 | 4607253 / 608013 / 1318275 | 7439607 / 0 / 496314 | 992439 / 0 / 0 |

- **The fallback on demand removes the same messages on the window conductor as on the fixed
  schedule.** M+ sends no `coda` message during a stall. M sends 38 688 at K = 300, 249 984 at
  K = 2 000 and 1 241 984 at K = 10 000 (n = 32; none at n = 190). In the first second after the
  heal M+ sends 0.12 to 0.28 of M's: 24 738 to 54 591 against 186 806 to 209 684 at n = 32,
  K = 300; 20 398 against 129 921 at K = 2 000; 20 491 against 129 704 at K = 10 000; 1.7
  against 8.4 million at n = 190 with stub votes and 1.8 against 9.4 million with ML-DSA-sized
  votes.
- **M+ and P send about the same number in the first second** (P 0.80 to 1.17 of M+'s:
  36 394 against 35 898 in seed 1), and the number does not grow with K on either. On P the
  backlog has 4 Coda slots in every run (`recovery.backlog_paths.coda` 128 at n = 32, 760 at
  n = 190: the slots that had proposals when the stall began); every other slot of the backlog
  is decided on the fast path. With the withhold margin, which leaves no Coda slot after the
  backlog (§4.5), the first second has 35 898 `coda` messages on M+ and 35 929 on P, and the
  rest of the run none on either: the messages of the first second are those of the 4 Coda
  slots (inferred from the counts).
- **After the first second the rule changes nothing.** Where M and M+ are both in the seal–Coda
  loop their `coda` messages from + 5 s to + 30 s are equal within 4 % (224 595 and 224 471 in
  seed 1). Those are the messages of slots that go through Coda, not of slots that finalized on
  the fast path.

This is PF-18 (`docs/pq-fixed-schedule-findings.md`) after its fix. In the base a slot that is
open during the stall started Coda in the handler call in which it finalized on the fast path,
when the time was past its deadline by 2Δ, and its Coda messages repeated until the agreed cap
passed it. The rule of M+ and P: a validator that finalized a slot before it started Coda starts
Coda for it only when a Coda message of another validator arrives (P-fallback-on-demand in
`docs/pq-node-api/findings.md`; `QuantumChorus::adopt` in
`monad-pq-cadence/src/slot/chorus.rs`). What was verified here: the counts above, on M, M+ and
P. The number of Coda starts per call was not traced.

The highest Coda view at any node is at most 1 on all three in all S4 runs but seed 2, where it
is 2 on all three (`coda_views`: 18 records in view 1 and 14 in view 2 on M, 36 and 9 on M+, 36
and 15 on P).

### 4.5 The seal–Coda loop (F-seal-coda-loop, PF-19)

After a first Coda slot the proposer's chaining gate seals the following proposals late, late
seals split the votes, and split votes send further slots to Coda: slots alternate between
empty, Coda and normal until a late seal happens to land well
(`docs/pq-node-api/findings.md`, F-seal-coda-loop). The loop is in the base: it occurs on all
three versions.

A run is counted as in the loop when it has more than the 4 Coda slots of the backlog, and as
"briefly" when its last empty slot is passed within 5 s of the heal.

| run | in the loop | Coda slots | empty slots | last empty slot passed, s after the heal | steady production from, s | non-empty blocks at heal + 60 s | `coda` messages from heal + 5 s to + 30 s |
|---|---|---|---|---|---|---|---|
| n = 32, K = 300, stub, seed 1 | yes / yes / yes | 76 / 76 / 43 | 119 / 119 / 339 | 19.4 / 19.4 / 19.2 | 18.5 / 18.7 / 17.7 | 574 / 574 / 611 | 224595 / 224471 / 116870 |
| n = 32, K = 300, stub, seed 2 | yes / yes / no | 46 / 45 / 4 | 88 / 87 / 302 | 23.8 / 23.8 / 1.0 | 22.2 / 22.2 / 0.0 | 605 / 605 / 648 | 144739 / 143375 / 0 |
| n = 32, K = 300, stub, seed 3 | no / no / briefly | 4 / 4 / 9 | 47 / 47 / 305 | 1.2 / 1.2 / 3.8 | 0.0 / 0.0 / 2.2 | 646 / 646 / 646 | 0 / 0 / 0 |
| n = 32, K = 300 (+50 ms), stub, seed 1 | yes / yes / no | 76 / 76 / 4 | 119 / 119 / 301 | 19.4 / 19.4 / 0.8 | 18.8 / 18.8 / 0.1 | 573 / 573 / 649 | 226672 / 226641 / 0 |
| n = 32, K = 300, ML-DSA, seed 1 | yes / yes / yes | 73 / 74 / 43 | 116 / 117 / 339 | 19.5 / 19.5 / 19.2 | 18.6 / 18.6 / 17.7 | 577 / 576 / 611 | 213342 / 221464 / 116963 |
| n = 32, K = 2 000, stub, seed 1 | yes / yes / briefly | 76 / 76 / 7 | 119 / 119 / 2002 | 19.3 / 19.3 / 2.5 | 18.6 / 18.6 / 0.0 | 575 / 575 / 649 | 220255 / 219976 / 0 |
| n = 32, K = 2 000, stub, seed 2 | yes / yes / yes | 46 / 46 / 16 | 88 / 88 / 2012 | 23.7 / 23.7 / 7.5 | 22.1 / 22.1 / 6.5 | 606 / 606 / 639 | 143623 / 143561 / 16368 |
| n = 32, K = 2 000, stub, seed 3 | no / no / no | 4 / 4 / 4 | 47 / 47 / 1999 | 1.1 / 1.1 / 0.7 | 0.0 / 0.0 / 0.0 | 648 / 648 / 652 | 0 / 0 / 0 |
| n = 32, K = 10 000, stub, seed 1 | yes / yes / yes | 76 / 76 / 46 | 119 / 119 / 10049 | 20.0 / 20.0 / 22.0 | 19.0 / 19.0 / 21.0 | 575 / 575 / 601 | 219976 / 220007 / 141639 |
| n = 190, K = 300, stub, seed 1 | no / no / no | 4 / 4 / 4 | 46 / 46 / 301 | 1.3 / 1.3 / 0.9 | 0.0 / 0.0 / 0.0 | 646 / 646 / 650 | 0 / 0 / 0 |
| n = 190, K = 300, ML-DSA, seed 1 | yes / no / yes | 61 / 4 / 15 | 104 / 46 / 312 | 33.6 / 1.8 / 7.0 | 33.3 / 0.2 / 6.0 | 582 / 640 / 639 | 7439607 / 0 / 496314 |
| n = 32, K = 300, stub, seed 1, `EVAL_WITHHOLD_MS=150` | no / no / no | 4 / 4 / 4 | 49 / 49 / 302 | 1.5 / 1.5 / 0.9 | 0.0 / 0.0 / 0.0 | 644 / 644 / 648 | 0 / 0 / 0 |

- **M+ is in the loop where M is, with one exception.** In ten of the eleven runs without the
  withhold margin the two agree: the same Coda slots and empty slots to within one, the same
  time of leaving the loop to 0.1 s, the same non-empty blocks at heal + 60 s to within one.
  Neither change touches the chaining gate or what a late seal does to the votes.
- **The exception is n = 190 with ML-DSA-sized votes.** M is in the loop for 33.6 s (61 Coda
  slots, 104 empty slots, 7.4 million `coda` messages from + 5 s to + 30 s); M+ has the 4 Coda
  slots of the backlog, 46 empty slots and steady production 0.2 s after the heal. One seed.
  Why M+ stays out was not traced; M+ sends 172 and 91 Mbit/s per validator in the second and
  third second after the heal where M sends 249 and 121 (§4.6).
- **The window conductor and P do not enter it in the same runs.** Of the nine S4
  configurations M enters it in 7 (not in seed 3, not at n = 190 with stub votes), M+ in 6
  (those of M without n = 190 with ML-DSA-sized votes), P in 6: for about 20 s in seed 1, with
  ML-DSA-sized votes at n = 32 and at K = 10 000, and for 3.8 s in seed 3, 2.5 s at K = 2 000
  and 7.0 s at n = 190 with ML-DSA-sized votes; not in seed 2, not off the grid, not at n = 190
  with stub votes. P is in it alone in seed 3 and, against M+, at n = 190 with ML-DSA-sized
  votes; M and M+ alone in seed 2, off the grid and, apart from P's 2.5 s, at K = 2 000. Where
  a window conductor and P both stay in it they leave it at the same time after the heal, to
  0.3 s (2 s at K = 10 000).
- **Seeds 1 to 3 at K = 300 and at K = 2 000.** The pattern over the seeds is the same at both
  stall lengths on each version. M and M+: in the loop in seeds 1 and 2 (76 and 45 or 46 Coda
  slots, left after 19.3 to 19.4 s and 23.7 to 23.8 s), not in seed 3. P at K = 300: 19.2 s in
  seed 1, not in seed 2, 3.8 s in seed 3; at K = 2 000: 2.5 s in seed 1, 7.5 s in seed 2, not
  in seed 3. The stall's length does not decide it on the window conductor; on P the few Coda
  slots after a 2 000-slot stall are the loop and not an effect of the stall's length
  (inferred from the counts; not traced).
- **Seed 1 on and off the grid.** With the heal 50 ms off the slot grid P does not enter the
  loop in seed 1 (4 Coda slots, 301 empty slots), on the grid it does (43 and 339); M and M+
  enter it in both. Which runs enter the loop was not traced.
- **What it costs.** Against the withhold run of the same seed (49 / 49 / 302 empty slots, 4
  Coda slots on all three), seed 1 has 70 more empty slots and 72 more Coda slots on M and on
  M+, and 37 and 39 more on P, in the same 19 s: the window conductor's loop is denser. A
  version that is in the loop alone, or for longer, is behind at heal + 60 s: M and M+ behind
  P by 43 non-empty blocks in seed 2, by 76 off the grid and by 74 at K = 2 000; M behind M+ by
  58 and behind P by 57 at n = 190 with ML-DSA-sized votes. In seed 3, where P is in it for
  3.8 s, the three are equal at heal + 30 s and + 60 s (§4.2).
- **With `EVAL_WITHHOLD_MS=150`** (a seal with less than 150 ms of lead left is withheld, so a
  late seal leaves its lane empty and splits no vote) no version enters the loop
  (`series-withhold150/`): 4 Coda slots on all three, last empty slot passed 1.5 / 1.5 / 0.9 s
  after the heal, steady production from the heal on, 644 / 644 / 648 non-empty blocks at heal
  + 60 s, no `coda` message after heal + 5 s. The first second is unchanged (186 806 / 35 898 /
  35 929 `coda` messages against 186 806 / 35 898 / 36 394 without the margin).
- The slot-by-slot mechanism (seal times, vote splits, a period of 6 slots) was traced on an
  earlier base and not again here; the records hold no per-slot data. On this base the records
  show its signature (Coda slots and empty slots well after the backlog, gone with the withhold
  margin), not its period.

**K = 2 000 on three seeds** (`series/` and `series-K2000-seeds23/`). The heal is at slot 2 050.

| seed | empty slots | Coda slots (highest view) | last empty slot | last empty slot passed, s | steady production from, s | non-empty blocks at +30, +60 s | first second: Mbit/s (messages per second) per validator | `coda` messages in the first second | `coda` messages from + 1 s to + 5 s | slots opened late per node, mean |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 119 / 119 / 2002 | 76 (0) / 76 (0) / 7 (0) | 283 / 283 / 2072 | 19.3 / 19.3 / 2.5 | 18.6 / 18.6 / 0.0 | 275, 575 ; 275, 575 ; 348, 649 | 15.00 / 13.11 / 14.21 (14194 / 9234 / 4150) | 129921 / 20398 / 23963 | 73098 / 71455 / 8525 | 3 / 3 / 242 |
| 2 | 88 / 88 / 2012 | 46 (1) / 46 (1) / 16 (1) | 328 / 328 / 2122 | 23.7 / 23.7 / 7.5 | 22.1 / 22.1 / 6.5 | 306, 606 ; 306, 606 ; 339, 639 | 14.33 / 12.09 / 11.56 (16310 / 9537 / 3764) | 160394 / 28117 / 28582 | 28520 / 28458 / 32209 | 2 / 2 / 239 |
| 3 | 47 / 47 / 1999 | 4 (0) / 4 (0) / 4 (0) | 102 / 102 / 2054 | 1.1 / 1.1 / 0.7 | 0.0 / 0.0 / 0.0 | 347, 648 ; 347, 648 ; 351, 652 | 13.07 / 11.17 / 13.03 (14050 / 9328 / 4201) | 132773 / 21483 / 20956 | 620 / 0 / 0 | 3 / 3 / 243 |

On P in seed 1 three slots after the backlog go through Coda and the last empty slot is slot
2 072; in seed 2 twelve do, up to slot 2 122; in seed 3 none does. P's first second costs 11.6
to 14.2 Mbit/s per validator in the three seeds and a node opens 239 to 243 slots late; M+'s
costs 11.2 to 13.1 Mbit/s and M's 13.1 to 15.0.

### 4.6 n = 190 (F-repeat-overload)

On an earlier conductor, which opened every slot of a stall, the stall at n = 190 with
ML-DSA-sized votes did not recover: the repeats of a full window of open slots exceeded the
1 Gbit/s uplink (F-repeat-overload). On this base all three recover from it.

| figure, M / M+ / P | stub votes | ML-DSA-sized votes |
|---|---|---|
| stall: Mbit/s per validator | 3.4 / 3.4 / 1.9 | 227.4 / 227.4 / 66.5 |
| first second after the heal: Mbit/s per validator | 62.0 / 45.4 / 39.4 | 1002.9 / 990.3 / 169.3 |
| heal + 1 s to + 5 s: Mbit/s per validator | 15.4 / 15.4 / 10.5 | 151.4 / 108.4 / 112.8 |
| heal + 5 s to + 30 s: Mbit/s per validator | 13.0 / 13.0 / 10.4 | 116.0 / 85.8 / 86.2 |
| heal + 30 s to the end: Mbit/s per validator | 10.8 / 10.8 / 10.4 | 85.8 / 83.7 / 83.2 |
| first second after the heal: messages per second and validator | 133 720 / 89 622 / 26 764 | 122 106 / 81 927 / 23 943 |
| second and third second after the heal: Mbit/s per validator | 18, 14 ; 18, 14 ; 10, 10 | 249, 121 ; 172, 91 ; 117, 106 |
| first proposal after the heal, ms | 100 / 100 / 100 | 100 / 100 / 100 |
| blocks emitted 1 s, 5 s, 30 s after the heal | 49, 91, 341 ; 49, 91, 341 ; 309, 350, 600 | 1, 83, 333 ; 1, 86, 335 ; 306, 348, 600 |
| steady production from, s after the heal | 0.0 / 0.0 / 0.0 | 33.3 / 0.2 / 6.0 |
| non-empty blocks at heal + 30 s, + 60 s | 346, 646 ; 346, 646 ; 350, 650 | >= 280, 582 ; 340, 640 ; 339, 639 |
| empty slots | 46 / 46 / 301 | 104 / 46 / 312 |
| Coda slots | 4 / 4 / 4 | 61 / 4 / 15 |
| `coda` messages in the first second, millions | 8.4 / 1.7 / 1.7 | 9.4 / 1.8 / 1.4 |
| behind the natural schedule at the end, s | 25.9 / 25.9 / 0.0 | 26.4 / 26.4 / 0.0 |

- **With stub votes** the uplink is far from its limit on all three, none enters the seal–Coda
  loop and all are steady from the heal (646 / 646 / 650 non-empty blocks at heal + 60 s). The
  first second costs 62.0 / 45.4 / 39.4 Mbit/s per validator and 133 720 / 89 622 / 26 764
  messages per second and validator: M+ sends 0.73 of M's bytes and 0.67 of its messages, P
  0.87 of M+'s bytes and 0.30 of its messages. `coda` messages are 8.4 / 1.7 / 1.7 million.
- **With ML-DSA-sized votes the first second of the window conductor is at the uplink's limit,
  with or without the changes**: the validators hand 1 003 (M) and 990 (M+) Mbit/s each to an
  uplink of 1 000 (95 and 97 % of the bytes are `vote` and `path-vote`), and one block is
  emitted in that second on both. The overload is transient: 249 and 121 Mbit/s in the second
  and third second on M, 172 and 91 on M+. M then enters the seal–Coda loop for 33 s (61 Coda
  slots, 104 empty slots); M+ does not (4 Coda slots, 46 empty slots, steady 0.2 s after the
  heal). P hands 169 Mbit/s to the uplink in the first second (49 % of the bytes are `vote` and
  `path-vote`, 31 % `range-vote` and `range-path-vote`), emits the backlog in 0.7 s, and then
  enters the seal–Coda loop for 7 s (15 Coda slots, 312 empty slots). At heal + 60 s the
  non-empty blocks are 582 / 640 / 639.
- **During the stall** M and M+ send 227 Mbit/s per validator, P 66.5: on the window conductor
  the repeats of the votes of 49 open slots, on P one grown range vote per deadline and the
  votes of the slots open when the stall began.
- The gate does not bind at n = 190 on P (B = 1 190 against a backlog of 350 slots; `max_open`
  308, nothing declined, no slot opened late): the backlog is decided by opened slots whose late
  all-⊥ messages travel as ranges. Memory is in §8.

One seed, one stall length. The repeat load of B slots that are all open with per-slot messages
(F-repeat-overload's remaining case on P) is not produced by this scenario.

### 4.7 The suite's own figures

For the record. M and M+ compare with each other in every column; see §2 for why neither
compares with P.

| n | K | votes | seed | `recovery_ms` | `first_on_time_ms` (slot) | `on_time_all` of measured | `finalized_all` | `latency_ms` p50 | `missing_max` |
|---|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 25799.9 / 25797.8 / 788.8 | none / none / 1186.7 (356) | 51 / 51 / 951 of 1250 | 1012 / 1012 / 1250 | 25765.5 / 25764.1 / 40.8 | 238 / 238 / 0 |
| 32 | 300 | stub | 2 | 25784.8 / 25895.0 / 909.8 | none / none / 941.7 (358) | 51 / 51 / 949 of 1250 | 1012 / 1011 / 1250 | 25753.1 / 25863.3 / 6.2 | 238 / 239 / 0 |
| 32 | 300 | stub | 3 | 25809.9 / 25811.4 / 677.0 | none / none / 1185.0 (356) | 51 / 51 / 952 of 1250 | 1012 / 1012 / 1250 | 25763.4 / 25764.1 / 15.9 | 238 / 238 / 0 |
| 32 | 300 (+50 ms) | stub | 1 | 25841.9 / 25841.6 / 637.3 | none / none / 891.6 (357) | 51 / 51 / 952 of 1250 | 1012 / 1012 / 1250 | 25857.4 / 25857.3 / 12.0 | 238 / 238 / 0 |
| 32 | 300 | ML-DSA | 1 | 25802.4 / 25803.1 / 791.5 | none / none / 1186.2 (356) | 51 / 51 / 951 of 1250 | 1012 / 1012 / 1250 | 25768.4 / 25768.6 / 41.4 | 238 / 238 / 0 |
| 32 | 2 000 | stub | 1 | 195693.9 / 195692.2 / 488.0 | none / none / 1086.2 (2055) | 51 / 51 / 2654 of 4650 | 2713 / 2713 / 4650 | 195650.3 / 195649.5 / 43.6 | 1937 / 1937 / 0 |
| 32 | 10 000 | stub | 1 | 995694.0 / 995694.7 / 1296.2 | none / none / 1887.1 (10063) | 51 / 51 / 10646 of 20650 | 10713 / 10713 / 20650 | 995636.1 / 995635.2 / 105.2 | 9937 / 9937 / 0 |
| 190 | 300 | stub | 1 | 25899.2 / 25899.3 / 686.4 | none / none / 956.0 (357) | 51 / 51 / 652 of 950 | 711 / 711 / 950 | 25838.0 / 25838.1 / 20.5 | 239 / 239 / 0 |
| 190 | 300 | ML-DSA | 1 | 26803.2 / 26442.9 / 680.6 | none / none / 1293.4 (357) | 51 / 51 / 952 of 1250 | 1006 / 1006 / 1250 | 26433.8 / 26376.9 / 19.2 | 244 / 244 / 0 |

M+ reads as M to within 3 ms of `recovery_ms` in seven rows. In seed 2 its shift is 0.11 s longer
(25 895.0 against 25 784.8 ms; one slot fewer emitted by all), and at n = 190 with ML-DSA-sized
votes 0.36 s shorter (26 442.9 against 26 803.2 ms).

P's `recovery_ms` is the time to decide the K empty slots and does not grow with K (0.5 to 1.3 s).
P's `first_on_time` is slot 356 to 358 after a 300-slot stall and 2 055 and 10 063 at K = 2 000
and 10 000: the first non-empty slot that is on time is 5 to 13 slots after the heal. At n = 32
the gate is full during the stall (`max_open` 236 = B at every node). `declined` counts the
slots a node halted without opening them: 66 to 69 per node at K = 300. At K = 2 000 and
10 000 it reads 788 to 1 527 and 2 358 to 6 053, less than the slots the node declined: there
the agreed cap passes part of the declined slots before the node halts them, and those are
counted in `closed_unhalted` (301 to 1 324 and 2 315 to 7 209 per node, from the records of the
main set).

## 5. Minority cut off (S5)

The f most remote validators are cut off for K slots while the rest keep finalizing, then
reconnect. No deadline moves on any version, so the suite's figures compare.

| n | K | votes | seed | recovery, ms | first on-time slot | non-empty slots | on time | cut-off: Mbit/s (msgs/s) per node | heal to caught up: MB per node | cap jumps, max | Coda slots | last empty slot |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 4806.1 / 4798.7 / 5934.0 | 391 / 390 / 402 | 911 / 911 / 911 | 610 / 611 / 599 of 950 | 3.63 / 3.63 / 3.53 (2107 / 2106 / 1450) | 28.6 / 28.1 / 29.0 | 4 / 5 / 1 | 39 / 39 / 39 | 538 / 538 / 535 |
| 32 | 300 | stub | 2 | 7433.5 / 5491.5 / 5491.8 | 417 / 397 / 397 | 950 / 950 / 950 | 585 / 605 / 605 of 950 | 3.60 / 3.58 / 3.48 (2144 / 2129 / 1473) | 30.4 / 28.6 / 28.5 | 4 / 4 / 1 | 0 / 0 / 0 | none / none / none |
| 32 | 300 | stub | 3 | 4263.8 / 3821.0 / 3810.4 | 385 / 381 / 381 | 950 / 950 / 950 | 616 / 620 / 620 of 950 | 3.76 / 3.74 / 3.64 (2173 / 2158 / 1486) | 27.0 / 28.2 / 28.0 | 4 / 4 / 1 | 0 / 0 / 0 | none / none / none |
| 32 | 300 (+50 ms) | stub | 1 | 4844.4 / 4840.7 / 4846.7 | 391 / 391 / 392 | 911 / 911 / 911 | 610 / 610 / 610 of 950 | 3.63 / 3.63 / 3.53 (2108 / 2107 / 1451) | 28.2 / 28.0 / 27.9 | 3 / 4 / 1 | 39 / 39 / 39 | 538 / 538 / 535 |
| 32 | 300 | ML-DSA | 1 | 5459.2 / 5469.1 / 6051.6 | 397 / 397 / 403 | 913 / 912 / 911 | 604 / 604 / 598 of 950 | 23.28 / 23.28 / 15.01 (2107 / 2106 / 1450) | 40.6 / 40.6 / 41.6 | 5 / 5 / 1 | 37 / 38 / 39 | 536 / 537 / 535 |
| 32 | 1 000 | stub | 1 | 14958.9 / 15645.5 / 30456.7 | 1192 / 1199 / 1347 | 1601 / 1600 / 1650 | 509 / 502 / 354 of 1650 | 3.59 / 3.59 / 3.48 (2177 / 2175 / 1448) | none | 5 / 5 / 1 | 49 / 50 / 0 | 1303 / 1304 / none |
| 32 | 2 000 | stub | 1 | 82665.6 / 57760.4 / 50791.7 | 2869 / 2620 / 2550 | 4047 / 4047 / 4050 | 1232 / 1481 / 1551 of 4050 | 3.61 / 3.61 / 3.50 (2194 / 2192 / 1450) | none | 4 / 5 / 2 | 3 / 3 / 0 | 2072 / 2072 / none |
| 190 | 300 | stub | 1 | 4395.2 / 4389.6 / 5209.8 | 386 / 386 / 395 | 639 / 639 / 650 | 315 / 315 / 306 of 650 | 6.01 / 6.01 / 5.36 (11856 / 11847 / 7668) | 130.6 / 130.0 / 130.1 | 5 / 4 / 1 | 11 / 11 / 0 | 420 / 420 / none |
| 190 | 300 | ML-DSA | 1 | 4403.1 / 4388.0 / 5227.1 | 387 / 386 / 395 | 637 / 639 / 650 | 314 / 315 / 306 of 650 | 128.77 / 128.77 / 75.25 (11866 / 11861 / 7668) | 187.5 / 186.7 / 178.9 | 4 / 4 / 1 | 13 / 11 / 0 | 432 / 420 / none |

`d33` at n = 32, `d33_hollow` at n = 190. "Heal to caught up" is from the `caught-up`
checkpoint, which exists where the backlog is emitted within 10 s. The first on-time slot is
reached at the recovery time in every row. No run left a gap or a missing slot.

- **Catch-up goes through Chain Sync on all three and costs the same bytes** (within 7 %).
  Every cut-off node took its backlog from Chain Sync (`backlog_paths` at n = 32, K = 300, seed
  1: chain-sync 3 000 and fast 38 on M and on M+; chain-sync 2 980, fast 38 and gadget 20 on P,
  for the 10 cut-off nodes). On M a cut-off node makes 3 to 5 cap jumps, on M+ 4 or 5, on P one
  (two in one run).
- **M → M+ at K = 300.** Recovery is 1.94 s shorter in seed 2 (5.49 against 7.43 s) and 0.44 s
  shorter in seed 3 (3.82 against 4.26 s); in seed 1, off the grid, with ML-DSA-sized votes and
  at n = 190 the two are within 16 ms. Means over seeds 1 to 3: 5.50 s on M, 4.70 s on M+.
- **M → M+ at K = 1 000 and 2 000.** Longer at K = 1 000 (15.65 against 14.96 s; 502 against
  509 slots on time), shorter at K = 2 000 (57.8 against 82.7 s; 1 481 against 1 232). One seed
  each, not traced.
- **M+ against P at K = 300, n = 32.** Equal in seeds 2 and 3 and off the grid (5 491.5 /
  5 491.8, 3 821.0 / 3 810.4 and 4 840.7 / 4 846.7 ms). In seed 1 M+ is shorter with either
  signature size (4.80 against 5.93 s, 5.47 against 6.05 s). Means over seeds 1 to 3: 4.70 s on
  M+, 5.08 s on P.
- **At n = 190 the window conductor recovers 0.8 s sooner** (4.40 / 4.39 / 5.21 s with stub
  votes, 4.40 / 4.39 / 5.23 s with ML-DSA-sized votes; first on-time slot 386 or 387 against
  395). One seed each; the cause was not traced. M and M+ have 11 to 13 Coda slots and empty
  slots up to 420 and 432 after the heal in these runs (the seal–Coda loop) and end with 637 to
  639 non-empty slots; P has no Coda slot and all 650 non-empty.
- **At K = 1 000 and 2 000 recovery takes 15 to 83 s and the order of the three changes**:
  15.0 / 15.6 / 30.5 s at K = 1 000 (509 / 502 / 354 slots on time) and 82.7 / 57.8 / 50.8 s at
  K = 2 000 (1 232 / 1 481 / 1 551). On all three the backlog comes by Chain Sync's pulls
  (about 930 000 `proposal-req` at K = 1 000 and 1.87 million at K = 2 000 on each), so the
  time is Chain Sync's, not Cadence's; why it varies this much was not traced. One seed each:
  no conclusion about any version follows.
- **Traffic during the cut-off** (all validators): M and M+ are equal within 1 % (2 107 and
  2 106 messages per second and validator at n = 32, seed 1). P sends two thirds of that (1 450; 7 668 against 11 847
  at n = 190) and 0.97 of the bytes with stub votes at n = 32 (0.89 at n = 190), 0.64 and 0.58
  with ML-DSA-sized votes at n = 32 and 190.
- **The seal–Coda loop** is entered by all three in seed 1 at n = 32 (39 Coda slots on each,
  last empty slot 538 / 538 / 535), by none in seeds 2 and 3, and by M and M+ alone at
  K = 1 000 (49 and 50 Coda slots), at n = 190 (11 to 13) and, for 3 Coda slots, at K = 2 000.
- **Gate width.** P's cut-off nodes reach `max_open` 236 to 238 at n = 32, up to two above
  B = 236: the suite counts materialized slots as open (README, `max_open`; PF-N1).

## 6. Silent proposers, mute validators, a selective Coda leader, equivocation (S6, S7)

n = 32, stub votes, `d33`, 300 slots, f = 10 faulty validators in S6; in S7 validator 0
equivocates.

| scenario | non-empty slots | on time | fast / Coda / gadget % | latency p50 / p99 / max, ms | lanes lost (of correct-occupied) | Coda records by highest view | Mbit/s per validator | messages per slot |
|---|---|---|---|---|---|---|---|---|
| S6 proposers | 287 / 287 / 287 | 300 / 300 / 300 | 100.0 / 0.0 / 0.0 ; 100.0 / 0.0 / 0.0 ; 100.0 / 0.0 / 0.0 | 101.9 / 187.3 / 189.0 ; 101.9 / 187.3 / 189.0 ; 101.8 / 187.3 / 188.8 | 0 / 0 / 0 of 831 | none ; none ; none | 4.697 / 4.697 / 4.663 | 6735 / 6735 / 5828 |
| S6 mute | 98 / 98 / 98 | 300 / 300 / 300 | 59.5 / 37.2 / 3.3 ; 59.1 / 37.4 / 3.5 ; 59.0 / 37.2 / 3.8 | 482.9 / 703.4 / 705.0 ; 492.8 / 703.5 / 705.1 ; 492.7 / 703.6 / 705.1 | 570 / 571 / 571 of 831 | 0: 2453 ; 0: 2468 ; 0: 2454 | 2.021 / 1.941 / 1.858 | 7405 / 6853 / 5567 |
| S6 coda-mute-leader | 33 / 32 / 34 | 265 / 255 / 266 | 67.3 / 28.2 / 4.5 ; 67.3 / 28.0 / 4.7 ; 66.3 / 29.1 / 4.5 | 457.3 / 1362.5 / 1454.5 ; 483.7 / 1368.0 / 1457.8 ; 455.8 / 1363.1 / 1455.8 | 807 / 810 / 803 of 846 | 0: 1686, 1: 153, 2: 20 ; 0: 1624, 1: 197, 2: 29 ; 0: 1750, 1: 152, 2: 20 | 1.635 / 1.505 / 1.436 | 9076 / 8009 / 6120 |
| S7 equivocation | 200 / 200 / 200 | 300 / 300 / 300 | 66.3 / 33.7 / 0.0 ; 66.3 / 33.7 / 0.0 ; 66.3 / 33.7 / 0.0 | 400.5 / 585.8 / 587.9 ; 400.5 / 585.8 / 587.9 ; 400.5 / 585.8 / 587.9 | 517 / 517 / 517 of 1161 | 0: 3131 ; 0: 3131 ; 0: 3131 | 4.868 / 4.767 / 4.704 | 8493 / 7938 / 6911 |

- *proposers*, *equivocation*: the three are equal. S7 commits envelope A in 4 slots, B in 4 and
  neither in 11 on all three (`equivocation`).
- *mute*: all have every slot on time and 98 non-empty slots. The latency p50 is 482.9 ms on M
  and 492.8 and 492.7 ms on M+ and P, which also lose one more lane (571 against 570). M+ is
  10 ms worse than M and equal to P.
- *coda-mute-leader*: M and P are equal within what one seed shows (265 and 266 slots on time,
  33 and 34 non-empty, a latency p50 of 457.3 and 455.8 ms, 807 and 803 lanes lost, 153 and 20
  against 152 and 20 Coda records in views 1 and 2). M+ is worse than both: 255 slots on time,
  32 non-empty, a latency p50 of 483.7 ms and p99 of 1 368.0 ms (1 362.5 and 1 363.1), 810
  lanes lost, and 197 and 29 Coda records in views 1 and 2. One seed, not traced.

Messages per slot: M+ sends as many as M in *proposers* and 7 to 12 % fewer in the other three
rows; P sends 13 to 24 % fewer than M+ (M+ 15 to 31 % more than P) and 1 to 5 % fewer bytes. On
P no slot was declined, opened late or jumped in any variant, and `max_open` is 9 to 17 against
B = 236; range messages are 2 % of the messages in *proposers*, 17 % in S7, 26 % in *mute* and
28 % in *coda-mute-leader*.

## 7. Restart and late join (S8)

n = 32, stub votes, `d33`. The affected validator is validator 31.

| variant | recovery, ms | first on-time slot | gaps / missing | slots from Chain Sync at the node | `cap_jumps` | slots opened late at the node | blocks emitted again | on time |
|---|---|---|---|---|---|---|---|---|
| restart (crash at slot 100, boot at slot 130, from its stores) | 546.0 / 546.3 / 545.6 | 130 | 0 / 0 on all three | 29 / 29 / 29 | 1 | 30 / 30 / 30 | 101 | 403 of 430 |
| late join (first boot at slot 100, empty stores) | 892.6 / 889.3 / 886.4 | 101 | 0 / 0 on all three | 101 / 101 / 100 | 1 | 101 / 101 / 100 | 0 | 299 of 400 |

The three agree within 7 ms. On P `max_open` at the affected node is 37 (restart) and 108
(late join), below B = 236, and 8 at the others; the runs have 62 and 93 `range-vote` messages
(PF-N5). On M and M+ `max_open` is 119 (200 at the late joiner).

## 8. Memory and wall time

Peak resident memory of the simulator process and wall time per job (`/usr/bin/time`; jobs ran up
to three at a time, n = 190 jobs one at a time on 16 threads, n = 32 jobs on 6). A job is one
process; the seed jobs run two or three seeds, S6 three variants, S8 two. The time series at
K = 2 000 on seeds 2 and 3 was run on P as well; its time and memory are not available here.

| job | wall time, s: M / M+ / P | peak memory, GB: M / M+ / P |
|---|---|---|
| `s4-K300-n32-stub` | 22 / 30 / 27 | 0.87 / 0.85 / 0.89 |
| `s1-n32-mldsa` | 8 / 12 / 13 | 0.63 / 0.63 / 0.61 |
| `s1-n32-stub` | 10 / 12 / 12 | 0.63 / 0.63 / 0.61 |
| `s1-n190-mldsa` | 21 / 33 / 32 | 13.13 / 13.13 / 13.11 |
| `s4-K300-n32-stub+50` | 25 / 28 / 27 | 0.87 / 0.85 / 0.90 |
| `s4-K300-n32-mldsa` | 25 / 28 / 26 | 0.87 / 0.85 / 0.89 |
| `s4-K300-n32-mldsa+50` | 25 / 29 / 27 | 0.87 / 0.85 / 0.89 |
| `s4-K300-n32-stub-seeds23` | 51 / 59 / 56 | 0.90 / 0.87 / 0.90 |
| `s5-K300-n32-stub` | 32 / 37 / 34 | 0.99 / 0.98 / 0.98 |
| `s5-K300-n190-stub` | 165 / 268 / 243 | 5.75 / 5.73 / 5.64 |
| `s5-K300-n32-stub+50` | 29 / 37 / 35 | 0.99 / 0.99 / 0.98 |
| `s5-K300-n32-mldsa` | 32 / 35 / 34 | 0.99 / 0.99 / 0.98 |
| `s5-K300-n32-stub-seeds23` | 64 / 75 / 70 | 1.02 / 1.01 / 1.00 |
| `s5-K300-n190-mldsa` | 163 / 268 / 246 | 5.76 / 5.75 / 5.64 |
| `s5-K1000-n32-stub` | 69 / 77 / 76 | 1.32 / 1.32 / 1.32 |
| `s4-K300-n190-stub` | 204 / 282 / 158 | 5.75 / 5.59 / 5.02 |
| `s5-K2000-n32-stub` | 198 / 231 / 224 | 2.62 / 2.62 / 2.63 |
| `s6-n32-stub` | 23 / 26 / 23 | 0.49 / 0.49 / 0.47 |
| `s8-n32-stub` | 30 / 35 / 30 | 0.70 / 0.70 / 0.69 |
| `s7-n32-stub` | 10 / 11 / 9 | 0.52 / 0.51 / 0.49 |
| `s3-n32-stub` | 20 / 24 / 24 | 0.63 / 0.63 / 0.62 |
| `s4-K300-n32-stub-withhold150` | 29 / 31 / 27 | 0.88 / 0.86 / 0.90 |
| `s4-K2000-n32-stub` | 39 / 40 / 39 | 0.87 / 0.85 / 1.15 |
| `long-s4-K300-n32-stub-seeds123` | 130 / 125 / 117 | 1.09 / 1.05 / 1.10 |
| `long-s4-K300-n32-stub+50` | 42 / 41 / 40 | 1.05 / 1.03 / 1.07 |
| `long-s4-K300-n32-mldsa` | 36 / 41 / 38 | 1.05 / 1.03 / 1.07 |
| `long-s4-K300-n32-mldsa+50` | 36 / 41 / 38 | 1.05 / 1.03 / 1.07 |
| `sampled-s4-K300-n32-stub` | 35 / 42 / 37 | 1.05 / 1.03 / 1.07 |
| `s4-K300-n190-mldsa` | 450 / 473 / 489 | 9.12 / 8.55 / 7.97 |
| `long-s4-K2000-n32-stub` | 102 / 121 / 114 | 2.07 / 2.06 / 2.32 |
| `s4-K10000-n32-stub` | 83 / 93 / 104 | 0.87 / 0.85 / 1.83 |
| `long-s4-K300-n190-stub` | 286 / 346 / 242 | 7.24 / 7.09 / 6.45 |
| `x-s1-n190-mldsa-300slots-hollow` | 75 / 105 / 95 | 4.00 / 4.00 / 3.84 |
| `long-s4-K10000-n32-stub` | 398 / 520 / 513 | 6.38 / 6.36 / 7.16 |
| `x-s1-n190-stub-300slots-hollow` | 64 / 103 / 93 | 4.01 / 4.02 / 3.85 |
| `series-s4-K300-n32-stub` | 40 / 38 / 51 | 1.06 / 1.04 / 1.09 |
| `series-s4-K300-n32-mldsa` | 39 / 37 / 86 | 1.06 / 1.04 / 1.10 |
| `series-s4-K300-n32-stub-seed2` | 41 / 38 / 55 | 1.07 / 1.06 / 1.09 |
| `series-s4-K300-n32-stub-withhold150` | 40 / 38 / 38 | 1.07 / 1.06 / 1.09 |
| `series-s4-K2000-n32-stub` | 114 / 113 / 108 | 2.14 / 2.10 / 2.38 |
| `series-s4-K300-n190-stub` | 346 / 346 / 225 | 7.26 / 7.10 / 6.47 |
| `series-s4-K10000-n32-stub` | 518 / 477 / 460 | 6.40 / 6.38 / 7.18 |
| `series-s4-K300-n32-stub-seed3` | 40 / 37 / 41 | 1.08 / 1.06 / 1.10 |
| `series-s4-K300-n32-stub+50` | 40 / 37 / 40 | 1.06 / 1.04 / 1.09 |
| `series-s4-K300-n190-mldsa` | 321 / 394 / 272 | 9.14 / 8.57 / 8.01 |
| `series-s4-K2000-n32-stub-seeds23` | 218 / 229 / not available | 2.22 / 2.17 / not available |

- Without a full stall the three are equal within 6 %.
- **M → M+.** Equal within 4 % except the stall runs at n = 190, where M+ needs less: 5.59
  against 5.75 GB and 7.09 against 7.24 GB with stub votes (300 and 600 slots after the heal),
  8.55 against 9.12 GB with ML-DSA-sized votes.
- **M+ against P in stall runs.** Equal within 6 % at n = 32, K = 300 (0.89 to 1.10 GB on P,
  0.85 to 1.06 GB on M+). P needs more for the longer stalls: 2.32 against 2.06 GB at
  K = 2 000 and 7.16 against 6.36 GB at K = 10 000 (20 650 slots) in the `long/` runs, 1.15 and
  1.83 against 0.85 GB in the runs with 600 slots after the heal. At n = 190 P needs less: 5.0
  against 5.6 GB and 6.5 against 7.1 GB with stub votes, 8.0 against 8.6 GB with ML-DSA-sized
  votes. At n = 190 P's high-water mark is 2.6 GB at the heal, 3.2 GB at the end of the
  catch-up 0.7 s later and 5.0 GB at the end of the run (`phases[].hwm_kb` of
  `S4-stall_K300--n190-stub-seed1.json`); M's rises from 2.1 to 4.5 GB in the 10 s after the
  heal and to 5.7 GB by the end, M+'s from 2.1 to 4.1 GB and to 5.6 GB.
- This is the memory of a process that simulates all validators and every message in flight. It
  bounds what a run needs (8 GB for a 300-slot stall at n = 190 on P, 13 GB for S1 at n = 190
  on `d33` on any version); it is not a node's memory.
- Wall times depend on the load of the host and are given for planning only. The jobs of M+
  ran at another time than those of M and P.

## 9. Open slots against the gate width

| scenario | n | B | `max_open` on P | `max_open` on M and M+ |
|---|---|---|---|---|
| S1, S3 | 32 / 190 | 236 / 1 190 | 8 to 12 / 8 | 118 to 120 / 100 to 119 |
| S4 | 32 | 236 | 236 at every node (the gate is full during the stall) | 119 to 120 |
| S4 | 190 | 1 190 | 308 (300 stall slots and the steady 8; the gate does not bind) | 119 to 120 |
| S5 | 32 | 236 | 236 to 238 at the cut-off nodes | 119 to 120 |
| S5 | 190 | 1 190 | 307 at the cut-off nodes | 119 |
| S6, S7 | 32 | 236 | 9 to 17 | 113 to 119 |
| S8 | 32 | 236 | 37 (restart), 108 (late join), at the affected node | 119, 200 |

`max_open` is not comparable between the conductors: M and M+ open a window of 120 slots ahead
of time in every run, P opens a slot 600 ms before its deadline. On P the gate binds only in a
stall longer than B·τ: 23.6 s at n = 32, so every stall run at n = 32 declines, while at n = 190
(119 s) a 300-slot stall declines nothing. The book-and-decline path at n = 190 is not measured
by these runs (§11).

## 10. How to reproduce

Build the test binary once per version (`cargo test --release -p monad-pq-node --test eval
--no-run`) and start every job from it under a memory cap, from the directory `monad-pq-node`.

| version | source | `EVAL_LABEL` |
|---|---|---|
| M | `mcp-dev` at d6da7fb8f | `window-conductor` |
| M+ | the remote branch `mcp-dev-claude-sync-fallback` (three commits on d6da7fb8f) | `window-conductor-plus` |
| P | the fixed schedule on d6da7fb8f with the cumulative sync votes and the fallback on demand (this branch) | `fixed-schedule` |

```sh
source ../ENV.sh
env EVAL_NETWORK=global EVAL_LABEL=<label> EVAL_CATCHUP_STEP_MS=20 EVAL_SEEDS=<seeds> EVAL_N=<n> \
    MCP_SIM_THREADS=<6 at n = 32, 16 at n = 190> <parameters> EVAL_OUT=<directory> \
  systemd-run --user --scope -q -p MemoryMax=24G -p MemorySwapMax=0 \
  <target>/release/deps/eval-<hash> --exact scenarios::<test> --nocapture --test-threads 1
```

The wrapper used for the three versions does exactly this around `/usr/bin/time -v` and appends
the command, its exit status, wall time and peak memory to a log. `EVAL_B`, `EVAL_LEAD_MS` and
`EVAL_SKEW_BOUND_MS` are unset.

| job | test | parameters |
|---|---|---|
| `s1-n32-stub`, `s1-n32-mldsa` | `s1_steady` | `EVAL_N=32 EVAL_SLOTS=300` |
| `s1-n190-mldsa` | `s1_steady` | `EVAL_N=190 EVAL_SLOTS=60 EVAL_SIG=ml-dsa-44-sized` |
| `x-s1-n190-*-300slots-hollow` | `s1_steady` | `EVAL_N=190 PQ_SIM_SCHEME=d33_hollow EVAL_SLOTS=300 EVAL_WARMUP_SLOTS=100`, stub and ML-DSA-sized |
| `s3-n32-stub`, `s6-n32-stub`, `s7-n32-stub`, `s8-n32-stub` | `s3_loss`, `s6_silent_and_mute`, `s7_equivocation`, `s8_restart_and_late_join` | `EVAL_N=32` |
| `s4-K<K>-n32-*` | `s4_stall` | `EVAL_N=32 EVAL_STALL_K=<300, 2000, 10000> EVAL_POST_SLOTS=600`; K = 300 also with seeds 2,3, with `EVAL_HEAL_OFFSET_MS=50`, with ML-DSA-sized votes, with both, and with `EVAL_WITHHOLD_MS=150` |
| `s5-K<K>-n32-*` | `s5_minority` | `EVAL_N=32 EVAL_STALL_K=<300, 1000> EVAL_POST_SLOTS=600`, `EVAL_STALL_K=2000 EVAL_POST_SLOTS=2000`; K = 300 also with seeds 2,3, +50 ms, ML-DSA-sized |
| `s4-K300-n190-*`, `s5-K300-n190-*` | as above | `EVAL_N=190 PQ_SIM_SCHEME=d33_hollow EVAL_STALL_K=300 EVAL_POST_SLOTS=300` (S4 with ML-DSA-sized votes: `EVAL_POST_SLOTS=900`, under `timeout 5400`) |
| `long-s4-*` | `s4_stall` | the S4 jobs with `EVAL_POST_SLOTS` = 600 + K (n = 190: 600; n = 32, K = 300: seeds 1,2,3) |
| `sampled-s4-K300-n32-stub` | `s4_stall` | the long job of seed 1 with `EVAL_SAMPLE_MS=1000` |
| `series-s4-*` | `s4_stall` | the long jobs without `EVAL_CATCHUP_STEP_MS` and with `EVAL_SAMPLE_MS=100` (1000 at K = 10 000): n = 32, K = 300 for seeds 1, 2, 3, +50 ms, ML-DSA-sized, and with `EVAL_WITHHOLD_MS=150`; K = 2 000; K = 10 000; n = 190 with stub votes (600 slots after the heal) and with ML-DSA-sized votes (900) |
| K = 2 000 on seeds 2 and 3 | `s4_stall` | the `series-s4-*` job at K = 2 000 with `EVAL_SEEDS=2,3`; records in `series-K2000-seeds23/` |
| ML-DSA-sized | | add `EVAL_SIG=ml-dsa-44-sized` |

Records are deterministic: a rerun with these parameters reproduces every field apart from wall
time, memory and `params.engine`. Checked for the three versions: each `series/` record equals its
`long/` record in `slots`, `lanes`, `paths`, `recovery`, `timing`, `latency_ms`, `coda_views`
and `traffic.total`.

**The `series*/` records are thinned copies.** A run with `EVAL_SAMPLE_MS=100` writes 1.4 to
8 MB. The copies here keep every checkpoint that is not a sample unchanged, every sample from
5 s before the heal to 65 s after it, and elsewhere the samples on whole seconds from the heal
(for the heal 50 ms off the grid, from the slot boundary before it); of a kept sample they keep
`at_ms`, `label`, `ledger_records`, `cadence_commits`, `sent_bytes` and `sent_messages`. Every
other field is as the suite wrote it. `stall.py` prints the same figures from a thinned copy as
from the full record (checked for every one).

## 11. Limits of this evaluation

- **M+ is a port.** The two changes were ported from the fixed schedule's branch to the window
  conductor; the rule of the fallback on demand is not applied to the window agreement's own
  Coda. The changes for the worse on M+ (S3 with 10 % loss, S6 *coda-mute-leader* and *mute*,
  S5 at K = 1 000) are on one seed each and were not traced: the records do not tell a defect
  of the port from an effect of a change on the window conductor or from the seed.
- **Seeds.** Seed 1 only, except S4 and S5 at n = 32, K = 300, stub votes, and the S4 time
  series at K = 2 000: seeds 1, 2 and 3. Fault scenarios vary strongly with the seed, and which
  version enters the seal–Coda loop decides most differences after a heal. Single-seed
  differences (S3 at 10 % loss, S5 at n = 190, S5 at K = 1 000 and 2 000, S6, which S4
  configurations enter the loop, the loop at n = 190 with ML-DSA-sized votes) are not settled.
- **No per-slot data.** No latency from seal to emission, no time of a given block, no lanes
  over time (§2). The time series have a step of 100 ms (1 s at K = 10 000).
- **Nothing was traced.** The loop's slot-by-slot mechanism was traced on an earlier base only;
  here its signature in the records was checked (§4.5). The effect of the fallback on demand
  and of the cumulative sync votes is read from the message counts of the records of M, M+ and
  P (§4.3, §4.4). The causes of the differences in S3, S5 and S6 were not looked for.
- **n = 190 runs the fault scenarios on `d33_hollow`**: their DA byte meters read low. At
  n = 190 the stall is shorter than B·τ, so the decline book and the gate's limit are not
  exercised at that size; a stall of more than 1 190 slots would be needed.
- **S9 (scale) was not run**; S3, S6, S7 and S8 at n = 32 only.
- **The transport is not modelled**: sessions, handshakes after a silence, fragments and the
  paced dataplane are below the suite, on all three.
- **Signature time is not charged**: a range vote is signed once per deadline during a stall,
  and received ranges are verified; that CPU cost is in no figure. Neither is the CPU cost of
  the window agreement.
- **Memory is the simulator's** (§8).
- Explanations marked "inferred" were not traced in the code or by a dedicated run.
