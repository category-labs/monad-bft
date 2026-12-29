# Fixed slot schedule: evaluation against the window conductor

This report measures the Quantum Cadence node with the fixed slot schedule
(`docs/pq-fixed-schedule.md`) on the evaluation suite (`monad-pq-node/tests/eval/`, parameters
and metrics in its `README.md`) and compares it with the node it replaces, measured here with the
same suite, the same network model, the same seeds and the same commands.

**Revisions.** Both sides are built on `mcp-dev` at d6da7fb8f, and every figure of this report
was measured on it (2026-12-29).

- *Window conductor* (column "M"): `mcp-dev` at d6da7fb8f as it is. Slots are grouped in
  windows of 100. The validators agree on the first deadline of every window after the first by
  a Coda-based agreement (message kinds `window-coda` and `window-finalized`); a window opens
  when its agreement halts, and a validator gives its input once it has completed the window
  before past its sync boundary of 80 slots. At most 120 slots are open.
- *Fixed schedule* (column "P"): the same commit with the fixed slot schedule on top. Slot s has
  the deadline `D_s = 200 ms + s·τ` for good; a slot that is not open at its deadline is declined
  and decided empty.

An earlier version of this report compared the fixed schedule with an earlier conductor that had
no agreement on deadlines, on an earlier base; none of its figures is kept.
`docs/pq-eval-baseline.md` holds reference figures of the node that were not taken for this
report. It is not the baseline of this report: M is measured here.

**Records.** Under `docs/pq-eval-data/fixed-schedule/`, in `M/` and `P/` with the same file
names (`<scenario>--n<n>-<sig>-seed<seed>.json`) and the same sub-directories:

| directory | runs |
|---|---|
| `M/`, `P/` | S1, S3, S5 to S8, and S4 with 600 slots after the heal (300 at n = 190 with stub votes, 900 with ML-DSA-sized votes) |
| `long/` | S4 with 600 + K slots after the heal (n = 190: 600) |
| `series/` | the runs of `long/` with `EVAL_SAMPLE_MS` and without the catch-up probe, for the time series of §4 (and S4 at n = 190 with ML-DSA-sized votes, 900 slots after the heal); thinned, see §10 |
| `series-withhold150/`, `withhold150/` | S4 with `EVAL_WITHHOLD_MS=150`, with samples and without |
| `sampled/` | S4 with `EVAL_SAMPLE_MS=1000` and the catch-up probe |
| `s1-n190-300slots-hollow/` | S1 at n = 190 for 300 slots on `d33_hollow`, with a warm-up checkpoint |

`python3 monad-pq-node/tests/eval/compare.py docs/pq-eval-data/fixed-schedule/M
docs/pq-eval-data/fixed-schedule/P` tabulates the suite's figures of both;
`python3 monad-pq-node/tests/eval/stall.py docs/pq-eval-data/fixed-schedule/M/series
docs/pq-eval-data/fixed-schedule/P/series` the figures of §4.

## Summary

The two sides answer a full stall differently, and the suite's latency, on-time and recovery
figures measure that difference and nothing else (§2). The table gives what can be compared.
n = 32, K = 300, stub votes, seed 1 unless stated; M / P.

| quantity | M | P | section |
|---|---|---|---|
| steady state: on time, latency p50 / p99 ms (n = 32, ML-DSA-sized) | 100 %, 4.0 / 107.5 | 100 %, 4.0 / 107.6 | §3 |
| steady state: messages per second and validator at n = 190 | 12 718, of them 22.8 % for the window agreement | 9 824 | §3 |
| stall: Mbit/s, messages per second and validator | 0.68, 2 055 | 0.44, 696 | §4.3 |
| stall at n = 190, ML-DSA-sized: Mbit/s per validator | 227.4 | 66.5 | §4.3 |
| empty slots a stall of K slots leaves (no seal–Coda loop) | 46 to 49 | K to K + 5 | §4.1 |
| slot numbers behind the natural schedule after the stall | K·τ − 4.3 s for good: 25.8 s, 195.7 s, 995.7 s for K = 300, 2 000, 10 000 | none | §4.1 |
| first signed header sent after the heal | within 100 ms | within 100 ms | §4.2 |
| non-empty blocks 60 s after the heal, seeds 1 / 2 / 3 | 574 / 605 / 646 | 611 / 608 / 646 | §4.2 |
| the first second after the heal, stub votes: Mbit/s per validator, K = 300 / 2 000 / 10 000 | 15.0 / 15.0 / 15.1 | 30.1 / 72.4 / 240.7 | §4.3 |
| the same with ML-DSA-sized votes, K = 300, n = 32 / 190 | 115 / 1 003 (the uplink carries 1 000) | 53 / 322 | §4.3, §4.6 |
| the same with stub votes at n = 190, K = 300 | 62 | 181 | §4.6 |
| `coda` messages sent in the first second after the heal | 186 806 | 1 065 563 | §4.4 |
| S4 configurations of nine that enter the seal–Coda loop | 7 | 7 (one for 4 s) | §4.5 |
| S5 recovery at n = 190, stub / ML-DSA-sized, ms | 4 395 / 4 403 | 5 205 / 5 227 | §5 |
| S3 with 10 % loss: non-empty slots, latency p99 ms | 221, 573 | 209, 780 | §3 |
| simulator memory, S4 at n = 190, stub | 5.8 GB | 14.0 GB | §8 |

What the data supports:

- **Equal.** Steady state (latency, on-time, bytes). When production resumes after a heal: both
  send signed headers within 100 ms and emit 10 blocks per second from one second on. Blocks
  with payload over equal time when neither side is in the seal–Coda loop (646 / 646 at heal +
  60 s in seed 3; 644 / 648 with the withhold margin). S5 catch-up bytes, S6 with silent
  proposers, S7, S8. Both recover from the stall at n = 190 with ML-DSA-sized votes.
- **The fixed schedule is better.** Traffic during a stall (a third of the messages, 0.3 to 0.65
  of the bytes). Messages in steady state (no window agreement: 14 % fewer at n = 32, 23 % fewer
  at n = 190; the bytes differ by 0.2 to 3 %). The slot number stays a function of time: after a
  stall M's slots are due later than `D_s` by the stall's length less 4.3 s, for good. The burst
  after the heal with ML-DSA-sized votes: 53 against 115 Mbit/s per validator in the first
  second at n = 32, 322 against 1 003 at n = 190, where M's validators fill their uplink for
  that second and emit one block in it.
- **The window conductor is better.** Empty slots: a stall costs it 46 to 49 empty slots whatever
  its length, P one per slot of the stall. The burst after the heal with stub votes: constant in
  K on M, growing with K on P (2, 4.8 and 16 times M's bytes in the first second at K = 300,
  2 000, 10 000; 2.9 times at n = 190). `coda` messages after the heal (a fifth to an eighth of
  P's at K = 300). Simulator memory in stall runs. S3 with 10 % loss and S6 with a selective
  Coda leader (one seed each).
- **Mixed.** Which runs enter the seal–Coda loop (F-seal-coda-loop): both sides do, in different
  runs; in seed 1 it costs M 70 and P 37 empty slots. S5 recovery: M is 0.8 s shorter at
  n = 190, P shorter in three of five rows at n = 32, K = 300; at K = 1 000 and 2 000 the two
  differ by 40 s in opposite directions.
- **Not comparable.** `recovery_ms`, `latency_ms`, `on_time_all`, `missing` and `first_on_time`
  of S4 (§2, §4.7); `max_open`.

## 1. Setup

**Network.** The global WAN (`EVAL_NETWORK=global`): ten public-internet regions, stake heavy in
Europe and North America (`eu_na_heavy`), Δ = 200 ms, τ = 100 ms, jitter up to 3 ms, clock
offsets normal(0, 4 ms) per validator, a 1 Gbit/s serial uplink per validator, no loss (S3 adds
it). 5 lanes, seal lead L = Δ, repeater interval 2Δ backing off to 4Δ. Times are virtual time.
All runs on seed 1, except S4 and S5 at n = 32, K = 300, stub votes, which were run on seeds 1,
2 and 3 on both sides.

**Jobs.** 35 jobs per side with identical parameters (§10), and 10 more per side for the time
series of §4. Every job of both sides exited 0 under a memory cap of 24 GB; none was shrunk. No
run panicked or failed the agreement check; no record has a gap, an invalid proposal or a
vote equivocation. `backlog_missing` is 0 in every record but M's two S4 runs at K = 2 000 and
10 000 with 600 slots after the heal, which end before the slot numbers due by the heal have had
their turn (§2); their `long/` runs have 0.

**Fixed-schedule parameters.** The node's defaults, as recorded in every P record's `params`:

| n | gate width B (`gate_width`) | book window W (`book_window`) | open lead (`open_lead_ms`) | clock-skew bound (`clock_skew_bound_ms`) |
|---|---|---|---|---|
| 32 | 236 | 1 024 | 600 ms | 400 ms |
| 190 | 1 190 | 2 380 | 600 ms | 400 ms |

M's records have no such parameters; it has at most 120 slots open, and its `max_open` reads 113 to
120 in every run, the steady state included (200 at the late joiner of S8).
(`params.lead_ms` = 200 ms in the records is the seal lead L, not the open lead.)

**What the model includes and leaves out.** The caveats of `docs/pq-eval-baseline.md` ("What the
figures include") apply to both sides:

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
- *Natural deadline*: `D_s = 200 ms + s·τ`. The suite measures against it on both sides.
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

**What each side does with a full stall.** During a stall neither half has a quorum, so no slot
is decided on either side.

- On P the clock keeps opening slots until B are open and declines every later one at its
  deadline. After the heal the K slots of the stall are decided empty, from a few range
  messages, within 0.6 to 1.4 s; the slot due at the heal is the next one worked on. The stall
  costs K slot numbers; no deadline moves.
- On M the window that was open when the stall began (slots 0 to 99, the stall beginning at
  slot 50) stays open; no later window gets a deadline, since its agreement needs a quorum.
  After the heal the rest of that window, whose deadlines have passed, is decided (48 or 49
  blocks within the first second, 46 to 49 of the window's slots empty), and the next windows
  get their first deadlines by agreement, after the heal. The slot that the natural schedule
  has due at the heal is produced about a stall length later. No slot number is skipped and no
  slot stays undecided; every deadline after the stall is later than `D_s`.

**Consequence for the suite's figures.** `latency_ms`, `on_time_all`, `first_on_time`,
`missing` and `recovery_ms` are taken against `D_s`. On M after a stall of K slots every later
slot is (K·τ − 4.3 s) late by that measure, so its `latency_ms` p50 is the shift (25.8 s after a
30 s stall), `on_time_all` counts the 51 slots before the fault, `first_on_time` is never
reached, `recovery_ms` is the time until slot numbers 0 to `heal_slot` are emitted, which is the
shift, and `missing` counts slots whose turn has not come when the run ends. None of this says
that M produces blocks late or slowly: it produces 10 blocks per second again within a second
of the heal (§4.2). On P the same fields read well because the K empty slots count as emitted
and on time once the backlog is decided; `recovery_ms` there is the time to decide K empty
slots. Neither set describes how fast payload is finalized again.

**Quantities that mean the same on both sides**, derived from the `phases` checkpoints
(`stall.py`, suite README "Stalls on two slot numberings"):

| quantity | source | comparable |
|---|---|---|
| blocks emitted as a function of time since the heal | `ledger_records / n` at samples | yes |
| proposals disseminated as a function of time | `da-signed-header` sends / (n − 1) | yes, as a proxy: a disseminated proposal can still lose its lane |
| non-empty blocks at a time | blocks emitted − `slots.empty`, once the emitted blocks have passed `timing.last_empty_slot` | yes from that time on; a lower bound before |
| time of the first signed header sent after the heal | first sample with a new `da-signed-header` | yes, to the sample step of 100 ms; it does not tell a proposal for a slot of the backlog from a later one |
| time from which production is steady | first sample from which each of the next 5 s has at least 9.5 blocks and proposals at 90 % of the run's final rate | yes |
| empty slots, lanes committed and lost at the end of runs of equal virtual length | `slots.empty`, `lanes` | yes, with one bias: the suite classifies slots below the measured count only. P emits 20 or 21 blocks more in the 2 s tail of a run, which are in "blocks emitted" and in no other count; M's blocks all have slot numbers below it |
| traffic per interval, shares by kind | `sent_bytes`, `sent_messages` at checkpoints | yes |
| Coda slots, highest Coda view | `paths.coda`, `coda_views`, `nodes[].max_coda_view` | yes |
| how far the slot numbers are behind the natural schedule | slots due − blocks emitted | yes; it is what M loses and P does not |
| simulator memory | `/usr/bin/time`, `phases[].hwm_kb` | a rough proxy only: it is the memory of one process that simulates n validators and their message queues |

**Not available.** The records have no per-slot list and no seal times: there is no latency from
seal to emission, no time of the first non-empty block as such, and no count of lanes over time.
The time by which the last empty slot is passed and the proposals disseminated stand in for
them. The suite's Rust code was not changed to add them, so that both sides run the same suite.

**A defect of one checkpoint.** With the catch-up probe (`EVAL_CATCHUP_STEP_MS`, set in the jobs
of the main set, as in the suite's documented use) the `heal+5s` checkpoint is taken after the
probe. The probe runs until the backlog is emitted or for 10 s. On M's S4 runs, and on both
sides in S5 at K = 1 000 and 2 000, it runs the full 10 s, and `heal+5s` then holds the state at
heal + 10 s (checked: it equals the sample at heal + 10 s of the run without the probe). The
figures of §4 are therefore from the `series/` runs, taken without the probe; they reproduce
every other field of the `long/` records.

Scenarios without a moved deadline (S1, S3, S5, S6, S7, S8) are compared by the suite's own
figures.

## 3. Steady state and loss (S1, S3)

No faults. M / P where they differ.

| run | slots, on time, fast path | latency p50 / p99 / max, ms | Mbit/s per validator | messages per slot | `window-*` share on M: messages / bytes |
|---|---|---|---|---|---|
| n = 32, stub, `d33`, 300 slots | 300, 100 %, 100 % | 3.4 / 107.1 / 108.9 and 3.4 / 107.2 / 108.5 | 6.052 / 6.017 | 7 144 / 6 118 | 14.4 % / 0.59 % |
| n = 32, ML-DSA-sized, `d33`, 300 slots | 300, 100 %, 100 % | 4.0 / 107.5 / 109.5 and 4.0 / 107.6 / 109.5 | 17.978 / 17.942 | 7 144 / 6 118 | 14.4 % / 0.20 % |
| n = 190, ML-DSA-sized, `d33`, 60 slots | 60, 100 %, 100 % | 14.4 / 115.6 / 117.8 on both | 83.577 / 83.576 | 185 098 / 184 440 | 0.4 % / 0.0 % (60 slots: less than one window) |

Steady rate at n = 190 over 200 slots after a warm-up of 100 (`d33_hollow`, the `warmup` and
`measured` checkpoints of `s1-n190-300slots-hollow/`):

| votes | Mbit/s per validator, M / P | messages per second and validator, M / P | of M's: `window-coda`, `window-finalized` per second and validator | `window-*` share on M: messages / bytes | latency p50 / p99 / max, ms |
|---|---|---|---|---|---|
| stub | 10.62 / 10.30 | 12 718 / 9 824 | 2 390, 505 | 22.8 % / 3.07 % | −0.4 / 110.7 / 116.6 and −0.4 / 110.7 / 116.5 |
| ML-DSA-sized | 83.30 / 82.99 | 12 689 / 9 832 | 2 354, 503 | 22.5 % / 0.39 % | 2.9 / 114.1 / 121.8 on both |

Latency, on-time and path figures are equal. Every message kind other than the two of the window
agreement has the same count per slot on both sides (n = 32, stub: `vote` 995, `path-vote` 993,
`finalized`, `chain-vote` and `state-vote` 992, `da-chunk` 1 027, `da-signed-header` 129 per
slot). M sends in addition 828 `window-coda` and 198 `window-finalized` messages per slot at
n = 32 and 2 895 messages per second and validator at n = 190: the cost of agreeing on the
deadlines of each window. In bytes it is 0.32 Mbit/s per validator at n = 190. On P no slot is
declined (`declined_max` 0), at most 8 slots are open at once against B = 236 and 1 190, and no
range message is sent.

**Loss (S3)**, n = 32, stub votes, 300 slots:

| scenario | non-empty slots | on time | fast / Coda / gadget % | latency p50 / p99 / max, ms | lanes lost (of correct-occupied) | Coda records by highest view | Mbit/s per validator | messages per slot |
|---|---|---|---|---|---|---|---|---|
| S3, loss 1 % | 300 / 300 | 300 / 300 | 96.4 / 0.0 / 3.6 ; 96.3 / 0.0 / 3.7 | 8.6 / 305.1 / 433.5 ; 8.6 / 306.0 / 434.1 | 0 / 0 of 1236 | none ; none | 6.281 / 6.26 | 7190 / 6186 |
| S3, loss 10 % | 221 / 209 | 300 / 296 | 63.0 / 19.0 / 18.0 ; 60.3 / 23.7 / 16.0 | 304.4 / 573.3 / 633.0 ; 334.4 / 779.5 / 958.8 | 455 / 535 of 1236 | 0: 1824, none: 1 ; 0: 2219, 1: 26, 2: 32 | 5.984 / 5.661 | 8435 / 7609 |

With 1 % loss the two are equal. With 10 % loss M is better: 12 more non-empty slots, every slot
on time against 296, a latency p99 of 573 against 780 ms, 80 fewer lanes lost, and no Coda record
beyond view 0 where P has 26 in view 1 and 32 in view 2. One seed; the cause was not traced. On P
14.0 % of the messages of that run are range messages (an all-⊥ vote cast after the deadline
travels as a range).

## 4. Full stall (S4)

The network splits into two halves, neither with a quorum, for K slots from slot 50, then heals.
All figures of §4.1 to §4.6 are from the `series/` records.

### 4.1 What a stall costs

| n | K | votes | seed | run, s | blocks emitted (mean per validator) | empty slots | non-empty slots | behind the natural schedule at the end, s | lanes committed | lanes lost of correct-occupied | Coda slots (highest view) | last empty slot |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 127.2 | 1013 / 1271 | 119 / 339 | 894 / 911 | 25.8 / 0.0 | 3732 / 3857 | 619 of 4351 / 1536 of 5393 | 76 (1) / 43 (1) | 283 / 539 |
| 32 | 300 | stub | 2 | 127.2 | 1013 / 1270 | 88 / 342 | 925 / 908 | 25.8 / 0.1 | 3899 / 3821 | 452 of 4351 / 1572 of 5393 | 46 (2) / 46 (2) | 328 / 587 |
| 32 | 300 | stub | 3 | 127.2 | 1012 / 1270 | 47 / 305 | 966 / 945 | 25.9 / 0.1 | 4139 / 4049 | 212 of 4351 / 1344 of 5393 | 4 (1) / 9 (1) | 102 / 385 |
| 32 | 300 (+50 ms) | stub | 1 | 127.2 | 1012 / 1271 | 119 / 340 | 894 / 910 | 25.9 / 0.0 | 3734 / 3852 | 617 of 4351 / 1541 of 5393 | 76 (1) / 43 (1) | 283 / 540 |
| 32 | 300 | ML-DSA | 1 | 127.2 | 1013 / 1271 | 116 / 339 | 897 / 911 | 25.8 / 0.0 | 3741 / 3857 | 610 of 4351 / 1536 of 5393 | 73 (1) / 43 (1) | 284 / 539 |
| 32 | 2 000 | stub | 1 | 467.2 | 2714 / 4671 | 119 / 2000 | 2595 / 2650 | 195.7 / 0.0 | 11177 / 11515 | 617 of 11794 / 8753 of 20268 | 76 (0) / 4 (0) | 283 / 2055 |
| 32 | 10 000 | stub | 1 | 2067.2 | 10714 / 20670 | 119 / 10049 | 10595 / 10601 | 995.7 / 0.1 | 46178 / 46254 | 616 of 46794 / 44014 of 90268 | 76 (0) / 45 (0) | 283 / 10264 |
| 190 | 300 | stub | 1 | 97.2 | 712 / 971 | 46 / 313 | 666 / 637 | 25.9 / 0.0 | 2825 / 2691 | 210 of 3035 / 1389 of 4080 | 4 (1) / 15 (1) | 101 / 418 |
| 190 | 300 | ML-DSA | 1 | 127.2 | 1007 / 1271 | 104 / 302 | 903 / 948 | 26.4 / 0.0 | 3774 / 4065 | 551 of 4325 / 1328 of 5393 | 61 (1) / 4 (1) | 419 / 357 |

- **Empty slots.** M: 47 (seed 3) and 46 (n = 190, stub) where it does not enter the seal–Coda
  loop, 49 with the withhold margin (§4.5), and 88 to 119 where it does; the number does not
  depend on K (119 at K = 300, 2 000 and 10 000 in seed 1). P: the slots of the stall and a few more: 302
  with the withhold margin and at n = 190 with ML-DSA-sized votes, 305 in seed 3, 2 000 at
  K = 2 000, and 313 to 342 and 10 049 where it enters the loop. M is better by about K − 47
  slot numbers that carry payload instead of nothing.
- **The slot numbering.** After the stall M's blocks are behind the natural schedule by 25.8 to
  25.9 s at K = 300, 195.7 s at K = 2 000 and 995.7 s at K = 10 000, and stay there to the end
  of each run (K·τ less 4.3 s; ML-DSA-sized votes at n = 190: 26.4 s). P is behind by the
  latency of one block. A consumer that reads the time from the slot number is off by the sum
  of all stalls on M; on P it is not.
- **Payload over equal time.** Blocks emitted differ by the K empty ones; the non-empty slots at
  the end differ by −29 to +55 (P − M) with a tail bias of 20 to 21 against P (§2), the lanes
  committed by −134 to +338. The sign follows the seal–Coda loop: the side that is in it alone,
  or with more Coda slots, has fewer (§4.5). §4.2 has the counts at equal times after the heal,
  which have no tail bias.

### 4.2 Production after the heal

| n | K | votes | seed | first proposal after the heal, ms | blocks emitted since heal at +1 / +5 / +30 s | behind at +5 / +30 s, slots | proposals since heal at +1 / +5 / +30 s / end | last empty slot passed, s | steady production from, s | non-empty blocks at +30 / +60 s |
|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 100 / 100 | 48/86/341 / 304/344/599 | 263, 258 / 5, 1 | 203/295/1127/3841 / 214/341/1301/4015 | 19.4 / 19.2 | 18.5 / 17.7 | 274, 574 / 311, 611 |
| 32 | 300 | stub | 2 | 100 / 100 | 48/86/342 / 304/346/599 | 263, 258 / 3, 0 | 175/315/1239/3953 / 179/329/1243/3958 | 23.8 / 24.0 | 22.2 / 23.0 | 305, 605 / 309, 608 |
| 32 | 300 | stub | 3 | 100 / 100 | 49/92/342 / 305/350/600 | 258, 258 / 0, 0 | 169/346/1440/4155 / 175/334/1429/4144 | 1.2 / 3.8 | 0.0 / 2.2 | 346, 646 / 346, 646 |
| 32 | 300 (+50 ms) | stub | 1 | 150 / 150 | 48/86/340 / 306/346/599 | 263, 259 / 4, 1 | 202/296/1123/3837 / 224/348/1306/4019 | 19.4 / 19.2 | 18.8 / 17.8 | 273, 573 / 310, 610 |
| 32 | 300 | ML-DSA | 1 | 100 / 100 | 48/86/341 / 304/344/599 | 263, 258 / 5, 1 | 203/299/1141/3855 / 221/350/1310/4023 | 19.5 / 19.2 | 18.6 / 17.7 | 277, 577 / 311, 611 |
| 32 | 2 000 | stub | 1 | 100 / 100 | 48/87/342 / 2009/2049/2298 | 1962, 1957 / 0, 1 | 210/296/1131/11287 / 230/406/1501/11656 | 19.3 / 0.7 | 18.6 / 0.1 | 275, 575 / 350, 651 |
| 32 | 10 000 | stub | 1 | 1000 / 1000 | 49/87/342 / 6913/10045/10299 | 9962, 9957 / 4, 1 | 211/296/1131/46307 / 201/329/1269/46450 | 20.0 / 22.0 | 19.0 / 21.0 | 275, 575 / 301, 601 |
| 190 | 300 | stub | 1 | 100 / 100 | 49/91/341 / 307/345/600 | 259, 259 / 5, 0 | 1013/1194/2287/3687 / 1123/1254/2341/3741 | 1.3 / 7.1 | 0.0 / 6.1 | 346, 646 / 338, 638 |
| 190 | 300 | ML-DSA | 1 | 100 / 100 | 1/83/333 / 309/350/600 | 267, 267 / 0, 0 | 1016/1142/2006/4692 / 1108/1283/2377/5091 | 33.6 / 1.0 | 33.3 / 0.0 | >= 280, 582 / 349, 649 |

- **Both sides resume at once.** A signed header is sent within the first sample after the heal
  (100 ms; 150 ms for the heal 50 ms off the grid, 1 000 ms where the sample step is 1 s) on
  both sides, and from one second after the heal both emit 10 blocks per second. The exception
  is M at n = 190 with ML-DSA-sized votes, which emits one block in the first second (§4.6).
- **The backlog.** In the first second M emits 48 or 49 blocks (the slots of its open window
  that are past their deadlines), P emits the K blocks of the stall and the first ones after it
  (304 to 309 at K = 300; 2 009 at K = 2 000; 6 913 of 10 000 at K = 10 000, where the backlog
  takes 1.4 s).
- **Steady production** starts when the seal–Coda loop ends, on either side: at once in the runs
  that do not enter it (M in seed 3 and at n = 190 with stub votes, P at K = 2 000 and at
  n = 190 with ML-DSA-sized votes), after 2.2 s on P in seed 3, after 18 to 23 s in the other
  runs at n = 32, and at n = 190 after 6.1 s (P, stub votes) and 33.3 s (M, ML-DSA-sized
  votes). Where both sides are in the loop they pass their last empty slot at the same time
  (19.4 / 19.2 s in seed 1, 23.8 / 24.0 s in seed 2).
- **Non-empty blocks at heal + 60 s** (exact on both sides, the last empty slot being passed):
  574 / 611, 605 / 608 and 646 / 646 in seeds 1, 2 and 3; 573 / 610 off the grid; 577 / 611 with
  ML-DSA-sized votes; 575 / 651 at K = 2 000; 575 / 601 at K = 10 000; at n = 190 646 / 638
  with stub votes and 582 / 649 with ML-DSA-sized votes. Without the loop on either side the two are equal (seed 3 from heal + 30 s on;
  the withhold test: 344 / 348 at + 30 s, 644 / 648 at + 60 s).

### 4.3 Traffic

Mbit/s per validator, M / P, with the messages per second and validator in parentheses:

| n | K | votes | seed | stall | heal→+1 s | +1→+5 s | +5→+30 s | +30 s→end |
|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 0.68 / 0.44 (2055 / 696) | 14.99 / 30.10 (16962 / 45651) | 4.46 / 5.25 (4176 / 2274) | 5.49 / 5.92 (3326 / 2086) | 6.37 / 6.31 (2454 / 1928) |
| 32 | 300 | stub | 2 | 0.69 / 0.45 (2055 / 697) | 14.61 / 29.03 (17322 / 48036) | 6.08 / 6.14 (3891 / 2286) | 5.92 / 5.75 (3260 / 2118) | 6.39 / 6.33 (2455 / 1927) |
| 32 | 300 | stub | 3 | 0.69 / 0.45 (2077 / 699) | 13.60 / 28.86 (17632 / 47986) | 6.60 / 6.08 (3727 / 2191) | 6.45 / 6.33 (3049 / 1928) | 6.46 / 6.40 (2451 / 1933) |
| 32 | 300 (+50 ms) | stub | 1 | 0.68 / 0.44 (2057 / 698) | 15.99 / 35.17 (18361 / 57781) | 4.37 / 5.13 (4148 / 2247) | 5.48 / 5.90 (3323 / 2081) | 6.36 / 6.32 (2456 / 1928) |
| 32 | 300 | ML-DSA | 1 | 37.43 / 11.03 (2055 / 696) | 114.93 / 52.96 (17111 / 49501) | 23.36 / 22.27 (4188 / 2274) | 21.02 / 20.49 (3308 / 2086) | 18.31 / 18.26 (2453 / 1928) |
| 32 | 2 000 | stub | 1 | 0.63 / 0.38 (2074 / 683) | 15.00 / 72.41 (14194 / 127700) | 4.27 / 6.49 (4174 / 1949) | 5.50 / 6.35 (3309 / 1926) | 6.45 / 6.38 (2453 / 1934) |
| 32 | 10 000 | stub | 1 | 0.62 / 0.38 (2076 / 681) | 15.07 / 240.72 (14299 / 526069) | 4.27 / 33.91 (4159 / 69718) | 5.50 / 5.88 (3308 / 2116) | 6.46 / 6.40 (2453 / 1934) |
| 190 | 300 | stub | 1 | 3.37 / 1.89 (12023 / 3736) | 61.99 / 181.02 (133720 / 414792) | 15.41 / 11.97 (55100 / 11649) | 12.96 / 10.62 (32788 / 10099) | 10.83 / 10.40 (13515 / 9859) |
| 190 | 300 | ML-DSA | 1 | 227.41 / 66.48 (12013 / 3735) | 1002.85 / 321.57 (122106 / 414334) | 151.44 / 84.41 (66152 / 10017) | 115.98 / 83.12 (35141 / 9844) | 85.85 / 83.24 (13546 / 9858) |

Shares of the messages (of the bytes) in percent: `window-*` on M ; `range-*` on P ; `coda` M / P:

| n | K | votes | seed | stall | heal→+1 s | +1→+5 s | +5→+30 s | +30 s→end |
|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 0.0 (0.0) ; 43.7 (9.5) ; 2.0 (8.1) / 5.6 (12.4) | 5.9 (0.7) ; 1.3 (0.2) ; 34.4 (16.6) / 72.9 (37.6) | 40.6 (4.2) ; 11.1 (0.6) ; 12.7 (14.3) / 13.9 (7.7) | 33.1 (2.3) ; 5.6 (0.3) ; 8.4 (6.2) / 7.0 (3.0) | 21.5 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 32 | 300 | stub | 2 | 0.0 (0.0) ; 43.7 (9.3) ; 2.0 (7.9) / 5.8 (12.1) | 6.3 (0.8) ; 1.2 (0.2) ; 35.0 (16.5) / 74.6 (41.1) | 43.3 (3.1) ; 7.8 (0.4) ; 5.5 (4.3) / 9.6 (4.4) | 34.7 (2.2) ; 6.8 (0.3) ; 5.5 (3.6) / 8.5 (3.6) | 21.5 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 32 | 300 | stub | 3 | 0.0 (0.0) ; 43.6 (9.3) ; 2.0 (8.0) / 5.8 (12.2) | 5.5 (0.8) ; 1.3 (0.2) ; 37.2 (20.0) / 74.7 (41.9) | 45.2 (2.8) ; 5.8 (0.3) ; 0.1 (0.0) / 6.9 (3.2) | 36.7 (2.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) | 21.1 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 32 | 300 (+50 ms) | stub | 1 | 0.0 (0.0) ; 43.6 (9.5) ; 2.0 (8.0) / 5.6 (12.4) | 4.8 (0.6) ; 1.1 (0.2) ; 36.2 (18.1) / 77.5 (42.9) | 40.9 (4.3) ; 11.3 (0.6) ; 12.4 (14.1) / 14.1 (7.6) | 33.0 (2.3) ; 5.7 (0.3) ; 8.5 (6.2) / 7.1 (3.0) | 21.5 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 32 | 300 | ML-DSA | 1 | 0.0 (0.0) ; 43.7 (53.5) ; 2.0 (0.1) / 5.6 (0.5) | 5.8 (0.1) ; 1.2 (14.0) ; 34.8 (2.2) / 75.0 (23.6) | 40.5 (0.8) ; 11.1 (15.2) ; 12.6 (2.7) / 13.9 (1.8) | 33.3 (0.6) ; 5.6 (7.8) ; 8.1 (1.5) / 7.0 (0.9) | 21.5 (0.4) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 32 | 2 000 | stub | 1 | 0.0 (0.0) ; 45.3 (11.5) ; 1.9 (8.4) / 5.5 (13.7) | 10.3 (1.1) ; 0.5 (0.1) ; 28.6 (12.0) / 33.9 (20.0) | 40.0 (4.4) ; 0.0 (0.0) ; 13.7 (15.9) / 0.0 (0.0) | 32.9 (2.2) ; 0.0 (0.0) ; 8.3 (6.0) / 0.0 (0.0) | 21.2 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 32 | 10 000 | stub | 1 | 0.0 (0.0) ; 45.5 (11.8) ; 1.9 (8.5) / 5.5 (13.9) | 10.3 (1.1) ; 0.3 (0.1) ; 28.3 (11.9) / 26.3 (19.0) | 40.1 (4.3) ; 0.5 (0.1) ; 13.7 (16.0) / 28.3 (19.7) | 32.9 (2.2) ; 6.7 (0.3) ; 8.3 (6.0) / 8.1 (3.7) | 21.2 (1.1) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 190 | 300 | stub | 1 | 0.0 (0.0) ; 49.7 (13.6) ; 0.0 (0.0) / 0.0 (0.0) | 19.1 (4.6) ; 1.1 (0.3) ; 33.1 (31.6) / 82.1 (63.5) | 81.5 (32.6) ; 9.5 (1.2) ; 0.0 (0.0) / 14.5 (18.4) | 69.9 (19.9) ; 0.9 (0.1) ; 0.0 (0.0) / 1.1 (1.3) | 27.2 (4.2) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 190 | 300 | ML-DSA | 1 | 0.0 (0.0) ; 49.7 (54.1) ; 0.0 (0.0) / 0.0 (0.0) | 0.0 (0.0) ; 1.1 (18.4) ; 40.6 (2.1) / 81.8 (35.5) | 67.9 (3.3) ; 0.0 (0.0) ; 9.2 (2.3) / 0.0 (0.0) | 66.6 (2.3) ; 0.0 (0.0) ; 4.5 (1.6) / 0.0 (0.0) | 26.1 (0.5) ; 0.0 (0.0) ; 0.6 (0.1) / 0.0 (0.0) |

- **During the stall** P sends a third of M's messages (696 against 2 055 per second and
  validator at n = 32, 3 736 against 12 023 at n = 190) and 0.56 to 0.65 of its bytes with stub
  votes, 0.29 with ML-DSA-sized votes (11.0 against 37.4 Mbit/s at n = 32; 66.5 against 227.4 at
  n = 190, from `S4-stall_K300--n190-ml-dsa-44-sized-seed1.json` of the main set). On M 91 % of
  the messages of the stall (95 % at n = 190) are `vote` repeats of the open window; on P 44 to
  50 % are `range-vote` (one grown range per deadline and peer) and 28 to 33 % `vote` (the slots
  open when the stall began). Neither depends on K. M's window agreement sends nothing during a
  stall.
- **The first second after the heal, with stub votes,** costs P more, and more the longer the
  stall: 30 against 15 Mbit/s per validator at K = 300, 72 against 15 at K = 2 000, 241 against
  15 at K = 10 000, where the next four seconds are at 34 against 4 Mbit/s. M's burst does not
  depend on K. On P
  the bytes of that second are `coda` (38 %), `da-chunk` (24 %) and `state-vote` (19 %) at
  K = 300 and `state-vote` (54 %), `chain-vote` (23 %) and `coda` (19 %) at K = 10 000: Chain
  Sync and State Sync send one vote per emitted slot and peer, and P emits the K slots of the
  stall at once where M emits its slots at 10 per second. At n = 190 with stub votes the first
  second is 181 against 62 Mbit/s and 415 000 against 134 000 messages per second and validator.
- **With ML-DSA-sized votes the first second costs M more**: 115 against 53 Mbit/s per validator
  at n = 32 and 1 003 against 322 at n = 190 (§4.6). At n = 190, 95 % of M's bytes of that
  second are `vote` and `path-vote`, which carry a signature per slot; P's all-⊥ messages for
  the backlog are ranges with one signature each. P sends more messages in that second in every
  run (2.7 to 3.4 times M's at K = 300).
- The uplink (1 Gbit/s) is the limit in one run and for one second: M at n = 190 with
  ML-DSA-sized votes.
- **From 1 s after the heal** the byte rates are within a factor of 1.6 of each other, except
  at K = 10 000 (above) and at n = 190 with ML-DSA-sized votes (M 151 against 84 Mbit/s to
  + 5 s, 116 against 83 to + 30 s). M sends more messages: its window agreement is 40 to 45 %
  of its messages from + 1 to + 5 s and 33 to 37 % from + 5 to + 30 s at n = 32 (68 to 82 % and
  67 to 70 % at n = 190), against 21 % in the rest of the run (26 to 27 % at n = 190).
- **Afterwards** (heal + 30 s to the end) the rates are the steady ones: 6.4 / 6.3 Mbit/s and
  2 454 / 1 928 messages per second and validator at n = 32.

### 4.4 Coda after the heal (PF-18)

`coda` messages sent, M / P (the new Coda has one message kind):

| n | K | votes | seed | stall | heal→+1 s | +1→+5 s | +5→+30 s | +30 s→end |
|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 38688 / 37479 | 186806 / 1065563 | 67890 / 40486 | 224595 / 116932 | 0 / 0 |
| 32 | 300 | stub | 2 | 38688 / 38688 | 193781 / 1146442 | 27404 / 28148 | 144739 / 143499 | 0 / 0 |
| 32 | 300 | stub | 3 | 38998 / 38998 | 209684 / 1146287 | 372 / 19375 | 0 / 0 | 0 / 0 |
| 32 | 300 (+50 ms) | stub | 1 | 38688 / 37479 | 201841 / 1361117 | 65906 / 40455 | 226672 / 117366 | 0 / 0 |
| 32 | 300 | ML-DSA | 1 | 38688 / 37479 | 190526 / 1188478 | 67456 / 40548 | 213342 / 116901 | 0 / 0 |
| 32 | 2 000 | stub | 1 | 249984 / 242172 | 129921 / 1384026 | 73098 / 0 | 220255 / 0 | 0 / 0 |
| 32 | 10 000 | stub | 1 | 1241984 / 1203172 | 129704 / 4435325 | 72726 / 2525880 | 219976 / 137919 | 0 / 0 |
| 190 | 300 | stub | 1 | 0 / 0 | 8397648 / 64739304 | 0 / 1286901 | 0 / 527877 | 0 / 0 |
| 190 | 300 | ML-DSA | 1 | 0 / 0 | 9423540 / 64415547 | 4607253 / 0 | 7439607 / 0 | 992439 / 0 |

**P sends 5 to 8 times M's `coda` messages in the first second after the heal** at K = 300
(1.07 to 1.36 million against 0.19 to 0.21 million at n = 32; 64.7 against 8.4 million at
n = 190), 11 times at K = 2 000 and 34 times at K = 10 000, where the burst lasts into the
following seconds. On P the backlog has 4 Coda slots in every run (`recovery.backlog_paths.coda`
128 at n = 32, 760 at n = 190: the slots that had proposals when the stall began); every other
slot of the backlog is decided on the fast path, so nearly all of these messages belong to slots
that Coda does not decide.

The cause is PF-18 (`docs/pq-fixed-schedule-findings.md`): a slot that is open during the stall
starts Coda in the handler call in which it finalizes on the fast path, when the time is past
its deadline by 2Δ, and its Coda messages repeat until the agreed cap passes it. What was
verified on this base: the rule is in the code as before (`Chorus::apply_rules` runs the
fast-path finalization and then `adopt`, which starts the fallback also after the slot is
finalized; only a quorum of `Finalized` halts the slot), and the counts above. What was not: the
number of Coda starts per call, which needs a trace that the suite does not produce. The same
rule applies on M to the slots of its open window; M has 49 such slots and P up to B = 236 at
n = 32 (308 at n = 190, where the gate does not bind), which is the order of the ratio of the
bursts (inferred, not traced). The messages are small: at n = 32 the burst is 38 % of the bytes of a second in which
P sends 3.8 MB per validator.

The highest Coda view at any node is 1 on both sides in all S4 runs but seed 2, where it is 2 on
both (`coda_views`: 18 records in view 1 and 14 in view 2 on M, 22 and 10 on P).

### 4.5 The seal–Coda loop (F-seal-coda-loop, PF-19)

After a first Coda slot the proposer's chaining gate seals the following proposals late, late
seals split the votes, and split votes send further slots to Coda: slots alternate between
empty, Coda and normal until a late seal happens to land well
(`docs/pq-node-api/findings.md`, F-seal-coda-loop). The loop is in the base: it occurs on both
sides.

| run | in the loop: M / P | Coda slots: M / P | empty slots: M / P | last empty slot passed, s after the heal: M / P | `coda` messages from heal + 5 s to + 30 s: M / P |
|---|---|---|---|---|---|
| n = 32, K = 300, stub, seed 1 | yes / yes | 76 / 43 | 119 / 339 | 19.4 / 19.2 | 224595 / 116932 |
| n = 32, K = 300, stub, seed 2 | yes / yes | 46 / 46 | 88 / 342 | 23.8 / 24.0 | 144739 / 143499 |
| n = 32, K = 300, stub, seed 3 | no / briefly | 4 / 9 | 47 / 305 | 1.2 / 3.8 | 0 / 0 |
| n = 32, K = 300 (+50 ms), stub, seed 1 | yes / yes | 76 / 43 | 119 / 340 | 19.4 / 19.2 | 226672 / 117366 |
| n = 32, K = 300, ML-DSA, seed 1 | yes / yes | 73 / 43 | 116 / 339 | 19.5 / 19.2 | 213342 / 116901 |
| n = 32, K = 2 000, stub, seed 1 | yes / no | 76 / 4 | 119 / 2000 | 19.3 / 0.7 | 220255 / 0 |
| n = 32, K = 10 000, stub, seed 1 | yes / yes | 76 / 45 | 119 / 10049 | 20.0 / 22.0 | 219976 / 137919 |
| n = 190, K = 300, stub, seed 1 | no / yes | 4 / 15 | 46 / 313 | 1.3 / 7.1 | 0 / 527877 |
| n = 190, K = 300, ML-DSA, seed 1 | yes / no | 61 / 4 | 104 / 302 | 33.6 / 1.0 | 7439607 / 0 |

- **Both sides enter it, in different runs.** M in 7 of the 9 configurations (not in seed 3, not
  at n = 190 with stub votes), P in 7 (not at K = 2 000, not at n = 190 with ML-DSA-sized votes;
  in seed 3 for 4 s). Where both are in it they leave it at the same time after the heal, to
  0.2 s.
- **What it costs.** Against the withhold run of the same seed (49 / 302 empty slots, 4 / 4 Coda
  slots), seed 1 has 70 more empty slots and 72 more Coda slots on M and 37 and 39 more on P, in
  the same 19 s: M's loop is denser. A side that is in the loop alone is behind the other at
  heal + 60 s: P by 8 non-empty blocks at n = 190 with stub votes, M by 76 at K = 2 000 and by
  67 at n = 190 with ML-DSA-sized votes (§4.2).
- **With `EVAL_WITHHOLD_MS=150`** (a seal with less than 150 ms of lead left is withheld, so a
  late seal leaves its lane empty and splits no vote) neither side enters the loop
  (`series-withhold150/`): 4 Coda slots on both, last empty slot 105 / 357, passed 1.5 / 0.9 s
  after the heal, steady production from the heal on, 344 / 348 non-empty blocks at heal + 30 s,
  no `coda` message after heal + 5 s. The burst of the first second is unchanged (186 806 /
  1 065 098 `coda` messages), which separates the two effects: the burst is PF-18, the later Coda
  slots are the loop.
- The slot-by-slot mechanism (seal times, vote splits, a period of 6 slots) was traced on an
  earlier base and not again here; the records hold no per-slot data. On this base the records
  show its signature (Coda slots and empty slots well after the backlog, gone with the withhold
  margin), not its period.

### 4.6 n = 190 (F-repeat-overload)

On an earlier conductor, which opened every slot of a stall, the stall at n = 190 with
ML-DSA-sized votes did not recover: the repeats of a full window of open slots exceeded the
1 Gbit/s uplink (F-repeat-overload). On this base both sides recover from it.

| figure, M / P | stub votes | ML-DSA-sized votes |
|---|---|---|
| stall: Mbit/s per validator | 3.4 / 1.9 | 227.4 / 66.5 |
| first second after the heal: Mbit/s per validator | 62.0 / 181.0 | 1002.9 / 321.6 |
| heal + 1 s to + 5 s: Mbit/s per validator | 15.4 / 12.0 | 151.4 / 84.4 |
| heal + 5 s to + 30 s: Mbit/s per validator | 13.0 / 10.6 | 116.0 / 83.1 |
| heal + 30 s to the end: Mbit/s per validator | 10.8 / 10.4 | 85.8 / 83.2 |
| first proposal after the heal, ms | 100 / 100 | 100 / 100 |
| blocks emitted 1 s / 5 s / 30 s after the heal | 49, 91, 341 / 307, 345, 600 | 1, 83, 333 / 309, 350, 600 |
| steady production from, s after the heal | 0.0 / 6.1 | 33.3 / 0.0 |
| non-empty blocks at heal + 30 s / + 60 s | 346, 646 / 338, 638 | >= 280, 582 / 349, 649 |
| empty slots | 46 / 313 | 104 / 302 |
| Coda slots | 4 / 15 | 61 / 4 |
| `coda` messages in the first second, millions | 8.4 / 64.7 | 9.4 / 64.4 |
| behind the natural schedule at the end, s | 25.9 / 0.0 | 26.4 / 0.0 |

- **With stub votes** the uplink is far from its limit on both sides. M does not enter the
  seal–Coda loop and is steady from the heal; P enters it for 7 s and is 8 non-empty blocks
  behind at heal + 60 s. P's first second is 2.9 times M's in bytes and 7.7 times in `coda`
  messages.
- **With ML-DSA-sized votes M's first second after the heal is at the uplink's limit**: its
  validators hand 1 003 Mbit/s each to an uplink of 1 000 (the highest 1 048; 95 % of the bytes
  are `vote` and `path-vote`), and one block is emitted in that second, 51 in the next. The
  rate falls to 249 and 121 Mbit/s in the second and third second: the overload is transient.
  M then enters the seal–Coda loop for 33 s (61 Coda slots, 104 empty slots). P hands 322 Mbit/s
  to the uplink in the first second (the highest validator 354), emits the backlog in 0.7 s and
  is steady from the heal, with 4 Coda slots and 302 empty slots.
- **During the stall** M sends 227 Mbit/s per validator, P 66.5: on M the repeats of the votes of
  49 open slots, on P one grown range vote per deadline and the votes of the slots open when the
  stall began.
- The gate does not bind at n = 190 on P (B = 1 190 against a backlog of 350 slots; `max_open`
  308, nothing declined): the backlog is decided by opened slots whose late all-⊥ messages
  travel as ranges. Memory is in §8.

One seed, one stall length. The repeat load of B slots that are all open with per-slot messages
(F-repeat-overload's remaining case on P) is not produced by this scenario.

### 4.7 The suite's own figures

For the record; see §2 for why the S4 columns do not compare.

| n | K | votes | seed | `recovery_ms` | `first_on_time_ms` (slot) | `on_time_all` of measured | `finalized_all` | `latency_ms` p50 | `missing_max` |
|---|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 25799.9 / 638.1 | none / 1186.0 (356) | 51 / 952 of 1250 | 1012 / 1250 | 25765.5 / 40.8 | 238 / 0 |
| 32 | 300 | stub | 2 | 25784.8 / 645.1 | none / 1190.5 (356) | 51 / 952 of 1250 | 1012 / 1250 | 25753.1 / 40.6 | 238 / 0 |
| 32 | 300 | stub | 3 | 25809.9 / 678.7 | none / 1184.0 (356) | 51 / 952 of 1250 | 1012 / 1250 | 25763.4 / 15.9 | 238 / 0 |
| 32 | 300 (+50 ms) | stub | 1 | 25841.9 / 844.7 | none / 1236.9 (357) | 51 / 950 of 1250 | 1012 / 1250 | 25857.4 / 40.9 | 238 / 0 |
| 32 | 300 | ML-DSA | 1 | 25802.4 / 601.3 | none / 1186.6 (356) | 51 / 952 of 1250 | 1012 / 1250 | 25768.4 / 41.4 | 238 / 0 |
| 32 | 2 000 | stub | 1 | 195693.9 / 586.6 | none / 759.4 (2056) | 51 / 2653 of 4650 | 2713 / 4650 | 195650.3 / 43.2 | 1937 / 0 |
| 32 | 10 000 | stub | 1 | 995694.0 / 1400.9 | none / 1986.7 (10064) | 51 / 10644 of 20650 | 10713 / 20650 | 995636.1 / 105.3 | 9937 / 0 |
| 190 | 300 | stub | 1 | 25899.2 / 723.9 | none / 1389.6 (358) | 51 / 651 of 950 | 711 / 950 | 25838.0 / 36.8 | 239 / 0 |
| 190 | 300 | ML-DSA | 1 | 26803.2 / 708.9 | none / 993.9 (358) | 51 / 951 of 1250 | 1006 / 1250 | 26433.8 / 15.0 | 244 / 0 |

P's `recovery_ms` is the time to decide the K empty slots and does not grow with K (0.6 to 1.4 s).
P's `first_on_time` is slot 356 to 358 after a 300-slot stall and 2 056 and 10 064 at K = 2 000
and 10 000: the first non-empty slot that is on time is 6 to 14 slots after the heal. At n = 32
the gate is full during the stall (`max_open` 236 = B at every node); each node declined 66 to 69
slots at K = 300, 1 526 at K = 2 000 and 7 623 at K = 10 000 (`declined`).

## 5. Minority cut off (S5)

The f most remote validators are cut off for K slots while the rest keep finalizing, then
reconnect. No deadline moves on either side, so the suite's figures compare. M / P.

| n | K | votes | seed | recovery, ms | first on-time slot | non-empty slots | on time | cut-off: Mbit/s (msgs/s) per node | heal to caught up: MB per node | cap jumps, max | Coda slots | last empty slot |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 4806.1 / 5949.5 | 391 / 402 | 911 / 911 | 610 / 599 of 950 | 3.63 (2107) / 3.53 (1452) | 28.6 / 29.1 | 4 / 1 | 39 / 39 | 538 / 535 |
| 32 | 300 | stub | 2 | 7433.5 / 7009.8 | 417 / 413 | 950 / 950 | 585 / 589 of 950 | 3.60 (2144) / 3.50 (1489) | 30.4 / 30.0 | 4 / 1 | 0 / 0 | none / none |
| 32 | 300 | stub | 3 | 4263.8 / 4147.6 | 385 / 384 | 950 / 950 | 616 / 617 of 950 | 3.76 (2173) / 3.66 (1502) | 27.0 / 28.7 | 4 / 1 | 0 / 0 | none / none |
| 32 | 300 (+50 ms) | stub | 1 | 4844.4 / 3845.8 | 391 / 381 | 911 / 911 | 610 / 620 of 950 | 3.63 (2108) / 3.53 (1453) | 28.2 / 27.5 | 3 / 1 | 39 / 39 | 538 / 535 |
| 32 | 300 | ML-DSA | 1 | 5459.2 / 5948.9 | 397 / 402 | 913 / 911 | 604 / 599 of 950 | 23.28 (2107) / 15.01 (1452) | 40.6 / 41.5 | 5 / 1 | 37 / 39 | 536 / 535 |
| 32 | 1 000 | stub | 1 | 14958.9 / 54363.2 | 1192 / 1586 | 1601 / 1650 | 509 / 115 of 1650 | 3.59 (2177) / 3.48 (1450) | none / none | 5 / 1 | 49 / 0 | 1303 / none |
| 32 | 2 000 | stub | 1 | 82665.6 / 41281.5 | 2869 / 2455 | 4047 / 4050 | 1232 / 1646 of 4050 | 3.61 (2194) / 3.50 (1452) | none / none | 4 / 2 | 3 / 0 | 2072 / none |
| 190 | 300 | stub | 1 | 4395.2 / 5204.9 | 386 / 395 | 639 / 650 | 315 / 306 of 650 | 6.01 (11856) / 5.36 (7676) | 130.6 / 130.2 | 5 / 1 | 11 / 0 | 420 / none |
| 190 | 300 | ML-DSA | 1 | 4403.1 / 5227.1 | 387 / 395 | 637 / 650 | 314 / 306 of 650 | 128.77 (11866) / 75.26 (7676) | 187.5 / 179.3 | 4 / 1 | 13 / 0 | 432 / none |

`d33` at n = 32, `d33_hollow` at n = 190. "Heal to caught up" is from the `caught-up`
checkpoint, which exists where the backlog is emitted within 10 s. The first on-time slot is
reached at the recovery time in every row. No run left a gap or a missing slot.

- **Catch-up goes through Chain Sync on both sides and costs the same bytes** (within 7 %).
  Every cut-off node took its backlog from Chain Sync (`backlog_paths` at n = 32, K = 300, seed
  1: chain-sync 3 000 on M, 2 980 and gadget 20 on P, for the 10 cut-off nodes). On M a cut-off
  node makes 3 to 5 cap jumps, on P one (two in one run).
- **Recovery at K = 300, n = 32: no consistent difference.** P is shorter in seeds 2 and 3 and
  off the grid (by 0.1 to 1.0 s), longer in seed 1 with either signature size (by 0.5 and 1.1 s).
  Means over seeds 1 to 3: 5.50 s on M, 5.70 s on P; the spread across seeds is 3.2 and 2.9 s.
- **At n = 190 M recovers 0.8 s sooner** (4.40 against 5.20 s with stub votes, 4.40 against
  5.23 s with ML-DSA-sized votes; first on-time slot 386 and 387 against 395). One seed each; the
  cause was not traced. M has 11 and 13 Coda slots and empty slots up to 420 and 432 after the
  heal in these runs (the seal–Coda loop) and ends with 639 and 637 non-empty slots; P has no
  Coda slot and all 650 non-empty.
- **At K = 1 000 and 2 000 recovery takes 15 to 83 s and differs by 40 s in opposite
  directions**: 15.0 s on M against 54.4 s on P at K = 1 000 (509 against 115 slots on time),
  82.7 s against 41.3 s at K = 2 000 (1 232 against 1 646). On both sides the backlog comes by
  Chain Sync's pulls (about 930 000 `proposal-req` at K = 1 000 and 1.87 million at K = 2 000 on
  either side), so the time is Chain Sync's, not Cadence's; why it varies this much was not
  traced. One seed each: no conclusion about either side follows.
- **Traffic during the cut-off** (all validators): P sends two thirds of M's messages (1 452
  against 2 107 per second and validator at n = 32; 7 676 against 11 856 at n = 190) and 0.97 of
  its bytes with stub votes at n = 32, 0.64 and 0.58 with ML-DSA-sized votes at n = 32 and 190.
- **The seal–Coda loop** is entered by both sides in seed 1 at n = 32 (39 Coda slots on both,
  last empty slot 538 / 535), by neither in seeds 2 and 3, and by M alone at K = 1 000 (49 Coda
  slots), at n = 190 (11 and 13) and, for 3 Coda slots, at K = 2 000.
- **Gate width.** P's cut-off nodes reach `max_open` 236 to 238 at n = 32, up to two above
  B = 236: the suite counts materialized slots as open (README, `max_open`; PF-N1).

## 6. Silent proposers, mute validators, a selective Coda leader, equivocation (S6, S7)

n = 32, stub votes, `d33`, 300 slots, f = 10 faulty validators in S6; in S7 validator 0
equivocates. M / P; percentages and latencies M ; P.

| scenario | non-empty slots | on time | fast / Coda / gadget % | latency p50 / p99 / max, ms | lanes lost (of correct-occupied) | Coda records by highest view | Mbit/s per validator | messages per slot |
|---|---|---|---|---|---|---|---|---|
| S6 proposers | 287 / 287 | 300 / 300 | 100.0 / 0.0 / 0.0 ; 100.0 / 0.0 / 0.0 | 101.9 / 187.3 / 189.0 ; 101.8 / 187.3 / 188.8 | 0 / 0 of 831 | none ; none | 4.697 / 4.663 | 6735 / 5828 |
| S6 mute | 98 / 98 | 300 / 300 | 59.5 / 37.2 / 3.3 ; 58.8 / 38.0 / 3.2 | 482.9 / 703.4 / 705.0 ; 493.1 / 703.5 / 704.9 | 570 / 576 of 831 | 0: 2453 ; 0: 2508 | 2.021 / 1.912 | 7405 / 6166 |
| S6 coda-mute-leader | 33 / 32 | 265 / 254 | 67.3 / 28.2 / 4.5 ; 67.1 / 28.0 / 4.9 | 457.3 / 1362.5 / 1454.5 ; 483.6 / 1366.7 / 1456.4 | 807 / 810 of 846 | 0: 1686, 1: 153, 2: 20 ; 0: 1621, 1: 200, 2: 27 | 1.635 / 1.541 | 9076 / 7599 |
| S7 equivocation | 200 / 200 | 300 / 300 | 66.3 / 33.7 / 0.0 ; 66.3 / 33.7 / 0.0 | 400.5 / 585.8 / 587.9 ; 400.5 / 585.6 / 587.7 | 517 / 517 of 1161 | 0: 3131 ; 0: 3131 | 4.868 / 4.808 | 8493 / 7468 |

- *proposers*, *equivocation*: equal. S7 commits envelope A in 4 slots, B in 4 and neither in
  11 on both sides (`equivocation`).
- *mute*: both have every slot on time and 98 non-empty slots; P loses 6 more lanes and its
  latency p50 is 10 ms higher.
- *coda-mute-leader*: M has 11 more on-time slots (265 against 254) and one more non-empty
  slot; P's latency p50 is 26 ms higher, and it has more Coda records beyond view 0 (200 in view
  1 and 27 in view 2 against 153 and 20). One seed; the cause was not traced.

M sends 14 to 20 % more messages per slot in every row. On P no slot was declined, opened late
or jumped in any variant, and `max_open` is 9 to 17 against B = 236; range messages are 2 % of
the messages in *proposers*, 15 % in S7 and 23 % in *mute* and *coda-mute-leader*.

## 7. Restart and late join (S8)

n = 32, stub votes, `d33`. The affected validator is validator 31. M / P.

| variant | recovery, ms | first on-time slot | gaps / missing | slots from Chain Sync at the node | `cap_jumps` | slots opened late at the node | blocks emitted again | on time |
|---|---|---|---|---|---|---|---|---|
| restart (crash at slot 100, boot at slot 130, from its stores) | 546.0 / 547.6 | 130 / 130 | 0 / 0 both | 29 / 29 | 1 / 1 | 30 / 30 | 101 / 101 | 403 / 403 of 430 |
| late join (first boot at slot 100, empty stores) | 892.6 / 889.4 | 101 / 101 | 0 / 0 both | 101 / 100 | 1 / 1 | 101 / 100 | 0 / 0 | 299 / 299 of 400 |

The two sides agree within 4 ms. On P `max_open` at the affected node is 37 (restart) and 108
(late join), below B = 236, and 8 at the others; the runs have 62 and 93 `range-vote` messages
(PF-N5). On M `max_open` is 119 (200 at the late joiner).

## 8. Memory and wall time

Peak resident memory of the simulator process and wall time per job (`/usr/bin/time`; jobs ran up
to three at a time, n = 190 jobs one at a time on 16 threads, n = 32 jobs on 6). A job is one
process; the seed jobs run two or three seeds, S6 three variants, S8 two.

| job | wall time, s: M / P | peak memory, GB: M / P |
|---|---|---|
| `s4-K300-n32-stub` | 22 / 28 | 0.87 / 1.04 |
| `s1-n32-mldsa` | 8 / 12 | 0.63 / 0.61 |
| `s1-n32-stub` | 10 / 11 | 0.63 / 0.61 |
| `s1-n190-mldsa` | 21 / 25 | 13.13 / 13.10 |
| `s4-K300-n32-stub+50` | 25 / 27 | 0.87 / 1.04 |
| `s4-K300-n32-mldsa` | 25 / 29 | 0.87 / 1.05 |
| `s4-K300-n32-mldsa+50` | 25 / 29 | 0.87 / 1.05 |
| `s4-K300-n32-stub-seeds23` | 51 / 57 | 0.90 / 1.07 |
| `s5-K300-n32-stub` | 32 / 30 | 0.99 / 0.98 |
| `s5-K300-n190-stub` | 165 / 167 | 5.75 / 5.64 |
| `s5-K300-n32-stub+50` | 29 / 33 | 0.99 / 0.98 |
| `s5-K300-n32-mldsa` | 32 / 34 | 0.99 / 0.98 |
| `s5-K300-n32-stub-seeds23` | 64 / 67 | 1.02 / 1.02 |
| `s5-K300-n190-mldsa` | 163 / 169 | 5.76 / 5.65 |
| `s5-K1000-n32-stub` | 69 / 75 | 1.32 / 1.42 |
| `s4-K300-n190-stub` | 204 / 221 | 5.75 / 13.97 |
| `s5-K2000-n32-stub` | 198 / 202 | 2.62 / 2.63 |
| `s6-n32-stub` | 23 / 26 | 0.49 / 0.47 |
| `s8-n32-stub` | 30 / 32 | 0.70 / 0.69 |
| `s7-n32-stub` | 10 / 11 | 0.52 / 0.50 |
| `s3-n32-stub` | 20 / 22 | 0.63 / 0.62 |
| `s4-K300-n32-stub-withhold150` | 29 / 30 | 0.88 / 1.05 |
| `s4-K2000-n32-stub` | 39 / 45 | 0.87 / 1.69 |
| `long-s4-K300-n32-stub-seeds123` | 130 / 120 | 1.09 / 1.28 |
| `long-s4-K300-n32-stub+50` | 42 / 39 | 1.05 / 1.22 |
| `long-s4-K300-n32-mldsa` | 36 / 36 | 1.05 / 1.22 |
| `long-s4-K300-n32-mldsa+50` | 36 / 39 | 1.05 / 1.22 |
| `sampled-s4-K300-n32-stub` | 35 / 40 | 1.05 / 1.22 |
| `s4-K300-n190-mldsa` | 450 / 375 | 9.12 / 14.84 |
| `long-s4-K2000-n32-stub` | 102 / 115 | 2.07 / 2.84 |
| `s4-K10000-n32-stub` | 83 / 147 | 0.87 / 3.05 |
| `long-s4-K300-n190-stub` | 286 / 283 | 7.24 / 13.99 |
| `x-s1-n190-mldsa-300slots-hollow` | 75 / 78 | 4.00 / 3.84 |
| `long-s4-K10000-n32-stub` | 398 / 517 | 6.38 / 8.27 |
| `x-s1-n190-stub-300slots-hollow` | 64 / 74 | 4.01 / 3.85 |
| `series-s4-K300-n32-stub` | 40 / 40 | 1.06 / 1.23 |
| `series-s4-K300-n32-mldsa` | 39 / 39 | 1.06 / 1.24 |
| `series-s4-K300-n32-stub-seed2` | 41 / 40 | 1.07 / 1.24 |
| `series-s4-K300-n32-stub-withhold150` | 40 / 40 | 1.07 / 1.24 |
| `series-s4-K2000-n32-stub` | 114 / 115 | 2.14 / 2.91 |
| `series-s4-K300-n190-stub` | 346 / 275 | 7.26 / 14.04 |
| `series-s4-K10000-n32-stub` | 518 / 549 | 6.40 / 8.29 |
| `series-s4-K300-n32-stub-seed3` | 40 / 40 | 1.08 / 1.25 |
| `series-s4-K300-n32-stub+50` | 40 / 37 | 1.06 / 1.23 |
| `series-s4-K300-n190-mldsa` | 321 / 264 | 9.14 / 14.87 |

- Without a full stall the two are equal within 8 %.
- **In stall runs P needs more memory**: 1.04 to 1.28 GB against 0.87 to 1.09 GB at n = 32,
  K = 300; 2.84 against 2.07 GB at K = 2 000; 8.27 against 6.38 GB at K = 10 000 (20 650 slots);
  14.0 against 5.8 to 7.2 GB at n = 190 with stub votes and 14.8 against 9.1 GB with ML-DSA-sized
  votes. At n = 190 P's high-water mark rises from 2.6 GB at the heal to 13.9 GB at the end of
  the catch-up 0.74 s later (`phases[].hwm_kb` of `P/S4-stall_K300--n190-stub-seed1.json`),
  which is the burst of §4.3 and §4.4 in the simulator's queues (inferred). M's rises from 2.1
  to 4.5 GB in the 10 s after the heal and to 5.7 GB by the end.
- This is the memory of a process that simulates all validators and every message in flight. It
  bounds what a run needs (15 GB for a 300-slot stall at n = 190 on P); it is not a node's memory.
- Wall times depend on the load of the host and are given for planning only.

## 9. Open slots against the gate width

| scenario | n | B | `max_open` on P | `max_open` on M |
|---|---|---|---|---|
| S1, S3 | 32 / 190 | 236 / 1 190 | 8 to 13 / 8 | 119 to 120 / 100 to 119 |
| S4 | 32 | 236 | 236 at every node (the gate is full during the stall) | 119 to 120 |
| S4 | 190 | 1 190 | 308 (300 stall slots and the steady 8; the gate does not bind) | 119 to 120 |
| S5 | 32 | 236 | 236 to 238 at the cut-off nodes | 119 to 120 |
| S5 | 190 | 1 190 | 307 at the cut-off nodes | 119 |
| S6, S7 | 32 | 236 | 9 to 17 | 113 to 119 |
| S8 | 32 | 236 | 37 (restart), 108 (late join), at the affected node | 119, 200 |

`max_open` is not comparable: M opens a window of 120 slots ahead of time in every run, P opens
a slot 600 ms before its deadline. On P the gate binds only in a stall longer than B·τ: 23.6 s at
n = 32, so every stall run at n = 32 declines, while at n = 190 (119 s) a 300-slot stall
declines nothing. The book-and-decline path at n = 190 is not measured by these runs (§11).

## 10. How to reproduce

Build the test binary once per side (`cargo test --release -p monad-pq-node --test eval
--no-run`; M from a checkout of `mcp-dev` at d6da7fb8f, P from the fixed schedule on it) and
start every job from it under a memory cap, from the directory `monad-pq-node`:

```sh
source ../ENV.sh
env EVAL_NETWORK=global EVAL_LABEL=<label> EVAL_CATCHUP_STEP_MS=20 EVAL_SEEDS=<seeds> EVAL_N=<n> \
    MCP_SIM_THREADS=<6 at n = 32, 16 at n = 190> <parameters> EVAL_OUT=<directory> \
  systemd-run --user --scope -q -p MemoryMax=24G -p MemorySwapMax=0 \
  <target>/release/deps/eval-<hash> --exact scenarios::<test> --nocapture --test-threads 1
```

`EVAL_LABEL` is `window-conductor` (M) or `fixed-schedule` (P). The wrapper used for both sides
does exactly this around `/usr/bin/time -v` and appends the command, its exit status, wall time
and peak memory to a log. `EVAL_B`, `EVAL_LEAD_MS` and `EVAL_SKEW_BOUND_MS` are unset.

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
| ML-DSA-sized | | add `EVAL_SIG=ml-dsa-44-sized` |

Records are deterministic: a rerun with these parameters reproduces every field apart from wall
time, memory and `params.engine`. Checked here: each `series/` record equals its `long/` record
in `slots`, `lanes`, `paths`, `recovery`, `timing`, `latency_ms`, `coda_views` and
`traffic.total`.

**The `series/` records are thinned copies.** A run with `EVAL_SAMPLE_MS=100` writes 1.5 to
8 MB. The copies here keep every checkpoint that is not a sample unchanged, every sample from
5 s before the heal to 65 s after it, and elsewhere the samples on whole seconds from the heal;
of a kept sample they keep `at_ms`, `label`, `ledger_records`, `cadence_commits`, `sent_bytes`
and `sent_messages`. Every other field is as the suite wrote it. `stall.py` prints the same
figures from a thinned copy as from the full record (checked for every one).

## 11. Limits of this evaluation

- **Seeds.** Seed 1 only, except S4 and S5 at n = 32, K = 300, stub votes: seeds 1, 2 and 3.
  Fault scenarios vary strongly with the seed, and which side enters the seal–Coda loop decides
  most differences after a heal. Single-seed differences (S3 with 10 % loss, S6 with a selective
  leader, S5 at n = 190, S5 at K = 1 000 and 2 000) are not settled.
- **No per-slot data.** No latency from seal to emission, no time of a given block, no lanes
  over time (§2). The time series have a step of 100 ms (1 s at K = 10 000).
- **Nothing was traced.** PF-18's Coda starts and the loop's slot-by-slot mechanism were traced
  on an earlier base only; here their signatures in the records and the rule in the code were
  checked (§4.4, §4.5). The causes of the differences in S3, S5 and S6 were not looked for.
- **n = 190 runs the fault scenarios on `d33_hollow`**: their DA byte meters read low. At
  n = 190 the stall is shorter than B·τ, so the decline book and the gate's limit are not
  exercised at that size; a stall of more than 1 190 slots would be needed.
- **S9 (scale) was not run**; S3, S6, S7 and S8 at n = 32 only.
- **The transport is not modelled**: sessions, handshakes after a silence, fragments and the
  paced dataplane are below the suite, on both sides.
- **Signature time is not charged**: a range vote is signed once per deadline during a stall,
  and received ranges are verified; that CPU cost is in no figure. Neither is the CPU cost of
  M's window agreement.
- **Memory is the simulator's** (§8).
- Explanations marked "inferred" were not traced in the code or by a dedicated run.
