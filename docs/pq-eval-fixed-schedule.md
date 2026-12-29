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
- *Fixed schedule* (column "P"): the same commit with three changes on top.
  1. The fixed slot schedule. Slot s has the deadline `D_s = 200 ms + s·τ` for good; a slot
     that is not open at its deadline is declined and decided empty.
  2. Cumulative sync votes. A chain vote and a state vote count for every cap below them, and
     Chain Sync and State Sync cast one vote per run of slots that chains or executes in one
     step, not one per slot (F-cs-cumulative and F-ss-cumulative in
     `docs/pq-node-api/findings.md`).
  3. The fallback on demand. A validator that finalized a slot before it started Coda starts
     Coda for that slot only when a Coda message of another validator asks for it
     (P-fallback-on-demand in the same file).

Changes 2 and 3 are in components of the base (Chain Sync, State Sync, the slot consensus), not
in the schedule. M is measured as it is, without them. The rule that change 3 replaces is the
base's, so M's open slots after a stall would send fewer Coda messages with the same change;
that is not measured here.

Earlier versions of this report compared the fixed schedule with an earlier conductor that had
no agreement on deadlines, on an earlier base, and measured P without changes 2 and 3; none of
their figures is kept.
`docs/pq-eval-baseline.md` holds reference figures of the node that were not taken for this
report. It is not the baseline of this report: M is measured here.

**Records.** Under `docs/pq-eval-data/fixed-schedule/`, in `M/` and `P/` with the same file
names (`<scenario>--n<n>-<sig>-seed<seed>.json`) and the same sub-directories:

| directory | runs |
|---|---|
| `M/`, `P/` | S1, S3, S5 to S8, and S4 with 600 slots after the heal (300 at n = 190 with stub votes, 900 with ML-DSA-sized votes) |
| `long/` | S4 with 600 + K slots after the heal (n = 190: 600) |
| `series/` | the runs of `long/` with `EVAL_SAMPLE_MS` and without the catch-up probe, for the time series of §4 (and S4 at n = 190 with ML-DSA-sized votes, 900 slots after the heal); thinned, see §10 |
| `P/series-K2000-seeds23/` | P only: the `series/` run at K = 2 000 on seeds 2 and 3 (§4.5); thinned |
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
| stall: Mbit/s, messages per second and validator | 0.68, 2 055 | 0.38, 656 | §4.3 |
| stall at n = 190, ML-DSA-sized: Mbit/s per validator | 227.4 | 66.5 | §4.3 |
| empty slots a stall of K slots leaves (no seal–Coda loop) | 46 to 49 | K − 1 to K + 2 | §4.1 |
| slot numbers behind the natural schedule after the stall | K·τ − 4.3 s for good: 25.8 s, 195.7 s, 995.7 s for K = 300, 2 000, 10 000 | none | §4.1 |
| first signed header sent after the heal | within 100 ms | within 100 ms | §4.2 |
| non-empty blocks 60 s after the heal, seeds 1 / 2 / 3 | 574 / 605 / 646 | 611 / 648 / 646 | §4.2 |
| the first second after the heal, stub votes: Mbit/s per validator, K = 300 / 2 000 / 10 000 | 15.0 / 15.0 / 15.1 | 14.5 / 14.2 / 11.8 | §4.3 |
| the same in messages per second and validator | 16 962 / 14 194 / 14 299 | 4 256 / 4 150 / 6 126 | §4.3 |
| the same with ML-DSA-sized votes, K = 300, n = 32 / 190: Mbit/s per validator | 115 / 1 003 (the uplink carries 1 000) | 36 / 169 | §4.3, §4.6 |
| the same with stub votes at n = 190, K = 300 | 62 | 39 | §4.6 |
| `coda` messages sent in the first second after the heal | 186 806 | 36 394 | §4.4 |
| S4 configurations of nine that enter the seal–Coda loop | 7 | 6 (three of them for 2.5 to 7 s) | §4.5 |
| S5 recovery at n = 190, stub / ML-DSA-sized, ms | 4 395 / 4 403 | 5 210 / 5 227 | §5 |
| S3 with 10 % loss: non-empty slots, latency p99 ms | 221, 573 | 223, 573 | §3 |
| simulator memory, S4 at n = 190, stub | 5.8 GB | 5.0 GB | §8 |

What the data supports:

- **Equal.** Steady state (latency, on-time, bytes). When production resumes after a heal: both
  send signed headers within 100 ms and emit 10 blocks per second from one second on. Blocks
  with payload over equal time when neither side is in the seal–Coda loop (646 / 646 at heal +
  60 s in seed 3; 646 / 650 at n = 190 with stub votes; 644 / 648 with the withhold margin).
  S3 with 1 % and with 10 % loss. S5 catch-up bytes. S6 in all three variants, S7, S8. Both
  recover from the stall at n = 190 with ML-DSA-sized votes. Simulator memory without a stall
  and in the stall runs at n = 32, K = 300.
- **The fixed schedule is better.** Traffic during a stall (a third of the messages, 0.29 to
  0.57 of the bytes). Messages in steady state (no window agreement: 14 % fewer at n = 32, 23 %
  fewer at n = 190; the bytes differ by 0.2 to 3 %). The slot number stays a function of time:
  after a stall M's slots are due later than `D_s` by the stall's length less 4.3 s, for good.
  The first second after the heal: 0.23 to 0.43 of M's messages at n = 32 and 0.20 at n = 190;
  in bytes 0.79 to 0.97 of M's with stub votes at n = 32, 0.63 at n = 190, and with
  ML-DSA-sized votes 36 against 115 Mbit/s per validator at n = 32 and 169 against 1 003 at
  n = 190, where M's validators fill their uplink for that second and emit one block in it.
  The total of that second does not grow with K on either side. `coda` messages in the first second after the heal
  (0.11 to 0.29 of M's). Non-empty blocks 60 s after the heal: P has as many as M (seed 3) or
  more (by 4 to 76) in each of the nine S4 configurations; the differences follow the seal–Coda
  loop (§4.5). Simulator memory in the stall runs at n = 190 (5.0 against 5.8 GB
  with stub votes, 8.0 against 9.1 GB with ML-DSA-sized votes).
- **The window conductor is better.** Empty slots: a stall costs it 46 to 49 empty slots whatever
  its length, P one per slot of the stall. S5 recovery at n = 190 (0.8 s shorter, one seed per
  signature size). Simulator memory in the stall runs at K = 2 000 and 10 000 (2.1 against
  2.3 GB and 6.4 against 7.2 GB in the `long/` runs).
- **Mixed.** Which runs enter the seal–Coda loop (F-seal-coda-loop): M in 7 of the 9 S4
  configurations, P in 6, in three of them for 2.5 to 7 s; P is in it alone in one (seed 3,
  for 3.8 s), M alone in two. In seed 1 it costs M 70 and P 37 empty slots. The loop is the
  base's, and which runs enter it was not traced. S5 recovery at n = 32: at K = 300 P is
  shorter in seeds 2 and 3 and longer in seed 1; at K = 1 000 and 2 000 the two differ by 15
  and 32 s in opposite directions.
- **Not comparable.** `recovery_ms`, `latency_ms`, `on_time_all`, `missing` and `first_on_time`
  of S4 (§2, §4.7); `max_open`.

## 1. Setup

**Network.** The global WAN (`EVAL_NETWORK=global`): ten public-internet regions, stake heavy in
Europe and North America (`eu_na_heavy`), Δ = 200 ms, τ = 100 ms, jitter up to 3 ms, clock
offsets normal(0, 4 ms) per validator, a 1 Gbit/s serial uplink per validator, no loss (S3 adds
it). 5 lanes, seal lead L = Δ, repeater interval 2Δ backing off to 4Δ. Times are virtual time.
All runs on seed 1, except S4 and S5 at n = 32, K = 300, stub votes, which were run on seeds 1,
2 and 3 on both sides, and P's time series of S4 at K = 2 000, also run on seeds 2 and 3.

**Jobs.** 35 jobs per side with identical parameters (§10), and 10 more per side for the time
series of §4; on P one more, the time series at K = 2 000 on seeds 2 and 3. Every job of both
sides exited 0 under a memory cap of 24 GB; none was shrunk. No run panicked or failed the agreement check; no record has a gap, an invalid proposal or a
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
  messages, within 0.5 to 1.3 s; the slot due at the heal is the next one worked on. The stall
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
| S3, loss 1 % | 300 / 300 | 300 / 300 | 96.4 / 0.0 / 3.6 ; 96.2 / 0.0 / 3.8 | 8.6 / 305.1 / 433.5 ; 9.3 / 306.6 / 433.9 | 0 / 0 of 1236 | none ; none | 6.281 / 6.257 | 7190 / 6185 |
| S3, loss 10 % | 221 / 223 | 300 / 300 | 63.0 / 19.0 / 18.0 ; 61.7 / 20.1 / 18.3 | 304.4 / 573.3 / 633.0 ; 308.5 / 573.3 / 644.8 | 455 / 451 of 1236 | 0: 1824, none: 1 ; 0: 1924, none: 1 | 5.984 / 5.994 | 8435 / 7053 |

With 1 % loss the two are equal (P's latency p50 is 0.7 ms higher). With 10 % loss they are
equal within what one seed shows: 221 / 223 non-empty slots, every slot on time on both, a
latency p99 of 573.3 ms on both (p50 304.4 / 308.5 ms, max 633.0 / 644.8 ms), 455 / 451 lanes
lost, and no Coda record beyond view 0 on either. M sends 20 % more messages per slot (8 435
against 7 053). On P 12.8 % of the messages of that run are range messages (an all-⊥ vote cast
after the deadline travels as a range).

## 4. Full stall (S4)

The network splits into two halves, neither with a quorum, for K slots from slot 50, then heals.
All figures of §4.1 to §4.6 are from the `series/` records.

### 4.1 What a stall costs

| n | K | votes | seed | run, s | blocks emitted (mean per validator) | empty slots | non-empty slots | behind the natural schedule at the end, s | lanes committed | lanes lost of correct-occupied | Coda slots (highest view) | last empty slot |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 127.2 | 1013 / 1271 | 119 / 339 | 894 / 911 | 25.8 / 0.0 | 3732 / 3856 | 619 of 4351 / 1537 of 5393 | 76 (1) / 43 (1) | 283 / 539 |
| 32 | 300 | stub | 2 | 127.2 | 1013 / 1270 | 88 / 302 | 925 / 948 | 25.8 / 0.1 | 3899 / 4063 | 452 of 4351 / 1330 of 5393 | 46 (2) / 4 (2) | 328 / 357 |
| 32 | 300 | stub | 3 | 127.2 | 1012 / 1270 | 47 / 305 | 966 / 945 | 25.9 / 0.1 | 4139 / 4049 | 212 of 4351 / 1344 of 5393 | 4 (1) / 9 (1) | 102 / 385 |
| 32 | 300 (+50 ms) | stub | 1 | 127.2 | 1012 / 1271 | 119 / 301 | 894 / 949 | 25.9 / 0.0 | 3734 / 4074 | 617 of 4351 / 1319 of 5393 | 76 (1) / 4 (0) | 283 / 356 |
| 32 | 300 | ML-DSA | 1 | 127.2 | 1013 / 1271 | 116 / 339 | 897 / 911 | 25.8 / 0.0 | 3741 / 3856 | 610 of 4351 / 1537 of 5393 | 73 (1) / 43 (1) | 284 / 539 |
| 32 | 2 000 | stub | 1 | 467.2 | 2714 / 4671 | 119 / 2002 | 2595 / 2648 | 195.7 / 0.0 | 11177 / 11497 | 617 of 11794 / 8771 of 20268 | 76 (0) / 7 (0) | 283 / 2072 |
| 32 | 10 000 | stub | 1 | 2067.2 | 10714 / 20670 | 119 / 10049 | 10595 / 10601 | 995.7 / 0.1 | 46178 / 46257 | 616 of 46794 / 44011 of 90268 | 76 (0) / 46 (0) | 283 / 10264 |
| 190 | 300 | stub | 1 | 97.2 | 712 / 971 | 46 / 301 | 666 / 649 | 25.9 / 0.0 | 2825 / 2754 | 210 of 3035 / 1326 of 4080 | 4 (1) / 4 (1) | 101 / 356 |
| 190 | 300 | ML-DSA | 1 | 127.2 | 1007 / 1271 | 104 / 312 | 903 / 938 | 26.4 / 0.0 | 3774 / 4007 | 551 of 4325 / 1386 of 5393 | 61 (1) / 15 (1) | 419 / 417 |

- **Empty slots.** M: 47 (seed 3) and 46 (n = 190, stub) where it does not enter the seal–Coda
  loop, 49 with the withhold margin (§4.5), and 88 to 119 where it does; the number does not
  depend on K (119 at K = 300, 2 000 and 10 000 in seed 1). P: the slots of the stall and a few
  more: 301 and 302 where it does not enter the loop (seed 2, the heal off the grid, n = 190
  with stub votes, the withhold margin), 305, 312 and 2 002 where it is in it for 2.5 to 7 s,
  and 339 and 10 049 where it stays in it for about 20 s. M is better by about K − 47 slot
  numbers that carry payload instead of nothing.
- **The slot numbering.** After the stall M's blocks are behind the natural schedule by 25.8 to
  25.9 s at K = 300, 195.7 s at K = 2 000 and 995.7 s at K = 10 000, and stay there to the end
  of each run (K·τ less 4.3 s; ML-DSA-sized votes at n = 190: 26.4 s). P is behind by the
  latency of one block. A consumer that reads the time from the slot number is off by the sum
  of all stalls on M; on P it is not.
- **Payload over equal time.** Blocks emitted differ by the K empty ones; the non-empty slots at
  the end differ by −21 to +55 (P − M) with a tail bias of 20 to 21 against P (§2), the lanes
  committed by −90 to +340. The sign follows the seal–Coda loop: the side that is in it alone,
  or with more Coda slots, has fewer (§4.5). §4.2 has the counts at equal times after the heal,
  which have no tail bias.

### 4.2 Production after the heal

| n | K | votes | seed | first proposal after the heal, ms | blocks emitted since heal at +1 / +5 / +30 s | behind at +5 / +30 s, slots | proposals since heal at +1 / +5 / +30 s / end | last empty slot passed, s | steady production from, s | non-empty blocks at +30 / +60 s |
|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 100 / 100 | 48/86/341 / 304/344/599 | 263, 258 / 5, 1 | 203/295/1127/3841 / 221/347/1307/4021 | 19.4 / 19.2 | 18.5 / 17.7 | 274, 574 / 311, 611 |
| 32 | 300 | stub | 2 | 100 / 100 | 48/86/342 / 309/349/599 | 263, 258 / 0, 0 | 175/315/1239/3953 / 182/359/1452/4168 | 23.8 / 1.0 | 22.2 / 0.0 | 305, 605 / 349, 648 |
| 32 | 300 | stub | 3 | 100 / 100 | 49/92/342 / 305/350/600 | 258, 258 / 0, 0 | 169/346/1440/4155 / 174/333/1428/4144 | 1.2 / 3.8 | 0.0 / 2.2 | 346, 646 / 346, 646 |
| 32 | 300 (+50 ms) | stub | 1 | 150 / 150 | 48/86/340 / 309/349/599 | 263, 259 / 1, 1 | 202/296/1123/3837 / 224/404/1497/4210 | 19.4 / 0.8 | 18.8 / 0.1 | 273, 573 / 349, 649 |
| 32 | 300 | ML-DSA | 1 | 100 / 100 | 48/86/341 / 304/344/599 | 263, 258 / 5, 1 | 203/299/1141/3855 / 224/350/1311/4024 | 19.5 / 19.2 | 18.6 / 17.7 | 277, 577 / 311, 611 |
| 32 | 2 000 | stub | 1 | 100 / 100 | 48/87/342 / 2005/2049/2298 | 1962, 1957 / 0, 1 | 210/296/1131/11287 / 219/390/1486/11641 | 19.3 / 2.5 | 18.6 / 0.0 | 275, 575 / 348, 649 |
| 32 | 10 000 | stub | 1 | 1000 / 1000 | 49/87/342 / 7235/10048/10299 | 9962, 9957 / 2, 1 | 211/296/1131/46307 / 198/341/1268/46445 | 20.0 / 22.0 | 19.0 / 21.0 | 275, 575 / 301, 601 |
| 190 | 300 | stub | 1 | 100 / 100 | 49/91/341 / 309/350/600 | 259, 259 / 0, 0 | 1013/1194/2287/3687 / 1034/1209/2303/3703 | 1.3 / 0.9 | 0.0 / 0.0 | 346, 646 / 350, 650 |
| 190 | 300 | ML-DSA | 1 | 100 / 100 | 1/83/333 / 306/348/600 | 267, 267 / 2, 0 | 1016/1142/2006/4692 / 1114/1251/2332/5046 | 33.6 / 7.0 | 33.3 / 6.0 | >= 280, 582 / 339, 639 |

- **Both sides resume at once.** A signed header is sent within the first sample after the heal
  (100 ms; 150 ms for the heal 50 ms off the grid, 1 000 ms where the sample step is 1 s) on
  both sides, and from one second after the heal both emit 10 blocks per second. The exception
  is M at n = 190 with ML-DSA-sized votes, which emits one block in the first second (§4.6).
- **The backlog.** In the first second M emits 48 or 49 blocks (the slots of its open window
  that are past their deadlines), P emits the K blocks of the stall and the first ones after it
  (304 to 309 at K = 300; 2 005 at K = 2 000; 7 235 of 10 000 at K = 10 000, where the backlog
  takes 1.3 s).
- **Steady production** starts when the seal–Coda loop ends, on either side. It starts at the
  heal in the runs that do not enter the loop (M in seed 3 and at n = 190 with stub votes; P in
  seed 2, off the grid and at n = 190 with stub votes) and on P at K = 2 000; after 2.2 s on P
  in seed 3; after 6.0 s on P at n = 190 with ML-DSA-sized votes; after 17.7 to 21.0 s in P's
  other three runs; after 18.5 to 22.2 s in M's other runs at n = 32 and 33.3 s at n = 190 with
  ML-DSA-sized votes. Where both sides stay in the loop they pass their last empty slot at
  about the same time (19.4 / 19.2 s in seed 1, 19.5 / 19.2 s with ML-DSA-sized votes, 20.0 /
  22.0 s at K = 10 000).
- **Non-empty blocks at heal + 60 s** (exact on both sides, the last empty slot being passed):
  574 / 611, 605 / 648 and 646 / 646 in seeds 1, 2 and 3; 573 / 649 off the grid; 577 / 611 with
  ML-DSA-sized votes; 575 / 649 at K = 2 000; 575 / 601 at K = 10 000; at n = 190 646 / 650
  with stub votes and 582 / 639 with ML-DSA-sized votes. Without the loop on either side the
  two are equal within 4 (seed 3 from heal + 30 s on; n = 190 with stub votes; the withhold
  test: 344 / 348 at + 30 s, 644 / 648 at + 60 s).

### 4.3 Traffic

Mbit/s per validator, M / P, with the messages per second and validator in parentheses:

| n | K | votes | seed | stall | heal→+1 s | +1→+5 s | +5→+30 s | +30 s→end |
|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 0.68 / 0.38 (2055 / 656) | 14.99 / 14.54 (16962 / 4256) | 4.46 / 5.14 (4176 / 2118) | 5.49 / 5.86 (3326 / 1980) | 6.37 / 6.31 (2454 / 1928) |
| 32 | 300 | stub | 2 | 0.69 / 0.39 (2055 / 656) | 14.61 / 12.62 (17322 / 5002) | 6.08 / 6.48 (3891 / 1944) | 5.92 / 6.35 (3260 / 1930) | 6.39 / 6.34 (2455 / 1928) |
| 32 | 300 | stub | 3 | 0.69 / 0.39 (2077 / 657) | 13.60 / 12.03 (17632 / 4019) | 6.60 / 5.97 (3727 / 2026) | 6.45 / 6.33 (3049 / 1928) | 6.46 / 6.40 (2451 / 1933) |
| 32 | 300 (+50 ms) | stub | 1 | 0.68 / 0.38 (2057 / 657) | 15.99 / 15.15 (18361 / 4139) | 4.37 / 6.25 (4148 / 1902) | 5.48 / 6.36 (3323 / 1932) | 6.36 / 6.31 (2456 / 1928) |
| 32 | 300 | ML-DSA | 1 | 37.43 / 10.97 (2055 / 656) | 114.93 / 36.43 (17111 / 4307) | 23.36 / 22.15 (4188 / 2118) | 21.02 / 20.43 (3308 / 1980) | 18.31 / 18.26 (2453 / 1928) |
| 32 | 2 000 | stub | 1 | 0.63 / 0.33 (2074 / 645) | 15.00 / 14.21 (14194 / 4150) | 4.27 / 6.34 (4174 / 2000) | 5.50 / 6.34 (3309 / 1925) | 6.45 / 6.38 (2453 / 1934) |
| 32 | 10 000 | stub | 1 | 0.62 / 0.32 (2076 / 644) | 15.07 / 11.83 (14299 / 6126) | 4.27 / 5.58 (4159 / 2202) | 5.50 / 5.76 (3308 / 1999) | 6.46 / 6.40 (2453 / 1934) |
| 190 | 300 | stub | 1 | 3.37 / 1.89 (12023 / 3736) | 61.99 / 39.35 (133720 / 26764) | 15.41 / 10.53 (55100 / 10002) | 12.96 / 10.38 (32788 / 9844) | 10.83 / 10.40 (13515 / 9859) |
| 190 | 300 | ML-DSA | 1 | 227.41 / 66.48 (12013 / 3735) | 1002.85 / 169.30 (122106 / 23943) | 151.44 / 112.75 (66152 / 10805) | 115.98 / 86.18 (35141 / 9968) | 85.85 / 83.24 (13546 / 9858) |

Shares of the messages (of the bytes) in percent: `window-*` on M ; `range-*` on P ; `coda` M / P:

| n | K | votes | seed | stall | heal→+1 s | +1→+5 s | +5→+30 s | +30 s→end |
|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 0.0 (0.0) ; 46.4 (10.9) ; 2.0 (8.1) / 0.0 (0.0) | 5.9 (0.7) ; 14.0 (0.5) ; 34.4 (16.6) / 26.7 (7.0) | 40.6 (4.2) ; 11.9 (0.6) ; 12.7 (14.3) / 14.9 (7.7) | 33.1 (2.3) ; 5.9 (0.3) ; 8.4 (6.2) / 7.4 (3.1) | 21.5 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 32 | 300 | stub | 2 | 0.0 (0.0) ; 46.4 (10.5) ; 2.0 (7.9) / 0.0 (0.0) | 6.3 (0.8) ; 15.4 (0.7) ; 35.0 (16.5) / 34.6 (8.8) | 43.3 (3.1) ; 0.0 (0.0) ; 5.5 (4.3) / 0.0 (0.0) | 34.7 (2.2) ; 0.0 (0.0) ; 5.5 (3.6) / 0.0 (0.0) | 21.5 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 32 | 300 | stub | 3 | 0.0 (0.0) ; 46.4 (10.6) ; 2.0 (8.0) / 0.0 (0.0) | 5.5 (0.8) ; 15.0 (0.6) ; 37.2 (20.0) / 29.2 (7.6) | 45.2 (2.8) ; 6.3 (0.3) ; 0.1 (0.0) / 7.5 (3.2) | 36.7 (2.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) | 21.1 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 32 | 300 (+50 ms) | stub | 1 | 0.0 (0.0) ; 46.3 (10.9) ; 2.0 (8.0) / 0.0 (0.0) | 4.8 (0.6) ; 15.5 (0.5) ; 36.2 (18.1) / 16.9 (5.6) | 40.9 (4.3) ; 0.0 (0.0) ; 12.4 (14.1) / 0.0 (0.0) | 33.0 (2.3) ; 0.0 (0.0) ; 8.5 (6.2) / 0.0 (0.0) | 21.5 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 32 | 300 | ML-DSA | 1 | 0.0 (0.0) ; 46.4 (53.8) ; 2.0 (0.1) / 0.0 (0.0) | 5.8 (0.1) ; 13.8 (21.0) ; 34.8 (2.2) / 27.4 (2.9) | 40.5 (0.8) ; 11.9 (15.3) ; 12.6 (2.7) / 14.9 (1.8) | 33.3 (0.6) ; 5.9 (7.8) ; 8.1 (1.5) / 7.4 (0.9) | 21.5 (0.4) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 32 | 2 000 | stub | 1 | 0.0 (0.0) ; 47.9 (13.3) ; 1.9 (8.4) / 0.0 (0.0) | 10.3 (1.1) ; 14.1 (0.5) ; 28.6 (12.0) / 18.0 (5.8) | 40.0 (4.4) ; 3.6 (0.1) ; 13.7 (15.9) / 3.3 (1.1) | 32.9 (2.2) ; 0.0 (0.0) ; 8.3 (6.0) / 0.0 (0.0) | 21.2 (1.0) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 32 | 10 000 | stub | 1 | 0.0 (0.0) ; 48.1 (13.7) ; 1.9 (8.5) / 0.0 (0.0) | 10.3 (1.1) ; 34.9 (2.0) ; 28.3 (11.9) / 10.4 (5.9) | 40.1 (4.3) ; 14.8 (0.7) ; 13.7 (16.0) / 10.0 (5.6) | 32.9 (2.2) ; 7.2 (0.3) ; 8.3 (6.0) / 8.9 (3.8) | 21.2 (1.1) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 190 | 300 | stub | 1 | 0.0 (0.0) ; 49.7 (13.6) ; 0.0 (0.0) / 0.0 (0.0) | 19.1 (4.6) ; 15.5 (1.2) ; 33.1 (31.6) / 32.7 (20.7) | 81.5 (32.6) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) | 69.9 (19.9) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) | 27.2 (4.2) ; 0.0 (0.0) ; 0.0 (0.0) / 0.0 (0.0) |
| 190 | 300 | ML-DSA | 1 | 0.0 (0.0) ; 49.7 (54.1) ; 0.0 (0.0) / 0.0 (0.0) | 0.0 (0.0) ; 17.3 (30.9) ; 40.6 (2.1) / 31.2 (4.1) | 67.9 (3.3) ; 11.3 (15.1) ; 9.2 (2.3) / 16.1 (1.9) | 66.6 (2.3) ; 0.9 (1.3) ; 4.5 (1.6) / 1.0 (0.1) | 26.1 (0.5) ; 0.0 (0.0) ; 0.6 (0.1) / 0.0 (0.0) |

- **During the stall** P sends a third of M's messages (656 against 2 055 per second and
  validator at n = 32, 3 736 against 12 023 at n = 190) and 0.52 to 0.57 of its bytes with stub
  votes, 0.29 with ML-DSA-sized votes (11.0 against 37.4 Mbit/s at n = 32; 66.5 against 227.4 at
  n = 190). On M 91 % of the messages of the stall (95 % at n = 190) are `vote` repeats of the
  open window; on P 46 to 50 % are `range-vote` (one grown range per deadline and peer) and 30
  to 33 % `vote` (the slots open when the stall began). Neither depends on K. M's window
  agreement sends nothing during a stall. P sends no `coda` message during a stall; on M 2 % of
  the messages of the stall are `coda` at n = 32.
- **The total of the first second after the heal does not grow with K on either side.** With stub votes at
  n = 32 it is 14.5, 14.2 and 11.8 Mbit/s per validator on P for K = 300, 2 000 and 10 000,
  against 15.0, 15.0 and 15.1 on M (12.0 to 15.2 against 13.6 to 16.0 over the four runs at
  K = 300 with stub votes), and 4 256, 4 150 and 6 126 messages per second and validator
  against 16 962, 14 194 and 14 299. From the heal to + 5 s a validator sends 4.4, 5.0 and
  4.3 MB on P and 4.1, 4.0 and 4.0 MB on M. The table below gives the first second by kind
  (seed 1). On both sides most of the bytes are DA, the proposals of the slots after the heal
  (83 % on P at K = 300, 64 % on M).
- **What still grows with K on P is small.** At K = 10 000 the first second has 2 000
  `chain-vote` and `state-vote` messages per validator (403 at K = 300) and 2 136 range
  messages (596): together 1.2 of 11.8 Mbit/s. The backlog is emitted in runs: the slot
  consensus decides a decline range of at most `book_window` (1 024) slots past the agreed cap,
  so a stall of K slots is emitted in about K / 1 024 steps, and each step costs one chain
  vote, one state vote and the ranges of the slots the gate opens next (the link from the
  counts to the steps is inferred, not traced). The gate opens up to B further past slots late
  after each step: a node opened 3, 242 and 2 153 slots late for K = 300, 2 000 and 10 000.
  These slots are decided on the fast path and send no Coda message: `coda` is 1 137, 749 and
  639 messages per validator in the first second (§4.4), and `vote`, `path-vote` and
  `finalized` do not grow either (990, 976, 429).
- **With ML-DSA-sized votes the first second costs M more**: 115 against 36 Mbit/s per validator
  at n = 32 and 1 003 against 169 at n = 190 (§4.6). At n = 190, 95 % of M's bytes of that
  second are `vote` and `path-vote`, which carry a signature per slot; P's all-⊥ messages for
  the backlog are ranges with one signature each.
- The uplink (1 Gbit/s) is the limit in one run and for one second: M at n = 190 with
  ML-DSA-sized votes.
- **From 1 s after the heal** the byte rates are within a factor of 1.5 of each other. M sends
  more messages: its window agreement is 40 to 45 % of its messages from + 1 to + 5 s and 33 to
  37 % from + 5 to + 30 s at n = 32 (68 to 82 % and 67 to 70 % at n = 190), against 21 % in the
  rest of the run (26 to 27 % at n = 190).
- **Afterwards** (heal + 30 s to the end) the rates are the steady ones: 6.4 / 6.3 Mbit/s and
  2 454 / 1 928 messages per second and validator at n = 32.

The first second after the heal by kind, n = 32, stub votes, seed 1 (`series/`):

| per validator, heal to + 1 s: messages (Mbit/s) | P, K = 300 | P, K = 2 000 | P, K = 10 000 | M, K = 300 | M, K = 2 000 | M, K = 10 000 |
|---|---|---|---|---|---|---|
| all kinds | 4 256 (14.54) | 4 150 (14.21) | 6 126 (11.83) | 16 962 (14.99) | 14 194 (15.00) | 14 299 (15.07) |
| DA (`da-chunk`, `da-signed-header`) | 851 (12.10) | 830 (11.84) | 642 (9.47) | 655 (9.66) | 727 (10.57) | 730 (10.61) |
| `vote`, `path-vote`, `finalized` | 990 (1.09) | 976 (1.06) | 429 (0.42) | 7 518 (1.68) | 5 933 (1.41) | 5 963 (1.41) |
| `coda` | 1 137 (1.02) | 749 (0.82) | 639 (0.70) | 5 838 (2.49) | 4 060 (1.80) | 4 053 (1.80) |
| `chain-vote`, `state-vote` | 403 (0.17) | 733 (0.33) | 2 000 (0.92) | 1 668 (0.95) | 1 725 (0.96) | 1 807 (0.99) |
| `range-*` | 596 (0.07) | 584 (0.06) | 2 136 (0.24) | 0 (0.00) | 0 (0.00) | 0 (0.00) |
| `window-*` | 0 (0.00) | 0 (0.00) | 0 (0.00) | 1 005 (0.11) | 1 469 (0.16) | 1 467 (0.16) |
| heal to + 5 s, all kinds: messages (MB) | 12 727 (4.39) | 12 149 (4.95) | 14 935 (4.27) | 33 666 (4.10) | 30 889 (4.01) | 30 936 (4.02) |
| slots opened late per node (`opened_late`, mean over the run) | 3 | 242 | 2153 | 3 | 3 | 3 |

### 4.4 Coda after the heal (PF-18, P-fallback-on-demand)

`coda` messages sent, M / P (the new Coda has one message kind):

| n | K | votes | seed | stall | heal→+1 s | +1→+5 s | +5→+30 s | +30 s→end |
|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 38688 / 0 | 186806 / 36394 | 67890 / 40517 | 224595 / 116870 | 0 / 0 |
| 32 | 300 | stub | 2 | 38688 / 0 | 193781 / 55366 | 27404 / 0 | 144739 / 0 | 0 / 0 |
| 32 | 300 | stub | 3 | 38998 / 0 | 209684 / 37541 | 372 / 19375 | 0 / 0 | 0 / 0 |
| 32 | 300 (+50 ms) | stub | 1 | 38688 / 0 | 201841 / 21297 | 65906 / 0 | 226672 / 0 | 0 / 0 |
| 32 | 300 | ML-DSA | 1 | 38688 / 0 | 190526 / 37758 | 67456 / 40517 | 213342 / 116963 | 0 / 0 |
| 32 | 2 000 | stub | 1 | 249984 / 0 | 129921 / 23963 | 73098 / 8525 | 220255 / 0 | 0 / 0 |
| 32 | 10 000 | stub | 1 | 1241984 / 0 | 129704 / 20460 | 72726 / 28241 | 219976 / 141639 | 0 / 0 |
| 190 | 300 | stub | 1 | 0 / 0 | 8397648 / 1663578 | 0 / 0 | 0 / 0 | 0 / 0 |
| 190 | 300 | ML-DSA | 1 | 0 / 0 | 9423540 / 1418445 | 4607253 / 1318275 | 7439607 / 496314 | 992439 / 0 |

**P sends 0.11 to 0.29 of M's `coda` messages in the first second after the heal** (21 297 to
55 366 against 186 806 to 209 684 at n = 32, K = 300; 23 963 against 129 921 at K = 2 000;
20 460 against 129 704 at K = 10 000; 1.7 against 8.4 million at n = 190 with stub votes and
1.4 against 9.4 million with ML-DSA-sized votes), and none during the stall. The number does
not grow with K. On P the backlog has 4 Coda slots in every run (`recovery.backlog_paths.coda`
128 at n = 32, 760 at n = 190: the slots that had proposals when the stall began); every other
slot of the backlog is decided on the fast path. With the withhold margin, which leaves no Coda
slot after the backlog (§4.5), P's first second has 35 929 `coda` messages and the rest of the
run none: the messages of the first second are those of the 4 Coda slots of the backlog
(inferred from the counts).

This is PF-18 (`docs/pq-fixed-schedule-findings.md`) after its fix. In the base a slot that is
open during the stall started Coda in the handler call in which it finalized on the fast path,
when the time was past its deadline by 2Δ, and its Coda messages repeated until the agreed cap
passed it. P's rule: a validator that finalized a slot before it started Coda starts Coda for
it only when a Coda message of another validator arrives (P-fallback-on-demand in
`docs/pq-node-api/findings.md`; `QuantumChorus::adopt` in
`monad-pq-cadence/src/slot/chorus.rs`). What was verified here: the rule in the code, and the
counts above. The number of Coda starts per call was not traced. M has the base's rule for the
slots of its open window (49 past their deadline in these runs); the same change would apply
to it and was not measured on it.

The highest Coda view at any node is at most 1 on both sides in all S4 runs but seed 2, where it
is 2 on both (`coda_views`: 18 records in view 1 and 14 in view 2 on M, 36 and 15 on P).

### 4.5 The seal–Coda loop (F-seal-coda-loop, PF-19)

After a first Coda slot the proposer's chaining gate seals the following proposals late, late
seals split the votes, and split votes send further slots to Coda: slots alternate between
empty, Coda and normal until a late seal happens to land well
(`docs/pq-node-api/findings.md`, F-seal-coda-loop). The loop is in the base: it occurs on both
sides.

| run | in the loop: M / P | Coda slots: M / P | empty slots: M / P | last empty slot passed, s after the heal: M / P | `coda` messages from heal + 5 s to + 30 s: M / P |
|---|---|---|---|---|---|
| n = 32, K = 300, stub, seed 1 | yes / yes | 76 / 43 | 119 / 339 | 19.4 / 19.2 | 224595 / 116870 |
| n = 32, K = 300, stub, seed 2 | yes / no | 46 / 4 | 88 / 302 | 23.8 / 1.0 | 144739 / 0 |
| n = 32, K = 300, stub, seed 3 | no / briefly | 4 / 9 | 47 / 305 | 1.2 / 3.8 | 0 / 0 |
| n = 32, K = 300 (+50 ms), stub, seed 1 | yes / no | 76 / 4 | 119 / 301 | 19.4 / 0.8 | 226672 / 0 |
| n = 32, K = 300, ML-DSA, seed 1 | yes / yes | 73 / 43 | 116 / 339 | 19.5 / 19.2 | 213342 / 116963 |
| n = 32, K = 2 000, stub, seed 1 | yes / briefly | 76 / 7 | 119 / 2002 | 19.3 / 2.5 | 220255 / 0 |
| n = 32, K = 10 000, stub, seed 1 | yes / yes | 76 / 46 | 119 / 10049 | 20.0 / 22.0 | 219976 / 141639 |
| n = 190, K = 300, stub, seed 1 | no / no | 4 / 4 | 46 / 301 | 1.3 / 0.9 | 0 / 0 |
| n = 190, K = 300, ML-DSA, seed 1 | yes / yes | 61 / 15 | 104 / 312 | 33.6 / 7.0 | 7439607 / 496314 |

- **Both sides enter it, not in the same runs.** M in 7 of the 9 configurations (not in seed 3,
  not at n = 190 with stub votes). P in 6: for about 20 s in seed 1, with ML-DSA-sized votes
  and at K = 10 000, and for 3.8 s in seed 3, 2.5 s at K = 2 000 and 7.0 s at n = 190 with
  ML-DSA-sized votes; not in seed 2, not off the grid, not at n = 190 with stub votes. P is in
  it alone in seed 3; M alone in seed 2, off the grid and, apart from P's 2.5 s, at K = 2 000.
  Where both stay in it they leave it at the same time after the heal, to 0.3 s (2 s at
  K = 10 000).
- **Seed 1 on and off the grid.** With the heal 50 ms off the slot grid P does not enter the
  loop in seed 1 (4 Coda slots, 301 empty slots), on the grid it does (43 and 339); M enters it
  in both. Which runs enter the loop was not traced.
- **What it costs.** Against the withhold run of the same seed (49 / 302 empty slots, 4 / 4 Coda
  slots), seed 1 has 70 more empty slots and 72 more Coda slots on M and 37 and 39 more on P, in
  the same 19 s: M's loop is denser. A side that is in the loop alone, or for longer, is behind
  the other at heal + 60 s: M by 43 non-empty blocks in seed 2, by 76 off the grid, by 74 at
  K = 2 000 and by 57 at n = 190 with ML-DSA-sized votes; in seed 3, where P is in it for
  3.8 s, the two are equal at heal + 30 s and + 60 s (§4.2).
- **With `EVAL_WITHHOLD_MS=150`** (a seal with less than 150 ms of lead left is withheld, so a
  late seal leaves its lane empty and splits no vote) neither side enters the loop
  (`series-withhold150/`): 4 Coda slots on both, last empty slot 105 / 357, passed 1.5 / 0.9 s
  after the heal, steady production from the heal on, 344 / 348 non-empty blocks at heal + 30 s,
  no `coda` message after heal + 5 s. The first second is unchanged on both (186 806 / 35 929
  `coda` messages against 186 806 / 36 394 without the margin).
- The slot-by-slot mechanism (seal times, vote splits, a period of 6 slots) was traced on an
  earlier base and not again here; the records hold no per-slot data. On this base the records
  show its signature (Coda slots and empty slots well after the backlog, gone with the withhold
  margin), not its period.

**K = 2 000 on three seeds, P only** (`P/series-K2000-seeds23/` and `P/series/`; M was not run
on seeds 2 and 3). The loop occurs for 2.5 and 7.5 s in seeds 1 and 2 and not in seed 3. In all
three the first second after the heal costs 11.6 to 14.2 Mbit/s per validator and a node opens
239 to 243 slots late:

| seed | empty slots | Coda slots (highest view) | last empty slot | last empty slot passed, s | steady production from, s | non-empty blocks at +30 / +60 s | first second: Mbit/s (messages per second) per validator | `coda` messages in the first second | `coda` messages from + 1 s to + 5 s | slots opened late per node, mean | `recovery_ms` |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 2002 | 7 (0) | 2072 | 2.5 | 0.0 | 348, 649 | 14.21 (4150) | 23963 | 8525 | 242 | 488.0 |
| 2 | 2012 | 16 (1) | 2122 | 7.5 | 6.5 | 339, 639 | 11.56 (3764) | 28582 | 32209 | 239 | 591.0 |
| 3 | 1999 | 4 (0) | 2054 | 0.7 | 0.0 | 351, 652 | 13.03 (4201) | 20956 | 0 | 243 | 471.7 |

The heal is at slot 2 050. In seed 1 three slots after the backlog go through Coda and the last
empty slot is slot 2 072; in seed 2 twelve do, up to slot 2 122; in seed 3 none does. K = 300
shows the same spread over the seeds (last empty slot passed 19.2, 1.0 and 3.8 s after the heal
in seeds 1, 2, 3), so the few Coda slots after a 2 000-slot stall are the seal–Coda loop and not
an effect of the stall's length (inferred from the counts; not traced).

### 4.6 n = 190 (F-repeat-overload)

On an earlier conductor, which opened every slot of a stall, the stall at n = 190 with
ML-DSA-sized votes did not recover: the repeats of a full window of open slots exceeded the
1 Gbit/s uplink (F-repeat-overload). On this base both sides recover from it.

| figure, M / P | stub votes | ML-DSA-sized votes |
|---|---|---|
| stall: Mbit/s per validator | 3.4 / 1.9 | 227.4 / 66.5 |
| first second after the heal: Mbit/s per validator | 62.0 / 39.4 | 1002.9 / 169.3 |
| heal + 1 s to + 5 s: Mbit/s per validator | 15.4 / 10.5 | 151.4 / 112.8 |
| heal + 5 s to + 30 s: Mbit/s per validator | 13.0 / 10.4 | 116.0 / 86.2 |
| heal + 30 s to the end: Mbit/s per validator | 10.8 / 10.4 | 85.8 / 83.2 |
| first proposal after the heal, ms | 100 / 100 | 100 / 100 |
| blocks emitted 1 s / 5 s / 30 s after the heal | 49, 91, 341 / 309, 350, 600 | 1, 83, 333 / 306, 348, 600 |
| steady production from, s after the heal | 0.0 / 0.0 | 33.3 / 6.0 |
| non-empty blocks at heal + 30 s / + 60 s | 346, 646 / 350, 650 | >= 280, 582 / 339, 639 |
| empty slots | 46 / 301 | 104 / 312 |
| Coda slots | 4 / 4 | 61 / 15 |
| `coda` messages in the first second, millions | 8.4 / 1.7 | 9.4 / 1.4 |
| behind the natural schedule at the end, s | 25.9 / 0.0 | 26.4 / 0.0 |

- **With stub votes** the uplink is far from its limit on both sides, neither enters the
  seal–Coda loop and both are steady from the heal (646 / 650 non-empty blocks at heal + 60 s).
  P's first second is 0.63 of M's in bytes (39.4 against 62.0 Mbit/s per validator; the highest
  validator on P 75) and 0.20 of M's in messages (26 764 against 133 720 per second and
  validator) and in `coda` messages (1.7 against 8.4 million).
- **With ML-DSA-sized votes M's first second after the heal is at the uplink's limit**: its
  validators hand 1 003 Mbit/s each to an uplink of 1 000 (the highest 1 048; 95 % of the bytes
  are `vote` and `path-vote`), and one block is emitted in that second, 51 in the next. The
  rate falls to 249 and 121 Mbit/s in the second and third second: the overload is transient.
  M then enters the seal–Coda loop for 33 s (61 Coda slots, 104 empty slots). P hands 169 Mbit/s
  to the uplink in the first second (the highest validator 201; 49 % of the bytes are `vote`
  and `path-vote`, 31 % `range-vote` and `range-path-vote`), emits the backlog in 0.7 s, and
  then enters the seal–Coda loop for 7 s (15 Coda slots, 312 empty slots); from + 1 s to + 5 s
  it sends 113 Mbit/s against M's 151. At heal + 60 s P has 639 non-empty blocks, M 582.
- **During the stall** M sends 227 Mbit/s per validator, P 66.5: on M the repeats of the votes of
  49 open slots, on P one grown range vote per deadline and the votes of the slots open when the
  stall began.
- The gate does not bind at n = 190 on P (B = 1 190 against a backlog of 350 slots; `max_open`
  308, nothing declined, no slot opened late): the backlog is decided by opened slots whose late
  all-⊥ messages travel as ranges. Memory is in §8.

One seed, one stall length. The repeat load of B slots that are all open with per-slot messages
(F-repeat-overload's remaining case on P) is not produced by this scenario.

### 4.7 The suite's own figures

For the record; see §2 for why the S4 columns do not compare.

| n | K | votes | seed | `recovery_ms` | `first_on_time_ms` (slot) | `on_time_all` of measured | `finalized_all` | `latency_ms` p50 | `missing_max` |
|---|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 25799.9 / 788.8 | none / 1186.7 (356) | 51 / 951 of 1250 | 1012 / 1250 | 25765.5 / 40.8 | 238 / 0 |
| 32 | 300 | stub | 2 | 25784.8 / 909.8 | none / 941.7 (358) | 51 / 949 of 1250 | 1012 / 1250 | 25753.1 / 6.2 | 238 / 0 |
| 32 | 300 | stub | 3 | 25809.9 / 677.0 | none / 1185.0 (356) | 51 / 952 of 1250 | 1012 / 1250 | 25763.4 / 15.9 | 238 / 0 |
| 32 | 300 (+50 ms) | stub | 1 | 25841.9 / 637.3 | none / 891.6 (357) | 51 / 952 of 1250 | 1012 / 1250 | 25857.4 / 12.0 | 238 / 0 |
| 32 | 300 | ML-DSA | 1 | 25802.4 / 791.5 | none / 1186.2 (356) | 51 / 951 of 1250 | 1012 / 1250 | 25768.4 / 41.4 | 238 / 0 |
| 32 | 2 000 | stub | 1 | 195693.9 / 488.0 | none / 1086.2 (2055) | 51 / 2654 of 4650 | 2713 / 4650 | 195650.3 / 43.6 | 1937 / 0 |
| 32 | 10 000 | stub | 1 | 995694.0 / 1296.2 | none / 1887.1 (10063) | 51 / 10646 of 20650 | 10713 / 20650 | 995636.1 / 105.2 | 9937 / 0 |
| 190 | 300 | stub | 1 | 25899.2 / 686.4 | none / 956.0 (357) | 51 / 652 of 950 | 711 / 950 | 25838.0 / 20.5 | 239 / 0 |
| 190 | 300 | ML-DSA | 1 | 26803.2 / 680.6 | none / 1293.4 (357) | 51 / 952 of 1250 | 1006 / 1250 | 26433.8 / 19.2 | 244 / 0 |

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
reconnect. No deadline moves on either side, so the suite's figures compare. M / P.

| n | K | votes | seed | recovery, ms | first on-time slot | non-empty slots | on time | cut-off: Mbit/s (msgs/s) per node | heal to caught up: MB per node | cap jumps, max | Coda slots | last empty slot |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | 1 | 4806.1 / 5934.0 | 391 / 402 | 911 / 911 | 610 / 599 of 950 | 3.63 (2107) / 3.53 (1450) | 28.6 / 29.0 | 4 / 1 | 39 / 39 | 538 / 535 |
| 32 | 300 | stub | 2 | 7433.5 / 5491.8 | 417 / 397 | 950 / 950 | 585 / 605 of 950 | 3.60 (2144) / 3.48 (1473) | 30.4 / 28.5 | 4 / 1 | 0 / 0 | none / none |
| 32 | 300 | stub | 3 | 4263.8 / 3810.4 | 385 / 381 | 950 / 950 | 616 / 620 of 950 | 3.76 (2173) / 3.64 (1486) | 27.0 / 28.0 | 4 / 1 | 0 / 0 | none / none |
| 32 | 300 (+50 ms) | stub | 1 | 4844.4 / 4846.7 | 391 / 392 | 911 / 911 | 610 / 610 of 950 | 3.63 (2108) / 3.53 (1451) | 28.2 / 27.9 | 3 / 1 | 39 / 39 | 538 / 535 |
| 32 | 300 | ML-DSA | 1 | 5459.2 / 6051.6 | 397 / 403 | 913 / 911 | 604 / 598 of 950 | 23.28 (2107) / 15.01 (1450) | 40.6 / 41.6 | 5 / 1 | 37 / 39 | 536 / 535 |
| 32 | 1 000 | stub | 1 | 14958.9 / 30456.7 | 1192 / 1347 | 1601 / 1650 | 509 / 354 of 1650 | 3.59 (2177) / 3.48 (1448) | none / none | 5 / 1 | 49 / 0 | 1303 / none |
| 32 | 2 000 | stub | 1 | 82665.6 / 50791.7 | 2869 / 2550 | 4047 / 4050 | 1232 / 1551 of 4050 | 3.61 (2194) / 3.50 (1450) | none / none | 4 / 2 | 3 / 0 | 2072 / none |
| 190 | 300 | stub | 1 | 4395.2 / 5209.8 | 386 / 395 | 639 / 650 | 315 / 306 of 650 | 6.01 (11856) / 5.36 (7668) | 130.6 / 130.1 | 5 / 1 | 11 / 0 | 420 / none |
| 190 | 300 | ML-DSA | 1 | 4403.1 / 5227.1 | 387 / 395 | 637 / 650 | 314 / 306 of 650 | 128.77 (11866) / 75.25 (7668) | 187.5 / 178.9 | 4 / 1 | 13 / 0 | 432 / none |

`d33` at n = 32, `d33_hollow` at n = 190. "Heal to caught up" is from the `caught-up`
checkpoint, which exists where the backlog is emitted within 10 s. The first on-time slot is
reached at the recovery time in every row. No run left a gap or a missing slot.

- **Catch-up goes through Chain Sync on both sides and costs the same bytes** (within 7 %).
  Every cut-off node took its backlog from Chain Sync (`backlog_paths` at n = 32, K = 300, seed
  1: chain-sync 3 000 and fast 38 on M; chain-sync 2 980, fast 38 and gadget 20 on P, for the 10
  cut-off nodes). On M a cut-off node makes 3 to 5 cap jumps, on P one (two in one run).
- **Recovery at K = 300, n = 32: no consistent difference.** P is shorter in seeds 2 and 3 (by
  1.9 and 0.5 s), longer in seed 1 with either signature size (by 1.1 and 0.6 s), and equal off
  the grid (4.84 / 4.85 s). Means over seeds 1 to 3: 5.50 s on M, 5.08 s on P; the spread
  across seeds is 3.2 and 2.1 s.
- **At n = 190 M recovers 0.8 s sooner** (4.40 against 5.21 s with stub votes, 4.40 against
  5.23 s with ML-DSA-sized votes; first on-time slot 386 and 387 against 395). One seed each; the
  cause was not traced. M has 11 and 13 Coda slots and empty slots up to 420 and 432 after the
  heal in these runs (the seal–Coda loop) and ends with 639 and 637 non-empty slots; P has no
  Coda slot and all 650 non-empty.
- **At K = 1 000 and 2 000 recovery takes 15 to 83 s and differs in opposite directions**:
  15.0 s on M against 30.5 s on P at K = 1 000 (509 against 354 slots on time), 82.7 s against
  50.8 s at K = 2 000 (1 232 against 1 551). On both sides the backlog comes by Chain Sync's
  pulls (about 930 000 `proposal-req` at K = 1 000 and 1.87 million at K = 2 000 on either
  side), so the time is Chain Sync's, not Cadence's; why it varies this much was not traced.
  One seed each: no conclusion about either side follows.
- **Traffic during the cut-off** (all validators): P sends two thirds of M's messages (1 450
  against 2 107 per second and validator at n = 32; 7 668 against 11 856 at n = 190) and 0.97 of
  its bytes with stub votes at n = 32 (0.89 at n = 190), 0.64 and 0.58 with ML-DSA-sized votes
  at n = 32 and 190.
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
| S6 mute | 98 / 98 | 300 / 300 | 59.5 / 37.2 / 3.3 ; 59.0 / 37.2 / 3.8 | 482.9 / 703.4 / 705.0 ; 492.7 / 703.6 / 705.1 | 570 / 571 of 831 | 0: 2453 ; 0: 2454 | 2.021 / 1.858 | 7405 / 5567 |
| S6 coda-mute-leader | 33 / 34 | 265 / 266 | 67.3 / 28.2 / 4.5 ; 66.3 / 29.1 / 4.5 | 457.3 / 1362.5 / 1454.5 ; 455.8 / 1363.1 / 1455.8 | 807 / 803 of 846 | 0: 1686, 1: 153, 2: 20 ; 0: 1750, 1: 152, 2: 20 | 1.635 / 1.436 | 9076 / 6120 |
| S7 equivocation | 200 / 200 | 300 / 300 | 66.3 / 33.7 / 0.0 ; 66.3 / 33.7 / 0.0 | 400.5 / 585.8 / 587.9 ; 400.5 / 585.8 / 587.9 | 517 / 517 of 1161 | 0: 3131 ; 0: 3131 | 4.868 / 4.704 | 8493 / 6911 |

- *proposers*, *equivocation*: equal. S7 commits envelope A in 4 slots, B in 4 and neither in
  11 on both sides (`equivocation`).
- *mute*: both have every slot on time and 98 non-empty slots; P loses one more lane and its
  latency p50 is 10 ms higher.
- *coda-mute-leader*: equal within what one seed shows: 265 / 266 slots on time, 33 / 34
  non-empty, a latency p50 of 457.3 / 455.8 ms, 807 / 803 lanes lost, and the same Coda records
  beyond view 0 (153 and 20 against 152 and 20 in views 1 and 2).

M sends 16 to 48 % more messages per slot in every row and 1 to 14 % more bytes. On P no slot
was declined, opened late or jumped in any variant, and `max_open` is 9 to 17 against B = 236;
range messages are 2 % of the messages in *proposers*, 17 % in S7, 26 % in *mute* and 28 % in
*coda-mute-leader*.

## 7. Restart and late join (S8)

n = 32, stub votes, `d33`. The affected validator is validator 31. M / P.

| variant | recovery, ms | first on-time slot | gaps / missing | slots from Chain Sync at the node | `cap_jumps` | slots opened late at the node | blocks emitted again | on time |
|---|---|---|---|---|---|---|---|---|
| restart (crash at slot 100, boot at slot 130, from its stores) | 546.0 / 545.6 | 130 / 130 | 0 / 0 both | 29 / 29 | 1 / 1 | 30 / 30 | 101 / 101 | 403 / 403 of 430 |
| late join (first boot at slot 100, empty stores) | 892.6 / 886.4 | 101 / 101 | 0 / 0 both | 101 / 100 | 1 / 1 | 101 / 100 | 0 / 0 | 299 / 299 of 400 |

The two sides agree within 7 ms. On P `max_open` at the affected node is 37 (restart) and 108
(late join), below B = 236, and 8 at the others; the runs have 62 and 93 `range-vote` messages
(PF-N5). On M `max_open` is 119 (200 at the late joiner).

## 8. Memory and wall time

Peak resident memory of the simulator process and wall time per job (`/usr/bin/time`; jobs ran up
to three at a time, n = 190 jobs one at a time on 16 threads, n = 32 jobs on 6). A job is one
process; the seed jobs run two or three seeds, S6 three variants, S8 two.

| job | wall time, s: M / P | peak memory, GB: M / P |
|---|---|---|
| `s4-K300-n32-stub` | 22 / 27 | 0.87 / 0.89 |
| `s1-n32-mldsa` | 8 / 13 | 0.63 / 0.61 |
| `s1-n32-stub` | 10 / 12 | 0.63 / 0.61 |
| `s1-n190-mldsa` | 21 / 32 | 13.13 / 13.11 |
| `s4-K300-n32-stub+50` | 25 / 27 | 0.87 / 0.90 |
| `s4-K300-n32-mldsa` | 25 / 26 | 0.87 / 0.89 |
| `s4-K300-n32-mldsa+50` | 25 / 27 | 0.87 / 0.89 |
| `s4-K300-n32-stub-seeds23` | 51 / 56 | 0.90 / 0.90 |
| `s5-K300-n32-stub` | 32 / 34 | 0.99 / 0.98 |
| `s5-K300-n190-stub` | 165 / 243 | 5.75 / 5.64 |
| `s5-K300-n32-stub+50` | 29 / 35 | 0.99 / 0.98 |
| `s5-K300-n32-mldsa` | 32 / 34 | 0.99 / 0.98 |
| `s5-K300-n32-stub-seeds23` | 64 / 70 | 1.02 / 1.00 |
| `s5-K300-n190-mldsa` | 163 / 246 | 5.76 / 5.64 |
| `s5-K1000-n32-stub` | 69 / 76 | 1.32 / 1.32 |
| `s4-K300-n190-stub` | 204 / 158 | 5.75 / 5.02 |
| `s5-K2000-n32-stub` | 198 / 224 | 2.62 / 2.63 |
| `s6-n32-stub` | 23 / 23 | 0.49 / 0.47 |
| `s8-n32-stub` | 30 / 30 | 0.70 / 0.69 |
| `s7-n32-stub` | 10 / 9 | 0.52 / 0.49 |
| `s3-n32-stub` | 20 / 24 | 0.63 / 0.62 |
| `s4-K300-n32-stub-withhold150` | 29 / 27 | 0.88 / 0.90 |
| `s4-K2000-n32-stub` | 39 / 39 | 0.87 / 1.15 |
| `long-s4-K300-n32-stub-seeds123` | 130 / 117 | 1.09 / 1.10 |
| `long-s4-K300-n32-stub+50` | 42 / 40 | 1.05 / 1.07 |
| `long-s4-K300-n32-mldsa` | 36 / 38 | 1.05 / 1.07 |
| `long-s4-K300-n32-mldsa+50` | 36 / 38 | 1.05 / 1.07 |
| `sampled-s4-K300-n32-stub` | 35 / 37 | 1.05 / 1.07 |
| `s4-K300-n190-mldsa` | 450 / 489 | 9.12 / 7.97 |
| `long-s4-K2000-n32-stub` | 102 / 114 | 2.07 / 2.32 |
| `s4-K10000-n32-stub` | 83 / 104 | 0.87 / 1.83 |
| `long-s4-K300-n190-stub` | 286 / 242 | 7.24 / 6.45 |
| `x-s1-n190-mldsa-300slots-hollow` | 75 / 95 | 4.00 / 3.84 |
| `long-s4-K10000-n32-stub` | 398 / 513 | 6.38 / 7.16 |
| `x-s1-n190-stub-300slots-hollow` | 64 / 93 | 4.01 / 3.85 |
| `series-s4-K300-n32-stub` | 40 / 51 | 1.06 / 1.09 |
| `series-s4-K300-n32-mldsa` | 39 / 86 | 1.06 / 1.10 |
| `series-s4-K300-n32-stub-seed2` | 41 / 55 | 1.07 / 1.09 |
| `series-s4-K300-n32-stub-withhold150` | 40 / 38 | 1.07 / 1.09 |
| `series-s4-K2000-n32-stub` | 114 / 108 | 2.14 / 2.38 |
| `series-s4-K300-n190-stub` | 346 / 225 | 7.26 / 6.47 |
| `series-s4-K10000-n32-stub` | 518 / 460 | 6.40 / 7.18 |
| `series-s4-K300-n32-stub-seed3` | 40 / 41 | 1.08 / 1.10 |
| `series-s4-K300-n32-stub+50` | 40 / 40 | 1.06 / 1.09 |
| `series-s4-K300-n190-mldsa` | 321 / 272 | 9.14 / 8.01 |

- Without a full stall the two are equal within 6 %.
- **In stall runs** the two are equal within 4 % at n = 32, K = 300 (0.89 to 1.10 GB on P,
  0.87 to 1.09 GB on M). P needs more for the longer stalls: 2.32 against 2.07 GB at K = 2 000
  and 7.16 against 6.38 GB at K = 10 000 (20 650 slots) in the `long/` runs, 1.15 and 1.83
  against 0.87 GB in the runs with 600 slots after the heal. At n = 190 P needs less: 5.0
  against 5.8 GB and 6.5 against 7.2 GB with stub votes (300 and 600 slots after the heal), 8.0
  against 9.1 GB with ML-DSA-sized votes. At n = 190 P's high-water mark is 2.6 GB at the
  heal, 3.2 GB at the end of the catch-up 0.7 s later and 5.0 GB at the end of the run
  (`phases[].hwm_kb` of `P/S4-stall_K300--n190-stub-seed1.json`); M's rises from 2.1 to 4.5 GB
  in the 10 s after the heal and to 5.7 GB by the end.
- This is the memory of a process that simulates all validators and every message in flight. It
  bounds what a run needs (8 GB for a 300-slot stall at n = 190 on P, 13 GB for S1 at n = 190
  on `d33` on either side); it is not a node's memory.
- Wall times depend on the load of the host and are given for planning only.

## 9. Open slots against the gate width

| scenario | n | B | `max_open` on P | `max_open` on M |
|---|---|---|---|---|
| S1, S3 | 32 / 190 | 236 / 1 190 | 8 to 12 / 8 | 119 to 120 / 100 to 119 |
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
--no-run`; M from a checkout of `mcp-dev` at d6da7fb8f, P from the fixed schedule on it with the
cumulative sync votes and the fallback on demand) and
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
| P only: K = 2 000 on seeds 2 and 3 | `s4_stall` | the `series-s4-*` job at K = 2 000 with `EVAL_SEEDS=2,3`; records in `P/series-K2000-seeds23/` |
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

- **M is the base as it is.** P carries two changes to components of the base (the cumulative
  sync votes and the fallback on demand) that M does not have. The second would lower M's
  `coda` messages after a heal as well; that was not measured.
- **Seeds.** Seed 1 only, except S4 and S5 at n = 32, K = 300, stub votes: seeds 1, 2 and 3.
  Fault scenarios vary strongly with the seed, and which side enters the seal–Coda loop decides
  most differences after a heal. Single-seed differences (S5 at n = 190, S5 at K = 1 000 and
  2 000, which S4 configurations enter the loop) are not settled.
- **No per-slot data.** No latency from seal to emission, no time of a given block, no lanes
  over time (§2). The time series have a step of 100 ms (1 s at K = 10 000).
- **Nothing was traced.** The loop's slot-by-slot mechanism was traced on an earlier base only;
  here its signature in the records was checked (§4.5). The effect of the fallback on demand
  and of the cumulative sync votes is read from the message counts of the records and from the
  rules in the code (§4.3, §4.4). The causes of the differences in S5 were not looked for.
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
