# Quantum Cadence: baseline evaluation on a global WAN

Results of the node-level evaluation suite (`monad-pq-node/tests/eval`, see its
README) on the **baseline** multi-slot runtime of the prototype: the classic
`CadenceRuntime` + `CadenceConductor<NopAcs>` with 100-slot windows (sync
boundary 80, lag threshold 20), the unsigned `CapAdvance` catch-up jump and the
Finalized repeater, with the three fixes `pq: skip verifying own looped-back votes; remember
failed signature checks`, `pq: back off the retransmission of a slot without
progress` and `pq: a peer cap advance needs f + 1 validators and a plausible
cap` (own looped-back votes not verified, retransmission backoff, a cap advance needs f + 1
announcements of a plausible cap; issues I-1, I-4, I-8 in `docs/pq-issues.md`).
Raw records: `docs/pq-eval-data/baseline/` (one JSON per run; `compare.py`
tabulates or diffs them).
The records were measured on the prototype before its rebase onto mcp-dev
(849dc59f3). Re-runs on the rebased code (S1 at n = 32 with stub and ML-DSA-44
signatures, S4, S5 and S6 at n = 32, S1 at n = 190) reproduce them field for
field, apart from wall time and memory: the rebase changed the bytes of the stub
proposal signature but not its length.

Every run is on a **globally distributed network** (below): the protocol runs
in production only on a WAN with about 190 validators spread over the public
internet. No LAN figure is reported. The 8-host `mcp_test` network of the
deployment appears once, as a secondary data point.

**Labels.** Every figure is **G** (general to Quantum Cadence as prototyped:
the per-slot protocol (votes, path votes, Coda, the halting gadget), DA, the
proposal planner and the signatures) or **B** (specific to this baseline
runtime: windows of 100 slots with at most 120 open instances, the conductor
and its `CapAdvance` jump, cap-jump gaps, the Finalized repeater). In tables
the label is on the column; unlabelled columns mix both (e.g. total traffic).

## Network model and parameters

| | `global` (every table unless marked) | `mcp_testnet` (comparison with the deployment) |
|---|---|---|
| regions | 10 public-internet regions: FRA AMS LON NYC CHI LAX SGP TYO SYD SAO; one way = median RTT / 2 | the 8 `mcp_test` hosts (ams deu ewr lax ltu sgp swe vin), measured p50 RTT / 2 |
| placement | seeded apportionment by weight, `eu_na_heavy`: Europe 45 %, North America 40 %, edge (SGP TYO SYD SAO) 15 %; n = 8 / 16 / 32 / 64 / 100 / 190 → 4-4-0 / 7-7-2 / 14-13-5 / 29-25-10 / 45-40-15 / 86-76-28 | one validator per host |
| same region | 1 ms one way | 1 ms |
| longest one way | 187.5 ms (SGP–SAO; 188.0 ms with the last mile) | 119 ms (sgp–vin) |
| last mile | U[50, 250] µs at each end | same |
| jitter | U[0, 3] ms per message | same |
| uplink | 1 Gbit/s serial per validator, frame + IPv4/UDP headers counted, two priority classes (a high-priority message waits behind at most one other) | same |
| clocks | offset N(0, 4 ms) per validator, seeded; the node reads sim time + offset | same |
| Δ / τ | 200 ms / 100 ms | 150 ms / 100 ms (the deployment) |
| seal lead L | Δ (`propose_before_deadline`; withheld below L − 10 ms) | Δ |
| Finalized repeater | every 4Δ = 800 ms, 50 certificates | every 500 ms (the deployment) |

Other parameters (suite defaults): K = 5 lanes per slot, every occupied lane
carries a random payload of at most 2 000 bytes; genesis deadline 200 ms, slot
`s` due at `D_s = 200 ms + s·τ`; Coda view timeout 5Δ; retransmission every Δ
for an open slot past its deadline, backed off to at most 2Δ without
progress; the proposal planner's chaining gate y = 5 (slot `r` is sealed
only once slot `r − 5` is in the local contiguous prefix); faults start at
`D_50`; "on time" = finalized at every correct node by `D_s + 4Δ`. f = ⌊(n − 1)/3⌋.

**Modelled:** latency by geography, jitter, last mile, per-validator uplink
bandwidth with queueing and priorities, clock offsets, message loss, partitions,
crashes. **Not modelled:** signature CPU time (ML-DSA-44 signs and verifies for
real in `ml-dsa-44` runs, but the simulator charges no virtual time for it; the
CPU it would cost is derived below from the counts), downlink capacity, CPU
contention, bursty loss, route changes. Bytes and Mbit/s in the tables are
message payload bytes sent (one copy per recipient, no UDP / frame headers);
the uplink model charges frames with headers.

**Signature CPU.** Measured on the eval machine, one core
(`ml_dsa::tests::ml_dsa_44_timing`): ML-DSA-44 **sign 400 µs, verify 53.3 µs**.
"sig CPU" = signs × 400 µs + verifies × 53.3 µs. Stub runs have the same counts,
so their column is what ML-DSA would cost.

## How it was run

One process per scenario and configuration, release build, from `monad-pq-node`:

```sh
# S1 steady state, n ≤ 32: seeds 1–3, 300 slots after 20 warm-up slots
EVAL_N=32 EVAL_SEEDS=1,2,3 EVAL_WARMUP_SLOTS=20 EVAL_SIG=stub \
  cargo test --release -p monad-pq-node --test eval -- --nocapture --test-threads 1 --exact scenarios::s1_steady
# n = 64: EVAL_SLOTS=300; n = 100: EVAL_SLOTS=200; n = 190: EVAL_SLOTS=100 (seed 1); EVAL_SIG=ml-dsa-44 for ML-DSA
# the deployment's network: EVAL_NETWORK=mcp_testnet EVAL_N=8
# the repeater at its legal maximum ("tuned"): EVAL_REPEATER_MS=1000 EVAL_CERT_RETENTION=20
# S3: EVAL_LOSS=0.1,1,10 … scenarios::s3_loss
# S4 / S5: EVAL_STALL_K=50,300,2000 EVAL_CATCHUP_STEP_MS=20 [EVAL_HEAL_OFFSET_MS=50] … scenarios::s4_stall / s5_minority
# S6 / S7 / S8: scenarios::s6_silent_and_mute / s7_equivocation / s8_restart_and_late_join
# long stalls: EVAL_N=32 EVAL_STALL_K=10000 (36000) EVAL_POST_SLOTS=100 … scenarios::s4_stall
# sensitivity, n = 190: EVAL_DELTA_MS=150; EVAL_WEIGHTS=illustrative; EVAL_SIG=ml-dsa-44 EVAL_UPLINK_MBPS=200 (100)
# S6 with validators 0..f faulty instead of spread: EVAL_S6_FAULTY=low
```

`MCP_SIM_THREADS=2` or `4` for n ≥ 32, with one simulation domain per region (now `EVAL_DOMAINS=region`; the default since is one domain per validator, which gives identical records 2–3× faster at n = 190). Results do not depend on the engine, its domains or its thread count; only wall times do. The first batch (most n = 190 runs: S1 and its sensitivity variants, S3, S5–S8 and the stub K = 300 stall) was measured uncapped, by maximum resident set size; every later run was confined to a memory cap (24 GiB by default, a systemd scope with no swap) and its cgroup `memory.peak` recorded. Records are written to `EVAL_OUT` (one JSON per run and
variant); the tables below are computed from them.

**Shortened** (to fit the time budget; the same for both runtimes): one seed (seed 1) for
n ≥ 64; 200 measured slots at n = 100 and 100 at n = 190 (150 for S6 and S7); 100 slots after
the heal at n = 190 and for the long stalls (default 300); S5 at n = 190 with K = 100 only; the n = 190 stall with ML-DSA at K = 50 (K = 150 exceeded the memory cap, see "Simulator memory"). The n = 190 run with 100 Mbit/s uplinks and ML-DSA has no record (it exceeded the cap; 200 Mbit/s was run instead). Long stalls (K = 10 000 and 36 000) were re-run with 600 and 1 200 slots after the heal to see the baseline's recovery end.

## Headline

Seed 1, stub signatures unless marked; "after the deadline" is the time from
`D_s` until the slot is final at a correct node (negative: before the deadline).

| | n = 8 | n = 32 | n = 190 |
|---|---|---|---|
| finalization after the deadline, p50 / p99 (G) | −60 / −35 ms | 2 / 106 ms | 5 / 111 ms |
| fast path (G) | 100 % | 100 % | 100 % |
| sent per node, stub / ML-DSA-44 | 3.6 / 6.3 Mbit/s | 7.1 / 19.9 Mbit/s | 23.3 / 102.5 Mbit/s |
| of which the Finalized repeater (B) | 0.6 Mbit/s | 2.7 Mbit/s | 13.2 Mbit/s |
| messages sent per node | 947 /s | 3 487 /s | 18 935 /s |
| signature CPU per node and slot, ML-DSA-44 (G) | 1.5 ms | 3.7 ms | 18.9 ms |
| stall of K = 300 slots: recovery after the heal (G + B) | 2.0 s | 2.2 s | 2.2 s |
| f validators cut off for K slots (S5): ledger gaps per cut-off node (B) | – | K − 1 or K − 2 (48 of 50, 299 of 300, 1 999 of 2 000) | 99 of 100 |
| restart / late join: ledger gaps of the rebooted node (B) | – | 29 / 99 | 28 / 99 |
| f mute validators: lanes of correct proposers lost (G, I-16) | 0 | 0–505 of 770–831 by seed and placement | 298 of 374 |
| Coda behind a mute leader: worst decision after the deadline (G) | 4.0 s (view 4) | 7.7–10.6 s (views 6–9) | 2.2 s (view 2) |

Every slot finalized at every correct node in every scenario (agreement
held in every run; no safety violation). The two results that are not
performance are both in the baseline conductor (**B**): a node that falls
more than 20 slots behind jumps with `CapAdvance` and never fills the slots
it skipped (S5, S8 below), and a halted window can strand a laggard when the
repeater stops (I-15 in `docs/pq-issues.md`, not reproduced by these
scenarios).

## Steady state (S1)

Latency follows the geography: with n = 8 all validators sit in Europe and
North America and every slot is final 35–60 ms before its deadline; from
n = 16 on the edge regions (Singapore, Tokyo, Sydney, São Paulo) hold part
of every quorum and p99 is set by the longest one-way delays (≈ 188 ms
SGP–SAO): 106–118 ms after the deadline at n = 32 to 190. Seeds change p50
by up to 30 ms at n = 32 (which regions the seeded placement fills), p99 by
at most 6 ms.

Traffic grows linearly in n per node (every node sends every vote and path
vote to every other): at n = 190 the votes are 6.2 Mbit/s with stub
signatures and 85.6 Mbit/s with ML-DSA-44 (a 2 420-byte signature on each of
2 × 189 messages per slot). The **Finalized repeater** (B) is the largest
single item with stub signatures: 13.2 of 23.3 Mbit/s at n = 190, 57 %. It
re-sends the last 50 certificates every 800 ms to every peer whether or not
anybody lags. At its legal maximum ("tuned": every 1 000 ms, 20
certificates, `EVAL_REPEATER_MS=1000 EVAL_CERT_RETENTION=20`) it is 6.8
Mbit/s; it cannot go lower without dropping below the conductor's lag
threshold (`certificate_retention ≥ lag_threshold`). DA (5 lanes of at most
2 000 bytes per slot, erasure coded) is 3.5–3.7 Mbit/s at every n.

Signature work per node and slot is 2 signs and 2(n − 1) verifications (own
looped-back votes are not verified): 18.9 ms of one core per 100 ms slot at
n = 190 with ML-DSA-44. The simulator does not charge it as time, so
latencies are without it; 19 % of a core is cheap, but on the critical path
a vote that arrives during a 0.4 ms sign waits for it.

| n | sig | runtime | lat p50 / p90 / p99 / max ms | fast / coda / gadget % | lanes committed / occupied | Mbit/s per node | msgs/s per node | Mbit/s votes / DA / finalized / control | sign / verify per node per slot | sig CPU per node per slot (ML-DSA) | max open | wall s / peak GB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 8 | stub | baseline | -60 / -44 / -35 / -33 | 100.0 / 0 / 0 | 1236 / 1236 | 3.6 | 947 | 0.2 / 2.8 / 0.6 / 0.0 | 2.00 / 13.4 | 1.5 ms | 120 | 3 / 0.1 |
| 8 | ML-DSA | baseline | -59 / -43 / -34 / -32 | 100.0 / 0 / 0 | 1236 / 1236 | 6.3 | 1 087 | 2.9 / 2.8 / 0.6 / 0.0 | 2.00 / 13.4 | 1.5 ms | 120 | 8 / 0.1 |
| 16 | stub | baseline | -23 / 31 / 76 / 78 | 100.0 / 0 / 0 | 1236 / 1236 | 5.0 | 1 815 | 0.5 / 3.2 / 1.3 / 0.0 | 2.00 / 27.2 | 2.2 ms | 120 | 8 / 0.1 |
| 16 | ML-DSA | baseline | -22 / 32 / 78 / 79 | 100.0 / 0 / 0 | 1236 / 1236 | 11.1 | 2 134 | 6.6 / 3.2 / 1.3 / 0.0 | 2.00 / 27.2 | 2.3 ms | 120 | 22 / 0.2 |
| 32 | stub | baseline | 2 / 44 / 106 / 107 | 100.0 / 0 / 0 | 1236 / 1236 | 7.1 | 3 487 | 1.0 / 3.4 / 2.7 / 0.0 | 2.00 / 54.8 | 3.7 ms | 120 | 17 / 0.5 |
| 32 | ML-DSA | baseline | 4 / 46 / 108 / 109 | 100.0 / 0 / 0 | 1236 / 1236 | 19.9 | 4 150 | 13.8 / 3.4 / 2.7 / 0.0 | 2.00 / 54.8 | 3.7 ms | 120 | 50 / 0.5 |
| 64 | stub | baseline | -20 / 44 / 106 / 110 | 100.0 / 0 / 0 | 1236 / 1236 | 11.1 | 6 781 | 2.1 / 3.5 / 5.4 / 0.0 | 2.00 / 111.5 | 6.7 ms | 120 | 51 / 1.8 |
| 64 | ML-DSA | baseline | -16 / 47 / 109 / 113 | 100.0 / 0 / 0 | 1236 / 1236 | 37.0 | 8 137 | 28.0 / 3.5 / 5.4 / 0.0 | 2.00 / 111.6 | 6.7 ms | 120 | 146 / 1.9 |
| 100 | stub | baseline | 12 / 48 / 101 / 111 | 100.0 / 0 / 0 | 800 / 800 | 15.1 | 10 430 | 3.4 / 3.6 / 8.1 / 0.1 | 2.00 / 177.8 | 10.3 ms | 120 | 90 / 4.1 |
| 100 | ML-DSA | baseline | 16 / 52 / 106 / 115 | 100.0 / 0 / 0 | 800 / 800 | 56.9 | 12 533 | 45.3 / 3.5 / 8.0 / 0.1 | 2.00 / 177.9 | 10.3 ms | 120 | 237 / 4.3 |
| 190 | stub | baseline | 5 / 61 / 111 / 113 | 100.0 / 0 / 0 | 361 / 361 | 23.3 | 18 935 | 6.2 / 3.7 / 13.2 / 0.1 | 2.01 / 339.2 | 18.9 ms | 120 | 136 / 13.4 |
| 190 | ML-DSA | baseline | 14 / 67 / 118 / 120 | 100.0 / 0 / 0 | 361 / 361 | 102.5 | 23 007 | 85.6 / 3.6 / 13.2 / 0.1 | 2.01 / 338.9 | 18.9 ms | 120 | 380 / 14.4 |
| 32 | stub | baseline tuned | 2 / 44 / 106 / 108 | 100.0 / 0 / 0 | 1236 / 1236 | 5.6 | 2 230 | 1.0 / 3.4 / 1.2 / 0.0 | 2.00 / 54.8 | 3.7 ms | 120 | 16 / 0.5 |
| 32 | ML-DSA | baseline tuned | 4 / 46 / 108 / 109 | 100.0 / 0 / 0 | 1236 / 1236 | 18.4 | 2 894 | 13.8 / 3.4 / 1.2 / 0.0 | 2.00 / 54.8 | 3.7 ms | 120 | 44 / 0.5 |
| 190 | stub | baseline tuned | 5 / 61 / 111 / 113 | 100.0 / 0 / 0 | 361 / 361 | 16.8 | 12 235 | 6.2 / 3.7 / 6.8 / 0.1 | 2.01 / 339.2 | 18.9 ms | 120 | 131 / 13.1 |
| 190 | ML-DSA | baseline tuned | 14 / 67 / 118 / 120 | 100.0 / 0 / 0 | 361 / 361 | 96.0 | 16 311 | 85.6 / 3.6 / 6.8 / 0.1 | 2.01 / 338.9 | 18.9 ms | 120 | 299 / 14.2 |
| 8 mcp_testnet | stub | baseline | 56 / 106 / 118 / 122 | 99.6 / 0 / 0.4 | 1236 / 1236 | 4.2 | 1 406 | 0.4 / 2.8 / 1.0 / 0.0 | 2.00 / 13.3 | 1.5 ms | 120 | 4 / 0.1 |
| 8 mcp_testnet | ML-DSA | baseline | 59 / 107 / 119 / 122 | 99.5 / 0 / 0.5 | 1236 / 1236 | 9.6 | 1 685 | 5.8 / 2.8 / 1.0 / 0.0 | 2.00 / 13.3 | 1.5 ms | 120 | 8 / 0.1 |

Spread over seeds 1–3 (n ≤ 32):

| n | sig | runtime | seeds | p50 | p99 | max | fast % | Mbit/s per node |
|---|---|---|---|---|---|---|---|---|
| 8 | stub | baseline | 3 | -64–-60 | -39–-35 | -37–-33 | 100.0 | 3.62–3.64 |
| 8 | ml-dsa-44 | baseline | 3 | -63–-59 | -38–-34 | -37–-32 | 100.0 | 6.31–6.34 |
| 16 | stub | baseline | 3 | -23–-21 | 72–78 | 75–80 | 100.0 | 4.97–4.98 |
| 16 | ml-dsa-44 | baseline | 3 | -22–-19 | 74–79 | 76–81 | 100.0 | 11.08–11.09 |
| 32 | stub | baseline | 3 | -26–2 | 102–106 | 107–115 | 100.0 | 7.11–7.13 |
| 32 | ml-dsa-44 | baseline | 3 | -24–4 | 105–108 | 109–118 | 100.0 | 19.63–19.93 |

## Message loss (S3)

Uniform loss of every datagram. At 0.1 % and 1 % nothing changes but a
handful of slots that finalize through the halting gadget (f + 1 matching
`Finalized`) because a vote was lost. At 10 % 8–9 % of the node-slots
finalize through the gadget, p99 grows by 5–7 ms, and every lane is still
committed. With ML-DSA a vote is two fragments, so its loss rate doubles
(I-13): at 1 % loss, 0.5 % gadget against 0.1 % with stub signatures.

| n | loss | sig | runtime | fast / coda / gadget % | lat p50 / p90 / p99 / max ms | finalized / non-empty | lanes committed / occupied | Mbit/s per node | msgs/s per node | max open / Coda |
|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 0.1 % | stub | baseline | 100.0 / 0 / 0 | 2 / 44 / 106 / 108 | 300/300 / 300 | 1236 / 1236 | 6.8 | 3 392 | 120 / 0 |
| 32 | 1 % | stub | baseline | 99.9 / 0 / 0.1 | 2 / 45 / 106 / 108 | 300/300 / 300 | 1236 / 1236 | 6.8 | 3 392 | 120 / 0 |
| 32 | 10 % | stub | baseline | 91.7 / 0 / 8.3 | 30 / 82 / 113 / 158 | 300/300 / 300 | 1236 / 1236 | 7.5 | 3 800 | 120 / 0 |
| 32 | 1 % | ML-DSA | baseline | 99.5 / 0 / 0.5 | 5 / 47 / 108 / 110 | 300/300 / 300 | 1236 / 1236 | 19.6 | 4 059 | 120 / 0 |
| 190 | 0.1 % | stub | baseline | 100.0 / 0 / 0 | 5 / 61 / 111 / 113 | 100/100 / 100 | 361 / 361 | 21.2 | 17 775 | 120 / 0 |
| 190 | 1 % | stub | baseline | 100.0 / 0 / 0 | 6 / 61 / 111 / 114 | 100/100 / 100 | 361 / 361 | 21.3 | 17 778 | 120 / 0 |
| 190 | 10 % | stub | baseline | 90.7 / 0 / 9.3 | 33 / 73 / 116 / 125 | 100/100 / 100 | 361 / 361 | 23.8 | 19 391 | 120 / 0 |

## Faults without heal (S6, S7)

- **proposers**: f proposers never disseminate; their lanes are ⊥, nothing
  else changes (G).
- **mute**: f validators send nothing. With n = 3f + 1 (n = 16, 64, 100,
  190) the fast path needs every correct vote, so a slot finalizes when the
  farthest correct validator's votes have crossed the network: p50 316 ms,
  p99 388 ms after the deadline at n = 190. Consensus is on time
  (4Δ = 800 ms), but the **proposal planner's chaining gate** (seal slot r
  only when slot r − 5 is final locally, by L − 10 ms before r's deadline:
  a budget of 310 ms after the deadline of r − 5) withholds most proposals:
  298 of 374 lanes of correct proposers lost at n = 190 (G, I-16). At
  n = 32 (one vote of slack) the loss depends on the seed and on where the
  mute validators sit: 0 / 183 / 505 lanes for seeds 1–3 with the f mute
  validators spread over the indices; 308 / 263 / 267 with validators
  0..f mute (`EVAL_S6_FAULTY=low`, mostly North American and European
  validators, so the remaining quorum leans on the edge regions; fast path
  90.7 / 99.0 / 99.4 %, p99 385 / 379 / 379 ms). This is the chaining gate,
  not consensus: every slot still finalizes on time, the withheld lanes are
  empty.
- **coda-mute-leader**: validator 0 talks to f others only, so votes on its
  lanes split, Coda view 1 cannot lock, and the last f − 1 validators are
  mute and lead some later views. See the next section.
- **S7**: one validator equivocates its headers; each of its slots goes to
  Coda view 1 and is decided 0.5–0.6 s after the deadline (G), with
  `EquivocatingHeaders` evidence at every correct node.

| n | scenario | runtime | fast / coda / gadget % | Coda views (node-slots) | lat p50 / p90 / p99 / max ms | coda lat p50 / max ms | non-empty / on time / slots | lanes committed / occupied (correct) | Mbit/s per node | max open / Coda | evidence |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 8 | S6 proposers | baseline | 100.0 / 0 / 0 | – | 91 / 126 / 129 / 130 | – | 287 / 300 / 300 | 909 / 909 | 2.8 | 120 / 0 | – |
| 8 | S6 mute | baseline | 100.0 / 0 / 0 | – | 123 / 160 / 162 / 163 | – | 287 / 300 / 300 | 909 / 909 | 2.2 | 120 / 0 | – |
| 8 | S6 coda-mute-leader | baseline | 90.0 / 10.0 / 0 | 2: 132, 3: 24, 4: 24 | 146 / 1 137 / 3 979 / 4 015 | 1 724 / 4 015 | 110 / 266 / 300 | 394 / 916 | 1.4 | 120 / 0 | FallbackQuorum 180, PartialDissemination 60, VoteDump 180 |
| 32 | S6 proposers | baseline | 100.0 / 0 / 0 | – | 102 / 162 / 187 / 189 | – | 287 / 300 / 300 | 831 / 831 | 5.0 | 120 / 0 | – |
| 32 | S6 mute | baseline | 96.4 / 0 / 3.6 | – | 286 / 302 / 304 / 305 | – | 287 / 300 / 300 | 831 / 831 | 4.6 | 120 / 0 | – |
| 32 | S6 coda-mute-leader | baseline | 89.5 / 6.1 / 4.4 | 2: 324, 3: 19, 4: 19, 5: 20, 6: 20 | 294 / 383 / 3 562 / 7 682 | 2 088 / 7 657 | 115 / 278 / 300 | 232 / 846 | 2.7 | 120 / 0 | FallbackQuorum 440, PartialDissemination 200, VoteDump 440 |
| 32 | S7 | baseline | 96.7 / 3.3 / 0 | 1: 310 | 2 / 101 / 502 / 588 | 501 / 588 | 280 / 300 / 300 | 1134 / 1161 | 6.5 | 120 / 0 | EquivocatingHeaders 310 |
| 190 | S6 proposers | baseline | 100.0 / 0 / 0 | – | 101 / 164 / 189 / 190 | – | 137 / 150 / 150 | 374 / 374 | 16.4 | 120 / 0 | – |
| 190 | S6 mute | baseline | 100.0 / 0 / 0 | – | 316 / 366 / 388 / 389 | – | 72 / 150 / 150 | 76 / 374 | 7.2 | 120 / 0 | – |
| 190 | S6 coda-mute-leader | baseline | 90.1 / 9.3 / 0.6 | 1: 1016, 2: 752 | 309 / 386 / 2 119 / 2 204 | 737 / 2 204 | 95 / 144 / 150 | 295 / 540 | 16.9 | 120 / 0 | FallbackQuorum 762, PartialDissemination 630, VoteDump 762 |
| 190 | S7 | baseline | 97.3 / 2.7 / 0 | 1: 756 | -4 / 95 / 501 / 590 | 501 / 590 | 142 / 150 / 150 | 539 / 540 | 21.9 | 120 / 0 | EquivocatingHeaders 756 |

### Coda behind mute leaders: the view arithmetic (G)

Coda's leader of view v in slot s is `validators[(s + v) mod n]` (D9,
round-robin offset by the slot); view 1 is leaderless (every node votes its
own input) and, in this scenario, cannot lock by construction. A view
change needs the 5Δ view timer (1 s at Δ = 200 ms) plus an echo exchange
among the validators. So a slot decides in view v only when the leaders of
views 2 … v − 1 are all faulty, and every such view costs one timeout plus
the exchange. At n = 8 the faulty validators are 0 (selective) and 7
(mute): view 4 needs the leaders of views 2 and 3 to be 7 and 0, i.e.
s ≡ 5 (mod 8). Measured: view-2 decisions at 1.72 s after the deadline
(p50), view-4 decisions at 3.98–4.02 s: +1.13–1.15 s per failed view,
5Δ = 1.0 s plus ≈ 0.14 s for the view change. The 4.0 s are the expected
arithmetic, not a stall. At n = 32 (validators 23–31 mute, 0 selective:
ten consecutive faulty leaders) seeds reach views 6–9, 7.7–10.6 s. At
n = 190 the faulty validators did not lead consecutive views in the 150
slots run, so views stayed ≤ 2 (2.2 s). The bound is f consecutive faulty
leaders, ≈ f × 1.15 s: about 72 s at n = 190, not exercised. Options (a
leader order drawn per slot, a shorter timer for views after the first)
are in P-13 of `docs/pq-issues.md`.

## Stall and recovery (S4)

The validators split into two halves along geography (Europe vs. the rest)
for K slots, so no quorum exists; then the partition heals, on a slot
deadline ("on grid") or 50 ms after one. "Recovery" is the time from the
heal until every correct node has every stalled slot, with its payload, in
its ledger; "resume" until the first slot after the heal is final
everywhere; "1st on-time" until the first slot finalized within 4Δ of its
deadline.

During the stall every node keeps 120 instances open (B: a window of 100
plus the sync boundary) and retransmits their votes every Δ, backed off to
2Δ without progress: 3.6 Mbit/s and 5 744 messages/s per node at n = 32,
20.8 Mbit/s and 34 150 /s at n = 190. After the heal the backlog
finalizes ⊥ through Coda view 1–2 within 2.0–2.4 s for K ≤ 300; K = 2 000
takes 4.9 s at n = 32 because the window advances 100 slots at a time.
Proposals of the first ≈ 100 slots after the heal are withheld by the
chaining gate (the "lost ≤ 200 after heal" column; G, I-16). No gaps, no
payload-less slots.

The gadget share in stall recovery is ≤ 0.1 % on the baseline: one slot
per node finalizes through f + 1 `Finalized` before its own path votes
arrive. ML-DSA changes recovery by +170 ms at n = 32.

| n | K | heal | sig | runtime | stall Mbit/s / msgs/s per node | stall sign / verify per node per s | recovery (payload) / header / resume ms | 1st on-time ms | catch-up: MB sent (DA) / sign / verify per node | non-empty / slots | lost ≤ 200 after heal (slots) | fast / coda / gadget % | Coda views | max open / Coda | gaps / payload-less | wall s / peak GB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 8 | 50 | on grid | stub | baseline | 0.9 / 1 078 | 9.7 / 30 | 1 752 / 1 752 / 1 750 | 2 014 | 4 (1) / 56 / 497 | 337 / 400 | 86 (20) | 98.8 / 1.3 / 0 | 2: 40 | 120 / 0 | 0 / 0 | 3 / 0.1 |
| 8 | 300 | on grid | stub | baseline | 0.8 / 1 298 | 1.6 / 5 | 2 014 / 2 014 / 2 011 | 2 316 | 5 (1) / 589 / 4 176 | 334 / 650 | 97 (23) | 99.2 / 0.8 / 0.1 | 2: 40 | 120 / 0 | 0 / 0 | 4 / 0.1 |
| 8 testnet | 50 | on grid | stub | baseline | 1.4 / 1 617 | 9.9 / 31 | 641 / 641 / 640 | 917 | 2 (1) / 52 / 464 | 348 / 400 | 35 (8) | 98.1 / 1.0 / 0.9 | 1: 32 | 120 / 0 | 0 / 0 | 4 / 0.1 |
| 8 testnet | 300 | on grid | stub | baseline | 1.3 / 1 925 | 1.6 / 5 | 1 107 / 1 107 / 1 071 | 1 357 | 6 (1) / 572 / 3 903 | 344 / 650 | 55 (13) | 99.0 / 0.6 / 0.4 | 1: 32 | 120 / 0 | 0 / 0 | 4 / 0.1 |
| 32 | 50 | on grid | stub | baseline | 3.5 / 4 753 | 9.8 / 150 | 1 909 / 1 909 / 1 908 | 2 206 | 51 (17) / 74 / 2 378 | 336 / 400 | 93 (21) | 98.8 / 1.3 / 0 | 1: 96, 2: 64 | 120 / 0 | 0 / 0 | 24 / 0.5 |
| 32 | 50 | +50ms | stub | baseline | 3.5 / 4 750 | 9.7 / 149 | 1 858 / 1 858 / 1 858 | 2 155 | 51 (16) / 87 / 3 040 | 336 / 400 | 89 (20) | 98.8 / 1.3 / 0 | 1: 96, 2: 64 | 120 / 0 | 0 / 0 | 19 / 0.5 |
| 32 | 300 | on grid | stub | baseline | 3.6 / 5 744 | 1.6 / 25 | 2 201 / 2 201 / 2 200 | 2 505 | 84 (16) / 593 / 16 714 | 333 / 650 | 105 (24) | 99.2 / 0.8 / 0.1 | 1: 64, 2: 96 | 120 / 0 | 0 / 0 | 30 / 0.6 |
| 32 | 300 | +50ms | stub | baseline | 3.6 / 5 742 | 1.6 / 25 | 2 382 / 2 382 / 2 380 | 2 737 | 88 (16) / 598 / 16 856 | 331 / 650 | 111 (26) | 99.2 / 0.8 / 0.1 | 1: 96, 2: 64 | 120 / 0 | 0 / 0 | 26 / 0.6 |
| 32 | 2000 | on grid | stub | baseline | 3.7 / 5 921 | 0.2 / 4 | 4 859 / 4 859 / 4 857 | 5 148 | 317 (16) / 4046 / 111 324 | 306 / 2350 | 222 (51) | 99.8 / 0.2 / 0.0 | 1: 64, 2: 96 | 120 / 0 | 0 / 0 | 99 / 0.7 |
| 32 | 2000 | +50ms | stub | baseline | 3.7 / 5 921 | 0.2 / 4 | 4 629 / 4 629 / 4 627 | 4 797 | 314 (17) / 4043 / 111 262 | 309 / 2350 | 206 (47) | 99.8 / 0.2 / 0 | 1: 128, 2: 32 | 120 / 0 | 0 / 0 | 61 / 0.7 |
| 32 | 300 | on grid | ML-DSA | baseline | 74.8 / 9 433 | 1.6 / 25 | 2 373 / 2 373 / 2 372 | 2 688 | 2508 (16) / 596 / 17 723 | 332 / 650 | 112 (26) | 99.2 / 0.8 / 0.1 | 1: 128, 2: 32 | 120 / 0 | 0 / 0 | 98 / 1.1 |
| 190 | 300 | on grid | stub | baseline | 20.8 / 34 150 | 1.6 / 158 | 2 223 / 2 223 / 2 222 | 2 490 | 3005 (397) / 593 / 102 907 | 133 / 450 | 104 (24) | 99.0 / 0.9 / 0.1 | 1: 190, 2: 570 | 120 / 0 | 0 / 0 | 536 / 16.6 |
| 190 | 300 | +50ms | stub | baseline | 20.8 / 34 134 | 1.6 / 158 | 2 174 / 2 174 / 2 174 | 2 432 | 2952 (413) / 593 / 103 229 | 132 / 450 | 100 (23) | 99.0 / 0.9 / 0.1 | 1: 380, 2: 380 | 120 / 0 | 0 / 0 | 412 / 16.8 |
| 190 | 50 | on grid | ML-DSA | baseline | 337.6 / 44 450 | 9.8 / 947 | 1 726 / 1 726 / 1 726 | 2 098 | 24632 (1438) / 62 / 13 713 | 137 / 200 | 86 (20) | 98.0 / 2.0 / 0 | 1: 380, 2: 380 | 120 / 0 | 0 / 0 | 618 / 24.8 |

### Long stalls (n = 32)

| K | runtime | stall Mbit/s / msgs/s per node | stall sign / verify per node per s | recovery (payload) / header / resume ms | 1st on-time ms | catch-up: MB sent (DA) / sign / verify per node | non-empty / slots | lost ≤ 200 after heal (slots) | fast / coda / gadget % | Coda views | max open / Coda | gaps / payload-less | wall s / peak GB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 300 | baseline | 3.6 / 5 744 | 1.6 / 25 | 2 201 / 2 201 / 2 200 | 2 505 | 84 (16) / 593 / 16 714 | 333 / 650 | 105 (24) | 99.2 / 0.8 / 0.1 | 1: 64, 2: 96 | 120 / 0 | 0 / 0 | 30 / 0.6 |
| 2000 | baseline | 3.7 / 5 921 | 0.2 / 4 | 4 859 / 4 859 / 4 857 | 5 148 | 317 (16) / 4046 / 111 324 | 306 / 2350 | 222 (51) | 99.8 / 0.2 / 0.0 | 1: 64, 2: 96 | 120 / 0 | 0 / 0 | 99 / 0.7 |
| 10000 | baseline | 3.7 / 5 943 | 0.0 / 1 | – / – / – | – | 766 (16) / 10867 / 297 403 | 57 / 10150 | 0 (0) | 66.7 / 0.0 / 0.0 | 1: 128, 2: 32 | 113 / 0 | 8 / 0 | 278 / 0.6 |
| 10000 | baseline, 600 slots after the heal | 3.7 / 5 943 | 0.0 / 1 | 17 247 / 17 247 / 17 246 | 17 745 | 766 (16) / 10867 / 297 403 | 480 / 10650 | 774 (177) | 100.0 / 0.0 / 0.0 | 1: 128, 2: 32 | 120 / 0 | 0 / 0 | 256 / 0.9 |
| 36000 | baseline | 3.7 / 5 947 | 0.0 / 0 | – / – / – | – | 758 (16) / 10723 / 292 846 | 57 / 36150 | 0 (0) | 18.5 / 0.0 / 0.0 | 1: 96, 2: 64 | 110 / 0 | 0 / 0 | 513 / 0.6 |
| 36000 | baseline, 1 200 slots after the heal | 3.7 / 5 947 | 0.0 / 0 | 58 074 / 58 074 / 58 073 | 59 386 | 758 (16) / 10723 / 292 846 | 665 / 37250 | 875 (200) | 100.0 / 0.0 / 0.0 | 1: 96, 2: 64 | 120 / 0 | 0 / 0 | 770 / 1.3 |

With 100 slots after the heal the long runs end before the baseline has
caught up (no recovery figure, 57 non-empty slots): nobody is ahead, so
there is no `CapAdvance` to jump with, and the windows walk through the
backlog at ≈ 580 slots/s. With 600 slots after the heal, K = 10 000
recovers fully after 17.2 s (no gap, first on-time slot 17.7 s);
K = 36 000 with 1 200 slots after the heal recovers after 58.1 s (first on-time slot 59.4 s, no gap). The catch-up is
bounded by the window cadence (B), not by the network.

## A minority cut off (S5): ledger gaps (B)

f validators (the most remote regions first) are cut off for K slots while
the other 2f + 1 continue. On the heal the cut-off nodes are more than the
lag threshold (20 slots) behind. Their conductor accepts a `CapAdvance` once
f + 1 validators announced a plausible cap (the shared fix of
`docs/pq-issues.md` I-1), and the jump (pq-cadence.md D13) closes every slot
below the new cap **without finalizing it** and opens the windows at the cap.
Nothing fetches the skipped slots afterwards (I-2): the Finalized repeater keeps
only the last 50 certificates, and the baseline has no state sync. So every
cut-off node keeps a permanent hole of K − 1 or K − 2 slots in its ledger: 48
of 50, 299 of 300, 1 999 of 2 000 at n = 32 (on or off the grid, stub or
ML-DSA), 99 of 100 at n = 190 for each of the 63 cut-off nodes. "Recovery"
(every node has every slot) is therefore never reached. The cut-off nodes
resume voting within 0.25 s and the rest of the network is unaffected.

Classification: specific to this baseline (its stand-in conductor's
unsigned, trusted jump), not to Quantum Cadence's per-slot protocol. It is
not a safety failure (the skipped slots are absent, not different), but a
node with a hole cannot execute past it: for those nodes it is a loss of
the ledger, which needs an out-of-band state sync.

| n | K | heal | sig | runtime | cut-off Mbit/s / msgs/s per node (all nodes) | recovery (payload) / header ms | resume / 1st on-time ms | backlog (node, slot) missing (header-only) | gaps max / payload-less | catch-up: MB sent (DA) / time | cap jumps max | fast / coda / gadget % | max open / Coda | wall s / peak GB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 50 | on grid | stub | baseline | 4.8 / 3 698 | never / never | 243 / 243 | 480 (0) | 48 / 0 | 286 (140) / heal+5s 5 000 ms | 1 | 96.1 / 0 / 0.2 | 120 / 0 | 24 / 0.5 |
| 32 | 50 | +50ms | stub | baseline | 4.8 / 3 689 | never / never | 239 / 239 | 490 (0) | 49 / 0 | 286 (139) / heal+5s 5 000 ms | 1 | 96.1 / 0 / 0.1 | 120 / 0 | 27 / 0.5 |
| 32 | 300 | on grid | stub | baseline | 4.7 / 4 072 | never / never | 244 / 244 | 2990 (0) | 299 / 0 | 287 (139) / heal+5s 5 000 ms | 1 | 85.6 / 0 / 0.0 | 120 / 0 | 33 / 0.6 |
| 32 | 300 | +50ms | stub | baseline | 4.7 / 4 070 | never / never | 239 / 239 | 2990 (0) | 299 / 0 | 288 (140) / heal+5s 5 000 ms | 1 | 85.6 / 0 / 0.0 | 120 / 0 | 30 / 0.6 |
| 32 | 2000 | on grid | stub | baseline | 4.7 / 4 150 | never / never | 242 / 242 | 19990 (0) | 1999 / 0 | 284 (140) / heal+5s 5 000 ms | 1 | 73.4 / 0 / 0.0 | 120 / 0 | 86 / 0.6 |
| 32 | 2000 | +50ms | stub | baseline | 4.7 / 4 150 | never / never | 240 / 240 | 19990 (0) | 1999 / 0 | 283 (139) / heal+5s 5 000 ms | 1 | 73.4 / 0 / 0.0 | 120 / 0 | 86 / 0.6 |
| 32 | 300 | on grid | ML-DSA | baseline | 35.1 / 5 649 | never / never | 244 / 244 | 2990 (0) | 299 / 0 | 811 (138) / heal+5s 5 000 ms | 1 | 85.6 / 0 / 0.0 | 120 / 0 | 78 / 0.6 |
| 190 | 100 | on grid | stub | baseline | 16.2 / 23 181 | never / never | 249 / 249 | 6237 (0) | 99 / 0 | 6045 (932) / heal+5s 5 000 ms | 1 | 86.7 / 0 / 0.1 | 120 / 0 | 327 / 13.6 |

## Restart and late join (S8)

A validator restarts with its ledger (or joins late with none) 100 slots
after the others started. It is more than 20 slots behind and jumps (B):
28–29 slots of a restart and 99 of a late join stay missing for good, the
same mechanism as S5. It votes again 0.1–0.16 s after boot.

| n | scenario | runtime | recovery (payload) / header ms | resume / 1st on-time ms | missing (node, slot) / gaps | catch-up MB (DA) | lost ≤ 200 after boot (slots) | opened late / closed uncompleted / cap jumps (max) | fast / coda / gadget % |
|---|---|---|---|---|---|---|---|---|---|
| 32 | restart | baseline | never / never | 106 / 106 | 29 / 29 | – | 35 (35) | 101 / 130 / 1 | 99.8 / 0 / 0.0 |
| 32 | late-join | baseline | never / never | 106 / 348 | 99 / 99 | – | 0 (0) | 101 / 99 / 1 | 99.2 / 0 / 0.0 |
| 32 | restart+50ms | baseline | never / never | 157 / 157 | 28 / 28 | – | 35 (35) | 102 / 129 / 1 | 99.8 / 0 / 0.0 |
| 32 | late-join+50ms | baseline | never / never | 157 / 299 | 100 / 100 | – | 0 (0) | 102 / 100 / 1 | 99.2 / 0 / 0.0 |
| 190 | restart | baseline | never / never | 128 / 561 | 28 / 28 | – | 0 (0) | 102 / 129 / 1 | 99.9 / 0 / 0.0 |
| 190 | late-join | baseline | never / never | 127 / 362 | 99 / 99 | – | 0 (0) | 101 / 99 / 1 | 99.7 / 0 / 0.0 |

## Sensitivity at n = 190

- **Δ = 150 ms** (the deployment's value; L = Δ): slots are due 50 ms
  earlier relative to their proposals, so latency after the deadline grows
  by the same 50 ms (p99 161 ms); traffic +31 % (more retransmission per
  slot past its deadline, the repeater every 4Δ = 600 ms). The global WAN
  needs Δ ≈ 200 ms (N-1).
- **Illustrative weights** (27 % of the stake at the edge instead of
  15 %): p50 51 ms, p99 unchanged (it was already the edge).
- **Narrow uplinks with ML-DSA** (G, worsened by the repeater, B). With
  ML-DSA-44 a node sends 102.5 Mbit/s of payload at n = 190 (85.6 of it
  votes and path votes), more with frame headers. At **200 Mbit/s** the
  uplink queues: p50 114 ms and p99 270 ms after the deadline (14 / 118 at
  1 Gbit/s), 0.9 % gadget, and traffic rises to 164.4 Mbit/s, because a
  slot that is still open past its deadline retransmits its votes every Δ:
  queueing delay creates retransmissions, which add queueing. At **100
  Mbit/s** the offered load exceeds the link from the start and that loop
  runs away: the run did not finish (below). A validator set of this size
  with ML-DSA needs well over 100 Mbit/s of upstream per validator; the
  repeater (13.2 Mbit/s) alone decides whether 100 Mbit/s is just over or
  just under.

| variant | runtime | lat p50 / p90 / p99 / max ms | fast / coda / gadget % | lanes committed / occupied | Mbit/s per node | msgs/s per node | on time (4Δ) | non-empty |
|---|---|---|---|---|---|---|---|---|
| default (Δ 200, eu_na_heavy, 1 Gbit/s) | baseline | 5 / 61 / 111 / 113 | 100.0 / 0 / 0 | 361 / 361 | 23.3 | 18 935 | 100 / 100 | 100 |
| Δ = 150 ms | baseline | 55 / 112 / 161 / 164 | 100.0 / 0 / 0 | 361 / 361 | 30.6 | 25 106 | 100 / 100 | 100 |
| illustrative weights (27 % edge) | baseline | 51 / 85 / 111 / 115 | 100.0 / 0 / 0 | 361 / 361 | 27.1 | 21 763 | 100 / 100 | 100 |
| default, ML-DSA | baseline | 14 / 67 / 118 / 120 | 100.0 / 0 / 0 | 361 / 361 | 102.5 | 23 007 | 100 / 100 | 100 |
| uplink 200 Mbit/s, ML-DSA | baseline | 114 / 188 / 270 / 374 | 99.1 / 0 / 0.9 | 361 / 361 | 164.4 | 29 798 | 100 / 100 | 100 |
| uplink 100 Mbit/s, ML-DSA | baseline | no record: exceeded the memory cap (uplink overload) |  |  |  |  |  |  |

## The 8-host `mcp_test` network (secondary)

The deployment's own 8 hosts (measured RTTs, Δ = 150 ms): p50 56 ms, p99
118 ms after the deadline, 99.6 % fast path; a K = 300 stall recovers in
1.1 s. These are within the global-WAN figures; they are not the
production setting (n = 8, one host per site).

## Where the stand-in flatters or penalises the baseline

The baseline's conductor is a stand-in: there is no ACS; windows of 100
slots open on a fixed cadence; a lagging node catches up by an unsigned
`CapAdvance` jump; laggards inside a window are served by a Finalized
repeater. Consequences for reading these numbers:

- **Traffic is inflated** by the repeater: 57 % of steady-state traffic at
  n = 190 with stub signatures (13 % with ML-DSA). A real conductor would
  repeat only to laggards.
- **ACS cost is not measured.** A real ACS adds its own messages and
  latency per window; none of that is in these tables.
- **Recovery is flattered** where the jump skips work: the cut-off,
  restart and late-join nodes resume quickly because they drop the slots
  they missed (the gaps above).
- **Recovery after long stalls is penalised** by the window cadence
  (100 slots per window, K = 2 000: 4.9 s).

## Simulator memory

Peak resident memory of one simulation process (all n nodes plus the
simulator; maximum resident set size for the first, uncapped batch of n = 190 runs, the cgroup's `memory.peak` for the capped runs): n = 32 runs 0.5–0.8 GB,
n = 190 steady state 13–14 GB, n = 190 stall K = 300 16.6 GB (+1.2 GB
during the stall, +6.8 GB in the recovery when the backlog's messages are
exchanged). Growth during a stall is small on the baseline because
instances are bounded by the window (120). The exceptions are the runs that queue more than the uplinks carry:

| run | simulator peak | what grows |
|---|---|---|
| n = 190, S1, ML-DSA, 1 Gbit/s / 200 Mbit/s uplinks | 14.4 / 17.5 GB | – (bounded) |
| n = 190, S1, ML-DSA, 100 Mbit/s uplinks (100 slots; reduced to 30) | > 24 GiB within 75 s of wall time, both; no record | the uplink queues: offered load > capacity, amplified by retransmission (above) |
| n = 190, S4 K = 150, ML-DSA | > 24 GiB; no record | 13 GB during the stall, then +11 GB within ≈ 1.5 s after the heal |
| n = 190, S4 K = 50, ML-DSA (the reduction) | 25.5 GB | 9.7 → 13.0 GB over the stall, 13.0 → 24.7 GB from the heal to caught-up (1.6 s), flat after |

After a heal every node retransmits the votes of all 120 open instances to
189 peers at once; with ML-DSA a vote is two fragments of ≈ 1.3 KB, so each
node puts on the order of 100 MB into its 1 Gbit/s uplink at the same
instant (the n = 190 K = 50 run sends 24.6 GB in total in those 1.6 s,
130 MB per node, ≈ 650 Mbit/s each). The simulator holds every queued
datagram until it is delivered, so 190 such queues need 10+ GB at once,
and the allocator does not return the memory afterwards (the peak stays).
This is not a leak and not node state that grows with K: per node it is
≈ 60–130 MB of send queue, which a real node would hold in its socket
buffers or drop. It is general to any runtime that retransmits many open
slots at once (here bounded by the baseline's 120-instance window, B); its
cost in the network is the burst itself, which delays the backlog's
recovery by the time to drain it (1.7 s at K = 50 with ML-DSA, against
1.9 s at n = 32 with stub signatures).


**Reduced to fit** (memory cap of 24 GiB per run): the n = 190 ML-DSA
stall to K = 50 (from 150); the n = 190 runs with 100 Mbit/s uplinks
have no record (the reduction to 30 slots did not fit either; the 200
Mbit/s run was added instead).

## Raw data

`docs/pq-eval-data/baseline/<scenario dir>/<scenario>--n<n>-<sig>-seed<s>.json`,
one record per run; `monad-pq-node/tests/eval/compare.py` tabulates or diffs
them. Subdirectories: `steady`, `tuned`, `testnet`, `loss`, `faults`
(`faults-off50`: S8 with the boot 50 ms off the grid), `stall/n8`,
`stall/n32` (`-off50`), `stall/testnet-n8`, `long/n32`, `cutoff/n32`
(`-off50`), `investigate/s6-low` (S6 with validators 0..f faulty),
`investigate/skew0` (clock offsets 0), `loss-mldsa10`, and `n190/*`.
