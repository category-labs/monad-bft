# Quantum Cadence simulations: how to set them up and run them efficiently

Notes for people and agent sessions that write or run simulations of the Quantum Cadence node
(`monad-pq-*`). The reference for the evaluation suite is `monad-pq-node/tests/eval/README.md`;
this file holds what is not obvious from it. Keep it current when a lesson here stops being
true. Paths without a crate are in `monad-pq-node`.

## Which harness

| question | harness | where |
|---|---|---|
| performance, traffic, recovery, faults at node level (whole nodes, real DA) | evaluation suite: scenarios S1, S3–S9, one JSON record per run | `tests/eval/`, run with `--test eval` |
| a specific node-level behaviour or regression | scenario tests | `tests/scenarios/` |
| safety and liveness under adversarial schedules (mute and lying validators, an equivocating proposer, loss, a partition before GST, a restart, clock offsets), many seeds | the randomized sweep of the node swarm | `tests/scenarios/sweep.rs` |
| forged senders, clock skew | scenario tests | `tests/scenarios/spoofing.rs`, `skew.rs` |
| the fixed slot schedule at node level: full stalls, cut-off minorities, a narrow gate | scenario tests | `tests/scenarios/stall.rs`, `partition.rs`, `catchup.rs` |
| the rules of the fixed slot schedule (gate, declined slots, ranges, restarts) under an invariant monitor, many seeds | Cadence scenarios and the Cadence sweep | `monad-pq-cadence/src/tests/` |
| a rule of Quantum Chorus or Coda in isolation, with a scripted DA | consensus-level simulator | `monad-pq-cadence/src/tests.rs` |

The consensus-level simulator gives every validator stake 1 unless it is built with
`Sim::with_stakes`; its fake DA and its checks weigh stake with the protocol's thresholds (f+1:
more than a third of the stake, 2f+1: more than two thirds), so unit stakes reproduce the
unweighted runs. The Cadence scenarios and the Cadence sweep run on the same simulator; the
sweep gives some of its cases unequal stakes.

All run on the deterministic simulator `monad-sim` / `monad-sim-swarm` in virtual time. Use what
exists before adding anything. In the simulator: the geographic network (`Geo`, `Links`,
`RegionTable`), clock offsets (`normal_clock_offsets`, `ClockDiff`), delivery under a forged
sender (`Swarm::inject`). In `tests/scenarios/harness.rs`: the per-kind traffic meters, the
output tap, crash / restart / late start, drop rules, the mute validator, silent proposers, and
in `equivocator.rs` the equivocating proposer.

Protocol-independent simulator features belong in `monad-sim-swarm`. Generic test hooks belong
in the scenario harness, which the evaluation suite includes by path.

## The network to measure on

- The protocol runs only on a global WAN. Report figures from `EVAL_NETWORK=global` (the default):
  ten public-internet regions, stake heavy in Europe and North America, a fraction at the edges (45 % Europe: FRA, AMS, LON;
  40 % North America: NYC, CHI, LAX; 15 % edge: Singapore, Tokyo, Sydney, São Paulo),
  Δ = 200 ms, τ = 100 ms. `mcp_testnet` (8 hosts, Δ = 150 ms) is a secondary data point. `lan`
  only checks that the suite runs; never report its numbers.
- Δ must cover the longest one-way delay (188 ms on `global`). Δ = 150 ms leaves pairs outside
  the bound by construction.
- At n = 8 the `eu_na_heavy` weights place no validator at the edge, so latencies look better
  than at any larger n. Edge effects show from n = 16; use n ≥ 32 for anything about latency.
- Production has about 190 validators. Check conclusions at n = 190, not only at 8 or 32.
- Sizes with n = 3f + 1 (16, 64, 100, 190) have no vote of slack under f faults; n = 32 has one,
  and its fault results then depend on the seed and on placement. Run several seeds at n ≤ 32
  and do not generalize from one n.
- Signatures are stubs. `EVAL_SIG=ml-dsa-44-sized` models only the size of an ML-DSA vote on the
  wire; nothing is signed or verified, no signature operations are counted, and the simulator
  charges no CPU time.
- Uplink overload is real in the model: when a validator sends more than its uplink carries, the
  simulator's queues grow without bound. That is a result (the configuration does not work), not
  something to retry with more memory.

## The fixed slot schedule

Slots follow a fixed schedule (`docs/pq-fixed-schedule.md`): a slot opens `lead` before its
deadline behind a gate of width B and is declined at its deadline if it is not open. What that
means for a simulation:

- **Three knobs, two of them about clocks.** `EVAL_SKEW_MS` sets the clocks themselves (σ of
  the offsets). `EVAL_SKEW_BOUND_MS` is what the node is *configured* for (`[pq].clock_skew_ms`,
  default 2Δ); it enters the default lead, `max(Δ, L + skew bound)` (`EVAL_LEAD_MS`), and
  through it the default gate width. Clocks further apart than the configured bound lose
  proposals and leave the fast path; that is a configuration result, not a protocol one.
- **Gate width.** `EVAL_B` (`[pq].concurrency`) defaults to the proven bound
  ⌈(lead + Λ)/τ⌉, 74 at n = 4 and 1 190 at n = 190 for Δ = 200 ms, τ = 100 ms. Traffic and
  recovery do not depend on B; memory does when many slots are open late. A node refuses
  `B·τ < lead + Δ`. Sweep small values of B only on purpose, and say so.
- **A stall produces empty slots, not a gap.** Every slot of a stall is declined and commits
  empty after the heal, in a burst (one commit per slot). Count recovery from the first slot
  whose start lies after the heal, and read `non-empty slots` rather than commit counts.
- **Open slots can read B + 1.** A declined slot that the others finalized with proposals gets
  an instance outside the gate's count. A probe of open instances may exceed B; the bound holds
  for slots the gate opened.
- **A cut-off minority returns through Chain Sync,** also after a short cut. Its backlog shows
  `path = ChainSync`; that is expected.
- **A late validator starts at slot 0 of the schedule.** Until its first chain cert it opens B
  past slots and declines the rest; expect one large range message from it.

## Scenario pitfalls

- **Heal on and off the slot grid.** A heal exactly at a slot deadline coincides with the
  periodic timers of a runtime and can look much better or worse than a heal between them. Run
  stall and cut-off scenarios both ways (`EVAL_HEAL_OFFSET_MS=50`).
- **Give recovery enough room.** With too few slots after the heal (`EVAL_POST_SLOTS`) a slow
  recovery is cut off and reads as "not recovered". Long stalls need 600 to 1 200 slots after.
  Use `EVAL_CATCHUP_STEP_MS=20` to measure when every node holds every slot due by the heal.
- **Two events per slot.** Cadence commits a slot; Chain Sync then emits its `BlockEntry` in slot
  order, with the payloads. The records' latency and on-time figures are emission; the
  `commit_*` fields are consensus alone. Say which one a figure is.
- **Empty slots hide behind commit counts.** A proposer seals a slot only once the agreed cap is
  near it (the planner's chaining gate), so the slots behind a slow one commit fast but empty.
  One faulty proposer or a Coda slot can empty many slots. Read `non-empty slots` next to the
  path shares, and set the withhold lead on purpose (`EVAL_WITHHOLD_MS`).
- **Warm-up.** Use `EVAL_WARMUP_SLOTS` for steady-state counts without start-up and tail.
- **Probes must observe between runtime inputs,** not in the middle of a batch of deliveries at
  one instant; otherwise an invariant can appear violated by one. Take times from the output
  tap: a ledger record's time is on the node's own clock.
- **Clock offsets matter.** A rule that fires "at the same instant" on two validators will race
  once clocks differ by a few milliseconds. Keep `EVAL_SKEW_MS` at its default; use 0 only to
  isolate a cause. Keep it well inside the configured bound (`EVAL_SKEW_BOUND_MS`).
- **Where the faulty validators sit matters** on a geographic network (`EVAL_S6_FAULTY`), and so
  does which half an equivocating proposer's own side is.
- **Proposal size is load.** The default payloads are small (at most 4 KiB), so the default
  runs say little about the uplink. Set the size on purpose (`EVAL_PAYLOAD_BYTES`), check that no
  lane of a correct proposer is lost before reading latencies, and look at the peaks, not only
  the mean (`EVAL_SAMPLE_MS`): a validator sends about 1 Mbit/s per KB of proposal at n = 8 to 16.
- **A regional outage is not the f most remote validators.** `EVAL_CUTOFF=regions:<A+B>` cuts
  off whole regions in the minority scenario; the regions must hold at most f validators, which
  depends on n and the seed.
- **State Sync needs a long lag.** It starts past 3 000 slots of lag; shorter stalls and late
  joins catch up by Chain Sync.

## Running efficiently

- **Build once, run the binary.** Build the test binary with `cargo test --release --no-run` and
  start each job from that binary (`--nocapture --test-threads 1 --exact scenarios::<name>`),
  instead of one `cargo test` per job.
- **Parallel engine.** `MCP_SIM_THREADS=k` selects it; from n = 32 it is the default. Keep
  `EVAL_DOMAINS=node` (one simulation domain per validator). One domain per region is capped at
  about two cores by the largest regions. Records are identical across engines, domain layouts
  and thread counts; only compare wall times between runs on the same engine.
- **Small n: parallel processes.** Below n = 64 the engine gains little. Run independent jobs
  (seeds, variants) as separate processes instead, as many as cores and memory allow.
- **Budget memory, not only cores.** Peak memory of one simulation process, all nodes included
  (S1, 60 slots):

  | run | `d33` | `d33_hollow` |
  |---|---|---|
  | n = 8 to 32 | under 1 GB | under 1 GB |
  | n = 64 | 1.7 GB | 0.4 GB |
  | n = 190 | 13.7 GB | 2.8 GB |

  `PQ_SIM_SCHEME=d33_hollow` sends the same sizes without the data; latencies agree with `d33`
  within a fraction of a millisecond, but the DA byte meters read low. Use it for n = 190
  beyond a short steady state. Fault scenarios at n = 64 and n = 190 have not been measured
  yet: budget them before starting several.
- **Cap every job.** Run each simulation in its own memory-limited scope, for example
  `systemd-run --user --scope -q -p MemoryMax=24G -p MemorySwapMax=0 <cmd>`, and keep the sum
  of the caps of concurrent jobs below the machine's memory with a margin. An uncapped job that
  exhausts memory takes the whole login session down with it. A job killed by its cap is a
  result: record it and shrink the scenario (fewer slots, a shorter stall, a smaller n) instead
  of raising the cap, and say in the write-up what was shrunk.
- **Shorten large runs deliberately,** and say so: one seed, fewer measured slots, fewer slots
  after a heal, shorter stalls.
- **A queue script pays off** for a matrix of more than a few dozen jobs: admit a job when its
  cap and threads fit the budget, log start, exit code, wall time and peak memory
  (`memory.peak` of the scope) per job, and skip jobs already done so a crash loses little.
- **Sweeps.** The randomized sweep takes a seed range and is cheap (2 000 seeds in about a
  minute, `SWEEP_SEEDS=a..b`); run a slice after any change to a component and a large range
  before drawing a conclusion. `SWEEP_SEED=<seed>` with `sweep::describe_a_seed` prints a case.

## Builds and worktrees

- `source ./ENV.sh` before any cargo command.
- One `CARGO_TARGET_DIR` per worktree. Worktrees share artifact hashes, so a shared target
  directory silently reuses stale objects from another branch.
- Format with `cargo +nightly-2025-12-09 fmt`; lint with the clippy set of `CHECKS.sh`.

## Records and write-ups

- One JSON record per run in `EVAL_OUT`, labelled with `EVAL_LABEL`; `tests/eval/compare.py`
  tabulates or diffs record sets.
- Records are deterministic: re-running a record with its parameters must reproduce it field for
  field (apart from wall time, memory and the engine field). Use that to check that a
  refactoring or rebase changed no behaviour.
- State in the write-up what the model leaves out, what was shortened, which seeds were run, and
  which explanations are inferred and not traced.
