# Quantum Cadence simulations: how to set them up and run them efficiently

Notes for people and agent sessions that write or run simulations of the Quantum Cadence
prototype (`monad-pq-chorus`, `monad-pq-da`, `monad-pq-node`). The reference for the evaluation
suite is `monad-pq-node/tests/eval/README.md`; this file holds what is not obvious from it. Keep
it current when a lesson here stops being true. Paths without a crate are in `monad-pq-node`.

## Which harness

| question | harness | where |
|---|---|---|
| performance, traffic, recovery, faults at node level (whole `PqNode`, real DA) | evaluation suite: scenarios S1, S3–S9, one JSON record per run | `tests/eval/`, run with `--test eval` |
| a specific node-level behaviour or regression | scenario tests | `tests/scenarios/` |
| safety and liveness under adversarial schedules (Byzantine senders, loss, partitions before GST, restarts, clock offsets), many seeds | consensus-level swarm harness and its randomized sweep | `monad-pq-chorus/tests/` (`common/`, `sweep.rs`, `spoofing.rs`, `skew.rs`) |

All run on the deterministic simulator `monad-sim` / `monad-sim-swarm` in virtual time. Use what
exists there before adding anything: the geographic network (`Geo`, `Links`, `RegionTable`),
clock offsets (`normal_clock_offsets`, `ClockDiff`), delivery under a forged sender
(`Swarm::inject`), the per-kind network tap, crash / restart / late start.

Classic Cadence (`monad-mcp-node`, `monad-mcp-cadence-sim`) is deprecated. Do not port to it or
abstract over it. Protocol-independent simulator features belong in `monad-sim-swarm` on `mcp-dev`.

## The network to measure on

- The protocol runs only on a global WAN. Report figures from `EVAL_NETWORK=global` (the default):
  ten public-internet regions, stake heavy in Europe and North America, a fraction at the edges,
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
- The simulator counts signature operations but charges no time for them. Derive signature CPU
  from the counts (ML-DSA-44: sign 400 µs, verify 53 µs on the eval machine).
- Uplink overload is real in the model: at n = 190 with ML-DSA a validator sends about
  100 Mbit/s, so 100 Mbit/s uplinks never drain and the simulator's queues grow without bound.
  That is a result (the configuration does not work), not something to retry with more memory.

## Scenario pitfalls

- **Heal on and off the slot grid.** A heal exactly at a slot deadline coincides with the
  periodic timers of a runtime and can look much better or worse than a heal between them. Run
  stall and cut-off scenarios both ways (`EVAL_HEAL_OFFSET_MS=50`).
- **Give recovery enough room.** With too few slots after the heal (`EVAL_POST_SLOTS`) a slow
  recovery is cut off and reads as "not recovered". Long stalls need 600 to 1 200 slots after.
  Use `EVAL_CATCHUP_STEP_MS=20` to measure when every node holds every payload, not only headers.
- **Check payloads, not only headers.** "No gap" must mean the slot's data is there. Header-only
  catch-up hid a missing-payload bug once.
- **Warm-up.** Use `EVAL_WARMUP_SLOTS` for steady-state counts without start-up and tail.
- **Probes must observe between runtime inputs,** not in the middle of a batch of deliveries at
  one instant; otherwise an invariant can appear violated by one.
- **Clock offsets matter.** A rule that fires "at the same instant" on two validators will race
  once clocks differ by a few milliseconds. Keep `EVAL_SKEW_MS` at its default; use 0 only to
  isolate a cause.
- **Where the faulty validators sit matters** on a geographic network (`EVAL_S6_FAULTY`).
- **Know what the baseline is.** The prototype's multi-slot runtime is a stand-in conductor
  (100-slot windows, a `Finalized` repeater, an unsigned cap jump), not the paper's Conductor.
  Label every figure as general to Quantum Cadence or specific to that stand-in; its repeater
  alone is more than half of the steady-state bytes with stub signatures.

## Running efficiently

- **Build once, run the binary.** Build the test binary with `cargo test --release --no-run` and
  start each job from that binary (`--nocapture --test-threads 1 --exact scenarios::<name>`),
  instead of one `cargo test` per job. `--test-threads 1` is required: the signature counters
  are process-wide.
- **Parallel engine.** `MCP_SIM_THREADS=k` selects it; from n = 32 it is the default. Keep
  `EVAL_DOMAINS=node` (one simulation domain per validator). One domain per region is capped at
  about two cores by the largest regions. At n = 190 (S1, 60 slots, 16 threads): 35 s against
  71 s with stub signatures, 67 s against 213 s with ML-DSA; sequential 160 s. Records are
  identical across engines, domain layouts and thread counts; only compare wall times between
  runs on the same engine.
- **Small n: parallel processes.** Below n = 64 the engine gains little (n = 32: 9 to 11 s
  either way). Run independent jobs (seeds, variants) as separate processes instead, as many as
  cores and memory allow.
- **Budget memory, not only cores.** Peak memory of one simulation process, all nodes included:

  | run | peak |
  |---|---|
  | n = 32, most scenarios | 0.5 to 4 GB |
  | n = 190 steady state, 100 slots | 13 to 24 GB |
  | n = 190 stall or cut-off | 17 to 54 GB |
  | n = 190, ML-DSA, post-heal burst or overloaded uplinks | grows past 40 GB |

  A runtime that retains finalized slots for serving grows linearly with the slots run (about
  0.5 MB per validator and slot at n = 190). Three n = 190 jobs side by side is the practical
  limit on a 128 GB machine.
- **Cap every job.** Run each simulation in its own memory-limited scope, for example
  `systemd-run --user --scope -q -p MemoryMax=24G -p MemorySwapMax=0 <cmd>`, and keep the sum
  of the caps of concurrent jobs below the machine's memory with a margin. An uncapped job that
  exhausts memory takes the whole login session down with it. A job killed by its cap is a
  result: record it and shrink the scenario (fewer slots, a shorter stall, a smaller n) instead
  of raising the cap, and say in the write-up what was shrunk.
- **Shorten large runs deliberately.** What was used for n = 190: one seed, 100 measured slots
  (150 for fault scenarios), 100 slots after a heal, stalls of 50 to 300 slots.
- **A queue script pays off** for a matrix of more than a few dozen jobs: admit a job when its
  cap and threads fit the budget, log start, exit code, wall time and peak memory
  (`memory.peak` of the scope) per job, and skip jobs already done so a crash loses little.
- **Sweeps.** The randomized sweeps take a seed range and are cheap (2 000 seeds in about 90 s);
  run a slice after any change to a runtime and a large range before drawing a conclusion.

## Builds and worktrees

- `source ./ENV.sh` before any cargo command.
- One `CARGO_TARGET_DIR` per worktree. Worktrees share artifact hashes, so a shared target
  directory silently reuses stale objects from another branch.
- Format with `cargo +nightly-2025-12-09 fmt`; lint with the clippy set of `CHECKS.sh`.

## Records and write-ups

- One JSON record per run in `EVAL_OUT`, labelled with `EVAL_LABEL`; `tests/eval/compare.py`
  tabulates or diffs record sets. Committed records live under `docs/pq-eval-data/`.
- Records are deterministic: re-running a committed record with its parameters must reproduce it
  field for field (apart from wall time, memory and the engine field). Use that to check that a
  refactoring or rebase changed no behaviour.
- State in the write-up what the model leaves out, what was shortened, which seeds were run, and
  which explanations are inferred and not traced.
