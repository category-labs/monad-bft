# pq evaluation suite

Whole `PqNode`s with the real pq DA on the deterministic simulator
(`monad-sim-swarm`), in virtual time, seeded, on a globally distributed
network (see [Network](#network)). Every run asserts agreement (no two nodes
finalize different metablocks for a slot) and otherwise only measures; it
writes one JSON record and prints a markdown row.

Lessons on setting up scenarios and running large simulations efficiently (memory,
the parallel engine, pitfalls) are in `docs/pq-simulation-guide.md`.

```sh
source ./ENV.sh
# the default suite (S1, S3–S9 at n = 8, S9 at n ∈ {4, 8, 16}) on the global WAN
EVAL_OUT=/tmp/eval/base EVAL_LABEL=baseline \
  cargo test --release -p monad-pq-node --test eval -- --nocapture --test-threads 1
# larger networks: EVAL_N=32, 64, 100 or 190 (parallel engine from n = 32)
EVAL_N=190 EVAL_SLOTS=60 cargo test --release -p monad-pq-node --test eval -- \
  --nocapture --test-threads 1 s1_steady
# the measured mcp_test matrix (8 hosts, Δ = 150), to compare with the deployment
EVAL_NETWORK=mcp_testnet cargo test --release -p monad-pq-node --test eval -- \
  --nocapture --test-threads 1 s1_steady
# the heavy cases: K = 2000 stalls, n = 32, ML-DSA at n = 16 and 32
EVAL_OUT=/tmp/eval/base cargo test --release -p monad-pq-node --test eval -- \
  --nocapture --test-threads 1 --ignored
# one scenario
cargo test --release -p monad-pq-node --test eval -- --nocapture --test-threads 1 s4_stall
```

`--test-threads 1` matters: the signature counters are process-wide, so
runs must not overlap. Results do not depend on it otherwise, nor on the
engine (sequential or parallel, any thread count); wall times do.

## Parameters (environment)

| variable | default | meaning |
|---|---|---|
| `EVAL_NETWORK` | `global` | the network of every scenario: `global` (public-internet regions), `mcp_testnet` (the 8 measured mcp_test hosts, for comparison with the deployment), `lan` (one constant latency: a fast smoke test of the suite only, not for results) |
| `EVAL_WEIGHTS` | `eu_na_heavy` | `global`: region weights, `eu_na_heavy` (Europe 45 %, North America 40 %, edge 15 %) or `illustrative` (the table's default, 42 / 31 / 27 %) |
| `EVAL_JITTER_MS` | 3 | per-message jitter, uniform in [0, this] (`global`, `mcp_testnet`) |
| `EVAL_UPLINK_MBPS` | 1000 | serial uplink per validator with the node's priority classes (0: unlimited; `lan`: unlimited) |
| `EVAL_SKEW_MS` | 4 | clock offsets: σ of normal(0, σ) per validator, seeded by the run's seed (0: synchronized clocks) |
| `EVAL_SPLIT` | `geo` | how S4 / S5 choose their groups: `geo` or `index` (see [Partitions](#partitions)) |
| `EVAL_S6_FAULTY` | `spread` | the f faulty validators of S6 `proposers` and `mute`: `spread` (`i·n/f`) or `low` (`0..f`) |
| `EVAL_N` | 8 | validators (S1, S3–S8) |
| `EVAL_SEEDS` | `1` | comma-separated seeds (decimal or `0x…`); one run per seed |
| `EVAL_SLOTS` | 300 | measured slots of S1, S3, S6, S7 |
| `EVAL_POST_SLOTS` | 300 | measured slots after the heal (S4, S5, S8) |
| `EVAL_SIG` | `stub` | `stub` or `ml-dsa-44` (S1, S3–S8; S9 runs both) |
| `EVAL_DELTA_MS` | 200 (`mcp_testnet` 150, `lan` 50) | Δ |
| `EVAL_TAU_MS` | 100 | slot interval τ |
| `EVAL_LAN_MS` | 10 | one-way latency of the `lan` smoke test |
| `EVAL_ON_TIME_MS` | 4Δ | "on time": every correct node finalized the slot by `D_s` + this |
| `EVAL_STALL_K` | `50,300` | stall / cut-off lengths in slots (S4, S5) |
| `EVAL_HEAVY_STALL_K` | `2000` | the same for the `--ignored` tests |
| `EVAL_SCALE_N` | `4,8,16` | S9 sizes (ML-DSA only up to 8 in the default test) |
| `EVAL_HEAVY_SCALE_N` | `32` | S9 sizes of the `--ignored` test |
| `EVAL_LOSS` | `1,10` | S3 loss percentages; fractions allowed (`0.1,1,10`: variants `loss0.1`, `loss1`, `loss10`) |
| `EVAL_HEAL_OFFSET_MS` | 0 | shift every heal / boot (S4, S5, S8) this far past the slot deadline, e.g. 50 to land off the slot grid (between the periodic timers of a runtime); the variant name gains `+50ms` |
| `EVAL_WARMUP_SLOTS` | unset | add `phases` checkpoints `warmup` at `D_w` and `measured` at the last measured deadline: steady-state counts without start-up and tail |
| `EVAL_CATCHUP_STEP_MS` | unset | after a heal, step the run this much virtual time at a time until every correct node holds every slot due by the heal; `phases` checkpoints `caught-up-header` and `caught-up` (header-only, then payload-complete); with `EVAL_CATCHUP_TRACE=1` also a `catch-up-step` checkpoint at every step before the headers are in |
| `EVAL_L_MS` | Δ | seal lead: proposals sealed this long before the deadline (`propose_before_deadline`; `withhold_before_deadline` is 10 ms less, the least the node's config accepts without a warning) |
| `EVAL_PAYLOAD_BYTES` | unset | every occupied lane carries a proposal of exactly this many bytes (`source = "fixed"`, at most 1 MiB) instead of the random payloads of at most 2 000 bytes; `params.payload_bytes` |
| `EVAL_OPERATORS` | unset | groups the validator keys into operators ([Operators](#operators)): `zipf:<percent>` or key counts `28,14,9`; unset: every key is its own operator |
| `EVAL_OPERATOR_UPLINK_MBPS` | 10000 | the uplink of an operator with more than `EVAL_OPERATOR_BASE_KEYS` keys; the others have `EVAL_UPLINK_MBPS` |
| `EVAL_OPERATOR_BASE_KEYS` | 2 | see above |
| `EVAL_CUTOFF` | `remote` | the validators S5 cuts off: `remote` (the f most remote), `operator` (every key of the largest operator: the outage of one large validator), `regions:SGP+TYO+SYD` (every validator in these regions of the table: a regional outage); at most f. The variant name gains `-operator` or `-<regions>` |
| `EVAL_SAMPLE_MS` | unset | a `sample` checkpoint in `phases` every this many ms of virtual time; every checkpoint then carries `sent_bytes_by_node`, the bytes each validator sent so far: traffic over time, its peaks, and sums per operator |
| `EVAL_REPEATER_MS` | 4Δ (`mcp_testnet` 500) | Finalized repeater interval |
| `EVAL_CERT_RETENTION` | runtime default | `certificate_retention` (slots of Finalized certificates the repeater keeps) |
| `EVAL_OUT` | unset | directory for the JSON records; unset: stdout only |
| `EVAL_LABEL` | `unlabeled` | stored in every record, e.g. `baseline` |
| `MCP_SIM_THREADS` | unset | `0`: the sequential engine; `k`: the parallel engine on `k` threads (domains: `EVAL_DOMAINS`); unset: parallel on the default pool from n = 32 on, else sequential. Recorded as `params.engine`; compare wall times only between runs on the same engine |
| `EVAL_DOMAINS` | `node` | the parallel engine's domains on a geographic network: `node` (one per validator; lookahead = the smallest one-way delay) or `region` (one per region; recorded as `parallel-k-region`). Results are identical; at n = 190 (S1, 60 slots, 16 threads) `node` took 35 s (stub) / 67 s (ML-DSA) against 71 s / 213 s for `region`, which the largest regions bound to ≈ 2 cores. Recommended: `MCP_SIM_THREADS=16`, and for many small runs several processes in parallel instead |

Fixed: genesis deadline 200 ms; without `EVAL_PAYLOAD_BYTES`, proposals from the random source (every
lane carries a ≤ 2 000-byte payload, so slots are non-empty unless a lane
is ⊥). Slot `s` has deadline `D_s = 200 ms + s·τ`.

## Network

The protocol runs in production only on a WAN: validators distributed
globally over public IPs, the larger clusters in Europe and North America,
a fraction at the edges. Every scenario runs on that network unless
`EVAL_NETWORK` says otherwise (`monad_sim_swarm::Geo`, built in
`tests/scenarios/harness.rs` `geo` / `geo_network`):

| | `global` (default) | `mcp_testnet` |
|---|---|---|
| regions | `RegionTable::public_internet()`: FRA AMS LON NYC CHI LAX SGP TYO SYD SAO, median public-internet RTTs, halved | `RegionTable::mcp_testnet()`: the 8 hosts, measured p50 RTTs, halved |
| placement | apportioned by weight, seeded: `eu_na_heavy` puts n = 8 / 16 / 32 / 64 / 100 / 190 as 4-4-0 / 7-7-2 / 14-13-5 / 29-25-10 / 45-40-15 / 86-76-28 in Europe / North America / edge (assumption, not validator data) | equal weights: n = 8 one per host |
| same region | 1 ms one way | 1 ms one way |
| longest one way | 187.5 ms (SGP–SAO; at n ≥ 32) | 119 ms (sgp–vin) |
| Δ | 200 ms | 150 ms (the deployment) |
| repeater | 4Δ | 500 ms (the deployment) |

Both add a last mile per validator, uniform in 50–250 µs at each end of a
link; jitter U[0, 3 ms] per message; a 1 Gbit/s serial uplink per validator
(bytes: frame + IPv4/UDP headers) with strict priority for the messages the
node sends at high priority (a high-priority message waits behind at most
one other); clock offsets normal(0, 4 ms) per validator (the node reads sim
time plus its offset; ledger times in the records are sim time); no loss
(S3 adds it). τ = 100 ms; the seal lead is Δ.

Modelled: latency by geography, jitter, uplink bandwidth and queueing, clock
offsets, loss, partitions. Not modelled: signature CPU time (`ml-dsa-44`
signs and verifies for real, but the simulator charges no time for it; read
`signatures` per slot), downlink capacity, bursty loss, time-varying routes.
`params.network` records the model: table, weights, region counts, per-node
labels and clock offsets, the longest one-way base latency, jitter, uplink.

`lan` (10 ms everywhere, no uplink limit) only checks that the suite runs;
it is not part of any reported job set.

### Operators

Quantum Chorus counts validators, not stake (`Quorum::from_validators`
rejects unequal stake), so stake is modelled the only way the protocol
allows: an operator with k times the unit stake runs k validator keys.
`EVAL_OPERATORS=zipf:15` gives the largest operator ⌊15 % · n⌋ keys and
operator i (from 1) that count divided by i, rounded, while that is more
than one key; every other key is its own operator (n = 190: 28, 14, 9, 7,
6, 5, 4, 4, 3, 3, 3, then seven of 2 and 90 of 1; 108 operators). Which
keys an operator holds is seeded (not a run of low indices: the proposer
schedule's first rotations hold those). The keys of an operator are
placed like any others (not co-located) and share its uplink, divided
evenly: `EVAL_UPLINK_MBPS` for an operator of at most
`EVAL_OPERATOR_BASE_KEYS` keys, `EVAL_OPERATOR_UPLINK_MBPS` above.
`params.operators` records the groups; sum `sent_bytes` of `nodes` (or
`sent_bytes_by_node` of the `sample` checkpoints) over an operator's keys
for its traffic. An operator's k keys each send their own votes, so its
vote traffic is k times a validator's; under stake-weighted quorums it
would be one validator's.

### Partitions

S4 and S5 need groups; on a geographic network they follow geography
(`EVAL_SPLIT=geo`, default):

- stall (S4): validators ordered by region in table order (Europe, North
  America, then the edge regions), then by index, and cut into halves of
  ⌊n/2⌋ and ⌈n/2⌉: neither has a quorum, and the cut splits at most one
  region (for `eu_na_heavy` roughly Europe and part of North America
  against the rest). `mcp_testnet` has no continent order: its table order
  is ams deu ewr lax | ltu sgp swe vin.
- minority cut-off (S5): the f most remote validators: regions by the mean
  one-way base latency of their validators to all others, highest first
  (on `global`: SAO, SYD, SGP, TYO, then LAX, ...), whole regions while
  they fit, then part of the next.

`EVAL_SPLIT=index` restores the index-based groups (halves `0..n/2`,
`n/2..n`; the last f). `params.partitions` records the groups.

## Scenarios

| test | runs | what |
|---|---|---|
| `s1_steady` | S1-steady | all honest, steady state on the selected network (with `EVAL_NETWORK=mcp_testnet` it is the steady state on the deployment's matrix; there is no separate S2) |
| `s3_loss` | S3-loss/loss1, loss10 | every message lost with 1 % / 10 % |
| `s4_stall` (`_heavy`) | S4-stall/K… | from `D_50` for K slots the validators are split in two halves, neither with a quorum ([Partitions](#partitions)); then healed |
| `s5_minority` (`_heavy`) | S5-minority/K… | f validators (the most remote, [Partitions](#partitions)) cut off from `D_50` for K slots while the rest keep finalizing non-empty slots; then healed |
| `s6_silent_and_mute` | S6-silent/proposers | f proposers, spread evenly over the indices (`i·n/f`), never disseminate (their lanes are ⊥) |
| | S6-silent/mute | the same f validators send nothing at all |
| | S6-silent/coda-mute-leader | validator 0 is byzantine: it talks to f others only, and its proposals reach no one else until `D_s + 4Δ`. Votes on its lanes split, adoption diverges (root vs ⊥), Coda view 1 cannot lock; the last f − 1 validators are mute and lead some later views, so views 2–4 occur |
| `s7_equivocation` | S7-equivocation | validator 0 equivocates (as `tests/scenarios/equivocation.rs`) in every 3rd slot of its lanes from slot 20: root r1 to the lower half, r2 to the upper half |
| `s8_restart_and_late_join` | S8-rejoin/restart | the last validator crashes at `D_100`, boots fresh at `D_130` under the runtime's boot guard |
| | S8-rejoin/late-join | the last validator boots for the first time at `D_100` |
| `s9_scale` (`_heavy`) | S9-scale | all honest, 200 slots, n and signature scheme swept |

The *correct* set excludes mute, selective and equivocating validators;
crashed, restarted and late validators are correct.

## Metrics (one JSON object per run)

Slots: `[0, slots)` are measured; the run continues 2 s of virtual time past
the last measured deadline.

- `slots.finalized_all` / `finalized_any`: slots every / some correct node
  finalized (put in its ledger). `nonempty` / `empty`: of those, with at least
  one committed lane / all ⊥. `on_time_all`: finalized at every correct node
  within `on_time_ms` of the deadline.
- `paths`, `path_fraction`: (node, slot) ledger records of correct nodes by
  path (fast, coda, gadget); `coda_views`: by the Coda view that decided;
  `nodes[].paths`: the same for one correct node.
- `nodes[].gaps`: slots missing from a node's ledger below its highest
  finalized slot (`gap_ranges`: the first 20 as `[from, to)`).
  `nodes[].missing`: measured slots it never finalized.
  `gaps_max`, `missing_max`: the maximum over correct nodes. Reported, not
  asserted.
- `nodes[].payloadless`: ledger records with a committed lane whose payload
  DA never resolved (the node released the slot header-only;
  `PqFinalizedSlot::unresolved`), `payloadless_ranges` the first 20 as
  `[from, to)`; `nodes[].complete`: measured slots finalized with every
  payload. `payloadless_max` over correct nodes; `slots.complete_all`.
- `lanes`: over the slots every correct node finalized, the proposer lanes of
  the schedule (`total`), those held by a proposer that is not byzantine nor
  silenced by the scenario (`occupied_correct`; `occupied` counts every held
  lane), `committed`, `lost_correct` (occupied by a correct proposer but ⊥),
  and `lost_after_heal` / `lost_slots_after_heal` within 200 slots from the
  heal. Lost proposals are counted against occupancy, not against `n`.
  Per proposer: `nodes[].lanes_held` (lanes it held as a correct proposer)
  and `nodes[].lanes_lost` (of those, ⊥).
- `phases`: cumulative signatures (sign / verify, and `signatures_by_key`
  by domain), sent messages and bytes and delivered messages by kind, ledger
  records (`ledger_records`, `ledger_complete`: with every payload) over all
  nodes, and the process's wall clock (`wall_ms`) and memory (`rss_kb`,
  `hwm_kb`, Linux) at each fault / heal / crash / boot, at heal + 5 s and at
  the end, for a per-phase breakdown (difference consecutive entries).
- Bandwidth is modelled per sender (the uplink), not at the receiver: a
  catch-up burst to one node queues at each of its senders, not at its own
  downlink. Read recovery times together with the bytes of the phase after
  the heal (`phases[].sent_bytes`).
- `latency_ms` (`_by_path`): ledger time − `D_s`, over (node, slot) records of
  correct nodes; p50/p90/p99/max. Negative: finalized before the deadline
  (early votes).
- `recovery` (S4, S5, S8; heal = GST = end of the fault / the boot):
  `recovery_ms`: until every correct node finalized every slot due by the heal
  *with every payload* (a header-only record counts as missing; null if some
  never did; `backlog_missing` counts those (node, slot) pairs,
  `backlog_payloadless` the header-only ones among them);
  `header_recovery_ms` / `header_missing`: the same, counting header-only
  records as finalized;
  `resume_ms`: until every correct node finalized some slot due after the
  heal; `first_on_time_slot` / `_ms`: the first slot due after the heal that
  is non-empty and on time at every correct node, and when the last of them
  finalized it, relative to the heal.
- From the runtime's lifecycle events (`adapter.rs`): `nodes[].max_open`
  (most slot instances open at once), `opened`, `opened_late` (opened after
  their deadline), `closed_uncompleted` (closed by the runtime without a
  local completion, i.e. skipped by a cap jump), `cap_jumps`, `max_fallback`
  (most open instances in their fallback, Coda, at once and not completed;
  one runtime step can halt a slot, open another and start its Coda, and the
  node hands out the step's messages before its lifecycle events, so a Coda
  message of a slot not yet open counts from the slot's `Opened` on).
- `timing`, for the multi-slot timing claims: `gst_ms` / `gst_slot` (the
  heal, else the last (re)boot, else none: genesis); `halt_after_gst_max_ms`
  (the most any slot took, at the last correct node, past max(GST, its
  deadline)); `last_empty_slot` (the highest slot finalized all-⊥);
  `last_opened_late_slot` (the highest slot a correct node opened after its
  deadline; also `nodes[].last_opened_late`).
- `traffic`: per message kind and in total, over all nodes and the whole run:
  messages and payload bytes sent (one copy per recipient; no UDP/frame
  headers; no messages to oneself), delivered, discarded (arrived while the
  receiver was down) and dropped (sent − delivered − discarded: loss,
  partitions, and the few in flight at the end); `*_per_slot` divides by the
  slots some correct node finalized during the whole run
  (`traffic.per_slot_divisor`); `traffic.sent_mbps_per_node`: payload bytes
  sent per validator and second of virtual time, in Mbit/s. Kinds: `da-chunk`,
  `da-chunk-request`, `tx`, `forwarded-tx`, and a cadence message by
  `monad_pq_node::wire::kind` (`vote`, `path-vote`, `finalized`, `coda-*`,
  `conductor`, …); a fragment counts as one message of its reassembled
  message's kind; a cadence payload this build cannot decode is
  `cadence-unknown`.
- `signatures`: sign / verify / verify-failed counts by scheme and signing
  domain (`monad-pq-chorus` feature `metering`, `sig::meter`), and per slot.
  DA header signatures are not counted.
- `evidence`: evidence records of correct nodes by kind; `equivocated_slots`.
- `wall_ms` (the only nondeterministic value) and `virtual_s`.

## Comparing two result sets

```sh
python3 monad-pq-node/tests/eval/compare.py DIR              # one table
python3 monad-pq-node/tests/eval/compare.py BASE_DIR NEW_DIR # base → new, ▲ = worse
```

Runs are matched by file name (`<scenario>--n<n>-<sig>-seed<seed>.json`).

## What the suite needs from the node (keep these working)

- `tests/scenarios/harness.rs`: `SimNode` (`new`, `with_clock_offset`,
  `finalized`, `traffic`, `crash`, `restart`, `start_down`, `evidence`),
  `node_config`, `node_seed`, `start_swarm`, `geo`, `geo_network`,
  `assert_agreement`; `tests/scenarios/tamper.rs`.
- `PqNode::new`, `map_router`, `da_context`, `epoch_handle`;
  `PqNodeOutput::{Transport, Ledger, Evidence}`; `PqFinalizedSlot`
  (`slot`, `at`, `path`, `at_view`, `pids()`, `proposals`).
- `router::{PqRouter, PqEffect, PqRouted}` (the probe and the byzantine hooks
  sit in the router), `PqEffect::Proposing` for the equivocator.
- `monad_pq_node::wire::kind`, `component::PqCadenceWireMsg` (decodable with
  `alloy_rlp`), `wire::{FRAGMENT_MARKER, FRAGMENT_HEADER_LEN,
  FORWARDED_TX_MARKER}`.
- `monad_pq_chorus::sig::meter` and `PqSigner`/`PqVerifier` implementations
  that report to it.
- `adapter.rs` is the one runtime-specific file: how lifecycle events are read
  (`life_of`), runtime knobs (`tune`), and how a restarted or late node is
  built (`restarted_node`, `late_node`, the boot guard; a restarted node is
  told the contiguous prefix of its ledger). Swap it for a new runtime.
