# pq evaluation suite

Whole validators (`monad_pq_node::Node`, every component, the real DA) on the
deterministic simulator (`monad-sim-swarm`), in virtual time, seeded, on a
globally distributed network (see [Network](#network)). Every run asserts
agreement (no two nodes commit or emit different metablocks for a slot) and
otherwise only measures; it writes one JSON record and prints a markdown row.

Lessons on setting up scenarios and running large simulations efficiently
(memory, the parallel engine, pitfalls) are in `docs/pq-simulation-guide.md`.
Baseline figures from this suite, to compare a change against, are in
`docs/pq-eval-baseline.md`.

```sh
source ./ENV.sh
# the default suite (S1, S3–S9 at n = 8, S9 at n ∈ {4, 8, 16}) on the global WAN
EVAL_OUT=/tmp/eval/base EVAL_LABEL=baseline \
  cargo test --release -p monad-pq-node --test eval -- --nocapture --test-threads 1
# larger networks: EVAL_N=32, 64, 100 or 190 (parallel engine from n = 32)
EVAL_N=190 EVAL_SLOTS=60 MCP_SIM_THREADS=16 PQ_SIM_SCHEME=d33_hollow \
  cargo test --release -p monad-pq-node --test eval -- --nocapture --test-threads 1 s1_steady
# the measured mcp_test matrix (8 hosts, Δ = 150), to compare with the deployment
EVAL_NETWORK=mcp_testnet cargo test --release -p monad-pq-node --test eval -- \
  --nocapture --test-threads 1 s1_steady
# the heavy cases: K = 2000 stalls, n = 32, ML-DSA-sized votes at n = 16 and 32
EVAL_OUT=/tmp/eval/base cargo test --release -p monad-pq-node --test eval -- \
  --nocapture --test-threads 1 --ignored
# one scenario
cargo test --release -p monad-pq-node --test eval -- --nocapture --test-threads 1 s4_stall
```

Build the test binary once (`cargo test --release -p monad-pq-node --test eval
--no-run`) and start jobs from it. `--test-threads 1` keeps the rows in order
and the wall times and memory figures of one run apart from another's; the
results do not depend on it, nor on the engine (sequential or parallel, any
thread count, either domain layout). Run large jobs under a memory cap
(`systemd-run --user --scope -q -p MemoryMax=24G -p MemorySwapMax=0 ...`).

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
| `EVAL_SIG` | `stub` | what a vote signature costs on the wire: `stub` or `ml-dsa-44-sized` (S1, S3–S8; S9 runs both). See [Signatures](#signatures) |
| `PQ_SIM_SCHEME` | `d33` | the DA scheme, as in the scenario harness: `d33` (leanSig, the node's default), `d33_secp`, `d33_hollow`, `d33_hollow_secp`. See [DA scheme](#da-scheme) |
| `EVAL_DELTA_MS` | 200 (`mcp_testnet` 150, `lan` 50) | Δ |
| `EVAL_TAU_MS` | 100 | slot interval τ |
| `EVAL_LAN_MS` | 10 | one-way latency of the `lan` smoke test |
| `EVAL_ON_TIME_MS` | 4Δ | "on time": every correct node emitted the slot by `D_s` + this |
| `EVAL_STALL_K` | `50,300` | stall / cut-off lengths in slots (S4, S5) |
| `EVAL_HEAVY_STALL_K` | `2000` | the same for the `--ignored` tests |
| `EVAL_SCALE_N` | `4,8,16` | S9 sizes (ML-DSA-sized votes only up to 8 in the default test) |
| `EVAL_HEAVY_SCALE_N` | `32` | S9 sizes of the `--ignored` test |
| `EVAL_LOSS` | `1,10` | S3 loss percentages; fractions allowed (`0.1,1,10`: variants `loss0.1`, `loss1`, `loss10`) |
| `EVAL_HEAL_OFFSET_MS` | 0 | shift every heal / boot (S4, S5, S8) this far past the slot deadline, e.g. 50 to land off the slot grid (between the periodic timers of the node); the variant name gains `+50ms` |
| `EVAL_WARMUP_SLOTS` | unset | add `phases` checkpoints `warmup` at `D_w` and `measured` at the last measured deadline: steady-state counts without start-up and tail |
| `EVAL_CATCHUP_STEP_MS` | unset | after a heal, step the run this much virtual time at a time until every correct node emitted every slot due by the heal; `phases` checkpoint `caught-up`; with `EVAL_CATCHUP_TRACE=1` also a `catch-up-step` checkpoint at every step before |
| `EVAL_L_MS` | Δ | seal lead: proposals sealed this long before the deadline (`propose_before_deadline`) |
| `EVAL_LEAD_MS` | unset: max(Δ, L + skew bound) | `[pq].lead_ms`: a slot opens this long before its deadline; `params.open_lead_ms` |
| `EVAL_SKEW_BOUND_MS` | unset: 2Δ | `[pq].clock_skew_ms`: the clock skew the node is configured for (the bound on how far two correct clocks are apart; it enters the default lead and the window of messages kept for slots not open yet). The clocks themselves are `EVAL_SKEW_MS`; `params.clock_skew_bound_ms` |
| `EVAL_B` | unset: the proven bound | `[pq].concurrency`, the gate width B: slot s opens only once the node halted in every slot up to s − B. Unset: ⌈(lead + Λ)/τ⌉, Λ = (16 + 9(f + 1))Δ at equal stake: 9Δ for each Coda view up to the first correct leader (2Δ to enter, the 4Δ timeout, 3Δ to the next view), 5Δ for its view, 11Δ around Coda (9Δ until every correct validator has given Coda its input, 2Δ from Coda's decision to the last halt), without slack; `params.gate_width`, with `params.book_window` |
| `EVAL_WITHHOLD_MS` | 0 | `withhold_before_deadline`: a seal with less lead than this is withheld instead of disseminated (0, the node's default: never). See [Empty slots](#empty-slots-the-chaining-gate) |
| `EVAL_PAYLOAD_BYTES` | unset | every occupied lane carries a proposal of exactly this many bytes (the node's `source = "fixed"`; 1 to 1 048 576, the most the DA scheme encodes) instead of the random payloads of at most 4 KiB; `params.payload_bytes`. See [Proposal size](#proposal-size) |
| `EVAL_CUTOFF` | `remote` | the validators S5 cuts off: `remote` (the f most remote) or `regions:SGP+TYO` (every validator in these regions of the table: a regional outage); at least one and at most f, else the run panics. The variant name gains `-<regions>`. See [Partitions](#partitions) |
| `EVAL_SAMPLE_MS` | unset | a `sample` checkpoint in `phases` every this many ms of virtual time from the genesis deadline; every checkpoint then carries `sent_bytes_by_node`, the bytes each validator sent so far: traffic over time and its peaks; `params.sample_ms` |
| `EVAL_REPEATER_MS` | unset: 2Δ | `[pq].repeater_interval_ms`; unset keeps the node's default, twice Δ. It must stay well below Coda's view timeout of 4Δ |
| `EVAL_REPEATER_BACKOFF_MS` | unset: twice the interval | `[pq].repeater_backoff_limit_ms`: the longest gap between the repeats of a slot without progress; the interval itself turns the back-off off. The default, 4Δ, is as long as Coda's view timeout, so a lost message can cost a view; the node warns above it. The gap grows only after four repeats without progress of the slot, which a running Coda does not reach |
| `EVAL_OUT` | unset | directory for the JSON records; unset: stdout only |
| `EVAL_LABEL` | `unlabeled` | stored in every record, e.g. `baseline` |
| `MCP_SIM_THREADS` | unset | `0`: the sequential engine; `k`: the parallel engine on `k` threads (domains: `EVAL_DOMAINS`); unset: parallel on the default pool from n = 32 on, else sequential. Recorded as `params.engine`; compare wall times only between runs on the same engine |
| `EVAL_DOMAINS` | `node` | the parallel engine's domains on a geographic network: `node` (one per validator; lookahead = the smallest one-way delay) or `region` (one per region; recorded as `parallel-k-region`). Results are identical; the largest regions bound what `region` runs in parallel. Recommended: `MCP_SIM_THREADS=16` for large n, and for many small runs several processes in parallel instead |

Fixed: genesis deadline 200 ms, 5 lanes, the node's defaults for Chain Sync
and State Sync; without `EVAL_PAYLOAD_BYTES`, proposals from the random
source (a lane's payload is at most 4 KiB, log-uniform). Slot `s` has
deadline `D_s = 200 ms + s·τ`.

A variable that is unset adds nothing to a record: `params.payload_bytes`,
`params.sample_ms` and `sent_bytes_by_node` exist only when set.

### Proposal size

`EVAL_PAYLOAD_BYTES` switches every validator to the node's fixed source:
random bytes, every proposal exactly this long, so a slot carries 5 times
that. The bound is the node's (`proposal.max_payload_bytes` at most 1 MiB,
the largest message d33 encodes); the suite rejects 0 and anything above.
Below the bound the limit is the uplink: the DA sends a multiple of every
proposal, about 1 Mbit/s per validator and KB of proposal at n = 8 and 16
(`traffic.sent_mbps_per_node`, a mean over the whole run with its start-up
and tail, so the steady rate is higher: 16 000 bytes 19 / 21 Mbit/s over 150
slots, 256 000 bytes 258 / 276 Mbit/s over 60 slots, every slot on time).
At 1 MiB the 1 Gbit/s uplink is overloaded: 99 / 79 of 186 lanes of correct
proposers were lost in 60 slots and latencies grow through the run.
Check `lanes.lost_correct`
and `traffic.sent_mbps_per_node` before reading anything else from a run
with large proposals, and expect memory to grow with the size (the hollow
schemes keep it down and charge the uplink the same).

## Network

The protocol runs in production only on a WAN: validators distributed
globally over public IPs, the larger clusters in Europe and North America,
a fraction at the edges. Every scenario runs on that network unless
`EVAL_NETWORK` says otherwise (`monad_sim_swarm::Geo`, built with
`tests/scenarios/harness.rs` `geo`):

| | `global` (default) | `mcp_testnet` |
|---|---|---|
| regions | `RegionTable::public_internet()`: FRA AMS LON NYC CHI LAX SGP TYO SYD SAO, median public-internet RTTs, halved | `RegionTable::mcp_testnet()`: the 8 hosts, measured p50 RTTs, halved |
| placement | apportioned by weight, seeded: `eu_na_heavy` puts n = 8 / 16 / 32 / 64 / 100 / 190 as 4-4-0 / 7-7-2 / 14-13-5 / 29-25-10 / 45-40-15 / 86-76-28 in Europe / North America / edge (assumption, not validator data) | equal weights: n = 8 one per host |
| same region | 1 ms one way | 1 ms one way |
| longest one way | 187.5 ms (SGP–SAO; at n ≥ 32) | 119 ms (sgp–vin) |
| Δ | 200 ms | 150 ms (the deployment) |

Both add a last mile per validator, uniform in 50–250 µs at each end of a
link; jitter U[0, 3 ms] per message; a 1 Gbit/s serial uplink per validator
(bytes: frame + IPv4/UDP headers) with strict priority for the messages the
node sends at high priority (a high-priority message waits behind at most
one other); clock offsets normal(0, 4 ms) per validator (the node reads sim
time plus its offset; the times in the records are sim time); no loss (S3
adds it). τ = 100 ms; the seal lead is Δ; the repeater interval 2Δ, backing off to 4Δ.

Modelled: latency by geography, jitter, uplink bandwidth and queueing, clock
offsets, loss, partitions. Not modelled: CPU time of any kind (signatures,
encoding, execution), downlink capacity, bursty loss, time-varying routes.
`params.network` records the model: table, weights, region counts, per-node
labels and clock offsets, the longest one-way base latency, jitter, uplink.

At n = 8 the `eu_na_heavy` weights place no validator at the edge, so
latencies look better than at any larger n; edge effects show from n = 16.
`lan` (10 ms everywhere, no uplink limit) only checks that the suite runs;
it is not part of any reported job set.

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

`EVAL_CUTOFF=regions:A+B` makes S5 a regional outage instead: it cuts off
every validator placed in the named regions (the labels of the network's
table, as in `params.network.regions`; `EVAL_SPLIT` does not matter), all
of them and no others. The regions must hold at least one validator and at
most f: with more the rest has no quorum, which is the stall of S4 and not
a minority cut-off, so the run panics instead of cutting off a part of a
region. Which regions fit depends on n, the weights and the seed (read
`params.network.labels`): with the defaults, `FRA` or `LAX+CHI` at n = 8
(f = 2), `SGP+TYO` or `FRA+AMS` at n = 16 (f = 5). It needs a geographic
network.

## Scenarios

| test | runs | what |
|---|---|---|
| `s1_steady` | S1-steady | all honest, steady state on the selected network (with `EVAL_NETWORK=mcp_testnet` it is the steady state on the deployment's matrix; there is no separate S2) |
| `s3_loss` | S3-loss/loss1, loss10 | every message lost with 1 % / 10 % |
| `s4_stall` (`_heavy`) | S4-stall/K… | from `D_50` for K slots the validators are split in two halves, neither with a quorum ([Partitions](#partitions)); then healed |
| `s5_minority` (`_heavy`) | S5-minority/K… | f validators (the most remote, [Partitions](#partitions)) cut off from `D_50` for K slots while the rest keep committing; then healed. They fill the gap by Chain Sync (by State Sync past its threshold of 3000 slots, which no default K reaches) |
| `s6_silent_and_mute` | S6-silent/proposers | f proposers, spread evenly over the indices (`i·n/f`), never disseminate: the network drops the signed headers and chunks of their own lanes at the source (their lanes are ⊥) |
| | S6-silent/mute | the same f validators put nothing on the wire at all (their router drops every send) |
| | S6-silent/coda-mute-leader | validator 0 is byzantine: it talks to f others only, and the signed headers and chunks of its proposals reach no one else, from anyone, until `D_s + 4Δ`. Votes on its lanes split between its pid and ⊥, with too few of either for the fast path, so its slots go to Coda; the last f − 1 validators are mute |
| `s7_equivocation` | S7-equivocation | validator 0 equivocates (the proposer of `tests/scenarios/equivocator.rs`: a twin DA signs a second header) in every 3rd slot of its lanes from slot 20: envelope A to the lower half, B to the upper half |
| `s8_restart_and_late_join` | S8-rejoin/restart | the last validator crashes at `D_100` and boots at `D_130` from its kept stores (Cadence, Chain Sync, Ledger) |
| | S8-rejoin/late-join | the last validator boots for the first time at `D_100`, with empty stores |
| `s9_scale` (`_heavy`) | S9-scale | all honest, 200 slots, n and signature model swept |

The *correct* set excludes mute, selective and equivocating validators;
crashed, restarted and late validators are correct.

## Metrics (one JSON object per run)

Slots: `[0, slots)` are measured; the run continues 2 s of virtual time past
the last measured deadline.

A node has two events per slot. Cadence *commits* the slot's metablock
(`CommitPath` fast, coda or gadget). Chain Sync *emits* its `BlockEntry`, in
slot order and with the payloads of the included lanes, to translation and
the ledger; a slot Cadence did not commit here is emitted with path
`chain-sync`. A slot is *finalized* at a node once it is emitted there: the
ledger of the metrics is the node's emitted blocks.

- `slots.finalized_all` / `finalized_any`: slots every / some correct node
  emitted. `nonempty` / `empty`: of those, with at least one included lane /
  all ⊥. `on_time_all`: emitted at every correct node within `on_time_ms`
  of the deadline (`on_time_fraction`: in percent of the measured slots);
  `committed_on_time_all`: committed by Cadence at every correct node
  within it.
- `paths`, `path_fraction`: (node, slot) ledger records of correct nodes by
  path (fast, coda, gadget, chain-sync); `nodes[].paths`: the same for one
  correct node. `coda_views`: the Coda records by the highest view the node
  sent a VOTE-2 of for the slot, 0 being the dummy view and `none` no VOTE-2
  (Cadence does not report the deciding view).
- `latency_ms` (`_by_path`): emission − `D_s`, over (node, slot) records of
  correct nodes; p50/p90/p99/max. `commit_latency_ms` (`_by_path`):
  Cadence's commit − `D_s`, over the records Cadence committed. Negative:
  before the deadline (the node votes early once every lane is positive).
  Emission follows the commit by the payloads' resolution and waits for
  every earlier slot, so one slow slot delays the emission of its
  successors.
- `nodes[].gaps`: slots missing from a node's ledger below its highest
  emitted slot (`gap_ranges`: the first 20 as `[from, to)`); only a State
  Sync leaves any (the slots up to its anchor). `nodes[].missing`: measured
  slots it never emitted. `gaps_max`, `missing_max`: the maximum over
  correct nodes. Reported, not asserted.
- `nodes[].invalid_proposals` (`invalid_proposals_max`): included lanes
  emitted without a payload, because the proposal does not re-encode to its
  root.
- `lanes`: over the slots every correct node finalized, the proposer lanes of
  the schedule (`total`), those held by a proposer that is not byzantine nor
  silenced by the scenario (`occupied_correct`; `occupied` counts every held
  lane), `committed`, `lost_correct` (occupied by a correct proposer but ⊥),
  and `lost_after_heal` / `lost_slots_after_heal` within 200 slots from the
  heal. Lost proposals are counted against occupancy, not against `n`.
  Per proposer: `nodes[].lanes_held` (lanes it held as a correct proposer)
  and `nodes[].lanes_lost` (of those, ⊥).
- `phases`: cumulative sent messages and bytes and delivered messages by
  kind, ledger records and Cadence commits over all nodes, and the process's
  wall clock (`wall_ms`) and memory (`rss_kb`, `hwm_kb`, Linux) at each
  fault / heal / crash / boot, at heal + 5 s and at the end, for a per-phase
  breakdown (difference consecutive entries). With `EVAL_SAMPLE_MS` also at
  every `sample` checkpoint, and every entry then has `sent_bytes_by_node`:
  per validator, by index, the bytes it sent so far (as `nodes[].sent_bytes`
  at the end: payload bytes, with the signature model's). Difference
  consecutive samples for a validator's rate; its peak is the largest. A
  sample is the state at its time, so none is taken for the times the
  catch-up probe (`EVAL_CATCHUP_STEP_MS`) has already run past. Samples do
  not change the run: every other field is as without them.
- Bandwidth is modelled per sender (the uplink), not at the receiver: a
  catch-up burst to one node queues at each of its senders, not at its own
  downlink. Read recovery times together with the bytes of the phase after
  the heal (`phases[].sent_bytes`).
- `recovery` (S4, S5, S8; heal = GST = end of the fault / the boot):
  `recovery_ms`: until every correct node emitted every slot due by the heal
  (null if some never did; `backlog_missing` counts those (node, slot)
  pairs); `backlog_paths`: the records of those slots emitted after the
  heal, by path (chain-sync: pulled, not decided here); `resume_ms`: until
  every correct node emitted some slot due after the heal;
  `first_on_time_slot` / `_ms`: the first slot due after the heal that is
  non-empty and on time at every correct node, and when the last of them
  emitted it, relative to the heal; `first_cadence_slot`: the first slot due
  after the heal that no correct node took from Chain Sync.
- From the node's lifecycle events (`adapter.rs`): `nodes[].max_open` (most
  slots open at once: Opened, neither Completed nor below a CapAgreed. The
  gate opens slot s at `D_s − lead` once the node halted in every slot up to
  s − B, so this stays at most `params.gate_width`, plus the slots
  materialized in the decline book for a non-empty outcome, which the
  lifecycle does not tell apart; `max_open` at the top is the largest),
  `opened`, `opened_late` (opened after their deadline: a slot declined and
  opened later by the gate, or materialized), `completed` (halted on a
  quorum of Finalized), `declined` (halted without an Opened in that
  incarnation: declined at its deadline and halted in the decline book,
  never opened; `declined_max` at the top), `closed_unhalted` (closed by CapAgreed before
  they halted, which is common: a slot's chain cert often precedes its
  quorum of Finalized), `closed_uncommitted` (closed by CapAgreed without a
  Cadence commit here: skipped, to come by Chain Sync), `cap_jumps` (caps
  that skipped at least one such slot); `agreed_cap` / `exec_cap`: the
  highest CapAgreed / ExecAgreed.
- `nodes[]` also: `cadence_commits`, `resent` (Cadence messages the repeater
  sent again to a recipient), `carried` (slots a repeat carried here: its
  first copy of a message was a resend, before the commit), `reemitted`
  (blocks emitted again after a restart), `incarnation`, `max_coda_view`,
  `vote_equivocations` (keys under which the node sent two different votes;
  `vote_equivocations` at the top sums the correct nodes and must be 0).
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
  partitions, scenario drops, and the few in flight at the end);
  `*_per_slot` divides by the slots some correct node finalized during the
  whole run (`traffic.per_slot_divisor`); `traffic.sent_mbps_per_node`:
  payload bytes sent per validator and second of virtual time, in Mbit/s.
  Kinds (harness `wire_kind`): `vote`, `path-vote`, `finalized`,
  `range-vote`, `range-path-vote`, `range-finalized` (one message for the
  all-⊥ vote, path vote or Finalized of a run of slots, cast at or after
  their deadlines; a range that grows is sent again, and repeats, in place of
  the shorter one), `coda` (a batch over all lanes and steps),
  `da-signed-header`, `da-chunk`, `da-pull`, `tx`, `chain-vote`,
  `metablock-req` / `-resp`, `proposal-req` / `-resp`, `state-vote`,
  `state-req` / `-resp`. A hollow DA scheme sends less than it stands for:
  the uplink charges the nominal sizes, the byte meters count what was sent.
- `equivocation` (S7): `lanes` / `slots` the proposer signed two headers
  for, and which envelope the chain took (`committed_a`, `committed_b`,
  `committed_none`), the same at every node.
- `wall_ms` (the only nondeterministic values, with the memory figures and
  wall clocks of `phases`) and `virtual_s`.

## Comparing two result sets

```sh
python3 monad-pq-node/tests/eval/compare.py DIR              # one table
python3 monad-pq-node/tests/eval/compare.py BASE_DIR NEW_DIR # base → new, ▲ = worse
python3 monad-pq-node/tests/eval/compare.py DIR_A DIR_B DIR_C # a / b / c where they differ
```

Runs are matched by file name (`<scenario>--n<n>-<sig>-seed<seed>.json`).
With three or more directories a cell holds one value where all agree and the
values in the order of the directories otherwise; nothing is marked as better
or worse, and runs that are not in every directory are listed below the table.
Records are deterministic: a run with the same parameters reproduces its
record field for field, apart from wall times, memory and `params.engine`.

### Stalls on two slot numberings

```sh
python3 monad-pq-node/tests/eval/stall.py DIR              # one column per S4 / S5 record
python3 monad-pq-node/tests/eval/stall.py DIR_A DIR_B      # matched by file name, A / B
python3 monad-pq-node/tests/eval/stall.py DIR_A DIR_B DIR_C  # one column per directory
```

A column is headed by the record's `label` (`EVAL_LABEL`), and by the label
and the directory where two directories hold records of one label.

`latency_ms`, `on_time_all`, `missing` and `recovery` are measured against the
natural deadline `D_s`. Two nodes that number the slots of a stall differently
cannot be compared by them: a node that moves the deadlines of later slots (a
window agreement) reads as late by the move for the rest of the run, a node
that keeps the deadlines and decides the stalled slots empty (the fixed
schedule) does not. `stall.py` derives figures in virtual time since the heal
from the `phases` checkpoints, which mean the same for both:

- `emitted(t)`: `ledger_records / n`, the mean number of blocks a validator
  has emitted; `behind(t)`: the slots due by `t` less `emitted(t)` (times τ:
  how far the chain is behind the natural schedule).
- `proposals(t)`: `da-signed-header` messages sent, divided by `n − 1`: the
  proposals disseminated. A proxy for payload entering the chain; a
  disseminated proposal can still lose its lane.
- non-empty blocks: `emitted(t) − slots.empty`, exact once `emitted(t)` has
  passed `timing.last_empty_slot` and a lower bound (`>=`) before.
- when the first proposal after the heal is disseminated, when the last empty
  slot is passed, and from when production is steady (in each of the next 5 s
  at least 9.5 blocks and proposals at 90 % of the rate of the run's last 10 s).
- traffic per interval (the stall, heal to + 1 s, to + 5 s, to + 30 s, to the
  end) with the shares of `window-*`, `range-*` and `coda` messages.

`slots.nonempty` and `lanes.committed` at the end of two runs of the same
virtual length are comparable as they are. The records have no per-slot list
and no seal times, so there is no latency from seal to emission.

Take the records for it with `EVAL_SAMPLE_MS=100` and without
`EVAL_CATCHUP_STEP_MS`: the catch-up probe takes no sample for the time it has
run past, and when the backlog is not emitted within its 10 s the `heal+5s`
checkpoint after it holds the state at heal + 10 s. Without samples only the
rows from named checkpoints are filled.

## Signatures

The node signs its votes with the stub signature type; there is no ML-DSA in
this stack, and the suite adds none. `EVAL_SIG=ml-dsa-44-sized` models the
size only: every Vote and PathVote (the two signed Cadence messages; one
signature over the whole vector) and every RangeVote and RangePathVote (one
signature over the range) is charged 2408 bytes on top of its
encoding, the 2420 bytes of an ML-DSA-44 signature less the 12 of the stub's
(13 for a validator index over 127, which the model ignores). The uplink
queues see the larger message, and so do the byte metrics of `vote`,
`path-vote`, `range-vote` and `range-path-vote`. Nothing is signed or verified with ML-DSA, no CPU time is
charged, and such a vote would not fit one datagram: its fragmentation (more
packets, a lost fragment losing the vote) is not modelled. Finalized,
RangeFinalized and Coda messages carry no signature here (the transport authenticates the
sender), so the model leaves them as they are.

There is no meter of signature operations in this stack: the records have no
`signatures` section. A vote and a path vote are signed once per node and
slot and verified once per receiver; DA header signatures come on top.

## DA scheme

The suite runs the node's default, `d33` with leanSig headers and real
chunks, so every codec and the payload path run. Its cost in the simulator
is memory: S1 with 60 slots peaks at 1.7 GB at n = 64 and 13.7 GB at
n = 190, against 0.4 GB and 2.8 GB with `d33_hollow` (wall time about the
same). For n = 190 beyond a short steady state use
`PQ_SIM_SCHEME=d33_hollow`: the hollow schemes send headers and chunks
without the data and charge the uplink the sizes of the real ones, so the
timing stays that of `d33` (latency percentiles within 0.3 ms in the run
above) while the DA byte meters read low. `params.da_scheme` records the
scheme.

## Empty slots: the chaining gate

A proposer seals slot `r` only once every slot below `r − 4` is closed by a
chain cert (CapAgreed; the planner's observation cutoff is 5). A seal is due
at `D_r − L`, so the cert of slot `r − 5` has to arrive within `5τ − L` of
that slot's deadline (300 ms with the defaults); later, the proposal is
sealed late, or not at all once the deadline has passed (with
`EVAL_WITHHOLD_MS` = m: once less than m of lead is left). A slot that takes
longer therefore empties the lanes of the slots behind it: a Coda slot costs
about its duration in empty slots, and so does every stalled slot of S4.
Read `slots.nonempty` and `lanes.lost_correct` with that in mind; they are
the suite's throughput figures under faults.

## Limits, and what this node does not report

- Signatures are a size model (above); no signature counts.
- The ledger is the emitted `BlockEntry` stream: in slot order and always
  with its payloads. There is no header-only record, so no `payloadless`
  figures and no `header_recovery_ms`; `recovery_ms` is payload-complete by
  construction. `commit_latency_ms` and `committed_on_time_all` give the
  consensus-only view.
- Catch-up is Chain Sync (path `chain-sync`, `recovery.backlog_paths`) or,
  past 3000 slots of lag, State Sync. A state-synced node has no blocks
  below its anchor: they count as `gaps` and `backlog_missing`.
- A restart recovers from the node's persisted stores; there is no boot
  guard. A late node starts with empty stores.
- Lifecycle: Opened (by the gate, on time or late, or for a materialized
  slot), Completed (also without an Opened, for a slot that halted in the
  decline book: `declined`), CapAgreed (closes slots), ExecAgreed. The node
  reports no entry into Coda and no deciding view: `coda_views` is read from
  the wire, and there is no `max_fallback` (nor a count of Coda instances
  against B).
- The node emits no evidence records: an equivocation is visible in
  `equivocation` (from the faulty proposer's own router) only.
- The selective proposer of `coda-mute-leader` is a network rule on DA
  messages (signed headers, chunks); Chain Sync's proposal responses are not
  held back, they follow a commit.
- `withhold_before_deadline` is 0 as in the node's default and its scripts,
  not just below the seal lead; `EVAL_WITHHOLD_MS` sets it.
- The repeater interval is the node's 2Δ unless `EVAL_REPEATER_MS` is set,
  and its back-off limit twice that unless `EVAL_REPEATER_BACKOFF_MS` is;
  there is no certificate retention to set.

## What the suite needs from the node (keep these working)

- `tests/scenarios/harness.rs`: `SimNode` (`new`, `with_clock_offset`,
  `tap_outputs`, `start_down`, `crash`, `restart`, `blocks`, `commits`,
  `traffic`, `own_votes`, the counters), `factory`, `wan_config`,
  `scheme_from_env`, `start_swarm`, `crash_at`, `geo`, `sim_wire_size`,
  `priority_class`, `assert_commits_agree`, the faulty validators (`mute`,
  `silent_proposers`, `lane_slots`, `da_scope`);
  `tests/scenarios/equivocator.rs`.
- `Node::new`, `map_router`, `epoch_handle`; `NodeOutput::{Block,
  Observed}`; `LedgerRecord` (`entry`, `path`, `proposers`);
  `router::{Router, NodeRouter, Effect, Routed, Sink, Observation}`.
- `Config` (`node`, with `node.proposal.source` and `max_payload_bytes` for
  the fixed proposal size, `pq.repeater_interval_ms`,
  `pq.repeater_backoff_limit_ms`, `pq.concurrency`, `pq.lead_ms`,
  `pq.clock_skew_ms`, `repeater()`, `cadence()`).
- `adapter.rs` is the file that knows the node: how lifecycle events and
  commit paths read (`life_of`, `path_name`), the signature size model, the
  DA scheme, node knobs (`tune`).
