# Quantum Cadence node: baseline measurements

> These figures predate the rewrite of Cadence, Coda and the Conductor on 2026-12-21 and have not been measured again since. A run of the current code need not reproduce them.

Reference figures for the Quantum Cadence node (`monad-pq-*`) from the evaluation suite
(`monad-pq-node/tests/eval/`, see its `README.md` for every parameter and metric, and
`docs/pq-simulation-guide.md` for how to run it). They serve two purposes: a benchmark of the
node as it is, and a regression reference, since a record is deterministic and a run with the
same parameters must reproduce it field for field (apart from wall time, memory and the engine
field). Re-measure and update this file when a change moves a figure.

All runs: the global WAN (`EVAL_NETWORK=global`: ten public-internet regions, stake heavy in
Europe and North America, Δ = 200 ms, τ = 100 ms, 1 Gbit/s uplink per validator), 5 lanes,
seed 1 unless stated, the node's default configuration (repeater interval 2Δ, back-off limit
4Δ). Times are virtual time.

## What the figures include, and what they leave out

Read every traffic figure with this section in mind.

**Data availability.** The node runs the real `monad-mcp-da` v2 stack, and every message it sends
is on the simulated wire and in the byte meters: the first-hop chunks and their relays
(`da-chunk`), the signed header of each proposal (`da-signed-header`, one per lane and slot,
relayed like the chunks), pulls (`da-pull`), and Chain Sync's proposal requests and responses
during catch-up.

- With `PQ_SIM_SCHEME=d33` (the default; all n = 32 runs and the n = 190 steady state below) the
  chunks carry the encoded data: a chunk is 1 440 bytes on the wire, a signed header 2 786 bytes.
- With `PQ_SIM_SCHEME=d33_hollow` (the n = 190 stall and cut-off runs below, to bound memory)
  headers and chunks are sent without the data. The uplink queues charge the sizes of the real
  ones, so timing is that of `d33`, but **the byte meters count what was sent and read low for
  `da-chunk` and `da-signed-header`** (98 and 2 562 bytes per message instead of 1 440 and
  2 786). Mbit/s figures of those runs under-count the DA share.
- **Proposals are small.** Without `EVAL_PAYLOAD_BYTES` a lane's payload is at most 4 KiB
  (log-uniform), and a part of the lanes is empty (82 % occupied at n = 32 and 62 % at n = 190 in the
  steady-state runs below). The DA volume of these runs is therefore far below that of full blocks; the
  figures are a baseline of the consensus and control traffic, not of block throughput. The
  suite's README gives the DA rate per KB of proposal for sizing.

**Signatures.** Nothing is signed or verified with a post-quantum scheme in this stack; the
figures model sizes only, and only where stated:

| signature | in the figures |
|---|---|
| DA proposal signature (leanSig), one per lane and slot, in the signed header | size included: 2 464 bytes in every signed header, under `d33` and, for the uplink, under `d33_hollow` |
| Vote and PathVote: one signature per validator and slot over the whole vote vector (all lanes), not one per lane | 12-byte stub by default; with `EVAL_SIG=ml-dsa-44-sized` charged as 2 420 bytes (uplink and byte meters). Rows marked "ML-DSA-sized" |
| Finalized, Coda messages, Chain Sync votes (`chain-vote`), State Sync votes (`state-vote`) | none: these messages are unsigned in this stack (the transport authenticates the sender), so no signature bytes are counted for them |
| transport authentication, packet headers, fragmentation | not modelled. An ML-DSA-sized vote would not fit one datagram; neither the extra packets nor the loss of a vote with one fragment are modelled |

No CPU time is charged for signing, verifying or erasure coding, and there is no count of
signature operations.

## Steady state (S1)

`d33`, ML-DSA-sized votes, no faults. Latency is emission of the block after the slot deadline,
over all (node, slot) pairs.

| n | slots | on time | fast path | latency p50 / p99 / max ms | Mbit/s per node | peak memory |
|---|---|---|---|---|---|---|
| 32 | 300 | 100 % | 100 % | 4.0 / 107.6 / 109.5 | 17.9 | 0.7 GB |
| 190 | 60 | 100 % | 100 % | 14.4 / 115.6 / 117.8 | 83.6 | 13.7 GB |

The rate is a mean over the whole run with its start-up and tail, so the steady rate is higher.
Bytes sent by kind:

| kind | n = 32: bytes | messages | n = 190: bytes | messages | bytes per message |
|---|---|---|---|---|---|
| `vote` | 35.4 % | 16.3 % | 45.6 % | 19.6 % | 2 541 to 2 564 |
| `path-vote` | 35.5 % | 16.2 % | 45.5 % | 19.4 % | 2 551 to 2 574 |
| `da-chunk` | 20.5 % | 16.8 % | 3.8 % | 2.9 % | 1 440 |
| `da-signed-header` | 5.0 % | 2.1 % | 0.9 % | 0.4 % | 2 786 |
| `finalized` | 2.0 % | 16.2 % | 2.1 % | 19.2 % | 121 to 144 |
| `state-vote` | 1.0 % | 16.2 % | 1.3 % | 19.2 % | 75 |
| `chain-vote` | 0.5 % | 16.2 % | 0.7 % | 19.2 % | 39 |

With post-quantum-sized signatures and small proposals the two signed vote messages are 71 % of
the bytes at n = 32 and 91 % at n = 190. With stub signatures the same runs are dominated by the
DA (n = 32, stall run below: `da-chunk` 56 %, `da-signed-header` 14 %, `vote` 9 %).

## Global stall (S4)

The network splits into two halves, neither with a quorum, for K slots (K·τ of virtual time)
from slot 50, then heals. No slot can commit during the stall. `recovery`: from the heal until
every correct node emitted every slot due by the heal; `first on time`: from the heal until the
first slot due after it is emitted on time everywhere.

| n | K | votes | DA | recovery ms | first on time ms | stall: Mbit/s, msgs/s per node | empty slots after heal | peak memory |
|---|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | `d33` | 2 054.7 | 2 688.0 | 0.67, 2 057 | 189 | 1.0 GB |
| 32 | 300, heal +50 ms | stub | `d33` | 1 143.7 | 1 738.5 | 0.67, 2 059 | 184 | 1.0 GB |
| 32 | 300 | ML-DSA-sized | `d33` | 2 188.7 | 2 487.5 | 37.4, 2 057 | 22 | 1.0 GB |
| 32 | 2 000 | stub | `d33` | 3 617.7 | 4 188.3 | 0.62, 2 074 | 281 | 1.6 GB |
| 32 | 10 000 | stub | `d33` | 16 143.9 | 17 088.1 | 0.61, 2 076 | 218 | 3.9 GB |
| 190 | 300 | stub | `d33_hollow` | 1 967.3 | 2 593.0 | 3.37, 12 023 | 68 | 8.7 GB |
| 190 | 300 | ML-DSA-sized | `d33_hollow` | 18 903.1 | none within 90 s | 227.4, 12 013 | all | 37.1 GB, growing |

- During the stall the traffic is the repeater's: 91 % of the messages are votes. Its rate per
  node grows with n (a vote goes to every peer) and, in bytes, with the signature size: a factor
  of 56 at n = 32 and 67 at n = 190 between stub and ML-DSA-sized votes.
- Empty slots after the heal are slots whose proposers did not seal a proposal: a proposer seals
  only once the cap of the slots before is agreed, and after a stall that takes until the backlog
  is decided.
- A heal on the slot grid and one 50 ms off it differ by a factor of 1.8 in recovery time; run
  both before comparing two versions.
- **At n = 190 with ML-DSA-sized votes the network does not return to normal operation after a
  30 s stall.** The backlog of 350 slots is emitted 18.9 s after the heal, but in the 90 s after
  the heal (`EVAL_POST_SLOTS=900`) only the 350 slots that follow are finalized, every one of
  them empty and none on time; 550 slots are still open at the end. From the heal on the
  validators send 1.03 Gbit/s each on average, against an uplink of 1 Gbit/s, and the
  simulator's memory grows throughout (37 GB at the end), which is how an overloaded uplink
  shows in the model. The same run with stub votes is back on time after 2.6 s, and at n = 32
  ML-DSA-sized votes recover as fast as stub votes. The cause is the repeater: the repeats of
  a full window of 120 open slots are 5.8 Mbit/s per peer with votes of this size, 1.1 Gbit/s
  at n = 190, so once the backlog of the stall has filled the window the uplink never drains
  (F-repeat-overload in `docs/pq-node-api/findings.md`). It reproduces at n = 4 on a 16 Mbit/s
  uplink in about a second (`EVAL_N=4 EVAL_UPLINK_MBPS=16`, and the scenario test
  `a_long_stall_with_large_votes_recovers_on_a_narrow_uplink`). One seed at n = 190.

## Minority cut-off (S5)

A third of the validators (f of them, by region) is cut off for K slots while the rest keep
finalizing, then reconnects and catches up: by Chain Sync up to a lag of 3 000 slots, by State
Sync beyond.

| n | K | votes | DA | recovery ms | catch-up | bytes sent per node, heal to caught up | peak memory |
|---|---|---|---|---|---|---|---|
| 32 | 300 | stub | `d33` | 6 363.0 | Chain Sync | 29.5 MB | 1.0 GB |
| 32 | 300, heal +50 ms | stub | `d33` | 4 842.6 | Chain Sync | 28.1 MB | 1.0 GB |
| 32 | 300 | ML-DSA-sized | `d33` | 5 658.5 | Chain Sync | 40.9 MB | 1.0 GB |
| 32 | 1 000 | stub | `d33` | 20 077.0 | Chain Sync | | 1.4 GB |
| 32 | 2 000 | stub | `d33` | 53 787.6 (seed 2), 67 193.0 (seed 1) | Chain Sync | | 2.0 to 2.8 GB |
| 32 | 2 500 | stub | `d33` | 40 351.5 | Chain Sync | | 2.2 GB |
| 32 | 4 000 | stub | `d33` | not applicable | State Sync: the cut-off nodes skip about 4 006 slots and are on time 905 ms after the heal | | 2.2 GB |
| 190 | 300 | stub | `d33_hollow` | 7 054.8 | Chain Sync | 132.9 MB | 5.9 GB |
| 190 | 300 | ML-DSA-sized | `d33_hollow` | 4 874.3 | Chain Sync | 179.7 MB | 5.9 GB |

- No run below the State Sync threshold left a gap or a missing slot at any node.
- Catch-up time is not monotonic in K and depends on the seed: at K = 2 000 one cut-off node
  needs 54 to 67 s, more than at K = 2 500. With `EVAL_POST_SLOTS=600` seeds 1 and 3 at
  K = 2 000 end before that node is done and read as not recovered; with 2 000 slots after the
  heal seed 1 recovers. The cause of the slow node was not traced.
- During catch-up the bytes are Chain Sync's proposal responses (65 % of all bytes of the
  n = 190 run with stub votes).
- The majority's traffic during the cut-off is 3.6 Mbit/s per node at n = 32 and 5.9 at n = 190
  with stub votes, 23.3 and 128.6 with ML-DSA-sized votes (means over all validators).

## Limits of these figures

- One seed per row unless stated. n = 32 has one vote of slack under f faults and its fault
  results depend on the seed and on placement.
- No Byzantine behaviour, no loss; S3 and S6 to S9 of the suite cover those and are not part of
  this baseline.
- The scope of the traffic figures is the section "What the figures include" above: small
  proposals, DA bytes low under `d33_hollow`, vote signatures post-quantum-sized only in the
  marked rows, no signature on the other consensus messages, no CPU cost.

## Reproducing

Build the test binary once (`cargo test --release -p monad-pq-node --test eval --no-run`) and
run it under a memory cap. Common to all runs: `EVAL_NETWORK=global EVAL_SEEDS=1
EVAL_CATCHUP_STEP_MS=20`, a directory in `EVAL_OUT`, and the test filter with `--exact
--nocapture --test-threads 1`.

| rows | test | parameters |
|---|---|---|
| S1 | `scenarios::s1_steady` | `EVAL_SIG=ml-dsa-44-sized`, and `EVAL_N=32 EVAL_SLOTS=300` or `EVAL_N=190 EVAL_SLOTS=60 MCP_SIM_THREADS=16` |
| S4, n = 32 | `scenarios::s4_stall` | `EVAL_N=32 EVAL_STALL_K=<K> EVAL_POST_SLOTS=600` |
| S5, n = 32 | `scenarios::s5_minority` | `EVAL_N=32 EVAL_STALL_K=<K> EVAL_POST_SLOTS=600` (2 000 for the seed 1 row at K = 2 000) |
| S4 and S5, n = 190 | as above | `EVAL_N=190 EVAL_STALL_K=300 EVAL_POST_SLOTS=300 MCP_SIM_THREADS=16 PQ_SIM_SCHEME=d33_hollow` (`EVAL_POST_SLOTS=900` for S4 with ML-DSA-sized votes) |
| ML-DSA-sized | | add `EVAL_SIG=ml-dsa-44-sized` |
| heal +50 ms | | add `EVAL_HEAL_OFFSET_MS=50` |

The n = 190 runs take 4 to 12 minutes of wall time each on 16 cores; the S4 run
with ML-DSA-sized votes takes 20 minutes and 37 GB. Stall figures per node
are read from the records' `phases` (bytes and messages sent between `fault` and `heal`, divided
by the duration and n), the byte mix from `traffic.by_kind`.
