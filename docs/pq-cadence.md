# Quantum Cadence client: design

Status: implemented; ported to the current framework (`monad-mcp-cadence`, `monad-mcp-common`, `CadenceConductor`, DA through `SlotConsensus` `LocalIn`/`LocalOut`) on 2026-12-04, and rebased onto mcp-dev f83847727 (`EpochHandle` from `monad-mcp-epoch` with an `Election` instead of a proposer schedule, `monad-mcp-ledger`, `monad-mcp-proposing`) as 849dc59f3 on 2026-12-08.
Spec: the Quantum Cadence paper (`quantum-cadence.tex` in the `quantum-cadence` paper repository; `paper:` references below are paths in it), revision of 2026-12-01 (for Alg. 1, Alg. 2 and §3–§7 identical to the arXiv submission of 2026-10-23; App. B is marked not ready). Alg. 1 = Quantum Chorus (`algorithms/quantum-chorus.tex`), Alg. 2 = Coda (`algorithms/coda.tex`), count rule = `app:coda:count` (`appendix/b-coda-proofs.tex:574`). The code-vs-paper deviations are section 16.
Constraint: no `monad-mcp-*` crate, script or config is modified. Everything new lives in `monad-pq-*`.

Citations are repo-root paths, with a function or type name where a line number would drift; `path:line` only where re-checked on 2026-12-04 (line numbers in classic crates were not re-checked after the rebase; the names are). `paper:` marks the paper.

---

## 1. Summary of verdicts

| Q | Verdict |
|---|---|
| Q1 runtime | `QuantumChorus` implements `monad_mcp_cadence::stub::SlotConsensus` and runs in the **unchanged** `CadenceRuntime<QuantumChorus, CadenceConductor<NopAcs<SlotDeadline>>>`. `Message = PqSlotMessage { slot, message: PqMessage }`. DA is the slot's local component: `LocalIn = ChorusDAEvent`, `LocalOut = PqLocalOut { DA(PqDACommand), Event(PqEvent) }`. The slot emits `SlotOutput::Finalize(PqHalt)` **at halt** (paper §6: completion at halting). The ledger-visible finalization goes out earlier, at finalize time, as `SlotOutput::Local(PqLocalOut::Event(PqEvent::Final{..}))`; `CommitOptimistic` is unused, because the runtime drops its data (`OptimisticCommitData = Infallible`). No runtime duplication. |
| Q2 DA | `monad-pq-da` is a re-duplicate of the current `monad-mcp-da` (d33 encoding, Merkle, Reed-Solomon, wire format and `ChorusDAEvent` identical) plus the PQ delta (section 4.5). Commands are `PqDACommand`: the `ChorusDACommand` variants addressed by proposal index and `NodeId`, plus `PullRoot`. Upstream DA pulls only the pinned (first-seen) pid before commit, forwards owned chunks only once, and treats `PullHeader` as one-shot. So a fast or fallback entry for a rival root may never resolve, and Coda input stalls (section 4.3, B1). The paper's "chunks attached to f+1 positive votes" becomes "f+1 positive votes, and DA reports `Decoded(pid)` / `DecodingFailed(pid)`", backed by `PullRoot` to those voters. A bounded `decode_grace` (≤ Δ/2) covers the path vote. The proposer header signature stays DA's 65-byte stub even with ML-DSA-44 votes (section 4.3 item 3). |
| Q3 RPC | Reuse `monad-mcp-rpc` **unchanged**. The pq `node.toml` is a strict superset of `monad_mcp_node::config::NodeConfig` (new keys only in a new `[quantum]` table). The pq node builds its epoch (validators and proposer election) with the same `NodeConfig::epoch_manager()` and speaks mcp-node's UDP frame format (`monad_mcp_node::transport::udp`). |
| Q4 node | Reuse `monad-mcp-node` unchanged as a library: `network::Network` (with its repeater), `EpochHandle` (one epoch, from `NodeConfig::epoch_manager`), mempool and random proposing, `ledger::LedgerSink`, the `Component`/`Sink`/`Link` traits, `config::NodeConfig` and `init_logging`. Write the pq parts: the router (`monad-pq-node/src/router.rs`), the sync and async nodes, the cadence, DA and finalization components, `clock.rs`, the ledger recorder, the evidence sink, the slot wire (section 5.2), a UDP transport copy with a source-address check, and client-tx forwarding (section 5.4). |
| Q5 explorer | Reuse `monad-mcp-explorer` **unchanged**. The pq node writes the same ledger through `LedgerSink` (`monad_mcp_ledger::LedgerWriter`), maps paths onto `FinalizationPath::{Fast, Fallback}` and puts an opaque proof in `proof.rlp`. |

---

## 2. Crate layout

```
monad-pq-chorus/          lib: Quantum Chorus slot consensus + Coda + PQ signature seam
  Cargo.toml              deps: monad-mcp-cadence (enable_stub), monad-mcp-common, alloy-rlp (derive),
                          bytes, ml-dsa (=0.1.1), tiny-keccak, tracing
                          dev: monad-mcp-cadence-sim, monad-sim, monad-sim-swarm, proptest, rand, rand_chacha
  src/lib.rs
  src/sig.rs              PqSignature, PqSigner, PqVerifier, StubPq, signing domains, Signed<B>
  src/sig/ml_dsa.rs       MlDsa44Signer / MlDsa44Verifier (section 6.2)
  src/quorum.rs           Quorum { n, f, weak, strong } from ValidatorData (equal stake enforced)
  src/types.rs            crate-local ProposalMap (any size; framework Lanes caps at 5), lane(j),
                          Entry, Metablock, PathEntry, CodaValue, CodaMetablock
  src/message.rs          PqSlotMessage { slot, message }, PqMessage + CodaMessage, hand-written RLP [tag, ..]
  src/rlp.rs              pre-encoded RLP spliced into a list
  src/coda/mod.rs         Coda<V>: the protocol state machine (Alg. 2), sans-IO
  src/coda/view.rs        OwnView / ReceivedView, per-view state
  src/coda/count.rs       count-rule evaluation (app:coda:count)
  src/coda/sim.rs         #[cfg(test)] deterministic Coda-only swarm
  src/da.rs               PqDACommand (consumed by monad-pq-da), re-exports ChorusDAEvent
  src/slot/mod.rs         QuantumChorus: impl SlotConsensus (Alg. 1), PqLocalOut, PqTimer
  src/slot/availability.rs  copy of monad-mcp-cadence slot/availability.rs (private there)
  src/slot/votes.rs       VoteTally: per-proposer positive/negative sets
  src/slot/second_round.rs  accepted entries, clean sets, adopt()
  src/slot/gadget.rs      Finalized tally, halting gadget
  src/slot/retransmit.rs  alive-message set + Retransmit timer
  src/slot/evidence.rs    Evidence + detectors
  src/slot/{tests,test_util}.rs  scripted single-instance tests (section 14.2)
  src/finalization.rs     PqEvent, PqHalt, PqPath, PqProof
  src/config.rs           QuantumConfig (per-slot), QuantumContext (shared), MIN_CODA_TIMEOUT_DELTAS
  tests/{fast,fallback,faults}.rs  swarm tests (section 14.3)
  tests/common/{mod,node,network,repeater,scripted_da,faulty}.rs  their harness

monad-pq-da/              lib: re-duplicate of the current monad-mcp-da (all modules), delta in section 4.5
  Cargo.toml              deps: as monad-mcp-da, plus monad-pq-chorus (for PqDACommand); default enable_stub
                          dev: monad-mcp-da (src/wire/upstream_compat.rs: byte-identical wire)

monad-pq-node/            lib + bin `monad-pq-node`
  Cargo.toml              deps: monad-pq-chorus, monad-pq-da, monad-mcp-cadence (enable_stub), monad-mcp-common,
                          monad-mcp-node (path, enable_stub), tokio, toml, serde, tracing, bytes, alloy-rlp, hex
                          dev: monad-mcp-rpc, monad-sim, monad-sim-swarm, rand, rapidhash, tempfile
  src/lib.rs              run_node(PqNodeConfig): PqAsyncNode + the pq UdpTransport + mcp-node's LedgerSink
  src/main.rs             monad-pq-node <node.toml>
  src/config.rs           PqNodeConfig { base: NodeConfig, quantum: QuantumSection }, two-pass parse
  src/router.rs           PqNodeRouter: the wiring of effects, QoS, typed self-loopback, ChainGate (section 3.4)
  src/node.rs             PqNode (sync stepper, every component in place)
  src/async_node.rs       PqAsyncNode (same router, components in tasks)
  src/clock.rs            the node clock (private upstream)
  src/component/cadence.rs  PqCadence = CadenceRuntime<QuantumChorus, CadenceConductor<NopAcs<SlotDeadline>>>
  src/component/da.rs     PqDA = monad_pq_da DARuntime + PqDAInput
  src/component/finalization.rs  the collector as a component
  src/component/spawn.rs  spawn a component in a task (needs the local Clock)
  src/finalization.rs     PqFinalizationCollector, PqFinalizedSlot
  src/ledger.rs           pq_new_block, log_finalized, PqRecorder (over mcp-node's LedgerSink)
  src/evidence.rs         EvidenceSink: <ledger.dir>/evidence/*.rlp
  src/wire.rs             Unfragmented (stub) / Fragmenting (ml-dsa-44) slot wire (section 6.4)
  src/transport.rs        UdpTransport: mcp-node's UDP transport plus a source-address check (D12)
  src/forward.rs          TxIngress: client-tx pooling or one-hop forwarding to a lane holder (section 5.4)
  examples/swarm.rs       in-process N-node swarm
  examples/latency.rs     e2e latency from the ledger (section 14.6)
  swarm.sh                local multi-process swarm
  e2e.sh                  pq node + monad-mcp-rpc + monad-mcp-explorer under tx load (section 14.5)
  scripts/                local-config.sh, e2e_load.py, summarize.py
  tests/{in_process,loopback,deploy_config}.rs
  tests/scenarios/{main,harness,tamper,loss,mute,partition,cap_jump,wan,equivocation,priority,ml_dsa,forwarding}.rs
  deploy/                 section 13
```

Reused unchanged, as Cargo deps or binaries: `monad-mcp-cadence` (runtime, slot manager, timers, `CadenceConductor`, `NopAcs`, proposer schedule, planner, ledger, stub env), `monad-mcp-common` (shared types, `Lanes`, QoS), `monad-mcp-node` (as a library), the `monad-mcp-rpc` binary + `mcp-tx`, the `monad-mcp-explorer` binary, `monad-mcp-cadence-sim` (dev-dep) and `monad-sim(-swarm)`.

Root `Cargo.toml` needs no edit. `members = ["monad-*"]` picks up the new dirs. `monad-mcp-cadence`, `monad-mcp-common` and `monad-mcp-da` have workspace entries. `monad-mcp-node` is taken by `path`, as `monad-mcp-rpc/Cargo.toml` does. `Cargo.lock` changes.

There is no `monad-pq-rpc`. `monad-pq-da` is required in v1 (section 4.5).

---

## 3. Q1: running inside the unchanged runtime

### 3.1 Evidence

- The trait is fully generic. `SlotConsensus` (`monad-mcp-cadence/src/slot/mod.rs`) puts only `Clone`/`Hash` bounds on its associated types, and `LocalIn`/`LocalOut` carry the slot's traffic with local components (here DA and the node). `DummySlotConsensus` (`monad-mcp-cadence/src/slot/dummy.rs`) and the sim crate instantiate the runtime from outside the crate.
- **Slot closing.** On `SlotOutput::Finalize(data)` the runtime (`monad-mcp-cadence/src/runtime.rs`, the `SlotOutput::Finalize` arm and `complete`) emits `CadenceOutput::Finalized(slot, data)`, then calls `conductor.handle_slot_finalization`, then emits `Lifecycle(Completed)` and closes the slot. A closed slot receives no further inputs (`SlotManager::slot_instance`). It is still polled until the cap passes it.
- **`Fault` does not tell the conductor** (`runtime.rs`, the `SlotOutput::Fault` arm): it completes and closes the slot but never reaches `handle_slot_finalization`, so it would stall the cap. Never use it.
- **`CommitOptimistic(data)`** becomes `CadenceOutput::CommitOptimistic(slot)`; the data is dropped (`runtime.rs`, the `SlotOutput::CommitOptimistic` arm). Hence `OptimisticCommitData = Infallible` and the slot's events travel as `Local(PqLocalOut::Event(..))`.
- **Messages for slots without an instance are dropped**: not yet open, closed, or below the cap (`CadenceRuntime::handle_message`, `SlotManager::slot_instance`). Local inputs (DA events) are dropped the same way (`Runtime::handle_input`). There is no buffer.
- **The conductor advances only on `Finalize`.** `CompletionTracker` advances the cap through the contiguous completed prefix (`monad-mcp-cadence/src/conductor/cadence.rs`, `advance_on_completion`). The next window opens when `cap > sync_boundary_slot(prev window)` (`conductor/deadline_agreement.rs`, `try_propose`). With `NopAcs` the decision is immediate (`conductor/acs/nop.rs`) and the deadline is the natural schedule. A slot that never completes stalls window opening. The only rescue is a peer `CapAdvance` at least `lag_threshold` ahead.
- **Timers.** `ScheduleTimer` is relative to the runtime clock when the output is drained (`runtime.rs`, the `SlotOutput::ScheduleTimer` arm). Despite the "last one wins" doc on `SlotOutput::ScheduleTimer`, `Timers::schedule` never dedupes (`monad-mcp-cadence/src/timers.rs`), and timers are never cancelled on close (a wake for a slot without an instance is dropped).

### 3.2 Mechanism (chosen)

`Message = PqSlotMessage { slot, message: PqMessage }`, on the wire `[1, [slot, msg]]` (`CadenceMessage::Slot`, then `PqSlotMessage`'s RLP). The pq slot emits these outputs:

| Paper event | Slot output | Consumer |
|---|---|---|
| speculative finalize (`ln:qv:speculate`) | `Local(PqLocalOut::Event(PqEvent::Speculative { metablock }))` | node: log only (no execution yet) |
| finalize (`ln:qv:fastdecide`, `ln:qv:fallbackdecide`, `ln:qv:echo`, `ln:qv:halt`) | `Local(PqLocalOut::DA(PinFinal{j,pid}))` ×K, `Local(PqLocalOut::DA(AddDecodedHolders{..}))`, then `Local(PqLocalOut::Event(PqEvent::Final { metablock, path, at_view, path_votes }))` | node: ledger join, mempool settle, the proposing chaining gate, the `finalized` log line |
| evidence detected | `Local(PqLocalOut::Event(PqEvent::Evidence(Evidence)))` | node: evidence sink + `warn!` |
| halt (`ln:qv:halt`) | `Finalize(PqHalt { metablock, path })` | runtime: conductor completion, slot close. Node: `halted` log line. `Finalized(x)` is already in the network repeater since its first send (section 7) |

Every DA command is `Local(PqLocalOut::DA(..))`, and every DA event comes in as `LocalIn = ChorusDAEvent` through `handle_input` (`monad-pq-node/src/component/cadence.rs`, `monad-pq-node/src/router.rs`).

**Why halt-time `Finalize` is right.**
1. Paper §6 (`paper:sections/6-conductor.tex`, "Completion at halting") defines completion at halt, and the halting lemma (`lem:qv:eventualhalting`) guarantees it in every slot all correct validators participate in.
2. The slot must keep running Coda and the gadget after finalizing (`paper:sections/4-quantum-chorus.tex:93,184`). `close` stops input delivery, so `Finalize` cannot come earlier.
3. The halt-time cost is about one extra quorum hop of cap latency. It does not affect the ledger (which keys on `PqEvent::Final`) or proposal sealing (section 3.4).

**Alternative rejected:** duplicate `monad-mcp-cadence/src/runtime.rs` + `slot_manager.rs` (about 400 lines) to add a post-finalize phase and a pre-open Finalized relay. It costs a fork of the runtime that tracks upstream, and the only gain is the §6 relay, which §3.3 shows is not needed under the fixed `NopAcs` schedule.

### 3.3 Messages for unopened and closed slots

- **Unopened.** Dropped by the runtime. This matches the paper's rule that "a validator keeps no message of the slot that arrives before it starts participating" (`paper:4-quantum-chorus.tex:27`).
- **The §6 Finalized relay for the current and next window, and the paper's cumulative `FinalizedUpTo` catch-up (`paper:sections/6-conductor.tex:33`), are not implemented.** The network repeater plus `CapAdvance` stand in for both. Under `NopAcs` every validator opens a window at the same natural deadlines, as soon as its own cap passes the sync boundary. Finalized messages stay alive in the network repeater until `cap - certificate_retention` (section 7). A validator that opens the slot late therefore still receives them. A validator more than `lag_threshold` behind jumps via `CapAdvance`. Deviations D5, D13.
- **Closed (halted).** Dropped. The paper agrees: "a validator that has halted handles no more messages of the slot" (`paper:4-quantum-chorus.tex:184`).

### 3.4 Ledger latency, cap and window

- **Ledger.** Written at `PqEvent::Final` + DA `Resolved`. Halt is not on the ledger path.
- **Cap.** Advances at halt, about finalize + one quorum hop (mcp_test: about 90 ms).
  - Window opening needs `(slots_per_window - sync_boundary_slots + 1) · slot_interval` ≥ halt latency + Δ + propose lead. mcp_test has `slots_per_window=100, sync_boundary_slots=80`, so 21 · 100 ms = 2.1 s ≥ about 0.4 s on the fast path and about 0.9 s on Coda view 1. OK.
  - In-flight slots are bounded by about `2·slots_per_window - sync_boundary_slots` = 120 (from `monad-mcp-cadence/src/conductor/cadence.rs`, `conductor/deadline_agreement.rs`).
- **Chaining gate.** `FixedLeadPlanner` seals slot r only when `r < chained_cap + observation_cutoff` (`monad-mcp-proposing/src/planner/fixed_lead.rs`, `chained`; `OBSERVATION_CUTOFF = 5` in `monad-mcp-node/src/config.rs`).
  - Timings below use the worst-case one-way h_max = 120 ms. With the quorum-latency figure h_q = 90 ms (section 8.2), finalize is D+150 and halt D+240.
  - If fed the conductor cap, slot r would need slot r−5 to have *halted* by `D_r − 150 ms`: D_{r−5} + 210 ms (fast finalize) + 120 ms (halt) = `D_r − 170 ms`. A 20 ms margin is too thin.
  - Instead, the router's `ChainGate` (`monad-pq-node/src/router.rs`) feeds `ProposingInput::Lifecycle(SlotLifecycle::CapAdvance { cap })` with `cap = max(local_final_prefix, conductor_cap)` (M1).
    - `local_final_prefix` is the contiguous prefix of `PqEvent::Final` slots.
    - `conductor_cap` comes from the conductor's `SlotLifecycle::CapAdvance` (`ChainGate::on_conductor_cap`), which covers slots skipped by a `CapAdvance` jump that never finalize locally.
    - The value only grows.
  - The margin becomes `D_r − 150 − (D_{r−5} + 210)` = 140 ms. This is node-local policy (the planner holds no consensus state, `FixedLeadPlanner::handle_cap_advance`). Deviation D15.
- **No fallback cascade after a Coda slot** (M2). Slot r on Coda view 1 finalizes at about D_r + 480 ms, so the gate blocks sealing of slots r+5 and r+6 until then. Those seals fall 20–120 ms before their deadlines.
  - Set `withhold_before_deadline = L − 10` (140 ms on mcp_test). The late seal is then withheld rather than disseminated to only part of the validator set (`monad-mcp-proposing/src/planner/fixed_lead.rs`, `min_lead`, `drop_late`).
  - Every validator then votes ⊥ for that lane, and the slot still takes the fast path (fast ⊥).
  - With `withhold = 100`, a seal at D−120 would be disseminated late. It could split, and each Coda slot could cause the next one.
- **Never emit `Finalize` twice.** The runtime does not dedupe; the conductor warns "rejecting duplicate slot completion" (`CompletionTracker::advance_on_completion`). Guard with `halted: bool`.

---

## 4. Q2: DA (duplicated as monad-pq-da)

### 4.1 Facts

- **`DARuntime` resolves each slot's validators and proposers from the `EpochHandle`** (`monad-mcp-da/src/runtime.rs`). It emits `ChorusDAEvent` as `DAOutput::Consensus(slot, event)` and takes `ChorusDACommand` in `handle_command`. The pq node's `PqDA` (`monad-pq-node/src/component/da.rs`) wraps `monad_pq_da`'s copy, which takes `PqDACommand` instead. The router hands `DAOutput::Consensus` to the cadence as `LocalIn` and the slot's `PqLocalOut::DA` to DA.
- **Events** (`ProposalDAEvent`, `monad-mcp-cadence/src/slot/chorus.rs`):
  - `HeaderSeen(SignedProposalHeader)` fires once per pid. Upstream records at most the first two distinct pids of a proposer; `monad-pq-da` also records a later one whose root is vouched (section 4.5).
  - `ProposerObligationFulfilled(pid)` fires once the self-owned chunks sent by the author have arrived proof-verified, after the packet-loss trim (`monad-pq-da/src/instance_rc/obligation_tracker.rs`).
  - `Decoded(pid)` means decode, then re-encode, then root equality. `DecodingFailed(pid)` is the canonical-encoding failure.
- **No timestamps.** Consensus snapshots at D itself.
- **Forwarding.** Every owner re-broadcasts each proof-verified owned chunk to all validators except itself and the author, once, gated by `ReleaseChunks` (`monad-pq-da/src/egress.rs`). Recovery is pull-based: the pinned root's first pull at D+Δ (`pull_delay`), then every 2Δ (`pull_interval`, `monad-pq-da/src/runtime.rs`). Chorus releases at D (`monad-mcp-cadence/src/slot/fast.rs`).
- **Decodability.** d33 (`monad-pq-da/src/encoding_scheme/d33/mod.rs`, the only scheme the pq node accepts) is Reed-Solomon at 3.0 × the loss-scaled (11/10) source count, with chunks assigned by stake. So any stake > W/3 holds more than 1.1 × the source chunks and still decodes after the packet-loss trim. That is the paper's "any f+1 symbols suffice" under equal stake.
- **Header signature.** The stub 65-byte recoverable checksum (`monad-pq-da/src/spec.rs`, `SIGNATURE_LEN`; `monad-pq-da/src/header.rs`; `ProposalSignature` in `monad-mcp-common/src/stub.rs`, written to the field as its RLP, zero padded). Since the rebase onto mcp-dev it is upstream's stub (`[signer, checksum]` with a rapidhash checksum): the header bytes in stub mode differ from the pre-rebase prototype's at the same length, so message sizes and traffic are unchanged. ML-DSA-mode wire bytes are unchanged, pinned by `ml_dsa_vote_encoding_is_pinned` (`monad-pq-chorus/src/message.rs`).

### 4.2 Mapping of Alg. 1 needs

| Alg. 1 need | DA realization | Where in QuantumChorus |
|---|---|---|
| `ln:qv:chunk`: valid chunk of j before D sets `chunk_i[j]` | the first `ProposerObligationFulfilled(pid)` (or `Decoded(pid)`) for j with a seen header, received **before** `handle_deadline`. Same rule as `ProposalAvailability::fetch_proposal` (`monad-pq-chorus/src/slot/availability.rs`). Four edge cases: (1) `fetch_proposal` returns `None` while the header is unseen, even after `Decoded(pid)`. Every chunk packet carries the header, so `HeaderSeen` precedes in practice. (2) With `owed = 0` (nothing assigned to this node), the obligation fires on the first header (`instance_rc/obligation_tracker.rs`). (3) DA drops chunks for slots not yet opened (`DARuntime::ingest`, `SlotOutOfRange`). Whole windows open ahead of their deadlines, so this only affects a node that opens late. (4) A root decoded via a `PullRoot` pull before D also sets `chunk[j]` and can earn this node's positive vote. That needs an equivocating proposer (a correct one has a single root, which forwarding delivers); the pulled chunk carries the proposer-signed header, so the vote still names a root its proposer signed | `handle_input` → `self.da[j].ingest(..)`. While `!deadline_passed`, `chunk[j] = da[j].fetch_proposal()`. Vacant j: fixed ⊥ (section 10.1) |
| `ln:qv:allornothing`: vote carries chunks for positive entries | **not required** (D1). Votes are accepted on signature + completeness + one per sender. The voter's chunks travel by DA forwarding, released at vote time | `on_vote` |
| "decode from the f+1 chunks attached and re-encode" (`ln:qv:decode`, `ln:qv:adoptcheck`, `ln:qv:speccheck`, `ln:qv:fastcheck`) | `checked(j, r)`: `Some(r)` if `da[j].is_decoded(r)`, `Some(Bot)` if `DecodingFailed(r)`, `None` (wait) otherwise. The result is chunk-set independent, as the paper notes (`paper:4-quantum-chorus.tex:93`) | `slot::availability::ProposalAvailability::{is_decoded,is_resolved}` |
| "fast entry ⟨fast, r⟩ accepted once f+1 positive ⟨j,r⟩ with chunks" (`ln:qv:accept`) | `pos[j][r].len() ≥ weak` **and** `da[j].is_resolved(r)` | `second_round::try_accept` |
| proposal retrieval for the ledger after finalize | `PinFinal{j, Some(pid)}` per root, `PinFinal{j, None}` per ⊥, then `DAOutput::Resolved { scope: ProposalScope { slot, lane }, pid, message: Resolved }` (the proposal bytes, or why there are none). `AddDecodedHolders{j, pid, node_ids}` with the senders of ⟨fallback, pid⟩ entries, who decoded by construction (`ln:qv:decode`) | `finalize()`. The node joins `Resolved` in `PqFinalizationCollector` |
| release of chunks of non-finalized roots | `PinFinal` drops other roots (`ProposerRaptorcast::pin_final`, `monad-pq-da/src/proposer_rc/mod.rs`); slot GC on `CapAdvance` + `completed_slot_retention` | automatic |
| header for an unknown voted pid | `PullHeader{j, missing: [(pid, voters)]}` once `pos[j][pid].len() ≥ weak` and no `HeaderSeen(pid)`. It is **re-emitted on every `Retransmit` tick** until `HeaderSeen(pid)` (upstream emits it once) | `on_vote` → `request_root` / `pull_header`, `on_retransmit` |
| data of any root with ≥ weak positive voters (needed by `ln:qv:decode`, `ln:qv:accept`, `ln:qv:adoptcheck`, `ln:qv:fastcheck`) | **new** `PqDACommand::PullRoot{j, pid, voters}`, emitted once `pos[j][pid].len() ≥ weak` (non-vacant j), re-emitted with the grown voter set as votes arrive and on every retransmission tick until resolved. monad-pq-da tracks a rival pid and pulls it from those voters at once, then every 2Δ until `Decoded`/`DecodingFailed`, `PinFinal` or slot GC; the pinned pid ignores it (section 4.5) | `on_vote` → `request_root`, `on_retransmit` |
| equivocating proposer | two `HeaderSeen` with distinct pids for one j → `EquivCert`, assembled consumer-side (`ProposalAvailability::ingest`) | `handle_input` → `Evidence::EquivocatingHeaders` |

### 4.3 Gaps and how they are handled

1. **No per-sender chunk event.** The paper's all-or-nothing acceptance (`ln:qv:allornothing`) cannot be checked. The relaxation is sound:
   - **Agreement** uses the chunks only through the check result, and that is chunk-set independent.
   - **Liveness of acceptance.** A correct sender of ⟨fast, r⟩ saw `strong` positive votes, so at least `weak` correct holders release and forward their owned chunks. DA decodes within Δ after GST, or via pull.
   - **The one new failure mode.** At `ln:qv:decode` (the path vote), the paper always holds the chunks. Here, f Byzantine voters may vote positive without forwarding. A correct validator then waits for `Decoded/DecodingFailed(r)` up to `decode_grace` (≤ Δ/2) past D+Δ and falls back to ⟨fallback, ⊥⟩.
   - **Fallback entries are unconstrained in clean sets**, so agreement is unaffected. Proposal inclusion is unaffected: a correct proposer yields fast entries. Deviation D1.
2. **Coda-input stall with upstream DA (B1, the reason for duplicating DA).** Three upstream properties combine (`monad-mcp-da/src/proposer_rc/mod.rs`, `tracks`, `poll_chunk_requests`):
   - A proposer index tracks at most its first two headers before commit, and only pids with a recorded header.
   - Pulls run only for `pin.pid()`: the *first-seen* pid while `Open`.
   - Owned chunks are forwarded once, and `PullHeader` is one-shot.

   Now take an equivocating proposer with roots r1 and r2. A correct node N first sees r1, or N is partitioned over [D, D+Δ] and misses the forwards. Then N never pulls r2. If ≥ weak correct validators send ⟨fast, r2⟩ or ⟨fallback, r2⟩, N cannot accept the fast entries, because acceptance needs `resolved(r2)`. N may then never hold a clean set and never inputs to Coda. Coda termination needs every correct validator to input. The halting gadget helps only if some correct validator halts, and with Coda stuck none may.

   `monad-pq-da` fixes this with `PullRoot` (any root with ≥ weak positive voters is tracked and pulled from them until resolved) plus `PullHeader` retries. At most ⌊n/weak⌋ ≤ 3 roots per index can have ≥ weak voters, because each validator votes one root per index. That bounds the extra tracking (`MAX_VOUCHED_ROOTS = 3`).
3. **The PQ proposer-header signature cannot be plugged in yet.** `SIGNATURE_LEN = 65` and the v1 layout are fixed (`monad-pq-da/src/spec.rs`; `monad-pq-da/src/wire/v1.rs`). DA headers are signed over `version | scheme header` without a domain prefix. This is unlike consensus signing bytes (`monad-mcp-cadence/src/spec.rs`).
   - **Still open after WP8.** With `signature = "ml-dsa-44"`, Vote and PathVote carry real ML-DSA-44 signatures, but the proposal (chunk) header keeps the 65-byte stub `ProposalSignature { signer, checksum }`, verified by `validate_header` in `monad-pq-da/src/header.rs` (signer = the proposer of the header's lane). Anyone can forge it, so `Evidence::EquivocatingHeaders` is not transferable proof (`monad-pq-node/src/evidence.rs`), and the paper's signed Chunk header (`paper:3-model.tex`) is not met.
   - **Why not in the DA wire.** `SignedProposalHeader`, `HeaderAuth` and `EquivCert` (`monad-mcp-cadence`) and `ProposalSignature` (`monad-mcp-common`) are framework types that pq-da and pq-chorus share unchanged. A 2420-byte signature also cannot fit a chunk packet: every chunk carries the signed header, and the signature alone exceeds the fixed 1440-byte segment (`SEGMENT_LEN`, `wire/v1.rs`).
   - **The planned fix** is a separate `PqMessage::HeaderSig { j, header, sig }` over the fragmenting wire. The proposer signs `domain ‖ signed_bytes(header)` with its `PqSigner` before the first hop. Receivers verify by `PqVerifier` and cache the signature by `(slot, pid)`. `header_auth` then accepts a header only once its PQ signature is cached, so DA must buffer early chunks. Peers that pull headers must also be served the signature. `EquivocatingHeaders` would carry both PQ signatures. Estimate: about 430 lines in 8 files, plus tests.
4. **n ≡ 0 (mod 3).** With equal stake, weak = f+1 = n/3 is not more than W/3. d33's "stake > W/3 decodes" (section 4.1) then does not guarantee decoding from weak correct holders. mcp_test (n=8) and n = 4 or 7 are fine. Config load documents this and `warn!`s for n ≡ 0 (mod 3). It does not reject: decoding then relies on a fast quorum (strong − f > W/3 holders).

### 4.4 When to release

Emit `ReleaseChunks` at the vote: at D, or at the early vote. This is the DA image of the paper's "attach C to the Vote", and it keeps Chorus's hiding behaviour. `QuantumConfig.release_chunks = Vote | Receipt` exists so the paper §7 evaluation variant (forward on arrival, emitted from the first `handle_input`) can be measured. The default is `Vote`.

### 4.5 `monad-pq-da`: the changes against `monad-mcp-da`

`monad-pq-da` is a re-duplicate of the current `monad-mcp-da`: every module is copied verbatim (`encoding_scheme/{d33, hollow, merkle, reed_solomon, proposal_chunks}`, assignment, chunk, wire, egress, instance_rc, proposer_rc, slot_rc, runtime, send_order, header, spec, env, types). `diff -ru monad-mcp-da monad-pq-da` touches only `Cargo.toml`, `types.rs`, `slot_rc.rs`, `runtime.rs`, `proposer_rc/{mod,recovery}.rs`, `wire/mod.rs` and the new test `wire/upstream_compat.rs`. `DAOutput` and `ChorusDAEvent` are unchanged. Commands become `monad_pq_chorus::da::PqDACommand` (`monad-pq-chorus/src/da.rs`):

```rust
pub enum PqDACommand {
    ReleaseChunks, AddDecodedHolders { j, pid, node_ids: Vec<NodeId> }, PinFinal { j, pid: Option<ProposalId> },
    PullHeader { j, missing: MissingHeaders }, IngestProposalHeader { sender: NodeId, header },  // as ChorusDACommand
    PullRoot { j: ProposalIndex, pid: ProposalId, voters: Vec<NodeId> },                         // new
}
```

| Change | File (copied) | Behaviour |
|---|---|---|
| adapter | `slot_rc.rs` `handle_command` | `PqDACommand` is addressed by `usize` index and `NodeId`; DA maps the index to a `Lane` (out of range: dropped) and the node ids to a `ValidatorSet` (unknown ids dropped) |
| tracking | `proposer_rc/mod.rs` `tracks`, `record_vouched_header` | While `Open`, track a pid if its header is recorded **or** it is vouched (named by `PullRoot`). A third or later distinct header for a vouched pid goes to `vouched_headers`, and `HeaderSeen` is emitted for it once. At most `MAX_VOUCHED_ROOTS = 3` vouched roots per index (⌊n/weak⌋ ≤ 3); a further one is dropped with a `warn!`. A `PullRoot` with an empty voter set, or after commit, is ignored |
| pulling | `proposer_rc/mod.rs` `pull_root`, `poll_chunk_requests`; `proposer_rc/recovery.rs` `Recovery::{vouched, vouch, pull}` | One `Recovery` per vouched rival root besides the pin. A rival is pulled at once on creation: its voters for their chunks (`YourChunks`) and the author for ours (`MyChunks`); later pulls every `pull_interval` (2Δ) until resolved, `PinFinal` or slot GC. A later `PullRoot` asks only its **new** voters at once (`fresh`); the old ones wait for the regular `YourChunks` retry, since their replies may be in flight. A repeat with no new voter pulls nothing. The **pinned** root ignores `PullRoot` (`pull_root` returns before touching it): it already pulls every owner from `first_pull` (D + `pull_delay`). A vouched root that becomes the pin (first header seen) or is pinned final keeps its recovery and widens to every owner: the non-voters are asked once at `first_pull` (at once if already past), the voters keep their retry timer. `AddDecodedHolders` also reaches vouched roots |
| `PullHeader` | `slot_rc.rs` | unchanged semantics. Consensus re-issues it on each retransmit tick; the requests are rate-limited by the existing serving quota |
| `PinFinal` | `proposer_rc/mod.rs` `pin_final` | drops the other roots; `vouched` and `vouched_headers` are cleared |
| tests | copied tests + new, among them `pull_root_recovers_a_rival_root` (`slot_rc.rs`), `third_root_tracked_when_vouched`, `vouched_roots_are_bounded`, `pull_retries_until_decoded`, `a_vouched_pinned_root_keeps_its_first_pull`, `a_repeated_pull_root_does_not_rearm_the_pulls`, `a_new_voter_is_asked_at_once` (`proposer_rc/mod.rs`), and `wire/upstream_compat.rs` (proposal packets and chunk requests byte-identical to `monad-mcp-da`) | |

The node wire format is unchanged (`WireAppMessage::{Chunk, ChunkRequest}` of `monad_mcp_node::network`).

---

## 5. Q3–Q5: RPC, node and explorer reuse

### 5.1 RPC (unchanged)

- **Config parse.** The rpc parses the node file as `monad_mcp_node::config::NodeConfig` (`monad-mcp-rpc/src/config.rs`). Its own table is parsed separately through `ConfigFile { rpc }` (`RpcSection::parse`). The rpc takes `monad-mcp-node` as a path dep (`monad-mcp-rpc/Cargo.toml`). `NodeConfig` has no `deny_unknown_fields`. Only `LeaderElectionConfig` (`monad-mcp-node/src/config.rs`) and `RpcSection` are strict. So:
  - Every required `NodeConfig` key is kept with stub-u64 types.
  - All pq parameters go in a new top-level `[quantum]` table.
  - No new keys go in `[leader_election]` or `[rpc]`.
- **Proposer schedule.** The rpc recomputes it from the same `NodeConfig` (`monad-mcp-rpc/src/schedule.rs`). The pq node uses the genesis `EpochHandle` of `NodeConfig::epoch_manager()`, so routing matches by construction.
- **Wire.** `encode_frame(sender, &WireAppMessage::Tx(..))` (`monad-mcp-rpc/src/udp.rs`). The pq node reads the same frames (section 5.2).
- **Ledger follow.** `LedgerFollower` over `<dir>/blocks` (`monad-mcp-ledger/src/store.rs`, used by `monad-mcp-rpc/src/watch.rs`). Satisfied by §5.3.
- **Operational.** Run `[proposal] source = "mempool"`. The pq rpc listens on 127.0.0.1:8090 (section 13).

### 5.2 Node library reuse (Q4)

`monad-pq-node` reuses `monad-mcp-node` unchanged and writes only what is typed on the slot consensus.

| Item (`monad_mcp_node::…`) | Use |
|---|---|
| `network::Network` with its repeater (`network/repeater.rs`), `WireAppMessage`, `NetworkInput`/`NetworkOutput` | reuse as `Network<PqAppMessage, WireAppMessage>` (`PqNetwork`). The repeater keeps `Finalized` alive (section 7) |
| `transport::TransportHandle` | reuse |
| `transport::udp::UdpTransport` (`transport/udp.rs`) | **copied** as `monad-pq-node/src/transport.rs`, same frame format, plus a source-address check: pq-node drops a validator frame (anything but a client `Tx`, which the rpc and `mcp-tx` send from their own sockets) whose source ip:port is not the claimed sender's configured address. It warns once per (claimed peer, observed address), at most 4 addresses per peer (`MAX_WARNED_SOURCES_PER_PEER`, so a spoofer of one id cannot silence another's warnings), and logs the rest at debug. Not authentication: a forged source address passes it (D12) |
| `EpochHandle`, `EpochManager` (one fixed epoch) | reuse. `QuantumContext` is built from the epoch's validators; each slot's proposers come from the `EpochHandle` |
| `component::{Mempool, MempoolProposing, RandomProposing, Proposing, ProposingInput, ProposingOutput}` | reuse. In front of it, the pq router's `TxIngress` decides per client tx: pool, forward one hop, or drop (section 5.4) |
| `Component`, `Sink`, `component::Link` | reuse |
| `config::NodeConfig` + `epoch_manager()`, `credential()`, `planner(..)`, `peers()`, `repeater()`, `cadence.conductor(..)`, `validate()` | reuse |
| `ledger::LedgerSink` | reuse, under `PqRecorder` (`monad-pq-node/src/ledger.rs`) |
| `init_logging`, `RunError` | reuse |
| router (`monad-mcp-node/src/router.rs`) | **own** `PqNodeRouter` (`monad-pq-node/src/router.rs`): QuantumChorus events (`PqLocalOut::Event`) to proposing, finalization and evidence; the slot wire (ML-DSA fragmentation, section 6.4); typed self-loopback (our own slot messages skip encoding); QoS (section 7); the chaining gate (section 3.4) |
| node, async node, cadence/DA/finalization components, clock, spawn | **own** (`monad-pq-node/src/{node,async_node,clock}.rs`, `monad-pq-node/src/component/`): typed on `QuantumChorus`, `PqDA` and `PqFinalizedSlot` |
| `ledger::{new_block, log_finalized, Recorder}` | **own** `pq_new_block`, `log_finalized`, `PqRecorder`: upstream's are typed on Chorus's finalization |

### 5.3 Explorer (unchanged)

- **Deps.** `monad-mcp-cadence` ledger types only.
- **Proof.** `proof.rlp` is opaque; the explorer reads only its size (`monad-mcp-explorer/src/api.rs`, `PROOF_FILE`).
- **Paths.** It assumes the two variants of `FinalizationPath` (`monad-mcp-common/src/lib.rs`, used by the ledger, `monad-mcp-ledger`, and by classic Chorus). See also `monad-mcp-explorer/src/index.rs`, `monad-mcp-explorer/src/stats.rs`.
- **Ports.** The pq explorer serves 127.0.0.1:8081, mcp's port, because the sgp-008 nginx demo proxy targets it (section 13).
- **pq mapping.** `PqPath::Fast → Fast`, `PqPath::Coda → Fallback`, `PqPath::Gadget → Fallback`. The exact path goes in the proof (`PqProof.path`). See Open Question O2.

### 5.4 Client-tx forwarding (`monad-pq-node/src/forward.rs`)

The rpc and `mcp-tx` may hand a tx to any validator. `PqNodeRouter::route_inbound` asks `TxIngress::client`:
- **Horizon.** `FORWARD_HORIZON_SLOTS` (2, `monad-pq-node/src/config.rs`) slots, starting at the first slot whose seal (D − L) is later than now + transit (Δ) (`first_seal`), taken from the newest opened slot. Slots past the first are slack for a withheld seal.
- **Pool** if this node holds a lane in every slot of the horizon. Also pooled: before any slot opens (no horizon, not remembered), and when no other proposer qualifies (a lone node, a vacancy).
- **Forward** otherwise, one hop, to a horizon holder picked by tx hash (`target`); if none holds the whole horizon, to a proposer of its last slot. The tx goes as `PqAppMessage::ForwardedTx`: a `Cadence` frame whose payload starts with `FORWARDED_TX_MARKER = 0x02` (`monad-pq-node/src/wire.rs`), so the transport's source check covers it. The receiver (`TxIngress::forwarded`) pools it only from another validator and never forwards it again, with one exception: a node under the restart boot guard (D10) holds no lanes, so it forwards a client tx and re-forwards a `ForwardedTx` once to a live holder (a tx it already routed is pooled, which bounds the chain).
- **Drop** a tx committed within `[quantum] committed_retention_slots` (default 1000, must be > 0). Committed hashes live in a separate store (`on_committed`, fed by `PqFinalizedSlot`), evicted by slot age, not by the route memory.
- **Liveness filter.** A proposer whose newest finalized lane went uncommitted (`on_final`: its metablock entry is ⊥) is `silent` and is passed over unless no other candidate qualifies. This also shifts forwards away from live holders whose lanes miss for other reasons (e.g. far nodes under WAN latency).
- **Routes** (`routes`, bounded by `[mempool] recent_txs` as `memory`; the soonest to expire is evicted first):
  - within its horizon a re-send follows the first route (the receiver's mempool knows it);
  - after expiry, a forward's old target is kept at most once (`kept`) if it is not silent and holds the new horizon. That is preferred over pooling here: same latency, no second mempool copy;
  - otherwise the tx is pooled if this node holds the new horizon, else forwarded afresh, avoiding the old target unless it alone qualifies;
  - an expired route is retained `ROUTE_GRACE_SLOTS = 64` slots past its horizon, to steer re-sends, and pruned against the current seal (`first_seal`), not against window opens (slots open a whole window ahead).

A tx takes at most one forwarding hop. It is not committed exactly once: as in mcp, a stale copy in another lane's mempool (a re-send, or a requeue after an uncommitted lane) can commit again, deduped at execution.

---

## 6. Messages, signatures, sizes

### 6.1 Types

```rust
// types.rs
pub enum Entry { Root(ProposalId), Bot }                 // vote entry, metablock value (Value = root | ⊥)
pub type ProposalIndex = usize;                           // lane(j) -> Option<Lane> names it for the framework
pub struct ProposalMap<T> { values: Box<[T]> }           // crate-local: any size encodes (framework Lanes caps at 5)
pub type Metablock = ProposalMap<Entry>;
pub enum PathEntry { Fast(Entry), Fallback(Entry) }      // Alg. 1 entry_i[j]
pub enum CodaValue<V> { Value(V), Empty }                // Empty = EMPTY (ALLSAFE), never ⊥/none
pub type CodaMetablock<V> = ProposalMap<CodaValue<V>>;

// sig.rs
pub struct PqSignature(pub Bytes);                       // variable length, opaque
pub trait PqSigner: Send + Sync { fn sign(&self, msg: &[u8]) -> PqSignature; }
pub trait PqVerifier: Send + Sync {
    fn verify(&self, signer: NodeId, msg: &[u8], sig: &PqSignature) -> bool; // key lookup by NodeId; non-recoverable
    fn max_sig_len(&self) -> usize;
}
pub struct StubPq { len: usize }  // sig = keccak256(signer_id || msg) padded to `len` (default 32); `len` emulates ML-DSA sizes
pub struct Signed<B> { pub body: B, pub sig: PqSignature }
// signing bytes = Domain::PREFIX ++ rlp([slot, signer, body])  (monad-mcp-cadence spec.rs convention, assert_signing_prefix)
pub struct VoteDomain;     // PREFIX = b"\x18monad/pq-cadence/vote/1\n"
pub struct PathVoteDomain; // PREFIX = b"\x1dmonad/pq-cadence/path-vote/1\n"

// message.rs  (RLP: [tag_u8, payload], like ChorusMessage)
pub struct PqSlotMessage { pub slot: Slot, pub message: PqMessage } // SlotConsensus::Message, RLP [slot, message]
pub struct VoteBody { pub entries: ProposalMap<Entry> }           // E
pub struct PathVoteBody { pub entries: ProposalMap<PathEntry> }   // F
pub enum PqMessage {
    Vote(Signed<VoteBody>),            // tag 1
    PathVote(Signed<PathVoteBody>),    // tag 2
    Finalized(Metablock),              // tag 3, unsigned (authenticated channel)
    Coda(CodaMessage<Entry>),          // tag 4, unsigned
}
pub enum CodaMessage<V> {
    Prepare { view: u64, x: CodaMetablock<V> },                                   // 1
    Vote1   { view: u64, x: CodaMetablock<V> },                                   // 2
    Vote2   { view: u64, lock: Option<CodaMetablock<V>>, guard: CodaMetablock<V> }, // 3
    Echo    { view: u64, j: u16, v: CodaValue<V> },                               // 4
}
```

Notes:
- The signer is the authenticated channel sender. Signed bytes include `(slot, signer)`, so stored evidence is self-describing and transferable.
- Signatures are only for accountability (`paper:3-model.tex`, Cryptography). The paper's Coda and Finalized are unsigned.
- Vote entries name `ProposalId`, the pid of the header (root + scheme), following commit `a883fb23` ("vote on proposal id").

### 6.2 Signature config (forward-compatible)

`[quantum] signature = "stub"` (the default) with `stub_signature_len`, or `"ml-dsa-44"` (WP8, opt-in). That stays in `[quantum]`, so `NodeConfig` parsing is unaffected.

ML-DSA-44 (`monad-pq-chorus/src/sig/ml_dsa.rs`, RustCrypto `ml-dsa = "=0.1.1"`, FIPS 204) works as follows:
- **Signing.** `MlDsa44Signer` signs deterministically with the empty context string. The signed bytes are the domain-prefixed ones above. Signatures are 2420 B and public keys 1312 B.
- **Verification.** `MlDsa44Verifier` looks up the signer's key by `NodeId`. An unknown signer, a wrong length or a malformed encoding all fail.
- **Real keys.** `secret_key_file` holds the 32-byte FIPS 204 seed in hex. `[[quantum.validators]] node_id, public_key` (hex) lists exactly one key per validator, and the node checks that its own listed key matches its seed. `monad-pq-node --ml-dsa-public-key <seed-file>` prints a seed's key.
- **Dev keys.** With neither field set, every key derives from `keccak256("monad/pq-cadence/ml-dsa-44/dev-seed/1" ‖ node_id)`. Anyone can compute these keys, so they are for test networks only, and the node warns at startup. Setting only one of the two fields is rejected. `QuantumContext` holds `Arc<dyn PqSigner>` and `Arc<dyn PqVerifier>`. Verification cost lands in `on_vote` and `on_path_vote` only.

### 6.3 Size table (K = 5, RLP)

The payload budget is 1472 − 9 (frame header, `monad-mcp-node/src/transport/udp.rs`; `MAX_PAYLOAD_LEN` in `monad-pq-node/src/wire.rs`) = 1463 B. The wrapper `[1, [slot, msg]]` (`CadenceMessage::Slot` around `PqSlotMessage`) adds about 12 B.

| Message | Body | Stub sig (32 B) framed | ML-DSA-44 (2420 B) framed | Notes |
|---|---|---|---|---|
| Vote (all positive) | 5 × 33 + 2 = 167 | ≈ 225 B | ≈ 2615 B (2 fragments) | negative entry = 1 B |
| PathVote | 5 × 36 + 2 = 182 | ≈ 240 B | ≈ 2630 B (2 fragments) | |
| Finalized | 167 | ≈ 185 B | ≈ 185 B | unsigned |
| Coda Prepare / Vote1 | ≤ 5 × 36 + 2 + 9 | ≈ 210 B | same | unsigned |
| Coda Vote2 | 2 metablocks ≈ 365 | ≈ 390 B | same | unsigned |
| Coda Echo | view + j + value ≈ 45 | ≈ 65 B | same | up to (c+1)·K per view per validator |

Limits under 1463 B unfragmented, with the stub sig: Vote K ≤ 42, PathVote K ≤ 38, **Vote2 K ≤ 19**, Prepare/Vote1 K ≤ 39. These are moot today: the framework caps `num_lanes` at `MAX_PROPOSER_SET_SIZE = 5` (`monad-mcp-common/src/lib.rs`), and the pq config check enforces 1..=5.

### 6.4 Fragmentation hook (needed for ML-DSA)

`monad-pq-node/src/wire.rs`:

```rust
pub trait SlotWire {
    fn encode(&mut self, msg: &PqCadenceWireMsg) -> Vec<Bytes>;                 // ≥1 Cadence payloads
    fn decode(&mut self, from: NodeId, payload: Bytes, now: Timestamp) -> Option<PqCadenceWireMsg>;
}
```

- **`Unfragmented` (stub signatures, the default).** One payload per message. If the payload exceeds 1463 B: `warn!("pq message exceeds the wire limit, dropped", kind, len)`. A unit test checks that every v1 message at K=5 with the stub sig fits, and config validation rejects stub settings whose messages do not.
- **`Fragmenting` (ml-dsa-44, WP8).**
  - A message that fits one frame is sent unchanged, byte for byte as in `Unfragmented`.
  - A longer one is split into `count` fragments of at most 1456 B. Each fragment payload starts with byte `0x01` (RLP list prefixes are ≥ 0xc0, so it is unambiguous), then `msg_id: u32 BE, idx: u8, count: u8`, then the bytes. `msg_id` is a per-node counter.
  - `count` is at most 16, so a message is at most 23 296 B. Config validation rejects a `num_lanes` whose largest message is longer. At K=5 a Vote or PathVote takes 2 fragments.
  - The reassembler is keyed by `(from, msg_id)`. A partial message expires after 2Δ: it is swept at most once per 2Δ, and an expired entry is dropped on access. Each sender keeps at most 64 partials, and the oldest is evicted, so one sender cannot crowd out another.
  - Malformed fragments are dropped without state. That covers a short header, `count < 2` or `> 16`, `idx ≥ count`, and an oversized payload.
  - A duplicate fragment is ignored. A fragment that conflicts with a held one (other bytes or another `count` under the same id, e.g. after a sender restart) restarts that message.
  - A reassembled message that does not decode is dropped. A lost fragment loses the message, and the slot's Δ retransmission resends it whole under a new id.
  - It stays within `AppMessage::Cadence` (`PqAppMessage::Cadence(Bytes)`), so `monad_mcp_node::network` and the frame format are unchanged. A `Cadence` payload starting with `0x02` is a forwarded client tx (`FORWARDED_TX_MARKER`, section 5.4). Our own messages loop back typed, without the wire (section 7).

---

## 7. Retransmission and forever-alive (Q7)

The paper retransmits every broadcast until abandoned (`paper:3-model.tex`). Alg. 1 never abandons; Coda abandons views below V−1 on entering V (`ln:rule_abandon`).

| Phase | Mechanism | Retransmitted | Stops when |
|---|---|---|---|
| before halt | `monad-pq-chorus/src/slot/retransmit.rs`: an alive-message set inside the slot, plus a single `PqTimer::Retransmit(generation)` chain; a firing of a stale generation is a no-op, so duplicates never multiply. Every `retransmit_interval` (default Δ, D26) it re-sends every alive message and re-issues `PullRoot` for unresolved roots and `PullHeader` for missing headers (`on_retransmit`). A slot without progress backs off: after 3 firings without a new peer Vote, PathVote or Finalized and without a new own broadcast, the gap doubles up to `retransmit_backoff_limit` (default 2 × the interval); progress resets the gap and re-arms a backed-off chain at the interval (D27) | own Vote, PathVote, Finalized, Coda messages of views `view−1` and `view` (Prepare if leader, Vote1, Vote2, Echoes) | Coda view entry removes views < V−1 (exact `ln:rule_abandon`). Halt drops all of them |
| from finalize, past halt | the router sends every `Finalized(x)` with `RepeatUntil::CapAdvanced(slot)`; `monad-mcp-node`'s network repeater (`network/repeater.rs`) then keeps it as the slot's certificate | `Finalized(x)` to everyone, every `[repeater] interval`, re-sent at Regular priority | `handle_cap_advance` keeps a certificate while `slot ≥ cap − certificate_retention` **or** no tick has repeated it yet, so each is repeated at least once |
| slot lifetime | runtime `CloseSlots{cap}` drops the instance (`SlotManager::advance_cap`) | none | cap |

- **Only Finalized goes to the network repeater.** Vote, PathVote and Coda are sent without `repeat_until`; in-slot retransmission covers them, with exact abandonment semantics. Upstream Chorus instead marks its messages `RepeatUntil::Commit` and leaves their repeats to the network.
- **QoS** (`PqNodeRouter::send_cadence`). Vote, PathVote, Finalized and Coda go at `WirePriority::High`; the repeater's Finalized repeats go at `Regular`. DA's first-hop chunks and pull requests are High, its owned-chunk forwarding Regular. So a validator's votes outrank the chunks it forwards, as paper §7 asks. The UDP transport has one queue and does not read the priority, so this matters only in the sim (`monad-pq-node/tests/scenarios/priority.rs`).
- **Dropping all but Finalized at halt is safe** (deviation D6). Suppose correct validator p halts at t. Then p received `strong` matching `Finalized(x)`, and at least `strong − f ≥ weak` of them are from correct validators C. Those validators keep `Finalized(x)` alive: in-slot until their own halt, and in the network repeater from their first send. Every correct validator q in the slot therefore eventually receives `weak` copies, finalizes x (`ln:qv:echo`) and broadcasts `Finalized(x)`. With all correct validators broadcasting, q receives `strong` and halts (`ln:qv:halt`). This argument uses no Vote, PathVote or Coda message after t, so abandoning them at halt does not affect any correct validator's finalization or halting (`clm:qv:halting`, `lem:qv:eventualhalting`).
  - Agreement is unaffected, because halting validators send nothing new.
  - The only assumption is that the network repeater keeps `Finalized(x)` alive until every correct validator has halted. Retention of `certificate_retention` slots past the cap, plus the `CapAdvance` jump for nodes `lag_threshold` behind, provides that in practice.
  - The paper's never-abandon rule covers the remaining case, a node more than retention but less than `lag_threshold` behind. R7 tracks it: keep `certificate_retention ≥ lag_threshold`. The config check enforces this, and the defaults are 50 ≥ 20.
- **Self loopback.** The router splits this node off the recipients and hands its own slot messages straight back to the cadence, typed, without encoding (`PqNodeRouter::split_self`). Every handler is idempotent per sender.

---

## 8. Timers and latency budget (Q8)

### 8.1 Timers (all relative, scheduled in handlers)

| Timer | Scheduled in | Fires at | Handler |
|---|---|---|---|
| deadline | runtime | D | `handle_deadline`: set `deadline_passed`; vote if not voted; schedule `PathVoteGate`(Δ), `DecodeGrace`(Δ + g), `Adoption`(2Δ), `Accountability`(2Δ + g, 4Δ + g), where g = `decode_grace` |
| early vote | none (event) | when `early_vote` is set and `chunk[j]` is set for every **non-vacant** j | `try_vote`. **On by default** (`QuantumConfig::with_delta`, the pq node's config defaults, `config.example.toml`, `deploy/gen-config.sh`): Alg. 1 step 2 makes early voting part of the protocol (`paper:algorithms/quantum-chorus.tex:65`). `early_vote = false` votes at D, as upstream Chorus does. The early path vote (all lanes strong-matching, before D+Δ) is not gated |
| `PathVoteGate` | deadline | D+Δ | set `gates.path_vote`; `try_path_vote` |
| `DecodeGrace` | deadline | D+Δ+decode_grace | set `gates.decode_grace_over`; `try_path_vote` |
| `Adoption` | deadline | D+2Δ | set `gates.adopt`; `try_adopt` |
| `Coda(V)` | `coda.enter(V)` | entry + `coda_timeout_deltas`·Δ (5Δ; `validate` rejects < `MIN_CODA_TIMEOUT_DELTAS = 5`) | `coda.on_timeout(V)` if `V == view` |
| `Retransmit(generation)` | first broadcast, then self; re-armed at `retransmit_interval` on progress | every `retransmit_interval`, backing off to `retransmit_backoff_limit` without progress | re-send the alive set; re-pull unresolved roots and missing headers |
| `Accountability(0/1)` | deadline | D+2Δ+g, D+4Δ+g | evidence detectors (section 11) |

Duplicate timers can fire (`Timers::schedule` does not dedupe). Every handler checks a once-flag, the current view or the chain generation.

### 8.2 Budget

Notation: L = `propose_before_deadline`, h_q = one-way time until the `strong`-th fastest arrival, h_max = slowest correct one-way. mcp_test RTT is 6.7–238 ms, so h_max ≈ 120 ms; with n=8 and strong=6, h_q ≈ 90 ms (conservative). Tx path: rpc → proposer t_r (nearest proposer via the latency matrix, worst 120), wait for seal t_s ≤ slot_interval, then L to D.

**Fast path, mcp_test** (Δ=150, L=150, slot=100):

| step | time |
|---|---|
| seal + disseminate | D−150 |
| all chunks at every validator (max over 5 proposers) | ≤ D−30 → early vote, release chunks |
| `strong` votes + forwarded chunks (decode) | ≤ D+60 → path vote early (all-fast rule) |
| `strong` path votes, decode done | ≤ D+150 → **finalize**, ledger (D+210 if every hop takes h_max = 120; section 3.4 uses this) |
| `strong` Finalized | ≤ D+240 → halt (cap) (D+330 with h_max) |
| **e2e tx** | t_r + t_s + L + 150 ≤ 120 + 100 + 150 + 150 = **520 ms** worst; ≈ 30 + 50 + 150 + 150 = 380 ms typical |

**Split proposer → Coda view 1, mcp_test** (one proposer reaches between `weak` and 2f validators by D; all others timely):

| step | time |
|---|---|
| votes (early for some, at D for the rest) | ≤ D+90 at `strong` |
| forwarded chunks of positive voters (released at their vote ≤ D) | ≤ D+120 → `Decoded(r)` |
| path vote at the D+Δ gate (not all fast) | D+150; fallback entry r for the split proposer |
| `strong` path votes received + accepted | ≤ D+240 |
| adoption at max(D+2Δ, clean sets) | D+300 → Coda view 1 Vote1 |
| `strong` Vote1 → lock, Vote2 | D+390 |
| `strong` Vote2 → decide → **finalize** | D+480 (paper bound D+4Δ = D+600) |
| **e2e tx** | ≤ 120 + 100 + 150 + 480 = **850 ms**; typical ≈ 710 ms; at the paper's bound 970 ms |

**Effect of `decode_grace` (g, M5).** g matters only when some proposer has ≥ weak positive votes and its root is unresolved at D+Δ. In that case:
- path votes go out by D+Δ+g, so adoption happens by D+2Δ+g;
- Coda view-1 finalize happens by D+4Δ+g, which is D+675 on mcp_test with g = 75;
- e2e worst case is 120 + 100 + 150 + 675 = 1045 ms.

The paper's timely-slot bounds (`lem:qv:acc-half` at D+2Δ, `lem:qv:acc-f` at D+4Δ) shift by g, so the accountability timers fire at D+2Δ+g and D+4Δ+g. In the benign split-proposer case, decode completes by about D+120 < D+Δ, so g is not on the path (risk R6).

**Later views** (faulty leaders) start after a 5Δ = 750 ms timeout and exceed 1 s by design. They occur only under faults or asynchrony.

**Local** (Δ=50, L=100, slot=100, hops < 1 ms):
- fast: with early vote the slot finalizes a few hops after its last seal, well before D, so e2e ≈ t_s + a few ms, plus up to Δ for a forwarded tx (section 5.4; expected, not measured separately); measured max submit → explorer-visible 135.5 ms at n=4 and 170.3 ms at n=8 (section 14.6).
- Coda view 1: L + 2Δ + 2 hops ≈ 200 ms after seal, so e2e ≤ 300 ms.

**Single node.** n=1, f=0, weak=strong=1. Everything cascades within one handler chain: own chunk → early vote → path vote → finalize → Finalized → halt. The slot finalizes at its seal, not at D, so e2e ≈ t_s ≤ slot_interval (measured sent → finalized ≤ 101 ms, section 14.6). A lone validator cannot be restarted on the same genesis: without persistent memory its boot guard (D10) abstains from slots no peer can finalize, so a restart needs a new genesis (a fresh ledger dir).

### 8.3 Recommended values

| | delta | slot_interval | propose_before_deadline | withhold_before_deadline | slots_per_window / sync_boundary / lag_threshold | retransmit_interval | decode_grace | repeater interval / retention |
|---|---|---|---|---|---|---|---|---|
| local single / swarm | 50 | 100 | 100 | 90 | 100 / 80 / 20 | 50 | 25 | 200 / 50 |
| mcp_test | 150 | 100 | 150 | 140 | 100 / 80 / 20 | 150 | 75 | 500 / 50 |

`withhold_before_deadline = L − 10` keeps late seals (for example behind the chaining gate after a Coda slot) from being disseminated to only part of the validator set (section 3.4). `decode_grace ≤ Δ/2` is a config check.

Keep Δ=150 on mcp_test. Δ=120 would shave 60 ms off the Coda path but sits at h_max with no margin; the Coda timeout (5Δ) and adoption depend on it.

---

## 9. Coda (Q9): data structures and handlers

### 9.1 State (persistent-memory layout of the paper, in memory)

```rust
pub struct Coda<V: CodaVal> {
    me: NodeId, slot: Slot, k: usize, q: Quorum, validators: Arc<[NodeId]>,
    view: u64,                         // ln:core:ps_view (0 = not started)
    timeout_elapsed: bool,             // "5Δ elapsed since entering view_i" (time of entry = timer)
    decided: Option<CodaMetablock<V>>,
    own: BTreeMap<u64, OwnView<V>>,    // only {view-1, view}  (line:persistant_memory)
    rx: BTreeMap<u64, ReceivedView<V>>,// views ≥ view-1, each sender's two highest views (D7)
    sender_views: BTreeMap<NodeId, [u64; 2]>, // per sender: its two highest views seen (M3)
    out: VecDeque<CodaOutput<V>>,      // Broadcast(CodaMessage) | ScheduleTimeout(view) | Abandon(below_view) | Decide(mb)
}
pub struct OwnView<V> {
    guard: Option<CodaMetablock<V>>,   // ln:core:pv_guard
    lock: Option<CodaMetablock<V>>,    // ln:core:pv_lock
    vote1: Option<CodaMetablock<V>>,   // ln:core:pv_votes
    vote2: Option<(Option<CodaMetablock<V>>, CodaMetablock<V>)>,
    echoes: BTreeSet<(u16, CodaValue<V>)>, // ln:core:pv_echo_set
}
pub struct ReceivedView<V> {
    prepare: Option<CodaMetablock<V>>,                       // first Prepare from leader(view) (D25)
    vote1: BTreeMap<NodeId, CodaMetablock<V>>,               // first per sender
    vote1_count: BTreeMap<Key<V>, usize>,
    vote2: BTreeMap<NodeId, (Option<CodaMetablock<V>>, CodaMetablock<V>)>, // first received per sender (D24)
    vote2_lock_count: BTreeMap<Key<V>, usize>,               // over vote2, lock ≠ none (decision rule)
    accepted: BTreeSet<NodeId>,                              // ln:vc:rule_accept_vote2_*; update_acceptance
    echo: BTreeMap<(u16, CodaValue<V>), BTreeSet<NodeId>>,   // senders per (j, v)
    echoed: BTreeMap<(NodeId, u16), usize>,                  // distinct values per (sender, j), capped
}
// |U|, |L_ℓ| and c_j(v) of app:coda:count are computed from `accepted` per evaluation (count.rs)
```

**Memory bound (M3).** The bound is per sender, not relative to the local view:
- A message of view W from sender s is kept only if W ≥ view − 1 and W is among the two highest views seen from s.
- When s moves to a higher view, its entries in views below its second-highest are removed from every `rx[W]`, together with their counts. A `rx[W]` with no remaining entries is dropped.
- A correct sender only sends in its current view and the one below (`clm:coda:echoes_per_view`, `ln:rule_abandon`), so nothing a correct validator still sends is ever discarded.
- A Byzantine sender cannot make the receiver hold more than two views of its messages.

Total received state is O(n · 2 · (3 + (c+1)k)) messages per slot, independent of view numbers. Catch-up (`ln:vc:upon_catch_up`) works for any V > view: the f+1 echoes it needs come from correct validators at their current views, which are always within those senders' windows. Own state stays two views (`line:persistant_memory`). Deviation D7.

Unlike the paper, which keeps every received message of views ≥ view−1 (`paper:sections/5-coda.tex:67`), a *received* message of such a view can be evicted once its sender is two views ahead of it. The argument above says no correct sender's live message is lost; re-verify it against the App. B termination proof once App. B is ready.

### 9.2 Handlers (rule → function)

All rules are evaluated by `Coda::settle()`, a fixpoint loop run after every input, so "fires as soon as its condition holds" holds, including for kept messages a view entry completes (`paper:5-coda.tex:67`).

| Paper label | Function | Logic |
|---|---|---|
| `ln:core:init_header`, `init_set_proposal`, `init_enter_view1` | `Coda::start(input)` | `own[1].guard = input`; `enter(1)` |
| `ln:core:on_enter_header`, `on_enter_set_view` | `enter(V)` | `view = V`; `timeout_elapsed = false`; drop `own`/`rx` < V−1; emit `Abandon(V−1)` (`ln:rule_abandon`) and `ScheduleTimeout(V)` |
| `ln:core:on_enter_dummy_view`, `on_enter_dummy_vote1` | `enter(1)` | `own[1].vote1 = guard`; broadcast `Vote1{1, guard}` |
| `ln:core:on_enter_if_leader` | `enter(V≥2)` | if `leader(V) == me`: broadcast `Prepare{V, own[V].guard}` |
| `ln:core:on_prepare_*` | `handle_message`, `try_vote1()` | `rx[view].prepare = Some(x)` (only the first Prepare from `leader(view)`, D25); if `justified(x) && own[view].vote1.is_none()` → set and broadcast `Vote1{view, x}` |
| `ln:core:fn_justified`, `fn_justified_return` | `justified(x)` | ∀j: `rx[view−1].echo[(j, x[j])].len() ≥ weak` |
| `ln:core:on_vote1_quorum_*` | `try_lock()` | ∃x: `rx[view].vote1_count[x] ≥ strong` and `own[view].vote2.is_none()` → `lock = x`, `vote2 = (Some x, guard)`, broadcast |
| `ln:core:on_vote2_quorum_header`, `_if_undecided` | `try_decide()` | for V ∈ {view−1, view}: ∃x: `rx[V].vote2_lock_count[x] ≥ strong` → `decided = x`, emit `Decide(x)` once |
| `ln:core:on_timer_*` | `on_timeout(V)` | if `V == view`: `timeout_elapsed = true`; if `vote2.is_none()`: `vote2 = (None, guard)`, broadcast |
| `ln:vc:rule_accept_vote2_bot` | `accept_vote2s` → `ReceivedView::update_acceptance` | lock = none → accept immediately (into `accepted`) |
| `ln:vc:rule_accept_vote2_lock` | `accept_vote2s` → `ReceivedView::update_acceptance`, re-run on each input | lock = x: accept when `vote1_count[x] ≥ weak` |
| `ln:vc:rule_one_vote2_per_sender` | `handle_message` → `ReceivedView::add_vote2` | the first Vote2 *received* per sender per view (`vote2`); the paper keeps the first *accepted* (D24) |
| `ln:vc:on_vote2_quorum_compute_approved`, `set_approved_lock`, `set_approved_allsafe`, `guard_if`, `guard_echo`, `allsafe_echo`, `ln:rule_view_change_gate`, `ln:core:notation_every_witness` | `view_change()` → `count::view_change_echoes`, run when `timeout_elapsed`, re-evaluated by `settle` | `app:coda:count` over the accepted Vote2s of `rx[view]` (U: unlocked, L_ℓ: locked on ℓ, c_j(v): U's guards): (1) ∀ℓ with `l[ℓ] ≥ 1 && l[ℓ] + u ≥ strong`: `echo(view, j, ℓ[j])` ∀j; (2) if `u ≥ strong`: ∀j, ∀v with `c[j][v] ≥ weak`: `echo(view, j, v)`; (3) ∀j with `Σ_w min(c[j][w], f) ≥ strong`: `echo(view, j, Empty)`. Cost O(\|M\|·k) per evaluation |
| `ln:vc:fn_echo`, `fn_echo_if`, `fn_echo_broadcast` | `echo(V, j, v)` | if `(j,v) ∉ own[V].echoes`: insert, broadcast `Echo{V, j, v}` |
| `ln:vc:upon_enter_next_view`, `upon_enter_set_guard`, `upon_enter_enter` | `try_enter_higher_view()` (next) | the max V ≥ view such that ∀j ∃v: `rx[V].echo[(j,v)].len() ≥ strong` → `own[V+1].guard = x` (per j, tie-break as below), `enter(V+1)` |
| `ln:vc:upon_catch_up`, `upon_catch_up_set_guard`, `upon_catch_up_enter` | `try_enter_higher_view()` (catch-up) | the max V > view (unbounded) in `rx` such that ∀j ∃v: `echo.len() ≥ weak` → `own[V].guard = x`, `enter(V)` |
| `ln:vc:upon_echo_amplification`, `_invoke` | `amplify()` | V ∈ {view−1, view}, ∀(j,v) with `echo.len() ≥ weak` → `echo(V, j, v)` |
| `ln:core:storage_rule`, `line:persistant_memory` | `enter(V)` pruning | see the state section |

- **Leader.** `leader(V) = validators[(slot + V) mod n]` over the validators' `NodeId`s sorted (`QuantumContext::validators`, `Coda::leader`). Rotating the start by slot avoids one fixed first leader (D9).
- **Messages before `start`.** Buffered in `rx` under the same per-sender window. This is equivalent to the paper's redelivery by retransmission at start, and it saves up to one `retransmit_interval` on view 1.
- **Tie-breaks.** When two values for proposer j qualify for the next view or a catch-up, pick the one with more echo senders, then the smallest by `Ord` (`try_enter_higher_view`). The `Ord` order is `Value(Root(pid))` by pid, then `Value(Bot)`, then `Empty`.
- **Termination vs halting.** Coda has no stopping rule. On `Decide(x)`, QuantumChorus finalizes (`ln:qv:fallbackdecide`, Empty → Bot) and keeps feeding Coda until halt. At halt the instance is dropped with the slot. A Coda decision never closes the slot by itself.
- **Equal stake.** Required (D8). `Quorum` for n validators: `f = ⌊(n−1)/3⌋`, `weak = f+1`, `strong = ⌈(n+f+1)/2⌉`, so n=8 gives (2, 3, 6) and n=4 gives (1, 2, 3).
  - With n ≠ 3f+1, two different guard entries may each reach `weak` inside one S. The count rule echoes both. The safety arguments use only "q − f ≥ f+1 correct in S" and quorum intersection `2q − n ≥ f+1`, both of which hold. The uniqueness remark in the proof of `app:coda:count` (`paper:appendix/b-coda-proofs.tex`) is not needed for safety.

---

## 10. Quantum Chorus slot: state and rule map

```rust
pub struct QuantumChorus {
    slot: Slot, me: NodeId, cfg: QuantumConfig, q: Quorum, k: usize,
    signer: Arc<dyn PqSigner>, verifier: Arc<dyn PqVerifier>, validators: Arc<[NodeId]>,
    proposers: Option<ProposerSet>,                // None: schedule error, slot inert
    // Alg. 1 local variables (persistent memory, in memory)
    chunk: Vec<Option<ProposalId>>,                // chunk_i[j] (root; chunk bytes stay in DA)
    path_vote: Option<ProposalMap<PathEntry>>,     // entry_i, once sent
    adopted: Option<Metablock>,                    // adopted_i
    finalized: Option<(Metablock, PqPath)>,        // finalized_i
    halted: bool, sent_vote: bool, speculated: bool, released: bool,
    votes: BTreeMap<NodeId, Signed<VoteBody>>,       // votes_i
    path_votes: BTreeMap<NodeId, Signed<PathVoteBody>>, // pathVotes_i
    // derived
    fallback_choice: Vec<Option<ProposalId>>,      // the decode-case root, fixed once chosen
    tally: VoteTally,                              // positive voters per (j, root), negative voters per j
    second: SecondRound,                           // accepted entries, pending fast entries, clean sets
    gadget: FinalizedTally,                        // received Finalized, one per validator
    da: Vec<ProposalAvailability>,
    pulled: HashMap<(ProposalIndex, ProposalId), usize>, // voters last announced with PullRoot
    unresolved_pulls: Vec<(ProposalIndex, ProposalId)>, missing_headers: Vec<(ProposalIndex, ProposalId)>,
    gates: Gates,                                  // deadline_passed, path_vote, decode_grace_over, adopt, accountability
    coda: Coda<Entry>,                             // started at adoption; messages before start are buffered inside
    retransmit: Retransmit, evidence: EvidenceLog, outputs: VecDeque<SlotOutput<Self>>,
}
```

`Config = PqSlotConfig { quantum: QuantumConfig, context: Arc<QuantumContext> }`, with `QuantumConfig { delta, decode_grace, retransmit_interval, coda_timeout_deltas: u32 (=5, ≥ MIN_CODA_TIMEOUT_DELTAS), release_chunks, early_vote (=true) }`.

`QuantumContext { node_id, signer: Arc<dyn PqSigner>, verifier: Arc<dyn PqVerifier>, validator_data, header_auth }` is built from the epoch's validators (`PqNodeConfig::epoch`, `monad-pq-node/src/config.rs`). `Context = PqSlotContext { slot, quantum, context, proposers: Option<ProposerSet> }`: `context_at` takes the slot's proposers from the `EpochHandle` and never fails; a slot whose proposers cannot be named opens inert (`proposers = None`). The prototype runs one epoch, whose validators are the context's.

`Timer = PqTimer { PathVoteGate, DecodeGrace, Adoption, Accountability(u8), Retransmit(u32), Coda(u64) }`. `Message = PqSlotMessage`. `LocalIn = ChorusDAEvent`. `LocalOut = PqLocalOut { DA(PqDACommand), Event(PqEvent) }` (section 4.5). `OptimisticCommitData = Infallible`. `FinalizationData = PqHalt`.

### 10.1 Vacant proposer indices (M4)

`ProposerSet::proposer(lane(j)) == None` (`monad-mcp-epoch/src/election/mod.rs`), or a j without a `lane`, marks a vacant index. Rotation vacancies exist on every schedule, and for n=1 with K=5 most indices are vacant. For a vacant j:
- `chunk[j]`, `entry[j]` and `adopted[j]` are fixed to `Bot` / `Fast(Bot)` / `Bot`.
- j is excluded from the early-vote condition, `PullHeader`, `PullRoot`, decode waits, `try_speculate`'s and `try_fast_finalize`'s resolution checks, and every evidence detector.
- A Vote with `Root(_)` at a vacant j, or a PathVote with a root at a vacant j, is rejected as malformed (logged at debug, not counted). Negative entries there are still required for completeness, since `entries.len() == k`.
- Coda input and output for j are `Bot`. A Coda decision of `Value(Root)` at a vacant j cannot happen (obligation).

Scripted test: n=1, K=5 with 4 vacant lanes finalizes each slot from its own chunk alone. Another test: a vote with a root at a vacant j is rejected.

`new()` calls `proposers_at(slot)`. On error it emits nothing and stays inert, so no panic. Note that an inert slot never completes; that would be a wiring error, so log it at `error!`.

After every input, `settle()` runs these checks in order until nothing changes: `try_vote`, `try_accept` (which also records clean sets), `try_path_vote`, `try_speculate`, `try_fast_finalize`, `try_adopt`, `drain_coda`, `try_gadget`.

| Paper label | Function | Logic |
|---|---|---|
| `ln:qv:disseminate` | outside the slot: mcp-node's `Proposing` seals, the router hands the proposal to `PqDA` (`PqDAInput::Propose`, d33), whose `DARuntime::propose` disseminates it | proposer seals at D − L |
| `ln:qv:chunk` | `handle_input` | `da[j].ingest(ev)`. `HeaderSeen` also feeds evidence. If `!deadline_passed && chunk[j].is_none()` → `chunk[j] = da[j].fetch_proposal().pid()`. `ReleaseChunks` on the first event if `release_chunks == Receipt` |
| `ln:qv:vote` (+ early vote) | `try_vote` | once; when `deadline_passed \|\| (early_vote && ∀ non-vacant j: chunk[j].is_some())`: `E[j] = chunk[j].map(Root).unwrap_or(Bot)`, sign, broadcast, add to the alive set (`retransmit`), emit `DA(ReleaseChunks)` |
| `ln:qv:allornothing` | `on_vote(sender, v)` | sender in valset; `entries.len() == k`; `verify(sender, bytes, sig)`; no root at a vacant j; first per sender (a second distinct one → `Evidence::ConflictingVotes`); update `tally`; on reaching weak for a pid: `PullRoot` (and `PullHeader` if the header is unseen) |
| `ln:qv:fastroot`, `fastbot`, `decode`, `pathvote` | `try_path_vote` | once; fires when `(gates.path_vote && votes.len() ≥ strong) \|\| ∀j ∃v: count_j(v) ≥ strong`. Per j: if `pos[j][r] ≥ strong` → `Fast(Root r)`; else if `neg[j] ≥ strong` → `Fast(Bot)`; else if ∃r with `pos[j][r] ≥ weak` (choose the highest count, tie → smallest pid; the choice is fixed when first made) → `checked(j,r)`: `Some(v)` → `Fallback(v)`; `None` → **wait**, unless `gates.decode_grace_over`, then `Fallback(Bot)`; else `Fallback(Bot)`. Sign, broadcast, add to the alive set |
| `ln:qv:speccheck`, `ln:qv:speculate` | `try_speculate` | once; if every own entry is `Fast(v)` and `finalized.is_none()`: wait until every root is resolved, map with `checked`, emit `Event(Speculative)` |
| `ln:qv:accept` | `try_accept` | path vote received (sig ok, one per sender, a second distinct one → evidence): `Fallback(_)` accepted at once; `Fast(Root r)` accepted when `pos[j][r] ≥ weak && da[j].is_resolved(r)`; `Fast(Bot)` when `neg[j] ≥ weak`. The pending ones are re-checked on vote and DA events |
| `ln:qv:clean` | `SecondRound::accept` → `clean_set` | per j, while `clean[j].is_none()`: let F = accepted fallback, A_v = accepted `Fast(v)`. If ∃v with `\|A_v\| + \|F\| ≥ strong` → S = A_v ∪ F (first `strong` by arrival) for the v completed by the triggering entry; else if `\|F\| ≥ strong` → S = first `strong` of F. Recorded once ("first set obtained") |
| `ln:qv:adopt`, `adoptcheck`, `adoptbot`, `input` | `try_adopt` | once; `gates.adopt && ∀j clean[j]`: S has `Fast(Bot)` → Bot; S has `Fast(Root r)` → `checked(j,r)` (resolved by acceptance); else ∃r with ≥ weak `Fallback(Root r)` in S (possible for two roots when n ≠ 3f+1: highest count, then smallest pid) → Root r; else Bot. Then `debug!("entering fallback coda")` and `coda.start(adopted)`; Coda replays the messages it buffered before start |
| `ln:qv:fastcheck`, `fastdecide` | `try_fast_finalize` | ∀j ∃v_j: `second.fast_quorum(j) = v_j` (≥ strong received path votes with ⟨fast, v_j⟩), and for roots `pos[j][v_j] ≥ weak && resolved` → x[j] = `checked(j, v_j)` → `finalize(x, Fast)` |
| `ln:qv:fallbackdecide` | coda `Decide(y)` | x[j] = `Empty → Bot`, `Value(v) → v` → `finalize(x, Coda)` |
| `ln:qv:echo` | `try_gadget` | ∃x: `gadget.reached(weak) = x` → `finalize(x, Gadget)` |
| `ln:qv:halt` | `try_gadget` | ∃x: `gadget.reached(strong) = x` → `finalize(x, Gadget)` if not finalized; `halt()` |
| finalize | `finalize(x, path)` | if not finalized: record; broadcast `Finalized(x)` + add to the alive set; `PinFinal` ×k; `AddDecodedHolders` (fallback-entry senders per root); `Event(Final)` |
| halt | `halt()` | once: `halted = true`; `retransmit.stop()`; `Finalize(PqHalt{x, path})`; ignore all later inputs |

After `finalize`, QuantumChorus keeps processing Vote/PathVote/Coda/Finalized until halt, as the paper requires (`paper:4-quantum-chorus.tex:93,184`).

`PqHalt { metablock, path }` exposes `pids() -> ProposalMap<Option<ProposalId>>`, `path() -> PqPath` and `finalized_message() -> PqMessage`, the analogues of `SlotFinalization::{pids, path, certificate_message}` (`monad-mcp-cadence/src/slot/chorus.rs`).

---

## 11. Accountability (Q10)

```rust
pub enum Evidence {
    EquivocatingHeaders { j: ProposalIndex, a: SignedProposalHeader, b: SignedProposalHeader }, // proves proposer faulty
    ConflictingVotes { signer: NodeId, a: Signed<VoteBody>, b: Signed<VoteBody> },             // proves voter faulty
    ConflictingPathVotes { signer: NodeId, a: Signed<PathVoteBody>, b: Signed<PathVoteBody> },
    PartialDissemination { j: ProposalIndex, header: SignedProposalHeader, negatives: Vec<(NodeId, Signed<VoteBody>)> },
    FallbackQuorum { j: ProposalIndex, path_votes: Vec<(NodeId, Signed<PathVoteBody>)> },     // lem:qv:acc-f case 1
}
```

| Detector | When | Source |
|---|---|---|
| `EquivocatingHeaders` | a second distinct `HeaderSeen` for j | `ProposalAvailability::ingest` returns `EquivCert` (`monad-pq-chorus/src/slot/availability.rs`) |
| `ConflictingVotes` / `ConflictingPathVotes` | a second validly signed, different body from the same sender | `on_vote`, `on_path_vote` |
| `PartialDissemination` (`lem:qv:acc-half`) | `Accountability(D+2Δ)` with not finalized: per j holding a header and ≥ ⌊f/2⌋+1 negative votes | `tally.neg[j]` + `da[j].header_for` |
| `FallbackQuorum` (`lem:qv:acc-f`) | `Accountability(D+4Δ)` with not finalized: per j with ≥ strong path votes holding a fallback entry | `path_votes` |

Surfacing:
1. `Local(PqLocalOut::Event(PqEvent::Evidence))` → router → node `EvidenceSink`, which hands it to a writer thread (never the event loop) that writes `<ledger.dir>/evidence/<slot:012>-<kind>-<culprit>.rlp`. RLP of `Evidence` contains signed bodies plus `(slot, signer)`, so a third party can verify it with the signer's pubkey.
2. Only the self-proving kinds (equivocating headers, conflicting votes, conflicting path votes) keep their plain kind and log `warn!("misbehavior proven")`. `FallbackQuorum` and `PartialDissemination` hold only for a timely slot, so they and vote dumps are filed as `suspect-<kind>` and logged as `"misbehavior suspected"`.
3. Files more than `[quantum] evidence_retention_slots` (default 1000) behind the newest are pruned, including a previous run's; vote dumps are capped at 10 per 100 slots.

Evidence stays outside `blocks/`, so `LedgerReader`, the explorer and `cruft.sh` (which matches `^[0-9]{12}$` under `blocks/`) are unaffected.

Two notes on limits:
- `PartialDissemination` convicts only under ≤ ⌊f/2⌋ Byzantine validators (the lemma's premise). It is filed as kind `suspect-partial-dissemination`.
- Cross-validator `ConflictingVotes` (`lem:qv:acc-f` case 2) needs two validators' views. v1 dumps all signed votes of a slot not finalized by D+4Δ to `evidence/<slot>-suspect-votes-<self>.rlp`, for offline comparison (deviation D20).

Ledger `proof.rlp` = `rlp(PqProof { version: 1, path: PqPath, metablock, path_votes: Vec<Signed<PathVoteBody>> })`. The path votes are the `strong` fast-path votes, included when `[quantum] ledger_proof = "path-votes"` (default with the stub sig); otherwise they are left empty. There is no transferable certificate by design.

---

## 12. Config schema (`node.toml` for monad-pq-node)

The file is a superset of `monad_mcp_node::config::NodeConfig`. Parse it twice:
1. `toml::from_str::<NodeConfig>` (ignores `[quantum]` and `[rpc]`).
2. `toml::from_str::<QuantumFile { #[serde(default)] quantum: QuantumSection }>`, using the `RpcSection::parse` pattern (`monad-mcp-rpc/src/config.rs`).

`PqNodeConfig::validate` (`monad-pq-node/src/config.rs`) calls `NodeConfig::validate()` and `QuantumConfig::validate()`, plus pq checks:
- all stakes equal;
- `decode_grace ≤ delta / 2`;
- `retransmit_interval > 0`, `evidence_retention_slots > 0`, `committed_retention_slots > 0`;
- `coda_timeout_deltas ≥ MIN_CODA_TIMEOUT_DELTAS = 5` (Alg. 2's 5Δ; `monad-pq-chorus/src/config.rs`);
- `[repeater]` present, `certificate_retention ≥ lag_threshold`, and `0 < interval ≤ slot_interval · (slots_per_window − sync_boundary_slots) / 2`;
- `num_lanes` in 1..=5 (`MAX_PROPOSER_SET_SIZE`), `encoding_scheme = "d33"`;
- every slot message fits one frame with stub signatures, and at most 16 fragments with ML-DSA-44 (section 6.4);
- `warn!` if `withhold_before_deadline < propose_before_deadline − 10`;
- `warn!` if n ≡ 0 (mod 3) (section 4.3 item 4);
- `[proposal] source = "mempool"` when `[rpc]` is present.

```toml
node_id = 0
proposal_key_pair = 0
cadence_key_pair = 0          # unused by pq consensus; kept for NodeConfig/rpc compatibility
genesis_deadline = 1791053335316

[[validators]]
node_id = 0
stake = 1                     # must be equal for all validators (pq check)
chorus_pubkey = 0
address = "84.32.186.173:8002"
# ... one per validator

[network]
port = 8002

[cadence]
delta = 150
slot_interval = 100
slots_per_window = 100
sync_boundary_slots = 80
lag_threshold = 20

[repeater]                    # post-halt Finalized retransmission
interval = 500
certificate_retention = 50

[da]
completed_slot_retention = 50

[proposal]
source = "mempool"
num_lanes = 5                 # 1..=5; encoding_scheme defaults to "d33", the only one pq-da encodes
propose_before_deadline = 150
withhold_before_deadline = 140   # L − 10 (section 3.4)

[leader_election]             # strict table: no new keys
rotation_slack = 95

[mempool]

[ledger]
dir = "/home/monad/monad-pq/ledger"

[quantum]
signature = "stub"            # "stub" (default) | "ml-dsa-44" (fragmenting wire, section 6.2)
stub_signature_len = 32       # stub only; settings whose messages exceed one frame are rejected
# ml-dsa-44 with real keys (both or neither; neither = node-id dev keys, test networks only):
# secret_key_file = "/home/monad/monad-pq/ml-dsa.key"   # hex 32-byte seed
# [[quantum.validators]]                                 # one per validator
# node_id = 0
# public_key = "<2624 hex chars>"
retransmit_interval = 150     # ms, default = cadence.delta
decode_grace = 75             # ms, default = cadence.delta / 2; must be ≤ delta / 2
coda_timeout_deltas = 5       # at least 5 (validate)
release_chunks = "vote"       # "vote" | "receipt"
early_vote = true             # default (Alg. 1 step 2): vote as soon as every lane's chunk arrived; false votes at D
ledger_proof = "path-votes"   # "metablock" | "path-votes"
evidence = true
evidence_retention_slots = 1000
committed_retention_slots = 1000  # a client tx committed this recently is dropped on arrival (section 5.4)

[rpc]                         # read by monad-mcp-rpc only
resend_after_ms = 500
latency = "latency.toml"      # deploy: when deploy/latency.sh measured a matrix; local scripts: a uniform one.
                              # Without a matrix the rpc's resends ignore the last leader and keep hitting a dead one
```

Binaries:
- `monad-pq-node`, new.
- `monad-mcp-rpc`, `mcp-tx` and `monad-mcp-explorer`, reused builds.

---

## 13. Deploy layout (`monad-pq-node/deploy/`)

This is a copy of `monad-mcp-node/deploy/`, with the names changed in `lib.sh` and in the units:

| file | change vs monad-mcp-node/deploy |
|---|---|
| `lib.sh` | `unit=monad-pq-node rpc_unit=monad-pq-rpc explorer_unit=monad-pq-explorer cruft_unit=monad-pq-cruft remote_rel=monad-pq remote_root='$HOME/monad-pq' rpc_http_port=8090`. UDP port `${PQ_PORT:-8002}` unchanged; ssh settings unchanged |
| `hosts.txt` | identical 8 hosts (line index = node_id) |
| `build.sh` | `cargo build --release -p monad-pq-node -p monad-mcp-rpc -p monad-mcp-explorer --bin monad-pq-node --bin monad-mcp-rpc --bin monad-mcp-explorer`. The dirty check covers `monad-pq-*` and `monad-mcp-*`. dist names are `monad-pq-node-<sha>`, `monad-mcp-rpc-<sha>`, `monad-mcp-explorer-<sha>` |
| `deploy.sh` | ships to `~/monad-pq/{bin,config,run,logs,ledger/blocks,ledger/evidence}` and units `monad-pq-{node,rpc,explorer,cruft}.service`, `monad-pq-cruft.timer`, `monad-pq.slice` |
| `gen-config.sh` | the `[quantum]` table added (`--early-vote` defaults to `true`, `--signature stub\|ml-dsa-44`); `--num-proposals` is now `--num-lanes` (`[proposal] num_lanes`); `ledger.dir=/home/monad/monad-pq/ledger`; same defaults as section 8.3 |
| `push-config.sh`, `preflight.sh`, `latency.sh`, `check-latency.py`, `cruft.sh`, `cruft.env`, `run.sh` | paths `~/monad-pq`, unit names; the pgrep pattern becomes `monad-pq/bin/curren[t]` |
| `netctl.sh` | the same subcommands, plus `takeover` (stop `monad-mcp-explorer`, `monad-mcp-rpc`, `monad-mcp-node` user units, wait for 8002 to be free) and `handback` (stop pq, start mcp units). `start` refuses unless 8002 is free |
| `report.sh` | greps `finalized slot=N block=… at=…` (unchanged line) and `entering fallback coda` / `coda decided slot=… view=…` in place of the MVBA strings; adds a `halted` latency column |
| units | `monad-pq-node.service`: `ExecStart=%h/monad-pq/bin/current %h/monad-pq/config/node.toml`, `Environment=RUST_LOG=info,monad_pq_chorus=debug`, `Slice=monad-pq.slice`, `MemoryAccounting=no`, `KillSignal=SIGINT`, `Restart=no`. `monad-pq-rpc.service`: `ExecStart=%h/monad-pq/bin/rpc-current --node-config %h/monad-pq/config/node.toml --http-addr 127.0.0.1:8090` (mcp's rpc may still hold 8080). `monad-pq-explorer.service`: `--http-addr 127.0.0.1:8081 --rpc-url http://127.0.0.1:8090`, the same 8081 as mcp's explorer because the sgp-008 nginx demo proxy targets it; `EnvironmentFile=%h/monad-pq/config/explorer.env` with `EXPLORER_ARGS=--ledger-dir /home/monad/monad-pq/ledger` |
| `config/<host>/node.toml`, `explorer.env` (ewr-002, sgp-008) | generated |
| `README.md` | the procedure: `build → preflight → deploy → netctl takeover → netctl start → status/report → netctl handback`; caveats on the source-address check (a NAT that rewrites the source port silences a validator) and on client-tx forwarding (section 5.4) |

The pq node keeps these log lines byte-compatible:
- `udp bound` (from the pq copy of the UDP transport, `monad-pq-node/src/transport.rs`);
- `finalized slot=N block=+-+++ at=<ns>` (`log_finalized`, `monad-pq-node/src/ledger.rs`, emitted at `PqEvent::Final`);
- `proposing` (`PqNodeRouter::route_proposal`).

New lines: `halted slot=N at=<ns>`, `entering fallback coda`, `coda decided slot=N view=V`, `misbehavior proven` / `misbehavior suspected`.

---

## 14. Test plan

`cargo test` runs 347 tests in the scoped `monad-pq-*` gate: `monad-pq-chorus` 116 (99 lib + 17 swarm, incl. `positive_votes_for_a_withheld_root_do_not_stall_the_slot`: f voters vote positive and withhold, the entry finalizes ⊥ after `decode_grace`), `monad-pq-da` 133 (incl. `the_owned_chunks_of_any_f_plus_one_validators_decode`: d33 is Reed-Solomon (MDS), so any K chunks decode; the f+1 smallest owners hold ≥ 1.13 K across n ∈ {4..100}, 192 cases; holds by headcount under equal stake only), `monad-pq-node` 98 (76 lib + 3 `deploy_config` + 5 `in_process` + 1 `loopback` + 13 `scenarios`, incl. `boot_guard`). The sim tests are seed-driven and also pass on the parallel engine (`MCP_SIM_THREADS=4`).

### 14.1 Coda standalone (`monad-pq-chorus/src/coda/sim.rs` + tests)

The harness is a deterministic event queue over `Coda<u8>` instances with per-link delay, loss and partition, a seeded RNG, and Byzantine actors (scripted message injection).

| Test | Expectation |
|---|---|
| unanimous inputs, synchronous | all decide in view 1 at start + 2 hops |
| split inputs for one proposer | no view-1 decision; that proposer decides Empty or one correct input; the others decide their unanimous value (strong unanimity per proposer) |
| faulty leader in view 2 (silent / equivocating Prepare) | decision in the first view with a correct leader, within 5Δ of its first entry |
| f silent validators | termination |
| 10–30 % loss with retransmission | termination; agreement |
| partition healed at T | a laggard catches up via `upon_catch_up`; decides |
| Byzantine echo flood (values never input) | obligation: no correct validator decides an uninput value |
| memory | `own` ≤ 2 views; `rx` holds ≤ 2 views per sender across 50 views; a Byzantine sender spamming views 10³..10⁶ costs ≤ 2 views of its messages |
| catch-up far ahead | a node held back for 20 views catches up to the current view in one `upon_catch_up` |
| count rule | a property test: `view_change_echoes()` equals brute-force enumeration of all sets S (n ≤ 7) |

Property tests (proptest over schedules and inputs, n ∈ {4, 7, 8}): agreement, strong unanimity per proposer, obligation per proposer, decision monotonic.

### 14.2 QuantumChorus slot (scripted, single instance)

`monad-pq-chorus/src/slot/tests.rs`: feed `handle_input` / `handle_message` / `handle_timer` and assert the outputs:
- early vote;
- the D vote with negatives;
- path-vote cases (fast root, fast ⊥, fallback decode, decode-grace ⊥);
- the acceptance rule;
- clean-set choice;
- adopt cases;
- fast finalize with an invalid encoding → ⊥;
- gadget at weak and strong;
- `Finalize` exactly once and only at halt;
- the ignore-after-halt rule;
- evidence on equivocating headers and votes;
- duplicate timers idempotent.

### 14.3 Slot swarm (`monad-pq-chorus/tests/{fast,fallback,faults}.rs`)

The harness (`monad-pq-chorus/tests/common/`) runs each node as the unchanged `CadenceRuntime<QuantumChorus, CadenceConductor<NopAcs>>` over `monad-sim-swarm`, with `SimMessage` from `monad-mcp-cadence-sim`. `scripted_da.rs` injects `ChorusDAEvent`s from a per-test plan (per (node, slot, lane): fulfilled-at, decoded-at); `repeater.rs` emulates the node's post-halt repeats of `Finalized(x)` until `cap − retention`; a `Faulty<S>` `SlotConsensus` wrapper (`faulty.rs`) rewrites or drops outputs for Byzantine nodes. Runs are seed-driven; `MCP_SIM_THREADS=n` selects the parallel engine, and `parallel_engine_reproduces_the_sequential_run` checks that both engines agree.

| Scenario | Assertion |
|---|---|
| fast path, n=4 and 8, latency h | finalize at seal + 3h with early vote (new code; upstream Chorus has none); halt at +1h; windows roll over (`cadence_conductor` style) |
| no early vote (`early_vote=false`) | finalize at D + 2h |
| split proposer (chunks to between weak and 2f nodes) | all adopt the same metablock at D+2Δ; Coda view 1 decides at about D+2Δ+2h; the ledger path is Fallback |
| silent first leaders (views 2..f+1 faulty) with diverging inputs | decision in a later view; latency ≤ (views)·(5Δ + 2h) |
| 10 % loss | all finalize the same metablocks; progress continues |
| partition of f nodes for 1 s, then heal | laggards finalize via the gadget or `CapAdvance`; no divergence |
| equivocating proposer (two roots) | `EquivocatingHeaders` evidence; agreement; that lane is ⊥ or one root everywhere |
| equivocating proposer (r1 to some validators, r2 to others, ≥ weak positive each) + one correct node partitioned over [D, D+Δ] (B1) | the partitioned node resolves both roots via `PullRoot`, obtains clean sets, inputs Coda; all correct finalize and halt. Run with real `monad-pq-da` (14.4 harness) and with ScriptedDa |
| Coda slot followed by ≥ 10 slots (M2) | slots r+1..r+10 all finalize on the fast path (lanes blocked by the chaining gate are withheld → fast ⊥); no Coda cascade |
| vacant indices (M4), n=1 and K=5 | finalizes every slot; votes with a root at a vacant j are rejected |
| equivocating voter | `ConflictingVotes` evidence at the receivers that see both |
| halting | every correct node emits `Finalize` once; post-halt messages are ignored; the Repeater-only Finalized lets a node that drops all pre-halt traffic still finalize |

Properties checked on every swarm run:
- agreement: equal `PqEvent::Final` metablocks per slot across nodes;
- proposal inclusion: in timely slots every correct proposer's lane is a root;
- Coda obligation: every root decided via Coda was adopted by some correct node;
- strong unanimity: unanimous adoption → no Empty.

### 14.4 Node (`monad-pq-node/tests/`)

- `in_process.rs`: a single node; txs via `AppMessage::Tx`; ledger blocks readable by `LedgerReader`; `BlockMeta::check()` passes.
- `scenarios/` (`PqNode`s with the real pq DA over `monad-sim-swarm`; seed-driven, and `MCP_SIM_THREADS=n` runs them on the parallel engine):
  - `loss` (8 nodes, 2 never start, 10 % loss, 300 slots; no gaps);
  - `mute`;
  - `partition`;
  - `cap_jump` (2 of 8 cut off for 4 s, past `lag_threshold`; they rejoin by a cap jump);
  - `wan` (mcp_test timing over the mcp_test RTT/2 matrix: ≥ 95 % fast path; 7 of 8 live with 2 % loss: no gaps);
  - `tamper` (no test of its own: the `Tampered` router wrapper used to inject faults);
  - `equivocation` (B1 scenario with real DA: a node that missed r1 resolves it via `PullRoot`; every split slot asserts `PqPath::Coda`, so Coda runs end to end with real DA);
  - `priority` (§7 priority classes over 100 Mbit/s uplinks with large proposals; same finalizations on the parallel engine);
  - `forwarding`: `txs_sent_to_a_non_proposer_commit_within_a_second_after_one_hop` (8 nodes, K=5; txs sent to validators that are not, no longer, or only one more slot proposers each commit within 1 s after at most one hop; a re-send after the commit is dropped) and `txs_whose_pick_is_a_cut_off_holder_go_to_a_live_one` (a holder cut off for good is marked silent by its missed lanes; txs whose hash would pick it go to a live holder and commit within 1 s).
- `forward.rs` unit tests cover the horizon, keep-once, avoid, the silent filter, committed-store expiry and the route memory bound; `transport.rs` tests the source check and the per-peer warn cap.
- `loopback.rs`: 4 `run_node`s over loopback UDP on ephemeral ports for a few seconds; their ledgers agree.
- `deploy_config.rs`: every host's `deploy/config/<host>/node.toml` is a valid pq config with the mcp_test values and parses as an rpc `NodeConfig`.
- With stub signatures, `stub_signature_len = 2420` (or a `num_lanes` whose slot messages exceed one frame) is rejected by config validation.
- `ml_dsa` (WP8):
  - 8 nodes with ML-DSA-44 dev keys run 40 slots (4 s virtual). Every node fragments, and every slot finalizes on the fast path, in agreement, with no evidence.
  - 6 of 8 live with 10 % per-packet (per-fragment) loss finalize every slot.
  - The harness asserts that every `Cadence` payload fits a frame.

### 14.5 Local swarm and e2e

- `monad-pq-node/swarm.sh [nodes] [secs]`: `SWARM_DIR=/tmp/pq-swarm`, `BASE_PORT=9300`. It checks finalized-slot agreement (lane pids) across nodes and the all-committed ratio. `examples/swarm.rs` (one process) counts up from 9400, and `config.example.toml` uses 9290.
- `monad-pq-node/e2e.sh [--swarm N] [--seconds S]`: the pq node + `monad-mcp-rpc` + `monad-mcp-explorer` on free ports, under tx load through the explorer, the rpc and raw udp; it reports e2e latency and the swarm summary. No Playwright checks.

### 14.6 e2e latency

`monad-pq-node/examples/latency.rs --ledger-dir D [--since slot]` reads blocks with `LedgerReader`. For every tx with `sent_at_ns > 0` it reports p50/p90/p99 of `finalized_at_ns − sent_at_ns`, split by path.

Drive load with `mcp-tx send --rpc http://127.0.0.1:8080 --count 500 --interval 20` (sets `sent_at_ns`; the pq rpc is on 8090 on mcp_test), or direct with `mcp-tx send --node <addr> --sender-id <id>`.

Acceptance:
- local swarm: p99 < 400 ms;
- mcp_test: fast-path p99 < 600 ms; slots on the Coda view-1 path p99 < 1 s.

Measured on the final build (local `e2e.sh`, release, loopback, Δ = 50 ms, slot 100 ms). The metric is submit → visible in the explorer (`GET /api/tx/{hash}` answers), maximum over the explorer, rpc and raw-udp channels; every run had 0 lost txs and agreement OK:

| Run | max submit → visible | Note |
|---|---|---|
| single node, stub | 128.7 ms | sent → finalized ≤ 101 ms: finalizes at the seal (section 8.2) |
| n=4, stub | 135.5 ms | |
| n=8, stub | 170.3 ms | p99 ≈ 126 ms |
| n=4, ML-DSA-44 | 133.8 ms | |
| n=8, ML-DSA-44 | 170.2 ms | |
| n=8, stub, validators 3 and 6 SIGSTOPped for 20 s | 229.4 ms | p99 ≈ 216 ms |
| n=4, stub, validator 3 SIGKILLed and restarted at once (boot guard, D10) | 228.1 ms | direct udp to the guarded node: 166–216 ms (it forwards); no evidence against node 3 on its peers; earlier guard builds that still pooled showed rpc tails up to 865 ms |

mcp_test (8 hosts over the WAN, stub signatures, deploy defaults: Δ = 150 ms, slot 100 ms; 2026-12-07, commit 7ff00607):

| Run | Finalization after deadline (source ewr-002) | Txs via the pq rpc (`report.sh --tx 200`, submit → finalized) |
|---|---|---|
| new genesis, steady state | 954 slots, 100 % fast, p50 24 / p99 67 ms | 200/200 committed, p50 234 / p99 332 / max 383 ms |
| steady state, 4 h 20 min after genesis | 10 000 slots, 100 % fast, p50 59 / p99 67 ms | 200 txs per channel from ewr-002, submit → visible in its explorer: explorer max 554, rpc max 554, direct udp max 687 ms (round-robin to all 8 validators), 0 lost |
| lax-001 stopped (`run-one stop`) | still 100 % fast | explorer/rpc max 568 ms, 0 lost; direct udp to the 7 live validators max 673 ms; the 25 sent straight to the stopped lax-001 were lost (raw udp, no resend) |
| lax-001 restarted, inside its 18 s boot guard | 6000 slots, 100 % fast, p99 225 ms | explorer/rpc max 721, direct udp max 853 ms (to lax-001 itself 843 ms: it forwards), 0 lost; `report.sh --logs`: 3131 slots, 0 conflicts, 0 evidence/warnings/errors on every host |
| after `live-upgrade --hosts ams-001,vin-002` (restart guard waited out per host) | 2289 slots, 100 % fast except 1 Coda view-1 slot (448 ms), p99 227 ms; no evidence on any host | 200/200 committed, p50 264 / p99 315 / max 316 ms |

Fixed on the way: `e2e_load.py` once picked a paused validator whose lane was assigned but empty (udp tail 1.1–1.3 s; it now needs a pid); the rpc without a latency matrix resent to a dead leader (14 lost, 2.5 s tail; the local scripts now write a uniform matrix).

Agreement held in every run. Live runs took the fast path in 94–100 % of slots and the gadget in the rest, with no Coda slot; Coda is covered by the sim tests (14.1, 14.3) and by the `equivocation` scenario, which asserts `PqPath::Coda` (14.4).

---

## 15. Work breakdown (independent agents, in order)

Each work package (WP) ends with `cargo check -p <crate>`, `cargo test -p <crate>` and nightly rustfmt. Implementers follow the repo rules: edit with Read/Edit/Write (no sed/python rewrites), and keep comments to 1–2 lines.

1. **WP1: `monad-pq-chorus` skeleton: types, messages, signatures, quorum, `PqDACommand`.**
   - Files: `sig.rs`, `types.rs`, `message.rs`, `quorum.rs`, `config.rs`, `da.rs`.
   - Land `da.rs` (the `PqDACommand` enum of section 4.5) first, so WP-DA can start.
   - Accept:
     - RLP round-trip for every message;
     - `assert_signing_prefix` on both domains;
     - a sign/verify test that `StubPq` rejects a wrong signer, slot or body;
     - a size test reproducing the 6.3 table at K=5 and asserting fit ≤ 1463 B with the stub;
     - `Quorum` table for n = 1, 4, 7, 8;
     - the equal-stake check.
1b. **WP-DA: `monad-pq-da`** (depends only on WP1's `da.rs`; parallel with WP1–WP3).
   - Copy `monad-mcp-da` verbatim (re-duplicated from the current one at the framework port), switch commands to `PqDACommand`, and implement section 4.5 (vouched tracking, per-pid `Recovery` + `PullRoot` pulls, the existing tests kept).
   - Accept:
     - all copied tests pass unchanged except for the type rename;
     - new tests `pull_root_recovers_a_rival_root`, `third_root_tracked_when_vouched`, `pull_retries_until_decoded`;
     - a byte-identical wire format, proven by a round-trip of upstream packets through the pq decoder.
2. **WP2: Coda standalone** (depends on WP1 types only).
   - Files: `coda/{mod,view,count,sim}.rs`.
   - Accept: every 14.1 test and property; the count rule matches brute force; memory-bound test.
3. **WP3: QuantumChorus slot** (WP1 + WP2).
   - Files: `slot/*`, `finalization.rs`.
   - Accept: every 14.2 scripted test, including the vacant-index tests (section 10.1); `Finalize` only at halt; no panic on an unknown proposer schedule.
4. **WP4: slot swarm tests** (WP3; WP-DA for the real-DA variant of the B1 scenario, which may land in WP5's harness).
   - Files (as landed): `tests/{fast,fallback,faults}.rs`, `tests/common/{mod,node,network,repeater,scripted_da,faulty}.rs`.
   - Accept: every 14.3 scenario and property, run with `CadenceConductor<NopAcs<SlotDeadline>>` through ≥ 3 windows.
5. **WP5: `monad-pq-node`** (WP3 + WP-DA).
   - Files (as ported): config (two-pass parse), `PqCadence`, `PqDA`, `component/spawn.rs` + clock, `router.rs` (QoS, Finalized repeats via the mcp network repeater, `ChainGate` fed `max(local Final prefix, conductor cap)`), node/async_node, finalization collector (keyed on `PqEvent::Final`, joined with `DAOutput::Resolved`), ledger (`pq_new_block`, `log_finalized`), evidence sink, `wire.rs` (Unfragmented), `main.rs`, `examples/swarm.rs`.
   - Accept:
     - `in_process` and `scenarios` tests (14.4);
     - `monad-mcp-rpc` parses the pq `config.example.toml` (a test in the pq crate calling `monad_mcp_node::config::NodeConfig` parse plus the `RpcSection`-style parse);
     - a single node finalizes at about seal time.
6. **WP6: rpc/explorer integration and latency tooling** (WP5).
   - Files: `swarm.sh`, `e2e.sh`, `examples/latency.rs`.
   - Accept:
     - `e2e.sh --swarm 5` passes the explorer checks;
     - `mcp-tx status` reports committed;
     - local p99 < 400 ms (14.6).
7. **WP7: deploy** (WP5).
   - Files: everything in section 13.
   - Accept:
     - `preflight.sh` passes after `netctl takeover`;
     - `netctl start` brings 8 nodes to `finalized` lines with cross-host agreement in `report.sh`;
     - mcp_test e2e p99 meets 14.6;
     - `netctl handback` restores the mcp units.
8. **WP8: fragmentation + ML-DSA-44 (done, opt-in).**
   - Delivered: `wire.rs` `Fragmenting`; `MlDsa44Signer`/`MlDsa44Verifier`; `[quantum] signature = "ml-dsa-44"` with dev or file keys; `PQ_SIGNATURE` in `scripts/local-config.sh`; `gen-config.sh --signature`. Stub stays the default everywhere.
   - Accepted by: the `ml_dsa` scenario tests (14.4).
   - Local runs with ml-dsa-44 (at WP8, before the later rounds; current figures in 14.6):
     - `swarm.sh 8 30`: 100 % fast path, agreement. Finalization after D is p50 2.4 / p99 4.0 ms, against 1.4 / 3.2 ms with the stub.
     - `e2e.sh --swarm 4`: tx e2e p50 ≈ 153 / p99 ≈ 228–252 ms, the same as the stub within noise.
   - Not done: the proposer header signature (section 4.3 item 3).

Dependencies:
- WP1 `da.rs` → WP-DA.
- WP1 → WP2 → WP3 → WP4.
- WP3 + WP-DA → WP5 → {WP6, WP7}.

WP-DA runs in parallel with WP1–WP3. WP2 can start once `types.rs` is fixed.

---

## 16. Deviations from the paper

| # | Deviation | Reason |
|---|---|---|
| D1 | Votes carry no chunks. "f+1 positive votes with chunks" is replaced by "f+1 positive votes and DA resolved the root". The path vote waits at most `decode_grace` for decoding before ⟨fallback, ⊥⟩ | The paper's own deployment choice: §7 (`sections/7-evaluation.tex:46`) "Votes do not carry chunks. Instead, as in Deterministic RaptorCast, each proposer sends every validator its chunks in separate packets, and validators forward enough of these packets". DA has no per-sender chunk events (section 4.3). Agreement and inclusion are unaffected (section 4.3) |
| D2 | Vote acceptance (`ln:qv:allornothing`) checks signature + completeness only | consequence of D1 |
| D3 | A positive entry also results from `Decoded(pid)` before D, provided `HeaderSeen(pid)` has arrived (`fetch_proposal` needs the header) | the `ProposalAvailability` rule (`monad-pq-chorus/src/slot/availability.rs`); "holds its symbol under r" is what the entry asserts. A root pulled via `PullRoot` before D counts too (section 4.2, `ln:qv:chunk` edge case 4) |
| D4 | Slot completion (`Finalize`) at halt; ledger finalization via `Local(PqLocalOut::Event(PqEvent::Final))` | the unchanged runtime closes on `Finalize` and drops `CommitOptimistic` data (`monad-mcp-cadence/src/runtime.rs`); matches §6 |
| D5 | No pre-participation Finalized relay, and no cumulative `FinalizedUpTo` catch-up (`paper:sections/6-conductor.tex:33`) | the runtime drops messages for unopened slots (`CadenceRuntime::handle_message`). Fixed `NopAcs` schedule + network-repeater retention of Finalized + `CapAdvance` jump stand in for both |
| D6 | Broadcasts are abandoned at halt, except Finalized (kept until cap − retention, and sent at least once) | the full argument is in section 7: after the first correct halt, finalization and halting at every correct validator use only Finalized messages. Requires `certificate_retention ≥ lag_threshold` (R7) |
| D7 | Coda keeps received messages only for each sender's two highest views (≥ view−1); messages before Coda start are buffered. So a received message of a view ≥ view−1 can be evicted once its sender is two views ahead, while the paper keeps every received message of view−1 and later (`paper:sections/5-coda.tex:67`) | bounds memory per sender against Byzantine high-view spam without limiting catch-up (section 9.1); buffering is equivalent to redelivery. Re-verify against the App. B termination proof once App. B is ready |
| D8 | Equal stake required; `strong = ⌈(n+f+1)/2⌉` for n ≠ 3f+1 | paper model is n = 3f+1 by count; mcp_test has n = 8 |
| D9 | `leader(V) = validators[(slot+V) mod n]` | the paper only says round-robin |
| D10 | Persistent memory is in memory only. A restarted node rejoins at once (cap jump), so a boot guard makes it abstain (no proposal, Vote, PathVote or Coda; Finalized allowed) from every slot whose deadline is before boot + 2 · `slots_per_window` · `slot_interval` (windows open ahead and early votes fire on their chunks) + `propose_before_deadline` + 2Δ, and from any slot not yet seen open with a deadline past that. It applies only on a restart: a `pq-booted` marker in the ledger dir, holding the genesis deadline, shows the node ran on this genesis before. It behaves as crashed for the slots it may have acted in, and forwards client txs instead of pooling them | matches the framework: `monad-mcp-node` keeps no consensus state either (`CadenceConductor::genesis` on every boot, `monad-mcp-node/src/node.rs`). The guard replaces persistence for safety only: more than f restarts within its span, or a lone validator, halt until a new genesis. Real recovery is an open decision (section 17) |
| D11 | Stub signatures by default. With `signature = "ml-dsa-44"` (opt-in, WP8), Vote and PathVote carry real ML-DSA-44 signatures. The proposer header signature is DA's 65-byte stub either way, so header-equivocation evidence is not transferable | user decision (stub default); the DA header type and layout are fixed upstream, and a 2420-byte signature does not fit a chunk packet (section 4.3 item 3) |
| D23 | Dev ML-DSA keys derived from `node_id` when no key file is configured | test networks (local, mcp_test) without key distribution; anyone can derive them |
| D12 | Authenticated channels assumed. The transport takes the claimed sender id from the frame; pq-node checks a validator frame's source address against the claimed sender's configured address (`monad-pq-node/src/transport.rs`; client `Tx` frames are exempt). That catches only senders that do not forge their source address: anyone who can send packets with a forged source, off-path too, passes it as any validator; it is not authentication | Coda/Finalized rely on authentication; `monad-wireauth` integration later |
| D13 | Conductor = `CadenceConductor<NopAcs>` fixed schedule; unsigned `CapAdvance` trusted; the paper's `FinalizedUpTo` catch-up is replaced by the network repeater + `CapAdvance` (D5). Superseded by the fixed-schedule runtime (`docs/pq-fixed-schedule.md`): no windows and no `CapAdvance`; a laggard catches up by status-driven `Finalized` serving through the gadget | user decision (signature-free ACS deferred) |
| D14 | Ledger path: Gadget is recorded as Fallback; the exact path is in `proof.rlp` | ledger enum is two-valued (`FinalizationPath`, `monad-mcp-common/src/lib.rs`); explorer unchanged |
| D15 | The proposal chaining gate follows local finalization, not conductor completion | halt-based cap would cost proposals (section 3.4) |
| D16 | DA is duplicated (`monad-pq-da`). It additionally tracks and pulls up to 3 rival roots with ≥ weak positive voters (`PullRoot`), and consensus retries `PullHeader` | upstream tracks ≤ 2 roots and pulls only the first-seen one (`monad-mcp-da/src/proposer_rc/mod.rs`), which can stall Coda input (section 4.3 item 2) |
| D22 | Vacant proposer indices are fixed ⊥ and excluded from waits, pulls and evidence | rotation vacancies (`monad-mcp-epoch/src/election/`); single node with K=5 |
| D17 | In-slot timer dedupe by once-flags and chain generations | `Timers::schedule` (`monad-mcp-cadence/src/timers.rs`) does not dedupe |
| D18 | `ReleaseChunks` at vote time (default) | DA image of "attach C to the Vote" |
| D19 | Clean set: the deterministic first-completed set | the paper allows any first set |
| D20 | Cross-validator conflicting-vote evidence is offline (vote dumps) | no evidence-gossip protocol in the paper |
| D21 | Proposers seal at D − L (planner lead), not at D − Δ | existing planner (`monad-mcp-proposing/src/planner/fixed_lead.rs`); paper §7 evaluation does the same |
| D24 | Coda keeps the first VOTE-2 *received* per sender and view (`ReceivedView::add_vote2`); the paper keeps the first *accepted* one (`paper:algorithms/coda.tex:40`) | differs only for an equivocating sender, and keeping one message per sender is a valid choice for it |
| D25 | Coda votes VOTE-1 only for the first PREPARE from `leader(view)`, once justified; the paper votes for any justified PREPARE from the leader (`paper:algorithms/coda.tex:67`) | differs only for a Byzantine leader, whose view needs no liveness |
| D27 | A slot that makes no progress retransmits less often: the gap grows from `retransmit_interval` to `retransmit_backoff_limit` (default 2Δ) and returns to `retransmit_interval` on progress | without it, every overdue open slot (up to 120) re-sends its alive set every Δ for as long as a stall lasts: 17 MB/s per node with ML-DSA-44 in the eval harness's stall scenario (n = 8, no quorum for K slots, then a heal; issue I-4 of `docs/pq-issues.md`). Earlier LAN run of the eval harness (n = 8, Δ = 50 ms, 10 ms one-way), seed 1, a 300-slot stall with ML-DSA: 6 017 → 3 326 KB/slot over the run (the stall's excess −51 %), recovery unchanged at 130 ms when the heal falls on the slot grid, but 180 ms when it falls 50 ms off it, and 914 → 1 078 ms on the `mcp_test` matrix (the first message across a heal waits for the next backed-off firing: up to `retransmit_backoff_limit − retransmit_interval` later); a 4Δ limit gives 1 989 KB/slot (−76 %) but recovery 230 ms on the grid; the other scenarios (steady LAN and `mcp_test`, loss, a cut-off minority, silent proposers, equivocation, restart and late join) are unchanged. For a slot that started before GST the model's delivery bound becomes `retransmit_backoff_limit + Δ` instead of 2Δ until its first new message after GST; slots that start after GST progress within a few Δ and never back off |
| D26 | `retransmit_interval` defaults to Δ; the model's Δ also covers waiting for the next retransmission (`paper:sections/3-model.tex:24`) | under loss, the D+Δ, D+2Δ and 5Δ bounds assume a retransmission interval well below Δ; a lower default (e.g. Δ/2) is the option |

---

## 17. Risks and open questions

Risks:
- **R1.** The Coda path at the paper's bound (D+4Δ) gives e2e ≈ 970 ms on mcp_test. Fast and typical view-1 cases are well under 1 s. Measure before tuning Δ.
- **R2.** Frame size: with stub signatures the Vote2 limit is K ≤ 19, because the stub wire does not fragment; moot while the framework caps K at 5. ML-DSA-44 configs use the fragmenting wire (WP8). Each lost fragment loses its whole message: at loss p, a 2-fragment vote arrives with probability (1−p)², and Δ retransmission covers the rest.
- **R3.** Unsigned `CapAdvance` and an unauthenticated transport. The pq source-address check does not stop spoofing: a forged UDP source address passes it, off-path too (only ingress filtering, BCP 38, would). With forged sources, f+1 or 2f+1 `Finalized(x)` make a correct node finalize or halt any x, and one `CapAdvance` makes it skip slots. With the fixed schedule the same holds for `RangeFinalized` and `Status` (R-1 in `docs/pq-fixed-schedule-findings.md`). This is inherited and accepted for testing.
- **R4.** An equivocating proposer adds DA pulls: up to `MAX_VOUCHED_ROOTS = 3` rival roots per index, each pulled every 2Δ until resolved. The cost is bounded by the existing serving quota (`monad-pq-da/src/instance_rc/serving_tracker.rs`), and the equivocation is provable (`EquivocatingHeaders`). The gadget is *not* a mitigation for a Coda-input stall, because no correct validator may halt; `PullRoot` is the mitigation.
- **R5.** The four hosts that run monad-bft and bind 8002 (README) constrain pq exactly as they constrain mcp.
- **R6.** `decode_grace` shifts the worst-case timely bounds by g: adoption D+2Δ+g, Coda view 1 D+4Δ+g, e2e ≈ 1045 ms on mcp_test at g = 75. It applies only when ≥ weak positive voters withhold chunks. Measure; lower g if Byzantine-free runs never hit it.
- **R7.** After halt, Finalized lives only `certificate_retention` slots past the cap. A node lagging by more than that, but by less than `lag_threshold`, would depend on the paper's never-abandon rule. The config check enforces `certificate_retention ≥ lag_threshold`.
- **R8.** n ≡ 0 (mod 3) weakens the decode guarantee from weak holders (section 4.3 item 4). Config load warns.

Open questions (human decision):
- **O1.** Should `release_chunks = "receipt"` (paper §7 evaluation) be the mcp_test default? It lowers decode latency but drops the deadline-gated forwarding Chorus uses.
- **O2.** How should Gadget-path finalizations appear in explorer stats: as Fallback (current choice) or as Fast? A third ledger variant needs explorer and rpc code changes.
- **O3.** Should `PathVote` evidence (`ledger_proof = "path-votes"`) stay on once ML-DSA sizes apply (about 16 KB per block)? In the local 4-node e2e run, the ledger grew by about 10 % over the stub (30.2 vs 27.5 MB for about 680 blocks).
- **O4.** Restart recovery: persist own signed votes, path votes and Coda state (D10), or keep the boot guard and its limits (more than f restarts within its span halt the chain).

## 18. Rollback

Everything is additive: new crates and a new deploy dir. On mcp_test, `netctl.sh handback` stops the `monad-pq-*` units and restarts `monad-mcp-*` with their untouched configs. Local rollback is deleting `monad-pq-*` and reverting `Cargo.lock`.
