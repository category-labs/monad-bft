# PQ Node Components & API: interface report

> This report predates the rewrite of Cadence, Coda and the Conductor on 2026-12-21. For those three, `findings.md` is current.

## 1. Summary

- `monad-pq-api`: the contract. One Input/Output enum pair per component, plus `Component` (`monad-pq-api/src/lib.rs:103-131`), `SlotLifecycle`, `PersistCommand` and RLP for chain/state sync. A metablock is `Lanes<Entry>` (`Entry::Included(pid) | Excluded`, `monad-pq-api/src/lib.rs:54-62`), encoded with mcp's `Lanes` codec; mcp types are reused (`Electorate` over `Arc<ValidatorData>`, `keccak256` from mcp-ledger, `ValidatorMap`, derived `LogRecord` RLP).
- `monad-pq-cadence`: Quantum Chorus slot instances (Alg. 1), the fixed slot schedule in place of a conductor (a gate that opens and declines slots by the clock and a book of declined slots; `docs/pq-fixed-schedule.md`), Coda as the fallback, and persistence of the slot records and the own range messages.
- `monad-pq-coda`: Coda (Alg. 2), signature-free view-based agreement, standalone.
- The former `monad-pq-components` is split into one crate per component: `monad-pq-da` and `monad-pq-proposing` (adapters over mcp; Proposing adds tx forwarding), `monad-pq-sync` (Chain Sync, State Sync and the stake-weighted vote counting in `quorum.rs`), and the placeholders `monad-pq-translation`, `monad-pq-ledger`, `monad-pq-epoch` and `monad-pq-discovery`. `monad-pq-test-util` holds dev-only test helpers.
- `monad-pq-net`: Network (ser/de, loopback, repeater, recipients) and the UDP Transport (mcp frame plus kind-7 fragments).
- `monad-pq-node`: the node (one router arm per edge, file stores, the mcp ledger dir, the binary). Exercised by 225 tests, including 22 sim scenarios, and by `scripts/e2e.sh` at n = 1, 4 and 8, with kill -9 restarts at n = 4 and 8 (§9).
1. Certificates are local vote counts and cannot be transferred (F-cert-local). Only the counter can form one; a laggard accepts f+1 (P-cs-f1). Every quorum and f+1 is stake-weighted (stake > floor(2T/3) and > floor(T/3)); "2f+1" read as n − f is the equal-stake case, argued, not proved, for n ≠ 3f+1 (F-quorum, P-quorum, F-coda-stake).
2. One `SlotLifecycle` stream carries four meanings, and each consumer maps it to a different cap (F-lifecycle-map, F-repeat). Ledger has no Lifecycle input (F-ledger-lifecycle).
3. DA and Proposing have no Epoch input. By code reading, DA would panic at the next epoch, and forwarding also fixes its handle at construction (F-epoch-inputs).
4. Chain Sync commits slots without Cadence but has no Commit output (F-cs-path). The router derives Proposing's settle from BlockEntry by tracking state (F-cs-settle). BlockEntry lacks deadline, commit time and path (F-ledger-meta).
5. Resolved: a node more than `live_to_statesync` (3000) slots behind state-syncs to a quorum-voted (slot, root, R) and anchors Chain Sync there, which pulls every slot after it (F-cs-jump). Lags below that are Chain Sync's, whose reach is now 3000 and retention 4000 (F-cs-reach).
6. `ChorusDAEvent` carries no chunks and no holder count, so "f+1 positive ⇒ decodable" breaks (F-da-wait, P-no-chunks). `ProposalResp` now carries the proposer's `SignedProposalHeader` (and `DAOutput::Resolved` the header), so one response is checked against its pid (resolved, F-cs-proposal-check).
7. The persistence trait states no output gate and no serialization bound; it also lacks an end-of-recovery call, a per-node sync barrier and "at least once" replay (F-persist-gate, F-cs-persist, F-recover-done, F-persist-log, F-recover-replay).
8. Transport jobs the page lists but does not specify are load-bearing for PQ: fragmentation (F-pq-datagram) and sender authentication (F-sender-auth, F-cadence-unsigned).
9. The page has no place for tx routing policy. Before `ProposingOutput::Forward`, a laneless validator held direct-UDP txs for up to 2.86–2.98 s at n = 8; in the final runs the max is 385 ms (F-prop-forward, F-udp-laneless).

Ids `F-*` (interface) and `P-*` (paper deviation) index `findings.md`; code carries `deviation(<id>)` tags. The interface under test is `notion-snapshot.md`. Paths are relative to the repository root; bare `router.rs:N` means `monad-pq-node/src/router.rs`. Paper paths are relative to `~/tmp/mcp-paper/pq-cadence/`.

## 2. Master table

Legend: ✓ worked as specified · + added · − missing · ∅ unused · Δ changed · ▢ placeholder boundary.

| Component | ✓ Worked | + added / − missing (concrete) | ∅ Unused | Δ Changed | ▢ Placeholder |
|---|---|---|---|---|---|
| Network | Send/FromWire/Lifecycle/Epoch; loopback; repeater; ser/de | − a node-id-only recipients type (F-net-recipients) | `Opened`, `Completed`, `ExecAgreed` (F-repeat) | `Received(Inbound<M,_>)` (F-received-type); repeats end at `CapAgreed` (F-repeat); `W: Clone+PartialEq` (F-wire-bounds) | in-memory `W` for the sim |
| Transport | ToWire/FromWire/Peers/Epoch | + kind-7 `Fragment`, exercised by the e2e restart catch-up (F-pq-datagram, F-binary-persist); + self-claimed Tx exemption (F-rpc-self-sender); − channel auth (F-sender-auth) | `LinkLatency`, `WirePriority` (F-transport-unused) | membership read at `slots().start` (F-membership) | mcp UDP frame (F-compat); stub signatures (ML-DSA sizes computed, not run); no pacing (F-pq-datagram); no rate limit (none in `monad-pq-net/src`) |
| Peer Discovery | `Peers` → Transport (E1) | − a wire route for `PeerDiscoveryMessage` (F-disc-path) | `Message`, `Epoch`, `Send` (F-disc-static) | — | static table |
| Cadence | all page inputs/outputs | + `CommitPath::ChainSync` (F-path-sync); + `PersistKey::Conductor` (F-persist-key); − `Finalized` output (F-finalized-edge); − Coda view (F-coda-view-hidden) | `RepeatUntil::Commit`, cert `signers`, Coda `Abandon` (F-cadence-unused) | `Path`→`CommitPath` (F-path); no CapAdvance or conductor message (F-conductor-cap, F-no-conductor-msg) | NopAcs; stub signatures |
| DA | Command/Consensus/Resolved; `Propose` (option 1) | − `Epoch` (F-epoch-inputs); − holder count / re-query (F-da-wait, F-da-cap) | `CapAgreed` | signed header, chunks and pull as one `DAMessage` in and out (F-da-v2); `Pin` and `Halt` as the only commands (F-pin); prunes at `ExecAgreed` (F-lifecycle-map) | mcp-da stub crypto; persists nothing, so it replays nothing after a restart: a restart of all validators can stop the chain for good (F-da-replay) |
| Proposing | Tx, Lifecycle, `Propose(scope, bytes)` | + `Forward(Outbound<Tx>)` (F-prop-forward); − `Epoch` (F-epoch-inputs); − scheme in output (F-prop-unused) | `LinkLatency`, `ProposingTicket`, path (F-prop-unused, F-prop-path) | `Finalized` derived from Cadence Commit (F-finalized-edge) and, for Chain-Sync slots, from BlockEntry (F-cs-settle); chaining gate at `CapAgreed` | mcp fixed-lead planner and mempool |
| Chain Sync | Commit+Resolved → ordered `BlockEntry`; votes and cert; Req/Resp pull, exercised by the catch-up scenario and e2e restart | + `Anchor` (F-cs-jump, added); − Commit output (F-cs-path); − anchor in `MetablockResp` (F-cs-anchor); − slot cap per `MetablockResp` (F-lanes-cap) | Lifecycle except `CapAgreed` (F-cs-lifecycle); `out_of_reach()`, `committed_via_chain_sync()` have no caller | votes at the metablock tip (F-cs-vote-point); f+1 (stake > floor(T/3)) validation (P-cs-f1); proposals checked against the header (F-cs-proposal-check); stake-weighted counting (F-count-not-stake); vote refresh (F-cs-repeat); dense log (F-cs-dense) | — |
| Translation | BlockEntry → Block | − deadline, commit time, path (F-ledger-meta) | — | — | identity merge |
| Ledger/Execution | Block/ApplyState/Executed | − `Lifecycle` (F-ledger-lifecycle) | — | `ExecState.slot`→`cap` (F-execstate-cap) | keccak root chain; state copy = root (F-ledger-placeholder) |
| State Sync | votes, gated StateCert, Req/Resp, ApplyState | + sender/recipients (F-statesync-sender); + `chain_hash`, + `Anchor` output (F-cs-jump, added); − ExecAgreed repeat (F-ss-repeat) | Lifecycle except `ExecAgreed` (F-ss-unused) | `StateVote{slot, state_root, chain_hash}`, slot inclusive (F-statevote); sync mode at 3000 / hand-off at 2000 (F-cs-jump); latest response per peer (F-ss-resp) | validators-only whitelist |
| Epoch | `Sealed` once | − slot-free membership (F-membership) | `Lifecycle`, `Executed` (F-epoch-static) | — | static staking |
| RPC | Tx over the mcp frame (E18 = E6), incl. to its own validator (confirmed by run) | − own sender id (F-rpc-self-sender); − routing policy home (F-prop-forward) | E17 has no in-node consumer (F-e17) | — | separate mcp-rpc process (F-compat) |
| Persistence | `Persist`/`Forget`, `recover(K,V)` | + `recovered(now)` (F-recover-done); − output gate in the trait (F-persist-gate); − serialization bound (F-cs-persist); − replay contract (F-recover-replay); − sync barrier (F-persist-log) | 7 of 10 components persist nothing | output gate per node step with group commit (F-persist-gate, F-persist-log); custom `PersistK` (F-persist-key) | append-only checksummed log per component with nonce sync markers (F-persist-log) |
| Full node | — | − not built (`monad-pq-node/src/node.rs:183-189`: "todo: a full node", and startup requires a validator); a full node cannot "receive" certs (inference from F-cert-local) | — | — | — |
| Hiding | — | − not built; no `dec_shares` in `BlockEntry` | — | — | — |

## 3. Edge table

Status values: as specified · adapted (exists, but its type or meaning changed) · unused (routed, but never produced or read) · added (not on the page) · missing (needed, absent from the API). nd = not drawn.

| Edge | From → To : label | Status | Router arm | Finding |
|---|---|---|---|---|
| E1 | Discovery → Transport : Peers | as specified (once) | 173-174 | F-disc-static |
| E2 | Transport → Network : FromWire | as specified | 160-163 | F-node-input |
| E3 | Network → Transport : ToWire | adapted (always `Recipients::Nodes`) | 186-190 | F-net-recipients |
| E4 | Network → Cadence : Received | adapted (`Inbound<M>`) | 195-199 | F-received-type |
| E5 | Network → DA : Received | adapted (`SignedHeader`, `Chunk`, `Pull` → `DAInput::Message(DAMessage)`) | 200-207 | F-da-v2 |
| E6 | Network → Proposing : Tx | as specified | 208-217 | F-e17 |
| E7 | Proposing → DA : Propose | adapted (the router supplies the scheme) | 322-333 | F-prop-unused |
| E8 | Cadence → DA : DACommand | adapted (mcp-da has two commands, `Pin` and `Halt`) | 256-259 | F-pin |
| E9 | DA → Cadence : DAEvent | as specified, but insufficient | 283-286 | F-da-wait, F-da-cap |
| E10 | Cadence → Proposing : Finalized | adapted (derived from Commit) | 267-270 | F-finalized-edge |
| E10' | ChainSync → Proposing : Finalized(.., ChainSync) | added (router derives it from a BlockEntry with no Commit seen; stateful router) | 114-127, 136-148 | F-cs-settle |
| E11 | Cadence → ChainSync : Commit | as specified (replayed on recovery) | 271-273 | F-recover-replay |
| E12 | DA → ChainSync : Resolved | as specified | 287-295 | F-da-adapter |
| E13 | ChainSync → Translation : BlockEntry | as specified (lacks metadata) | 353-356 | F-ledger-meta |
| E14 | Translation → Ledger : Block | as specified | 365-366 | — |
| E15 | Ledger → StateSync : Executed | adapted (`ExecState.cap`) | 373-374 | F-execstate-cap |
| E16 | StateSync → Ledger : ApplyState | as specified (followed by `Anchor` to Chain Sync) | 397-400 | F-cs-jump |
| E17 | Ledger → RPC : exec state | unused (Observer only) | 379-381 | F-e17 |
| E18 | RPC → Proposing : Tx | adapted (is E6; no arm of its own) | 208-217 | F-e17, F-rpc-self-sender |
| E19 | ChainSync → Cadence : ChainCert | adapted (local cert) | 349-352 | F-cert-local |
| E20 | StateSync → Cadence : StateCert | adapted (pass-through) | 393-396 | F-statecert |
| E21 | Ledger → Proposing : ProposingTicket | unused (ignored) | 375-376 | F-prop-unused |
| E22 | Ledger → Epoch : Executed | unused (static epoch) | 377-378 | F-epoch-static |
| nd | Cadence → Network, DA, Proposing, ChainSync, StateSync, Epoch : Lifecycle | adapted (each consumer maps it) | 238-250 | F-lifecycle-map, F-repeat |
| nd | Cadence → Ledger : Lifecycle | missing | 251-252 (comment) | F-ledger-lifecycle |
| nd | Epoch → Network, Transport, Discovery, Cadence, ChainSync, StateSync : EpochHandle | as specified | 404-420 | F-membership |
| nd | Epoch → DA, Proposing : EpochHandle | missing (handle only at construction) | 417-418 (comment) | F-epoch-inputs |
| nd | Transport → Proposing : LinkLatency | unused (never produced) | 164-167 | F-transport-unused |
| nd | Discovery ↔ Network : PeerDiscoveryMessage | missing (no `AppMessage` variant or frame kind) | 175-176 (`match {}`) | F-disc-path |
| nd | Cadence, DA, ChainSync ↔ Network : Send/Received | as specified (diagram note) | 218-222, 233-237, 296-312, 344-348 | — |
| nd | StateSync ↔ Network : Send/Received | adapted (sender/recipients) | 223-227, 388-392 | F-statesync-sender |
| nd→add | Proposing → Network : Forward(Outbound<Tx>) | added (the diagram note lists Proposing; the page has no Send) | 334-338 | F-prop-forward, F-udp-laneless |
| add | Cadence → Observer : Lifecycle, SpeculativeCommit, Commit | added (ledger dir deadline, fast time, path) | 253-254, 260-265, 274-276 | F-ledger-meta, F-speculative-unused |
| add | ChainSync → Observer : BlockEntry | added (ledger dir) | 357-358 | F-ledger-meta |
| added | StateSync → ChainSync : `Anchor{slot, chain_hash}` | after ApplyState, and for State Sync's first Executed since boot | router.rs `route_state_sync` | F-cs-jump |
| proposed | ChainSync → Proposing/Observer : `Committed(slot, metablock)` | missing (router workaround E10'; the ledger dir infers the path from a missing Commit) | — | F-cs-path, F-cs-settle |
| proposed | Cadence → Network : `Abandon{slot, below_view}` | missing (Coda's Abandon is dropped) | — | F-coda-abandon, F-cadence-abandon |
| proposed | Cadence → (consumer) : SpeculativeCommit | missing consumer | 260-265 | F-speculative-unused |

## 4. Per-component detail

### Network (`monad-pq-net/src/network.rs`, `monad-pq-net/src/repeater.rs`)
- **Worked:** ser/de, loopback (Coda needs a node's own broadcasts delivered back to it, P-coda-self), the repeater, recipients to node ids.
- **Changed:**
  ```rust
  pub enum NetworkOutput<M, W> { ToWire(WireOutbound<W>), Received(Inbound<M, NodeId>) } // F-received-type
  pub enum AppMessage<C> { Cadence(C), SignedHeader(SignedHeaderMsg), Chunk(Dissemination), Pull(Pull),
                           Tx(Tx), ChainSync(ChainSyncMessage), StateSync(StateSyncMessage) }   // F-da-v2
  ```
  - Repeats of slot s end at `CapAgreed{cap > s}`, for both `RepeatUntil` variants (`monad-pq-net/src/network.rs:86-89`, `monad-pq-net/src/repeater.rs:19-30`; F-repeat, P-repeat-alive).
  - A message may carry a repeat key; a keyed send replaces the pending repeats with the same key and recipients, and those of the same kind and recipients that lie inside it. Cadence keys its range messages, so a run of declined slots has one live message (`monad-pq-api/src/network.rs`, `monad-pq-net/src/repeater.rs`; F-repeat-supersede, F-range-scope).
  - `WireOutbound` keeps `Recipients::Validators`, which Network never emits (F-net-recipients).
  - The in-memory `W` needs `Clone + PartialEq` (F-wire-bounds).
- **Unused:** `Opened`, `Completed`, `ExecAgreed`.
- **Missing:** a Discovery variant (F-disc-path); abandon by Coda view (F-cadence-abandon).
- **Evidence:** the loss scenarios' repeater-off control fails (§9).

### Transport (`monad-pq-net/src/transport/`, `monad-pq-net/src/wire.rs`)
- mcp frame, byte-identical for kinds 1-4 (F-compat). The kinds diverge at 5: DA's signed header message is mcp's kind 5 and kind 8 here (F-pq-kinds). A leanSig signed header crosses as two kind-7 fragments.
- Kind-7 fragments `[sender][7][msg_id u64][index u16][count u16][inner kind][bytes]`, at most 64 KiB and 46 fragments (`monad-pq-net/src/wire.rs:49-57`; F-pq-datagram). Exercised on UDP by the restart catch-up: about 30 slots of `ProposalResp` with no MTU drops (F-binary-persist). Signatures are stubs, so ML-DSA-sized traffic itself was not run.
- Self-claimed Tx frames are accepted (`monad-pq-net/src/transport/mod.rs:186-194`; F-rpc-self-sender, confirmed by run).
- **Unused:** `LinkLatency`, `WirePriority` (F-transport-unused).
- **Placeholder:**
  - The sender is the claimed id, checked for membership only (`monad-pq-net/src/transport/mod.rs:166-171`; F-sender-auth).
  - Membership is read at `slots().start` (`monad-pq-net/src/transport/mod.rs:206-217`; F-membership).

### Peer Discovery (`monad-pq-discovery/src/lib.rs`)
- Static table; `Peers` is emitted once.
- `PeerDiscoveryMessage` is uninhabited (`monad-pq-api/src/discovery.rs:30`), and `Send` is routed through `match {}` (F-disc-static, F-disc-path).

### Cadence (`monad-pq-cadence`)
- **Worked:** the page's Input/Output; Lifecycle origin (F-lifecycle-origin; a halt in an instance or in the book → `Completed`).
- **Changed or added:**
  ```rust
  pub enum CommitPath { Fast, Coda, HaltingGadget, ChainSync }        // F-path, F-path-sync (monad-pq-api/src/lib.rs:89-97)
  pub enum PersistKey { Slot(Slot), Conductor }                        // F-persist-key (monad-pq-cadence/src/persist.rs:29-39)
  pub enum PersistValue { Slot(SlotPersist), Conductor(ConductorPersist { agreed_cap, own: OwnRanges }) }
  pub struct CadenceConfig { credential, delta, schedule: Schedule { genesis_deadline, slot_interval, lead },
      concurrency, clock_skew, book_window }                            // F-cadence-config
  ```
  - Slots follow the fixed slot schedule: slot s opens at `D_s − lead` behind a gate of width `concurrency`, and is declined with an all-⊥ vote at `D_s` if it is not open. Declined slots are held in a book of interval sets and decided there. There is no window agreement (F-conductor-cap; `docs/pq-fixed-schedule.md`).
  - `CadenceWireMsg` = Vote, PathVote, Finalized, Coda, RangeVote, RangePathVote, RangeFinalized. A range message encodes its sender's all-⊥ vote, all-fast-⊥ path vote or empty Finalized for a run of slots. There is no conductor message and no CapAdvance (F-no-conductor-msg, F-conductor-cap).
  - The own ranges are persisted with the agreed cap; a restart needs no boot guard (F-persist-key, F-fixed-schedule-restart).
  - The book weighs the validator set of the epoch at start (F-book-validators).
  - The StateCert input is a pass-through (`monad-pq-cadence/src/runtime.rs:160-165`; F-statecert).
- **Unused:** listed in F-cadence-unused (`Abandon` dropped at `monad-pq-cadence/src/slot/chorus.rs:754`).
- **Missing:**
  - The Coda view on Commit (F-coda-view-hidden).
  - Recipients sized by the slot's own epoch (`monad-pq-cadence/src/runtime.rs:216-223`; F-epoch-recipients).
- **Gaps that touch the API:**
  - The DA wait (F-da-wait, F-pin, F-da-cap, F-da-replay).
  - Unsigned Finalized/Coda (F-cadence-unsigned). The guards for this are mutation-tested (F-dedup-first, F-cadence-byzantine-tests).
  - Repeat interval vs the Coda timeout (F-coda-repeat-interval).
  - Lanes are capped at 5 (F-lanes-cap-cadence).

### Coda (`monad-pq-coda`, inside Cadence)
- `CodaOutput { Broadcast, Abandon { below_view }, Decide, PersistChanged }` (`monad-pq-coda/src/lib.rs:96-106`).
- Thresholds are stake-weighted: `CodaConfig` holds `Arc<ValidatorData>`, quorum is stake > floor(2T/3), small is stake > floor(T/3) (`monad-pq-coda/src/lib.rs:66-83`; F-coda-stake). View-change condition 3 sums per-entry stake capped at floor(T/3) (P-coda-stake-cond3). The leader stays round-robin by index, so many light Byzantine validators can hold consecutive views; latency only (F-coda-leader-count).
- Persist is one whole value (F-coda-persist); recovery takes all of it at once (F-coda-recover).
- `Decide` is not re-emitted after a crash (F-coda-decide-lost).
- Abandon by view (F-coda-abandon); one deadline per view (F-coda-timer).
- Bounded stores: F-coda-echo-cap, F-coda-future-dos.
- `Ord` is hand-written because `ProposalId` has none (F-coda-pid-ord).

### DA (`monad-pq-da/src/lib.rs`)
```rust
pub enum DAInput  { Message(Inbound<DAMessage, NodeId>) /* F-da-v2 */,
                    Lifecycle(SlotLifecycle), Command(Slot, ChorusDACommand),
                    Propose { scheme: Scheme, proposal: Proposal<Bytes> } }
pub enum DAOutput { Consensus(Slot, ChorusDAEvent),
                    Resolved { scope, header: SignedProposalHeader, message: Option<Bytes> },  // Err(InvalidEncoding) → None (F-da-adapter); header: F-cs-proposal-check
                    Send(DAOutbound /* Outbound<DAMessage, Vec<NodeId>> */) /* F-da-v2 */ }
```
- `to_mcp_for_da` maps ExecAgreed → mcp CapAdvance and drops CapAgreed (`monad-pq-api/src/lifecycle.rs:40-48`; `monad_pq_da::check_proposal` (`monad-pq-da/src/lib.rs:151`) checks a pulled proposal against its header: `Matches` | `Mismatch` | `Unverifiable`; test `da_prunes_at_exec_agreed_not_cap_agreed`).
- **Missing:**
  - `Epoch` (`monad-pq-da/src/lib.rs:56-58`). By code reading, the `expect`s at `monad-mcp-da/src/runtime.rs:219-225` would panic at the next epoch (F-epoch-inputs).
  - A `Decodable` signal and a re-query command (F-da-wait, F-da-cap).
- **Commands:** mcp-da has `Pin`, without which nothing is pulled, and `Halt`, which drops the other pins of a halted slot (F-pin).

### Proposing (`monad-pq-proposing/src/lib.rs`)
```rust
pub enum ProposingOutput {
    Propose(ProposalScope, Bytes),          // option 1
    Forward(Outbound<Tx>),                  // added, F-prop-forward (monad-pq-api/src/proposing.rs:37-42)
}
pub struct ForwardConfig { me, epoch: EpochHandle, lead, margin_slots, horizon, recent } // monad-pq-proposing/src/lib.rs:51-63
```
- **Forwarding** is opt-in (`with_forwarding`, wired at `monad-pq-node/src/node.rs:207-212`):
  - A node holding any lane in the window [first unsealed slot, + `margin_slots`] admits the tx.
  - Otherwise it forwards to the proposer that holds a lane for the most consecutive slots within `horizon`.
  - A tx that has been forwarded before is admitted, never dropped (`monad-pq-proposing/src/lib.rs:165-189`).
- `Finalized(Slot, Lanes<bool>, CommitPath)` is derived by the router from a Cadence Commit (F-finalized-edge) or a Chain-Sync BlockEntry (F-cs-settle). The path is reduced to Fast | Fallback and only logged (F-prop-path).
- **Unused:** `LinkLatency`, `ProposingTicket`, `VoteReceived` (F-prop-unused).
- **Missing:**
  - `Epoch`, which both the planner and `ForwardConfig.epoch` take at construction. That the planner would stop proposing at the next epoch is from code reading, not run (F-epoch-inputs).
  - The scheme in the output.

### Chain Sync (`monad-pq-sync/src/chain_sync/`)
- **Decisions:**
  - The log is dense from slot 0 (F-cs-dense).
  - Votes are taken at the metablock tip (F-cs-vote-point).
  - Echoes above the tip (F-cs-echo-above).
  - Votes are counted by stake; the lag trigger is f+1 (stake > floor(T/3)), with a single responder per span (F-cs-lag-trigger, F-count-not-stake).
  - Pulled data is buffered until an f+1 cap (F-cs-anchor, P-cs-f1).
  - A `Some` proposal is accepted when `ProposalResp`'s header is authentic and the bytes re-encode to its pid; only an `Unverifiable` (hollow) header falls back to identical answers of stake > floor(T/3). `None` needs the same stake of answers (F-cs-proposal-check, F-cs-none).
  - A vote-refresh timer (F-cs-repeat).
  - Only CapAgreed is read from Lifecycle (F-cs-lifecycle).
- **Persisted** (also in the binary, `monad-pq-node/src/lib.rs:57`):
  ```rust
  pub struct LogRecord { pub metablock: Metablock, pub via_sync: bool,
                         pub chain_hash: Option<ChainHash>, pub proposals: Option<Lanes<Emitted>> } // monad-pq-sync/src/chain_sync/mod.rs:109-119, F-cs-persist; Emitted: the lane's bytes with the proposer's header
  ```
- **Missing:** a Commit output (F-cs-path; router workaround F-cs-settle), anchor and size bounds on `MetablockResp` (F-cs-anchor, F-lanes-cap). (`ProposalResp` carries the proposer's signed header, F-cs-proposal-check.)
- **No callers:** `out_of_reach()` and `committed_via_chain_sync()` (`monad-pq-sync/src/chain_sync/mod.rs:280-296`) are not called anywhere in the node (F-cs-reach).
- A record without a chain hash freezes the log (F-cs-anchor-lost). Recovery must come before any input (F-cs-recover-order).

### Translation
Identity merge, `ExecutionBlock { slot, chain_hash, lanes: Vec<ExecutionLane{lane, pid, payload: Option<Bytes>}> }` (`monad-pq-api/src/translation.rs:33-46`). It carries no metadata (F-ledger-meta).

### Ledger/Execution (`monad-pq-ledger/src/lib.rs`)
- `ExecState { cap, state_root }` (F-execstate-cap).
- Placeholder root chain, buffering, PersistK = cap (F-ledger-placeholder).
- No Lifecycle (F-ledger-lifecycle).
- E17 goes to the Observer (F-e17).

### State Sync (`monad-pq-sync/src/state_sync.rs`)
```rust
pub enum StateSyncInput  { Epoch(EpochHandle), Lifecycle(SlotLifecycle), Executed(ExecState),
                           Received(Inbound<StateSyncMessage, NodeId>) } // F-statesync-sender
pub enum StateSyncOutput { Send(Outbound<StateSyncMessage>), StateCert(StateCert), ApplyState(ExecStateData) }
pub struct StateVote { pub cap: Slot, pub state_root: StateRoot }        // F-statevote
```
- The cert needs a quorum of stake and is gated on the node's own root (F-ss-gate).
- The latest response is kept per peer; it applies once validators with a quorum of stake voted its (cap, root) (F-ss-resp).
- No ExecAgreed repeat (`monad-pq-sync/src/state_sync.rs:39`; F-ss-repeat).
- Persists nothing (F-ss-unused).

### Epoch, RPC, Persistence, Full node, Hiding
- **Epoch:** static; `Sealed` once (F-epoch-static).
- **RPC:** the mcp-rpc process over the Tx frame (F-compat, F-e17, F-rpc-self-sender).
- **Persistence:** §5.14.
- **Full node:** not built (`monad-pq-node/src/node.rs:183-189` requires a validator).
- **Hiding:** not built.

## 5. Cross-cutting ordering and ownership problems

### 5.1 Who emits ChainCert / StateCert
- **Problem:** the page leaves open who forms certificates. A PQ "strong QC" is a count, not an object (F-cert-local).
- **Chose:** Chain Sync forms `ChainCert` and State Sync forms `StateCert` (gated on its own root, F-ss-gate). Cadence turns them into `CapAgreed`/`ExecAgreed` without re-counting (`monad-pq-cadence/src/cadence.rs:183`, `monad-pq-cadence/src/runtime.rs:160-165`; F-statecert, F-cadence-unused).
- **Why:**
  1. A PQ cert names its signers but carries no signatures, so a cert received from elsewhere could not be checked. Only the component that received and counted the votes can form one.
  2. A cert is useful only once checked against local state. Chain Sync holds this node's R at the cap; State Sync holds its own root at that cap (F-ss-gate).
  3. Otherwise Cadence would have to hold chain and state votes, their echo and refresh rules, and the hash chain.
- **Consequence:** a ChainCert above the local tip halts slots Cadence never finalized, and Chain Sync commits them (F-cs-path).
- **API should say:** certs are formed by the vote-owning component. They are local values, not messages, and `signers` is informational.

### 5.2 SlotLifecycle: origin and consumer mapping

| Event | Origin (Cadence) | Network | DA | Proposing | ChainSync | StateSync | Epoch | Ledger |
|---|---|---|---|---|---|---|---|---|
| `Opened{slot, deadline}` | the gate of the fixed schedule opens the slot, or the book materializes a declined slot; none for a slot declined and decided empty (F-lifecycle-origin) | ∅ | opens slot | mcp Opened | ∅ | ∅ | ∅ | no input |
| `Completed{slot}` | local halt, a quorum of stake in matching Finalized, in the slot instance or in the book of declined slots | ignored (F-repeat) | mcp Completed | mcp Completed | ∅ (F-cs-lifecycle) | ∅ | ∅ | no input |
| `CapAgreed{cap}` | ChainCert above the last one (F-conductor-cap) | ends repeats | dropped (F-lifecycle-map) | chaining gate; prunes forwarding deadlines | prunes votes | ∅ | ∅ (F-epoch-static) | no input (F-ledger-lifecycle) |
| `ExecAgreed{cap}` | StateCert, monotone (F-statecert) | ∅ | prune (mcp CapAdvance) | ∅ | ∅ | prunes votes (F-ss-unused) | ∅ | no input |

- **Problem:**
  - Reused mcp components know one cap (`monad-pq-api/src/lifecycle.rs:40-58`).
  - The repeater cannot stop at Completed, because a laggard still needs a halted slot's messages (P-repeat-alive).
  - `RepeatUntil::Commit` has no PQ meaning (F-repeat).
  - `CapAgreed` is not replayed after a restart (F-cap-not-replayed).
- **Chose:**
  - Cadence is the only origin of all four events. Each consumer maps them itself (`to_mcp`, `to_mcp_for_da`).
  - The repeater, Proposing and Epoch use `CapAgreed`.
  - DA prunes at `ExecAgreed`, so laggards can still pull chunks after `CapAgreed` (F-lifecycle-map).
- **API should say:**
  - For each event: its origin, that it is monotone, and whether it is replayed.
  - `CapAgreed` = "consensus may stop, repeats may end".
  - `ExecAgreed` = "data may be pruned".
  - `Completed` is local and ends nothing on the wire.

### 5.3 DA vs Proposing ownership of Propose (option 1 vs 2)
- **Problem:** the page offers two `ProposingOutput` shapes: option 1, `Propose(ProposalScope, Bytes)`, and option 2, `Propose(FirstHopDissemination)`. DA's `Propose` input carries the comment "could move to proposing component".
- **Chose:** option 1. Proposing emits bytes; DA owns encoding, signing and first-hop dissemination (`monad-pq-api/src/proposing.rs:35-42`).
- **Why option 1:**
  - mcp-da is reused unchanged: DA builds the signed header and the first-hop disseminations from `DAInput::Propose` (F-equivocation-untested), and nothing is lost compared with mcp-node, whose DA also passes no send order (F-da-adapter).
  - Option 2 would move the encoder and the proposer's signing key into Proposing.
- **Gaps:** the scheme is not in the output, so the router supplies it (`router.rs:322-333`; F-prop-unused).
- **Evidence:** option 1 did not block Byzantine testing. An equivocating proposer was built test-only with a wrapping `Router` and a twin `Da` holding the same credential. That needed no API change (F-equivocation-untested, resolved).
- **API should say:** option 1, with `scheme` in `ProposingOutput`.

### 5.4 Merging the DA message types
- **Problem:** the page splits `Chunk`, `ChunkHeader` and `ChunkPull` across `AppMessage`, `DAInput` and `DAOutput`, with "todo: merge these da message types".
- **Chose:**
  - `AppMessage` has the three wire messages of mcp-da: `SignedHeader(SignedHeaderMsg)`, `Chunk(Dissemination)` (chunks under an unsigned header, one packet each) and `Pull(Pull)`.
  - DA takes and gives one `DAMessage` over the three: `DAInput::Message(Inbound<DAMessage, NodeId>)` and `DAOutput::Send(DAOutbound)`, where `DAOutbound = Outbound<DAMessage, Vec<NodeId>>` (F-da-v2, which supersedes F-da-merge).
- **Why:** mcp-da separates the signed header from the chunks, because a post-quantum proposal signature (leanSig) does not fit a chunk's packet. A lane's first signed header admits its proposal; DA tracks nothing of a proposal it has not admitted or been told to pin (F-pin).
- **API should say:** the three wire messages, one DA message type over them, recipients as node ids.

### 5.5 None-proposal verification; pid and timestamp in ProposalResp
- **Problem:** the pid commits to the header's scheme and length, and the header's authenticity to its signature; the page's `ProposalResp` has neither, so one response cannot be checked by re-encoding (F-cs-proposal-check; test `a_proposal_matches_its_header` in `monad-pq-da`). The header has no `unix_ts` any more (F-da-v2).
- **Resolved:** `ProposalResp` carries the proposer's `SignedProposalHeader` and `DAOutput::Resolved` carries the header, so Chain Sync can serve it. `check_proposal` (`monad-pq-da/src/lib.rs:151`) returns `Matches` (one response suffices for `Some`), `Mismatch` (the responder is marked failed) or `Unverifiable` (a hollow sim-only header; then identical answers of stake > floor(T/3), as before).
- **Chose for `None`:**
  - Accept on answers of stake > floor(T/3) (f+1 at equal stake) (F-cs-none).
  - A server answers `None` only for a proposal it resolved invalid, and stays silent when it lacks the data.
- **Why:** if a server without the data answered `None`, f+1 nodes that merely lack the data would certify a `None`. With silence, f+1 matching answers include a correct server that resolved the proposal. The page's "broadcast invalid vote" is then unnecessary.
- **API should say:** `ProposalResp` carries the `SignedProposalHeader` (done in the tree), so one response suffices for `Some`. `None` keeps the f+1 stake threshold.

### 5.6 Completion at halting vs Commit
- `Commit` precedes `Completed` (`monad-pq-api/src/cadence.rs:39-40`).
- A slot halted by a ChainCert gets no Cadence Commit; Chain Sync commits it (F-cs-path, F-path-sync).
- The router settles such slots in Proposing (`router.rs:114-127`; F-cs-settle). It keeps a set of slots Cadence committed, and when a BlockEntry arrives with no Commit seen, it emits `Finalized(.., ChainSync)`. That is protocol state in the router.
- Completion never closes broadcasts (F-lifecycle-origin). A crashed validator can halt a slot without its PathVote (F-halted-without-pathvote).
- **API should say:** commits have two sources, with `ChainSyncOutput::Committed` as a real edge; `Completed` is not "stop sending".

### 5.7 Commit replay and idempotence after recovery
- `recovered(now)` re-emits `Opened`, own messages including the own range messages, `Commit`, `Completed` (also those of declined slots the book decided), and possibly `SpeculativeCommit` (F-recover-replay, F-fixed-schedule-restart). The contract comment now says this (`monad-pq-api/src/cadence.rs:39-40`).
- Chain Sync re-emits retained BlockEntries (F-cs-persist). Ledger ignores slots below its cap; the ledger dir keeps the first copy (F-ledger-meta).
- Not replayed: Coda `Decide` (F-coda-decide-lost), `CapAgreed` (F-cap-not-replayed).
- **API should say:** "at least once, same value", and list what is state-only.

### 5.8 Quorum definition
- The paper's model is n = 3f+1 (`sections/3-model.tex:5`), and 2f+1 is a quorum only there. At n = 6, two disjoint 2f+1 sets exist with no faults (F-coda-stake).
- **Chose:** every quorum is stake > floor(2T/3) (`supermajority_threshold`) and every f+1 is stake > floor(T/3) (`honest_threshold`), T the total stake of the slot's epoch, in Chain/State Sync (`monad-pq-sync/src/quorum.rs:85-93`), Cadence (`monad-pq-cadence/src/slot/chorus.rs:70-71`) and Coda (`monad-pq-coda/src/lib.rs:66-83`, `CodaConfig` takes `Arc<ValidatorData>`). At equal stakes this is quorum n − f and small f+1, f = (n−1)/3 (F-quorum, P-quorum, P-coda-quorum, F-count-not-stake, F-coda-stake).
- Counts remain only for distinct-sender bounds: the echo cap n+1, the pid cap n+1, the round-robin Coda leader (F-coda-leader-count) and per-responder answers.
- **Caveat:** for n ≠ 3f+1 this is argued, not proved (P-coda-quorum); Coda's condition 3 over-approximates the paper by stake, argued safe (P-coda-stake-cond3). The count form is tested at n = 4 and 8 (Coda also at 7); stake-weighted cases have their own tests (e.g. `view_change_condition_three_caps_a_heavy_entry_by_stake`).
- The paper's own §7 simulation uses quorums of 135 at n = 200 (`sections/7-evaluation.tex:7,44`), where n − f = 134.
- A handle swap re-weighs stored votes, so Chain/State Sync clear their tallies on a different table (F-tally-epoch).

### 5.9 Certificates are local and non-transferable
- `ChainCert { vote, signers }` has no signatures and no codec (F-cert-local, F-codec).
- **Consequences:**
  - Laggards validate against f+1 votes (P-cs-f1) and state against a quorum of stake (n − f at equal stake) in votes they count themselves (F-ss-resp).
  - The repeater has no cert to hold (F-repeat).
  - The ledger dir "proof" is the metablock RLP (F-ledger-meta).
  - Inference: a full node can only form certs, by counting votes.

### 5.10 Retransmission and abandon semantics
- Both `RepeatUntil` variants (`monad-mcp-common/src/lib.rs:216-221`) mean "until CapAgreed" (F-repeat). Traffic grows with the slots since the last cert.
- A slot without progress backs its repeats off from the interval to twice it; a new own message, or a validator heard for the first time on a slot, puts it back. A 300-slot stall sends 46 % fewer messages and recovers as fast (F-repeat-backoff).
- Resolved by the fixed slot schedule: with an earlier windowed conductor, which had no agreement on deadlines, the repeats of a full window of open slots after a long stall exceeded a narrow uplink (5.8 Mbit/s per peer with ML-DSA-sized votes) and the validators never returned to the slot clock (F-repeat-overload). On the fixed schedule the slots of a stall are declined and travel as one range message per kind and run, replaced in the repeater when the run grows (F-repeat-supersede). The scenario that failed (n = 4, 300-slot stall, 16 Mbit/s) passes. At n = 190 with ML-DSA-sized votes and 1 Gbit/s uplinks a 300-slot stall costs 66.5 Mbit/s per validator while it lasts and 169 in the first second after the heal, and the backlog is emitted in 0.7 s; the window conductor of `mcp-dev` at d6da7fb8f, which agrees on the deadlines of later windows, recovers there too, with one second at the uplink's limit, with or without the cumulative sync votes and the fallback on demand ported to it (1 003 and 990 Mbit/s per validator; `docs/pq-eval-fixed-schedule.md` §4.6). The repeats of up to B slots that are open with per-slot messages are still not bounded by the uplink.
- A partitioned minority gets no repeats after the heal and recovers through Chain Sync (F-repeat-minority; the 3|1 scenario, and 2 of 8 cut off for 50, 300 and 2000 slots on the fixed schedule).
- **Missing qos:**
  - Abandon by Coda view: Coda emits `Abandon{below_view}`, and Cadence drops it (F-coda-abandon, F-cadence-abandon).
  - A keep-alive for the latest vote (F-cs-repeat).
  - Ending at ExecAgreed (F-ss-repeat).
- The interval must be well below Coda's view timeout of 4Δ (F-coda-repeat-interval). The PQ default is 2Δ; the mcp `[repeater]` table is unused (F-config-unused).

### 5.11 The DA wait problem
- **Problem:** votes carry no chunks (P-no-chunks), so decodes become waits for DA `Resolved` (F-da-wait).
- **Termination (argued, not proved):** fine for quorum-backed roots. Unbounded for roots with f+1 votes, hence the D + 2Δ cutoff (P-fallback-wait, P-speculate-wait).
- **Supporting mechanics:**
  - DA pulls only what is pinned. The own positive vote pins its roots; a lane without one pins the root its path entry names, else the first root with f+1 positive votes; a pin is kept until the slot finalizes, and the committed entries are pinned again with their voters as holders (F-pin).
  - DA decodes only the pinned root, or before a pin the first admitted one, and drops the lane's other roots once pinned (F-da-wait, updated).
  - **Open:** "pin to accept a fast entry" and "keep the first pin" conflict under an equivocating proposer: a validator pinned to an undecodable root cannot accept a fast entry for the rival root, and the slot can stall (F-pin; test `a_voter_pinned_to_a_rival_root_accepts_a_fast_entry`, ignored). Undecided; several pins per lane is the recommended option and needs a DA and spec change.
  - Resolutions cannot be bounded without a re-query (F-da-cap; regression `junk_decodes_past_the_cap_do_not_hide_a_quorum_root`).
  - DA must re-report after a restart, and the real DA does not: it persists nothing and starts empty, so a restart of all validators can stop the chain for good. Open; DA persistence is deferred (F-da-replay).
- **API should say:** add `Decodable{pid, holders}` and `QueryResolution{j, pid}`, and state DA's re-report duty.

### 5.12 Fragmentation and datagram size for PQ signatures
- ML-DSA-44 votes (2420 B), `ProposalResp` and `StateResp` exceed 1472 B (F-pq-datagram). Signatures here are stubs, so ML-DSA traffic was not run; the sizes are computed.
- Kind-7 fragments with bounded reassembly (`monad-pq-net/src/wire.rs:49-57`, `monad-pq-net/src/transport/reassembly.rs`).
- Exercised on UDP: kill -9 and restart at n = 4 and n = 8 pull about 30 downtime slots through Chain Sync with no `frame exceeds the mtu` warnings (F-binary-persist; §9).
- **Remaining costs:**
  - Losing one fragment loses the whole message, (1−p)^k.
  - Fragments go out unpaced.
  - A forged id can evict a victim's partial messages.
- `MetablockResp` needs at most 7 slots per response (F-lanes-cap); lanes are capped at 5 (F-lanes-cap-cadence).
- **API should say:** the maximum message size, per-message caps, and whether Transport or the sender splits.

### 5.13 Sender authentication
- **Problem:** `Inbound.sender` is documented as authenticated (`monad-mcp-common/src/lib.rs:191`), but Transport checks the claimed id for membership only (F-sender-auth). Unsigned `Finalized`/Coda let f+1 forged senders finalize anything (F-cadence-unsigned), and unsigned chain votes, echoed on f+1, let them close the chain at every validator (F-cs-echo-forged). Both are reproduced at the node, with the f-sender cases that hold (F-spoofing).
- The rpc shares its validator's id, and the Tx exemption is confirmed by run (F-rpc-self-sender).
- Cadence's cheap guards: the first message of a sender counts and a later one is dropped unverified; a vote or path vote that failed its signature check is remembered (a digest, 256 per slot) and dropped unverified when re-sent (F-dedup-first).
- **API should say:** Transport owns PQ channel authentication, with a per-node key in the peer table, or `Finalized` is signed. The rpc is a non-validator peer with its own id and key.

### 5.14 Persistence API
| Aspect | Page | What we needed | Finding |
|---|---|---|---|
| Key shape | `K = Slot` default | `PersistKey{Slot, Conductor}`; Coda keeps one whole value per slot | F-persist-key, F-coda-persist |
| End of recovery | per-entry `recover` | `recovered(now)`, called even with an empty store and before any input | F-recover-done, F-start, F-cs-recover-order, F-coda-recover |
| Ordering gate | "blocked until fsync" (prose; not in the trait) | outputs staged until persists drain. The binary group-commits: `Node::poll` syncs every store once before it releases any output (`monad-pq-node/src/node.rs:347-351, 375-379`), so the contract holds per node step, not per component call | F-persist-gate, F-persist-log |
| Serializability | `De/Serialize` in the sketch, not in the trait | trait has `Ord + Clone` (`monad-pq-api/src/lib.rs:75-76`); `FileStore` needs `Encodable + Decodable` (`monad-pq-node/src/persist.rs:102-103`); the driver's `Store` trait has `apply`/`sync`/`entries` (`monad-pq-node/src/persist.rs:32-42`) | F-cs-persist |
| Durability format | — | (1) Each record is `[len u32][rapidhash(len) u32][rapidhash(payload) u64][rlp command]`. (2) A sync marker follows every sync; its payload is a per-compaction random 16-byte nonce plus the marker's own byte offset. (3) A compacted log starts with an offset-0 marker; without it, `open` refuses the log. (4) Only a marker with the log's nonce at its own offset counts, so tx bytes in `chain_sync.log` cannot forge one. (5) Damage after the last marker is a torn tail and is dropped; damage before a marker makes `open` return `InvalidData` (`monad-pq-node/src/persist.rs:105-150, 252-291`) | F-persist-log |
| Loss across a crash | — | `Decide` and `CapAgreed` are state-only; received messages are not persisted | F-coda-decide-lost, F-cap-not-replayed, P-persist-received |
| Who persists | — | Cadence, Chain Sync, Ledger; DA and State Sync rely on peers; the binary refuses to start without `persist_dir` unless `ephemeral` | F-da-replay, F-ss-unused, F-binary-persist |

### 5.15 Epoch inputs missing for DA and Proposing
- DA, the planner and `ForwardConfig.epoch` (`monad-pq-proposing/src/lib.rs:51-53`) keep their construction-time handle.
- By code reading, not run: DA would hit `expect` at the next epoch (`monad-mcp-da/src/runtime.rs:219-225`), and the planner would stop proposing (F-epoch-inputs).
- Related gaps: Cadence sizes recipients from the current handle (F-epoch-recipients); Transport has no slot-free membership (F-membership).

### 5.16 Ledger metadata missing from BlockEntry / ExecutionBlock
- The ledger dir needs per slot: deadline, finalization time, path, fast time, proposers and proof.
- `lane_decoded_at_ns` has no source (`monad-pq-node/src/ledger_sink.rs:181`). The node joins the rest in a side table (`monad-pq-node/src/ledger_sink.rs:19-26`; F-ledger-meta).
- Paths are lost to Fast | Fallback (F-path, F-prop-path). SpeculativeCommit has no consumer (F-speculative-unused).
- **Timing:** commits precede deadlines. In the final e2e runs, seal → finalize is ≤ 34 ms, so latency is mostly the wait for a lane (F-early-commit; §9).
- **API should say:**
  - `BlockEntry` (and `ExecutionBlock`) carry `path`, `deadline` and `committed_at`, so no side table is needed.
  - Per-lane decode time comes from DA if the dir keeps it.
  - `SpeculativeCommit` gets a consumer or is dropped.

### 5.17 Chain Sync jump/anchor after state sync, and the retention cliff
- **Resolved (F-cs-jump):** `StateVote` and `ExecState` carry the inclusive `slot` and R_slot. State Sync enters sync mode past `live_to_statesync` (3000) slots of lag, re-targets newer quorum states while the agreed state stays more than `statesync_to_live` (2000) past the verified one, then emits `ApplyState` and `Anchor{slot, chain_hash}`. Chain Sync restarts at slot + 1 and pulls every slot after it. The node has no ledger history before the anchor.
- Peers serve `retention` (now 4000) slots below their emit tip; a node further behind is State Sync's (F-cs-reach). `out_of_reach()` still has no caller.
- The catch-up scenario stays inside Chain Sync's reach (boot at slot 130). The `statesync` scenarios boot 3050 slots late, empty or from 40-slot-old stores (§9).
- `MetablockResp` has no anchor (F-cs-anchor, F-cs-lag-trigger). A frozen log (F-cs-anchor-lost) now takes an `Anchor`, which State Sync sends from the recovered Ledger state at boot.
- Open: a validator that crashes before it chained its first slot recovers a log that looks the same and stays frozen, with no Ledger state to anchor from (F-cs-unchained-restart).
- **API still could say:** `MetablockResp` carries R_{start−1}.

### 5.18 Tx routing policy has no home
- **Problem:** the RPC note says txs go "to txpool/proposing component or next proposer", but `ProposingOutput` has only `Propose`. Lanes are capped at 5 (`MAX_PROPOSER_SET_SIZE`), so at n = 8, at any slot, three validators hold no lane. A tx sent directly to such a validator waited for its next lane, about 29 slots: max 2.86–2.98 s over udp_self and udp_other in four pre-forwarding runs (F-udp-laneless).
- **Chose:** `ProposingOutput::Forward(Outbound<Tx>)`, routed to Network (`router.rs:334-338`). The policy:
  - Admit if this node holds a lane in the window.
  - Otherwise forward to the proposer that holds a lane for the most consecutive slots.
  - Admit a tx that was forwarded before, so it is never dropped.
  
  In the final n = 8 run, forwarding fired for 16 of 48 direct-UDP txs, and the direct-UDP max was 294 / 385 ms (udp_self / udp_other) (F-prop-forward; §9).
- **API should say:** Proposing owns tx routing and may send to Network. Its window needs Lifecycle deadlines and the epoch's proposer schedule (an Epoch input, §5.15).

## 6. Open questions on the page, answered from experience

> "should statesync/chainsync emit chain cert/exec cert on their own?"

Yes, as built (§5.1; open-question entry, F-cert-local).

> "how do we design API for exporting metrics?"

No design was tested. What exists:
- A non-component `Observer(Observation)` sink in the router (`router.rs:70-83`), fed by Lifecycle, SpeculativeCommit, Commit, BlockEntry and Executed.
- Gaps it exposed:
  - The Coda view is not observable (F-coda-view-hidden).
  - `lane_decoded_at_ns` has no source (F-ledger-meta).
  - Repeat counts live inside Network (F-repeat-minority).

| Quote from the page | Answer |
|---|---|
| "peer disc must talk to transport directly? the recipient's ip may not be known." | Not exercised (static table). It needs an `AppMessage` variant and a frame kind (F-disc-path). |
| Transport `// maybe LinkLatency(Map<NodeId, Latency>)` | Never produced or consumed (F-transport-unused, F-prop-unused). Forwarding uses a fixed link margin (F-prop-forward). |
| DA `// could move to proposing component` / Proposing "option 1 / option 2" | Keep in DA (option 1); add the scheme to the output (§5.3). |
| Proposing `// VoteReceived(..), FastQcFormed(..)` | Not needed by any planner here (F-prop-unused). |
| RPC "forward to txpool/proposing component or next proposer" | Proposing forwards (`ProposingOutput::Forward`). Without it, laneless validators held txs up to about 2.9 s (F-prop-forward, F-udp-laneless). |
| ExecState "maybe include a handle to query the state?" | Not exercised; no consumer needed it (F-e17, F-prop-unused). |
| Chain Sync "fix: maybe broadcast invalid vote? f+1 certifies a none entry." | Not needed: matching `ProposalResp{None}` from servers with stake > floor(T/3) (f+1 at equal stake) that resolved the proposal invalid (F-cs-none). |
| Epoch `/* query staking? */` | Not exercised (F-epoch-static). |
| Network `// todo: merge these da message types` | Done for DA's input and output; the wire keeps three messages (F-da-v2, §5.4). |
| Persistence "We also want to think about how to simulate crashing." | The sim keeps in-memory stores across a crash and recovers through `recover` + `recovered`. A negative control checks Ledger state (§9). The binary was kill -9'd in e2e (F-binary-persist). |
| Full node "Secondary Raptorcast: todo." | Not exercised. |

## 7. Paper deviations (P-*)

Algorithms: Alg. 1 = `algorithms/quantum-chorus.tex`, Alg. 2 = `algorithms/coda.tex`.

| Id | Rule | What we did | Why |
|---|---|---|---|
| P-no-chunks | Alg. 1 Vote ⟨Vote, E, C, σ⟩, and the vote-validity rule on C, `ln:qv:allornothing` (`algorithms/quantum-chorus.tex:30`) | votes carry no chunks and the C rule is dropped; DA relays chunks. A positive own entry needs HeaderReceived + ObligationFulfilled by D, or a valid DA `Resolved` by D | paper §7 deployment; the root of F-da-wait |
| P-fallback-wait | Alg. 1 Step 3, f+1 case (path vote at D + Δ) | use DA's result. While any lane's f+1 root is unresolved, the whole PathVote waits, up to D + 2Δ; then that lane's entry is ⊥ (`monad-pq-cadence/src/slot/chorus.rs:527-536`) | f+1 votes no longer imply decodability |
| P-speculate-wait | Alg. 1 speculate | wait for DA to resolve each fast root; skip if already finalized | no local decode |
| P-tie | Alg. 1 Step 3 "ties broken arbitrarily" (`sections/4-quantum-chorus.tex:70`) | DA-decoded root, then most votes, then lowest pid; adoption at n > 3f+1 takes the most backed | determinism |
| P-clean | Alg. 1 Step 4 "first set obtained" | freeze per lane the first clean set | determinism |
| P-self-direct | own messages | own Vote/PathVote/Finalized count when sent | Coda counts on loopback (P-coda-self) |
| P-quorum | every 2f+1 / f+1 of Alg. 1; paper model n = 3f+1 (`sections/3-model.tex:5`) | stake > floor(2T/3) / > floor(T/3) (n − f / f+1 at equal stake); adoption at n > 3f+1 takes the most-backed f+1 root (P-tie) | F-quorum. Argued, not proved for n ≠ 3f+1; tested at n = 4, 8. Paper §7 uses quorums of 135 at n = 200, where n − f = 134 |
| P-persist-received | Alg. 1 "persist all received messages" | persist own messages and decisions only | peers' repeats redeliver |
| P-repeat-alive | §6 completion: a halted slot's broadcasts stay alive | repeat until CapAgreed at an interval, backed off without progress (F-repeat-backoff) | CapAgreed fills in the end condition the paper defers; links are lossy (F-repeat) |
| P-cs-f1 | page: "received metablock is validated against chain cert"; paper §6 (`sections/6-conductor.tex:36`): once f+1 have named a point or a later one, with hashes on a single chain, fetch and check | accept pulled metablocks when the recomputed chain meets a (cap, hash) voted identically by f+1 validators; echoes align caps (F-cs-echo-above); one responder per span (F-cs-lag-trigger) | no transferable cert exists (F-cert-local); this deviates from the page more than from the paper |
| P-coda-quorum | Alg. 2 at n ≠ 3f+1 | every 2f+1 read as n − f (by stake: > floor(2T/3); condition 3 sums per-entry stake capped at floor(T/3), P-coda-stake-cond3); two guard entries with f+1 each may be echoed in one view-change set when n − f ≥ 2f+2 | the paper proves n = 3f+1 only; argued, not proved |
| P-coda-leader | Alg. 2 leader(V) | (V − 2) mod n; view 1 leaderless | callers must agree |
| P-coda-first-wins | Alg. 2 "messages from different validators" | per (view, sender) the first PREPARE (from the leader), VOTE-1 and VOTE-2 count; a later rival is ignored even if the first is not yet justified | a correct validator sends one of each; a missed justified second PREPARE only costs the view (timeout), not safety |
| P-coda-decided-value | Alg. 2 persistent memory | persist the decided value, not a flag | `decision()` survives a crash |
| P-coda-entry-choice | Alg. 2 entry and catch-up "some x" | smallest value; highest view; entry before catch-up | reproducible runs |
| P-coda-view-change-counts | Alg. 2 view change "every set S" | the three count conditions, evaluated per message after 5Δ | computable form |
| P-coda-before-start | Alg. 2 rules before start | drop pre-start messages and malformed views | retransmission redelivers |
| P-coda-self | Alg. 2 own broadcasts | counted on loopback only | Network must loop back |

## 8. Revised API sketch

Every changed line carries its finding id. Lines without an id are unchanged.

```rust
// ---------- common ----------
pub enum CommitPath { Fast, Coda { view: View } /* F-coda-view-hidden */, HaltingGadget,
                      ChainSync /* F-path-sync */ }                      // one path type everywhere, F-path
// thresholds: quorum = stake > floor(2T/3), small = stake > floor(T/3)  (n - f, f + 1 at equal stake)  F-quorum, P-quorum

pub trait Component {
    type Input; type Output;
    type PersistK: Ord + Clone + Encodable + Decodable;                  // F-cs-persist
    type PersistV: Clone + Encodable + Decodable;                        // F-cs-persist
    fn handle(&mut self, now: Timestamp, input: Self::Input);
    // outputs of a call are released only after its persists are durable  F-persist-gate
    fn poll(&mut self) -> Option<Self::Output>;
    fn next_due(&self) -> Option<Timestamp> { None }
    fn handle_due(&mut self, _now: Timestamp) {}
    fn poll_persists(&mut self) -> Vec<PersistCommand<Self::PersistK, Self::PersistV>> { Vec::new() }
    fn recover(&mut self, _key: Self::PersistK, _value: Self::PersistV) {}
    // always called once at startup, empty store included, before any input  F-recover-done, F-start, F-cs-recover-order
    // re-emitted outputs are "at least once, same value"                     F-recover-replay
    fn recovered(&mut self, _now: Timestamp) {}
}

// the driver's store: apply appends, sync is the barrier before outputs are released  F-persist-log
pub trait Store<K, V> {
    fn apply(&mut self, commands: Vec<PersistCommand<K, V>>);
    fn sync(&mut self);
    fn entries(&self) -> Vec<(K, V)>;
}

// ---------- lifecycle ----------
pub enum SlotLifecycle {
    Opened { slot: Slot, deadline: Timestamp },
    Completed { slot: Slot },   // local halt; ends nothing on the wire              F-lifecycle-origin, P-repeat-alive
    CapAgreed { cap: Slot },    // consensus stops, repeats end; replay on recovery  F-lifecycle-map, F-cap-not-replayed
    ExecAgreed { cap: Slot },   // execution agreed below cap: DA chunks and Ledger history may be pruned;
                                // the next StateCert re-emits it                    F-lifecycle-map, F-ledger-lifecycle, F-statecert
}

// ---------- qos (one abandon mechanism, no Qos field) ----------
pub enum RepeatUntil {
    CapAgreed(Slot),                        // merges Commit | CapAdvanced           F-repeat
    ExecAgreed(Slot),                       //                                       F-ss-repeat
    Latest { key: u64 },                    // keep the newest per key alive         F-cs-repeat
    ViewAbandoned { slot: Slot, view: View }, // CapAgreed, or Abandon{slot, below_view > view}  F-coda-abandon
}
pub struct Qos { pub priority: WirePriority, pub repeat_until: Option<RepeatUntil> }

// ---------- network / transport / discovery ----------
pub type WireOutbound<W> = Outbound<W, Vec<NodeId>, WirePriority>;      // F-net-recipients
pub enum NetworkInput<M, W> { Send(Outbound<M>), FromWire(WireInbound<W>), Lifecycle(SlotLifecycle),
                              Epoch(EpochHandle),
                              Abandon { slot: Slot, below_view: View } } // from CadenceOutput::Abandon  F-cadence-abandon
pub enum NetworkOutput<M, W> { ToWire(WireOutbound<W>), Received(Inbound<M, NodeId>) } // F-received-type
pub enum AppMessage<C> { Cadence(C), SignedHeader(SignedHeaderMsg), Chunk(Dissemination), Pull(Pull), Tx(Tx), // F-da-v2
                         ChainSync(ChainSyncMessage), StateSync(StateSyncMessage),
                         Discovery(PeerDiscoveryMessage) /* F-disc-path */ }
pub const MAX_MESSAGE_LEN: usize = 64 * 1024;  // Transport fragments above one datagram  F-pq-datagram
pub enum PeerRole { Validator, Client }        // the rpc is a Client with its own id and key; no Tx self exemption  F-rpc-self-sender
pub struct PeerInfo { pub addr: SocketAddr, pub key: PqPublicKey,      // sender auth  F-sender-auth, F-cadence-unsigned
                      pub role: PeerRole }
pub type PeerTable = BTreeMap<NodeId, PeerInfo>;
// EpochHandle: fn members(&self) -> impl Iterator<Item = NodeId>     // slot-free  F-membership

// ---------- cadence ----------
pub enum CadenceInput<C> { Epoch(EpochHandle), Message(Inbound<C, NodeId>), DAEvent(Slot, ChorusDAEvent),
                           ChainCert(ChainCert), StateCert(StateCert) }
pub enum CadenceOutput<C> {
    Message(Outbound<C>),                 // recipients sized by the epoch the slot was opened in  F-epoch-recipients
    Lifecycle(SlotLifecycle), DACommand(Slot, ChorusDACommand),
    Abandon { slot: Slot, below_view: View }, // Coda's abandon, to Network     F-coda-abandon, F-cadence-abandon
    SpeculativeCommit(Slot, Metablock),   // give it a consumer or drop it   F-speculative-unused
    Commit(Slot, Metablock, CommitPath),  // at least once; may never come for a slot halted by ChainCert  F-recover-replay, F-cs-path
}

// ---------- DA ----------
pub enum DAInput { Message(Inbound<DAMessage, NodeId>) /* F-da-v2 */,
                   Lifecycle(SlotLifecycle), Command(Slot, ChorusDACommand),
                   Propose { scheme: Scheme, proposal: Proposal<Bytes> },
                   Epoch(EpochHandle) }                                  // F-epoch-inputs
// after recovered(), DA should re-report HeaderReceived / ObligationFulfilled /
// Resolved for every slot it sees Opened again; today it does not   F-da-replay
// ChorusDACommand  += QueryResolution { j: Lane, pid: ProposalId }     // F-da-cap
// ProposalDAEvent  += Decodable { pid: ProposalId, holders: ValidatorSet } // F-da-wait
// several pins per lane (own vote plus roots with f+1 positive votes)   F-pin (open)
pub enum DAOutput { Consensus(Slot, ChorusDAEvent),
                    Resolved { scope: ProposalScope, pid: ProposalId, message: Option<Bytes>,
                               header: SignedProposalHeader },           // lets ChainSync serve the header  F-cs-proposal-check (in the tree)
                    Send(DAOutbound) /* F-da-v2 */ }

// ---------- proposing (option 1) ----------
pub enum ProposingInput { Lifecycle(SlotLifecycle), Tx { at: Timestamp, from: NodeId, tx: Tx },
    // renamed from the page's Finalized: it has two sources now
    Committed(Slot, Lanes<bool>, CommitPath),  // from Cadence Commit AND ChainSync Committed  F-finalized-edge, F-cs-settle
    LinkLatency(LinkLatency), ProposingTicket(ExecState),
    Epoch(EpochHandle) }                       // planner and forwarding schedule  F-epoch-inputs
pub enum ProposingOutput {
    Propose { scope: ProposalScope, scheme: Scheme, bytes: Bytes }, // F-prop-unused
    Forward(Outbound<Tx>),                     // tx routing policy lives in Proposing  F-prop-forward, F-udp-laneless
}

// ---------- chain sync ----------
pub enum ChainSyncInput { Epoch(EpochHandle), Lifecycle(SlotLifecycle), Commit(Slot, Metablock),
    Resolved(ProposalScope, ProposalId, Option<Bytes>, SignedProposalHeader), // F-cs-proposal-check
    Received(Inbound<ChainSyncMessage, NodeId>),
    Anchor { slot: Slot, chain_hash: ChainHash, certified: bool } }     // after ApplyState  F-cs-jump (in the tree)
pub enum ChainSyncOutput { Send(Outbound<ChainSyncMessage>), ChainCert(ChainCert), BlockEntry(BlockEntry),
    Committed(Slot, Metablock),                 // replaces the router's stateful derivation  F-cs-path, F-cs-settle
    OutOfReach(ChainVote) }                     // fatal: resync            F-cs-reach
pub struct BlockEntry { pub slot: Slot, pub entries: Metablock, pub proposals: Lanes<Option<Bytes>>,
    pub chain_hash: ChainHash,
    pub path: CommitPath, pub deadline: Timestamp, pub committed_at: Timestamp } // F-ledger-meta
// hiding (not built, not exercised): the page's `dec_shares` would join BlockEntry here,
// pulled by Chain Sync, and Translation would decrypt
pub struct ChainCert { pub vote: ChainVote, pub signers: ValidatorSet } // local, never on the wire  F-cert-local
pub enum ChainSyncMessage {
    ChainVote(ChainVote),
    ProposalReq { scope: ProposalScope, pid: ProposalId },
    ProposalResp { scope: ProposalScope, header: SignedProposalHeader, bytes: Option<Bytes> }, // F-cs-proposal-check (in the tree)
    MetablockReq { slots: Range<Slot> },                                 // len <= 7  F-lanes-cap
    MetablockResp { prior: ChainHash /* R_{start-1} */, metablocks: BTreeMap<Slot, Metablock> }, // F-cs-anchor
}

// ---------- state sync ----------
pub enum StateSyncInput { Epoch(EpochHandle), Lifecycle(SlotLifecycle), Executed(ExecState),
                          Received(Inbound<StateSyncMessage, NodeId>) }  // F-statesync-sender
pub enum StateSyncOutput { Send(Outbound<StateSyncMessage>), StateCert(StateCert), ApplyState(ExecStateData), // F-statesync-sender
                           Anchor { slot: Slot, chain_hash: ChainHash, certified: bool } } // F-cs-jump (in the tree)
pub struct StateVote { pub slot: Slot /* inclusive */, pub state_root: StateRoot, // F-statevote (in the tree)
                       pub chain_hash: ChainHash /* R_slot */ }          // F-cs-jump
pub struct StateCert { pub vote: StateVote, pub signers: ValidatorSet } // local  F-cert-local

// ---------- ledger / translation / epoch ----------
pub enum LedgerInput { Block(ExecutionBlock), ApplyState(ExecStateData),
                       Lifecycle(SlotLifecycle) }                        // F-ledger-lifecycle
pub enum LedgerOutput { Executed(ExecState) }
pub struct ExecState { pub slot: Slot /* inclusive */, pub state_root: StateRoot,
                       pub chain_hash: ChainHash /* R_slot */ }          // F-execstate-cap, F-cs-jump (in the tree)
pub struct ExecStateData { pub state: ExecState }                        // carries R through ExecState
pub struct ExecutionBlock { pub slot: Slot, pub chain_hash: ChainHash, pub lanes: Vec<ExecutionLane>,
                            pub path: CommitPath, pub deadline: Timestamp, pub committed_at: Timestamp } // F-ledger-meta
pub enum EpochInput { Lifecycle(SlotLifecycle), Executed(ExecState) }
pub enum EpochOutput { Sealed(EpochHandle) }   // route to DA and Proposing too  F-epoch-inputs

// ---------- persistence ----------
pub enum PersistCommand<K, V> { Persist(K, V), Forget { below: K } }   // K may be a component enum  F-persist-key
```

## 9. Results

### Tests and gates
225 tests across the 13 monad-pq crates (counted from the current tree, which includes the stake-weighted thresholds and the crate split; the original 207 passed under cargotest: nextest, release, all features, at c78a6165b):

| Crate | Tests |
|---|---|
| api | 8 |
| cadence | 42 |
| coda | 32 |
| da | 6 |
| discovery | 1 |
| epoch | 1 |
| ledger | 4 |
| net | 46 |
| proposing | 8 |
| sync | 38 |
| test-util | 0 |
| translation | 1 |
| validator | 16 unit + 22 sim scenarios |

With the fixed slot schedule (`docs/pq-fixed-schedule.md` §13) the counts of the crates it touches are: cadence 148 (1 ignored: the long sweep), net 61, proposing 10, sync 50, node 21 unit and 59 sim scenarios (8 ignored), counted on the code with the fixes listed in `docs/pq-fixed-schedule-findings.md`.

fmt, `cargo sort --grouped`, `cargo update --locked`, cargo shear and cargolint are clean. The whole sim suite runs in about 4.3 s.

### Sim scenarios (`monad-pq-node/tests/scenarios/`)
What the 22 scenarios assert:

| Check | Scenarios |
|---|---|
| cross-node BlockEntry agreement | all 22 |
| sequential run digest == 1-thread and 4-thread parallel digests | 20 (the two n-validator `fast.rs` tests take their engine from `PQ_SIM_THREADS`; `the_parallel_engine_gives_the_sequential_run` checks fast explicitly) |
| no own-vote equivocation | 18 |
| Cadence-commit agreement as well | the 8 in `equivocation.rs`, `loss.rs` and `partition.rs` |

| File | Test | n | Result | What it shows |
|---|---|---|---|---|
| fast.rs | `four_validators_commit_every_slot_on_the_fast_path` | 4 | pass | all slots Fast; agreed and exec caps ≥ 24 (SLOTS/2); every assigned lane included |
| fast.rs | `eight_validators_commit_every_slot_on_the_fast_path` | 8 | pass | as above |
| fast.rs | `the_parallel_engine_gives_the_sequential_run` | 4 | pass | run repeats; 1- and 4-thread digests equal sequential |
| coda.rs | `a_lane_held_by_f_plus_one_commits_on_coda` | 4 | pass | f+1 lane → Coda |
| coda.rs | `coda_changes_view_when_view_one_cannot_lock` | 4 | pass | view 2 with exactly one view-2 PREPARE (read from the wire, F-coda-view-hidden) |
| coda.rs | `eight_validators_commit_a_2f_lane_on_coda` | 8 | pass | 2f lane → Coda |
| coda.rs | `eight_validators_change_view` | 8 | pass | view change |
| equivocation.rs | `an_equivocating_proposer_gets_one_entry_everywhere` | 4 | pass | 11 equivocated lanes: 7 A / 4 B / 0 ⊥, all via Coda; negative control without the twin fails |
| equivocation.rs | `eight_validators_with_an_equivocating_proposer` | 8 | pass | 13 equivocated lanes: 6 A / 7 B / 0 ⊥ |
| loss.rs | `five_percent_loss` | 4 | pass | random loss alone rarely stalls a slot past the repeat interval, so the first copy of every Cadence message of slots 20 and 21 is dropped too; resends carry those slots at a quorum; repeater-off control fails |
| loss.rs | `ten_percent_loss` | 4 | pass | as above |
| loss.rs | `eight_validators_at_ten_percent_loss` | 8 | pass | as above |
| partition.rs | `halves_without_a_quorum_stall_and_resume` | 4 | pass | 2\|2 |
| partition.rs | `an_isolated_minority_catches_up` | 4 | pass | 3\|1; minority catches up via Chain Sync (F-repeat-minority) |
| partition.rs | `eight_validators_split_in_halves` | 8 | pass | 4\|4 |
| restart.rs | `a_crashed_validator_recovers_from_its_stores` | 4 | pass | Ledger state equals pre-crash; negative control |
| restart.rs | `a_late_validator_catches_up` | 4 | pass | late start |
| restart.rs | `a_crash_between_vote_and_path_vote_does_not_change_the_votes` | 4 | pass | no second different vote (F-halted-without-pathvote) |
| restart.rs | `a_crash_after_a_coda_vote1_does_not_change_the_votes` | 4 | pass | mid-Coda VOTE-1 |
| restart.rs | `a_crash_after_a_coda_vote2_before_a_view_change` | 4 | pass | mid-Coda VOTE-2 |
| catchup.rs | `a_late_validator_catches_up_by_chain_sync` | 4 | pass | boot at slot 130 (< retention 4000); the late validator opens and declines past slots until its first ChainCert lets its gate jump; slots 0..119 via ChainSync, using MetablockReq/Resp and ProposalReq/Resp |
| catchup.rs | `eight_validators_late_one` | 8 | pass | as above |
| statesync.rs | `a_validator_starting_3000_slots_late_state_syncs` | 4 | pass | empty node boots at slot 3050: StateReq/Resp, ApplyState and Anchor at 3050, slots 3051..3084 pulled by Chain Sync (Cadence deaf for 30 slots), every slot after the anchor equal to the peers' (F-cs-jump) |
| statesync.rs | `a_validator_down_for_3000_slots_state_syncs_from_its_old_stores` | 4 | pass | as above, crashed at slot 40 and restarted from its kept stores at 3050 |

### Adversarial scenarios (`monad-pq-node/tests/scenarios/`)
Added after the table above; the counts above do not include them. Each asserts cross-node BlockEntry and Cadence-commit agreement and no own-vote equivocation unless it says otherwise. "ignored" tests state the wanted behaviour and fail today.

| File | Test | n | Result | What it shows |
|---|---|---|---|---|
| sweep.rs | `a_randomized_adversarial_sweep` | 4..8 | pass | 48 seeded runs with up to f faulty validators (mute, silent proposer, liar, equivocator), loss, a partition, a crash and restart and skewed clocks before a GST: agreement always, every correct validator live after it; each run equal on the parallel engine (F-node-sweep) |
| sweep.rs | `a_long_randomized_adversarial_sweep` | 4..8 | ignored (long) | the same for 2000 seeds, or `SWEEP_SEEDS`; 0..10000 pass |
| sweep.rs | `the_unchained_restart_runs_are_live` | 4..8 | ignored (fails) | the seeds in which the crashed validator never emits a block (F-cs-unchained-restart) |
| restart.rs | `a_validator_crashing_before_its_first_chained_slot_catches_up` | 4 | ignored (fails) | a late validator that crashes before its first pull lands recovers a frozen Chain Sync log: 0 blocks (F-cs-unchained-restart) |
| wan.rs | `a_long_stall_with_large_votes_recovers_on_a_wide_uplink` | 4 | pass | global WAN, ML-DSA-44-sized votes, a 300-slot stall on 40 Mbit/s uplinks: every slot emitted 30 s after the heal |
| wan.rs | `a_long_stall_with_large_votes_recovers_on_a_narrow_uplink` | 4 | pass | the same on 16 Mbit/s, four times the steady load: failed with an earlier windowed conductor (F-repeat-overload); on the fixed schedule the backlog is range messages and the validators are back on the slot clock 4 to 6 slots after the heal (seeds 7 to 11) |
| skew.rs | `clocks_within_delta_keep_every_slot_fast_and_full` | 4, 7 | pass | offsets within ±delta in four patterns: every slot Fast, every proposal included (F-skew) |
| skew.rs | `skewed_clocks_run_the_same_on_the_parallel_engine` | 4 | pass | digests equal sequential, 1 and 4 threads |
| skew.rs | `the_fast_path_ends_where_the_configured_clock_skew_does` | 4, 7 | pass | halves within the configured clock skew lose nothing; beyond it most slots leave the fast path and lanes are lost (F-skew) |
| skew.rs | `a_proposer_whose_clock_runs_ahead_keeps_its_lanes` | 4 | pass | one proposer 0.8Δ ahead, within the configured skew: every lane committed; with skew 0 its lanes and others are lost |
| skew.rs | `a_validator_slightly_behind_keeps_up` | 4 | pass | a validator a little behind keeps the messages for slots about to start |
| stall.rs | `a_full_stall_heals_on_the_slot_grid`, `a_full_stall_heals_off_the_slot_grid` | 4 | pass | 2\|2 for 300 slots, B = 56: every stalled slot declined everywhere and committed empty, at most B slots opened and unhalted, the first slot starting after the heal is Fast |
| stall.rs | `a_restart_during_a_stall_votes_no_root_in_a_declined_slot` | 4 | pass | the declines survive the restart (F-fixed-schedule-restart) |
| catchup.rs | `a_minority_cut_off_for_50_slots_misses_no_payload`, `…_300_…`, `…_2000_…` | 8 | pass (the 2000-slot one is ignored by default for its run time) | 2 cut off; the whole backlog arrives by Chain Sync with every payload (F-repeat-minority) |
| partition.rs | `a_minority_behind_a_narrow_gate_opens_declined_slots_late` | 4 | pass | declined slots are opened late once the cap admits them, without a second vote |
| spoofing.rs | `range_finalized_forged_from_f_senders_changes_nothing` | 4 | pass | below a small quorum a forged RangeFinalized has no effect |
| spoofing.rs | `range_finalized_forged_from_f_plus_one_senders_forks_the_target_today` | 4 | pass | pins the gap: a small quorum of forged senders finalizes the empty metablock at the target for every slot of the range (F-cadence-unsigned; forged senders need forged sessions, F-transport-auth) |
| spoofing.rs | `range_finalized_forged_from_f_plus_one_senders_changes_nothing` | 4 | ignored (fails) | the goal for the same case |
| skew.rs | `f_clocks_off_by_seconds_cost_their_own_lanes_only` | 4, 7 | pass | f clocks ±1 s and ±5 s: all Fast, the others' lanes all included, theirs none |
| skew.rs | `clocks_apart_by_more_than_the_lead_stay_safe_and_live` | 4, 7 | pass | more than f clocks 1 s apart: Coda, every slot emitted everywhere |
| spoofing.rs | `finalized_forged_from_f_senders_changes_nothing` | 4, 7 | pass | `Finalized(⊥)` as from f validators at everyone: every slot Fast and full (F-spoofing) |
| spoofing.rs | `finalized_forged_from_non_validators_changes_nothing` | 4 | pass | as from 8 ids outside the set |
| spoofing.rs | `forged_votes_and_path_votes_fail_their_signature` | 4, 7 | pass | ⊥ votes and fast-⊥ path votes as from every validator under a foreign key take no seat (F-dedup-first) |
| spoofing.rs | `chain_votes_forged_from_f_senders_change_nothing` | 4, 7 | pass | f chain votes for cap 100000: no echo, no cap |
| spoofing.rs | `coda_messages_forged_from_f_senders_keep_agreement` | 4 | pass | EMPTY VOTE-1/VOTE-2/echoes as from one validator while Coda runs: Coda decides, all agree |
| spoofing.rs | `finalized_forged_from_f_plus_one_senders_changes_nothing` | 7 | ignored (fails) | wanted: three forged `Finalized` decide nothing (F-cadence-unsigned) |
| spoofing.rs | `finalized_forged_from_f_plus_one_senders_forks_the_target_today` | 7 | pass | today: the target commits ⊥ on the halting gadget and its chain hash differs from then on; no agreement check |
| spoofing.rs | `chain_votes_forged_from_f_plus_one_senders_change_nothing` | 4 | ignored (fails) | wanted: the chain goes on (F-cs-echo-forged) |
| spoofing.rs | `chain_votes_forged_from_f_plus_one_senders_stop_the_chain_today` | 4 | pass | today: every validator echoes, agreed cap 100000, no block past slot 16 |
| restart.rs | `a_restart_beside_f_silent_validators_keeps_the_chain_moving` | 8 | pass | two mute validators and one crashed for 30 slots: nothing finalizes while it is down, every slot once it is back; parallel digests equal (F-restart-silent) |

### Local e2e (`monad-pq-node/scripts/e2e.sh`, final binary)
- **Source:** runs in `target/pq-runs-final`; summaries in `docs/pq-node-api/e2e/e2e-{1,4,8}-summary.json` and `e2e-{4,8}-summary-restart.json`.
- **Setup:** ext4, Δ 50 ms, 100 ms slots, 5 lanes, propose lead 200 ms, repeater interval 100 ms.
- **Latency:** `finalized_at_ns` in the ledger dir − client `sent_at_ns`, at node 0, in ms as p50 / p95 / max. Tx counts are in brackets.

| N | explorer | rpc | udp_self | udp_other |
|---|---|---|---|---|
| 1 | 106.1 / 527.1 / 532.5 [20] | 143.8 / 494.2 / 570.4 [20] | 108.7 / 564.7 / 564.7 [6] | — |
| 4 | 77.5 / 243.5 / 243.6 [20] | 74.1 / 244.5 / 245.6 [20] | 86.2 / 366.9 / 366.9 [12] | 46.2 / 366.0 / 366.0 [12] |
| 8 | 75.5 / 212.0 / 232.3 [20] | 71.7 / 144.0 / 209.3 [20] | 64.8 / 110.4 / 294.0 [24] | 62.8 / 208.5 / 385.1 [24] |

- **Agreement:**
  - Every run is `ok`: every tx landed exactly once on every node (0 missing, 0 duplicates).
  - 0 pid mismatches, 0 log mismatches, no panics, contiguous slots on every node.
  - Slots covered: 0..31 at n = 1, 0..75 at n = 4, 0..121 at n = 8.
- **Restart (kill -9, same persist and ledger dirs):** both restarted nodes resumed and the checks passed again (F-binary-persist).
  - n = 4, node 3: killed at ledger slot 76, resumed to 124; slots 0..126 agree; 31 blocks in the dir carry path `fallback`, which is Chain Sync.
  - n = 8, node 5: killed at 121, resumed to 171; slots 0..175 agree; 31 `fallback` blocks.
- **Seal → finalize** (`breakdown_node0.sealed_to_finalized` max): 0 ms at n = 1, ≤ 16.3 ms at n = 4, ≤ 34.2 ms at n = 8. Latency is the wait for a lane's next proposal (F-early-commit).
- **Forwarding fired** (`docs/pq-node-api/e2e/forwarding-and-disk-latency.jsonl`, `fwdcheck.py`): a direct-UDP tx landed in a lane proposed by a validator other than the one it was sent to in 16 of 48 txs at n = 8, 1 of 24 at n = 4, and 0 of 6 at n = 1 (F-prop-forward).
- **On-disk latency** (`meta.rlp` mtime − client send, i.e. when the block is on disk rather than `finalized_at`), direct-UDP paths, max: 677 / 385 / 405 ms at n = 1 / 4 / 8.
- **Baseline before forwarding** (earlier runs, F-udp-laneless): n = 8 direct-UDP max 2.86–2.98 s over udp_self and udp_other.

## 10. Appendix: finding index

(S) = superseded by later code or entries; (R) = resolved. The current state is given; stale claims are not repeated.

| Id | One line | § |
|---|---|---|
| F-binary-persist | per-component RLP logs incl. `chain_sync.log`; e2e restart passes (S: the original "Chain Sync in memory" and MTU-drop repro; two entries) | 5.14, 5.12 |
| F-cadence-abandon | Coda `Abandon` ignored; no qos cancel | 5.10 |
| F-cadence-byzantine-tests | Cadence guards mutation-tested on hostile input | 4 Cadence |
| F-cadence-config | `CadenceConfig` without lane count; schedule, gate width, clock skew and book window of the fixed slot schedule | 4 Cadence |
| F-cadence-unsigned | Finalized/Coda unsigned; forged f+1 senders finalize | 5.13 |
| F-cadence-unused | API items Cadence never builds or reads | 4 Cadence |
| F-cap-not-replayed | `CapAgreed` not re-emitted after restart | 5.7 |
| F-cert-local | strong QC is a local count, not transferable | 5.9 |
| F-coda-abandon | Coda needs abandon-by-view only | 5.10 |
| F-coda-decide-lost | `Decide` lost between persist and delivery | 5.7 |
| F-coda-echo-cap | ≤ n+1 echo values per sender, lane and view | 4 Coda |
| F-coda-future-dos | far-view messages bounded per sender (liveness argued) | 4 Coda |
| F-coda-persist | one whole `CodaPersist` per slot | 5.14 |
| F-coda-pid-ord | `ProposalId` has no `Ord` | 4 Coda |
| F-coda-recover | recovery takes the whole persist at once | 5.14 |
| F-coda-repeat-interval | repeat interval must be ≪ 4Δ | 5.10 |
| F-coda-stake | Coda thresholds (R: stake-weighted; count form is the equal-stake case) | 5.8 |
| F-coda-timer | one deadline per view | 4 Coda |
| F-coda-view-hidden | Commit does not say which Coda view decided | 4 Cadence, 6 |
| F-codec | RLP for chain/state sync messages; no cert codec | 5.9 |
| F-compat | reuses mcp config, frame and ledger dir (S: "no fragmentation") | 4 Transport |
| F-book-validators | the book of declined slots weighs the validator set of the epoch at start | 4 Cadence |
| F-conductor-cap | no window agreement and no peer-trusted CapAdvance: the fixed slot schedule; the cap comes from local halts and ChainCert | 4 Cadence |
| F-config-unused | unused mcp config fields; repeater default 2Δ | 5.10 |
| F-count-not-stake | (R) Chain/State Sync count by stake (`monad-pq-sync/src/quorum.rs`) | 5.8 |
| F-cs-anchor | `MetablockResp` has no anchor | 5.17 |
| F-cs-anchor-lost | unanchored recovered log freezes | 5.17 |
| F-cs-dense | log dense from slot 0; Cadence commits declined slots empty | 4 Chain Sync |
| F-cs-echo-above | echo votes above own tip | 4 Chain Sync |
| F-cs-echo-forged | chain votes echoed on f+1 without a chain: f+1 forged senders close the chain everywhere (open) | 5.13, 9 |
| F-cs-frame | ProposalResp > 1 frame (S: solved by fragmentation) | 5.12 |
| F-cs-jump | state sync anchors Chain Sync (S: resolved) | 5.17 |
| F-cs-lag-trigger | f+1 (stake > floor(T/3)) lag trigger, single responder per span | 5.17 |
| F-cs-lifecycle | only CapAgreed read | 5.2 |
| F-cs-none | None accepted on matching answers of stake > floor(T/3) | 5.5 |
| F-cs-path | no Chain Sync Commit output (Proposing side worked around by F-cs-settle) | 5.6 |
| F-cs-persist | `LogRecord` RLP; contract lacks a serialization bound | 5.14 |
| F-cs-proposal-check | (R) `ProposalResp` and `Resolved` carry the `SignedProposalHeader`; `monad-pq-da` checks `Matches` / `Mismatch` / `Unverifiable` | 5.5 |
| F-cs-reach | retention cliff; `out_of_reach()` has no caller | 5.17 |
| F-cs-recover-order | `recovered` must precede any input | 5.14 |
| F-cs-repeat | per-cap repeats stop; latest-vote refresh timer | 5.10 |
| F-cs-settle | router derives Finalized(.., ChainSync) from BlockEntry | 5.6 |
| F-cs-unchained-restart | a log recovered without a chained slot and without slot 0 stays frozen: no block, ever (open) | 5.17, 9 |
| F-cs-vote-point | votes at the metablock tip | 4 Chain Sync |
| F-da-adapter | DA adapter mapping; no send order | 5.3 |
| F-da-cap | resolutions cannot be bounded without a re-query | 5.11 |
| F-da-merge | superseded by F-da-v2 | 5.4 |
| F-da-replay | DA must re-report after a restart; verified: it persists and replays nothing (open, deferred) | 5.11 |
| F-da-v2 | mcp-da v2: signed header, chunks and pull; one `DAMessage` for DA | 5.4 |
| F-da-wait | DAEvent has no chunks or holder count | 5.11 |
| F-dedup-first | first message per sender counts, before verify; failed checks are remembered | 5.13 |
| F-disc-path | no wire route for discovery messages | 6 |
| F-disc-static | discovery placeholder | 4 Discovery |
| F-e17 | E17 no in-node consumer; E18 = E6 | 3 |
| F-early-commit | commits precede deadlines; seal→finalize ≤ 34 ms in final runs (two entries) | 5.16, 9 |
| F-epoch-inputs | no Epoch input for DA and Proposing (panic by code reading) | 5.15 |
| F-epoch-recipients | recipients sized by the current epoch | 5.15 |
| F-epoch-static | Epoch placeholder; E22 unused | 4 Epoch |
| F-equivocation-untested | (R) equivocating proposer built test-only via a router hook | 5.3, 9 |
| F-execstate-cap | `ExecState.slot` → `cap` | 4 Ledger |
| F-finalized-edge | E10 derived from Commit | 3 |
| F-fixed-schedule-restart | the gate restarts from the store; own ranges persisted; no boot guard | 4 Cadence, 5.7 |
| F-halted-without-pathvote | halt without PathVote after a crash | 5.6 |
| F-lanes-cap | ≤ 5 lanes; ≤ 7 slots per MetablockResp | 5.12 |
| F-lanes-cap-cadence | Cadence message sizes at 5 lanes (S: ML-DSA-sized messages now fragment) | 5.12 |
| F-ledger-lifecycle | Ledger has no Lifecycle input | 5.2 |
| F-ledger-meta | ledger dir metadata absent from BlockEntry (two entries) | 5.16 |
| F-ledger-placeholder | placeholder execution | 4 Ledger |
| F-lifecycle-map | per-consumer cap mapping | 5.2 |
| F-lifecycle-origin | where each lifecycle event originates | 5.2 |
| F-membership | no slot-free membership query | 5.15 |
| F-net-recipients | WireOutbound should be node ids only | 4 Network |
| F-no-conductor-msg | no conductor wire message; range messages are slot-protocol messages | 4 Cadence |
| F-node-input | node input is FromWire only | 3 |
| F-node-sweep | randomized adversarial sweep of the node swarm; 10000 seeds safe | 9 |
| F-path | one CommitPath for all consumers | 4 Cadence |
| F-path-sync | `CommitPath::ChainSync` added | 5.6 |
| F-persist-gate | outputs staged until persists drain | 5.14 |
| F-persist-key | `PersistKey{Slot, Conductor}` | 5.14 |
| F-persist-log | record format, nonce sync markers, group commit per node step (three entries) | 5.14 |
| F-pin | the DA commands `Pin` and `Halt`; several pins per lane; the stall under equivocation no longer occurs in simulation (real DA not run) | 5.11 |
| F-pq-datagram | kind-7 fragmentation and its costs | 5.12 |
| F-pq-kinds | frame kinds diverge from mcp's at 5; the signed header is kind 8 | 4 Transport |
| F-prop-forward | `ProposingOutput::Forward`; tx routing in Proposing | 5.18 |
| F-prop-path | mempool ignores the path | 5.16 |
| F-prop-unused | LinkLatency, ProposingTicket, scheme | 4 Proposing |
| F-range-scope | a range message is scoped to its last slot | 4 Network |
| F-quorum | (R) quorum stake > floor(2T/3), f+1 stake > floor(T/3); n − f, f+1 at equal stake | 5.8 |
| F-received-type | Received carries M, not W | 4 Network |
| F-recover-done | `recovered(now)` added | 5.14 |
| F-recover-replay | replay is at least once | 5.7 |
| F-repeat | repeats until CapAgreed | 5.10 |
| F-repeat-backoff | repeats of a slot without progress back off to twice the interval | 5.10 |
| F-repeat-overload | after a long stall the repeats of a full window of open slots exceeded the uplink; resolved by the fixed slot schedule (range messages, F-repeat-supersede); at n = 190 both the fixed schedule and the window conductor of d6da7fb8f recover | 5.10, 9 |
| F-repeat-supersede | a message with a repeat key replaces the pending repeats of the same key; used for range messages | 4 Network, 5.10 |
| F-repeat-minority | partitioned minority recovers only by Chain Sync (S: its "UDP needs fragmentation" is now met) | 5.10 |
| F-restart-silent | a restart beside f silent validators stalls only while it lasts: votes are persisted | 9 |
| F-rpc-self-sender | rpc stamps its validator's id (R: Tx exemption, confirmed by run; three entries) | 5.13 |
| F-sender-auth | sender is claimed, not authenticated | 5.13 |
| F-skew | clocks: nothing lost within the configured clock skew, which bounds the fast path; f clocks off cost their lanes only | 9 |
| F-speculative-unused | SpeculativeCommit has no consumer | 5.16 |
| F-spoofing | forged senders at the node: f change nothing; f+1 fork a validator or stop the chain | 5.13, 9 |
| F-ss-gate | StateCert gated on own root | 5.1 |
| F-ss-repeat | no ExecAgreed repeat | 5.10 |
| F-ss-resp | StateResp applied on a quorum of stake in votes | 5.9 |
| F-ss-unused | State Sync reads only ExecAgreed; persists nothing | 5.2 |
| F-start | the gate takes its first step in `recovered` | 5.14 |
| F-statecert | StateCert pass-through | 5.1 |
| F-statesync-sender | State Sync gets Inbound/Outbound | 4 State Sync |
| F-statevote | `StateVote{cap, state_root}` | 4 State Sync |
| F-tally-epoch | an `Epoch` with another table clears the vote tallies (stored votes would be re-weighed) | 5.8 |
| F-transport-unused | LinkLatency and priority unused | 4 Transport |
| F-udp-laneless | laneless validators held txs up to 2.86–2.98 s (R: by forwarding, max 385 ms in final runs; two entries) | 5.18, 9 |
| F-validator-unused | items never built or consumed in the node (S: `CommitPath::ChainSync` now built by the router, F-cs-settle) | 3 |
| F-wire-bounds | in-memory W bounds | 4 Network |
| P-clean | first clean set frozen | 7 |
| P-coda-before-start | pre-start messages dropped | 7 |
| P-coda-decided-value | decided value persisted | 7 |
| P-coda-entry-choice | deterministic entry choice | 7 |
| P-coda-first-wins | first message per sender and view counts | 7 |
| P-coda-leader | leader(V) = (V−2) mod n | 7 |
| P-coda-quorum | 2f+1 → n − f in Alg. 2, by stake in the tree (argued, not proved) | 7 |
| P-coda-stake-cond3 | view-change condition 3 by stake: per-entry stake capped at floor(T/3) (argued safe) | 4 Coda, 5.8 |
| F-coda-leader-count | Coda leader is round-robin by count, not stake; latency only | 4 Coda |
| P-coda-self | own broadcasts count on loopback | 7 |
| P-coda-view-change-counts | view change by count conditions | 7 |
| P-cs-f1 | pulled chain accepted on f+1 identical (cap, hash) | 7 |
| P-fallback-wait | whole PathVote waits up to D + 2Δ | 7 |
| P-no-chunks | votes without chunks; C validity rule dropped | 7 |
| P-persist-received | received messages not persisted | 7 |
| P-quorum | Alg. 1 thresholds by stake (n − f at equal stake; argued for n ≠ 3f+1) | 7, 5.8 |
| P-repeat-alive | broadcasts alive until CapAgreed | 7 |
| P-self-direct | own Chorus messages counted when sent | 7 |
| P-speculate-wait | speculation waits for DA | 7 |
| P-tie | tie-break rule | 7 |
| (open question, no id) | Chain/State Sync form their own certs | 5.1, 6 |
