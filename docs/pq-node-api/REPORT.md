# PQ Node Components & API: interface report

> This report predates the rewrite of Cadence, Coda and the Conductor on 2026-12-21. For those three, `findings.md` is current. The same holds for the transport of F-transport-auth and the tx ingress of F-tx-ingress, except where the tables below name them.
>
> The report describes the code of this revision, including delivery and sync. A result marked "on an earlier version of the code" comes from a run of older code and was not repeated.

## 1. Summary

- `monad-pq-api`: the contract. One Input/Output enum pair per component, plus `Component` (`monad-pq-api/src/lib.rs:109-137`), `SlotLifecycle`, `SlotStage` and a PQ `Qos`, `PersistCommand` and RLP for chain/state sync. A metablock is `Lanes<Entry>` (`Entry::Included(pid) | Excluded`, `monad-pq-api/src/lib.rs:64-68`), encoded with mcp's `Lanes` codec. mcp types are reused: `Electorate` over `Arc<ValidatorData>` and `keccak256` from mcp-ledger.
- `monad-pq-cadence`: Quantum Chorus slot instances (Alg. 1), a conductor that agrees on window deadlines with Coda (F-conductor-cap), Coda as the fallback, and per-slot persistence.
- `monad-pq-coda`: Coda (Alg. 2), signature-free view-based agreement, standalone.
- The former `monad-pq-components` is split into one crate per component: `monad-pq-da` and `monad-pq-proposing` (adapters over mcp; Proposing adds a tx channel, `TxIngress`), `monad-pq-sync` (Chain Sync, State Sync, and what they share: the stake-weighted counting in `quorum.rs`, `RecentVotes`, the `Refresher` and `Asking`), and the placeholders `monad-pq-ledger`, `monad-pq-epoch` and `monad-pq-discovery`. `monad-pq-translation` is a pure function that the Ledger calls, not a component (F-ledger-translates). `monad-pq-test-util` holds dev-only test helpers.
- `monad-pq-net`: Network (ser/de, loopback, repeater, recipients) and the Transport (authenticated sessions, leanudp fragments, a UDP dataplane; F-transport-auth).
- `monad-pq-node`: the node (one router arm per edge, file stores, the mcp ledger dir, the binary). It has 137 of the 535 tests of the monad-pq crates, 99 of them sim scenarios (section 9). On an earlier version of the code, `scripts/e2e.sh` ran it at n = 1, 4 and 8, with kill -9 restarts at n = 4 and 8.
1. No component forms a certificate. `ChainCert { prefix }` and `StateCert { state }` are stub inputs that the receiver takes as checked (F-cert-local). An agreed point is one that validators with more than a third of the stake voted exactly among their recent votes, or a cert (P-cs-f1, F-ss-floor). Every quorum and f+1 is stake-weighted (stake > floor(2T/3) and > floor(T/3)); "2f+1" read as n − f is the equal-stake case, argued, not proved, for n ≠ 3f+1 (F-quorum, P-quorum, F-coda-stake).
2. `SlotLifecycle` has three origins. Opened and Halted come from Cadence, CapAgreed from Chain Sync, and ExecAgreed from State Sync (F-lifecycle-origin). Every reused mcp component maps it with one function, `to_mcp` (F-lifecycle-map). The Ledger and State Sync have no Lifecycle input (F-ledger-lifecycle, F-ss-unused).
3. DA and Proposing have no Epoch input. By code reading, DA would panic at the next epoch (F-epoch-inputs).
4. Chain Sync commits slots without Cadence but has no Commit output (F-cs-path). The router keeps the Cadence commits that have no BlockEntry yet, and settles every other BlockEntry with `CommitPath::ChainSync` (F-cs-settle). BlockEntry lacks deadline, commit time and path (F-ledger-meta).
5. Facts repeat until a slot stage, and positions are refreshed. Nothing echoes (F-repeat, F-cs-repeat, F-ss-repeat). The latest vote of a validator is its highest point, not the last one received (F-vote-order). A node that cannot fetch the end of its log restarts the log at the agreed head and emits `BlockFloor`. State Sync then downloads an agreed state while the executed cap is below the floor (F-cs-jump, F-ss-floor). There is no `Anchor`. Open: a laggard between validators that stopped at two caps agrees no prefix, since only the latest vote is refreshed, and the chain can stop (F-cs-repeat).
6. `ChorusDAEvent` carries no chunks and no holder count, so "f+1 positive ⇒ decodable" breaks (F-da-wait, P-no-chunks). `ProposalResp` carries the proposer's `SignedProposalHeader`, so one response is checked against its pid (F-cs-proposal-check). A proposal over 400 KiB is invalid, so a `ProposalResp` fits one transport message (F-proposal-size).
7. The persistence trait states no output gate and no serialization bound; it also lacks an end-of-recovery call, a per-node sync barrier and "at least once" replay (F-persist-gate, F-cs-persist, F-recover-done, F-persist-log, F-recover-replay). Chain Sync keeps its log in a `LogRecord` store. A restarted node rebuilds its log, emits its blocks again and votes its log end (F-cs-persist). State Sync persists nothing (F-ss-unused).
8. Transport jobs the page lists but does not specify are load-bearing for PQ. The transport now has authenticated sessions and leanudp fragments up to 512 KiB (F-transport-auth). The handshake keys are stubs derived from the node id.
9. The page has no place for tx routing policy. Transactions no longer cross the node's transport. The mempool takes them from `TxIngress`, which a UDP socket feeds, and the rpc chooses the proposer (F-tx-ingress). A direct tx to a laneless validator waits up to about 3 s at n = 8 again (F-udp-laneless).

Ids `F-*` (interface) and `P-*` (paper deviation) index `findings.md`; code carries `deviation(<id>)` tags. The interface under test is `notion-snapshot.md`. Paths are relative to the repository root; bare `router.rs:N` means `monad-pq-node/src/router.rs`. Line numbers are for the code of this revision. Paper paths are relative to `~/tmp/mcp-paper/pq-cadence/`.

## 2. Master table

Legend: ✓ worked as specified · + added · − missing · ∅ unused · Δ changed · ▢ placeholder boundary. Some rows write - for missing and for an empty cell.

| Component | ✓ Worked | + added / − missing (concrete) | ∅ Unused | Δ Changed | ▢ Placeholder |
|---|---|---|---|---|---|
| Network | Send/FromWire/Lifecycle/Epoch, loopback, repeater, ser/de | + a PQ `Qos` that names a `SlotStage` (F-repeat) | `Opened`, `ExecAgreed` (F-repeat) | `Received(Inbound<M,_>)` (F-received-type), `WireOutbound` over `Vec<NodeId>` (F-net-recipients), facts repeat until `Halted(s)` or `CapAgreed(s)`, with a gap that grows from 2 Delta to 8 Delta (F-repeat, F-repeat-backoff), `W: Clone+PartialEq` (F-wire-bounds) | in-memory `W` for the sim |
| Transport | ToWire/FromWire/Peers/Epoch | + authenticated sessions over wireauth, with the peer table as the allow list (F-transport-auth), + leanudp fragments up to 512 KiB (F-transport-auth) | `LinkLatency`, `WirePriority` on `tokio-udp` (F-transport-unused) | `Epoch` sets only the fragment priority, for the validators of the last two handles (F-transport-auth), membership read at `slots().start` (F-membership) | stub handshake keys, derived from the node id (F-transport-auth), `monad-udp` on Linux, `tokio-udp` elsewhere |
| Peer Discovery | `Peers` → Transport (E1) | − a wire route for `PeerDiscoveryMessage` (F-disc-path) | `Message`, `Epoch`, `Send` (F-disc-static) | — | static table |
| Cadence | the specified outputs, the inputs but the certs | + `CommitPath::ChainSync` (F-path-sync), + `PersistKey::{Conductor, Windows}` (F-persist-key), + `CadenceWireMsg::Window`, the deadline agreement (F-no-conductor-msg, F-conductor-cap), - `Finalized` output (F-finalized-edge), - Coda view (F-coda-view-hidden) | `CodaOutput::Decide` in a slot (F-cadence-unused) | `Path`->`CommitPath` (F-path), no ChainCert or StateCert input: `CapAgreed` comes from Chain Sync as a Lifecycle input (F-lifecycle-origin, F-statecert) | stub signatures |
| DA | Command/Consensus/Resolved, `Propose` (option 1) | - `Epoch` (F-epoch-inputs), - holder count and re-query (F-da-cap), + a proposal over 400 KiB is invalid (F-proposal-size) | `ExecAgreed` (F-lifecycle-map) | signed header, chunks and pull as one `DAMessage` in and out (F-da-v2), `Pin` and `Halt` as the only commands (F-pin), keeps chunks until the agreed cap is 10 slots past them (F-da-keep) | mcp-da stub crypto, persists nothing, so a restart of all validators can stop the chain for good (F-da-replay) |
| Proposing | Lifecycle, `Propose(scope, bytes)` | + `TxIngress`, a bounded tx channel of the mempool (F-tx-ingress), - `Epoch` (F-epoch-inputs), - scheme in output (F-prop-unused) | `LinkLatency`, `ProposingTicket`, path (F-prop-unused, F-prop-path) | no `Tx` input (F-tx-ingress), `Finalized` derived from Cadence Commit (F-finalized-edge) and, for Chain-Sync slots, from BlockEntry (F-cs-settle), chaining gate at `CapAgreed` | mcp fixed-lead planner and mempool |
| Chain Sync | Commit+Resolved -> ordered `BlockEntry`, votes, Req/Resp pull, exercised by the catch-up, restart, state sync and execution scenarios | + `CapAgreed` as a Lifecycle output (F-lifecycle-origin), + `BlockFloor` output (F-cs-jump, F-ss-floor), + `held_from` in `ChainVote` (F-cs-jump), + `prior` in `MetablockResp` (F-cs-anchor), - Commit output (F-cs-path) | `Cert`, which no component sends (F-cert-local), `Halted` (F-cs-lifecycle) | votes the log end (F-cs-vote-point), an agreed prefix is voted by more than 1/3 of the stake among the recent votes (P-cs-f1), proposals checked against the header (F-cs-proposal-check), recent votes weighed at the log end (F-count-not-stake, F-cs-epoch), vote refresh, no echo (F-cs-repeat, F-cs-echo-above), one `MetablockResp` per range (F-cs-range), dense log above the floor (F-cs-dense), `Resolved` of valid proposals only (F-cs-invalid), a `LogRecord` store that a restart rebuilds the log from (F-cs-persist) | config guesses (F-cs-defaults) |
| Translation | `translate(BlockEntry) -> ExecutionBlock` (`monad-pq-translation/src/lib.rs:43`) | - deadline, commit time, path (F-ledger-meta) | - | a pure function that the Ledger calls, not a component. E14 is gone (F-ledger-translates) | identity merge |
| Ledger/Execution | BlockEntry/ApplyState/Executed | - `Lifecycle` (F-ledger-lifecycle) | - | `BlockEntry` replaces `Block`, and the Ledger translates (F-ledger-translates), keeps every block at or above its executed cap, takes `ApplyState` only if ahead (F-ledger-placeholder), `ExecState { slot, state_root }`, slot inclusive (F-execstate-cap) | keccak root chain, state copy = root (F-ledger-placeholder) |
| State Sync | votes, Req/Resp, ApplyState | + sender and recipients (F-statesync-sender), + `BlockFloor` input (F-ss-floor), + `ExecAgreed` as a Lifecycle output (F-lifecycle-origin) | `Cert`, which no component sends (F-cert-local) | `StateVote(ExecState)` (F-statevote), no Lifecycle input (F-ss-unused), downloads an agreed state while the executed cap is below the floor (F-ss-floor), serves only its own recent votes (F-ss-serve), recent votes weighed at the executed cap (F-ss-epoch) | persists nothing (F-ss-unused), config guesses (F-ss-defaults) |
| Epoch | `Sealed` once | − slot-free membership (F-membership) | `Lifecycle`, `Executed` (F-epoch-static) | — | static staking |
| RPC | - | - an own sender id is moot: txs no longer cross the transport (F-tx-ingress) | E17 has no in-node consumer (F-e17) | the rpc sends txs to `NodeConfig::tx_peers`, a UDP socket of the mempool (F-tx-ingress) | separate mcp-rpc process (F-compat) |
| Persistence | `Persist`/`Forget`, `recover(K,V)` | + `recovered(now)` (F-recover-done), - output gate in the trait (F-persist-gate), - serialization bound (F-cs-persist), - replay contract (F-recover-replay), - sync barrier (F-persist-log) | 6 of the 9 components in the node persist nothing | output gate per node step with group commit (F-persist-gate, F-persist-log), custom `PersistK` (F-persist-key) | append-only checksummed log per component with nonce sync markers (F-persist-log), Cadence, Chain Sync and Ledger only |
| Full node | - | - not built (`monad-pq-node/src/node.rs:192-198`: "todo: a full node", and startup requires a validator), a full node cannot "receive" certs, since no component forms one (F-cert-local) | - | - | - |
| Hiding | — | − not built; no `dec_shares` in `BlockEntry` | — | — | — |

## 3. Edge table

Status values: as specified · adapted (exists, but its type or meaning changed) · unused (routed, but never produced or read) · added (not on the page) · missing (needed, absent from the API) · removed (in the interface under test, but the node has no such edge). nd = not drawn.

| Edge | From → To : label | Status | Router arm | Finding |
|---|---|---|---|---|
| E1 | Discovery -> Transport : Peers | as specified (once) | 178-179 | F-disc-static |
| E2 | Transport -> Network : FromWire | as specified | 165-168 | F-node-input |
| E3 | Network -> Transport : ToWire | adapted (`WireOutbound` over node ids) | 187-191 | F-net-recipients |
| E4 | Network -> Cadence : Received | adapted (`Inbound<M>`) | 196-200 | F-received-type |
| E5 | Network -> DA : Received | adapted (`SignedHeader`, `Chunk`, `Pull` -> `DAInput::Message(DAMessage)`) | 201-212 | F-da-v2 |
| E6 | Network -> Proposing : Tx | removed (no `AppMessage::Tx`; the mempool reads `TxIngress`) | - | F-tx-ingress |
| E7 | Proposing -> DA : Propose | adapted (the router supplies the scheme) | 322-332 | F-prop-unused |
| E8 | Cadence -> DA : DACommand | adapted (mcp-da has two commands, `Pin` and `Halt`) | 239-242 | F-pin |
| E9 | DA -> Cadence : DAEvent | as specified, but insufficient | 286-289 | F-da-cap, F-pin |
| E10 | Cadence -> Proposing : Finalized | adapted (derived from Commit) | 250-253 | F-finalized-edge |
| E10' | ChainSync -> Proposing : Finalized(.., ChainSync) | added (router derives it from a BlockEntry with no Commit seen; stateful router) | 112-130, 147-155 | F-cs-settle |
| E11 | Cadence -> ChainSync : Commit | as specified (replayed on recovery) | 254-256 | F-recover-replay |
| E12 | DA -> ChainSync : Resolved | adapted (valid proposals only, with the signed header) | 290-301 | F-cs-invalid, F-cs-proposal-check |
| E13 | ChainSync -> Translation : BlockEntry | adapted (goes to the Ledger, which translates; lacks metadata) | 349-352 | F-ledger-translates, F-ledger-meta |
| E14 | Translation -> Ledger : Block | removed (a function call inside the Ledger) | 350 (comment) | F-ledger-translates |
| E15 | Ledger -> StateSync : Executed | adapted (`ExecState { slot, state_root }`, slot inclusive) | 362-363 | F-execstate-cap |
| E16 | StateSync -> Ledger : ApplyState | as specified (the Ledger takes it only if it is ahead) | 384-387 | F-ledger-placeholder |
| E17 | Ledger -> RPC : exec state | unused (Observer only) | 368-370 | F-e17 |
| E18 | RPC -> Proposing : Tx | adapted (a UDP socket into `TxIngress`; no router arm) | `monad-pq-node/src/tx_socket.rs` | F-tx-ingress |
| E19 | ChainSync -> Cadence : ChainCert | adapted (`CapAgreed`, to every reader of Lifecycle) | 343-344 | F-lifecycle-origin, F-cert-local |
| E20 | StateSync -> Cadence : StateCert | adapted (`ExecAgreed`, to every reader of Lifecycle) | 382-383 | F-lifecycle-origin, F-statecert |
| E21 | Ledger -> Proposing : ProposingTicket | unused (ignored) | 364-365 | F-prop-unused |
| E22 | Ledger -> Epoch : Executed | unused (static epoch) | 366-367 | F-epoch-static |
| nd | Cadence, ChainSync, StateSync -> Network, Cadence, DA, Proposing, ChainSync, Epoch : Lifecycle | adapted (three origins; each consumer reads what it needs) | 238, 265-282, 344, 383 | F-lifecycle-origin, F-lifecycle-map, F-repeat |
| nd | Cadence -> Ledger : Lifecycle | missing | 278-279 (comment) | F-ledger-lifecycle |
| nd | Cadence -> StateSync : Lifecycle | removed (State Sync has no Lifecycle input) | - | F-ss-unused |
| nd | Epoch -> Network, Transport, Discovery, Cadence, ChainSync, StateSync : EpochHandle | as specified | 393-406 | F-membership |
| nd | Epoch -> DA, Proposing : EpochHandle | missing (handle only at construction) | 404-405 (comment) | F-epoch-inputs |
| nd | Transport -> Proposing : LinkLatency | unused (never produced) | 169-172 | F-transport-unused |
| nd | Discovery <-> Network : PeerDiscoveryMessage | missing (no `AppMessage` variant or frame kind) | 180-181 (`match {}`) | F-disc-path |
| nd | Cadence, DA, ChainSync <-> Network : Send/Received | as specified (diagram note), DA's sends go out once, with the default Qos | 213-217, 233-237, 302-316, 338-342 | - |
| nd | StateSync <-> Network : Send/Received | adapted (sender/recipients) | 218-222, 377-381 | F-statesync-sender |
| add | Cadence -> Observer : Lifecycle, SpeculativeCommit, Commit | added (ledger dir deadline, fast time, path) | 280-281, 243-248, 257-259 | F-ledger-meta, F-speculative-unused |
| add | ChainSync -> Observer : BlockEntry | added (ledger dir) | 353-354 | F-ledger-meta |
| added | ChainSync -> StateSync : `BlockFloor(slot)` | added (a state is needed while the executed cap is below the floor) | 345-348 | F-ss-floor, F-cs-jump |
| proposed | ChainSync -> Proposing, Observer : `Committed(slot, metablock)` | missing (router workaround E10'; the ledger dir infers the path from a missing Commit) | - | F-cs-path, F-cs-settle |
| proposed | Cadence -> (consumer) : SpeculativeCommit | missing consumer | 243-248 | F-speculative-unused |

## 4. Per-component detail

### Network (`monad-pq-net/src/network.rs`, `monad-pq-net/src/repeater.rs`)
- **Worked:** ser/de, loopback, the repeater, recipients to node ids. Cadence and Coda count their own messages when sent, so they need no loopback (P-coda-self, P-self-direct).
- **Changed:**
  ```rust
  pub enum NetworkOutput<M, W> { ToWire(WireOutbound<W>), Received(Inbound<M, NodeId>) } // F-received-type
  pub enum AppMessage<C> { Cadence(C), SignedHeader(SignedHeaderMsg), Chunk(Dissemination), Pull(Pull),
                           ChainSync(ChainSyncMessage), StateSync(StateSyncMessage) }   // F-da-v2, F-tx-ingress
  pub struct Qos { pub priority: WirePriority, pub repeat_until: Option<SlotStage> } // monad-pq-api/src/network.rs:24-29
  pub enum SlotStage { Halted(Slot), CapAgreed(Slot) }                               // monad-pq-api/src/lifecycle.rs:34-40
  ```
  - A message with a stage repeats until its slot reaches that stage. `Halted{s}` drops the messages tagged `Halted(s)`, and `CapAgreed{cap}` drops every message of a slot below cap (`monad-pq-net/src/repeater.rs:138-165`; F-repeat, P-repeat-alive).
  - The first repeat comes 2 Delta after the send. The gap then doubles up to 8 Delta, with an offset of at most an eighth of the gap. Nothing resets the gap (`monad-pq-net/src/repeater.rs:28-78`; F-repeat-backoff).
  - A message without a stage goes out once. Chain and state votes go out once, and their components refresh them (F-cs-repeat, F-ss-repeat). Votes can arrive out of order, so the latest vote of a validator is its highest point (F-vote-order).
  - `WireOutbound` is over `Vec<NodeId>` (`monad-pq-api/src/network.rs:46`; F-net-recipients).
  - The in-memory `W` needs `Clone + PartialEq` (F-wire-bounds).
- **Unused:** `Opened`, `ExecAgreed` (`monad-pq-net/src/repeater.rs:138-146`).
- **Missing:** a Discovery variant (F-disc-path).
- **Evidence:** the loss scenarios lose the first copy of every Cadence message of slots 20 and 21, and repeats carry a quorum to commit them (section 9).

### Transport (`monad-pq-net/src/transport/`, `monad-pq-net/src/wire.rs`)
- The transport has three layers: the transport, the sessions and the dataplane (`monad-pq-net/src/transport/mod.rs:16-28`; F-transport-auth).
- An inbound datagram gets the node id of its session, so `Inbound::sender` is authenticated. A key that the peer table does not name gives no message.
- The case of a message is `WireAppTag`, sent as the protocol byte of the session. No frame carries a sender id.
- leanudp fragments every message but a chunk, up to 512 KiB (`monad-pq-net/src/wire.rs:77`). A chunk fills one datagram and is never fragmented (`monad-pq-net/src/transport/mod.rs:208-219`).
- `Epoch` sets only the priority. A fragmented message of a validator of the last two handles is reassembled in the priority pool (`monad-pq-net/src/transport/policy.rs`).
- The dataplane is `monad-udp` on Linux, with a queue for each priority and pacing. Elsewhere it is `tokio-udp`, with one queue (`monad-pq-net/src/transport/dataplane.rs`).
- `monad-pq-node/tests/loopback.rs` checks the transport with four processes on loopback.
- **Unused:** `LinkLatency`, and `WirePriority` on `tokio-udp` (F-transport-unused).
- **Placeholder:**
  - The handshake key of a node is derived from its `u64` id, so every node can compute every secret (F-transport-auth).
  - Membership is read at `slots().start` (`monad-pq-net/src/transport/policy.rs:68-75`; F-membership).

### Peer Discovery (`monad-pq-discovery/src/lib.rs`)
- Static table; `Peers` is emitted once.
- `PeerDiscoveryMessage` is uninhabited (`monad-pq-api/src/discovery.rs:30`), and `Send` is routed through `match {}` (F-disc-static, F-disc-path).

### Cadence (`monad-pq-cadence`)
- **Worked:** the specified outputs, and the Lifecycle origin of `Opened` and `Halted` (F-lifecycle-origin). A halt gives `Halted` (`monad-pq-cadence/src/runtime.rs:252-257`), and a `CapAgreed` gives one `Halted` for each open slot below it (`monad-pq-cadence/src/runtime.rs:264-276`).
- **Changed or added:**
  ```rust
  pub enum CommitPath { Fast, Coda, HaltingGadget, ChainSync }        // F-path, F-path-sync (monad-pq-api/src/lib.rs:96-103)
  pub enum PersistKey { Slot(Slot), Conductor, Windows }               // F-persist-key (monad-pq-cadence/src/persist.rs:32-43)
  pub enum PersistValue { Slot(SlotPersist), Conductor(ConductorPersist), Windows(WindowsPersist) }
  pub struct CadenceConfig { credential, delta, conductor: ConductorConfig {
      slots_per_window, sync_boundary_slots, slot_interval, genesis_deadline } } // F-cadence-config
  ```
  - `CadenceWireMsg` = Vote, PathVote, Finalized, Coda, Window (`monad-pq-cadence/src/message.rs:70`). `Window` carries the agreement on the first deadline of a window. There is no CapAdvance (F-no-conductor-msg, F-conductor-cap).
  - Cadence has no ChainCert or StateCert input. It reads `CapAgreed` from Chain Sync as a Lifecycle input and halts the open slots below it (`monad-pq-cadence/src/cadence.rs:193-197`; F-lifecycle-origin, F-statecert).
  - Vote, PathVote and Coda repeat until `Halted(slot)`, and Finalized until `CapAgreed(slot)` (`monad-pq-cadence/src/slot/chorus.rs:542-553`; F-repeat, P-repeat-alive).
- **Unused:** listed in F-cadence-unused.
- **Missing:**
  - The Coda view on Commit (F-coda-view-hidden).
  - Recipients sized by the slot's own epoch (`monad-pq-cadence/src/runtime.rs:236-243`; F-epoch-recipients).
- **Gaps that touch the API:**
  - The DA wait (F-pin, F-da-cap, F-da-replay).
  - Unsigned Finalized, Coda and Window (F-cadence-unsigned). The guards for this are tested on raw hostile input (F-dedup-first, F-cadence-byzantine-tests).
  - Repeat gaps against the Coda timeout (F-coda-repeat-interval).
  - Lanes are capped at 5 (F-lanes-cap-cadence).

### Coda (`monad-pq-coda`, inside Cadence)
- `CodaOutput { Broadcast, Decide, PersistChanged }` (`monad-pq-coda/src/coda.rs:61-69`). One-shot Coda has no `Abandon` (F-coda-abandon).
- Thresholds are stake-weighted: `Quorums::is_strong` is stake > floor(2T/3), and `is_weak` is stake > floor(T/3) (`monad-pq-coda/src/quorum.rs:47-54`; F-coda-stake). The leader stays round-robin by index, so many light Byzantine validators can hold consecutive views; latency only (F-coda-leader-count).
- The record holds every own message, the first votes counted behind each CANDIDATE, and the decision (F-coda-persist). `recover` sends every recorded message again (F-coda-recover).
- `recover` repeats `Decide` for a recorded decision (F-coda-decide-lost).
- A view v >= 1 runs a timer of 4 Delta, or 2 Delta while its leader was not heard (F-coda-timer).
- Bounded stores: F-coda-echo-cap, F-coda-future-dos.

### DA (`monad-pq-da/src/lib.rs`)
```rust
pub enum DAInput  { Message(Inbound<DAMessage, NodeId>) /* F-da-v2 */,
                    Lifecycle(SlotLifecycle), Command(Slot, ChorusDACommand),
                    Propose { scheme: Scheme, proposal: Proposal<Bytes> } }
pub enum DAOutput { Consensus(Slot, ChorusDAEvent),
                    Resolved { scope, header: SignedProposalHeader, message: Option<Bytes> },  // Err(InvalidEncoding) → None (F-da-adapter); header: F-cs-proposal-check
                    Send(DAOutbound /* Outbound<DAMessage, Vec<NodeId>> */) /* F-da-v2 */ }
```
- DA maps the lifecycle with `to_mcp`, as the other mcp components do. CapAgreed becomes mcp CapAdvance, and ExecAgreed gives nothing (`monad-pq-api/src/lifecycle.rs:54-62`; F-lifecycle-map).
- DA keeps a slot until the agreed cap is 10 slots past it (`KEEP_AFTER_CAP`, `monad-pq-da/src/lib.rs:49`; F-da-keep). `Da::new` sets it as the runtime's `completed_slot_retention`, so the mcp `[da]` table does not set it (`monad-pq-da/src/lib.rs:61-78`).
- A decoded proposal over `MAX_PROPOSAL_LEN`, 400 KiB, resolves as invalid (`monad-pq-da/src/lib.rs:45`, `:182-189`; F-proposal-size). mcp-da itself still encodes up to 1 MiB.
- `monad_pq_da::check_proposal` (`monad-pq-da/src/lib.rs:258`) checks a pulled proposal against its header: `Matches` | `Mismatch`. It rebuilds a hollow header as any other, and it refuses bytes over `MAX_PROPOSAL_LEN` before it re-encodes (F-cs-proposal-check, F-proposal-size).
- The router sends DA's messages once. Late data is pulled (`router.rs:312-313`).
- **Missing:**
  - `Epoch`: `Da::new` takes the handle only at construction (`monad-pq-da/src/lib.rs:61-78`). By code reading, the `expect`s at `monad-mcp-da/src/runtime.rs:125-131` would panic at the next epoch (F-epoch-inputs).
  - A `Decodable` signal and a re-query command (F-da-cap).
- **Commands:** mcp-da has `Pin`, without which nothing is pulled, and `Halt`, which drops the other pins of a halted slot (F-pin).

### Proposing (`monad-pq-proposing/src/lib.rs`)
```rust
pub enum ProposingInput { Lifecycle(SlotLifecycle), Finalized(Slot, Lanes<bool>, CommitPath),
                          LinkLatency(LinkLatency), ProposingTicket(ExecState) } // monad-pq-api/src/proposing.rs:23-32
pub enum ProposingOutput { Propose(ProposalScope, Bytes) }                        // option 1, monad-pq-api/src/proposing.rs:36-38
pub struct TxIngress(Receiver<Tx>);                                               // monad-pq-proposing/src/lib.rs:39, F-tx-ingress
```
- The mempool source takes its transactions from `TxIngress`, a bounded channel. It admits what waits there at each seal and each settle (F-tx-ingress).
- The binary feeds `TxIngress` from a UDP socket at the validator's `tx_address`, in the mcp tx frame. It does not check the sender id (`monad-pq-node/src/tx_socket.rs`, `monad-pq-node/src/lib.rs:64-76`).
- The node limits its proposal source to `MAX_PROPOSAL_LEN` (`monad-pq-node/src/node.rs:207-211`; F-proposal-size).
- `Finalized(Slot, Lanes<bool>, CommitPath)` is derived by the router from a Cadence Commit (F-finalized-edge) or a Chain-Sync BlockEntry (F-cs-settle). The path is reduced to Fast | Fallback and only logged (F-prop-path).
- **Unused:** `LinkLatency`, `ProposingTicket`, `VoteReceived` (F-prop-unused).
- **Missing:**
  - `Epoch`, which the planner takes at construction. That the planner would stop proposing at the next epoch is from code reading, not run (F-epoch-inputs).
  - The scheme in the output.

### Chain Sync (`monad-pq-sync/src/chain_sync/`)
```rust
pub struct ChainPrefix { pub cap: Slot, pub hash: ChainHash }          // hash = R_{cap-1}; monad-pq-api/src/chain_sync.rs:33-53
pub struct ChainVote { pub prefix: ChainPrefix, pub held_from: Slot }  // :55-61
pub struct ChainCert { pub prefix: ChainPrefix }                       // a stub, taken as checked; :63-67
pub enum ChainSyncInput  { Epoch(EpochHandle), Lifecycle(SlotLifecycle), Commit(Slot, Metablock),
                           Resolved(ProposalScope, SignedProposalHeader, Bytes), Cert(ChainCert),
                           Received(Inbound<ChainSyncMessage, NodeId>) }               // :101-111
pub enum ChainSyncOutput { Send(Outbound<ChainSyncMessage>), Lifecycle(SlotLifecycle), // CapAgreed
                           BlockFloor(Slot), BlockEntry(BlockEntry) }                  // :113-122
```
- **Decisions:**
  - The log is dense above its floor. A slot that Cadence never opened is overdue at once (F-cs-dense).
  - The vote is the log end, and it moves only when a block entry is emitted (F-cs-vote-point). `held_from` names the first slot whose block entry the voter serves.
  - The agreed head is a prefix that validators with more than 1/3 of the stake voted exactly among their recent votes, or the prefix of a cert (P-cs-f1). `RecentVotes` keeps the 32 highest points of each validator, and the highest is its latest vote (F-vote-order). It weighs them at each count with the table at the log end (F-count-not-stake, F-cs-epoch).
  - `CapAgreed` is the highest cap that the latest votes of more than 2/3 of the stake reach (`monad-pq-sync/src/chain_sync/mod.rs:503-513`; F-lifecycle-origin).
  - One metablock pull opens once the next slot is overdue. Its target is the highest agreed prefix that a holder of the next slot reaches, and it asks a random such holder for the range up to the target. The response carries its prior (F-cs-lag-trigger, F-cs-anchor). One response carries the whole range, up to 512 KiB (F-cs-range).
  - A proposal counts if its header is authentic and the bytes re-encode to its pid, also under a hollow header (F-cs-proposal-check). A node answers only with bytes that its log holds, so there is no `None` answer (F-cs-none).
  - The router passes only DA's valid resolutions (F-cs-invalid).
  - The log restarts at the agreed head when its end e is overdue and below the head, a request for e ended with no holder left, and the validators that do not hold e have at least 2/3 of the stake. A restart emits `BlockFloor` (`monad-pq-sync/src/chain_sync/mod.rs:566-595`; F-cs-jump).
  - The trim drops the entries below min(log end - `keep`, ExecAgreed), and emits `BlockFloor` too (`monad-pq-sync/src/chain_sync/mod.rs:482-501`).
  - Votes go out with the default Qos. The `Refresher` sends the latest vote again 2 Delta after the last send. Nothing echoes (F-cs-repeat, F-cs-echo-above).
  - Of Lifecycle, `Opened` gives the deadlines, and `ExecAgreed` bounds the trim (`monad-pq-sync/src/chain_sync/mod.rs:178-190`; F-cs-lifecycle).
- **Persisted:** the log. `PersistK` is `Slot` and `PersistV` is `LogRecord`. The record under slot s holds R_{s-1} and, once the log holds it, the entry of s. Recovery rebuilds the log from the store, emits `BlockFloor` and every stored `BlockEntry` again, and votes the log end at the first Epoch (`monad-pq-sync/src/chain_sync/mod.rs:713-714`, `:738-756`, `monad-pq-node/src/lib.rs:59`; F-cs-persist, F-cs-recover-order).
- **Missing:** a Commit output (F-cs-path; router workaround F-cs-settle).
- **Config:** `ChainSyncConfig::new(delta)` sets `keep` 4000, `vote_refresh` 2 Delta, `recent_votes` 32, `pull_after` 10 Delta, `request_timeout` 10 Delta and `max_proposal_requests` 16 (`monad-pq-api/src/chain_sync.rs:124-151`; F-cs-defaults).

### Translation (`monad-pq-translation/src/lib.rs`)
Identity merge, `translate(BlockEntry) -> ExecutionBlock` (`monad-pq-translation/src/lib.rs:43`), with `ExecutionBlock { slot, chain_hash, lanes: Vec<ExecutionLane { lane, pid, payload: Bytes }> }` (`:28-39`). The Ledger calls it when it executes a block, so it is not a component (F-ledger-translates). It carries no metadata (F-ledger-meta).

### Ledger/Execution (`monad-pq-ledger/src/lib.rs`)
- `LedgerInput { BlockEntry(BlockEntry), ApplyState(ExecStateData) }` (`monad-pq-api/src/ledger.rs:21-26`; F-ledger-translates).
- `ExecState { slot, state_root }`, with the slot inclusive. `cap()` is slot + 1 (`monad-pq-api/src/ledger.rs:40-51`; F-execstate-cap).
- The Ledger keeps every block entry at or above its executed cap, with no limit. It takes `ApplyState` only if the state is ahead, and then drops the kept blocks below the new cap (`monad-pq-ledger/src/lib.rs:57-95`; F-ledger-placeholder).
- Placeholder root chain, PersistK = the last executed slot (`monad-pq-ledger/src/lib.rs:111`; F-ledger-placeholder).
- No Lifecycle (F-ledger-lifecycle).
- E17 goes to the Observer (F-e17).

### State Sync (`monad-pq-sync/src/state_sync/`)
```rust
pub struct StateVote(pub ExecState);                                                    // F-statevote; monad-pq-api/src/state_sync.rs:22
pub struct StateCert { pub state: ExecState }                                           // a stub, taken as checked
pub enum StateSyncMessage { Vote(StateVote), StateReq { state }, StateResp { state, data } }
pub enum StateSyncInput  { Epoch(EpochHandle), Executed(ExecState), BlockFloor(Slot), Cert(StateCert),
                           Received(Inbound<StateSyncMessage, NodeId>) }                // F-statesync-sender; :42-53
pub enum StateSyncOutput { Send(Outbound<StateSyncMessage>), Lifecycle(SlotLifecycle), // ExecAgreed
                           ApplyState(ExecStateData) }                                  // :55-63
```
- State Sync needs a state while the executed cap is below the floor. It waits until the agreed state covers the floor, and then asks one random voter of it at a time (`monad-pq-sync/src/state_sync/mod.rs:207-244`; F-ss-floor).
- A failed check, a `request_timeout`, or recent votes of the voter that drop the state make it ask another voter. A valid answer from any sender gives `ApplyState` (F-ss-resp).
- `ExecAgreed` is one above the highest slot that the latest state votes of more than 2/3 of the stake reach (`monad-pq-sync/src/state_sync/mod.rs:246-257`; F-lifecycle-origin).
- A node answers a `StateReq` only for a state among its own recent votes (`monad-pq-sync/src/state_sync/mod.rs:151-157`; F-ss-serve).
- State Sync forms no cert and has no gate on its own root (F-ss-gate). The `Refresher` sends the latest vote again 2 Delta after the last send (F-ss-repeat).
- Recent votes weigh with the table at the executed cap (`monad-pq-sync/src/state_sync/mod.rs:103-106`; F-ss-epoch).
- It has no Lifecycle input and persists nothing (`monad-pq-sync/src/state_sync/mod.rs:306-308`; F-ss-unused).
- **Config:** `StateSyncConfig::new(delta)` sets `vote_refresh` 2 Delta, `recent_votes` 32 and `request_timeout` 10 Delta (`monad-pq-api/src/state_sync.rs:65-84`; F-ss-defaults).

### Epoch, RPC, Persistence, Full node, Hiding
- **Epoch:** static; `Sealed` once (F-epoch-static).
- **RPC:** the mcp-rpc process. It sends txs to `NodeConfig::tx_peers`, the UDP socket of a mempool, and not to the node's transport (F-compat, F-e17, F-tx-ingress).
- **Persistence:** §5.14.
- **Full node:** not built (`monad-pq-node/src/node.rs:192-198` requires a validator).
- **Hiding:** not built.

## 5. Cross-cutting ordering and ownership problems

### 5.1 Who emits ChainCert / StateCert
- **Problem:** the page leaves open who forms certificates. A PQ "strong QC" is a count, not an object (F-cert-local).
- **Chose:** no component forms a certificate. `ChainCert { prefix }` and `StateCert { state }` are stub inputs of Chain Sync and State Sync, and the receiver takes them as checked (`monad-pq-api/src/chain_sync.rs:63-67`, `monad-pq-api/src/state_sync.rs:24-28`; F-cert-local). No router arm sends them.
- Chain Sync emits `CapAgreed` and State Sync emits `ExecAgreed`, each from its recent votes (F-lifecycle-origin). Cadence takes `CapAgreed` as a Lifecycle input and has no cert input (F-statecert).
- **Why:**
  1. A cert without signatures cannot be checked by a receiver. The latest votes of each validator, weighed by stake, give the same agreed point (F-cert-local).
  2. The component that owns the votes knows what they agree on. Chain Sync holds the log, and State Sync holds the executed state.
  3. Otherwise Cadence would have to hold chain and state votes, their refresh rules, and the hash chain.
- **Consequence:** a `CapAgreed` above the local log halts slots that Cadence never finalized, and Chain Sync commits them (F-cs-path).
- **API should say:** an agreed point comes from the recent votes of the component that owns them. Until a real cert exists, `Cert` is a stub input.

### 5.2 SlotLifecycle: origin and consumer mapping

| Event | Origin | Network | Cadence | DA | Proposing | ChainSync | StateSync | Epoch | Ledger |
|---|---|---|---|---|---|---|---|---|---|
| `Opened{slot, deadline}` | Cadence, when the conductor opens a window (F-lifecycle-origin) | unused | ignored | opens slot | mcp Opened | the deadline after which the slot is overdue (F-cs-lifecycle) | no input (F-ss-unused) | unused | no input |
| `Halted{slot}` | Cadence, on a quorum of stake in matching Finalized, or on a cap past the slot (`monad-pq-cadence/src/runtime.rs:252-257`, `:264-276`) | ends the repeats tagged `Halted(slot)` (F-repeat) | ignored | mcp Completed | mcp Completed | ignored | no input | unused | no input |
| `CapAgreed{cap}` | Chain Sync: the highest cap that the latest votes of more than 2/3 of the stake reach (F-lifecycle-origin) | ends the repeats of every slot below cap | halts the open slots below cap (F-conductor-cap) | mcp CapAdvance, keeps 10 slots more (F-da-keep) | mcp CapAdvance, chaining gate | ignored (its own event) | no input | unused (F-epoch-static) | no input (F-ledger-lifecycle) |
| `ExecAgreed{cap}` | State Sync: one above the highest slot that the latest state votes of more than 2/3 of the stake reach (F-lifecycle-origin) | unused | ignored | nothing (`to_mcp` gives None) | nothing (`to_mcp` gives None) | bounds the trim | no input (its own event) | unused | no input |

- **Problem:**
  - Reused mcp components know one cap (`monad-pq-api/src/lifecycle.rs:50-62`).
  - The interface under test makes Cadence the origin of all four events, but only Chain Sync and State Sync hold the votes behind the two agreed caps.
- **Chose:**
  - Three origins: Cadence for `Opened` and `Halted`, Chain Sync for `CapAgreed`, State Sync for `ExecAgreed` (F-lifecycle-origin).
  - The router gives every event to every reader of Lifecycle, and each reader ignores what it does not need (`router.rs:265-282`).
  - Every reused mcp component maps the event with one function, `to_mcp` (F-lifecycle-map).
  - The repeater ends a message at its `SlotStage`. Vote, PathVote and Coda end at `Halted`, and Finalized and the window messages at `CapAgreed` (F-repeat, P-repeat-alive).
  - DA keeps a slot until the cap is 10 slots past it, for the pulls of peers just behind (F-da-keep).
- **API should say:**
  - For each event: its origin, that it is monotone, and whether it is replayed.
  - `CapAgreed` = "more than 2/3 of the stake has block entries for every slot below cap" (`monad-pq-api/src/lifecycle.rs:26`).
  - `ExecAgreed` = "more than 2/3 of the stake executed every slot below cap" (`monad-pq-api/src/lifecycle.rs:28`).
  - `Halted` is local, and it ends only the messages that name it.

### 5.3 DA vs Proposing ownership of Propose (option 1 vs 2)
- **Problem:** the page offers two `ProposingOutput` shapes: option 1, `Propose(ProposalScope, Bytes)`, and option 2, `Propose(FirstHopDissemination)`. DA's `Propose` input carries the comment "could move to proposing component".
- **Chose:** option 1. Proposing emits bytes; DA owns encoding, signing and first-hop dissemination (`monad-pq-api/src/proposing.rs:36-38`).
- **Why option 1:**
  - mcp-da is reused unchanged: DA builds the signed header and the first-hop disseminations from `DAInput::Propose` (F-equivocation-untested), and nothing is lost compared with mcp-node, whose DA also passes no send order (F-da-adapter).
  - Option 2 would move the encoder and the proposer's signing key into Proposing.
- **Gaps:** the scheme is not in the output, so the router supplies it (`router.rs:322-332`; F-prop-unused).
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
- **Resolved:** `ProposalResp { scope, header, bytes }` carries the proposer's `SignedProposalHeader`, and `DAOutput::Resolved` carries the header, so Chain Sync can serve it. `check_proposal` (`monad-pq-da/src/lib.rs:258`) returns `Matches` (one response suffices) or `Mismatch` (the asked responder fails).
- **Chose for `None`:** there is no `None` answer. `bytes` is plain `Bytes`, and a node answers only with bytes that its log holds (F-cs-none, F-codec).
- The router passes only DA's valid resolutions to Chain Sync (`router.rs:290-301`; F-cs-invalid).
- **Why:** an included proposal that DA finds invalid needs a faulty quorum, because the validators that voted or adopted it decoded it. A slot with such a proposal stalls with or without a `None` (F-cs-invalid).
- **API should say:** `ProposalResp` carries the `SignedProposalHeader` and the bytes, with no `None`. A proposal is at most 400 KiB, so a response fits one transport message (F-proposal-size).

### 5.6 Completion at halting vs Commit
- `Commit` precedes `Halted` (`monad-pq-api/src/cadence.rs:37-39`).
- A slot halted by a `CapAgreed` gets no Cadence Commit. Chain Sync commits it (F-cs-path, F-path-sync).
- The router settles such slots in Proposing (`router.rs:112-130`; F-cs-settle). It keeps the slots that Cadence committed and that have no BlockEntry yet. When a BlockEntry comes with no Commit seen, it emits `Finalized(.., ChainSync)`. On `BlockFloor` it drops the commits below the floor (`router.rs:147-155`). That is protocol state in the router.
- A halt ends the repeats of Vote, PathVote and Coda, but not of Finalized (F-lifecycle-origin, P-repeat-alive). A crashed validator can halt a slot without its PathVote (F-halted-without-pathvote).
- **API should say:** commits have two sources, with `ChainSyncOutput::Committed` as a real edge. `Halted` ends only the messages that name it.

### 5.7 Commit replay and idempotence after recovery
- `recovered(now)` re-emits `Opened`, own messages, `Commit`, `Halted`, and possibly `SpeculativeCommit` (F-recover-replay). The contract comment says this (`monad-pq-api/src/cadence.rs:37-39`).
- Chain Sync rebuilds its log from its store at each boot, and emits `BlockFloor` and every stored `BlockEntry` again (F-cs-persist). The Ledger ignores a block entry below its executed cap. The ledger dir keeps the first copy (F-ledger-meta).
- Coda repeats `Decide` after `recover` (F-coda-decide-lost).
- Cadence does not re-emit `CapAgreed` for its recovered cap (F-cap-not-replayed). By code reading, Chain Sync emits `CapAgreed` again once the votes come back, because it starts each boot with no announced cap (`monad-pq-sync/src/chain_sync/mod.rs:98-119`).
- **API should say:** "at least once, same value", and list what is state-only.

### 5.8 Quorum definition
- The paper's model is n = 3f+1 (`sections/3-model.tex:5`), and 2f+1 is a quorum only there. At n = 6, two disjoint 2f+1 sets exist with no faults (F-coda-stake).
- **Chose:** every quorum is stake > floor(2T/3) (`supermajority_threshold`) and every f+1 is stake > floor(T/3) (`honest_threshold`), T the total stake of the slot's epoch. This holds in Chain Sync and State Sync (`monad-pq-sync/src/quorum.rs:68-85`), and in Cadence and Coda through Coda's `Quorums` (`monad-pq-coda/src/quorum.rs:47-54`). At equal stakes this is quorum n - f and small f+1, f = (n-1)/3 (F-quorum, P-quorum, F-count-not-stake, F-coda-stake).
- Chain Sync and State Sync also use "at least 2/3": the others have at most a third of the stake (`is_at_least_two_thirds`). A restart needs it for the validators that do not hold the log end (F-cs-jump).
- Counts remain only for bounds and turns: Coda's 2n values per sender, 8 pids per lane, the round-robin Coda leader (F-coda-leader-count) and per-responder answers.
- **Caveat:** for one-shot Coda, agreement, validity and termination are tested on random runs over several stake tables, not proved (P-coda-quorum).
- The paper's own §7 simulation uses quorums of 135 at n = 200 (`sections/7-evaluation.tex:7,44`), where n − f = 134.
- Chain Sync and State Sync keep no tally. They weigh the recent votes at each count, with the table at the log end and at the executed cap (F-cs-epoch, F-ss-epoch, F-tally-epoch).

### 5.9 Certificates are local and non-transferable
- `ChainCert { prefix }` and `StateCert { state }` are stubs with no signer set and no codec (F-cert-local, F-codec).
- **Consequences:**
  - A laggard checks a pulled range against an agreed prefix, which more than 1/3 of the stake voted (P-cs-f1). A state download checks the data against the agreed state (F-ss-floor, F-ss-resp).
  - The repeater has no cert to hold (F-repeat).
  - The ledger dir "proof" is the metablock RLP (F-ledger-meta).
  - Inference: a full node can only count votes, as a validator does.

### 5.10 Retransmission and abandon semantics
- A fact repeats until a slot stage, and a position is refreshed. Nothing echoes (F-repeat, F-cs-repeat, F-ss-repeat).
- A Cadence message names its stage in the PQ `Qos`. Vote, PathVote and Coda end at `Halted(slot)`, and Finalized and the window messages at `CapAgreed(slot)` (`monad-pq-cadence/src/slot/chorus.rs:542-553`; F-repeat, P-repeat-alive). `RepeatUntil` is gone from the PQ crates.
- The first repeat comes after 2 Delta, and the gap doubles up to 8 Delta. Nothing resets the gap (F-repeat-backoff).
- DA's messages go out once, and late data is pulled (`router.rs:312-313`).
- Chain and state votes go out once. A `Refresher` sends the latest vote again 2 Delta after the last send (F-cs-repeat, F-ss-repeat).
- A vote can arrive after a higher vote of the same validator. The latest vote of a validator is its highest point, not the last one received, and `held_from` belongs to the latest vote (F-vote-order).
- `a_long_stall_of_a_full_window_recovers_on_a_narrow_uplink` passes now (F-repeat-overload). The repeats are still not bounded by the uplink, and n = 190 was not measured again.
- A partitioned minority gets no repeats after the heal and recovers through Chain Sync (F-repeat-minority; the 3|1 scenario).
- One-shot Coda has no `Abandon`. Its messages end at `Halted` like the other slot messages (F-coda-abandon, F-cadence-abandon).
- The node warns when the first gap exceeds Coda's view timeout of 4 Delta (`monad-pq-node/src/config.rs:146-157`; F-coda-repeat-interval). The mcp `[repeater]` table is unused (F-config-unused).

### 5.11 The DA wait problem
- **Problem:** votes carry no chunks (P-no-chunks), so decodes become waits for DA `Resolved` (F-da-wait).
- **Termination (argued, not proved):** fine for quorum-backed roots. Unbounded for roots with f+1 votes, hence the D + 2Δ cutoff (P-fallback-wait, P-speculate-wait).
- **Supporting mechanics:**
  - DA pulls only what is pinned. From the own vote on, Cadence pins the root it voted for and every root with f+1 positive votes. After finalizing it pins the finalized root. A pin only adds to the earlier ones (F-pin).
  - DA keeps the first two proposals of a lane and every pinned one, and no pin drops a proposal (F-da-wait).
  - The reproducer of the old conflict, `a_voter_pinned_to_a_rival_root_accepts_a_fast_entry`, passes on the DA model of the Cadence sim. The real DA was not run on that case (F-pin).
  - Resolutions cannot be bounded without a re-query (F-da-cap; regression `decoded_junk_does_not_hide_the_root_of_the_quorum`).
  - DA must re-report after a restart, and the real DA does not: it persists nothing and starts empty, so a restart of all validators can stop the chain for good. Open; DA persistence is deferred (F-da-replay).
- **API should say:** add `Decodable{pid, holders}` and `QueryResolution{j, pid}`, and state DA's re-report duty.

### 5.12 Fragmentation and datagram size for PQ signatures
- ML-DSA-44 votes (2420 B), `ProposalResp` and `StateResp` exceed one datagram (F-pq-datagram). Signatures here are stubs, so ML-DSA traffic was not run; the sizes are computed.
- leanudp fragments every message but a chunk, up to 512 KiB (`monad-pq-net/src/wire.rs:77`; F-transport-auth). The kind-7 fragments are gone.
- A proposal over 400 KiB is invalid, so a `ProposalResp` fits one message (F-proposal-size).
- One `MetablockResp` carries the whole requested range. About 3000 full slots fit 512 KiB. With `keep` 4000, a node between about 3100 and 4000 slots behind gets no answer, and restarts its log (F-cs-range).
- On an earlier version of the code, kill -9 and restart at n = 4 and n = 8 pulled about 30 downtime slots through Chain Sync with no `frame exceeds the mtu` warnings (F-binary-persist; section 9). That run used the kind-7 fragments.
- **Remaining costs:** this report did not check how leanudp behaves under fragment loss or how it paces fragments.
- Lanes are capped at 5 (F-lanes-cap-cadence).
- **API should say:** the maximum message size, per-message caps, and whether Transport or the sender splits.

### 5.13 Sender authentication
- **Problem:** `Inbound.sender` is documented as authenticated (`monad-mcp-common/src/lib.rs:191`). The transport now takes it from the session (F-transport-auth). The handshake keys are stubs derived from the node id, so every node can compute every secret.
- Unsigned `Finalized`, Coda and Window messages let f+1 forged senders finalize anything (F-cadence-unsigned). The node scenarios reproduce this, and the f-sender cases hold (F-spoofing).
- Forged chain votes from f+1 senders no longer move a cap, because nothing echoes (F-cs-echo-forged).
- Transactions do not cross the transport. A UDP socket feeds the mempool and does not check the sender id (F-tx-ingress).
- Cadence's cheap guards: the first message of a sender counts and a later one is dropped unverified; a vote or path vote that failed its signature check is remembered (a digest, 256 per slot) and dropped unverified when re-sent (F-dedup-first).
- **API should say:** Transport owns PQ channel authentication with a PQ handshake key per node, or `Finalized` is signed.

### 5.14 Persistence API
| Aspect | Page | What we needed | Finding |
|---|---|---|---|
| Key shape | `K = Slot` default | `PersistKey{Slot, Conductor, Windows}`; Coda keeps one whole value per slot | F-persist-key, F-coda-persist |
| End of recovery | per-entry `recover` | `recovered(now)`, called even with an empty store and before any input | F-recover-done, F-start, F-cs-recover-order, F-coda-recover |
| Ordering gate | "blocked until fsync" (prose; not in the trait) | outputs staged until persists drain. The binary group-commits: `Node::poll` syncs every store once before it releases any output (`monad-pq-node/src/node.rs:362-369, 391-397`), so the contract holds per node step, not per component call | F-persist-gate, F-persist-log |
| Serializability | `De/Serialize` in the sketch, not in the trait | trait has `Ord + Clone` (`monad-pq-api/src/lib.rs:112-113`); `FileStore` needs `Encodable + Decodable` (`monad-pq-node/src/persist.rs:102-103`); the driver's `Store` trait has `apply`/`sync`/`entries` (`monad-pq-node/src/persist.rs:32-42`) | F-cs-persist |
| Durability format | — | (1) Each record is `[len u32][rapidhash(len) u32][rapidhash(payload) u64][rlp command]`. (2) A sync marker follows every sync; its payload is a per-compaction random 16-byte nonce plus the marker's own byte offset. (3) A compacted log starts with an offset-0 marker; without it, `open` refuses the log. (4) Only a marker with the log's nonce at its own offset counts, so payload bytes cannot forge one. (5) Damage after the last marker is a torn tail and is dropped; damage before a marker makes `open` return `InvalidData` (`monad-pq-node/src/persist.rs:105-169, 252-291`) | F-persist-log |
| Loss across a crash | — | Cadence does not re-emit `CapAgreed`, received messages are not persisted, Coda repeats `Decide` | F-coda-decide-lost, F-cap-not-replayed, P-persist-received |
| Who persists | — | Cadence, Chain Sync and Ledger (`monad-pq-node/src/lib.rs:51-62`), DA and State Sync rely on peers, the binary refuses to start without `persist_dir` unless `ephemeral` | F-da-replay, F-cs-persist, F-ss-unused, F-binary-persist |

### 5.15 Epoch inputs missing for DA and Proposing
- DA and the planner keep their construction-time handle.
- By code reading, not run: DA would hit `expect` at the next epoch (`monad-mcp-da/src/runtime.rs:125-131`), and the planner would stop proposing (F-epoch-inputs).
- Related gaps: Cadence sizes recipients from the current handle (F-epoch-recipients); Transport has no slot-free membership (F-membership).

### 5.16 Ledger metadata missing from BlockEntry / ExecutionBlock
- The ledger dir needs per slot: deadline, finalization time, path, fast time, proposers and proof.
- `lane_decoded_at_ns` has no source (`monad-pq-node/src/ledger_sink.rs:180`). The node joins the rest in a side table (`monad-pq-node/src/ledger_sink.rs:19-26`; F-ledger-meta).
- Paths are lost to Fast | Fallback (F-path, F-prop-path). SpeculativeCommit has no consumer (F-speculative-unused).
- **Timing:** commits precede deadlines. In the final e2e runs, on an earlier version of the code, seal to finalize was at most 34 ms, so latency is mostly the wait for a lane (F-early-commit; section 9).
- **API should say:**
  - `BlockEntry` (and `ExecutionBlock`) carry `path`, `deadline` and `committed_at`, so no side table is needed.
  - Per-lane decode time comes from DA if the dir keeps it.
  - `SpeculativeCommit` gets a consumer or is dropped.

### 5.17 Chain Sync restart and state download, without an anchor
- **Resolved again (F-cs-jump):** there is no `Anchor`, no `live_to_statesync` and no `statesync_to_live`. A node far behind restarts its log, and State Sync downloads a state.
- Chain Sync restarts its log at the agreed head when a fetch of its log end e failed. Then e is overdue and below the head, a request for e ended with no holder left, and the validators that do not hold e have at least 2/3 of the stake. A holder that claims e and does not answer delays the restart by one `request_timeout`.
- A restart and a trim emit `BlockFloor` (`monad-pq-sync/src/chain_sync/mod.rs:496-501`). The router gives it to State Sync (`router.rs:345-348`).
- While the executed cap is below the floor, State Sync waits until the agreed state covers the floor. Then it downloads that state from one voter at a time (F-ss-floor).
- The Ledger keeps the blocks at or above its executed cap. After an applied state it goes on with the blocks it already has (F-ledger-placeholder).
- The trim keeps the entries above min(log end - `keep`, ExecAgreed), so a global execution stall stops the trim (scenario `a_global_execution_stall_stops_the_trim`, section 9).
- Chain Sync keeps its log in a store, so a node that restarts goes on from its stored log (F-cs-persist). F-cs-unchained-restart is resolved, and F-cs-reach and F-cs-anchor-lost are removed.
- The node has no ledger history below the floor.
- **Open:**
  - A `MetablockResp` of more than about 3000 full slots does not fit 512 KiB (F-cs-range).
  - The epoch that weighs recent votes at slots of two epochs (F-cs-epoch, F-ss-epoch).
  - A download that the floor condition no longer needs runs on (F-ss-floor).
- **API still could say:** a `MetablockResp` part ends at a prefix that the requester can check (F-cs-range).

### 5.18 Tx routing policy has no home
- **Problem:** the RPC note says txs go "to txpool/proposing component or next proposer", but `ProposingOutput` has only `Propose`. Lanes are capped at 5 (`MAX_PROPOSER_SET_SIZE`), so at n = 8, at any slot, three validators hold no lane. A tx sent directly to such a validator waits for its next lane, about 29 slots: max 2.86-2.98 s over udp_self and udp_other in four early runs (F-udp-laneless).
- **Chose:** a transaction is not a message of the node. The mempool takes it from `TxIngress`, and the binary feeds `TxIngress` from a UDP socket at the validator's `tx_address` (F-tx-ingress).
- The rpc sends to `NodeConfig::tx_peers` and chooses a lane holder. `ProposingOutput::Forward` and its forward logic are gone.
- **Consequence:** a direct `mcp-tx --node <i>` to a laneless validator waits up to about 3 s at n = 8 again. This was not re-measured. The rpc path is not affected (F-tx-ingress, F-udp-laneless).
- The e2e runs in section 9 had forwarding. In the final n = 8 run, the direct-UDP max was 294 / 385 ms (udp_self / udp_other) (F-prop-forward).
- **API should say:** where a transaction enters the node, and who chooses its proposer.

## 6. Open questions on the page, answered from experience

> "should statesync/chainsync emit chain cert/exec cert on their own?"

No. Chain Sync and State Sync emit `CapAgreed` and `ExecAgreed` from their recent votes, and a cert is a stub input (section 5.1; open-question entry, F-cert-local).

> "how do we design API for exporting metrics?"

No design was tested. What exists:
- A non-component `Observer(Observation)` sink in the router (`router.rs:71-80`), fed by Lifecycle, SpeculativeCommit, Commit, BlockEntry and Executed.
- Gaps it exposed:
  - The Coda view is not observable (F-coda-view-hidden).
  - `lane_decoded_at_ns` has no source (F-ledger-meta).
  - Repeat counts live inside Network (F-repeat-minority).

| Quote from the page | Answer |
|---|---|
| "peer disc must talk to transport directly? the recipient's ip may not be known." | Not exercised (static table). It needs an `AppMessage` variant and a frame kind (F-disc-path). |
| Transport `// maybe LinkLatency(Map<NodeId, Latency>)` | Never produced or consumed (F-transport-unused, F-prop-unused). |
| DA `// could move to proposing component` / Proposing "option 1 / option 2" | Keep in DA (option 1); add the scheme to the output (§5.3). |
| Proposing `// VoteReceived(..), FastQcFormed(..)` | Not needed by any planner here (F-prop-unused). |
| RPC "forward to txpool/proposing component or next proposer" | The rpc chooses the proposer and sends the tx to the tx socket of that validator, which feeds its mempool (F-tx-ingress). A direct tx to a laneless validator waits up to about 3 s at n = 8 (F-udp-laneless). |
| ExecState "maybe include a handle to query the state?" | Not exercised; no consumer needed it (F-e17, F-prop-unused). |
| Chain Sync "fix: maybe broadcast invalid vote? f+1 certifies a none entry." | Not needed: there is no `None` answer. An invalid included proposal needs a faulty quorum, and the router passes only valid resolutions (F-cs-none, F-cs-invalid). |
| Epoch `/* query staking? */` | Not exercised (F-epoch-static). |
| Network `// todo: merge these da message types` | Done for DA's input and output; the wire keeps three messages (F-da-v2, §5.4). |
| Persistence "We also want to think about how to simulate crashing." | The sim keeps in-memory stores across a crash and recovers through `recover` + `recovered`. The restart scenario checks that the Ledger's first Executed after the boot is its state before the crash (section 9). On an earlier version of the code, the binary was kill -9'd in e2e (F-binary-persist). |
| Full node "Secondary Raptorcast: todo." | Not exercised. |

## 7. Paper deviations (P-*)

Algorithms: Alg. 1 = `algorithms/quantum-chorus.tex`, Alg. 2 = `algorithms/coda.tex`.

| Id | Rule | What we did | Why |
|---|---|---|---|
| P-no-chunks | Alg. 1 Vote ⟨Vote, E, C, σ⟩, and the vote-validity rule on C, `ln:qv:allornothing` (`algorithms/quantum-chorus.tex:30`) | votes carry no chunks and the C rule is dropped; DA relays chunks. A positive own entry needs HeaderReceived + ObligationFulfilled by D, or a valid DA `Resolved` by D | paper §7 deployment; the root of F-da-wait |
| P-fallback-wait | Alg. 1 Step 3, f+1 case (path vote at D + Δ) | use DA's result. While any lane's f+1 root is unresolved, the whole PathVote waits, up to D + 2Δ; then that lane's entry is ⊥ (`monad-pq-cadence/src/slot/chorus.rs:334-348`) | f+1 votes no longer imply decodability |
| P-speculate-wait | Alg. 1 speculate | wait for DA to resolve each fast root; skip if already finalized | no local decode |
| P-tie | Alg. 1 Step 3 "ties broken arbitrarily" (`sections/4-quantum-chorus.tex:70`) | of the DA-decoded roots with f+1 positive votes, the one with the most stake, then the lowest pid. The adoption rule ranks roots the same way | determinism |
| P-clean | Alg. 1 Step 4 "first set obtained" | no set is frozen. At D + 2 Delta or later, adoption reads every entry accepted so far, and a clean set that adopts a root goes before one that adopts bottom | one false claim of exclusion does not exclude a lane |
| P-self-direct | own messages | own Vote/PathVote/Finalized count when sent, and a looped-back copy is ignored | Coda does the same (P-coda-self) |
| P-quorum | every 2f+1 / f+1 of Alg. 1; paper model n = 3f+1 (`sections/3-model.tex:5`) | stake > floor(2T/3) / > floor(T/3) (n − f / f+1 at equal stake); adoption at n > 3f+1 takes the most-backed f+1 root (P-tie) | F-quorum. Argued, not proved for n ≠ 3f+1; tested at n = 4, 8. Paper §7 uses quorums of 135 at n = 200, where n − f = 134 |
| P-persist-received | Alg. 1 "persist all received messages" | persist own messages and decisions only | peers' repeats redeliver |
| P-repeat-alive | §6 completion: a halted slot's broadcasts stay alive | only Finalized repeats until CapAgreed. Vote, PathVote and Coda end at the local halt. The gap grows from 2 Delta to 8 Delta (F-repeat-backoff) | once a correct validator halts, the others finalize from its Finalized, which keeps the halting bound, links are lossy (F-repeat) |
| P-cs-f1 | page: "received metablock is validated against chain cert"; paper §6 (`sections/6-conductor.tex:36`): once f+1 have named a point or a later one, with hashes on a single chain, fetch and check | a pulled range counts if its prior equals my prefix at the same cap, and its fold gives the target of the open pull or an agreed prefix. An agreed prefix is one that more than 1/3 of the stake voted exactly among their recent votes, or the prefix of a cert. Nothing echoes (F-cs-echo-above); one open pull (F-cs-lag-trigger) | no transferable cert exists (F-cert-local); this deviates from the page more than from the paper |
| P-coda-quorum | Alg. 2 at n != 3f+1 | removed with one-shot Coda. Every 2f+1 and f+1 is a stake threshold (F-coda-stake) | agreement, validity and termination are tested on random runs over several stake tables, not proved |
| P-coda-leader | Alg. 2 leader(V) | (V - 1) mod n for V >= 1. The dummy view 0 has no leader | callers must agree |
| P-coda-first-wins | Alg. 2 "messages from different validators" | per view, the first PROPOSAL of its leader and the first VOTE-1 and VOTE-2 of each sender count. CANDIDATE and SAFE may name several values, each counted once | a correct validator sends one of each |
| P-coda-decided-value | Alg. 2 persistent memory | persist the decided value, not a flag | `decided()` survives a crash |
| P-coda-entry-choice | Alg. 2 entry "some x" | a view is entered on the first value that reaches 2f+1 SAFE. There is no catch-up rule | reproducible runs |
| P-coda-view-change-counts | Alg. 2 view change "every set S" | removed with one-shot Coda. CANDIDATE names each value that the first votes of the view support with f+1 | computable form |
| P-coda-before-start | Alg. 2 rules before start | an instance takes part from its creation, and `start` only gives its vote in the dummy view | messages before the own start count |
| P-coda-self | Alg. 2 own broadcasts | an own message counts when sent, and a looped-back copy is ignored | the caller needs no loopback |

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
// Opened and Halted come from Cadence, CapAgreed from Chain Sync, ExecAgreed from State Sync  F-lifecycle-origin
pub enum SlotLifecycle {
    Opened { slot: Slot, deadline: Timestamp },
    Halted { slot: Slot },      // local; ends only the messages tagged Halted(slot)  F-lifecycle-origin, P-repeat-alive
    CapAgreed { cap: Slot },    // > 2/3 of the stake has block entries below cap; derived again from the votes after a boot  F-lifecycle-map, F-cap-not-replayed
    ExecAgreed { cap: Slot },   // > 2/3 of the stake executed below cap; bounds the Chain Sync trim  F-lifecycle-map, F-ledger-lifecycle
}

// ---------- qos (in the tree) ----------
pub enum SlotStage { Halted(Slot), CapAgreed(Slot) }                    // a fact repeats until its slot stage  F-repeat
pub struct Qos { pub priority: WirePriority,
                 pub repeat_until: Option<SlotStage> }  // None: sent once; the owner refreshes a position  F-cs-repeat, F-ss-repeat

// ---------- network / transport / discovery ----------
pub type WireOutbound<W> = Outbound<W, Vec<NodeId>, WirePriority>;      // F-net-recipients (in the tree)
pub enum NetworkInput<M, W> { Send(Outbound<M>), FromWire(WireInbound<W>), Lifecycle(SlotLifecycle),
                              Epoch(EpochHandle) }
pub enum NetworkOutput<M, W> { ToWire(WireOutbound<W>), Received(Inbound<M, NodeId>) } // F-received-type
pub enum AppMessage<C> { Cadence(C), SignedHeader(SignedHeaderMsg), Chunk(Dissemination), Pull(Pull), // F-da-v2
                         ChainSync(ChainSyncMessage), StateSync(StateSyncMessage),          // no Tx  F-tx-ingress
                         Discovery(PeerDiscoveryMessage) /* F-disc-path */ }
pub const MAX_MESSAGE_LEN: usize = 512 * 1024;  // leanudp fragments; a chunk fills one datagram  F-transport-auth
pub struct PeerInfo { pub addr: SocketAddr, pub key: PqPublicKey }  // a PQ handshake key, not one derived from the id  F-transport-auth, F-cadence-unsigned
pub type PeerTable = BTreeMap<NodeId, PeerInfo>;
// EpochHandle: fn members(&self) -> impl Iterator<Item = NodeId>     // slot-free  F-membership

// ---------- cadence ----------
pub enum CadenceInput<C> { Epoch(EpochHandle), Message(Inbound<C, NodeId>), DAEvent(Slot, ChorusDAEvent),
                           Lifecycle(SlotLifecycle) }  // CapAgreed halts the open slots below cap; no cert inputs  F-lifecycle-origin, F-statecert
pub enum CadenceOutput<C> {
    Message(Outbound<C>),                 // recipients sized by the epoch the slot was opened in  F-epoch-recipients
    Lifecycle(SlotLifecycle), DACommand(Slot, ChorusDACommand),
    SpeculativeCommit(Slot, Metablock),   // give it a consumer or drop it   F-speculative-unused
    Commit(Slot, Metablock, CommitPath),  // at least once; may never come for a slot halted by CapAgreed  F-recover-replay, F-cs-path
}

// ---------- DA ----------
pub enum DAInput { Message(Inbound<DAMessage, NodeId>) /* F-da-v2 */,
                   Lifecycle(SlotLifecycle),  // to_mcp; keeps a slot until the cap is 10 past it  F-lifecycle-map, F-da-keep
                   Command(Slot, ChorusDACommand),
                   Propose { scheme: Scheme, proposal: Proposal<Bytes> },
                   Epoch(EpochHandle) }                                  // F-epoch-inputs
// after recovered(), DA should re-report HeaderReceived / ObligationFulfilled /
// Resolved for every slot it sees Opened again; today it does not   F-da-replay
// ChorusDACommand  += QueryResolution { j: Lane, pid: ProposalId }     // F-da-cap
// ProposalDAEvent  += Decodable { pid: ProposalId, holders: ValidatorSet } // F-da-wait
// a lane holds several pins, and a pin only adds to the earlier ones   F-pin (in the tree)
pub enum DAOutput { Consensus(Slot, ChorusDAEvent),
                    Resolved { scope: ProposalScope, header: SignedProposalHeader,  // F-cs-proposal-check (in the tree)
                               message: Option<Bytes> },  // None also above 400 KiB  F-proposal-size (in the tree)
                    Send(DAOutbound) /* F-da-v2 */ }

// ---------- proposing (option 1) ----------
pub enum ProposingInput { Lifecycle(SlotLifecycle),
    // renamed from the page's Finalized: it has two sources now
    Committed(Slot, Lanes<bool>, CommitPath),  // from Cadence Commit AND ChainSync Committed  F-finalized-edge, F-cs-settle
    LinkLatency(LinkLatency), ProposingTicket(ExecState),
    Epoch(EpochHandle) }                       // the planner's schedule  F-epoch-inputs
// no Tx input: the mempool reads TxIngress, fed outside the transport  F-tx-ingress (in the tree)
pub enum ProposingOutput {
    Propose { scope: ProposalScope, scheme: Scheme, bytes: Bytes }, // F-prop-unused
}

// ---------- chain sync ----------
pub struct ChainPrefix { pub cap: Slot, pub hash: ChainHash /* R_{cap-1} */ }  // F-cs-jump (in the tree)
pub struct ChainVote { pub prefix: ChainPrefix, pub held_from: Slot }           // held_from is not hashed  F-cs-jump (in the tree)
pub struct ChainCert { pub prefix: ChainPrefix }                                // a stub, taken as checked  F-cert-local
pub enum ChainSyncInput { Epoch(EpochHandle),
    Lifecycle(SlotLifecycle),                // Opened gives deadlines, ExecAgreed bounds the trim  F-cs-lifecycle
    Commit(Slot, Metablock),
    Resolved(ProposalScope, SignedProposalHeader, Bytes),  // valid proposals only  F-cs-proposal-check, F-cs-invalid
    Cert(ChainCert),                                       // F-cert-local
    Received(Inbound<ChainSyncMessage, NodeId>) }
pub enum ChainSyncOutput { Send(Outbound<ChainSyncMessage>),
    Lifecycle(SlotLifecycle),                // CapAgreed from the recent votes  F-lifecycle-origin
    BlockFloor(Slot),                        // to State Sync, at boot, restart and trim  F-cs-jump, F-ss-floor
    BlockEntry(BlockEntry),
    Committed(Slot, Metablock) }             // replaces the router's stateful derivation  F-cs-path, F-cs-settle
pub struct BlockEntry { pub slot: Slot, pub entries: Metablock, pub proposals: Lanes<Option<Bytes>>,
    pub chain_hash: ChainHash,
    pub path: CommitPath, pub deadline: Timestamp, pub committed_at: Timestamp } // F-ledger-meta
// hiding (not built, not exercised): the page's `dec_shares` would join BlockEntry here,
// pulled by Chain Sync, and Translation would decrypt
pub enum ChainSyncMessage {
    Vote(ChainVote),
    ProposalReq { scope: ProposalScope, pid: ProposalId },
    ProposalResp { scope: ProposalScope, header: SignedProposalHeader, bytes: Bytes }, // no None  F-cs-proposal-check, F-cs-none
    MetablockReq { slots: Range<Slot> },
    MetablockResp { prior: ChainPrefix, metablocks: Vec<Metablock> },  // the whole range, up to 512 KiB  F-cs-anchor, F-cs-range
}

// ---------- state sync ----------
pub enum StateSyncInput { Epoch(EpochHandle), Executed(ExecState),
                          BlockFloor(Slot),            // a state is needed while the executed cap is below it  F-ss-floor
                          Cert(StateCert),             // F-cert-local
                          Received(Inbound<StateSyncMessage, NodeId>) }  // no Lifecycle  F-statesync-sender, F-ss-unused
pub enum StateSyncOutput { Send(Outbound<StateSyncMessage>),       // F-statesync-sender
                           Lifecycle(SlotLifecycle),               // ExecAgreed from the recent votes  F-lifecycle-origin
                           ApplyState(ExecStateData) }
pub struct StateVote(pub ExecState);                                // F-statevote (in the tree)
pub struct StateCert { pub state: ExecState }                       // a stub, taken as checked  F-cert-local
pub enum StateSyncMessage { Vote(StateVote), StateReq { state: ExecState },
                            StateResp { state: ExecState, data: ExecStateData } }  // F-ss-resp, F-codec

// ---------- ledger / translation / epoch ----------
pub enum LedgerInput { BlockEntry(BlockEntry),     // the Ledger translates  F-ledger-translates (in the tree)
                       ApplyState(ExecStateData),  // taken only if ahead  F-ledger-placeholder
                       Lifecycle(SlotLifecycle) }  // F-ledger-lifecycle
pub enum LedgerOutput { Executed(ExecState) }
pub struct ExecState { pub slot: Slot /* inclusive */, pub state_root: StateRoot }  // F-execstate-cap, F-statevote (in the tree)
pub struct ExecStateData { pub state: ExecState }
// monad-pq-translation: pub fn translate(entry: BlockEntry) -> ExecutionBlock      F-ledger-translates (in the tree)
pub struct ExecutionBlock { pub slot: Slot, pub chain_hash: ChainHash, pub lanes: Vec<ExecutionLane>,
                            pub path: CommitPath, pub deadline: Timestamp, pub committed_at: Timestamp } // F-ledger-meta
pub enum EpochInput { Lifecycle(SlotLifecycle), Executed(ExecState) }
pub enum EpochOutput { Sealed(EpochHandle) }   // route to DA and Proposing too  F-epoch-inputs

// ---------- persistence ----------
pub enum PersistCommand<K, V> { Persist(K, V), Forget { below: K } }   // K may be a component enum  F-persist-key
```

## 9. Results

### Tests and gates
`cargo test --all-features` runs 502 tests of the 13 monad-pq crates: 502 pass and 32 are ignored. The table counts the `#[test]` and `#[tokio::test]` attributes in each crate, 535 in all. With the Chain Sync store, `campaign::a_crash_after_the_pull_is_harmless` and `campaign::a_restart_takes_the_view_timer_up_again` pass and are no longer ignored. On an earlier version of the code, a count of 207 passed under cargotest (nextest, release, all features).

| Crate | Tests |
|---|---|
| api | 12 |
| cadence | 150 |
| coda | 86 |
| da | 14 |
| discovery | 1 |
| epoch | 1 |
| ledger | 8 |
| net | 52 |
| proposing | 5 |
| sync | 68 |
| test-util | 0 |
| translation | 1 |
| node | 26 unit + 99 sim scenarios + 11 eval + 1 loopback |

On an earlier version of the code, fmt, `cargo sort --grouped`, `cargo update --locked`, cargo shear and cargolint were clean, and the 22 scenarios of that time ran in about 4.3 s. This report did not repeat either check.

### Sim scenarios (`monad-pq-node/tests/scenarios/`)
What the first 22 scenarios assert, as counted on an earlier version of the code:

| Check | Scenarios |
|---|---|
| cross-node BlockEntry agreement | all 22 |
| sequential run digest == 1-thread and 4-thread parallel digests | 20 (the two n-validator `fast.rs` tests take their engine from `PQ_SIM_THREADS`; `the_parallel_engine_gives_the_sequential_run` checks fast explicitly) |
| no own-vote equivocation | 18 |
| Cadence-commit agreement as well | the 8 in `equivocation.rs`, `loss.rs` and `partition.rs` |

The rows added since (`statesync.rs`, `execution.rs`) assert BlockEntry agreement, no own-vote equivocation and equal parallel digests. In `statesync.rs` the agreement starts at the floor of the node that was behind.

| File | Test | n | Result | What it shows |
|---|---|---|---|---|
| fast.rs | `four_validators_commit_every_slot_on_the_fast_path` | 4 | pass | all slots Fast; agreed and exec caps ≥ 24 (SLOTS/2); every assigned lane included |
| fast.rs | `eight_validators_commit_every_slot_on_the_fast_path` | 8 | pass | as above |
| fast.rs | `the_parallel_engine_gives_the_sequential_run` | 4 | pass | run repeats; 1- and 4-thread digests equal sequential |
| coda.rs | `a_lane_held_by_f_plus_one_commits_on_coda` | 4 | pass | f+1 lane → Coda |
| coda.rs | `coda_changes_view_when_the_dummy_view_cannot_decide` | 4 | pass | every VOTE-2 of the dummy view is lost, so the PROPOSAL of the view-1 leader decides (read from the wire, F-coda-view-hidden) |
| coda.rs | `eight_validators_commit_a_2f_lane_on_coda` | 8 | pass | 2f lane → Coda |
| coda.rs | `eight_validators_change_view` | 8 | pass | view change |
| equivocation.rs | `an_equivocating_proposer_gets_one_entry_everywhere` | 4 | pass | 11 equivocated lanes: 7 A / 4 B / 0 ⊥, all via Coda; negative control without the twin fails (on an earlier version of the code) |
| equivocation.rs | `eight_validators_with_an_equivocating_proposer` | 8 | pass | 13 equivocated lanes: 6 A / 7 B / 0 ⊥ |
| loss.rs | `five_percent_loss` | 4 | pass | random loss alone rarely stalls a slot past the first repeat (2 Delta), so the first copy of every Cadence message of slots 20 and 21 is dropped too; resends carry those slots at a quorum; repeater-off control fails (on an earlier version of the code) |
| loss.rs | `ten_percent_loss` | 4 | pass | as above |
| loss.rs | `eight_validators_at_ten_percent_loss` | 8 | pass | as above |
| partition.rs | `halves_without_a_quorum_stall_and_resume` | 4 | pass | 2\|2 |
| partition.rs | `an_isolated_minority_catches_up` | 4 | pass | 3\|1; minority catches up via Chain Sync (F-repeat-minority) |
| partition.rs | `eight_validators_split_in_halves` | 8 | pass | 4\|4 |
| restart.rs | `a_crashed_validator_recovers_from_its_stores` | 4 | pass | the Ledger's first Executed after the boot is its state before the crash, and Chain Sync emits its blocks again from its store before any message arrives |
| restart.rs | `a_late_validator_catches_up` | 4 | pass | late start |
| restart.rs | `a_crash_between_vote_and_path_vote_does_not_change_the_votes` | 4 | pass | no second different vote (F-halted-without-pathvote) |
| restart.rs | `a_crash_after_a_coda_vote1_does_not_change_the_votes` | 4 | pass | mid-Coda VOTE-1 |
| restart.rs | `a_crash_after_a_coda_vote2_before_a_view_change` | 4 | pass | mid-Coda VOTE-2 |
| catchup.rs | `a_late_validator_catches_up_by_chain_sync` | 4 | pass | boot at slot 130 (> Cadence window 100, < `keep` 4000); slots 0..119 via ChainSync, using MetablockReq/Resp and ProposalReq/Resp |
| catchup.rs | `eight_validators_late_one` | 8 | pass | as above |
| statesync.rs | `a_validator_starting_3000_slots_late_state_syncs` | 4 | pass | `keep` 1000, an empty node boots at slot 3050, and Cadence messages to it are dropped for 30 slots. Chain Sync restarts at the agreed head, and State Sync downloads a state above the floor. The first block is at the floor, the deaf slots come by MetablockReq, and every slot from the floor equals the peers' (F-cs-jump, F-ss-floor) |
| statesync.rs | `a_validator_down_for_3000_slots_state_syncs_from_its_old_stores` | 4 | pass | as above, crashed at slot 40 and restarted from its kept stores at 3050 |
| statesync.rs | `a_late_validator_state_syncs_with_cadence_live` | 4 | pass | as the first, with no deaf window |
| statesync.rs | `a_crash_right_after_the_restart_resumes_at_the_stored_floor` | 4 | pass | `keep` 200, boot at 350, Cadence deaf for 5 slots, StateResps held 1.5 s. The node crashes at its first MetablockReq and is back 1 s later. The store of Chain Sync holds the floor at the agreed head, so the next boot goes on from there |
| statesync.rs | `a_restart_without_the_ledger_store_resyncs_the_ledger` | 4 | pass | crash at 1300, boot at 1310 without the Ledger store, `keep` 200, StateResps held 1.5 s. The Ledger keeps the blocks above the floor while State Sync downloads a state, which lies below what Chain Sync emitted by then |
| execution.rs | `a_slow_ledger_falls_behind_the_trim_and_jumps_ahead_on_a_state` | 4 | pass | `keep` 30, the Ledger of one validator gets the block of slot 100 only at the deadline of slot 200. Only that validator sends StateReq, and it executes from 99 to a state above 100 in one jump, before the block arrives, every reported state agrees (F-ss-floor) |
| execution.rs | `a_global_execution_stall_stops_the_trim` | 4 | pass | every Ledger gets the block of slot 100 late: no StateReq and no jump, ExecAgreed stays at 100 during the stall, the chain votes hold from 100 while the log end passes 160, and the trim resumes with execution (F-ss-floor) |

### Adversarial scenarios (`monad-pq-node/tests/scenarios/`)
Added after the table above; the counts above do not include them. Each asserts cross-node BlockEntry and Cadence-commit agreement and no own-vote equivocation unless it says otherwise. "ignored" tests state the wanted behaviour and fail today, or are tools.

| File | Test | n | Result | What it shows |
|---|---|---|---|---|
| sweep.rs | `a_randomized_adversarial_sweep` | 4..8 | pass | 48 seeded runs with up to f faulty validators (mute, silent proposer, liar, equivocator), loss, a partition, a crash and restart and skewed clocks before a GST: agreement always, every correct validator live after it; each run equal on the parallel engine (F-node-sweep) |
| sweep.rs | `a_long_randomized_adversarial_sweep` | 4..8 | ignored (long) | the same for 2000 seeds, or `SWEEP_SEEDS`. In release, seeds 0..2000 pass (F-vote-order) |
| sweep.rs | `the_unchained_restart_runs_are_live` | 4..8 | pass | the seeds in which the crashed validator had emitted no block: its store holds no entry, so it boots at genesis and pulls the chain (F-cs-unchained-restart) |
| sweep.rs | `more_than_f_faults_are_caught` | 4 | pass | with f + 1 mute validators, the liveness check reports every other validator stuck |
| sweep.rs | `the_seeds_cover_every_fault` | - | pass | the cases are a function of the seed, and the 48 seeds reach every fault, no run |
| sweep.rs | `describe_a_seed` | - | ignored (tool) | prints the case and the summary of `SWEEP_SEED` |
| restart.rs | `a_validator_crashing_before_its_first_chained_slot_catches_up` | 4 | pass | a late validator that crashes before its first pull lands boots at genesis again and pulls the chain (F-cs-unchained-restart) |
| restart.rs | `a_restart_of_all_validators_around_a_deadline_recovers` | 4 | ignored (fails) | restarts of all four validators every 2 ms from -90 to 40 ms around the deadline of slot 20, slots 24 and 25 stall, because DA lost the chunks behind the votes (F-da-replay) |
| wan.rs | `eight_nodes_stay_on_the_fast_path_over_the_testnet_latencies` | 8 | pass | the mcp testnet regions, delta 150 ms: at least 95 % of the slots Fast |
| wan.rs | `seven_of_eight_commit_every_slot_over_lossy_testnet_latencies` | 8 | pass | one host down and 2 % loss: the other 7 commit every slot, in agreement |
| wan.rs | `sixteen_nodes_commit_on_the_global_wan_with_skewed_clocks` | 16 | pass | public-internet regions, delta 200 ms, clocks off by normal(0, 4 ms): every slot commits, at least 90 % Fast |
| wan.rs | `the_global_wan_runs_the_same_on_the_parallel_engine` | 16 | pass | digests equal sequential, with one domain per region and one per validator |
| wan.rs | `a_long_stall_with_large_votes_recovers_on_a_wide_uplink` | 4 | pass | global WAN, ML-DSA-44-sized votes, a 300-slot stall from slot 50 on 40 Mbit/s uplinks: the clock resumes within 2 s of the heal, and 30 s after it every slot but those of the last second is emitted |
| wan.rs | `a_long_stall_with_large_votes_recovers_on_a_narrow_uplink` | 4 | pass | the same on 16 Mbit/s, four times the steady load (F-repeat-overload) |
| wan.rs | `a_long_stall_of_a_full_window_recovers_on_a_narrow_uplink` | 4 | pass | a stall from slot 90, with about 110 open slots, on 12 Mbit/s (F-repeat-overload) |
| skew.rs | `clocks_within_delta_keep_every_slot_fast_and_full` | 4, 7 | pass | offsets within ±delta in four patterns: every slot Fast, every proposal included (F-skew) |
| skew.rs | `skewed_clocks_run_the_same_on_the_parallel_engine` | 4 | pass | digests equal sequential, 1 and 4 threads |
| skew.rs | `the_fast_path_ends_where_the_proposal_lead_does` | 4, 7 | pass | halves 400 ms apart lose nothing after slot 10; 600 ms apart most slots leave the fast path and the lanes are lost |
| skew.rs | `f_clocks_off_by_seconds_cost_their_own_lanes_only` | 4, 7 | pass | f clocks ±1 s and ±5 s: all Fast, the others' lanes all included, theirs none |
| skew.rs | `clocks_apart_by_more_than_the_lead_stay_safe_and_live` | 4, 7 | pass | more than f clocks 1 s apart: Coda, every slot emitted everywhere |
| spoofing.rs | `finalized_forged_from_f_senders_changes_nothing` | 4, 7 | pass | `Finalized(⊥)` as from f validators at everyone: every slot Fast and full (F-spoofing) |
| spoofing.rs | `finalized_forged_from_non_validators_changes_nothing` | 4 | pass | as from 8 ids outside the set |
| spoofing.rs | `forged_votes_and_path_votes_fail_their_signature` | 4, 7 | pass | ⊥ votes and fast-⊥ path votes as from every validator under a foreign key take no seat (F-dedup-first) |
| spoofing.rs | `chain_votes_forged_from_f_senders_change_nothing` | 4, 7 | pass | f chain votes for a far cap move no cap |
| spoofing.rs | `coda_messages_forged_from_f_senders_keep_agreement` | 4 | pass | VOTE-1, VOTE-2, CANDIDATE and SAFE as from one validator, for the dummy view and view 1 of every lane, while Coda runs: Coda decides, all agree |
| spoofing.rs | `window_messages_forged_from_f_senders_change_no_deadline` | 4, 7 | pass | window messages as from f validators: every validator opens windows 1 and 2 with one deadline, the natural one (F-spoofing) |
| spoofing.rs | `window_messages_forged_from_f_senders_keep_the_deadline_in_range` | 4, 7 | pass | the same while a partition delays the end of window 0 and the clocks differ: the deadline lies between the smallest and the largest input of the correct validators |
| spoofing.rs | `finalized_forged_from_f_plus_one_senders_changes_nothing` | 7 | ignored (fails) | wanted: three forged `Finalized` decide nothing (F-cadence-unsigned) |
| spoofing.rs | `finalized_forged_from_f_plus_one_senders_forks_the_target_today` | 7 | pass | today: the target commits ⊥ on the halting gadget and its chain hash differs from then on; no agreement check |
| spoofing.rs | `chain_votes_forged_from_f_plus_one_senders_change_nothing` | 4 | pass | f+1 forged votes make an agreed head that no holder reaches, and no cap moves (F-cs-echo-forged) |
| restart.rs | `a_restart_beside_f_silent_validators_keeps_the_chain_moving` | 8 | pass | two mute validators and one crashed for 30 slots: nothing finalizes while it is down, every slot once it is back; parallel digests equal (F-restart-silent) |

### Local e2e (`monad-pq-node/scripts/e2e.sh`, final binary of an earlier version of the code)
Every result in this subsection is from an earlier version of the code, before F-transport-auth and F-tx-ingress. The runs had kind-7 fragments, an older Chain Sync store and tx forwarding. They were not repeated.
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

(S) = superseded by later code or entries, (R) = resolved, (X) = removed in `findings.md` because the problem no longer exists. The current state is given; stale claims are not repeated.

| Id | One line | Section |
|---|---|---|
| F-binary-persist | per-component RLP logs for Cadence, Chain Sync and Ledger (S: the `chain_sync.log` restart repro passed in e2e on an earlier version of the code and was not run again; three entries) | 5.14, 5.12 |
| F-cadence-abandon | (X) one-shot Coda has no `Abandon` | 5.10 |
| F-cadence-byzantine-tests | Cadence guards tested on hostile input, the mutation checks were not repeated on the rewrite | 4 Cadence |
| F-cadence-config | `CadenceConfig` without lane count, plus `sync_boundary_slots` | 4 Cadence |
| F-cadence-unsigned | Finalized, Coda and Window unsigned, forged f+1 senders finalize | 5.13 |
| F-cadence-unused | API items Cadence never builds or reads, no cert reaches Cadence | 4 Cadence |
| F-cap-not-replayed | Cadence does not re-emit `CapAgreed` after a restart, Chain Sync derives it again from the votes (by code reading) | 5.7 |
| F-cert-local | `ChainCert { prefix }` and `StateCert { state }` are stubs taken as checked, no component forms a cert | 5.1, 5.9 |
| F-coda-abandon | (X) one-shot Coda has no `Abandon` | 5.10 |
| F-coda-decide-lost | (R) `recover` repeats `Decide` | 5.7 |
| F-coda-echo-cap | no echoes, at most 2n values of CANDIDATE and of SAFE per sender, view and instance | 4 Coda |
| F-coda-future-dos | the 4 highest future views of each sender are kept | 4 Coda |
| F-coda-leader-count | Coda leader is round-robin by count, not stake; latency only | 4 Coda |
| F-coda-persist | `CodaPersist { sent, counted, decided }`, written whole on each change | 5.14 |
| F-coda-pid-ord | (X) `CodaValue` needs no order | - |
| F-coda-recover | `recover` sends every recorded message again and applies the rules | 4 Coda, 5.14 |
| F-coda-repeat-interval | first gap 2 Delta, below the 4 Delta view timeout, the node warns above it | 5.10 |
| F-coda-stake | Coda thresholds (R: stake-weighted; count form is the equal-stake case) | 5.8 |
| F-coda-timer | a timer of 4 Delta, or 2 Delta while the leader is not heard, in each view v >= 1 | 4 Coda |
| F-coda-view-hidden | Commit does not say which Coda view decided | 4 Cadence, 6 |
| F-codec | RLP for chain and state sync messages, with new tags, no cert codec | 5.9 |
| F-compat | reuses the mcp config, the mcp tx frame at the tx socket and the ledger dir (S: the node-to-node frame, F-transport-auth) | 4 Transport |
| F-conductor-cap | CapAgreed from Chain Sync feeds the conductor, Coda agrees on window deadlines | 4 Cadence |
| F-config-unused | unused mcp config fields, repeater gaps 2 Delta to 8 Delta | 5.10 |
| F-count-not-stake | (R) Chain Sync and State Sync weigh recent votes by stake at each count, no tally | 5.8 |
| F-cs-anchor | (X) `MetablockResp` carries its prior | 4 Chain Sync |
| F-cs-anchor-lost | (X) a recovered log always has a known floor, no `Anchor` | 5.17 |
| F-cs-defaults | Chain Sync config guesses: `keep` 4000, refresh 2 Delta, 32 recent votes, 10 Delta timeouts, 16 proposal requests | 4 Chain Sync |
| F-cs-dense | log dense above its floor, a slot never opened is overdue at once | 4 Chain Sync |
| F-cs-echo-above | (X) no validator echoes a chain vote | 4 Chain Sync |
| F-cs-echo-forged | (R) with no echo, f+1 forged chain votes move no cap | 5.13, 9 |
| F-cs-epoch | recent votes weigh with the table at the log end, two epochs open | 4 Chain Sync, 5.17 |
| F-cs-frame | `ProposalResp` crosses as leanudp fragments up to 512 KiB | 5.12 |
| F-cs-invalid | (X) the router passes only valid resolutions, `ChainSyncInput::Invalid` is gone | 3, 5.5 |
| F-cs-jump | no `Anchor`: Chain Sync restarts at the agreed head and emits `BlockFloor`, and State Sync downloads a state (S: the anchor design) | 5.17 |
| F-cs-lag-trigger | one metablock pull once the log end is overdue, to a random holder, a failed fetch of the log end may restart the log | 4 Chain Sync |
| F-cs-lifecycle | Opened gives deadlines, ExecAgreed bounds the trim, Chain Sync emits CapAgreed | 5.2 |
| F-cs-none | (X) no `None` answer: a node serves only bytes its log holds | 5.5 |
| F-cs-path | no Chain Sync Commit output, the router settles with `CommitPath::ChainSync` | 5.6 |
| F-cs-persist | Chain Sync keeps a `LogRecord` store: the record under slot s holds R_{s-1} and the entry. A restart rebuilds the log, emits the blocks again and votes the log end at the first Epoch. The contract lacks a serialization bound | 5.14 |
| F-cs-proposal-check | (R) `ProposalResp` and `Resolved` carry the `SignedProposalHeader`; `monad-pq-da` checks `Matches` / `Mismatch` | 5.5 |
| F-cs-range | one `MetablockResp` per range, up to 512 KiB, so about 3000 full slots (open) | 5.12, 5.17 |
| F-cs-reach | (X) the restart rule replaces the reach | 5.17 |
| F-cs-recover-order | Chain Sync rebuilds its log in `recovered`, its vote goes out at the first Epoch | 5.14 |
| F-cs-repeat | votes go out once, the `Refresher` sends the latest again after 2 Delta. Open: a laggard between validators at two caps agrees no prefix | 5.10 |
| F-cs-settle | the router settles a BlockEntry without a Cadence Commit, and drops commits below `BlockFloor` | 5.6 |
| F-cs-unchained-restart | (R) each stored record carries the hash of the prefix at its slot, a validator with no stored entry boots at genesis and pulls the chain | 5.17, 9 |
| F-cs-vote-point | the vote is the log end | 4 Chain Sync |
| F-da-adapter | DA adapter over the v2 runtime, no send order | 5.3 |
| F-da-cap | resolutions cannot be bounded without a re-query | 5.11 |
| F-da-keep | DA keeps a slot until the agreed cap is 10 slots past it | 4 DA, 5.2 |
| F-da-merge | superseded by F-da-v2 | 5.4 |
| F-da-release | (X) with F-da-v2 | - |
| F-da-replay | DA must re-report after a restart; verified: it persists and replays nothing (open, deferred) | 5.11 |
| F-da-unused | (X) with F-da-v2 | - |
| F-da-v2 | mcp-da v2: signed header, chunks and pull; one `DAMessage` for DA | 5.4 |
| F-da-wait | (X as a tag) the pins cover it, DAEvent still has no chunks or holder count | 5.11 |
| F-dedup-first | first message per sender counts, before verify; failed checks are remembered | 5.13 |
| F-disc-path | no wire route for discovery messages | 6 |
| F-disc-static | discovery placeholder | 4 Discovery |
| F-e17 | E17 has no in-node consumer (S: E18 = E6, F-tx-ingress) | 3 |
| F-early-commit | commits precede deadlines, seal to finalize at most 34 ms in the final runs on an earlier version of the code (two entries) | 5.16, 9 |
| F-epoch-inputs | no Epoch input for DA and Proposing (panic by code reading) | 5.15 |
| F-epoch-recipients | recipients sized by the current epoch | 5.15 |
| F-epoch-static | Epoch placeholder; E22 unused | 4 Epoch |
| F-equivocation-untested | (R) equivocating proposer built test-only via a router hook | 5.3, 9 |
| F-execstate-cap | `ExecState { slot, state_root }`, `cap()` = slot + 1 | 4 Ledger |
| F-finalized-edge | E10 derived from Commit | 3 |
| F-halted-without-pathvote | halt without PathVote after a crash | 5.6 |
| F-lanes-cap | at most 5 lanes (S: one `MetablockResp` per range, F-cs-range) | 5.12 |
| F-lanes-cap-cadence | Cadence message sizes at 5 lanes (S: ML-DSA-sized messages now fragment) | 5.12 |
| F-ledger-lifecycle | the Ledger has no Lifecycle input, it would need only ExecAgreed | 5.2 |
| F-ledger-meta | ledger dir metadata absent from BlockEntry (two entries) | 5.16 |
| F-ledger-placeholder | placeholder execution, keeps every block at or above its executed cap, `ApplyState` only if ahead | 4 Ledger |
| F-ledger-translates | Translation is a function inside the Ledger, `LedgerInput::BlockEntry` | 3, 4 Translation |
| F-lifecycle-map | one mapping, `to_mcp`, for every reused mcp component | 5.2 |
| F-lifecycle-origin | Opened and Halted from Cadence, CapAgreed from Chain Sync, ExecAgreed from State Sync | 5.2 |
| F-membership | no slot-free membership query | 5.15 |
| F-net-recipients | `WireOutbound` over `Vec<NodeId>` in the tree, as suggested | 4 Network |
| F-no-conductor-msg | (S) `CadenceWireMsg::Window` carries the deadline agreement | 4 Cadence |
| F-node-input | node input is FromWire only | 3 |
| F-node-sweep | randomized adversarial sweep of the node swarm, no failure of safety or liveness on the seeds run | 9 |
| F-path | one CommitPath for all consumers | 4 Cadence |
| F-path-sync | `CommitPath::ChainSync`: pulled metablocks whose fold reaches the agreed head | 5.6 |
| F-persist-gate | outputs staged until persists drain | 5.14 |
| F-persist-key | `PersistKey{Slot, Conductor, Windows}` | 5.14 |
| F-persist-log | record format, nonce sync markers, group commit per node step (three entries) | 5.14 |
| F-pin | the DA commands `Pin` and `Halt`; several pins per lane; the stall under equivocation no longer occurs in simulation (real DA not run) | 5.11 |
| F-pq-datagram | (S) kind-7 fragmentation, replaced by leanudp (F-transport-auth) | 5.12 |
| F-pq-kinds | (S) frame kinds, replaced by `WireAppTag` on sessions (F-transport-auth) | 4 Transport |
| F-prop-forward | (S) `ProposingOutput::Forward`, removed by F-tx-ingress | 5.18 |
| F-prop-path | mempool ignores the path | 5.16 |
| F-prop-unused | LinkLatency, ProposingTicket, scheme | 4 Proposing |
| F-proposal-size | a proposal over 400 KiB is invalid, so a `ProposalResp` fits one message | 4 DA, 5.12 |
| F-pullheader | (X) with F-da-v2 | - |
| F-quorum | (R) quorum stake > floor(2T/3), f+1 stake > floor(T/3); n − f, f+1 at equal stake | 5.8 |
| F-received-type | Received carries M, not W | 4 Network |
| F-recover-done | `recovered(now)` added | 5.14 |
| F-recover-replay | replay is at least once | 5.7 |
| F-repeat | facts repeat until a `SlotStage`, Halted or CapAgreed | 5.10 |
| F-repeat-backoff | (X) nothing resets the gap: 2 Delta, doubled up to 8 Delta | 5.10 |
| F-repeat-minority | partitioned minority recovers only by Chain Sync (S: its "UDP needs fragmentation" is now met) | 5.10 |
| F-repeat-overload | the full-window stall on 12 Mbit/s passes now, repeats are still not bounded by the uplink, n = 190 not measured again | 5.10, 9 |
| F-restart-silent | a restart beside f silent validators stalls only while it lasts: votes are persisted | 9 |
| F-rpc-self-sender | (S) txs no longer cross the transport (F-tx-ingress) | 5.13 |
| F-sender-auth | (S) the transport authenticates by session (F-transport-auth) | 5.13 |
| F-skew | clocks: nothing lost within ±delta; the proposal lead bounds the fast path; f clocks off cost their lanes only | 9 |
| F-speculative-unused | SpeculativeCommit has no consumer | 5.16 |
| F-spoofing | forged senders at the node: f change nothing, f+1 forged `Finalized` fork a validator, f+1 forged chain votes move no cap | 5.13, 9 |
| F-ss-defaults | State Sync config guesses: refresh 2 Delta, 32 recent votes, 10 Delta timeout | 4 State Sync |
| F-ss-epoch | recent votes weigh with the table at the executed cap, two epochs open | 4 State Sync |
| F-ss-floor | download an agreed state while the executed cap is below the floor, ExecAgreed from votes | 4 State Sync, 5.17 |
| F-ss-gate | (X) State Sync forms no cert and has no gate | 4 State Sync |
| F-ss-repeat | votes go out once, the `Refresher` sends the latest again after 2 Delta | 5.10 |
| F-ss-resp | one random voter at a time, any sender's valid answer counts | 4 State Sync, 5.9 |
| F-ss-serve | a node serves only a state among its own recent votes | 4 State Sync |
| F-ss-unused | no Lifecycle input, persists nothing | 5.2 |
| F-start | `recovered` opens genesis | 5.14 |
| F-statecert | (X) `CadenceInput::StateCert` is gone | 5.1 |
| F-statesync-sender | State Sync gets Inbound/Outbound | 4 State Sync |
| F-statevote | `StateVote(ExecState)`, `StateReq { state }` | 4 State Sync |
| F-tally-epoch | (X) no tally is left | 5.8 |
| F-transport-auth | sessions over wireauth, leanudp fragments up to 512 KiB, a UDP dataplane, stub handshake keys | 4 Transport |
| F-transport-unused | `LinkLatency` unused, priority unread on `tokio-udp` | 4 Transport |
| F-tx-ingress | txs enter through `TxIngress`, fed by a UDP socket, no `AppMessage::Tx`, no Forward | 4 Proposing, 5.18 |
| F-udp-laneless | a laneless validator holds a direct tx up to about 3 s at n = 8, open again since F-tx-ingress (forwarding had fixed it; two entries) | 5.18, 9 |
| F-validator-unused | items never built or consumed in the node (S: `CommitPath::ChainSync` now built by the router, F-cs-settle) | 3 |
| F-vote-order | (R) the latest vote of a validator is its highest point, not the last one received. `RecentVotes` keeps the depth highest points, and `held_from` belongs to the latest vote | 1, 4 Network, 4 Chain Sync, 5.10 |
| F-wire-bounds | in-memory W bounds | 4 Network |
| P-clean | (X) no set is frozen, adoption reads every entry accepted by D + 2 Delta | 7 |
| P-coda-before-start | an instance takes part from its creation, `start` only gives the dummy-view vote | 7 |
| P-coda-decided-value | decided value persisted | 7 |
| P-coda-entry-choice | a view is entered on the first value with 2f+1 SAFE, no catch-up rule | 7 |
| P-coda-first-wins | the first PROPOSAL of the leader and the first VOTE-1 and VOTE-2 of each sender count | 7 |
| P-coda-leader | leader(V) = (V - 1) mod n for V >= 1, the dummy view 0 has no leader | 7 |
| P-coda-quorum | (X) with one-shot Coda, agreement tested on random runs over stake tables, not proved | 5.8 |
| P-coda-self | an own message counts when sent, a looped-back copy is ignored | 7 |
| P-coda-stake-cond3 | (X) with one-shot Coda | - |
| P-coda-view-change-counts | (X) CANDIDATE replaces the view-change rule | 7 |
| P-cs-f1 | a pulled range is checked by its prior and by its fold to the pull target or an agreed prefix | 7 |
| P-fallback-wait | whole PathVote waits up to D + 2Δ | 7 |
| P-no-chunks | votes without chunks; C validity rule dropped | 7 |
| P-persist-received | received messages not persisted | 7 |
| P-quorum | Alg. 1 thresholds by stake (n − f at equal stake; argued for n ≠ 3f+1) | 7, 5.8 |
| P-repeat-alive | only Finalized stays alive until CapAgreed, the rest end at the halt | 7 |
| P-self-direct | own Chorus messages counted when sent | 7 |
| P-speculate-wait | speculation waits for DA | 7 |
| P-tie | of the DA-decoded roots with f+1 positive votes, the most stake, then the lowest pid | 7 |
| (open question, no id) | Chain Sync and State Sync form no certs, they emit CapAgreed and ExecAgreed from their recent votes | 5.1, 6 |
