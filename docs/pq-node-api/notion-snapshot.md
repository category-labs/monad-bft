# PQ Node Components & API — pinned snapshot

Source: https://app.notion.com/p/PQ-Node-Components-API-43075b0ba84080389980e711069875da
Fetched 2026-12-08T16:39:30Z (page last edited 2026-12-08T16:39:05Z). Diagram: `pq-node-components.svg` in this directory.
This is the interface under test. Do not edit; record deviations in `findings.md`.

## Diagram edges (from the SVG)

| # | From | To | Label |
|---|------|----|-------|
| E1 | Peer Discovery | Transport | Peers |
| E2 | Transport | Network | FromWire |
| E3 | Network | Transport | ToWire |
| E4 | Network | Cadence | (Received) |
| E5 | Network | DA | (Received) |
| E6 | Network | Proposing | Tx |
| E7 | Proposing | DA | Propose |
| E8 | Cadence | DA | DACommand |
| E9 | DA | Cadence | DAEvent |
| E10 | Cadence | Proposing | Finalized |
| E11 | Cadence | ChainSync | Commit |
| E12 | DA | ChainSync | Resolved |
| E13 | ChainSync | Translation | BlockEntry |
| E14 | Translation | Ledger/Execution | Block |
| E15 | Ledger/Execution | State Sync | Executed |
| E16 | State Sync | Ledger/Execution | ApplyState |
| E17 | Ledger/Execution | RPC | exec state |
| E18 | RPC | Proposing | Tx |
| E19 (blue) | ChainSync | Cadence | ChainCert |
| E20 (blue) | State Sync | Cadence | StateCert |
| E21 (blue) | Ledger/Execution | Proposing | ProposingTicket |
| E22 (blue) | Ledger/Execution | Epoch | Executed |

Diagram notes: components with Received and Send talk to Network: Cadence, DA, Proposing, ChainSync, State Sync.
Not drawn: Lifecycle from Cadence to Network, DA, Proposing, ChainSync, Ledger/Execution, State Sync and Epoch.
Not drawn: EpochHandle from Epoch to Network, Transport, Peer Discovery, Cadence, ChainSync and State Sync. LinkLatency. The messages of Peer Discovery.

## Page text (verbatim code blocks)

### Network
jobs: unwrap logical app message into separate messages (e.g. first hop); de/serialization of app messages; impl qos (repeater); loopback handling; translate recipients to node id

```rs
pub enum NetworkInput<M=AppMessage, W> {
    Send(Outbound<M>),
    FromWire(WireInbound<W>),
    Lifecycle(SlotLifecycle),
    Epoch(EpochHandle),
}

pub enum NetworkOutput<M=AppMessage, W> {
    ToWire(WireOutbound<W>),
    Received(Inbound<W, NodeId>),
}

pub enum AppMessage {
    Cadence(CadenceWireMsg),
    Chunk(da::Chunk), ChunkHeader(da::SignedProposalHeader),
    ChunkPull(da::ChunkPull), // todo: merge these da message types
    Tx(Tx),
    ChainSync(ChainSyncMsg),
    StateSync(StateSyncMsg),
}
```

### Transport
jobs: peer disc/lookup (maybe another component); wire format encoding (must preserve app_msg variant); datagram de/fragmenting; prioritizing & pacing & other bandwidth optimization; node-id/ip based rate limiting; collect link latency metrics (adaptive lead time). Transport component is expected to be effectful.

```rs
pub enum TransportInput<W> {
    ToWire(WireOutbound<W>), // addr=NodeId
    Epoch(EpochHandle), // valset for whitelisting & tiered rate limit
    Peers(PeerTable), // a mapping between node id and socket addr/ports/transport proto capabilities
}

pub enum TransportOutput<W> {
    FromWire(WireInbound<W>),
    // maybe
    LinkLatency(Map<NodeId, Latency>)
}
```

### Peer Discovery
```rs
pub enum DiscoveryInput {
    Message(Inbound<PeerDiscoveryMessage>),
    Epoch(EpochHandle),
}

pub enum DiscoveryOutput {
    Send(Outbound<PeerDiscoveryMessage>),
    Peers(PeerTable),
}
```
peer disc must talk to transport directly? the recipient's ip may not be known.

### Cadence
jobs: decide on metablocks; issue slot lifecycle events
```rs
pub enum CadenceInput {
    Epoch(EpochHandle),
    Message(Inbound<PqCadenceWireMsg>),
    DAEvent(Slot, ChorusDAEvent),
    // chain cert formed, must halt all slots up to this point
    ChainCert(ChainCert),
    // exec cert formed, convert to exec agreed
    StateCert(StateCert)
}

pub enum CadenceOutput {
    Message(Outbound<CadenceWireMsg>),
    Lifecycle(SlotLifecycle),
    DACommand(Slot, ChorusDACommand),
    SpeculativeCommit(Slot, Metablock),
    Commit(Slot, Metablock, Path) // Path = Fast, Coda, HaltingGadget
}

pub enum SlotLifecycle {
    Opened { slot: Slot, deadline: Timestamp },
    Completed { slot: Slot },
    // consensus stops for these slots. from chain cert.
    CapAgreed { cap: Slot },
    // agreement on execution past these slots (safe to prune data). from exec cert.
    ExecAgreed { cap: Slot },
}
```

### DA
jobs: ingest chunks & decode proposals; notify cadence of proposal decoding status
```rs
pub enum DAInput {
    Chunk(Inbound<Chunk>),
    ChunkHeader(Inbound<SignedProposalHeader>),
    ChunkPull(Inbound<ChunkPull>),
    Lifecycle(SlotLifecycle),
    Command(Slot, ChorusDACommand),
    // could move to proposing component
    Propose { scheme: ProposalScheme, proposal: Proposal<Bytes> },
}

pub enum DAOutput {
    Consensus(Slot, ChorusDAEvent),
    Resolved { scope: ProposalScope, pid: ProposalId, message: Option<Bytes> },
    Chunks(Outbound<ChunkEnvelope>),
    ChunkHeader(Outbound<SignedProposalHeader>),
    Pull(Outbound<ChunkPull>),
}
```

### Proposing
jobs: accept txns and form proposing blocks (<-> txpool); encode txns + other data into proposal bytes; decide on when to emit proposal; encode proposal into first-hop dissemination
```rs
pub enum ProposingInput {
    Lifecycle(SlotLifecycle),
    Tx { at: Timestamp, from: NodeId, tx: Tx },
    Finalized(Slot, Lanes<bool>, FinalizationPath),
    // for latency data
    LinkLatency(..),
    // VoteReceived(..), FastQcFormed(..),
    // proposing ticket
    ProposingTicket(ExecState),
}

pub enum ProposingOutput {
    // option 1:
    Propose(ProposalScope, Bytes),
    // option 2:
    Propose(FirstHopDissemination),
}
```

### Chain Sync (aka finalization log)
jobs: align & aggregate (metablock, proposal bytes, optionally decryption share) per slot; detect lagging and pull missing data (metablock, proposal); serve data of finalized block entries; emit block entry in sequential order; emit chain vote & form chain certificate
```rs
pub enum ChainSyncInput {
    Epoch(EpochHandle),                 // for counting by stake
    Lifecycle(SlotLifecycle),           // decide when are the data overdue to initiate pulling
    Commit(Slot, Metablock),            // cadence
    Resolved(ProposalScope, ProposalId, Option<Bytes>),  // da
    // DecShare(...),
    Received(Inbound<ChainSyncMessage>),
}

pub enum ChainSyncOutput {
    Send(Outbound<ChainSyncMessage>),
    ChainCert(ChainCert),   // to cadence, on 2f+1 chain votes
    BlockEntry(BlockEntry), // to ledger/execution
}

pub struct BlockEntry {
    slot: Slot,
    entries: Lanes<Option<ProposalId>>,
    proposals: Lanes<Option<Bytes>>,
    // dec_shares: DecShares,
    chain_hash: ChainHash,
}

pub struct ChainVote {
    cap: Slot,
    // R_s := H(R_{s-1} || H(entries_s))
    chain_hash: ChainHash,
}
pub struct ChainCert(StrongQc<ChainVote>); // strong qc=just counting 2f+1 for pq

pub enum ChainSyncMessage {
    ChainVote(ChainVote),                                   // echo on f+1
    ProposalReq  { scope: ProposalScope, pid: ProposalId }, // emit when missing proposal (for a long time)
    ProposalResp { scope, pid, bytes: Option<Bytes> },      // None=invalid proposal
    MetablockReq  { slots: Range<Slot> },                   // emit when lagging behind (chain cert formed above local tip)
    MetablockResp { metablocks: BTreeMap<Slot, Metablock> },
}
```
notes:
- received proposal is validated by re-encoding then check against the finalized proposal id
- received metablock is validated against chain cert.
- note: None proposal (invalid) cannot be verified directly, so requires f+1 votes on it before accepting
  - fix: maybe broadcast invalid vote? f+1 certifies a none entry.

### Translation
jobs: (if hiding) decrypt encrypted proposal bytes; merge & reorder
```rs
pub enum TranslationInput { BlockEntry(BlockEntry) }
pub enum TranslationOutput { Block(ExecutionBlock) }
```

### Ledger/Execution
jobs: interface with execution (the sole writer to execution); issue execution of newly finalized blocks; apply state from statesync; notify execution result
```rs
pub enum LedgerInput {
    Block(ExecutionBlock),
    ApplyState(ExecStateData), // from state sync, emit updated Executed on finish
}
pub enum LedgerOutput { Executed(ExecState) }
pub struct ExecState {
    pub slot: Slot,
    pub state_root: StateRoot,
    // maybe include a handle to query the state? used by rpc, proposing, translation, state sync
}
```

### State Sync
role: vote on exec state; detect lagging state from state votes; sync state directly for significant lagging
```rs
pub enum StateSyncInput {
    Epoch(EpochHandle),       // for counting by stake
    Lifecycle(SlotLifecycle), // for lagging detection
    Executed(ExecState),
    Received(StateSyncMessage),
}
pub enum StateSyncOutput {
    Send(StateSyncMessage),
    StateCert(StateCert),       // to cadence to become a "exec agreed", gated behind local exec
    ApplyState(ExecStateData),  // to ledger
}
pub enum StateSyncMessage {
    StateVote(StateVote), // echo on f+1 votes
    StateReq(StateSyncRequest),
    StateResp(StateSyncResponse),
    // BadVersion(...), NotWhiteListed, ...
}
struct StateVote(Slot, ExecSlot, StateRoot);
struct StateCert(StrongQc(StateVote));
```
note: the state resp can be speculative execution and then check against the root in state cert; only serve state to whitelisted downstreams for its non-trivial cost

### Epoch
jobs: process staking outcome into epoch state (val set, vote keys, slot range); decide the proposer for each lane for the slots; emit epoch handle to allow querying these data
```rs
pub enum EpochInput { Lifecycle(SlotLifecycle), Executed(ExecState) /* query staking? */ }
pub enum EpochOutput { Sealed(EpochHandle) }
```

### Questions (open on the page)
- should statesync/chainsync emit chain cert/exec cert on their own?
- how do we design API for exporting metrics?

### RPC
jobs: receive txns from outside nodes; perform validation on the txns; forward to txpool/proposing component or next proposer.
Not an integral part of node, so long proposing component can receive the transactions or interface with txpool. It also requires the exec state.

### Persistency & crash recovery
Give each component a means to emit arbitrary data to write to wal; the component is blocked until fsync. On startup, give the component the data it previously stored. The exact data to persist depends on the component's internal logic.
```rs
enum PersistCommand<K: Ord + De/Serialize = Slot, V: De/Serialize> {
    Persist(K, V),
    Forget { below: K }
}
trait Component {
    type PersistK;
    type PersistV;
    fn poll_persists(&mut self) -> Vec<PersistCommand>;
    // called on node startup
    fn recover(&mut self, key: PersistK, value: PersistV);
}
```
For async node: poll in the async task's loop in select block; for sync node, poll it before polling for outputs. The persistent function takes serialized K and V and writes to disk or to an in-mem buffer (prod vs sim). We also want to think about how to simulate crashing.

### Full node
Full nodes run all components except where self_validator_index is required (Primary Raptorcast, Slot Consensus, Conductor's ACS). They receive (or form) chain/state certificates and metablocks from upstream validators; their ChainSync and StateSync sync up. Secondary Raptorcast: todo.

### Hiding/DKG/Decryption (not in the architecture)
ChainSync pulls decryption shares; Translation decrypts; DKG outcome in epoch handle; an Encryption component between proposing and encoding, disseminating decryption shares on slot deadline and passing received shares to chain sync.
