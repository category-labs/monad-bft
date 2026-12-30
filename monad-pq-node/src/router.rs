// Copyright (C) 2025 Category Labs, Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

//! The wiring of the ten components: what each emits (`Effect`, named
//! by source) goes to which input (`Routed`, named by destination). Each
//! send is tagged with its edge of the diagram (E1..E22 of
//! docs/pq-node-api/notion-snapshot.md), "not drawn: Lifecycle/EpochHandle"
//! for the page's undrawn edges, or "added: <finding>".

use std::collections::BTreeSet;

use monad_pq_api::{
    CommitPath, Entry, Inbound, Metablock, NodeId, Outbound, Proposal, ProposalScope, Qos,
    Recipients, Slot, SlotLifecycle, Timestamp,
    cadence::{CadenceInput, CadenceOutput},
    chain_sync::{BlockEntry, ChainSyncInput, ChainSyncOutput},
    da::{DAInput, DAMessage, DAOutput, Scheme},
    discovery::{DiscoveryInput, DiscoveryOutput},
    epoch::{EpochInput, EpochOutput},
    ledger::{ExecState, LedgerInput, LedgerOutput},
    network::{AppMessage, NetworkInput, NetworkOutput},
    proposing::{ProposingInput, ProposingOutput},
    state_sync::{StateSyncInput, StateSyncOutput},
    transport::{TransportInput, TransportOutput},
};
use monad_pq_cadence::CadenceWireMsg;

pub type NodeMessage = AppMessage<CadenceWireMsg>;

pub enum Effect<W> {
    Transport(TransportOutput<W>),
    Discovery(DiscoveryOutput),
    Network(NetworkOutput<NodeMessage, W>),
    Cadence(CadenceOutput<CadenceWireMsg>),
    Da(DAOutput),
    Proposing(ProposingOutput),
    ChainSync(ChainSyncOutput),
    Ledger(LedgerOutput),
    StateSync(StateSyncOutput),
    Epoch(EpochOutput),
}

pub enum Routed<W> {
    // to the effectful transport outside the node
    Transport(TransportInput<W>),
    Discovery(DiscoveryInput),
    Network(NetworkInput<NodeMessage, W>),
    Cadence(CadenceInput<CadenceWireMsg>),
    Da(DAInput),
    Proposing(ProposingInput),
    ChainSync(ChainSyncInput),
    Ledger(LedgerInput),
    StateSync(StateSyncInput),
    Epoch(EpochInput),
    // not a component: the node's recorder (log lines, ledger dir, metrics)
    Observer(Observation),
}

// What the node reports outside of the components' own edges.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Observation {
    Lifecycle(SlotLifecycle),
    SpeculativeCommit(Slot, Metablock),
    Commit(Slot, Metablock, CommitPath),
    BlockEntry(BlockEntry),
    // E17, the rpc's exec state; no rpc runs inside the node
    Executed(ExecState),
}

pub trait Sink<T> {
    fn send(&mut self, item: T);
}

impl<T> Sink<T> for Vec<T> {
    fn send(&mut self, item: T) {
        self.push(item);
    }
}

pub trait Router<W> {
    fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>);
}

pub struct NodeRouter {
    // the scheme our proposals go to DA under
    proposal_scheme: Scheme,
    // slots Cadence committed whose BlockEntry has not come yet, at or above
    // the block floor
    committed: BTreeSet<Slot>,
}

impl NodeRouter {
    pub fn new(proposal_scheme: Scheme) -> Self {
        Self {
            proposal_scheme,
            committed: BTreeSet::new(),
        }
    }

    // deviation(F-cs-settle): E10 for a slot Chain Sync finalized without a
    // Cadence Commit (F-cs-path), so the mempool settles its lanes
    fn settle_chain_sync<W>(&mut self, entry: &BlockEntry, sink: &mut impl Sink<Routed<W>>) {
        let committed = self.committed.contains(&entry.slot);
        self.forget_below(entry.slot.checked_next());
        if !committed {
            let included = entry.entries.clone().map(Entry::is_included);
            let finalized = ProposingInput::Finalized(entry.slot, included, CommitPath::ChainSync);
            sink.send(Routed::Proposing(finalized));
        }
    }

    // None: past the last slot
    fn forget_below(&mut self, slot: Option<Slot>) {
        self.committed = match slot {
            Some(slot) => self.committed.split_off(&slot),
            None => BTreeSet::new(),
        };
    }
}

impl<W> Router<W> for NodeRouter {
    fn route(&mut self, _now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
        match effect {
            Effect::Transport(output) => route_transport(output, sink),
            Effect::Discovery(output) => route_discovery(output, sink),
            Effect::Network(output) => route_network(output, sink),
            Effect::Cadence(output) => {
                if let CadenceOutput::Commit(slot, ..) = &output {
                    self.committed.insert(*slot);
                }
                route_cadence(output, sink)
            }
            Effect::Da(output) => route_da(output, sink),
            Effect::Proposing(output) => route_proposing(self.proposal_scheme, output, sink),
            Effect::ChainSync(output) => {
                match &output {
                    ChainSyncOutput::BlockEntry(entry) => self.settle_chain_sync(entry, sink),
                    // no BlockEntry comes below the floor
                    ChainSyncOutput::BlockFloor(floor) => self.forget_below(Some(*floor)),
                    _ => {}
                }
                route_chain_sync(output, sink)
            }
            Effect::Ledger(output) => route_ledger(output, sink),
            Effect::StateSync(output) => route_state_sync(output, sink),
            Effect::Epoch(output) => route_epoch(output, sink),
        }
    }
}

fn route_transport<W>(output: TransportOutput<W>, sink: &mut impl Sink<Routed<W>>) {
    match output {
        // E2
        TransportOutput::FromWire(inbound) => {
            sink.send(Routed::Network(NetworkInput::FromWire(inbound)));
        }
        // not drawn: the page lists LinkLatency as a Proposing input
        TransportOutput::LinkLatency(latency) => {
            sink.send(Routed::Proposing(ProposingInput::LinkLatency(latency)));
        }
    }
}

fn route_discovery<W>(output: DiscoveryOutput, sink: &mut impl Sink<Routed<W>>) {
    match output {
        // E1
        DiscoveryOutput::Peers(peers) => sink.send(Routed::Transport(TransportInput::Peers(peers))),
        // not drawn: discovery messages have no AppMessage variant (F-disc-path)
        DiscoveryOutput::Send(outbound) => match outbound.message {},
    }
}

fn route_network<W>(output: NetworkOutput<NodeMessage, W>, sink: &mut impl Sink<Routed<W>>) {
    let inbound = match output {
        // E3
        NetworkOutput::ToWire(outbound) => {
            sink.send(Routed::Transport(TransportInput::ToWire(outbound)));
            return;
        }
        NetworkOutput::Received(inbound) => inbound,
    };
    let Inbound { sender, message } = inbound;
    match message {
        // E4
        AppMessage::Cadence(message) => {
            let input = CadenceInput::Message(Inbound { sender, message });
            sink.send(Routed::Cadence(input));
        }
        // E5
        AppMessage::SignedHeader(message) => {
            send_to_da(sender, DAMessage::SignedHeader(message), sink);
        }
        // E5
        AppMessage::Chunk(message) => {
            send_to_da(sender, DAMessage::Dissemination(message), sink);
        }
        // E5
        AppMessage::Pull(message) => {
            send_to_da(sender, DAMessage::Pull(message), sink);
        }
        // not drawn: diagram note, Chain Sync receives through the Network
        AppMessage::ChainSync(message) => {
            let input = ChainSyncInput::Received(Inbound { sender, message });
            sink.send(Routed::ChainSync(input));
        }
        // not drawn: diagram note, State Sync receives through the Network
        AppMessage::StateSync(message) => {
            let input = StateSyncInput::Received(Inbound { sender, message });
            sink.send(Routed::StateSync(input));
        }
    }
}

fn send_to_da<W>(sender: NodeId, message: DAMessage, sink: &mut impl Sink<Routed<W>>) {
    let input = DAInput::Message(Inbound { sender, message });
    sink.send(Routed::Da(input));
}

fn route_cadence<W>(output: CadenceOutput<CadenceWireMsg>, sink: &mut impl Sink<Routed<W>>) {
    match output {
        // not drawn: diagram note, Cadence sends through the Network
        CadenceOutput::Message(outbound) => {
            let outbound = outbound.map(AppMessage::Cadence);
            sink.send(Routed::Network(NetworkInput::Send(outbound)));
        }
        CadenceOutput::Lifecycle(event) => route_lifecycle(event, sink),
        // E8
        CadenceOutput::DACommand(slot, command) => {
            sink.send(Routed::Da(DAInput::Command(slot, command)));
        }
        // no edge: no component consumes it, deviation(F-speculative-unused);
        // the recorder takes its time as the ledger dir's fast block time
        CadenceOutput::SpeculativeCommit(slot, metablock) => {
            let observation = Observation::SpeculativeCommit(slot, metablock);
            sink.send(Routed::Observer(observation));
        }
        CadenceOutput::Commit(slot, metablock, path) => {
            // E10, derived: CadenceOutput has no Finalized (F-finalized-edge)
            let included = metablock.clone().map(Entry::is_included);
            let finalized = ProposingInput::Finalized(slot, included, path);
            sink.send(Routed::Proposing(finalized));
            // E11
            let commit = ChainSyncInput::Commit(slot, metablock.clone());
            sink.send(Routed::ChainSync(commit));
            // added: F-ledger-meta, path and finalization time; log line
            let observation = Observation::Commit(slot, metablock, path);
            sink.send(Routed::Observer(observation));
        }
    }
}

// Every reader takes every event and ignores the ones it does not need.
fn route_lifecycle<W>(event: SlotLifecycle, sink: &mut impl Sink<Routed<W>>) {
    // not drawn: Lifecycle; the repeater ends at Halted and CapAgreed
    sink.send(Routed::Network(NetworkInput::Lifecycle(event)));
    // not drawn: Lifecycle; Cadence halts the slots below CapAgreed
    sink.send(Routed::Cadence(CadenceInput::Lifecycle(event)));
    // not drawn: Lifecycle
    sink.send(Routed::Da(DAInput::Lifecycle(event)));
    // not drawn: Lifecycle
    sink.send(Routed::Proposing(ProposingInput::Lifecycle(event)));
    // not drawn: Lifecycle; ExecAgreed bounds the trim of Chain Sync
    sink.send(Routed::ChainSync(ChainSyncInput::Lifecycle(event)));
    // not drawn: Lifecycle
    sink.send(Routed::Epoch(EpochInput::Lifecycle(event)));
    // not drawn: Lifecycle to Ledger/Execution; LedgerInput has no
    // Lifecycle variant, deviation(F-ledger-lifecycle)
    // added: F-ledger-meta, the ledger dir's deadline
    sink.send(Routed::Observer(Observation::Lifecycle(event)));
}

fn route_da<W>(output: DAOutput, sink: &mut impl Sink<Routed<W>>) {
    match output {
        // E9
        DAOutput::Consensus(slot, event) => {
            sink.send(Routed::Cadence(CadenceInput::DAEvent(slot, event)));
        }
        // E12: valid proposals only, Cadence learns validity from DA's events
        DAOutput::Resolved {
            scope,
            header,
            message,
        } => {
            let Some(bytes) = message else {
                return;
            };
            let input = ChainSyncInput::Resolved(scope, header, bytes);
            sink.send(Routed::ChainSync(input));
        }
        // not drawn: diagram note, DA sends through the Network; DA names
        // its recipients by node id
        DAOutput::Send(outbound) => {
            let Outbound { to, message, qos } = outbound;
            let to = Recipients::Nodes(to);
            let message = match message {
                DAMessage::SignedHeader(message) => AppMessage::SignedHeader(message),
                DAMessage::Dissemination(message) => AppMessage::Chunk(message),
                DAMessage::Pull(message) => AppMessage::Pull(message),
            };
            // sent once: late data is pulled
            let qos = Qos::default().with_priority(qos.priority);
            let outbound = Outbound { to, message, qos };
            sink.send(Routed::Network(NetworkInput::Send(outbound)));
        }
    }
}

fn route_proposing<W>(scheme: Scheme, output: ProposingOutput, sink: &mut impl Sink<Routed<W>>) {
    match output {
        // E7; the scheme is the router's, ProposingOutput has none (F-prop-unused)
        ProposingOutput::Propose(scope, payload) => {
            let ProposalScope { slot, lane } = scope;
            tracing::debug!(slot = slot.0, ?lane, len = payload.len(), "proposing");
            let proposal = Proposal {
                slot,
                lane,
                payload,
            };
            sink.send(Routed::Da(DAInput::Propose { scheme, proposal }));
        }
    }
}

fn route_chain_sync<W>(output: ChainSyncOutput, sink: &mut impl Sink<Routed<W>>) {
    match output {
        // not drawn: diagram note, Chain Sync sends through the Network
        ChainSyncOutput::Send(outbound) => {
            let outbound = outbound.map(AppMessage::ChainSync);
            sink.send(Routed::Network(NetworkInput::Send(outbound)));
        }
        // E19 is now CapAgreed, to every reader of Lifecycle
        ChainSyncOutput::Lifecycle(event) => route_lifecycle(event, sink),
        // a state is needed while the executed cap is below the floor
        ChainSyncOutput::BlockFloor(floor) => {
            sink.send(Routed::StateSync(StateSyncInput::BlockFloor(floor)));
        }
        ChainSyncOutput::BlockEntry(entry) => {
            // E13 and E14: the Ledger translates, deviation(F-ledger-translates)
            let input = LedgerInput::BlockEntry(entry.clone());
            sink.send(Routed::Ledger(input));
            // added: F-ledger-meta, the ledger dir (rpc, explorer) and log line
            sink.send(Routed::Observer(Observation::BlockEntry(entry)));
        }
    }
}

fn route_ledger<W>(output: LedgerOutput, sink: &mut impl Sink<Routed<W>>) {
    match output {
        LedgerOutput::Executed(state) => {
            // E15
            sink.send(Routed::StateSync(StateSyncInput::Executed(state)));
            // E21
            sink.send(Routed::Proposing(ProposingInput::ProposingTicket(state)));
            // E22
            sink.send(Routed::Epoch(EpochInput::Executed(state)));
            // E17: the rpc's exec state; no consumer inside the node,
            // deviation(F-e17)
            sink.send(Routed::Observer(Observation::Executed(state)));
        }
    }
}

fn route_state_sync<W>(output: StateSyncOutput, sink: &mut impl Sink<Routed<W>>) {
    match output {
        // not drawn: diagram note, State Sync sends through the Network
        StateSyncOutput::Send(outbound) => {
            let outbound = outbound.map(AppMessage::StateSync);
            sink.send(Routed::Network(NetworkInput::Send(outbound)));
        }
        // E20 is now ExecAgreed, to every reader of Lifecycle
        StateSyncOutput::Lifecycle(event) => route_lifecycle(event, sink),
        // E16
        StateSyncOutput::ApplyState(data) => {
            sink.send(Routed::Ledger(LedgerInput::ApplyState(data)));
        }
    }
}

fn route_epoch<W>(output: EpochOutput, sink: &mut impl Sink<Routed<W>>) {
    match output {
        EpochOutput::Sealed(handle) => {
            // not drawn: EpochHandle
            sink.send(Routed::Network(NetworkInput::Epoch(handle.clone())));
            // not drawn: EpochHandle
            sink.send(Routed::Transport(TransportInput::Epoch(handle.clone())));
            // not drawn: EpochHandle
            sink.send(Routed::Discovery(DiscoveryInput::Epoch(handle.clone())));
            // not drawn: EpochHandle
            sink.send(Routed::Cadence(CadenceInput::Epoch(handle.clone())));
            // not drawn: EpochHandle
            sink.send(Routed::ChainSync(ChainSyncInput::Epoch(handle.clone())));
            // not drawn: EpochHandle. DA and Proposing take the handle only
            // at construction, deviation(F-epoch-inputs)
            sink.send(Routed::StateSync(StateSyncInput::Epoch(handle)));
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use monad_mcp_node::config::NodeConfig;
    use monad_pq_api::{
        Entry, Lane, Lanes, NodeId,
        chain_sync::{ChainHash, ChainSyncMessage},
        ledger::StateRoot,
        transport::PeerTable,
    };
    use monad_pq_net::wire::WireMessage;

    use super::*;

    fn destinations(effect: Effect<WireMessage>) -> Vec<&'static str> {
        let mut router = NodeRouter::new(Scheme::D33LeanSig);
        let mut sink = Vec::new();
        router.route(Timestamp::from_millis(1_000), effect, &mut sink);
        sink.iter()
            .map(|routed| match routed {
                Routed::Transport(_) => "transport",
                Routed::Discovery(_) => "discovery",
                Routed::Network(_) => "network",
                Routed::Cadence(_) => "cadence",
                Routed::Da(_) => "da",
                Routed::Proposing(_) => "proposing",
                Routed::ChainSync(_) => "chain-sync",
                Routed::Ledger(_) => "ledger",
                Routed::StateSync(_) => "state-sync",
                Routed::Epoch(_) => "epoch",
                Routed::Observer(_) => "observer",
            })
            .collect()
    }

    fn metablock() -> Metablock {
        Lanes::from_vec(vec![Entry::Excluded; 2]).unwrap()
    }

    #[test]
    fn a_lifecycle_event_reaches_every_reader_but_the_ledger_and_state_sync() {
        let readers = [
            "network",
            "cadence",
            "da",
            "proposing",
            "chain-sync",
            "epoch",
            "observer",
        ];
        let opened = SlotLifecycle::Opened {
            slot: Slot(3),
            deadline: Timestamp::from_millis(1_000),
        };
        assert_eq!(
            destinations(Effect::Cadence(CadenceOutput::Lifecycle(opened))),
            readers
        );
        let cap = SlotLifecycle::CapAgreed { cap: Slot(3) };
        assert_eq!(
            destinations(Effect::ChainSync(ChainSyncOutput::Lifecycle(cap))),
            readers
        );
        let executed = SlotLifecycle::ExecAgreed { cap: Slot(3) };
        assert_eq!(
            destinations(Effect::StateSync(StateSyncOutput::Lifecycle(executed))),
            readers
        );
    }

    #[test]
    fn a_commit_goes_to_proposing_and_chain_sync() {
        let commit = CadenceOutput::Commit(Slot(2), metablock(), CommitPath::Fast);
        let mut router = NodeRouter::new(Scheme::D33LeanSig);
        let mut sink: Vec<Routed<WireMessage>> = Vec::new();
        router.route(Timestamp::GENESIS, Effect::Cadence(commit), &mut sink);
        let [
            Routed::Proposing(ProposingInput::Finalized(slot, included, path)),
            Routed::ChainSync(ChainSyncInput::Commit(..)),
            Routed::Observer(Observation::Commit(..)),
        ] = &sink[..]
        else {
            panic!("E10, E11 and the recorder");
        };
        assert_eq!((*slot, *path), (Slot(2), CommitPath::Fast));
        assert_eq!(included.iter().filter(|lane| **lane).count(), 0);
    }

    #[test]
    fn execution_reaches_state_sync_proposing_and_epoch() {
        let state = ExecState {
            slot: Slot(3),
            state_root: StateRoot::default(),
        };
        assert_eq!(
            destinations(Effect::Ledger(LedgerOutput::Executed(state))),
            ["state-sync", "proposing", "epoch", "observer"]
        );
    }

    #[test]
    fn a_sealed_epoch_reaches_every_holder_of_the_handle() {
        let config = NodeConfig::single_node(0, Timestamp::from_millis(1_000), "unused");
        let handle = config.epoch_manager().unwrap().genesis();
        assert_eq!(
            destinations(Effect::Epoch(EpochOutput::Sealed(handle))),
            [
                "network",
                "transport",
                "discovery",
                "cadence",
                "chain-sync",
                "state-sync"
            ]
        );
    }

    #[test]
    fn the_chain_and_its_blocks_flow_to_execution() {
        let entry = BlockEntry {
            slot: Slot(1),
            entries: metablock(),
            proposals: Lanes::from_vec(vec![None, None]).unwrap(),
            chain_hash: ChainHash([1; 32]),
        };
        // a slot Chain Sync finalized without a Commit also settles the mempool
        assert_eq!(
            destinations(Effect::ChainSync(ChainSyncOutput::BlockEntry(
                entry.clone()
            ))),
            ["proposing", "ledger", "observer"]
        );
        // after Cadence's Commit the entry does not settle again
        let mut router = NodeRouter::new(Scheme::D33LeanSig);
        let mut sink: Vec<Routed<WireMessage>> = Vec::new();
        let commit = CadenceOutput::Commit(Slot(1), metablock(), CommitPath::Fast);
        router.route(Timestamp::GENESIS, Effect::Cadence(commit), &mut sink);
        sink.clear();
        let block = Effect::ChainSync(ChainSyncOutput::BlockEntry(entry));
        router.route(Timestamp::GENESIS, block, &mut sink);
        assert!(matches!(
            &sink[..],
            [Routed::Ledger(_), Routed::Observer(_)]
        ));
        assert!(router.committed.is_empty());
        let peers = PeerTable::default();
        assert_eq!(
            destinations(Effect::Discovery(DiscoveryOutput::Peers(peers))),
            ["transport"]
        );
    }

    // commits below a floor get no BlockEntry; the first entry above it
    // (no Commit here) settles
    #[test]
    fn a_block_floor_reaches_state_sync_and_drops_the_commits_below_it() {
        let mut router = NodeRouter::new(Scheme::D33LeanSig);
        let mut sink: Vec<Routed<WireMessage>> = Vec::new();
        for slot in [3, 10, 60] {
            let commit = CadenceOutput::Commit(Slot(slot), metablock(), CommitPath::Fast);
            router.route(Timestamp::GENESIS, Effect::Cadence(commit), &mut sink);
        }
        sink.clear();
        let floor = Effect::ChainSync(ChainSyncOutput::BlockFloor(Slot(50)));
        router.route(Timestamp::GENESIS, floor, &mut sink);
        let [Routed::StateSync(StateSyncInput::BlockFloor(floor))] = &sink[..] else {
            panic!("the floor to State Sync");
        };
        assert_eq!(*floor, Slot(50));
        assert_eq!(router.committed, BTreeSet::from([Slot(60)]));

        let entry = |slot| BlockEntry {
            slot: Slot(slot),
            entries: metablock(),
            proposals: Lanes::from_vec(vec![None, None]).unwrap(),
            chain_hash: ChainHash([1; 32]),
        };
        let settled = |sink: &[Routed<WireMessage>]| {
            sink.iter()
                .filter(|routed| matches!(routed, Routed::Proposing(_)))
                .count()
        };
        sink.clear();
        let first = Effect::ChainSync(ChainSyncOutput::BlockEntry(entry(50)));
        router.route(Timestamp::GENESIS, first, &mut sink);
        assert_eq!(settled(&sink), 1);
        sink.clear();
        let committed = Effect::ChainSync(ChainSyncOutput::BlockEntry(entry(60)));
        router.route(Timestamp::GENESIS, committed, &mut sink);
        assert_eq!(settled(&sink), 0);
        assert!(router.committed.is_empty());
    }

    #[test]
    fn only_a_valid_resolved_proposal_reaches_chain_sync() {
        let scope = ProposalScope::new(Slot(1), Lane::new_unchecked(0));
        let payload = Bytes::from_static(b"batch");
        let header = monad_pq_test_util::header(&monad_pq_test_util::epoch_of(4), scope, &payload);
        let route = |message| {
            let mut router = NodeRouter::new(Scheme::D33LeanSig);
            let mut sink: Vec<Routed<WireMessage>> = Vec::new();
            let resolved = DAOutput::Resolved {
                scope,
                header: header.clone(),
                message,
            };
            router.route(Timestamp::GENESIS, Effect::Da(resolved), &mut sink);
            sink
        };
        let valid = route(Some(payload.clone()));
        let [Routed::ChainSync(ChainSyncInput::Resolved(_, _, bytes))] = &valid[..] else {
            panic!("a valid proposal to Chain Sync");
        };
        assert_eq!(*bytes, payload);
        assert!(route(None).is_empty());
    }

    #[test]
    fn a_received_message_goes_to_its_component() {
        let request = ChainSyncMessage::MetablockReq {
            slots: Slot(1)..Slot(9),
        };
        let inbound = Inbound {
            sender: NodeId::dummy(1),
            message: AppMessage::ChainSync(request),
        };
        let received = Effect::Network(NetworkOutput::Received(inbound));
        assert_eq!(destinations(received), ["chain-sync"]);

        let proposal = ProposingOutput::Propose(
            ProposalScope::new(Slot(1), Lane::new_unchecked(0)),
            Bytes::from_static(b"batch"),
        );
        assert_eq!(destinations(Effect::Proposing(proposal)), ["da"]);
    }
}
