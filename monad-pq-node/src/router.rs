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

//! The wiring of the eleven components: what each emits (`Effect`, named
//! by source) goes to which input (`Routed`, named by destination). Each
//! send is tagged with its edge of the diagram (E1..E22 of
//! docs/pq-node-api/notion-snapshot.md), "not drawn: Lifecycle/EpochHandle"
//! for the page's undrawn edges, or "added: <finding>".

use std::collections::BTreeSet;

use monad_pq_api::{
    CommitPath, Entry, Inbound, Metablock, NodeId, Outbound, Proposal, ProposalScope, Recipients,
    Slot, SlotLifecycle, Timestamp,
    cadence::{CadenceInput, CadenceOutput},
    chain_sync::{BlockEntry, ChainSyncInput, ChainSyncOutput},
    da::{DAInput, DAMessage, DAOutput, Scheme},
    discovery::{DiscoveryInput, DiscoveryOutput},
    epoch::{EpochInput, EpochOutput},
    ledger::{ExecState, LedgerInput, LedgerOutput},
    network::{AppMessage, NetworkInput, NetworkOutput},
    proposing::{ProposingInput, ProposingOutput},
    state_sync::{StateSyncInput, StateSyncOutput},
    translation::{TranslationInput, TranslationOutput},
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
    Translation(TranslationOutput),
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
    Translation(TranslationInput),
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
    // slots Cadence committed whose BlockEntry has not come yet
    committed: BTreeSet<Slot>,
    // the last BlockEntry settled
    settled_through: Option<Slot>,
}

impl NodeRouter {
    pub fn new(proposal_scheme: Scheme) -> Self {
        Self {
            proposal_scheme,
            committed: BTreeSet::new(),
            settled_through: None,
        }
    }

    // deviation(F-cs-settle): E10 for a slot Chain Sync finalized without a
    // Cadence Commit (F-cs-path), so the mempool settles its lanes
    // false for an entry Chain Sync emits again (a stale anchor): settled and
    // recorded already. A downward reset leaves start..mark unsettled
    fn settle_chain_sync<W>(
        &mut self,
        entry: &BlockEntry,
        sink: &mut impl Sink<Routed<W>>,
    ) -> bool {
        if self.settled_through.is_some_and(|last| entry.slot <= last) {
            return false;
        }
        self.settled_through = Some(entry.slot);
        let committed = self.committed.contains(&entry.slot);
        self.committed = match entry.slot.checked_next() {
            Some(next) => self.committed.split_off(&next),
            None => BTreeSet::new(),
        };
        if !committed {
            let included = entry.entries.clone().map(Entry::is_included);
            let finalized = ProposingInput::Finalized(entry.slot, included, CommitPath::ChainSync);
            sink.send(Routed::Proposing(finalized));
        }
        true
    }
}

impl<W> Router<W> for NodeRouter {
    fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
        match effect {
            Effect::Transport(output) => route_transport(output, sink),
            Effect::Discovery(output) => route_discovery(output, sink),
            Effect::Network(output) => route_network(now, output, sink),
            Effect::Cadence(output) => {
                if let CadenceOutput::Commit(slot, ..) = &output {
                    self.committed.insert(*slot);
                }
                route_cadence(output, sink)
            }
            Effect::Da(output) => route_da(output, sink),
            Effect::Proposing(output) => route_proposing(self.proposal_scheme, output, sink),
            Effect::ChainSync(output) => {
                let fresh = match &output {
                    ChainSyncOutput::BlockEntry(entry) => self.settle_chain_sync(entry, sink),
                    _ => true,
                };
                route_chain_sync(output, fresh, sink)
            }
            Effect::Translation(output) => route_translation(output, sink),
            Effect::Ledger(output) => route_ledger(output, sink),
            Effect::StateSync(output) => {
                // no BlockEntry comes for the slots up to an anchor
                if let StateSyncOutput::Anchor { slot, .. } = &output {
                    self.committed = match slot.checked_next() {
                        Some(next) => self.committed.split_off(&next),
                        None => BTreeSet::new(),
                    };
                }
                route_state_sync(output, sink)
            }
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

fn route_network<W>(
    now: Timestamp,
    output: NetworkOutput<NodeMessage, W>,
    sink: &mut impl Sink<Routed<W>>,
) {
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
        // E6, and E18 (RPC Tx) arrives this way; Proposing forwards a tx it
        // has no lane for soon (ProposingOutput::Forward). deviation(F-e17)
        AppMessage::Tx(tx) => {
            let input = ProposingInput::Tx {
                at: now,
                from: sender,
                tx,
            };
            sink.send(Routed::Proposing(input));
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
        CadenceOutput::Lifecycle(event) => {
            // not drawn: Lifecycle; the repeater ends at CapAgreed (F-repeat)
            sink.send(Routed::Network(NetworkInput::Lifecycle(event)));
            // not drawn: Lifecycle
            sink.send(Routed::Da(DAInput::Lifecycle(event)));
            // not drawn: Lifecycle
            sink.send(Routed::Proposing(ProposingInput::Lifecycle(event)));
            // not drawn: Lifecycle
            sink.send(Routed::ChainSync(ChainSyncInput::Lifecycle(event)));
            // not drawn: Lifecycle
            sink.send(Routed::StateSync(StateSyncInput::Lifecycle(event)));
            // not drawn: Lifecycle
            sink.send(Routed::Epoch(EpochInput::Lifecycle(event)));
            // not drawn: Lifecycle to Ledger/Execution; LedgerInput has no
            // Lifecycle variant, deviation(F-ledger-lifecycle)
            // added: F-ledger-meta, the ledger dir's deadline
            sink.send(Routed::Observer(Observation::Lifecycle(event)));
        }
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

fn route_da<W>(output: DAOutput, sink: &mut impl Sink<Routed<W>>) {
    match output {
        // E9
        DAOutput::Consensus(slot, event) => {
            sink.send(Routed::Cadence(CadenceInput::DAEvent(slot, event)));
        }
        // E12
        DAOutput::Resolved {
            scope,
            header,
            message,
        } => {
            let input = ChainSyncInput::Resolved(scope, header, message);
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

        // added: F-prop-forward (diagram note lists Proposing among Network users)
        ProposingOutput::Forward(outbound) => {
            let outbound = outbound.map(AppMessage::Tx);
            sink.send(Routed::Network(NetworkInput::Send(outbound)));
        }
    }
}

// `fresh`: a BlockEntry not emitted before, which the recorder logs
fn route_chain_sync<W>(output: ChainSyncOutput, fresh: bool, sink: &mut impl Sink<Routed<W>>) {
    match output {
        // not drawn: diagram note, Chain Sync sends through the Network
        ChainSyncOutput::Send(outbound) => {
            let outbound = outbound.map(AppMessage::ChainSync);
            sink.send(Routed::Network(NetworkInput::Send(outbound)));
        }
        // E19
        ChainSyncOutput::ChainCert(cert) => {
            sink.send(Routed::Cadence(CadenceInput::ChainCert(cert)));
        }
        ChainSyncOutput::BlockEntry(entry) => {
            // E13
            let input = TranslationInput::BlockEntry(entry.clone());
            sink.send(Routed::Translation(input));
            // added: F-ledger-meta, the ledger dir (rpc, explorer) and log line
            if fresh {
                sink.send(Routed::Observer(Observation::BlockEntry(entry)));
            }
        }
    }
}

fn route_translation<W>(output: TranslationOutput, sink: &mut impl Sink<Routed<W>>) {
    match output {
        // E14
        TranslationOutput::Block(block) => sink.send(Routed::Ledger(LedgerInput::Block(block))),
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
        // E20
        StateSyncOutput::StateCert(cert) => {
            sink.send(Routed::Cadence(CadenceInput::StateCert(cert)));
        }
        // E16
        StateSyncOutput::ApplyState(data) => {
            sink.send(Routed::Ledger(LedgerInput::ApplyState(data)));
        }
        // added: F-cs-jump, after the ApplyState it follows
        StateSyncOutput::Anchor {
            slot,
            chain_hash,
            certified,
        } => {
            let anchor = ChainSyncInput::Anchor {
                slot,
                chain_hash,
                certified,
            };
            sink.send(Routed::ChainSync(anchor));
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
        Entry, Lane, Lanes, NodeId, Tx,
        chain_sync::ChainHash,
        ledger::{ExecStateData, StateRoot},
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
                Routed::Translation(_) => "translation",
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
    fn a_lifecycle_event_reaches_every_reader_but_the_ledger() {
        let event = SlotLifecycle::CapAgreed { cap: Slot(3) };
        assert_eq!(
            destinations(Effect::Cadence(CadenceOutput::Lifecycle(event))),
            [
                "network",
                "da",
                "proposing",
                "chain-sync",
                "state-sync",
                "epoch",
                "observer"
            ]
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
            chain_hash: ChainHash::default(),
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
            ["proposing", "translation", "observer"]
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
            [Routed::Translation(_), Routed::Observer(_)]
        ));
        assert!(router.committed.is_empty());
        let peers = PeerTable::new();
        assert_eq!(
            destinations(Effect::Discovery(DiscoveryOutput::Peers(peers))),
            ["transport"]
        );
    }

    // F-cs-jump: ApplyState then Anchor; commits up to the anchor are dropped
    // and the first entry after it (no Commit here) settles
    #[test]
    fn a_state_sync_applies_then_anchors_and_settles_from_the_anchor() {
        let mut router = NodeRouter::new(Scheme::D33LeanSig);
        let mut sink: Vec<Routed<WireMessage>> = Vec::new();
        for slot in [3, 10, 60] {
            let commit = CadenceOutput::Commit(Slot(slot), metablock(), CommitPath::Fast);
            router.route(Timestamp::GENESIS, Effect::Cadence(commit), &mut sink);
        }
        sink.clear();
        let state = ExecState {
            slot: Slot(49),
            state_root: StateRoot([2; 32]),
            chain_hash: ChainHash([3; 32]),
        };
        let data = ExecStateData { state };
        router.route(
            Timestamp::GENESIS,
            Effect::StateSync(StateSyncOutput::ApplyState(data)),
            &mut sink,
        );
        let anchor = StateSyncOutput::Anchor {
            slot: state.slot,
            chain_hash: state.chain_hash,
            certified: true,
        };
        router.route(Timestamp::GENESIS, Effect::StateSync(anchor), &mut sink);
        let [
            Routed::Ledger(LedgerInput::ApplyState(applied)),
            Routed::ChainSync(ChainSyncInput::Anchor {
                slot,
                chain_hash,
                certified: true,
            }),
        ] = &sink[..]
        else {
            panic!("ApplyState to the Ledger, then Anchor to Chain Sync");
        };
        assert_eq!(applied.state, state);
        assert_eq!((*slot, *chain_hash), (state.slot, state.chain_hash));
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
        // re-emitted for a stale anchor: to execution only, not settled or
        // recorded again
        sink.clear();
        let again = Effect::ChainSync(ChainSyncOutput::BlockEntry(entry(50)));
        router.route(Timestamp::GENESIS, again, &mut sink);
        assert!(matches!(&sink[..], [Routed::Translation(_)]));
    }

    #[test]
    fn a_received_message_goes_to_its_component() {
        let tx = Tx {
            sender: [5; 20],
            nonce: 1,
            payload: Bytes::from_static(b"tx"),
            sent_at_ns: 0,
            rpc_received_at_ns: 0,
            mempool_admitted_at_ns: 0,
        };
        let inbound = Inbound {
            sender: NodeId::dummy(1),
            message: AppMessage::Tx(tx),
        };
        let received = Effect::Network(NetworkOutput::Received(inbound));
        assert_eq!(destinations(received), ["proposing"]);

        let proposal = ProposingOutput::Propose(
            ProposalScope::new(Slot(1), Lane::new_unchecked(0)),
            Bytes::from_static(b"batch"),
        );
        assert_eq!(destinations(Effect::Proposing(proposal)), ["da"]);
    }
}
