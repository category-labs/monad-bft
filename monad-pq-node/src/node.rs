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

//! The validator with every component stepped in place: deterministic,
//! itself a component, for simulation and tests. The binary runs this same
//! node over the real clock (`AsyncNode`).
//!
//! Persistence: after every call on a component (`handle`, `handle_due`,
//! `recovered`), and before any of its outputs is polled, its
//! `poll_persists()` goes to its store (the page: "for sync node, poll it
//! before polling for outputs"); the node syncs the stores once before it
//! releases its own outputs (group commit). Startup, at the node's own `recovered`:
//! `recover` every stored entry of every component in key order, then
//! `recovered(now)` on every component (Cadence opens its windows there,
//! F-start), and only then the first step. The stores live outside the
//! node (`NodeStores`): a crash drops the node and keeps them.

use std::collections::VecDeque;

use monad_mcp_common::spec::ValidatorData as _;
use monad_mcp_node::config::SourceKind;
use monad_mcp_proposing::stub::{Mempool, RandomSource};
use monad_pq_api::{
    Component, EpochHandle, Slot, Timestamp,
    ledger::ExecState,
    network::{WireInbound, WireOutbound},
    persist::PersistStore,
    transport::{PeerTable, TransportInput, TransportOutput},
};
use monad_pq_cadence::{
    Cadence, CadenceWireMsg,
    persist::{PersistKey, PersistValue},
};
use monad_pq_da::Da;
use monad_pq_discovery::PeerDiscovery;
use monad_pq_epoch::Epoch;
use monad_pq_ledger::Ledger;
use monad_pq_net::{
    network::Network,
    wire::{Wire, WireMessage},
};
use monad_pq_proposing::{Proposing, TxIngress};
use monad_pq_sync::{
    chain_sync::{ChainSync, LogRecord},
    state_sync::StateSync,
};
use monad_pq_translation::Translation;

use super::{
    RunError,
    config::Config,
    ledger_sink::{LedgerMeta, LedgerRecord, log_record},
    persist::Store,
    router::{Effect, NodeMessage, NodeRouter, Observation, Routed, Router, Sink},
};

pub enum NodeOutput<W = WireMessage> {
    // to the transport
    Transport(WireOutbound<W>),
    Peers(PeerTable),
    Epoch(EpochHandle),
    // a BlockEntry with its ledger dir metadata, in slot order
    Block(LedgerRecord),
    Observed(Observation),
}

// The stores of the components that persist; the others persist nothing.
pub struct NodeStores {
    pub cadence: Box<dyn Store<PersistKey, PersistValue>>,
    pub chain_sync: Box<dyn Store<Slot, LogRecord>>,
    pub ledger: Box<dyn Store<Slot, ExecState>>,
}

impl NodeStores {
    pub fn in_memory() -> Self {
        Self {
            cadence: Box::new(PersistStore::default()),
            chain_sync: Box::new(PersistStore::default()),
            ledger: Box::new(PersistStore::default()),
        }
    }
}

type Unit = PersistStore<(), ()>;

// A component and its store: every call is followed by its persists.
struct Part<C, S> {
    component: C,
    store: S,
}

impl<C, S> Part<C, S> {
    fn new(component: C, store: S) -> Self {
        Self { component, store }
    }
}

impl<C: Component, S: Store<C::PersistK, C::PersistV>> Part<C, S> {
    fn recover(&mut self) {
        for (key, value) in self.store.entries() {
            self.component.recover(key, value);
        }
    }

    fn recovered(&mut self, now: Timestamp) {
        self.component.recovered(now);
        self.persist();
    }

    fn handle(&mut self, now: Timestamp, input: C::Input) {
        self.component.handle(now, input);
        self.persist();
    }

    fn handle_if_due(&mut self, now: Timestamp) {
        if self.component.next_due().is_some_and(|due| due <= now) {
            self.component.handle_due(now);
            self.persist();
        }
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.component.next_due()
    }

    fn poll(&mut self) -> Option<C::Output> {
        // already drained after the call; kept so no path can skip it
        self.persist();
        self.component.poll()
    }

    fn persist(&mut self) {
        let commands = self.component.poll_persists();
        if !commands.is_empty() {
            self.store.apply(commands);
        }
    }
}

struct Parts<W> {
    epoch: Part<Epoch, Unit>,
    discovery: Part<PeerDiscovery, Unit>,
    network: Part<Network<CadenceWireMsg, W>, Unit>,
    cadence: Part<Cadence, Box<dyn Store<PersistKey, PersistValue>>>,
    da: Part<Da, Unit>,
    proposing: Part<Proposing, Unit>,
    chain_sync: Part<ChainSync, Box<dyn Store<Slot, LogRecord>>>,
    translation: Part<Translation, Unit>,
    ledger: Part<Ledger, Box<dyn Store<Slot, ExecState>>>,
    state_sync: Part<StateSync, Unit>,
}

pub struct Node<R = NodeRouter, W = WireMessage> {
    epoch_handle: EpochHandle,
    router: R,
    parts: Parts<W>,
    meta: LedgerMeta,
    started: bool,
    outbox: VecDeque<NodeOutput<W>>,
}

impl<W> Node<NodeRouter, W> {
    // a node whose mempool has no input
    pub fn new(config: &Config, stores: NodeStores) -> Result<Self, RunError> {
        Self::with_tx_ingress(config, stores, TxIngress::closed())
    }

    // a proposer without a mempool does not read the ingress
    pub fn with_tx_ingress(
        config: &Config,
        stores: NodeStores,
        tx_ingress: TxIngress,
    ) -> Result<Self, RunError> {
        let node_config = &config.node;
        node_config.validate()?;
        let credential = node_config.credential();
        let me = credential.node_id;
        // the mcp node's epoch, so the rpc and the explorer agree on proposers
        let epoch_handle = node_config.epoch_manager()?.genesis();

        // todo: a full node, which has no Cadence instance
        let validators = epoch_handle
            .validators_at(Slot::FIRST)
            .map_err(|_| "no validators at the first slot")?;
        if validators.index_of(&me).is_none() {
            return Err("this node is not a validator".into());
        }

        let cadence_config = config.cadence()?;
        let schedule = cadence_config.schedule;
        // a correct validator's tip is at most the book window past its
        // agreed cap: a pull follows a responder's own vote that far
        let mut chain_sync_config = config.chain_sync();
        chain_sync_config.span_tail = chain_sync_config.span_tail.max(cadence_config.book_window);
        let cadence = Cadence::new(cadence_config, epoch_handle.clone());
        let da_config = node_config.da.runtime(node_config.cadence.delta);
        let da = Da::new(da_config, credential, epoch_handle.clone());

        let planner = node_config.planner(epoch_handle.clone());
        let limit = node_config.proposal.proposal_size_limit();
        let proposing = match node_config.proposal.source {
            SourceKind::Random => {
                Proposing::random(planner, RandomSource::log_uniform(limit, node_config.rng()))
            }
            SourceKind::Fixed => {
                Proposing::random(planner, RandomSource::fixed_size(limit, node_config.rng()))
            }
            SourceKind::Mempool => {
                let mempool = Mempool::new(node_config.mempool.into());
                Proposing::mempool(planner, mempool, limit, me, tx_ingress)
            }
        };
        let network = Network::new(me, epoch_handle.clone()).with_repeater(config.repeater());

        let NodeStores {
            cadence: cadence_store,
            chain_sync: chain_sync_store,
            ledger: ledger_store,
        } = stores;
        let parts = Parts {
            epoch: Part::new(Epoch::new(epoch_handle.clone()), Unit::default()),
            discovery: Part::new(PeerDiscovery::new(config.peers()), Unit::default()),
            network: Part::new(network, Unit::default()),
            cadence: Part::new(cadence, cadence_store),
            da: Part::new(da, Unit::default()),
            proposing: Part::new(proposing, Unit::default()),
            chain_sync: Part::new(ChainSync::new(chain_sync_config, me), chain_sync_store),
            translation: Part::new(Translation::default(), Unit::default()),
            ledger: Part::new(Ledger::new(config.ledger()), ledger_store),
            state_sync: Part::new(StateSync::new(config.state_sync(), me), Unit::default()),
        };
        Ok(Self {
            meta: LedgerMeta::new(schedule, epoch_handle.clone()),
            epoch_handle,
            router: NodeRouter::new(node_config.proposal.encoding_scheme),
            parts,
            started: false,
            outbox: VecDeque::new(),
        })
    }
}

impl<R, W> Node<R, W> {
    pub fn router(&self) -> &R {
        &self.router
    }

    pub fn epoch_handle(&self) -> &EpochHandle {
        &self.epoch_handle
    }

    // the same components under a wrapped router, for scenarios
    pub fn map_router<Q>(self, wrap: impl FnOnce(R) -> Q) -> Node<Q, W> {
        Node {
            epoch_handle: self.epoch_handle,
            router: wrap(self.router),
            parts: self.parts,
            meta: self.meta,
            started: self.started,
            outbox: self.outbox,
        }
    }

    // a crash: the node's state is gone, its stores stay
    pub fn into_stores(self) -> NodeStores {
        let Parts {
            cadence,
            chain_sync,
            ledger,
            ..
        } = self.parts;
        NodeStores {
            cadence: cadence.store,
            chain_sync: chain_sync.store,
            ledger: ledger.store,
        }
    }
}

impl<R: Router<W>, W: Wire<NodeMessage>> Node<R, W> {
    // what the transport outside reports; the Component input is FromWire
    // only, deviation(F-node-input)
    pub fn handle_transport(&mut self, now: Timestamp, output: TransportOutput<W>) {
        self.start(now);
        self.route(now, Effect::Transport(output));
        self.step(now);
    }

    // recover every component from its store, then start each, then step
    fn start(&mut self, now: Timestamp) {
        if self.started {
            return;
        }
        self.started = true;
        let parts = &mut self.parts;
        parts.cadence.recover();
        parts.chain_sync.recover();
        parts.ledger.recover();

        parts.epoch.recovered(now);
        parts.discovery.recovered(now);
        parts.network.recovered(now);
        parts.cadence.recovered(now);
        parts.da.recovered(now);
        parts.proposing.recovered(now);
        parts.chain_sync.recovered(now);
        parts.translation.recovered(now);
        parts.ledger.recovered(now);
        parts.state_sync.recovered(now);
        self.step(now);
    }

    fn route(&mut self, now: Timestamp, effect: Effect<W>) {
        let mut sink = NodeSink {
            parts: &mut self.parts,
            meta: &mut self.meta,
            outbox: &mut self.outbox,
            now,
        };
        self.router.route(now, effect, &mut sink);
    }

    // wire every component's outputs onward until nothing moves
    fn step(&mut self, now: Timestamp) {
        while let Some(effect) = self.parts.poll() {
            self.route(now, effect);
        }
    }
}

impl<R: Router<W>, W: Wire<NodeMessage>> Component for Node<R, W> {
    type Input = WireInbound<W>;
    type Output = NodeOutput<W>;
    // the components persist into NodeStores themselves
    type PersistK = ();
    type PersistV = ();

    fn handle(&mut self, now: Timestamp, inbound: WireInbound<W>) {
        self.handle_transport(now, TransportOutput::FromWire(inbound));
    }

    // deviation(F-persist-log): group commit, one sync per store for
    // everything persisted since the last release, before any output leaves
    fn poll(&mut self) -> Option<NodeOutput<W>> {
        if !self.outbox.is_empty() {
            self.parts.sync();
        }
        self.outbox.pop_front()
    }

    fn next_due(&self) -> Option<Timestamp> {
        if !self.started {
            return None;
        }
        self.parts.next_due()
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.start(now);
        self.parts.handle_due(now);
        self.step(now);
    }

    // the node's start: call it once at boot (a node also starts at its
    // first input, but it has no timer before)
    fn recovered(&mut self, now: Timestamp) {
        self.start(now);
    }
}

impl<W> Parts<W> {
    fn sync(&mut self) {
        self.cadence.store.sync();
        self.chain_sync.store.sync();
        self.ledger.store.sync();
    }
}

impl<W: Wire<NodeMessage>> Parts<W> {
    fn poll(&mut self) -> Option<Effect<W>> {
        if let Some(output) = self.epoch.poll() {
            return Some(Effect::Epoch(output));
        }
        if let Some(output) = self.discovery.poll() {
            return Some(Effect::Discovery(output));
        }
        if let Some(output) = self.network.poll() {
            return Some(Effect::Network(output));
        }
        if let Some(output) = self.cadence.poll() {
            return Some(Effect::Cadence(output));
        }
        if let Some(output) = self.da.poll() {
            return Some(Effect::Da(output));
        }
        if let Some(output) = self.chain_sync.poll() {
            return Some(Effect::ChainSync(output));
        }
        if let Some(output) = self.translation.poll() {
            return Some(Effect::Translation(output));
        }
        if let Some(output) = self.ledger.poll() {
            return Some(Effect::Ledger(output));
        }
        if let Some(output) = self.state_sync.poll() {
            return Some(Effect::StateSync(output));
        }
        if let Some(output) = self.proposing.poll() {
            return Some(Effect::Proposing(output));
        }
        None
    }

    fn next_due(&self) -> Option<Timestamp> {
        [
            self.epoch.next_due(),
            self.discovery.next_due(),
            self.network.next_due(),
            self.cadence.next_due(),
            self.da.next_due(),
            self.proposing.next_due(),
            self.chain_sync.next_due(),
            self.translation.next_due(),
            self.ledger.next_due(),
            self.state_sync.next_due(),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.epoch.handle_if_due(now);
        self.discovery.handle_if_due(now);
        self.network.handle_if_due(now);
        self.cadence.handle_if_due(now);
        self.da.handle_if_due(now);
        self.proposing.handle_if_due(now);
        self.chain_sync.handle_if_due(now);
        self.translation.handle_if_due(now);
        self.ledger.handle_if_due(now);
        self.state_sync.handle_if_due(now);
    }
}

struct NodeSink<'a, W> {
    parts: &'a mut Parts<W>,
    meta: &'a mut LedgerMeta,
    outbox: &'a mut VecDeque<NodeOutput<W>>,
    now: Timestamp,
}

impl<W: Wire<NodeMessage>> Sink<Routed<W>> for NodeSink<'_, W> {
    fn send(&mut self, routed: Routed<W>) {
        let now = self.now;
        let parts = &mut *self.parts;
        match routed {
            Routed::Discovery(input) => parts.discovery.handle(now, input),
            Routed::Network(input) => parts.network.handle(now, input),
            Routed::Cadence(input) => parts.cadence.handle(now, input),
            Routed::Da(input) => parts.da.handle(now, input),
            Routed::Proposing(input) => parts.proposing.handle(now, input),
            Routed::ChainSync(input) => parts.chain_sync.handle(now, input),
            Routed::Translation(input) => parts.translation.handle(now, input),
            Routed::Ledger(input) => parts.ledger.handle(now, input),
            Routed::StateSync(input) => parts.state_sync.handle(now, input),
            Routed::Epoch(input) => parts.epoch.handle(now, input),
            Routed::Transport(input) => {
                let output = match input {
                    TransportInput::ToWire(outbound) => NodeOutput::Transport(outbound),
                    TransportInput::Peers(peers) => NodeOutput::Peers(peers),
                    TransportInput::Epoch(epoch_handle) => {
                        self.meta.set_epoch(epoch_handle.clone());
                        NodeOutput::Epoch(epoch_handle)
                    }
                };
                self.outbox.push_back(output);
            }
            Routed::Observer(Observation::BlockEntry(entry)) => {
                let record = self.meta.record(now, entry);
                log_record(&record);
                self.outbox.push_back(NodeOutput::Block(record));
            }
            Routed::Observer(observation) => {
                self.meta.observe(now, &observation);
                if let Observation::Commit(slot, _, path) = &observation {
                    tracing::info!(slot = slot.0, ?path, "committed");
                }
                self.outbox.push_back(NodeOutput::Observed(observation));
            }
        }
    }
}
