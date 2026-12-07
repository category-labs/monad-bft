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

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use cadence::{
    CadenceOutput, CadenceRuntime, CadenceWireMsg, Conductor, Runtime, SlotConsensus, SlotManager,
    runtime::RuntimeConfig, slot::chorus::ChorusDAEvent,
};
use monad_mcp_cadence::stub as cadence;
use monad_mcp_common::{
    Slot, SlotLifecycle, Timestamp,
    stub::{NodeId, ValidatorData},
};
use monad_mcp_epoch::stub::EpochHandle;
use monad_mcp_proposing::stub::{FixedLeadPlanner, ProposingRuntime};
use monad_sim::{RunOutcome, StepLabel};
use monad_sim_swarm::{Network, Swarm};

use crate::{
    byzantine::Behaviour,
    da::MockDa,
    node::{
        ByzantineHarness, ProposerHarness, RepeatHarness, SimMessage, SimNode, time_of,
        to_timestamp,
    },
    proposing::MockSource,
    repeat::{RepeatConfig, Repeater},
};

type CadenceNode<S, C> = SimNode<CadenceRuntime<S, C>>;
type BoxedBehaviour<S, C> = Box<dyn Behaviour<CadenceWireMsg<S, C>>>;

/// Sees every local output of one node's runtime, before the built-in wiring
/// handles it (see [`CadenceSwarmBuilder::observe_outputs`]).
pub type OutputObserver<S> = Box<dyn FnMut(Timestamp, &CadenceOutput<S>) + Send>;
type ObserverFactory<S> = Box<dyn FnMut(NodeId) -> OutputObserver<S>>;

pub struct CadenceSwarmBuilder<S: SlotConsensus, C: Conductor> {
    seed: u64,
    network: Network<NodeId, SimMessage<CadenceWireMsg<S, C>>>,
    nodes: Vec<(NodeId, CadenceNode<S, C>)>,
    // resolves a recipient named by its validator index
    validators: Option<Arc<ValidatorData>>,
    track_logs: bool,
    log: FinalizationLog,
    observe: Option<ObserverFactory<S>>,
    // None: messages are sent once
    repeats: Option<Repeats<CadenceWireMsg<S, C>>>,
    // the Byzantine nodes, by id
    behaviours: Vec<(NodeId, BoxedBehaviour<S, C>)>,
    // of the nodes added after it is set
    runtime_config: RuntimeConfig,
}

// the repeat config, with the message equality the repeater dedups by
struct Repeats<M> {
    config: RepeatConfig,
    same: fn(&M, &M) -> bool,
}

impl<S: SlotConsensus, C: Conductor> CadenceSwarmBuilder<S, C> {
    pub fn new() -> Self {
        Self {
            seed: 0,
            network: Network::default(),
            nodes: Vec::new(),
            validators: None,
            track_logs: true,
            log: FinalizationLog::new(),
            observe: None,
            repeats: None,
            behaviours: Vec::new(),
            runtime_config: RuntimeConfig::default(),
        }
    }

    /// The runtime config of every node added from here on.
    pub fn set_runtime_config(&mut self, config: RuntimeConfig) {
        self.runtime_config = config;
    }

    /// Repeat each node's messages as their qos asks, like the production
    /// network layer with a `[repeater]` table. Off by default, as in
    /// production, so a lost message stays lost.
    pub fn set_repeats(&mut self, config: RepeatConfig)
    where
        CadenceWireMsg<S, C>: PartialEq,
    {
        let same = <CadenceWireMsg<S, C> as PartialEq>::eq;
        self.repeats = Some(Repeats { config, same });
    }

    /// Make node `id` Byzantine: its messages to peers pass through
    /// `behaviour`. See [`crate::byzantine`].
    pub fn set_behaviour(
        &mut self,
        id: NodeId,
        behaviour: impl Behaviour<CadenceWireMsg<S, C>> + 'static,
    ) where
        CadenceWireMsg<S, C>: Clone,
    {
        self.behaviours.push((id, Box::new(behaviour)));
    }

    pub fn set_latency(&mut self, latency: Duration) {
        self.network = Network::reliable(latency);
    }

    pub fn set_network(&mut self, network: Network<NodeId, SimMessage<CadenceWireMsg<S, C>>>) {
        self.network = network;
    }

    pub fn set_seed(&mut self, seed: u64) {
        self.seed = seed;
    }

    // The nodes of a swarm are in one epoch, so the table of the first slot
    // of any node resolves each recipient.
    fn read_validators(&mut self, epoch_handle: &EpochHandle) {
        let validators = epoch_handle.validators_at(Slot::FIRST);
        self.validators = Some(validators.expect("the first slot is in bound"));
    }

    pub fn track_logs(&mut self, track: bool) {
        self.track_logs = track;
    }

    /// Every node added after this call gets an observer from `factory`,
    /// which sees all of the node's local outputs (lifecycle, finalizations).
    pub fn observe_outputs(&mut self, factory: impl FnMut(NodeId) -> OutputObserver<S> + 'static) {
        self.observe = Some(Box::new(factory));
    }

    fn observer(&mut self, id: NodeId) -> Option<OutputObserver<S>> {
        self.observe.as_mut().map(|factory| factory(id))
    }

    pub fn add_node(
        &mut self,
        id: NodeId,
        conductor: C,
        slot_config: S::Config,
        epoch_handle: EpochHandle,
    ) where
        S: 'static,
        C: 'static,
        C::Message: Clone,
        CadenceRuntime<S, C>: Send,
        CadenceWireMsg<S, C>: Send,
    {
        self.read_validators(&epoch_handle);
        let slot_manager = SlotManager::new(slot_config, epoch_handle.clone());
        let runtime =
            CadenceRuntime::with_config(slot_manager, conductor, epoch_handle, self.runtime_config);

        let mut record = self.track_logs.then(|| self.log.allocate(id));
        let mut observe = self.observer(id);
        let on_output = move |now: Timestamp, output: CadenceOutput<S>| {
            if let Some(observe) = &mut observe {
                observe(now, &output);
            }
            if let Some(record) = &mut record {
                record(now, &output);
            }
        };

        let node = SimNode::new(id, runtime, on_output);
        self.nodes.push((id, node));
    }

    /// Like [`Self::add_node`], for a node that also runs the proposal
    /// machinery: `planner` decides when to seal, `da` is the node's mock DA
    /// layer (the node reports availability from it, so consensus sees what
    /// the planner submits and the network delivers).
    /// `observer` receives each finalization alongside the built-in wiring —
    /// tests use it to record finalization data.
    // one parameter per wired component; a config struct would just move
    // the count elsewhere
    #[allow(clippy::too_many_arguments)]
    pub fn add_proposer_node(
        &mut self,
        id: NodeId,
        conductor: C,
        slot_config: S::Config,
        epoch_handle: EpochHandle,
        planner: FixedLeadPlanner,
        da: MockDa,
        mut observer: impl FnMut(Timestamp, Slot, &S::FinalizationData) + Send + 'static,
    ) where
        S: SlotConsensus<LocalIn = ChorusDAEvent> + 'static,
        C: 'static,
        C::Message: Clone,
        CadenceRuntime<S, C>: Send,
        CadenceWireMsg<S, C>: Send,
    {
        let proposing = ProposingRuntime::new(planner, MockSource::new(id));

        self.read_validators(&epoch_handle);
        let slot_manager = SlotManager::new(slot_config, epoch_handle.clone());
        let runtime =
            CadenceRuntime::with_config(slot_manager, conductor, epoch_handle, self.runtime_config);

        let mut record = self.track_logs.then(|| self.log.allocate(id));
        let mut observe = self.observer(id);
        let on_output = move |now: Timestamp, output: CadenceOutput<S>| {
            if let Some(observe) = &mut observe {
                observe(now, &output);
            }
            if let Some(record) = &mut record {
                record(now, &output);
            }
            if let CadenceOutput::Finalized(slot, data) = output {
                observer(now, slot, &data);
            }
        };

        let harness = ProposerHarness {
            proposing,
            da,
            lifecycle: |output| match output {
                CadenceOutput::Lifecycle(event) => Some(*event),
                _ => None,
            },
            da_input: |slot, event| (slot, event),
            seal_alarm: None,
        };
        let node = SimNode::with_proposer(id, runtime, on_output, harness);
        self.nodes.push((id, node));
    }

    pub fn build(mut self) -> CadenceSwarm<S, C>
    where
        S: 'static,
        C: 'static,
        C::Message: Clone,
        CadenceRuntime<S, C>: Send,
        CadenceWireMsg<S, C>: Send,
    {
        if let Some(validators) = &self.validators {
            for (_, node) in &mut self.nodes {
                node.set_validators(validators.clone());
            }
        }
        if let Some(Repeats { config, same }) = self.repeats {
            for (_, node) in &mut self.nodes {
                node.set_repeats(RepeatHarness {
                    repeater: Repeater::new(config, same),
                    lifecycle: |output| match output {
                        CadenceOutput::Lifecycle(event) => Some(*event),
                        _ => None,
                    },
                    alarm: None,
                });
            }
        }
        for (id, behaviour) in self.behaviours {
            let (_, node) = self
                .nodes
                .iter_mut()
                .find(|(node, _)| *node == id)
                .expect("a Byzantine node is added");
            node.set_byzantine(ByzantineHarness {
                behaviour,
                lifecycle: |output| match output {
                    CadenceOutput::Lifecycle(event) => Some(*event),
                    _ => None,
                },
                alarm: None,
            });
        }
        CadenceSwarm {
            swarm: build_sim_swarm(self.seed, self.network, self.nodes),
            log: self.log,
        }
    }
}

/// Wire nodes into a simulated network and schedule each node's init step
pub(crate) fn build_sim_swarm<R>(
    seed: u64,
    network: Network<NodeId, SimMessage<R::Message>>,
    nodes: Vec<(NodeId, SimNode<R>)>,
) -> Swarm<SimNode<R>>
where
    R: Runtime + Send + 'static,
    R::Message: Clone + Send + 'static,
{
    let mut swarm = Swarm::build(seed, network, nodes);
    for id in swarm.node_ids() {
        let handle = swarm.handle(&id).expect("node just built");
        swarm.sim().schedule(
            handle,
            time_of(Timestamp::GENESIS),
            StepLabel::source("init"),
            |node, ctx| node.init(ctx),
        );
    }
    swarm
}

impl<S: SlotConsensus, C: Conductor> Default for CadenceSwarmBuilder<S, C> {
    fn default() -> Self {
        Self::new()
    }
}

// A built swarm: run control in cadence ticks, plus the finalization
// logs collected from the nodes added with tracking enabled.
pub struct CadenceSwarm<S, C>
where
    S: SlotConsensus + 'static,
    C: Conductor + 'static,
    C::Message: Clone,
    CadenceRuntime<S, C>: Send,
    CadenceWireMsg<S, C>: Send,
{
    swarm: Swarm<CadenceNode<S, C>>,
    log: FinalizationLog,
}

impl<S, C> CadenceSwarm<S, C>
where
    S: SlotConsensus + 'static,
    C: Conductor + 'static,
    C::Message: Clone,
    CadenceRuntime<S, C>: Send,
    CadenceWireMsg<S, C>: Send,
{
    pub fn now(&self) -> Timestamp {
        to_timestamp(self.swarm.simulation().now())
    }

    pub fn run_until(&mut self, at: Timestamp) -> RunOutcome {
        self.swarm.run_until_time(time_of(at))
    }

    pub fn run_to_completion(&mut self) -> RunOutcome {
        self.swarm.run_to_completion()
    }

    pub fn log(&self) -> &FinalizationLog {
        &self.log
    }

    pub fn swarm(&self) -> &Swarm<CadenceNode<S, C>> {
        &self.swarm
    }

    pub fn swarm_mut(&mut self) -> &mut Swarm<CadenceNode<S, C>> {
        &mut self.swarm
    }
}

// Per-node finalization and opening histories, shared with the output
// handlers of the nodes.
type PerNodeLog = Arc<Mutex<Vec<(Timestamp, Slot, LogEvent)>>>;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum LogEvent {
    Opened,
    Finalized,
}

pub struct FinalizationLog(HashMap<NodeId, PerNodeLog>);

impl FinalizationLog {
    pub fn new() -> Self {
        Self(HashMap::new())
    }

    pub fn allocate<S: SlotConsensus>(
        &mut self,
        node: NodeId,
    ) -> impl FnMut(Timestamp, &CadenceOutput<S>) + Send + 'static {
        let log = self.0.entry(node).or_default().clone();
        move |at: Timestamp, output: &CadenceOutput<S>| {
            let event = match output {
                CadenceOutput::Finalized(slot, _) => (at, *slot, LogEvent::Finalized),
                CadenceOutput::Lifecycle(SlotLifecycle::Opened { slot, .. }) => {
                    (at, *slot, LogEvent::Opened)
                }
                _ => return,
            };
            log.lock().expect("not poisoned").push(event);
        }
    }

    // the openings and finalizations of the node, in the order they happened
    pub fn get_history(&self, node: NodeId) -> Vec<(Timestamp, Slot, LogEvent)> {
        self.node_log(node).lock().expect("not poisoned").clone()
    }

    pub fn get_finalization_times(&self, node: NodeId) -> Vec<Timestamp> {
        let finalized = self.get_finalized(node).into_iter();
        finalized.map(|(at, _)| at).collect()
    }

    pub fn get_finalized_slots(&self, node: NodeId) -> Vec<Slot> {
        let finalized = self.get_finalized(node).into_iter();
        finalized.map(|(_, slot)| slot).collect()
    }

    pub fn get_finalized(&self, node: NodeId) -> Vec<(Timestamp, Slot)> {
        self.events(node, LogEvent::Finalized)
    }

    // the slots the node opened, with when; a slot it declined and finalized
    // before its gate reached it is not among them
    pub fn get_opened(&self, node: NodeId) -> Vec<(Timestamp, Slot)> {
        self.events(node, LogEvent::Opened)
    }

    fn events(&self, node: NodeId, kind: LogEvent) -> Vec<(Timestamp, Slot)> {
        let log = self.node_log(node).lock().expect("not poisoned");
        let events = log.iter().filter(|(_, _, event)| *event == kind);
        events.map(|(at, slot, _)| (*at, *slot)).collect()
    }

    fn node_log(&self, node: NodeId) -> &PerNodeLog {
        self.0.get(&node).expect("unknown node")
    }
}

impl Default for FinalizationLog {
    fn default() -> Self {
        Self::new()
    }
}
