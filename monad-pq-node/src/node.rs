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

//! The pq node with every component stepped in place: deterministic,
//! itself a component, for simulation and tests. `PqAsyncNode` runs the
//! same router with the components in tasks.

use std::collections::VecDeque;

use monad_mcp_common::{Slot, Timestamp};
use monad_mcp_node::{
    Component, EpochHandle, RunError, Sink,
    component::{MempoolProposing, Proposing, RandomProposing},
    config::SourceKind,
    network::{Network, WireAppMessage, WireInbound, WireOutbound},
    proposing::Mempool,
};
use monad_pq_chorus::{
    Evidence,
    schedule::{FixedScheduleRuntime, RuntimeStats, Start},
};

use crate::{
    component::{PqCadence, PqDA},
    config::{PqEpoch, PqNodeConfig},
    da::{self, DAConfig, DARuntime},
    finalization::{PqFinalizationCollector, PqFinalizedSlot},
    router::{PqEffect, PqNodeRouter, PqRouted, PqRouter},
    wire::PqAppMessage,
};

pub type PqNetwork = Network<PqAppMessage, WireAppMessage>;

pub enum PqNodeOutput {
    Transport(WireOutbound<WireAppMessage>),
    Ledger(PqFinalizedSlot),
    Evidence(Slot, Evidence),
}

pub struct PqNode<R = PqNodeRouter> {
    epoch_handle: EpochHandle,
    da_context: da::DAContext,
    pub(crate) router: R,
    pub(crate) parts: Parts,
    outbox: VecDeque<PqNodeOutput>,
}

pub(crate) struct Parts {
    pub(crate) cadence: PqCadence,
    pub(crate) da: PqDA,
    pub(crate) collector: PqFinalizationCollector,
    pub(crate) proposing: Proposing,
    pub(crate) network: PqNetwork,
}

impl PqNode {
    // a validator from genesis: no slot before it voted in
    pub fn new(config: &PqNodeConfig) -> Result<Self, RunError> {
        Self::starting(config, Start::Genesis, Timestamp::GENESIS)
    }

    // a validator booting at `boot` after a crash, or joining late: nothing
    // is persisted, so the slots that may have started before the boot are
    // passive (§7); its log continues at `cap`, which its ledger holds
    pub fn restarted(config: &PqNodeConfig, cap: Slot, boot: Timestamp) -> Result<Self, RunError> {
        Self::starting(config, Start::Restart { cap, boot }, boot)
    }

    // the general form: `now` is the construction time; a `Start::Restart`
    // whose boot lies ahead of it keeps the node passive until then
    pub fn starting(config: &PqNodeConfig, start: Start, now: Timestamp) -> Result<Self, RunError> {
        config.validate()?;
        let PqEpoch {
            handle,
            credential,
            da: da_context,
            context,
        } = config.epoch()?;
        let base = &config.base;

        let runtime = FixedScheduleRuntime::new(
            config.schedule_config(),
            config.slot_config(context),
            handle.clone(),
            start,
            now,
        );
        let first = runtime.log_next();
        let first_active = runtime.gate().first_active();
        let first_active_deadline = runtime.gate().schedule().deadline(first_active);
        let cadence = PqCadence::new(runtime, now);

        let da_retention = config.da_retention();
        let da_config = DAConfig {
            completed_slot_retention: da_retention,
            delta: base.cadence.delta,
        };
        let da = PqDA(DARuntime::new(da_config, &credential, handle.clone()));

        let planner = base.planner(handle.clone());
        let proposing: Proposing = match base.proposal.source {
            SourceKind::Random | SourceKind::Fixed => {
                let proposing = RandomProposing::new(planner, &base.proposal, base.rng());
                Box::new(proposing)
            }
            SourceKind::Mempool => {
                let mempool = Mempool::new(base.mempool.into());
                let proposing = MempoolProposing::new(planner, &base.proposal, mempool);
                Box::new(proposing)
            }
        };
        // the runtime retransmits and serves Finalized: no network repeats
        let network = Network::new(credential.node_id, handle.clone());
        let collector = PqFinalizationCollector::new(da_retention, first);

        let mut router = PqNodeRouter::new(
            credential.node_id,
            handle.clone(),
            config.proposal_scheme(),
            config.slot_wire(),
            config.forward_config(),
        );
        if matches!(start, Start::Restart { .. }) {
            router.set_first_active(Slot(first_active), first_active_deadline);
        }
        let parts = Parts {
            cadence,
            da,
            collector,
            proposing,
            network,
        };
        Ok(Self {
            epoch_handle: handle,
            da_context,
            router,
            parts,
            outbox: VecDeque::new(),
        })
    }

    // the same node with a wrapped or replaced proposer, for scenarios
    pub fn map_proposing(mut self, wrap: impl FnOnce(Proposing) -> Proposing) -> Self {
        self.parts.proposing = wrap(self.parts.proposing);
        self
    }

    // the same components under a wrapped router, for scenarios
    pub fn map_router<R>(self, wrap: impl FnOnce(PqNodeRouter) -> R) -> PqNode<R> {
        PqNode {
            epoch_handle: self.epoch_handle,
            da_context: self.da_context,
            router: wrap(self.router),
            parts: self.parts,
            outbox: self.outbox,
        }
    }
}

impl<R> PqNode<R> {
    pub fn router(&self) -> &R {
        &self.router
    }

    // the schedule runtime's counters (max open instances, signatures, ...)
    pub fn runtime_stats(&self) -> RuntimeStats {
        self.parts.cadence.stats()
    }

    // slots this node stored without their payloads: further behind than
    // the DA retention (FS-23); nonzero means state sync is needed
    pub fn payloadless_slots(&self) -> u64 {
        self.parts.collector.payloadless()
    }

    pub fn epoch_handle(&self) -> &EpochHandle {
        &self.epoch_handle
    }

    pub fn da_context(&self) -> &da::DAContext {
        &self.da_context
    }
}

impl<R: PqRouter> PqNode<R> {
    fn route(&mut self, now: Timestamp, effect: PqEffect) {
        let mut sink = NodeSink {
            parts: &mut self.parts,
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

impl<R: PqRouter> Component for PqNode<R> {
    type Input = WireInbound<WireAppMessage>;
    type Output = PqNodeOutput;

    fn handle(&mut self, now: Timestamp, inbound: WireInbound<WireAppMessage>) {
        self.route(now, PqEffect::Transport(inbound));
        self.step(now);
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.parts.next_due()
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.parts.handle_due(now);
        self.step(now);
    }

    fn poll(&mut self) -> Option<PqNodeOutput> {
        self.outbox.pop_front()
    }
}

// The parallel composition of the components. It is not a Component
// itself: it produces and takes external effects (transport and ledger).
impl Parts {
    fn poll(&mut self) -> Option<PqEffect> {
        if let Some(output) = self.network.poll() {
            return Some(PqEffect::Network(output));
        }
        if let Some(output) = self.cadence.poll() {
            return Some(PqEffect::Cadence(output));
        }
        if let Some(output) = self.da.poll() {
            return Some(PqEffect::DA(output));
        }
        if let Some(output) = self.collector.poll() {
            return Some(PqEffect::Finalization(output));
        }
        if let Some(output) = self.proposing.poll() {
            return Some(PqEffect::Proposing(output));
        }
        None
    }

    fn next_due(&self) -> Option<Timestamp> {
        [
            self.cadence.next_due(),
            self.da.next_due(),
            self.proposing.next_due(),
            self.network.next_due(),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    fn handle_due(&mut self, now: Timestamp) {
        handle_if_due(&mut self.cadence, now);
        handle_if_due(&mut self.da, now);
        handle_if_due(&mut self.proposing, now);
        handle_if_due(&mut self.network, now);
    }
}

struct NodeSink<'a> {
    parts: &'a mut Parts,
    outbox: &'a mut VecDeque<PqNodeOutput>,
    now: Timestamp,
}

impl Sink<PqRouted> for NodeSink<'_> {
    fn send(&mut self, routed: PqRouted) {
        let now = self.now;
        let parts = &mut *self.parts;
        match routed {
            PqRouted::Cadence(input) => parts.cadence.handle(now, input),
            PqRouted::DA(input) => parts.da.handle(now, input),
            PqRouted::Finalization(input) => parts.collector.handle(now, input),
            PqRouted::Proposing(input) => parts.proposing.handle(now, input),
            PqRouted::Network(input) => parts.network.handle(now, input),
            PqRouted::Transport(outbound) => {
                self.outbox.push_back(PqNodeOutput::Transport(outbound));
            }
            PqRouted::Ledger(finalized) => self.outbox.push_back(PqNodeOutput::Ledger(finalized)),
            PqRouted::Evidence(slot, evidence) => {
                self.outbox
                    .push_back(PqNodeOutput::Evidence(slot, evidence));
            }
        }
    }
}

fn handle_if_due<C: Component>(component: &mut C, now: Timestamp) {
    if component.next_due().is_some_and(|due| due <= now) {
        component.handle_due(now);
    }
}
