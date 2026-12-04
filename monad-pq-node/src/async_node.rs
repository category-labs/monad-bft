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

//! The pq node with every component in its own task. Same router as
//! `PqNode`; only where the components run differs.

use std::future::pending;

use monad_mcp_common::Slot;
use monad_mcp_node::{
    Sink,
    component::{Link, ProposingInput, ProposingOutput},
    transport::TransportHandle,
};
use monad_pq_chorus::Evidence;
use tokio::task::JoinSet;

use crate::{
    clock::Clock,
    component::{PqCadenceInput, PqCadenceOutput, PqDAInput, PqFinalizationInput, spawn},
    da::DAOutput,
    finalization::PqFinalizedSlot,
    node::{Parts, PqNode},
    router::{PqEffect, PqNetworkInput, PqNetworkOutput, PqNodeRouter, PqRouted, PqRouter},
};

type FinalizationLogger = Box<dyn FnMut(PqFinalizedSlot) + Send>;
type EvidenceLogger = Box<dyn FnMut(Slot, Evidence) + Send>;

pub struct PqAsyncNode<R = PqNodeRouter> {
    router: R,
    clock: Clock,
    tasks: Tasks,
}

// the far ends of the component tasks, the transport and the sinks
struct Tasks {
    cadence: Link<PqCadenceInput, PqCadenceOutput>,
    da: Link<PqDAInput, DAOutput>,
    collector: Link<PqFinalizationInput, PqFinalizedSlot>,
    proposing: Link<ProposingInput, ProposingOutput>,
    network: Link<PqNetworkInput, PqNetworkOutput>,

    transport: Option<TransportHandle>,
    finalization: Option<FinalizationLogger>,
    evidence: Option<EvidenceLogger>,

    #[expect(unused)] // abort on Drop only
    join_set: JoinSet<()>,
}

impl<R: PqRouter> PqAsyncNode<R> {
    pub fn spawn(node: PqNode<R>, clock: Clock) -> Self {
        let PqNode { router, parts, .. } = node;
        let tasks = Tasks::spawn(parts, clock);
        Self {
            router,
            clock,
            tasks,
        }
    }

    pub fn set_transport(&mut self, transport: TransportHandle) {
        self.tasks.transport = Some(transport);
    }

    pub fn on_finalization(&mut self, logger: impl FnMut(PqFinalizedSlot) + Send + 'static) {
        self.tasks.finalization = Some(Box::new(logger));
    }

    pub fn on_evidence(&mut self, logger: impl FnMut(Slot, Evidence) + Send + 'static) {
        self.tasks.evidence = Some(Box::new(logger));
    }

    pub async fn run(mut self) {
        let tasks = &mut self.tasks;
        let router = &mut self.router;
        loop {
            let effect = tokio::select! {
                Some(inbound) = recv(&mut tasks.transport) => PqEffect::Transport(inbound),
                Some(output) = tasks.network.recv() => PqEffect::Network(output),
                Some(output) = tasks.cadence.recv() => PqEffect::Cadence(output),
                Some(output) = tasks.da.recv() => PqEffect::DA(output),
                Some(finalized) = tasks.collector.recv() => PqEffect::Finalization(finalized),
                Some(output) = tasks.proposing.recv() => PqEffect::Proposing(output),
                else => return,
            };
            router.route(self.clock.now(), effect, tasks);
        }
    }
}

impl Tasks {
    // lifts each component of a node into its own task
    fn spawn(parts: Parts, clock: Clock) -> Self {
        let Parts {
            cadence,
            da,
            collector,
            proposing,
            network,
        } = parts;

        let mut join_set = JoinSet::new();
        Self {
            cadence: spawn(cadence, clock, &mut join_set),
            da: spawn(da, clock, &mut join_set),
            collector: spawn(collector, clock, &mut join_set),
            proposing: spawn(proposing, clock, &mut join_set),
            network: spawn(network, clock, &mut join_set),
            transport: None,
            finalization: None,
            evidence: None,
            join_set,
        }
    }
}

impl Sink<PqRouted> for Tasks {
    fn send(&mut self, routed: PqRouted) {
        match routed {
            PqRouted::Cadence(input) => self.cadence.send(input),
            PqRouted::DA(input) => self.da.send(input),
            PqRouted::Finalization(input) => self.collector.send(input),
            PqRouted::Proposing(input) => self.proposing.send(input),
            PqRouted::Network(input) => self.network.send(input),

            PqRouted::Transport(outbound) if let Some(transport) = &mut self.transport => {
                transport.send(outbound);
            }
            PqRouted::Ledger(finalized) if let Some(logger) = &mut self.finalization => {
                logger(finalized);
            }
            PqRouted::Evidence(slot, evidence) if let Some(logger) = &mut self.evidence => {
                logger(slot, evidence);
            }
            // no transport or no logger, dropped
            PqRouted::Transport(_) | PqRouted::Ledger(_) | PqRouted::Evidence(..) => {}
        }
    }
}

// pending forever while the link is absent
async fn recv<Out, In>(link: &mut Option<Link<Out, In>>) -> Option<In> {
    match link {
        Some(link) => link.recv().await,
        None => pending().await,
    }
}
