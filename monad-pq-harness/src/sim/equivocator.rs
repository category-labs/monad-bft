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

//! An equivocating proposer, for scenarios. It runs a twin DA with its own
//! credential: for each of its proposals in the target slots, the twin
//! encodes a different payload, so the proposer signs two headers (two
//! roots, two pids). Signed header and chunks A go to one part of the
//! validators, B to the other.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use bytes::{BufMut, Bytes, BytesMut};
use monad_mcp_common::spec::ProposalHeader as _;
use monad_pq_api::{
    Component, EpochHandle, NodeId, Outbound, ProposalScope, Recipients, Slot, Timestamp,
    cadence::CadenceOutput,
    da::{DAInput, DAMessage, DAOutbound, DAOutput, Scheme},
    network::{AppMessage, NetworkInput},
    proposing::ProposingOutput,
};
use monad_pq_da::Da;
use monad_pq_node::{
    config::Config,
    router::{Effect, NodeRouter, Routed, Router, Sink},
};

use crate::sim::{ConfigSource, SimNode, wrapped_factory};

pub type Pid = [u8; 32];

// per equivocated scope, the pid of envelope A and of envelope B
pub type Equivocations = Arc<Mutex<BTreeMap<(Slot, usize), (Option<Pid>, Option<Pid>)>>>;

pub struct Equivocator<R = NodeRouter> {
    inner: R,
    scheme: Scheme,
    twin: Da,
    half_b: Vec<NodeId>,
    // the slots it equivocates in
    targets: Targets,
    seen: Equivocations,
}

type Targets = Arc<dyn Fn(Slot) -> bool + Send + Sync>;

fn key(scope: ProposalScope) -> (Slot, usize) {
    (scope.slot, usize::from(scope.lane))
}

#[derive(Clone)]
pub struct Equivocation {
    half_b: Vec<NodeId>,
    targets: Targets,
    seen: Equivocations,
}

impl Equivocation {
    pub fn new(
        half_b: Vec<NodeId>,
        targets: impl Fn(Slot) -> bool + Send + Sync + 'static,
        seen: Equivocations,
    ) -> Self {
        Self {
            half_b,
            targets: Arc::new(targets),
            seen,
        }
    }

    pub fn wrap<R>(&self, inner: R, config: &Config, epoch_handle: &EpochHandle) -> Equivocator<R> {
        let delta = config.node.cadence.delta;
        let twin = Da::new(
            config.node.da.runtime(delta),
            config.node.credential(),
            epoch_handle.clone(),
        );
        Equivocator {
            inner,
            scheme: config.node.proposal.encoding_scheme,
            twin,
            half_b: self.half_b.clone(),
            targets: Arc::clone(&self.targets),
            seen: Arc::clone(&self.seen),
        }
    }
}

impl<R> Equivocator<R> {
    fn equivocates(&self, scope: ProposalScope) -> bool {
        (self.targets)(scope.slot)
    }

    // a signed header or chunks of a target scope
    fn splits(&self, outbound: &DAOutbound) -> bool {
        let header_or_chunks = matches!(
            outbound.message,
            DAMessage::SignedHeader(_) | DAMessage::Dissemination(_)
        );
        header_or_chunks && self.equivocates(outbound.message.scope())
    }

    // the twin's signed headers and chunks go to half B only; its other
    // outputs stay here
    fn drain_twin<W>(&mut self, sink: &mut impl Sink<Routed<W>>) {
        while let Some(output) = self.twin.poll() {
            match output {
                DAOutput::Send(outbound) => {
                    let Outbound { to, message, qos } = outbound;
                    let to: Vec<NodeId> = to
                        .into_iter()
                        .filter(|node| self.half_b.contains(node))
                        .collect();
                    let message = match message {
                        DAMessage::SignedHeader(message) => AppMessage::SignedHeader(message),
                        DAMessage::Dissemination(message) => AppMessage::Chunk(message),
                        DAMessage::Pull(_) => continue,
                    };
                    if to.is_empty() {
                        continue;
                    }
                    let to = Recipients::Nodes(to);
                    let outbound = Outbound { to, message, qos };
                    sink.send(Routed::Network(NetworkInput::Send(outbound)));
                }
                DAOutput::Resolved { scope, header, .. } if self.equivocates(scope) => {
                    let mut seen = self.seen.lock().expect("not poisoned");
                    seen.entry(key(scope))
                        .or_default()
                        .1
                        .get_or_insert(*header.pid().as_bytes());
                }
                _ => {}
            }
        }
    }
}

impl<W, R: Router<W>> Router<W> for Equivocator<R> {
    fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
        match effect {
            Effect::Proposing(ProposingOutput::Propose(scope, payload))
                if self.equivocates(scope) =>
            {
                let mut other = BytesMut::from(&payload[..]);
                other.put_slice(b"equivocation");
                let proposal = monad_pq_api::Proposal {
                    slot: scope.slot,
                    lane: scope.lane,
                    payload: Bytes::from(other),
                };
                let scheme = self.scheme;
                self.twin.handle(now, DAInput::Propose { scheme, proposal });
                self.drain_twin(sink);
                let effect = Effect::Proposing(ProposingOutput::Propose(scope, payload));
                self.inner.route(now, effect, sink);
            }
            Effect::Cadence(CadenceOutput::Lifecycle(event)) => {
                self.twin.handle(now, DAInput::Lifecycle(event));
                self.drain_twin(sink);
                let effect = Effect::Cadence(CadenceOutput::Lifecycle(event));
                self.inner.route(now, effect, sink);
            }
            // header and chunks A (the real DA's) never reach half B
            Effect::Da(DAOutput::Send(mut outbound)) if self.splits(&outbound) => {
                outbound.to.retain(|node| !self.half_b.contains(node));
                if !outbound.to.is_empty() {
                    self.inner
                        .route(now, Effect::Da(DAOutput::Send(outbound)), sink);
                }
            }
            Effect::Da(DAOutput::Resolved {
                scope,
                header,
                message,
            }) => {
                if self.equivocates(scope) {
                    let mut seen = self.seen.lock().expect("not poisoned");
                    // its own envelope resolves first; B only once a final
                    // pin names it (DA relays skip the proposer)
                    if let Some(entry) = seen.get_mut(&key(scope)) {
                        entry.0.get_or_insert(*header.pid().as_bytes());
                    }
                }
                let effect = Effect::Da(DAOutput::Resolved {
                    scope,
                    header,
                    message,
                });
                self.inner.route(now, effect, sink);
            }
            effect => self.inner.route(now, effect, sink),
        }
    }
}

// Validator `id` of `config` as an equivocating proposer: in the slots of
// `targets` envelope B goes to `half_b`, envelope A to everyone else. `seen`
// collects the two pids of every equivocated scope.
pub fn equivocator(
    id: NodeId,
    config: impl ConfigSource,
    half_b: Vec<NodeId>,
    targets: impl Fn(Slot) -> bool + Send + Sync + 'static,
    seen: Equivocations,
) -> SimNode {
    let equivocation = Equivocation::new(half_b, targets, seen);
    let factory = wrapped_factory(config, move |inner, config, epoch_handle| {
        equivocation.wrap(inner, config, epoch_handle)
    });
    SimNode::new(id, factory)
}
