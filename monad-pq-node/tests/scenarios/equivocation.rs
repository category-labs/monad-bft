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

//! An equivocating proposer. Validator 0 runs a twin DA with its own
//! credential: for each of its proposals in a window of slots, the twin
//! encodes a different payload, so the proposer signs two headers (two
//! roots, two pids). Signed header and chunks A go to one half of the
//! validators, B to the other. Every correct validator must commit the same
//! entry for that lane, one of A, B or none.

use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::{BufMut, Bytes, BytesMut};
use monad_mcp_common::spec::ProposalHeader as _;
use monad_pq_api::{
    CommitPath, Component, NodeId, Outbound, ProposalScope, Recipients, Slot, Timestamp,
    cadence::CadenceOutput,
    da::{DAInput, DAMessage, DAOutbound, DAOutput, Scheme},
    network::{AppMessage, NetworkInput},
    proposing::ProposingOutput,
};
use monad_pq_da::Da;
use monad_pq_node::{
    Node,
    router::{Effect, NodeRouter, Routed, Router, Sink},
};
use monad_sim_swarm::{Network, Parallel, Swarm};
use rapidhash::v3::rapidhash_v3;

use crate::harness::{
    Factory, LATENCY, SimMessage, SimNode, Validator, assert_blocks_agree, assert_commits_agree,
    assert_no_equivocation, assert_parallel_matches, end_of, node_config, run_digest, start_swarm,
    summarize, validator,
};

const SEED: u64 = 0xE901;
const SLOTS: u64 = 60;
const WINDOW: Range<Slot> = Slot(10)..Slot(30);

type Pid = [u8; 32];

// per equivocated scope, the pid of envelope A and of envelope B
type Equivocations = Arc<Mutex<BTreeMap<(Slot, usize), (Option<Pid>, Option<Pid>)>>>;

struct Equivocator {
    inner: NodeRouter,
    scheme: Scheme,
    twin: Da,
    half_b: Vec<NodeId>,
    seen: Equivocations,
}

fn key(scope: ProposalScope) -> (Slot, usize) {
    (scope.slot, usize::from(scope.lane))
}

impl Equivocator {
    fn equivocates(&self, scope: ProposalScope) -> bool {
        WINDOW.contains(&scope.slot)
    }

    // a signed header or chunks of a scope in the window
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

impl<W> Router<W> for Equivocator {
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

fn equivocator(validators: u64, seen: Equivocations) -> SimNode {
    let ids: Vec<NodeId> = (1..validators).map(NodeId::dummy).collect();
    // half A (gets envelope A) is the first half of the others, half B the rest
    let half_b = ids[ids.len() / 2..].to_vec();
    let factory: Factory = Box::new(move |stores| {
        let config = node_config(SEED, 0, validators);
        let node: Node = Node::new(&config, stores).expect("config builds");
        let delta = config.node.cadence.delta;
        let twin = Da::new(
            config.node.da.runtime(delta),
            config.node.credential(),
            node.epoch_handle().clone(),
        );
        let router = Equivocator {
            inner: NodeRouter::new(config.node.proposal.encoding_scheme),
            scheme: config.node.proposal.encoding_scheme,
            twin,
            half_b: half_b.clone(),
            seen: seen.clone(),
        };
        let node: Box<dyn Validator> = Box::new(node.map_router(|_| router));
        node
    });
    SimNode::new(NodeId::dummy(0), factory)
}

// LATENCY plus up to 1 ms hashed from link and send time: under constant latency the sim's
// FIFO tie-break by sender fills every first clean set with node 0's side, so A always won
fn jittered() -> Network<NodeId, SimMessage> {
    Network::with_link_latency(|link, _| {
        // a hash stable across Rust releases, unlike DefaultHasher
        let key = format!("{:?} {:?} {:?}", link.from, link.to, link.now);
        LATENCY + Duration::from_micros(rapidhash_v3(key.as_bytes()) % 1000)
    })
    .min_latency(LATENCY)
}

fn run(validators: u64, parallel: Option<Parallel<NodeId>>) -> u64 {
    let seen = Equivocations::default();
    let mut nodes = vec![equivocator(validators, seen.clone())];
    nodes.extend((1..validators).map(|id| validator(SEED, id, validators)));
    let mut swarm: Swarm<SimNode> = start_swarm(SEED, jittered(), nodes, parallel);
    swarm.run_until_time(end_of(SLOTS));
    let summary = summarize(&format!("equivocation {validators}"), &swarm);

    let blocks = assert_blocks_agree(&swarm, Slot(SLOTS));
    assert_commits_agree(&swarm);
    // the correct validators never equivocate (validator 0 is the Byzantine one)
    assert_no_equivocation(&swarm);

    // the mechanism fired: two different signed pids per equivocated lane
    let seen = seen.lock().expect("not poisoned").clone();
    let both: Vec<_> = seen
        .iter()
        .filter_map(|(scope, pids)| match pids {
            (Some(a), Some(b)) => Some((*scope, *a, *b)),
            _ => None,
        })
        .collect();
    assert!(both.len() >= 3, "equivocated {seen:?}\n{summary}");
    let (mut a_won, mut b_won, mut none_won) = (0, 0, 0);
    for (scope, a, b) in &both {
        assert_ne!(a, b, "{scope:?}");
        let (slot, lane) = *scope;
        let entry = &blocks[&slot];
        let committed = entry.entries.as_slice()[lane]
            .pid()
            .map(|pid| *pid.as_bytes());
        match committed {
            Some(pid) if pid == *a => a_won += 1,
            Some(pid) if pid == *b => b_won += 1,
            None => none_won += 1,
            Some(other) => panic!("{scope:?} committed a third pid {other:?}"),
        }
    }
    // both envelopes reached their halves and both won some lanes (the run is
    // deterministic; the jitter decides which side fills each first clean set)
    assert!(a_won > 0 && b_won > 0, "A {a_won} B {b_won}\n{summary}");
    let others: Vec<NodeId> = (1..validators).map(NodeId::dummy).collect();
    let (half_a, half_b) = others.split_at(others.len() / 2);
    for (half, label) in [(half_a, "A"), (half_b, "B")] {
        for id in half {
            swarm.with_node(id, |node| {
                for (scope, a, b) in &both {
                    let own = if label == "A" { a } else { b };
                    let got = node.chunk_pids().get(scope);
                    assert!(
                        got.is_some_and(|pids| pids.contains(own)),
                        "{id:?} of half {label} got no chunk of its envelope at {scope:?}"
                    );
                }
            });
        }
    }
    // how the equivocated slots finalized, the same everywhere
    let mut paths: BTreeMap<String, usize> = BTreeMap::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for ((slot, _), _, _) in &both {
                if let Some((_, path)) = node.commits().get(slot) {
                    *paths.entry(format!("{path:?}")).or_default() += 1;
                }
            }
        });
    }
    if std::env::var_os("PQ_SIM_VERBOSE").is_some() {
        eprintln!(
            "equivocated {} lanes: A {a_won} B {b_won} none {none_won}; paths {paths:?}",
            both.len()
        );
    }
    // outside the window (and its few in-flight slots) the chain is fast
    let margin = Slot(WINDOW.start.0 - 5)..Slot(WINDOW.end.0 + 5);
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for (slot, (_, path)) in node.commits() {
                if !margin.contains(slot) {
                    assert_eq!(*path, CommitPath::Fast, "{id:?} {slot:?}\n{summary}");
                }
            }
        });
    }
    run_digest(&swarm)
}

#[test]
fn an_equivocating_proposer_gets_one_entry_everywhere() {
    assert_parallel_matches(|parallel| run(4, parallel));
}

#[test]
fn eight_validators_with_an_equivocating_proposer() {
    assert_parallel_matches(|parallel| run(8, parallel));
}
