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

//! §14.3 B1 with the real pq DA: an equivocating proposer sends root r1 to
//! some validators and r2 to the others, each with f+1 positive votes, and
//! a correct node misses every copy of r1 until after D + Δ. It has to
//! resolve r1 through `PullRoot` to obtain clean sets and input Coda.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use monad_mcp_cadence::spec::ProposalHeader as _;
use monad_mcp_common::{Inbound, Outbound, Proposal, Recipients, Slot, Timestamp};
use monad_mcp_node::{
    component::ProposingOutput,
    network::{NetworkInput, WireAppMessage},
};
use monad_pq_chorus::{Evidence, PqPath, types::ProposalIndex};
use monad_pq_node::{
    PqNode,
    cadence::types::ProposalId,
    common::NodeId,
    component::PqDAInput,
    da::{self, AuthoredProposal, Dissemination, ProposalScheme},
    router::{PqEffect, PqNodeRouter, PqRouted},
    wire::PqAppMessage,
};
use monad_sim_swarm::Network;

use crate::{
    harness::{
        DELTA, SimMessage, SimNode, assert_consistent_progress, deadline_of_slot, node_config,
        parallel_from_env, run_through, start_swarm, time_of,
    },
    tamper::Tampered,
};

const VALIDATORS: u64 = 4;
const SLOTS: u64 = 80;
const SEED: u64 = 0xB1;
const EQUIVOCATOR: u64 = 0;
// r1 goes to node 1, r2 to nodes 2 and 3; the equivocator votes r1
const GETS_R2: [u64; 2] = [2, 3];
// misses every copy of r1 until D + Δ
const LAGGARD: u64 = 3;

type Roots = Arc<Mutex<BTreeMap<(Slot, ProposalIndex), (ProposalId, ProposalId)>>>;

// the first `count` slots from `from` on, at least ten apart, where the
// equivocator holds a lane
fn equivocator_slots(from: u64, count: usize) -> Vec<Slot> {
    let handle = node_config(SEED, EQUIVOCATOR, VALIDATORS)
        .base
        .epoch_manager()
        .unwrap()
        .genesis();
    let me = NodeId::dummy(EQUIVOCATOR);
    let mut slots = Vec::new();
    let mut slot = from;
    while slots.len() < count {
        let set = handle.proposers_at(Slot(slot)).unwrap();
        if set.iter().any(|(_, proposer)| proposer == Some(me)) {
            slots.push(Slot(slot));
            slot += 10;
        } else {
            slot += 1;
        }
    }
    slots
}

fn unix_seconds(now: Timestamp) -> u64 {
    (now.as_nanos() / 1_000_000_000) as u64
}

// the chunks of `dissemination` for the recipients `keep` selects
fn chunks_to(dissemination: Dissemination, keep: impl Fn(&NodeId) -> bool) -> Option<PqRouted> {
    let Outbound {
        mut to,
        message,
        qos,
    } = dissemination;
    to.retain(|node| keep(node));
    if to.is_empty() {
        return None;
    }
    let outbound = Outbound {
        to: Recipients::Nodes(to),
        message: PqAppMessage::Chunk(message),
        qos,
    };
    Some(PqRouted::Network(NetworkInput::Send(outbound)))
}

// splits each proposal of a target slot into two roots: r1 is the honest
// payload, r2 the same payload with its last byte flipped
fn equivocate(
    targets: BTreeSet<Slot>,
    roots: Roots,
    da: da::DAContext,
) -> impl FnMut(&mut PqNodeRouter, Timestamp, &PqEffect) -> Option<Vec<PqRouted>> + Send {
    move |_, now, effect| {
        let PqEffect::Proposing(ProposingOutput { proposal, .. }) = effect else {
            return None;
        };
        if !targets.contains(&proposal.slot) {
            return None;
        }
        let mut rival = proposal.payload.to_vec();
        *rival.last_mut().expect("a batch is never empty") ^= 0xff;
        let rival = Proposal {
            payload: Bytes::from(rival),
            ..proposal.clone()
        };
        let build = |proposal: &Proposal<Bytes>| {
            AuthoredProposal::build(ProposalScheme::D33, &da, proposal, unix_seconds(now))
                .expect("the payload fits d33")
        };
        let (mut r1, r2) = (build(proposal), build(&rival));
        let index = usize::from(proposal.lane);
        roots.lock().unwrap().insert(
            (proposal.slot, index),
            (r1.header().pid(), r2.header().pid()),
        );

        let me = NodeId::dummy(EQUIVOCATOR);
        let mut routed = Vec::new();
        let own = |message| {
            let inbound = Inbound {
                sender: me,
                message,
            };
            PqRouted::DA(PqDAInput::Envelope(inbound))
        };
        if let Some(envelope) = r1.split_off(&me) {
            routed.push(own(envelope));
        }
        routed.push(own(r1.envelope()));
        let to_r2 = |to: &NodeId| GETS_R2.contains(&u64::from(*to));
        for dissemination in r1.into_disseminations() {
            routed.extend(chunks_to(dissemination, |to| !to_r2(to)));
        }
        for dissemination in r2.into_disseminations() {
            routed.extend(chunks_to(dissemination, to_r2));
        }
        Some(routed)
    }
}

fn chunk_pid(message: &WireAppMessage) -> Option<(Slot, ProposalId)> {
    let WireAppMessage::Chunk(bytes) = message else {
        return None;
    };
    let envelope = da::read_envelope(bytes.clone()).ok()?;
    let header = envelope.header();
    Some((header.slot(), header.pid()))
}

#[test]
fn a_split_root_is_pulled_by_the_node_that_missed_it() {
    let targets = equivocator_slots(20, 2);
    let roots: Roots = Arc::default();

    let first = targets[0];
    let blind_until = time_of(deadline_of_slot(first.0) + DELTA);
    let seen = roots.clone();
    let network =
        Network::reliable(Duration::from_millis(10)).drop_if(move |link, sim: &SimMessage| {
            if u64::from(link.to) != LAGGARD || link.now >= blind_until {
                return false;
            }
            let Some((slot, pid)) = chunk_pid(&sim.message) else {
                return false;
            };
            let roots = seen.lock().unwrap();
            roots
                .iter()
                .any(|(&(s, _), &(r1, _))| s == first && slot == first && pid == r1)
        });

    let nodes = (0..VALIDATORS)
        .map(|id| {
            let node_id = NodeId::dummy(id);
            let node = PqNode::new(&node_config(SEED, id, VALIDATORS)).expect("config builds");
            let sim_node = if id == EQUIVOCATOR {
                let da = node.da_context().clone();
                let targets = targets.iter().copied().collect();
                let handler = equivocate(targets, roots.clone(), da);
                SimNode::new(
                    node_id,
                    node.map_router(|r| Tampered::from(r).tamper(handler)),
                )
            } else {
                SimNode::new(node_id, node)
            };
            (node_id, sim_node)
        })
        .collect();
    // roots are written before any r1 chunk leaves, so every reader sees them
    let mut swarm = start_swarm(SEED, network, nodes, parallel_from_env());
    run_through(&mut swarm, SLOTS);

    let roots = roots.lock().unwrap().clone();
    for slot in &targets {
        assert!(
            roots.keys().any(|(s, _)| s == slot),
            "the equivocator proposed in {slot:?}"
        );
    }
    let all: Vec<NodeId> = (0..VALIDATORS).map(NodeId::dummy).collect();
    assert_consistent_progress(&swarm, &all, Slot(SLOTS - 10));

    // each split lane is ⊥ or one of the two roots, the same everywhere
    let laggard = NodeId::dummy(LAGGARD);
    let finalized = swarm.with_node(&laggard, |node| node.finalized().clone());
    for (&(slot, j), &(r1, r2)) in &roots {
        // no root had a fast quorum: the slot went through Coda
        assert_eq!(finalized[&slot].path, PqPath::Coda, "{slot:?}");
        let committed = finalized[&slot].pattern[j];
        assert!(
            committed.is_none_or(|pid| pid == r1 || pid == r2),
            "{slot:?} lane {j} committed {committed:?}"
        );
    }

    // M2: no Coda cascade; the slots after a Coda slot take the fast path
    for slot in (first.0 + 1..first.0 + 10).map(Slot) {
        assert_eq!(
            finalized[&slot].path,
            PqPath::Fast,
            "{slot:?} after {first:?}"
        );
    }

    // whoever saw both headers proves the proposer faulty
    let convicted = all.iter().any(|id| {
        swarm.with_node(id, |node| {
            node.evidence().iter().any(|(slot, evidence)| {
                targets.contains(slot)
                    && matches!(evidence, Evidence::EquivocatingHeaders { .. })
                    && evidence.culprit() == Some(NodeId::dummy(EQUIVOCATOR))
            })
        })
    });
    assert!(convicted, "no EquivocatingHeaders evidence");
}
