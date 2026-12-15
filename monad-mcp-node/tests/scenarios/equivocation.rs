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

//! A proposer that sends its proposal to some validators only, or a second
//! proposal of the same lane to others, and that withholds its chunks or its
//! votes. Four validators, so one faulty: every slot must still finalize,
//! alike on the three correct ones.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use monad_mcp_common::{Inbound, Lane, Outbound, Qos, Recipients, Slot, WirePriority};
use monad_mcp_node::{
    Node, NodeRouter, Router,
    cadence::{CadenceMessage, slot::chorus::ChorusMessage},
    common::NodeId,
    component::DAInput,
    config::{NodeConfig, SourceKind},
    da::{DAMessage, DAOutput, FirstHopDissemination},
    network::{AppMessage, NetworkInput, NodeAppMessage},
};
use monad_sim_swarm::{Network, Swarm};

use crate::{
    harness::{
        SLOT_INTERVAL, SimNode, deadline_of_slot, node_config, parallel_from_env, start_swarm,
        time_of,
    },
    tamper::{Effect, Routed, Tampered},
};

const VALIDATORS: u64 = 4;
const BYZANTINE: u64 = 0;
const SLOTS: u64 = 60;
const HORIZON: Slot = Slot(SLOTS - 30);
// Large enough that the chunks of one validator do not decode a proposal,
// and those of two validators do.
const PROPOSAL_LEN: usize = 40_000;

// the proposal that the faulty proposer takes itself, and so votes for
#[derive(Clone, Copy)]
enum Own {
    Nothing,
    Original,
    Rival,
}

// What the faulty proposer does with each proposal of its lane. It never
// relays or serves a chunk of that lane.
#[derive(Clone)]
struct Plan {
    // the validators that get the proposal that the node made
    original_to: Vec<u64>,
    // the validators that get a second proposal of the same lane
    rival_to: Vec<u64>,
    own: Own,
    // the validators that get the deadline votes of the proposer
    votes_to: Vec<u64>,
}

// the lane of the faulty proposer in each slot that it proposed in
type OwnLanes = Arc<Mutex<BTreeMap<Slot, Lane>>>;

fn nodes(ids: &[u64]) -> Vec<NodeId> {
    ids.iter().map(|id| NodeId::dummy(*id)).collect()
}

fn send(to: Recipients, message: NodeAppMessage, routed: &mut Vec<Routed>) {
    let qos = Qos {
        priority: WirePriority::High,
        repeat_until: None,
    };
    let outbound = Outbound { to, message, qos };
    routed.push(Routed::Network(NetworkInput::Send(outbound)));
}

// the signed header and the chunks of the proposal, for these validators only
fn first_hop_to(first_hop: FirstHopDissemination, to: &[NodeId], routed: &mut Vec<Routed>) {
    if to.is_empty() {
        return;
    }
    let signed_header = first_hop.signed_header_msg();
    let recipients = Recipients::Nodes(to.to_vec());
    send(recipients, AppMessage::SignedHeader(signed_header), routed);
    for (owner, chunks) in first_hop.into_disseminations(&[]) {
        if to.contains(&owner) {
            send(Recipients::Node(owner), AppMessage::Chunk(chunks), routed);
        }
    }
}

// the proposal as the proposer's own DA takes it
fn own_copy(first_hop: &FirstHopDissemination, node_id: NodeId, routed: &mut Vec<Routed>) {
    let messages = [
        DAMessage::SignedHeader(first_hop.signed_header_msg()),
        DAMessage::Dissemination(first_hop.whole()),
    ];
    for message in messages {
        let inbound = Inbound {
            sender: node_id,
            message,
        };
        routed.push(Routed::DA(DAInput::Message(inbound)));
    }
}

// the deadline votes go to the validators of the plan only
fn limit_votes(routed: Routed, votes_to: &[NodeId]) -> Option<Routed> {
    let Routed::Network(NetworkInput::Send(mut outbound)) = routed else {
        return Some(routed);
    };
    let is_deadline_vote = matches!(
        &outbound.message,
        AppMessage::Cadence(CadenceMessage::Slot(ChorusMessage::BatchVote(_)))
    );
    if is_deadline_vote {
        if votes_to.is_empty() {
            return None;
        }
        outbound.to = Recipients::Nodes(votes_to.to_vec());
    }
    Some(Routed::Network(NetworkInput::Send(outbound)))
}

fn faulty_proposer(
    router: NodeRouter,
    config: &NodeConfig,
    plan: Plan,
    own_lanes: OwnLanes,
) -> Tampered<NodeRouter> {
    let node_id = config.node_id;
    let credential = config.credential();
    let scheme = config.proposal.encoding_scheme;
    let epoch_handle = config.epoch_manager().expect("config builds").genesis();
    let (original_to, rival_to) = (nodes(&plan.original_to), nodes(&plan.rival_to));
    let votes_to = nodes(&plan.votes_to);

    let mut tampered = Tampered::from(router);
    tampered.tamper = Some(Box::new(move |router, now, effect| {
        let is_own_lane = |message: &DAMessage| {
            let scope = message.scope();
            let own_lanes = own_lanes.lock().expect("no panic under the lock");
            own_lanes.get(&scope.slot) == Some(&scope.lane)
        };
        match effect {
            Effect::Proposing(output) => {
                let original = output.first_hop;
                let header = original.header();
                let scope = header.scope;
                let mut own_lanes = own_lanes.lock().expect("no panic under the lock");
                own_lanes.insert(scope.slot, scope.lane);

                let rival_message = Bytes::from(vec![0xEE; header.msg_len as usize]);
                let validators = epoch_handle.validators_at(scope.slot);
                let validators = validators.expect("the slot is in the epoch");
                let rival = FirstHopDissemination::build(
                    scheme,
                    scope,
                    &rival_message,
                    &credential,
                    &validators,
                );
                let rival = rival.expect("a tree fits a message of the same length");

                let mut routed = Vec::new();
                match plan.own {
                    Own::Nothing => {}
                    Own::Original => own_copy(&original, node_id, &mut routed),
                    Own::Rival => own_copy(&rival, node_id, &mut routed),
                }
                first_hop_to(original, &original_to, &mut routed);
                first_hop_to(rival, &rival_to, &mut routed);
                routed
            }
            // no relay and no reply for the lane of the proposer
            Effect::DA(DAOutput::Send(outbound))
                if !matches!(outbound.message, DAMessage::Pull(_))
                    && is_own_lane(&outbound.message) =>
            {
                vec![]
            }
            effect => {
                let mut routed = Vec::new();
                router.route(now, effect, &mut routed);
                let limited = routed.into_iter();
                limited
                    .filter_map(|routed| limit_votes(routed, &votes_to))
                    .collect()
            }
        }
    }));
    tampered
}

// four validators on a 10 ms network, the first one with the plan
fn run(seed: u64, plan: Plan) -> (Swarm<SimNode>, OwnLanes) {
    let own_lanes = OwnLanes::default();
    let network = Network::reliable(Duration::from_millis(10));
    let mut nodes = Vec::new();
    for id in 0..VALIDATORS {
        let node_id = NodeId::dummy(id);
        let mut config = node_config(seed, id, VALIDATORS);
        config.proposal.source = SourceKind::Fixed;
        config.proposal.max_payload_bytes = Some(PROPOSAL_LEN);
        let node = Node::new(&config).expect("config builds");
        let node = if id == BYZANTINE {
            let (plan, own_lanes) = (plan.clone(), own_lanes.clone());
            let faulty = |router| faulty_proposer(router, &config, plan, own_lanes);
            SimNode::new(node_id, node.map_router(faulty))
        } else {
            SimNode::new(node_id, node)
        };
        nodes.push((node_id, node));
    }

    let mut swarm = start_swarm(seed, network, nodes, parallel_from_env());
    let margin = SLOT_INTERVAL.checked_mul(10).expect("in range");
    swarm.run_until_time(time_of(deadline_of_slot(SLOTS) + margin));
    (swarm, own_lanes)
}

// Every slot below the horizon finalized alike on the correct validators.
// Returns, for each slot that the faulty proposer proposed in, whether its
// lane finalized positive.
fn outcomes_of_the_faulty_lane(swarm: &Swarm<SimNode>, own_lanes: &OwnLanes) -> Vec<bool> {
    let correct = (0..VALIDATORS).filter(|id| *id != BYZANTINE);
    let finalized = |id: u64| {
        let node_id = NodeId::dummy(id);
        swarm.with_node(&node_id, |node| node.finalized().clone())
    };
    let histories: Vec<_> = correct.map(finalized).collect();
    let reference = &histories[0];
    for (index, history) in histories.iter().enumerate() {
        for slot in 0..HORIZON.0 {
            let slot = Slot(slot);
            let pattern = history.get(&slot);
            assert!(pattern.is_some(), "correct node {index} skipped {slot:?}");
            assert_eq!(pattern, reference.get(&slot), "disagreement on {slot:?}");
        }
    }

    let own_lanes = own_lanes.lock().expect("no panic under the lock");
    let mut outcomes = Vec::new();
    for (slot, lane) in own_lanes.range(..HORIZON) {
        let pattern = &reference[slot];
        let entry = pattern.get(*lane).expect("the lane is in range");
        outcomes.push(entry.is_some());
    }
    assert!(!outcomes.is_empty(), "the faulty proposer proposed nothing");
    outcomes
}

// The proposal reaches validators 1 and 2 only. They vote for it, and the
// two others vote negative: f+1 votes for it and f+1 against it. Validator 3
// pulls the proposal before the data deadline, so the lane is positive.
#[test]
fn a_proposal_that_reaches_f_plus_1_validators_is_included() {
    let plan = Plan {
        original_to: vec![1, 2],
        rival_to: vec![],
        own: Own::Nothing,
        votes_to: vec![1, 2, 3],
    };
    let (swarm, own_lanes) = run(0xE1, plan);
    let outcomes = outcomes_of_the_faulty_lane(&swarm, &own_lanes);
    assert!(outcomes.iter().all(|positive| *positive), "{outcomes:?}");
}

// One proposal reaches validator 1 and another one validator 2, and the
// proposer does not vote. The three votes are for the first, for the second
// and negative: no proposal has f+1 votes, and the lane is negative.
#[test]
fn a_lane_with_split_votes_finalizes_negative() {
    let plan = Plan {
        original_to: vec![1],
        rival_to: vec![2],
        own: Own::Nothing,
        votes_to: vec![],
    };
    let (swarm, own_lanes) = run(0xE2, plan);
    let outcomes = outcomes_of_the_faulty_lane(&swarm, &own_lanes);
    assert!(outcomes.iter().all(|positive| !*positive), "{outcomes:?}");
}

// The proposer and validator 2 vote for one proposal, and the proposer
// serves no chunk of it, so it never decodes. Validator 1 votes for the
// rival and validator 3 negative: f+1 votes against the candidate.
#[test]
fn a_candidate_whose_chunks_are_withheld_finalizes_negative() {
    let plan = Plan {
        original_to: vec![2],
        rival_to: vec![1],
        own: Own::Original,
        votes_to: vec![1, 2, 3],
    };
    let (swarm, own_lanes) = run(0xE3, plan);
    let outcomes = outcomes_of_the_faulty_lane(&swarm, &own_lanes);
    assert!(outcomes.iter().all(|positive| !*positive), "{outcomes:?}");
}

// As above, and the proposer shows its vote to validators 2 and 3 only.
// Validator 1 sees no candidate, and the two others see one without data.
#[test]
fn a_vote_shown_to_some_validators_does_not_stop_the_lane() {
    let plan = Plan {
        original_to: vec![2],
        rival_to: vec![1],
        own: Own::Original,
        votes_to: vec![2, 3],
    };
    let (swarm, own_lanes) = run(0xE4, plan);
    let outcomes = outcomes_of_the_faulty_lane(&swarm, &own_lanes);
    assert!(outcomes.iter().all(|positive| !*positive), "{outcomes:?}");
}

// Each of two proposals has f+1 votes: validators 2 and 3 for the one, the
// proposer and validator 1 for the rival. Every correct validator pins
// both, and the lane finalizes alike everywhere.
#[test]
fn a_lane_with_two_candidates_finalizes_alike_everywhere() {
    let plan = Plan {
        original_to: vec![2, 3],
        rival_to: vec![1],
        own: Own::Rival,
        votes_to: vec![1, 2, 3],
    };
    let (swarm, own_lanes) = run(0xE5, plan);
    outcomes_of_the_faulty_lane(&swarm, &own_lanes);
}
