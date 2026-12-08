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

//! A validator crashes and restarts with a fresh node, or starts late.

use std::time::Duration;

use monad_mcp_common::Slot;
use monad_mcp_node::{Node, NodeRouter, common::NodeId, network::WireAppMessage};
use monad_sim::Time;
use monad_sim_swarm::{Network, Swarm};

use crate::harness::{
    SLOT_INTERVAL, SimNode, assert_consistent_progress, deadline_of_slot, node_config,
    parallel_from_env, start_swarm, time_of,
};

const VALIDATORS: u64 = 4;
const SLOTS: u64 = 60;
const SEED: u64 = 0x2E57;
// the validator that goes down
const NODE: u64 = 3;

fn node(id: u64) -> Node<NodeRouter, WireAppMessage> {
    Node::new(&node_config(SEED, id, VALIDATORS)).expect("config builds")
}

// 4 validators on a 10 ms network, validator NODE down from the start if
// `late`
fn swarm(late: bool) -> Swarm<SimNode> {
    let nodes = (0..VALIDATORS)
        .map(|id| {
            let sim_node = SimNode::new(NodeId::dummy(id), node(id));
            let sim_node = if late && id == NODE {
                sim_node.start_down()
            } else {
                sim_node
            };
            (NodeId::dummy(id), sim_node)
        })
        .collect();
    let network = Network::reliable(Duration::from_millis(10));
    start_swarm(SEED, network, nodes, parallel_from_env())
}

fn at_deadline(slot: u64) -> Time {
    time_of(deadline_of_slot(slot))
}

fn crash(swarm: &mut Swarm<SimNode>, slot: u64) {
    let handle = swarm.handle(&NodeId::dummy(NODE)).expect("a node");
    swarm.sim().schedule(
        handle,
        at_deadline(slot),
        "crash",
        |node: &mut SimNode, _| node.crash(),
    );
}

// a fresh node with NODE's config boots in its place
fn restart(swarm: &mut Swarm<SimNode>, slot: u64) {
    let handle = swarm.handle(&NodeId::dummy(NODE)).expect("a node");
    let fresh = node(NODE);
    swarm.sim().schedule(
        handle,
        at_deadline(slot),
        "restart",
        move |node: &mut SimNode, ctx| node.restart(fresh, ctx),
    );
}

fn last_finalized(swarm: &Swarm<SimNode>, id: u64) -> Option<Slot> {
    swarm.with_node(&NodeId::dummy(id), |node| {
        node.finalized().keys().next_back().copied()
    })
}

fn run_to_the_end(swarm: &mut Swarm<SimNode>) {
    let margin = SLOT_INTERVAL.checked_mul(5).expect("in range");
    swarm.run_until_time(time_of(deadline_of_slot(SLOTS) + margin));
}

// While validator 3 is down (slots 10-20) the other three finalize on, and
// it finalizes nothing. Restarted with a fresh node it catches up from what
// its peers repeat: in the end every node has every slot, in agreement.
#[test]
fn a_crashed_validator_restarts_and_catches_up() {
    let mut swarm = swarm(false);
    crash(&mut swarm, 10);
    restart(&mut swarm, 20);

    swarm.run_until_time(at_deadline(19));
    let down = NodeId::dummy(NODE);
    assert!(swarm.with_node(&down, |node| node.is_down()));
    assert!(last_finalized(&swarm, NODE) < Some(Slot(10)));
    for id in 0..NODE {
        assert!(last_finalized(&swarm, id) >= Some(Slot(15)), "node {id}");
    }

    run_to_the_end(&mut swarm);
    assert_consistent_progress(&swarm, Slot(SLOTS));
    swarm.with_node(&down, |node| {
        assert!(!node.is_down());
        assert_eq!(node.incarnation(), 1);
        assert!(node.discarded() > 0);
    });
}

// Validator 3 boots at slot 15: until then the others finalize without it;
// then it catches up on every slot.
#[test]
fn a_late_validator_catches_up() {
    let mut swarm = swarm(true);
    restart(&mut swarm, 15);

    swarm.run_until_time(at_deadline(14));
    assert_eq!(last_finalized(&swarm, NODE), None);
    for id in 0..NODE {
        assert!(last_finalized(&swarm, id) >= Some(Slot(10)), "node {id}");
    }

    run_to_the_end(&mut swarm);
    assert_consistent_progress(&swarm, Slot(SLOTS));
    swarm.with_node(&NodeId::dummy(NODE), |node| {
        assert_eq!(node.incarnation(), 1);
        assert!(node.discarded() > 0);
    });
}
