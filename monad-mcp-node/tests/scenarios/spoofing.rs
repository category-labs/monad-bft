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

//! A conductor `CapAdvance` under a forged sender. The message carries no
//! signature: the conductor trusts a cap at least `lag_threshold` above its
//! own from any validator of the slot before it, and the node takes the
//! sender from the frame (the UDP stub checks only that it names a peer).
//! `Swarm::inject` hands the message to one node past the network, as an
//! attacker who can send frames naming another validator would.

use std::{collections::BTreeSet, time::Duration};

use monad_mcp_common::{Slot, WirePriority};
use monad_mcp_node::{
    Node,
    cadence::{
        CadenceMessage,
        conductor::{CapAdvance, ConductorMessage},
    },
    common::NodeId,
    component::CadenceWireMsg,
    network::WireAppMessage,
};
use monad_sim_swarm::{Network, Swarm};

use crate::harness::{
    SLOT_INTERVAL, SimMessage, SimNode, assert_consistent_progress, deadline_of_slot, node_config,
    start_swarm, time_of,
};

const VALIDATORS: u64 = 4;
const SLOTS: u64 = 40;
const SEED: u64 = 0x5900F;
const TARGET: u64 = 3;
// the forged cap lands 50 ms before this slot's deadline
const SLOT: u64 = 5;
// CadenceConfig::default().lag_threshold
const LAG_THRESHOLD: u64 = 20;

fn cap_advance(cap: Slot) -> SimMessage {
    let message: CadenceWireMsg =
        CadenceMessage::Conductor(ConductorMessage::CapAdvance(CapAdvance { cap }));
    SimMessage {
        message: WireAppMessage::Cadence(alloy_rlp::encode(message).into()),
        priority: WirePriority::Regular,
    }
}

// 4 validators on a 10 ms network; `forge` injects before the run
fn run(forge: impl FnOnce(&mut Swarm<SimNode>)) -> Swarm<SimNode> {
    let nodes = (0..VALIDATORS)
        .map(|id| {
            let config = node_config(SEED, id, VALIDATORS);
            assert_eq!(config.cadence.lag_threshold.get(), LAG_THRESHOLD);
            let node = Node::new(&config).expect("config builds");
            (NodeId::dummy(id), SimNode::new(NodeId::dummy(id), node))
        })
        .collect();
    let network = Network::reliable(Duration::from_millis(10));
    let mut swarm = start_swarm(SEED, network, nodes, None);
    forge(&mut swarm);
    let margin = SLOT_INTERVAL.checked_mul(5).expect("in range");
    swarm.run_until_time(time_of(deadline_of_slot(SLOTS) + margin));
    swarm
}

fn forge_at_target(swarm: &mut Swarm<SimNode>, claimed_from: NodeId) {
    let at = time_of(deadline_of_slot(SLOT)) - Duration::from_millis(50);
    let cap = Slot(SLOT + LAG_THRESHOLD);
    swarm.inject(at, &NodeId::dummy(TARGET), claimed_from, cap_advance(cap));
}

fn skipped(swarm: &Swarm<SimNode>, id: u64) -> Vec<u64> {
    let finalized: BTreeSet<Slot> = swarm.with_node(&NodeId::dummy(id), |node| {
        node.finalized().keys().copied().collect()
    });
    (0..SLOTS - 10)
        .filter(|slot| !finalized.contains(&Slot(*slot)))
        .collect()
}

// the control: without a forged message every node finalizes every slot
#[test]
fn without_forgery_every_node_finalizes_every_slot() {
    let swarm = run(|_| {});
    assert_consistent_progress(&swarm, Slot(SLOTS - 10));
}

// a cap claimed from an id that is not a validator is dropped
#[test]
fn a_forged_cap_advance_from_a_non_validator_changes_nothing() {
    let swarm = run(|swarm| forge_at_target(swarm, NodeId::dummy(VALIDATORS + 7)));
    assert_consistent_progress(&swarm, Slot(SLOTS - 10));
}

// One CapAdvance claimed from validator 0, with the cap `lag_threshold`
// above validator 3's, 50 ms before slot 5's deadline. Asserts that
// validator 3 still finalizes every slot, which holds only if such a
// message is authenticated (or not trusted alone). Observed on mcp-dev:
// validator 3 jumps its cap to 25 and closes slots 5..24 without
// finalizing them ("node 3 skipped slots [5, 6, ..., 24]"); validators 0-2
// finalize every slot.
#[test]
#[ignore = "the conductor's CapAdvance is not authenticated: a forged one makes the target skip up to lag_threshold slots"]
fn a_forged_cap_advance_from_a_validator_skips_no_slot() {
    let swarm = run(|swarm| forge_at_target(swarm, NodeId::dummy(0)));
    for id in 0..VALIDATORS {
        let skipped = skipped(&swarm, id);
        assert!(skipped.is_empty(), "node {id} skipped slots {skipped:?}");
    }
}
