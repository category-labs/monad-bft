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
//! Reproducers of baseline issues that have no fix yet. Each fails on
//! purpose and is ignored; run with
//! `cargo test -p monad-pq-node --test scenarios reproducers -- --ignored`.

use std::time::Duration;

use monad_mcp_common::{Slot, Timestamp};
use monad_pq_chorus::schedule::Start;
use monad_pq_node::{PqNode, common::NodeId, router::PqRouted};
use monad_sim::Time;
use monad_sim_swarm::{Network, Swarm};

use crate::{
    harness::{SimNode, assert_consistent_progress, deadline_of_slot, node_config, run_through},
    tamper::Tampered,
};

const VALIDATORS: u64 = 8;
const SEED: u64 = 0x5EED;

// the node sends nothing at all
fn drop_wire(routed: PqRouted) -> Vec<PqRouted> {
    match routed {
        PqRouted::Transport(_) => vec![],
        routed => vec![routed],
    }
}

// No vote persistence. A restarted node is passive (no vote) in every slot
// that may have started before its boot (docs/pq-fixed-schedule.md §7; on
// the baseline runtime, the boot guard of docs/pq-cadence.md D10 did the
// same for about two windows). With f = 2 validators silent, the 5 others
// are below the strong quorum of 6 in those slots, so none of them
// finalizes. Here node 0 restarts with an empty ledger and its boot at slot
// 40's deadline, and nodes 6 and 7 are mute: slot 0 never finalizes and the
// in-order log stops there for good (R-2 in docs/pq-fixed-schedule-review.md
// for the swarm-level reproducer). Fails with "node 0 skipped Slot(0)".
#[test]
#[ignore = "no vote persistence: one restart plus f silent validators stalls the chain for good"]
fn a_restart_beside_f_silent_validators_keeps_the_chain_moving() {
    const SLOTS: u64 = 120;
    let nodes = (0..VALIDATORS)
        .map(|id| {
            let node_id = NodeId::dummy(id);
            let config = node_config(SEED, id, VALIDATORS);
            // node 0 restarts with an empty ledger, its boot at slot 40's
            // deadline: passive (no vote) in every slot started before
            let node = match id {
                0 => PqNode::starting(
                    &config,
                    Start::Restart {
                        cap: Slot(0),
                        boot: deadline_of_slot(40),
                    },
                    Timestamp::GENESIS,
                ),
                _ => PqNode::new(&config),
            }
            .expect("config builds");
            let sim_node = if id >= 6 {
                SimNode::new(
                    node_id,
                    node.map_router(|r| Tampered::from(r).tamper_post(drop_wire)),
                )
            } else {
                SimNode::new(node_id, node)
            };
            (node_id, sim_node)
        })
        .collect();
    let mut swarm = start(nodes);
    run_through(&mut swarm, SLOTS);
    let correct: Vec<NodeId> = (0..6).map(NodeId::dummy).collect();
    assert_consistent_progress(&swarm, &correct, Slot(SLOTS - 10));
}

fn start(nodes: Vec<(NodeId, SimNode)>) -> Swarm<SimNode> {
    let network = Network::reliable(Duration::from_millis(10));
    let mut swarm = Swarm::build(SEED, network, nodes);
    for id in swarm.node_ids() {
        let handle = swarm.handle(&id).expect("node just built");
        swarm
            .sim()
            .schedule(handle, Time(0), "init", |node, ctx| node.init(ctx));
    }
    swarm
}
