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
//! A Byzantine validator's `CapAdvance`. The conductor trusts one unsigned
//! peer cap at least `lag_threshold` ahead (pq-cadence.md D13): it closes every slot
//! below it unfinalized and opens the windows at that cap, whose deadlines
//! may lie far in the future. The router now forwards a peer cap only once
//! f + 1 validators announced it and only if some slot below it can have
//! completed by now.

use std::time::Duration;

use monad_mcp_common::{Slot, Timestamp};
use monad_pq_node::{
    PqNode,
    cadence::{
        CadenceMessage,
        conductor::{CapAdvance, ConductorMessage},
    },
    common::NodeId,
    component::PqCadenceOutput,
    router::{PqEffect, PqRouted, PqRouter as _},
};
use monad_sim_swarm::Network;

use crate::{
    harness::{
        SimNode, assert_consistent_progress, node_config, parallel_from_env, run_through,
        start_swarm,
    },
    tamper::Tampered,
};

const VALIDATORS: u64 = 8;
const BYZANTINE: u64 = 7;
const SLOTS: u64 = 120;
const SEED: u64 = 0xC0FFEE;

// every cap announcement of the Byzantine validator claims `ahead` more slots
fn inflate_caps(
    ahead: u64,
) -> impl FnMut(&mut monad_pq_node::router::PqNodeRouter, Timestamp, &PqEffect) -> Option<Vec<PqRouted>>
+ Send
+ 'static {
    move |router, now, effect| {
        let PqEffect::Cadence(PqCadenceOutput::Outbound(outbound)) = effect else {
            return None;
        };
        let CadenceMessage::Conductor(ConductorMessage::CapAdvance(CapAdvance { cap })) =
            outbound.message
        else {
            return None;
        };
        let mut forged = outbound.clone();
        forged.message = CadenceMessage::Conductor(ConductorMessage::CapAdvance(CapAdvance {
            cap: Slot(cap.0 + ahead),
        }));
        let mut routed = Vec::new();
        router.route(
            now,
            PqEffect::Cadence(PqCadenceOutput::Outbound(forged)),
            &mut routed,
        );
        Some(routed)
    }
}

fn run(ahead: u64) {
    let network = Network::reliable(Duration::from_millis(10));
    let nodes = (0..VALIDATORS)
        .map(|id| {
            let node_id = NodeId::dummy(id);
            let node = PqNode::new(&node_config(SEED, id, VALIDATORS)).expect("config builds");
            let sim_node = if id == BYZANTINE {
                let node = node.map_router(|r| Tampered::from(r).tamper(inflate_caps(ahead)));
                SimNode::new(node_id, node)
            } else {
                SimNode::new(node_id, node)
            };
            (node_id, sim_node)
        })
        .collect();
    let mut swarm = start_swarm(SEED, network, nodes, parallel_from_env());
    run_through(&mut swarm, SLOTS);

    let correct: Vec<NodeId> = (0..BYZANTINE).map(NodeId::dummy).collect();
    // without the guard every correct node jumps on the first inflated
    // cap, skips the slots below it and waits for the deadlines past it
    assert_consistent_progress(&swarm, &correct, Slot(SLOTS - 10));
}

#[test]
fn one_byzantine_cap_advance_skips_no_slot() {
    run(30);
}

#[test]
fn one_byzantine_cap_advance_far_ahead_stalls_no_one() {
    // 10^6 slots: a day at τ = 100 ms
    run(1_000_000);
}
