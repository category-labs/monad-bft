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

//! Runs across window boundaries, each window agreed on by one MVBA: short
//! windows that fit the timing budget at the default delta of 150 ms.

use std::{num::NonZeroU64, time::Duration};

use monad_mcp_common::Slot;
use monad_mcp_node::{Node, common::NodeId};
use monad_sim_swarm::{Network, Parallel};

use crate::harness::{
    SLOT_INTERVAL, SimNode, assert_progress, deadline_of_slot, node_config, run_digest,
    start_swarm, time_of,
};

const VALIDATORS: u64 = 8;
const SLOTS_PER_WINDOW: u64 = 25;
const SYNC_BOUNDARY_SLOTS: u64 = 11;
const SEED: u64 = 0x51DE;

// every validator but `down` runs; the run's digest once `slots` slots are
// due, past which every slot below `horizon` must have finalized everywhere
fn run(down: u64, loss: f64, slots: u64, horizon: Slot, parallel: Option<Parallel<NodeId>>) -> u64 {
    let network = Network::reliable(Duration::from_millis(10)).loss(loss);
    let mut nodes = Vec::new();
    for id in (0..VALIDATORS).filter(|id| *id != down) {
        let node_id = NodeId::dummy(id);
        let mut config = node_config(SEED, id, VALIDATORS);
        config.cadence.slots_per_window = NonZeroU64::new(SLOTS_PER_WINDOW).expect("nonzero");
        config.cadence.sync_boundary_slots = NonZeroU64::new(SYNC_BOUNDARY_SLOTS).expect("nonzero");
        config.proposal.max_payload_bytes = Some(16 << 10);
        let node = Node::new(&config).expect("config builds");
        nodes.push((node_id, SimNode::new(node_id, node)));
    }

    let mut swarm = start_swarm(SEED, network, nodes, parallel);
    let margin = SLOT_INTERVAL.checked_mul(5).expect("in range");
    swarm.run_until_time(time_of(deadline_of_slot(slots) + margin));
    assert_progress(&swarm, horizon);
    run_digest(&swarm)
}

// 5% loss, one validator down: three window boundaries, the same run twice
// and on 1, 2 and 4 threads
#[test]
fn a_run_across_window_boundaries_repeats_on_either_engine() {
    let slots = 3 * SLOTS_PER_WINDOW + 5;
    let horizon = Slot(2 * SLOTS_PER_WINDOW + 1);
    let sequential = run(VALIDATORS - 1, 0.05, slots, horizon, None);
    assert_eq!(run(VALIDATORS - 1, 0.05, slots, horizon, None), sequential);
    for threads in [1, 2, 4] {
        let parallel = Parallel::default().threads(threads);
        let digest = run(VALIDATORS - 1, 0.05, slots, horizon, Some(parallel));
        assert_eq!(digest, sequential, "{threads} threads");
    }
}

// the window MVBA's leader is (window + view) % n: with validator 2 down,
// window 1 decides in view 2, and window 2 still opens and finalizes
#[test]
fn a_window_whose_first_leader_is_down_decides_and_the_chain_keeps_finalizing() {
    let slots = 3 * SLOTS_PER_WINDOW;
    let horizon = Slot(3 * SLOTS_PER_WINDOW - 1);
    let sequential = run(2, 0.0, slots, horizon, None);
    let parallel = Parallel::default().threads(2);
    assert_eq!(run(2, 0.0, slots, horizon, Some(parallel)), sequential);
}
