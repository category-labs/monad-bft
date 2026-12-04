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

//! The mcp_test timing (§8.3) over the 8 mcp_test sites' measured
//! latencies, in virtual time.

use std::time::Duration;

use monad_mcp_common::{Slot, TimestampDelta};
use monad_pq_chorus::PqPath;
use monad_pq_node::{PqNode, common::NodeId, config::PqNodeConfig};
use monad_sim_swarm::{LatencyMatrix, Network, Swarm};
use rand::distributions::Uniform;

use crate::harness::{
    SimMessage, SimNode, assert_consistent_progress, node_config, parallel_from_env, run_through,
    start_swarm,
};

const VALIDATORS: u64 = 8;
const SLOTS: u64 = 300;
const HORIZON: Slot = Slot(SLOTS - 15);
const MIN_FAST_FRACTION: f64 = 0.95;
const SEED: u64 = 7;

// p50 RTT ms between the 8 mcp_test hosts, row = from, column = to
// (monad-mcp-node/deploy/config/latency.toml, measured 2026-10-03)
const RTT_MS: [[f64; 8]; 8] = [
    [0.0, 6.71, 69.7, 162.0, 34.4, 163.0, 19.6, 88.4],
    [6.7, 0.0, 75.2, 150.0, 27.8, 153.0, 18.8, 88.1],
    [69.7, 75.2, 0.0, 61.6, 110.0, 207.0, 89.3, 6.97],
    [162.0, 150.0, 61.7, 0.0, 172.0, 176.0, 162.0, 65.6],
    [34.4, 27.8, 110.0, 172.0, 0.0, 195.0, 13.0, 114.0],
    [163.0, 153.0, 207.0, 176.0, 195.0, 0.0, 182.0, 238.0],
    [19.6, 18.8, 89.2, 162.0, 13.0, 182.0, 0.0, 116.0],
    [88.4, 88.1, 6.97, 65.5, 114.0, 238.0, 116.0, 0.0],
];
const JITTER: Duration = Duration::from_millis(3);

// one-way delay RTT / 2 plus up to JITTER, each message lost with
// probability `loss`; node i sits at site i
fn wan(loss: f64) -> Network<NodeId, SimMessage> {
    let one_way = RTT_MS
        .iter()
        .map(|row| {
            row.iter()
                .map(|&rtt| Duration::from_secs_f64(rtt / 2.0 / 1_000.0))
                .collect()
        })
        .collect();
    let matrix = (0..VALIDATORS).fold(LatencyMatrix::new(one_way), |matrix, id| {
        matrix.place(NodeId::dummy(id), id as usize)
    });
    Network::with_matrix(matrix, Uniform::new(Duration::ZERO, JITTER)).loss(loss)
}

// the mcp_test values: Δ 150, 100 ms slots, propose 150 ms ahead and
// withhold under 140, decode grace Δ/2 = 75, repeater every 500 ms
fn mcp_test_config(id: u64) -> PqNodeConfig {
    let mut config = node_config(SEED, id, VALIDATORS);
    config.base.cadence.delta = TimestampDelta::from_millis(150);
    config.base.cadence.slot_interval = TimestampDelta::from_millis(100);
    config.base.proposal.propose_before_deadline = TimestampDelta::from_millis(150);
    config.base.proposal.withhold_before_deadline = TimestampDelta::from_millis(140);
    config.base.repeater.as_mut().expect("set").interval = TimestampDelta::from_millis(500);
    config
}

fn run_wan(loss: f64, live: u64) -> (Swarm<SimNode>, Vec<NodeId>) {
    let ids: Vec<NodeId> = (0..live).map(NodeId::dummy).collect();
    let nodes = ids
        .iter()
        .map(|&id| {
            let config = mcp_test_config(u64::from(id));
            assert!(config.quantum_config().decode_grace <= TimestampDelta::from_millis(75));
            let node = PqNode::new(&config).expect("config builds");
            (id, SimNode::new(id, node))
        })
        .collect();
    let mut swarm = start_swarm(SEED, wan(loss), nodes, parallel_from_env());
    run_through(&mut swarm, SLOTS);
    (swarm, ids)
}

#[test]
fn eight_nodes_stay_on_the_fast_path_over_mcp_test_latencies() {
    let (swarm, all) = run_wan(0.0, VALIDATORS);
    assert_consistent_progress(&swarm, &all, HORIZON);
    for id in &all {
        let finalized = swarm.with_node(id, |node| node.finalized().clone());
        let fast = finalized
            .values()
            .filter(|record| record.path == PqPath::Fast)
            .count();
        let fraction = fast as f64 / finalized.len() as f64;
        assert!(
            fraction >= MIN_FAST_FRACTION,
            "{id:?} finalized only {fast} of {} slots fast",
            finalized.len()
        );
    }
}

// one site down and 2% loss: the other 7 finalize every slot, in agreement
#[test]
fn seven_of_eight_finalize_every_slot_over_lossy_mcp_test_latencies() {
    let (swarm, live) = run_wan(0.02, VALIDATORS - 1);
    assert_consistent_progress(&swarm, &live, HORIZON);
}
