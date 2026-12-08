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
use monad_sim::ClockDiff;
use monad_sim_swarm::{Network, RegionTable, Swarm, normal_clock_offsets};
use rand::distributions::Uniform;

use crate::harness::{
    DELTA, SimMessage, SimNode, assert_consistent_progress, geo, geo_network, node_config,
    parallel_from_env, run_through, start_swarm, wan_links,
};

const VALIDATORS: u64 = 8;
const SLOTS: u64 = 300;
const HORIZON: Slot = Slot(SLOTS - 15);
const MIN_FAST_FRACTION: f64 = 0.95;
const SEED: u64 = 7;

const JITTER: Duration = Duration::from_millis(3);

// the 8 mcp_test hosts (RegionTable::mcp_testnet), node i on host i
fn wan(loss: f64) -> Network<NodeId, SimMessage> {
    let matrix = (0..VALIDATORS).fold(RegionTable::mcp_testnet().matrix(), |matrix, id| {
        matrix.place(NodeId::dummy(id), id as usize)
    });
    Network::with_matrix(matrix, Uniform::new(Duration::ZERO, JITTER)).loss(loss)
}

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

// 16 validators over the public-internet regions (EU/NA heavy), with a
// last mile, up to 3 ms jitter, a 1 Gbit/s uplink with the nodes' priority
// classes and clocks off by normal(0, 4 ms): Δ = 200 ms covers the longest
// one-way delay, so every slot finalizes, mostly fast
#[test]
fn sixteen_nodes_finalize_on_the_global_wan_with_skewed_clocks() {
    const N: u64 = 16;
    const SLOTS: u64 = 100;
    let table = RegionTable::public_internet_eu_na_heavy();
    let geo = geo(&table, N, SEED);
    assert!(geo.max_one_way() < Duration::from_millis(190));
    let offsets = normal_clock_offsets(SEED, N as usize, Duration::from_millis(4));
    assert!(offsets.iter().any(|offset| *offset != ClockDiff(0)));
    let ids: Vec<NodeId> = (0..N).map(NodeId::dummy).collect();
    let nodes = ids
        .iter()
        .zip(&offsets)
        .map(|(&id, &offset)| {
            let mut config = node_config(SEED, u64::from(id), N);
            config.base.cadence.delta = TimestampDelta::from_millis(200);
            config.base.proposal.propose_before_deadline = TimestampDelta::from_millis(200);
            config.base.proposal.withhold_before_deadline = TimestampDelta::from_millis(190);
            config.base.repeater.as_mut().expect("set").interval = TimestampDelta::from_millis(800);
            let node = PqNode::new(&config).expect("config builds");
            (id, SimNode::new(id, node).with_clock_offset(offset))
        })
        .collect();
    let network = geo_network(&geo, &wan_links(JITTER));
    let mut swarm = start_swarm(SEED, network, nodes, Some(geo.by_region()));
    run_through(&mut swarm, SLOTS);
    assert_consistent_progress(&swarm, &ids, Slot(SLOTS - 10));
    let (mut fast, mut total) = (0, 0);
    for id in &ids {
        swarm.with_node(id, |node| {
            total += node.finalized().len();
            fast += node
                .finalized()
                .values()
                .filter(|record| record.path == PqPath::Fast)
                .count();
        });
    }
    assert!(fast * 10 >= total * 9, "{fast} of {total} fast");
}

// A proposer whose clock runs ahead of every peer's by more than the
// latency seals its proposal before they open the slot. The schedule opens
// a slot `lead ≥ L + clock_skew` before its deadline, so their DA still
// takes the chunks and every lane of that proposer commits (with
// `lead = L` the peers dropped the chunks as for a slot not open, voted ⊥
// on the lane, and lost it)
#[test]
fn a_proposer_whose_clock_runs_ahead_keeps_its_lanes() {
    const N: u64 = 4;
    const SLOTS: u64 = 40;
    const AHEAD: u64 = 0;
    let ahead = ClockDiff(i128::from(DELTA.as_nanos()) * 4 / 5);
    let ids: Vec<NodeId> = (0..N).map(NodeId::dummy).collect();
    let nodes = ids
        .iter()
        .map(|&id| {
            let config = node_config(SEED, u64::from(id), N);
            let node = PqNode::new(&config).expect("config builds");
            let offset = if u64::from(id) == AHEAD {
                ahead
            } else {
                ClockDiff(0)
            };
            (id, SimNode::new(id, node).with_clock_offset(offset))
        })
        .collect();
    let network = Network::reliable(Duration::from_millis(1));
    let mut swarm = start_swarm(SEED, network, nodes, parallel_from_env());
    run_through(&mut swarm, SLOTS);
    assert_consistent_progress(&swarm, &ids, Slot(SLOTS - 5));

    let proposers = node_config(SEED, AHEAD, N)
        .base
        .epoch_manager()
        .expect("epoch")
        .genesis();
    let me = NodeId::dummy(AHEAD);
    let ledger = swarm.with_node(&NodeId::dummy(1), |node| node.finalized().clone());
    let (mut held, mut committed) = (0, 0);
    for (slot, record) in ledger.range(Slot(2)..Slot(SLOTS - 5)) {
        let set = proposers.proposers_at(*slot).expect("in the epoch");
        let lanes = record.pattern.as_ref().into_indexed_iter();
        for ((_, holder), (_, pid)) in set.iter().zip(lanes) {
            if holder == Some(me) {
                held += 1;
                committed += u64::from(pid.is_some());
            }
        }
    }
    assert!(held > 0, "the proposer holds no lane");
    assert_eq!(
        committed, held,
        "lanes of the proposer whose clock is ahead lost"
    );
}
