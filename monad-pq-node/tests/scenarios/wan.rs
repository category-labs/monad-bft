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

//! Wide-area networks: the global WAN on the parallel engine.

use std::time::Duration;

use monad_pq_api::{NodeId, TimestampDelta};
use monad_pq_harness::{
    configgen::{ConfigGen, Timing},
    sim::{SimNode, end_of, factory, geo, geo_network, run_digest, start_swarm, wan_links},
};
use monad_sim::ClockDiff;
use monad_sim_swarm::{Geo, Parallel, RegionTable, Swarm, normal_clock_offsets};

const SEED: u64 = 7;
const JITTER: Duration = Duration::from_millis(3);
const CLOCK_SIGMA: Duration = Duration::from_millis(4);
const VALIDATORS: u64 = 16;
const SLOTS: u64 = 100;

fn run(parallel: impl Fn(&Geo<NodeId>) -> Option<Parallel<NodeId>>) -> Swarm<SimNode> {
    let geo = geo(
        &RegionTable::public_internet_eu_na_heavy(),
        VALIDATORS,
        SEED,
    );
    let offsets = normal_clock_offsets(SEED, VALIDATORS as usize, CLOCK_SIGMA);
    assert!(offsets.iter().any(|offset| *offset != ClockDiff(0)));
    let delta = TimestampDelta::from_millis(200);
    let nodes = (0..VALIDATORS)
        .map(|id| {
            let config = ConfigGen::sim(VALIDATORS, SEED).timing(Timing::wan(delta));
            let config = factory(move || config.node(id));
            SimNode::new(NodeId::dummy(id), config).with_clock_offset(offsets[id as usize])
        })
        .collect();
    let network = geo_network(&geo, &wan_links(JITTER));
    let mut swarm = start_swarm(SEED, network, nodes, parallel(&geo));
    swarm.run_until_time(end_of(SLOTS));
    swarm
}

// the parallel engine gives the sequential run, with one domain per region
// and with one per validator
#[test]
fn the_global_wan_runs_the_same_on_the_parallel_engine() {
    let sequential = run_digest(&run(|_| None));
    let by_region = run_digest(&run(|geo| Some(geo.by_region())));
    let by_node = run_digest(&run(|_| Some(Parallel::default())));
    assert_eq!(sequential, by_region);
    assert_eq!(sequential, by_node);
}
