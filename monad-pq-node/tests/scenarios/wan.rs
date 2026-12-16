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

//! Wide-area networks: latency by geography, jitter, a serial uplink with
//! the nodes' priority classes, and clocks that are off.

use std::time::Duration;

use monad_pq_api::{CommitPath, NodeId, Slot, TimestampDelta};
use monad_sim::ClockDiff;
use monad_sim_swarm::{Geo, Links, Parallel, RegionTable, Swarm, normal_clock_offsets};

use crate::harness::{
    SimMessage, SimNode, assert_blocks_agree, assert_commits_agree, assert_no_equivocation,
    at_deadline, end_of, factory, geo, geo_network, ml_dsa_44_surcharge, priority_class,
    run_digest, sim_wire_size, start_swarm, summarize, wan_config, wan_links,
};

const SEED: u64 = 7;
const JITTER: Duration = Duration::from_millis(3);
const CLOCK_SIGMA: Duration = Duration::from_millis(4);

struct Wan {
    table: RegionTable,
    validators: u64,
    // the validators that run; the others never start
    live: u64,
    delta: TimestampDelta,
    slots: u64,
    loss: f64,
}

impl Wan {
    fn geo(&self) -> Geo<NodeId> {
        geo(&self.table, self.validators, SEED)
    }

    fn run(&self, parallel: impl Fn(&Geo<NodeId>) -> Option<Parallel<NodeId>>) -> Swarm<SimNode> {
        let geo = self.geo();
        let offsets = normal_clock_offsets(SEED, self.validators as usize, CLOCK_SIGMA);
        assert!(offsets.iter().any(|offset| *offset != ClockDiff(0)));
        let (validators, delta) = (self.validators, self.delta);
        let nodes = (0..self.live)
            .map(|id| {
                let config = factory(move || wan_config(SEED, id, validators, delta));
                SimNode::new(NodeId::dummy(id), config).with_clock_offset(offsets[id as usize])
            })
            .collect();
        let links = Links {
            loss: self.loss,
            ..wan_links(JITTER)
        };
        let network = geo_network(&geo, &links);
        let mut swarm = start_swarm(SEED, network, nodes, parallel(&geo));
        swarm.run_until_time(end_of(self.slots));
        swarm
    }
}

// the share of the slots below `horizon` that committed fast, over all nodes
fn fast_share(swarm: &Swarm<SimNode>, horizon: Slot) -> f64 {
    let (mut fast, mut total) = (0, 0);
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for (_, (_, path)) in node.commits().range(..horizon) {
                total += 1;
                fast += usize::from(*path == CommitPath::Fast);
            }
        });
    }
    fast as f64 / total as f64
}

fn assert_safe_and_live(name: &str, swarm: &Swarm<SimNode>, horizon: Slot) -> String {
    let summary = summarize(name, swarm);
    assert_blocks_agree(swarm, horizon);
    assert_commits_agree(swarm);
    assert_no_equivocation(swarm);
    summary
}

// the 8 measured hosts of the test deployment, one validator per host, at
// its delta of 150 ms
fn testnet(live: u64, loss: f64) -> Wan {
    Wan {
        table: RegionTable::mcp_testnet(),
        validators: 8,
        live,
        delta: TimestampDelta::from_millis(150),
        slots: 200,
        loss,
    }
}

#[test]
fn eight_nodes_stay_on_the_fast_path_over_the_testnet_latencies() {
    let wan = testnet(8, 0.0);
    let swarm = wan.run(|_| None);
    let horizon = Slot(wan.slots - 15);
    let summary = assert_safe_and_live("wan testnet", &swarm, horizon);
    let fast = fast_share(&swarm, horizon);
    assert!(fast >= 0.95, "fast share {fast}\n{summary}");
}

// one host down and 2% loss: the other 7 commit every slot, in agreement
#[test]
fn seven_of_eight_commit_every_slot_over_lossy_testnet_latencies() {
    let wan = testnet(7, 0.02);
    let swarm = wan.run(|_| None);
    assert_safe_and_live("wan testnet lossy", &swarm, Slot(wan.slots - 15));
}

// 16 validators over the public-internet regions (Europe and North America
// heavy): a delta of 200 ms covers the longest one-way delay, so every slot
// commits, mostly fast
fn global() -> Wan {
    Wan {
        table: RegionTable::public_internet_eu_na_heavy(),
        validators: 16,
        live: 16,
        delta: TimestampDelta::from_millis(200),
        slots: 100,
        loss: 0.0,
    }
}

#[test]
fn sixteen_nodes_commit_on_the_global_wan_with_skewed_clocks() {
    let wan = global();
    assert!(wan.geo().max_one_way() < Duration::from_millis(190));
    let swarm = wan.run(|_| None);
    let horizon = Slot(wan.slots - 10);
    let summary = assert_safe_and_live("wan global", &swarm, horizon);
    let fast = fast_share(&swarm, horizon);
    assert!(fast >= 0.9, "fast share {fast}\n{summary}");
}

// the parallel engine gives the sequential run, with one domain per region
// and with one per validator
#[test]
fn the_global_wan_runs_the_same_on_the_parallel_engine() {
    let wan = global();
    let sequential = run_digest(&wan.run(|_| None));
    let by_region = run_digest(&wan.run(|geo| Some(geo.by_region())));
    let by_node = run_digest(&wan.run(|_| Some(Parallel::default())));
    assert_eq!(sequential, by_region);
    assert_eq!(sequential, by_node);
}

// A stall on an uplink that is narrow for post-quantum-sized votes: 4
// validators on the global WAN, every Vote and PathVote charged an ML-DSA-44
// signature, split in halves (no quorum on either side) for `STALL` slots.
// In steady state these validators send 4 Mbit/s each.
const STALL_FROM: u64 = 50;
const STALL: u64 = 300;
const AFTER: u64 = 300;

fn stall_with_large_votes(uplink_bps: u64, seed: u64) -> Swarm<SimNode> {
    let (validators, delta) = (4, TimestampDelta::from_millis(200));
    let geo = geo(
        &RegionTable::public_internet_eu_na_heavy(),
        validators,
        seed,
    );
    let links = Links {
        uplink_bps: Some(uplink_bps),
        ..wan_links(JITTER)
    };
    let size = |message: &SimMessage| sim_wire_size(message) + ml_dsa_44_surcharge(message.kind);
    let window = at_deadline(STALL_FROM)..at_deadline(STALL_FROM + STALL);
    let halves = [[0, 1], [2, 3]].map(|half| half.map(NodeId::dummy));
    let network = geo
        .network(&links, size, priority_class)
        .partition(window, halves);
    let nodes = (0..validators)
        .map(|id| {
            let config = factory(move || wan_config(seed, id, validators, delta));
            SimNode::new(NodeId::dummy(id), config)
        })
        .collect();
    let mut swarm = start_swarm(seed, network, nodes, None);
    swarm.run_until_time(end_of(STALL_FROM + STALL + AFTER));
    swarm
}

// 30 s after the heal every validator has emitted every slot but the last
// second's, and within 2 s of the heal every validator opens a slot on time
// that finalizes on the fast path: it is back on the slot clock
fn assert_recovered(name: &str, swarm: &Swarm<SimNode>) {
    let summary = summarize(name, swarm);
    println!("{summary}");
    assert_commits_agree(swarm);
    assert_no_equivocation(swarm);
    assert_blocks_agree(swarm, Slot(STALL_FROM + STALL + AFTER - 10));
    let heal = STALL_FROM + STALL;
    let back = (heal..heal + AFTER).map(Slot).find(|slot| {
        swarm.node_ids().iter().all(|id| {
            swarm.with_node(id, |node| {
                let on_time = node.slot_log().opened_on_time.contains(slot);
                let fast = node.commits().get(slot).map(|(_, path)| *path);
                on_time && fast == Some(CommitPath::Fast)
            })
        })
    });
    let back = back.unwrap_or_else(|| panic!("{name}: never back on the clock\n{summary}"));
    assert!(back.0 < heal + 20, "{name}: back at {back:?}\n{summary}");
}

// with 40 Mbit/s the backlog of the stall clears and the validators are back
// on the slot clock
#[test]
fn a_long_stall_with_large_votes_recovers_on_a_wide_uplink() {
    let swarm = stall_with_large_votes(40_000_000, SEED);
    assert_recovered("stall, large votes, 40 Mbit/s", &swarm);
}

// with 16 Mbit/s, four times the steady load, as well, over several seeds
// (F-repeat-overload). In the stall each validator has at most B slots
// open; every later one it declines, and its all-⊥ votes of those go out in
// one range per kind, which the repeater replaces as it grows rather than
// adding a message per slot. So the repeats of a stall do not grow with its
// length, and after the heal the ranges finalize the declined backlog at
// once instead of a full set of open slots repeating its votes over the
// uplink.
#[test]
fn a_long_stall_with_large_votes_recovers_on_a_narrow_uplink() {
    for seed in [SEED, 8, 9, 10, 11] {
        let swarm = stall_with_large_votes(16_000_000, seed);
        assert_recovered(
            &format!("stall, large votes, 16 Mbit/s, seed {seed}"),
            &swarm,
        );
    }
}
