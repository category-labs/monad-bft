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

use monad_pq_harness::{
    prelude::*,
    sim::{geo, geo_network, ml_dsa_44_surcharge, priority_class, wan_links},
};
use monad_sim::ClockDiff;
use monad_sim_swarm::{Geo, Links, RegionTable, normal_clock_offsets};

const SEED: u64 = 7;
const JITTER: Duration = Duration::from_millis(3);
const CLOCK_SIGMA: Duration = Duration::from_millis(4);

#[derive(Clone, Copy)]
struct Wan {
    table: fn() -> RegionTable,
    validators: u64,
    // the validators that run; the others never start
    live: u64,
    delta_ms: u64,
    slots: u64,
    loss: f64,
}

impl Wan {
    fn geo(&self) -> Geo<NodeId> {
        geo(&(self.table)(), self.validators, SEED)
    }

    fn scenario(&self) -> Scenario {
        let wan = *self;
        let Wan {
            validators,
            live,
            delta_ms,
            slots,
            loss,
            ..
        } = wan;
        let offsets = normal_clock_offsets(SEED, validators as usize, CLOCK_SIGMA);
        assert!(offsets.iter().any(|offset| *offset != ClockDiff(0)));
        let scenario = Scenario::new(Question::Protocol, validators)
            .seed(SEED)
            .slots(slots)
            .scheme(Scheme::D33LeanSig)
            .timing(TimingPreset::Wan { delta_ms })
            .sim_network(move |_| {
                let links = Links {
                    loss,
                    ..wan_links(JITTER)
                };
                geo_network(&wan.geo(), &links)
            });
        let scenario = offsets
            .into_iter()
            .zip(0..validators)
            .filter(|(offset, _)| *offset != ClockDiff(0))
            .fold(scenario, |scenario, (offset, id)| {
                scenario.clock_offset(id, offset.into())
            });
        (live..validators).fold(scenario, |scenario, id| {
            scenario.sim_node(id, |spec| spec.validator().start_down())
        })
    }
}

// the share of the slots below `horizon` that committed fast, over all nodes
fn fast_share(swarm: &Swarm<SimNode>, horizon: Slot) -> f64 {
    let (mut fast, mut total) = (0, 0);
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for (_, (_, path, _)) in node.commits().range(..horizon) {
                total += 1;
                fast += usize::from(*path == CommitPath::Fast);
            }
        });
    }
    fast as f64 / total as f64
}

fn assert_live(swarm: &Swarm<SimNode>, live: u64, horizon: Slot) {
    assert_blocks_agree_from(swarm, horizon, |id| {
        if u64::from(id) < live {
            Slot::FIRST
        } else {
            horizon
        }
    });
}

// the 8 measured hosts of the test deployment, one validator per host, at
// its delta of 150 ms
fn testnet(live: u64, loss: f64) -> Wan {
    Wan {
        table: RegionTable::mcp_testnet,
        validators: 8,
        live,
        delta_ms: 150,
        slots: 200,
        loss,
    }
}

// 16 validators over the public-internet regions (Europe and North America
// heavy): a delta of 200 ms covers the longest one-way delay, so every slot
// commits, mostly fast
fn global() -> Wan {
    Wan {
        table: RegionTable::public_internet_eu_na_heavy,
        validators: 16,
        live: 16,
        delta_ms: 200,
        slots: 100,
        loss: 0.0,
    }
}

// A stall on an uplink that is narrow for post-quantum-sized votes: 4
// validators on the global WAN, every Vote and PathVote charged an ML-DSA-44
// signature, split in halves (no quorum on either side) for `STALL` slots.
// In steady state these validators send 4 Mbit/s each.
const STALL_FROM: u64 = 50;
const STALL: u64 = 300;
const AFTER: u64 = 300;

// 30 s after the heal every validator has emitted every slot but the last
// second's
fn stall_with_large_votes(name: &'static str, uplink_bps: u64) -> Scenario {
    let validators = 4;
    Scenario::new(Question::Protocol, validators)
        .seed(SEED)
        .slots(STALL_FROM + STALL + AFTER)
        .scheme(Scheme::D33LeanSig)
        .timing(TimingPreset::Wan { delta_ms: 200 })
        .sim_network(move |_| {
            let geo = geo(
                &RegionTable::public_internet_eu_na_heavy(),
                validators,
                SEED,
            );
            let links = Links {
                uplink_bps: Some(uplink_bps),
                ..wan_links(JITTER)
            };
            let size =
                |message: &SimMessage| sim_wire_size(message) + ml_dsa_44_surcharge(message.kind);
            let window = at_deadline(STALL_FROM)..at_deadline(STALL_FROM + STALL);
            let halves = [[0, 1], [2, 3]].map(|half| half.map(NodeId::dummy));
            geo.network(&links, size, priority_class)
                .partition(window, halves)
        })
        .sim_check(move |swarm, _| {
            println!("{}", summarize(name, swarm));
            assert_blocks_agree(swarm, Slot(STALL_FROM + STALL + AFTER - 10));
        })
}

scenario! {
    fn eight_nodes_stay_on_the_fast_path_over_the_testnet_latencies() {
        let wan = testnet(8, 0.0);
        let horizon = Slot(wan.slots - 15);
        wan.scenario().sim_check(move |swarm, _| {
            let summary = summarize("wan testnet", swarm);
            assert_live(swarm, 8, horizon);
            let fast = fast_share(swarm, horizon);
            assert!(fast >= 0.95, "fast share {fast}\n{summary}");
        })
    }

    // one host down and 2% loss: the other 7 commit every slot, in agreement
    fn seven_of_eight_commit_every_slot_over_lossy_testnet_latencies() {
        let wan = testnet(7, 0.02);
        let horizon = Slot(wan.slots - 15);
        wan.scenario().sim_check(move |swarm, _| {
            summarize("wan testnet lossy", swarm);
            assert_live(swarm, 7, horizon);
        })
    }

    fn sixteen_nodes_commit_on_the_global_wan_with_skewed_clocks() {
        let wan = global();
        assert!(wan.geo().max_one_way() < Duration::from_millis(190));
        let horizon = Slot(wan.slots - 10);
        wan.scenario().sim_check(move |swarm, _| {
            let summary = summarize("wan global", swarm);
            assert_live(swarm, 16, horizon);
            let fast = fast_share(swarm, horizon);
            assert!(fast >= 0.9, "fast share {fast}\n{summary}");
        })
    }

    // with 40 Mbit/s the backlog of the stall clears and the validators are back
    // on the slot clock
    fn a_long_stall_with_large_votes_recovers_on_a_wide_uplink() {
        stall_with_large_votes("stall, large votes, 40 Mbit/s", 40_000_000)
    }

    // with 16 Mbit/s, four times the steady load, they never are: after the heal
    // the window of open slots is full, the repeats of its votes alone are more
    // than the uplink carries, and the queues grow, so no slot closes in time
    // and the window stays full
    #[ignore = "F-repeat-overload: after a long stall the repeats of a full window of open slots exceed a narrow uplink, and the validators never return to the slot clock"]
    fn a_long_stall_with_large_votes_recovers_on_a_narrow_uplink() {
        stall_with_large_votes("stall, large votes, 16 Mbit/s", 16_000_000)
    }
}
