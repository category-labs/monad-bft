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

//! The geographic network helper: placement, the network it builds, the
//! named weights, the mcp_test table and clock offsets.

use std::time::Duration;

use monad_sim::{
    time::{micros, millis},
    ClockDiff, Ctx, Handle, StepLabel, Time,
};
use monad_sim_swarm::{
    default_last_mile, normal_clock_offsets, weights, Geo, Links, Net, Placer, RegionTable,
    SimClient, Swarm,
};

fn eu_na_heavy() -> RegionTable {
    RegionTable::public_internet_eu_na_heavy()
}

fn geo(table: &RegionTable, n: u32, seed: u64) -> Geo<u32> {
    Geo::place(
        &Placer::new(table).last_mile(default_last_mile()),
        0..n,
        seed,
    )
}

#[test]
fn placement_is_a_function_of_the_seed() {
    let table = eu_na_heavy();
    let a = geo(&table, 32, 7);
    let b = geo(&table, 32, 7);
    assert_eq!(a.one_way(), b.one_way());
    assert_eq!(a.labels(), b.labels());
    let c = geo(&table, 32, 8);
    assert_ne!(a.labels(), c.labels(), "another seed, another assignment");
    assert_eq!(a.region_counts(), c.region_counts(), "apportioned counts");
}

// largest remainder over the eu_na_heavy weights, in table order FRA AMS
// LON NYC CHI LAX SGP TYO SYD SAO
#[test]
fn eu_na_heavy_region_counts() {
    let table = eu_na_heavy();
    let expected: [(u32, [usize; 10]); 6] = [
        (8, [2, 1, 1, 2, 1, 1, 0, 0, 0, 0]),
        (16, [3, 2, 2, 3, 2, 2, 1, 1, 0, 0]),
        (32, [6, 4, 4, 6, 4, 3, 2, 1, 1, 1]),
        (64, [13, 9, 7, 11, 7, 7, 3, 3, 2, 2]),
        (100, [20, 14, 11, 18, 11, 11, 5, 4, 3, 3]),
        (190, [38, 27, 21, 34, 21, 21, 9, 7, 6, 6]),
    ];
    for (n, counts) in expected {
        let geo = geo(&table, n, 1);
        assert_eq!(geo.region_counts(), counts, "n = {n}");
        let members = geo.members();
        assert_eq!(members.iter().map(Vec::len).collect::<Vec<_>>(), counts);
    }
    // the shares: 45 / 40 / 15 %
    let geo = geo(&table, 100, 1);
    let counts = geo.region_counts();
    let share = |range: std::ops::Range<usize>| counts[range].iter().sum::<usize>();
    assert_eq!((share(0..3), share(3..6), share(6..10)), (45, 40, 15));
    assert_eq!(
        RegionTable::public_internet().weights(),
        weights::PUBLIC_INTERNET_ILLUSTRATIVE
    );
}

#[test]
fn latencies_are_the_table_plus_both_last_miles() {
    let table = eu_na_heavy();
    let geo = geo(&table, 64, 3);
    let last_mile: Vec<Duration> = geo
        .placement()
        .nodes()
        .iter()
        .map(|n| n.last_mile)
        .collect();
    for (i, from) in geo.addrs().iter().enumerate() {
        for (j, to) in geo.addrs().iter().enumerate() {
            let got = geo.one_way()[i][j];
            if i == j {
                assert_eq!(got, Duration::ZERO);
                continue;
            }
            let base = table.one_way(geo.region_of(from), geo.region_of(to));
            assert_eq!(got, base + last_mile[i] + last_mile[j]);
            // the table is symmetric, so is the placement without asymmetry
            assert_eq!(got, geo.one_way()[j][i]);
        }
    }
    // same region: 1 ms one way plus the last miles
    let members = geo.members();
    let (a, b) = (members[0][0], members[0][1]);
    let one_way = geo.one_way()[a as usize][b as usize];
    assert!(one_way >= millis(1) + micros(100) && one_way <= millis(1) + micros(500));
    // the global tail: SGP to SAO, 187.5 ms plus the last miles
    assert!(geo.max_one_way() >= micros(187_600) && geo.max_one_way() <= micros(188_000));
}

#[test]
fn asymmetry_keeps_the_round_trip() {
    let table = RegionTable::public_internet();
    let placer = Placer::new(&table).asymmetry(0.1);
    let geo = Geo::place(&placer, 0..16u32, 5);
    let mut asymmetric = 0;
    for i in 0..16 {
        for j in i + 1..16 {
            let (there, back) = (geo.one_way()[i][j], geo.one_way()[j][i]);
            let base = table.one_way(geo.region_of(&(i as u32)), geo.region_of(&(j as u32)));
            let rtt = there + back;
            assert!(rtt.abs_diff(2 * base) <= Duration::from_nanos(2), "{i}-{j}");
            asymmetric += usize::from(there != back);
        }
    }
    assert!(asymmetric > 100, "{asymmetric} of 120 pairs asymmetric");
}

#[test]
fn same_region_latency_is_a_parameter() {
    let table = RegionTable::public_internet().with_same_region(micros(300));
    assert_eq!(table.one_way(0, 0), micros(300));
    assert_eq!(table.one_way(9, 9), micros(300));
    assert_eq!(table.one_way(0, 1), millis(7));
    assert_eq!(table.weights(), RegionTable::public_internet().weights());
}

#[test]
fn mcp_testnet_is_the_eight_hosts() {
    let table = RegionTable::mcp_testnet();
    assert_eq!(table.len(), 8);
    let geo = Geo::place(&Placer::new(&table), 0..8u32, 11);
    assert_eq!(geo.region_counts(), vec![1; 8]);
    // sgp -> vin, the largest RTT, 238 ms
    let (sgp, vin) = (table.region("sgp").unwrap(), table.region("vin").unwrap());
    assert_eq!(table.one_way(sgp, vin), millis(119));
    assert_eq!(geo.max_one_way(), millis(119));
    // measured asymmetrically: ewr -> lax 61.6, lax -> ewr 61.7
    let (ewr, lax) = (table.region("ewr").unwrap(), table.region("lax").unwrap());
    assert_eq!(table.one_way(ewr, lax), micros(30_800));
    assert_eq!(table.one_way(lax, ewr), micros(30_850));
    assert_eq!(table.one_way(ewr, ewr), millis(1));
}

#[test]
fn domains_are_dense_by_region() {
    let table = eu_na_heavy();
    let geo = geo(&table, 16, 2);
    // SYD and SAO hold no node at n = 16: eight domains, numbered 0..8
    let domains: std::collections::BTreeSet<u32> = (0..16).map(|a| geo.domain_of(&a)).collect();
    assert_eq!(domains, (0..8).collect());
    for a in 0..16u32 {
        for b in 0..16u32 {
            assert_eq!(
                geo.domain_of(&a) == geo.domain_of(&b),
                geo.region_of(&a) == geo.region_of(&b)
            );
        }
    }
}

#[test]
fn clock_offsets_are_seeded_and_normal() {
    let sigma = millis(4);
    let offsets = normal_clock_offsets(9, 2_000, sigma);
    assert_eq!(offsets, normal_clock_offsets(9, 2_000, sigma));
    assert_ne!(offsets, normal_clock_offsets(10, 2_000, sigma));
    assert!(
        offsets.iter().all(|c| c.0 % 1_000 == 0),
        "whole microseconds"
    );
    let ms: Vec<f64> = offsets.iter().map(|c| c.0 as f64 / 1e6).collect();
    let mean = ms.iter().sum::<f64>() / ms.len() as f64;
    let sd = (ms.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / ms.len() as f64).sqrt();
    assert!(mean.abs() < 0.3, "mean {mean}");
    assert!((sd - 4.0).abs() < 0.3, "sd {sd}");
    assert!(normal_clock_offsets(9, 5, Duration::ZERO)
        .iter()
        .all(|c| *c == ClockDiff(0)));
}

/// Sends `count` messages of `size` bytes to node 1 at its start; records
/// every arrival.
struct Node {
    count: usize,
    size: usize,
    arrivals: Vec<Time>,
    net: Option<Handle<Net<u32, usize>>>,
}

impl SimClient for Node {
    type Addr = u32;
    type Message = usize;
    fn wire(&mut self, _me: Handle<Self>, net: Handle<Net<u32, usize>>) {
        self.net = Some(net);
    }
    fn receive(&mut self, _from: u32, _msg: usize, ctx: &mut Ctx) {
        self.arrivals.push(ctx.now());
    }
}

fn arrivals(links: &Links) -> Vec<Time> {
    let table = RegionTable::two_clusters(millis(1), millis(40));
    let geo = Geo::place(&Placer::new(&table), [0u32, 1], 0);
    let network = geo.network(links, |size: &usize| *size, |_: &usize| 0);
    let node = |count| Node {
        count,
        size: 1_250,
        arrivals: Vec::new(),
        net: None,
    };
    let mut swarm = Swarm::build(0, network, [(0, node(4)), (1, node(0))]);
    let sender = swarm.handle(&0).unwrap();
    swarm
        .sim()
        .schedule(sender, Time(0), StepLabel::source("start"), |node, ctx| {
            let net = node.net.unwrap();
            for _ in 0..node.count {
                let size = node.size;
                ctx.schedule(
                    net,
                    ctx.now(),
                    StepLabel::source("send"),
                    move |net, ctx| net.send(ctx, 1, size),
                );
            }
        });
    swarm.run_to_completion();
    swarm.with_node(&1, |node| node.arrivals.clone())
}

#[test]
fn the_uplink_serializes_a_sender() {
    let base = |at: Time| at.0 as f64 / 1e6;
    // 1 250 bytes at 10 Mbit/s: 1 ms each, one after another
    let limited = Links {
        jitter_max: Duration::ZERO,
        uplink_bps: Some(10_000_000),
        ..Links::default()
    };
    let at: Vec<f64> = arrivals(&limited).into_iter().map(base).collect();
    let one_way = 40.0;
    assert_eq!(
        at,
        vec![one_way + 1.0, one_way + 2.0, one_way + 3.0, one_way + 4.0]
    );
    // no uplink: all at once
    let free = Links {
        uplink_bps: None,
        ..limited
    };
    let at: Vec<f64> = arrivals(&free).into_iter().map(base).collect();
    assert_eq!(at, vec![one_way; 4]);
}

#[test]
#[should_panic(expected = "priority classes need an uplink")]
fn priority_needs_an_uplink() {
    let table = RegionTable::single_region(millis(1));
    let geo = Geo::place(&Placer::new(&table), [0u32], 0);
    let links = Links {
        uplink_bps: None,
        priority_depth: Some(1),
        ..Links::default()
    };
    let _ = geo.network(&links, |_: &u8| 1, |_: &u8| 0);
}
