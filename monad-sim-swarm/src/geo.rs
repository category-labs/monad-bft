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

//! A geographic network in one place: nodes placed over a [`RegionTable`](crate::RegionTable)
//! by a [`Placer`], the [`Network`] over the placement (base latency, jitter,
//! a serial uplink per sender with optional priority classes, i.i.d. loss),
//! the parallel domains by region, and per-node clock offsets.
//!
//! Generic over the address and message types; a protocol supplies only the
//! wire size of a message and, for priority classes, its class.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::RangeInclusive,
    time::Duration,
};

use monad_sim::ClockDiff;
use rand::{distributions::Uniform, Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

use crate::{LatencyMatrix, Network, Parallel, Placer};

/// The per-node last mile [`Geo::place`] is usually given (as in the node
/// harnesses): uniform in 50–250 µs, added at both ends of every link.
pub fn default_last_mile() -> RangeInclusive<Duration> {
    Duration::from_micros(50)..=Duration::from_micros(250)
}

/// How the links of a [`Geo`] network behave on top of the base latencies.
#[derive(Clone, Debug, PartialEq)]
pub struct Links {
    /// Every message adds a jitter drawn uniformly from `[0, jitter_max]`.
    pub jitter_max: Duration,
    /// A serial uplink per sender at this rate (see [`Network::egress`]);
    /// `None`: unlimited.
    pub uplink_bps: Option<u64>,
    /// Strict priority classes on the uplink, as a transmit ring of this
    /// depth (see [`Network::priority`]); `None`: one queue in send order.
    /// Needs an uplink.
    pub priority_depth: Option<usize>,
    /// Each message is lost independently with this probability.
    pub loss: f64,
}

impl Default for Links {
    /// Up to 1 ms jitter, a 1 Gbit/s uplink without classes, no loss.
    fn default() -> Self {
        Self {
            jitter_max: Duration::from_millis(1),
            uplink_bps: Some(1_000_000_000),
            priority_depth: None,
            loss: 0.0,
        }
    }
}

/// Nodes placed over a [`RegionTable`](crate::RegionTable): the node-level latencies and where
/// every node sits.
#[derive(Clone, Debug)]
pub struct Geo<Addr> {
    /// The table's region names, by table index.
    regions: Vec<String>,
    /// The addresses in the order they were placed.
    addrs: Vec<Addr>,
    /// Each node's table region index.
    region: BTreeMap<Addr, usize>,
    /// Each node's region numbered densely from 0 in table order, over the
    /// regions that hold a node: the parallel domains.
    domain: BTreeMap<Addr, u32>,
    /// Per node pair in placement order, the one-way base latency (row =
    /// from), last miles included; zero to itself.
    one_way: Vec<Vec<Duration>>,
    placement: crate::Placement<Addr>,
}

impl<Addr: Ord + Clone> Geo<Addr> {
    /// Place `addrs` with `placer`, from a `ChaCha8Rng` seeded with `seed`.
    pub fn place(placer: &Placer<'_>, addrs: impl IntoIterator<Item = Addr>, seed: u64) -> Self {
        let placement = placer.place(addrs, &mut ChaCha8Rng::seed_from_u64(seed));
        let used: BTreeSet<usize> = placement.nodes().iter().map(|n| n.region).collect();
        let dense: BTreeMap<usize, u32> = used
            .into_iter()
            .enumerate()
            .map(|(index, region)| (region, u32::try_from(index).expect("few regions")))
            .collect();
        let region = placement
            .nodes()
            .iter()
            .map(|n| (n.addr.clone(), n.region))
            .collect();
        let domain = placement
            .nodes()
            .iter()
            .map(|n| (n.addr.clone(), dense[&n.region]))
            .collect();
        let addrs: Vec<Addr> = placement.nodes().iter().map(|n| n.addr.clone()).collect();
        let matrix = placement.matrix();
        let one_way = addrs
            .iter()
            .map(|from| {
                addrs
                    .iter()
                    .map(|to| {
                        if from == to {
                            Duration::ZERO
                        } else {
                            matrix.latency(from, to)
                        }
                    })
                    .collect()
            })
            .collect();
        Self {
            regions: placer.table().regions().to_vec(),
            addrs,
            region,
            domain,
            one_way,
            placement,
        }
    }

    /// The addresses in the order they were placed.
    pub fn addrs(&self) -> &[Addr] {
        &self.addrs
    }

    pub fn placement(&self) -> &crate::Placement<Addr> {
        &self.placement
    }

    /// The table index of `addr`'s region. Panics if it was not placed.
    pub fn region_of(&self, addr: &Addr) -> usize {
        self.region[addr]
    }

    /// The name of `addr`'s region.
    pub fn label(&self, addr: &Addr) -> &str {
        &self.regions[self.region_of(addr)]
    }

    /// Per node in placement order, its region's name.
    pub fn labels(&self) -> Vec<String> {
        self.addrs
            .iter()
            .map(|addr| self.label(addr).to_string())
            .collect()
    }

    /// The table's region names, by table index.
    pub fn regions(&self) -> &[String] {
        &self.regions
    }

    /// The number of nodes per table region.
    pub fn region_counts(&self) -> Vec<usize> {
        self.placement.region_counts()
    }

    /// The nodes of each table region, in placement order.
    pub fn members(&self) -> Vec<Vec<Addr>> {
        let mut members = vec![Vec::new(); self.regions.len()];
        for addr in &self.addrs {
            members[self.region_of(addr)].push(addr.clone());
        }
        members
    }

    /// Per node pair in placement order, the one-way base latency (row =
    /// from), last miles included; zero to itself.
    pub fn one_way(&self) -> &[Vec<Duration>] {
        &self.one_way
    }

    /// The largest one-way base latency between two nodes.
    pub fn max_one_way(&self) -> Duration {
        self.one_way
            .iter()
            .flatten()
            .copied()
            .max()
            .unwrap_or_default()
    }

    /// The base latencies as a [`LatencyMatrix`], for building a network
    /// variant by hand (e.g. with a time-varying delay on top).
    pub fn matrix(&self) -> LatencyMatrix<Addr> {
        self.placement.matrix()
    }

    /// One parallel domain per region that holds a node, numbered densely
    /// from 0 in table order.
    pub fn domain_of(&self, addr: &Addr) -> u32 {
        self.domain[addr]
    }

    /// The [`Network`] over the placement: the base latency of each pair
    /// plus `links.jitter_max` jitter, the uplink with its classes, and the
    /// loss. `size_of` gives a message's bytes on the wire (used only with
    /// an uplink), `class_of` its priority class, 0 the most urgent (used
    /// only with priority classes). Partitions and drops can be layered on
    /// the result.
    ///
    /// Panics if `links` asks for priority classes without an uplink.
    pub fn network<Msg>(
        &self,
        links: &Links,
        size_of: impl Fn(&Msg) -> usize + Send + Sync + 'static,
        class_of: impl Fn(&Msg) -> u8 + Send + Sync + 'static,
    ) -> Network<Addr, Msg>
    where
        Addr: Send + Sync + 'static,
    {
        let jitter = Uniform::new_inclusive(Duration::ZERO, links.jitter_max);
        let mut network = Network::with_matrix(self.matrix(), jitter);
        if let Some(bps) = links.uplink_bps {
            network = network.egress(bps, size_of);
        }
        if let Some(depth) = links.priority_depth {
            assert!(
                links.uplink_bps.is_some(),
                "priority classes need an uplink"
            );
            network = network.priority(class_of, depth);
        }
        if links.loss > 0.0 {
            network = network.loss(links.loss);
        }
        network
    }
}

impl<Addr: Ord + Clone + 'static> Geo<Addr> {
    /// The parallel engine with one domain per region that holds a node
    /// (see [`domain_of`](Geo::domain_of)): the lookahead between domains
    /// is at least the smallest cross-region latency.
    pub fn by_region(&self) -> Parallel<Addr> {
        let domain = self.domain.clone();
        Parallel::default().domains(move |addr| domain[addr])
    }
}

/// Per node, a clock offset drawn from normal(0, `sigma`), seeded, in whole
/// microseconds (so an export in ms is exact); all zero for a zero `sigma`.
/// A node whose clock reads sim time plus its offset runs that far ahead.
pub fn normal_clock_offsets(seed: u64, nodes: usize, sigma: Duration) -> Vec<ClockDiff> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed ^ 0xC10C_0FF5);
    let sigma_ms = sigma.as_secs_f64() * 1e3;
    (0..nodes)
        .map(|_| {
            if sigma.is_zero() {
                return ClockDiff(0);
            }
            // Box–Muller
            let u1: f64 = 1.0 - rng.gen::<f64>();
            let u2: f64 = rng.gen();
            let z = (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos();
            let micros = (z * sigma_ms * 1000.0).round() as i128;
            ClockDiff(micros * 1000)
        })
        .collect()
}
