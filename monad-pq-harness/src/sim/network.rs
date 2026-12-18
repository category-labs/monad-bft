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

use std::{
    collections::BTreeSet,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use monad_pq_api::{NodeId, ProposalScope, Slot};
use monad_pq_net::wire::WireMessage;
use monad_pq_node::config::Config;
use monad_sim::Time;
use monad_sim_swarm::{Geo, Link, Links, Network, Placer, RegionTable, default_last_mile};
use rapidhash::v3::rapidhash_v3;

use super::{LATENCY, SimMessage, da_scope, sim_wire_size};

pub fn reliable() -> Network<NodeId, SimMessage> {
    Network::reliable(LATENCY)
}

// the uplink class of a message: the node's own WirePriority, so its
// high-priority messages (WirePriority::High = 0) go first
pub fn priority_class(message: &SimMessage) -> u8 {
    message.priority as u8
}

pub(crate) const GBIT: u64 = 1_000_000_000;

// `validators` nodes placed over `table` by its weights, seeded, each with
// a last mile of 50 to 250 us
pub fn geo(table: &RegionTable, validators: u64, seed: u64) -> Geo<NodeId> {
    let placer = Placer::new(table).last_mile(default_last_mile());
    Geo::place(&placer, (0..validators).map(NodeId::dummy), seed)
}

// the network of `geo` for the nodes' messages: base latency by region,
// jitter, the uplink with the nodes' priority classes, loss
pub fn geo_network(geo: &Geo<NodeId>, links: &Links) -> Network<NodeId, SimMessage> {
    geo.network(links, sim_wire_size, priority_class)
}

// the links of a geographic scenario: up to `jitter_max` jitter, a 1 Gbit/s
// uplink with strict priority for the nodes' high-priority messages (a
// high-priority message waits behind at most one other), no loss
pub fn wan_links(jitter_max: Duration) -> Links {
    Links {
        jitter_max,
        uplink_bps: Some(GBIT),
        priority_depth: Some(1),
        loss: 0.0,
    }
}

// drops every message of `kind` (see `wire_kind`) from `from`. A network
// holds one drop_if predicate: a second call replaces the first
pub fn drop_kind(
    network: Network<NodeId, SimMessage>,
    from: NodeId,
    kind: &'static str,
) -> Network<NodeId, SimMessage> {
    network.drop_if(move |link, message: &SimMessage| link.from == from && message.kind == kind)
}

pub type DropRule = Box<dyn Fn(&Link<NodeId>, &SimMessage) -> bool + Send + Sync>;

// drops a message when any rule holds; the network's one drop_if slot
pub fn drop_any(
    network: Network<NodeId, SimMessage>,
    rules: Vec<DropRule>,
) -> Network<NodeId, SimMessage> {
    network.drop_if(move |link, message| rules.iter().any(|rule| rule(link, message)))
}

pub type DelayRule = Box<dyn Fn(Time, &WireMessage, NodeId) -> Option<Duration> + Send + Sync>;

pub(crate) struct Scoped<R> {
    pub nodes: BTreeSet<NodeId>,
    pub window: Option<Range<Time>>,
    pub rule: R,
    pub count: Arc<AtomicU64>,
}

pub(crate) type ScopedDrop = Scoped<DropRule>;
pub(crate) type ScopedDelay = Scoped<DelayRule>;

impl<R> Scoped<R> {
    fn within(&self, now: Time) -> bool {
        self.window
            .as_ref()
            .is_none_or(|window| window.contains(&now))
    }

    pub(super) fn tally(&self) {
        self.count.fetch_add(1, Ordering::Relaxed);
    }
}

impl ScopedDrop {
    pub(super) fn drops(&self, link: &Link<NodeId>, message: &SimMessage) -> bool {
        let scoped = self.nodes.contains(&link.from) || self.nodes.contains(&link.to);
        let fired = scoped && self.within(link.now) && (self.rule)(link, message);
        if fired {
            self.tally();
        }
        fired
    }
}

impl ScopedDelay {
    pub(super) fn holds(
        &self,
        from: NodeId,
        now: Time,
        message: &WireMessage,
        to: NodeId,
    ) -> Option<Duration> {
        let scoped = self.nodes.contains(&from) && self.within(now);
        scoped.then(|| (self.rule)(now, message, to)).flatten()
    }
}

fn proposers(config: &Config) -> impl Fn(ProposalScope) -> Option<NodeId> + Send + Sync + 'static {
    let epoch = config.node.epoch_manager().expect("epoch").genesis();
    move |scope| {
        epoch
            .proposers_at(scope.slot)
            .ok()
            .and_then(|set| set.proposer(scope.lane))
    }
}

// inverse of silent_proposers: drops only chunks relayed for other proposers' lanes
pub fn relayed_chunks(config: &Config, relays: BTreeSet<NodeId>) -> DropRule {
    let proposer = proposers(config);
    Box::new(move |link, message| {
        if !relays.contains(&link.from) || message.kind != "da-chunk" {
            return false;
        }
        let scope = da_scope(&message.message);
        scope
            .and_then(&proposer)
            .is_some_and(|author| author != link.from)
    })
}

// the signed headers and chunks of the `silent` proposers' own lanes never
// leave them: their lanes stay empty, everything else they send arrives
pub fn silent_proposers(config: &Config, silent: BTreeSet<NodeId>) -> DropRule {
    // the signer of a header is the proposer of its lane
    let proposer = proposers(config);
    Box::new(move |link, message| {
        if !silent.contains(&link.from) {
            return false;
        }
        let Some(scope) = da_scope(&message.message) else {
            return false;
        };
        proposer(scope) == Some(link.from)
    })
}

// every `every`-th slot in [from, to) where `who` holds a lane
pub fn lane_slots(config: &Config, who: NodeId, from: u64, to: u64, every: usize) -> Vec<Slot> {
    let epoch = config.node.epoch_manager().expect("epoch").genesis();
    (from..to)
        .map(Slot)
        .filter(|slot| {
            epoch
                .proposers_at(*slot)
                .is_ok_and(|set| set.lane_of(&who).is_some())
        })
        .step_by(every.max(1))
        .collect()
}

// LATENCY plus up to `jitter_max` hashed from link and send time: under constant latency the sim's
// FIFO tie-break by sender decides every race alike (an equivocator's envelope A always won)
pub fn jittered(jitter_max: Duration) -> Network<NodeId, SimMessage> {
    jittered_over(LATENCY, jitter_max)
}

pub(crate) fn jittered_over(base: Duration, jitter_max: Duration) -> Network<NodeId, SimMessage> {
    let jitter_max = u64::try_from(jitter_max.as_micros()).expect("a jitter in range");
    Network::with_link_latency(move |link, _| {
        // a hash stable across Rust releases, unlike DefaultHasher
        let key = format!("{:?} {:?} {:?}", link.from, link.to, link.now);
        base + Duration::from_micros(rapidhash_v3(key.as_bytes()) % jitter_max.max(1))
    })
    .min_latency(base)
}

// cuts `node` off from everyone during `window`
pub fn isolate(
    network: Network<NodeId, SimMessage>,
    node: NodeId,
    others: impl IntoIterator<Item = NodeId>,
    window: Range<Time>,
) -> Network<NodeId, SimMessage> {
    let others: Vec<NodeId> = others.into_iter().filter(|other| *other != node).collect();
    network.partition(window, [vec![node], others])
}
