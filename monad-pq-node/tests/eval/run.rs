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

//! A scenario: the network, the faults and the timing of one run, and how
//! it is built on the scenario harness and run.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use monad_mcp_cadence::spec::ProposalHeader as _;
use monad_mcp_common::{Slot, Timestamp, TimestampDelta};
use monad_mcp_node::{config::SourceKind, network::WireAppMessage};
use monad_pq_chorus::sig::meter;
use monad_pq_node::{
    PqNode,
    common::NodeId,
    config::{PqNodeConfig, SignatureKind},
    da,
    router::{PqEffect, PqNodeRouter, PqRouted},
};
use monad_sim::ClockDiff;
use monad_sim_swarm::{Geo, Links, Network, Parallel, RegionTable, Swarm, normal_clock_offsets};

use crate::{
    adapter::{self, Life},
    byzantine::{self, Equivocated},
    harness::{
        self, GENESIS_DEADLINE, SimMessage, SimNode, node_config, node_seed, start_swarm, time_of,
        timestamp_of,
    },
    metrics::{self, Record},
    params::{Cutoff, NetworkKind, PARALLEL_FROM_N, Params, Split, Weights},
    tamper::Tampered,
};

// the network of a run (README.md, "Network"); a scenario's loss,
// partitions and drops come on top
#[derive(Clone, Debug)]
pub struct NetModel {
    pub kind: NetworkKind,
    pub weights: Weights,
    pub jitter_ms: f64,
    // 0: unlimited
    pub uplink_mbps: u64,
    pub skew_ms: f64,
    pub lan_ms: u64,
}

impl NetModel {
    fn from_params(params: &Params) -> Self {
        Self {
            kind: params.network,
            weights: params.weights,
            jitter_ms: params.jitter_ms,
            uplink_mbps: params.uplink_mbps,
            skew_ms: params.skew_ms,
            lan_ms: params.lan_ms,
        }
    }

    // the region table validators are placed on; none for the lan
    pub fn table(&self) -> Option<RegionTable> {
        match self.kind {
            NetworkKind::Global => Some(match self.weights {
                Weights::EuNaHeavy => RegionTable::public_internet_eu_na_heavy(),
                Weights::Illustrative => RegionTable::public_internet(),
            }),
            NetworkKind::McpTestnet => Some(RegionTable::mcp_testnet()),
            NetworkKind::Lan => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Scenario {
    // e.g. "S4-stall"; `variant` tells runs of one family apart
    pub family: &'static str,
    pub variant: String,
    pub n: u64,
    pub seed: u64,
    // slots [0, slots) are measured
    pub slots: u64,
    pub sig: SignatureKind,
    pub delta_ms: u64,
    pub tau_ms: u64,
    // how far ahead of its deadline a proposer seals
    pub lead_ms: u64,
    pub repeater_ms: u64,
    // [repeater] certificate_retention, if set (EVAL_CERT_RETENTION)
    pub cert_retention: Option<u64>,
    pub net: NetModel,
    // how stall / cut-off groups are chosen
    pub split: Split,
    // MCP_SIM_THREADS (see Params::threads)
    pub threads: Option<usize>,
    pub loss: f64,
    // while the window lasts, links between the groups are cut
    pub partitions: Vec<(Range<Timestamp>, Vec<Vec<u64>>)>,
    // GST: when the last fault ended, for the recovery metrics
    pub heal_at: Option<Timestamp>,
    // send nothing at all
    pub mute: Vec<u64>,
    // send no DA chunks: their lanes are empty
    pub silent_proposers: Vec<u64>,
    // a byzantine proposer that sends only to the listed nodes (itself
    // included); its proposals reach no one else, by any route, until
    // D + 4Δ, after which honest holders serve them
    pub selective: Vec<(u64, Vec<u64>)>,
    // equivocator, every k-th of its lane slots from `from`; r2 goes to
    // the listed nodes
    pub equivocator: Option<(u64, u64, usize, Vec<u64>)>,
    // crash at the first time, boot fresh (under the boot guard) at the second
    pub restarts: Vec<(u64, Timestamp, Timestamp)>,
    // down from genesis until a first boot at the time
    pub late: Vec<(u64, Timestamp)>,
    pub on_time_ms: u64,
    // the `warmup` / `measured` checkpoints (EVAL_WARMUP_SLOTS)
    pub warmup: Option<u64>,
    // the catch-up probe after a heal (EVAL_CATCHUP_STEP_MS)
    pub catchup_step_ms: Option<u64>,
    // a `catch-up-step` checkpoint at every step before the headers are in
    // (EVAL_CATCHUP_TRACE=1)
    pub catchup_trace: bool,
    // extra virtual time after the last measured deadline
    pub tail_ms: u64,
    // the size of every proposal (EVAL_PAYLOAD_BYTES)
    pub payload_bytes: Option<usize>,
    // the keys of every operator, largest operator first; one key each
    // without EVAL_OPERATORS
    pub operators: Vec<Vec<u64>>,
    // the uplink of the operators above `operator_base_keys` keys
    pub operator_uplink_mbps: u64,
    pub operator_base_keys: u64,
    // which validators S5 cuts off (EVAL_CUTOFF)
    pub cutoff: Cutoff,
    // `sample` checkpoints (EVAL_SAMPLE_MS)
    pub sample_ms: Option<u64>,
}

// the keys grouped into operators of these sizes: the keys in a seeded
// order (the proposer schedule's first rotations hold the low indices, so
// an operator must not hold a run of them), cut into consecutive groups
fn operator_keys(sizes: &[u64], n: u64, seed: u64) -> Vec<Vec<u64>> {
    if sizes.iter().all(|&keys| keys == 1) {
        return (0..n).map(|id| vec![id]).collect();
    }
    let mut ids: Vec<u64> = (0..n).collect();
    ids.sort_by_key(|&id| (node_seed(seed ^ 0x0be7_a705, id), id));
    let mut ids = ids.into_iter();
    sizes
        .iter()
        .map(|&keys| {
            let mut group: Vec<u64> = ids.by_ref().take(keys as usize).collect();
            group.sort_unstable();
            group
        })
        .collect()
}

impl Scenario {
    pub fn new(
        family: &'static str,
        variant: impl Into<String>,
        params: &Params,
        seed: u64,
    ) -> Self {
        Self {
            family,
            variant: variant.into(),
            n: params.n,
            seed,
            slots: params.slots,
            sig: params.sig,
            delta_ms: params.delta_ms,
            tau_ms: params.tau_ms,
            lead_ms: params.seal_lead_ms.unwrap_or(params.delta_ms),
            repeater_ms: params.repeater_ms.unwrap_or(match params.network {
                // the deployment's value
                NetworkKind::McpTestnet => 500,
                _ => 4 * params.delta_ms,
            }),
            cert_retention: params.cert_retention,
            net: NetModel::from_params(params),
            split: params.split,
            threads: params.threads,
            loss: 0.0,
            partitions: Vec::new(),
            heal_at: None,
            mute: Vec::new(),
            silent_proposers: Vec::new(),
            selective: Vec::new(),
            equivocator: None,
            restarts: Vec::new(),
            late: Vec::new(),
            on_time_ms: params.on_time_ms.unwrap_or(4 * params.delta_ms),
            warmup: params.warmup_slots,
            catchup_step_ms: params.catchup_step_ms,
            catchup_trace: params.catchup_trace,
            tail_ms: 2_000,
            payload_bytes: params.payload_bytes,
            operators: operator_keys(&params.operators.sizes(params.n), params.n, seed),
            operator_uplink_mbps: params.operator_uplink_mbps,
            operator_base_keys: params.operator_base_keys,
            cutoff: params.cutoff.clone(),
            sample_ms: params.sample_ms,
        }
    }

    pub fn f(&self) -> u64 {
        (self.n - 1) / 3
    }

    pub fn deadline(&self, slot: u64) -> Timestamp {
        GENESIS_DEADLINE
            .checked_add_deltas(TimestampDelta::from_millis(self.tau_ms), slot)
            .expect("in range")
    }

    // the first slot whose deadline is at or after `at`
    pub fn slot_at(&self, at: Timestamp) -> u64 {
        let since = at.as_nanos().saturating_sub(GENESIS_DEADLINE.as_nanos());
        let tau = u128::from(self.tau_ms) * 1_000_000;
        since.div_ceil(tau) as u64
    }

    // byzantine or mute: left out of the correct set the metrics speak of
    pub fn faulty(&self) -> BTreeSet<u64> {
        let mut faulty: BTreeSet<u64> = self.mute.iter().copied().collect();
        faulty.extend(self.selective.iter().map(|(id, _)| *id));
        faulty.extend(self.equivocator.iter().map(|(id, ..)| *id));
        faulty
    }

    pub fn name(&self) -> String {
        if self.variant.is_empty() {
            self.family.to_string()
        } else {
            format!("{}/{}", self.family, self.variant)
        }
    }

    pub fn config(&self, id: u64, seed: u64) -> PqNodeConfig {
        let mut config = node_config(seed, id, self.n);
        let base = &mut config.base;
        base.cadence.delta = TimestampDelta::from_millis(self.delta_ms);
        base.cadence.slot_interval = TimestampDelta::from_millis(self.tau_ms);
        base.proposal.propose_before_deadline = TimestampDelta::from_millis(self.lead_ms);
        base.proposal.withhold_before_deadline =
            TimestampDelta::from_millis(self.lead_ms.saturating_sub(10));
        let repeater = base.repeater.as_mut().expect("set");
        repeater.interval = TimestampDelta::from_millis(self.repeater_ms);
        if let Some(retention) = self.cert_retention {
            repeater.certificate_retention = retention;
        }
        config.quantum.signature = self.sig;
        if let Some(bytes) = self.payload_bytes {
            config.base.proposal.source = SourceKind::Fixed;
            config.base.proposal.max_payload_bytes = Some(bytes);
        }
        adapter::tune(&mut config);
        config
    }

    // the validators placed over the network's regions, seeded by the
    // run's seed; none for the lan
    pub fn geo(&self) -> Option<Geo<NodeId>> {
        let table = self.net.table()?;
        Some(harness::geo(&table, self.n, self.seed))
    }

    // per validator, its clock offset: normal(0, skew), seeded
    pub fn clock_offsets(&self) -> Vec<ClockDiff> {
        let sigma = Duration::from_secs_f64(self.net.skew_ms / 1e3);
        normal_clock_offsets(self.seed, self.n as usize, sigma)
    }

    // whether some operator holds more than one key
    pub fn has_operators(&self) -> bool {
        self.operators.iter().any(|keys| keys.len() > 1)
    }

    // an operator's uplink in Mbit/s (0: unlimited): the validators' uplink
    // up to `operator_base_keys` keys, the operators' uplink above
    pub fn operator_uplink_mbps(&self, keys: usize) -> u64 {
        if self.net.uplink_mbps == 0 || keys as u64 <= self.operator_base_keys {
            self.net.uplink_mbps
        } else {
            self.operator_uplink_mbps
        }
    }

    // the validators S5 cuts off, at most `f`
    pub fn cut(&self, f: u64) -> Vec<u64> {
        let cut = match &self.cutoff {
            Cutoff::Remote => return self.remote(f),
            Cutoff::Operator => self.operators[0].clone(),
            Cutoff::Regions(regions) => {
                let geo = self
                    .geo()
                    .expect("EVAL_CUTOFF=regions needs a geographic network");
                for region in regions {
                    assert!(
                        geo.regions().contains(region),
                        "EVAL_CUTOFF: no region {region} in {:?}",
                        geo.regions()
                    );
                }
                (0..self.n)
                    .filter(|&id| regions.iter().any(|r| r == geo.label(&NodeId::dummy(id))))
                    .collect()
            }
        };
        assert!(
            !cut.is_empty() && cut.len() as u64 <= f,
            "EVAL_CUTOFF cuts off {} validators: 1 to f = {f}",
            cut.len()
        );
        cut
    }

    fn links(&self) -> Links {
        let uplink = (self.net.uplink_mbps > 0).then_some(self.net.uplink_mbps * 1_000_000);
        Links {
            jitter_max: Duration::from_secs_f64(self.net.jitter_ms / 1e3),
            uplink_bps: uplink,
            // the nodes' high-priority messages first
            priority_depth: uplink.map(|_| 1),
            loss: self.loss,
        }
    }

    // the engine: sequential, or parallel with one domain per validator
    // (EVAL_DOMAINS=node, the default) or per region (EVAL_DOMAINS=region)
    fn parallel(&self, geo: Option<&Geo<NodeId>>) -> Option<Parallel<NodeId>> {
        let threads = match self.threads {
            Some(0) => return None,
            None if self.n < PARALLEL_FROM_N => return None,
            threads => threads,
        };
        let parallel = match geo {
            Some(geo) if !per_node_domains() => geo.by_region(),
            _ => Parallel::default(),
        };
        Some(match threads {
            Some(threads) => parallel.threads(threads),
            None => parallel,
        })
    }

    // the validators in the order stall and cut-off groups are taken from:
    // by index, or (geo) by region in table order, then index
    fn by_region(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = (0..self.n).collect();
        if let (Split::Geo, Some(geo)) = (self.split, self.geo()) {
            ids.sort_by_key(|&id| (geo.region_of(&NodeId::dummy(id)), id));
        }
        ids
    }

    // two groups of n/2 and n - n/2, neither with a quorum; geo: along
    // the table's region order (Europe, then North America, then the edge),
    // splitting at most one region
    pub fn halves(&self) -> [Vec<u64>; 2] {
        let ids = self.by_region();
        let (a, b) = ids.split_at(ids.len() / 2);
        [a.to_vec(), b.to_vec()]
    }

    // the `k` validators to cut off: the last k by index, or (geo) the most
    // remote: regions by the mean one-way base latency of their validators
    // to all others, highest first, whole regions while they fit, then part
    // of the next
    pub fn remote(&self, k: u64) -> Vec<u64> {
        let geo = match (self.split, self.geo()) {
            (Split::Geo, Some(geo)) => geo,
            _ => return (self.n - k..self.n).collect(),
        };
        let index: BTreeMap<NodeId, usize> = geo
            .addrs()
            .iter()
            .enumerate()
            .map(|(i, addr)| (*addr, i))
            .collect();
        let mean = |id: u64| -> f64 {
            let row = &geo.one_way()[index[&NodeId::dummy(id)]];
            row.iter().map(Duration::as_secs_f64).sum::<f64>() / row.len() as f64
        };
        let mut regions: Vec<(f64, usize, Vec<u64>)> = geo
            .members()
            .into_iter()
            .enumerate()
            .filter(|(_, members)| !members.is_empty())
            .map(|(region, members)| {
                let ids: Vec<u64> = members.into_iter().map(u64::from).collect();
                let remoteness = ids.iter().map(|&id| mean(id)).sum::<f64>() / ids.len() as f64;
                (remoteness, region, ids)
            })
            .collect();
        regions.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        let mut chosen: Vec<u64> = regions
            .into_iter()
            .flat_map(|(_, _, mut ids)| {
                ids.sort_unstable();
                ids
            })
            .take(k as usize)
            .collect();
        chosen.sort_unstable();
        chosen
    }

    // the network as a record: the model, the placement and the clocks
    pub fn network_json(&self) -> serde_json::Value {
        let ms = |d: Duration| (d.as_secs_f64() * 1e6).round() / 1e3;
        let offsets: Vec<f64> = self
            .clock_offsets()
            .iter()
            .map(|offset| offset.0 as f64 / 1e6)
            .collect();
        let links = self.links();
        let mut json = serde_json::json!({
            "kind": self.net.kind.name(),
            "jitter_max_ms": ms(links.jitter_max),
            "uplink_bps": links.uplink_bps,
            "priority_depth": links.priority_depth,
            "clock_skew_sigma_ms": self.net.skew_ms,
            "clock_offset_ms": offsets,
            "split": self.split.name(),
        });
        match self.geo() {
            Some(geo) => {
                let table = self.net.table().expect("a geo network has a table");
                json["table"] = table.provenance().name.clone().into();
                if self.net.kind == NetworkKind::Global {
                    json["weights"] = self.net.weights.name().into();
                }
                json["regions"] = geo.regions().to_vec().into();
                json["region_counts"] = geo.region_counts().into();
                json["labels"] = geo.labels().into();
                json["max_one_way_ms"] = ms(geo.max_one_way()).into();
                json["last_mile_us"] = serde_json::json!([50, 250]);
            }
            None => json["one_way_ms"] = self.net.lan_ms.into(),
        }
        json
    }

    fn network(&self, geo: Option<&Geo<NodeId>>) -> Network<NodeId, SimMessage> {
        let mut network = match geo {
            Some(geo) => harness::geo_network(geo, &self.links()),
            None => Network::reliable(Duration::from_millis(self.net.lan_ms)).loss(self.loss),
        };
        // an operator's uplink, divided evenly among its keys
        if geo.is_some() && self.net.uplink_mbps > 0 && self.has_operators() {
            for keys in &self.operators {
                let rate = self.operator_uplink_mbps(keys.len()) * 1_000_000 / keys.len() as u64;
                for &id in keys {
                    network = network.egress_rate(NodeId::dummy(id), rate);
                }
            }
        }
        for (window, groups) in &self.partitions {
            let window = time_of(window.start)..time_of(window.end);
            let groups: Vec<Vec<NodeId>> = groups
                .iter()
                .map(|group| group.iter().copied().map(NodeId::dummy).collect())
                .collect();
            network = network.partition(window, groups);
        }
        let silent: BTreeSet<NodeId> = self
            .silent_proposers
            .iter()
            .copied()
            .map(NodeId::dummy)
            .collect();
        let selective: BTreeMap<NodeId, BTreeSet<NodeId>> = self
            .selective
            .iter()
            .map(|(id, to)| {
                let to = to.iter().copied().map(NodeId::dummy).collect();
                (NodeId::dummy(*id), to)
            })
            .collect();
        // a selective proposal is hidden from the rest until D + 4Δ, past
        // adoption; then honest holders serve it
        let genesis = GENESIS_DEADLINE;
        let tau = TimestampDelta::from_millis(self.tau_ms);
        let hidden_for = TimestampDelta::from_millis(4 * self.delta_ms);
        // the signer of a header is the proposer of its lane
        let epoch = self
            .config(0, self.seed)
            .base
            .epoch_manager()
            .expect("epoch")
            .genesis();
        if !silent.is_empty() || !selective.is_empty() {
            network = network.drop_if(move |link, message: &SimMessage| {
                // a selective proposer talks to its own group only
                if selective
                    .get(&link.from)
                    .is_some_and(|to| !to.contains(&link.to))
                {
                    return true;
                }
                if message.kind != "da-chunk" {
                    return false;
                }
                if silent.contains(&link.from) {
                    return true;
                }
                if selective.is_empty() {
                    return false;
                }
                let WireAppMessage::Chunk(bytes) = &message.message else {
                    return false;
                };
                let Ok(envelope) = da::read_envelope(bytes.clone()) else {
                    return false;
                };
                let header = envelope.header();
                let Some(group) = epoch
                    .proposers_at(header.slot())
                    .ok()
                    .and_then(|set| set.proposer(header.lane()))
                    .and_then(|signer| selective.get(&signer))
                else {
                    return false;
                };
                let until = genesis
                    .checked_add_deltas(tau, header.slot().0)
                    .and_then(|deadline| deadline.checked_add_delta(hidden_for))
                    .expect("in range");
                !group.contains(&link.to) && link.now < time_of(until)
            });
        }
        network
    }
}

// the lifecycle of one node's slot instances, from the runtime's events
#[derive(Default, Debug)]
pub struct ProbeLog {
    open: BTreeSet<Slot>,
    completed: BTreeSet<Slot>,
    cap: u64,
    // instances in their fallback (Coda), not completed
    fallback: BTreeSet<Slot>,
    // Coda seen for a slot not (yet) open here: the node drains a runtime
    // step's messages before its lifecycle events, so the Coda of a slot
    // the step opened precedes its `Opened` (and the halt that made room)
    fallback_unopened: BTreeSet<Slot>,
    // after a reboot, until the first close: the lowest slot the new
    // incarnation reported; it starts there (e.g. at its ledger's end), so
    // the slots below are not skipped by it
    rebooted_from: Option<u64>,
    pub max_open: usize,
    pub max_fallback: usize,
    pub opened: u64,
    // opened after their deadline had passed
    pub opened_late: u64,
    // the highest of them
    pub last_opened_late: Option<u64>,
    pub completed_count: u64,
    // slots the runtime closed without completing them here (a cap jump)
    pub closed_uncompleted: u64,
    // closes that skipped at least one uncompleted slot
    pub cap_jumps: u64,
}

impl ProbeLog {
    fn observe(&mut self, now: Timestamp, life: Life) {
        if let Some(from) = self.rebooted_from.as_mut() {
            match life {
                Life::Opened { slot, .. } | Life::Fallback { slot } | Life::Completed { slot } => {
                    *from = (*from).min(slot.0)
                }
                Life::Closed { .. } => {
                    if *from != u64::MAX {
                        self.cap = self.cap.max(*from);
                    }
                    self.rebooted_from = None;
                }
            }
        }
        match life {
            Life::Opened { slot, deadline } => {
                if slot.0 >= self.cap && self.open.insert(slot) {
                    self.opened += 1;
                    if deadline.is_some_and(|deadline| deadline < now) {
                        self.opened_late += 1;
                        self.last_opened_late = self.last_opened_late.max(Some(slot.0));
                    }
                    self.max_open = self.max_open.max(self.open.len());
                    if self.fallback_unopened.remove(&slot) {
                        self.enter_fallback(slot);
                    }
                }
            }
            Life::Fallback { slot } => {
                if slot.0 >= self.cap && !self.completed.contains(&slot) {
                    if self.open.contains(&slot) {
                        self.enter_fallback(slot);
                    } else {
                        self.fallback_unopened.insert(slot);
                    }
                }
            }
            Life::Completed { slot } => {
                self.open.remove(&slot);
                self.fallback.remove(&slot);
                self.fallback_unopened.remove(&slot);
                if slot.0 >= self.cap && self.completed.insert(slot) {
                    self.completed_count += 1;
                }
            }
            Life::Closed { cap } => {
                if cap.0 <= self.cap {
                    return;
                }
                let skipped = (self.cap..cap.0)
                    .filter(|slot| !self.completed.contains(&Slot(*slot)))
                    .count() as u64;
                if skipped > 0 {
                    self.closed_uncompleted += skipped;
                    self.cap_jumps += 1;
                }
                self.cap = cap.0;
                self.open = self.open.split_off(&cap);
                self.fallback = self.fallback.split_off(&cap);
                self.fallback_unopened = self.fallback_unopened.split_off(&cap);
                self.completed = self.completed.split_off(&cap);
            }
        }
    }

    fn enter_fallback(&mut self, slot: Slot) {
        self.fallback.insert(slot);
        self.max_fallback = self.max_fallback.max(self.fallback.len());
    }

    // a fresh incarnation knows no slot
    fn reboot(&mut self) {
        self.open.clear();
        self.fallback.clear();
        self.fallback_unopened.clear();
        self.completed.clear();
        self.cap = 0;
        self.rebooted_from = Some(u64::MAX);
    }
}

pub type Probe = Arc<Mutex<ProbeLog>>;

type Custom =
    Box<dyn FnMut(&mut PqNodeRouter, Timestamp, &PqEffect) -> Option<Vec<PqRouted>> + Send>;

// the node under the probe, and with its faults
fn wrap(
    node: PqNode,
    probe: Probe,
    mute: bool,
    mut custom: Option<Custom>,
) -> PqNode<Tampered<PqNodeRouter>> {
    node.map_router(|router| {
        let tampered = Tampered::from(router).tamper(move |router, now, effect| {
            if let Some(life) = adapter::life_of(effect) {
                probe.lock().unwrap().observe(now, life);
            }
            custom
                .as_mut()
                .and_then(|custom| custom(router, now, effect))
        });
        if mute {
            tampered.tamper_post(|routed| match routed {
                PqRouted::Transport(_) => vec![],
                routed => vec![routed],
            })
        } else {
            tampered
        }
    })
}

// the slot after the contiguous prefix of a ledger: what a restarted node
// finds on disk
fn ledger_cap<V>(ledger: &BTreeMap<Slot, V>) -> Slot {
    let mut next = 0;
    for slot in ledger.keys() {
        if slot.0 != next {
            break;
        }
        next += 1;
    }
    Slot(next)
}

pub struct Outcome {
    pub swarm: Swarm<SimNode>,
    pub probes: BTreeMap<u64, Probe>,
    pub equivocated: Equivocated,
    pub wall: Duration,
    pub signatures: Vec<meter::SigCount>,
    // cumulative counts at the checkpoints (fault, heal, crash, boot,
    // heal + 5 s, end): signatures and sent messages by kind
    pub phases: Vec<serde_json::Value>,
    // sequential, parallel or parallel-<threads>
    pub engine: String,
}

pub fn run(scenario: &Scenario) -> Outcome {
    let equivocated: Equivocated = Arc::default();
    let probes: BTreeMap<u64, Probe> = (0..scenario.n).map(|id| (id, Probe::default())).collect();
    let late: BTreeMap<u64, Timestamp> = scenario.late.iter().copied().collect();
    let offsets = scenario.clock_offsets();
    // a boot at sim time `at`, on validator `id`'s clock
    let local = |id: u64, at: Timestamp| timestamp_of(time_of(at) + offsets[id as usize]);
    let nodes = (0..scenario.n)
        .map(|id| {
            let node_id = NodeId::dummy(id);
            let node = PqNode::new(&scenario.config(id, scenario.seed)).expect("config builds");
            let custom: Option<Custom> = match &scenario.equivocator {
                Some((who, from, every, gets_r2)) if *who == id => {
                    let targets = byzantine::lane_slots(
                        scenario.seed,
                        id,
                        scenario.n,
                        *from,
                        scenario.slots,
                        *every,
                    );
                    let gets_r2 = gets_r2.iter().copied().map(NodeId::dummy).collect();
                    let hook = byzantine::equivocate(
                        node_id,
                        targets.into_iter().collect(),
                        gets_r2,
                        node.da_context().clone(),
                        equivocated.clone(),
                    );
                    Some(Box::new(hook))
                }
                _ => None,
            };
            let mute = scenario.mute.contains(&id);
            let node = wrap(node, probes[&id].clone(), mute, custom);
            let sim_node = SimNode::new(node_id, node).with_clock_offset(offsets[id as usize]);
            let sim_node = if late.contains_key(&id) {
                sim_node.start_down()
            } else {
                sim_node
            };
            (node_id, sim_node)
        })
        .collect();

    let started = Instant::now();
    let before = meter::snapshot();
    let geo = scenario.geo();
    let network = scenario.network(geo.as_ref());
    let parallel = scenario.parallel(geo.as_ref());
    let engine = match &parallel {
        None => "sequential".to_string(),
        Some(_) => match scenario.threads {
            Some(threads) => format!("parallel-{threads}{}", domains_suffix()),
            None => format!("parallel{}", domains_suffix()),
        },
    };
    let mut swarm = start_swarm(scenario.seed, network, nodes, parallel);
    for (&id, &boot) in &late {
        let handle = swarm.handle(&NodeId::dummy(id)).unwrap();
        let config = scenario.config(id, scenario.seed);
        let probe = probes[&id].clone();
        let local_boot = local(id, boot);
        swarm
            .sim()
            .schedule(handle, time_of(boot), "late boot", move |node, ctx| {
                probe.lock().unwrap().reboot();
                let fresh = wrap(adapter::late_node(&config, local_boot), probe, false, None);
                node.restart(fresh, ctx);
            });
    }
    for &(id, crash, boot) in &scenario.restarts {
        let handle = swarm.handle(&NodeId::dummy(id)).unwrap();
        // a fresh seed: a restarted node draws new randomness
        let config = scenario.config(id, node_seed(scenario.seed, 0xB007 + id));
        let probe = probes[&id].clone();
        let local_boot = local(id, boot);
        swarm
            .sim()
            .schedule(handle, time_of(crash), "crash", |node, _| node.crash());
        swarm
            .sim()
            .schedule(handle, time_of(boot), "restart", move |node, ctx| {
                probe.lock().unwrap().reboot();
                let cap = ledger_cap(node.finalized());
                let fresh = wrap(
                    adapter::restarted_node(&config, local_boot, cap),
                    probe,
                    false,
                    None,
                );
                node.restart(fresh, ctx);
            });
    }
    let end = scenario
        .deadline(scenario.slots)
        .checked_add_delta(TimestampDelta::from_millis(scenario.tail_ms))
        .expect("in range");
    // checkpoints: running up to them does not change the run
    let mut checkpoints: Vec<(&str, Timestamp)> = Vec::new();
    for (window, _) in &scenario.partitions {
        checkpoints.push(("fault", window.start));
        checkpoints.push(("heal", window.end));
    }
    for &(_, crash, boot) in &scenario.restarts {
        checkpoints.push(("crash", crash));
        checkpoints.push(("boot", boot));
    }
    for &(_, boot) in &scenario.late {
        checkpoints.push(("boot", boot));
    }
    if let Some(heal) = scenario.heal_at {
        let after = heal.checked_add_delta(TimestampDelta::from_millis(5_000));
        checkpoints.extend(after.map(|at| ("heal+5s", at)));
    }
    if let Some(warmup) = scenario.warmup.filter(|&slot| slot < scenario.slots) {
        checkpoints.push(("warmup", scenario.deadline(warmup)));
        checkpoints.push(("measured", scenario.deadline(scenario.slots)));
    }
    if let Some(step) = scenario.sample_ms {
        assert!(step > 0, "EVAL_SAMPLE_MS > 0");
        let step = TimestampDelta::from_millis(step);
        let mut at = GENESIS_DEADLINE;
        while at < end {
            checkpoints.push(("sample", at));
            at = at.checked_add_delta(step).expect("in range");
        }
    }
    checkpoints.push(("end", end));
    checkpoints.sort_by_key(|(_, at)| *at);
    let mut phases = Vec::new();
    let correct: Vec<u64> = (0..scenario.n)
        .filter(|id| !scenario.faulty().contains(id))
        .collect();
    for (label, at) in checkpoints.into_iter().filter(|(_, at)| *at <= end) {
        swarm.run_until_time(time_of(at));
        phases.push(phase(&mut swarm, scenario, &before, started, label, at));
        // EVAL_CATCHUP_STEP_MS: after the heal, step the run in this much
        // virtual time until every correct node holds every slot due by the
        // heal (header, then with every payload), and take a checkpoint at
        // each; the wall clock between them is the catch-up's real cost
        if let (Some(step), "heal") = (scenario.catchup_step_ms, label) {
            let backlog = scenario.slot_at(at);
            let step = TimestampDelta::from_millis(step.max(1));
            let limit = at
                .checked_add_delta(TimestampDelta::from_millis(10_000))
                .expect("in range")
                .min(end);
            let (mut header, mut complete) = (false, false);
            let mut now = at;
            while !complete && now < limit {
                now = now.checked_add_delta(step).expect("in range").min(limit);
                swarm.run_until_time(time_of(now));
                let (mut has_header, mut has_all) = (true, true);
                for &id in &correct {
                    swarm.with_node(&NodeId::dummy(id), |node| {
                        let ledger = node.finalized();
                        for slot in 0..backlog {
                            match ledger.get(&Slot(slot)) {
                                None => {
                                    has_header = false;
                                    has_all = false;
                                    break;
                                }
                                Some(record) if record.unresolved > 0 => has_all = false,
                                Some(_) => {}
                            }
                        }
                    });
                }
                if !has_header && scenario.catchup_trace {
                    phases.push(phase(
                        &mut swarm,
                        scenario,
                        &before,
                        started,
                        "catch-up-step",
                        now,
                    ));
                }
                if has_header && !header {
                    header = true;
                    phases.push(phase(
                        &mut swarm,
                        scenario,
                        &before,
                        started,
                        "caught-up-header",
                        now,
                    ));
                }
                if has_all {
                    complete = true;
                    phases.push(phase(
                        &mut swarm,
                        scenario,
                        &before,
                        started,
                        "caught-up",
                        now,
                    ));
                }
            }
        }
    }
    let signatures = meter::since(&before, &meter::snapshot());
    Outcome {
        swarm,
        probes,
        equivocated,
        wall: started.elapsed(),
        signatures,
        phases,
        engine,
    }
}

// cumulative counts at a checkpoint: signatures, messages sent and delivered
// by kind, ledger records, the process's wall clock and memory
fn phase(
    swarm: &mut Swarm<SimNode>,
    scenario: &Scenario,
    before: &[meter::SigCount],
    started: Instant,
    label: &str,
    at: Timestamp,
) -> serde_json::Value {
    let (mut sign, mut verify) = (0u64, 0u64);
    let mut by_key: BTreeMap<String, u64> = BTreeMap::new();
    for count in meter::since(before, &meter::snapshot()) {
        match count.op {
            meter::SigOp::Sign => sign += count.count,
            meter::SigOp::Verify => verify += count.count,
            _ => {}
        }
        *by_key
            .entry(format!("{}/{}", count.domain, count.op.name()))
            .or_default() += count.count;
    }
    let mut kinds: BTreeMap<String, u64> = BTreeMap::new();
    let mut bytes: BTreeMap<String, u64> = BTreeMap::new();
    let mut received: BTreeMap<String, u64> = BTreeMap::new();
    let (mut records, mut complete) = (0u64, 0u64);
    let mut by_node: Vec<u64> = Vec::new();
    for id in 0..scenario.n {
        swarm.with_node(&NodeId::dummy(id), |node| {
            by_node.push(node.traffic().values().map(|t| t.sent.bytes).sum());
            for (kind, traffic) in node.traffic() {
                *kinds.entry(kind.to_string()).or_default() += traffic.sent.messages;
                *bytes.entry(kind.to_string()).or_default() += traffic.sent.bytes;
                *received.entry(kind.to_string()).or_default() += traffic.delivered.messages;
            }
            records += node.finalized().len() as u64;
            complete += node
                .finalized()
                .values()
                .filter(|record| record.unresolved == 0)
                .count() as u64;
        });
    }
    // VmRSS / VmHWM of this process, kB (Linux; 0 elsewhere)
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |name: &str| -> u64 {
        status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|kb| kb.parse().ok())
            .unwrap_or(0)
    };
    // with EVAL_SAMPLE_MS: the bytes each validator sent so far
    let by_node = scenario.sample_ms.map(|_| by_node);
    serde_json::json!({
        "label": label,
        "at_ms": at.as_nanos() as f64 / 1e6,
        "sent_bytes_by_node": by_node,
        "sign": sign,
        "verify": verify,
        "signatures_by_key": by_key,
        "sent_messages": kinds,
        "sent_bytes": bytes,
        "delivered_messages": received,
        "ledger_records": records,
        "ledger_complete": complete,
        "wall_ms": started.elapsed().as_secs_f64() * 1e3,
        "rss_kb": field("VmRSS:"),
        "hwm_kb": field("VmHWM:"),
    })
}

// run every seed, check agreement, print and store the records
pub fn run_all(scenarios: Vec<Scenario>, params: &Params) -> Vec<Record> {
    let mut records = Vec::new();
    for scenario in scenarios {
        let outcome = run(&scenario);
        let record = metrics::measure(&scenario, &outcome, params);
        metrics::emit(&record, params);
        records.push(record);
    }
    metrics::print_table(&records);
    records
}

// EVAL_DOMAINS: the parallel engine's domains on a geographic network. `node`
// (default): one per validator, the lookahead is the smallest one-way delay
// (in-region 1 ms plus the last mile); `region`: one per region, the
// lookahead is the smallest cross-region delay. Results do not depend on
// it; at n = 190 on 16 threads `node` is 2-3x faster (the largest regions
// bound `region`)
fn per_node_domains() -> bool {
    match std::env::var("EVAL_DOMAINS").as_deref() {
        Ok("node") | Ok("") | Err(_) => true,
        Ok("region") => false,
        Ok(other) => panic!("EVAL_DOMAINS={other}: node or region"),
    }
}

fn domains_suffix() -> &'static str {
    if per_node_domains() { "" } else { "-region" }
}

#[cfg(test)]
mod tests {
    use super::*;

    // one runtime step halts slot 0 (the cap), which opens slot B, and the
    // new instance speaks Coda at once: the node hands out the Coda message
    // before the step's halt, cap advance and open; still at most B in Coda
    #[test]
    fn probe_orders_the_coda_of_a_slot_opened_in_the_same_step() {
        let mut probe = ProbeLog::default();
        let now = Timestamp::from_millis(1_000);
        let opened = |slot| Life::Opened {
            slot: Slot(slot),
            deadline: None,
        };
        for slot in 0..2 {
            probe.observe(now, opened(slot));
            probe.observe(now, Life::Fallback { slot: Slot(slot) });
        }
        probe.observe(now, Life::Fallback { slot: Slot(2) });
        probe.observe(now, Life::Completed { slot: Slot(0) });
        probe.observe(now, Life::Closed { cap: Slot(1) });
        probe.observe(now, opened(2));
        assert_eq!((probe.max_open, probe.max_fallback), (2, 2));
        assert_eq!(probe.fallback.len(), 2);
        // Coda of a slot that is never opened here is not an open instance
        probe.observe(now, Life::Fallback { slot: Slot(5) });
        probe.observe(now, Life::Closed { cap: Slot(6) });
        assert_eq!(probe.max_fallback, 2);
        assert!(probe.fallback_unopened.is_empty());
    }
}
