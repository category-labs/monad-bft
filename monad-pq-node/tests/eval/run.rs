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

use monad_mcp_node::config::SourceKind;
use monad_pq_api::{CommitPath, NodeId, Slot, Timestamp, TimestampDelta};
use monad_pq_cadence::CadenceConfig;
use monad_pq_node::{NodeOutput, config::Config, router::Observation};
use monad_sim::{ClockDiff, Time};
use monad_sim_swarm::{Geo, Links, Network, Parallel, RegionTable, Swarm, normal_clock_offsets};

use crate::{
    adapter::{self, Life, SigModel},
    equivocator::{Equivocations, equivocator},
    harness::{
        self, GENESIS_DEADLINE, SimMessage, SimNode, SimOutput, priority_class, sim_wire_size,
        start_swarm, time_of, wan_config,
    },
    metrics::{self, Record},
    params::{Cutoff, NetworkKind, PARALLEL_FROM_N, Params, Split, Weights},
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
    pub sig: SigModel,
    pub delta_ms: u64,
    pub tau_ms: u64,
    // how far ahead of its deadline a proposer seals
    pub lead_ms: u64,
    // a seal with less lead than this is withheld
    pub withhold_ms: u64,
    // [pq].repeater_interval_ms; None: the node's default (twice delta)
    pub repeater_ms: Option<u64>,
    // [pq].repeater_backoff_limit_ms; None: twice the interval
    pub repeater_backoff_ms: Option<u64>,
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
    // their own signed headers and chunks never leave them: their lanes
    // are empty
    pub silent_proposers: Vec<u64>,
    // a byzantine proposer that sends only to the listed nodes (itself
    // included); the signed headers and chunks of its proposals reach no
    // one else, from anyone, until D + 4Δ, after which holders serve them
    pub selective: Vec<(u64, Vec<u64>)>,
    // equivocator, every k-th of its lane slots from `from`; envelope B
    // goes to the listed nodes
    pub equivocator: Option<(u64, u64, usize, Vec<u64>)>,
    // crash at the first time, boot from the kept stores at the second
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
    // which validators S5 cuts off (EVAL_CUTOFF)
    pub cutoff: Cutoff,
    // `sample` checkpoints (EVAL_SAMPLE_MS)
    pub sample_ms: Option<u64>,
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
            withhold_ms: params.withhold_ms,
            repeater_ms: params.repeater_ms,
            repeater_backoff_ms: params.repeater_backoff_ms,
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

    pub fn config(&self, id: u64) -> Config {
        let delta = TimestampDelta::from_millis(self.delta_ms);
        let mut config = wan_config(self.seed, id, self.n, delta);
        let node = &mut config.node;
        node.cadence.slot_interval = TimestampDelta::from_millis(self.tau_ms);
        node.proposal.propose_before_deadline = TimestampDelta::from_millis(self.lead_ms);
        node.proposal.withhold_before_deadline = TimestampDelta::from_millis(self.withhold_ms);
        node.proposal.encoding_scheme = adapter::scheme();
        if let Some(bytes) = self.payload_bytes {
            node.proposal.source = SourceKind::Fixed;
            node.proposal.max_payload_bytes = Some(bytes);
        }
        config.pq.repeater_interval_ms = self.repeater_ms;
        config.pq.repeater_backoff_limit_ms = self.repeater_backoff_ms;
        adapter::tune(&mut config);
        config
    }

    // Cadence's schedule, gate width, clock skew and book window as the
    // nodes run them
    pub fn cadence(&self) -> CadenceConfig {
        self.config(0).cadence().expect("a valid schedule")
    }

    // the repeater interval the nodes run with
    pub fn repeater_interval_ms(&self) -> u64 {
        self.config(0).repeater().interval.as_millis()
    }

    // the longest gap between the repeats of a slot without progress
    pub fn repeater_backoff_ms(&self) -> u64 {
        self.config(0).repeater().backoff_limit.as_millis()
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

    // the validators S5 cuts off, at most `f`: more would leave the rest
    // without a quorum, which is the stall of S4, not a minority cut-off
    pub fn cut(&self, f: u64) -> Vec<u64> {
        let Cutoff::Regions(regions) = &self.cutoff else {
            return self.remote(f);
        };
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
        let cut: Vec<u64> = (0..self.n)
            .filter(|&id| regions.iter().any(|r| r == geo.label(&NodeId::dummy(id))))
            .collect();
        assert!(
            !cut.is_empty() && cut.len() as u64 <= f,
            "EVAL_CUTOFF cuts off {} validators: 1 to f = {f}",
            cut.len()
        );
        cut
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
        let sig = self.sig;
        let mut network = match geo {
            // the harness's geo_network with the signature model's sizes
            Some(geo) => geo.network(
                &self.links(),
                move |message: &SimMessage| sim_wire_size(message) + sig.surcharge(message.kind),
                priority_class,
            ),
            None => Network::reliable(Duration::from_millis(self.net.lan_ms)).loss(self.loss),
        };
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
        if silent.is_empty() && selective.is_empty() {
            return network;
        }
        // a selective proposal is hidden from the rest until D + 4Δ, past
        // the deadline votes; then holders serve it
        let genesis = GENESIS_DEADLINE;
        let tau = TimestampDelta::from_millis(self.tau_ms);
        let hidden_for = TimestampDelta::from_millis(4 * self.delta_ms);
        // a silent proposer's own envelopes never leave it
        let silenced = harness::silent_proposers(&self.config(0), silent);
        // the signer of a header is the proposer of its lane
        let epoch = self
            .config(0)
            .node
            .epoch_manager()
            .expect("epoch")
            .genesis();
        network.drop_if(move |link, message: &SimMessage| {
            // a selective proposer talks to its own group only
            if selective
                .get(&link.from)
                .is_some_and(|to| !to.contains(&link.to))
            {
                return true;
            }
            if silenced(link, message) {
                return true;
            }
            let Some(scope) = harness::da_scope(&message.message) else {
                return false;
            };
            let Some(proposer) = epoch
                .proposers_at(scope.slot)
                .ok()
                .and_then(|set| set.proposer(scope.lane))
            else {
                return false;
            };
            let Some(group) = selective.get(&proposer) else {
                return false;
            };
            let until = genesis
                .checked_add_deltas(tau, scope.slot.0)
                .and_then(|deadline| deadline.checked_add_delta(hidden_for))
                .expect("in range");
            !group.contains(&link.to) && link.now < time_of(until)
        })
    }
}

// the lifecycle of one node's slot instances, from the node's events, and
// when it committed and emitted each slot, in sim time
#[derive(Default, Debug)]
pub struct ProbeLog {
    // Cadence's first Commit of a slot
    pub committed_at: BTreeMap<Slot, (Time, CommitPath)>,
    // the first emission of a slot's BlockEntry
    pub block_at: BTreeMap<Slot, Time>,
    open: BTreeSet<Slot>,
    // opened in this incarnation, at or above the cap
    opened_here: BTreeSet<Slot>,
    completed: BTreeSet<Slot>,
    cap: u64,
    // after a reboot, until the first close: the lowest slot the new
    // incarnation reported; it starts there (e.g. at its ledger's end), so
    // the slots below are not skipped by it
    rebooted_from: Option<u64>,
    // the most slots open at once (Opened, neither Completed nor closed):
    // the gate keeps it at B, apart from materialized slots
    pub max_open: usize,
    pub opened: u64,
    // opened after their deadline had passed
    pub opened_late: u64,
    // the highest of them
    pub last_opened_late: Option<u64>,
    pub completed_count: u64,
    // completed without an Opened: declined and halted in the decline book,
    // never opened (a declined slot the gate opened late, or that was
    // materialized, counts as opened)
    pub declined: u64,
    // slots a cap closed before they halted here: the chain cert of a slot
    // often comes before its quorum of Finalized
    pub closed_unhalted: u64,
    // slots a cap closed that Cadence had not committed here (a cap jump);
    // they come by Chain Sync
    pub closed_uncommitted: u64,
    // closes that skipped at least one uncommitted slot
    pub cap_jumps: u64,
}

impl ProbeLog {
    fn observe(&mut self, now: Timestamp, life: Life) {
        if let Some(from) = self.rebooted_from.as_mut() {
            match life {
                Life::Opened { slot, .. } | Life::Completed { slot } => *from = (*from).min(slot.0),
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
                if slot.0 >= self.cap {
                    self.opened_here.insert(slot);
                }
                if slot.0 >= self.cap && self.open.insert(slot) {
                    self.opened += 1;
                    if deadline < now {
                        self.opened_late += 1;
                        self.last_opened_late = self.last_opened_late.max(Some(slot.0));
                    }
                    self.max_open = self.max_open.max(self.open.len());
                }
            }
            Life::Completed { slot } => {
                self.open.remove(&slot);
                if slot.0 >= self.cap && self.completed.insert(slot) {
                    self.completed_count += 1;
                    if !self.opened_here.contains(&slot) {
                        self.declined += 1;
                    }
                }
            }
            Life::Closed { cap } => {
                if cap.0 <= self.cap {
                    return;
                }
                let closed = || (self.cap..cap.0).map(Slot);
                let unhalted = closed().filter(|slot| !self.completed.contains(slot));
                self.closed_unhalted += unhalted.count() as u64;
                let skipped = closed()
                    .filter(|slot| !self.committed_at.contains_key(slot))
                    .count() as u64;
                if skipped > 0 {
                    self.closed_uncommitted += skipped;
                    self.cap_jumps += 1;
                }
                self.cap = cap.0;
                self.open = self.open.split_off(&cap);
                self.opened_here = self.opened_here.split_off(&cap);
                self.completed = self.completed.split_off(&cap);
            }
        }
    }

    // a new incarnation reports its slots again, from what it recovered
    fn reboot(&mut self) {
        self.open.clear();
        self.opened_here.clear();
        self.completed.clear();
        self.cap = 0;
        self.rebooted_from = Some(u64::MAX);
    }
}

pub type Probe = Arc<Mutex<ProbeLog>>;

// feeds a node's outputs to its probe; `local` is the node's clock
fn tap(probe: Probe) -> impl FnMut(Time, Timestamp, &SimOutput) + Send {
    move |now, local, output| match output {
        NodeOutput::Observed(observation) => {
            let mut log = probe.lock().unwrap();
            if let Some(life) = adapter::life_of(observation) {
                log.observe(local, life);
            }
            if let Observation::Commit(slot, _, path) = observation {
                log.committed_at.entry(*slot).or_insert((now, *path));
            }
        }
        NodeOutput::Block(record) => {
            let mut log = probe.lock().unwrap();
            log.block_at.entry(record.entry.slot).or_insert(now);
        }
        _ => {}
    }
}

pub struct Outcome {
    pub swarm: Swarm<SimNode>,
    pub probes: BTreeMap<u64, Probe>,
    pub equivocated: Equivocations,
    pub wall: Duration,
    // cumulative counts at the checkpoints (fault, heal, crash, boot,
    // heal + 5 s, end): sent messages by kind, ledger records
    pub phases: Vec<serde_json::Value>,
    // sequential, parallel or parallel-<threads>
    pub engine: String,
}

pub fn run(scenario: &Scenario) -> Outcome {
    let equivocated = Equivocations::default();
    let probes: BTreeMap<u64, Probe> = (0..scenario.n).map(|id| (id, Probe::default())).collect();
    let late: BTreeMap<u64, Timestamp> = scenario.late.iter().copied().collect();
    let offsets = scenario.clock_offsets();
    let shared = Arc::new(scenario.clone());
    let nodes = (0..scenario.n)
        .map(|id| {
            let node_id = NodeId::dummy(id);
            let config = {
                let scenario = shared.clone();
                move || scenario.config(id)
            };
            let node = match &scenario.equivocator {
                Some((who, from, every, gets_b)) if *who == id => {
                    let targets: BTreeSet<Slot> =
                        harness::lane_slots(&config(), node_id, *from, scenario.slots, *every)
                            .into_iter()
                            .collect();
                    let gets_b = gets_b.iter().copied().map(NodeId::dummy).collect();
                    equivocator(
                        node_id,
                        config,
                        gets_b,
                        move |slot| targets.contains(&slot),
                        equivocated.clone(),
                    )
                }
                _ if scenario.mute.contains(&id) => SimNode::new(node_id, harness::mute(config)),
                _ => SimNode::new(node_id, harness::factory(config)),
            };
            let node = node
                .with_clock_offset(offsets[id as usize])
                .tap_outputs(tap(probes[&id].clone()));
            if late.contains_key(&id) {
                node.start_down()
            } else {
                node
            }
        })
        .collect();

    let started = Instant::now();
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
    // a boot (the first of a late node, or after a crash) from the node's
    // stores: empty ones for a late node
    let boot_at = |swarm: &mut Swarm<SimNode>, id: u64, boot: Timestamp| {
        let handle = swarm.handle(&NodeId::dummy(id)).expect("a node");
        let probe = probes[&id].clone();
        swarm.sim().schedule(
            handle,
            time_of(boot),
            "boot",
            move |node: &mut SimNode, ctx| {
                probe.lock().unwrap().reboot();
                node.restart(ctx);
            },
        );
    };
    for (&id, &boot) in &late {
        boot_at(&mut swarm, id, boot);
    }
    for &(id, crash, boot) in &scenario.restarts {
        harness::crash_at(&mut swarm, NodeId::dummy(id), time_of(crash));
        boot_at(&mut swarm, id, boot);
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
    // how far the catch-up probe has run past its checkpoint
    let mut reached = GENESIS_DEADLINE;
    for (label, at) in checkpoints.into_iter().filter(|(_, at)| *at <= end) {
        // a sample is the state at its time: none for a time already passed
        if label == "sample" && at < reached {
            continue;
        }
        swarm.run_until_time(time_of(at));
        phases.push(phase(&swarm, scenario, started, label, at));
        // EVAL_CATCHUP_STEP_MS: after the heal, step the run in this much
        // virtual time until every correct node emitted every slot due by
        // the heal, and take a checkpoint; the wall clock up to it is the
        // catch-up's real cost
        if let (Some(step), "heal") = (scenario.catchup_step_ms, label) {
            let backlog = scenario.slot_at(at);
            let step = TimestampDelta::from_millis(step.max(1));
            let limit = at
                .checked_add_delta(TimestampDelta::from_millis(10_000))
                .expect("in range")
                .min(end);
            let mut now = at;
            while now < limit {
                now = now.checked_add_delta(step).expect("in range").min(limit);
                swarm.run_until_time(time_of(now));
                reached = now;
                let caught_up = correct.iter().all(|id| {
                    swarm.with_node(&NodeId::dummy(*id), |node| {
                        let blocks = node.blocks();
                        (0..backlog).all(|slot| blocks.contains_key(&Slot(slot)))
                    })
                });
                if caught_up {
                    phases.push(phase(&swarm, scenario, started, "caught-up", now));
                    break;
                }
                if scenario.catchup_trace {
                    phases.push(phase(&swarm, scenario, started, "catch-up-step", now));
                }
            }
        }
    }
    Outcome {
        swarm,
        probes,
        equivocated,
        wall: started.elapsed(),
        phases,
        engine,
    }
}

// cumulative counts at a checkpoint: messages sent and delivered by kind,
// ledger records, the process's wall clock and memory
fn phase(
    swarm: &Swarm<SimNode>,
    scenario: &Scenario,
    started: Instant,
    label: &str,
    at: Timestamp,
) -> serde_json::Value {
    let mut kinds: BTreeMap<String, u64> = BTreeMap::new();
    let mut bytes: BTreeMap<String, u64> = BTreeMap::new();
    let mut received: BTreeMap<String, u64> = BTreeMap::new();
    let (mut records, mut commits) = (0u64, 0u64);
    let mut by_node: Vec<u64> = Vec::new();
    for id in 0..scenario.n {
        swarm.with_node(&NodeId::dummy(id), |node| {
            by_node.push(0);
            for (kind, traffic) in node.traffic() {
                let sent = metrics::sized(traffic.sent, scenario.sig, kind);
                by_node[id as usize] += sent.bytes;
                *kinds.entry(kind.to_string()).or_default() += sent.messages;
                *bytes.entry(kind.to_string()).or_default() += sent.bytes;
                *received.entry(kind.to_string()).or_default() += traffic.delivered.messages;
            }
            records += node.blocks().len() as u64;
            commits += node.commits().len() as u64;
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
    let mut json = serde_json::json!({
        "label": label,
        "at_ms": at.as_nanos() as f64 / 1e6,
        "sent_messages": kinds,
        "sent_bytes": bytes,
        "delivered_messages": received,
        "ledger_records": records,
        "cadence_commits": commits,
        "wall_ms": started.elapsed().as_secs_f64() * 1e3,
        "rss_kb": field("VmRSS:"),
        "hwm_kb": field("VmHWM:"),
    });
    // with EVAL_SAMPLE_MS: the bytes each validator sent so far
    if scenario.sample_ms.is_some() {
        json["sent_bytes_by_node"] = by_node.into();
    }
    json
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
// it; the largest regions bound what `region` can run in parallel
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

    // Slots 0 and 1 open and halt; 2 and 3 halt without an Opened (declined
    // and halted in the decline book); 4 is opened after its deadline and
    // halts (a late opening, not a decline). A cap closes them all.
    #[test]
    fn probe_counts_slots_halted_unopened_as_declined() {
        let mut log = ProbeLog::default();
        let at = Timestamp::from_millis;
        let opened = |slot, deadline_ms| Life::Opened {
            slot: Slot(slot),
            deadline: at(deadline_ms),
        };
        let completed = |slot| Life::Completed { slot: Slot(slot) };
        log.observe(at(0), opened(0, 100));
        log.observe(at(0), opened(1, 200));
        assert_eq!(log.max_open, 2);
        log.observe(at(150), completed(0));
        log.observe(at(250), completed(1));
        log.observe(at(450), completed(2));
        log.observe(at(450), completed(3));
        log.observe(at(600), opened(4, 500));
        log.observe(at(600), completed(4));
        assert_eq!((log.opened, log.opened_late), (3, 1));
        assert_eq!((log.completed_count, log.declined), (5, 2));
        log.observe(at(700), Life::Closed { cap: Slot(5) });
        assert_eq!((log.closed_unhalted, log.max_open), (0, 2));
        // a new incarnation knows nothing it opened before
        log.reboot();
        log.observe(at(800), Life::Closed { cap: Slot(5) });
        log.observe(at(800), completed(5));
        assert_eq!((log.completed_count, log.declined), (6, 3));
    }
}
