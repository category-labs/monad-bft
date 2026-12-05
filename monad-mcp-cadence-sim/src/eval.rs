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

//! Metrics of Cadence evaluation runs, independent of the conductor:
//!
//! * [`Recorder`], which observes every [`CadenceOutput`] of every node
//!   (wire it with [`CadenceSwarmBuilder::observe_outputs`]);
//! * [`Report`], the metrics of one run: printed as a table, and appended as
//!   one JSON line to the file named by `EVAL_OUT`, if set. With a
//!   [`MessageCounter`] of a [`PartialSync`] network, it includes the
//!   messages each node sent.
//!
//! [`CadenceSwarmBuilder::observe_outputs`]: crate::CadenceSwarmBuilder::observe_outputs
//! [`PartialSync`]: crate::partial_sync::PartialSync

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    io::Write as _,
    ops::Range,
    sync::{Arc, Mutex},
};

use monad_mcp_cadence::stub::{
    CadenceOutput, CadenceRuntime, CadenceWireMsg, Conductor,
    runtime::{RangeStats, RuntimeConfig},
    slot::chorus::{Chorus, SlotFinalization},
    types::ProposalId,
};
use monad_mcp_common::{
    FinalizationPath, Slot, SlotLifecycle, Timestamp, TimestampDelta,
    stub::{NodeId, VerifyStats, reset_verify_stats, verify_stats},
};

use crate::{
    partial_sync::{MessageCounter, Sent},
    swarm::{CadenceSwarm, OutputObserver},
};

#[derive(Clone, Debug)]
pub struct Finalized {
    pub at: Timestamp,
    pub path: FinalizationPath,
    // per lane, None for a negative entry
    pub pids: Vec<Option<ProposalId>>,
}

impl Finalized {
    pub fn positive_lanes(&self) -> usize {
        self.pids.iter().filter(|pid| pid.is_some()).count()
    }
}

/// What one node did, from its [`CadenceOutput`]s.
#[derive(Default, Debug)]
pub struct NodeRecord {
    pub opened: BTreeMap<Slot, Timestamp>,
    pub deadlines: BTreeMap<Slot, Timestamp>,
    pub finalized: BTreeMap<Slot, Finalized>,
    // open slots: opened, neither completed nor below the cap
    pub open: BTreeSet<Slot>,
    pub max_open: usize,
    // (time, open slots) after each change
    pub open_series: Vec<(Timestamp, usize)>,
    pub cap: Option<Slot>,
    // slots below a cap advance without a local finalization, opened or not
    // (a jump skips declined slots the node never opened), with when
    pub closed_unfinalized: BTreeMap<Slot, Timestamp>,
}

impl NodeRecord {
    fn handle(&mut self, now: Timestamp, output: &CadenceOutput<Chorus>) {
        match output {
            CadenceOutput::Lifecycle(SlotLifecycle::Opened { slot, deadline }) => {
                self.opened.insert(*slot, now);
                self.deadlines.insert(*slot, *deadline);
                self.open.insert(*slot);
            }
            CadenceOutput::Lifecycle(SlotLifecycle::Completed { slot }) => {
                self.open.remove(slot);
            }
            CadenceOutput::Lifecycle(SlotLifecycle::CapAdvance { cap }) => {
                let below: Vec<Slot> = self.open.range(..*cap).copied().collect();
                for slot in below {
                    self.open.remove(&slot);
                }
                let from = self.cap.map_or(0, Slot::get);
                for slot in (from..cap.get()).map(Slot) {
                    if !self.finalized.contains_key(&slot) {
                        self.closed_unfinalized.entry(slot).or_insert(now);
                    }
                }
                self.cap = self.cap.max(Some(*cap));
            }
            CadenceOutput::Finalized(slot, data) => {
                let finalized = summarize(now, data);
                self.finalized.insert(*slot, finalized);
            }
            CadenceOutput::Local(..)
            | CadenceOutput::CommitOptimistic(_)
            | CadenceOutput::Lifecycle(SlotLifecycle::Declined { .. }) => return,
        }
        let open = self.open.len();
        self.max_open = self.max_open.max(open);
        if self.open_series.last().map(|(_, last)| *last) != Some(open) {
            self.open_series.push((now, open));
        }
    }
}

fn summarize(at: Timestamp, data: &SlotFinalization) -> Finalized {
    Finalized {
        at,
        path: data.path(),
        pids: data.pids().iter().copied().collect(),
    }
}

/// The records of all observed nodes; clones share them.
#[derive(Clone, Default)]
pub struct Recorder(Arc<Mutex<BTreeMap<NodeId, NodeRecord>>>);

impl Recorder {
    /// The observer of `node`, for
    /// [`CadenceSwarmBuilder::observe_outputs`](crate::CadenceSwarmBuilder::observe_outputs).
    pub fn observer(&self, node: NodeId) -> OutputObserver<Chorus> {
        let records = self.0.clone();
        records
            .lock()
            .expect("not poisoned")
            .entry(node)
            .or_default();
        Box::new(move |now, output| {
            let mut records = records.lock().expect("not poisoned");
            records.entry(node).or_default().handle(now, output);
        })
    }

    pub fn with<T>(&self, f: impl FnOnce(&BTreeMap<NodeId, NodeRecord>) -> T) -> T {
        f(&self.0.lock().expect("not poisoned"))
    }

    /// Safety: no two nodes finalize a slot with different entries.
    pub fn check_agreement(&self) -> Result<(), String> {
        self.with(|records| {
            let mut decided: BTreeMap<Slot, (NodeId, &Vec<Option<ProposalId>>)> = BTreeMap::new();
            for (node, record) in records {
                for (slot, finalized) in &record.finalized {
                    let (first, pids) = *decided.entry(*slot).or_insert((*node, &finalized.pids));
                    if pids != &finalized.pids {
                        return Err(format!(
                            "{slot:?}: {first:?} finalized {pids:?}, {node:?} finalized {:?}",
                            finalized.pids
                        ));
                    }
                }
            }
            Ok(())
        })
    }
}

// ---------------------------------------------------------------------------
// Report

/// What the report needs to know about a run.
pub struct RunSpec {
    pub name: String,
    /// free-form `key=value` description of the configuration
    pub params: String,
    /// the deadline of a slot under the (fixed) schedule
    pub deadline_of: Box<dyn Fn(Slot) -> Timestamp>,
    /// the nominal one-way latency: the slack of the recovery bound
    pub latency: TimestampDelta,
    /// count declines: slots whose deadline passed before the node opened,
    /// finalized or skipped them (meaningful for a declining conductor; the
    /// windowed one has none)
    pub count_declines: bool,
    /// the disturbance, if any; its end is the GST
    pub disturbance: Option<Range<Timestamp>>,
    pub end: Timestamp,
}

// Slots whose deadline is within TAIL of the end are not judged: they may
// still be in flight. Steady latency excludes slots with a deadline from
// PRE before the disturbance to SETTLE after the GST.
const TAIL: TimestampDelta = TimestampDelta::from_millis(1_000);
const PRE: TimestampDelta = TimestampDelta::from_millis(200);
const SETTLE: TimestampDelta = TimestampDelta::from_millis(2_000);

#[derive(Default, Debug, Clone)]
pub struct NodeMetrics {
    pub node: String,
    pub finalized: usize,
    pub gaps: usize,
    pub closed_unfinalized: usize,
    pub positive_slots: usize,
    pub positive_lanes: usize,
    pub fallbacks: usize,
    // None: not counted for this protocol
    pub declines: Option<usize>,
    pub max_open: usize,
    // None: no message counter
    pub sent: Option<Sent>,
    // finalize − deadline over steady slots, in ms
    pub latency_median: Option<f64>,
    pub latency_p99: Option<f64>,
}

#[derive(Default, Debug, Clone)]
pub struct DisturbanceMetrics {
    pub start_ms: f64,
    pub gst_ms: f64,
    // the recovery bound: median pre-disturbance latency + one latency
    pub bound_ms: f64,
    // max over (slot with D_s < GST finalized after the start, node) of
    // finalize − max(GST, D_s), at least 0
    pub overdue_max_ms: Option<f64>,
    // (slot, node) pairs with D_s in [start − PRE, GST) never finalized
    pub overdue_missing: usize,
    // time after GST from which every node finalizes every judged slot within
    // the bound; None: never in this run
    pub recovery_ms: Option<f64>,
    pub episode_slots: usize,
    pub episode_slots_nonempty: usize,
}

pub struct Report {
    pub name: String,
    pub params: String,
    pub nodes: Vec<NodeMetrics>,
    pub all: NodeMetrics,
    pub disturbance: Option<DisturbanceMetrics>,
    pub safe: Result<(), String>,
    /// None: not collected (see [`Report::add_costs`])
    pub costs: Option<Costs>,
    /// scenario-specific metrics: (key, JSON value)
    pub extra: Vec<(String, String)>,
}

/// What a run cost beyond messages: signature checks as BLS would price
/// them (the stub meters them per thread, and a run is one thread), and
/// the slot instances and range messages of each node.
#[derive(Clone, Debug, Default)]
pub struct Costs {
    pub verify: VerifyStats,
    pub nodes: Vec<(String, RangeStats)>,
    /// counts summed, maxima the largest of any node
    pub all: RangeStats,
}

/// The runtime config of an evaluation run: the default, or with
/// `EVAL_RANGES=off` the first pass's per-slot declines, for comparison.
pub fn runtime_config() -> RuntimeConfig {
    let ranges = std::env::var("EVAL_RANGES").map_or(true, |value| value != "off");
    RuntimeConfig {
        ranges,
        ..RuntimeConfig::default()
    }
}

/// Starts the metering of a run; call before the swarm is built.
pub fn reset_costs() {
    reset_verify_stats();
}

impl Costs {
    fn json(stats: &RangeStats) -> String {
        format!(
            "{{\"max_instances\":{},\"max_range_store\":{},\"materialized\":{},\
             \"finalized_without_instance\":{},\"range_votes_sent\":{},\
             \"range_commits_sent\":{},\"range_fast_blocks_sent\":{},\
             \"range_commit_qcs_sent\":{}}}",
            stats.max_instances,
            stats.max_store,
            stats.materialized,
            stats.finalized_without_instance,
            stats.sent_votes,
            stats.sent_commits,
            stats.sent_fast_blocks,
            stats.sent_commit_qcs,
        )
    }
}

fn ms(delta: i128) -> f64 {
    delta as f64 / 1e6
}

fn signed(at: Timestamp, from: Timestamp) -> i128 {
    at.as_nanos() as i128 - from.as_nanos() as i128
}

// nearest rank
fn percentile(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    Some(sorted[rank.clamp(1, sorted.len()) - 1])
}

fn sorted(mut values: Vec<f64>) -> Vec<f64> {
    values.sort_by(f64::total_cmp);
    values
}

impl Report {
    /// The metrics of the run `recorder` observed; with `counter`, also the
    /// messages each node sent.
    pub fn new(spec: &RunSpec, recorder: &Recorder, counter: Option<&MessageCounter>) -> Self {
        let deadline_of = &spec.deadline_of;
        let judged_until = spec.end.saturating_sub_delta(TAIL);
        let steady = |slot: Slot| {
            let Some(window) = &spec.disturbance else {
                return true;
            };
            let deadline = deadline_of(slot);
            deadline < window.start.saturating_sub_delta(PRE) || deadline >= window.end + SETTLE
        };

        let safe = recorder.check_agreement();
        recorder.with(|records| {
            let mut nodes = Vec::new();
            let mut all_latencies = Vec::new();
            let mut all = NodeMetrics {
                node: "all".into(),
                sent: counter.map(|_| Sent::default()),
                ..Default::default()
            };
            for (node, record) in records {
                let last = record.finalized.keys().next_back().copied();
                let gaps = last.map_or(0, |last| {
                    (0..last.0)
                        .filter(|slot| !record.finalized.contains_key(&Slot(*slot)))
                        .count()
                });
                let latencies: Vec<f64> = record
                    .finalized
                    .iter()
                    .filter(|(slot, _)| steady(**slot))
                    .map(|(slot, finalized)| ms(signed(finalized.at, deadline_of(*slot))))
                    .collect();
                all_latencies.extend(latencies.iter().copied());
                let latencies = sorted(latencies);
                let finalized = record.finalized.values();
                let metrics = NodeMetrics {
                    node: format!("{node:?}"),
                    finalized: record.finalized.len(),
                    gaps,
                    closed_unfinalized: record.closed_unfinalized.len(),
                    positive_slots: finalized
                        .clone()
                        .filter(|finalized| finalized.positive_lanes() > 0)
                        .count(),
                    positive_lanes: finalized.clone().map(Finalized::positive_lanes).sum(),
                    fallbacks: finalized
                        .filter(|finalized| finalized.path == FinalizationPath::Fallback)
                        .count(),
                    declines: spec
                        .count_declines
                        .then(|| declines(record, deadline_of, spec.end)),
                    max_open: record.max_open,
                    sent: counter.map(|counter| counter.sent(node)),
                    latency_median: percentile(&latencies, 50.0),
                    latency_p99: percentile(&latencies, 99.0),
                };
                all.finalized += metrics.finalized;
                all.gaps += metrics.gaps;
                all.closed_unfinalized += metrics.closed_unfinalized;
                all.positive_slots += metrics.positive_slots;
                all.positive_lanes += metrics.positive_lanes;
                all.fallbacks += metrics.fallbacks;
                if let Some(declines) = metrics.declines {
                    *all.declines.get_or_insert(0) += declines;
                }
                all.max_open = all.max_open.max(metrics.max_open);
                if let (Some(all), Some(sent)) = (&mut all.sent, metrics.sent) {
                    all.consensus += sent.consensus;
                    all.da += sent.da;
                    all.after_gst += sent.after_gst;
                }
                nodes.push(metrics);
            }
            let all_latencies = sorted(all_latencies);
            all.latency_median = percentile(&all_latencies, 50.0);
            all.latency_p99 = percentile(&all_latencies, 99.0);

            let disturbance = spec.disturbance.as_ref().map(|window| {
                disturbance_metrics(spec, window, judged_until, records, all.latency_median)
            });

            Report {
                name: spec.name.clone(),
                params: spec.params.clone(),
                nodes,
                all,
                disturbance,
                safe,
                costs: None,
                extra: Vec::new(),
            }
        })
    }

    /// Adds the verification work since [`reset_costs`] and each node's
    /// range statistics.
    pub fn add_costs<C>(&mut self, swarm: &CadenceSwarm<Chorus, C>)
    where
        C: Conductor + 'static,
        C::Message: Clone,
        CadenceRuntime<Chorus, C>: Send,
        CadenceWireMsg<Chorus, C>: Send,
    {
        let mut costs = Costs {
            verify: verify_stats(),
            ..Costs::default()
        };
        let swarm = swarm.swarm();
        let mut ids = swarm.node_ids();
        ids.sort();
        for id in ids {
            let stats = swarm.with_node(&id, |node| node.runtime().range_stats());
            let all = &mut costs.all;
            all.sent_votes += stats.sent_votes;
            all.sent_commits += stats.sent_commits;
            all.sent_fast_blocks += stats.sent_fast_blocks;
            all.sent_commit_qcs += stats.sent_commit_qcs;
            all.finalized_without_instance += stats.finalized_without_instance;
            all.materialized += stats.materialized;
            all.max_instances = all.max_instances.max(stats.max_instances);
            all.max_store = all.max_store.max(stats.max_store);
            costs.nodes.push((format!("{id:?}"), stats));
        }
        self.costs = Some(costs);
    }

    /// Add a scenario-specific metric; `json` is its JSON value.
    pub fn extra(&mut self, key: impl Into<String>, json: impl Into<String>) {
        self.extra.push((key.into(), json.into()));
    }

    pub fn table(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(out, "== {} [{}]", self.name, self.params);
        let _ = writeln!(
            out,
            "{:<8} {:>6} {:>5} {:>6} {:>6} {:>6} {:>5} {:>5} {:>7} {:>8} {:>7} {:>8} {:>8} {:>8}",
            "node",
            "final",
            "gaps",
            "capskp",
            "posslt",
            "poslan",
            "fallb",
            "decl",
            "maxopen",
            "msgs",
            "da_msgs",
            "msgs_gst",
            "lat_med",
            "lat_p99"
        );
        let opt = |value: Option<f64>| value.map_or("-".into(), |value| format!("{value:.1}"));
        let count = |sent: Option<Sent>, of: fn(Sent) -> u64| {
            sent.map_or("-".into(), |sent| of(sent).to_string())
        };
        for metrics in self.nodes.iter().chain([&self.all]) {
            let _ = writeln!(
                out,
                "{:<8} {:>6} {:>5} {:>6} {:>6} {:>6} {:>5} {:>5} {:>7} {:>8} {:>7} {:>8} {:>8} {:>8}",
                metrics.node.chars().take(8).collect::<String>(),
                metrics.finalized,
                metrics.gaps,
                metrics.closed_unfinalized,
                metrics.positive_slots,
                metrics.positive_lanes,
                metrics.fallbacks,
                metrics
                    .declines
                    .map_or("-".into(), |value| value.to_string()),
                metrics.max_open,
                count(metrics.sent, |sent| sent.consensus),
                count(metrics.sent, |sent| sent.da),
                count(metrics.sent, |sent| sent.after_gst),
                opt(metrics.latency_median),
                opt(metrics.latency_p99),
            );
        }
        if let Some(d) = &self.disturbance {
            let _ = writeln!(
                out,
                "disturbance {:.0}..{:.0}ms: overdue_max={}ms overdue_missing={} \
                 recovery={} (bound {:.1}ms) episode_slots_nonempty={}/{}",
                d.start_ms,
                d.gst_ms,
                opt(d.overdue_max_ms),
                d.overdue_missing,
                d.recovery_ms
                    .map_or("never".into(), |value| format!("{value:.0}ms")),
                d.bound_ms,
                d.episode_slots_nonempty,
                d.episode_slots,
            );
        }
        if let Some(costs) = &self.costs {
            let v = &costs.verify;
            let _ = writeln!(
                out,
                "verify: pairings={} single={} aggregate={} max_msgs_per_aggregate={}",
                v.pairings, v.single_verifies, v.aggregate_verifies, v.max_distinct_messages,
            );
            for (node, r) in costs.nodes.iter().chain([&("all".to_string(), costs.all)]) {
                let _ = writeln!(
                    out,
                    "{:<8} instances_max={} store_max={} materialized={} range_finalized={} \
                     sent votes/commits/fast_blocks/commit_qcs={}/{}/{}/{}",
                    node.chars().take(8).collect::<String>(),
                    r.max_instances,
                    r.max_store,
                    r.materialized,
                    r.finalized_without_instance,
                    r.sent_votes,
                    r.sent_commits,
                    r.sent_fast_blocks,
                    r.sent_commit_qcs,
                );
            }
        }
        for (key, value) in &self.extra {
            let _ = writeln!(out, "{key}: {value}");
        }
        if let Err(violation) = &self.safe {
            let _ = writeln!(out, "SAFETY VIOLATION: {violation}");
        }
        out
    }

    pub fn json(&self) -> String {
        let num = |value: Option<f64>| value.map_or("null".into(), |value| format!("{value:.3}"));
        let count = |sent: Option<Sent>, of: fn(Sent) -> u64| {
            sent.map_or("null".into(), |sent| of(sent).to_string())
        };
        let node_json = |m: &NodeMetrics| {
            format!(
                "{{\"node\":\"{}\",\"finalized\":{},\"gaps\":{},\"closed_unfinalized\":{},\
                 \"positive_slots\":{},\"positive_lanes\":{},\"fallbacks\":{},\"declines\":{},\
                 \"max_open\":{},\"msgs_consensus\":{},\"msgs_da\":{},\"msgs_after_gst\":{},\
                 \"latency_median_ms\":{},\"latency_p99_ms\":{}}}",
                m.node,
                m.finalized,
                m.gaps,
                m.closed_unfinalized,
                m.positive_slots,
                m.positive_lanes,
                m.fallbacks,
                m.declines.map_or("null".into(), |value| value.to_string()),
                m.max_open,
                count(m.sent, |sent| sent.consensus),
                count(m.sent, |sent| sent.da),
                count(m.sent, |sent| sent.after_gst),
                num(m.latency_median),
                num(m.latency_p99),
            )
        };
        let nodes: Vec<String> = self.nodes.iter().map(node_json).collect();
        let disturbance = self.disturbance.as_ref().map_or("null".into(), |d| {
            format!(
                "{{\"start_ms\":{:.3},\"gst_ms\":{:.3},\"bound_ms\":{:.3},\"overdue_max_ms\":{},\
                 \"overdue_missing\":{},\"recovery_ms\":{},\"episode_slots\":{},\
                 \"episode_slots_nonempty\":{}}}",
                d.start_ms,
                d.gst_ms,
                d.bound_ms,
                num(d.overdue_max_ms),
                d.overdue_missing,
                num(d.recovery_ms),
                d.episode_slots,
                d.episode_slots_nonempty,
            )
        });
        let costs = self.costs.as_ref().map_or("null".into(), |costs| {
            let v = &costs.verify;
            let nodes: Vec<String> = costs
                .nodes
                .iter()
                .map(|(node, stats)| format!("\"{node}\":{}", Costs::json(stats)))
                .collect();
            format!(
                "{{\"pairings\":{},\"single_verifies\":{},\"aggregate_verifies\":{},\
                 \"max_messages_per_aggregate\":{},\"all\":{},\"nodes\":{{{}}}}}",
                v.pairings,
                v.single_verifies,
                v.aggregate_verifies,
                v.max_distinct_messages,
                Costs::json(&costs.all),
                nodes.join(","),
            )
        });
        format!(
            "{{\"scenario\":\"{}\",\"params\":\"{}\",\"safe\":{},\"all\":{},\"nodes\":[{}],\
             \"disturbance\":{},\"costs\":{},\"extra\":{{{}}}}}",
            self.name,
            self.params,
            self.safe.is_ok(),
            node_json(&self.all),
            nodes.join(","),
            disturbance,
            costs,
            self.extra
                .iter()
                .map(|(key, value)| format!("\"{key}\":{value}"))
                .collect::<Vec<_>>()
                .join(","),
        )
    }

    /// Print the table and append the JSON line to `$EVAL_OUT`, if set.
    pub fn emit(&self) {
        println!("{}", self.table());
        if let Ok(path) = std::env::var("EVAL_OUT") {
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .expect("EVAL_OUT is writable");
            file.write_all(format!("{}\n", self.json()).as_bytes())
                .expect("EVAL_OUT is writable");
        }
    }
}

// Slots with a deadline before `end` that the node had neither opened,
// finalized nor skipped (cap jump) by their deadline: a gate declined them.
// A slot opened exactly at its deadline participates.
fn declines(record: &NodeRecord, deadline_of: &dyn Fn(Slot) -> Timestamp, end: Timestamp) -> usize {
    let slots = (0..).map(Slot).take_while(|slot| deadline_of(*slot) < end);
    slots
        .filter(|slot| {
            let opened = record.opened.get(slot).copied();
            let finalized = record.finalized.get(slot).map(|finalized| finalized.at);
            let skipped = record.closed_unfinalized.get(slot).copied();
            let touched = [opened, finalized, skipped].into_iter().flatten().min();
            touched.is_none_or(|at| deadline_of(*slot) < at)
        })
        .count()
}

fn disturbance_metrics(
    spec: &RunSpec,
    window: &Range<Timestamp>,
    judged_until: Timestamp,
    records: &BTreeMap<NodeId, NodeRecord>,
    steady_median: Option<f64>,
) -> DisturbanceMetrics {
    let deadline_of = &spec.deadline_of;
    let (start, gst) = (window.start, window.end);
    let last_slot = records
        .values()
        .flat_map(|record| record.deadlines.keys().chain(record.finalized.keys()))
        .max()
        .copied()
        .unwrap_or(Slot(0));
    let slots = || (0..=last_slot.0).map(Slot);

    // the reference: what slots finalized entirely before the disturbance
    // took, falling back to the steady median
    let pre = sorted(
        records
            .values()
            .flat_map(|record| record.finalized.iter())
            .filter(|(_, finalized)| finalized.at < start)
            .map(|(slot, finalized)| ms(signed(finalized.at, deadline_of(*slot))))
            .collect(),
    );
    let reference = percentile(&pre, 50.0).or(steady_median).unwrap_or(0.0);
    let bound_ms = reference + spec.latency.as_nanos() as f64 / 1e6;

    let mut overdue_max_ms: Option<f64> = None;
    let mut overdue_missing = 0;
    for slot in slots().filter(|slot| deadline_of(*slot) < gst) {
        let deadline = deadline_of(slot);
        for record in records.values() {
            match record.finalized.get(&slot) {
                Some(finalized) if finalized.at >= start => {
                    // 0: finalized by GST
                    let late = ms(signed(finalized.at, gst.max(deadline)).max(0));
                    overdue_max_ms = Some(overdue_max_ms.map_or(late, |max| max.max(late)));
                }
                Some(_) => {}
                None if deadline >= start.saturating_sub_delta(PRE) => overdue_missing += 1,
                None => {}
            }
        }
    }

    // recovery: the first slot with D_s >= GST from which every judged slot
    // finalizes on every node within the bound
    let judged: Vec<Slot> = slots()
        .filter(|slot| deadline_of(*slot) >= gst && deadline_of(*slot) <= judged_until)
        .collect();
    let good = |slot: Slot| {
        records.values().all(|record| {
            record
                .finalized
                .get(&slot)
                .is_some_and(|finalized| ms(signed(finalized.at, deadline_of(slot))) <= bound_ms)
        })
    };
    let first_good_suffix = judged
        .iter()
        .rposition(|slot| !good(*slot))
        .map_or(Some(0), |bad| (bad + 1 < judged.len()).then_some(bad + 1));
    let recovery_ms = first_good_suffix.map(|index| {
        if index == 0 {
            0.0
        } else {
            ms(signed(deadline_of(judged[index]), gst))
        }
    });

    let in_episode: Vec<Slot> = slots()
        .filter(|slot| window.contains(&deadline_of(*slot)))
        .collect();
    let episode_slots_nonempty = in_episode
        .iter()
        .filter(|slot| {
            records.values().any(|record| {
                record
                    .finalized
                    .get(slot)
                    .is_some_and(|finalized| finalized.positive_lanes() > 0)
            })
        })
        .count();

    DisturbanceMetrics {
        start_ms: start.as_nanos() as f64 / 1e6,
        gst_ms: gst.as_nanos() as f64 / 1e6,
        bound_ms,
        overdue_max_ms,
        overdue_missing,
        recovery_ms,
        episode_slots: in_episode.len(),
        episode_slots_nonempty,
    }
}

#[cfg(test)]
mod tests {
    use monad_mcp_common::Lane;

    use super::*;
    use crate::{DaAnnouncement, mock_header, mock_payload};

    const TAU: TimestampDelta = TimestampDelta::from_millis(100);
    const GENESIS: Timestamp = Timestamp::from_millis(500);

    fn node(i: u64) -> NodeId {
        NodeId::dummy(i)
    }

    fn ms(millis: u64) -> Timestamp {
        Timestamp::from_millis(millis)
    }

    fn deadline_of(slot: Slot) -> Timestamp {
        GENESIS.checked_add_deltas(TAU, slot.0).unwrap()
    }

    fn pid(proposer: u64, slot: Slot) -> ProposalId {
        let (proposer, lane) = (node(proposer), Lane::new_unchecked(0));
        let payload = mock_payload(proposer, slot, lane);
        let header = mock_header(proposer, slot, lane, &payload);
        DaAnnouncement { lane, header }.pid()
    }

    fn opened(slot: u64) -> CadenceOutput<Chorus> {
        let slot = Slot(slot);
        let deadline = deadline_of(slot);
        CadenceOutput::Lifecycle(SlotLifecycle::Opened { slot, deadline })
    }

    fn completed(slot: u64) -> CadenceOutput<Chorus> {
        CadenceOutput::Lifecycle(SlotLifecycle::Completed { slot: Slot(slot) })
    }

    // finalize `slot` on `node`, `late` ms after its deadline, with the
    // pid of `proposer` (None: negative)
    fn finalize(recorder: &Recorder, node: NodeId, slot: u64, late: u64, proposer: Option<u64>) {
        let slot = Slot(slot);
        let finalized = Finalized {
            at: deadline_of(slot) + TimestampDelta::from_millis(late),
            path: FinalizationPath::Fast,
            pids: vec![proposer.map(|proposer| pid(proposer, slot))],
        };
        let mut records = recorder.0.lock().unwrap();
        records
            .entry(node)
            .or_default()
            .finalized
            .insert(slot, finalized);
    }

    fn spec(end: Timestamp, disturbance: Option<Range<Timestamp>>) -> RunSpec {
        RunSpec {
            name: "test".into(),
            params: "p=1".into(),
            deadline_of: Box::new(deadline_of),
            latency: TimestampDelta::from_millis(20),
            count_declines: false,
            disturbance,
            end,
        }
    }

    #[test]
    fn records_open_slots_and_cap_skips() {
        let recorder = Recorder::default();
        let mut observe = recorder.observer(node(0));
        for slot in 0..4 {
            observe(ms(100 * slot), &opened(slot));
        }
        observe(ms(500), &completed(0));
        let cap = SlotLifecycle::CapAdvance { cap: Slot(6) };
        observe(ms(600), &CadenceOutput::Lifecycle(cap));
        recorder.with(|records| {
            let record = &records[&node(0)];
            assert_eq!(record.max_open, 4);
            assert!(record.open.is_empty());
            assert_eq!(record.cap, Some(Slot(6)));
            // nothing finalized locally: every slot below the cap was skipped
            let skipped: Vec<u64> = record
                .closed_unfinalized
                .keys()
                .map(|slot| slot.0)
                .collect();
            assert_eq!(skipped, [0, 1, 2, 3, 4, 5]);
            let series: Vec<usize> = record.open_series.iter().map(|(_, open)| *open).collect();
            assert_eq!(series, [1, 2, 3, 4, 3, 0]);
        });
    }

    #[test]
    fn agreement() {
        let recorder = Recorder::default();
        finalize(&recorder, node(0), 0, 10, Some(1));
        finalize(&recorder, node(1), 0, 20, Some(1));
        finalize(&recorder, node(1), 1, 20, None);
        assert_eq!(recorder.check_agreement(), Ok(()));
        finalize(&recorder, node(0), 1, 10, Some(2));
        assert!(recorder.check_agreement().is_err());
    }

    #[test]
    fn report_counts_finalizations_and_latency() {
        let recorder = Recorder::default();
        // node 0 misses slot 1; latencies 10, 20 and 30 ms
        finalize(&recorder, node(0), 0, 10, Some(0));
        finalize(&recorder, node(0), 2, 30, None);
        finalize(&recorder, node(1), 0, 20, Some(0));
        let report = Report::new(&spec(ms(5_000), None), &recorder, None);
        assert_eq!(report.safe, Ok(()));
        let (first, all) = (&report.nodes[0], &report.all);
        assert_eq!(
            (first.finalized, first.gaps, first.positive_slots),
            (2, 1, 1)
        );
        assert_eq!((all.finalized, all.gaps, all.positive_lanes), (3, 1, 2));
        assert_eq!(all.latency_median, Some(20.0));
        assert_eq!(all.latency_p99, Some(30.0));
        // no counter: no message counts
        assert!(all.sent.is_none());
        assert!(report.json().contains("\"msgs_consensus\":null"));
        assert!(report.table().starts_with("== test [p=1]"));
    }

    #[test]
    fn report_includes_the_message_counts() {
        let recorder = Recorder::default();
        // registers the node
        let _observer = recorder.observer(node(0));
        let counter = MessageCounter::default();
        let report = Report::new(&spec(ms(5_000), None), &recorder, Some(&counter));
        assert_eq!(report.all.sent.map(|sent| sent.consensus), Some(0));
        assert!(report.json().contains("\"msgs_consensus\":0"));
    }

    #[test]
    fn report_measures_the_recovery_after_a_disturbance() {
        let recorder = Recorder::default();
        // deadlines at 500 + 100 s ms, a disturbance over 1000..2000 ms.
        // Before it, slots finalize 10 ms late; slots 5..=14 (deadline in
        // the disturbance) at 2050 ms; then slots 15..=17 50 ms late (beyond
        // the bound, 10 + 20 ms) and the others 10 ms late.
        for slot in 0..5 {
            finalize(&recorder, node(0), slot, 10, Some(0));
        }
        for slot in 5..15 {
            let late = 2_050 - deadline_of(Slot(slot)).as_nanos() as u64 / 1_000_000;
            finalize(&recorder, node(0), slot, late, Some(0));
        }
        for slot in 15..18 {
            finalize(&recorder, node(0), slot, 50, Some(0));
        }
        for slot in 18..70 {
            finalize(&recorder, node(0), slot, 10, Some(0));
        }
        let spec = spec(ms(7_000), Some(ms(1_000)..ms(2_000)));
        let report = Report::new(&spec, &recorder, None);
        let disturbance = report.disturbance.expect("a disturbance");
        assert_eq!(disturbance.bound_ms, 30.0);
        assert_eq!(disturbance.overdue_max_ms, Some(50.0));
        assert_eq!(disturbance.overdue_missing, 0);
        // slot 18, deadline 2300 ms, starts the suffix within the bound
        assert_eq!(disturbance.recovery_ms, Some(300.0));
        assert_eq!(disturbance.episode_slots, 10);
        assert_eq!(disturbance.episode_slots_nonempty, 10);
    }
}
