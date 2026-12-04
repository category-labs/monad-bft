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

//! An evaluation harness for Cadence scenarios, independent of the
//! conductor:
//!
//! * [`PartialSync`], a network model with asynchrony episodes: a message
//!   sent on an affected link during an episode is held until the episode
//!   ends (partial synchrony with GST = the episode's end), or dropped. It
//!   counts the messages sent. A global stall is one delay episode over all
//!   links.
//! * [`Recorder`], which observes every [`CadenceOutput`] of every node
//!   (wire it with [`CadenceSwarmBuilder::observe_outputs`]).
//! * [`Report`], the metrics of one run: printed as a table, and appended as
//!   one JSON line to the file named by `EVAL_OUT`, if set.
//!
//! [`CadenceSwarmBuilder::observe_outputs`]: crate::CadenceSwarmBuilder::observe_outputs

use std::{
    any::Any,
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    io::Write as _,
    ops::Range,
    sync::{Arc, Mutex},
    time::Duration,
};

use monad_mcp_cadence::stub::{
    CadenceOutput,
    slot::chorus::{Chorus, SlotFinalization},
    types::ProposalId,
};
use monad_mcp_common::{
    FinalizationPath, Slot, SlotLifecycle, Timestamp, TimestampDelta, stub::NodeId,
};
use monad_sim_swarm::{Link, Network, NetworkModel, SenderModel};
use rand::Rng;
use rand_chacha::ChaChaRng;

use crate::{
    node::{SimMessage, time_of, to_timestamp},
    swarm::OutputObserver,
};

// ---------------------------------------------------------------------------
// Network

/// One-way latency of a link.
#[derive(Clone, Copy, Debug)]
pub enum Latency {
    Constant(Duration),
    /// uniform in `min..=max`, sampled per message
    Uniform { min: Duration, max: Duration },
}

impl Latency {
    fn sample(&self, rng: &mut ChaChaRng) -> Duration {
        match *self {
            Self::Constant(latency) => latency,
            Self::Uniform { min, max } => rng.gen_range(min..=max),
        }
    }

    fn min(&self) -> Duration {
        match *self {
            Self::Constant(latency) => latency,
            Self::Uniform { min, .. } => min,
        }
    }

    fn describe(&self) -> String {
        match self {
            Self::Constant(latency) => format!("{}ms", latency.as_millis()),
            Self::Uniform { min, max } => {
                format!("U({}..{})ms", min.as_millis(), max.as_millis())
            }
        }
    }
}

/// The links an episode affects.
#[derive(Clone, Debug)]
pub enum Scope {
    All,
    /// links with an endpoint in the set (both directions)
    Nodes(BTreeSet<NodeId>),
}

impl Scope {
    fn affects(&self, from: &NodeId, to: &NodeId) -> bool {
        match self {
            Self::All => true,
            Self::Nodes(nodes) => nodes.contains(from) || nodes.contains(to),
        }
    }
}

/// What an episode does to the messages it affects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effect {
    /// held, then delivered one latency after the episode ends (plus the
    /// network's release spread, if any)
    Delay,
    /// lost (the sim has no re-sends)
    Drop,
}

/// A period of asynchrony: messages sent during `window` on a link in
/// `scope`. The window's end is the GST of a delay episode.
#[derive(Clone, Debug)]
pub struct Episode {
    pub window: Range<Timestamp>,
    pub scope: Scope,
    pub effect: Effect,
}

/// What a tamper rule does to one message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tampering {
    /// lost
    Drop,
    /// delivered no earlier than this time (nor earlier than without it)
    HoldUntil(Timestamp),
}

/// A per-message rule of a [`PartialSync`] network: given the link's
/// endpoints, the send time and the message (a `&SimMessage<M>`, to be
/// downcast), what to do with it, if anything. Applied after the episodes,
/// never to a node's messages to itself.
pub type TamperFn =
    Arc<dyn Fn(&NodeId, &NodeId, Timestamp, &dyn Any) -> Option<Tampering> + Send + Sync>;

/// Messages sent by one node, counted when they go on the wire (dropped ones
/// included); a node's messages to itself are not counted.
#[derive(Clone, Copy, Default, Debug)]
pub struct Sent {
    pub consensus: u64,
    pub da: u64,
    /// of all of them, those sent at or after the last episode's end (GST)
    pub after_gst: u64,
}

/// The shared message counter of a [`PartialSync`] network.
#[derive(Clone, Default)]
pub struct MessageCounter(Arc<Mutex<BTreeMap<NodeId, Sent>>>);

impl MessageCounter {
    pub fn sent(&self, node: &NodeId) -> Sent {
        let counts = self.0.lock().expect("not poisoned");
        counts.get(node).copied().unwrap_or_default()
    }

    fn record<M>(&self, from: NodeId, message: &SimMessage<M>, after_gst: bool) {
        let mut counts = self.0.lock().expect("not poisoned");
        let sent = counts.entry(from).or_default();
        match message {
            SimMessage::Cadence(_) => sent.consensus += 1,
            SimMessage::Da(_) => sent.da += 1,
        }
        sent.after_gst += u64::from(after_gst);
    }
}

/// A partially synchronous network: a base latency, optionally slower
/// inbound links of some nodes, and asynchrony [`Episode`]s.
#[derive(Clone)]
pub struct PartialSync {
    latency: Latency,
    inbound: BTreeMap<NodeId, Latency>,
    episodes: Vec<Episode>,
    // a held message is released at GST + latency + U(0, spread)
    release_spread: Option<Duration>,
    tampers: Vec<(String, TamperFn)>,
    counter: MessageCounter,
}

impl PartialSync {
    pub fn new(latency: Latency) -> Self {
        Self {
            latency,
            inbound: BTreeMap::new(),
            episodes: Vec::new(),
            release_spread: None,
            tampers: Vec::new(),
            counter: MessageCounter::default(),
        }
    }

    /// Messages to `node` from other nodes take `latency` instead.
    pub fn slow_inbound(mut self, node: NodeId, latency: Latency) -> Self {
        self.inbound.insert(node, latency);
        self
    }

    pub fn episode(mut self, episode: Episode) -> Self {
        self.episodes.push(episode);
        self
    }

    /// A message held by a delay episode arrives at GST + latency + U(0,
    /// `spread`), sampled per message, instead of all at GST + latency in
    /// send order.
    pub fn spread_release(mut self, spread: Duration) -> Self {
        self.release_spread = Some(spread);
        self
    }

    /// Add a per-message rule (see [`TamperFn`]); `label` goes into the
    /// description.
    pub fn tamper(
        mut self,
        label: impl Into<String>,
        rule: impl Fn(&NodeId, &NodeId, Timestamp, &dyn Any) -> Option<Tampering>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.tampers.push((label.into(), Arc::new(rule)));
        self
    }

    pub fn episodes(&self) -> &[Episode] {
        &self.episodes
    }

    pub fn counter(&self) -> MessageCounter {
        self.counter.clone()
    }

    pub fn describe(&self) -> String {
        let mut out = format!("latency={}", self.latency.describe());
        for (node, latency) in &self.inbound {
            let _ = write!(out, " inbound[{node:?}]={}", latency.describe());
        }
        if let Some(spread) = self.release_spread {
            let _ = write!(out, " release+U(0..{})ms", spread.as_millis());
        }
        for (label, _) in &self.tampers {
            let _ = write!(out, " tamper[{label}]");
        }
        out
    }

    pub fn into_network<M: Send + 'static>(self) -> Network<NodeId, SimMessage<M>> {
        Network::custom(self)
    }

    fn link_latency(&self, to: &NodeId) -> &Latency {
        self.inbound.get(to).unwrap_or(&self.latency)
    }

    // the delay of one message sent on `link`, None if it is dropped
    fn delay(
        &self,
        link: &Link<NodeId>,
        message: &dyn Any,
        rng: &mut ChaChaRng,
    ) -> Option<Duration> {
        let latency = self.link_latency(&link.to).sample(rng);
        // a node's messages to itself never cross the network
        if link.from == link.to {
            return Some(latency);
        }
        let mut arrival = link.now + latency;
        for episode in &self.episodes {
            let window = time_of(episode.window.start)..time_of(episode.window.end);
            if !window.contains(&link.now) || !episode.scope.affects(&link.from, &link.to) {
                continue;
            }
            match episode.effect {
                Effect::Drop => return None,
                Effect::Delay => {
                    let mut release = window.end + latency;
                    if let Some(spread) = self.release_spread {
                        release += rng.gen_range(Duration::ZERO..=spread);
                    }
                    arrival = arrival.max(release);
                }
            }
        }
        let sent = to_timestamp(link.now);
        for (_, rule) in &self.tampers {
            match rule(&link.from, &link.to, sent, message) {
                None => {}
                Some(Tampering::Drop) => return None,
                Some(Tampering::HoldUntil(at)) => arrival = arrival.max(time_of(at)),
            }
        }
        Some(arrival.abs_diff(link.now))
    }

    // the end of the last episode
    fn gst(&self) -> Option<Timestamp> {
        self.episodes.iter().map(|episode| episode.window.end).max()
    }
}

impl<M: Send + 'static> NetworkModel<NodeId, SimMessage<M>> for PartialSync {
    fn sender(&self, _from: &NodeId) -> Box<dyn SenderModel<NodeId, SimMessage<M>>> {
        Box::new(self.clone())
    }

    fn min_delay(&self, _from: &NodeId, to: &NodeId) -> Duration {
        self.link_latency(to).min()
    }
}

impl<M: Send + 'static> SenderModel<NodeId, SimMessage<M>> for PartialSync {
    fn deliveries(
        &mut self,
        link: &Link<NodeId>,
        message: &SimMessage<M>,
        rng: &mut ChaChaRng,
    ) -> Vec<Duration> {
        if link.from != link.to {
            let after_gst = self.gst().is_some_and(|gst| link.now >= time_of(gst));
            self.counter.record(link.from, message, after_gst);
        }
        self.delay(link, message as &dyn Any, rng)
            .into_iter()
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Recording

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
        records.lock().expect("not poisoned").entry(node).or_default();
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
    /// count declines: slots whose deadline passed before the node opened,
    /// finalized or skipped them (meaningful for a declining conductor)
    pub count_declines: bool,
    /// the nominal one-way latency: the slack of the recovery bound
    pub latency: TimestampDelta,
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
    pub sent: Sent,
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
    /// scenario-specific metrics: (key, JSON value)
    pub extra: Vec<(String, String)>,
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
    pub fn new(spec: &RunSpec, recorder: &Recorder, counter: &MessageCounter) -> Self {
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
                    sent: counter.sent(node),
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
                all.sent.consensus += metrics.sent.consensus;
                all.sent.da += metrics.sent.da;
                all.sent.after_gst += metrics.sent.after_gst;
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
                extra: Vec::new(),
            }
        })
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
                metrics.declines.map_or("-".into(), |value| value.to_string()),
                metrics.max_open,
                metrics.sent.consensus,
                metrics.sent.da,
                metrics.sent.after_gst,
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
                m.sent.consensus,
                m.sent.da,
                m.sent.after_gst,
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
        format!(
            "{{\"scenario\":\"{}\",\"params\":\"{}\",\"safe\":{},\"all\":{},\"nodes\":[{}],\
             \"disturbance\":{},\"extra\":{{{}}}}}",
            self.name,
            self.params,
            self.safe.is_ok(),
            node_json(&self.all),
            nodes.join(","),
            disturbance,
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
// finalized nor skipped (cap jump) by their deadline: the gate declined them.
// A slot opened exactly at its deadline participates.
fn declines(
    record: &NodeRecord,
    deadline_of: &dyn Fn(Slot) -> Timestamp,
    end: Timestamp,
) -> usize {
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
            record.finalized.get(&slot).is_some_and(|finalized| {
                ms(signed(finalized.at, deadline_of(slot))) <= bound_ms
            })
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
