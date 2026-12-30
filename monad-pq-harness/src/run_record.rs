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
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    fmt,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::Duration,
};

use hdrhistogram::Histogram;
use monad_mcp_ledger::Hash;
use monad_pq_api::{CommitPath, Entry, Metablock, Slot, chain_sync::BlockEntry};
use monad_pq_coda::View;
use serde::Serialize;

use crate::{
    configgen::LATE_TOLERANCE,
    files::Tear,
    fragment_attack::{AttackTicks, Poisoned},
    host::{Burst, Releases, Unreleased},
    offset::Offset,
    recorder::VoteKey,
    rules::{Count, TIMER_RESOLUTION, release_gate},
    scenario::{Change, PersistLog, WireAction, WireScope},
    telemetry::CanaryReport,
};

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PathMix {
    pub fast: u64,
    pub coda: u64,
    pub gadget: u64,
    pub chain_sync: u64,
    pub coda_rate: f64,
    pub gadget_rate: f64,
    pub chain_sync_rate: f64,
}

impl PathMix {
    pub fn of(paths: impl IntoIterator<Item = CommitPath>) -> Self {
        let (mut fast, mut coda, mut gadget, mut chain_sync) = (0, 0, 0, 0);
        for path in paths {
            match path {
                CommitPath::Fast => fast += 1,
                CommitPath::Coda => coda += 1,
                CommitPath::HaltingGadget => gadget += 1,
                CommitPath::ChainSync => chain_sync += 1,
            }
        }
        let total = (fast + coda + gadget + chain_sync).max(1) as f64;
        Self {
            fast,
            coda,
            gadget,
            chain_sync,
            coda_rate: coda as f64 / total,
            gadget_rate: gadget as f64 / total,
            chain_sync_rate: chain_sync as f64 / total,
        }
    }

    pub fn total(&self) -> u64 {
        self.fast + self.coda + self.gadget + self.chain_sync
    }
}

impl fmt::Display for PathMix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Fast {} Coda {} HaltingGadget {} ChainSync {} (coda_rate {:.3}, gadget_rate {:.3}, \
             chain_sync_rate {:.3})",
            self.fast,
            self.coda,
            self.gadget,
            self.chain_sync,
            self.coda_rate,
            self.gadget_rate,
            self.chain_sync_rate
        )
    }
}

pub(crate) fn all_excluded(metablock: &Metablock) -> bool {
    metablock.iter().all(|entry| *entry == Entry::Excluded)
}

#[derive(Debug)]
pub(crate) struct Equivocated {
    pub slot: Slot,
    pub kind: &'static str,
    pub view: View,
    pub sent: usize,
    pub within_persist: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct OwnVote {
    pub key: VoteKey,
    pub value: usize,
    pub incarnation: u32,
    pub at: Offset,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct TornTail {
    pub incarnation: u32,
    pub log: PersistLog,
    pub dropped: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct TornLog {
    pub incarnation: u32,
    pub log: PersistLog,
    pub tear: Tear,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum NodeFailure {
    ReemittedDifferently(Slot),
    OutOfOrder { slot: Slot, after: Slot },
    CommittedTwiceDifferently(Slot),
    Panicked { thread: String, message: String },
    EndedEarly,
    Exited(String),
    Host(String),
}

pub(crate) fn late_unmeasured(late: Duration) -> Option<String> {
    (late > LATE_TOLERANCE).then(|| {
        format!("an injection or tx ran {late:?} late, past the {LATE_TOLERANCE:?} tolerance")
    })
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ReleaseLag {
    pub baseline: Duration,
    pub probes: u64,
    pub p50: Duration,
    pub p99: Duration,
    pub max: Duration,
    pub per_item_p99: Duration,
    pub bursts: u64,
    pub burst_items: u64,
    pub wake_max: Duration,
    pub last_send_max: Duration,
    pub released: u64,
    pub due_before_end: u64,
    pub not_due_by_end: u64,
}

impl ReleaseLag {
    pub(crate) fn of(releases: &Releases, unreleased: Unreleased) -> Self {
        let at = |histogram: &Histogram<u64>, quantile| {
            Duration::from_nanos(histogram.value_at_quantile(quantile))
        };
        let baseline = at(&releases.idle, 0.99).max(TIMER_RESOLUTION);
        let excess = |raw: Duration| raw.saturating_sub(baseline);
        let worst = |of: fn(&Burst) -> Duration| {
            excess(releases.bursts.iter().map(of).max().unwrap_or_default())
        };
        Self {
            baseline,
            probes: releases.idle.len(),
            p50: excess(at(&releases.single, 0.5)),
            p99: excess(at(&releases.single, 0.99)),
            max: excess(Duration::from_nanos(releases.single.max())),
            per_item_p99: excess(at(&releases.lag, 0.99)),
            bursts: releases.bursts.len() as u64,
            burst_items: releases.bursts.iter().map(|burst| burst.items).sum(),
            wake_max: worst(|burst| burst.wake),
            last_send_max: worst(|burst| burst.last),
            released: releases.lag.len(),
            due_before_end: unreleased.due_before_end,
            not_due_by_end: unreleased.not_due_by_end,
        }
    }

    pub(crate) fn print(&self, host: &str) {
        println!(
            "  {host} release lag over idle baseline {:?} ({} probes): single p50 {:?} p99 {:?} max \
             {:?}; {} bursts ({} items) wake-late max {:?} last-send max {:?}; per-item p99 {:?}; \
             released {}, held at end {} ({} due before it)",
            self.baseline,
            self.probes,
            self.p50,
            self.p99,
            self.max,
            self.bursts,
            self.burst_items,
            self.wake_max,
            self.last_send_max,
            self.per_item_p99,
            self.released,
            self.due_before_end + self.not_due_by_end,
            self.due_before_end
        );
    }

    pub(crate) fn unmeasured(&self, delta: Duration) -> Vec<String> {
        let bound = release_gate(delta);
        let mut reasons = Vec::new();
        if self.baseline > bound {
            reasons.push(format!(
                "the release timer's idle baseline was {:?}, past the {bound:?} bound (max({:?}, \
                 Δ/20)), so release lateness under it is unmeasured",
                self.baseline, TIMER_RESOLUTION
            ));
        }
        if self.p99 > bound {
            reasons.push(format!(
                "delayed datagrams were released {:?} past their time over the idle timer \
                 baseline of {:?} at p99, past the {bound:?} bound (max({:?}, Δ/20))",
                self.p99, self.baseline, TIMER_RESOLUTION
            ));
        }
        if self.wake_max > bound {
            reasons.push(format!(
                "a burst of held datagrams sent one {:?} after it was both due and next in line, over \
                 the idle timer baseline of {:?}, past the {bound:?} bound (max({:?}, Δ/20))",
                self.wake_max, self.baseline, TIMER_RESOLUTION
            ));
        }
        if self.last_send_max > delta / 4 {
            reasons.push(format!(
                "a burst of held datagrams sent its last {:?} past its time over the idle timer \
                 baseline of {:?}, past the {:?} bound (Δ/4)",
                self.last_send_max,
                self.baseline,
                delta / 4
            ));
        }
        if self.due_before_end > 0 {
            reasons.push(format!(
                "{} delayed datagrams were due before the run's end but never released",
                self.due_before_end
            ));
        }
        let held = self.due_before_end + self.not_due_by_end;
        if self.released == 0 && held > 0 {
            reasons.push(format!(
                "{held} datagrams were delayed but none was released"
            ));
        }
        reasons
    }
}

pub(crate) fn ran_late(change: &Change, at: Offset, late: Duration) -> Option<NodeFailure> {
    (late > LATE_TOLERANCE).then(|| {
        NodeFailure::Host(format!(
            "its {change:?} scheduled at {at:?} ran {late:?} late, past the {LATE_TOLERANCE:?} \
             tolerance"
        ))
    })
}

pub(crate) fn never_ran(change: &Change, at: Offset) -> NodeFailure {
    NodeFailure::Host(format!(
        "its {change:?} scheduled at {at:?} never ran before the run ended"
    ))
}

impl NodeFailure {
    pub(crate) fn panicked(thread: String, message: String, harness: bool, up: bool) -> Self {
        match (harness, up) {
            (true, _) => Self::Host(format!(
                "panicked in the transport port or harness code, on thread {thread}: {message}"
            )),
            (false, false) => Self::Host(format!(
                "panicked before it was up (node boot or harness), on thread {thread}: {message}"
            )),
            (false, true) => Self::Panicked { thread, message },
        }
    }
}

impl fmt::Display for NodeFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReemittedDifferently(slot) => {
                write!(f, "slot {} re-emitted differently", slot.0)
            }
            Self::OutOfOrder { slot, after } => {
                write!(
                    f,
                    "slot {} emitted out of order, after slot {}",
                    slot.0, after.0
                )
            }
            Self::CommittedTwiceDifferently(slot) => {
                write!(f, "slot {} committed twice differently", slot.0)
            }
            Self::Panicked { thread, message } => {
                write!(f, "panicked on thread {thread}: {message}")
            }
            Self::EndedEarly => f.write_str("its node future returned before the run stopped it"),
            Self::Exited(status) => {
                write!(f, "its process exited ({status}) before the run stopped it")
            }
            Self::Host(why) => write!(f, "host: {why}"),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct HubCounts {
    pub queue_full: u64,
    pub to_down_before_end: u64,
    pub to_down_after_end: u64,
    pub after_quiesce: u64,
    pub to_scheduled_down: u64,
    pub unaddressed: u64,
    pub copies: u64,
}

impl fmt::Display for HubCounts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "queue_full {}, to a down node {} before the run's end and {} after, {} while the \
             schedule had it down, unaddressed {}, after the quiesce {}",
            self.queue_full,
            self.to_down_before_end,
            self.to_down_after_end,
            self.to_scheduled_down,
            self.unaddressed,
            self.after_quiesce
        )
    }
}

#[derive(Debug, Default)]
pub(crate) struct RunRecord {
    pub blocks: BTreeMap<Slot, BlockEntry>,
    pub commits: BTreeMap<Slot, Metablock>,
    pub decided: Vec<(Slot, Offset, CommitPath)>,
    pub anchors: Vec<(u32, Slot)>,
    pub own_votes: Vec<OwnVote>,
    pub boots: BTreeMap<u32, Offset>,
    pub lost_persist_at: Vec<u32>,
    pub equivocations: Vec<Equivocated>,
    pub txs: Vec<(Slot, Hash)>,
    pub forwards: BTreeMap<Hash, BTreeSet<u64>>,
    pub torn_tails: Vec<TornTail>,
    pub tears: Vec<TornLog>,
    pub crashes: u32,
    pub restarts: u32,
    pub failures: Vec<NodeFailure>,
    pub hub: Option<HubCounts>,
    pub copies: u64,
    pub unseen_votes: Option<String>,
}

impl RunRecord {
    pub(crate) fn path_mix(&self) -> PathMix {
        PathMix::of(self.decided.iter().map(|(.., path)| *path))
    }

    pub(crate) fn own_vote_keys(&self) -> u64 {
        let keys: BTreeSet<VoteKey> = self.own_votes.iter().map(|vote| vote.key).collect();
        keys.len() as u64
    }

    pub(crate) fn path_mix_between(&self, window: Range<Offset>) -> PathMix {
        let decided = self.decided.iter();
        PathMix::of(
            decided
                .filter(|(_, at, _)| window.contains(at))
                .map(|(.., path)| *path),
        )
    }
}

#[derive(Debug)]
pub(crate) struct RunRecords {
    pub nodes: Vec<RunRecord>,
    pub wire_counts: Vec<Count>,
    pub injected: Vec<InjectCount>,
    pub fragments: Vec<FragmentCount>,
    pub txs_delivered: Vec<Vec<bool>>,
    pub double_votes: Vec<Option<u64>>,
    pub unmeasured: Vec<String>,
    pub canary: Vec<Option<CanaryReport>>,
    pub host_probe: Option<CanaryReport>,
}

pub struct RunView<'a> {
    records: &'a RunRecords,
    wire_rules: &'a [WireScope],
}

thread_local! {
    static VIEW_PANICKED: Cell<bool> = const { Cell::new(false) };
}

struct InView;

impl Drop for InView {
    fn drop(&mut self) {
        if thread::panicking() {
            VIEW_PANICKED.set(true);
        }
    }
}

pub(crate) fn view_panicked() -> bool {
    VIEW_PANICKED.replace(false)
}

impl<'a> RunView<'a> {
    pub(crate) fn new(records: &'a RunRecords, wire_rules: &'a [WireScope]) -> Self {
        Self {
            records,
            wire_rules,
        }
    }

    pub fn nodes(&self) -> u64 {
        let _in_view = InView;
        self.records.nodes.len() as u64
    }

    pub fn committed_txs(&self, node: u64) -> &'a [(Slot, Hash)] {
        let _in_view = InView;
        &self.records.node(node).txs
    }

    pub fn delivered(&self, op: usize) -> u64 {
        let _in_view = InView;
        self.records.injected[op].delivered
    }

    pub fn accepted(&self, op: usize) -> Option<u64> {
        let _in_view = InView;
        self.records.injected[op].accepted
    }

    pub fn commits(&self, node: u64) -> impl Iterator<Item = (Slot, Offset)> + 'a {
        let _in_view = InView;
        let decided = self.records.node(node).decided.iter();
        decided.map(|(slot, at, _)| (*slot, *at))
    }

    pub fn commit_paths(&self, node: u64) -> impl Iterator<Item = (Slot, CommitPath)> + 'a {
        let _in_view = InView;
        let decided = self.records.node(node).decided.iter();
        decided.map(|(slot, _, path)| (*slot, *path))
    }

    pub fn acted(&self, op: usize, action: WireAction) -> u64 {
        let _in_view = InView;
        self.wire_count(op, action).acted
    }

    pub fn overtakes(&self, op: usize) -> u64 {
        let _in_view = InView;
        self.wire_count(op, WireAction::Delay).overtakes
    }

    fn wire_count(&self, op: usize, action: WireAction) -> &'a Count {
        let written = self
            .wire_rules
            .iter()
            .zip(&self.records.wire_counts)
            .filter(|(scope, _)| !scope.hatch);
        let ops = written.clone().map(|(scope, _)| scope.op + 1).max();
        let actions: Vec<(WireAction, &'a Count)> = written
            .filter(|(scope, _)| scope.op == op)
            .map(|(scope, count)| (scope.action, count))
            .collect();
        if actions.is_empty() {
            panic!("no wire op {op}; the scenario wrote {}", ops.unwrap_or(0));
        }
        match actions.iter().find(|(acted, _)| *acted == action) {
            Some((_, count)) => count,
            None => panic!(
                "wire op {op} has no {action:?} rule; its rules are {:?}",
                actions.iter().map(|(action, _)| action).collect::<Vec<_>>()
            ),
        }
    }

    pub fn copies(&self, node: u64) -> u64 {
        let _in_view = InView;
        self.records.node(node).copies
    }

    pub fn booted(&self, node: u64, incarnation: u32) -> Option<Offset> {
        let _in_view = InView;
        self.records.node(node).boots.get(&incarnation).copied()
    }
}

#[derive(Clone, Default)]
pub(crate) struct InjectCounters {
    pub delivered: Arc<AtomicU64>,
    pub accepted: Arc<AtomicU64>,
}

pub(crate) fn delivered_flags(sends: &[Vec<InjectCounters>]) -> Vec<Vec<bool>> {
    let delivered = |counters: &InjectCounters| counters.delivered.load(Ordering::Relaxed) > 0;
    sends
        .iter()
        .map(|op| op.iter().map(delivered).collect())
        .collect()
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct InjectCount {
    pub delivered: u64,
    pub accepted: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct FragmentCount {
    pub ticks: AttackTicks,
    pub claimed_incarnation: u32,
    pub poisoned: Poisoned,
    pub activated_at: BTreeMap<u64, u64>,
    pub arrived: u64,
    pub reassembled: u64,
}

impl RunRecords {
    pub(crate) fn node(&self, node: u64) -> &RunRecord {
        &self.nodes[usize::try_from(node).expect("a node index")]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host::hold_histogram;

    #[test]
    fn one_late_burst_among_many_on_time_delays_is_unmeasured() {
        let (mut lag, mut single) = (hold_histogram(), hold_histogram());
        let on_time = Duration::from_micros(100).as_nanos() as u64;
        lag.record_n(on_time, 10_000).expect("in bounds");
        single.record_n(on_time, 10_000).expect("in bounds");
        let late = Duration::from_millis(20);
        lag.record_n(late.as_nanos() as u64, 50).expect("in bounds");
        let releases = Releases {
            lag,
            single,
            bursts: vec![Burst {
                wake: late,
                last: late + Duration::from_millis(1),
                items: 50,
            }],
            idle: hold_histogram(),
        };
        let delta = Duration::from_millis(100);
        let lag = ReleaseLag::of(&releases, Unreleased::default());
        assert!(lag.per_item_p99 <= delta / 20);
        let reasons = lag.unmeasured(delta);
        assert_eq!(reasons.len(), 1, "{reasons:?}");
        assert!(reasons[0].contains("next in line"), "{reasons:?}");
    }
}
