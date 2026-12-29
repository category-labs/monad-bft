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
    collections::{BTreeMap, VecDeque},
    convert::identity,
    fmt,
    future::pending,
    path::Path,
    time::{Duration, Instant},
};

use hdrhistogram::Histogram;
use monad_pq_net::wire::WireMessage;
use monad_pq_node::{
    NodeStores,
    config::Config,
    harness::{Clock, HarnessOptions, HarnessTransport},
    router::NodeRouter,
};
use tokio::sync::Notify;

use crate::{
    behavior::{Behavior, Lowered},
    files,
    observe::{Observed, RunLog},
    offset::{Offset, WallClock},
    recorder::Recorder,
    rules::{Action, LiveBoard},
    run_record::{NodeFailure, never_ran, ran_late},
    scenario::{Change, Needs, Persist, PersistLog, Scenario},
    select::Selection,
    tap::{Observer, Tap},
};

const IDLE_PROBE: Duration = Duration::from_millis(10);

pub(crate) struct Releases {
    pub lag: Histogram<u64>,
    pub single: Histogram<u64>,
    pub bursts: Vec<Burst>,
    pub idle: Histogram<u64>,
}

pub(crate) struct Burst {
    pub wake: Duration,
    pub last: Duration,
    pub items: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Unreleased {
    pub due_before_end: u64,
    pub not_due_by_end: u64,
}

impl Unreleased {
    pub(crate) fn of(due: impl IntoIterator<Item = Instant>, end: Instant) -> Self {
        let mut unreleased = Self::default();
        for at in due {
            match at < end {
                true => unreleased.due_before_end += 1,
                false => unreleased.not_due_by_end += 1,
            }
        }
        unreleased
    }
}

pub(crate) trait Releaser {
    type Item;

    fn next_wake(&self) -> Option<Instant>;

    fn due(&self, by: Instant) -> Vec<(Instant, (Option<Offset>, Self::Item))>;

    fn release(&self, item: Self::Item) -> bool;
}

pub(crate) async fn until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at.into()).await,
        None => pending().await,
    }
}

pub(crate) fn hold_histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 60_000_000_000, 3).expect("valid bounds")
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

pub(crate) async fn release_until(
    releaser: &impl Releaser,
    changed: &Notify,
    end: Instant,
) -> Releases {
    let (mut lag, mut single, mut idle) = (hold_histogram(), hold_histogram(), hold_histogram());
    let mut bursts = BTreeMap::<Offset, (Burst, Instant)>::new();
    let mut probe = Instant::now() + IDLE_PROBE;
    loop {
        let woken = changed.notified();
        let next = releaser.next_wake();
        let ended = tokio::select! {
            () = until(next) => false,
            () = woken => false,
            () = tokio::time::sleep_until(probe.into()) => {
                idle.saturating_record(nanos(probe.elapsed()));
                probe = Instant::now() + IDLE_PROBE;
                false
            }
            () = tokio::time::sleep_until(end.into()) => true,
        };
        for (due, (group, item)) in releaser.due(if ended { end } else { Instant::now() }) {
            if !releaser.release(item) {
                continue;
            }
            let sent = Instant::now();
            let late = sent.saturating_duration_since(due);
            lag.saturating_record(nanos(late));
            let Some(group) = group else {
                single.saturating_record(nanos(late));
                continue;
            };
            let (burst, previous) = bursts.entry(group).or_insert((
                Burst {
                    wake: Duration::ZERO,
                    last: Duration::ZERO,
                    items: 0,
                },
                due,
            ));
            burst.wake = burst
                .wake
                .max(sent.saturating_duration_since(due.max(*previous)));
            burst.last = burst.last.max(late);
            burst.items += 1;
            *previous = sent;
        }
        if ended {
            break;
        }
    }
    Releases {
        lag,
        single,
        bursts: bursts.into_values().map(|(burst, _)| burst).collect(),
        idle,
    }
}

pub(crate) fn print_fires(scenario: &Scenario, board: &LiveBoard, source: &str, seen_apart: bool) {
    let awaited: Vec<_> = scenario
        .wire_ops()
        .iter()
        .flat_map(|op| &op.rules)
        .filter_map(|rule| match rule.action {
            Action::Hold(hold) => Some(hold.until),
            Action::Drop
            | Action::Delay(_)
            | Action::Loss { .. }
            | Action::Jitter { .. }
            | Action::Duplicate { .. } => None,
        })
        .collect();
    let fires = board.fires().into_iter();
    for (trigger, fired) in fires.filter(|(trigger, _)| awaited.contains(trigger)) {
        let seen = match seen_apart {
            true => format!(", seen {:?} later", fired.lag()),
            false => String::new(),
        };
        println!(
            "  trigger {trigger:?} fired at {:?} ({source}){seen}",
            fired.event_at
        );
    }
}

pub(crate) const GENESIS_RESTARTS: u32 = 2;
const MARGIN_BASE: Duration = Duration::from_millis(150);
const MARGIN_PER_NODE: Duration = Duration::from_millis(20);
const REQUIRED_BIND_MARGIN: Duration = Duration::from_millis(50);

pub(crate) fn genesis_margin(nodes: u64) -> Duration {
    MARGIN_BASE + MARGIN_PER_NODE.saturating_mul(u32::try_from(nodes).unwrap_or(u32::MAX))
}

pub(crate) struct Genesis {
    pub proposing: Duration,
    pub proposals_open: Offset,
    pub clock: WallClock,
    pub end: Instant,
}

pub(crate) fn genesis(needs: &Needs) -> Genesis {
    let proposing = needs.timing.timing().propose_before_deadline.as_duration();
    let lead = proposing + genesis_margin(needs.nodes);
    let clock = WallClock::genesis_after(Clock::start(), lead);
    let end = clock
        .instant_of(needs.run_end())
        .expect("the run ends after its genesis lead");
    Genesis {
        proposing,
        proposals_open: Offset::deadline(0) - proposing,
        clock,
        end,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BindMargin {
    Held(Duration),
    Unmeasured,
    Missed(Duration),
}

impl BindMargin {
    pub(crate) fn of_boots<'a>(
        boots: impl IntoIterator<Item = &'a [(u32, Offset)]>,
        proposals_open: Offset,
    ) -> Self {
        let at_genesis = boots.into_iter().filter_map(|boots| {
            let first = boots.iter().find(|(incarnation, _)| *incarnation == 0);
            first.map(|(_, at)| *at)
        });
        let slack = at_genesis
            .map(|at| proposals_open.as_nanos() - at.as_nanos())
            .min();
        let required = i128::try_from(REQUIRED_BIND_MARGIN.as_nanos()).expect("in range");
        let nanos = |nanos: i128| Duration::from_nanos_u128(nanos.unsigned_abs());
        match slack {
            None => Self::Unmeasured,
            Some(slack) if slack < required => Self::Missed(nanos(required - slack)),
            Some(slack) => Self::Held(nanos(slack)),
        }
    }

    pub(crate) fn precondition(self, nodes: u64) -> String {
        let margin = match self {
            Self::Held(margin) => format!("genesis bind margin {margin:?}"),
            Self::Unmeasured => {
                "genesis bind margin unmeasured (no node bound at genesis)".to_owned()
            }
            Self::Missed(by) => format!("genesis bind margin missed by {by:?}"),
        };
        format!(
            "{margin}: the least time between a node binding and slot 0's proposals opening, \
             over the nodes up at genesis (required {REQUIRED_BIND_MARGIN:?}, genesis lead \
             margin {:?}; {})",
            genesis_margin(nodes),
            crate::admission::PROVISIONAL
        )
    }

    pub(crate) fn judged(self, selection: &Selection) -> Selection {
        let mut judged = selection.clone();
        let precondition = self.precondition(selection.needs.nodes);
        judged.preconditions.push(precondition);
        judged
    }
}

pub(crate) struct Phases {
    last: Instant,
    spans: Vec<(&'static str, Duration)>,
}

impl Phases {
    pub(crate) fn start() -> Self {
        Self {
            last: Instant::now(),
            spans: Vec::new(),
        }
    }

    pub(crate) fn end(&mut self, phase: &'static str) {
        self.end_at(phase, Instant::now());
    }

    pub(crate) fn end_at(&mut self, phase: &'static str, at: Instant) {
        self.spans
            .push((phase, at.saturating_duration_since(self.last)));
        self.last = self.last.max(at);
    }

    #[cfg(test)]
    pub(crate) fn of(&self, phase: &str) -> Option<Duration> {
        let mut spans = self.spans.iter();
        spans
            .find(|(name, _)| *name == phase)
            .map(|(_, took)| *took)
    }
}

impl fmt::Display for Phases {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let spans: Vec<String> = (self.spans.iter())
            .map(|(phase, took)| format!("{phase} {took:?}"))
            .collect();
        write!(f, "  phases: {}", spans.join(", "))
    }
}

#[derive(Default)]
pub(crate) struct ChangeCursor {
    pending: VecDeque<(Offset, Change)>,
    run_end: Offset,
    late: Vec<Duration>,
}

impl ChangeCursor {
    pub(crate) fn new(changes: Vec<(Offset, Change)>, run_end: Offset) -> Self {
        Self {
            pending: changes.into(),
            run_end,
            late: Vec::new(),
        }
    }

    pub(crate) fn next_at(&self) -> Option<Offset> {
        self.pending
            .front()
            .map(|(at, _)| *at)
            .filter(|at| *at < self.run_end)
    }

    pub(crate) fn due(&mut self, now: Offset) -> Option<(Offset, Change)> {
        let run_end = self.run_end;
        self.pending
            .pop_front_if(|(at, _)| *at <= now && *at < run_end)
    }

    pub(crate) fn ran(&mut self, at: Offset, change: &Change, now: Offset) -> Option<NodeFailure> {
        let late = now.since(at);
        self.late.push(late);
        ran_late(change, at, late)
    }

    pub(crate) fn unrun(&mut self) -> Vec<NodeFailure> {
        let run_end = self.run_end;
        std::mem::take(&mut self.pending)
            .into_iter()
            .take_while(|(at, _)| *at < run_end)
            .map(|(at, change)| never_ran(&change, at))
            .collect()
    }

    pub(crate) fn late(&self) -> &[Duration] {
        &self.late
    }
}

pub(crate) fn options(
    config: Config,
    behavior: Option<Behavior>,
    observer: Observer,
    transport: HarnessTransport,
) -> HarnessOptions<impl FnOnce(NodeRouter) -> Tap<Lowered>, impl FnOnce(NodeStores) -> NodeStores>
{
    let (epoch, clock) = (observer.epoch.clone(), observer.clock.node_clock());
    HarnessOptions {
        wrap_router: move |inner| {
            Tap::new(
                Lowered::new(inner, behavior.as_ref(), &config, &epoch),
                observer,
            )
        },
        transport,
        wrap_stores: identity,
        clock,
    }
}

pub(crate) fn restart(dir: &Path, persist: Persist, next: u32, recorder: &mut Recorder) {
    match persist {
        Persist::Kept => {}
        Persist::Lost => {
            files::remove(dir, &files::LOGS);
            recorder.persist_lost(next);
        }
        Persist::LedgerLost => files::remove(dir, &[PersistLog::Ledger]),
        Persist::Torn { logs } => {
            for log in logs {
                if let Some(tear) = files::tear(dir, log) {
                    recorder.tore(next, log, tear);
                }
            }
        }
    }
    recorder.restarted();
}

pub(crate) fn torn_tails(run: &RunLog, node: u64) -> impl Iterator<Item = (String, u64)> {
    run.take_observed(node)
        .into_iter()
        .filter_map(|observed| match observed {
            Observed::TornTail { file, dropped } => Some((file, dropped)),
            _ => None,
        })
}

pub(crate) fn pairing_failures(run: &RunLog, node: u64) -> Vec<String> {
    let unpaired = run.unpaired(node).map(|unpaired| {
        format!(
            "slot {} {:?} never paired with its other half",
            unpaired.slot.0, unpaired.half
        )
    });
    unpaired.into_iter().chain(mispairings(run, node)).collect()
}

pub(crate) fn mispairings(run: &RunLog, node: u64) -> Vec<String> {
    let errors = run.pairing_errors(node).into_iter();
    errors
        .map(|error| format!("block halves mispaired: {error:?}"))
        .collect()
}

#[derive(Clone, Copy)]
pub(crate) enum SendOp {
    Inject(usize, usize),
    Txs(usize, usize),
}

impl SendOp {
    pub(crate) fn what(self) -> &'static str {
        match self {
            Self::Inject(..) => "an injection",
            Self::Txs(..) => "a tx",
        }
    }
}

pub(crate) struct Planned {
    pub at: Offset,
    pub op: SendOp,
    pub to: u64,
    pub claimed: u64,
    pub message: WireMessage,
}

pub(crate) fn planned(scenario: &Scenario, needs: &Needs) -> Vec<Planned> {
    let mut planned = Vec::new();
    for (op, injections) in scenario.injections().iter().enumerate() {
        planned.extend((0..).zip(injections).map(|(index, injection)| Planned {
            at: injection.at,
            op: SendOp::Inject(op, index),
            to: injection.to,
            claimed: injection.claimed,
            message: injection.message.clone(),
        }));
    }
    for ((op, txs), sends) in needs.txs.iter().enumerate().zip(needs.tx_plan()) {
        planned.extend(sends.iter().enumerate().map(|(index, send)| Planned {
            at: send.at,
            op: SendOp::Txs(op, index),
            to: send.to,
            claimed: send.to,
            message: WireMessage::Tx(txs.tx(op, send.tx).to_rlp()),
        }));
    }
    planned.sort_by_key(|planned| planned.at);
    planned
}

pub(crate) fn first_block_delay(recorder: &Recorder, booted: Offset) -> Option<Offset> {
    let first_block_at = recorder
        .blocks()
        .keys()
        .filter_map(|slot| recorder.block_time(*slot))
        .filter(|at| *at >= booted)
        .min();
    first_block_at.map(|at| Offset::from_nanos(at.as_nanos() - booted.as_nanos()))
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use monad_pq_api::{
        Entry, Lanes, Slot,
        chain_sync::{BlockEntry, ChainHash},
    };

    use super::*;
    use crate::{configgen::LATE_TOLERANCE, lock, rules::Pending, run_record::ReleaseLag};

    fn ms(millis: i64) -> Offset {
        Offset::from_millis(millis)
    }

    struct Sleepy(Mutex<Pending<(Option<Offset>, Duration)>>);

    impl Releaser for Sleepy {
        type Item = Duration;

        fn next_wake(&self) -> Option<Instant> {
            lock(&self.0).next_wake()
        }

        fn due(&self, by: Instant) -> Vec<(Instant, (Option<Offset>, Duration))> {
            lock(&self.0).due(by)
        }

        fn release(&self, sleep: Duration) -> bool {
            std::thread::sleep(sleep);
            true
        }
    }

    fn released(items: Vec<(Duration, Option<Offset>, Duration)>) -> Releases {
        let due = Instant::now() + Duration::from_millis(20);
        let mut pending = Pending::default();
        for (after, group, sleep) in items {
            pending.push(due + after, (group, sleep));
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("a runtime");
        let sleepy = Sleepy(Mutex::new(pending));
        let end = due + Duration::from_millis(100);
        let mut releases = runtime.block_on(release_until(&sleepy, &Notify::new(), end));
        releases.idle = hold_histogram();
        releases
    }

    fn burst_released(sleeps: impl IntoIterator<Item = Duration>) -> Vec<String> {
        let burst = sleeps
            .into_iter()
            .map(|sleep| (Duration::ZERO, Some(Offset::ZERO), sleep));
        let releases = released(burst.collect());
        assert_eq!(releases.bursts.len(), 1);
        ReleaseLag::of(&releases, Unreleased::default()).unmeasured(Duration::from_secs(1))
    }

    fn block_entry(slot: u64) -> BlockEntry {
        BlockEntry {
            slot: Slot(slot),
            entries: Lanes::new(4, |_| Entry::Excluded),
            proposals: Lanes::new(4, |_| None),
            chain_hash: ChainHash([0; 32]),
        }
    }

    #[test]
    fn a_pending_half_is_no_failure_at_the_quiesce_but_a_mispair_is() {
        let run = RunLog::register(2);
        run.block_entry(0, block_entry(5), ms(5));
        assert!(mispairings(&run, 0).is_empty());
        assert_eq!(
            pairing_failures(&run, 0),
            ["slot 5 Entry never paired with its other half"]
        );
        run.block_entry(1, block_entry(5), ms(5));
        run.block_entry(1, block_entry(6), ms(6));
        assert_eq!(mispairings(&run, 1).len(), 1);
        assert!(mispairings(&run, 1)[0].starts_with("block halves mispaired: "));
    }

    #[test]
    fn a_burst_that_drains_on_time_is_measured() {
        assert!(burst_released(vec![Duration::ZERO; 50]).is_empty());
    }

    #[test]
    fn a_burst_whose_first_send_is_late_is_unmeasured() {
        let reasons = burst_released([Duration::from_millis(100), Duration::ZERO]);
        assert!(
            reasons.iter().any(|reason| reason.contains("next in line")),
            "{reasons:?}"
        );
        assert!(
            !reasons
                .iter()
                .any(|reason| reason.contains("sent its last")),
            "{reasons:?}"
        );
    }

    #[test]
    fn a_burst_whose_drain_tail_runs_past_a_quarter_delta_is_unmeasured() {
        let tail = std::iter::once(Duration::ZERO).chain(vec![Duration::from_millis(10); 30]);
        let reasons = burst_released(tail);
        assert!(
            reasons
                .iter()
                .any(|reason| reason.contains("sent its last")),
            "{reasons:?}"
        );
        assert!(
            !reasons.iter().any(|reason| reason.contains("next in line")),
            "{reasons:?}"
        );
    }

    #[test]
    fn a_jittered_burst_item_released_late_after_an_on_time_first_is_unmeasured() {
        let group = Some(Offset::ZERO);
        let jittered = Duration::from_millis(10);
        let releases = released(vec![
            (Duration::ZERO, group, Duration::ZERO),
            (jittered, None, Duration::from_millis(100)),
            (jittered, group, Duration::ZERO),
        ]);
        assert_eq!(releases.bursts.len(), 1);
        let lag = ReleaseLag::of(&releases, Unreleased::default());
        let reasons = lag.unmeasured(Duration::from_secs(1));
        assert!(
            reasons.iter().any(|reason| reason.contains("next in line")),
            "{reasons:?}"
        );
        assert!(
            !reasons
                .iter()
                .any(|reason| reason.contains("sent its last")),
            "{reasons:?}"
        );
    }

    #[test]
    fn delays_are_singles_even_when_due_together_and_a_lone_held_item_is_a_burst() {
        let delay = |after| (Duration::from_millis(after), None, Duration::ZERO);
        let held = (Duration::ZERO, Some(Offset::ZERO), Duration::ZERO);
        let releases = released(vec![delay(0), delay(0), delay(5), held]);
        assert_eq!(releases.single.len(), 3);
        assert_eq!(releases.bursts.len(), 1);
        assert_eq!(releases.bursts[0].items, 1);
    }

    fn cursor() -> ChangeCursor {
        ChangeCursor::new(
            vec![
                (ms(100), Change::Crash),
                (ms(300), Change::Restart(Persist::Kept)),
                (ms(1_000), Change::Crash),
            ],
            ms(1_000),
        )
    }

    #[test]
    fn changes_come_due_in_offset_order_once_now_reaches_them() {
        let mut changes = cursor();
        assert_eq!(changes.next_at(), Some(ms(100)));
        assert_eq!(changes.due(ms(99)), None);
        assert_eq!(changes.due(ms(400)), Some((ms(100), Change::Crash)));
        assert_eq!(
            changes.due(ms(400)),
            Some((ms(300), Change::Restart(Persist::Kept)))
        );
        assert_eq!(changes.due(ms(400)), None);
    }

    #[test]
    fn a_change_at_the_run_end_is_never_due() {
        let mut changes = cursor();
        changes.due(ms(500));
        changes.due(ms(500));
        assert_eq!(changes.next_at(), None);
        assert_eq!(changes.due(ms(5_000)), None);
    }

    #[test]
    fn a_change_stays_pending_until_now_reaches_it_and_unrun_reports_the_rest_before_the_end() {
        let mut changes = cursor();
        assert_eq!(changes.due(ms(99)), None);
        assert_eq!(changes.next_at(), Some(ms(100)));
        assert_eq!(changes.due(ms(100)), Some((ms(100), Change::Crash)));
        assert_eq!(changes.due(ms(299)), None);
        assert_eq!(changes.next_at(), Some(ms(300)));
        assert_eq!(
            changes.unrun(),
            [never_ran(&Change::Restart(Persist::Kept), ms(300))]
        );
        assert_eq!(changes.due(ms(5_000)), None);
    }

    #[test]
    fn a_change_that_ran_past_the_tolerance_fails() {
        let mut changes = cursor();
        let at = ms(100);
        assert_eq!(changes.ran(at, &Change::Crash, at + LATE_TOLERANCE), None);
        let late = LATE_TOLERANCE + Duration::from_millis(1);
        assert_eq!(
            changes.ran(at, &Change::Crash, at + late),
            ran_late(&Change::Crash, at, late)
        );
        assert_eq!(changes.late(), [LATE_TOLERANCE, late]);
    }

    #[test]
    fn unrun_changes_before_the_run_end_never_ran() {
        let mut changes = cursor();
        changes.due(ms(100));
        assert_eq!(
            changes.unrun(),
            [never_ran(&Change::Restart(Persist::Kept), ms(300))]
        );
        assert_eq!(changes.next_at(), None);
        assert!(changes.unrun().is_empty());
    }
}
