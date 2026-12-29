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
    convert::Infallible,
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};
use tokio::task::LocalSet;

use crate::{
    configgen::SLOT_INTERVAL,
    host::hold_histogram,
    lock,
    offset::{Offset, WallClock},
    run_record::RunRecords,
    scenario::Needs,
    select::Backend,
};

const STEADY_SLOTS: u64 = 15;
const TICK: Duration = Duration::from_millis(1);
const IDLE_BASELINE: Duration = Duration::from_micros(1_140);
const MIN_SPAN: Duration = Duration::from_secs(1);
pub(crate) const PROBE_LIMIT: Duration = Duration::from_micros(1_500);
const NODE_STALL: Duration = Duration::from_millis(2);

fn steady_from(booted: Offset) -> Offset {
    let slots = u32::try_from(STEADY_SLOTS).expect("a slot count");
    Offset::deadline(STEADY_SLOTS).max(booted + SLOT_INTERVAL.as_duration() * slots)
}

fn nanos(at: Offset) -> i64 {
    i64::try_from(at.as_nanos()).expect("an offset in i64 nanoseconds")
}

#[derive(Clone, Debug)]
pub(crate) struct Window(Arc<AtomicI64>);

impl Window {
    pub(crate) fn closed() -> Self {
        Self(Arc::new(AtomicI64::new(i64::MAX)))
    }

    fn opened_after(booted: Offset) -> Self {
        Self(Arc::new(AtomicI64::new(nanos(steady_from(booted)))))
    }

    pub(crate) fn open_after(&self, booted: Offset) {
        self.0.store(nanos(steady_from(booted)), Ordering::Relaxed);
    }

    pub(crate) fn close(&self) {
        self.0.store(i64::MAX, Ordering::Relaxed);
    }

    fn contains(&self, at: Offset) -> bool {
        at.as_nanos() >= i128::from(self.0.load(Ordering::Relaxed))
    }
}

struct Slept {
    histogram: Histogram<u64>,
    span: Duration,
    last: Option<Offset>,
}

pub(crate) struct Canary {
    clock: WallClock,
    end: Offset,
    window: Window,
    slept: Mutex<Slept>,
}

impl Canary {
    pub(crate) fn new(clock: WallClock, end: Offset, window: Window) -> Self {
        Self {
            clock,
            end,
            window,
            slept: Mutex::new(Slept {
                histogram: hold_histogram(),
                span: Duration::ZERO,
                last: None,
            }),
        }
    }

    async fn run(&self) -> Infallible {
        loop {
            let asleep = Instant::now();
            tokio::time::sleep(TICK).await;
            let slept = asleep.elapsed();
            let at = self.clock.now();
            let mut recorded = lock(&self.slept);
            if at < self.end && self.window.contains(at) {
                let nanos = u64::try_from(slept.as_nanos()).unwrap_or(u64::MAX);
                recorded.histogram.saturating_record(nanos);
                if let Some(last) = recorded.last {
                    recorded.span += at.since(last);
                }
                recorded.last = Some(at);
            } else {
                recorded.last = None;
            }
        }
    }

    pub(crate) fn report(&self) -> CanaryReport {
        let slept = lock(&self.slept);
        CanaryReport {
            ticks: slept.histogram.len(),
            span_ms: u64::try_from(slept.span.as_millis()).unwrap_or(u64::MAX),
            p99_ns: slept.histogram.value_at_quantile(0.99),
            max_ns: slept.histogram.max(),
        }
    }
}

pub(crate) fn watch(local: &LocalSet, canary: &Arc<Canary>, stall_every_slot: Option<Duration>) {
    let ticking = Arc::clone(canary);
    local.spawn_local(async move { ticking.run().await });
    if let Some(stall) = stall_every_slot {
        local.spawn_local(stalls(canary.clock, canary.end, stall));
    }
}

async fn stalls(clock: WallClock, end: Offset, stall: Duration) {
    for slot in 1.. {
        let at = Offset::deadline(slot);
        if at >= end {
            return;
        }
        if let Some(due) = clock.instant_of(at) {
            tokio::time::sleep_until(due.into()).await;
            thread::sleep(stall);
        }
    }
}

pub(crate) fn probe_host(
    clock: WallClock,
    end: Offset,
    stall_every_slot: Option<Duration>,
) -> JoinHandle<CanaryReport> {
    let probe = move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the host probe's runtime");
        let window = Window::opened_after(Offset::ZERO);
        let canary = Arc::new(Canary::new(clock, end, window));
        let local = LocalSet::new();
        watch(&local, &canary, stall_every_slot);
        let until = clock.instant_of(end).unwrap_or_else(Instant::now);
        runtime.block_on(local.run_until(async move {
            tokio::time::sleep_until(until.into()).await;
        }));
        canary.report()
    };
    thread::Builder::new()
        .name("pq-host-probe".to_owned())
        .spawn(probe)
        .expect("the host probe thread")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CanaryReport {
    pub ticks: u64,
    pub span_ms: u64,
    pub p99_ns: u64,
    pub max_ns: u64,
}

impl CanaryReport {
    fn applicable(&self) -> bool {
        Duration::from_millis(self.span_ms) >= MIN_SPAN
    }

    fn excess(&self) -> Duration {
        Duration::from_nanos(self.p99_ns).saturating_sub(TICK + IDLE_BASELINE)
    }

    pub(crate) fn over(&self, limit: Duration) -> bool {
        self.applicable() && self.excess() > limit
    }
}

impl fmt::Display for CanaryReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.applicable() {
            true => write!(
                f,
                "p99 sleep past the {TICK:?} tick over the idle baseline ({IDLE_BASELINE:?}) {:?} \
                 (max sleep {:?}, {} ticks)",
                self.excess(),
                Duration::from_nanos(self.max_ns),
                self.ticks
            ),
            false => write!(f, "not applicable (window under {MIN_SPAN:?})"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Telemetry {
    pub nodes: u64,
    pub host_probe: Option<CanaryReport>,
    pub canary: Vec<(u64, CanaryReport)>,
    pub distorted: Option<String>,
}

impl Telemetry {
    pub(crate) fn of(records: &RunRecords, needs: &Needs, backend: Backend) -> Option<Self> {
        if backend == Backend::Sim {
            return None;
        }
        let canary = (0..)
            .zip(&records.canary)
            .filter_map(|(node, report)| Some((node, (*report)?)))
            .collect();
        let distorted = (records.host_probe.filter(|probe| probe.over(PROBE_LIMIT))).map(|probe| {
            format!(
                "the host probe's p99 sleep past the {TICK:?} tick over the idle baseline \
                 ({IDLE_BASELINE:?}) was {:?} ({} ticks), past the {PROBE_LIMIT:?} limit",
                probe.excess(),
                probe.ticks
            )
        });
        Some(Self {
            nodes: needs.nodes,
            host_probe: records.host_probe,
            canary,
            distorted,
        })
    }
}

impl fmt::Display for Telemetry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "  steady window ({STEADY_SLOTS} slots after genesis, or after its boot for a node's \
             canary, to the run's end): host probe "
        )?;
        match &self.host_probe {
            Some(probe) => write!(f, "{probe}")?,
            None => write!(f, "unreported")?,
        }
        let applicable = self.canary.iter().filter(|(_, report)| report.applicable());
        match applicable.max_by_key(|(_, report)| report.excess()) {
            Some((node, report)) => write!(
                f,
                "; node canaries at worst node {node}: {report}; {} of {} nodes reported",
                self.canary.len(),
                self.nodes
            )?,
            None => write!(f, "; no node canary reported")?,
        }
        for (node, _) in self
            .canary
            .iter()
            .filter(|(_, report)| report.over(NODE_STALL))
        {
            write!(f, "; node-local stall (node {node}), never distorting")?;
        }
        writeln!(f)?;
        write!(f, "  limits: host probe {PROBE_LIMIT:?}: ")?;
        match &self.distorted {
            None => write!(f, "inside"),
            Some(distorted) => write!(f, "distorted: {distorted}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::da::Scheme;
    use monad_pq_node::harness::Clock;

    use super::*;
    use crate::{
        run_record::RunRecord,
        scenario::{Question, Scenario},
    };

    fn canary_for(run: Duration, stall_every_slot: Option<Duration>) -> CanaryReport {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let clock = WallClock::genesis_after(Clock::start(), Duration::from_millis(10));
        let window = Window(Arc::new(AtomicI64::new(i64::MIN)));
        let end = clock.now() + run;
        let canary = Arc::new(Canary::new(clock, end, window));
        let local = LocalSet::new();
        watch(&local, &canary, stall_every_slot);
        runtime.block_on(local.run_until(async move { tokio::time::sleep(run).await }));
        canary.report()
    }

    #[test]
    fn a_canary_sees_its_own_thread_stalled_and_an_idle_one_does_not() {
        let third = canary_for(
            Duration::from_millis(1_500),
            Some(Duration::from_millis(50)),
        );
        assert!(third.applicable(), "{third:?}");
        assert!(third.excess() >= Duration::from_millis(40), "{third:?}");
        let five = canary_for(Duration::from_millis(1_500), Some(Duration::from_millis(5)));
        assert!(
            Duration::from_nanos(five.p99_ns) >= Duration::from_millis(5),
            "{five:?}"
        );
        assert!(five.over(PROBE_LIMIT), "{five:?}");
        let idle = canary_for(Duration::from_millis(1_500), None);
        assert!(idle.applicable(), "{idle:?}");
        assert!(idle.excess() < Duration::from_millis(4), "{idle:?}");
    }

    #[test]
    fn a_closed_window_stops_the_span_and_a_reopened_one_adds_to_it() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let clock = WallClock::genesis_after(Clock::start(), Duration::from_millis(10));
        let window = Window(Arc::new(AtomicI64::new(i64::MIN)));
        let canary = Arc::new(Canary::new(
            clock,
            clock.now() + Duration::from_secs(5),
            window.clone(),
        ));
        let local = LocalSet::new();
        watch(&local, &canary, None);
        let phase =
            |millis| {
                runtime.block_on(local.run_until(async move {
                    tokio::time::sleep(Duration::from_millis(millis)).await
                }))
            };
        phase(300);
        window.close();
        phase(600);
        window.0.store(i64::MIN, Ordering::Relaxed);
        phase(300);
        let report = canary.report();
        assert!((450..=650).contains(&report.span_ms), "{report:?}");
    }

    fn records() -> RunRecords {
        RunRecords {
            nodes: vec![RunRecord::default()],
            wire_counts: Vec::new(),
            injected: Vec::new(),
            fragments: Vec::new(),
            txs_delivered: Vec::new(),
            double_votes: Vec::new(),
            unmeasured: Vec::new(),
            canary: Vec::new(),
            host_probe: None,
        }
    }

    #[test]
    fn only_the_host_probe_distorts_and_a_short_window_never_does() {
        let needs = Scenario::new(Question::Runtime, 1)
            .slots(20)
            .scheme(Scheme::D33LeanSig)
            .needs()
            .expect("needs");
        let stalled = CanaryReport {
            ticks: 10,
            span_ms: 999,
            p99_ns: 1_000_000_000,
            max_ns: 1_000_000_000,
        };
        let long = CanaryReport {
            span_ms: 1_000,
            ..stalled
        };
        let telemetry_of = |records: &RunRecords| {
            Telemetry::of(records, &needs, Backend::InProcess).expect("runtime telemetry")
        };
        let mut records = records();
        records.host_probe = Some(stalled);
        records.canary = vec![Some(long)];
        let telemetry = telemetry_of(&records);
        assert!(telemetry.distorted.is_none(), "{telemetry}");
        let shown = telemetry.to_string();
        assert!(shown.contains("host probe not applicable"), "{shown}");
        assert!(
            shown.contains("; node-local stall (node 0), never distorting"),
            "{shown}"
        );
        assert!(
            shown.ends_with("limits: host probe 1.5ms: inside"),
            "{shown}"
        );
        records.host_probe = Some(long);
        let telemetry = telemetry_of(&records);
        let distorted = telemetry.distorted.as_deref().unwrap_or_default();
        assert!(
            distorted.starts_with(
                "the host probe's p99 sleep past the 1ms tick over the idle baseline (1.14ms) was "
            ),
            "{telemetry}"
        );
        assert!(
            Telemetry::of(&records, &needs, Backend::Sim).is_none(),
            "the sim has no telemetry"
        );
    }
}
