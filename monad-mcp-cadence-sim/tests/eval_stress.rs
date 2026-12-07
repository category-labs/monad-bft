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

//! Stress scenarios for the paths the steady-state evaluation
//! (`eval_scenarios`) does not reach:
//!
//! * F1, fallbacks in steady state: some proposals reach too few validators
//!   for either fast certificate, so their lane goes to the fallback path;
//! * F2, mixed participation: validators with slow inbound links lag
//!   behind the others;
//! * F3, two slow validators at n = 4, so the on-time ones are short of
//!   2f+1;
//! * F4, a global stall with F1's split proposals in flight, released spread;
//! * F5, a backlog without a Byzantine node: during a stall one correct
//!   `⊥` vote per slot is held past GST while a positive vote exists.
//!
//! Each run prints the metrics table plus scenario metrics (`extra`) and
//! appends a JSON line to `$EVAL_OUT`, if set. Safety is asserted
//! everywhere; liveness only by the F3 runs at 500 ms, a regression of the
//! fallback MVBA's view timeout backoff.
//!
//! The conductor is built in one place, the protocol section: port the
//! scenarios to another conductor by changing it.
//!
//! Run: `EVAL_OUT=/tmp/stress.jsonl cargo test --release -p
//! monad-mcp-cadence-sim --test eval_stress -- --nocapture --test-threads 1`

use std::{
    any::Any,
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    ops::Range,
    time::Duration,
};

use cadence::{
    CadenceMessage, CadenceRuntime, CadenceWireMsg,
    conductor::{CadenceConductor, ConductorConfig, acs::nop::NopAcs},
    slot::chorus::{Chorus, ChorusConfig, ChorusMessage, Entry},
};
use monad_mcp_cadence::stub as cadence;
use monad_mcp_cadence_sim::{
    CadenceSwarmBuilder, MockDa, SimMessage,
    eval::{Recorder, Report, RunSpec, reset_costs},
    header_auth,
    partial_sync::{Effect, Episode, Latency, PartialSync, Scope, Tampering},
};
use monad_mcp_common::{
    FinalizationPath, Slot, SlotDeadline, SlotScoped as _, Timestamp, TimestampDelta,
    stub::{NodeCredential, NodeId, ValidatorData},
};
use monad_mcp_epoch::stub::{
    EpochHandle,
    election::{ProposerScheduleConfig, RotatingProposerSchedule, RoundRobinLeaderSchedule},
};
use monad_mcp_proposing::stub::{FixedLeadConfig, FixedLeadPlanner};

const SLOT_INTERVAL: TimestampDelta = TimestampDelta::from_millis(100); // tau
const GENESIS_DEADLINE: Timestamp = Timestamp::from_millis(500);
const DELTA: TimestampDelta = TimestampDelta::from_millis(100); // Chorus Delta
const LATENCY: Duration = Duration::from_millis(20);
const LEAD: TimestampDelta = TimestampDelta::from_millis(300);
const MIN_LEAD: TimestampDelta = TimestampDelta::from_millis(100);
const SEED: u64 = 7;
const SECOND: u64 = 1_000;
// slots whose deadline is within TAIL of the run's end are not judged
const TAIL: TimestampDelta = TimestampDelta::from_millis(1_000);

fn proposer_config() -> ProposerScheduleConfig {
    ProposerScheduleConfig {
        concurrent_proposers: 2,
        observation_cutoff: 5,
        rotation_slack: 5,
        slots_per_epoch: 1_000_000,
    }
}

// ---------------------------------------------------------------------------
// The protocol under evaluation: the only conductor-specific part.

type Conductor = CadenceConductor<NopAcs<SlotDeadline>>;

struct Protocol<C> {
    label: String,
    make: Box<dyn Fn(&EpochHandle) -> C>,
}

const SLOTS_PER_WINDOW: NonZeroU64 = NonZeroU64::new(20).unwrap(); // W
const SYNC_BOUNDARY_SLOTS: NonZeroU64 = NonZeroU64::new(16).unwrap(); // p
const LAG_THRESHOLD: NonZeroU64 = NonZeroU64::new(20).unwrap();

/// The windowed conductor: windows of `W` slots, the next window opened at
/// the completion of the window's sync boundary slot `p`.
fn protocol() -> Protocol<Conductor> {
    let config = ConductorConfig::new(
        SLOTS_PER_WINDOW,
        SYNC_BOUNDARY_SLOTS,
        SLOT_INTERVAL,
        GENESIS_DEADLINE,
        LAG_THRESHOLD,
    )
    .unwrap();
    Protocol {
        label: format!("windowed W={SLOTS_PER_WINDOW} p={SYNC_BOUNDARY_SLOTS} lag={LAG_THRESHOLD}"),
        make: Box::new(move |epoch_handle| {
            Conductor::genesis(config.clone(), epoch_handle.clone(), ()).unwrap()
        }),
    }
}

// ---------------------------------------------------------------------------
// Scenario setup, generic over the conductor

type Wire = CadenceWireMsg<Chorus, Conductor>;

fn deadline_of(slot: Slot) -> Timestamp {
    GENESIS_DEADLINE
        .checked_add_deltas(SLOT_INTERVAL, slot.0)
        .unwrap()
}

fn epoch_handle(n: u64) -> EpochHandle {
    let config = proposer_config();
    let validators = ValidatorData::dummy(n);
    let algorithm = RoundRobinLeaderSchedule::new(&config);
    let election = RotatingProposerSchedule::new(config, algorithm, &validators).unwrap();
    EpochHandle::new(validators, election)
}

fn node(i: u64) -> NodeId {
    NodeId::dummy(i)
}

fn index_of(id: &NodeId, n: u64) -> u64 {
    (0..n).find(|i| node(*i) == *id).expect("a validator")
}

fn wire(message: &dyn Any) -> &SimMessage<Wire> {
    message
        .downcast_ref::<SimMessage<Wire>>()
        .expect("the swarm's wire type")
}

struct Scenario {
    name: String,
    n: u64,
    net: PartialSync,
    end: Timestamp,
}

impl Scenario {
    fn steady(name: impl Into<String>, n: u64, net: PartialSync, seconds: u64) -> Self {
        let end = Timestamp::from_millis(seconds * SECOND);
        Self {
            name: name.into(),
            n,
            net,
            end,
        }
    }

    // a global delay episode from 1 s, the run ends 5 s after its GST
    fn stalled(name: impl Into<String>, n: u64, net: PartialSync, seconds: u64) -> Self {
        let window = stall_window(seconds);
        let end = window.end + TimestampDelta::from_millis(5 * SECOND);
        let net = net.episode(Episode {
            window,
            scope: Scope::All,
            effect: Effect::Delay,
        });
        Self {
            name: name.into(),
            n,
            net,
            end,
        }
    }

    fn disturbance(&self) -> Option<Range<Timestamp>> {
        let windows = self.net.episodes().iter().map(|episode| &episode.window);
        let start = windows.clone().map(|window| window.start).min()?;
        let end = windows.map(|window| window.end).max()?;
        Some(start..end)
    }
}

fn stall_window(seconds: u64) -> Range<Timestamp> {
    Timestamp::from_millis(SECOND)..Timestamp::from_millis((1 + seconds) * SECOND)
}

fn base_net() -> PartialSync {
    PartialSync::new(Latency::Constant(LATENCY))
}

/// F1's split proposals: the lane-0 announcement of every slot with
/// `slot % every == phase` reaches only its proposer and the `reach - 1`
/// validators after it (by index, cyclically). The others get it never
/// (`late == None`) or at `D_s + late`.
fn split_da(
    net: PartialSync,
    n: u64,
    every: u64,
    phase: u64,
    reach: u64,
    late: Option<TimestampDelta>,
) -> PartialSync {
    let label = match late {
        None => format!("da lane0 slot%{every}=={phase} to {reach}/{n}, rest dropped"),
        Some(late) => format!(
            "da lane0 slot%{every}=={phase} to {reach}/{n}, rest at D+{}ms",
            late.as_millis()
        ),
    };
    net.tamper(label, move |from, to, _, message| {
        let SimMessage::Da(announcement) = wire(message) else {
            return None;
        };
        let slot = announcement.slot();
        if usize::from(announcement.lane) != 0 || slot.0 % every != phase {
            return None;
        }
        let (from, to) = (index_of(from, n), index_of(to, n));
        if (to + n - from) % n < reach {
            return None;
        }
        Some(match late {
            None => Tampering::Drop,
            Some(late) => Tampering::HoldUntil(deadline_of(slot) + late),
        })
    })
}

/// Hold, until `until`, the batch votes sent before `before` by `voters`
/// that are `⊥` in lane 0.
fn hold_negative_votes(
    net: PartialSync,
    voters: BTreeSet<NodeId>,
    before: Timestamp,
    until: Timestamp,
) -> PartialSync {
    let label = format!(
        "batch votes with lane0=⊥ from {} nodes sent < {}ms held to {}ms",
        voters.len(),
        before.as_nanos() / 1_000_000,
        until.as_nanos() / 1_000_000
    );
    net.tamper(label, move |from, _, sent, message| {
        if sent >= before || !voters.contains(from) {
            return None;
        }
        let SimMessage::Cadence(CadenceMessage::Slot(ChorusMessage::BatchVote(vote))) =
            wire(message)
        else {
            return None;
        };
        let lane0 = vote.clone().split().into_iter().next()?;
        (lane0.vote == Entry::Negative).then_some(Tampering::HoldUntil(until))
    })
}

fn slow_inbound(mut net: PartialSync, slow: &[u64], latency: Duration) -> PartialSync {
    for i in slow {
        net = net.slow_inbound(node(*i), Latency::Constant(latency));
    }
    net
}

fn run<C>(scenario: Scenario, protocol: &Protocol<C>) -> Report
where
    C: cadence::Conductor + 'static,
    C::Message: Clone,
    CadenceRuntime<Chorus, C>: Send,
    CadenceWireMsg<Chorus, C>: Send,
{
    let n = scenario.n;
    let epoch_handle = epoch_handle(n);
    reset_costs();
    let recorder = Recorder::default();
    let counter = scenario.net.counter();
    let disturbance = scenario.disturbance();

    let mut builder = CadenceSwarmBuilder::<Chorus, C>::new();
    builder.set_seed(SEED);
    builder.track_logs(false);
    builder.set_network(scenario.net.clone().into_network());
    let observed = recorder.clone();
    builder.observe_outputs(move |id| observed.observer(id));

    for i in 0..n {
        let id = node(i);
        let header_auth = header_auth();
        let da = MockDa::new(id, epoch_handle.clone(), header_auth.clone());
        let slot_config = ChorusConfig {
            delta: DELTA,
            credential: NodeCredential::dummy(i),
            header_auth,
        };
        let planner = FixedLeadPlanner::new(
            id,
            epoch_handle.clone(),
            FixedLeadConfig {
                lead: LEAD,
                min_lead: MIN_LEAD,
                observation_cutoff: proposer_config().observation_cutoff,
            },
        );
        builder.add_proposer_node(
            id,
            (protocol.make)(&epoch_handle),
            slot_config,
            epoch_handle.clone(),
            planner,
            da,
            |_, _, _| {},
        );
    }

    let mut swarm = builder.build();
    swarm.run_until(scenario.end);

    let spec = RunSpec {
        name: scenario.name.clone(),
        params: format!(
            "{}; n={n} tau={}ms delta={}ms lead={}ms {}",
            protocol.label,
            SLOT_INTERVAL.as_millis(),
            DELTA.as_millis(),
            LEAD.as_millis(),
            scenario.net.describe(),
        ),
        deadline_of: Box::new(deadline_of),
        count_declines: false,
        latency: TimestampDelta::from_nanos(LATENCY.as_nanos() as u64),
        disturbance,
        end: scenario.end,
    };
    let mut report = Report::new(&spec, &recorder, Some(&counter));
    report.add_costs();
    slot_metrics(&mut report, &recorder, n, scenario.end);
    report.emit();
    report
}

fn ms(at: Timestamp, from: Timestamp) -> f64 {
    (at.as_nanos() as i128 - from.as_nanos() as i128) as f64 / 1e6
}

fn quantiles(mut values: Vec<f64>) -> String {
    if values.is_empty() {
        return "null".into();
    }
    values.sort_by(f64::total_cmp);
    let at = |p: f64| {
        values[(((p / 100.0) * values.len() as f64).ceil() as usize).clamp(1, values.len()) - 1]
    };
    format!(
        "{{\"n\":{},\"med\":{:.1},\"p99\":{:.1},\"max\":{:.1}}}",
        values.len(),
        at(50.0),
        at(99.0),
        at(100.0)
    )
}

fn slot_list(slots: &BTreeSet<u64>) -> String {
    let shown: Vec<String> = slots.iter().take(20).map(u64::to_string).collect();
    format!("[{}]", shown.join(","))
}

/// Per-slot metrics over the judged slots (deadline at most `end − TAIL`):
/// participation (opened by the deadline) versus not (not opened, or opened
/// late), mixed slots, fallback slots and their latency, never-finalized
/// slots.
fn slot_metrics(report: &mut Report, recorder: &Recorder, n: u64, end: Timestamp) {
    let judged_until = end.saturating_sub_delta(TAIL);
    debug_dump(&report.name, recorder);
    recorder.with(|records| {
        let slots: Vec<Slot> = (0..)
            .map(Slot)
            .take_while(|slot| deadline_of(*slot) <= judged_until)
            .collect();
        let mut mixed = BTreeSet::new();
        let mut mixed_positive = 0;
        let mut mixed_fallback = 0;
        let mut nobody_on_time = 0;
        let mut fallback_slots = BTreeSet::new();
        let mut fallback_latency = Vec::new();
        let mut unfinalized_any = BTreeSet::new();
        let mut unfinalized_all = BTreeSet::new();
        let mut late_opens: BTreeMap<String, usize> = BTreeMap::new();
        let mut on_time_hist: BTreeMap<usize, usize> = BTreeMap::new();
        for slot in &slots {
            let deadline = deadline_of(*slot);
            let on_time = records
                .values()
                .filter(|record| record.opened.get(slot).is_some_and(|at| *at <= deadline))
                .count();
            *on_time_hist.entry(on_time).or_default() += 1;
            for (id, record) in records {
                if record.opened.get(slot).is_some_and(|at| *at > deadline) {
                    *late_opens.entry(format!("{id:?}")).or_default() += 1;
                }
            }
            let outcome = records
                .values()
                .find_map(|record| record.finalized.get(slot));
            if on_time == 0 {
                nobody_on_time += 1;
            }
            if on_time > 0 && on_time < records.len() {
                mixed.insert(slot.0);
                if outcome.is_some_and(|finalized| finalized.positive_lanes() > 0) {
                    mixed_positive += 1;
                }
                if records.values().any(|record| {
                    record
                        .finalized
                        .get(slot)
                        .is_some_and(|finalized| finalized.path == FinalizationPath::Fallback)
                }) {
                    mixed_fallback += 1;
                }
            }
            for record in records.values() {
                match record.finalized.get(slot) {
                    Some(finalized) if finalized.path == FinalizationPath::Fallback => {
                        fallback_slots.insert(slot.0);
                        fallback_latency.push(ms(finalized.at, deadline));
                    }
                    Some(_) => {}
                    None => {
                        unfinalized_any.insert(slot.0);
                    }
                }
            }
            if records
                .values()
                .all(|record| !record.finalized.contains_key(slot))
            {
                unfinalized_all.insert(slot.0);
            }
        }
        // fallback latency per node
        let per_node_fallback: Vec<String> = records
            .iter()
            .map(|(id, record)| {
                let latencies = record
                    .finalized
                    .iter()
                    .filter(|(slot, finalized)| {
                        deadline_of(**slot) <= judged_until
                            && finalized.path == FinalizationPath::Fallback
                    })
                    .map(|(slot, finalized)| ms(finalized.at, deadline_of(*slot)))
                    .collect();
                format!("\"{id:?}\":{}", quantiles(latencies))
            })
            .collect();
        // latency per node over all judged slots (the report's excludes the
        // disturbance)
        let per_node_latency: Vec<String> = records
            .iter()
            .map(|(id, record)| {
                let latencies = record
                    .finalized
                    .iter()
                    .filter(|(slot, _)| deadline_of(**slot) <= judged_until)
                    .map(|(slot, finalized)| ms(finalized.at, deadline_of(*slot)))
                    .collect();
                format!("\"{id:?}\":{}", quantiles(latencies))
            })
            .collect();
        let hist: Vec<String> = on_time_hist
            .iter()
            .map(|(k, v)| format!("\"{k}\":{v}"))
            .collect();
        let late: Vec<String> = late_opens
            .iter()
            .map(|(k, v)| format!("\"{k}\":{v}"))
            .collect();
        report.extra("n", n.to_string());
        report.extra("judged_slots", slots.len().to_string());
        report.extra("on_time_openers_hist", format!("{{{}}}", hist.join(",")));
        report.extra("late_opens", format!("{{{}}}", late.join(",")));
        report.extra("nobody_on_time_slots", nobody_on_time.to_string());
        report.extra("mixed_slots", mixed.len().to_string());
        report.extra("mixed_slot_list", slot_list(&mixed));
        report.extra("mixed_positive", mixed_positive.to_string());
        report.extra("mixed_fallback", mixed_fallback.to_string());
        report.extra("fallback_slots", fallback_slots.len().to_string());
        report.extra("fallback_slot_list", slot_list(&fallback_slots));
        report.extra("fallback_latency_all", quantiles(fallback_latency));
        report.extra(
            "fallback_latency_per_node",
            format!("{{{}}}", per_node_fallback.join(",")),
        );
        report.extra(
            "latency_all_judged_per_node",
            format!("{{{}}}", per_node_latency.join(",")),
        );
        report.extra("unfinalized_somewhere", unfinalized_any.len().to_string());
        report.extra("unfinalized_somewhere_list", slot_list(&unfinalized_any));
        report.extra("unfinalized_everywhere", unfinalized_all.len().to_string());
    });
}

/// With `STRESS_DEBUG=<scenario>:<first>..<last>`, print what each node did
/// with those slots: opened, finalized (path, positive lanes), skipped by a
/// cap jump, times in ms.
fn debug_dump(name: &str, recorder: &Recorder) {
    let Ok(spec) = std::env::var("STRESS_DEBUG") else {
        return;
    };
    let Some((scenario, range)) = spec.split_once(':') else {
        return;
    };
    if scenario != name {
        return;
    }
    let (first, last) = range.split_once("..").expect("first..last");
    let (first, last): (u64, u64) = (first.parse().unwrap(), last.parse().unwrap());
    let t = |at: Option<&Timestamp>| {
        at.map_or("-".into(), |at| format!("{}", at.as_nanos() / 1_000_000))
    };
    recorder.with(|records| {
        for slot in (first..=last).map(Slot) {
            println!(
                "slot {} D={}ms",
                slot.0,
                deadline_of(slot).as_nanos() / 1_000_000
            );
            for (id, record) in records {
                let finalized = record.finalized.get(&slot).map_or("-".into(), |f| {
                    format!(
                        "{}ms {:?} pos={}",
                        f.at.as_nanos() / 1_000_000,
                        f.path,
                        f.positive_lanes()
                    )
                });
                println!(
                    "  {id:?}: opened={} finalized={} skipped={}",
                    t(record.opened.get(&slot)),
                    finalized,
                    t(record.closed_unfinalized.get(&slot)),
                );
            }
        }
    });
}

fn expect_safe(report: &Report) {
    if let Err(violation) = &report.safe {
        panic!("{}: {violation}", report.name);
    }
}

// ---------------------------------------------------------------------------
// F1: fallbacks in steady state

/// n = 4: every 5th slot's lane-0 proposal reaches 2 of 4 validators, so its
/// votes split 2 positive / 2 `⊥` and neither fast certificate forms.
#[test]
fn f1_split_da_n4_dropped() {
    let net = split_da(base_net(), 4, 5, 2, 2, None);
    expect_safe(&run(
        Scenario::steady("f1_split_n4_drop", 4, net, 10),
        &protocol(),
    ));
}

/// As above, but the other two get the announcement 150 ms after the
/// deadline (after the fallback transition at D + Δ): eventual delivery.
#[test]
fn f1_split_da_n4_late() {
    let late = Some(TimestampDelta::from_millis(150));
    let net = split_da(base_net(), 4, 5, 2, 2, late);
    expect_safe(&run(
        Scenario::steady("f1_split_n4_late", 4, net, 10),
        &protocol(),
    ));
}

/// n = 7, f = 2: the proposal reaches 3 of 7 (3 positive, 4 `⊥`, neither 5).
#[test]
fn f1_split_da_n7_dropped() {
    let net = split_da(base_net(), 7, 5, 2, 3, None);
    expect_safe(&run(
        Scenario::steady("f1_split_n7_drop", 7, net, 10),
        &protocol(),
    ));
}

#[test]
fn f1_split_da_n7_late() {
    let late = Some(TimestampDelta::from_millis(150));
    let net = split_da(base_net(), 7, 5, 2, 3, late);
    expect_safe(&run(
        Scenario::steady("f1_split_n7_late", 7, net, 10),
        &protocol(),
    ));
}

// ---------------------------------------------------------------------------
// F2: mixed participation

fn f2(name: &str, n: u64, slow: &[u64], inbound_ms: u64) {
    let net = slow_inbound(base_net(), slow, Duration::from_millis(inbound_ms));
    expect_safe(&run(Scenario::steady(name, n, net, 10), &protocol()));
}

/// n = 4, one validator with 500 ms inbound links.
#[test]
fn f2_one_slow_n4_500ms() {
    f2("f2_slow1_n4_500", 4, &[3], 500);
}

/// n = 4, one validator with 1500 ms inbound links.
#[test]
fn f2_one_slow_n4_1500ms() {
    f2("f2_slow1_n4_1500", 4, &[3], 1_500);
}

/// n = 7, f = 2: two validators with 500 ms inbound links.
#[test]
fn f2_two_slow_n7_500ms() {
    f2("f2_slow2_n7_500", 7, &[5, 6], 500);
}

/// n = 7, two validators with 1500 ms inbound links.
#[test]
fn f2_two_slow_n7_1500ms() {
    f2("f2_slow2_n7_1500", 7, &[5, 6], 1_500);
}

/// F2 with fallbacks: n = 7, two slow validators and every 5th slot split
/// (3 of 7), so the fallback path runs with laggards.
#[test]
fn f2_two_slow_n7_500ms_split() {
    let net = slow_inbound(base_net(), &[5, 6], Duration::from_millis(500));
    let net = split_da(net, 7, 5, 2, 3, Some(TimestampDelta::from_millis(150)));
    let scenario = Scenario::steady("f2_slow2_n7_500_split", 7, net, 10);
    expect_safe(&run(scenario, &protocol()));
}

// ---------------------------------------------------------------------------
// F3: two slow validators at n = 4: on-time ones are 2 < 2f+1

fn f3(name: &str, inbound_ms: u64) -> Report {
    f3_for(name, inbound_ms, 10)
}

fn f3_for(name: &str, inbound_ms: u64, seconds: u64) -> Report {
    let net = slow_inbound(base_net(), &[2, 3], Duration::from_millis(inbound_ms));
    let report = run(Scenario::steady(name, 4, net, seconds), &protocol());
    expect_safe(&report);
    report
}

/// Liveness, where a scenario asserts it: every judged slot finalized at
/// every node
fn expect_all_judged_finalized(report: &Report) {
    let unfinalized = report
        .extra
        .iter()
        .find(|(key, _)| key == "unfinalized_somewhere")
        .map(|(_, value)| value.as_str())
        .expect("slot_metrics reports it");
    assert_eq!(
        unfinalized, "0",
        "{}: judged slots left unfinalized somewhere",
        report.name
    );
}

/// F3 at 500 ms for 60 s: does the fallback of the first slots ever end?
/// Counts the fallback (MVBA) messages of slots 0..=4 sent after 30 s: a
/// non-zero count with no finalization is a fallback that keeps cycling, as
/// it did with a fixed MVBA view timeout.
#[test]
fn f3_two_slow_n4_500ms_60s() {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };
    let late_fallback = Arc::new(AtomicU64::new(0));
    let count = late_fallback.clone();
    let net = slow_inbound(base_net(), &[2, 3], Duration::from_millis(500)).tamper(
        "count only",
        move |_, _, sent, message| {
            if let SimMessage::Cadence(CadenceMessage::Slot(chorus @ ChorusMessage::Fallback(_))) =
                wire(message)
                && chorus.slot().0 <= 4
                && sent >= Timestamp::from_millis(30 * SECOND)
            {
                count.fetch_add(1, Ordering::Relaxed);
            }
            None
        },
    );
    let scenario = Scenario::steady("f3_slow2_n4_500_60s", 4, net, 60);
    let report = run(scenario, &protocol());
    let late_fallback = late_fallback.load(Ordering::Relaxed);
    println!("fallback messages of slots 0..=4 sent after 30 s: {late_fallback}");
    expect_safe(&report);
    // with a fixed MVBA view timeout, 6192 such messages and no finalization
    assert_eq!(
        late_fallback, 0,
        "the first slots' fallback is still cycling"
    );
    expect_all_judged_finalized(&report);
}

/// F3 at 150 and 200 ms, around Δ = 100 ms.
#[test]
fn f3_two_slow_n4_150ms_200ms() {
    f3("f3_slow2_n4_150", 150);
    f3("f3_slow2_n4_200", 200);
}

#[test]
fn f3_two_slow_n4_250ms() {
    f3("f3_slow2_n4_250", 250);
}

/// F3 at 500 ms, above the 3Δ = 300 ms base view timeout of the fallback
/// MVBA, whose fallback slots end only because the view timeout backs off.
/// With a fixed timeout no view completed: 60 slot finalizations (15 per
/// node), then the window stalled with 71 of the 86 judged slots unfinalized;
/// with the backoff, 352 and none left
#[test]
fn f3_two_slow_n4_500ms() {
    let report = f3("f3_slow2_n4_500", 500);
    expect_all_judged_finalized(&report);
}

#[test]
fn f3_two_slow_n4_1500ms() {
    f3("f3_slow2_n4_1500", 1_500);
}

// ---------------------------------------------------------------------------
// F4: a global stall with fallbacks in flight

fn f4(name: &str, n: u64, reach: u64, stall_seconds: u64, late: Option<TimestampDelta>) {
    let net = split_da(base_net(), n, 5, 2, reach, late).spread_release(DELTA.as_duration());
    let scenario = Scenario::stalled(name, n, net, stall_seconds);
    expect_safe(&run(scenario, &protocol()));
}

#[test]
fn f4_stall_3s_split_n4() {
    f4(
        "f4_stall3s_split_n4_late",
        4,
        2,
        3,
        Some(TimestampDelta::from_millis(150)),
    );
    f4("f4_stall3s_split_n4_drop", 4, 2, 3, None);
}

#[test]
fn f4_stall_3s_split_n7() {
    f4(
        "f4_stall3s_split_n7_late",
        7,
        3,
        3,
        Some(TimestampDelta::from_millis(150)),
    );
}

#[test]
fn f4_stall_10s_split_n4() {
    f4(
        "f4_stall10s_split_n4_late",
        4,
        2,
        10,
        Some(TimestampDelta::from_millis(150)),
    );
}

// ---------------------------------------------------------------------------
// F5: a backlog of held votes, without a Byzantine node

/// A 3 s global stall. Every slot's lane-0 proposal reaches only its
/// proposer (one positive vote, from a correct validator that participated
/// with the chunk), and the batch votes that are `⊥` in lane 0 from one
/// correct validator (node 3), sent before GST, are held to `GST + hold`:
/// the receivers hold 2 `⊥` + 1 positive = 2f `⊥` + 1 positive. The
/// positive vote exists only where its proposer opened the slot on time.
fn f5(name: &str, hold: TimestampDelta) {
    let window = stall_window(3);
    let net = split_da(base_net(), 4, 1, 0, 1, None);
    let voters = BTreeSet::from([node(3)]);
    let net = hold_negative_votes(net, voters, window.end, window.end + hold)
        .spread_release(DELTA.as_duration());
    let scenario = Scenario::stalled(name, 4, net, 3);
    expect_safe(&run(scenario, &protocol()));
}

/// Held ⊥ votes arrive 1 s after GST (beyond GST + Δ, outside the model).
#[test]
fn f5_backlog_hold_1s() {
    f5("f5_backlog_n4_hold1s", TimestampDelta::from_millis(1_000));
}

/// Held ⊥ votes arrive 60 ms after GST (inside GST + Δ).
#[test]
fn f5_backlog_hold_60ms() {
    f5("f5_backlog_n4_hold60ms", TimestampDelta::from_millis(60));
}

/// Control: only the single-receiver proposals, no stall, no held votes:
/// 1 positive + 3 `⊥` is an empty fast certificate.
#[test]
fn f5_control_no_stall() {
    let net = split_da(base_net(), 4, 1, 0, 1, None);
    expect_safe(&run(
        Scenario::steady("f5_control_n4", 4, net, 10),
        &protocol(),
    ));
}
