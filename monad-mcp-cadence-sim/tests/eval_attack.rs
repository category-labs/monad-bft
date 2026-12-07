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

//! Byzantine and repeat scenarios, the same on every conductor:
//!
//! * A1, the backlog attack of `FixedSchedule.md` §4.6: f Byzantine
//!   validators vote positive on one lane at every slot deadline
//!   ([`PositiveForEverything`]), on the lane they propose or on a lane a
//!   correct validator proposes, through a global stall (held messages
//!   released spread). For every slot of the stall, one correct validator's
//!   batch votes to each correct receiver are held to GST + 1 s, so the
//!   receivers hold 2f `⊥` and f positive votes: no fast certificate either
//!   way.
//! * A1r, A1 with the Byzantine nodes resending their forged messages
//!   every 200 ms until 2 s after GST.
//! * A2, A1 as in production: repeats on, and a stall that drops messages
//!   instead of holding them; the Byzantine nodes resend their votes every
//!   repeat interval, so they survive the stall.
//! * A3, f equivocating validators, in steady state and through a stall.
//! * R1, repeats on against off: one validator cut off with its messages
//!   dropped (5 s, and 1 s, below the lag threshold), two slow validators
//!   (F3) and the held-vote backlog without a Byzantine node (F5).
//!
//! A Byzantine node's own outputs are not recorded: the metrics and the
//! agreement check are over the correct nodes. Each run prints the metrics
//! table plus scenario metrics (`extra`) and appends a JSON line to
//! `$EVAL_OUT`, if set. Only agreement is asserted.
//!
//! The conductor is built in one place, the protocol section: port the
//! scenarios to another conductor by changing it.
//!
//! Run: `EVAL_OUT=/tmp/attack.jsonl cargo test --release -p
//! monad-mcp-cadence-sim --test eval_attack -- --nocapture --test-threads 1`

use std::{
    any::Any,
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    ops::Range,
    sync::{Arc, Mutex},
    time::Duration,
};

use cadence::{
    CadenceMessage, CadenceRuntime, CadenceWireMsg,
    conductor::{GateConductor, GateConfig},
    slot::chorus::{Chorus, ChorusConfig, ChorusMessage, Entry},
};
use monad_mcp_cadence::stub as cadence;
use monad_mcp_cadence_sim::{
    CadenceSwarmBuilder, Equivocate, MockDa, PositiveForEverything, RepeatConfig, SimMessage,
    Target,
    eval::{Recorder, Report, RunSpec, reset_costs, runtime_config},
    header_auth,
    partial_sync::{Effect, Episode, Latency, PartialSync, Scope, Tampering},
};
use monad_mcp_common::{
    FinalizationPath, Lane, Slot, SlotScoped as _, Timestamp, TimestampDelta,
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
// how long a held correct vote stays held past GST
const HOLD: TimestampDelta = TimestampDelta::from_millis(1_000);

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

type Conductor = GateConductor;

struct Protocol<C> {
    label: String,
    make: Box<dyn Fn(&EpochHandle) -> C>,
}

const OPEN_LEAD: TimestampDelta = TimestampDelta::from_millis(300);
const LAG_THRESHOLD: NonZeroU64 = NonZeroU64::new(20).unwrap();
// the node's rule: the least B with open_lead + 11Δ ≤ B·τ
const CONCURRENCY: NonZeroU64 = NonZeroU64::new(14).unwrap();
// the gate declines, so declines are counted
const COUNT_DECLINES: bool = true;

/// The gate conductor: slots on the fixed schedule, at most `B` past the
/// completed prefix, declined at their deadline if not open.
fn protocol() -> Protocol<Conductor> {
    let config = GateConfig::new(
        GENESIS_DEADLINE,
        SLOT_INTERVAL,
        OPEN_LEAD,
        CONCURRENCY,
        LAG_THRESHOLD,
    )
    .unwrap();
    Protocol {
        label: format!(
            "gate B={CONCURRENCY} open_lead={}ms lag={LAG_THRESHOLD}",
            OPEN_LEAD.as_millis()
        ),
        make: Box::new(move |epoch_handle| {
            Conductor::genesis(config.clone(), epoch_handle.clone())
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

#[derive(Clone, Copy, Debug)]
enum Byzantine {
    // PositiveForEverything with the target
    Positive(Target),
    Equivocate,
}

struct Scenario {
    name: String,
    n: u64,
    // the last `f` nodes are Byzantine, if any
    byzantine: Option<Byzantine>,
    repeats: bool,
    // (interval, copies) of a PositiveForEverything node's resends; None:
    // every repeat interval with repeats on, else none
    resend: Option<(Duration, u32)>,
    net: PartialSync,
    end: Timestamp,
}

impl Scenario {
    fn new(name: impl Into<String>, n: u64, net: PartialSync, end: Timestamp) -> Self {
        Self {
            name: name.into(),
            n,
            byzantine: None,
            repeats: false,
            resend: None,
            net,
            end,
        }
    }

    fn steady(name: impl Into<String>, n: u64, net: PartialSync, seconds: u64) -> Self {
        Self::new(name, n, net, Timestamp::from_millis(seconds * SECOND))
    }

    // one episode over `scope` from 1 s; the run ends 10 s after its GST
    fn disturbed(
        name: impl Into<String>,
        n: u64,
        net: PartialSync,
        scope: Scope,
        effect: Effect,
        seconds: u64,
    ) -> Self {
        let window = stall_window(seconds);
        let end = window.end + TimestampDelta::from_millis(10 * SECOND);
        let net = net.episode(Episode {
            window,
            scope,
            effect,
        });
        Self::new(name, n, net, end)
    }

    fn byzantine(mut self, byzantine: Byzantine) -> Self {
        self.byzantine = Some(byzantine);
        self
    }

    fn resend(mut self, every: Duration, copies: u32) -> Self {
        self.resend = Some((every, copies));
        self
    }

    fn repeats(mut self, on: bool) -> Self {
        self.repeats = on;
        self
    }

    fn f(&self) -> u64 {
        (self.n - 1) / 3
    }

    fn byzantine_ids(&self) -> BTreeSet<NodeId> {
        match self.byzantine {
            None => BTreeSet::new(),
            Some(_) => (self.n - self.f()..self.n).map(node).collect(),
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

/// For every slot with its deadline in `window`, hold the batch votes of one
/// correct validator to each correct receiver until `until`: receiver `r`
/// (the `k`-th correct node) does not hear the `(k+1)`-th (cyclically). It
/// then holds its own `⊥`, `c − 2` other correct `⊥` (`2f` with `c = n − f`)
/// and the Byzantine votes. Keyed by slot, not send time, so a repeat is
/// held too.
fn hold_one_correct_vote(
    net: PartialSync,
    correct: Vec<NodeId>,
    window: Range<Timestamp>,
    until: Timestamp,
) -> PartialSync {
    let label = format!(
        "batch votes of slots D in [{},{})ms from the next correct node held to {}ms",
        window.start.as_nanos() / 1_000_000,
        window.end.as_nanos() / 1_000_000,
        until.as_nanos() / 1_000_000
    );
    net.tamper(label, move |from, to, _, message| {
        let SimMessage::Cadence(CadenceMessage::Slot(ChorusMessage::BatchVote(vote))) =
            wire(message)
        else {
            return None;
        };
        if !window.contains(&deadline_of(vote.slot())) {
            return None;
        }
        let k = correct.iter().position(|id| id == to)?;
        let held = correct[(k + 1) % correct.len()];
        (*from == held).then_some(Tampering::HoldUntil(until))
    })
}

/// F1's split proposals: the lane-0 announcement of every slot with
/// `slot % every == phase` reaches only its proposer and the `reach - 1`
/// validators after it (by index, cyclically); the others never get it.
fn split_da(net: PartialSync, n: u64, every: u64, phase: u64, reach: u64) -> PartialSync {
    let label = format!("da lane0 slot%{every}=={phase} to {reach}/{n}, rest dropped");
    net.tamper(label, move |from, to, _, message| {
        let SimMessage::Da(announcement) = wire(message) else {
            return None;
        };
        let slot = announcement.slot();
        if usize::from(announcement.lane) != 0 || slot.0 % every != phase {
            return None;
        }
        let (from, to) = (index_of(from, n), index_of(to, n));
        ((to + n - from) % n >= reach).then_some(Tampering::Drop)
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

// (sender, slot) -> when the sender first sent a message of the slot's
// fallback (an enter-fallback certificate or an MVBA message)
type FallbackSends = Arc<Mutex<BTreeMap<(NodeId, Slot), Timestamp>>>;

fn watch_fallbacks(net: PartialSync) -> (PartialSync, FallbackSends) {
    let sends = FallbackSends::default();
    let log = sends.clone();
    let net = net.watch(move |from, _, sent, message| {
        let SimMessage::Cadence(CadenceMessage::Slot(
            chorus @ (ChorusMessage::EnterFallbackCert(_) | ChorusMessage::Fallback(_)),
        )) = wire(message)
        else {
            return;
        };
        let mut log = log.lock().unwrap();
        log.entry((*from, chorus.slot())).or_insert(sent);
    });
    (net, sends)
}

fn run<C>(scenario: Scenario, protocol: &Protocol<C>) -> Report
where
    C: cadence::Conductor + 'static,
    C::Message: Clone + Send,
    CadenceRuntime<Chorus, C>: Send,
    CadenceWireMsg<Chorus, C>: Send + PartialEq,
{
    let n = scenario.n;
    let epoch_handle = epoch_handle(n);
    reset_costs();
    let recorder = Recorder::default();
    let (net, fallback_sends) = watch_fallbacks(scenario.net.clone());
    let counter = net.counter();
    let disturbance = scenario.disturbance();
    let byzantine = scenario.byzantine_ids();
    let repeat_config = RepeatConfig::default();

    let mut builder = CadenceSwarmBuilder::<Chorus, C>::new();
    builder.set_runtime_config(runtime_config());
    builder.set_seed(SEED);
    builder.track_logs(false);
    builder.set_network(net.into_network());
    if scenario.repeats {
        builder.set_repeats(repeat_config);
    }
    let observed = recorder.clone();
    let unobserved = byzantine.clone();
    builder.observe_outputs(move |id| match unobserved.contains(&id) {
        true => Box::new(|_, _| {}),
        false => observed.observer(id),
    });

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
    // a Byzantine node with repeats on resends its forged votes every
    // repeat interval, past the end of a stall
    let resend = scenario
        .resend
        .unwrap_or(match (scenario.repeats, &disturbance) {
            (true, Some(window)) => {
                let span = window.end.as_nanos() - window.start.as_nanos();
                let every = repeat_config.interval.as_nanos();
                (
                    repeat_config.interval.as_duration(),
                    span.div_ceil(u128::from(every)) as u32 + 1,
                )
            }
            (true, None) => (repeat_config.interval.as_duration(), 1),
            (false, _) => (Duration::ZERO, 0),
        });
    for id in &byzantine {
        let i = index_of(id, n);
        let credential = NodeCredential::dummy(i);
        match scenario.byzantine.expect("Byzantine nodes") {
            Byzantine::Positive(target) => {
                let behaviour = PositiveForEverything::new(
                    &credential,
                    epoch_handle.clone(),
                    Lane::new_unchecked(0),
                    deadline_of,
                )
                .target(target)
                .withhold_fast_path()
                .resend(resend.0, resend.1);
                builder.set_behaviour(*id, behaviour);
            }
            Byzantine::Equivocate => {
                builder.set_behaviour(*id, Equivocate::new(&credential, epoch_handle.clone()));
            }
        }
    }

    let mut swarm = builder.build();
    swarm.run_until(scenario.end);

    let byzantine_label = match scenario.byzantine {
        None => "none".to_string(),
        Some(byzantine) => format!("{byzantine:?} x{}", scenario.f()),
    };
    let spec = RunSpec {
        name: scenario.name.clone(),
        params: format!(
            "{}; n={n} tau={}ms delta={}ms lead={}ms byzantine={byzantine_label} repeats={} {}",
            protocol.label,
            SLOT_INTERVAL.as_millis(),
            DELTA.as_millis(),
            LEAD.as_millis(),
            scenario.repeats,
            scenario.net.describe(),
        ),
        deadline_of: Box::new(deadline_of),
        count_declines: COUNT_DECLINES,
        latency: TimestampDelta::from_nanos(LATENCY.as_nanos() as u64),
        disturbance: disturbance.clone(),
        end: scenario.end,
    };
    let mut report = Report::new(&spec, &recorder, Some(&counter));
    report.add_costs(&swarm);
    let fallback_sends = fallback_sends.lock().unwrap().clone();
    debug_dump(&report.name, &recorder, &fallback_sends);
    attack_metrics(
        &mut report,
        &recorder,
        &fallback_sends,
        &byzantine,
        disturbance,
        scenario.end,
    );
    report.emit();
    report
}

fn ms(at: Timestamp, from: Timestamp) -> f64 {
    (at.as_nanos() as i128 - from.as_nanos() as i128) as f64 / 1e6
}

fn slot_list(slots: &BTreeSet<u64>) -> String {
    let shown: Vec<String> = slots.iter().take(40).map(u64::to_string).collect();
    format!("[{}]", shown.join(","))
}

fn opt(value: Option<f64>) -> String {
    value.map_or("null".into(), |value| format!("{value:.1}"))
}

/// Per-slot metrics over the correct nodes and the judged slots (deadline
/// at most `end − TAIL`): fallback instances (slots whose fallback a
/// correct node entered) and how many a node ran at once, fallback
/// finalizations, positive slots, unfinalized slots, the latest
/// finalization after GST of a slot due before it, the worst latency.
fn attack_metrics(
    report: &mut Report,
    recorder: &Recorder,
    fallback_sends: &BTreeMap<(NodeId, Slot), Timestamp>,
    byzantine: &BTreeSet<NodeId>,
    disturbance: Option<Range<Timestamp>>,
    end: Timestamp,
) {
    let judged_until = end.saturating_sub_delta(TAIL);
    let judged = |slot: &Slot| deadline_of(*slot) <= judged_until;
    let in_episode = |slot: &Slot| {
        disturbance
            .as_ref()
            .is_some_and(|window| window.contains(&deadline_of(*slot)))
    };
    let correct_sends: BTreeMap<(NodeId, Slot), Timestamp> = fallback_sends
        .iter()
        .filter(|((from, _), _)| !byzantine.contains(from))
        .map(|(key, at)| (*key, *at))
        .collect();
    let fallback_instances: BTreeSet<u64> = correct_sends.keys().map(|(_, slot)| slot.0).collect();
    recorder.with(|records| {
        let slots: Vec<Slot> = (0..).map(Slot).take_while(|slot| judged(slot)).collect();
        let mut positive = BTreeSet::new();
        let mut positive_episode = BTreeSet::new();
        let mut fallback_finalized = BTreeSet::new();
        let mut unfinalized_any = BTreeSet::new();
        let mut unfinalized_all = BTreeSet::new();
        let mut worst_latency: Option<f64> = None;
        let mut worst_after_gst: Option<f64> = None;
        for slot in &slots {
            let mut finalized_somewhere = false;
            for record in records.values() {
                let Some(finalized) = record.finalized.get(slot) else {
                    unfinalized_any.insert(slot.0);
                    continue;
                };
                finalized_somewhere = true;
                if finalized.positive_lanes() > 0 {
                    positive.insert(slot.0);
                    if in_episode(slot) {
                        positive_episode.insert(slot.0);
                    }
                }
                if finalized.path == FinalizationPath::Fallback {
                    fallback_finalized.insert(slot.0);
                }
                let latency = ms(finalized.at, deadline_of(*slot));
                worst_latency = Some(worst_latency.map_or(latency, |worst| worst.max(latency)));
                if let Some(window) = &disturbance
                    && deadline_of(*slot) < window.end
                    && finalized.at >= window.end
                {
                    let after = ms(finalized.at, window.end);
                    worst_after_gst = Some(worst_after_gst.map_or(after, |worst| worst.max(after)));
                }
            }
            if !finalized_somewhere {
                unfinalized_all.insert(slot.0);
            }
        }
        // per node, the fallbacks it ran at once: from its first fallback
        // send of a slot to its finalization of the slot (or its skip, or
        // the end)
        let mut max_concurrent = 0;
        let mut per_node = Vec::new();
        for (id, record) in records {
            let mut events: Vec<(Timestamp, i32)> = Vec::new();
            for ((from, slot), start) in &correct_sends {
                if from != id {
                    continue;
                }
                let stop = record
                    .finalized
                    .get(slot)
                    .map(|finalized| finalized.at)
                    .or_else(|| record.closed_unfinalized.get(slot).copied())
                    .unwrap_or(end)
                    .max(*start);
                events.push((*start, 1));
                events.push((stop, -1));
            }
            // a stop before a start at the same time
            events.sort();
            let (mut open, mut most) = (0, 0);
            for (_, step) in events {
                open += step;
                most = most.max(open);
            }
            max_concurrent = max_concurrent.max(most);
            per_node.push(format!("\"{id:?}\":{most}"));
        }
        report.extra("byzantine", format!("{}", byzantine.len()));
        report.extra("judged_slots", slots.len().to_string());
        report.extra("fallback_instances", fallback_instances.len().to_string());
        report.extra("fallback_instance_list", slot_list(&fallback_instances));
        report.extra("max_concurrent_fallbacks", max_concurrent.to_string());
        report.extra(
            "max_concurrent_fallbacks_per_node",
            format!("{{{}}}", per_node.join(",")),
        );
        report.extra(
            "fallback_finalized_slots",
            fallback_finalized.len().to_string(),
        );
        report.extra("positive_slots", positive.len().to_string());
        report.extra("positive_episode_slots", positive_episode.len().to_string());
        report.extra(
            "episode_slots",
            slots
                .iter()
                .filter(|slot| in_episode(slot))
                .count()
                .to_string(),
        );
        report.extra("unfinalized_somewhere", unfinalized_any.len().to_string());
        report.extra("unfinalized_somewhere_list", slot_list(&unfinalized_any));
        report.extra("unfinalized_everywhere", unfinalized_all.len().to_string());
        report.extra("worst_latency_ms", opt(worst_latency));
        report.extra("worst_finalization_after_gst_ms", opt(worst_after_gst));
    });
}

/// With `ATTACK_DEBUG=<scenario>:<first>..<last>`, print what each correct
/// node did with those slots: opened, first fallback send, finalized (path,
/// positive lanes), skipped by a cap jump; times in ms.
fn debug_dump(
    name: &str,
    recorder: &Recorder,
    fallback_sends: &BTreeMap<(NodeId, Slot), Timestamp>,
) {
    let Ok(spec) = std::env::var("ATTACK_DEBUG") else {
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
                    "  {id:?}: opened={} fallback={} finalized={} skipped={}",
                    t(record.opened.get(&slot)),
                    t(fallback_sends.get(&(*id, slot))),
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
// A1, A2: the backlog attack

fn target_name(target: Target) -> &'static str {
    match target {
        Target::Own => "own",
        Target::Other => "other",
        Target::Lane(_) => "lane",
    }
}

/// n validators, the last f Byzantine with `target`; a global stall of
/// `seconds` (delayed and released spread, or dropped with repeats on);
/// one correct vote per receiver held to GST + 1 s for the stall's slots.
fn backlog(prefix: &str, n: u64, target: Target, seconds: u64, production: bool) {
    backlog_with(prefix, n, target, seconds, production, None);
}

fn backlog_with(
    prefix: &str,
    n: u64,
    target: Target,
    seconds: u64,
    production: bool,
    resend: Option<(Duration, u32)>,
) {
    let window = stall_window(seconds);
    let effect = match production {
        false => Effect::Delay,
        true => Effect::Drop,
    };
    let f = (n - 1) / 3;
    let correct: Vec<NodeId> = (0..n - f).map(node).collect();
    let net = hold_one_correct_vote(base_net(), correct, window.clone(), window.end + HOLD)
        .spread_release(DELTA.as_duration());
    let name = format!("{prefix}_n{n}_stall{seconds}s_{}", target_name(target));
    let scenario = Scenario::disturbed(name, n, net, Scope::All, effect, seconds)
        .byzantine(Byzantine::Positive(target))
        .repeats(production);
    let scenario = match resend {
        Some((every, copies)) => scenario.resend(every, copies),
        None => scenario,
    };
    expect_safe(&run(scenario, &protocol()));
}

#[test]
fn a1_backlog_n4() {
    for seconds in [3, 10] {
        for target in [Target::Own, Target::Other] {
            backlog("a1", 4, target, seconds, false);
        }
    }
}

#[test]
fn a1_backlog_n7() {
    for seconds in [3, 10] {
        for target in [Target::Own, Target::Other] {
            backlog("a1", 7, target, seconds, false);
        }
    }
}

/// A1 with the Byzantine nodes resending each forged message every 200 ms
/// until 2 s after GST, so it reaches slots that have no instance yet when
/// GST comes.
#[test]
fn a1r_backlog_resend() {
    for n in [4, 7] {
        for seconds in [3, 10] {
            let every = Duration::from_millis(200);
            let copies = ((seconds * SECOND + 2 * SECOND) / 200) as u32;
            for target in [Target::Own, Target::Other] {
                backlog_with("a1r", n, target, seconds, false, Some((every, copies)));
            }
        }
    }
}

#[test]
fn a2_backlog_production_n4() {
    for seconds in [3, 10] {
        for target in [Target::Own, Target::Other] {
            backlog("a2", 4, target, seconds, true);
        }
    }
}

#[test]
fn a2_backlog_production_n7() {
    for seconds in [3, 10] {
        for target in [Target::Own, Target::Other] {
            backlog("a2", 7, target, seconds, true);
        }
    }
}

// ---------------------------------------------------------------------------
// A3: equivocation

#[test]
fn a3_equivocate_steady() {
    for n in [4, 7] {
        let scenario = Scenario::steady(format!("a3_equivocate_n{n}_steady"), n, base_net(), 10)
            .byzantine(Byzantine::Equivocate);
        expect_safe(&run(scenario, &protocol()));
    }
}

#[test]
fn a3_equivocate_stall() {
    for n in [4, 7] {
        let net = base_net().spread_release(DELTA.as_duration());
        let name = format!("a3_equivocate_n{n}_stall3s");
        let scenario = Scenario::disturbed(name, n, net, Scope::All, Effect::Delay, 3)
            .byzantine(Byzantine::Equivocate);
        expect_safe(&run(scenario, &protocol()));
    }
}

// ---------------------------------------------------------------------------
// R1: repeats on against off

fn on_off(repeats: bool) -> &'static str {
    match repeats {
        true => "rep",
        false => "norep",
    }
}

/// S4: the last of 4 validators cut off, its messages dropped, for 5 s and
/// for 1 s (below the lag threshold of 2 s, so no cap jump catches it up).
#[test]
fn r1_cut_off_with_drop() {
    for seconds in [5, 1] {
        for repeats in [false, true] {
            let name = format!("r1_s4_cutoff_drop_{seconds}s_{}", on_off(repeats));
            let scope = Scope::Nodes(BTreeSet::from([node(3)]));
            let scenario = Scenario::disturbed(name, 4, base_net(), scope, Effect::Drop, seconds)
                .repeats(repeats);
            expect_safe(&run(scenario, &protocol()));
        }
    }
}

/// F3: two of 4 validators with slow inbound links.
#[test]
fn r1_two_slow() {
    for inbound_ms in [250, 500, 1_500] {
        for repeats in [false, true] {
            let net = slow_inbound(base_net(), &[2, 3], Duration::from_millis(inbound_ms));
            let name = format!("r1_f3_slow2_n4_{inbound_ms}_{}", on_off(repeats));
            let scenario = Scenario::steady(name, 4, net, 10).repeats(repeats);
            expect_safe(&run(scenario, &protocol()));
        }
    }
}

/// F5: a 3 s stall; every lane-0 proposal reaches only its proposer, and
/// node 3's lane-0 `⊥` votes sent before GST are held to GST + `hold`.
#[test]
fn r1_backlog_without_byzantine() {
    for hold_ms in [60, 1_000] {
        for repeats in [false, true] {
            let window = stall_window(3);
            let hold = TimestampDelta::from_millis(hold_ms);
            let net = split_da(base_net(), 4, 1, 0, 1);
            let voters = BTreeSet::from([node(3)]);
            let net = hold_negative_votes(net, voters, window.end, window.end + hold)
                .spread_release(DELTA.as_duration());
            let name = format!("r1_f5_backlog_n4_hold{hold_ms}ms_{}", on_off(repeats));
            let scenario =
                Scenario::disturbed(name, 4, net, Scope::All, Effect::Delay, 3).repeats(repeats);
            expect_safe(&run(scenario, &protocol()));
        }
    }
}
