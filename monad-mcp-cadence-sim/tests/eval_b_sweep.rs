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

//! A sweep of the gate's concurrency bound `B` (and of `open_lead`) over the
//! scenarios of `eval_scenarios` and `eval_stress`: steady state, a global
//! stall, split proposals (fallbacks), slow validators, a stall with split
//! proposals. Each run appends one compact JSON line to `$EVAL_OUT` (if set)
//! and prints a one-line summary. Only safety is asserted.
//!
//! The runs are independent and run on `$BSWEEP_THREADS` threads (default:
//! the available parallelism). `$BSWEEP_FILTER` keeps the runs whose name
//! contains it.
//!
//! Run: `EVAL_OUT=/tmp/bsweep.jsonl cargo test --release -p
//! monad-mcp-cadence-sim --test eval_b_sweep -- --nocapture --ignored`

use std::{
    any::Any,
    collections::BTreeSet,
    io::Write as _,
    num::NonZeroU64,
    ops::Range,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use cadence::{
    CadenceWireMsg,
    conductor::{GateConductor, GateConfig},
    slot::chorus::{Chorus, ChorusConfig},
};
use monad_mcp_cadence::stub as cadence;
use monad_mcp_cadence_sim::{
    CadenceSwarmBuilder, MockDa, SimMessage,
    eval::{Recorder, Report, RunSpec, reset_costs, runtime_config},
    header_auth,
    partial_sync::{Effect, Episode, Latency, PartialSync, Scope, Tampering},
};
use monad_mcp_common::{
    FinalizationPath, Slot, Timestamp, TimestampDelta,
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
const LAG_THRESHOLD: NonZeroU64 = NonZeroU64::new(20).unwrap();
const SECOND: u64 = 1_000;
// slots whose deadline is within TAIL of the run's end are not judged
const TAIL: TimestampDelta = TimestampDelta::from_millis(1_000);

const B_VALUES: [u64; 11] = [2, 3, 4, 6, 8, 10, 14, 18, 22, 30, 50];
const SEEDS: [u64; 3] = [7, 11, 23];

fn proposer_config() -> ProposerScheduleConfig {
    ProposerScheduleConfig {
        concurrent_proposers: 2,
        observation_cutoff: 5,
        rotation_slack: 5,
        slots_per_epoch: 1_000_000,
    }
}

type Conductor = GateConductor;
type Wire = CadenceWireMsg<Chorus, Conductor>;

/// The protocol parameters of one run.
#[derive(Clone, Copy, Debug)]
struct Params {
    b: u64,
    open_lead_ms: u64,
    lead_ms: u64,
    min_lead_ms: u64,
    seed: u64,
}

impl Params {
    fn base(b: u64, seed: u64) -> Self {
        Self {
            b,
            open_lead_ms: 300,
            lead_ms: 300,
            min_lead_ms: 100,
            seed,
        }
    }
}

/// The scenarios, after `eval_scenarios` and `eval_stress`.
#[derive(Clone, Copy, Debug)]
enum Kind {
    /// S1: steady state, n = 4
    Steady,
    /// S6: steady state, n = 4, latency U(5..90) ms
    Jitter,
    /// S2: global stall from 1 s, held messages released spread over Δ
    Stall { seconds: u64 },
    /// F1: every 5th slot's lane-0 proposal reaches `reach` of `n`, the rest
    /// get it at D + 150 ms (`late`) or never
    Split { n: u64, reach: u64, late: bool },
    /// F2/F3: validators with slow inbound links, optionally F1's split
    Slow {
        n: u64,
        slow: &'static [u64],
        inbound_ms: u64,
        split: bool,
    },
    /// F4: stall with F1's split, released spread
    StallSplit { n: u64, reach: u64, seconds: u64 },
}

impl Kind {
    fn name(&self) -> String {
        match *self {
            Self::Steady => "s1_steady".into(),
            Self::Jitter => "s6_jitter".into(),
            Self::Stall { seconds } => format!("s2_stall{seconds}s"),
            Self::Split { n, late, .. } => {
                format!("f1_split_n{n}_{}", if late { "late" } else { "drop" })
            }
            Self::Slow {
                n,
                slow,
                inbound_ms,
                split,
            } => format!(
                "{}_slow{}_n{n}_{inbound_ms}{}",
                if n == 4 && slow.len() == 2 {
                    "f3"
                } else {
                    "f2"
                },
                slow.len(),
                if split { "_split" } else { "" }
            ),
            Self::StallSplit { n, seconds, .. } => format!("f4_stall{seconds}s_split_n{n}"),
        }
    }

    fn n(&self) -> u64 {
        match *self {
            Self::Steady | Self::Jitter | Self::Stall { .. } => 4,
            Self::Split { n, .. } | Self::Slow { n, .. } | Self::StallSplit { n, .. } => n,
        }
    }

    fn slow_nodes(&self) -> Vec<u64> {
        match *self {
            Self::Slow { slow, .. } => slow.to_vec(),
            _ => Vec::new(),
        }
    }

    // (network, end, disturbance)
    fn build(&self) -> (PartialSync, Timestamp, Option<Range<Timestamp>>) {
        let base = || PartialSync::new(Latency::Constant(LATENCY));
        let ten = Timestamp::from_millis(10 * SECOND);
        let late = Some(TimestampDelta::from_millis(150));
        match *self {
            Self::Steady => (base(), ten, None),
            Self::Jitter => (
                PartialSync::new(Latency::Uniform {
                    min: Duration::from_millis(5),
                    max: Duration::from_millis(90),
                }),
                ten,
                None,
            ),
            Self::Stall { seconds } => stalled(base().spread_release(DELTA.as_duration()), seconds),
            Self::Split { n, reach, late: l } => (
                split_da(base(), n, 5, 2, reach, if l { late } else { None }),
                ten,
                None,
            ),
            Self::Slow {
                n,
                slow,
                inbound_ms,
                split,
            } => {
                let mut net = base();
                for i in slow {
                    net = net.slow_inbound(
                        node(*i),
                        Latency::Constant(Duration::from_millis(inbound_ms)),
                    );
                }
                if split {
                    net = split_da(net, n, 5, 2, if n == 7 { 3 } else { 2 }, late);
                }
                (net, ten, None)
            }
            Self::StallSplit { n, reach, seconds } => stalled(
                split_da(base(), n, 5, 2, reach, late).spread_release(DELTA.as_duration()),
                seconds,
            ),
        }
    }
}

fn stalled(net: PartialSync, seconds: u64) -> (PartialSync, Timestamp, Option<Range<Timestamp>>) {
    let window = Timestamp::from_millis(SECOND)..Timestamp::from_millis((1 + seconds) * SECOND);
    let end = window.end + TimestampDelta::from_millis(5 * SECOND);
    let net = net.episode(Episode {
        window: window.clone(),
        scope: Scope::All,
        effect: Effect::Delay,
    });
    (net, end, Some(window))
}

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

/// As in `eval_stress`: the lane-0 announcement of every slot with
/// `slot % every == phase` reaches only its proposer and the `reach - 1`
/// validators after it; the others get it never or at `D_s + late`.
fn split_da(
    net: PartialSync,
    n: u64,
    every: u64,
    phase: u64,
    reach: u64,
    late: Option<TimestampDelta>,
) -> PartialSync {
    let label = format!("split lane0 slot%{every}=={phase} to {reach}/{n} late={late:?}");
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

fn ms(at: Timestamp, from: Timestamp) -> f64 {
    (at.as_nanos() as i128 - from.as_nanos() as i128) as f64 / 1e6
}

fn quantile(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    Some(sorted[rank.clamp(1, sorted.len()) - 1])
}

fn num(value: Option<f64>) -> String {
    value.map_or("null".into(), |value| format!("{value:.1}"))
}

fn q(mut values: Vec<f64>) -> String {
    values.sort_by(f64::total_cmp);
    format!(
        "{{\"n\":{},\"med\":{},\"p99\":{},\"max\":{}}}",
        values.len(),
        num(quantile(&values, 50.0)),
        num(quantile(&values, 99.0)),
        num(quantile(&values, 100.0))
    )
}

struct Job {
    kind: Kind,
    params: Params,
    tag: &'static str,
}

impl Job {
    fn name(&self) -> String {
        let p = &self.params;
        format!(
            "{}/{} B={} ol={} lead={} min_lead={} seed={}",
            self.tag,
            self.kind.name(),
            p.b,
            p.open_lead_ms,
            p.lead_ms,
            p.min_lead_ms,
            p.seed
        )
    }
}

/// One run: the JSON line, and whether it was safe.
fn run(job: &Job) -> (String, bool) {
    let Job { kind, params, tag } = job;
    let n = kind.n();
    let (net, end, disturbance) = kind.build();
    let open_lead = TimestampDelta::from_millis(params.open_lead_ms);
    let config = GateConfig::new(
        GENESIS_DEADLINE,
        SLOT_INTERVAL,
        open_lead,
        NonZeroU64::new(params.b).unwrap(),
        LAG_THRESHOLD,
    )
    .unwrap();
    let epoch_handle = epoch_handle(n);
    reset_costs();
    let recorder = Recorder::default();
    let counter = net.counter();

    let mut builder = CadenceSwarmBuilder::<Chorus, Conductor>::new();
    builder.set_runtime_config(runtime_config());
    builder.set_seed(params.seed);
    builder.track_logs(false);
    builder.set_network(net.clone().into_network());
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
                lead: TimestampDelta::from_millis(params.lead_ms),
                min_lead: TimestampDelta::from_millis(params.min_lead_ms),
                observation_cutoff: proposer_config().observation_cutoff,
            },
        );
        builder.add_proposer_node(
            id,
            GateConductor::genesis(config.clone(), epoch_handle.clone()),
            slot_config,
            epoch_handle.clone(),
            planner,
            da,
            |_, _, _| {},
        );
    }
    let mut swarm = builder.build();
    swarm.run_until(end);

    let spec = RunSpec {
        name: kind.name(),
        params: String::new(),
        deadline_of: Box::new(deadline_of),
        count_declines: true,
        latency: TimestampDelta::from_nanos(LATENCY.as_nanos() as u64),
        disturbance: disturbance.clone(),
        end,
    };
    let mut report = Report::new(&spec, &recorder, Some(&counter));
    report.add_costs(&swarm);
    let safe = report.safe.is_ok();

    let judged_until = end.saturating_sub_delta(TAIL);
    let slots: Vec<Slot> = (0..)
        .map(Slot)
        .take_while(|slot| deadline_of(*slot) <= judged_until)
        .collect();
    let slow: BTreeSet<NodeId> = kind.slow_nodes().into_iter().map(node).collect();
    let fields = recorder.with(|records| {
        let mut positive_slots = 0;
        let mut positive_lanes = 0;
        let mut fallback_slots = 0;
        let mut mixed = 0;
        let mut mixed_positive = 0;
        let mut nobody_on_time = 0;
        let mut unfinalized_somewhere = 0;
        let mut unfinalized_everywhere = 0;
        let mut positive_in_episode = 0;
        let mut episode_slots = 0;
        let mut fallback_latency = Vec::new();
        let mut fast_latency = Vec::new();
        // (node, slot) opened after start(s) (the gate held it), and of those
        // opened within min_lead of D (a proposal is withheld) or after D
        let mut gate_late = 0;
        let mut gate_late_withhold = 0;
        let mut opened_after_deadline = 0;
        for slot in &slots {
            let deadline = deadline_of(*slot);
            let start = deadline.saturating_sub_delta(open_lead);
            let outcome = records
                .values()
                .find_map(|record| record.finalized.get(slot));
            let positive = outcome.is_some_and(|f| f.positive_lanes() > 0);
            if positive {
                positive_slots += 1;
            }
            positive_lanes += outcome.map_or(0, |f| f.positive_lanes());
            if let Some(window) = &disturbance
                && window.contains(&deadline)
            {
                episode_slots += 1;
                positive_in_episode += usize::from(positive);
            }
            let on_time = records
                .values()
                .filter(|r| r.opened.get(slot).is_some_and(|at| *at <= deadline))
                .count();
            if on_time == 0 {
                nobody_on_time += 1;
            }
            if on_time > 0 && on_time < records.len() {
                mixed += 1;
                mixed_positive += usize::from(positive);
            }
            let mut fallback = false;
            let mut unfinalized = 0;
            for record in records.values() {
                if let Some(at) = record.opened.get(slot)
                    && ms(*at, start) > 0.5
                {
                    gate_late += 1;
                    if ms(deadline, *at) <= params.min_lead_ms as f64 {
                        gate_late_withhold += 1;
                    }
                    if *at > deadline {
                        opened_after_deadline += 1;
                    }
                }
                match record.finalized.get(slot) {
                    Some(f) if f.path == FinalizationPath::Fallback => {
                        fallback = true;
                        fallback_latency.push(ms(f.at, deadline));
                    }
                    Some(f) => fast_latency.push(ms(f.at, deadline)),
                    None => unfinalized += 1,
                }
            }
            fallback_slots += usize::from(fallback);
            unfinalized_somewhere += usize::from(unfinalized > 0);
            unfinalized_everywhere += usize::from(unfinalized == records.len());
        }

        // live slot instances per node over time: from the earlier of open
        // and decline (D_s, if neither opened nor finalized nor skipped by
        // then) until finalized or skipped by a cap jump
        let mut max_instances = 0;
        let mut max_declined_live = 0;
        let mut max_open = 0;
        let mut cap_skipped = 0;
        let mut per_node_latency = Vec::new();
        let mut slow_latency = Vec::new();
        for (id, record) in records {
            max_open = max_open.max(record.max_open);
            cap_skipped += record
                .closed_unfinalized
                .keys()
                .filter(|slot| deadline_of(**slot) <= judged_until)
                .count();
            let mut events: Vec<(Timestamp, i64, bool)> = Vec::new();
            let all_slots = (0..).map(Slot).take_while(|slot| deadline_of(*slot) < end);
            for slot in all_slots {
                let deadline = deadline_of(slot);
                let opened = record.opened.get(&slot).copied();
                let finalized = record.finalized.get(&slot).map(|f| f.at);
                let skipped = record.closed_unfinalized.get(&slot).copied();
                let ended = [finalized, skipped]
                    .into_iter()
                    .flatten()
                    .min()
                    .unwrap_or(end);
                let declined = opened.is_none_or(|at| at > deadline) && ended > deadline;
                let created = if declined { Some(deadline) } else { opened };
                let Some(created) = created else { continue };
                if created < ended {
                    events.push((created, 1, declined));
                    events.push((ended, -1, declined));
                }
            }
            // ends before starts at the same instant
            events.sort_by_key(|(at, delta, _)| (*at, *delta));
            let (mut live, mut live_declined) = (0i64, 0i64);
            for (_, delta, declined) in events {
                live += delta;
                if declined {
                    live_declined += delta;
                }
                max_instances = max_instances.max(live);
                max_declined_live = max_declined_live.max(live_declined);
            }
            let latencies: Vec<f64> = record
                .finalized
                .iter()
                .filter(|(slot, _)| deadline_of(**slot) <= judged_until)
                .map(|(slot, f)| ms(f.at, deadline_of(*slot)))
                .collect();
            if slow.contains(id) {
                slow_latency.extend(latencies.iter().copied());
            }
            let mut sorted = latencies;
            sorted.sort_by(f64::total_cmp);
            per_node_latency.push(num(quantile(&sorted, 50.0)));
        }
        let declines_per_node: Vec<String> = report
            .nodes
            .iter()
            .map(|m| m.declines.unwrap_or(0).to_string())
            .collect();
        let d = report.disturbance.as_ref();
        format!(
            "\"judged_slots\":{},\"positive_slots\":{positive_slots},\
             \"positive_lanes\":{positive_lanes},\"fallback_slots\":{fallback_slots},\
             \"declines\":{},\"declines_per_node\":[{}],\"mixed_slots\":{mixed},\
             \"mixed_positive\":{mixed_positive},\"nobody_on_time\":{nobody_on_time},\
             \"max_open\":{max_open},\"max_instances\":{max_instances},\
             \"max_declined_live\":{max_declined_live},\"msgs_consensus\":{},\"msgs_da\":{},\
             \"lat_med\":{},\"lat_p99\":{},\"unfinalized_somewhere\":{unfinalized_somewhere},\
             \"unfinalized_everywhere\":{unfinalized_everywhere},\"cap_skipped\":{cap_skipped},\
             \"gate_late_opens\":{gate_late},\"gate_late_withhold\":{gate_late_withhold},\
             \"opened_after_deadline\":{opened_after_deadline},\
             \"fallback_latency\":{},\"fast_latency\":{},\"slow_node_latency\":{},\
             \"per_node_lat_med\":[{}],\"episode_slots\":{episode_slots},\
             \"episode_positive\":{positive_in_episode},\"recovery_ms\":{},\
             \"overdue_max_ms\":{},\"overdue_missing\":{}",
            slots.len(),
            report.all.declines.unwrap_or(0),
            declines_per_node.join(","),
            report.all.sent.unwrap_or_default().consensus,
            report.all.sent.unwrap_or_default().da,
            num(report.all.latency_median),
            num(report.all.latency_p99),
            q(fallback_latency),
            q(fast_latency),
            q(slow_latency),
            per_node_latency.join(","),
            num(d.and_then(|d| d.recovery_ms)),
            num(d.and_then(|d| d.overdue_max_ms)),
            d.map_or(0, |d| d.overdue_missing),
        )
    });
    let line = format!(
        "{{\"tag\":\"{tag}\",\"scenario\":\"{}\",\"n\":{n},\"B\":{},\"open_lead\":{},\
         \"lead\":{},\"min_lead\":{},\"seed\":{},\"safe\":{safe},{fields}}}",
        kind.name(),
        params.b,
        params.open_lead_ms,
        params.lead_ms,
        params.min_lead_ms,
        params.seed,
    );
    (line, safe)
}

fn scenarios() -> Vec<Kind> {
    vec![
        Kind::Steady,
        Kind::Jitter,
        Kind::Stall { seconds: 3 },
        Kind::Split {
            n: 4,
            reach: 2,
            late: true,
        },
        Kind::Split {
            n: 4,
            reach: 2,
            late: false,
        },
        Kind::Split {
            n: 7,
            reach: 3,
            late: true,
        },
        Kind::Slow {
            n: 4,
            slow: &[3],
            inbound_ms: 500,
            split: false,
        },
        Kind::Slow {
            n: 4,
            slow: &[3],
            inbound_ms: 1_500,
            split: false,
        },
        Kind::Slow {
            n: 7,
            slow: &[5, 6],
            inbound_ms: 500,
            split: true,
        },
        Kind::Slow {
            n: 4,
            slow: &[2, 3],
            inbound_ms: 150,
            split: false,
        },
        Kind::Slow {
            n: 4,
            slow: &[2, 3],
            inbound_ms: 200,
            split: false,
        },
        Kind::Slow {
            n: 4,
            slow: &[2, 3],
            inbound_ms: 250,
            split: false,
        },
        Kind::StallSplit {
            n: 4,
            reach: 2,
            seconds: 3,
        },
    ]
}

fn jobs() -> Vec<Job> {
    let mut jobs = Vec::new();
    // the B sweep at the files' parameters
    for kind in scenarios() {
        for b in B_VALUES {
            for seed in SEEDS {
                jobs.push(Job {
                    kind,
                    params: Params::base(b, seed),
                    tag: "b",
                });
            }
        }
    }
    // open_lead (and the proposer lead against it) at a few B
    let lead_variants: [(u64, u64, u64); 6] = [
        // (open_lead, lead, min_lead)
        (100, 100, 100), // lead within min_lead: every proposal withheld
        (100, 100, 50),
        (300, 300, 100), // = the base, for reference at these B
        (300, 500, 100), // lead > open_lead: the seal is due at the open
        (500, 500, 100),
        (500, 300, 100), // lead < open_lead
    ];
    let kinds = [
        Kind::Steady,
        Kind::Stall { seconds: 3 },
        Kind::Split {
            n: 4,
            reach: 2,
            late: true,
        },
        Kind::Slow {
            n: 4,
            slow: &[3],
            inbound_ms: 500,
            split: false,
        },
        Kind::Slow {
            n: 4,
            slow: &[2, 3],
            inbound_ms: 200,
            split: false,
        },
        Kind::StallSplit {
            n: 4,
            reach: 2,
            seconds: 3,
        },
    ];
    for kind in kinds {
        for b in [2, 4, 6, 8, 10, 14, 22, 50] {
            for (open_lead_ms, lead_ms, min_lead_ms) in lead_variants {
                for seed in SEEDS {
                    jobs.push(Job {
                        kind,
                        params: Params {
                            b,
                            open_lead_ms,
                            lead_ms,
                            min_lead_ms,
                            seed,
                        },
                        tag: "ol",
                    });
                }
            }
        }
    }
    jobs
}

#[test]
#[ignore = "long: a parameter sweep, run explicitly"]
fn b_sweep() {
    let filter = std::env::var("BSWEEP_FILTER").ok();
    let jobs: Vec<Job> = jobs()
        .into_iter()
        .filter(|job| {
            filter
                .as_ref()
                .is_none_or(|f| job.name().contains(f.as_str()))
        })
        .collect();
    let threads = std::env::var("BSWEEP_THREADS")
        .ok()
        .and_then(|t| t.parse().ok())
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(4, |n| n.get()));
    let out = std::env::var("EVAL_OUT").ok().map(|path| {
        Mutex::new(
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .expect("EVAL_OUT is writable"),
        )
    });
    let next = AtomicUsize::new(0);
    let unsafe_runs = Mutex::new(Vec::new());
    let begin = Instant::now();
    println!("{} runs on {threads} threads", jobs.len());
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                loop {
                    let index = next.fetch_add(1, Ordering::Relaxed);
                    let Some(job) = jobs.get(index) else { break };
                    let started = Instant::now();
                    let (line, safe) = run(job);
                    if let Some(out) = &out {
                        out.lock()
                            .unwrap()
                            .write_all(format!("{line}\n").as_bytes())
                            .expect("EVAL_OUT is writable");
                    }
                    if !safe {
                        unsafe_runs.lock().unwrap().push(job.name());
                    }
                    println!(
                        "[{index}/{}] {} ({:.1}s, total {:.0}s)",
                        jobs.len(),
                        job.name(),
                        started.elapsed().as_secs_f64(),
                        begin.elapsed().as_secs_f64()
                    );
                }
            });
        }
    });
    let unsafe_runs = unsafe_runs.into_inner().unwrap();
    assert!(unsafe_runs.is_empty(), "safety violations: {unsafe_runs:?}");
}
