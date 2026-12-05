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

//! Evaluation scenarios: n = 4 proposer nodes under steady state, global
//! and per-node asynchrony (also with the held messages released spread
//! over Δ, and with a smaller `B`), a dropped partition, slow links and
//! jitter. Each
//! run prints a metrics table (see monad_mcp_cadence_sim::eval) and appends
//! a JSON line to `$EVAL_OUT`, if set. Only safety is asserted: the other
//! metrics are reported, so a slow protocol does not fail a test.
//!
//! The conductor is built in one place, [`protocol`]: port the scenarios to
//! another conductor by changing it (and [`Conductor`]).
//!
//! Run: `EVAL_OUT=/tmp/eval.jsonl cargo test --release -p
//! monad-mcp-cadence-sim --test eval_scenarios -- --nocapture --test-threads 1`

use std::{collections::BTreeSet, num::NonZeroU64, ops::Range, time::Duration};

use cadence::{
    CadenceRuntime, CadenceWireMsg,
    conductor::{GateConductor, GateConfig},
    slot::chorus::{Chorus, ChorusConfig},
};
use monad_mcp_cadence::stub as cadence;
use monad_mcp_cadence_sim::{
    CadenceSwarmBuilder, MockDa,
    eval::{Recorder, Report, RunSpec, reset_costs, runtime_config},
    header_auth,
    partial_sync::{Effect, Episode, Latency, PartialSync, Scope},
};
use monad_mcp_common::{
    Slot, Timestamp, TimestampDelta,
    stub::{NodeCredential, NodeId, ValidatorData},
};
use monad_mcp_epoch::stub::{
    EpochHandle,
    election::{ProposerScheduleConfig, RotatingProposerSchedule, RoundRobinLeaderSchedule},
};
use monad_mcp_proposing::stub::{FixedLeadConfig, FixedLeadPlanner};

const NODES: u64 = 4;
const SLOT_INTERVAL: TimestampDelta = TimestampDelta::from_millis(100); // tau
// leaves slot 0 its full seal lead
const GENESIS_DEADLINE: Timestamp = Timestamp::from_millis(500);
const DELTA: TimestampDelta = TimestampDelta::from_millis(100); // Chorus Delta
const LATENCY: Duration = Duration::from_millis(20);
const LEAD: TimestampDelta = TimestampDelta::from_millis(300);
const MIN_LEAD: TimestampDelta = TimestampDelta::from_millis(100);
const SEED: u64 = 7;
const SECOND: u64 = 1_000;

// K = 2 lanes, the production observation cutoff y = 5, rotation slack 5
fn proposer_config() -> ProposerScheduleConfig {
    ProposerScheduleConfig {
        concurrent_proposers: 2,
        observation_cutoff: 5,
        rotation_slack: 5,
        slots_per_epoch: 1_000_000, // never crossed
    }
}

// ---------------------------------------------------------------------------
// The protocol under evaluation: the only conductor-specific part.

type Conductor = GateConductor;

struct Protocol<C> {
    label: String,
    make: Box<dyn Fn(&EpochHandle) -> C>,
}

// a slot opens OPEN_LEAD before its deadline, at least the proposer's lead
const OPEN_LEAD: TimestampDelta = TimestampDelta::from_millis(300);
const LAG_THRESHOLD: NonZeroU64 = NonZeroU64::new(20).unwrap();

/// The gate conductor: slots on the fixed schedule, at most `concurrency`
/// (`B`) past the completed prefix, declined at their deadline if not open.
fn protocol(concurrency: u64) -> Protocol<Conductor> {
    let config = GateConfig::new(
        GENESIS_DEADLINE,
        SLOT_INTERVAL,
        OPEN_LEAD,
        NonZeroU64::new(concurrency).unwrap(),
        LAG_THRESHOLD,
    )
    .unwrap();
    Protocol {
        label: format!(
            "gate B={concurrency} open_lead={}ms lag={LAG_THRESHOLD}",
            OPEN_LEAD.as_millis()
        ),
        make: Box::new(move |epoch_handle| {
            Conductor::genesis(config.clone(), epoch_handle.clone())
        }),
    }
}

/// The node's rule: the least `B` with `open_lead + 11Δ ≤ B·τ`, 14 here.
fn default_protocol() -> Protocol<Conductor> {
    let bound = OPEN_LEAD.as_nanos() + 11 * DELTA.as_nanos();
    protocol(bound.div_ceil(SLOT_INTERVAL.as_nanos()))
}

// ---------------------------------------------------------------------------
// Scenario setup, generic over the conductor

struct Scenario {
    name: &'static str,
    net: PartialSync,
    end: Timestamp,
}

impl Scenario {
    fn steady(name: &'static str, net: PartialSync, seconds: u64) -> Self {
        let end = Timestamp::from_millis(seconds * SECOND);
        Self { name, net, end }
    }

    // one episode starting at 1 s; the run ends 5 s after its GST
    fn disturbed(name: &'static str, scope: Scope, effect: Effect, seconds: u64) -> Self {
        let window = Timestamp::from_millis(SECOND)..Timestamp::from_millis((1 + seconds) * SECOND);
        let end = window.end + TimestampDelta::from_millis(5 * SECOND);
        let episode = Episode {
            window,
            scope,
            effect,
        };
        let net = PartialSync::new(Latency::Constant(LATENCY)).episode(episode);
        Self { name, net, end }
    }

    // held messages arrive at GST + latency + U(0, Δ), not all at once
    fn spread(mut self) -> Self {
        self.net = self.net.spread_release(DELTA.as_duration());
        self
    }

    fn disturbance(&self) -> Option<Range<Timestamp>> {
        let windows = self.net.episodes().iter().map(|episode| &episode.window);
        let start = windows.clone().map(|window| window.start).min()?;
        let end = windows.map(|window| window.end).max()?;
        Some(start..end)
    }
}

fn deadline_of(slot: Slot) -> Timestamp {
    GENESIS_DEADLINE
        .checked_add_deltas(SLOT_INTERVAL, slot.0)
        .unwrap()
}

fn epoch_handle() -> EpochHandle {
    let config = proposer_config();
    let validators = ValidatorData::dummy(NODES);
    let algorithm = RoundRobinLeaderSchedule::new(&config);
    let election = RotatingProposerSchedule::new(config, algorithm, &validators).unwrap();
    EpochHandle::new(validators, election)
}

fn run<C>(scenario: Scenario, protocol: &Protocol<C>) -> Report
where
    C: cadence::Conductor + 'static,
    C::Message: Clone,
    CadenceRuntime<Chorus, C>: Send,
    CadenceWireMsg<Chorus, C>: Send,
{
    let epoch_handle = epoch_handle();
    reset_costs();
    let recorder = Recorder::default();
    let counter = scenario.net.counter();
    let disturbance = scenario.disturbance();

    let mut builder = CadenceSwarmBuilder::<Chorus, C>::new();
    builder.set_runtime_config(runtime_config());
    builder.set_seed(SEED);
    builder.track_logs(false);
    builder.set_network(scenario.net.clone().into_network());
    let observed = recorder.clone();
    builder.observe_outputs(move |id| observed.observer(id));

    for i in 0..NODES {
        let id = NodeId::dummy(i);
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
        name: scenario.name.into(),
        params: format!(
            "{}; n={NODES} tau={}ms delta={}ms lead={}ms {}",
            protocol.label,
            SLOT_INTERVAL.as_millis(),
            DELTA.as_millis(),
            LEAD.as_millis(),
            scenario.net.describe(),
        ),
        deadline_of: Box::new(deadline_of),
        count_declines: true,
        latency: TimestampDelta::from_nanos(LATENCY.as_nanos() as u64),
        disturbance,
        end: scenario.end,
    };
    let mut report = Report::new(&spec, &recorder, Some(&counter));
    report.add_costs(&swarm);
    report.emit();
    report
}

fn expect_safe(report: &Report) {
    if let Err(violation) = &report.safe {
        panic!("{}: {violation}", report.name);
    }
}

fn last_node() -> Scope {
    Scope::Nodes(BTreeSet::from([NodeId::dummy(NODES - 1)]))
}

// ---------------------------------------------------------------------------
// Scenarios

#[test]
fn s1_steady_state() {
    let net = PartialSync::new(Latency::Constant(LATENCY));
    let report = run(Scenario::steady("s1_steady", net, 10), &default_protocol());
    expect_safe(&report);
}

#[test]
fn s2_global_asynchrony_1s() {
    let scenario = Scenario::disturbed("s2_global_1s", Scope::All, Effect::Delay, 1);
    expect_safe(&run(scenario, &default_protocol()));
}

#[test]
fn s2_global_asynchrony_3s() {
    let scenario = Scenario::disturbed("s2_global_3s", Scope::All, Effect::Delay, 3);
    expect_safe(&run(scenario, &default_protocol()));
}

#[test]
fn s2_global_asynchrony_10s() {
    let scenario = Scenario::disturbed("s2_global_10s", Scope::All, Effect::Delay, 10);
    expect_safe(&run(scenario, &default_protocol()));
}

#[test]
fn s2_global_asynchrony_3s_b4() {
    let scenario = Scenario::disturbed("s2_global_3s_b4", Scope::All, Effect::Delay, 3);
    expect_safe(&run(scenario, &protocol(4)));
}

#[test]
fn s2_global_asynchrony_10s_b4() {
    let scenario = Scenario::disturbed("s2_global_10s_b4", Scope::All, Effect::Delay, 10);
    expect_safe(&run(scenario, &protocol(4)));
}

#[test]
fn s2_global_asynchrony_3s_spread() {
    let scenario = Scenario::disturbed("s2_global_3s_spread", Scope::All, Effect::Delay, 3);
    expect_safe(&run(scenario.spread(), &default_protocol()));
}

#[test]
fn s2_global_asynchrony_10s_spread() {
    let scenario = Scenario::disturbed("s2_global_10s_spread", Scope::All, Effect::Delay, 10);
    expect_safe(&run(scenario.spread(), &default_protocol()));
}

#[test]
fn s3_one_node_cut_off_1s() {
    let scenario = Scenario::disturbed("s3_cutoff_1s", last_node(), Effect::Delay, 1);
    expect_safe(&run(scenario, &default_protocol()));
}

#[test]
fn s3_one_node_cut_off_5s() {
    let scenario = Scenario::disturbed("s3_cutoff_5s", last_node(), Effect::Delay, 5);
    expect_safe(&run(scenario, &default_protocol()));
}

#[test]
fn s3_one_node_cut_off_30s() {
    let scenario = Scenario::disturbed("s3_cutoff_30s", last_node(), Effect::Delay, 30);
    expect_safe(&run(scenario, &default_protocol()));
}

#[test]
fn s4_one_node_cut_off_with_drop_5s() {
    let scenario = Scenario::disturbed("s4_cutoff_drop_5s", last_node(), Effect::Drop, 5);
    expect_safe(&run(scenario, &default_protocol()));
}

#[test]
fn s5_one_node_with_slow_inbound_links() {
    let slow = Latency::Constant(Duration::from_millis(250));
    let net =
        PartialSync::new(Latency::Constant(LATENCY)).slow_inbound(NodeId::dummy(NODES - 1), slow);
    let report = run(
        Scenario::steady("s5_slow_inbound", net, 10),
        &default_protocol(),
    );
    expect_safe(&report);
}

#[test]
fn s6_jittered_latency() {
    let jitter = Latency::Uniform {
        min: Duration::from_millis(5),
        max: Duration::from_millis(90),
    };
    let report = run(
        Scenario::steady("s6_jitter", PartialSync::new(jitter), 10),
        &default_protocol(),
    );
    expect_safe(&report);
}
