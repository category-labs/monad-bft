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
    collections::BTreeMap,
    env,
    ffi::OsStr,
    fs::OpenOptions,
    io::Write,
    ops::Range,
    panic::{self, AssertUnwindSafe},
    sync::{Arc, Mutex, atomic::Ordering},
    thread,
    time::Duration,
};

use monad_pq_api::NodeId;
use monad_pq_net::{transport::REASSEMBLY_TIMEOUT, wire::WireMessage};
use monad_pq_node::config::Config;
use monad_sim_swarm::{Link, Network, Parallel, Swarm, Wiring};
use serde::Serialize;

use crate::{
    admission::{self, Admission, LaneKind},
    behavior, child,
    configgen::ConfigGen,
    cross,
    files::{self, RunDir},
    inprocess,
    offset::Offset,
    oracle::{Verdict, judge},
    rules::{Action, Armed, Board, Boots, Count, View, arm_ops, release_gate, summed},
    run_record::{
        self, FragmentCount, InjectCount, InjectCounters, RunRecords, RunView, delivered_flags,
    },
    scenario::{
        Change, Needs, Persist, Scenario, SimAct, SimCheck, SimHatches, SimNodeBuild, SimObserver,
        Storage, WireScope, boots,
    },
    select::{Backend, Env, Refusal, Selection, crossable, select},
    settle::{Attempt, Attempted, Distortion, Runs, Tried},
    sim::{
        LATENCY, NodeSpec, Observer, SimMessage, SimNode, at_deadline, clock_diff, crash_at,
        inject_at, inject_fragment_at, jittered_over, network_of, parallel_check_threads,
        restart_at, restart_lost_at, restart_torn_at, restart_without_ledger_at, run_digest,
        start_swarm, time_at,
    },
    udp,
};

pub(crate) const DESCRIBE_ENV: &str = "PQ_HARNESS_DESCRIBE";
pub(crate) const CHILD_ENV: &str = "PQ_HARNESS_CHILD";

static DISTORTION: Distortion = Distortion::new();

#[derive(Serialize)]
struct Description<'a> {
    test: &'a str,
    needs: Option<&'a Needs>,
    selection: Option<&'a Selection>,
    refusal: Option<&'a Refusal>,
    lane: Option<LaneKind>,
    cost: Option<u64>,
    repeat: u64,
    crossable: Vec<Backend>,
    env: &'a Env,
}

#[doc(hidden)]
pub fn run(make: impl Fn() -> Scenario) {
    let test = current_test();
    if let Some(spec) = env::var_os(CHILD_ENV) {
        child::host(make(), &test, &spec);
    }
    let env = Env::ambient();
    let scenario = make();
    let needs = scenario.needs();
    let planned = needs.clone().and_then(|needs| select(needs, env.clone()));
    if let Some(path) = env::var_os(DESCRIBE_ENV) {
        let description = Description {
            test: &test,
            needs: needs.as_ref().ok(),
            selection: planned.as_ref().ok(),
            refusal: planned.as_ref().err(),
            lane: planned
                .as_ref()
                .ok()
                .map(|selection| admission::lane(selection).kind()),
            cost: planned.as_ref().ok().map(admission::cost),
            repeat: scenario.repeat,
            crossable: planned.as_ref().map_or(Vec::new(), |selection| {
                let others = crossable(selection);
                others.iter().map(|other| other.backend).collect()
            }),
            env: &env,
        };
        describe(&path, &description);
        if let Err(refusal) = &planned {
            refused(&test, refusal);
        }
        return;
    }
    let selection = planned.unwrap_or_else(|refusal| refused(&test, &refusal));
    let host = selection
        .env
        .host
        .as_ref()
        .expect("a run's env is the ambient one");
    files::sweep_once(&host.admission_dir.path);
    let admission = Admission::host(host.admission_dir.clone()).staggered(host.stagger);
    let runs = Runs {
        make: &make,
        reps: scenario.repeat,
        base: &selection,
        test: &test,
        admission: &admission,
        distortion: &DISTORTION,
    };
    let mut attempt = |scenario: &mut Scenario, selection: &Selection, tried: Tried| {
        backend(scenario, selection, &test, tried.attempt)
    };
    if let Err(failed) = settle_and_cross(&runs, &mut attempt) {
        panic!("{test}: {failed}");
    }
}

fn settle_and_cross(runs: &Runs<'_>, attempt: &mut Attempt<'_>) -> Result<(), String> {
    let settled = runs.settle(attempt);
    if !settled.passed() {
        return Err(settled.to_string());
    }
    if runs.base.env.cross_backend() {
        let compared = cross::rerun(runs, settled, &crossable(runs.base), attempt);
        if !compared.passed() {
            return Err(compared.to_string());
        }
    }
    Ok(())
}

pub(crate) fn backend(
    scenario: &mut Scenario,
    selection: &Selection,
    test: &str,
    attempt: u32,
) -> Attempted {
    match selection.backend {
        Backend::Sim => run_sim(scenario, selection).into(),
        Backend::InProcess => inprocess::run(scenario, selection, attempt),
        Backend::Udp => udp::run(scenario, selection, test, attempt),
    }
}

pub(crate) fn judge_and_check(
    scenario: &mut Scenario,
    selection: &Selection,
    records: &RunRecords,
) -> Verdict {
    let mut verdict = judge(records, selection);
    report_and_check(scenario, &mut verdict, records);
    verdict
}

pub(crate) fn report_and_check(
    scenario: &mut Scenario,
    verdict: &mut Verdict,
    records: &RunRecords,
) {
    println!("{}", verdict.judged());
    let checks = scenario.take_checks();
    let needs = &verdict.selection.needs;
    let view = RunView::new(records, &needs.wire_rules);
    for check in checks {
        if !verdict.selection.crossed {
            check(&view, needs);
            continue;
        }
        let checked = panic::catch_unwind(AssertUnwindSafe(|| check(&view, needs)));
        if let Err(panicked) = checked {
            if run_record::view_panicked() {
                panic::resume_unwind(panicked);
            }
            let message = match panicked.downcast_ref::<String>() {
                Some(message) => message.clone(),
                None => panicked
                    .downcast_ref::<&str>()
                    .map_or("Box<dyn Any>".to_owned(), |message| (*message).to_owned()),
            };
            println!("  a .check panicked on this crossed backend: {message}");
            verdict.check_panics.push(message);
        }
    }
}

fn refused(test: &str, refusal: &Refusal) -> ! {
    panic!("{test}: {refusal}")
}

#[cfg(test)]
fn selected(scenario: &Scenario) -> Selection {
    let needs = scenario.needs().expect("needs");
    select(needs, Env::default()).expect("selected")
}

#[cfg(test)]
pub(crate) fn verdict_of(scenario: &mut Scenario) -> Verdict {
    let selection = selected(scenario);
    run_sim(scenario, &selection)
}

#[cfg(test)]
pub(crate) fn sequential_run(scenario: &mut Scenario) -> (SimRun, Selection) {
    let selection = selected(scenario);
    let (generator, mut hatches) = sim_setup(scenario, &selection.needs);
    let run = sequential_swarm(&generator, &mut hatches, scenario, &selection.needs);
    (run, selection)
}

pub(crate) struct SimRun {
    pub swarm: Swarm<SimNode>,
    pub records: RunRecords,
    _store_dir: Option<RunDir>,
}

enum Event<'a> {
    Network(Network<NodeId, SimMessage>),
    Act(&'a SimAct),
    Probe(SimCheck),
}

fn sim_setup(scenario: &mut Scenario, needs: &Needs) -> (ConfigGen, SimHatches) {
    let generator = scenario.config_gen(needs);
    let mut hatches = scenario.take_sim_hatches();
    hatches.at.sort_by_key(|(at, _)| *at);
    (generator, hatches)
}

fn run_sim(scenario: &mut Scenario, selection: &Selection) -> Verdict {
    let needs = &selection.needs;
    let (generator, mut hatches) = sim_setup(scenario, needs);
    print!("{selection}");
    let sequential = sequential_swarm(&generator, &mut hatches, scenario, needs);
    let verdict = judge_and_check(scenario, selection, &sequential.records);
    let follow = match (hatches.checks.is_empty(), needs.sim_parallel_check) {
        (true, false) => None,
        (false, false) => Some("the author checks follow"),
        (true, true) => Some("the determinism check follows"),
        (false, true) => Some("the author checks and the determinism check follow"),
    };
    if let Some(follow) = follow {
        println!("  {follow}");
    }
    for check in hatches.checks.drain(..) {
        check(&sequential.swarm, needs);
    }
    if needs.sim_parallel_check {
        let digest = run_digest(&sequential.swarm);
        let fragments = sequential.records.fragments.clone();
        let double_votes = sequential.records.double_votes.clone();
        drop(sequential);
        let parallel = Parallel::default().threads(parallel_check_threads());
        let parallel = run_swarm(&generator, &mut hatches, scenario, needs, Some(parallel));
        assert_eq!(
            run_digest(&parallel.swarm),
            digest,
            "the parallel run differs from the sequential run: a hatch or the node is not \
             deterministic, or a hatch keeps state across the two runs: build per-run state \
             inside the closure"
        );
        assert_eq!(
            parallel.fragments, fragments,
            "the parallel run's fragment attack counts differ from the sequential run's"
        );
        assert_eq!(
            parallel.double_votes, double_votes,
            "the parallel run's double vote counts differ from the sequential run's"
        );
    }
    verdict
}

fn observers(hatches: &mut SimHatches) -> BTreeMap<u64, Observer> {
    let mut by_node: BTreeMap<u64, Vec<SimObserver>> = BTreeMap::new();
    for (node, observer) in hatches.observers.drain(..) {
        by_node.entry(node).or_default().push(observer);
    }
    by_node
        .into_iter()
        .map(|(node, mut observers)| {
            let observer: Observer = Arc::new(Mutex::new(move |now, effect: &_| {
                for observer in &mut observers {
                    observer(now, effect);
                }
            }));
            (node, observer)
        })
        .collect()
}

fn window_of(scope: &WireScope) -> Option<Range<Offset>> {
    scope
        .window
        .map(|(from, to)| Offset::deadline(from)..Offset::deadline(to))
}

fn wire_rules(
    hatches: &SimHatches,
    scenario: &Scenario,
    config: &Config,
) -> (Arc<[Armed<SimMessage>]>, Vec<Range<usize>>) {
    let mut rules: Vec<Armed<SimMessage>> = Vec::new();
    for (scope, build) in &hatches.drops {
        let (nodes, rule) = (scope.nodes.clone(), build(config));
        let decide = move |view: &View<'_, SimMessage>| {
            let scoped = nodes.contains(&view.origin) || nodes.contains(&view.dst);
            let link = Link {
                now: time_at(view.now),
                from: NodeId::dummy(view.origin),
                to: NodeId::dummy(view.dst),
            };
            (scoped && rule(&link, view.message)).then_some(Action::Drop)
        };
        rules.push(Armed::opaque(window_of(scope), Box::new(decide)));
    }
    for (scope, build) in &hatches.delays {
        let (nodes, rule) = (scope.nodes.clone(), build(config));
        let decide = move |view: &View<'_, SimMessage>| {
            let scoped = nodes.contains(&view.origin);
            let to = NodeId::dummy(view.dst);
            let by = scoped.then(|| rule(time_at(view.now), &view.message.message, to));
            by.flatten().map(Action::Delay)
        };
        rules.push(Armed::opaque(window_of(scope), Box::new(decide)));
    }
    let mut spans: Vec<Range<usize>> = (0..rules.len()).map(|rule| rule..rule + 1).collect();
    spans.extend(arm_ops(&mut rules, scenario.wire_ops()));
    (rules.into(), spans)
}

fn base_network(needs: &Needs, latency: Duration) -> Network<NodeId, SimMessage> {
    match (&needs.geo_network, needs.jitter) {
        (Some(net), _) => network_of(net, needs.nodes, needs.seed),
        (None, Some(max)) => jittered_over(latency, max),
        (None, None) => Network::reliable(latency),
    }
}

fn timeline<'a>(
    hatches: &'a mut SimHatches,
    needs: &Needs,
    sequential: bool,
) -> Vec<(u64, Event<'a>)> {
    let mut events: Vec<(u64, Event<'a>)> = Vec::new();
    for link in &needs.links {
        let slowed = base_network(needs, link.delay);
        events.push((link.from.0, Event::Network(slowed)));
        events.push((link.to.0, Event::Network(base_network(needs, LATENCY))));
    }
    let probes = if sequential {
        std::mem::take(&mut hatches.probes)
    } else {
        Vec::new()
    };
    events.extend(hatches.at.iter().map(|(at, act)| (at.0, Event::Act(act))));
    events.extend(
        probes
            .into_iter()
            .map(|(at, probe)| (at.0, Event::Probe(probe))),
    );
    events.sort_by_key(|(at, event)| {
        let order = match event {
            Event::Network(_) => 0,
            Event::Act(_) => 1,
            Event::Probe(_) => 2,
        };
        (*at, order)
    });
    events
}

fn run_swarm(
    generator: &ConfigGen,
    hatches: &mut SimHatches,
    scenario: &Scenario,
    needs: &Needs,
    parallel: Option<Parallel<NodeId>>,
) -> SwarmRun {
    let sequential = parallel.is_none();
    let mut observers = if sequential {
        observers(hatches)
    } else {
        BTreeMap::new()
    };
    let config = needs.config_gen().node(0);
    let (rules, spans) = wire_rules(hatches, scenario, &config);
    let board: Arc<dyn Board> = Arc::new(Boots(boots(&needs.schedule)));
    let builds: BTreeMap<u64, &SimNodeBuild> = hatches
        .nodes
        .iter()
        .map(|(id, build)| (*id, build))
        .collect();
    let store_dir = (needs.storage == Storage::File).then(RunDir::new);
    let lowerings: Vec<_> = (0..needs.nodes)
        .map(|id| behavior::of_node(&scenario.behaviors, needs, id))
        .collect();
    let unborn = |id: u64| {
        needs
            .schedule
            .iter()
            .any(|step| step.op.node() == id && step.starts_down())
    };
    let nodes: Vec<SimNode> = (0..needs.nodes)
        .map(|id| {
            let spec = NodeSpec::new(generator.clone(), id);
            let behavior = lowerings[id as usize].0.clone();
            let node = match (builds.get(&id), behavior) {
                (Some(build), _) => {
                    let node = build(spec);
                    assert_eq!(
                        node.id(),
                        NodeId::dummy(id),
                        ".sim_node({id}, ..) built another node: build it from the NodeSpec it \
                         is given"
                    );
                    node
                }
                (None, Some(behavior)) => spec.wrap_router(move |inner, config, epoch_handle| {
                    behavior.wrap(inner, config, epoch_handle)
                }),
                (None, None) => spec.validator(),
            };
            let node = node
                .with_wire_rules(
                    Arc::clone(&rules),
                    Arc::clone(&board),
                    needs.seed,
                    release_gate(needs.delta()),
                )
                .log_sends();
            let node = match &needs.sim_transport {
                Some(_) => {
                    assert!(
                        node.specified(),
                        ".sim_node({id}, ..) built a node without its NodeSpec, so the transport \
                         this scenario needs has no config for it: build it with the NodeSpec's \
                         validator, wrap_router or mute"
                    );
                    node.with_transport()
                }
                None => node,
            };
            let node = match &store_dir {
                Some(dir) => node.with_file_stores(dir.node(id)),
                None => node,
            };
            let node = match needs.clock_offsets.iter().find(|offset| offset.node == id) {
                Some(offset) => node.with_clock_offset(clock_diff(offset.offset)),
                None => node,
            };
            let node = match observers.remove(&id) {
                Some(observer) => node.observed_by(observer),
                None => node,
            };
            if unborn(id) { node.start_down() } else { node }
        })
        .collect();
    let network = || match &hatches.network {
        Some(network) => network(&config),
        None => base_network(needs, LATENCY),
    };
    let bounds = (!needs.fragment_injects.is_empty()).then(|| Wiring::new(needs.seed, network()));
    let mut swarm = start_swarm(needs.seed, network(), nodes, parallel);
    for step in &needs.schedule {
        let id = NodeId::dummy(step.op.node());
        for (slot, change) in step.changes() {
            let at = at_deadline(slot.0);
            match change {
                Change::Crash => crash_at(&mut swarm, id, at),
                Change::Restart(Persist::Kept) => restart_at(&mut swarm, id, at),
                Change::Restart(Persist::Lost) => restart_lost_at(&mut swarm, id, at),
                Change::Restart(Persist::LedgerLost) => {
                    restart_without_ledger_at(&mut swarm, id, at)
                }
                Change::Restart(Persist::Torn { logs }) => {
                    restart_torn_at(&mut swarm, id, at, logs)
                }
            }
        }
    }
    let injections = scenario.injections();
    let injected: Vec<InjectCounters> = injections
        .iter()
        .map(|_| InjectCounters::default())
        .collect();
    for (injections, counters) in injections.iter().zip(&injected) {
        for injection in injections {
            let (to, claimed) = (
                NodeId::dummy(injection.to),
                NodeId::dummy(injection.claimed),
            );
            let message = injection.message.clone();
            let at = time_at(injection.at);
            inject_at(&mut swarm, at, to, claimed, message, counters.clone());
        }
    }
    let mut txs_counters: Vec<Vec<InjectCounters>> = Vec::new();
    for ((op, txs), sends) in needs.txs.iter().enumerate().zip(needs.tx_plan()) {
        let mut counters = Vec::new();
        for send in sends {
            let to = NodeId::dummy(send.to);
            let message = WireMessage::Tx(txs.tx(op, send.tx).to_rlp());
            let counter = InjectCounters::default();
            inject_at(
                &mut swarm,
                time_at(send.at),
                to,
                to,
                message,
                counter.clone(),
            );
            counters.push(counter);
        }
        txs_counters.push(counters);
    }
    for (op, inject) in needs.fragment_injects.iter().enumerate() {
        let claimed = NodeId::dummy(inject.claimed);
        let poison_delays: Vec<Duration> = inject
            .to
            .iter()
            .map(|victim| {
                let bound = bounds
                    .as_ref()
                    .map(|bounds| bounds.min_delay(&claimed, &NodeId::dummy(*victim)));
                bound.map_or(LATENCY, |bound| bound.max(LATENCY))
            })
            .collect();
        for at in inject.ticks() {
            inject_fragment_at(&mut swarm, time_at(at), op, inject, &poison_delays);
        }
    }
    for (at, event) in timeline(hatches, needs, sequential) {
        swarm.run_until_time(at_deadline(at));
        match event {
            Event::Network(network) => swarm.set_network(network),
            Event::Act(act) => act(&mut swarm, needs),
            Event::Probe(probe) => probe(&swarm, needs),
        }
    }
    let end = time_at(needs.run_end());
    swarm.run_until_time(end);
    let expiry = end + REASSEMBLY_TIMEOUT.as_duration();
    let fragments = needs
        .fragment_injects
        .iter()
        .enumerate()
        .map(|(op, inject)| {
            let claimed = NodeId::dummy(inject.claimed);
            let (ticks, claimed_incarnation) = swarm.with_node(&claimed, |node| {
                (node.attack_ticks_of(op), node.incarnation())
            });
            let mut count = FragmentCount::new(ticks, claimed_incarnation);
            for victim in inject.to.iter().copied().map(NodeId::dummy) {
                swarm.with_node_mut(&victim, |node| {
                    node.expire_partials(expiry);
                    let poisoned = node.poisoned_by(op);
                    let arrivals = node.arrivals_from(claimed);
                    count.add_victim(u64::from(victim), &poisoned, arrivals);
                });
            }
            count
        })
        .collect();
    let per_node: Vec<Vec<Count>> = (0..needs.nodes)
        .map(|node| swarm.with_node(&NodeId::dummy(node), |sim| sim.wire_counts().to_vec()))
        .collect();
    let wire_counts = summed(spans, &per_node);
    let injected = injected
        .iter()
        .map(|counters| InjectCount {
            delivered: counters.delivered.load(Ordering::Relaxed),
            accepted: needs
                .sim_transport
                .is_some()
                .then(|| counters.accepted.load(Ordering::Relaxed)),
        })
        .collect();
    let txs_delivered = delivered_flags(&txs_counters);
    let double_votes = behavior::double_votes(&lowerings, needs.double_votes.len());
    SwarmRun {
        swarm,
        wire_counts,
        injected,
        fragments,
        txs_delivered,
        double_votes,
        store_dir,
    }
}

struct SwarmRun {
    swarm: Swarm<SimNode>,
    wire_counts: Vec<Count>,
    injected: Vec<InjectCount>,
    fragments: Vec<FragmentCount>,
    txs_delivered: Vec<Vec<bool>>,
    double_votes: Vec<Option<u64>>,
    store_dir: Option<RunDir>,
}

fn sequential_swarm(
    generator: &ConfigGen,
    hatches: &mut SimHatches,
    scenario: &Scenario,
    needs: &Needs,
) -> SimRun {
    let SwarmRun {
        swarm,
        wire_counts,
        injected,
        fragments,
        txs_delivered,
        double_votes,
        store_dir,
    } = run_swarm(generator, hatches, scenario, needs, None);
    let nodes = (0..needs.nodes)
        .map(|node| swarm.with_node(&NodeId::dummy(node), SimNode::run_record))
        .collect();
    SimRun {
        swarm,
        records: RunRecords {
            nodes,
            wire_counts,
            injected,
            fragments,
            txs_delivered,
            double_votes,
            unmeasured: Vec::new(),
            canary: Vec::new(),
            host_probe: None,
        },
        _store_dir: store_dir,
    }
}

fn current_test() -> String {
    match thread::current().name() {
        Some(name) if name != "main" => name.to_owned(),
        _ => panic!("a scenario runs on a libtest test thread, which is named after the test"),
    }
}

fn describe(path: &OsStr, description: &Description<'_>) {
    let mut line = serde_json::to_string(description).expect("a description serializes");
    line.push('\n');
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .and_then(|mut file| file.write_all(line.as_bytes()))
        .unwrap_or_else(|err| panic!("{DESCRIBE_ENV}={path:?}: {err}"));
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    };

    use monad_pq_api::{Slot, Timestamp, da::Scheme, ledger::ExecState};
    use monad_pq_cadence::CadenceWireMsg;
    use monad_pq_node::router::Effect;
    use monad_sim::Time;

    use super::*;
    use crate::{
        admission::Lane,
        configgen::{deadline_of_slot, node_seed},
        offset::Offset,
        oracle::Final,
        scenario::{FragmentAttack, Loses, Outcome, Question, Source, Stores},
        settle::rep_seed,
        sim::{
            ConfigSource as _, DropRule, Mute, Sent, cadence_of, drop_any, factory, message_slot,
            reliable, wire_kind,
        },
    };

    #[derive(Clone, Debug, PartialEq)]
    struct Seen {
        incarnation: u32,
        down: bool,
        recovered: bool,
    }

    fn lower(scenario: Scenario) -> (Vec<Seen>, Verdict) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        let mut scenario = scenario.sim_check(move |swarm, needs| {
            for id in 0..needs.nodes {
                swarm.with_node(&NodeId::dummy(id), |node| {
                    let at_crash: Option<ExecState> = node.executed_at_crash();
                    record.lock().expect("not poisoned").push(Seen {
                        incarnation: node.incarnation(),
                        down: node.is_down(),
                        recovered: at_crash.is_some() && node.executed_at_boot() == at_crash,
                    });
                });
            }
        });
        let verdict = sim(&mut scenario);
        let seen = seen.lock().expect("not poisoned").clone();
        (seen, verdict)
    }

    fn sim(scenario: &mut Scenario) -> Verdict {
        let verdict = verdict_of(scenario);
        assert!(verdict.result.passed(), "{verdict}");
        verdict
    }

    fn short() -> Scenario {
        Scenario::new(Question::Protocol, 4)
            .seed(5)
            .slots(12)
            .scheme(Scheme::D33Secp)
    }

    fn counter() -> (Arc<AtomicU64>, Arc<AtomicU64>) {
        let count = Arc::new(AtomicU64::new(0));
        (Arc::clone(&count), count)
    }

    fn up(incarnation: u32, recovered: bool) -> Seen {
        Seen {
            incarnation,
            down: false,
            recovered,
        }
    }

    #[test]
    fn the_sim_lowers_crash_and_both_restarts() {
        let (seen, verdict) = lower(
            Scenario::new(Question::Protocol, 4)
                .seed(3)
                .slots(55)
                .scheme(Scheme::D33Secp)
                .crash(Slot(8), 1, Loses::Memory)
                .restart(Slot(28), 1, Persist::Kept)
                .crash(Slot(30), 2, Loses::Memory)
                .restart(Slot(34), 2, Persist::Lost),
        );
        assert_eq!(
            seen,
            [up(0, false), up(1, true), up(1, false), up(0, false)]
        );
        assert!(verdict.path_mix[&1].chain_sync > 0, "{verdict}");
    }

    #[test]
    fn the_sim_lowers_a_join_with_empty_stores() {
        let (seen, _) = lower(
            Scenario::new(Question::Protocol, 4)
                .seed(3)
                .slots(370)
                .scheme(Scheme::D33Secp)
                .join(Slot(320), 3, Stores::Empty),
        );
        assert_eq!(seen[3], up(1, false));
    }

    #[test]
    fn the_sim_runs_sequential_then_parallel_and_checks_once() {
        let (builds, built) = counter();
        let (checks, checked) = counter();
        let mut scenario = short()
            .sim_node(1, move |spec| {
                builds.fetch_add(1, Ordering::Relaxed);
                spec.validator()
            })
            .sim_check(move |_, _| {
                checks.fetch_add(1, Ordering::Relaxed);
            });
        sim(&mut scenario);
        assert_eq!(built.load(Ordering::Relaxed), 2);
        assert_eq!(checked.load(Ordering::Relaxed), 1);
        let (builds, built) = counter();
        let mut scenario = short().sim_sequential().sim_node(1, move |spec| {
            builds.fetch_add(1, Ordering::Relaxed);
            spec.validator()
        });
        sim(&mut scenario);
        assert_eq!(built.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn a_stateful_delay_built_per_run_passes_the_determinism_check() {
        let (builds, built) = counter();
        let mut scenario = short().slots(30).sim_delay([1], move |_| {
            builds.fetch_add(1, Ordering::Relaxed);
            let left = AtomicU64::new(20);
            Box::new(move |_, message, _| {
                let first = wire_kind(message) == "vote"
                    && left
                        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                        .is_ok();
                first.then_some(Duration::from_millis(40))
            })
        });
        let verdict = sim(&mut scenario);
        assert_eq!(built.load(Ordering::Relaxed), 2);
        assert_eq!(verdict.wire_rules[0].count, 20);
    }

    #[test]
    #[should_panic(expected = "the parallel run differs from the sequential run")]
    fn a_parallel_run_that_differs_fails() {
        let (calls, _) = counter();
        let mut scenario = short().sim_at(Slot(4), move |swarm, _| {
            if calls.fetch_add(1, Ordering::Relaxed) == 1 {
                let deaf: DropRule = Box::new(|link, _| link.to == NodeId::dummy(3));
                swarm.set_network(drop_any(reliable(), vec![deaf]));
            }
        });
        sim(&mut scenario);
    }

    #[test]
    fn every_sim_check_runs() {
        let (checks, checked) = counter();
        let again = Arc::clone(&checks);
        let mut scenario = short()
            .sim_check(move |_, _| {
                checks.fetch_add(1, Ordering::Relaxed);
            })
            .sim_check(move |_, _| {
                again.fetch_add(10, Ordering::Relaxed);
            });
        sim(&mut scenario);
        assert_eq!(checked.load(Ordering::Relaxed), 11);
    }

    #[test]
    fn a_router_wrapped_mute_sends_nothing() {
        let mut scenario = short()
            .sim_node(2, |spec| spec.wrap_router(Mute::new))
            .sim_check(|swarm, _| {
                swarm.with_node(&NodeId::dummy(2), |node| {
                    let sent: u64 = node.traffic().values().map(|t| t.sent.messages).sum();
                    assert_eq!(sent, 0);
                });
                swarm.with_node(&NodeId::dummy(0), |node| assert!(node.sent("vote") > 0));
            });
        sim(&mut scenario);
    }

    #[test]
    fn a_config_tweak_keeps_the_incarnation_seed() {
        let seeds = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&seeds);
        let mut scenario = Scenario::new(Question::Protocol, 4)
            .seed(3)
            .slots(33)
            .scheme(Scheme::D33Secp)
            .sim_sequential()
            .crash(Slot(8), 1, Loses::Memory)
            .restart(Slot(12), 1, Persist::Lost)
            .sim_node(1, move |spec| {
                let record = Arc::clone(&record);
                spec.with_config(move |config| {
                    config.node.proposal.max_payload_bytes = Some(1 << 10);
                    record.lock().expect("not poisoned").push(config.node.seed);
                })
                .validator()
            });
        sim(&mut scenario);
        assert_eq!(
            *seeds.lock().expect("not poisoned"),
            [Some(node_seed(3, 1, 0)), Some(node_seed(3, 1, 1))]
        );
        let spec = NodeSpec::new(ConfigGen::sim_with(4, 3, Scheme::D33Secp), 1)
            .with_config(|config| config.node.proposal.max_payload_bytes = Some(1 << 10));
        let reborn = spec.config_for(1);
        assert_eq!(reborn.node.seed, Some(node_seed(3, 1, 1)));
        assert_eq!(reborn.node.proposal.max_payload_bytes, Some(1 << 10));
    }

    #[test]
    fn a_probe_runs_once_on_the_sequential_run_and_scopes_nothing() {
        let (probes, probed) = counter();
        let mut scenario = short().slots(30).sim_probe(Slot(10), move |swarm, needs| {
            probes.fetch_add(1, Ordering::Relaxed);
            assert_eq!(needs.slots, 30);
            let last = swarm.with_node(&NodeId::dummy(0), |node| {
                node.blocks().keys().next_back().copied()
            });
            assert!(last >= Some(Slot(5)) && last < Some(Slot(20)), "{last:?}");
        });
        let verdict = sim(&mut scenario);
        assert_eq!(probed.load(Ordering::Relaxed), 1);
        assert!(verdict.selection.needs.scopes.is_empty());
        assert_eq!(verdict.floor.checked(), 4 * 30);
        let text = verdict.to_string();
        assert!(
            text.contains(
                ".sim_probe(Slot(10), ..): a read-only probe, on the sequential run only; it \
                 scopes nothing"
            ),
            "{text}"
        );
    }

    fn observed(scenario: Scenario) -> (Vec<Timestamp>, Verdict) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        let mut scenario = scenario
            .crash(Slot(10), 2, Loses::Memory)
            .restart(Slot(14), 2, Persist::Kept)
            .sim_observe(2, move |now, effect| {
                if matches!(effect, Effect::Cadence(_)) {
                    record.lock().expect("not poisoned").push(now);
                }
            });
        let verdict = sim(&mut scenario);
        let seen = seen.lock().expect("not poisoned").clone();
        (seen, verdict)
    }

    #[test]
    fn an_observer_sees_every_incarnation_on_the_sequential_run_and_keeps_the_node_judged() {
        let (seen, verdict) = observed(short().slots(40));
        assert!(seen.iter().any(|now| *now < deadline_of_slot(10)));
        assert!(seen.iter().any(|now| *now > deadline_of_slot(14)));
        let (once, _) = observed(short().slots(40).sim_sequential());
        assert_eq!(seen, once, "the parallel run is not observed");
        let scopes = &verdict.selection.needs.scopes;
        assert_eq!(scopes.len(), 1, "{verdict}");
        assert!(scopes[0].by.starts_with(".crash("), "{verdict}");
        assert!(verdict.floor.nodes[&2].checked() > 0, "{verdict}");
        let text = verdict.to_string();
        assert!(
            text.contains(
                ".sim_observe(2, ..): a read-only observer of node 2's effects, on the sequential \
                 run only; the observer scopes nothing"
            ),
            "{text}"
        );
        assert!(!text.contains("counted correct: node"), "{text}");
    }

    #[test]
    fn scheduled_ops_fire_before_sim_at_and_probes_at_their_slot() {
        let down_at = |up: bool| {
            move |swarm: &Swarm<SimNode>, _: &Needs| {
                let down = swarm.with_node(&NodeId::dummy(1), SimNode::is_down);
                assert_eq!(down, !up);
            }
        };
        let (calls, called) = counter();
        let mut scenario = short()
            .slots(35)
            .crash(Slot(10), 1, Loses::Memory)
            .restart(Slot(14), 1, Persist::Kept)
            .sim_at(Slot(10), move |swarm, needs| {
                calls.fetch_add(1, Ordering::Relaxed);
                down_at(false)(swarm, needs);
            })
            .sim_at(Slot(14), move |swarm, needs| down_at(true)(swarm, needs))
            .sim_probe(Slot(10), down_at(false))
            .sim_probe(Slot(14), down_at(true));
        sim(&mut scenario);
        assert_eq!(called.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn commit_times_order_the_slots_and_window_the_path_mix() {
        let (run, _) = sequential_run(&mut short().slots(30));
        run.swarm.with_node(&NodeId::dummy(0), |node| {
            let decided = node.decided();
            assert!(decided.len() >= 30);
            for window in decided.windows(2) {
                assert!(window[0].1 <= window[1].1, "{window:?}");
            }
            for slot in (0..30).map(Slot) {
                let committed = node.commit_time(slot).expect("committed");
                let recorded = node.block_time(slot).expect("recorded");
                assert!(committed <= recorded, "{slot:?}");
                assert!(committed < at_deadline(slot.0 + 3), "{slot:?}");
            }
            let by = node.last_committed_by(at_deadline(20)).expect("a slot");
            assert!(Slot(15) <= by && by <= Slot(25), "{by:?}");
            assert_eq!(node.last_committed_by(Time(0)), None);
        });
        let record = run.records.node(0);
        let all = record.path_mix_between(Offset::ZERO..Offset::deadline(40));
        assert_eq!(all, record.path_mix());
        let half = record.path_mix_between(Offset::deadline(0)..Offset::deadline(15));
        assert!(half.total() > 10 && half.total() < all.total(), "{half}");
        assert_eq!(
            record.path_mix_between(Offset::ZERO..Offset::ZERO).total(),
            0
        );
    }

    #[test]
    fn the_send_log_times_each_recipient_and_a_send_delay_targets_recipients() {
        const HOLD: Duration = Duration::from_millis(50);
        let held = NodeId::dummy(3);
        let mut scenario = short()
            .slots(20)
            .sim_delay([1], move |_| {
                Box::new(move |_, message, to| {
                    (wire_kind(message) == "vote" && to == held).then_some(HOLD)
                })
            })
            .sim_check(move |swarm, _| {
                swarm.with_node(&NodeId::dummy(1), |node| {
                    let votes: Vec<&Sent> =
                        node.sends().iter().filter(|s| s.kind == "vote").collect();
                    assert_eq!(votes.len() as u64 * 3, node.sent("vote"));
                    for sent in votes {
                        for (to, at) in &sent.to {
                            let hold = if *to == held { HOLD } else { Duration::ZERO };
                            assert_eq!(*at, sent.at + hold, "{to:?}");
                        }
                    }
                    let slot = Slot(5);
                    let first = node.first_sent_at("vote", slot).expect("a vote for slot 5");
                    let sent = node
                        .sends()
                        .iter()
                        .find(|s| s.kind == "vote" && message_slot(&s.message) == Some(slot))
                        .expect("logged");
                    assert_eq!(first, sent.at);
                    assert!(matches!(
                        cadence_of(&sent.message),
                        Some(CadenceWireMsg::Vote { .. })
                    ));
                    assert_eq!(node.first_sent_at("vote", Slot(10_000)), None);
                });
                swarm.with_node(&NodeId::dummy(0), |node| {
                    assert!(!node.sends().is_empty());
                    for sent in node.sends() {
                        assert!(sent.to.iter().all(|(_, at)| *at == sent.at));
                    }
                });
            });
        sim(&mut scenario);
    }

    fn with_transport(scenario: &Scenario) -> Selection {
        let mut needs = scenario.needs().expect("needs");
        needs.sim_transport = Some("a test runs it".to_owned());
        select(needs, Env::default()).expect("selected")
    }

    fn transported(scenario: &mut Scenario) -> Verdict {
        let selection = with_transport(scenario);
        let verdict = run_sim(scenario, &selection);
        assert!(verdict.result.passed(), "{verdict}");
        verdict
    }

    fn clean_run() -> (Arc<AtomicU64>, Scenario) {
        let (count, reassembled) = counter();
        let scenario = Scenario::new(Question::Protocol, 4)
            .seed(0xFA57)
            .slots(48)
            .sim_check(move |swarm, _| {
                for id in swarm.node_ids() {
                    let frames = swarm.with_node(&id, SimNode::frames);
                    assert!(frames.frames_received > 0, "{id:?} {frames:?}");
                    let delivered: u64 = swarm.with_node(&id, |node| {
                        node.traffic().values().map(|t| t.delivered.messages).sum()
                    });
                    assert!(frames.frames_received >= delivered, "{id:?} {frames:?}");
                    count.fetch_add(frames.fragmented_reassembled, Ordering::Relaxed);
                }
            });
        (reassembled, scenario)
    }

    #[test]
    fn a_clean_leansig_run_through_the_transport_reassembles_fragments() {
        let (reassembled, scenario) = clean_run();
        let verdict = transported(&mut scenario.scheme(Scheme::D33LeanSig));
        assert!(verdict.selection.needs.sim_parallel_check);
        assert_eq!(verdict.floor.checked(), 4 * 48);
        assert!(reassembled.load(Ordering::Relaxed) > 0);
        let text = verdict.to_string();
        assert!(text.starts_with("sim (transport): "), "{text}");
        let mut framed = clean_run().1.scheme(Scheme::D33LeanSig);
        let needs = with_transport(&framed).needs;
        let (generator, mut hatches) = sim_setup(&mut framed, &needs);
        let framed = sequential_swarm(&generator, &mut hatches, &framed, &needs);
        let (whole, _) = sequential_run(&mut clean_run().1.scheme(Scheme::D33LeanSig));
        assert_eq!(run_digest(&framed.swarm), run_digest(&whole.swarm));
    }

    #[test]
    fn a_clean_secp_run_through_the_transport_passes() {
        let (_, scenario) = clean_run();
        let verdict = transported(&mut scenario.scheme(Scheme::D33Secp));
        assert_eq!(verdict.floor.checked(), 4 * 48);
    }

    fn header_attack_base(scheme: Scheme) -> Scenario {
        Scenario::new(Question::Protocol, 4)
            .seed(0xF4A6)
            .slots(60)
            .scheme(scheme)
            .outcome(Outcome::Characterize)
    }

    fn header_attack(scheme: Scheme) -> Scenario {
        header_attack_as(header_attack_base(scheme), FragmentAttack::Conflicting)
    }

    fn header_attack_as(scenario: Scenario, kind: FragmentAttack) -> Scenario {
        scenario.inject_fragment(
            kind,
            0,
            [1, 2, 3],
            Offset::deadline(10)..Offset::deadline(30),
            7,
            Duration::from_millis(50),
        )
    }

    #[test]
    fn a_header_attack_activates_once_per_killed_header_and_reconciles() {
        let verdict = verdict_of(&mut header_attack(Scheme::D33LeanSig));
        assert_eq!(verdict.result, Final::Characterized, "{verdict}");
        let report = &verdict.fragments[0];
        assert_eq!((report.ticks.ticks, report.ticks.observed), (40, 40));
        let poisoned = report.poisoned;
        assert!(poisoned.activated > 0, "{verdict}");
        assert_eq!((poisoned.other_kills, poisoned.forged_completions), (0, 0));
        assert_eq!(poisoned.fully_received, poisoned.activated);
        assert_eq!(report.arrived - report.reassembled, poisoned.activated);
        let spent = report.ticks.spent_at.expect("spent");
        assert!(spent > Offset::deadline(30), "{verdict}");
        let tail_end = report.tail_end.expect("poisoned");
        assert!(tail_end > 40, "{verdict}");
        let ends: Vec<(u64, u64)> = report.victims.iter().map(|v| v.slots).collect();
        assert_eq!(ends, [(10, tail_end); 3]);
        assert!(report.victims.iter().all(|v| v.finalized == tail_end - 10));
        let mismatched = verdict_of(&mut header_attack_as(
            header_attack_base(Scheme::D33LeanSig),
            FragmentAttack::CountMismatch,
        ));
        let report = &mismatched.fragments[0];
        assert_eq!(
            report.poisoned.activated, poisoned.activated,
            "{mismatched}"
        );
        assert_eq!(report.poisoned.other_kills, 0);
    }

    #[test]
    fn a_poison_tail_past_the_run_end_is_inconclusive_when_asserted() {
        let short = header_attack_base(Scheme::D33LeanSig)
            .slots(45)
            .outcome(Outcome::Assert);
        let verdict = verdict_of(&mut header_attack_as(short, FragmentAttack::Conflicting));
        let Final::Inconclusive { reasons } = &verdict.result else {
            panic!("not inconclusive: {verdict}");
        };
        assert_eq!(reasons.len(), 1, "{verdict}");
        assert!(
            reasons[0].contains(
                "node 0 spent its last poisoned id at 4.03s, and the reassembly timeout and the \
                 recovery allowance after it run the victims' scope to slot"
            ),
            "{verdict}"
        );
        assert!(!verdict.result.passed());
    }

    #[test]
    fn a_victim_that_anchors_during_the_attack_is_scoped_through_the_tail() {
        let (mut run, selection) = sequential_run(&mut header_attack(Scheme::D33LeanSig));
        run.records.nodes[1].anchors.push((0, Slot(20)));
        let verdict = judge(&run.records, &selection);
        let report = &verdict.fragments[0];
        let tail_end = report.tail_end.expect("poisoned");
        assert!(tail_end > 40, "{verdict}");
        let victim = report.victims.iter().find(|v| v.node == 1).expect("node 1");
        assert_eq!(victim.slots, (10, tail_end), "{verdict}");
        let judged = &verdict.floor.nodes[&1].judged;
        assert!(
            judged
                .iter()
                .all(|(from, to)| *to <= 10 || *from >= tail_end),
            "{judged:?}"
        );
    }

    #[test]
    fn a_claimed_sender_restarted_before_spending_the_poison_is_named() {
        let restarted = header_attack_base(Scheme::D33LeanSig)
            .outcome(Outcome::Assert)
            .crash(Slot(31), 0, Loses::Memory)
            .restart(Slot(33), 0, Persist::Kept);
        let verdict = verdict_of(&mut header_attack_as(
            restarted,
            FragmentAttack::Conflicting,
        ));
        assert_eq!(
            verdict.result,
            Final::Inconclusive {
                reasons: vec![
                    ".inject_fragment(FragmentAttack::Conflicting, 0, [1, 2, 3], 1.2s..3.2s, 7, \
                     50ms): node 0 restarted after its last poisoned id was observed, as \
                     incarnation 1, so it never spent that id, which stays lethal at the victims: \
                     their scope runs to the end of the run and the floor cannot judge them after \
                     the window"
                        .to_owned()
                ]
            },
            "{verdict}"
        );
    }

    #[test]
    fn a_claimed_sender_down_through_the_window_makes_the_attack_vacuous() {
        let down = header_attack_base(Scheme::D33LeanSig).crash(Slot(5), 0, Loses::Memory);
        let verdict = verdict_of(&mut header_attack_as(down, FragmentAttack::Conflicting));
        assert_eq!(
            verdict.result,
            Final::Vacuous {
                reasons: vec![
                    ".inject_fragment(FragmentAttack::Conflicting, 0, [1, 2, 3], 1.2s..3.2s, 7, \
                     50ms) poisoned nothing: node 0 was down at every refresh tick in the window, \
                     so no id was observed"
                        .to_owned()
                ]
            }
        );
    }

    #[test]
    fn a_muted_claimed_sender_under_leansig_does_not_blame_the_scheme() {
        let muted =
            header_attack_base(Scheme::D33LeanSig).sim_node(0, |spec| spec.wrap_router(Mute::new));
        let verdict = verdict_of(&mut header_attack_as(muted, FragmentAttack::Conflicting));
        assert_eq!(
            verdict.result,
            Final::Vacuous {
                reasons: vec![
                    ".inject_fragment(FragmentAttack::Conflicting, 0, [1, 2, 3], 1.2s..3.2s, 7, \
                     50ms) poisoned nothing: node 0 sent no fragmented message in the window \
                     (muted, silent or down at some ticks), so no id was observed"
                        .to_owned()
                ]
            },
            "{verdict}"
        );
    }

    #[test]
    fn a_victim_down_through_the_window_is_named_unaffected() {
        let down = header_attack_base(Scheme::D33LeanSig)
            .crash(Slot(8), 3, Loses::Memory)
            .restart(Slot(34), 3, Persist::Kept);
        let verdict = verdict_of(&mut header_attack_as(down, FragmentAttack::Conflicting));
        let report = &verdict.fragments[0];
        assert!(
            report.activated_at[&1] > 0 && report.activated_at[&2] > 0,
            "{verdict}"
        );
        assert_eq!(report.activated_at[&3], 0, "{verdict}");
        assert_eq!(
            verdict.result,
            Final::Vacuous {
                reasons: vec![
                    ".inject_fragment(FragmentAttack::Conflicting, 0, [1, 2, 3], 1.2s..3.2s, 7, \
                     50ms) activated nothing at node 3: those victims were unaffected"
                        .to_owned()
                ]
            },
            "{verdict}"
        );
    }

    #[test]
    fn a_header_attack_under_secp_is_vacuous() {
        let verdict = verdict_of(&mut header_attack(Scheme::D33Secp));
        let report = &verdict.fragments[0];
        assert_eq!((report.ticks.ticks, report.ticks.observed), (40, 0));
        assert_eq!(report.poisoned, Default::default());
        assert_eq!(
            verdict.result,
            Final::Vacuous {
                reasons: vec![
                    ".inject_fragment(FragmentAttack::Conflicting, 0, [1, 2, 3], 1.2s..3.2s, 7, \
                     50ms) poisoned nothing: node 0 sent no fragmented message in the window, so \
                     no id was observed; under scheme d33_secp its messages fit one frame, and \
                     the op's precondition, a fragmenting scheme, does not hold"
                        .to_owned()
                ]
            }
        );
    }

    #[test]
    fn without_the_attack_the_transport_loses_nothing_of_the_proposer() {
        let lost = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&lost);
        let mut scenario = header_attack_base(Scheme::D33LeanSig).sim_check(move |swarm, _| {
            for victim in 1..4 {
                let (arrived, reassembled) = swarm.with_node(&NodeId::dummy(victim), |node| {
                    node.arrivals_from(NodeId::dummy(0))
                });
                record
                    .lock()
                    .expect("not poisoned")
                    .push((arrived > 0, arrived - reassembled));
            }
        });
        let verdict = transported(&mut scenario);
        assert_eq!(verdict.result, Final::Characterized);
        assert_eq!(*lost.lock().expect("not poisoned"), [(true, 0); 3]);
    }

    #[test]
    fn a_described_scenario() {
        run(|| short().crash(Slot(4), 3, Loses::Memory));
    }

    #[test]
    fn the_describe_pre_pass_writes_one_line_per_scenario_and_runs_nothing() {
        let path = env::temp_dir().join(format!("pq-harness-describe-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let output = std::process::Command::new(env::current_exe().expect("the test binary"))
            .args([
                "--exact",
                "runner::tests::a_described_scenario",
                "--nocapture",
            ])
            .env(DESCRIBE_ENV, &path)
            .env_remove(CHILD_ENV)
            .output()
            .expect("the test binary runs");
        assert!(output.status.success(), "{output:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(!stdout.contains("oracle verdict"), "{stdout}");
        let written = std::fs::read_to_string(&path).expect("described");
        std::fs::remove_file(&path).expect("removed");
        let lines: Vec<&str> = written.lines().collect();
        assert_eq!(lines.len(), 1, "{written}");
        let line: serde_json::Value = serde_json::from_str(lines[0]).expect("one JSON line");
        assert_eq!(line["test"], "runner::tests::a_described_scenario");
        assert_eq!(line["needs"]["nodes"], 4);
        assert_eq!(line["needs"]["schedule"][0]["op"]["kind"], "crash");
        assert_eq!(line["selection"]["backend"], "sim");
        assert!(line["refusal"].is_null(), "{line}");
        assert_eq!(line["lane"], "bulk");
        assert_eq!(line["cost"], parallel_check_threads() as u64);
    }

    fn settled_by(
        make: &dyn Fn() -> Scenario,
        reps: u64,
        backend: &mut crate::settle::Attempt<'_>,
    ) -> crate::settle::Settled {
        let dir = tempfile::tempdir().expect("dir");
        let admission = Admission::new(admission::AdmissionDir::owned(dir.path().join("l")), 8);
        let runs = Runs {
            make,
            reps,
            base: &selected(&make()),
            test: "runner::tests::settled",
            admission: &admission,
            distortion: &Distortion::new(),
        };
        runs.settle(backend)
    }

    fn crossing(env: Env, vacuous: bool) -> (Result<(), String>, Vec<Backend>) {
        let make = || short();
        let selection = select(make().needs().expect("needs"), env).expect("the sim");
        let dir = tempfile::tempdir().expect("dir");
        let admission = Admission::new(admission::AdmissionDir::owned(dir.path().join("l")), 8);
        let runs = Runs {
            make: &make,
            reps: 1,
            base: &selection,
            test: "runner::tests::crossing",
            admission: &admission,
            distortion: &Distortion::new(),
        };
        let mut tried = Vec::new();
        let outcome = settle_and_cross(&runs, &mut |scenario, selection, _| {
            tried.push(selection.backend);
            let on_sim = Selection {
                backend: Backend::Sim,
                ..selection.clone()
            };
            let mut verdict = run_sim(scenario, &on_sim);
            if vacuous && selection.backend == Backend::Sim {
                verdict.result = Final::Vacuous {
                    reasons: vec!["planted".to_owned()],
                };
            }
            verdict.into()
        });
        (outcome, tried)
    }

    #[test]
    fn the_cross_backend_env_reruns_only_after_a_passing_primary() {
        let env = |value: &str| Env::from_vars([(cross::CROSS_ENV.into(), value.into())]);
        assert!(!env("0").cross_backend());
        let (outcome, tried) = crossing(Env::default(), false);
        assert_eq!((outcome, tried), (Ok(()), vec![Backend::Sim]));
        let (outcome, tried) = crossing(env("1"), false);
        assert_eq!(outcome, Ok(()));
        let runtime = [Backend::InProcess; 3].into_iter().chain([Backend::Udp; 3]);
        let expected: Vec<Backend> = [Backend::Sim].into_iter().chain(runtime).collect();
        assert_eq!(tried, expected);
        let (outcome, tried) = crossing(env("1"), true);
        assert_eq!(outcome, Err("vacuous: planted".to_owned()));
        assert_eq!(tried, [Backend::Sim]);
    }

    #[test]
    fn a_fired_tx_committed_at_runtime_is_safety_red_on_one_try() {
        let make = || {
            Scenario::new(Question::Protocol, 4)
                .seed(7)
                .slots(100)
                .scheme(Scheme::D33Secp)
                .sim_sequential()
                .source(Source::Mempool)
                .isolate(Slot(40)..Slot(75), 0)
                .txs([0], Offset::deadline(44)..Offset::deadline(52), 8)
                .judge_scoped_txs()
        };
        let mut tries: Vec<Tried> = Vec::new();
        let settled = settled_by(&make, 1, &mut |scenario, selection, tried| {
            tries.push(tried);
            let mut verdict = run_sim(scenario, selection);
            verdict.selection.backend = Backend::InProcess;
            verdict.into()
        });
        let [rep] = &settled.reps[..] else {
            panic!("{settled}");
        };
        assert!(!settled.passed() && rep.note.is_none(), "{settled}");
        assert!(
            matches!(&rep.result, Final::Fail { causes, .. }
                if causes.iter().any(|cause| cause.starts_with("tx-committed violated"))),
            "{settled}"
        );
        assert_eq!(tries.len(), 1);
    }

    #[test]
    fn a_sim_repeat_runs_every_rep_on_its_own_seed_and_never_reruns() {
        let make = || short().repeat(3);
        let mut tries = Vec::new();
        let settled = settled_by(&make, 3, &mut |scenario, selection, tried| {
            tries.push((tried, selection.needs.seed));
            run_sim(scenario, selection).into()
        });
        assert!(settled.passed(), "{settled}");
        assert_eq!(settled.tally(), "3/3 pass");
        let seeds: Vec<u64> = (0..3).map(|rep| rep_seed(5, rep)).collect();
        let tried: Vec<(u64, bool, u64)> = tries
            .iter()
            .map(|(tried, seed)| (tried.rep, tried.rerun, *seed))
            .collect();
        assert_eq!(
            tried,
            [
                (0, false, seeds[0]),
                (1, false, seeds[1]),
                (2, false, seeds[2])
            ]
        );
        let reps: Vec<u64> = settled.reps.iter().map(|rep| rep.seed).collect();
        assert_eq!(reps, seeds);
    }

    #[test]
    fn a_timing_lane_run() {
        let scenario = || {
            Scenario::new(Question::Runtime, 4)
                .seed(0xAD)
                .slots(8)
                .scheme(Scheme::D33Secp)
        };
        assert_eq!(admission::lane(&selected(&scenario())), Lane::Timing);
        run(scenario);
    }

    #[test]
    fn a_timing_run_waits_while_a_bulk_lease_is_held() {
        let _host = Admission::host(admission::AdmissionDir::ambient()).admit(
            "runner::tests::a_timing_run_waits_while_a_bulk_lease_is_held",
            Lane::Timing,
        );
        let dir = tempfile::tempdir().expect("dir");
        let admission = Admission::host(admission::AdmissionDir::given(dir.path().to_owned()));
        let bulk = admission.admit("bulk holder", Lane::Bulk { cost: 1 });
        let mut child = std::process::Command::new(env::current_exe().expect("the test binary"))
            .args(["--exact", "runner::tests::a_timing_lane_run", "--nocapture"])
            .env(admission::ADMISSION_DIR_ENV, dir.path())
            .env_remove(admission::SOLO_ENV)
            .env_remove(CHILD_ENV)
            .env_remove(DESCRIBE_ENV)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("the test binary runs");
        let queued = std::time::Instant::now();
        let waiting = loop {
            let table = admission.table();
            let entry = table.entries.iter().find(|entry| entry.pid == child.id());
            if let Some(entry) = entry {
                break entry.clone();
            }
            if let Some(status) = child.try_wait().expect("the child's status") {
                panic!("the child exited before queueing: {status}");
            }
            assert!(queued.elapsed() < Duration::from_secs(60), "never queued");
            thread::sleep(Duration::from_millis(10));
        };
        assert_eq!(waiting.lane, LaneKind::Timing);
        assert!(!waiting.granted);
        assert_eq!(waiting.test, "runner::tests::a_timing_lane_run");
        drop(bulk);
        let output = child.wait_with_output().expect("the run ends");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{stdout}");
        assert!(stdout.contains("timing lane, admitted after"), "{stdout}");
        assert!(stdout.contains("oracle verdict: pass"), "{stdout}");
        assert!(admission.table().entries.is_empty());
    }

    #[test]
    #[should_panic(expected = ".sim_node(1, ..) built another node")]
    fn a_sim_node_build_must_keep_its_id() {
        let mut scenario =
            short().sim_node(1, |spec| SimNode::new(NodeId::dummy(2), factory(spec)));
        sim(&mut scenario);
    }

    #[test]
    #[should_panic(expected = "a failing author check")]
    fn a_failing_check_fails_the_run() {
        let (calls, called) = counter();
        let checked = move || {
            let calls = Arc::clone(&calls);
            short().check(move |run, _| {
                calls.fetch_add(1, Ordering::Relaxed);
                assert_eq!(run.nodes(), 4);
            })
        };
        run(checked);
        assert_eq!(called.load(Ordering::Relaxed), 1);
        run(|| short().check(|_, _| panic!("a failing author check")));
    }
}
