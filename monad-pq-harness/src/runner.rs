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
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    thread,
};

use monad_pq_api::NodeId;
use monad_sim_swarm::{Network, Parallel, Swarm};
use serde::Serialize;

use crate::{
    configgen::ConfigGen,
    oracle::{Verdict, judge},
    scenario::{
        Needs, Op, Persist, Scenario, SimAct, SimCheck, SimHatches, SimNodeBuild, SimObserver,
        Stores,
    },
    select::{Backend, Env, Refusal, Selection, select},
    sim::{
        NodeSpec, Observer, ScopedDrop, SimMessage, SimNode, at_deadline, crash_at, end_of,
        parallel_check_threads, reliable, restart_at, restart_lost_at, run_digest, start_swarm,
    },
};

pub const DESCRIBE_ENV: &str = "PQ_HARNESS_DESCRIBE";
pub const CHILD_ENV: &str = "PQ_HARNESS_CHILD";

#[derive(Serialize)]
struct Description<'a> {
    test: &'a str,
    needs: Option<&'a Needs>,
    selection: Option<&'a Selection>,
    refusal: Option<&'a Refusal>,
    env: &'a Env,
}

#[doc(hidden)]
pub fn run(mut scenario: Scenario) {
    let test = current_test();
    if let Some(spec) = env::var_os(CHILD_ENV) {
        panic!("{CHILD_ENV}={spec:?} in {test}: hosted children are not implemented");
    }
    let env = Env::ambient();
    let needs = scenario.needs();
    let planned = needs.clone().and_then(|needs| select(needs, env.clone()));
    if let Some(path) = env::var_os(DESCRIBE_ENV) {
        let description = Description {
            test: &test,
            needs: needs.as_ref().ok(),
            selection: planned.as_ref().ok(),
            refusal: planned.as_ref().err(),
            env: &env,
        };
        describe(&path, &description);
        return;
    }
    let selection = planned.unwrap_or_else(|refusal| panic!("{test}: {refusal}"));
    println!(
        "{test}: on {}, seed {}",
        selection.backend, selection.needs.seed
    );
    let verdict = match selection.backend {
        Backend::Sim => run_sim(&mut scenario, &selection),
        other => panic!("{test}: the {other} backend is not built"),
    };
    assert!(verdict.result.passed(), "{test}: {}", verdict.result);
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
    let run = run_swarm(&generator, &mut hatches, &selection.needs, None);
    (run, selection)
}

pub(crate) struct SimRun {
    pub swarm: Swarm<SimNode>,
    pub dropped: Vec<u64>,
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
    let sequential = run_swarm(&generator, &mut hatches, needs, None);
    let verdict = judge(&sequential, selection);
    println!("{verdict}");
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
        drop(sequential);
        let parallel = Parallel::default().threads(parallel_check_threads());
        let parallel = run_swarm(&generator, &mut hatches, needs, Some(parallel));
        assert_eq!(
            run_digest(&parallel.swarm),
            digest,
            "the parallel run differs from the sequential run: a hatch or the node is not \
             deterministic, or a hatch keeps state across the two runs: build per-run state \
             inside the closure"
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

fn scoped_drops(generator: &ConfigGen, hatches: &SimHatches) -> Vec<ScopedDrop> {
    let config = generator.node(0);
    hatches
        .drops
        .iter()
        .map(|(scope, rule)| ScopedDrop {
            nodes: scope.nodes.iter().copied().map(NodeId::dummy).collect(),
            window: scope
                .window
                .map(|(from, to)| at_deadline(from)..at_deadline(to)),
            rule: rule(&config),
            dropped: Arc::new(AtomicU64::new(0)),
        })
        .collect()
}

fn timeline<'a>(
    hatches: &'a mut SimHatches,
    needs: &Needs,
    sequential: bool,
) -> Vec<(u64, Event<'a>)> {
    let mut events: Vec<(u64, Event<'a>)> = Vec::new();
    for link in &needs.links {
        let slowed = Network::reliable(link.delay);
        events.push((link.from.0, Event::Network(slowed)));
        events.push((link.to.0, Event::Network(reliable())));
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
    needs: &Needs,
    parallel: Option<Parallel<NodeId>>,
) -> SimRun {
    let sequential = parallel.is_none();
    let mut observers = if sequential {
        observers(hatches)
    } else {
        BTreeMap::new()
    };
    let drops: Arc<[ScopedDrop]> = scoped_drops(generator, hatches).into();
    let builds: BTreeMap<u64, &SimNodeBuild> = hatches
        .nodes
        .iter()
        .map(|(id, build)| (*id, build))
        .collect();
    let unborn = |id: u64| {
        needs
            .schedule
            .iter()
            .any(|step| matches!(step.op, Op::Join { node, stores: Stores::Empty } if node == id))
    };
    let nodes: Vec<SimNode> = (0..needs.nodes)
        .map(|id| {
            let spec = NodeSpec::new(generator.clone(), id);
            let node = match builds.get(&id) {
                Some(build) => {
                    let node = build(spec);
                    assert_eq!(
                        node.id(),
                        NodeId::dummy(id),
                        ".sim_node({id}, ..) built another node: build it from the NodeSpec it \
                         is given"
                    );
                    node
                }
                None => spec.validator(),
            };
            let node = node.with_drops(Arc::clone(&drops));
            let node = match observers.remove(&id) {
                Some(observer) => node.observed_by(observer),
                None => node,
            };
            if unborn(id) { node.start_down() } else { node }
        })
        .collect();
    let network = match hatches.networks.first() {
        Some(network) => network(&generator.node(0)),
        None => reliable(),
    };
    let mut swarm = start_swarm(needs.seed, network, nodes, parallel);
    for step in &needs.schedule {
        let id = NodeId::dummy(step.op.node());
        let at = at_deadline(step.at.0);
        match &step.op {
            Op::Crash { .. } => crash_at(&mut swarm, id, at),
            Op::Restart {
                persist: Persist::Kept,
                ..
            } => restart_at(&mut swarm, id, at),
            Op::Restart {
                persist: Persist::Lost,
                ..
            } => restart_lost_at(&mut swarm, id, at),
            Op::Restart {
                persist: Persist::Torn { .. },
                ..
            } => panic!("{step} was selected for the sim, which cannot tear a log"),
            Op::Join {
                stores: Stores::Empty,
                ..
            } => restart_at(&mut swarm, id, at),
            Op::Join {
                stores: Stores::Stale { frozen_at },
                ..
            } => {
                crash_at(&mut swarm, id, at_deadline(frozen_at.0));
                restart_at(&mut swarm, id, at);
            }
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
    swarm.run_until_time(end_of(needs.slots));
    let dropped = drops
        .iter()
        .map(|drop| drop.dropped.load(Ordering::Relaxed))
        .collect();
    SimRun { swarm, dropped }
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
    use monad_pq_node::router::Effect;

    use super::*;
    use crate::{
        configgen::node_seed,
        scenario::{Loses, Question},
        sim::{ConfigSource as _, DropRule, Mute, deadline_of_slot, drop_any, factory},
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
                .slots(40)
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
            .sim_node(2, |spec| spec.wrap_router(|inner, _, _| Mute { inner }))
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
            .slots(30)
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
        assert!(verdict.floor.nodes[&2].checked > 0, "{verdict}");
        let text = verdict.to_string();
        assert!(
            text.contains(
                ".sim_observe(2, ..): a read-only observer of node 2's effects, on the sequential \
                 run only; node 2 stays judged and counted correct"
            ),
            "{text}"
        );
        assert!(!text.contains("counted correct: node"), "{text}");
    }

    #[test]
    #[should_panic(expected = ".sim_node(1, ..) built another node")]
    fn a_sim_node_build_must_keep_its_id() {
        let mut scenario =
            short().sim_node(1, |spec| SimNode::new(NodeId::dummy(2), factory(spec)));
        sim(&mut scenario);
    }
}
