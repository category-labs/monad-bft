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
    collections::{BTreeMap, BTreeSet},
    thread,
    time::{Duration, Instant},
};

use monad_pq_api::Slot;
use monad_pq_node::harness::Clock;

use crate::{
    child::{self, ChildFaults, Event, Exit, Hosted, Ready, Spec},
    files::RunDir,
    mux::{Mux, MuxReport, udp_drops},
    observe,
    offset::{Offset, WallClock},
    oracle::{Verdict, judge},
    recorder::Recorder,
    run_record::{NodeFailure, RunRecords},
    runner::run_checks,
    scenario::Scenario,
    select::Selection,
    tap::finality,
};

const SPAWN_LEAD: Duration = Duration::from_millis(300);
const POLL: Duration = Duration::from_millis(20);
const READY_GRACE: Duration = Duration::from_secs(5);
const STOP_GRACE: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Faults {
    lead: Option<Duration>,
    children: BTreeMap<u64, ChildFaults>,
}

#[derive(Default)]
struct Node {
    recorder: Recorder,
    child: Option<Hosted>,
    ready: Option<Ready>,
    ready_at: Option<Offset>,
    exit: Option<Exit>,
    panicked: bool,
    ended: bool,
    tap_votes: BTreeSet<String>,
    double_voted: BTreeMap<usize, u64>,
    unseen_votes: Option<String>,
    kernel_drops: Option<u64>,
    cpu: Option<Duration>,
}

fn offset(at_ns: i64) -> Offset {
    Offset::from_nanos(at_ns.into())
}

impl Node {
    fn failed(&mut self, failure: NodeFailure) {
        self.recorder.failed(failure);
    }

    fn fold(&mut self, events: Vec<Event>) {
        for event in events {
            let recorded = match event {
                Event::Block { block, at_ns } => block.entry().map(|(entry, path)| {
                    self.recorder.block(entry, path, offset(at_ns));
                }),
                Event::Commit {
                    slot,
                    metablock,
                    path,
                    at_ns,
                } => child::metablock(&metablock).and_then(|metablock| {
                    let path = child::path(&path)?;
                    self.recorder
                        .commit(Slot(slot), metablock, path, offset(at_ns));
                    Ok(())
                }),
                Event::Anchor { slot } => {
                    self.recorder.anchor(0, Slot(slot));
                    Ok(())
                }
                Event::Vote { payload, .. } => {
                    self.tap_votes.insert(payload);
                    Ok(())
                }
                Event::DoubleVoted { op, count } => {
                    *self.double_voted.entry(op).or_default() += count;
                    Ok(())
                }
                Event::TornTail { file, dropped } => {
                    self.recorder.torn_file(0, &file, dropped);
                    Ok(())
                }
                Event::Host { failure } => {
                    self.failed(NodeFailure::Host(failure));
                    Ok(())
                }
                Event::Panicked { thread, message } => {
                    self.panicked = true;
                    self.failed(NodeFailure::Panicked { thread, message });
                    Ok(())
                }
                Event::Ended => {
                    self.ended = true;
                    Ok(())
                }
                Event::Ready { .. } | Event::Flushed | Event::Stopping | Event::Refused { .. } => {
                    Ok(())
                }
            };
            if let Err(error) = recorded {
                self.failed(NodeFailure::Host(format!(
                    "a child event the harness cannot record: {error}"
                )));
            }
        }
    }

    fn settle(&mut self, (exit, events): (Exit, Vec<Event>)) {
        self.fold(events);
        if !self.panicked {
            match &exit {
                _ if self.ended => self.failed(NodeFailure::EndedEarly),
                Exit::Stopped | Exit::Killed => {}
                Exit::Early(status) if self.ready.is_some() => {
                    self.failed(NodeFailure::Exited(status.clone()));
                }
                Exit::Early(_) => {}
                Exit::StoppedBadly(status) => self.failed(NodeFailure::Host(format!(
                    "its hosted child exited ({status}) after the stop command"
                ))),
                Exit::Unresponsive => self.failed(NodeFailure::Host(format!(
                    "its hosted child did not exit within {STOP_GRACE:?} of the stop command"
                ))),
            }
        }
        self.exit = Some(exit);
    }

    fn down(&self) -> bool {
        self.ready.is_none() || !matches!(self.exit, Some(Exit::Stopped | Exit::Killed))
    }
}

pub(crate) fn run(scenario: &mut Scenario, selection: &Selection, test: &str) -> Verdict {
    run_with(scenario, selection, test, &Faults::default())
}

fn run_with(
    scenario: &mut Scenario,
    selection: &Selection,
    test: &str,
    faults: &Faults,
) -> Verdict {
    let needs = &selection.needs;
    print!("{selection}");
    let started = Instant::now();
    let dir = RunDir::new();
    let proposing = needs.timing.timing().propose_before_deadline.as_duration();
    let lead = faults.lead.unwrap_or(proposing + SPAWN_LEAD);
    let clock = WallClock::genesis_after(Clock::start(), lead);
    let end = clock
        .instant_of(needs.run_end())
        .expect("the run ends after its genesis lead");
    let mux = Mux::start(needs.nodes, end, move || clock.now())
        .unwrap_or_else(|error| panic!("the mux: {error}"));
    let mut nodes: Vec<Node> = (0..needs.nodes)
        .map(|node| {
            let mut spec = Spec::new(
                test,
                needs,
                node,
                0,
                dir.path().to_path_buf(),
                clock.genesis_deadline(),
                mux.addresses().to_vec(),
            );
            spec.faults = faults.children.get(&node).cloned().unwrap_or_default();
            let mut state = Node::default();
            match Hosted::spawn(&spec) {
                Ok(child) => state.child = Some(child),
                Err(error) => state.failed(NodeFailure::Host(format!(
                    "its hosted child did not spawn: {error}"
                ))),
            }
            state
        })
        .collect();
    for node in 0..needs.nodes {
        mux.down(node);
    }
    let proposals_open = Offset::deadline(0) - proposing;
    let ready_by = clock
        .instant_of(proposals_open)
        .unwrap_or_else(Instant::now)
        + READY_GRACE;
    let unready = |nodes: &[Node]| {
        let pending = |state: &&Node| state.child.is_some() && state.ready.is_none();
        nodes.iter().filter(pending).count()
    };
    while unready(&nodes) > 0 {
        let by = Instant::now() + POLL / 20;
        for (node, state) in (0..).zip(&mut nodes) {
            let Some(child) = state.child.as_mut().filter(|_| state.ready.is_none()) else {
                continue;
            };
            let late = Instant::now() >= ready_by;
            match child.ready(by) {
                Ok(None) if !late => {}
                Ok(Some(ready)) => {
                    let at = clock.now() - ready.received.elapsed();
                    if at > proposals_open {
                        let opened = format!("slot 0's proposals opened at {proposals_open:?}");
                        state.failed(NodeFailure::Host(format!(
                            "ready at {at:?}, after {opened}: the genesis lead is too short"
                        )));
                    }
                    mux.up(node, 0, ready.bound);
                    state.ready = Some(ready);
                    state.ready_at = Some(at);
                }
                Ok(None) => {
                    state.failed(NodeFailure::Host(format!(
                        "its hosted child was not ready {READY_GRACE:?} after slot 0's \
                         proposals opened"
                    )));
                    let child = state.child.take().expect("hosted");
                    state.settle(child.kill());
                }
                Err(error) => {
                    let child = state.child.take().expect("hosted");
                    state.settle(child.kill());
                    if !state.panicked {
                        state.failed(NodeFailure::Host(format!(
                            "its hosted child failed before ready: {error}"
                        )));
                    }
                }
            }
        }
    }
    while Instant::now() < end {
        for (node, state) in (0..).zip(&mut nodes) {
            let Some(child) = &mut state.child else {
                continue;
            };
            let (events, exited) = (child.take(), child.exited().is_some());
            state.fold(events);
            if exited {
                mux.close(node);
                let child = state.child.take().expect("hosted");
                state.settle(child.stop(Instant::now() + STOP_GRACE));
            }
        }
        thread::sleep(POLL.min(end.saturating_duration_since(Instant::now())));
    }
    for (node, state) in (0..).zip(&mut nodes) {
        if let (Some(child), Some(ready)) = (&mut state.child, state.ready) {
            state.kernel_drops = udp_drops(ready.bound);
            state.cpu = observe::process_cpu(child.pid());
            mux.close(node);
            child.request_stop();
        }
    }
    let stop_by = Instant::now() + STOP_GRACE;
    for state in &mut nodes {
        if let Some(child) = state.child.take() {
            state.settle(child.stop(stop_by));
        }
    }
    let report = mux.stop();
    let unmeasured = mux_failures(&mut nodes, &report);
    let records = RunRecords {
        nodes: (0..)
            .zip(&mut nodes)
            .map(|(node, state)| {
                report.record_votes(node, &mut state.recorder);
                let mut record = state.recorder.run_record();
                record.unseen_votes = state.unseen_votes.clone();
                record
            })
            .collect(),
        wire_counts: Vec::new(),
        injected: Vec::new(),
        fragments: Vec::new(),
        txs_delivered: Vec::new(),
        double_votes: (0..needs.double_votes.len())
            .map(|op| {
                let voted = nodes.iter().filter_map(|state| state.double_voted.get(&op));
                voted.sum()
            })
            .collect(),
        unmeasured,
    };
    let verdict = judge(&records, selection);
    println!("{}", verdict.judged());
    run_checks(scenario.take_checks(), &records, needs);
    print_host(&nodes, &report, proposing, started.elapsed());
    verdict
}

fn mux_failures(nodes: &mut [Node], report: &MuxReport) -> Vec<String> {
    let mut unmeasured = Vec::new();
    for (&(node, incarnation, _), counts) in &report.counts {
        let state = &mut nodes[node as usize];
        if counts.send_failed > 0 {
            state.failed(NodeFailure::Host(format!(
                "the mux failed to send {} of incarnation {incarnation}'s datagrams",
                counts.send_failed
            )));
        }
        let unseen = counts.cadence_undecoded + counts.cadence_fragments;
        if unseen > 0 {
            state.unseen_votes = Some(format!(
                "the mux could not decode {unseen} of incarnation {incarnation}'s Cadence \
                 datagrams ({} undecodable, {} fragments), so it may have missed votes",
                counts.cadence_undecoded, counts.cadence_fragments
            ));
        }
    }
    for (node, to_down) in &report.to_down {
        let state = &mut nodes[*node as usize];
        if to_down.before_end > 0 && !state.down() {
            state.failed(NodeFailure::Host(format!(
                "{} datagrams reached the mux for it while it was not bound, before the run's end",
                to_down.before_end
            )));
        }
    }
    for (node, error) in &report.relay_errors {
        nodes[*node as usize].failed(NodeFailure::Host(format!(
            "the mux relay to it ended early: {error}"
        )));
    }
    for (node, (state, drops)) in nodes.iter_mut().zip(&report.kernel_drops).enumerate() {
        match drops {
            Some(0) => {}
            Some(drops) => state.failed(NodeFailure::Host(format!(
                "the kernel dropped {drops} datagrams on the mux socket for it"
            ))),
            None => unmeasured.push(format!(
                "node {node}: the kernel drop count of its mux socket could not be read"
            )),
        }
        if state.down() {
            continue;
        }
        match state.kernel_drops {
            Some(0) => {}
            Some(drops) => state.failed(NodeFailure::Host(format!(
                "the kernel dropped {drops} datagrams on its own socket"
            ))),
            None => unmeasured.push(format!(
                "node {node}: the kernel drop count of its own socket could not be read"
            )),
        }
    }
    unmeasured
}

fn print_host(nodes: &[Node], report: &MuxReport, proposing: Duration, wall: Duration) {
    let hold = |quantile: f64| Duration::from_nanos(report.hold.value_at_quantile(quantile));
    println!(
        "  udp host: wall {wall:?}, {}; mux release lag p50 {:?} p99 {:?} max {:?}, foreign {}, \
         after quiesce {}",
        finality(nodes.iter().map(|state| &state.recorder), proposing),
        hold(0.5),
        hold(0.99),
        Duration::from_nanos(report.hold.max()),
        report.foreign,
        report.after_quiesce
    );
    for (node, state) in (0..).zip(nodes) {
        let Some(ready) = state.ready else {
            println!("  node {node}: never ready");
            continue;
        };
        let mux_votes: BTreeSet<String> = report
            .votes
            .get(&node)
            .into_iter()
            .flatten()
            .map(|vote| hex::encode(&vote.bytes))
            .collect();
        let tap_only = state.tap_votes.difference(&mux_votes).count();
        let counts = report
            .counts
            .iter()
            .filter(|((origin, ..), _)| *origin == node)
            .fold((0, 0), |(forwarded, delivered), (_, counts)| {
                (forwarded + counts.forwarded, delivered + counts.delivered)
            });
        println!(
            "  node {node}: ready {:?} after spawn ({:?} in the child) at {:?}, cpu {:?}, \
             forwarded {} delivered {}, votes: mux {} tap {} ({tap_only} only on the tap, \
             reported, not judged)",
            ready.spawned_to_ready,
            ready.bind,
            state.ready_at.unwrap_or_default(),
            state.cpu,
            counts.0,
            counts.1,
            mux_votes.len(),
            state.tap_votes.len(),
        );
    }
}

#[cfg(test)]
mod tests {
    use hdrhistogram::Histogram;
    use monad_pq_api::{
        CommitPath, Entry, Lanes, Metablock,
        chain_sync::{BlockEntry, ChainHash},
        da::Scheme,
    };

    use super::*;
    use crate::{
        mux::{Counts, ToDown, VERSION},
        oracle::Final,
        scenario::Question,
        select::{Backend, Env, select},
    };

    const HOSTED: &str = "udp::tests::hosted";

    fn hosted_scenario() -> Scenario {
        Scenario::new(Question::Runtime, 4)
            .seed(0x0D9)
            .slots(20)
            .scheme(Scheme::D33LeanSig)
            .pin(Backend::Udp)
    }

    #[test]
    #[ignore = "the body of the hosted children of the tests below"]
    fn hosted() {
        crate::runner::run(hosted_scenario());
    }

    fn faulted(faults: &Faults) -> Verdict {
        let mut scenario = hosted_scenario();
        let selection = select(scenario.needs().expect("needs"), Env::default()).expect("udp");
        run_with(&mut scenario, &selection, HOSTED, faults)
    }

    fn of_node(verdict: &Verdict, node: u64) -> Vec<String> {
        let Final::Fail { causes } = &verdict.result else {
            panic!("not a failure: {}", verdict.result);
        };
        let prefix = format!("node {node} failed: ");
        let failed = causes
            .iter()
            .filter_map(|cause| cause.strip_prefix(&prefix));
        failed.map(str::to_owned).collect()
    }

    fn child(node: u64, faults: ChildFaults) -> Faults {
        Faults {
            children: BTreeMap::from([(node, faults)]),
            ..Faults::default()
        }
    }

    fn at_slot(slot: u64) -> Option<i64> {
        i64::try_from(Offset::deadline(slot).as_nanos()).ok()
    }

    #[test]
    fn a_hosted_child_panic_is_one_cause() {
        let verdict = faulted(&child(
            2,
            ChildFaults {
                panic_at_ns: at_slot(8),
                ..ChildFaults::default()
            },
        ));
        assert_eq!(
            of_node(&verdict, 2),
            [format!(
                "panicked on thread {HOSTED}: a test fault in node 2's router"
            )],
            "{verdict}"
        );
    }

    #[test]
    fn a_hosted_child_that_exits_0_early_fails() {
        let verdict = faulted(&child(
            1,
            ChildFaults {
                exit_at_ns: at_slot(8),
                ..ChildFaults::default()
            },
        ));
        assert_eq!(
            of_node(&verdict, 1),
            ["its process exited (exit status: 0) before the run stopped it"],
            "{verdict}"
        );
    }

    #[test]
    fn a_short_lead_is_a_host_failure() {
        let verdict = faulted(&Faults {
            lead: Some(Duration::ZERO),
            ..Faults::default()
        });
        for node in 0..4 {
            assert!(
                of_node(&verdict, node)
                    .iter()
                    .any(|cause| cause.contains("the genesis lead is too short")),
                "{verdict}"
            );
        }
    }

    fn up(exit: Exit) -> Node {
        Node {
            ready: Some(Ready {
                bound: "127.0.0.1:1".parse().expect("an address"),
                bind: Duration::ZERO,
                spawned_to_ready: Duration::ZERO,
                received: Instant::now(),
            }),
            exit: Some(exit),
            kernel_drops: Some(0),
            ..Node::default()
        }
    }

    fn failures(node: &Node) -> Vec<String> {
        let record = node.recorder.run_record();
        record.failures.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn an_ended_node_future_is_one_ended_early_cause() {
        let mut node = up(Exit::Stopped);
        node.exit = None;
        node.settle((Exit::Early("exit status: 0".to_owned()), vec![Event::Ended]));
        assert_eq!(
            failures(&node),
            ["its node future returned before the run stopped it"]
        );
    }

    #[test]
    fn child_events_fold_into_the_recorder_and_bad_ones_are_host_failures() {
        let entry = BlockEntry {
            slot: Slot(3),
            entries: Lanes::from_vec(vec![Entry::Excluded, Entry::Excluded]).expect("lanes"),
            proposals: Lanes::from_vec(vec![None, None]).expect("lanes"),
            chain_hash: ChainHash([7; 32]),
        };
        let metablock: Metablock = entry.entries.clone();
        let encoded = hex::encode(alloy_rlp::encode(&metablock));
        let block = format!(
            "{{\"event\":\"block\",\"block\":{{\"slot\":3,\"entries\":\"{encoded}\",\
             \"proposals\":[null,null],\"chain_hash\":\"{}\",\"path\":\"Coda\"}},\"at_ns\":5}}",
            hex::encode([7; 32])
        );
        let events: Vec<Event> = [
            block.as_str(),
            &format!(
                "{{\"event\":\"commit\",\"slot\":3,\"metablock\":\"{encoded}\",\"path\":\"Coda\",\
                 \"at_ns\":6}}"
            ),
            "{\"event\":\"anchor\",\"slot\":2}",
            "{\"event\":\"commit\",\"slot\":4,\"metablock\":\"zz\",\"path\":\"Coda\",\"at_ns\":7}",
        ]
        .into_iter()
        .map(|line| serde_json::from_str(line).expect("parsed"))
        .collect();
        let mut node = Node::default();
        node.fold(events);
        let at = |nanos| Offset::from_nanos(nanos);
        assert_eq!(node.recorder.blocks()[&Slot(3)], (entry, CommitPath::Coda));
        assert_eq!(node.recorder.block_time(Slot(3)), Some(at(5)));
        assert_eq!(
            node.recorder.commits()[&Slot(3)],
            (metablock, CommitPath::Coda, at(6))
        );
        assert_eq!(node.recorder.anchors(), [(0, Slot(2))]);
        let failures = failures(&node);
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(
            failures[0].starts_with("host: a child event the harness cannot record: "),
            "{failures:?}"
        );
    }

    #[test]
    fn mux_failures_judge_the_report_per_node() {
        let mut nodes = vec![
            up(Exit::Stopped),
            up(Exit::Stopped),
            up(Exit::Early("exit status: 0".to_owned())),
            up(Exit::Stopped),
        ];
        nodes[1].kernel_drops = Some(5);
        nodes[2].kernel_drops = None;
        nodes[3].kernel_drops = None;
        let report = MuxReport {
            counts: BTreeMap::from([
                (
                    (0, 0, VERSION),
                    Counts {
                        send_failed: 2,
                        ..Counts::default()
                    },
                ),
                (
                    (3, 0, VERSION),
                    Counts {
                        cadence_undecoded: 1,
                        cadence_fragments: 2,
                        ..Counts::default()
                    },
                ),
            ]),
            to_down: BTreeMap::from([
                (
                    1,
                    ToDown {
                        before_end: 3,
                        ..ToDown::default()
                    },
                ),
                (
                    2,
                    ToDown {
                        before_end: 4,
                        ..ToDown::default()
                    },
                ),
            ]),
            foreign: 0,
            after_quiesce: 0,
            recv_errors: 0,
            relay_errors: BTreeMap::from([(2, "boom".to_owned())]),
            kernel_drops: vec![Some(0), Some(7), None, Some(0)],
            max_per_wake: 0,
            hold: Histogram::new(3).expect("a histogram"),
            votes: BTreeMap::new(),
        };
        let unmeasured = mux_failures(&mut nodes, &report);
        assert_eq!(
            failures(&nodes[0]),
            ["host: the mux failed to send 2 of incarnation 0's datagrams"]
        );
        assert_eq!(
            failures(&nodes[1]),
            [
                "host: 3 datagrams reached the mux for it while it was not bound, before the \
                 run's end",
                "host: the kernel dropped 7 datagrams on the mux socket for it",
                "host: the kernel dropped 5 datagrams on its own socket",
            ]
        );
        assert_eq!(
            failures(&nodes[2]),
            ["host: the mux relay to it ended early: boom"]
        );
        assert!(failures(&nodes[3]).is_empty());
        assert_eq!(
            nodes[3].unseen_votes.as_deref(),
            Some(
                "the mux could not decode 3 of incarnation 0's Cadence datagrams (1 undecodable, \
                 2 fragments), so it may have missed votes"
            )
        );
        assert!(nodes[..3].iter().all(|node| node.unseen_votes.is_none()));
        assert_eq!(
            unmeasured,
            [
                "node 2: the kernel drop count of its mux socket could not be read",
                "node 3: the kernel drop count of its own socket could not be read",
            ]
        );
    }
}
