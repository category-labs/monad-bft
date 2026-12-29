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
    fmt,
    net::SocketAddr,
    ops::Range,
    thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use monad_pq_api::{NodeId, Slot};
use monad_pq_net::wire::frames_of;

use crate::{
    child::{self, ChildFaults, Event, Exit, Hosted, Ready, Spec},
    configgen::SLOT_INTERVAL,
    files::RunDir,
    host::{self, BindMargin, Phases, SendOp},
    mux::{Forger, Mux, MuxFaults, MuxReport, Reused, udp_drops},
    observe,
    offset::{Offset, WallClock},
    recorder::Recorder,
    rules::{arm_ops, release_gate, summed},
    run_record::{InjectCount, NodeFailure, ReleaseLag, RunRecords, late_unmeasured},
    runner::judge_and_check,
    scenario::{Change, Injection, Lifecycle, Needs, Persist, Scenario},
    select::Selection,
    settle::Attempted,
    tap::finality,
    telemetry::{self, CanaryReport},
};

pub(crate) const POLL: Duration = Duration::from_millis(20);
const READY_GRACE: Duration = Duration::from_secs(5);
const STOP_GRACE: Duration = Duration::from_secs(5);
const FLUSH_GRACE: Duration = Duration::from_millis(250);
const QUIESCE_GRACE: Duration = Duration::from_secs(2);
const SETTLE_GRACE: Duration = Duration::from_secs(1);

#[derive(Default)]
struct Faults {
    children: BTreeMap<u64, ChildFaults>,
    mux: MuxFaults,
    unsettled: bool,
    probe_stall: Option<Duration>,
}

#[derive(Default)]
struct Node {
    recorder: Recorder,
    child: Option<Hosted>,
    incarnation: u32,
    changes: host::ChangeCursor,
    gone: bool,
    boots: Vec<(u32, Offset)>,
    ready: Option<Ready>,
    ready_by: Option<Instant>,
    exit: Option<Exit>,
    panicked: bool,
    ended: bool,
    tap_votes: BTreeMap<String, Offset>,
    tap_vote_events: u64,
    quiesced: bool,
    ends: Vec<Offset>,
    double_votes: bool,
    unflushed: bool,
    double_voted: BTreeMap<usize, u64>,
    accepted: BTreeMap<usize, u64>,
    lossy: bool,
    unseen_votes: Option<String>,
    kernel_drops: Vec<(u32, Option<u64>)>,
    cpu: Option<Duration>,
    canary: Option<CanaryReport>,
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
                    self.recorder.anchor(self.incarnation, Slot(slot));
                    Ok(())
                }
                Event::Vote { payload, at_ns } => {
                    self.tap_vote_events += 1;
                    self.tap_votes.entry(payload).or_insert(offset(at_ns));
                    Ok(())
                }
                Event::Quiesced { votes, canary } => {
                    self.quiesced = true;
                    self.canary = canary;
                    if votes != self.tap_vote_events {
                        self.failed(NodeFailure::Host(format!(
                            "its tap streamed {votes} votes by the quiesce point, but the harness \
                             received {}",
                            self.tap_vote_events
                        )));
                    }
                    Ok(())
                }
                Event::DoubleVoted { op, count } => {
                    *self.double_voted.entry(op).or_default() += count;
                    Ok(())
                }
                Event::Accepted { op } => {
                    *self.accepted.entry(op).or_default() += 1;
                    Ok(())
                }
                Event::TornTail { file, dropped } => {
                    self.recorder.torn_file(self.incarnation, &file, dropped);
                    Ok(())
                }
                Event::Host { failure } => {
                    self.failed(NodeFailure::Host(failure));
                    Ok(())
                }
                Event::Panicked {
                    thread,
                    message,
                    harness,
                } => {
                    self.panicked = true;
                    let up = self.ready.is_some();
                    self.failed(NodeFailure::panicked(thread, message, harness, up));
                    Ok(())
                }
                Event::Ended => {
                    self.ended = true;
                    Ok(())
                }
                Event::Prepared { .. }
                | Event::Ready { .. }
                | Event::Flushed
                | Event::Stopping
                | Event::Refused { .. } => Ok(()),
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
        self.gone |= !matches!(exit, Exit::Stopped | Exit::Killed);
        let flushed = match exit {
            Exit::Stopped => true,
            Exit::Killed => self.quiesced,
            Exit::StoppedBadly(_) | Exit::Unresponsive | Exit::Early(_) => false,
        };
        self.lossy |= !flushed;
        self.exit = Some(exit);
    }

    fn down(&self) -> bool {
        self.gone || self.ready.is_none()
    }

    fn unready(&mut self, failure: String) {
        let child = self.child.take().expect("hosted");
        self.settle(child.kill());
        self.gone = true;
        if !self.panicked {
            self.failed(NodeFailure::Host(failure));
        }
    }

    fn unrun(&mut self) {
        let unrun = self.changes.unrun();
        if !self.gone {
            unrun.into_iter().for_each(|failure| self.failed(failure));
        }
    }

    fn unseen(&mut self, why: String) {
        self.unseen_votes.get_or_insert(why);
    }

    fn measure(&mut self) {
        let (Some(child), Some(ready)) = (&self.child, self.ready) else {
            return;
        };
        self.kernel_drops
            .push((self.incarnation, udp_drops(ready.bound)));
        if let Some(cpu) = observe::process_cpu(child.pid()) {
            self.cpu = Some(self.cpu.unwrap_or_default() + cpu);
        }
    }
}

struct Spawner<'a> {
    test: &'a str,
    needs: &'a Needs,
    dir: &'a RunDir,
    addresses: Vec<SocketAddr>,
    faults: BTreeMap<u64, ChildFaults>,
}

impl Spawner<'_> {
    fn spawn(&self, node: u64, state: &mut Node) -> bool {
        let mut spec = Spec::new(
            self.test,
            self.needs,
            node,
            state.incarnation,
            self.dir.path().to_path_buf(),
            self.addresses.clone(),
        );
        spec.faults = self.faults.get(&node).cloned().unwrap_or_default();
        state.ready = None;
        state.tap_vote_events = 0;
        state.quiesced = false;
        match Hosted::spawn(&spec) {
            Ok(child) => {
                state.child = Some(child);
                true
            }
            Err(error) => {
                state.gone = true;
                state.failed(NodeFailure::Host(format!(
                    "its hosted child did not spawn: {error}"
                )));
                false
            }
        }
    }

    fn prepare(state: &mut Node, by: Instant) {
        let Some(child) = &mut state.child else {
            return;
        };
        match child.prepared(by) {
            Ok(Some(_)) => {}
            Ok(None) => state.unready(format!(
                "its hosted child was not prepared {READY_GRACE:?} after it spawned"
            )),
            Err(error) => {
                state.unready(format!("its hosted child failed before prepared: {error}"))
            }
        }
    }

    fn genesis(state: &mut Node, clock: &WallClock, ready_by: Instant) {
        let Some(child) = &mut state.child else {
            return;
        };
        match child.genesis(clock) {
            Ok(()) => state.ready_by = Some(ready_by),
            Err(error) => state.unready(format!("its hosted child took no genesis: {error}")),
        }
    }
}

struct Supervisor<'a> {
    spawner: &'a Spawner<'a>,
    clock: WallClock,
    mux: &'a Mux,
}

impl Supervisor<'_> {
    fn ready(&self, node: u64, state: &mut Node, ready: Ready) {
        let at = self.clock.now() - ready.received.elapsed();
        self.mux.up(node, state.incarnation, ready.bound);
        state.recorder.booted(state.incarnation, at);
        state.boots.push((state.incarnation, at));
        state.ready = Some(ready);
    }

    fn await_ready(&self, node: u64, state: &mut Node, by: Instant) {
        let (Some(child), Some(ready_by)) = (&mut state.child, state.ready_by.take()) else {
            return;
        };
        let (child_of, since) = match state.incarnation {
            0 => ("its hosted child".to_owned(), "slot 0's proposals opened"),
            next => (
                format!("its hosted child for incarnation {next}"),
                "it spawned",
            ),
        };
        match child.ready(by.min(ready_by)) {
            Ok(Some(ready)) => self.ready(node, state, ready),
            Ok(None) if by < ready_by && Instant::now() < ready_by => {
                state.ready_by = Some(ready_by);
            }
            Ok(None) => state.unready(format!(
                "{child_of} was not ready {READY_GRACE:?} after {since}"
            )),
            Err(error) => state.unready(format!("{child_of} failed before ready: {error}")),
        }
    }

    fn poll(&self, node: u64, state: &mut Node) {
        self.await_ready(node, state, Instant::now());
        let Some(child) = state.child.as_mut().filter(|_| state.ready_by.is_none()) else {
            return;
        };
        let (events, exited) = (child.take(), child.exited().is_some());
        state.fold(events);
        if exited {
            self.mux.close(node);
            let child = state.child.take().expect("hosted");
            state.settle(child.stop(Instant::now() + STOP_GRACE));
        }
    }

    fn crash(&self, node: u64, state: &mut Node) {
        if state.double_votes
            && let Some(child) = &mut state.child
        {
            state.unflushed |= !child.flush(Instant::now() + FLUSH_GRACE);
        }
        self.mux.down(node);
        state.measure();
        if let Some(child) = state.child.take() {
            state.ends.push(self.clock.now());
            state.settle(child.kill());
        }
        state.recorder.crashed();
    }

    fn restart(&self, node: u64, state: &mut Node, persist: Persist) {
        assert!(state.child.is_none(), "node {node} restarted while up");
        let dir = self.spawner.dir.node(node);
        let next = state.incarnation + 1;
        host::restart(&dir, persist, next, &mut state.recorder);
        state.incarnation = next;
        if self.spawner.spawn(node, state) {
            Spawner::genesis(state, &self.clock, Instant::now() + READY_GRACE);
        }
    }

    fn due(&self, node: u64, state: &mut Node) {
        while state.ready_by.is_none()
            && let Some((offset, change)) = state.changes.due(self.clock.now())
        {
            if state.gone {
                continue;
            }
            if let Some(failure) = state.changes.ran(offset, &change, self.clock.now()) {
                state.failed(failure);
            }
            match change {
                Change::Crash => self.crash(node, state),
                Change::Restart(persist) => self.restart(node, state, persist),
            }
        }
    }
}

struct Scheduled {
    at: Instant,
    op: SendOp,
    from: Option<u64>,
    to: u64,
    datagrams: Vec<Bytes>,
}

#[derive(Default)]
struct Sent {
    injected: Vec<u64>,
    undelivered: Vec<(usize, usize)>,
    txs: Vec<Vec<bool>>,
    late: Duration,
    failures: Vec<String>,
}

fn schedule(scenario: &Scenario, needs: &Needs, clock: WallClock) -> Vec<Scheduled> {
    (0..)
        .zip(host::planned(scenario, needs))
        .map(|(msg_id, planned)| {
            let (at, op) = (planned.at, planned.op);
            Scheduled {
                at: clock.instant_of(at).unwrap_or_else(|| {
                    panic!("{} at {at:?} falls before the run starts", op.what())
                }),
                op,
                from: match op {
                    SendOp::Inject(..) => {
                        (planned.claimed < needs.nodes).then_some(planned.claimed)
                    }
                    SendOp::Txs(..) => None,
                },
                to: planned.to,
                datagrams: frames_of(NodeId::dummy(planned.claimed), msg_id, &planned.message)
                    .unwrap_or_else(|| panic!("{} is unframeable, unsupported on UDP", op.what())),
            }
        })
        .collect()
}

fn run_injector(forger: &Forger, scheduled: Vec<Scheduled>, needs: &Needs, end: Instant) -> Sent {
    let mut sent = Sent {
        injected: vec![0; needs.injects.len()],
        txs: needs
            .tx_plan()
            .iter()
            .map(|sends| vec![false; sends.len()])
            .collect(),
        ..Sent::default()
    };
    for send in scheduled.into_iter().take_while(|send| send.at < end) {
        thread::sleep(send.at.saturating_duration_since(Instant::now()));
        sent.late = sent.late.max(send.at.elapsed());
        let forged = forger.forge(send.from, send.to, &send.datagrams);
        let delivered = matches!(forged, Ok(true));
        match send.op {
            SendOp::Inject(op, index) => {
                sent.injected[op] += u64::from(delivered);
                if !delivered {
                    sent.undelivered.push((op, index));
                }
            }
            SendOp::Txs(op, index) => sent.txs[op][index] = delivered,
        }
        if let Err(error) = forged {
            sent.failures.push(format!(
                "the harness failed to send {} to node {}: {error}",
                send.op.what(),
                send.to
            ));
        }
    }
    sent
}

fn accepted(
    scenario: &Scenario,
    nodes: &[Node],
    undelivered: &[(usize, usize)],
) -> Vec<Option<u64>> {
    let all = scenario.injections();
    let alike = |a: &Injection, b: &Injection| {
        (a.to, a.claimed, a.message.kind()) == (b.to, b.claimed, b.message.kind())
            && a.message.payload() == b.message.payload()
    };
    let mut ambiguous = BTreeSet::new();
    for &(op, index) in undelivered {
        let missed = &all[op][index];
        for (other, injections) in all.iter().enumerate().filter(|(other, _)| *other != op) {
            if injections.iter().any(|injection| alike(missed, injection)) {
                ambiguous.extend([op, other]);
            }
        }
    }
    (0..)
        .zip(all)
        .map(|(op, injections)| {
            let lossy = injections
                .iter()
                .any(|injection| nodes[injection.to as usize].lossy);
            let accepted = nodes.iter().filter_map(|state| state.accepted.get(&op));
            (!lossy && !ambiguous.contains(&op)).then(|| accepted.sum())
        })
        .collect()
}

pub(crate) fn run(
    scenario: &mut Scenario,
    selection: &Selection,
    test: &str,
    attempt: u32,
) -> Attempted {
    run_with(scenario, selection, test, &Faults::default(), attempt)
}

fn run_with(
    scenario: &mut Scenario,
    selection: &Selection,
    test: &str,
    faults: &Faults,
    attempt: u32,
) -> Attempted {
    let (attempted, teardown) = run_counted(scenario, selection, test, faults, attempt);
    if let Attempted::Judged(_) = attempted {
        println!("{teardown}");
    }
    attempted
}

struct Teardown {
    phases: Phases,
    after_quiesce: u64,
}

impl fmt::Display for Teardown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}; datagrams after the quiesce: {}, observed, not delivered",
            self.phases, self.after_quiesce
        )
    }
}

fn run_counted(
    scenario: &mut Scenario,
    selection: &Selection,
    test: &str,
    faults: &Faults,
    attempt: u32,
) -> (Attempted, Teardown) {
    let needs = &selection.needs;
    let started = Instant::now();
    let mut phases = Phases::start();
    let dir = RunDir::new();
    let bound = Mux::bind(needs.nodes).unwrap_or_else(|error| panic!("the mux: {error}"));
    let spawner = Spawner {
        test,
        needs,
        dir: &dir,
        addresses: bound.addresses().to_vec(),
        faults: (faults.children.iter())
            .map(|(node, faults)| (*node, faults.of_attempt(attempt)))
            .collect(),
    };
    let mut nodes: Vec<Node> = (0..needs.nodes)
        .map(|node| {
            let life = Lifecycle::of(&needs.schedule, node);
            let mut state = Node {
                changes: host::ChangeCursor::new(life.changes, needs.run_end()),
                double_votes: needs.double_votes.iter().any(|op| op.node == node),
                ..Node::default()
            };
            if !life.unborn {
                spawner.spawn(node, &mut state);
            }
            state
        })
        .collect();
    phases.end("spawn");
    let prepare_by = Instant::now() + READY_GRACE;
    for state in &mut nodes {
        Spawner::prepare(state, prepare_by);
    }
    phases.end("prepared");
    let host::Genesis {
        proposing,
        proposals_open,
        clock,
        end,
    } = host::genesis(needs);
    let ready_by = clock
        .instant_of(proposals_open)
        .unwrap_or_else(Instant::now)
        + READY_GRACE;
    for state in &mut nodes {
        Spawner::genesis(state, &clock, ready_by);
    }
    phases.end_at("lead", Instant::now() + proposals_open.since(clock.now()));
    let mut armed = Vec::new();
    let spans = arm_ops(&mut armed, scenario.wire_ops());
    let delaying = needs.delaying();
    let mux = bound
        .start(
            end,
            move || clock.now(),
            armed.into(),
            delaying,
            needs.seed,
            release_gate(needs.delta()),
        )
        .unwrap_or_else(|error| panic!("the mux: {error}"));
    mux.fault(faults.mux);
    let board = mux.board();
    let forger = mux
        .forger()
        .unwrap_or_else(|error| panic!("the harness socket: {error}"));
    let supervisor = Supervisor {
        spawner: &spawner,
        clock,
        mux: &mux,
    };
    for node in 0..needs.nodes {
        mux.down(node);
    }
    while nodes.iter().any(|state| state.ready_by.is_some()) {
        let by = Instant::now() + POLL / 20;
        for (node, state) in (0..).zip(&mut nodes) {
            supervisor.await_ready(node, state, by);
        }
    }
    let boots = nodes.iter().map(|state| &state.boots[..]);
    let margin = BindMargin::of_boots(boots, proposals_open);
    if let BindMargin::Missed(by) = margin {
        for state in &mut nodes {
            if let Some(child) = state.child.take() {
                child.kill();
            }
        }
        let after_quiesce = mux.stop().after_quiesce;
        let teardown = Teardown {
            phases,
            after_quiesce,
        };
        return (Attempted::MarginMissed(by), teardown);
    }
    let probe = telemetry::probe_host(clock, needs.run_end(), faults.probe_stall);
    let selection = &margin.judged(selection);
    print!("{selection}");
    let scheduled = schedule(scenario, needs, clock);
    let injecting = !scheduled.is_empty();
    let sent = thread::scope(|scope| {
        let injector = thread::Builder::new()
            .name("pq-injector".to_owned())
            .spawn_scoped(scope, || run_injector(&forger, scheduled, needs, end))
            .unwrap_or_else(|error| panic!("the injector thread: {error}"));
        while Instant::now() < end {
            for (node, state) in (0..).zip(&mut nodes) {
                supervisor.poll(node, state);
                supervisor.due(node, state);
            }
            let next = nodes
                .iter()
                .filter(|state| state.ready_by.is_none())
                .filter_map(|state| state.changes.next_at())
                .filter_map(|at| clock.instant_of(at))
                .min();
            let wake = (Instant::now() + POLL).min(end).min(next.unwrap_or(end));
            thread::sleep(wake.saturating_duration_since(Instant::now()));
        }
        injector
            .join()
            .unwrap_or_else(|_| panic!("the injector thread panicked"))
    });
    let ready_pass = |nodes: &mut Vec<Node>| {
        for (node, state) in (0..).zip(nodes) {
            supervisor.await_ready(node, state, Instant::now() + READY_GRACE);
        }
    };
    ready_pass(&mut nodes);
    for (node, state) in (0..).zip(&mut nodes) {
        supervisor.due(node, state);
    }
    ready_pass(&mut nodes);
    for state in &mut nodes {
        state.unrun();
    }
    phases.end_at("run", end);
    phases.end("post-run");
    let ended = clock.now();
    for state in &mut nodes {
        if state.child.is_some() {
            state.ends.push(ended);
        }
    }
    if !faults.unsettled {
        settle(&mux, &mut nodes);
    }
    phases.end("settle");
    let unflushed = quiesce(&mux, &mut nodes);
    let report = mux.stop();
    let host_probe = probe.join().ok();
    phases.end("teardown");
    let mut unmeasured = mux_failures(&mut nodes, &report);
    unmeasured.extend(unflushed);
    unmeasured.extend(foreign(&mut nodes, &report));
    unmeasured.extend(late_unmeasured(sent.late));
    unmeasured.extend(sent.failures);
    let lag = match &report.releases {
        None => None,
        Some(Ok(releases)) => Some(ReleaseLag::of(releases, report.unreleased)),
        Some(Err(ended)) => {
            unmeasured.push(format!(
                "the mux's release thread {ended}, so release lateness is unmeasured"
            ));
            None
        }
    };
    if let Some(lag) = lag {
        unmeasured.extend(lag.unmeasured(needs.delta()));
    }
    unmeasured.extend(possibly_missed(scenario, &spans, &report.possibly_missed));
    reused_addresses(&mut nodes, &report.reused, &needs.restart_hazards);
    tap_only(&mut nodes, &report);
    let records = RunRecords {
        nodes: (0..)
            .zip(&mut nodes)
            .map(|(node, state)| {
                report.record_votes(node, &mut state.recorder);
                let mut record = state.recorder.run_record();
                record.unseen_votes = state.unseen_votes.clone();
                let incarnations = report.counts.range((node, 0)..=(node, u32::MAX));
                record.copies = incarnations.map(|(_, counts)| counts.copies).sum();
                record
            })
            .collect(),
        wire_counts: summed(spans, std::slice::from_ref(&report.wire)),
        injected: sent
            .injected
            .iter()
            .zip(accepted(scenario, &nodes, &sent.undelivered))
            .map(|(&delivered, accepted)| InjectCount {
                delivered,
                accepted,
            })
            .collect(),
        fragments: Vec::new(),
        txs_delivered: sent.txs,
        double_votes: (0..)
            .zip(&needs.double_votes)
            .map(|(op, double_vote)| {
                let voted = nodes.iter().filter_map(|state| state.double_voted.get(&op));
                let voted = voted.sum();
                (voted > 0 || !nodes[double_vote.node as usize].unflushed).then_some(voted)
            })
            .collect(),
        unmeasured,
        canary: nodes.iter().map(|state| state.canary).collect(),
        host_probe,
    };
    let verdict = judge_and_check(scenario, selection, &records);
    print_host(&nodes, &report, proposing, started.elapsed());
    if let Some(lag) = lag {
        lag.print("mux");
        println!(
            "  delayed datagrams released after their origin went down: {}",
            report.released_after_origin_down
        );
    }
    host::print_fires(
        scenario,
        &board,
        "booted: the mux bound the child's ready address",
        false,
    );
    if injecting {
        println!("  injections and txs ran late by at most {:?}", sent.late);
    }
    let teardown = Teardown {
        phases,
        after_quiesce: report.after_quiesce,
    };
    (verdict.into(), teardown)
}

fn unacknowledged(
    nodes: &mut [Node],
    by: Instant,
    ask: fn(&mut Hosted) -> bool,
    acked: fn(&mut Hosted, Instant) -> bool,
) -> Vec<u64> {
    let asked: Vec<bool> = (nodes.iter_mut())
        .map(|state| state.child.as_mut().is_some_and(ask))
        .collect();
    let mut silent = Vec::new();
    for ((node, state), asked) in (0..).zip(nodes.iter_mut()).zip(asked) {
        if let Some(child) = &mut state.child
            && !(asked && acked(child, by))
            && child.exited().is_none()
        {
            silent.push(node);
        }
    }
    silent
}

fn settle(mux: &Mux, nodes: &mut [Node]) {
    let by = Instant::now() + SETTLE_GRACE;
    let _silent = unacknowledged(nodes, by, Hosted::request_flush, Hosted::flushed);
    let mut live = Vec::new();
    for (node, state) in (0..).zip(nodes.iter_mut()) {
        let Some(child) = &mut state.child else {
            continue;
        };
        let (events, exited) = (child.take(), child.exited().is_some());
        state.fold(events);
        if !exited {
            live.push(node);
        }
    }
    loop {
        let waiting = live.iter().any(|&node| {
            let seen = mux.seen_votes(node).iter().map(vote_hex).collect();
            awaiting(&nodes[node as usize], &seen)
        });
        let left = by.saturating_duration_since(Instant::now());
        if !waiting || left.is_zero() {
            return;
        }
        thread::sleep(POLL.min(left));
    }
}

fn awaiting(state: &Node, seen: &BTreeSet<String>) -> bool {
    let since = state.ends.iter().rev().nth(1);
    (state.tap_votes.iter())
        .filter(|(_, at)| since.is_none_or(|since| *at >= since))
        .any(|(vote, at)| judged_at(state, *at) && !seen.contains(vote))
}

fn quiesce(mux: &Mux, nodes: &mut [Node]) -> Vec<String> {
    mux.quiesce();
    let by = Instant::now() + QUIESCE_GRACE;
    let silent = unacknowledged(nodes, by, Hosted::quiesce, Hosted::quiesced);
    let mut unflushed = Vec::new();
    for node in silent {
        nodes[node as usize].unflushed = true;
        unflushed.push(format!(
            "node {node}: its hosted child did not acknowledge the quiesce within \
             {QUIESCE_GRACE:?}, so its last tap events and counts are unflushed"
        ));
    }
    for state in nodes.iter_mut() {
        state.measure();
    }
    for child in nodes.iter_mut().filter_map(|state| state.child.as_mut()) {
        child.signal_kill();
    }
    for state in nodes.iter_mut() {
        if let Some(child) = state.child.take() {
            state.settle(child.kill());
        }
    }
    unflushed
}

fn possibly_missed(scenario: &Scenario, spans: &[Range<usize>], missed: &[u64]) -> Vec<String> {
    let ops = scenario.wire_ops().iter().zip(spans);
    ops.filter_map(|(op, span)| {
        let count: u64 = missed[span.clone()].iter().sum();
        (count > 0).then(|| {
            format!(
                "{} names a kind whose messages also arrive as fragments, which the mux sees only \
                 by family: {count} fragments it would have matched on sender, recipient and \
                 window may have been missed",
                op.scope.rule
            )
        })
    })
    .collect()
}

fn mux_failures(nodes: &mut [Node], report: &MuxReport) -> Vec<String> {
    let mut unmeasured = Vec::new();
    for (&(node, incarnation), counts) in &report.counts {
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
        for (incarnation, drops) in state.kernel_drops.clone() {
            match drops {
                Some(0) => {}
                Some(drops) => state.failed(NodeFailure::Host(format!(
                    "the kernel dropped {drops} datagrams on incarnation {incarnation}'s own socket"
                ))),
                None => unmeasured.push(format!(
                    "node {node}: the kernel drop count of incarnation {incarnation}'s own socket \
                     could not be read"
                )),
            }
        }
    }
    unmeasured
}

fn foreign(nodes: &mut [Node], report: &MuxReport) -> Option<String> {
    for (&node, &count) in &report.foreign_by_node {
        nodes[node as usize].unseen(format!(
            "{count} datagrams from its addresses reached the mux while it was not bound and \
             expired unobserved, so it may have missed votes"
        ));
    }
    let unattributed = report.foreign - report.foreign_by_node.values().sum::<u64>();
    (unattributed > 0).then(|| {
        format!(
            "{unattributed} datagrams from addresses no node ever bound reached the mux and were \
             dropped unobserved"
        )
    })
}

fn reused_addresses(nodes: &mut [Node], reused: &[Reused], hazards: &BTreeSet<u64>) {
    for &Reused {
        node,
        incarnation,
        owner: (owner, owned),
    } in reused
    {
        let lost_between = nodes[node as usize]
            .recorder
            .lost_persist_at()
            .iter()
            .any(|at| (owned + 1..=incarnation).contains(at));
        if owner == node && !lost_between && !hazards.contains(&node) {
            continue;
        }
        nodes[node as usize].unseen(format!(
            "its incarnation {incarnation} bound the address node {owner}'s incarnation {owned} \
             had, so the mux may have counted that incarnation's late votes as its own"
        ));
        if owner != node {
            nodes[owner as usize].unseen(format!(
                "node {node}'s incarnation {incarnation} bound the address its incarnation {owned} \
                 had, so the mux may have counted its late votes as node {node}'s"
            ));
        }
    }
}

fn vote_hex(bytes: &Bytes) -> String {
    hex::encode(bytes)
}

fn mux_votes(report: &MuxReport, node: u64) -> BTreeSet<String> {
    let votes = report.votes.get(&node).into_iter().flatten();
    votes.map(|vote| vote_hex(&vote.bytes)).collect()
}

fn judged_at(state: &Node, at: Offset) -> bool {
    let by = at + SLOT_INTERVAL.as_duration();
    let before_last = state.ends.last().is_none_or(|last| at < *last);
    before_last && !state.ends.iter().any(|end| (at..by).contains(end))
}

fn unseen_votes<'a>(
    state: &'a Node,
    seen: &'a BTreeSet<String>,
) -> impl Iterator<Item = &'a String> + 'a {
    (state.tap_votes.iter())
        .filter(move |(vote, at)| judged_at(state, **at) && !seen.contains(*vote))
        .map(|(vote, _)| vote)
}

fn tap_only(nodes: &mut [Node], report: &MuxReport) {
    for (node, state) in (0..).zip(nodes) {
        let mux_votes = mux_votes(report, node);
        let unseen = unseen_votes(state, &mux_votes).count();
        if unseen > 0 {
            state.unseen(format!(
                "{unseen} votes its tap recorded a slot or more before the run's end or its crash \
                 never reached the mux, so the mux may have missed votes"
            ));
        }
    }
}

fn print_host(nodes: &[Node], report: &MuxReport, proposing: Duration, wall: Duration) {
    let hold = |quantile: f64| Duration::from_nanos(report.hold.value_at_quantile(quantile));
    println!(
        "  udp host: wall {wall:?}, {}; mux release lag p50 {:?} p99 {:?} max {:?}, held until \
         up {} (max {:?}), foreign {}, receive errors {}, max per wake {}",
        finality(nodes.iter().map(|state| &state.recorder), proposing),
        hold(0.5),
        hold(0.99),
        Duration::from_nanos(report.hold.max()),
        report.held.len(),
        Duration::from_nanos(report.held.max()),
        report.foreign,
        report.recv_errors,
        report.max_per_wake
    );
    if !report.reused.is_empty() {
        println!("  reused child addresses: {:?}", report.reused);
    }
    for (node, state) in (0..).zip(nodes) {
        let Some(ready) = state.ready else {
            println!("  node {node}: never ready");
            continue;
        };
        let mux_votes = mux_votes(report, node);
        let tap_only = state
            .tap_votes
            .keys()
            .filter(|vote| !mux_votes.contains(*vote))
            .count();
        let counts = report
            .counts
            .iter()
            .filter(|((origin, ..), _)| *origin == node)
            .fold((0, 0), |(forwarded, delivered), (_, counts)| {
                (forwarded + counts.forwarded, delivered + counts.delivered)
            });
        let boots: Vec<String> = state
            .boots
            .iter()
            .map(|(incarnation, booted)| {
                let delay = host::first_block_delay(&state.recorder, *booted);
                format!(
                    "incarnation {incarnation} ready at {booted:?}, first new block {delay:?} \
                     after"
                )
            })
            .collect();
        println!(
            "  node {node}: {}; changes ran late by {:?}; last prepared {:?} and ready {:?} after \
             spawn (bound {:?} after genesis in the child), cpu {:?} (incarnations measured at \
             a crash or at the end), forwarded {} delivered {}, votes: mux {} tap {} ({tap_only} \
             only on the tap)",
            boots.join("; "),
            state.changes.late(),
            ready.spawned_to_prepared,
            ready.spawned_to_ready,
            ready.bind,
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
    use monad_pq_net::wire::WireMessage;

    use super::*;
    use crate::{
        admission::{Admission, AdmissionDir},
        host::Unreleased,
        mux::{Counts, SentVote, ToDown},
        oracle::{Final, Verdict},
        scenario::{Loses, Question},
        select::{Backend, Env, select},
        settle::{Distortion, Runs, Settled, Tried, rep_seed, retried},
        telemetry::PROBE_LIMIT,
    };

    const HOSTED: &str = "udp::tests::hosted";
    const HOSTED_BYZANTINE: &str = "udp::tests::hosted_byzantine";
    const HOSTED_RESTARTS: &str = "udp::tests::hosted_restarts";
    const HOSTED_REPEATED: &str = "udp::tests::hosted_repeated";
    const SLOW_READY_MS: u64 = 1500;
    const LATE_BIND_MS: u64 = 600;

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
        crate::runner::run(hosted_scenario);
    }

    fn repeated_scenario() -> Scenario {
        hosted_scenario().repeat(2)
    }

    #[test]
    #[ignore = "the body of the hosted children of the repeat test below"]
    fn hosted_repeated() {
        crate::runner::run(repeated_scenario);
    }

    #[test]
    fn a_repeated_run_hosts_every_rep_on_its_own_seed() {
        let dir = tempfile::tempdir().expect("dir");
        let admission = Admission::new(AdmissionDir::owned(dir.path().join("leases")), 8);
        let selection =
            select(repeated_scenario().needs().expect("needs"), Env::default()).expect("udp");
        let runs = Runs {
            make: &repeated_scenario,
            reps: 2,
            base: &selection,
            test: HOSTED_REPEATED,
            admission: &admission,
            distortion: &Distortion::new(),
        };
        let mut tries = Vec::new();
        let settled = runs.settle(&mut |scenario, selection, tried| {
            tries.push((tried.rep, tried.rerun, selection.needs.seed));
            run_with(
                scenario,
                selection,
                HOSTED_REPEATED,
                &Faults::default(),
                tried.attempt,
            )
        });
        assert!(settled.passed(), "{settled}");
        assert_eq!(tries, [(0, false, 0x0D9), (1, false, rep_seed(0x0D9, 1))]);
    }

    fn byzantine_scenario() -> Scenario {
        hosted_scenario().behavior(2, |inner, _, _| inner)
    }

    #[test]
    #[ignore = "the body of the hosted children of the byzantine test below"]
    fn hosted_byzantine() {
        crate::runner::run(byzantine_scenario);
    }

    fn restarts_scenario() -> Scenario {
        hosted_scenario()
            .slots(31)
            .crash(Slot(3), 2, Loses::Memory)
            .restart(Slot(5), 2, Persist::Kept)
            .crash(Slot(8), 3, Loses::Memory)
            .restart(Slot(10), 3, Persist::Kept)
            .check(|run, _| {
                let booted = run.booted(2, 1).expect("node 2's incarnation 1 booted");
                let spawned = Offset::deadline(5);
                assert!(
                    booted >= spawned + Duration::from_millis(SLOW_READY_MS),
                    "{booted:?}"
                );
            })
    }

    #[test]
    #[ignore = "the body of the hosted children of the restarts test below"]
    fn hosted_restarts() {
        crate::runner::run(restarts_scenario);
    }

    fn faulted(faults: &Faults) -> Verdict {
        faulted_run(hosted_scenario(), HOSTED, faults)
    }

    fn faulted_run(mut scenario: Scenario, test: &str, faults: &Faults) -> Verdict {
        let selection = select(scenario.needs().expect("needs"), Env::default()).expect("udp");
        retried(|attempt| run_with(&mut scenario, &selection, test, faults, attempt))
    }

    fn of_node(verdict: &Verdict, node: u64) -> Vec<String> {
        let Final::Fail { causes, .. } = &verdict.result else {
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

    fn ms(millis: i64) -> Offset {
        Offset::from_millis(millis)
    }

    fn at_slot(slot: u64) -> Option<i64> {
        i64::try_from(Offset::deadline(slot).as_nanos()).ok()
    }

    #[test]
    fn every_child_whose_node_runtime_stalls_a_third_of_delta_every_slot_is_a_node_local_stall() {
        let stalled = ChildFaults {
            stall_every_slot_ms: Some(50),
            ..ChildFaults::default()
        };
        let verdict = faulted(&Faults {
            children: (0..4).map(|node| (node, stalled.clone())).collect(),
            ..Faults::default()
        });
        let telemetry = verdict.telemetry.as_ref().expect("runtime telemetry");
        assert_eq!(telemetry.canary.len(), 4, "{telemetry}");
        let shown = telemetry.to_string();
        for node in 0..4 {
            assert!(
                shown.contains(&format!(
                    "; node-local stall (node {node}), never distorting"
                )),
                "{shown}"
            );
        }
        let probe = telemetry.host_probe.expect("the host probe reported");
        assert!(!probe.over(PROBE_LIMIT), "{telemetry}");
        assert!(!verdict.distorted(), "{verdict}");
    }

    #[test]
    fn a_stalled_host_probe_beside_the_mux_makes_the_run_distorted() {
        let verdict = faulted(&Faults {
            probe_stall: Some(Duration::from_millis(50)),
            ..Faults::default()
        });
        let telemetry = verdict.telemetry.as_ref().expect("runtime telemetry");
        assert!(verdict.distorted(), "{verdict}");
        assert!(
            (telemetry.distorted.as_deref())
                .is_some_and(|distorted| distorted.starts_with("the host probe's p99 sleep ")),
            "{telemetry}"
        );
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
    fn a_byzantine_child_that_panics_before_ready_fails_the_run() {
        let verdict = faulted_run(
            byzantine_scenario(),
            HOSTED_BYZANTINE,
            &child(
                2,
                ChildFaults {
                    boot_panic: true,
                    ..ChildFaults::default()
                },
            ),
        );
        assert_eq!(
            of_node(&verdict, 2),
            [format!(
                "host: panicked before it was up (node boot or harness), on thread \
                 {HOSTED_BYZANTINE}: a test fault in node 2's boot"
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
    fn a_slow_restart_does_not_delay_another_nodes_changes() {
        let verdict = faulted_run(
            restarts_scenario(),
            HOSTED_RESTARTS,
            &child(
                2,
                ChildFaults {
                    restart_ready_delay_ms: Some(SLOW_READY_MS),
                    ..ChildFaults::default()
                },
            ),
        );
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
    }

    #[test]
    fn a_change_held_past_the_run_end_is_a_host_failure_unless_gone() {
        let held = || {
            host::ChangeCursor::new(
                vec![(ms(900), Change::Crash), (ms(1_200), Change::Crash)],
                ms(1_000),
            )
        };
        let mut node = Node {
            changes: held(),
            ..Node::default()
        };
        node.unrun();
        assert_eq!(
            failures(&node),
            ["host: its Crash scheduled at 900ms never ran before the run ended"]
        );
        let mut gone = Node {
            changes: held(),
            gone: true,
            ..Node::default()
        };
        gone.unrun();
        assert!(failures(&gone).is_empty());
    }

    fn settled_with(faults: &Faults) -> (Settled, Vec<Tried>) {
        let dir = tempfile::tempdir().expect("dir");
        let admission = Admission::new(AdmissionDir::owned(dir.path().join("leases")), 8);
        let selection =
            select(hosted_scenario().needs().expect("needs"), Env::default()).expect("udp");
        let runs = Runs {
            make: &hosted_scenario,
            reps: 1,
            base: &selection,
            test: HOSTED,
            admission: &admission,
            distortion: &Distortion::new(),
        };
        let mut tries = Vec::new();
        let settled = runs.settle(&mut |scenario, selection, tried| {
            tries.push(tried);
            run_with(scenario, selection, HOSTED, faults, tried.attempt)
        });
        (settled, tries)
    }

    fn late_bind(attempt: Option<u32>) -> Faults {
        child(
            2,
            ChildFaults {
                boot_delay_ms: Some(LATE_BIND_MS),
                attempt,
                ..ChildFaults::default()
            },
        )
    }

    #[test]
    fn a_bind_past_the_margin_in_attempt_1_restarts_the_run_and_passes() {
        let (settled, tries) = settled_with(&late_bind(Some(1)));
        assert!(settled.passed(), "{settled}");
        assert!(!settled.reps[0].restarts.is_empty(), "{settled}");
        assert!(
            settled
                .to_string()
                .starts_with("pass [restarted: genesis bind margin missed by "),
            "{settled}"
        );
        assert_eq!(tries[0].attempt, 1);
    }

    #[test]
    fn a_bind_past_the_margin_on_every_attempt_solo_included_is_a_host_failure() {
        let (settled, tries) = settled_with(&late_bind(None));
        assert!(!settled.passed(), "{settled}");
        let Final::Fail { causes, .. } = &settled.reps[0].result else {
            panic!("not a failure: {settled}");
        };
        assert!(
            causes[0] == "host: the solo rerun missed the genesis bind margin on every attempt",
            "{causes:?}"
        );
        assert_eq!(tries.len(), 6);
    }

    #[test]
    fn a_judged_run_records_its_bind_margin_as_a_precondition() {
        let verdict = faulted(&Faults::default());
        assert!(
            verdict
                .selection
                .preconditions
                .iter()
                .any(
                    |precondition| precondition.starts_with("genesis bind margin ")
                        && !precondition.contains("unmeasured")
                ),
            "{verdict}"
        );
    }

    fn up(exit: Exit) -> Node {
        Node {
            gone: !matches!(exit, Exit::Stopped | Exit::Killed),
            ready: Some(Ready {
                bound: "127.0.0.1:1".parse().expect("an address"),
                bind: Duration::ZERO,
                spawned_to_prepared: None,
                spawned_to_ready: Duration::ZERO,
                received: Instant::now(),
            }),
            exit: Some(exit),
            kernel_drops: vec![(0, Some(0))],
            ..Node::default()
        }
    }

    fn torn_down() -> Node {
        Node {
            quiesced: true,
            ..up(Exit::Killed)
        }
    }

    fn failures(node: &Node) -> Vec<String> {
        let record = node.recorder.run_record();
        record.failures.iter().map(ToString::to_string).collect()
    }

    fn vote(at_ns: i64) -> Event {
        Event::Vote {
            payload: format!("{at_ns:02x}"),
            at_ns,
        }
    }

    #[test]
    fn a_harness_kill_after_the_quiesce_ack_is_neither_a_failure_nor_lossy() {
        let mut quiesced = up(Exit::Killed);
        quiesced.settle((
            Exit::Killed,
            vec![
                vote(1),
                vote(2),
                Event::Quiesced {
                    votes: 2,
                    canary: None,
                },
                vote(3),
            ],
        ));
        assert!(failures(&quiesced).is_empty(), "{:?}", failures(&quiesced));
        assert!(!quiesced.lossy && !quiesced.gone);
        let mut unacked = up(Exit::Killed);
        unacked.settle((Exit::Killed, vec![vote(1)]));
        assert!(failures(&unacked).is_empty());
        assert!(unacked.lossy && !unacked.gone);
    }

    #[test]
    fn a_quiesce_ack_whose_vote_count_the_harness_did_not_receive_is_a_host_failure() {
        let mut node = up(Exit::Killed);
        node.settle((
            Exit::Killed,
            vec![
                vote(1),
                Event::Quiesced {
                    votes: 2,
                    canary: None,
                },
            ],
        ));
        assert_eq!(
            failures(&node),
            ["host: its tap streamed 2 votes by the quiesce point, but the harness received 1"]
        );
    }

    fn millis(delay: Duration) -> Option<u64> {
        Some(u64::try_from(delay.as_millis()).expect("a delay"))
    }

    fn judged(faults: &Faults) -> (Verdict, Teardown) {
        let mut scenario = hosted_scenario();
        let selection = select(scenario.needs().expect("needs"), Env::default()).expect("udp");
        for attempt in 1..=host::GENESIS_RESTARTS + 1 {
            if let (Attempted::Judged(verdict), teardown) =
                run_counted(&mut scenario, &selection, HOSTED, faults, attempt)
            {
                return (verdict, teardown);
            }
        }
        panic!("every attempt missed the genesis bind margin")
    }

    fn quiesced_late(delay: Duration) -> (Verdict, Teardown) {
        judged(&child(
            2,
            ChildFaults {
                quiesce_delay_ms: millis(delay),
                ..ChildFaults::default()
            },
        ))
    }

    const OBSERVE_DELAY: Duration = Duration::from_millis(300);
    const UNSETTLED_OBSERVE_DELAY: Duration = Duration::from_millis(600);

    fn late_to_the_mux(node: u64, delay: Duration, unsettled: bool) -> Faults {
        Faults {
            mux: MuxFaults {
                observe_delay: Some((node, delay)),
            },
            unsettled,
            ..Faults::default()
        }
    }

    fn unseen_by_the_mux(verdict: &Verdict, node: u64) -> bool {
        matches!(verdict.result, Final::Inconclusive { .. })
            && verdict.unmeasured.iter().any(|why| {
                why.starts_with(&format!("no-equivocation unjudged for node {node}: "))
                    && why.contains("never reached the mux")
            })
    }

    #[test]
    fn without_the_settle_barrier_votes_late_to_the_mux_are_unseen() {
        let (verdict, _) = judged(&late_to_the_mux(2, UNSETTLED_OBSERVE_DELAY, true));
        assert!(unseen_by_the_mux(&verdict, 2), "{verdict}");
    }

    #[test]
    fn the_settle_barrier_waits_for_votes_late_to_the_mux() {
        let (verdict, teardown) = judged(&late_to_the_mux(2, OBSERVE_DELAY, false));
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        let settle = teardown.phases.of("settle").expect("a settle phase");
        assert!(
            (OBSERVE_DELAY / 4..SETTLE_GRACE).contains(&settle),
            "{teardown}"
        );
    }

    #[test]
    fn the_settle_barrier_flushes_a_late_tap_stream_before_it_waits() {
        let stall = Duration::from_millis(200);
        let needs = hosted_scenario().needs().expect("needs");
        let from = needs.run_end() - stall;
        let mut faults = late_to_the_mux(2, OBSERVE_DELAY, false);
        faults.children.insert(
            2,
            ChildFaults {
                tap_stall_at_ns: Some(i64::try_from(from.as_nanos()).expect("an offset")),
                tap_stall_ms: millis(stall),
                ..ChildFaults::default()
            },
        );
        let (verdict, teardown) = judged(&faults);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert!(verdict.unmeasured.is_empty(), "{verdict}");
        let settle = teardown.phases.of("settle").expect("a settle phase");
        assert!(settle < SETTLE_GRACE, "{teardown}");
    }

    #[test]
    fn a_vote_the_mux_never_sees_is_unseen_after_the_whole_settle_grace() {
        let (verdict, teardown) = judged(&late_to_the_mux(1, SETTLE_GRACE * 3, false));
        assert!(unseen_by_the_mux(&verdict, 1), "{verdict}");
        let settle = teardown.phases.of("settle").expect("a settle phase");
        assert!(settle >= SETTLE_GRACE, "{teardown}");
    }

    #[test]
    fn the_settle_barrier_awaits_only_judged_votes_since_the_previous_end() {
        let mut node = up(Exit::Killed);
        node.incarnation = 1;
        node.boots = vec![(0, ms(0)), (1, ms(300))];
        node.ends = vec![ms(250), ms(1_000)];
        node.tap_votes.insert("aa".to_owned(), ms(100));
        node.tap_votes.insert("bb".to_owned(), ms(950));
        let none = BTreeSet::new();
        assert!(!awaiting(&node, &none));
        node.tap_votes.insert("cc".to_owned(), ms(280));
        assert!(awaiting(&node, &none));
        assert!(!awaiting(&node, &BTreeSet::from(["cc".to_owned()])));
        node.ends.insert(1, ms(500));
        assert!(!awaiting(&node, &none));
    }

    #[test]
    fn datagrams_after_the_quiesce_are_counted_apart_never_as_loss() {
        let (verdict, teardown) = quiesced_late(Duration::from_millis(300));
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert!(verdict.unmeasured.is_empty(), "{verdict}");
        assert!(teardown.after_quiesce > 0, "{teardown}");
        let took = teardown.phases.of("teardown").expect("a teardown phase");
        assert!(
            (Duration::from_millis(300)..QUIESCE_GRACE).contains(&took),
            "{teardown}"
        );
    }

    #[test]
    fn a_child_that_never_acknowledges_the_quiesce_is_killed_and_inconclusive() {
        let (verdict, teardown) = quiesced_late(QUIESCE_GRACE + Duration::from_secs(1));
        assert!(
            matches!(verdict.result, Final::Inconclusive { .. }),
            "{verdict}"
        );
        assert_eq!(
            verdict.unmeasured,
            [format!(
                "node 2: its hosted child did not acknowledge the quiesce within \
                 {QUIESCE_GRACE:?}, so its last tap events and counts are unflushed"
            )],
            "{verdict}"
        );
        let took = teardown.phases.of("teardown").expect("a teardown phase");
        assert!(took < QUIESCE_GRACE + Duration::from_secs(1), "{teardown}");
    }

    #[test]
    fn an_ended_node_future_is_one_ended_early_cause() {
        let mut node = torn_down();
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
    fn a_reused_address_is_inconclusive_across_a_lost_persist_a_hazard_or_another_node() {
        let mut nodes: Vec<Node> = (0..4).map(|_| torn_down()).collect();
        nodes[0].recorder.persist_lost(2);
        nodes[1].recorder.persist_lost(1);
        let reused = |node, incarnation, owner| Reused {
            node,
            incarnation,
            owner,
        };
        let all = [
            reused(0, 2, (0, 0)),
            reused(1, 3, (1, 1)),
            reused(2, 1, (3, 0)),
        ];
        reused_addresses(&mut nodes, &all, &BTreeSet::new());
        assert_eq!(
            nodes[0].unseen_votes.as_deref(),
            Some(
                "its incarnation 2 bound the address node 0's incarnation 0 had, so the mux may \
                 have counted that incarnation's late votes as its own"
            )
        );
        assert!(nodes[1].unseen_votes.is_none());
        assert!(nodes[2].unseen_votes.is_some());
        reused_addresses(&mut nodes, &all, &BTreeSet::from([1]));
        assert!(nodes[1].unseen_votes.is_some());
        assert_eq!(
            nodes[3].unseen_votes.as_deref(),
            Some(
                "node 2's incarnation 1 bound the address its incarnation 0 had, so the mux may \
                 have counted its late votes as node 2's"
            )
        );
    }

    #[test]
    fn foreign_datagrams_mark_their_later_owner_or_leave_the_run_unmeasured() {
        let mut nodes: Vec<Node> = (0..2).map(|_| torn_down()).collect();
        let mut report = report();
        report.foreign = 5;
        report.foreign_by_node = BTreeMap::from([(1, 3)]);
        assert_eq!(
            foreign(&mut nodes, &report).as_deref(),
            Some(
                "2 datagrams from addresses no node ever bound reached the mux and were dropped unobserved"
            )
        );
        assert!(nodes[0].unseen_votes.is_none());
        assert_eq!(
            nodes[1].unseen_votes.as_deref(),
            Some(
                "3 datagrams from its addresses reached the mux while it was not bound and \
                 expired unobserved, so it may have missed votes"
            )
        );
        report.foreign = 3;
        assert_eq!(foreign(&mut nodes, &report), None);
    }

    #[test]
    fn a_vote_only_the_tap_saw_a_slot_before_its_end_leaves_equivocation_unjudged() {
        let mut nodes: Vec<Node> = (0..2).map(|_| torn_down()).collect();
        let seen = Bytes::from_static(&[0xcc]);
        nodes[0].tap_votes.insert(hex::encode(&seen), ms(1));
        nodes[0].tap_votes.insert("aa".to_owned(), ms(5));
        nodes[1].tap_votes.insert(hex::encode(&seen), ms(1));
        nodes[1].tap_votes.insert("bb".to_owned(), ms(150));
        nodes[1].tap_votes.insert("cc".to_owned(), ms(250));
        nodes[0].ends = vec![ms(400)];
        nodes[1].ends = vec![ms(200)];
        let mut report = report();
        for node in 0..2 {
            report.votes.insert(
                node,
                vec![SentVote {
                    key: (Slot(1), "vote", 0),
                    incarnation: 0,
                    bytes: seen.clone(),
                    at: ms(1),
                }],
            );
        }
        tap_only(&mut nodes, &report);
        assert_eq!(
            nodes[0].unseen_votes.as_deref(),
            Some(
                "1 votes its tap recorded a slot or more before the run's end or its crash never \
                 reached the mux, so the mux may have missed votes"
            )
        );
        assert!(nodes[1].unseen_votes.is_none());
    }

    #[test]
    fn an_undelivered_injection_leaves_every_op_sharing_its_message_unaccepted() {
        let injection = |to, payload: &'static [u8]| Injection {
            at: ms(1),
            to,
            claimed: 7,
            message: WireMessage::Tx(Bytes::from_static(payload)),
        };
        let scenario = hosted_scenario()
            .inject([injection(1, b"a")])
            .inject([injection(1, b"a")])
            .inject([injection(2, b"a")])
            .inject([injection(1, b"b")]);
        let mut nodes: Vec<Node> = (0..4).map(|_| torn_down()).collect();
        nodes[1].accepted.insert(1, 1);
        assert_eq!(
            accepted(&scenario, &nodes, &[]),
            [Some(0), Some(1), Some(0), Some(0)]
        );
        assert_eq!(
            accepted(&scenario, &nodes, &[(0, 0)]),
            [None, None, Some(0), Some(0)]
        );
    }

    fn report() -> MuxReport {
        MuxReport {
            counts: BTreeMap::new(),
            to_down: BTreeMap::new(),
            foreign: 0,
            foreign_by_node: BTreeMap::new(),
            held: Histogram::new(3).expect("a histogram"),
            after_quiesce: 0,
            recv_errors: 0,
            relay_errors: BTreeMap::new(),
            kernel_drops: Vec::new(),
            max_per_wake: 0,
            hold: Histogram::new(3).expect("a histogram"),
            votes: BTreeMap::new(),
            reused: Vec::new(),
            wire: Vec::new(),
            possibly_missed: Vec::new(),
            releases: None,
            unreleased: Unreleased::default(),
            released_after_origin_down: 0,
        }
    }

    #[test]
    fn mux_failures_judge_the_report_per_node() {
        let mut nodes = vec![
            torn_down(),
            torn_down(),
            up(Exit::Early("exit status: 0".to_owned())),
            torn_down(),
        ];
        nodes[1].kernel_drops = vec![(0, Some(5))];
        nodes[2].kernel_drops = vec![(0, None)];
        nodes[3].kernel_drops = vec![(1, None)];
        let report = MuxReport {
            counts: BTreeMap::from([
                (
                    (0, 0),
                    Counts {
                        send_failed: 2,
                        ..Counts::default()
                    },
                ),
                (
                    (3, 0),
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
            relay_errors: BTreeMap::from([(2, "boom".to_owned())]),
            kernel_drops: vec![Some(0), Some(7), None, Some(0)],
            ..report()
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
                "host: the kernel dropped 5 datagrams on incarnation 0's own socket",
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
                "node 3: the kernel drop count of incarnation 1's own socket could not be read",
            ]
        );
    }
}
