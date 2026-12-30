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

mod hub;

use std::{
    collections::BTreeMap,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use monad_pq_api::Timestamp;
use monad_pq_net::transport::{Link, REASSEMBLY_TIMEOUT};
use monad_pq_node::harness::{HarnessTransport, WriterCrash, run_node_with};
use tokio::{
    sync::oneshot,
    task::{self, LocalSet},
};
use tracing::Instrument;

use self::hub::{Carried, Due, Hub, Incarnation, Injections, PortFault, Tick};
use crate::{
    behavior::{self, Behavior},
    configgen::{ConfigGen, SLOT_INTERVAL, synthetic_address},
    files::RunDir,
    fragment_attack::Poisoned,
    host::{self, BindMargin, Phases, SendOp},
    lock,
    mover::Counters,
    observe::{self, Panicked, RunLog, harness_code, harness_future},
    offset::{Offset, WallClock},
    oracle::judge,
    recorder::Recorder,
    rules::{Armed, Count, Trigger, arm_ops, release_gate, summed},
    run_record::{
        FragmentCount, HubCounts, InjectCount, InjectCounters, NodeFailure, ReleaseLag, RunRecords,
        delivered_flags, late_unmeasured, never_ran,
    },
    runner::report_and_check,
    scenario::{Change, Lifecycle, Needs, Scenario},
    select::Selection,
    settle::Attempted,
    tap::{Observer, Record, finality},
    telemetry::{self, Canary, CanaryReport, Window},
};

pub(crate) const INBOUND_QUEUE: usize = 4096;
const STOP_GRACE: Duration = Duration::from_secs(5);

#[derive(Clone, Default)]
struct Faults {
    attempt: Option<u32>,
    boot_panic: Option<u64>,
    boot_delay: Option<(u64, Duration)>,
    reboot_delay: Option<(u64, Duration)>,
    router_panic: Option<(u64, Offset)>,
    port_stop: Option<(u64, Offset)>,
    port_panic: Option<(u64, Offset)>,
    pend_at_end: Option<u64>,
    block_at_end: Option<(u64, Duration)>,
    stop_grace: Option<Duration>,
    unmeasured: Option<&'static str>,
    forget_blocks: Option<u64>,
    stall_every_node: Option<Duration>,
    probe_stall: Option<Duration>,
}

impl Faults {
    fn of_attempt(&self, attempt: u32) -> Self {
        match self.attempt {
            Some(scoped) if scoped != attempt => Self::default(),
            _ => self.clone(),
        }
    }

    fn at<T>(fault: Option<(u64, T)>, node: u64) -> Option<T> {
        fault
            .filter(|(faulted, _)| *faulted == node)
            .map(|(_, at)| at)
    }

    fn port(&self, node: u64, clock: &WallClock) -> PortFault {
        let stop = Self::at(self.port_stop, node);
        let panic = Self::at(self.port_panic, node);
        PortFault {
            at: stop.or(panic).map(|at| {
                clock
                    .instant_of(at)
                    .expect("a port fault after the run starts")
            }),
            panics: panic.is_some(),
        }
    }
}

#[derive(Default)]
struct NodeEnd {
    failures: Vec<NodeFailure>,
    boots: Vec<(u32, Offset)>,
    frames: Counters,
    cpu: Duration,
    carried: Option<(Carried, u32)>,
    changes: host::ChangeCursor,
    writer_joined: Option<Arc<AtomicBool>>,
    cancelled: bool,
    canary: Option<CanaryReport>,
}

impl NodeEnd {
    fn ran(&mut self, at: Offset, change: &Change, now: Offset) {
        self.failures.extend(self.changes.ran(at, change, now));
    }

    fn unrun(&mut self) {
        self.failures.extend(self.changes.unrun());
    }
}

enum Joined {
    Ended(NodeEnd),
    Panicked,
    Stuck,
}

struct NodeRun {
    node: u64,
    generator: ConfigGen,
    dir: PathBuf,
    life: Lifecycle,
    hub: Arc<Hub>,
    log: Arc<RunLog>,
    recorder: Arc<Mutex<Recorder>>,
    clock: WallClock,
    end: Instant,
    end_at: Offset,
    panic_at: Option<Offset>,
    boot_panics: bool,
    boot_delay: Option<Duration>,
    reboot_delay: Option<Duration>,
    pends_at_end: bool,
    blocks_at_end: Option<Duration>,
    stop_grace: Duration,
    port_fault: PortFault,
    behavior: Option<Behavior>,
    injections: Arc<Mutex<Injections>>,
    rules: Arc<[Armed<()>]>,
    seed: u64,
    gate: Duration,
    window: Window,
    stall_every_slot: Option<Duration>,
}

struct Up {
    node: Pin<Box<dyn Future<Output = ()>>>,
    writer_crash: WriterCrash,
    port: task::JoinHandle<Carried>,
    booted: Offset,
}

struct Unattached {
    hub: Arc<Hub>,
    node: u64,
}

impl Drop for Unattached {
    fn drop(&mut self) {
        self.hub.close(self.node);
    }
}

pub(crate) fn run(scenario: &mut Scenario, selection: &Selection, attempt: u32) -> Attempted {
    run_with(scenario, selection, &Faults::default(), attempt)
}

fn run_with(
    scenario: &mut Scenario,
    selection: &Selection,
    faults: &Faults,
    attempt: u32,
) -> Attempted {
    assert!(
        observe::install(),
        "the in-process backend needs the harness's tracing layer as the global subscriber"
    );
    observe::install_panic_hook();
    let faults = faults.of_attempt(attempt);
    let needs = &selection.needs;
    print!("{selection}");
    let started = Instant::now();
    let mut phases = Phases::start();
    let mut dir = RunDir::new();
    let stop_grace = faults.stop_grace.unwrap_or(STOP_GRACE);
    let (prepared, preparing) = mpsc::channel();
    let (starts, threads): (Vec<_>, Vec<_>) = (0..needs.nodes)
        .map(|node| {
            let (start, started) = mpsc::channel();
            let prepared = prepared.clone();
            let thread = thread::Builder::new()
                .name(format!("node-{node}"))
                .spawn(move || node_thread(node, prepared, &started))
                .unwrap_or_else(|error| panic!("node {node}'s thread: {error}"));
            (start, thread)
        })
        .unzip();
    phases.end("spawn");
    drop(prepared);
    let configs = scenario
        .config_gen(needs)
        .synthetic_addresses()
        .persist_under(dir.path());
    for node in 0..needs.nodes {
        assert_eq!(
            configs.node(node).node.cadence.slot_interval,
            SLOT_INTERVAL,
            "run offsets assume the preset's slot interval"
        );
    }
    let run = Arc::new(RunLog::register(needs.nodes));
    let addresses: Vec<_> = (0..needs.nodes).map(synthetic_address).collect();
    let mut armed = Vec::new();
    let spans = arm_ops(&mut armed, scenario.wire_ops());
    let rules: Arc<[Armed<()>]> = armed.into();
    let recorders: Vec<Arc<Mutex<Recorder>>> = (0..needs.nodes).map(|_| Arc::default()).collect();
    let lowerings: Vec<_> = (0..needs.nodes)
        .map(|node| behavior::of_node(&scenario.behaviors, needs, node))
        .collect();
    for _ in 0..needs.nodes {
        if preparing.recv().is_err() {
            break;
        }
    }
    phases.end("prepared");
    let host::Genesis {
        proposing,
        proposals_open,
        clock,
        end,
    } = host::genesis(needs);
    phases.end_at("lead", Instant::now() + proposals_open.since(clock.now()));
    let generator = configs.genesis_deadline(clock.genesis_deadline());
    let hub = Hub::new(&addresses, INBOUND_QUEUE, end, clock);
    let probe = telemetry::probe_host(clock, needs.run_end(), faults.probe_stall);
    let release = needs.delaying().then(|| {
        let hub = Arc::clone(&hub);
        thread::Builder::new()
            .name("hub-release".to_owned())
            .spawn(move || hub.release())
            .expect("the hub's release thread")
    });
    let instant = |at: Offset| {
        clock
            .instant_of(at)
            .unwrap_or_else(|| panic!("an injection at {at:?} falls before the run starts"))
    };
    let injected: Vec<InjectCounters> = scenario
        .injections()
        .iter()
        .map(|_| InjectCounters::default())
        .collect();
    let txs: Vec<Vec<InjectCounters>> = needs
        .tx_plan()
        .iter()
        .map(|sends| sends.iter().map(|_| InjectCounters::default()).collect())
        .collect();
    let mut due: Vec<Vec<Due>> = (0..needs.nodes).map(|_| Vec::new()).collect();
    for planned in host::planned(scenario, needs) {
        let counters = match planned.op {
            SendOp::Inject(op, _) => &injected[op],
            SendOp::Txs(op, index) => &txs[op][index],
        };
        due[usize::try_from(planned.to).expect("a node index")].push(Due {
            at: instant(planned.at),
            claimed: planned.claimed,
            message: planned.message,
            counters: counters.clone(),
        });
    }
    let mut ticks: Vec<Vec<Tick>> = (0..needs.nodes).map(|_| Vec::new()).collect();
    for (op, inject) in needs.fragment_injects.iter().enumerate() {
        for at in inject.ticks() {
            ticks[usize::try_from(inject.claimed).expect("a node index")].push(Tick {
                at: instant(at),
                op,
                attack: inject.kind,
                ahead: inject.ahead,
                victims: inject.to.iter().copied().collect(),
            });
        }
    }
    let injecting = due.iter().any(|due| !due.is_empty());
    let injections: Vec<Arc<Mutex<Injections>>> = due
        .into_iter()
        .zip(ticks)
        .map(|(due, mut ticks)| {
            ticks.sort_by_key(|tick| tick.at);
            Arc::new(Mutex::new(Injections::new(due.into(), ticks.into())))
        })
        .collect();
    let lives: Vec<Lifecycle> = (0..needs.nodes)
        .map(|node| Lifecycle::of(&needs.schedule, node))
        .collect();
    for (node, life) in (0..).zip(&lives) {
        if life.unborn {
            hub.down(node);
        }
    }
    for ((((node, recorder), life), injections), start) in (0..)
        .zip(&recorders)
        .zip(lives)
        .zip(&injections)
        .zip(starts)
    {
        let run = NodeRun {
            node,
            generator: generator.clone(),
            dir: dir.node(node),
            life,
            hub: Arc::clone(&hub),
            log: Arc::clone(&run),
            recorder: Arc::clone(recorder),
            clock,
            end,
            end_at: needs.run_end(),
            panic_at: Faults::at(faults.router_panic, node),
            boot_panics: faults.boot_panic == Some(node),
            boot_delay: Faults::at(faults.boot_delay, node),
            reboot_delay: Faults::at(faults.reboot_delay, node),
            pends_at_end: faults.pend_at_end == Some(node),
            blocks_at_end: Faults::at(faults.block_at_end, node),
            stop_grace,
            port_fault: faults.port(node, &clock),
            behavior: lowerings[node as usize].0.clone(),
            injections: Arc::clone(injections),
            rules: Arc::clone(&rules),
            seed: needs.seed,
            gate: release_gate(needs.delta()),
            window: Window::closed(),
            stall_every_slot: faults.stall_every_node,
        };
        let _ = start.send(run);
    }
    let mut joined = join_by(threads, end + stop_grace);
    if joined.iter().any(|joined| {
        matches!(
            joined,
            Joined::Stuck
                | Joined::Ended(NodeEnd {
                    cancelled: true,
                    ..
                })
        )
    }) {
        dir.keep();
    }
    let carried: Vec<Option<(Carried, u32)>> = joined
        .iter_mut()
        .map(|joined| match joined {
            Joined::Ended(end) => end.carried.take(),
            Joined::Panicked | Joined::Stuck => None,
        })
        .collect();
    let releases = release.map(|thread| thread.join());
    let host_probe = probe.join().ok();
    phases.end_at("run", end);
    phases.end("teardown");
    let boots = joined.iter().filter_map(|joined| match joined {
        Joined::Ended(end) => Some(&end.boots[..]),
        Joined::Panicked | Joined::Stuck => None,
    });
    let margin = BindMargin::of_boots(boots, proposals_open);
    println!("  precondition: {}", margin.precondition(needs.nodes));
    let selection = &margin.judged(selection);
    let harness_broke = joined
        .iter()
        .any(|joined| matches!(joined, Joined::Panicked | Joined::Stuck));
    let mut per_node: Vec<Vec<Count>> = carried
        .iter()
        .map(|carried| match carried {
            Some((carried, _)) => carried.wire.counts().to_vec(),
            None => vec![Count::default(); rules.len()],
        })
        .collect();
    per_node.push(hub.released(rules.len()));
    let wire_counts = summed(spans, &per_node);
    let unreleased = hub.unreleased();
    let expiry = hub.timestamp_at(end) + REASSEMBLY_TIMEOUT;
    let (fragments, drops) = fragment_counts(needs, carried, expiry, &run);
    let mut panics = run.take_panics();
    let broke = harness_broke || panics.iter().any(|panicked| panicked.harness);
    let mut settled = Vec::new();
    let mut nodes = Vec::new();
    for ((node, recorder), joined) in (0..).zip(&recorders).zip(joined) {
        let mut recorder = std::mem::take(&mut *lock(recorder));
        drain_blocks(&run, node, &mut recorder);
        let (node_panics, rest) = panics
            .into_iter()
            .partition(|panicked| panicked.node == node);
        panics = rest;
        let stuck = matches!(joined, Joined::Stuck);
        let (end, down) = settle(&mut recorder, joined, node_panics);
        if stuck {
            recorder.failed(NodeFailure::Host(format!(
                "its node thread did not stop within {stop_grace:?} of the run's end; its files \
                 are kept in {}",
                dir.node(node).display()
            )));
        }
        let counts = hub.counts(node);
        hub_failures(&mut recorder, counts, down);
        let mut record = recorder.run_record();
        record.hub = Some(counts);
        record.copies = counts.copies;
        nodes.push(record);
        settled.push((recorder, end));
    }
    let late = injections
        .iter()
        .map(|injections| lock(injections).late())
        .max()
        .unwrap_or_default();
    let mut unmeasured: Vec<String> = late_unmeasured(late).into_iter().collect();
    unmeasured.extend(faults.unmeasured.map(str::to_owned));
    if let Some(node) = faults.forget_blocks {
        nodes[node as usize].blocks.clear();
    }
    let lag = match &releases {
        Some(Ok(releases)) => {
            let lag = ReleaseLag::of(releases, unreleased);
            unmeasured.extend(lag.unmeasured(needs.delta()));
            Some(lag)
        }
        Some(Err(_)) => {
            unmeasured.push(
                "the hub's release thread panicked, so release lateness is unmeasured".to_owned(),
            );
            None
        }
        None => None,
    };
    let records = RunRecords {
        nodes,
        wire_counts,
        injected: injected
            .iter()
            .map(|counters| InjectCount {
                delivered: counters.delivered.load(Ordering::Relaxed),
                accepted: Some(counters.accepted.load(Ordering::Relaxed)),
            })
            .collect(),
        fragments,
        txs_delivered: delivered_flags(&txs),
        double_votes: behavior::double_votes(&lowerings, needs.double_votes.len()),
        unmeasured,
        canary: (settled.iter())
            .map(|(_, end)| end.as_ref().and_then(|end| end.canary))
            .collect(),
        host_probe,
    };
    let mut verdict = judge(&records, selection);
    if let BindMargin::Missed(by) = margin
        && !broke
        && !verdict.failed_beyond_the_floor()
    {
        return Attempted::MarginMissed(by);
    }
    report_and_check(scenario, &mut verdict, &records);
    print_host(&settled, proposing, started.elapsed());
    if let Some(lag) = lag {
        lag.print("hub");
    }
    host::print_fires(
        scenario,
        &hub.board(),
        "booted: the node thread's run_node_with returned",
        true,
    );
    if injecting {
        println!("  injections and txs ran late by at most {late:?}");
    }
    for (node, drops) in drops {
        print_drops(node, drops);
    }
    println!("{phases}");
    verdict.into()
}

fn fragment_counts(
    needs: &Needs,
    mut carried: Vec<Option<(Carried, u32)>>,
    expiry: Timestamp,
    run: &RunLog,
) -> (Vec<FragmentCount>, BTreeMap<u64, (u64, u64)>) {
    let mut drops: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    let index = |node: u64| usize::try_from(node).expect("a node index");
    let fragments = needs
        .fragment_injects
        .iter()
        .enumerate()
        .map(|(op, inject)| {
            let (ticks, claimed_incarnation) = carried[index(inject.claimed)]
                .as_ref()
                .map(|(carried, incarnation)| (carried.attacker.ticks_of(op), *incarnation))
                .unwrap_or_default();
            let mut count = FragmentCount::new(ticks, claimed_incarnation);
            for victim in inject.to.iter().copied() {
                let Some((carried, incarnation)) = &mut carried[index(victim)] else {
                    count.add_victim(victim, &Poisoned::default(), (0, 0));
                    continue;
                };
                let Carried {
                    mover,
                    victim: poisoned,
                    ..
                } = carried;
                mover.expire(expiry);
                let poisoned = poisoned.tally(mover, *incarnation, op);
                count.add_victim(victim, &poisoned, (0, 0));
                let (_, activated) = drops
                    .entry(victim)
                    .or_insert((run.fragment_drops(victim), 0));
                *activated += poisoned.activated;
            }
            count
        })
        .collect();
    (fragments, drops)
}

fn print_drops(node: u64, (drops, activated): (u64, u64)) {
    println!(
        "  node {node}: its transport logged {drops} messages dropped on a contradicting or \
         differing fragment; forged fragments activated {activated}; an activation can be \
         silent (an id buried with an expired or evicted forged partial) and a logged drop can \
         be another kill, so neither bounds the other; reported, not judged"
    );
}

fn join_by(threads: Vec<JoinHandle<NodeEnd>>, deadline: Instant) -> Vec<Joined> {
    while Instant::now() < deadline && threads.iter().any(|thread| !thread.is_finished()) {
        thread::sleep(Duration::from_millis(10));
    }
    threads
        .into_iter()
        .map(|thread| match thread.is_finished() {
            true => thread.join().map_or(Joined::Panicked, Joined::Ended),
            false => Joined::Stuck,
        })
        .collect()
}

fn drain_blocks(run: &RunLog, node: u64, recorder: &mut Recorder) {
    for block in run.take_blocks(node) {
        recorder.block(block.entry, block.path, block.at);
    }
    for failure in host::pairing_failures(run, node) {
        recorder.failed(NodeFailure::Host(failure));
    }
}

fn settle(
    recorder: &mut Recorder,
    joined: Joined,
    panics: Vec<Panicked>,
) -> (Option<NodeEnd>, bool) {
    let panicked = !panics.is_empty();
    let up = recorder.up();
    for panicked in panics {
        recorder.failed(panicked.failure(up));
    }
    match joined {
        Joined::Ended(end) => {
            if !panicked {
                for failure in &end.failures {
                    recorder.failed(failure.clone());
                }
            }
            let down = panicked || !end.failures.is_empty();
            (Some(end), down)
        }
        Joined::Panicked => {
            if !panicked {
                recorder.failed(NodeFailure::Host("its node thread panicked".to_owned()));
            }
            (None, true)
        }
        Joined::Stuck => (None, true),
    }
}

fn hub_failures(recorder: &mut Recorder, counts: HubCounts, down: bool) {
    if counts.queue_full > 0 && !down {
        let copies = match counts.copies {
            0 => String::new(),
            copies => format!(" (a wire rule duplicated {copies} datagrams it took)"),
        };
        recorder.failed(NodeFailure::Host(format!(
            "its inbound hub queue was full for {} datagrams, a loss the scenario did not ask \
             for{copies}",
            counts.queue_full
        )));
    }
    if counts.unaddressed > 0 {
        recorder.failed(NodeFailure::Host(format!(
            "it sent {} datagrams to addresses the hub does not know",
            counts.unaddressed
        )));
    }
    if counts.to_down_before_end > 0 && !down {
        recorder.failed(NodeFailure::Host(format!(
            "{} datagrams reached it while its hub port was down before the run's end",
            counts.to_down_before_end
        )));
    }
}

fn node_thread(node: u64, prepared: mpsc::Sender<()>, start: &mpsc::Receiver<NodeRun>) -> NodeEnd {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|error| panic!("node {node}'s runtime: {error}"));
    let _ = prepared.send(());
    drop(prepared);
    let Ok(run) = start.recv() else {
        return NodeEnd::default();
    };
    let _run = run.log.span().entered();
    run.log.claim_thread();
    let cancel_after = run.stop_grace / 2;
    let cancel_at = run.end + cancel_after;
    let files = run.dir.clone();
    let hub = Arc::clone(&run.hub);
    let canary = Arc::new(Canary::new(run.clock, run.end_at, run.window.clone()));
    let local = LocalSet::new();
    telemetry::watch(&local, &canary, run.stall_every_slot);
    let mut end = NodeEnd::default();
    let finished = runtime
        .block_on(local.run_until(async {
            tokio::time::timeout_at(cancel_at.into(), live(run, &mut end)).await
        }))
        .is_ok();
    hub.reached_end();
    runtime.shutdown_timeout(cancel_after / 2);
    let writer_leaked = end
        .writer_joined
        .take()
        .is_some_and(|joined| !joined.load(Ordering::Acquire));
    end.cancelled = !finished;
    end.canary = Some(canary.report());
    if end.cancelled {
        let writer = match writer_leaked {
            true => "; its ledger writer had not stopped",
            false => "",
        };
        end.failures.push(NodeFailure::Host(format!(
            "its node thread was still running {cancel_after:?} after the run's end and was \
             cancelled{writer}; its files are kept in {}",
            files.display()
        )));
    }
    end.cpu = observe::thread_cpu().unwrap_or_default();
    end
}

impl NodeRun {
    fn instant(&self, at: Offset) -> Instant {
        self.clock.instant_of(at).unwrap_or_else(Instant::now)
    }

    async fn due_change(&self, changes: &mut host::ChangeCursor) -> Option<(Offset, Change)> {
        loop {
            let now = self.clock.now();
            if now >= self.end_at {
                return None;
            }
            if let Some(due) = changes.due(now) {
                return Some(due);
            }
            let wake = changes
                .next_at()
                .map_or(self.end, |at| self.instant(at).min(self.end));
            tokio::time::sleep_until(wake.into()).await;
        }
    }

    fn recorder(&self) -> MutexGuard<'_, Recorder> {
        lock(&self.recorder)
    }

    fn torn_tails(&self, incarnation: u32) {
        for (file, dropped) in host::torn_tails(&self.log, self.node) {
            self.recorder().torn_file(incarnation, &file, dropped);
        }
    }

    async fn incarnate(&self, incarnation: u32, mut carried: Carried) -> Result<Up, NodeFailure> {
        let node = self.node;
        let _unattached = Unattached {
            hub: Arc::clone(&self.hub),
            node,
        };
        let config = || self.generator.node_incarnation(node, incarnation);
        let epoch = match config().node.epoch_manager() {
            Ok(manager) => manager.genesis(),
            Err(error) => return Err(NodeFailure::Host(format!("boot failed: {error:?}"))),
        };
        let observer = Observer {
            node,
            incarnation,
            run: Arc::clone(&self.log),
            recorder: Arc::clone(&self.recorder) as Arc<dyn Record>,
            clock: self.clock,
            epoch,
            panic_at: self.panic_at,
        };
        let (links, mut linked) = oneshot::channel();
        let boot_panics = self.boot_panics;
        let transport = HarnessTransport::Link(Box::new(move |epoch| {
            harness_code(|| {
                assert!(!boot_panics, "a test fault in node {node}'s boot");
                let (handle, link) = Link::pair();
                assert!(
                    links.send((link, epoch)).is_ok(),
                    "the node thread holds the other end"
                );
                handle
            })
        }));
        let options = host::options(config(), self.behavior.clone(), observer, transport);
        let reboot_delay = self.reboot_delay.filter(|_| incarnation > 0);
        if let Some(delay) = self.boot_delay.or(reboot_delay) {
            tokio::time::sleep(delay).await;
        }
        let harnessed = run_node_with(config(), options)
            .await
            .map_err(|error| NodeFailure::Host(format!("boot failed: {error}")))?;
        let (link, epoch) = linked
            .try_recv()
            .expect("the node takes its transport at boot");
        carried.mover.boot(&config(), incarnation, epoch);
        if incarnation > 0 {
            self.hub.up(node);
        }
        let life = Incarnation {
            number: incarnation,
            clock: self.clock,
            fault: self.port_fault,
        };
        let injections = Arc::clone(&self.injections);
        let port = self.hub.attach(node, carried, link, life, injections);
        let booted = self.clock.now();
        let span = tracing::info_span!("node", id = node);
        Ok(Up {
            node: Box::pin(harnessed.node),
            writer_crash: harnessed.writer_crash,
            port: tokio::spawn(harness_future(port.run()).instrument(span)),
            booted,
        })
    }
}

async fn live(mut run: NodeRun, end: &mut NodeEnd) {
    let node = run.node;
    end.changes = host::ChangeCursor::new(std::mem::take(&mut run.life.changes), run.end_at);
    let mut carried = Carried::new(
        node,
        Arc::clone(&run.rules),
        run.hub.board(),
        run.seed,
        run.gate,
    );
    let mut incarnation = 0;
    let mut down = run.life.unborn;
    let mut down_since = down.then(Instant::now);
    loop {
        if down {
            let Some(restart) = end.changes.next_at().map(|at| run.instant(at)) else {
                end.unrun();
                break;
            };
            let (at, persist) = match run.due_change(&mut end.changes).await {
                Some((at, Change::Restart(persist))) => (at, persist),
                popped => {
                    let never_ran = popped.map(|(at, change)| never_ran(&change, at));
                    end.failures.extend(never_ran);
                    end.unrun();
                    break;
                }
            };
            end.ran(at, &Change::Restart(persist.clone()), run.clock.now());
            let missed = {
                let mut injections = lock(&run.injections);
                injections.skip_before(restart);
                injections.ticks_before(restart)
            };
            down_ticks(&mut carried, node, missed, down_since.take());
            run.hub.skip_poisons_before(node, restart);
            host::restart(&run.dir, persist, incarnation + 1, &mut run.recorder());
            incarnation += 1;
        }
        let up = match run.incarnate(incarnation, carried).await {
            Ok(up) => up,
            Err(failure) => {
                end.failures.push(failure);
                return;
            }
        };
        run.hub
            .fire(Trigger::Booted { node, incarnation }, up.booted);
        end.boots.push((incarnation, up.booted));
        run.window.open_after(up.booted);
        run.recorder().booted(incarnation, up.booted);
        run.torn_tails(incarnation);
        let Up {
            node: mut future,
            writer_crash,
            port,
            ..
        } = up;
        let stop = end.changes.next_at().map(|at| run.instant(at));
        let (ended_early, crash) = tokio::select! {
            () = &mut future => (true, None),
            due = run.due_change(&mut end.changes) => (false, due),
        };
        if let Some((at, change)) = &crash {
            assert_eq!(*change, Change::Crash, "node {node} restarted while up");
            end.ran(*at, change, run.clock.now());
            run.hub.down(node);
            run.window.close();
            writer_crash.crash();
            down_since = stop;
        }
        drop(future);
        let port = port.await;
        let joined = Arc::new(AtomicBool::new(false));
        end.writer_joined = Some(Arc::clone(&joined));
        let writer = tokio::task::spawn_blocking(move || {
            let writer = writer_crash.join();
            joined.store(true, Ordering::Release);
            writer
        })
        .await;
        end.writer_joined = None;
        if !matches!(writer, Ok(Ok(()))) {
            end.failures
                .push(NodeFailure::Host("its ledger writer panicked".to_owned()));
        }
        carried = match port {
            Ok(carried) => carried,
            Err(error) => {
                end.failures
                    .push(NodeFailure::Host(format!("its hub port failed: {error}")));
                return;
            }
        };
        let counters = carried.mover.counters(node, incarnation);
        end.frames.frames_sent += counters.frames_sent;
        end.frames.frames_received += counters.frames_received;
        end.frames.fragmented_reassembled += counters.fragmented_reassembled;
        if ended_early {
            end.failures.push(NodeFailure::EndedEarly);
            break;
        }
        if crash.is_none() {
            end.unrun();
            break;
        }
        carried.mover.down(node);
        run.recorder().crashed();
        down = true;
    }
    let missed = lock(&run.injections).ticks_before(run.end);
    down_ticks(&mut carried, node, missed, down_since);
    end.carried = Some((carried, incarnation));
    if let Some(blocked) = run.blocks_at_end {
        thread::sleep(blocked);
    }
    if run.pends_at_end {
        std::future::pending::<()>().await;
    }
}

fn down_ticks(carried: &mut Carried, node: u64, missed: Vec<Tick>, since: Option<Instant>) {
    let Some(since) = since else {
        return;
    };
    for tick in missed.into_iter().filter(|tick| tick.at >= since) {
        carried
            .attacker
            .tick(tick.op, tick.ahead, None, node, 0, true);
    }
}

fn print_host(settled: &[(Recorder, Option<NodeEnd>)], proposing: Duration, wall: Duration) {
    let recorders = settled.iter().map(|(recorder, _)| recorder);
    println!(
        "  in-process host: wall {wall:?}, {}",
        finality(recorders, proposing)
    );
    for (node, (recorder, end)) in settled.iter().enumerate() {
        let Some(end) = end else {
            println!("  node {node}: its thread did not end normally");
            continue;
        };
        let boots: Vec<String> = end
            .boots
            .iter()
            .map(|(incarnation, booted)| {
                let delay = host::first_block_delay(recorder, *booted);
                format!(
                    "incarnation {incarnation} booted at {booted:?}, first new block {delay:?} \
                     after boot"
                )
            })
            .collect();
        println!(
            "  node {node}: {}; changes ran late by {:?}; cpu {:?}, frames sent {} received {}",
            boots.join("; "),
            end.changes.late(),
            end.cpu,
            end.frames.frames_sent,
            end.frames.frames_received
        );
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::{
        Entry, Lanes, Slot,
        chain_sync::{BlockEntry, ChainHash},
        da::Scheme,
    };

    use super::*;
    use crate::{
        admission::{Admission, AdmissionDir},
        cross::{self, Compared},
        oracle::{Final, Safety, Verdict},
        rules::{Hold, Match},
        runner,
        scenario::{Loses, Outcome, Persist, Question, Stores, WireAction},
        select::{Backend, Env, crossable, select},
        settle::{Distortion, Note, Runs, Settled, Tried, Warned, retried},
        telemetry::PROBE_LIMIT,
    };

    const LATE_BIND: Duration = Duration::from_millis(600);

    fn faulted(faults: &Faults) -> Vec<String> {
        causes(&faulted_verdict(faults))
    }

    fn causes(verdict: &Verdict) -> Vec<String> {
        causes_of(&verdict.result)
    }

    fn causes_of(result: &Final) -> Vec<String> {
        match result {
            Final::Fail { causes, .. } => causes.clone(),
            result => panic!("not a failure: {result}"),
        }
    }

    fn faulted_verdict(faults: &Faults) -> Verdict {
        faulted_run(&mut faulted_scenario(), faults)
    }

    fn faulted_scenario() -> Scenario {
        Scenario::new(Question::Runtime, 4)
            .seed(0x7E57)
            .slots(8)
            .scheme(Scheme::D33Secp)
    }

    fn faulted_run(scenario: &mut Scenario, faults: &Faults) -> Verdict {
        let needs = scenario.needs().expect("needs");
        let selection = select(needs, Env::default()).expect("in-process");
        retried(|attempt| run_with(scenario, &selection, faults, attempt))
    }

    fn of_node(causes: &[String], node: u64) -> Vec<String> {
        let prefix = format!("node {node} failed: ");
        let of_node = causes
            .iter()
            .filter_map(|cause| cause.strip_prefix(&prefix));
        of_node.map(str::to_owned).collect()
    }

    #[test]
    fn a_bind_past_the_margin_in_attempt_1_restarts_the_run_and_passes() {
        let (_dir, admission) = lease_dir();
        let (settled, tries) = settled(&faulted_scenario, &admission, |_| Faults {
            attempt: Some(1),
            boot_delay: Some((1, LATE_BIND)),
            ..Faults::default()
        });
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
    fn a_safety_violation_beside_a_missed_margin_is_judged_red_not_restarted() {
        let (_dir, admission) = lease_dir();
        let make = || {
            faulted_scenario()
                .slots(20)
                .double_vote(1, Slot(4))
                .outcome(Outcome::ExpectViolation(Some(Safety::Agreement)))
        };
        let (settled, tries) = settled(&make, &admission, |_| Faults {
            attempt: Some(1),
            boot_delay: Some((2, LATE_BIND)),
            ..Faults::default()
        });
        assert!(!settled.passed(), "{settled}");
        assert!(settled.reps[0].restarts.is_empty(), "{settled}");
        assert!(
            causes_of(&settled.reps[0].result)
                .iter()
                .any(|cause| cause.starts_with("no-equivocation violated")),
            "{settled}"
        );
        assert_eq!(tries.len(), 1);
    }

    #[test]
    fn a_node_panic_beside_a_missed_margin_is_judged_not_restarted() {
        let (_dir, admission) = lease_dir();
        let (settled, tries) = settled(&faulted_scenario, &admission, |_| Faults {
            attempt: Some(1),
            boot_delay: Some((2, LATE_BIND)),
            router_panic: Some((1, Offset::deadline(4))),
            ..Faults::default()
        });
        assert!(!settled.passed(), "{settled}");
        assert!(settled.reps[0].restarts.is_empty(), "{settled}");
        assert!(
            causes_of(&settled.reps[0].result)
                .iter()
                .any(|cause| cause.starts_with("node 1 failed: panicked")),
            "{settled}"
        );
        let reruns: Vec<bool> = tries.iter().map(|tried| tried.rerun).collect();
        assert_eq!(reruns, [false, true]);
    }

    #[test]
    fn every_attempt_missing_the_margin_then_an_inconclusive_solo_warns() {
        let (_dir, admission) = lease_dir();
        let (settled, _) = settled(&faulted_scenario, &admission, |tried| Faults {
            boot_delay: (!tried.rerun).then_some((1, LATE_BIND)),
            unmeasured: tried.rerun.then_some(UNMEASURED),
            ..Faults::default()
        });
        assert!(settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, Some(Note::Warned(Warned::AfterRerun)));
        assert_eq!(
            warnings(&admission)[0]["warning"],
            "inconclusive after a solo rerun"
        );
    }

    #[test]
    fn a_bind_past_the_margin_on_every_attempt_solo_included_is_a_host_failure() {
        let (_dir, admission) = lease_dir();
        let (settled, tries) = settled(&faulted_scenario, &admission, |_| Faults {
            boot_delay: Some((1, LATE_BIND)),
            ..Faults::default()
        });
        assert!(!settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].restarts.len(), 6);
        let causes = causes_of(&settled.reps[0].result);
        assert!(
            causes[0] == "host: the solo rerun missed the genesis bind margin on every attempt",
            "{causes:?}"
        );
        let reruns: Vec<bool> = tries.iter().map(|tried| tried.rerun).collect();
        assert_eq!(reruns, [false, false, false, true, true, true]);
    }

    #[test]
    fn a_bind_past_the_margin_until_the_solo_rerun_warns_bind_margin_and_passes() {
        let (_dir, admission) = lease_dir();
        let (settled, tries) = settled(&faulted_scenario, &admission, |tried| Faults {
            boot_delay: (!tried.rerun).then_some((1, LATE_BIND)),
            ..Faults::default()
        });
        assert!(settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, Some(Note::Warned(Warned::BindMargin)));
        assert!(tries.iter().any(|tried| tried.rerun), "{tries:?}");
        let warnings = warnings(&admission);
        assert_eq!(warnings[0]["warning"], "inconclusive (bind margin)");
        assert!(
            warnings[0]["reasons"][0]
                .as_str()
                .is_some_and(|why| why.starts_with("restarted: genesis bind margin missed by ")),
            "{warnings:?}"
        );
    }

    #[test]
    fn a_judged_run_records_its_bind_margin_as_a_precondition() {
        let verdict = faulted_verdict(&Faults::default());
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

    #[test]
    fn a_reboot_seen_too_late_for_the_cap_releases_the_hold_there_and_is_vacuous() {
        let after = Duration::from_millis(100);
        let hold = Hold {
            until: Trigger::Booted {
                node: 1,
                incarnation: 1,
            },
            after,
            cap: Offset::deadline(14) + after + Duration::from_millis(50),
        };
        let mut scenario = faulted_scenario()
            .slots(36)
            .crash(Slot(10), 1, Loses::Memory)
            .restart(Slot(14), 1, Persist::Kept)
            .hold_until(
                Slot(8)..Slot(16),
                Match::any().from([2]).to([0, 1, 3]).kinds(["vote"]),
                hold,
            );
        let verdict = faulted_run(
            &mut scenario,
            &Faults {
                reboot_delay: Some((1, Duration::from_millis(300))),
                ..Faults::default()
            },
        );
        let Final::Vacuous { reasons } = &verdict.result else {
            panic!("not vacuous: {verdict}");
        };
        assert!(
            reasons
                .iter()
                .any(|why| why.contains("released nothing by its trigger")),
            "{reasons:?}"
        );
        let released = verdict.wire_rules[0].released.expect("a hold");
        assert!(released.by_cap > 0 && released.by_trigger == 0, "{verdict}");
    }

    #[test]
    fn a_crash_past_due_when_its_node_boots_ran_late() {
        let mut scenario = faulted_scenario()
            .slots(30)
            .crash(Slot(1), 1, Loses::Memory)
            .restart(Slot(2), 1, Persist::Kept)
            .crash(Slot(4), 1, Loses::Memory);
        let causes = causes(&faulted_run(
            &mut scenario,
            &Faults {
                reboot_delay: Some((1, Duration::from_millis(1_500))),
                ..Faults::default()
            },
        ));
        assert!(
            of_node(&causes, 1).iter().any(|failure| {
                failure.starts_with("host: its Crash scheduled at")
                    && failure.contains(" late, past")
            }),
            "{causes:?}"
        );
    }

    #[test]
    fn a_crash_due_before_the_run_end_but_reached_after_it_never_ran() {
        let mut scenario = faulted_scenario()
            .slots(23)
            .crash(Slot(1), 1, Loses::Memory)
            .restart(Slot(2), 1, Persist::Kept)
            .crash(Slot(4), 1, Loses::Memory);
        let causes = causes(&faulted_run(
            &mut scenario,
            &Faults {
                reboot_delay: Some((1, Duration::from_secs(4))),
                stop_grace: Some(Duration::from_secs(10)),
                ..Faults::default()
            },
        ));
        assert!(
            of_node(&causes, 1)
                .iter()
                .any(|failure| *failure
                    == never_ran(&Change::Crash, Offset::deadline(4)).to_string()),
            "{causes:?}"
        );
    }

    #[test]
    fn a_node_thread_that_yields_past_its_grace_is_cancelled_and_ends() {
        let causes = faulted(&Faults {
            pend_at_end: Some(1),
            stop_grace: Some(Duration::from_secs(2)),
            ..Faults::default()
        });
        let failures = of_node(&causes, 1);
        assert!(
            !failures
                .iter()
                .any(|failure| failure.contains("did not stop within")),
            "{causes:?}"
        );
        let kept = failures
            .iter()
            .filter(|failure| {
                failure.starts_with("host: its node thread was still running")
                    && failure.contains("and was cancelled")
            })
            .find_map(|failure| failure.split_once("its files are kept in "))
            .map(|(_, kept)| PathBuf::from(kept))
            .unwrap_or_else(|| panic!("{causes:?}"));
        let root = kept.parent().expect("a run dir");
        std::fs::remove_dir_all(root).expect("removed the kept run dir");
    }

    #[test]
    fn a_node_thread_that_blocks_past_its_grace_is_stuck_and_keeps_its_files() {
        let causes = faulted(&Faults {
            block_at_end: Some((1, Duration::from_millis(600))),
            stop_grace: Some(Duration::from_millis(200)),
            ..Faults::default()
        });
        let failures = of_node(&causes, 1);
        let kept = failures
            .iter()
            .find_map(|failure| failure.split_once("its files are kept in "))
            .map(|(_, kept)| PathBuf::from(kept))
            .unwrap_or_else(|| panic!("{causes:?}"));
        assert!(kept.is_dir(), "{kept:?}");
        let root = kept.parent().expect("a run dir");
        std::fs::remove_dir_all(root).expect("removed the kept run dir");
    }

    #[test]
    fn a_node_whose_future_returns_early_ended_early_and_nothing_else() {
        let causes = faulted(&Faults {
            port_stop: Some((1, Offset::deadline(4))),
            ..Faults::default()
        });
        assert_eq!(
            of_node(&causes, 1),
            ["its node future returned before the run stopped it"],
            "{causes:?}"
        );
        assert!(of_node(&causes, 0).is_empty(), "{causes:?}");
    }

    #[test]
    fn a_panic_before_the_port_attaches_is_one_cause() {
        let verdict = faulted_verdict(&Faults {
            boot_panic: Some(1),
            ..Faults::default()
        });
        let causes = causes(&verdict);
        let counts = verdict.hub[&1];
        assert!(counts.to_down_before_end > 0, "{counts}");
        assert_eq!(counts.queue_full, 0, "{counts}");
        assert_eq!(
            of_node(&causes, 1),
            [
                "host: panicked in the transport port or harness code, on thread node-1: a test fault in node 1's boot"
            ],
            "{causes:?}"
        );
    }

    #[test]
    fn a_byzantine_node_that_panics_before_it_boots_fails_the_run() {
        let mut scenario = faulted_scenario().behavior(1, |inner, _, _| inner);
        let verdict = faulted_run(
            &mut scenario,
            &Faults {
                boot_panic: Some(1),
                ..Faults::default()
            },
        );
        let causes = causes(&verdict);
        assert_eq!(
            of_node(&causes, 1),
            [
                "host: panicked in the transport port or harness code, on thread node-1: a test fault in node 1's boot"
            ],
            "{causes:?}"
        );
    }

    #[test]
    fn a_router_panic_on_the_node_thread_is_one_cause() {
        let causes = faulted(&Faults {
            router_panic: Some((2, Offset::deadline(4))),
            ..Faults::default()
        });
        assert_eq!(
            of_node(&causes, 2),
            ["panicked on thread node-2: a test fault in node 2's router"],
            "{causes:?}"
        );
    }

    #[test]
    fn a_hub_port_panic_is_one_cause() {
        let causes = faulted(&Faults {
            port_panic: Some((3, Offset::deadline(4))),
            ..Faults::default()
        });
        assert_eq!(
            of_node(&causes, 3),
            [
                "host: panicked in the transport port or harness code, on thread node-3: a test fault in node 3's hub port"
            ],
            "{causes:?}"
        );
    }

    fn entry(slot: u64) -> BlockEntry {
        BlockEntry {
            slot: Slot(slot),
            entries: Lanes::new(4, |_| Entry::Excluded),
            proposals: Lanes::new(4, |_| None),
            chain_hash: ChainHash([0; 32]),
        }
    }

    #[test]
    fn unpaired_and_mispaired_block_halves_are_host_failures() {
        let run = RunLog::register(1);
        run.block_entry(0, entry(1), Offset::ZERO);
        run.block_entry(0, entry(2), Offset::ZERO);
        let mut recorder = Recorder::default();
        drain_blocks(&run, 0, &mut recorder);
        let failures: Vec<String> = recorder
            .run_record()
            .failures
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(failures.len(), 2, "{failures:?}");
        assert_eq!(
            failures[0],
            "host: slot 2 Entry never paired with its other half"
        );
        assert!(
            failures[1].starts_with("host: block halves mispaired"),
            "{failures:?}"
        );
        assert!(recorder.blocks().is_empty());
    }

    #[test]
    fn a_stale_join_lowers_to_a_crash_at_its_freeze_and_a_kept_restart() {
        let needs = Scenario::new(Question::Protocol, 4)
            .seed(1)
            .slots(60)
            .scheme(Scheme::D33Secp)
            .join(Slot(30), 3, Stores::Stale { frozen_at: Slot(5) })
            .crash(Slot(10), 1, Loses::Memory)
            .restart(Slot(20), 1, Persist::Lost)
            .needs()
            .expect("needs");
        let kept = Change::Restart(Persist::Kept);
        assert_eq!(
            Lifecycle::of(&needs.schedule, 3),
            Lifecycle {
                unborn: false,
                changes: vec![
                    (Offset::deadline(5), Change::Crash),
                    (Offset::deadline(30), kept)
                ],
            }
        );
        assert_eq!(
            Lifecycle::of(&needs.schedule, 1).changes,
            [
                (Offset::deadline(10), Change::Crash),
                (Offset::deadline(20), Change::Restart(Persist::Lost))
            ]
        );
        assert_eq!(Lifecycle::of(&needs.schedule, 0), Lifecycle::default());
    }

    const SETTLED: &str = "inprocess::tests::settled";
    const UNMEASURED: &str = "a test fault left the run unmeasured";

    fn lease_dir() -> (tempfile::TempDir, Admission) {
        let dir = tempfile::tempdir().expect("dir");
        let admission = Admission::new(AdmissionDir::owned(dir.path().join("leases")), 8);
        (dir, admission)
    }

    fn settled_as(
        make: &dyn Fn() -> Scenario,
        admission: &Admission,
        faults: impl Fn(Tried) -> Faults,
        nodes: Option<u64>,
    ) -> (Settled, Vec<Tried>) {
        settled_into(make, admission, faults, nodes, &Distortion::new())
    }

    fn settled_counted(
        make: &dyn Fn() -> Scenario,
        admission: &Admission,
        faults: impl Fn(Tried) -> Faults,
        distortion: &Distortion,
    ) -> (Settled, Vec<Tried>) {
        settled_into(make, admission, faults, None, distortion)
    }

    fn settled_into(
        make: &dyn Fn() -> Scenario,
        admission: &Admission,
        faults: impl Fn(Tried) -> Faults,
        nodes: Option<u64>,
        distortion: &Distortion,
    ) -> (Settled, Vec<Tried>) {
        let selection = select(make().needs().expect("needs"), Env::default()).expect("in-process");
        let runs = Runs {
            make,
            reps: make().repeat,
            base: &selection,
            test: SETTLED,
            admission,
            distortion,
        };
        let mut tries = Vec::new();
        let settled = runs.settle(&mut |scenario, selection, tried| {
            tries.push(tried);
            let mut attempted = run_with(scenario, selection, &faults(tried), tried.attempt);
            if let (Some(nodes), Attempted::Judged(verdict)) = (nodes, &mut attempted) {
                verdict.selection.needs.nodes = nodes;
                assert!(verdict.selection.host_bound());
            }
            attempted
        });
        (settled, tries)
    }

    fn settled(
        make: &dyn Fn() -> Scenario,
        admission: &Admission,
        faults: impl Fn(Tried) -> Faults,
    ) -> (Settled, Vec<Tried>) {
        settled_as(make, admission, faults, None)
    }

    fn unmeasured_first(tried: Tried) -> Faults {
        Faults {
            unmeasured: (!tried.rerun).then_some(UNMEASURED),
            ..Faults::default()
        }
    }

    fn floor_only_first(tried: Tried) -> Faults {
        Faults {
            forget_blocks: (!tried.rerun).then_some(3),
            ..Faults::default()
        }
    }

    fn warnings(admission: &Admission) -> Vec<serde_json::Value> {
        let text = std::fs::read_to_string(admission.warnings()).unwrap_or_default();
        let lines = text
            .lines()
            .map(|line| serde_json::from_str(line).expect("a JSON line"));
        lines.collect()
    }

    #[test]
    fn an_inconclusive_run_that_passes_its_solo_rerun_passes_labelled_rerun() {
        let (_dir, admission) = lease_dir();
        let (settled, tries) = settled(&faulted_scenario, &admission, unmeasured_first);
        assert!(settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, Some(Note::Rerun), "{settled}");
        assert_eq!(settled.to_string(), "pass [rerun]");
        assert_eq!(
            tries.iter().map(|tried| tried.rerun).collect::<Vec<_>>(),
            [false, true]
        );
        assert!(warnings(&admission).is_empty());
    }

    #[test]
    fn an_inconclusive_run_inconclusive_again_solo_passes_with_a_warning() {
        let (_dir, admission) = lease_dir();
        let (settled, tries) = settled(&faulted_scenario, &admission, |_| Faults {
            unmeasured: Some(UNMEASURED),
            ..Faults::default()
        });
        assert!(settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, Some(Note::Warned(Warned::AfterRerun)));
        assert_eq!(tries.len(), 2);
        let warnings = warnings(&admission);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert_eq!(warnings[0]["test"], SETTLED);
        assert_eq!(warnings[0]["warning"], "inconclusive after a solo rerun");
        assert_eq!(warnings[0]["reasons"][0], UNMEASURED);
        assert!(
            warnings[0]["run"]
                .as_str()
                .is_some_and(|run| !run.is_empty())
        );
    }

    #[test]
    fn a_host_bound_floor_only_failure_takes_the_normal_path_and_stays_red() {
        let (_dir, admission) = lease_dir();
        let floor_only = |_| Faults {
            forget_blocks: Some(3),
            ..Faults::default()
        };
        let (settled, tries) = settled_as(&faulted_scenario, &admission, floor_only, Some(84));
        assert!(!settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, Some(Note::Reproduced));
        assert_eq!(tries.len(), 2);
        assert!(warnings(&admission).is_empty());
    }

    #[test]
    fn a_host_bound_inconclusive_run_warns_without_a_rerun() {
        let (_dir, admission) = lease_dir();
        let unmeasured = |_| Faults {
            unmeasured: Some(UNMEASURED),
            ..Faults::default()
        };
        let (settled, tries) = settled_as(&faulted_scenario, &admission, unmeasured, Some(84));
        assert!(settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, Some(Note::Warned(Warned::HostBound)));
        assert_eq!(tries.len(), 1);
        assert_eq!(
            warnings(&admission)[0]["warning"],
            "inconclusive (host-bound)"
        );
    }

    #[test]
    fn a_floor_only_failure_that_passes_solo_stays_red_intermittent_with_a_triage_line() {
        let (_dir, admission) = lease_dir();
        let (settled, tries) = settled(&faulted_scenario, &admission, floor_only_first);
        assert!(!settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, Some(Note::Intermittent));
        let shown = settled.to_string();
        assert!(
            shown.starts_with("fail: liveness floor: no block node 3"),
            "{shown}"
        );
        assert!(shown.ends_with("[intermittent 1/2]"), "{shown}");
        assert_eq!(tries.len(), 2);
        let warnings = warnings(&admission);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert_eq!(warnings[0]["warning"], "intermittent 1/2");
        assert!(
            warnings[0]["reasons"][0]
                .as_str()
                .is_some_and(|why| why.starts_with("liveness floor: no block node 3")),
            "{warnings:?}"
        );
    }

    #[test]
    fn a_failure_whose_rerun_is_inconclusive_is_labelled_by_the_rerun() {
        let (_dir, admission) = lease_dir();
        let faults = |tried: Tried| Faults {
            forget_blocks: (!tried.rerun).then_some(3),
            unmeasured: tried.rerun.then_some(UNMEASURED),
            ..Faults::default()
        };
        let (settled, tries) = settled(&faulted_scenario, &admission, faults);
        assert!(!settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, Some(Note::RerunWas("inconclusive")));
        assert!(
            settled.to_string().ends_with("[rerun inconclusive]"),
            "{settled}"
        );
        assert_eq!(tries.len(), 2);
    }

    #[test]
    fn a_safety_failure_is_red_and_not_rerun() {
        let (_dir, admission) = lease_dir();
        let make = || {
            faulted_scenario()
                .slots(20)
                .double_vote(1, Slot(4))
                .outcome(Outcome::ExpectViolation(Some(Safety::Agreement)))
        };
        let (settled, tries) = settled(&make, &admission, |_| Faults::default());
        assert!(!settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, None);
        let Final::Fail { causes, .. } = &settled.reps[0].result else {
            panic!("not a failure: {settled}");
        };
        assert!(
            causes
                .iter()
                .any(|cause| cause.starts_with("no-equivocation violated")),
            "{causes:?}"
        );
        assert_eq!(tries.len(), 1);
    }

    #[test]
    fn a_vacuous_run_is_red_and_not_rerun() {
        let (_dir, admission) = lease_dir();
        let make = || {
            faulted_scenario()
                .slots(30)
                .drop_kind(Slot(4)..Slot(10), [1], [0, 2, 3], ["tx"])
        };
        let (settled, tries) = settled(&make, &admission, |_| Faults::default());
        assert!(!settled.passed(), "{settled}");
        assert!(
            matches!(settled.reps[0].result, Final::Vacuous { .. }),
            "{settled}"
        );
        assert_eq!(tries.len(), 1);
    }

    #[test]
    fn two_inconclusive_runs_at_once_both_rerun_solo_and_finish() {
        let (_dir, admission) = lease_dir();
        let shown: Vec<String> = std::thread::scope(|scope| {
            let runs: Vec<_> = (0..2)
                .map(|_| {
                    scope.spawn(|| {
                        let (settled, tries) =
                            settled(&faulted_scenario, &admission, unmeasured_first);
                        assert_eq!(tries.len(), 2);
                        settled.to_string()
                    })
                })
                .collect();
            runs.into_iter()
                .map(|run| run.join().expect("finished"))
                .collect()
        });
        assert_eq!(shown, ["pass [rerun]", "pass [rerun]"]);
    }

    const THIRD_OF_DELTA: Duration = Duration::from_millis(50);

    fn steady_scenario() -> Scenario {
        faulted_scenario().slots(40)
    }

    fn every_node_stalled(stall: Duration) -> Faults {
        Faults {
            stall_every_node: Some(stall),
            ..Faults::default()
        }
    }

    fn probe_stalled(stall: Duration) -> Faults {
        Faults {
            probe_stall: Some(stall),
            ..Faults::default()
        }
    }

    fn floor_miss(faults: Faults) -> Faults {
        Faults {
            forget_blocks: Some(3),
            ..faults
        }
    }

    fn telemetry(verdict: &Verdict) -> &crate::telemetry::Telemetry {
        verdict.telemetry.as_ref().expect("runtime telemetry")
    }

    fn p99_sleep(report: Option<&CanaryReport>) -> Duration {
        Duration::from_nanos(report.expect("reported").p99_ns)
    }

    fn node_canary(verdict: &Verdict, node: u64) -> Duration {
        let canary = telemetry(verdict).canary.iter().find(|(of, _)| *of == node);
        p99_sleep(canary.map(|(_, report)| report))
    }

    fn host_probe(verdict: &Verdict) -> Duration {
        p99_sleep(telemetry(verdict).host_probe.as_ref())
    }

    fn probe_inside(verdict: &Verdict) -> bool {
        let probe = telemetry(verdict).host_probe;
        probe.is_some_and(|probe| !probe.over(PROBE_LIMIT))
    }

    #[test]
    fn every_node_runtime_stalled_a_third_of_delta_every_slot_is_a_node_local_stall_never_distorting()
     {
        let verdict = faulted_run(&mut steady_scenario(), &every_node_stalled(THIRD_OF_DELTA));
        let shown = telemetry(&verdict).to_string();
        for node in 0..4 {
            assert!(node_canary(&verdict, node) >= THIRD_OF_DELTA, "{verdict}");
            assert!(
                shown.contains(&format!(
                    "; node-local stall (node {node}), never distorting"
                )),
                "{shown}"
            );
        }
        assert!(probe_inside(&verdict), "{verdict}");
        assert!(!verdict.distorted(), "{verdict}");
    }

    #[test]
    fn a_floor_miss_beside_every_node_stalled_stays_a_red_fail() {
        let faults = floor_miss(every_node_stalled(THIRD_OF_DELTA));
        let verdict = faulted_run(&mut steady_scenario(), &faults);
        assert!(probe_inside(&verdict), "{verdict}");
        assert!(!verdict.distorted(), "{verdict}");
        assert!(verdict.floor_only(), "{verdict}");
    }

    #[test]
    fn a_stalled_host_probe_makes_the_run_distorted() {
        let verdict = faulted_run(&mut steady_scenario(), &probe_stalled(THIRD_OF_DELTA));
        assert!(host_probe(&verdict) >= THIRD_OF_DELTA, "{verdict}");
        assert!(verdict.distorted(), "{verdict}");
        assert!(verdict.result.passed(), "{verdict}");
    }

    #[test]
    fn a_floor_miss_on_a_distorted_run_is_inconclusive_distorted_not_fail() {
        let faults = floor_miss(probe_stalled(THIRD_OF_DELTA));
        let verdict = faulted_run(&mut steady_scenario(), &faults);
        let Final::Inconclusive { reasons } = &verdict.result else {
            panic!("not inconclusive: {verdict}");
        };
        assert!(
            reasons[0].starts_with("distorted: the host probe's p99 sleep "),
            "{reasons:?}"
        );
        assert!(
            reasons[1].starts_with("liveness floor: no block node 3"),
            "{reasons:?}"
        );
        assert!(verdict.distorted_floor(), "{verdict}");
    }

    #[test]
    fn a_double_vote_beside_a_stalled_host_probe_is_still_observed() {
        let mut scenario = steady_scenario()
            .double_vote(1, Slot(4))
            .outcome(Outcome::ExpectViolation(Some(Safety::NoEquivocation)));
        let verdict = faulted_run(&mut scenario, &probe_stalled(THIRD_OF_DELTA));
        assert!(verdict.distorted(), "{verdict}");
        assert_eq!(
            verdict.result,
            Final::ExpectedViolationObserved {
                oracles: vec![Safety::NoEquivocation]
            },
            "{verdict}"
        );
    }

    #[test]
    fn a_five_ms_host_probe_stall_every_slot_lands_outside_the_limit() {
        let stall = Duration::from_millis(5);
        let verdict = faulted_run(&mut steady_scenario(), &probe_stalled(stall));
        assert!(host_probe(&verdict) >= stall, "{verdict}");
        assert!(verdict.distorted(), "{verdict}");
    }

    #[test]
    fn shaped_traffic_does_not_distort_and_a_floor_miss_beside_it_fails() {
        let delay = Duration::from_millis(60);
        let shaped = || {
            steady_scenario()
                .slots(45)
                .delay(Slot(5)..Slot(30), [2, 3], [0, 1], ["vote"], delay)
        };
        let verdict = faulted_run(&mut shaped(), &Faults::default());
        assert!(verdict.wire_rules[0].count > 0, "{verdict}");
        assert!(!verdict.distorted(), "{verdict}");
        let missed = faulted_run(&mut shaped(), &floor_miss(Faults::default()));
        assert!(!missed.distorted(), "{missed}");
        assert!(matches!(missed.result, Final::Fail { .. }), "{missed}");
    }

    fn distorted_floor_first(tried: Tried) -> Faults {
        match tried.rerun {
            true => Faults::default(),
            false => floor_miss(probe_stalled(THIRD_OF_DELTA)),
        }
    }

    #[test]
    fn a_distorted_floor_only_failure_that_passes_solo_warns_inconclusive_distorted() {
        let (_dir, admission) = lease_dir();
        let distortion = Distortion::new();
        let (settled, tries) = settled_counted(
            &steady_scenario,
            &admission,
            distorted_floor_first,
            &distortion,
        );
        assert!(settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, Some(Note::Warned(Warned::Distorted)));
        assert!(
            settled.to_string().starts_with(
                "inconclusive (distorted), warned: distorted: the host probe's p99 sleep "
            ),
            "{settled}"
        );
        assert_eq!(tries.len(), 2);
        assert_eq!(distortion.distorted_runs(), 1);
        let warnings = warnings(&admission);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert_eq!(warnings[0]["warning"], "inconclusive (distorted)");
    }

    #[test]
    fn a_distorted_floor_only_failure_that_fails_solo_stays_red() {
        let (_dir, admission) = lease_dir();
        let faults = |tried: Tried| floor_miss(distorted_floor_first(tried));
        let (settled, tries) = settled(&steady_scenario, &admission, faults);
        assert!(!settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, Some(Note::Reproduced));
        assert!(
            matches!(settled.reps[0].result, Final::Fail { .. }),
            "{settled}"
        );
        assert_eq!(tries.len(), 2);
    }

    #[test]
    fn a_distorted_floor_failure_distorted_again_solo_stays_red() {
        let (_dir, admission) = lease_dir();
        let faults = |_| floor_miss(probe_stalled(THIRD_OF_DELTA));
        let (settled, tries) = settled(&steady_scenario, &admission, faults);
        assert!(!settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, Some(Note::Reproduced));
        assert!(
            matches!(settled.reps[0].result, Final::Inconclusive { .. }),
            "{settled}"
        );
        assert_eq!(tries.len(), 2);
        assert!(warnings(&admission).is_empty());
    }

    #[test]
    fn a_distorted_floor_failure_whose_solo_rerun_is_inconclusive_with_the_floor_held_warns() {
        let (_dir, admission) = lease_dir();
        let faults = |tried: Tried| match tried.rerun {
            true => Faults {
                unmeasured: Some(UNMEASURED),
                ..Faults::default()
            },
            false => distorted_floor_first(tried),
        };
        let (settled, tries) = settled(&steady_scenario, &admission, faults);
        assert!(settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, Some(Note::Warned(Warned::AfterRerun)));
        assert_eq!(tries.len(), 2);
        assert_eq!(
            warnings(&admission)[0]["warning"],
            "inconclusive after a solo rerun"
        );
    }

    #[test]
    fn every_attempt_missing_the_margin_then_a_distorted_floor_miss_solo_stays_red() {
        let (_dir, admission) = lease_dir();
        let distortion = Distortion::new();
        let faults = |tried: Tried| match tried.rerun {
            true => floor_miss(probe_stalled(THIRD_OF_DELTA)),
            false => Faults {
                boot_delay: Some((1, LATE_BIND)),
                ..Faults::default()
            },
        };
        let (settled, tries) = settled_counted(&steady_scenario, &admission, faults, &distortion);
        assert!(!settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, Some(Note::AfterMarginMissed));
        assert!(
            matches!(settled.reps[0].result, Final::Inconclusive { .. }),
            "{settled}"
        );
        assert_eq!(tries.len(), 4);
        assert_eq!(distortion.distorted_runs(), 1);
        assert!(warnings(&admission).is_empty());
    }

    #[test]
    fn an_inconclusive_run_whose_solo_rerun_is_a_distorted_floor_miss_stays_red() {
        let (_dir, admission) = lease_dir();
        let faults = |tried: Tried| match tried.rerun {
            true => floor_miss(probe_stalled(THIRD_OF_DELTA)),
            false => Faults {
                unmeasured: Some(UNMEASURED),
                ..Faults::default()
            },
        };
        let (settled, tries) = settled(&steady_scenario, &admission, faults);
        assert!(!settled.passed(), "{settled}");
        assert_eq!(settled.reps[0].note, Some(Note::AfterInconclusive));
        assert!(
            matches!(settled.reps[0].result, Final::Inconclusive { .. }),
            "{settled}"
        );
        assert_eq!(tries.len(), 2);
        assert!(warnings(&admission).is_empty());
    }

    #[test]
    fn an_inconclusive_first_try_that_is_not_distorted_is_not_counted_as_distorted() {
        let (_dir, admission) = lease_dir();
        let distortion = Distortion::new();
        let (settled, _) =
            settled_counted(&faulted_scenario, &admission, unmeasured_first, &distortion);
        assert_eq!(settled.reps[0].note, Some(Note::Rerun), "{settled}");
        assert_eq!(distortion.distorted_runs(), 0);
    }

    #[test]
    fn a_rep_scoped_fault_fails_one_rep_and_every_rep_is_reported() {
        let (_dir, admission) = lease_dir();
        let make = || faulted_scenario().repeat(3);
        let (settled, tries) = settled(&make, &admission, |tried| Faults {
            forget_blocks: (tried.rep == 1).then_some(3),
            ..Faults::default()
        });
        assert!(!settled.passed(), "{settled}");
        assert_eq!(settled.tally(), "2/3 pass, 1/3 fail");
        assert_eq!(settled.reps.len(), 3);
        assert_eq!(settled.reps[1].note, Some(Note::Reproduced));
        let reps: Vec<(u64, bool)> = tries.iter().map(|tried| (tried.rep, tried.rerun)).collect();
        assert_eq!(reps, [(0, false), (1, false), (1, true), (2, false)]);
    }

    fn crossed(faults: impl Fn(Tried) -> Faults) -> Compared {
        crossed_as(&cross_scenario, faults)
    }

    fn cross_scenario() -> Scenario {
        Scenario::new(Question::Protocol, 4)
            .seed(0x7E57)
            .slots(8)
            .scheme(Scheme::D33Secp)
    }

    fn crossed_as(make: &dyn Fn() -> Scenario, faults: impl Fn(Tried) -> Faults) -> Compared {
        let (_dir, admission) = lease_dir();
        crossed_into(make, faults, &admission)
    }

    fn crossed_into(
        make: &dyn Fn() -> Scenario,
        faults: impl Fn(Tried) -> Faults,
        admission: &Admission,
    ) -> Compared {
        let selection = select(make().needs().expect("needs"), Env::default()).expect("the sim");
        assert_eq!(selection.backend, Backend::Sim);
        let runs = Runs {
            make,
            reps: 1,
            base: &selection,
            test: SETTLED,
            admission,
            distortion: &Distortion::new(),
        };
        let mut attempt = |scenario: &mut Scenario, selection: &Selection, tried: Tried| {
            match selection.backend {
                Backend::InProcess => run_with(scenario, selection, &faults(tried), tried.attempt),
                _ => runner::backend(scenario, selection, SETTLED, tried.attempt),
            }
        };
        let primary = runs.settle(&mut attempt);
        assert!(primary.passed(), "{primary}");
        let in_process: Vec<Selection> = crossable(&selection)
            .into_iter()
            .filter(|other| other.backend == Backend::InProcess)
            .collect();
        assert_eq!(in_process.len(), 1);
        cross::rerun(&runs, primary, &in_process, &mut attempt)
    }

    #[test]
    fn a_clean_n4_run_agrees_on_the_sim_and_in_process() {
        let compared = crossed(|_| Faults::default());
        assert!(compared.passed(), "{compared}");
        assert!(compared.notes.is_empty(), "{compared}");
        assert_eq!(
            compared.to_string(),
            "cross-backend: sim 1/1 pass; in-process 3/3 pass"
        );
    }

    #[test]
    fn a_failure_planted_in_process_only_is_red_across_backends() {
        let compared = crossed(|tried| Faults {
            router_panic: (tried.rep == 0).then_some((1, Offset::deadline(4))),
            ..Faults::default()
        });
        assert!(!compared.passed(), "{compared}");
        assert_eq!(compared.red.len(), 1, "{compared}");
        assert!(
            compared.red[0].to_string().starts_with(
                "in-process rep 1 (seed 32343): fails on its own: node 1 failed: panicked on \
                 thread node-1"
            ),
            "{compared}"
        );
        assert_eq!(compared.legs[0].settled.tally(), "1/1 pass");
    }

    #[test]
    fn crossed_warnings_carry_the_backend_and_a_red_is_marked_cross_backend() {
        let (_dir, admission) = lease_dir();
        let compared = crossed_into(
            &cross_scenario,
            |tried| Faults {
                unmeasured: (tried.rep == 0).then_some(UNMEASURED),
                router_panic: (tried.rep == 1).then_some((1, Offset::deadline(4))),
                ..Faults::default()
            },
            &admission,
        );
        assert!(!compared.passed(), "{compared}");
        let warnings = warnings(&admission);
        let line = |warning: &str| {
            let found = warnings.iter().find(|line| line["warning"] == warning);
            found.unwrap_or_else(|| panic!("no {warning:?} line: {warnings:?}"))
        };
        let own = line("inconclusive after a solo rerun");
        assert_eq!(own["backend"], "in-process", "{own}");
        assert_eq!(own["rep"], 1, "{own}");
        assert!(own.get("cross_backend").is_none(), "{own}");
        let red = line("fails on its own");
        assert_eq!(red["backend"], "in-process", "{red}");
        assert_eq!(red["cross_backend"], "red", "{red}");
        assert_eq!(red["rep"], 2, "{red}");
        assert!(
            warnings.iter().all(|line| line["run"] == own["run"]),
            "{warnings:?}"
        );
    }

    #[test]
    fn a_check_panicking_only_in_process_is_a_note_and_the_test_passes() {
        static CHECKED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let make = || {
            cross_scenario().check(|_, _| {
                let checked = CHECKED.fetch_add(1, Ordering::Relaxed);
                assert!(checked == 0, "only the primary sim run passes this check");
            })
        };
        let compared = crossed_as(&make, |_| Faults::default());
        assert!(compared.passed(), "{compared}");
        assert!(compared.red.is_empty(), "{compared}");
        assert_eq!(compared.notes.len(), 3, "{compared}");
        assert!(
            compared.notes[0].to_string()
                == "in-process rep 1 (seed 32343): a .check panicked: only the primary sim run \
                    passes this check",
            "{compared}"
        );
    }

    #[test]
    #[should_panic(expected = "no wire op 5; the scenario wrote 0")]
    fn a_harness_panic_in_a_crossed_check_stays_a_panic() {
        static CHECKED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let make = || {
            cross_scenario().check(|run, _| {
                if CHECKED.fetch_add(1, Ordering::Relaxed) > 0 {
                    run.acted(5, WireAction::Drop);
                }
            })
        };
        crossed_as(&make, |_| Faults::default());
    }

    #[test]
    fn a_distorted_floor_failure_reproduced_on_a_crossed_backend_is_a_note() {
        let make = || cross_scenario().slots(40);
        let compared = crossed_as(&make, |tried| match tried.rep {
            0 => floor_miss(probe_stalled(THIRD_OF_DELTA)),
            _ => Faults::default(),
        });
        assert!(compared.passed(), "{compared}");
        let rep = &compared.legs[1].settled.reps[0];
        assert_eq!(rep.note, Some(Note::Reproduced), "{compared}");
        assert!(
            matches!(rep.result, Final::Inconclusive { .. }),
            "{compared}"
        );
        assert_eq!(
            compared
                .notes
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["the liveness floor differs: sim held 1/1; in-process failed 1/3, held 2/3"]
        );
    }
}
