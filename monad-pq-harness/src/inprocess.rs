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
mod tap;

use std::{
    collections::BTreeMap,
    convert::identity,
    ffi::OsStr,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use monad_pq_api::Timestamp;
use monad_pq_net::{
    transport::{Link, REASSEMBLY_TIMEOUT},
    wire::WireMessage,
};
use monad_pq_node::{
    harness::{Clock, HarnessOptions, HarnessTransport, WriterCrash, run_node_with},
    router::{Effect, NodeRouter, Routed, Router, Sink},
};
use tokio::{sync::oneshot, task};
use tracing::Instrument;

use self::{
    hub::{Carried, Due, Hub, Incarnation, Injections, PortFault, Tick},
    tap::{Observer, Tap},
};
use crate::{
    behavior::{Behavior, BehaviorRouter, DoubleVote},
    configgen::{ConfigGen, SLOT_INTERVAL, synthetic_address},
    files::{self, RunDir},
    fragment_attack::Poisoned,
    mover::Counters,
    needs::Needs,
    observe::{self, Observed, Panicked, RunLog},
    offset::{Offset, WallClock},
    oracle::{Verdict, judge},
    recorder::Recorder,
    run_record::{FragmentCount, HubCounts, InjectCount, InjectCounters, NodeFailure, RunRecords},
    runner::run_checks,
    scenario::{Change, Persist, PersistLog, Scenario},
    select::Selection,
};

const INBOUND_QUEUE: usize = 4096;
const BOOT_MARGIN: Duration = Duration::from_millis(300);
const STOP_GRACE: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Faults {
    lead: Option<Duration>,
    boot_panic: Option<u64>,
    router_panic: Option<(u64, Offset)>,
    port_stop: Option<(u64, Offset)>,
    port_panic: Option<(u64, Offset)>,
}

impl Faults {
    fn at(fault: Option<(u64, Offset)>, node: u64) -> Option<Offset> {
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

#[derive(Debug, Default, PartialEq, Eq)]
struct Lifecycle {
    unborn: bool,
    changes: Vec<(Offset, Change)>,
}

impl Lifecycle {
    fn of(needs: &Needs, node: u64) -> Self {
        let mut life = Self::default();
        for step in needs.schedule.iter().filter(|step| step.op.node() == node) {
            life.unborn |= step.starts_down();
            for (slot, change) in step.changes() {
                life.changes.push((Offset::deadline(slot.0), change));
            }
        }
        life.changes.sort_by_key(|(at, _)| *at);
        life
    }
}

#[derive(Default)]
struct NodeEnd {
    failures: Vec<NodeFailure>,
    boots: Vec<(u32, Offset)>,
    frames: Counters,
    cpu: Duration,
    carried: Option<(Carried, u32)>,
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
    run: Arc<RunLog>,
    recorder: Arc<Mutex<Recorder>>,
    clock: WallClock,
    end: Instant,
    panic_at: Option<Offset>,
    boot_panics: bool,
    port_fault: PortFault,
    behavior: Option<Behavior>,
    injections: Arc<Mutex<Injections>>,
}

struct Up {
    node: Pin<Box<dyn Future<Output = ()>>>,
    writer_crash: WriterCrash,
    port: task::JoinHandle<Carried>,
    booted: Offset,
}

enum Lowered {
    Correct(NodeRouter),
    Behaved(BehaviorRouter),
}

impl Router<WireMessage> for Lowered {
    fn route(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        match self {
            Self::Correct(router) => router.route(now, effect, sink),
            Self::Behaved(router) => router.route(now, effect, sink),
        }
    }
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

pub(crate) fn run(scenario: &mut Scenario, selection: &Selection) -> Verdict {
    run_with(scenario, selection, &Faults::default())
}

fn run_with(scenario: &mut Scenario, selection: &Selection, faults: &Faults) -> Verdict {
    assert!(
        observe::install(),
        "the in-process backend needs the harness's tracing layer as the global subscriber"
    );
    observe::install_panic_hook();
    let needs = &selection.needs;
    print!("{selection}");
    let started = Instant::now();
    let dir = RunDir::new();
    let proposing = needs.timing.timing().propose_before_deadline.as_duration();
    let lead = faults.lead.unwrap_or(proposing + BOOT_MARGIN);
    let clock = WallClock::genesis_after(Clock::start(), lead);
    let generator = scenario
        .config_gen(needs)
        .synthetic_addresses()
        .persist_under(dir.path())
        .genesis_deadline(clock.genesis_deadline());
    for node in 0..needs.nodes {
        assert_eq!(
            generator.node(node).node.cadence.slot_interval,
            SLOT_INTERVAL,
            "run offsets assume the preset's slot interval"
        );
    }
    let run = Arc::new(
        RunLog::register(needs.nodes, None).unwrap_or_else(|error| panic!("the run log: {error}")),
    );
    let end = clock
        .instant_of(needs.run_end())
        .expect("the run ends after its genesis lead");
    let addresses: Vec<_> = (0..needs.nodes).map(synthetic_address).collect();
    let hub = Hub::new(&addresses, INBOUND_QUEUE, end);
    let recorders: Vec<Arc<Mutex<Recorder>>> = (0..needs.nodes).map(|_| Arc::default()).collect();
    let double_votes: Vec<Arc<AtomicU64>> =
        needs.double_votes.iter().map(|_| Arc::default()).collect();
    let behavior = |node: u64| {
        let behaved = scenario.behaviors.iter().find(|(id, _)| *id == node);
        let double_vote = || {
            let (op, fired) = needs
                .double_votes
                .iter()
                .zip(&double_votes)
                .find(|(op, _)| op.node == node)?;
            let (from, fired) = (op.from, Arc::clone(fired));
            Some(Behavior::new(move |inner, config, _| {
                DoubleVote::new(inner, config, from, Arc::clone(&fired))
            }))
        };
        behaved
            .map(|(_, behavior)| behavior.clone())
            .or_else(double_vote)
    };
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
    let txs: Vec<InjectCounters> = needs
        .txs
        .iter()
        .map(|_| InjectCounters::default())
        .collect();
    let mut due: Vec<Vec<(Offset, Due)>> = (0..needs.nodes).map(|_| Vec::new()).collect();
    for (injections, counters) in scenario.injections().iter().zip(&injected) {
        for injection in injections {
            due[usize::try_from(injection.to).expect("a node index")].push((
                injection.at,
                Due {
                    at: instant(injection.at),
                    claimed: injection.claimed,
                    message: injection.message.clone(),
                    counters: counters.clone(),
                },
            ));
        }
    }
    for ((op, sends), counters) in needs.txs.iter().enumerate().zip(&txs) {
        for (at, to, tx) in sends.sends(op) {
            due[usize::try_from(to).expect("a node index")].push((
                at,
                Due {
                    at: instant(at),
                    claimed: to,
                    message: WireMessage::Tx(tx.to_rlp()),
                    counters: counters.clone(),
                },
            ));
        }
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
    let injections: Vec<Arc<Mutex<Injections>>> = due
        .into_iter()
        .zip(ticks)
        .map(|(mut due, mut ticks)| {
            due.sort_by_key(|(at, _)| *at);
            ticks.sort_by_key(|tick| tick.at);
            let due = due.into_iter().map(|(_, due)| due).collect();
            Arc::new(Mutex::new(Injections::new(due, ticks.into())))
        })
        .collect();
    let lives: Vec<Lifecycle> = (0..needs.nodes)
        .map(|node| Lifecycle::of(needs, node))
        .collect();
    for (node, life) in (0..).zip(&lives) {
        if life.unborn {
            hub.down(node);
        }
    }
    let threads: Vec<_> = (0..)
        .zip(&recorders)
        .zip(lives)
        .zip(injections)
        .map(|(((node, recorder), life), injections)| {
            let run = NodeRun {
                node,
                generator: generator.clone(),
                dir: dir.node(node),
                life,
                hub: Arc::clone(&hub),
                run: Arc::clone(&run),
                recorder: Arc::clone(recorder),
                clock,
                end,
                panic_at: Faults::at(faults.router_panic, node),
                boot_panics: faults.boot_panic == Some(node),
                port_fault: faults.port(node, &clock),
                behavior: behavior(node),
                injections,
            };
            thread::Builder::new()
                .name(format!("node-{node}"))
                .spawn(move || node_thread(run))
                .unwrap_or_else(|error| panic!("node {node}'s thread: {error}"))
        })
        .collect();
    let mut joined = join_by(threads, end + STOP_GRACE);
    let carried: Vec<Option<(Carried, u32)>> = joined
        .iter_mut()
        .map(|joined| match joined {
            Joined::Ended(end) => end.carried.take(),
            Joined::Panicked | Joined::Stuck => None,
        })
        .collect();
    let expiry = hub.timestamp_at(end) + REASSEMBLY_TIMEOUT;
    let (fragments, drops) = fragment_counts(needs, carried, expiry, &run);
    let mut panics = run.take_panics();
    let proposals_open = Offset::deadline(0) - proposing;
    let mut settled = Vec::new();
    let mut nodes = Vec::new();
    for ((node, recorder), joined) in (0..).zip(&recorders).zip(joined) {
        let mut recorder =
            std::mem::take(&mut *recorder.lock().unwrap_or_else(PoisonError::into_inner));
        drain_blocks(&run, node, &mut recorder);
        let (node_panics, rest) = panics
            .into_iter()
            .partition(|panicked| panicked.node == node);
        panics = rest;
        let (end, down) = settle(&mut recorder, joined, node_panics, proposals_open);
        let counts = hub.counts(node);
        hub_failures(&mut recorder, counts, down);
        let mut record = recorder.run_record();
        record.hub = Some(counts);
        nodes.push(record);
        settled.push((recorder, end));
    }
    let records = RunRecords {
        nodes,
        wire_counts: Vec::new(),
        injected: injected
            .iter()
            .map(|counters| InjectCount {
                delivered: counters.delivered.load(Ordering::Relaxed),
                accepted: Some(counters.accepted.load(Ordering::Relaxed)),
            })
            .collect(),
        fragments,
        txs_delivered: txs
            .iter()
            .map(|counters| counters.delivered.load(Ordering::Relaxed))
            .collect(),
        double_votes: double_votes
            .iter()
            .map(|fired| fired.load(Ordering::Relaxed))
            .collect(),
    };
    let verdict = judge(&records, selection);
    println!("{}", verdict.judged());
    run_checks(scenario.take_checks(), &records, needs);
    print_host(&settled, proposing, started.elapsed());
    for (node, drops) in drops {
        print_drops(node, drops);
    }
    verdict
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
    if let Some(unpaired) = run.unpaired(node) {
        recorder.failed(NodeFailure::Host(format!(
            "slot {} {:?} never paired with its other half",
            unpaired.slot.0, unpaired.half
        )));
    }
    for error in run.pairing_errors(node) {
        recorder.failed(NodeFailure::Host(format!(
            "block halves mispaired: {error:?}"
        )));
    }
}

fn settle(
    recorder: &mut Recorder,
    joined: Joined,
    panics: Vec<Panicked>,
    proposals_open: Offset,
) -> (Option<NodeEnd>, bool) {
    let panicked = !panics.is_empty();
    for panicked in panics {
        recorder.failed(panicked.into());
    }
    match joined {
        Joined::Ended(end) => {
            if let Some((_, booted)) = end
                .boots
                .first()
                .filter(|(incarnation, booted)| *incarnation == 0 && *booted > proposals_open)
            {
                recorder.failed(NodeFailure::Host(format!(
                    "booted at {booted:?}, after slot 0's proposals opened at \
                     {proposals_open:?}: the genesis lead is too short"
                )));
            }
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
        Joined::Stuck => {
            recorder.failed(NodeFailure::Host(format!(
                "its node thread did not stop within {STOP_GRACE:?} of the run's end"
            )));
            (None, true)
        }
    }
}

fn hub_failures(recorder: &mut Recorder, counts: HubCounts, down: bool) {
    if counts.queue_full > 0 && !down {
        recorder.failed(NodeFailure::Host(format!(
            "its inbound hub queue was full for {} datagrams, a loss the scenario did not ask for",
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

fn node_thread(run: NodeRun) -> NodeEnd {
    let _run = run.run.span().entered();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|error| panic!("node {}'s runtime: {error}", run.node));
    let node = run.node;
    let mut end = runtime.block_on(live(run));
    end.cpu = observe::node_cpu().remove(&node).unwrap_or_default();
    end
}

impl NodeRun {
    fn instant(&self, at: Offset) -> Instant {
        self.clock.instant_of(at).unwrap_or_else(Instant::now)
    }

    fn recorder(&self) -> MutexGuard<'_, Recorder> {
        self.recorder.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn torn_tails(&self, incarnation: u32) {
        for observed in self.run.take_observed(self.node) {
            let Observed::TornTail { file, dropped } = observed else {
                continue;
            };
            let name = Path::new(&file).file_name();
            match files::LOGS
                .into_iter()
                .find(|log| name == Some(OsStr::new(log.file_name())))
            {
                Some(log) => self.recorder().torn_tail(incarnation, log, dropped),
                None => self.recorder().failed(NodeFailure::Host(format!(
                    "a torn tail of {file}, which is no persist log the harness knows"
                ))),
            }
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
        let lower = {
            let (config, epoch, behavior) = (config(), epoch.clone(), self.behavior.clone());
            move |inner| match behavior {
                Some(behavior) => Lowered::Behaved(behavior.wrap(inner, &config, &epoch)),
                None => Lowered::Correct(inner),
            }
        };
        let observer = Observer {
            node,
            incarnation,
            run: Arc::clone(&self.run),
            recorder: Arc::clone(&self.recorder),
            clock: self.clock,
            epoch,
            panic_at: self.panic_at,
        };
        let (links, mut linked) = oneshot::channel();
        let boot_panics = self.boot_panics;
        let transport = HarnessTransport::Link(Box::new(move |epoch| {
            assert!(!boot_panics, "a test fault in node {node}'s boot");
            let (handle, link) = Link::pair();
            assert!(
                links.send((link, epoch)).is_ok(),
                "the node thread holds the other end"
            );
            handle
        }));
        let options = HarnessOptions {
            wrap_router: |inner| Tap::new(lower(inner), observer),
            transport,
            wrap_stores: identity,
            clock: self.clock.node_clock(),
        };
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
            port: tokio::spawn(port.run().instrument(span)),
            booted,
        })
    }
}

async fn live(mut run: NodeRun) -> NodeEnd {
    let node = run.node;
    let mut end = NodeEnd::default();
    let mut changes = std::mem::take(&mut run.life.changes).into_iter();
    let mut carried = Carried::new(node);
    let mut incarnation = 0;
    let mut down = run.life.unborn;
    let mut down_since = down.then(Instant::now);
    loop {
        if down {
            let Some((at, Change::Restart(persist))) = changes.next() else {
                break;
            };
            let restart = run.instant(at);
            tokio::time::sleep_until(restart.into()).await;
            let missed = {
                let mut injections = run
                    .injections
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                injections.skip_before(restart);
                injections.ticks_before(restart)
            };
            down_ticks(&mut carried, node, missed, down_since.take());
            run.hub.skip_poisons_before(node, restart);
            match persist {
                Persist::Kept => {}
                Persist::Lost => {
                    files::remove(&run.dir, &files::LOGS);
                    run.recorder().persist_lost(incarnation + 1);
                }
                Persist::LedgerLost => files::remove(&run.dir, &[PersistLog::Ledger]),
                Persist::Torn { logs } => {
                    for log in logs {
                        if let Some(tear) = files::tear(&run.dir, log) {
                            run.recorder().tore(incarnation + 1, log, tear);
                        }
                    }
                }
            }
            run.recorder().restarted();
            incarnation += 1;
        }
        let up = match run.incarnate(incarnation, carried).await {
            Ok(up) => up,
            Err(failure) => {
                end.failures.push(failure);
                return end;
            }
        };
        end.boots.push((incarnation, up.booted));
        if incarnation > 0 {
            run.recorder().booted(incarnation, up.booted);
        }
        run.torn_tails(incarnation);
        let Up {
            node: mut future,
            writer_crash,
            port,
            ..
        } = up;
        let crash = changes.next().map(|(at, change)| {
            assert_eq!(change, Change::Crash, "node {node} restarted while up");
            run.instant(at)
        });
        let crashing = crash.is_some_and(|at| at < run.end);
        let stop = crash.filter(|_| crashing).unwrap_or(run.end);
        let ended_early = tokio::select! {
            () = &mut future => true,
            () = tokio::time::sleep_until(stop.into()) => false,
        };
        if crashing && !ended_early {
            run.hub.down(node);
            writer_crash.crash();
            down_since = Some(stop);
        }
        drop(future);
        let port = port.await;
        if writer_crash.join().is_err() {
            end.failures
                .push(NodeFailure::Host("its ledger writer panicked".to_owned()));
        }
        carried = match port {
            Ok(carried) => carried,
            Err(error) => {
                end.failures
                    .push(NodeFailure::Host(format!("its hub port failed: {error}")));
                return end;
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
        if !crashing {
            break;
        }
        carried.mover.down(node);
        run.recorder().crashed();
        down = true;
    }
    let missed = run
        .injections
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .ticks_before(run.end);
    down_ticks(&mut carried, node, missed, down_since);
    end.carried = Some((carried, incarnation));
    end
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
    let mut finality: Vec<i128> = settled
        .iter()
        .flat_map(|(recorder, _)| recorder.commits().iter())
        .map(|(slot, (.., at))| at.as_nanos() - (Offset::deadline(slot.0) - proposing).as_nanos())
        .collect();
    finality.sort_unstable();
    let percentile = |p: usize| {
        let at = finality.get(finality.len().saturating_sub(1) * p / 100);
        at.map_or("-".to_owned(), |nanos| {
            format!("{:?}", Offset::from_nanos(*nanos))
        })
    };
    println!(
        "  in-process host: wall {wall:?}, commit after its slot's proposals open: p50 {} p99 {}",
        percentile(50),
        percentile(99)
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
                let first_block_at = recorder
                    .blocks()
                    .keys()
                    .filter_map(|slot| recorder.block_time(*slot))
                    .filter(|at| at >= booted)
                    .min();
                let delay =
                    first_block_at.map(|at| Offset::from_nanos(at.as_nanos() - booted.as_nanos()));
                format!(
                    "incarnation {incarnation} booted at {booted:?}, first new block {delay:?} \
                     after boot"
                )
            })
            .collect();
        println!(
            "  node {node}: {}, cpu {:?}, frames sent {} received {}",
            boots.join("; "),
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
        oracle::Final,
        scenario::{Loses, Question, Stores},
        select::{Env, select},
    };

    fn faulted(faults: &Faults) -> Vec<String> {
        causes(&faulted_verdict(faults))
    }

    fn causes(verdict: &Verdict) -> Vec<String> {
        match &verdict.result {
            Final::Fail { causes } => causes.clone(),
            result => panic!("not a failure: {result}"),
        }
    }

    fn faulted_verdict(faults: &Faults) -> Verdict {
        let mut scenario = Scenario::new(Question::Runtime, 4)
            .seed(0x7E57)
            .slots(8)
            .scheme(Scheme::D33Secp);
        let needs = scenario.needs().expect("needs");
        let selection = select(needs, Env::default()).expect("in-process");
        run_with(&mut scenario, &selection, faults)
    }

    fn of_node(causes: &[String], node: u64) -> Vec<String> {
        let prefix = format!("node {node} failed: ");
        let of_node = causes
            .iter()
            .filter_map(|cause| cause.strip_prefix(&prefix));
        of_node.map(str::to_owned).collect()
    }

    #[test]
    fn a_genesis_lead_shorter_than_the_proposal_lead_fails_every_node() {
        let causes = faulted(&Faults {
            lead: Some(Duration::ZERO),
            ..Faults::default()
        });
        for node in 0..4 {
            let failures = of_node(&causes, node);
            assert!(
                failures
                    .iter()
                    .any(|failure| failure.ends_with("the genesis lead is too short")),
                "{causes:?}"
            );
        }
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
            ["panicked on thread node-1: a test fault in node 1's boot"],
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
            ["panicked on thread node-3: a test fault in node 3's hub port"],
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
        let run = RunLog::register(1, None).expect("in memory");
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
            Lifecycle::of(&needs, 3),
            Lifecycle {
                unborn: false,
                changes: vec![
                    (Offset::deadline(5), Change::Crash),
                    (Offset::deadline(30), kept)
                ],
            }
        );
        assert_eq!(
            Lifecycle::of(&needs, 1).changes,
            [
                (Offset::deadline(10), Change::Crash),
                (Offset::deadline(20), Change::Restart(Persist::Lost))
            ]
        );
        assert_eq!(Lifecycle::of(&needs, 0), Lifecycle::default());
    }
}
