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
    collections::{HashMap, VecDeque},
    env,
    ffi::OsStr,
    io::{self, BufRead, BufReader, Read, Write},
    net::{Ipv4Addr, SocketAddr},
    panic,
    path::PathBuf,
    process::{self, Child, ChildStdin, ExitStatus, Stdio},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use alloy_rlp::Decodable as _;
use bytes::Bytes;
use monad_pq_api::{
    CommitPath, Lanes, Metablock, Slot, Timestamp,
    chain_sync::{BlockEntry, ChainHash},
    network::WireInbound,
    transport::TransportOutput,
};
use monad_pq_net::{
    transport::{Link, NodeLink, TransportHandle, udp::UdpTransport},
    wire::WireMessage,
};
use monad_pq_node::{
    config::Config,
    harness::{Clock, HarnessTransport, run_node_with},
};
use rapidhash::v3::rapidhash_v3;
use rustix::{
    process::{Pid, Signal, getppid, set_parent_process_death_signal},
    time::{ClockId, clock_gettime},
};
use serde::{Deserialize, Serialize};
use tokio::{sync::oneshot, task::LocalSet};
use tracing::Instrument as _;

use crate::{
    behavior::{self, Fired},
    host, lock,
    observe::{self, ObservedBlock, RunLog, commit_path, path_name},
    offset::{Offset, WallClock},
    recorder::VoteKey,
    runner::{CHILD_ENV, DESCRIBE_ENV},
    scenario::{Needs, Scenario},
    tap::{Observer, Record},
    telemetry::{self, Canary, CanaryReport, Window},
};

const PROTO: u32 = 6;
const SPEC_VERSION: u32 = 4;
const MARKER: &str = "@pq-child@ ";
const TAIL: usize = 64;
const DRAIN_GRACE: Duration = Duration::from_secs(2);
const QUIESCE: Duration = Duration::from_secs(1);
pub(crate) const WORKERS: usize = 2;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ChildFaults {
    pub panic_at_ns: Option<i64>,
    pub exit_at_ns: Option<i64>,
    pub boot_panic: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_ready_delay_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boot_delay_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quiesce_delay_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tap_stall_at_ns: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tap_stall_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stall_every_slot_ms: Option<u64>,
}

impl ChildFaults {
    pub(crate) fn of_attempt(&self, attempt: u32) -> Self {
        match self.attempt {
            Some(scoped) if scoped != attempt => Self::default(),
            _ => self.clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ClockSample {
    pub now_ns: u64,
    pub monotonic_ns: u64,
}

impl ClockSample {
    fn take(clock: &Clock) -> Self {
        (0..5)
            .map(|_| {
                let before = monotonic_ns();
                let now = clock.now().as_nanos();
                let after = monotonic_ns();
                let sample = Self {
                    now_ns: u64::try_from(now).expect("a clock reading in u64 nanoseconds"),
                    monotonic_ns: before + (after - before) / 2,
                };
                (after - before, sample)
            })
            .min_by_key(|(gap, _)| *gap)
            .expect("at least one clock sample")
            .1
    }
}

fn monotonic_ns() -> u64 {
    let monotonic = clock_gettime(ClockId::Monotonic);
    u64::try_from(i128::from(monotonic.tv_sec) * 1_000_000_000 + i128::from(monotonic.tv_nsec))
        .expect("a monotonic reading in u64 nanoseconds")
}

fn in_child_frame(parent_ns: u64, parent: ClockSample, child: ClockSample) -> Timestamp {
    let elapsed = i128::from(child.monotonic_ns) - i128::from(parent.monotonic_ns);
    let skew = i128::from(child.now_ns) - (i128::from(parent.now_ns) + elapsed);
    let translated =
        u128::try_from(i128::from(parent_ns) + skew).expect("a translated timestamp is past 1970");
    Timestamp::from_nanos(translated)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Spec {
    pub spec_version: u32,
    pub test: String,
    pub node: u64,
    pub incarnation: u32,
    pub dir: PathBuf,
    pub addresses: Vec<SocketAddr>,
    pub seed: u64,
    pub needs: u64,
    pub parent: i32,
    #[serde(default)]
    pub faults: ChildFaults,
}

impl Spec {
    pub(crate) fn new(
        test: &str,
        needs: &Needs,
        node: u64,
        incarnation: u32,
        dir: PathBuf,
        addresses: Vec<SocketAddr>,
    ) -> Self {
        Self {
            spec_version: SPEC_VERSION,
            test: test.to_owned(),
            node,
            incarnation,
            dir,
            addresses,
            seed: needs.seed,
            needs: digest(needs),
            parent: i32::try_from(process::id()).expect("a pid"),
            faults: ChildFaults::default(),
        }
    }
}

fn digest(needs: &Needs) -> u64 {
    rapidhash_v3(&serde_json::to_vec(needs).expect("needs serialize"))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WireBlock {
    slot: u64,
    entries: String,
    proposals: Vec<Option<String>>,
    chain_hash: String,
    path: String,
}

impl WireBlock {
    fn of(entry: &BlockEntry, path: CommitPath) -> Self {
        Self {
            slot: entry.slot.0,
            entries: hex::encode(alloy_rlp::encode(&entry.entries)),
            proposals: entry
                .proposals
                .iter()
                .map(|proposal| proposal.as_ref().map(hex::encode))
                .collect(),
            chain_hash: hex::encode(entry.chain_hash.0),
            path: path_name(path).to_owned(),
        }
    }

    pub(crate) fn entry(&self) -> Result<(BlockEntry, CommitPath), String> {
        let proposals = self
            .proposals
            .iter()
            .map(|proposal| proposal.as_deref().map(unhex).transpose())
            .collect::<Result<Vec<Option<Bytes>>, String>>()?;
        let chain_hash = unhex(&self.chain_hash)?;
        let entry = BlockEntry {
            slot: Slot(self.slot),
            entries: metablock(&self.entries)?,
            proposals: Lanes::from_vec(proposals).ok_or("no proposal lanes")?,
            chain_hash: ChainHash(
                chain_hash[..]
                    .try_into()
                    .map_err(|_| "a chain hash of 32 bytes")?,
            ),
        };
        Ok((entry, path(&self.path)?))
    }
}

fn unhex(text: &str) -> Result<Bytes, String> {
    hex::decode(text)
        .map(Bytes::from)
        .map_err(|error| error.to_string())
}

pub(crate) fn metablock(text: &str) -> Result<Metablock, String> {
    Metablock::decode(&mut &unhex(text)?[..]).map_err(|error| error.to_string())
}

pub(crate) fn path(text: &str) -> Result<CommitPath, String> {
    commit_path(text).ok_or_else(|| format!("no commit path {text}"))
}

fn nanos(at: Offset) -> i64 {
    i64::try_from(at.as_nanos()).expect("an offset in i64 nanoseconds")
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub(crate) enum Event {
    Prepared {
        proto: u32,
        spec_version: u32,
    },
    Ready {
        bound: SocketAddr,
        bind_ms: f64,
    },
    Block {
        block: WireBlock,
        at_ns: i64,
    },
    Commit {
        slot: u64,
        metablock: String,
        path: String,
        at_ns: i64,
    },
    Anchor {
        slot: u64,
    },
    Vote {
        payload: String,
        at_ns: i64,
    },
    TornTail {
        file: String,
        dropped: u64,
    },
    DoubleVoted {
        op: usize,
        count: u64,
    },
    Accepted {
        op: usize,
    },
    Host {
        failure: String,
    },
    Flushed,
    Quiesced {
        votes: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        canary: Option<CanaryReport>,
    },
    Stopping,
    Ended,
    Panicked {
        thread: String,
        message: String,
        harness: bool,
    },
    Refused {
        reason: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
enum Command {
    Genesis {
        deadline_ns: u64,
        clock: ClockSample,
    },
    Flush,
    Quiesce,
    Stop,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Ready {
    pub bound: SocketAddr,
    pub bind: Duration,
    pub spawned_to_prepared: Option<Duration>,
    pub spawned_to_ready: Duration,
    pub received: Instant,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Exit {
    Stopped,
    StoppedBadly(String),
    Unresponsive,
    Killed,
    Early(String),
}

enum Line {
    Event(Event, Instant),
    Other(String),
}

pub(crate) struct Hosted {
    process: Child,
    stdin: Option<ChildStdin>,
    lines: mpsc::Receiver<Line>,
    tail: VecDeque<String>,
    early: Vec<Event>,
    spawned: Instant,
    prepared: Option<Instant>,
    killed: bool,
}

impl Hosted {
    pub(crate) fn spawn(spec: &Spec) -> io::Result<Self> {
        let mut command = process::Command::new(env::current_exe()?);
        command
            .args([
                "--exact",
                &spec.test,
                "--nocapture",
                "--test-threads",
                "1",
                "--include-ignored",
            ])
            .env(
                CHILD_ENV,
                serde_json::to_string(spec).expect("a spec serializes"),
            )
            .env_remove(DESCRIBE_ENV);
        Self::start(command, spec.node)
    }

    fn start(mut command: process::Command, node: u64) -> io::Result<Self> {
        let mut process = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()?;
        let spawned = Instant::now();
        let stdout = process.stdout.take().expect("piped");
        let (lines, received) = mpsc::channel();
        let reader = thread::Builder::new()
            .name(format!("pq-child-{node}"))
            .spawn(move || read_lines(stdout, &lines));
        if let Err(error) = reader {
            let _ = process.kill();
            let _ = process.wait();
            return Err(error);
        }
        Ok(Self {
            stdin: process.stdin.take(),
            process,
            lines: received,
            tail: VecDeque::new(),
            early: Vec::new(),
            spawned,
            prepared: None,
            killed: false,
        })
    }

    pub(crate) fn pid(&self) -> u32 {
        self.process.id()
    }

    fn line(&mut self, line: Line) -> Option<(Event, Instant)> {
        match line {
            Line::Event(event, received) => Some((event, received)),
            Line::Other(line) => {
                if self.tail.len() == TAIL {
                    self.tail.pop_front();
                }
                self.tail.push_back(line);
                None
            }
        }
    }

    fn tail(&self) -> String {
        self.tail.iter().cloned().collect::<Vec<_>>().join("\n")
    }

    fn next(&mut self, by: Instant) -> Option<(Event, Instant)> {
        loop {
            let left = by.saturating_duration_since(Instant::now());
            let line = self.lines.recv_timeout(left).ok()?;
            if let Some(event) = self.line(line) {
                return Some(event);
            }
        }
    }

    pub(crate) fn take(&mut self) -> Vec<Event> {
        let mut events = std::mem::take(&mut self.early);
        while let Ok(line) = self.lines.try_recv() {
            events.extend(self.line(line).map(|(event, _)| event));
        }
        events
    }

    fn handshake<T>(
        &mut self,
        what: &str,
        mut by: Instant,
        mut answer: impl FnMut(&mut Self, Event, Instant) -> Option<Result<T, String>>,
    ) -> Result<Option<T>, String> {
        let mut drained = false;
        loop {
            let Some((event, received)) = self.next(by) else {
                match self.exited() {
                    Some(status) if drained => {
                        return Err(format!(
                            "exited with {status} before {what}; its output ended with:\n{}",
                            self.tail()
                        ));
                    }
                    Some(_) => {
                        drained = true;
                        by = Instant::now() + DRAIN_GRACE;
                        continue;
                    }
                    None => return Ok(None),
                }
            };
            if let Event::Refused { reason } = event {
                return Err(format!("refused: {reason}"));
            }
            if let Some(answered) = answer(self, event, received) {
                return answered.map(Some);
            }
        }
    }

    pub(crate) fn prepared(&mut self, by: Instant) -> Result<Option<Duration>, String> {
        self.handshake("prepared", by, |hosted, event, received| match event {
            Event::Prepared {
                proto,
                spec_version,
            } if (proto, spec_version) != (PROTO, SPEC_VERSION) => Some(Err(format!(
                "speaks child protocol {proto} with spec version {spec_version}; this harness \
                 speaks {PROTO} with spec version {SPEC_VERSION}"
            ))),
            Event::Prepared { .. } => {
                hosted.prepared = Some(received);
                Some(Ok(received - hosted.spawned))
            }
            Event::Ready { .. } => Some(Err(format!(
                "reported ready before prepared: it speaks a child protocol before {PROTO}"
            ))),
            event => {
                hosted.early.push(event);
                None
            }
        })
    }

    pub(crate) fn genesis(&mut self, clock: &WallClock) -> io::Result<()> {
        self.command(Command::Genesis {
            deadline_ns: u64::try_from(clock.genesis_deadline().as_nanos())
                .expect("a genesis deadline in u64 nanoseconds"),
            clock: ClockSample::take(&clock.node_clock()),
        })
    }

    pub(crate) fn ready(&mut self, by: Instant) -> Result<Option<Ready>, String> {
        self.handshake("ready", by, |hosted, event, received| match event {
            Event::Ready { bound, bind_ms } => Some(Ok(Ready {
                bound,
                bind: Duration::from_secs_f64(bind_ms / 1e3),
                spawned_to_prepared: hosted.prepared.map(|prepared| prepared - hosted.spawned),
                spawned_to_ready: received - hosted.spawned,
                received,
            })),
            event => {
                hosted.early.push(event);
                None
            }
        })
    }

    fn command(&mut self, command: Command) -> io::Result<()> {
        let stdin = self
            .stdin
            .as_mut()
            .ok_or_else(|| io::Error::other("stdin closed"))?;
        let mut line = serde_json::to_string(&command).expect("a command serializes");
        line.push('\n');
        stdin.write_all(line.as_bytes())?;
        stdin.flush()
    }

    fn acknowledged(&mut self, by: Instant, ack: impl Fn(&Event) -> bool) -> bool {
        while let Some((event, _)) = self.next(by) {
            let acked = ack(&event);
            self.early.push(event);
            if acked {
                return true;
            }
        }
        false
    }

    pub(crate) fn flush(&mut self, by: Instant) -> bool {
        self.request_flush() && self.flushed(by)
    }

    pub(crate) fn request_flush(&mut self) -> bool {
        self.command(Command::Flush).is_ok()
    }

    pub(crate) fn flushed(&mut self, by: Instant) -> bool {
        self.acknowledged(by, |event| *event == Event::Flushed)
    }

    pub(crate) fn quiesce(&mut self) -> bool {
        self.command(Command::Quiesce).is_ok()
    }

    pub(crate) fn quiesced(&mut self, by: Instant) -> bool {
        self.acknowledged(by, |event| matches!(event, Event::Quiesced { .. }))
    }

    pub(crate) fn exited(&mut self) -> Option<ExitStatus> {
        self.process.try_wait().ok().flatten()
    }

    pub(crate) fn request_stop(&mut self) {
        if self.exited().is_none() {
            let _ = self.command(Command::Stop);
        }
        self.stdin = None;
    }

    pub(crate) fn stop(mut self, by: Instant) -> (Exit, Vec<Event>) {
        self.request_stop();
        let status = loop {
            match self.exited() {
                Some(status) => break Some(status),
                None if Instant::now() >= by => {
                    let _ = self.process.kill();
                    let _ = self.process.wait();
                    break None;
                }
                None => thread::sleep(Duration::from_millis(5)),
            }
        };
        let events = self.drain();
        let stopping = events.contains(&Event::Stopping);
        let exit = match status {
            None => Exit::Unresponsive,
            Some(status) if !stopping => Exit::Early(status.to_string()),
            Some(status) if status.success() => Exit::Stopped,
            Some(status) => Exit::StoppedBadly(status.to_string()),
        };
        (exit, events)
    }

    pub(crate) fn signal_kill(&mut self) {
        if !self.killed && self.exited().is_none() {
            self.killed = self.process.kill().is_ok();
        }
    }

    pub(crate) fn kill(mut self) -> (Exit, Vec<Event>) {
        self.signal_kill();
        let early = (!self.killed).then(|| self.exited()).flatten();
        let _ = self.process.wait();
        let exit = early.map_or(Exit::Killed, |status| Exit::Early(status.to_string()));
        (exit, self.drain())
    }

    fn drain(&mut self) -> Vec<Event> {
        let by = Instant::now() + DRAIN_GRACE;
        let mut events = std::mem::take(&mut self.early);
        while let Some((event, _)) = self.next(by) {
            events.push(event);
        }
        events
    }
}

impl Drop for Hosted {
    fn drop(&mut self) {
        if self.exited().is_none() {
            let _ = self.process.kill();
            let _ = self.process.wait();
        }
    }
}

fn read_lines(stdout: impl Read, lines: &mpsc::Sender<Line>) {
    let mut reader = BufReader::new(stdout);
    let mut buffer = Vec::new();
    loop {
        buffer.clear();
        match reader.read_until(b'\n', &mut buffer) {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
        let text = String::from_utf8_lossy(&buffer);
        let text = text.trim_end_matches(['\n', '\r']);
        let line = match text.find(MARKER) {
            Some(at) => {
                let event =
                    serde_json::from_str(&text[at + MARKER.len()..]).unwrap_or_else(|error| {
                        Event::Host {
                            failure: format!("an undecodable child event ({error}): {text}"),
                        }
                    });
                Line::Event(event, Instant::now())
            }
            None => Line::Other(text.to_owned()),
        };
        if lines.send(line).is_err() {
            return;
        }
    }
}

fn write_line(event: &Event) {
    let mut line = String::from(MARKER);
    line.push_str(&serde_json::to_string(event).expect("an event serializes"));
    line.push('\n');
    let mut out = io::stdout().lock();
    let _ = out.write_all(line.as_bytes());
    let _ = out.flush();
}

fn refuse(reason: String) -> ! {
    write_line(&Event::Refused { reason });
    process::exit(2)
}

enum Out {
    Event(Event),
    Block(ObservedBlock),
    Commit(Slot, Metablock, CommitPath, Offset),
    Vote(Vec<u8>, Offset),
    Sync(mpsc::SyncSender<()>),
    Quiesced(CanaryReport),
    Last,
}

fn write_out(out: mpsc::Receiver<Out>, mut tap_stall: Option<(Offset, Duration)>) {
    let mut votes = 0;
    for out in out {
        let event = match out {
            Out::Event(event) => event,
            Out::Quiesced(canary) => Event::Quiesced {
                votes,
                canary: Some(canary),
            },
            Out::Block(ObservedBlock { entry, path, at }) => Event::Block {
                block: WireBlock::of(&entry, path),
                at_ns: nanos(at),
            },
            Out::Commit(slot, metablock, path, at) => Event::Commit {
                slot: slot.0,
                metablock: hex::encode(alloy_rlp::encode(&metablock)),
                path: path_name(path).to_owned(),
                at_ns: nanos(at),
            },
            Out::Vote(payload, at) => {
                if let Some((_, stall)) = tap_stall.take_if(|(from, _)| at >= *from) {
                    thread::sleep(stall);
                }
                votes += 1;
                Event::Vote {
                    payload: hex::encode(payload),
                    at_ns: nanos(at),
                }
            }
            Out::Sync(synced) => {
                let _ = synced.try_send(());
                continue;
            }
            Out::Last => return,
        };
        write_line(&event);
    }
}

struct Stream {
    node: u64,
    run: Arc<RunLog>,
    order: Mutex<()>,
    out: mpsc::Sender<Out>,
    writer: Mutex<Option<JoinHandle<()>>>,
    double_vote: Option<Fired>,
    double_voted: AtomicU64,
    finished: AtomicBool,
}

impl Stream {
    fn new(
        node: u64,
        run: Arc<RunLog>,
        double_vote: Option<Fired>,
        tap_stall: Option<(Offset, Duration)>,
    ) -> Self {
        let (out, events) = mpsc::channel();
        let writer = thread::Builder::new()
            .name("pq-child-writer".to_owned())
            .spawn(move || observe::harness_code(|| write_out(events, tap_stall)))
            .unwrap_or_else(|error| refuse(format!("the event writer: {error}")));
        Self {
            node,
            run,
            order: Mutex::new(()),
            out,
            writer: Mutex::new(Some(writer)),
            double_vote,
            double_voted: AtomicU64::new(0),
            finished: AtomicBool::new(false),
        }
    }

    fn send(&self, out: Out) {
        observe::harness_code(|| {
            let _ = self.out.send(out);
        });
    }

    fn event(&self, event: Event) {
        self.send(Out::Event(event));
    }

    fn drain(&self) {
        observe::harness_code(|| self.drain_now());
    }

    fn drain_now(&self) {
        let _order = lock(&self.order);
        if let Some((op, fired)) = &self.double_vote {
            let fired = fired.load(Ordering::Relaxed);
            let reported = self.double_voted.swap(fired, Ordering::Relaxed);
            if fired > reported {
                self.event(Event::DoubleVoted {
                    op: *op,
                    count: fired - reported,
                });
            }
        }
        for block in self.run.take_blocks(self.node) {
            self.send(Out::Block(block));
        }
        for (file, dropped) in host::torn_tails(&self.run, self.node) {
            self.event(Event::TornTail { file, dropped });
        }
    }

    fn flush_before_abort(&self) {
        let (synced, flushed) = mpsc::sync_channel(1);
        self.send(Out::Sync(synced));
        let _ = flushed.recv_timeout(DRAIN_GRACE);
    }

    fn finish(&self) {
        self.drain();
        if !self.finished.swap(true, Ordering::Relaxed) {
            for failure in host::pairing_failures(&self.run, self.node) {
                self.event(Event::Host { failure });
            }
        }
    }

    fn quiesce(&self, canary: CanaryReport) {
        self.drain();
        if !self.finished.swap(true, Ordering::Relaxed) {
            for failure in host::mispairings(&self.run, self.node) {
                self.event(Event::Host { failure });
            }
        }
        self.send(Out::Quiesced(canary));
    }

    fn last(&self) -> ! {
        self.finish();
        self.send(Out::Last);
        let mut writer = lock(&self.writer);
        if let Some(writer) = writer.take() {
            let _ = writer.join();
        }
        let _out = io::stdout().lock();
        process::exit(0)
    }
}

impl Record for Stream {
    fn commit(&self, slot: Slot, metablock: &Metablock, path: CommitPath, at: Offset) {
        self.send(Out::Commit(slot, metablock.clone(), path, at));
    }

    fn anchor(&self, _: u32, slot: Slot) {
        self.event(Event::Anchor { slot: slot.0 });
    }

    fn vote_sent(&self, _: VoteKey, _: u32, bytes: &[u8], at: Offset) {
        self.send(Out::Vote(bytes.to_vec(), at));
    }

    fn routed(&self) {
        self.drain();
    }
}

type Injected = HashMap<(u64, u8), HashMap<Bytes, VecDeque<(Offset, usize)>>>;

fn injected_to(scenario: &Scenario, node: u64) -> Injected {
    let mut sorted: Vec<_> = (0..)
        .zip(scenario.injections())
        .flat_map(|(op, injections)| injections.iter().map(move |injection| (op, injection)))
        .filter(|(_, injection)| injection.to == node)
        .collect();
    sorted.sort_by_key(|(_, injection)| injection.at);
    let mut injected = Injected::new();
    for (op, injection) in sorted {
        let message = &injection.message;
        let payloads = injected
            .entry((injection.claimed, message.kind()))
            .or_default();
        let pending = payloads.entry(message.payload().clone()).or_default();
        pending.push_back((injection.at, op));
    }
    injected
}

fn accept(
    injected: &mut Injected,
    now: Offset,
    inbound: &WireInbound<WireMessage>,
) -> Option<usize> {
    let message = &inbound.message;
    let key = (u64::from(inbound.sender), message.kind());
    let payloads = injected.get_mut(&key)?;
    let pending = payloads.get_mut(message.payload())?;
    let (_, op) = pending.pop_front_if(|(at, _)| *at <= now)?;
    if pending.is_empty() {
        payloads.remove(message.payload());
        if payloads.is_empty() {
            injected.remove(&key);
        }
    }
    Some(op)
}

fn observed_udp(
    config: &Config,
    clock: WallClock,
    stream: Arc<Stream>,
    mut injected: Injected,
    bound: oneshot::Sender<SocketAddr>,
) -> HarnessTransport {
    let (id, peers) = (config.node.node_id, config.peers());
    HarnessTransport::Link(Box::new(move |epoch| {
        let (handle, mut node): (TransportHandle, NodeLink) = Link::pair();
        let relay = async move {
            let local = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
            let udp = UdpTransport::bind(id, local, peers, epoch)
                .await
                .unwrap_or_else(|error| refuse(format!("boot failed: {error}")));
            let address = udp
                .local_addr()
                .unwrap_or_else(|error| refuse(format!("boot failed: {error}")));
            let _ = bound.send(address);
            let (mut transport, link): (TransportHandle, NodeLink) = Link::pair();
            udp.spawn(link);
            let mut accepted = |output: &TransportOutput<WireMessage>| {
                let TransportOutput::FromWire(inbound) = output else {
                    return;
                };
                if let Some(op) = accept(&mut injected, clock.now(), inbound) {
                    stream.event(Event::Accepted { op });
                }
            };
            loop {
                tokio::select! {
                    input = node.recv() => {
                        let Some(input) = input else {
                            return;
                        };
                        transport.send(input);
                    }
                    output = transport.recv() => {
                        let Some(output) = output else {
                            return;
                        };
                        accepted(&output);
                        node.send(output);
                    }
                }
            }
        };
        tokio::spawn(observe::harness_future(relay).in_current_span());
        handle
    }))
}

fn watch_parent(parent: i32) {
    if let Err(error) = set_parent_process_death_signal(Some(Signal::KILL)) {
        refuse(format!("PR_SET_PDEATHSIG: {error}"));
    }
    if Pid::as_raw(getppid()) != parent {
        process::exit(1);
    }
}

fn await_genesis(node_clock: &Clock) -> (Timestamp, Instant) {
    let mut line = String::new();
    let read = io::stdin().lock().read_line(&mut line);
    let received = Instant::now();
    match read.map(|_| serde_json::from_str::<Command>(&line)) {
        Ok(Ok(Command::Genesis { deadline_ns, clock })) => (
            in_child_frame(deadline_ns, clock, ClockSample::take(node_clock)),
            received,
        ),
        Ok(Ok(command)) => refuse(format!("{command:?} before the genesis command")),
        Ok(Err(_)) if line.is_empty() => process::exit(0),
        Ok(Err(error)) => refuse(format!("an undecodable genesis command ({error}): {line}")),
        Err(error) => refuse(format!("stdin before genesis: {error}")),
    }
}

fn serve_commands(
    stream: &Stream,
    canary: &Canary,
    quiesce_delay: Option<Duration>,
    stop: oneshot::Sender<()>,
) {
    for line in io::stdin().lock().lines() {
        let Ok(line) = line else {
            break;
        };
        match serde_json::from_str(&line) {
            Ok(Command::Flush) => {
                stream.drain();
                stream.event(Event::Flushed);
            }
            Ok(Command::Quiesce) => {
                if let Some(delay) = quiesce_delay {
                    thread::sleep(delay);
                }
                stream.quiesce(canary.report());
            }
            Ok(Command::Stop) => {
                stream.event(Event::Stopping);
                break;
            }
            Ok(Command::Genesis { .. }) => stream.event(Event::Host {
                failure: "a second genesis command".to_owned(),
            }),
            Err(error) => stream.event(Event::Host {
                failure: format!("an undecodable command ({error}): {line}"),
            }),
        }
    }
    let _ = stop.send(());
}

pub(crate) fn host(mut scenario: Scenario, test: &str, spec: &OsStr) -> ! {
    observe::install_panic_hook();
    observe::abort_on_panic();
    let recorded = panic::take_hook();
    let streamed: Arc<OnceLock<Arc<Stream>>> = Arc::default();
    let flushed = Arc::clone(&streamed);
    panic::set_hook(Box::new(move |info| {
        if let Some(stream) = flushed.get() {
            stream.flush_before_abort();
        }
        write_line(&Event::Panicked {
            thread: thread::current().name().unwrap_or("<unnamed>").to_owned(),
            message: info.payload_as_str().unwrap_or("Box<dyn Any>").to_owned(),
            harness: observe::in_harness_code(),
        });
        recorded(info);
    }));
    let spec: Spec = spec
        .to_str()
        .ok_or_else(|| "not UTF-8".to_owned())
        .and_then(|spec| serde_json::from_str(spec).map_err(|error| error.to_string()))
        .unwrap_or_else(|error| refuse(format!("{CHILD_ENV} does not parse: {error}")));
    if spec.spec_version != SPEC_VERSION {
        refuse(format!(
            "spec version {} from the harness; this child reads {SPEC_VERSION}",
            spec.spec_version
        ));
    }
    if spec.test != test {
        refuse(format!("the spec is for {}, this is {test}", spec.test));
    }
    scenario.seed = spec.seed;
    let needs = scenario
        .needs()
        .unwrap_or_else(|refusal| refuse(refusal.to_string()));
    if digest(&needs) != spec.needs {
        refuse(format!(
            "the scenario value rebuilt to other needs (seed {}): it must not depend on \
             anything but its builder",
            needs.seed
        ));
    }
    watch_parent(spec.parent);
    assert!(
        observe::install(),
        "a hosted child needs the harness's tracing layer as the global subscriber"
    );
    let run = Arc::new(RunLog::register(needs.nodes));
    let (behaved, double_vote) = behavior::of_node(&scenario.behaviors, &needs, spec.node);
    let tap_stall = (spec.faults.tap_stall_at_ns)
        .zip(spec.faults.tap_stall_ms)
        .map(|(at, stall)| (Offset::from_nanos(at.into()), Duration::from_millis(stall)));
    let stream = Arc::new(Stream::new(
        spec.node,
        Arc::clone(&run),
        double_vote,
        tap_stall,
    ));
    let _ = streamed.set(Arc::clone(&stream));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(WORKERS)
        .enable_all()
        .build()
        .unwrap_or_else(|error| refuse(format!("the runtime: {error}")));
    stream.event(Event::Prepared {
        proto: PROTO,
        spec_version: SPEC_VERSION,
    });
    let node_clock = Clock::start();
    let (genesis, genesis_received) = await_genesis(&node_clock);
    let clock = WallClock::at_genesis(node_clock, genesis);
    if let Some(at) = spec.faults.exit_at_ns {
        let at = clock.instant_of(Offset::from_nanos(at.into()));
        thread::spawn(move || {
            thread::sleep(at.map_or(Duration::ZERO, |at| {
                at.saturating_duration_since(Instant::now())
            }));
            process::exit(0)
        });
    }
    let generator = scenario
        .config_gen(&needs)
        .addresses(spec.addresses.clone())
        .persist_under(&spec.dir)
        .genesis_deadline(genesis);
    let config = generator.node_incarnation(spec.node, spec.incarnation);
    let epoch = config
        .node
        .epoch_manager()
        .unwrap_or_else(|error| refuse(format!("boot failed: {error:?}")))
        .genesis();
    let observer = Observer {
        node: spec.node,
        incarnation: spec.incarnation,
        run: Arc::clone(&run),
        recorder: Arc::clone(&stream) as Arc<dyn Record>,
        clock,
        epoch,
        panic_at: spec
            .faults
            .panic_at_ns
            .map(|at| Offset::from_nanos(at.into())),
    };
    let served = Arc::clone(&stream);
    let (stop, stopped) = oneshot::channel();
    let injected = injected_to(&scenario, spec.node);
    let (bound, observed_bound) = oneshot::channel();
    let transport = match injected.is_empty() {
        true => HarnessTransport::Udp(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
        false => observed_udp(&config, clock, Arc::clone(&stream), injected, bound),
    };
    let options = host::options(
        generator.node_incarnation(spec.node, spec.incarnation),
        behaved,
        observer,
        transport,
    );
    let (boot_panic, id) = (spec.faults.boot_panic, spec.node);
    let ready_delay = spec
        .faults
        .restart_ready_delay_ms
        .filter(|_| spec.incarnation > 0)
        .map(Duration::from_millis);
    let boot_delay = spec
        .faults
        .boot_delay_ms
        .filter(|_| spec.incarnation == 0)
        .map(Duration::from_millis);
    let quiesce_delay = spec.faults.quiesce_delay_ms.map(Duration::from_millis);
    let window = Window::closed();
    let canary = Arc::new(Canary::new(clock, needs.run_end(), window.clone()));
    let local = LocalSet::new();
    telemetry::watch(
        &local,
        &canary,
        spec.faults.stall_every_slot_ms.map(Duration::from_millis),
    );
    let node = async move {
        assert!(!boot_panic, "a test fault in node {id}'s boot");
        if let Some(delay) = boot_delay {
            tokio::time::sleep(delay).await;
        }
        let harnessed = run_node_with(config, options)
            .await
            .unwrap_or_else(|error| refuse(format!("boot failed: {error}")));
        window.open_after(clock.now());
        let bound = match harnessed.bound {
            Some(bound) => bound,
            None => observed_bound
                .await
                .unwrap_or_else(|_| refuse("the observed transport never bound".to_owned())),
        };
        if let Some(delay) = ready_delay {
            tokio::time::sleep(delay).await;
        }
        served.event(Event::Ready {
            bound,
            bind_ms: genesis_received.elapsed().as_secs_f64() * 1e3,
        });
        let reported = Arc::clone(&canary);
        thread::spawn(move || {
            observe::harness_code(|| serve_commands(&served, &reported, quiesce_delay, stop));
        });
        let _writer_crash = harnessed.writer_crash;
        tokio::select! {
            () = harnessed.node => true,
            _ = stopped => false,
        }
    };
    let ended = runtime.block_on(local.run_until(node.instrument(run.span())));
    runtime.shutdown_timeout(QUIESCE);
    if ended {
        stream.event(Event::Ended);
    }
    stream.last()
}

#[cfg(test)]
mod tests {
    use std::net::UdpSocket;

    use monad_pq_api::{Entry, da::Scheme};

    use super::*;
    use crate::{files::RunDir, scenario::Question, select::Backend};

    const HOSTED: &str = "child::tests::hosted";

    fn hosted_scenario() -> Scenario {
        Scenario::new(Question::Runtime, 4)
            .seed(0xC417)
            .slots(20)
            .scheme(Scheme::D33LeanSig)
            .pin(Backend::Udp)
    }

    #[test]
    #[ignore = "the body of a hosted child, run by the tests below"]
    fn hosted() {
        crate::runner::run(hosted_scenario);
    }

    struct Harness {
        _dir: RunDir,
        _peers: Vec<UdpSocket>,
        spec: Spec,
        lead: Duration,
    }

    impl Harness {
        fn launch(&self) -> Hosted {
            let mut child = Hosted::spawn(&self.spec).expect("spawned");
            child
                .prepared(deadline())
                .expect("prepared")
                .expect("in time");
            let clock = WallClock::genesis_after(Clock::start(), self.lead);
            child.genesis(&clock).expect("genesis sent");
            child
        }
    }

    fn harness(lead: Duration) -> Harness {
        let dir = RunDir::new();
        let peers: Vec<UdpSocket> = (0..4)
            .map(|_| UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("bound"))
            .collect();
        let addresses = peers
            .iter()
            .map(|peer| peer.local_addr().expect("an address"))
            .collect();
        let needs = hosted_scenario().needs().expect("needs");
        let spec = Spec::new(HOSTED, &needs, 0, 0, dir.path().to_path_buf(), addresses);
        Harness {
            _dir: dir,
            _peers: peers,
            spec,
            lead,
        }
    }

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(30)
    }

    fn fake(script: &str) -> Hosted {
        let mut command = process::Command::new("sh");
        command.args(["-c", script]);
        Hosted::start(command, 0).expect("spawned")
    }

    fn wait_exit(child: &mut Hosted) {
        let by = deadline();
        while child.exited().is_none() && Instant::now() < by {
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn a_hosted_child_reports_ready_flushes_and_stops_cleanly() {
        let harness = harness(Duration::from_millis(300));
        let mut child = harness.launch();
        let ready = child.ready(deadline()).expect("ready").expect("in time");
        assert_eq!(ready.bound.ip(), Ipv4Addr::LOCALHOST);
        assert_ne!(ready.bound.port(), 0);
        assert!(ready.bind > Duration::ZERO, "{ready:?}");
        assert!(
            ready
                .spawned_to_prepared
                .is_some_and(|prepared| prepared < ready.spawned_to_ready),
            "{ready:?}"
        );
        thread::sleep(Duration::from_millis(1_000));
        assert!(child.flush(deadline()));
        assert!(child.exited().is_none());
        let (exit, events) = child.stop(deadline());
        assert_eq!(exit, Exit::Stopped);
        let hosts: Vec<&Event> = events
            .iter()
            .filter(|event| matches!(event, Event::Host { .. }))
            .collect();
        assert!(hosts.is_empty(), "{hosts:?}");
    }

    #[test]
    fn a_quiesced_child_acks_with_the_votes_it_streamed_and_is_killed_not_stopped() {
        let harness = harness(Duration::from_millis(300));
        let mut child = harness.launch();
        child.ready(deadline()).expect("ready").expect("in time");
        thread::sleep(Duration::from_millis(1_000));
        assert!(child.quiesce());
        assert!(child.quiesced(deadline()));
        assert!(child.exited().is_none());
        let (exit, events) = child.kill();
        assert_eq!(exit, Exit::Killed);
        let acked = events
            .iter()
            .position(|event| matches!(event, Event::Quiesced { .. }))
            .expect("a quiesce ack");
        let streamed = events[..acked]
            .iter()
            .filter(|event| matches!(event, Event::Vote { .. }))
            .count();
        assert!(streamed > 0, "{events:?}");
        let Event::Quiesced { votes, canary } = &events[acked] else {
            panic!("not a quiesce ack: {:?}", events[acked]);
        };
        assert_eq!(*votes, u64::try_from(streamed).expect("a count"));
        assert!(canary.is_some(), "{events:?}");
        assert!(!events.contains(&Event::Stopping), "{events:?}");
    }

    #[test]
    fn a_child_that_never_acks_the_quiesce_is_not_quiesced_and_is_killed() {
        let mut child = fake("exec sleep 30");
        assert!(child.quiesce());
        assert!(!child.quiesced(Instant::now() + Duration::from_millis(200)));
        let (exit, _) = child.kill();
        assert_eq!(exit, Exit::Killed);
    }

    #[test]
    fn a_hosted_child_that_exits_before_stop_ends_early() {
        let mut harness = harness(Duration::from_millis(300));
        harness.spec.faults.exit_at_ns = Some(nanos(Offset::deadline(2)));
        let mut child = harness.launch();
        child.ready(deadline()).expect("ready").expect("in time");
        wait_exit(&mut child);
        let (exit, _) = child.stop(deadline());
        assert_eq!(exit, Exit::Early("exit status: 0".to_owned()));
    }

    #[test]
    fn a_hosted_child_panic_is_reported_then_aborts() {
        let mut harness = harness(Duration::from_millis(300));
        harness.spec.faults.panic_at_ns = Some(nanos(Offset::deadline(2)));
        let mut child = harness.launch();
        child.ready(deadline()).expect("ready").expect("in time");
        wait_exit(&mut child);
        let (exit, events) = child.stop(deadline());
        let Exit::Early(status) = exit else {
            panic!("{exit:?}");
        };
        assert!(status.contains("SIGABRT"), "{status}");
        let panics: Vec<&Event> = events
            .iter()
            .filter(|event| matches!(event, Event::Panicked { .. }))
            .collect();
        assert_eq!(panics.len(), 1, "{events:?}");
        let panicked = events
            .iter()
            .position(|event| matches!(event, Event::Panicked { .. }))
            .expect("a panic");
        assert!(
            events[..panicked]
                .iter()
                .any(|event| matches!(event, Event::Vote { .. })),
            "{events:?}"
        );
        let Event::Panicked { message, .. } = panics[0] else {
            unreachable!()
        };
        assert_eq!(message, "a test fault in node 0's router");
    }

    #[test]
    fn a_hosted_child_refuses_another_spec_version_and_other_needs() {
        let mut harness = harness(Duration::from_secs(1));
        harness.spec.spec_version = SPEC_VERSION + 1;
        let mut child = Hosted::spawn(&harness.spec).expect("spawned");
        let error = child.prepared(deadline()).expect_err("refused");
        assert!(
            error.contains(&format!(
                "spec version {} from the harness",
                SPEC_VERSION + 1
            )),
            "{error}"
        );
        let mut harness = self::harness(Duration::from_secs(1));
        harness.spec.needs ^= 1;
        let mut child = Hosted::spawn(&harness.spec).expect("spawned");
        let error = child.prepared(deadline()).expect_err("refused");
        assert!(error.contains("rebuilt to other needs"), "{error}");
    }

    #[test]
    fn a_hosted_child_exits_when_its_stdin_closes() {
        let harness = harness(Duration::from_secs(1));
        let mut child = harness.launch();
        child.ready(deadline()).expect("ready").expect("in time");
        child.stdin = None;
        wait_exit(&mut child);
        assert!(child.exited().is_some_and(|status| status.success()));
    }

    #[test]
    fn another_protocol_in_prepared_is_refused_by_the_harness() {
        let mut child = fake(
            "echo '@pq-child@ {\"event\":\"prepared\",\"proto\":9,\"spec_version\":1}'; \
             exec sleep 30",
        );
        let error = child.prepared(deadline()).expect_err("refused");
        assert_eq!(
            error,
            format!(
                "speaks child protocol 9 with spec version 1; this harness speaks {PROTO} with \
                 spec version {SPEC_VERSION}"
            )
        );
    }

    #[test]
    fn a_protocol_4_child_that_binds_before_genesis_is_refused() {
        let mut child = fake(
            "echo '@pq-child@ {\"event\":\"ready\",\"proto\":4,\"spec_version\":3,\
             \"bound\":\"127.0.0.1:1\",\"bind_ms\":0.5}'; exec sleep 30",
        );
        let error = child.prepared(deadline()).expect_err("refused");
        assert_eq!(
            error,
            format!("reported ready before prepared: it speaks a child protocol before {PROTO}")
        );
    }

    #[test]
    fn a_child_waits_for_genesis_before_it_binds() {
        let harness = harness(Duration::from_millis(300));
        let mut child = Hosted::spawn(&harness.spec).expect("spawned");
        child
            .prepared(deadline())
            .expect("prepared")
            .expect("in time");
        let by = Instant::now() + Duration::from_millis(500);
        assert_eq!(child.ready(by), Ok(None));
        let clock = WallClock::genesis_after(Clock::start(), harness.lead);
        child.genesis(&clock).expect("genesis sent");
        child.ready(deadline()).expect("ready").expect("in time");
    }

    #[test]
    fn a_child_not_ready_by_the_deadline_is_not_ready_yet() {
        let mut child = fake("exec sleep 30");
        let by = Instant::now() + Duration::from_millis(100);
        assert_eq!(child.ready(by), Ok(None));
        let (exit, _) = child.kill();
        assert_eq!(exit, Exit::Killed);
    }

    #[test]
    fn a_ready_line_still_in_flight_when_the_child_exits_is_ready() {
        let mut child = fake(
            "(sleep 0.3; echo '@pq-child@ {\"event\":\"ready\",\"bound\":\"127.0.0.1:1\",\
             \"bind_ms\":0.5}') & exit 0",
        );
        wait_exit(&mut child);
        let ready = child
            .ready(Instant::now())
            .expect("ready")
            .expect("drained");
        assert_eq!(ready.bound, SocketAddr::from((Ipv4Addr::LOCALHOST, 1)));
    }

    #[test]
    fn a_child_that_ignores_stop_is_killed_as_unresponsive() {
        let child = fake("exec sleep 30");
        let (exit, _) = child.stop(Instant::now() + Duration::from_millis(200));
        assert_eq!(exit, Exit::Unresponsive);
    }

    #[test]
    fn an_acknowledged_stop_that_exits_nonzero_stopped_badly() {
        let child = fake("read line; echo '@pq-child@ {\"event\":\"stopping\"}'; exit 3");
        let (exit, events) = child.stop(deadline());
        assert_eq!(exit, Exit::StoppedBadly("exit status: 3".to_owned()));
        assert_eq!(events, [Event::Stopping]);
    }

    #[test]
    fn an_exit_without_acknowledging_stop_is_early() {
        let child = fake("read line; exit 0");
        let (exit, _) = child.stop(deadline());
        assert_eq!(exit, Exit::Early("exit status: 0".to_owned()));
    }

    #[test]
    fn an_undecodable_event_line_is_a_host_event() {
        let mut child = fake("echo 'test x ... @pq-child@ {nope'; echo 'libtest noise'");
        wait_exit(&mut child);
        let (_, events) = child.kill();
        let [Event::Host { failure }] = &events[..] else {
            panic!("{events:?}");
        };
        assert!(
            failure.starts_with("an undecodable child event (") && failure.ends_with("{nope"),
            "{failure}"
        );
    }

    #[test]
    fn an_exited_child_is_drained_to_its_end() {
        let mut child = fake(
            "i=0; while [ $i -lt 2000 ]; do i=$((i+1)); \
             echo \"@pq-child@ {\\\"event\\\":\\\"anchor\\\",\\\"slot\\\":$i}\"; done",
        );
        wait_exit(&mut child);
        let (exit, events) = child.kill();
        assert_eq!(exit, Exit::Early("exit status: 0".to_owned()));
        assert_eq!(events.len(), 2000);
        assert_eq!(events[1999], Event::Anchor { slot: 2000 });
    }

    #[test]
    fn genesis_shifts_by_the_skew_between_the_clocks() {
        let parent = ClockSample {
            now_ns: 1_000_000,
            monotonic_ns: 50_000,
        };
        let ahead = ClockSample {
            now_ns: 1_000_000 + 2_000 + 300,
            monotonic_ns: 52_000,
        };
        let behind = ClockSample {
            now_ns: 1_000_000 + 2_000 - 700,
            monotonic_ns: 52_000,
        };
        let agrees = ClockSample {
            now_ns: 1_002_000,
            monotonic_ns: 52_000,
        };
        assert_eq!(
            in_child_frame(5_000_000, parent, ahead),
            Timestamp::from_nanos(5_000_300)
        );
        assert_eq!(
            in_child_frame(5_000_000, parent, behind),
            Timestamp::from_nanos(4_999_300)
        );
        assert_eq!(
            in_child_frame(5_000_000, parent, agrees),
            Timestamp::from_nanos(5_000_000)
        );
    }

    #[test]
    fn the_protocol_lines_are_stable() {
        let spec = Spec {
            spec_version: 4,
            test: "a::test".to_owned(),
            node: 2,
            incarnation: 1,
            dir: PathBuf::from("/run/dir"),
            addresses: vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 9))],
            seed: 13,
            needs: 3,
            parent: 42,
            faults: ChildFaults::default(),
        };
        assert_eq!(
            serde_json::to_string(&spec).expect("serialized"),
            "{\"spec_version\":4,\"test\":\"a::test\",\"node\":2,\"incarnation\":1,\
             \"dir\":\"/run/dir\",\"addresses\":[\"127.0.0.1:9\"],\"seed\":13,\
             \"needs\":3,\"parent\":42,\"faults\":{\"panic_at_ns\":null,\"exit_at_ns\":null,\
             \"boot_panic\":false}}"
        );
        let lines = [
            (
                Event::Prepared {
                    proto: 6,
                    spec_version: 4,
                },
                "{\"event\":\"prepared\",\"proto\":6,\"spec_version\":4}",
            ),
            (
                Event::Ready {
                    bound: SocketAddr::from((Ipv4Addr::LOCALHOST, 9)),
                    bind_ms: 0.5,
                },
                "{\"event\":\"ready\",\"bound\":\"127.0.0.1:9\",\"bind_ms\":0.5}",
            ),
            (
                Event::Commit {
                    slot: 3,
                    metablock: "c180".to_owned(),
                    path: "Fast".to_owned(),
                    at_ns: -5,
                },
                "{\"event\":\"commit\",\"slot\":3,\"metablock\":\"c180\",\"path\":\"Fast\",\
                 \"at_ns\":-5}",
            ),
            (
                Event::DoubleVoted { op: 1, count: 2 },
                "{\"event\":\"double_voted\",\"op\":1,\"count\":2}",
            ),
            (
                Event::Quiesced {
                    votes: 3,
                    canary: None,
                },
                "{\"event\":\"quiesced\",\"votes\":3}",
            ),
            (
                Event::Quiesced {
                    votes: 3,
                    canary: Some(CanaryReport {
                        ticks: 4,
                        span_ms: 7,
                        p99_ns: 5,
                        max_ns: 6,
                    }),
                },
                "{\"event\":\"quiesced\",\"votes\":3,\"canary\":{\"ticks\":4,\"span_ms\":7,\
                 \"p99_ns\":5,\"max_ns\":6}}",
            ),
            (Event::Stopping, "{\"event\":\"stopping\"}"),
            (
                Event::Panicked {
                    thread: "t".to_owned(),
                    message: "m".to_owned(),
                    harness: true,
                },
                "{\"event\":\"panicked\",\"thread\":\"t\",\"message\":\"m\",\"harness\":true}",
            ),
        ];
        for (event, line) in lines {
            assert_eq!(serde_json::to_string(&event).expect("serialized"), line);
            assert_eq!(serde_json::from_str::<Event>(line).expect("parsed"), event);
        }
        assert_eq!(
            serde_json::to_string(&Command::Stop).expect("serialized"),
            "{\"command\":\"stop\"}"
        );
        assert_eq!(
            serde_json::to_string(&Command::Flush).expect("serialized"),
            "{\"command\":\"flush\"}"
        );
        assert_eq!(
            serde_json::to_string(&Command::Quiesce).expect("serialized"),
            "{\"command\":\"quiesce\"}"
        );
        let genesis = Command::Genesis {
            deadline_ns: 7,
            clock: ClockSample {
                now_ns: 5,
                monotonic_ns: 11,
            },
        };
        assert_eq!(
            serde_json::to_string(&genesis).expect("serialized"),
            "{\"command\":\"genesis\",\"deadline_ns\":7,\"clock\":{\"now_ns\":5,\
             \"monotonic_ns\":11}}"
        );
    }

    #[test]
    fn a_block_round_trips_through_its_wire_form() {
        let entry = BlockEntry {
            slot: Slot(3),
            entries: Lanes::from_vec(vec![Entry::Excluded, Entry::Excluded]).expect("lanes"),
            proposals: Lanes::from_vec(vec![Some(Bytes::from_static(b"tx")), None]).expect("lanes"),
            chain_hash: ChainHash([7; 32]),
        };
        let block = WireBlock::of(&entry, CommitPath::Coda);
        let line = serde_json::to_string(&block).expect("serialized");
        let block: WireBlock = serde_json::from_str(&line).expect("parsed");
        assert_eq!(block.entry(), Ok((entry.clone(), CommitPath::Coda)));
        let encoded = hex::encode(alloy_rlp::encode(&entry.entries));
        assert_eq!(metablock(&encoded), Ok(entry.entries));
        assert_eq!(path("HaltingGadget"), Ok(CommitPath::HaltingGadget));
        assert!(path("Slow").is_err());
    }
}
