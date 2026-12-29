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
    collections::{BTreeMap, BTreeSet, VecDeque},
    io, mem,
    net::{Ipv4Addr, SocketAddr, UdpSocket as StdUdpSocket},
    sync::{Arc, Mutex, MutexGuard},
    thread::JoinHandle,
    time::{Duration, Instant},
};

use alloy_rlp::Decodable as _;
use bytes::Bytes;
use hdrhistogram::Histogram;
use monad_pq_api::{NodeId, Slot};
use monad_pq_cadence::CadenceWireMsg;
use monad_pq_net::wire::{
    CADENCE, CHAIN_SYNC, CHUNK, Frame, MAX_FRAME_LEN, PULL, SIGNED_HEADER, STATE_SYNC, TX,
    WireMessage, decode_any_frame,
};
use tokio::{
    net::UdpSocket,
    sync::{Notify, oneshot},
};

use crate::{
    host::{Releaser, Releases, Unreleased, hold_histogram, release_until},
    offset::Offset,
    recorder::{Recorder, VoteKey, cadence_vote_key},
    rules::{
        Armed, Board, Count, Decision, Engine, Fate, FragmentHeader, Framing, Held, LiveBoard,
        Trigger, View,
    },
    sim::{cadence_kind, cadence_slot, wire_kind},
};

const MAX_PER_WAKE: u64 = 64;
const MAX_RECV_ERRORS: u32 = 64;
const PENDING_TTL: Duration = Duration::from_secs(1);
const MAX_PENDING: usize = 4096;
#[cfg(target_os = "linux")]
const UDP_TABLE_READS: usize = 3;

pub type CountKey = (u64, u32);

pub(crate) type MuxRules = Arc<[Armed<()>]>;

const CADENCE_KINDS: [&str; 8] = [
    "vote",
    "path-vote",
    "finalized",
    "coda-prepare",
    "coda-vote1",
    "coda-vote2",
    "coda-echo",
    "cadence-malformed",
];
const CHAIN_SYNC_KINDS: [&str; 6] = [
    "chain-vote",
    "proposal-req",
    "proposal-resp",
    "metablock-req",
    "metablock-resp",
    "chain-sync-malformed",
];
const STATE_SYNC_KINDS: [&str; 4] = [
    "state-vote",
    "state-req",
    "state-resp",
    "state-sync-malformed",
];
pub(crate) const FRAGMENTED_KINDS: [&str; 3] = ["proposal-resp", "metablock-resp", "state-resp"];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub forwarded: u64,
    pub delivered: u64,
    pub send_failed: u64,
    pub unparsed: u64,
    pub late_from_down: u64,
    pub claimed_other: u64,
    pub cadence_undecoded: u64,
    pub cadence_fragments: u64,
    pub held_until_up: u64,
    pub copies: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ToDown {
    pub scheduled: u64,
    pub before_end: u64,
    pub after_end: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SentVote {
    pub key: VoteKey,
    pub incarnation: u32,
    pub bytes: Bytes,
    pub at: Offset,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reused {
    pub node: u64,
    pub incarnation: u32,
    pub owner: (u64, u32),
}

pub struct MuxReport {
    pub counts: BTreeMap<CountKey, Counts>,
    pub to_down: BTreeMap<u64, ToDown>,
    pub foreign: u64,
    pub foreign_by_node: BTreeMap<u64, u64>,
    pub held: Histogram<u64>,
    pub after_quiesce: u64,
    pub recv_errors: u64,
    pub relay_errors: BTreeMap<u64, String>,
    pub kernel_drops: Vec<Option<u64>>,
    pub max_per_wake: u64,
    pub hold: Histogram<u64>,
    pub votes: BTreeMap<u64, Vec<SentVote>>,
    pub reused: Vec<Reused>,
    pub(crate) wire: Vec<Count>,
    pub(crate) possibly_missed: Vec<u64>,
    pub(crate) releases: Option<Result<Releases, String>>,
    pub(crate) unreleased: Unreleased,
    pub released_after_origin_down: u64,
}

impl MuxReport {
    pub fn record_votes(&self, node: u64, recorder: &mut Recorder) {
        for vote in self.votes.get(&node).into_iter().flatten() {
            recorder.vote_sent(vote.key, vote.incarnation, &vote.bytes, vote.at);
        }
    }
}

#[cfg(target_os = "linux")]
pub fn udp_drops(address: SocketAddr) -> Option<u64> {
    (0..UDP_TABLE_READS).find_map(|_| udp_drops_once(address))
}

#[cfg(target_os = "linux")]
fn udp_drops_once(address: SocketAddr) -> Option<u64> {
    let table = match address {
        SocketAddr::V4(_) => "/proc/net/udp",
        SocketAddr::V6(_) => "/proc/net/udp6",
    };
    let table = std::fs::read_to_string(table).ok()?;
    table.lines().skip(1).find_map(|line| {
        let fields: Vec<&str> = line.split_whitespace().collect();
        let local = proc_address(fields.get(1)?)?;
        let same = local.ip() == address.ip() && local.port() == address.port();
        same.then(|| fields.last()?.parse().ok()).flatten()
    })
}

#[cfg(not(target_os = "linux"))]
pub fn udp_drops(_address: SocketAddr) -> Option<u64> {
    None
}

#[cfg(target_os = "linux")]
fn proc_address(field: &str) -> Option<SocketAddr> {
    let (ip, port) = field.split_once(':')?;
    let port = u16::from_str_radix(port, 16).ok()?;
    let mut octets = Vec::new();
    for word in 0..ip.len() / 8 {
        let word = u32::from_str_radix(ip.get(word * 8..word * 8 + 8)?, 16).ok()?;
        octets.extend(word.to_ne_bytes());
    }
    let ip: std::net::IpAddr = match octets.len() {
        4 => <[u8; 4]>::try_from(octets).ok()?.into(),
        16 => <[u8; 16]>::try_from(octets).ok()?.into(),
        _ => return None,
    };
    Some(SocketAddr::new(ip, port))
}

type Clock = Arc<dyn Fn() -> Offset + Send + Sync>;

type Ended = (BTreeMap<u64, String>, Vec<Option<u64>>);

type ReleaseThread = (oneshot::Sender<()>, JoinHandle<Option<Releases>>);

struct Unbound {
    from: SocketAddr,
    to: u64,
    datagram: Vec<u8>,
    received: Instant,
}

struct Delayed {
    origin: (u64, u32),
    to: u64,
    datagram: Vec<u8>,
    copy: bool,
    pushed: Instant,
}

impl Delayed {
    fn new(origin: (u64, u32), to: u64, datagram: &[u8], copy: bool) -> Self {
        Self {
            origin,
            to,
            datagram: datagram.to_vec(),
            copy,
            pushed: Instant::now(),
        }
    }
}

enum Target {
    Frozen,
    Unbound,
    To(u32, SocketAddr),
}

struct Seen {
    frame: Frame,
    cadence: Option<&'static str>,
    slot: Option<Slot>,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct MessageTo {
    origin: u64,
    incarnation: u32,
    msg_id: u64,
    dst: u64,
}

#[derive(Default)]
struct FirstFragments {
    first: BTreeMap<MessageTo, Offset>,
    order: VecDeque<(Offset, MessageTo)>,
}

impl FirstFragments {
    fn first(&mut self, message: MessageTo, at: Offset) -> Offset {
        while let Some((_, oldest)) = self
            .order
            .pop_front_if(|(seen, _)| at.since(*seen) >= PENDING_TTL)
        {
            self.first.remove(&oldest);
        }
        if let Some(first) = self.first.get(&message) {
            return *first;
        }
        if self.order.len() >= MAX_PENDING
            && let Some((_, oldest)) = self.order.pop_front()
        {
            self.first.remove(&oldest);
        }
        self.first.insert(message, at);
        self.order.push_back((at, message));
        at
    }
}

fn fragment_family(inner_kind: u8) -> &'static [&'static str] {
    match inner_kind {
        CADENCE => &CADENCE_KINDS,
        CHAIN_SYNC => &CHAIN_SYNC_KINDS,
        STATE_SYNC => &STATE_SYNC_KINDS,
        _ => &[],
    }
}

fn fragment_kind(inner_kind: u8) -> &'static str {
    match inner_kind {
        CADENCE => "cadence-fragment",
        SIGNED_HEADER => "da-signed-header",
        CHUNK => "da-chunk",
        PULL => "da-pull",
        TX => "tx",
        CHAIN_SYNC => "chain-sync-fragment",
        STATE_SYNC => "state-sync-fragment",
        _ => "fragment",
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct MuxFaults {
    pub observe_delay: Option<(u64, Duration)>,
}

type Vote = (VoteKey, u32, Bytes);

struct State {
    frozen: bool,
    faults: MuxFaults,
    deferred: Vec<(Instant, u64, Vote, Offset)>,
    senders: Vec<StdUdpSocket>,
    pending: VecDeque<Unbound>,
    known: BTreeMap<SocketAddr, u64>,
    unclaimed: BTreeMap<SocketAddr, u64>,
    held: Histogram<u64>,
    end: Instant,
    now: Clock,
    bound: BTreeMap<u64, (u32, SocketAddr)>,
    live: BTreeMap<SocketAddr, (u64, u32)>,
    retired: BTreeMap<SocketAddr, (u64, u32)>,
    scheduled_down: BTreeSet<u64>,
    reused: Vec<Reused>,
    counts: BTreeMap<CountKey, Counts>,
    to_down: BTreeMap<u64, ToDown>,
    foreign: u64,
    after_quiesce: u64,
    recv_errors: u64,
    max_per_wake: u64,
    hold: Histogram<u64>,
    votes: BTreeMap<u64, BTreeMap<Vote, Offset>>,
    wire: Engine<()>,
    fragments: FirstFragments,
    possibly_missed: Vec<u64>,
    queued: Arc<Mutex<Held<Delayed>>>,
    board: Arc<LiveBoard>,
    changed: Arc<Notify>,
    released_after_origin_down: u64,
}

impl State {
    fn record_vote(&mut self, origin: u64, vote: Vote, at: Offset) {
        match self.faults.observe_delay {
            Some((node, delay)) if node == origin => {
                self.deferred
                    .push((Instant::now() + delay, origin, vote, at));
            }
            _ => {
                let sent = self.votes.entry(origin).or_default();
                sent.entry(vote).or_insert(at);
            }
        }
    }

    fn surface_deferred(&mut self) {
        let now = Instant::now();
        let (due, later) = mem::take(&mut self.deferred)
            .into_iter()
            .partition(|(visible, ..)| *visible <= now);
        self.deferred = later;
        for (_, origin, vote, at) in due {
            let sent: &mut BTreeMap<Vote, Offset> = self.votes.entry(origin).or_default();
            sent.entry(vote).or_insert(at);
        }
    }

    fn counts(&mut self, node: u64, incarnation: u32) -> &mut Counts {
        self.counts.entry((node, incarnation)).or_default()
    }

    fn retire(&mut self, node: u64) {
        if let Some((incarnation, address)) = self.bound.remove(&node) {
            self.live.remove(&address);
            self.retired.insert(address, (node, incarnation));
        }
    }

    fn unclaimed(&mut self, from: SocketAddr) {
        self.foreign += 1;
        *self.unclaimed.entry(from).or_default() += 1;
    }

    fn expire(&mut self, older_than: Duration) {
        while let Some(pending) = self
            .pending
            .pop_front_if(|pending| pending.received.elapsed() >= older_than)
        {
            self.unclaimed(pending.from);
        }
    }

    fn relay(&mut self, to: u64, from: SocketAddr, datagram: &[u8], received: Instant) {
        if self.frozen {
            self.after_quiesce += 1;
            let sender = self.live.get(&from).or_else(|| self.retired.get(&from));
            if let Some(&origin) = sender {
                let at = self.arrived(received);
                self.observe(origin, datagram, at);
            }
            return;
        }
        if let Some(&live) = self.live.get(&from) {
            if self.route(live, to, datagram, received) {
                self.hold
                    .saturating_record(received.elapsed().as_nanos() as u64);
            }
        } else if let Some(&(node, incarnation)) = self.retired.get(&from) {
            self.counts(node, incarnation).late_from_down += 1;
            let at = self.arrived(received);
            self.observe((node, incarnation), datagram, at);
        } else {
            self.expire(PENDING_TTL);
            match self.pending.len() < MAX_PENDING {
                true => self.pending.push_back(Unbound {
                    from,
                    to,
                    datagram: datagram.to_vec(),
                    received,
                }),
                false => self.unclaimed(from),
            }
        }
    }

    fn release_held(&mut self, (node, incarnation): (u64, u32), bound: SocketAddr) {
        self.expire(PENDING_TTL);
        let (held, rest) = mem::take(&mut self.pending)
            .into_iter()
            .partition(|pending| pending.from == bound);
        self.pending = rest;
        for Unbound {
            to,
            datagram,
            received,
            ..
        } in held
        {
            if self.frozen {
                self.after_quiesce += 1;
                continue;
            }
            self.counts(node, incarnation).held_until_up += 1;
            self.held
                .saturating_record(received.elapsed().as_nanos() as u64);
            self.route((node, incarnation), to, &datagram, received);
        }
    }

    fn arrived(&self, received: Instant) -> Offset {
        (self.now)() - received.elapsed()
    }

    fn route(&mut self, origin: (u64, u32), to: u64, datagram: &[u8], received: Instant) -> bool {
        let at = self.arrived(received);
        let seen = self.observe(origin, datagram, at);
        let Decision { fate, copy } = self.fate(origin, to, datagram, seen, at);
        match fate {
            Fate::Drop => false,
            Fate::After(Duration::ZERO) => self.forward(origin, to, datagram, copy),
            Fate::After(by) => {
                let delayed = Delayed::new(origin, to, datagram, copy);
                crate::lock(&self.queued)
                    .due
                    .push(received + by, (None, delayed));
                self.changed.notify_one();
                false
            }
            Fate::Until(release, then) => {
                let delayed = Delayed::new(origin, to, datagram, copy);
                let now = (self.now)();
                crate::lock(&self.queued).until(release, then, delayed, now);
                self.changed.notify_one();
                false
            }
            Fate::Wait(wait) => {
                let delayed = Delayed::new(origin, to, datagram, copy);
                let now = (self.now)();
                crate::lock(&self.queued).wait(&*self.board, wait, delayed, now);
                self.changed.notify_one();
                false
            }
        }
    }

    fn fate(
        &mut self,
        (origin, incarnation): (u64, u32),
        dst: u64,
        datagram: &[u8],
        seen: Option<Seen>,
        at: Offset,
    ) -> Decision {
        if self.wire.is_empty() {
            return Decision {
                fate: Fate::After(Duration::ZERO),
                copy: false,
            };
        }
        let (kind, now, family, framing, slot) = match seen {
            Some(Seen {
                frame: Frame::Message(message),
                cadence,
                slot,
            }) => {
                let kind = cadence.unwrap_or_else(|| wire_kind(&message));
                (kind, at, &[][..], Framing::Frame, slot)
            }
            Some(Seen {
                frame: Frame::Fragment(fragment),
                ..
            }) => {
                let message = MessageTo {
                    origin,
                    incarnation,
                    msg_id: fragment.msg_id,
                    dst,
                };
                let first = self.fragments.first(message, at);
                let kind = fragment_kind(fragment.inner_kind);
                let header = FragmentHeader {
                    msg_id: fragment.msg_id,
                    index: fragment.index,
                    count: fragment.count,
                };
                let family = fragment_family(fragment.inner_kind);
                (kind, first, family, Framing::Fragment(header), None)
            }
            None => ("undecodable", at, &[][..], Framing::Frame, None),
        };
        let view = View {
            origin,
            incarnation,
            dst,
            kind,
            message: &(),
            now,
            bytes: datagram,
            framing,
            slot,
        };
        if !family.is_empty() {
            for rule in self.wire.blind_to(&view, family) {
                self.possibly_missed[rule] += 1;
            }
        }
        self.wire.decision(&view)
    }

    fn releasing(&mut self, delayed: &Delayed) -> Target {
        if self.frozen {
            self.after_quiesce += 1;
            return Target::Frozen;
        }
        let (origin, incarnation) = delayed.origin;
        if self
            .bound
            .get(&origin)
            .is_none_or(|(current, _)| *current != incarnation)
        {
            self.released_after_origin_down += 1;
        }
        match self.bound_to(delayed.to) {
            Some((incarnation, address)) => Target::To(incarnation, address),
            None => Target::Unbound,
        }
    }

    fn sent(
        &mut self,
        (origin, incarnation): (u64, u32),
        (to, to_incarnation): (u64, u32),
        ok: bool,
        copy: bool,
    ) {
        if !ok {
            self.counts(origin, incarnation).send_failed += 1;
            return;
        }
        self.counts(origin, incarnation).forwarded += 1;
        let counts = self.counts(to, to_incarnation);
        counts.delivered += 1;
        counts.copies += u64::from(copy);
    }

    fn bound_to(&mut self, to: u64) -> Option<(u32, SocketAddr)> {
        let bound = self.bound.get(&to).copied();
        if bound.is_none() {
            let scheduled = self.scheduled_down.contains(&to);
            let before_end = Instant::now() < self.end;
            let to_down = self.to_down.entry(to).or_default();
            match (scheduled, before_end) {
                (true, _) => to_down.scheduled += 1,
                (false, true) => to_down.before_end += 1,
                (false, false) => to_down.after_end += 1,
            }
        }
        bound
    }

    fn forward(&mut self, origin: (u64, u32), to: u64, datagram: &[u8], copy: bool) -> bool {
        let Some((to_incarnation, address)) = self.bound_to(to) else {
            return false;
        };
        let (ok, copied) = send(&self.senders[origin.0 as usize], datagram, address, copy);
        self.sent(origin, (to, to_incarnation), ok, false);
        if let Some(copied) = copied {
            self.sent(origin, (to, to_incarnation), copied, true);
        }
        ok
    }

    fn observe(
        &mut self,
        (origin, incarnation): (u64, u32),
        datagram: &[u8],
        at: Offset,
    ) -> Option<Seen> {
        let decoded = (datagram.len() <= MAX_FRAME_LEN)
            .then(|| decode_any_frame(datagram))
            .flatten();
        let counts = self.counts(origin, incarnation);
        let Some((sender, frame)) = decoded else {
            counts.unparsed += 1;
            return None;
        };
        if sender != NodeId::dummy(origin) {
            counts.claimed_other += 1;
        }
        let bytes = match &frame {
            Frame::Message(WireMessage::Cadence(bytes)) => bytes.clone(),
            Frame::Fragment(fragment) if fragment.inner_kind == CADENCE => {
                counts.cadence_fragments += 1;
                return Some(Seen {
                    frame,
                    cadence: None,
                    slot: None,
                });
            }
            Frame::Message(_) | Frame::Fragment(_) => {
                return Some(Seen {
                    frame,
                    cadence: None,
                    slot: None,
                });
            }
        };
        let decoded = CadenceWireMsg::decode(&mut &bytes[..]).ok();
        let cadence = Some(cadence_kind(decoded.as_ref()));
        let slot = decoded.as_ref().map(cadence_slot);
        match decoded {
            None => counts.cadence_undecoded += 1,
            Some(message) => {
                if let Some(key) = cadence_vote_key(message) {
                    self.record_vote(origin, (key, incarnation, bytes), at);
                }
            }
        }
        Some(Seen {
            frame,
            cadence,
            slot,
        })
    }
}

fn send(
    socket: &StdUdpSocket,
    datagram: &[u8],
    address: SocketAddr,
    copy: bool,
) -> (bool, Option<bool>) {
    let send = || socket.send_to(datagram, address).is_ok();
    (send(), copy.then(send))
}

struct Releasing {
    state: Arc<Mutex<State>>,
    queued: Arc<Mutex<Held<Delayed>>>,
    board: Arc<LiveBoard>,
    now: Clock,
    senders: Vec<StdUdpSocket>,
}

impl Releasing {
    fn state(&self) -> MutexGuard<'_, State> {
        lock(&self.state).unwrap_or_else(|error| panic!("{error}"))
    }

    fn settled(&self) -> MutexGuard<'_, Held<Delayed>> {
        let mut queued = crate::lock(&self.queued);
        queued.settle(&*self.board, (self.now)());
        queued
    }
}

impl Releaser for Releasing {
    type Item = Delayed;

    fn next_wake(&self) -> Option<Instant> {
        self.settled().next_wake()
    }

    fn due(&self, by: Instant) -> Vec<(Instant, (Option<Offset>, Delayed))> {
        self.settled().due.due(by)
    }

    fn release(&self, delayed: Delayed) -> bool {
        let (to_incarnation, address) = match self.state().releasing(&delayed) {
            Target::Frozen => return false,
            Target::Unbound => return true,
            Target::To(incarnation, address) => (incarnation, address),
        };
        let sender = &self.senders[delayed.origin.0 as usize];
        let (ok, copied) = send(sender, &delayed.datagram, address, delayed.copy);
        let mut state = self.state();
        state.sent(delayed.origin, (delayed.to, to_incarnation), ok, false);
        if let Some(copied) = copied {
            state.sent(delayed.origin, (delayed.to, to_incarnation), copied, true);
        }
        true
    }
}

pub struct Forger {
    state: Arc<Mutex<State>>,
    harness: StdUdpSocket,
}

impl Forger {
    pub fn forge(&self, from: Option<u64>, to: u64, datagrams: &[Bytes]) -> io::Result<bool> {
        let state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("the mux state is poisoned"))?;
        let Some(&(_, address)) = state.bound.get(&to).filter(|_| !state.frozen) else {
            return Ok(false);
        };
        let socket = match from {
            Some(node) => &state.senders[node as usize],
            None => &self.harness,
        };
        for datagram in datagrams {
            socket.send_to(datagram, address)?;
        }
        Ok(true)
    }
}

pub struct Mux {
    addresses: Vec<SocketAddr>,
    state: Arc<Mutex<State>>,
    board: Arc<LiveBoard>,
    shutdown: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<Ended>>,
    release: Option<ReleaseThread>,
}

pub(crate) struct BoundMux {
    runtime: tokio::runtime::Runtime,
    sockets: Vec<Arc<UdpSocket>>,
    senders: Vec<StdUdpSocket>,
    addresses: Vec<SocketAddr>,
}

impl BoundMux {
    pub(crate) fn addresses(&self) -> &[SocketAddr] {
        &self.addresses
    }

    pub(crate) fn start(
        self,
        end: Instant,
        now: impl Fn() -> Offset + Send + Sync + 'static,
        rules: MuxRules,
        delaying: bool,
        seed: u64,
        gate: Duration,
    ) -> io::Result<Mux> {
        let Self {
            runtime,
            sockets,
            senders,
            addresses,
        } = self;
        let release_senders = senders
            .iter()
            .map(StdUdpSocket::try_clone)
            .collect::<io::Result<Vec<_>>>()?;
        let changed = Arc::new(Notify::new());
        let board = Arc::new(LiveBoard::default());
        let queued = Arc::new(Mutex::new(Held::default()));
        let now: Clock = Arc::new(now);
        let state = Arc::new(Mutex::new(State {
            frozen: false,
            faults: MuxFaults::default(),
            deferred: Vec::new(),
            senders,
            pending: VecDeque::new(),
            known: BTreeMap::new(),
            unclaimed: BTreeMap::new(),
            held: hold_histogram(),
            end,
            now: Arc::clone(&now),
            bound: BTreeMap::new(),
            live: BTreeMap::new(),
            retired: BTreeMap::new(),
            scheduled_down: BTreeSet::new(),
            reused: Vec::new(),
            counts: BTreeMap::new(),
            to_down: BTreeMap::new(),
            foreign: 0,
            after_quiesce: 0,
            recv_errors: 0,
            max_per_wake: 0,
            hold: hold_histogram(),
            votes: BTreeMap::new(),
            possibly_missed: vec![0; rules.len()],
            wire: Engine::watching(rules, Arc::clone(&board) as Arc<dyn Board>, seed, gate),
            fragments: FirstFragments::default(),
            queued: Arc::clone(&queued),
            board: Arc::clone(&board),
            changed: Arc::clone(&changed),
            released_after_origin_down: 0,
        }));
        let (shutdown, stopped) = oneshot::channel();
        let shared = state.clone();
        let thread = std::thread::Builder::new()
            .name("pq-mux".into())
            .spawn(move || runtime.block_on(run(sockets, shared, stopped)))?;
        let release = match delaying {
            true => {
                let releasing = Releasing {
                    state: state.clone(),
                    queued,
                    board: Arc::clone(&board),
                    now,
                    senders: release_senders,
                };
                Some(release_thread(releasing, changed, end)?)
            }
            false => None,
        };
        Ok(Mux {
            addresses,
            state,
            board,
            shutdown: Some(shutdown),
            thread: Some(thread),
            release,
        })
    }
}

impl Mux {
    pub(crate) fn bind(validators: u64) -> io::Result<BoundMux> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()?;
        let mut sockets = Vec::new();
        let mut senders = Vec::new();
        for _ in 0..validators {
            let socket = StdUdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
            socket.set_nonblocking(true)?;
            senders.push(socket.try_clone()?);
            let _entered = runtime.enter();
            sockets.push(Arc::new(UdpSocket::from_std(socket)?));
        }
        let addresses = sockets
            .iter()
            .map(|socket| socket.local_addr())
            .collect::<io::Result<_>>()?;
        Ok(BoundMux {
            runtime,
            sockets,
            senders,
            addresses,
        })
    }

    #[cfg(test)]
    pub(crate) fn start(
        validators: u64,
        end: Instant,
        now: impl Fn() -> Offset + Send + Sync + 'static,
        rules: MuxRules,
        delaying: bool,
        seed: u64,
        gate: Duration,
    ) -> io::Result<Self> {
        Self::bind(validators)?.start(end, now, rules, delaying, seed, gate)
    }

    #[cfg(test)]
    pub fn addresses(&self) -> &[SocketAddr] {
        &self.addresses
    }

    pub fn forger(&self) -> io::Result<Forger> {
        Ok(Forger {
            state: Arc::clone(&self.state),
            harness: StdUdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?,
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .expect("the mux state is poisoned: a relay panicked")
    }

    fn assert_validator(&self, node: u64) {
        let validators = self.addresses.len();
        assert!(
            (node as usize) < validators,
            "node {node} is not one of the {validators} validators"
        );
    }

    pub fn up(&self, node: u64, incarnation: u32, bound: SocketAddr) {
        self.assert_validator(node);
        let mut state = self.state();
        state.retire(node);
        if let Some(owner) = state.retired.remove(&bound) {
            state.reused.push(Reused {
                node,
                incarnation,
                owner,
            });
        }
        state.scheduled_down.remove(&node);
        state.bound.insert(node, (incarnation, bound));
        state.live.insert(bound, (node, incarnation));
        state.known.insert(bound, node);
        let now = (state.now)();
        state
            .board
            .fire(Trigger::Booted { node, incarnation }, now, now);
        crate::lock(&state.queued).fired();
        state.changed.notify_one();
        state.release_held((node, incarnation), bound);
    }

    pub(crate) fn board(&self) -> Arc<LiveBoard> {
        Arc::clone(&self.board)
    }

    pub fn down(&self, node: u64) {
        self.assert_validator(node);
        let mut state = self.state();
        state.retire(node);
        state.scheduled_down.insert(node);
    }

    pub fn close(&self, node: u64) {
        self.assert_validator(node);
        let mut state = self.state();
        state.retire(node);
        state.scheduled_down.remove(&node);
    }

    pub(crate) fn quiesce(&self) {
        self.state().frozen = true;
    }

    pub(crate) fn fault(&self, faults: MuxFaults) {
        self.state().faults = faults;
    }

    pub(crate) fn seen_votes(&self, node: u64) -> Vec<Bytes> {
        let mut state = self.state();
        state.surface_deferred();
        let votes = state.votes.get(&node).into_iter().flatten();
        votes.map(|((_, _, bytes), _)| bytes.clone()).collect()
    }

    pub fn stop(mut self) -> MuxReport {
        self.quiesce();
        let (relay_errors, kernel_drops) = self.join().expect("stopped once");
        let releases = self.release.take().map(|(stop, thread)| {
            let _ = stop.send(());
            match thread.join() {
                Ok(Some(releases)) => Ok(releases),
                Ok(None) => Err("did not finish by the run's end".to_owned()),
                Err(_) => Err("panicked".to_owned()),
            }
        });
        let mut state = self.state();
        let end = state.end;
        state.surface_deferred();
        state.expire(Duration::ZERO);
        let queued = mem::take(&mut *crate::lock(&state.queued));
        let mut foreign_by_node = BTreeMap::new();
        for (from, count) in mem::take(&mut state.unclaimed) {
            if let Some(&node) = state.known.get(&from) {
                *foreign_by_node.entry(node).or_default() += count;
            }
        }
        let votes = mem::take(&mut state.votes)
            .into_iter()
            .map(|(node, sent)| {
                let sent = sent
                    .into_iter()
                    .map(|((key, incarnation, bytes), at)| SentVote {
                        key,
                        incarnation,
                        bytes,
                        at,
                    });
                (node, sent.collect())
            })
            .collect();
        MuxReport {
            counts: mem::take(&mut state.counts),
            to_down: mem::take(&mut state.to_down),
            foreign: state.foreign,
            foreign_by_node,
            held: mem::replace(&mut state.held, hold_histogram()),
            after_quiesce: state.after_quiesce,
            recv_errors: state.recv_errors,
            relay_errors,
            kernel_drops,
            max_per_wake: state.max_per_wake,
            hold: mem::replace(&mut state.hold, hold_histogram()),
            votes,
            reused: mem::take(&mut state.reused),
            wire: state
                .wire
                .counts()
                .iter()
                .zip(queued.released(state.wire.counts().len()))
                .map(|(count, released)| *count + released)
                .collect(),
            possibly_missed: mem::take(&mut state.possibly_missed),
            releases,
            unreleased: queued.unreleased(end, |at, delayed| match delayed.pushed < end {
                true => at,
                false => end,
            }),
            released_after_origin_down: state.released_after_origin_down,
        }
    }

    fn join(&mut self) -> Option<Ended> {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        let thread = self.thread.take()?;
        Some(thread.join().expect("the mux thread does not panic"))
    }
}

impl Drop for Mux {
    fn drop(&mut self) {
        self.join();
    }
}

fn release_thread(
    releasing: Releasing,
    changed: Arc<Notify>,
    end: Instant,
) -> io::Result<ReleaseThread> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    let (stop, stopped) = oneshot::channel::<()>();
    let thread = std::thread::Builder::new()
        .name("pq-mux-release".into())
        .spawn(move || {
            runtime.block_on(async {
                tokio::select! {
                    releases = release_until(&releasing, &changed, end) => Some(releases),
                    _ = stopped => None,
                }
            })
        })?;
    Ok((stop, thread))
}

async fn run(
    sockets: Vec<Arc<UdpSocket>>,
    state: Arc<Mutex<State>>,
    stopped: oneshot::Receiver<()>,
) -> Ended {
    let sockets: Arc<[Arc<UdpSocket>]> = sockets.into();
    let relays: Vec<_> = (0..sockets.len() as u64)
        .map(|to| tokio::spawn(relay(to, sockets.clone(), state.clone())))
        .collect();
    let _ = stopped.await;
    drain(&sockets, &state);
    let mut errors = BTreeMap::new();
    for (to, relay) in (0..).zip(relays) {
        if !relay.is_finished() {
            relay.abort();
            continue;
        }
        let error = match relay.await {
            Ok(Ok(())) => "ended".to_owned(),
            Ok(Err(error)) => error,
            Err(error) => error.to_string(),
        };
        errors.insert(to, error);
    }
    let drops = sockets
        .iter()
        .map(|socket| socket.local_addr().ok().and_then(udp_drops))
        .collect();
    (errors, drops)
}

fn drain(sockets: &[Arc<UdpSocket>], state: &Mutex<State>) {
    let mut buffer = vec![0u8; MAX_FRAME_LEN + 1];
    for (to, socket) in (0..).zip(sockets) {
        while let Ok((len, from)) = socket.try_recv_from(&mut buffer) {
            let Ok(mut state) = lock(state) else {
                return;
            };
            state.relay(to, from, &buffer[..len], Instant::now());
        }
    }
}

fn lock(state: &Mutex<State>) -> Result<MutexGuard<'_, State>, String> {
    state
        .lock()
        .map_err(|_| "the mux state is poisoned".to_owned())
}

async fn relay(
    to: u64,
    sockets: Arc<[Arc<UdpSocket>]>,
    state: Arc<Mutex<State>>,
) -> Result<(), String> {
    let socket = &sockets[to as usize];
    let mut buffer = vec![0u8; MAX_FRAME_LEN + 1];
    let mut errors = 0;
    loop {
        socket.readable().await.map_err(|error| error.to_string())?;
        let mut drained = 0;
        while drained < MAX_PER_WAKE {
            match socket.try_recv_from(&mut buffer) {
                Ok((len, from)) => {
                    let received = Instant::now();
                    errors = 0;
                    drained += 1;
                    lock(&state)?.relay(to, from, &buffer[..len], received);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => {
                    errors += 1;
                    lock(&state)?.recv_errors += 1;
                    if errors >= MAX_RECV_ERRORS {
                        return Err(error.to_string());
                    }
                    break;
                }
            }
        }
        {
            let mut state = lock(&state)?;
            state.max_per_wake = state.max_per_wake.max(drained);
        }
        if drained == MAX_PER_WAKE {
            tokio::task::yield_now().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use monad_pq_api::{
        Entry, EpochHandle, Lanes, Outbound, Recipients, Slot, WirePriority,
        transport::{PeerTable, TransportInput, TransportOutput},
    };
    use monad_pq_net::{
        transport::{Link, TransportHandle, udp::UdpTransport},
        wire::{encode_frame, frames_of},
    };
    use tokio::time::timeout;

    use super::*;
    use crate::{
        configgen::ConfigGen,
        rules::{Action, Hold, Match, Rule, TIMER_RESOLUTION, acted},
        sim::cadence_message,
    };

    const LATER: Duration = Duration::from_secs(600);

    fn epoch(validators: u64) -> EpochHandle {
        let config = ConfigGen::sim(validators, 1).node(0);
        config.node.epoch_manager().expect("valid").genesis()
    }

    fn start(validators: u64) -> Mux {
        Mux::start(
            validators,
            Instant::now() + LATER,
            || Offset::ZERO,
            Arc::new([]),
            false,
            0,
            TIMER_RESOLUTION,
        )
        .expect("binds")
    }

    async fn node(mux: &Mux, id: u64) -> TransportHandle {
        let peers: PeerTable = (0..mux.addresses().len() as u64)
            .map(|peer| (NodeId::dummy(peer), mux.addresses()[peer as usize]))
            .collect();
        let local = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let validators = mux.addresses().len() as u64;
        let udp = UdpTransport::bind(NodeId::dummy(id), local, peers, epoch(validators))
            .await
            .expect("binds");
        mux.up(id, 0, udp.local_addr().expect("bound"));
        let (handle, link) = Link::pair();
        udp.spawn(link);
        handle
    }

    fn send(handle: &TransportHandle, to: &[u64], message: WireMessage) {
        let to = Recipients::Nodes(to.iter().copied().map(NodeId::dummy).collect());
        let qos = WirePriority::Regular;
        handle.send(TransportInput::ToWire(Outbound { to, message, qos }));
    }

    async fn next(handle: &mut TransportHandle) -> Option<(NodeId, WireMessage)> {
        let output = timeout(Duration::from_millis(300), handle.recv())
            .await
            .ok()??;
        match output {
            TransportOutput::FromWire(inbound) => Some((inbound.sender, inbound.message)),
            TransportOutput::LinkLatency(_) => None,
        }
    }

    fn vote(lanes: usize) -> WireMessage {
        let entries = Lanes::new(lanes, |_| Entry::Excluded);
        let key = NodeId::dummy(0).keypair();
        cadence_message(CadenceWireMsg::signed_vote(Slot(20), entries, &key))
    }

    fn socket() -> StdUdpSocket {
        let socket = StdUdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("binds");
        socket
            .set_read_timeout(Some(Duration::from_millis(500)))
            .expect("sets");
        socket
    }

    fn address(socket: &StdUdpSocket) -> SocketAddr {
        socket.local_addr().expect("bound")
    }

    fn frame(sender: u64, message: &WireMessage) -> Bytes {
        encode_frame(NodeId::dummy(sender), message)
    }

    fn tx(body: &'static [u8]) -> WireMessage {
        WireMessage::Tx(Bytes::from_static(body))
    }

    fn received(socket: &StdUdpSocket) -> Option<Bytes> {
        let mut buffer = [0u8; MAX_FRAME_LEN + 1];
        let (len, _) = socket.recv_from(&mut buffer).ok()?;
        Some(Bytes::copy_from_slice(&buffer[..len]))
    }

    fn settle(mux: &Mux, done: impl Fn(&State) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !done(&mux.state()) {
            assert!(Instant::now() < deadline, "the mux did not settle");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    async fn settled(mux: &Mux, done: impl Fn(&State) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !done(&mux.state()) {
            assert!(Instant::now() < deadline, "the mux did not settle");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn counted(mux: &Mux, key: CountKey, count: impl Fn(&Counts) -> u64, expected: u64) {
        settle(mux, |state| {
            state.counts.get(&key).map_or(0, &count) >= expected
        });
    }

    #[tokio::test]
    async fn the_mux_relays_live_sources_and_decodes_their_votes() {
        let mux = start(3);
        let node_0 = node(&mux, 0).await;
        let mut node_1 = node(&mux, 1).await;
        let mut node_2 = node(&mux, 2).await;

        send(&node_0, &[1], tx(b"tx"));
        assert_eq!(next(&mut node_1).await, Some((NodeId::dummy(0), tx(b"tx"))));

        let large = WireMessage::ChainSync(Bytes::from(vec![9; 5_000]));
        let fragments = frames_of(NodeId::dummy(0), 0, &large).expect("fits").len() as u64;
        assert!(fragments > 1);
        send(&node_0, &[1, 2], large.clone());
        for receiver in [&mut node_1, &mut node_2] {
            assert_eq!(
                next(receiver).await,
                Some((NodeId::dummy(0), large.clone()))
            );
        }

        let (vote_1, vote_2) = (vote(1), vote(2));
        send(&node_0, &[1], vote_1.clone());
        send(&node_0, &[2], vote_2.clone());
        assert_eq!(
            next(&mut node_1).await,
            Some((NodeId::dummy(0), vote_1.clone()))
        );
        assert_eq!(
            next(&mut node_2).await,
            Some((NodeId::dummy(0), vote_2.clone()))
        );

        let stranger = socket();
        stranger
            .send_to(&frame(0, &tx(b"x")), mux.addresses()[1])
            .expect("sends");
        settled(&mux, |state| state.pending.len() == 1).await;
        assert_eq!(next(&mut node_1).await, None);

        mux.down(1);
        send(&node_0, &[1], tx(b"late"));
        settled(&mux, |state| {
            state
                .to_down
                .get(&1)
                .is_some_and(|to_down| to_down.scheduled == 1)
        })
        .await;
        assert_eq!(next(&mut node_1).await, None);

        let report = mux.stop();
        let forwarded = 1 + 2 * fragments + 2;
        let sent = Counts {
            forwarded,
            ..Counts::default()
        };
        assert_eq!(report.counts[&(0, 0)], sent);
        assert_eq!(report.counts[&(1, 0)].delivered, 1 + fragments + 1);
        assert_eq!(report.counts[&(2, 0)].delivered, 1 + fragments);
        let to_down = ToDown {
            scheduled: 1,
            ..ToDown::default()
        };
        assert_eq!(report.to_down, BTreeMap::from([(1, to_down)]));
        assert_eq!(report.foreign, 1);
        assert_eq!(report.foreign_by_node, BTreeMap::new());
        assert_eq!(report.hold.len(), forwarded);
        assert!(report.max_per_wake >= 1);
        assert_eq!(report.relay_errors, BTreeMap::new());
        assert_eq!(report.recv_errors, 0);
        if cfg!(target_os = "linux") {
            assert_eq!(report.kernel_drops, vec![Some(0); 3]);
        }

        let key = (Slot(20), "vote", 0);
        let votes = &report.votes[&0];
        let payloads: Vec<&Bytes> = votes.iter().map(|vote| &vote.bytes).collect();
        assert_eq!(payloads, {
            let mut expected = vec![vote_1.payload(), vote_2.payload()];
            expected.sort();
            expected
        });
        assert!(
            votes
                .iter()
                .all(|vote| vote.key == key && vote.incarnation == 0)
        );
        assert!(!report.votes.contains_key(&1));

        let mut recorder = Recorder::default();
        report.record_votes(0, &mut recorder);
        assert_eq!(recorder.own_votes()[&key].len(), 2);
    }

    #[test]
    fn a_datagram_sent_before_its_up_is_held_then_observed_and_delivered() {
        let mux = start(3);
        let (early, peer, never) = (socket(), socket(), socket());
        mux.up(1, 0, address(&peer));
        let ballot = vote(1);
        early
            .send_to(&frame(0, &ballot), mux.addresses()[1])
            .expect("sends");
        never
            .send_to(&frame(2, &tx(b"x")), mux.addresses()[1])
            .expect("sends");
        settle(&mux, |state| state.pending.len() == 2);
        mux.up(0, 1, address(&early));
        assert_eq!(received(&peer), Some(frame(0, &ballot)));
        mux.down(0);
        mux.up(0, 2, address(&never));
        assert_eq!(received(&peer), Some(frame(2, &tx(b"x"))));
        let report = mux.stop();
        assert_eq!(report.counts[&(0, 1)].held_until_up, 1);
        assert_eq!(report.counts[&(0, 1)].forwarded, 1);
        assert_eq!(report.counts[&(1, 0)].delivered, 2);
        assert_eq!(report.held.len(), 2);
        assert_eq!(report.hold.len(), 0);
        assert_eq!(report.foreign, 0);
        let votes: Vec<(&Bytes, u32)> = report.votes[&0]
            .iter()
            .map(|vote| (&vote.bytes, vote.incarnation))
            .collect();
        assert_eq!(votes, [(ballot.payload(), 1)]);
    }

    #[test]
    fn an_unclaimed_datagram_is_foreign_and_attributed_to_a_later_owner() {
        let mux = start(2);
        let (late, stranger, peer) = (socket(), socket(), socket());
        mux.up(1, 0, address(&peer));
        for from in [&late, &stranger] {
            from.send_to(&frame(0, &tx(b"x")), mux.addresses()[1])
                .expect("sends");
        }
        settle(&mux, |state| state.pending.len() == 2);
        mux.state().expire(Duration::ZERO);
        mux.up(0, 1, address(&late));
        let report = mux.stop();
        assert_eq!(report.foreign, 2);
        assert_eq!(report.foreign_by_node, BTreeMap::from([(0, 1)]));
        assert_eq!(report.counts.get(&(0, 1)), None);
    }

    #[test]
    fn a_down_incarnation_is_still_observed_and_a_new_one_is_counted_apart() {
        let mux = start(2);
        let (first, second, peer) = (socket(), socket(), socket());
        mux.up(0, 0, address(&first));
        mux.up(1, 0, address(&peer));
        let to_peer = mux.addresses()[1];

        let (before, after) = (vote(1), vote(2));
        first.send_to(&frame(0, &before), to_peer).expect("sends");
        assert_eq!(received(&peer), Some(frame(0, &before)));

        mux.down(0);
        first.send_to(&frame(0, &after), to_peer).expect("sends");
        mux.up(0, 1, address(&second));
        second
            .send_to(&frame(0, &tx(b"1")), to_peer)
            .expect("sends");
        assert_eq!(received(&peer), Some(frame(0, &tx(b"1"))));

        mux.up(0, 2, address(&first));
        first.send_to(&frame(0, &tx(b"2")), to_peer).expect("sends");
        assert_eq!(received(&peer), Some(frame(0, &tx(b"2"))));

        let report = mux.stop();
        let first_counts = Counts {
            forwarded: 1,
            late_from_down: 1,
            ..Counts::default()
        };
        assert_eq!(report.counts[&(0, 0)], first_counts);
        assert_eq!(report.counts[&(0, 1)].forwarded, 1);
        assert_eq!(report.counts[&(0, 2)].forwarded, 1);
        assert_eq!(report.counts[&(1, 0)].delivered, 3);
        assert_eq!(report.foreign, 0);
        assert_eq!(
            report.reused,
            [Reused {
                node: 0,
                incarnation: 2,
                owner: (0, 0),
            }]
        );
        let votes: Vec<(&Bytes, u32)> = report.votes[&0]
            .iter()
            .map(|vote| (&vote.bytes, vote.incarnation))
            .collect();
        let mut expected = vec![(before.payload(), 0), (after.payload(), 0)];
        expected.sort();
        assert_eq!(votes, expected);
    }

    #[test]
    fn undeliverable_datagrams_are_counted_by_cause() {
        let mux = start(5);
        let sender = socket();
        mux.up(0, 0, address(&sender));
        mux.up(2, 0, "[::1]:9".parse().expect("an address"));
        mux.up(3, 0, address(&socket()));
        mux.down(3);
        mux.up(4, 0, address(&socket()));
        mux.close(4);
        for to in 1..5 {
            let datagram = frame(0, &tx(b"t"));
            sender
                .send_to(&datagram, mux.addresses()[to])
                .expect("sends");
        }
        settle(&mux, |state| state.to_down.len() == 3);
        counted(&mux, (0, 0), |counts| counts.send_failed, 1);
        let report = mux.stop();
        assert_eq!(report.counts[&(0, 0)].send_failed, 1);
        assert_eq!(report.counts[&(0, 0)].forwarded, 0);
        let before_end = ToDown {
            before_end: 1,
            ..ToDown::default()
        };
        let scheduled = ToDown {
            scheduled: 1,
            ..ToDown::default()
        };
        assert_eq!(
            report.to_down,
            BTreeMap::from([(1, before_end), (3, scheduled), (4, before_end)])
        );

        let ended = Mux::start(
            2,
            Instant::now(),
            || Offset::ZERO,
            Arc::new([]),
            false,
            0,
            TIMER_RESOLUTION,
        )
        .expect("binds");
        ended.up(0, 0, address(&sender));
        sender
            .send_to(&frame(0, &tx(b"t")), ended.addresses()[1])
            .expect("sends");
        settle(&ended, |state| state.to_down.contains_key(&1));
        ended.quiesce();
        sender
            .send_to(&frame(0, &tx(b"t")), ended.addresses()[1])
            .expect("sends");
        settle(&ended, |state| state.after_quiesce == 1);
        let report = ended.stop();
        let after_end = ToDown {
            after_end: 1,
            ..ToDown::default()
        };
        assert_eq!(report.to_down, BTreeMap::from([(1, after_end)]));
        assert_eq!(report.after_quiesce, 1);
    }

    #[test]
    fn a_vote_after_the_quiesce_is_observed_counted_apart_and_never_delivered() {
        let mux = Mux::start(
            2,
            Instant::now() + LATER,
            || Offset::ZERO,
            Arc::new([]),
            false,
            0,
            TIMER_RESOLUTION,
        )
        .expect("binds");
        let (sender, receiver) = (socket(), socket());
        mux.up(0, 0, address(&sender));
        mux.up(1, 0, address(&receiver));
        mux.quiesce();
        sender
            .send_to(&frame(0, &vote(2)), mux.addresses()[1])
            .expect("sends");
        settle(&mux, |state| state.after_quiesce == 1);
        let report = mux.stop();
        assert_eq!(report.after_quiesce, 1);
        assert_eq!(report.votes[&0].len(), 1);
        assert_eq!(report.counts[&(0, 0)].forwarded, 0);
        assert!(received(&receiver).is_none());
    }

    #[test]
    fn undecodable_cadence_is_counted_per_node() {
        let mux = start(2);
        let (sender, peer) = (socket(), socket());
        mux.up(0, 0, address(&sender));
        mux.up(1, 0, address(&peer));
        let to_peer = mux.addresses()[1];
        let large = WireMessage::Cadence(Bytes::from(vec![0; 5_000]));
        let fragments = frames_of(NodeId::dummy(0), 0, &large).expect("fits");
        let mut datagrams = vec![
            frame(0, &WireMessage::Cadence(Bytes::from_static(b"junk"))),
            frame(1, &tx(b"claimed")),
            Bytes::from_static(b"x"),
        ];
        datagrams.extend(fragments.iter().cloned());
        for datagram in &datagrams {
            sender.send_to(datagram, to_peer).expect("sends");
            assert_eq!(received(&peer).as_ref(), Some(datagram));
        }
        let report = mux.stop();
        let counts = Counts {
            forwarded: datagrams.len() as u64,
            unparsed: 1,
            claimed_other: 1,
            cadence_undecoded: 1,
            cadence_fragments: fragments.len() as u64,
            ..Counts::default()
        };
        assert_eq!(report.counts[&(0, 0)], counts);
        assert!(!report.votes.contains_key(&0));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn kernel_drops_are_read_for_a_local_socket() {
        let (unread, flooder) = (socket(), socket());
        assert_eq!(udp_drops(address(&unread)), Some(0));
        for _ in 0..200_000 {
            flooder.send_to(b"x", address(&unread)).expect("sends");
        }
        assert!(udp_drops(address(&unread)).is_some_and(|drops| drops > 0));
        assert_eq!(udp_drops("127.0.0.1:1".parse().expect("an address")), None);
    }

    #[test]
    fn a_forgery_leaves_by_the_claimed_member_s_socket_and_skips_the_relay() {
        let mux = start(3);
        let forger = mux.forger().expect("binds");
        let forge = |from, to, datagram: &Bytes| {
            let datagrams = std::slice::from_ref(datagram);
            forger.forge(from, to, datagrams).expect("sends")
        };
        let (target, member) = (socket(), socket());
        mux.up(1, 0, address(&target));
        mux.up(0, 0, address(&member));
        let forged = frame(0, &vote(1));
        assert!(forge(Some(0), 1, &forged));
        let mut buffer = [0u8; MAX_FRAME_LEN + 1];
        let (len, from) = target.recv_from(&mut buffer).expect("received");
        assert_eq!((&buffer[..len], from), (&forged[..], mux.addresses()[0]));
        let stranger = frame(9, &tx(b"s"));
        assert!(forge(None, 1, &stranger));
        assert_eq!(received(&target), Some(stranger.clone()));
        assert!(!forge(None, 2, &stranger));
        mux.down(1);
        assert!(!forge(Some(0), 1, &forged));
        let report = mux.stop();
        assert_eq!(report.foreign, 0);
        assert_eq!(report.counts, BTreeMap::new());
        assert_eq!(report.to_down, BTreeMap::new());
        assert!(report.votes.is_empty());
    }

    type TestClock = Arc<Mutex<(Instant, Offset)>>;

    fn ruled(validators: u64, end: Instant, rules: Vec<Rule>) -> (Mux, TestClock) {
        let clock: TestClock = Arc::new(Mutex::new((Instant::now(), Offset::ZERO)));
        let read = Arc::clone(&clock);
        let now = move || {
            let (set, at) = *read.lock().expect("unpoisoned");
            at + set.elapsed()
        };
        let delaying = rules.iter().any(|rule| rule.action != Action::Drop);
        let rules: MuxRules = rules.iter().map(Armed::typed).collect();
        let mux =
            Mux::start(validators, end, now, rules, delaying, 0, TIMER_RESOLUTION).expect("binds");
        (mux, clock)
    }

    fn set(clock: &TestClock, at: Offset) {
        *clock.lock().expect("unpoisoned") = (Instant::now(), at);
    }

    fn rule(window: std::ops::Range<u64>, matcher: Match, action: Action) -> Rule {
        Rule {
            name: "test".to_owned(),
            window: Slot(window.start)..Slot(window.end),
            matcher,
            action,
        }
    }

    #[test]
    fn fragments_share_the_first_fragments_fate_and_dropped_votes_are_still_observed() {
        let drop = rule(0..4, Match::any().from([0]).to([1]), Action::Drop);
        let (mux, clock) = ruled(3, Instant::now() + LATER, vec![drop]);
        let (sender, dropped, kept) = (socket(), socket(), socket());
        mux.up(0, 0, address(&sender));
        mux.up(1, 0, address(&dropped));
        mux.up(2, 0, address(&kept));
        let large = WireMessage::ChainSync(Bytes::from(vec![9; 5_000]));
        let fragments = frames_of(NodeId::dummy(0), 7, &large).expect("fits");
        assert!(fragments.len() > 1);
        set(&clock, Offset::deadline(4) - Duration::from_millis(300));
        for to in [1, 2] {
            sender
                .send_to(&fragments[0], mux.addresses()[to])
                .expect("sends");
        }
        let ballot = vote(1);
        sender
            .send_to(&frame(0, &ballot), mux.addresses()[1])
            .expect("sends");
        settle(&mux, |state| {
            state.fragments.first.len() == 2 && state.votes.contains_key(&0)
        });
        set(&clock, Offset::deadline(4) + Duration::from_millis(1));
        for fragment in &fragments[1..] {
            for to in [1, 2] {
                sender
                    .send_to(fragment, mux.addresses()[to])
                    .expect("sends");
            }
        }
        for fragment in &fragments {
            assert_eq!(received(&kept).as_ref(), Some(fragment));
        }
        sender
            .send_to(&frame(0, &tx(b"after")), mux.addresses()[1])
            .expect("sends");
        assert_eq!(received(&dropped), Some(frame(0, &tx(b"after"))));
        let report = mux.stop();
        assert_eq!(acted(&report.wire), [fragments.len() as u64 + 1]);
        assert_eq!(report.counts[&(1, 0)].delivered, 1);
        let votes: Vec<(&Bytes, Offset)> = report.votes[&0]
            .iter()
            .map(|vote| (&vote.bytes, vote.at))
            .collect();
        let at = votes.first().map(|(_, at)| *at);
        assert!(at.is_some_and(|at| at < Offset::deadline(4)), "{votes:?}");
        assert_eq!(votes.len(), 1);
        assert_eq!(votes[0].0, ballot.payload());
    }

    #[test]
    fn a_datagram_held_until_its_origin_is_up_is_judged_at_its_arrival() {
        let drop = rule(0..5, Match::any().from([0]), Action::Drop);
        let (mux, clock) = ruled(2, Instant::now() + LATER, vec![drop]);
        set(&clock, Offset::deadline(5) - Duration::from_millis(300));
        let (early, peer) = (socket(), socket());
        mux.up(1, 0, address(&peer));
        let ballot = vote(1);
        early
            .send_to(&frame(0, &ballot), mux.addresses()[1])
            .expect("sends");
        settle(&mux, |state| state.pending.len() == 1);
        std::thread::sleep(Duration::from_millis(400));
        mux.up(0, 0, address(&early));
        assert_eq!(received(&peer), None);
        let report = mux.stop();
        assert_eq!(acted(&report.wire), [1]);
        assert_eq!(report.counts[&(0, 0)].held_until_up, 1);
        assert_eq!(report.counts[&(0, 0)].forwarded, 0);
        let votes: Vec<Offset> = report.votes[&0].iter().map(|vote| vote.at).collect();
        assert!(
            votes.len() == 1 && votes[0] < Offset::deadline(5),
            "{votes:?}"
        );
    }

    #[test]
    fn a_family_fragment_a_kind_matcher_would_have_judged_is_counted_possibly_missed() {
        let rules = vec![
            rule(
                0..10,
                Match::any().from([0]).to([1]).kinds(["chain-vote"]),
                Action::Drop,
            ),
            rule(
                0..10,
                Match::any().from([0]).kinds(["da-chunk"]),
                Action::Drop,
            ),
        ];
        let (mux, clock) = ruled(3, Instant::now() + LATER, rules);
        set(&clock, Offset::deadline(1));
        let (sender, missed, other) = (socket(), socket(), socket());
        mux.up(0, 0, address(&sender));
        mux.up(1, 0, address(&missed));
        mux.up(2, 0, address(&other));
        let large = WireMessage::ChainSync(Bytes::from(vec![9; 5_000]));
        let fragments = frames_of(NodeId::dummy(0), 3, &large).expect("fits");
        for fragment in &fragments {
            for (to, peer) in [(1, &missed), (2, &other)] {
                sender
                    .send_to(fragment, mux.addresses()[to])
                    .expect("sends");
                assert_eq!(received(peer).as_ref(), Some(fragment));
            }
        }
        sender
            .send_to(&frame(0, &tx(b"t")), mux.addresses()[1])
            .expect("sends");
        assert_eq!(received(&missed), Some(frame(0, &tx(b"t"))));
        let report = mux.stop();
        assert_eq!(report.possibly_missed, [fragments.len() as u64, 0]);
        assert_eq!(acted(&report.wire), [0, 0]);
        let families = [&CADENCE_KINDS[..], &CHAIN_SYNC_KINDS, &STATE_SYNC_KINDS];
        let named: Vec<&str> = families.into_iter().flatten().copied().collect();
        let mut kinds: Vec<&str> = crate::sim::WIRE_KINDS.into_iter().collect();
        kinds.retain(|kind| !["da-signed-header", "da-chunk", "da-pull", "tx"].contains(kind));
        assert_eq!(named, kinds);
        assert!(FRAGMENTED_KINDS.iter().all(|kind| named.contains(kind)));
        let unslotted: Vec<&str> = CADENCE_KINDS
            .into_iter()
            .filter(|kind| !crate::sim::SLOTTED_KINDS.contains(kind))
            .collect();
        assert_eq!(unslotted, ["cadence-malformed"]);
        let slotted = crate::sim::SLOTTED_KINDS;
        assert!(slotted.iter().all(|kind| CADENCE_KINDS.contains(kind)));
    }

    #[test]
    fn a_cadence_fragment_a_slot_matcher_would_have_judged_is_counted_possibly_missed() {
        let about = Match::any()
            .from([0])
            .to([1])
            .kinds(["vote"])
            .about(Slot(20)..Slot(21));
        let (mux, clock) = ruled(
            2,
            Instant::now() + LATER,
            vec![rule(0..10, about, Action::Drop)],
        );
        set(&clock, Offset::deadline(1));
        let (sender, peer) = (socket(), socket());
        mux.up(0, 0, address(&sender));
        mux.up(1, 0, address(&peer));
        let large = WireMessage::Cadence(Bytes::from(vec![9; 5_000]));
        let fragments = frames_of(NodeId::dummy(0), 3, &large).expect("fits");
        for fragment in &fragments {
            sender.send_to(fragment, mux.addresses()[1]).expect("sends");
            assert_eq!(received(&peer).as_ref(), Some(fragment));
        }
        sender
            .send_to(&frame(0, &vote(1)), mux.addresses()[1])
            .expect("sends");
        settle(&mux, |state| state.wire.counts()[0].acted == 1);
        let report = mux.stop();
        assert_eq!(report.possibly_missed, [fragments.len() as u64]);
        assert_eq!(acted(&report.wire), [1]);
    }

    #[test]
    fn a_duplicated_datagram_is_forwarded_twice_and_its_vote_recorded_once() {
        let always = Action::Duplicate {
            per_million: 1_000_000,
        };
        let delay = Action::Delay(Duration::from_millis(20));
        let rules = vec![
            rule(0..10, Match::any(), always),
            rule(0..10, Match::any().to([2]), delay),
        ];
        let (mux, clock) = ruled(3, Instant::now() + LATER, rules);
        set(&clock, Offset::deadline(1));
        let (sender, near, far) = (socket(), socket(), socket());
        mux.up(0, 0, address(&sender));
        mux.up(1, 0, address(&near));
        mux.up(2, 0, address(&far));
        let sent = [
            (1, frame(0, &vote(1))),
            (1, frame(0, &tx(b"1"))),
            (2, frame(0, &tx(b"2"))),
        ];
        for (to, datagram) in &sent {
            sender
                .send_to(datagram, mux.addresses()[*to])
                .expect("sends");
        }
        for (to, datagram) in &sent {
            let socket = [&near, &far][*to - 1];
            assert_eq!(received(socket).as_ref(), Some(datagram));
            assert_eq!(received(socket).as_ref(), Some(datagram));
        }
        let report = mux.stop();
        assert_eq!(acted(&report.wire), [3, 1]);
        let datagrams = sent.len() as u64;
        let copies = report.counts[&(1, 0)].copies + report.counts[&(2, 0)].copies;
        assert_eq!(copies, datagrams);
        assert_eq!(report.counts[&(0, 0)].forwarded, datagrams + copies);
        assert_eq!(report.votes[&0].len(), 1);
    }

    #[test]
    fn delayed_datagrams_are_released_when_due_even_after_their_origin_is_down() {
        let by = Duration::from_millis(40);
        let rules = vec![
            rule(0..10, Match::any().from([0]).to([1]), Action::Delay(by)),
            rule(
                0..10,
                Match::any().from([0]).to([2]),
                Action::Delay(Duration::from_secs(10)),
            ),
        ];
        let end = Instant::now() + Duration::from_millis(400);
        let (mux, clock) = ruled(3, end, rules);
        set(&clock, Offset::deadline(1));
        let (sender, near, far, early) = (socket(), socket(), socket(), socket());
        mux.up(0, 0, address(&sender));
        mux.up(1, 0, address(&near));
        mux.up(2, 0, address(&far));
        let sent = Instant::now();
        sender
            .send_to(&frame(0, &tx(b"1")), mux.addresses()[1])
            .expect("sends");
        sender
            .send_to(&frame(0, &tx(b"2")), mux.addresses()[2])
            .expect("sends");
        settle(&mux, |state| state.wire.counts()[1].acted == 1);
        mux.down(0);
        assert_eq!(received(&near), Some(frame(0, &tx(b"1"))));
        assert!(sent.elapsed() >= by, "{:?}", sent.elapsed());
        early
            .send_to(&frame(0, &tx(b"3")), mux.addresses()[1])
            .expect("sends");
        settle(&mux, |state| state.pending.len() == 1);
        std::thread::sleep(end.saturating_duration_since(Instant::now()) + by);
        mux.up(0, 1, address(&early));
        let report = mux.stop();
        assert_eq!(acted(&report.wire), [2, 1]);
        let releases = report
            .releases
            .expect("spawned")
            .expect("the release task finished");
        assert_eq!(releases.lag.len(), 1);
        assert!(!releases.idle.is_empty());
        let unreleased = Unreleased {
            due_before_end: 0,
            not_due_by_end: 2,
        };
        assert_eq!(report.unreleased, unreleased);
        assert_eq!(report.released_after_origin_down, 1);
        assert_eq!(report.counts[&(0, 0)].forwarded, 1);
        assert_eq!(report.hold.len(), 0);
    }

    #[test]
    fn a_held_datagram_waits_for_the_boot_the_mux_binds_or_its_cap() {
        let booted = Trigger::Booted {
            node: 2,
            incarnation: 1,
        };
        let never = Trigger::Booted {
            node: 2,
            incarnation: 9,
        };
        let after = Duration::from_millis(30);
        let hold = |until, cap| {
            Action::Hold(Hold {
                until,
                after,
                cap: Offset::deadline(1) + cap,
            })
        };
        let rules = vec![
            rule(
                0..10,
                Match::any().from([0]).to([1]),
                hold(booted, Duration::from_secs(5)),
            ),
            rule(
                0..10,
                Match::any().from([0]).to([2]),
                hold(never, Duration::from_millis(200)),
            ),
        ];
        let end = Instant::now() + Duration::from_millis(600);
        let (mux, clock) = ruled(3, end, rules);
        set(&clock, Offset::deadline(1));
        let (sender, held, capped, rebooted) = (socket(), socket(), socket(), socket());
        mux.up(0, 0, address(&sender));
        mux.up(1, 0, address(&held));
        mux.up(2, 0, address(&capped));
        for to in [1, 2] {
            sender
                .send_to(&frame(0, &tx(b"h")), mux.addresses()[to])
                .expect("sends");
        }
        settle(&mux, |state| crate::lock(&state.queued).waiting() == 2);
        assert_eq!(received(&capped), Some(frame(0, &tx(b"h"))));
        assert_eq!(crate::lock(&mux.state().queued).waiting(), 1);
        mux.down(2);
        let up = Instant::now();
        mux.up(2, 1, address(&rebooted));
        assert_eq!(received(&held), Some(frame(0, &tx(b"h"))));
        assert!(up.elapsed() >= after, "{:?}", up.elapsed());
        let fired = mux.board().fires();
        assert!(
            fired.iter().any(|(trigger, _)| *trigger == booted),
            "{fired:?}"
        );
        std::thread::sleep(end.saturating_duration_since(Instant::now()) + after);
        let report = mux.stop();
        let count = |by_trigger, by_cap| Count {
            acted: 1,
            by_trigger,
            by_after: 0,
            by_cap,
            overtakes: 0,
        };
        assert_eq!(report.wire, [count(1, 0), count(0, 1)]);
        let releases = report.releases.expect("spawned").expect("finished");
        assert_eq!(releases.lag.len(), 2);
        assert_eq!(report.unreleased, Unreleased::default());
    }

    #[test]
    fn a_datagram_matched_after_the_boot_fires_joins_the_held_burst() {
        let booted = Trigger::Booted {
            node: 2,
            incarnation: 1,
        };
        let after = Duration::from_millis(100);
        let hold = Action::Hold(Hold {
            until: booted,
            after,
            cap: Offset::deadline(1) + Duration::from_secs(5),
        });
        let jitter = Action::Jitter {
            delay: Duration::ZERO,
            max: Duration::from_millis(5),
        };
        let rules = vec![
            rule(0..10, Match::any().from([0]).to([1]), hold),
            rule(0..10, Match::any().from([0]).to([1]), jitter),
        ];
        let end = Instant::now() + Duration::from_millis(400);
        let (mux, clock) = ruled(3, end, rules);
        set(&clock, Offset::deadline(1));
        let (sender, held, restarted) = (socket(), socket(), socket());
        mux.up(0, 0, address(&sender));
        mux.up(1, 0, address(&held));
        mux.up(2, 0, address(&restarted));
        let send = || {
            sender
                .send_to(&frame(0, &tx(b"h")), mux.addresses()[1])
                .expect("sends");
        };
        send();
        settle(&mux, |state| crate::lock(&state.queued).waiting() == 1);
        mux.down(2);
        mux.up(2, 1, address(&restarted));
        send();
        settle(&mux, |state| state.wire.counts()[0].acted == 2);
        assert_eq!(received(&held), Some(frame(0, &tx(b"h"))));
        assert_eq!(received(&held), Some(frame(0, &tx(b"h"))));
        std::thread::sleep(end.saturating_duration_since(Instant::now()) + after);
        let releases = mux.stop().releases.expect("spawned").expect("finished");
        assert_eq!(releases.single.len(), 0);
        assert_eq!(releases.bursts.len(), 1);
        assert_eq!(releases.bursts[0].items, 2);
    }

    #[test]
    #[should_panic(expected = "node 2 is not one of the 2 validators")]
    fn only_validators_come_up() {
        start(2).up(2, 0, address(&socket()));
    }

    struct Load {
        validators: u64,
        rules: Vec<Rule>,
        delayed: fn(u64) -> bool,
        burst: Option<(u64, Duration)>,
    }

    const PAYLOAD_AT: usize = 9;
    const PER_SECOND: u64 = 300;
    const DURING: Duration = Duration::from_millis(50);

    fn quantiles(histogram: &Histogram<u64>) -> String {
        let at = |quantile| Duration::from_nanos(histogram.value_at_quantile(quantile));
        format!(
            "n={} p50={:?} p99={:?} max={:?}",
            histogram.len(),
            at(0.5),
            at(0.99),
            Duration::from_nanos(histogram.max())
        )
    }

    fn under_load(what: &str, load: Load, run: Duration) {
        let Load {
            validators,
            rules,
            delayed,
            burst,
        } = load;
        let armed = rules.len();
        let end = Instant::now() + run + Duration::from_millis(200);
        let (mux, clock) = ruled(validators, end, rules);
        set(&clock, Offset::deadline(1));
        let sockets: Vec<StdUdpSocket> = (0..validators)
            .map(|id| {
                let socket = StdUdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("binds");
                mux.up(id, 0, socket.local_addr().expect("bound"));
                socket
            })
            .collect();
        let addresses = mux.addresses().to_vec();
        let origin = Instant::now();
        let fired = std::sync::OnceLock::<Instant>::new();
        let drained: Vec<(Histogram<u64>, Histogram<u64>, Option<Instant>)> =
            std::thread::scope(|scope| {
                let mut drains = Vec::new();
                for socket in &sockets {
                    let drain = socket.try_clone().expect("clones");
                    drain
                        .set_read_timeout(Some(Duration::from_millis(100)))
                        .expect("sets");
                    let fired = &fired;
                    drains.push(scope.spawn(move || {
                        let (mut outside, mut during) = (hold_histogram(), hold_histogram());
                        let mut first_held = None::<Instant>;
                        let mut buffer = [0u8; MAX_FRAME_LEN];
                        let until = Instant::now() + run + Duration::from_millis(500);
                        while Instant::now() < until {
                            let Ok((len, _)) = drain.recv_from(&mut buffer) else {
                                continue;
                            };
                            let now = Instant::now();
                            let Some(payload) = buffer[..len].get(PAYLOAD_AT..PAYLOAD_AT + 9)
                            else {
                                continue;
                            };
                            let sent_ns = u64::from_le_bytes(
                                payload[..8].try_into().expect("an 8-byte timestamp"),
                            );
                            let sent = origin + Duration::from_nanos(sent_ns);
                            let latency = now.saturating_duration_since(sent).as_nanos() as u64;
                            match (delayed(u64::from(payload[8])), fired.get()) {
                                (true, Some(fire)) if sent < *fire => {
                                    first_held = Some(first_held.map_or(now, |at| at.min(now)));
                                }
                                (true, _) => {}
                                (false, Some(fire)) if now >= *fire && now < *fire + DURING => {
                                    during.saturating_record(latency);
                                }
                                (false, _) => outside.saturating_record(latency),
                            }
                        }
                        (outside, during, first_held)
                    }));
                }
                for (id, socket) in sockets.iter().enumerate() {
                    let addresses = &addresses;
                    scope.spawn(move || {
                        let interval = Duration::from_secs(1) / PER_SECOND as u32;
                        let started = Instant::now();
                        let mut payload = vec![id as u8; 200];
                        let mut sent = 0u32;
                        while started.elapsed() < run {
                            let to =
                                (id + 1 + sent as usize % (addresses.len() - 1)) % addresses.len();
                            let at = origin.elapsed().as_nanos() as u64;
                            payload[..8].copy_from_slice(&at.to_le_bytes());
                            let message = WireMessage::Cadence(Bytes::copy_from_slice(&payload));
                            socket
                                .send_to(&frame(id as u64, &message), addresses[to])
                                .expect("sends");
                            sent += 1;
                            if let Some(wait) = (interval * sent).checked_sub(started.elapsed()) {
                                std::thread::sleep(wait);
                            }
                        }
                    });
                }
                if let Some((node, at)) = burst {
                    std::thread::sleep(at);
                    let bound = sockets[node as usize].local_addr().expect("bound");
                    fired.set(Instant::now()).expect("fired once");
                    mux.up(node, 1, bound);
                }
                drains
                    .into_iter()
                    .map(|drain| drain.join().expect("drained"))
                    .collect()
            });
        std::thread::sleep(
            end.saturating_duration_since(Instant::now()) + Duration::from_millis(50),
        );
        let report = mux.stop();
        let (mut outside, mut during) = (hold_histogram(), hold_histogram());
        let mut first_held = None::<Instant>;
        for (one, other, first) in drained {
            outside.add(one).expect("same bounds");
            during.add(other).expect("same bounds");
            first_held = [first_held, first].into_iter().flatten().min();
        }
        let forwarded: u64 = report.counts.values().map(|counts| counts.forwarded).sum();
        println!(
            "{what}: n={validators} rules={armed} {PER_SECOND}/s/node {run:?}: \
             forwarded={forwarded} kernel_drops={:?} max_per_wake={}",
            report.kernel_drops, report.max_per_wake,
        );
        println!(
            "  mux relay lag (undelayed, C11): {}",
            quantiles(&report.hold)
        );
        println!("  end-to-end undelayed: {}", quantiles(&outside));
        if let Some(Ok(releases)) = &report.releases {
            let lag = crate::run_record::ReleaseLag::of(releases, report.unreleased);
            println!(
                "  release lag raw: {}; idle {}; unreleased {:?}",
                quantiles(&releases.lag),
                quantiles(&releases.idle),
                report.unreleased,
            );
            lag.print("mux");
        }
        if let Some(fire) = fired.get() {
            println!(
                "  burst: end-to-end undelayed within {DURING:?} of the fire: {}; fire -> first \
                 held frame received {:?}; held by trigger {:?}",
                quantiles(&during),
                first_held.map(|at| at.saturating_duration_since(*fire)),
                report.wire,
            );
        }
    }

    #[test]
    #[ignore = "a measurement"]
    fn hold_at_4_and_16() {
        let unmatched = Match::any().kinds(["unmatched"]);
        let rules = || {
            vec![
                rule(0..1_000, unmatched.clone(), Action::Drop),
                rule(0..1_000, unmatched.clone(), Action::Delay(LATER)),
            ]
        };
        for validators in [4, 16] {
            for rules in [Vec::new(), rules()] {
                let load = Load {
                    validators,
                    rules,
                    delayed: |_| false,
                    burst: None,
                };
                under_load("relay", load, Duration::from_secs(10));
            }
        }
    }

    #[test]
    #[ignore = "a measurement"]
    fn delay_excess_at_4_and_16() {
        for validators in [4, 16] {
            for millis in [1, 10, 100] {
                let by = Action::Delay(Duration::from_millis(millis));
                let load = Load {
                    validators,
                    rules: vec![rule(0..1_000, Match::any().from([0]), by)],
                    delayed: |from| from == 0,
                    burst: None,
                };
                under_load(
                    &format!("delay node 0 by {millis}ms"),
                    load,
                    Duration::from_secs(10),
                );
            }
        }
    }

    #[test]
    #[ignore = "a measurement"]
    fn every_link_delayed_at_16() {
        for millis in [1, 10, 100] {
            let by = Action::Delay(Duration::from_millis(millis));
            let load = Load {
                validators: 16,
                rules: vec![rule(0..1_000, Match::any(), by)],
                delayed: |_| true,
                burst: None,
            };
            under_load(
                &format!("delay every link by {millis}ms"),
                load,
                Duration::from_secs(10),
            );
        }
    }

    #[test]
    #[ignore = "a measurement"]
    fn a_held_burst_at_16() {
        let hold = Action::Hold(Hold {
            until: Trigger::Booted {
                node: 15,
                incarnation: 1,
            },
            after: Duration::ZERO,
            cap: Offset::deadline(1) + Duration::from_secs(60),
        });
        let load = Load {
            validators: 16,
            rules: vec![rule(0..1_000, Match::any().from(0..7), hold)],
            delayed: |from| from < 7,
            burst: Some((15, Duration::from_secs(1))),
        };
        under_load("held burst", load, Duration::from_secs(3));
    }
}
