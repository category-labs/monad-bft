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

//! A sync validator `Node` as a monad-sim process over the bytes wire form
//! (so every codec runs), and the checks the scenarios share.
//!
//! A `SimNode` is built from a factory (config + stores -> node), so a crash
//! drops the node and keeps its `NodeStores`, and a restart builds a fresh
//! node from them inside the restart step.

mod check;
pub mod equivocator;
mod network;
mod record;
mod stores;
mod wire;

use std::{
    collections::{BTreeMap, BTreeSet},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use monad_mcp_common::spec::ProposalHeader as _;
use monad_mcp_node::da;
use monad_pq_api::{
    Component, EpochHandle, Metablock, NodeId, Slot, SlotLifecycle, Timestamp, WirePriority,
    ledger::ExecState,
    network::{WireInbound, WireOutbound},
    persist::PersistStore,
    state_sync::StateSyncOutput,
    transport::TransportInput,
};
use monad_pq_net::{
    network::node_ids,
    transport::{MAX_BYTES_PER_SENDER, MAX_IN_FLIGHT},
    wire::{FRAGMENT_PAYLOAD_LEN, MAX_FRAGMENTS, WireMessage},
};
use monad_pq_node::{
    Node, NodeOutput, NodeStores,
    config::Config,
    ledger_sink::LedgerRecord,
    router::{Effect, NodeRouter, Observation, Routed, Router, Sink},
};
use monad_sim::{CancelToken, ClockDiff, Ctx, Handle, StepLabel, Time};
use monad_sim_swarm::{Link, Net, Network, Parallel, SimClient, Swarm};
use rapidhash::v3::{DEFAULT_RAPID_SECRETS, RapidStreamHasherV3, rapidhash_v3};
use serde::Serialize;

pub use self::{
    check::{
        assert_blocks_agree, assert_blocks_agree_from, assert_commits_agree, assert_committed_on,
        assert_emitted_blocks_agree, assert_no_equivocation, describe, run_digest, summarize,
    },
    network::{
        DelayRule, DropRule, drop_any, geo, geo_network, lane_slots, priority_class,
        relayed_chunks, reliable, silent_proposers, wan_links,
    },
    record::{KindTraffic, Sent, SentVote, Traffic},
    wire::{
        SimMessage, cadence_message, cadence_slot, chain_sync_message, coda_of, da_scope,
        inbound_cadence, message_slot, ml_dsa_44_surcharge, outbound_cadence, send_cadence,
        sim_wire_size, wire_kind,
    },
};
pub(crate) use self::{
    network::{Scoped, ScopedDelay, ScopedDrop, jittered_over},
    record::Poisoned,
};
pub use crate::recorder::{VoteKey, cadence_of};
use crate::{
    configgen::{ConfigGen, ConfigTweak, deadline_of_slot},
    files,
    mover::{Completion, Counters, Datagram, Mover, PartialShape, SentFragment},
    offset::Offset,
    recorder::{Recorder, vote_key},
    scenario::{FragmentAttack, InjectFragment, PersistLog},
};

pub const LATENCY: Duration = Duration::from_millis(10);

const FORGER: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 9_000));

pub fn time_of(at: Timestamp) -> Time {
    Time(i128::try_from(at.as_nanos()).expect("timestamp fits the sim clock"))
}

pub fn timestamp_of(time: Time) -> Timestamp {
    Timestamp::from_nanos(u128::try_from(time.0).expect("the sim clock is past genesis"))
}

pub fn at_deadline(slot: u64) -> Time {
    time_of(deadline_of_slot(slot))
}

// a run long enough for the slots below `slots` to finish everywhere
pub fn end_of(slots: u64) -> Time {
    time_at(Offset::end_of(slots))
}

pub fn time_at(offset: Offset) -> Time {
    Time(offset.as_nanos())
}

pub fn clock_diff(offset: Offset) -> ClockDiff {
    ClockDiff(offset.as_nanos())
}

pub(crate) fn offset_of(time: Time) -> Offset {
    Offset::from_nanos(time.0)
}

impl From<ClockDiff> for Offset {
    fn from(diff: ClockDiff) -> Self {
        Self::from_nanos(diff.0)
    }
}

pub type SimOutput = NodeOutput<WireMessage>;

struct Poisoning {
    attack: FragmentAttack,
    claimed: NodeId,
    ids: BTreeMap<(u32, u64), (u16, u8)>,
    datagrams: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct AttackTicks {
    pub ticks: u64,
    pub down: u64,
    pub observed: u64,
    pub target: Option<(u32, u64)>,
    pub spent_at: Option<Offset>,
}

fn partial_shape(attack: FragmentAttack, seen: SentFragment) -> PartialShape {
    let inner_kind = seen.inner_kind;
    match attack {
        FragmentAttack::Conflicting => PartialShape {
            inner_kind,
            count: seen.count,
            sent: 1,
        },
        FragmentAttack::CountMismatch => PartialShape {
            inner_kind,
            count: match usize::from(seen.count) < MAX_FRAGMENTS {
                true => seen.count + 1,
                false => seen.count - 1,
            },
            sent: 1,
        },
        FragmentAttack::SpamPartials => {
            let share = MAX_BYTES_PER_SENDER / MAX_IN_FLIGHT / FRAGMENT_PAYLOAD_LEN;
            let sent = u16::try_from(share.clamp(1, MAX_FRAGMENTS - 1)).expect("a fragment count");
            PartialShape {
                inner_kind,
                count: sent + 1,
                sent,
            }
        }
    }
}

mod sealed {
    pub trait Sealed {}
}

// A running validator, whatever its router; a crash gives its stores back.
pub trait Validator:
    sealed::Sealed
    + Component<Input = WireInbound<WireMessage>, Output = SimOutput, PersistK = (), PersistV = ()>
    + Send
{
    fn epoch_handle(&self) -> &EpochHandle;

    fn into_stores(self: Box<Self>) -> NodeStores;

    fn anchors(&self) -> &[Slot];

    fn observed(self: Box<Self>, observer: Observer) -> Box<dyn Validator>;
}

impl<R> sealed::Sealed for Node<Tap<R>, WireMessage> {}

impl<R: Router<WireMessage> + Send + 'static> Validator for Node<Tap<R>, WireMessage> {
    fn epoch_handle(&self) -> &EpochHandle {
        Node::epoch_handle(self)
    }

    fn into_stores(self: Box<Self>) -> NodeStores {
        Node::into_stores(*self)
    }

    fn anchors(&self) -> &[Slot] {
        &self.router().anchors
    }

    fn observed(self: Box<Self>, observer: Observer) -> Box<dyn Validator> {
        Box::new(self.map_router(|tap| Tap {
            observer: Some(observer),
            ..tap
        }))
    }
}

pub type Observer = Arc<Mutex<dyn FnMut(Timestamp, &Effect<WireMessage>) + Send>>;

// outermost on every sim node: it records the quorum-voted anchors
pub(crate) struct Tap<R> {
    inner: R,
    anchors: Vec<Slot>,
    observer: Option<Observer>,
}

impl<R> Tap<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            anchors: Vec::new(),
            observer: None,
        }
    }
}

impl<R: Router<WireMessage>> Router<WireMessage> for Tap<R> {
    fn route(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        if let Some(observer) = &self.observer {
            (observer.lock().expect("an earlier observer call panicked"))(now, &effect);
        }
        if let Effect::StateSync(StateSyncOutput::Anchor {
            slot,
            certified: true,
            ..
        }) = &effect
        {
            self.anchors.push(*slot);
        }
        self.inner.route(now, effect, sink);
    }
}

pub(crate) struct CrashTrigger {
    trigger: Box<dyn Fn(&WireMessage) -> bool + Send>,
    down_for: Duration,
}

// sees every output of the node as the harness takes it: the sim time, the
// node's clock, the output
pub(crate) type OutputTap = Box<dyn FnMut(Time, Timestamp, &SimOutput) + Send>;

// builds a node over the given stores: at boot and at every restart, with
// the incarnation it boots as
pub type Factory = Box<dyn FnMut(NodeStores, u32) -> Box<dyn Validator> + Send>;

pub trait ConfigSource: Send + 'static {
    fn config_for(&self, incarnation: u32) -> Config;
}

impl<F: Fn() -> Config + Send + 'static> ConfigSource for F {
    fn config_for(&self, _incarnation: u32) -> Config {
        self()
    }
}

#[derive(Clone)]
pub struct NodeSpec {
    generator: ConfigGen,
    id: u64,
    tweaks: Vec<ConfigTweak>,
}

impl NodeSpec {
    pub(crate) fn new(generator: ConfigGen, id: u64) -> Self {
        Self {
            generator,
            id,
            tweaks: Vec::new(),
        }
    }

    pub fn id(&self) -> NodeId {
        NodeId::dummy(self.id)
    }

    pub fn with_config(mut self, tweak: impl Fn(&mut Config) + Send + Sync + 'static) -> Self {
        self.tweaks.push(Arc::new(tweak));
        self
    }

    pub fn validator(self) -> SimNode {
        SimNode::new(self.id(), factory(self.clone())).specified_by(self)
    }

    pub fn wrap_router<R: Router<WireMessage> + Send + 'static>(
        self,
        wrap: impl FnMut(NodeRouter, &Config, &EpochHandle) -> R + Send + 'static,
    ) -> SimNode {
        SimNode::new(self.id(), wrapped_factory(self.clone(), wrap)).specified_by(self)
    }

    pub fn mute(self) -> SimNode {
        SimNode::new(self.id(), mute(self.clone())).specified_by(self)
    }
}

impl ConfigSource for NodeSpec {
    fn config_for(&self, incarnation: u32) -> Config {
        let mut config = self.generator.node_incarnation(self.id, incarnation);
        for tweak in &self.tweaks {
            tweak(&mut config);
        }
        config
    }
}

// the factory of a plain validator of this config
pub fn factory(config: impl ConfigSource) -> Factory {
    Box::new(move |stores, incarnation| {
        let node: Node = Node::new(&config.config_for(incarnation), stores).expect("config builds");
        Box::new(node.map_router(Tap::new))
    })
}

pub fn wrapped_factory<R: Router<WireMessage> + Send + 'static>(
    config: impl ConfigSource,
    mut wrap: impl FnMut(NodeRouter, &Config, &EpochHandle) -> R + Send + 'static,
) -> Factory {
    Box::new(move |stores, incarnation| {
        let config = config.config_for(incarnation);
        let node: Node = Node::new(&config, stores).expect("config builds");
        let epoch_handle = node.epoch_handle().clone();
        Box::new(node.map_router(|router| Tap::new(wrap(router, &config, &epoch_handle))))
    })
}

// A validator that receives and computes as a correct one, but none of its
// messages reaches the wire: no votes, no Coda messages, no proposals, no
// answers to pulls.
pub struct Mute<R = NodeRouter> {
    inner: R,
}

impl<R> Mute<R> {
    pub fn new(inner: R, _config: &Config, _epoch_handle: &EpochHandle) -> Self {
        Self { inner }
    }
}

struct NoWire<'a, S>(&'a mut S);

impl<W, S: Sink<Routed<W>>> Sink<Routed<W>> for NoWire<'_, S> {
    fn send(&mut self, routed: Routed<W>) {
        if !matches!(routed, Routed::Transport(TransportInput::ToWire(_))) {
            self.0.send(routed);
        }
    }
}

impl<W, R: Router<W>> Router<W> for Mute<R> {
    fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
        self.inner.route(now, effect, &mut NoWire(sink));
    }
}

// the factory of a mute validator of this config
pub fn mute(config: impl ConfigSource) -> Factory {
    wrapped_factory(config, Mute::new)
}

pub struct SimNode {
    id: NodeId,
    factory: Factory,
    // None while down after a crash; its stores are kept in `stores`
    node: Option<Box<dyn Validator>>,
    stores: Option<NodeStores>,
    store_dir: Option<PathBuf>,
    // the table of a slot names the recipients of a wire message
    epoch_handle: EpochHandle,

    recorder: Recorder,
    ledger: BTreeMap<Slot, LedgerRecord>,
    sends: Option<Vec<Sent>>,
    speculated: BTreeMap<Slot, Metablock>,
    agreed_cap: Slot,
    exec_cap: Slot,
    // the Ledger's latest Executed, the one at the last crash, and the first
    // one each boot emitted (the recovered state)
    executed: Option<ExecState>,
    executed_at_crash: Option<ExecState>,
    executed_at_boot: Option<ExecState>,
    // the last block emitted before the last crash
    last_block_at_crash: Option<Slot>,
    // the last block emitted when the boot's first state was reported
    last_block_at_boot_state: Option<Slot>,
    // sends whose recipients the epoch could not resolve
    unroutable: u64,
    // Cadence messages received, by (sender, bytes) hash
    received_cadence: BTreeSet<u64>,
    // slots a repeat carried here: the first copy of a message to arrive was
    // a resend, before this node committed the slot
    carried: BTreeSet<Slot>,
    // per (slot, lane), the pids of the envelopes whose chunks arrived here
    chunk_pids: BTreeMap<(Slot, usize), BTreeSet<[u8; 32]>>,

    // hashes every message delivered to this node, with its time
    delivery_hasher: RapidStreamHasherV3<'static>,
    traffic: BTreeMap<&'static str, KindTraffic>,
    anchors_taken: usize,
    // Cadence messages sent again to the same recipient (the repeater)
    sent_cadence: BTreeSet<u64>,
    resent: u64,
    // crash right after sending a matching message, restart after a delay
    crash_on: Option<CrashTrigger>,
    crash_now: Option<Duration>,
    tap: Option<OutputTap>,
    observer: Option<Observer>,
    drops: Arc<[ScopedDrop]>,
    delays: Arc<[ScopedDelay]>,
    // the node's clock reads sim time + clock_offset
    clock_offset: ClockDiff,
    spec: Option<NodeSpec>,
    mover: Option<Mover>,
    forged_msg_id: u64,
    attack_ticks: BTreeMap<usize, AttackTicks>,
    poisoned: BTreeMap<usize, Poisoning>,
    arrivals: BTreeMap<NodeId, (u64, u64)>,
    // down: crashed, or not booted yet; it neither steps nor receives
    down: bool,
    incarnation: u32,
    due_alarm: Option<(Time, CancelToken)>,
    me: Option<Handle<Self>>,
    net: Option<Handle<Net<NodeId, SimMessage>>>,
}

impl SimNode {
    pub fn new(id: NodeId, mut factory: Factory) -> Self {
        let node = factory(NodeStores::in_memory(), 0);
        let epoch_handle = node.epoch_handle().clone();
        Self {
            id,
            factory,
            node: Some(node),
            stores: None,
            store_dir: None,
            epoch_handle,
            recorder: Recorder::default(),
            ledger: BTreeMap::new(),
            sends: None,
            speculated: BTreeMap::new(),
            executed: None,
            executed_at_crash: None,
            executed_at_boot: None,
            last_block_at_crash: None,
            last_block_at_boot_state: None,
            unroutable: 0,
            received_cadence: BTreeSet::new(),
            carried: BTreeSet::new(),
            chunk_pids: BTreeMap::new(),
            agreed_cap: Slot::FIRST,
            exec_cap: Slot::FIRST,
            delivery_hasher: RapidStreamHasherV3::new(&DEFAULT_RAPID_SECRETS),
            traffic: BTreeMap::new(),
            anchors_taken: 0,
            sent_cadence: BTreeSet::new(),
            resent: 0,
            crash_on: None,
            crash_now: None,
            tap: None,
            observer: None,
            drops: Arc::new([]),
            delays: Arc::new([]),
            clock_offset: ClockDiff(0),
            spec: None,
            mover: None,
            forged_msg_id: 0,
            attack_ticks: BTreeMap::new(),
            poisoned: BTreeMap::new(),
            arrivals: BTreeMap::new(),
            down: false,
            incarnation: 0,
            due_alarm: None,
            me: None,
            net: None,
        }
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    // the node's clock runs `offset` ahead of sim time (behind if negative)
    pub fn with_clock_offset(mut self, offset: ClockDiff) -> Self {
        self.clock_offset = offset;
        self
    }

    // `tap` sees every output of the node, of all its incarnations, before
    // the harness acts on it
    pub fn tap_outputs(
        mut self,
        tap: impl FnMut(Time, Timestamp, &SimOutput) + Send + 'static,
    ) -> Self {
        self.tap = Some(Box::new(tap));
        self
    }

    pub fn log_sends(mut self) -> Self {
        self.sends.get_or_insert_with(Vec::new);
        self
    }

    pub(crate) fn observed_by(mut self, observer: Observer) -> Self {
        self.node = self
            .node
            .take()
            .map(|node| node.observed(Arc::clone(&observer)));
        self.observer = Some(observer);
        self
    }

    pub(crate) fn with_wire_rules(
        mut self,
        drops: Arc<[ScopedDrop]>,
        delays: Arc<[ScopedDelay]>,
    ) -> Self {
        self.drops = drops;
        self.delays = delays;
        self
    }

    fn specified_by(mut self, spec: NodeSpec) -> Self {
        self.spec = Some(spec);
        self
    }

    pub(crate) fn specified(&self) -> bool {
        self.spec.is_some()
    }

    pub(crate) fn with_file_stores(mut self, dir: PathBuf) -> Self {
        assert_eq!(self.incarnation, 0, "file stores from the first boot");
        self.store_dir = Some(dir);
        let stores = self.boot_stores();
        let node = self.build(stores);
        self.epoch_handle = node.epoch_handle().clone();
        self.node = Some(node);
        self
    }

    pub(crate) fn with_transport(mut self) -> Self {
        self.mover = Some(Mover::default());
        self
    }

    pub fn frames(&self) -> Counters {
        let Some(mover) = &self.mover else {
            return Counters::default();
        };
        let node = u64::from(self.id);
        (0..=self.incarnation).fold(Counters::default(), |sum, incarnation| {
            let counters = mover.counters(node, incarnation);
            Counters {
                frames_sent: sum.frames_sent + counters.frames_sent,
                frames_received: sum.frames_received + counters.frames_received,
                fragmented_reassembled: sum.fragmented_reassembled
                    + counters.fragmented_reassembled,
            }
        })
    }

    // down from time 0 until `restart`: a late start
    pub fn start_down(mut self) -> Self {
        self.down = true;
        self
    }

    // boots the node: recovery from its stores, then the first step
    pub(crate) fn init(&mut self, ctx: &mut Ctx) {
        let _span = self.span().entered();
        if self.down {
            return;
        }
        if let (Some(mover), Some(spec)) = (&mut self.mover, &self.spec) {
            let config = spec.config_for(self.incarnation);
            mover.boot(&config, self.incarnation, self.epoch_handle.clone());
        }
        let now = self.local_now(ctx);
        self.node_mut().recovered(now);
        self.process(ctx);
    }

    // the node loses its state, its messages and timers; its stores stay
    pub fn crash(&mut self) {
        self.take_anchors();
        self.down = true;
        self.executed_at_crash = self.executed;
        self.last_block_at_crash = self.recorder.blocks().keys().next_back().copied();
        if let Some((_, token)) = self.due_alarm.take() {
            token.cancel();
        }
        if let Some(node) = self.node.take() {
            let stores = node.into_stores();
            if self.store_dir.is_none() {
                self.stores = Some(stores);
            }
        }
        if let Some(mover) = &mut self.mover {
            mover.down(u64::from(self.id));
        }
    }

    // a fresh node over the kept stores boots now (after a crash, or a
    // late start). What the harness recorded of earlier incarnations stays.
    pub fn restart(&mut self, ctx: &mut Ctx) {
        self.take_anchors();
        self.incarnation += 1;
        let stores = self.boot_stores();
        let node = self.build(stores);
        self.anchors_taken = 0;
        self.epoch_handle = node.epoch_handle().clone();
        self.node = Some(node);
        self.down = false;
        self.executed_at_boot = None;
        if let Some((_, token)) = self.due_alarm.take() {
            token.cancel();
        }
        self.init(ctx);
    }

    fn boot_stores(&mut self) -> NodeStores {
        let kept = match self.node.take() {
            Some(node) => Some(node.into_stores()),
            None => self.stores.take(),
        };
        let Some(dir) = &self.store_dir else {
            return kept.unwrap_or_else(NodeStores::in_memory);
        };
        drop(kept);
        let mut torn_tails = Vec::new();
        let stores = stores::open(dir, &mut torn_tails);
        for (log, dropped) in torn_tails {
            self.recorder.torn_tail(self.incarnation, log, dropped);
        }
        stores
    }

    fn build(&mut self, stores: NodeStores) -> Box<dyn Validator> {
        let node = (self.factory)(stores, self.incarnation);
        match &self.observer {
            Some(observer) => node.observed(Arc::clone(observer)),
            None => node,
        }
    }

    fn scheduled_restart(&mut self, ctx: &mut Ctx) {
        if self.down {
            self.recorder.restarted();
        }
        self.restart(ctx)
    }

    // while down: the next boot finds an empty Ledger store, the others kept
    pub(crate) fn wipe_ledger_store(&mut self) {
        assert!(self.down, "wipe a store only while down");
        if let Some(dir) = &self.store_dir {
            files::remove(dir, &[PersistLog::Ledger]);
        } else if let Some(stores) = &mut self.stores {
            stores.ledger = Box::new(PersistStore::default());
        }
    }

    // the next boot finds every store empty, its persist lost
    pub(crate) fn wipe_stores(&mut self) {
        assert!(self.down, "wipe stores only while down");
        match &self.store_dir {
            Some(dir) => files::remove(dir, &files::LOGS),
            None => self.stores = Some(NodeStores::in_memory()),
        }
        self.recorder.persist_lost(self.incarnation + 1);
    }

    pub(crate) fn tear_logs(&mut self, logs: &[PersistLog]) {
        assert!(self.down, "tear a log only while down");
        let dir = self
            .store_dir
            .as_ref()
            .expect("a torn restart needs .storage(Storage::File)");
        for log in logs {
            if let Some(tear) = files::tear(dir, *log) {
                self.recorder.tore(self.incarnation + 1, *log, tear);
            }
        }
    }

    fn take_anchors(&mut self) {
        let Some(node) = &self.node else {
            return;
        };
        let anchors = &node.anchors()[self.anchors_taken..];
        for slot in anchors {
            self.recorder.anchor(self.incarnation, *slot);
        }
        self.anchors_taken += anchors.len();
    }

    fn node_mut(&mut self) -> &mut Box<dyn Validator> {
        self.node.as_mut().expect("a node while up")
    }

    fn handle_due(&mut self, ctx: &mut Ctx) {
        let _span = self.span().entered();
        self.due_alarm = None;
        if self.down {
            return;
        }
        let now = self.local_now(ctx);
        self.node_mut().handle_due(now);
        self.process(ctx);
    }

    // turn every pending node output into a sim step or a record, then
    // re-arm the timer
    fn process(&mut self, ctx: &mut Ctx) {
        let local = self.local_now(ctx);
        while let Some(output) = self.node_mut().poll() {
            if let Some(tap) = &mut self.tap {
                tap(ctx.now(), local, &output);
            }
            match output {
                NodeOutput::Transport(outbound) => self.transmit(outbound, ctx),
                NodeOutput::Peers(peers) => self.feed_transport(TransportInput::Peers(peers)),
                NodeOutput::Epoch(epoch_handle) => {
                    self.feed_transport(TransportInput::Epoch(epoch_handle.clone()));
                    self.epoch_handle = epoch_handle;
                }
                NodeOutput::Block(record) => {
                    let at = offset_of(ctx.now());
                    if self.recorder.block(record.entry.clone(), record.path, at) {
                        self.ledger.insert(record.entry.slot, record);
                    }
                }
                NodeOutput::Observed(observation) => self.observe(observation, ctx.now()),
            }
            // the rest of this step's outputs are lost with the node
            if let Some(down_for) = self.crash_now.take() {
                self.crash();
                let me = self.me.expect("node not wired");
                let label = StepLabel::source("restart");
                ctx.schedule(me, ctx.now() + down_for, label, |node, ctx| {
                    node.restart(ctx)
                });
                return;
            }
        }
        self.take_anchors();
        self.arm_due_alarm(ctx);
    }

    // crash right after the first sent message `trigger` matches, and boot
    // again from the kept stores `down_for` later
    pub fn crash_on_send(
        mut self,
        trigger: impl Fn(&WireMessage) -> bool + Send + 'static,
        down_for: Duration,
    ) -> Self {
        self.crash_on = Some(CrashTrigger {
            trigger: Box::new(trigger),
            down_for,
        });
        self
    }

    fn observe(&mut self, observation: Observation, now: Time) {
        match observation {
            Observation::Commit(slot, metablock, path) => {
                self.recorder.commit(slot, metablock, path, offset_of(now));
            }
            Observation::SpeculativeCommit(slot, metablock) => {
                self.speculated.entry(slot).or_insert(metablock);
            }
            Observation::Lifecycle(SlotLifecycle::CapAgreed { cap }) => {
                self.agreed_cap = self.agreed_cap.max(cap);
            }
            Observation::Lifecycle(SlotLifecycle::ExecAgreed { cap }) => {
                self.exec_cap = self.exec_cap.max(cap);
            }
            Observation::Executed(state) => {
                self.executed = Some(state);
                if self.executed_at_boot.is_none() {
                    self.executed_at_boot = Some(state);
                    self.last_block_at_boot_state =
                        self.recorder.blocks().keys().next_back().copied();
                }
            }
            Observation::Lifecycle(_) | Observation::BlockEntry(_) => {}
        }
    }

    fn feed_transport(&mut self, input: TransportInput<WireMessage>) {
        if let Some(mover) = &mut self.mover {
            mover.send(u64::from(self.id), input);
        }
    }

    fn framed(
        &mut self,
        outbound: &WireOutbound<WireMessage>,
    ) -> Option<BTreeMap<NodeId, Vec<Datagram>>> {
        let mover = self.mover.as_mut()?;
        let input = TransportInput::ToWire(outbound.clone());
        let mut framed: BTreeMap<NodeId, Vec<Datagram>> = BTreeMap::new();
        for datagram in mover.send(u64::from(self.id), input) {
            if let Some(node) = mover.node_of(datagram.to) {
                framed
                    .entry(NodeId::dummy(node))
                    .or_default()
                    .push(datagram);
            }
        }
        Some(framed)
    }

    // every message the node sends goes out through its network stack
    fn transmit(&mut self, outbound: WireOutbound<WireMessage>, ctx: &mut Ctx) {
        let net = self.net.expect("node not wired");
        let mut framed = self.framed(&outbound);
        if !self.attack_ticks.is_empty() {
            self.note_spent(offset_of(ctx.now()));
        }
        let WireOutbound { to, message, qos } = outbound;
        let Some(to) = node_ids(&to, &self.epoch_handle) else {
            self.unroutable += 1;
            return;
        };
        let message = SimMessage::new(message, qos);
        if let Some(key) = vote_key(&message.message) {
            let bytes = message.message.payload();
            self.recorder.vote_sent(key, self.incarnation, bytes);
        }
        let mut deliveries = Vec::with_capacity(to.len());
        for node in to {
            let mut copy = message.clone();
            let traffic = self.traffic.entry(message.kind).or_default();
            if let Some(framed) = &mut framed {
                let Some(frames) = framed.remove(&node) else {
                    traffic.dropped_by_sending_transport.add(&message.message);
                    continue;
                };
                copy.frames = frames;
            }
            traffic.sent.add(&message.message);
            if let WireMessage::Cadence(bytes) = &message.message {
                let mut key = u64::from(node).to_le_bytes().to_vec();
                key.extend_from_slice(bytes);
                if !self.sent_cadence.insert(rapidhash_v3(&key)) {
                    self.resent += 1;
                    copy.resend = true;
                }
            }
            deliveries.push((node, copy));
        }
        if let Some(crash) = &self.crash_on
            && (crash.trigger)(&message.message)
        {
            self.crash_now = Some(crash.down_for);
            self.crash_on = None;
        }
        let now = ctx.now();
        let mut batches: BTreeMap<Duration, Vec<(NodeId, SimMessage)>> = BTreeMap::new();
        for (to, copy) in deliveries {
            let (held, delays) = self.held(now, &message.message, to);
            let link = Link {
                now: now + held,
                from: self.id,
                to,
            };
            let dropped = self.drops.iter().filter(|rule| rule.drops(&link, &copy));
            if dropped.count() == 0 {
                delays.iter().for_each(|delay| delay.tally());
                batches.entry(held).or_default().push((to, copy));
            }
        }
        if let Some(sends) = &mut self.sends
            && !batches.is_empty()
        {
            let to = batches
                .iter()
                .flat_map(|(held, batch)| batch.iter().map(move |(to, _)| (*to, now + *held)))
                .collect();
            sends.push(Sent {
                at: now,
                kind: message.kind,
                message: message.message,
                to,
            });
        }
        for (held, deliveries) in batches {
            ctx.schedule(
                net,
                now + held,
                StepLabel::source("send"),
                move |net, ctx| {
                    for (to, message) in deliveries {
                        net.send(ctx, to, message);
                    }
                },
            );
        }
    }

    fn held(&self, now: Time, message: &WireMessage, to: NodeId) -> (Duration, Vec<&ScopedDelay>) {
        let (delays, held): (Vec<&ScopedDelay>, Vec<Duration>) = self
            .delays
            .iter()
            .filter_map(|delay| Some((delay, delay.holds(self.id, now, message, to)?)))
            .unzip();
        (held.into_iter().sum(), delays)
    }

    // one step at next_due; a due already passed fires now
    fn arm_due_alarm(&mut self, ctx: &mut Ctx) {
        let me = self.me.expect("node not wired");
        let at = self
            .node_mut()
            .next_due()
            .map(|due| (time_of(due) - self.clock_offset).max(ctx.now()));
        if self.due_alarm.as_ref().map(|(at, _)| *at) == at {
            return;
        }
        if let Some((_, token)) = self.due_alarm.take() {
            token.cancel();
        }
        if let Some(at) = at {
            let token = ctx.schedule(me, at, StepLabel::source("due"), |node, ctx| {
                node.handle_due(ctx)
            });
            self.due_alarm = Some((at, token));
        }
    }

    // the clock reads sim time plus clock_offset; before the epoch, the epoch
    fn local_now(&self, ctx: &Ctx) -> Timestamp {
        let local = ctx.now() + self.clock_offset;
        timestamp_of(local.max(Time(0)))
    }

    fn record_received(&mut self, from: NodeId, message: &WireMessage, resend: bool) {
        match message {
            WireMessage::Cadence(bytes) => {
                let mut key = u64::from(from).to_le_bytes().to_vec();
                key.extend_from_slice(bytes);
                let first = self.received_cadence.insert(rapidhash_v3(&key));
                let Some(slot) = cadence_of(message).map(|m| cadence_slot(&m)) else {
                    return;
                };
                if first && resend && !self.recorder.commits().contains_key(&slot) {
                    self.carried.insert(slot);
                }
            }
            WireMessage::Chunk(bytes) => {
                let Ok(dissemination) = da::Dissemination::read(bytes.clone()) else {
                    return;
                };
                let header = &dissemination.header;
                let scope = header.scope;
                let pid = *header.pid().as_bytes();
                let key = (scope.slot, usize::from(scope.lane));
                self.chunk_pids.entry(key).or_default().insert(pid);
            }
            _ => {}
        }
    }

    fn record_delivery(&mut self, at: Time, from: NodeId, message: &WireMessage) {
        let hasher = &mut self.delivery_hasher;
        hasher.write(&at.0.to_le_bytes());
        hasher.write(&u64::from(from).to_le_bytes());
        hasher.write(&[message.kind()]);
        let bytes = message.payload();
        hasher.write(&(bytes.len() as u64).to_le_bytes());
        hasher.write(bytes);
    }

    fn deliver(&mut self, sender: NodeId, message: SimMessage, ctx: &mut Ctx) -> u64 {
        let _span = self.span().entered();
        if self.down {
            let traffic = self.traffic.entry(message.kind).or_default();
            traffic.discarded.add(&message.message);
            return 0;
        }
        let now = self.local_now(ctx);
        let SimMessage {
            message,
            kind,
            resend,
            frames,
            ..
        } = message;
        let inbound = match &mut self.mover {
            None => Some(WireInbound { sender, message }),
            Some(mover) => {
                let honest = !frames.is_empty();
                let frames = match honest {
                    true => frames,
                    false => {
                        let me = mover.address_of(u64::from(self.id)).expect("booted");
                        let from = mover.address_of(u64::from(sender)).unwrap_or(FORGER);
                        let msg_id = self.forged_msg_id;
                        self.forged_msg_id += 1;
                        let forged = mover.forge(from, me, sender, msg_id, &message);
                        forged.unwrap_or_else(|| {
                            panic!(
                                "an injected {kind} of {} bytes is over the transport's largest \
                                 message, so it cannot be framed: inject a smaller one",
                                message.payload().len()
                            )
                        })
                    }
                };
                let inbound = frames.iter().fold(None, |found, datagram| {
                    mover.receive(now, datagram).or(found)
                });
                if honest {
                    let arrivals = self.arrivals.entry(sender).or_default();
                    arrivals.0 += 1;
                    arrivals.1 += u64::from(inbound.is_some());
                }
                if inbound.is_none() {
                    let traffic = self.traffic.entry(kind).or_default();
                    traffic.dropped_by_receiving_transport.add(&message);
                }
                inbound
            }
        };
        let Some(inbound) = inbound else {
            return 0;
        };
        self.hand(inbound, kind, resend, ctx)
    }

    fn hand(
        &mut self,
        inbound: WireInbound<WireMessage>,
        kind: &'static str,
        resend: bool,
        ctx: &mut Ctx,
    ) -> u64 {
        let now = self.local_now(ctx);
        let traffic = self.traffic.entry(kind).or_default();
        traffic.delivered.add(&inbound.message);
        self.record_delivery(ctx.now(), inbound.sender, &inbound.message);
        self.record_received(inbound.sender, &inbound.message, resend);
        self.node_mut().handle(now, inbound);
        self.process(ctx);
        1
    }

    fn attack_tick(&mut self, op: usize, ahead: u64) -> Option<SentFragment> {
        let down = self.down;
        let incarnation = self.incarnation;
        let ticks = self.attack_ticks.entry(op).or_default();
        ticks.ticks += 1;
        ticks.down += u64::from(down);
        let seen = self.mover.as_ref()?.last_sent(u64::from(self.id))?;
        ticks.observed += 1;
        ticks.target = Some((incarnation, seen.msg_id.wrapping_add(ahead)));
        ticks.spent_at = None;
        Some(seen)
    }

    fn note_spent(&mut self, now: Offset) {
        let (Some(mover), incarnation) = (&self.mover, self.incarnation) else {
            return;
        };
        let Some(last) = mover.last_sent(u64::from(self.id)) else {
            return;
        };
        for ticks in self.attack_ticks.values_mut() {
            let reached = ticks.target.is_some_and(|(of, target)| {
                of == incarnation && last.msg_id.wrapping_sub(target) < 1 << 63
            });
            if reached && ticks.spent_at.is_none() {
                ticks.spent_at = Some(now);
            }
        }
    }

    fn poison(
        &mut self,
        op: usize,
        attack: FragmentAttack,
        claimed: NodeId,
        seen: SentFragment,
        ahead: u64,
        ctx: &mut Ctx,
    ) {
        let _span = self.span().entered();
        if self.down {
            return;
        }
        let now = self.local_now(ctx);
        let Some(mover) = &mut self.mover else {
            return;
        };
        let me = mover.address_of(u64::from(self.id)).expect("booted");
        let shape = partial_shape(attack, seen);
        let poisoning = self.poisoned.entry(op).or_insert_with(|| Poisoning {
            attack,
            claimed,
            ids: BTreeMap::new(),
            datagrams: 0,
        });
        let mut completed = Vec::new();
        for msg_id in (1..=ahead).map(|k| seen.msg_id.wrapping_add(k)) {
            let datagrams = mover.forge_partial(FORGER, me, claimed, msg_id, shape);
            poisoning.datagrams += datagrams.len() as u64;
            poisoning
                .ids
                .entry((self.incarnation, msg_id))
                .or_insert((shape.count, shape.inner_kind));
            completed.extend(
                datagrams
                    .iter()
                    .filter_map(|datagram| mover.receive(now, datagram)),
            );
        }
        for inbound in completed {
            let kind = wire_kind(&inbound.message);
            self.hand(inbound, kind, false, ctx);
        }
    }

    pub(crate) fn expire_partials(&mut self, at: Time) {
        let now = timestamp_of((at + self.clock_offset).max(Time(0)));
        if let Some(mover) = &mut self.mover {
            mover.expire(now);
        }
    }

    pub(crate) fn attack_ticks_of(&self, op: usize) -> AttackTicks {
        self.attack_ticks.get(&op).copied().unwrap_or_default()
    }

    pub(crate) fn poisoned_by(&self, op: usize) -> Poisoned {
        self.poisoned
            .get(&op)
            .map_or_else(Poisoned::default, |poisoning| self.tally(poisoning))
    }

    pub fn arrivals_from(&self, sender: NodeId) -> (u64, u64) {
        self.arrivals.get(&sender).copied().unwrap_or_default()
    }

    fn tally(&self, poisoning: &Poisoning) -> Poisoned {
        let Some(mover) = &self.mover else {
            return Poisoned::default();
        };
        let (node, claimed) = (u64::from(self.id), poisoning.claimed);
        let mut tally = Poisoned {
            ids: poisoning.ids.len() as u64,
            datagrams: poisoning.datagrams,
            ..Poisoned::default()
        };
        for ((incarnation, msg_id), forged) in &poisoning.ids {
            let Some(trace) = mover.trace(node, *incarnation, claimed, *msg_id) else {
                continue;
            };
            if trace.activated() {
                let honest = (trace.honest_fragments, trace.honest_inner_kind);
                match poisoning.attack.kills_as(*forged, honest) {
                    true => tally.activated += 1,
                    false => tally.other_kills += 1,
                }
            }
            match trace.completion {
                Some(Completion::Honest) => tally.honest_completions += 1,
                Some(Completion::Forged) => tally.forged_completions += 1,
                None => {}
            }
        }
        for incarnation in 0..=self.incarnation {
            let incomplete = mover.incomplete(node, incarnation, claimed);
            tally.incomplete += incomplete.messages;
            tally.fully_received += incomplete.fully_received;
            if poisoning.attack == FragmentAttack::SpamPartials {
                let evicted = mover.evicted(node, incarnation, claimed);
                let evicted = evicted
                    .iter()
                    .filter(|msg_id| !poisoning.ids.contains_key(&(incarnation, **msg_id)));
                tally.activated += evicted.count() as u64;
            }
        }
        tally
    }

    fn span(&self) -> tracing::Span {
        tracing::info_span!("node", id = u64::from(self.id))
    }
}

impl SimClient for SimNode {
    type Addr = NodeId;
    type Message = SimMessage;

    fn wire(&mut self, me: Handle<Self>, net: Handle<Net<NodeId, SimMessage>>) {
        self.me = Some(me);
        self.net = Some(net);
    }

    fn receive(&mut self, sender: NodeId, message: SimMessage, ctx: &mut Ctx) {
        self.deliver(sender, message, ctx);
    }
}

pub fn parallel_check_threads() -> usize {
    sim_threads().unwrap_or(4)
}

fn sim_threads() -> Option<usize> {
    let threads = std::env::var("PQ_SIM_THREADS").ok()?;
    Some(threads.parse().expect("PQ_SIM_THREADS is a thread count"))
}

// build a swarm, sequential or parallel, and boot every node at time 0
pub fn start_swarm(
    seed: u64,
    network: Network<NodeId, SimMessage>,
    nodes: Vec<SimNode>,
    parallel: Option<Parallel<NodeId>>,
) -> Swarm<SimNode> {
    let nodes: Vec<(NodeId, SimNode)> = nodes.into_iter().map(|node| (node.id, node)).collect();
    let mut swarm = match parallel {
        None => Swarm::build(seed, network, nodes),
        Some(parallel) => Swarm::build_parallel(seed, network, nodes, parallel),
    };
    for id in swarm.node_ids() {
        let handle = swarm.handle(&id).expect("node just built");
        swarm
            .sim()
            .schedule(handle, Time(0), "init", |node, ctx| node.init(ctx));
    }
    swarm
}

pub fn crash_at(swarm: &mut Swarm<SimNode>, id: NodeId, at: Time) {
    let handle = swarm.handle(&id).expect("a node");
    swarm
        .sim()
        .schedule(handle, at, "crash", |node: &mut SimNode, _| {
            if !node.down {
                node.recorder.crashed();
            }
            node.crash()
        });
}

// a restart whose Ledger store was lost; Cadence and Chain Sync keep theirs
pub fn restart_without_ledger_at(swarm: &mut Swarm<SimNode>, id: NodeId, at: Time) {
    let handle = swarm.handle(&id).expect("a node");
    swarm
        .sim()
        .schedule(handle, at, "restart", |node: &mut SimNode, ctx| {
            node.wipe_ledger_store();
            node.scheduled_restart(ctx)
        });
}

pub(crate) fn restart_torn_at(
    swarm: &mut Swarm<SimNode>,
    id: NodeId,
    at: Time,
    logs: Vec<PersistLog>,
) {
    let handle = swarm.handle(&id).expect("a node");
    swarm
        .sim()
        .schedule(handle, at, "restart", move |node: &mut SimNode, ctx| {
            node.tear_logs(&logs);
            node.scheduled_restart(ctx)
        });
}

pub(crate) fn restart_lost_at(swarm: &mut Swarm<SimNode>, id: NodeId, at: Time) {
    let handle = swarm.handle(&id).expect("a node");
    swarm
        .sim()
        .schedule(handle, at, "restart", |node: &mut SimNode, ctx| {
            node.wipe_stores();
            node.scheduled_restart(ctx)
        });
}

#[derive(Clone, Default)]
pub(crate) struct InjectCounters {
    pub delivered: Arc<AtomicU64>,
    pub accepted: Arc<AtomicU64>,
}

// counts deliveries that find `to` up, and the messages handed to its node
pub(crate) fn inject_at(
    swarm: &mut Swarm<SimNode>,
    at: Time,
    to: NodeId,
    claimed: NodeId,
    message: WireMessage,
    counters: InjectCounters,
) {
    let handle = swarm.handle(&to).expect("a node");
    let message = SimMessage::new(message, WirePriority::High);
    swarm.sim().schedule(
        handle,
        at,
        StepLabel::source("inject"),
        move |node: &mut SimNode, ctx| {
            if !node.down {
                counters.delivered.fetch_add(1, Ordering::Relaxed);
            }
            let handed = node.deliver(claimed, message, ctx);
            counters.accepted.fetch_add(handed, Ordering::Relaxed);
        },
    );
}

// runs at the claimed sender, whose outbound ids an on-path attacker sees
pub(crate) fn inject_fragment_at(
    swarm: &mut Swarm<SimNode>,
    at: Time,
    op: usize,
    inject: &InjectFragment,
    delays: &[Duration],
) {
    let (attack, ahead) = (inject.kind, inject.ahead);
    let claimed = NodeId::dummy(inject.claimed);
    let handle = swarm.handle(&claimed).expect("a node");
    let victims: Vec<(Handle<SimNode>, Duration)> = inject
        .to
        .iter()
        .zip(delays)
        .map(|(id, delay)| (swarm.handle(&NodeId::dummy(*id)).expect("a node"), *delay))
        .collect();
    swarm.sim().schedule(
        handle,
        at,
        StepLabel::source("inject-fragment"),
        move |node: &mut SimNode, ctx| {
            let Some(seen) = node.attack_tick(op, ahead) else {
                return;
            };
            for (victim, delay) in victims {
                ctx.schedule(
                    victim,
                    ctx.now() + delay,
                    StepLabel::source("forged-fragments"),
                    move |node: &mut SimNode, ctx| {
                        node.poison(op, attack, claimed, seen, ahead, ctx)
                    },
                );
            }
        },
    );
}

pub fn restart_at(swarm: &mut Swarm<SimNode>, id: NodeId, at: Time) {
    let handle = swarm.handle(&id).expect("a node");
    swarm
        .sim()
        .schedule(handle, at, "restart", SimNode::scheduled_restart);
}
