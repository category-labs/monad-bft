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
mod wire;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use monad_mcp_common::spec::ProposalHeader as _;
use monad_mcp_node::da;
use monad_pq_api::{
    CommitPath, Component, EpochHandle, Metablock, NodeId, Slot, SlotLifecycle, Timestamp,
    WirePriority,
    ledger::ExecState,
    network::{WireInbound, WireOutbound},
    persist::PersistStore,
    state_sync::StateSyncOutput,
    transport::TransportInput,
};
use monad_pq_net::{network::node_ids, wire::WireMessage};
use monad_pq_node::{
    Node, NodeOutput, NodeStores,
    config::Config,
    ledger_sink::LedgerRecord,
    router::{Effect, NodeRouter, Observation, Routed, Router, Sink},
};
use monad_sim::{CancelToken, ClockDiff, Ctx, Handle, StepLabel, Time};
use monad_sim_swarm::{Link, Net, Network, Parallel, SimClient, Swarm};
use rapidhash::v3::{DEFAULT_RAPID_SECRETS, RapidStreamHasherV3, rapidhash_v3};

use self::wire::vote_key;
pub use self::{
    check::{
        assert_blocks_agree, assert_blocks_agree_from, assert_commits_agree, assert_committed_on,
        assert_emitted_blocks_agree, assert_no_equivocation, assert_parallel_matches, describe,
        run_digest, summarize,
    },
    network::{
        DelayRule, DropRule, drop_any, drop_kind, geo, geo_network, isolate, jittered, lane_slots,
        priority_class, relayed_chunks, reliable, silent_proposers, wan_links,
    },
    record::{KindTraffic, PathMix, Sent, SentVote, Traffic},
    wire::{
        SimMessage, VoteKey, cadence_message, cadence_of, cadence_slot, chain_sync_message,
        coda_of, da_scope, inbound_cadence, message_slot, ml_dsa_44_surcharge, outbound_cadence,
        send_cadence, sim_wire_size, wire_kind,
    },
};
pub(crate) use self::{
    network::{Scoped, ScopedDelay, ScopedDrop, jittered_over},
    record::all_excluded,
};
use crate::configgen::{ConfigGen, GENESIS_DEADLINE, SLOT_INTERVAL};

pub const LATENCY: Duration = Duration::from_millis(10);

pub fn time_of(at: Timestamp) -> Time {
    Time(i128::try_from(at.as_nanos()).expect("timestamp fits the sim clock"))
}

pub fn timestamp_of(time: Time) -> Timestamp {
    Timestamp::from_nanos(u128::try_from(time.0).expect("the sim clock is past genesis"))
}

pub fn deadline_of_slot(slot: u64) -> Timestamp {
    GENESIS_DEADLINE
        .checked_add_deltas(SLOT_INTERVAL, slot)
        .expect("in range")
}

pub fn at_deadline(slot: u64) -> Time {
    time_of(deadline_of_slot(slot))
}

pub(crate) fn slot_at(time: Time) -> u64 {
    let since = time - at_deadline(0);
    let interval = at_deadline(1) - at_deadline(0);
    u64::try_from(since.0.max(0) / interval.0).expect("a slot")
}

// a run long enough for the slots below `slots` to finish everywhere
pub fn end_of(slots: u64) -> Time {
    let margin = SLOT_INTERVAL.checked_mul(10).expect("in range");
    time_of(deadline_of_slot(slots) + margin)
}

pub type SimInbound = WireInbound<WireMessage>;
pub type SimOutput = NodeOutput<WireMessage>;

mod sealed {
    pub trait Sealed {}
}

// A running validator, whatever its router; a crash gives its stores back.
pub trait Validator:
    sealed::Sealed
    + Component<Input = SimInbound, Output = SimOutput, PersistK = (), PersistV = ()>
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

pub(crate) type SendDelay = Box<dyn Fn(Time, &WireMessage, NodeId) -> Option<Duration> + Send>;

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

type ConfigTweak = Arc<dyn Fn(&mut Config) + Send + Sync>;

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
        SimNode::new(self.id(), factory(self))
    }

    pub fn wrap_router<R: Router<WireMessage> + Send + 'static>(
        self,
        wrap: impl FnMut(NodeRouter, &Config, &EpochHandle) -> R + Send + 'static,
    ) -> SimNode {
        SimNode::new(self.id(), wrapped_factory(self, wrap))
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

// the factory of a validator whose router `wrap` wraps, at every incarnation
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
pub(crate) struct Mute {
    pub(crate) inner: NodeRouter,
}

struct NoWire<'a, S>(&'a mut S);

impl<W, S: Sink<Routed<W>>> Sink<Routed<W>> for NoWire<'_, S> {
    fn send(&mut self, routed: Routed<W>) {
        if !matches!(routed, Routed::Transport(TransportInput::ToWire(_))) {
            self.0.send(routed);
        }
    }
}

impl<W> Router<W> for Mute {
    fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
        self.inner.route(now, effect, &mut NoWire(sink));
    }
}

// the factory of a mute validator of this config
pub fn mute(config: impl ConfigSource) -> Factory {
    wrapped_factory(config, |inner, _, _| Mute { inner })
}

pub struct SimNode {
    id: NodeId,
    factory: Factory,
    // None while down after a crash; its stores are kept in `stores`
    node: Option<Box<dyn Validator>>,
    stores: Option<NodeStores>,
    // the table of a slot names the recipients of a wire message
    epoch_handle: EpochHandle,

    // per slot, the first Commit of each incarnation must agree
    commits: BTreeMap<Slot, (Metablock, CommitPath, Time)>,
    block_times: BTreeMap<Slot, Time>,
    sends: Option<Vec<Sent>>,
    speculated: BTreeMap<Slot, Metablock>,
    // the BlockEntries, in emission order (a restart may emit a slot again)
    blocks: BTreeMap<Slot, LedgerRecord>,
    // BlockEntries emitted again, the same: Chain Sync's recovered log
    reemitted: u64,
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
    // every distinct own vote sent, with the persist eras it was sent in
    own_votes: BTreeMap<VoteKey, BTreeMap<Vec<u8>, BTreeSet<u32>>>,
    persist_era: u32,
    scheduled_crashes: u32,
    scheduled_restarts: u32,
    anchored: Vec<(u32, Slot)>,
    anchors_taken: usize,
    // Cadence messages sent again to the same recipient (the repeater)
    sent_cadence: BTreeSet<u64>,
    resent: u64,
    // crash right after sending a matching message, restart after a delay
    crash_on: Option<CrashTrigger>,
    crash_now: Option<Duration>,
    // holds a sent message back this long before it goes on the wire
    send_delay: Option<SendDelay>,
    tap: Option<OutputTap>,
    observer: Option<Observer>,
    drops: Arc<[ScopedDrop]>,
    delays: Arc<[ScopedDelay]>,
    // the node's clock reads sim time + clock_offset
    clock_offset: ClockDiff,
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
            epoch_handle,
            commits: BTreeMap::new(),
            block_times: BTreeMap::new(),
            sends: None,
            speculated: BTreeMap::new(),
            blocks: BTreeMap::new(),
            reemitted: 0,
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
            own_votes: BTreeMap::new(),
            persist_era: 0,
            scheduled_crashes: 0,
            scheduled_restarts: 0,
            anchored: Vec::new(),
            anchors_taken: 0,
            sent_cadence: BTreeSet::new(),
            resent: 0,
            crash_on: None,
            crash_now: None,
            send_delay: None,
            tap: None,
            observer: None,
            drops: Arc::new([]),
            delays: Arc::new([]),
            clock_offset: ClockDiff(0),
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
        let now = self.local_now(ctx);
        self.node_mut().recovered(now);
        self.process(ctx);
    }

    // the node loses its state, its messages and timers; its stores stay
    pub fn crash(&mut self) {
        self.take_anchors();
        self.down = true;
        self.executed_at_crash = self.executed;
        self.last_block_at_crash = self.blocks.keys().next_back().copied();
        if let Some((_, token)) = self.due_alarm.take() {
            token.cancel();
        }
        if let Some(node) = self.node.take() {
            self.stores = Some(node.into_stores());
        }
    }

    // a fresh node over the kept stores boots now (after a crash, or a
    // late start). What the harness recorded of earlier incarnations stays.
    pub fn restart(&mut self, ctx: &mut Ctx) {
        self.take_anchors();
        if let Some(node) = self.node.take() {
            self.stores = Some(node.into_stores());
        }
        let stores = self.stores.take().unwrap_or_else(NodeStores::in_memory);
        self.incarnation += 1;
        let node = (self.factory)(stores, self.incarnation);
        let node = match &self.observer {
            Some(observer) => node.observed(Arc::clone(observer)),
            None => node,
        };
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

    fn scheduled_restart(&mut self, ctx: &mut Ctx) {
        if self.down {
            self.scheduled_restarts += 1;
        }
        self.restart(ctx)
    }

    // while down: the next boot finds an empty Ledger store, the others kept
    pub(crate) fn wipe_ledger_store(&mut self) {
        assert!(self.down, "wipe a store only while down");
        if let Some(stores) = &mut self.stores {
            stores.ledger = Box::new(PersistStore::default());
        }
    }

    // the next boot finds every store empty, its persist lost
    pub(crate) fn wipe_stores(&mut self) {
        assert!(self.down, "wipe stores only while down");
        self.stores = Some(NodeStores::in_memory());
        self.persist_era += 1;
    }

    fn take_anchors(&mut self) {
        let Some(node) = &self.node else {
            return;
        };
        let anchors = &node.anchors()[self.anchors_taken..];
        self.anchored
            .extend(anchors.iter().map(|slot| (self.incarnation, *slot)));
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
                // the sim network routes by node id; no whitelist
                NodeOutput::Peers(_) => {}
                NodeOutput::Epoch(epoch_handle) => self.epoch_handle = epoch_handle,
                NodeOutput::Block(record) => self.record_block(record, ctx.now()),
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

    // every sent message `delay` returns a duration for (from its send time,
    // content and recipient) is held back that long on its way to that recipient
    pub fn delay_sends(
        mut self,
        delay: impl Fn(Time, &WireMessage, NodeId) -> Option<Duration> + Send + 'static,
    ) -> Self {
        self.send_delay = Some(Box::new(delay));
        self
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

    fn record_block(&mut self, record: LedgerRecord, now: Time) {
        let slot = record.entry.slot;
        if let Some(previous) = self.blocks.get(&slot) {
            // Chain Sync re-emits its retained entries on recovery
            assert_eq!(
                previous.entry, record.entry,
                "node {:?} emitted {slot:?} differently",
                self.id
            );
            self.reemitted += 1;
            return;
        }
        if let Some((last, _)) = self.blocks.last_key_value() {
            assert!(
                *last < slot,
                "node {:?} emitted {slot:?} after {last:?}",
                self.id
            );
        }
        self.blocks.insert(slot, record);
        self.block_times.insert(slot, now);
    }

    fn observe(&mut self, observation: Observation, now: Time) {
        match observation {
            Observation::Commit(slot, metablock, path) => {
                if let Some((previous, ..)) = self.commits.get(&slot) {
                    assert_eq!(
                        previous, &metablock,
                        "node {:?} committed {slot:?} twice, differently",
                        self.id
                    );
                    return;
                }
                self.commits.insert(slot, (metablock, path, now));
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
                    self.last_block_at_boot_state = self.blocks.keys().next_back().copied();
                }
            }
            Observation::Lifecycle(_) | Observation::BlockEntry(_) => {}
        }
    }

    // every message the node sends goes out through its network stack
    fn transmit(&mut self, outbound: WireOutbound<WireMessage>, ctx: &mut Ctx) {
        let net = self.net.expect("node not wired");
        let WireOutbound { to, message, qos } = outbound;
        let Some(to) = node_ids(&to, &self.epoch_handle) else {
            self.unroutable += 1;
            return;
        };
        let message = SimMessage::new(message, qos);
        let sent = &mut self.traffic.entry(message.kind).or_default().sent;
        for _ in &to {
            sent.add(&message.message);
        }
        if let Some(key) = vote_key(&message.message) {
            let bytes = message.message.payload().to_vec();
            let eras = self.own_votes.entry(key).or_default().entry(bytes);
            eras.or_default().insert(self.persist_era);
        }
        let mut deliveries = Vec::with_capacity(to.len());
        for node in to {
            let mut copy = message.clone();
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
        let own = self
            .send_delay
            .as_ref()
            .and_then(|delay| delay(now, message, to));
        let (delays, scoped): (Vec<&ScopedDelay>, Vec<Duration>) = self
            .delays
            .iter()
            .filter_map(|delay| Some((delay, delay.holds(self.id, now, message, to)?)))
            .unzip();
        (own.into_iter().chain(scoped).sum(), delays)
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

    fn record_received(&mut self, from: NodeId, message: &SimMessage) {
        match &message.message {
            WireMessage::Cadence(bytes) => {
                let mut key = u64::from(from).to_le_bytes().to_vec();
                key.extend_from_slice(bytes);
                let first = self.received_cadence.insert(rapidhash_v3(&key));
                let Some(slot) = cadence_of(&message.message).map(|m| cadence_slot(&m)) else {
                    return;
                };
                if first && message.resend && !self.commits.contains_key(&slot) {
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
        let _span = self.span().entered();
        let traffic = self.traffic.entry(message.kind).or_default();
        if self.down {
            traffic.discarded.add(&message.message);
            return;
        }
        traffic.delivered.add(&message.message);
        self.record_delivery(ctx.now(), sender, &message.message);
        self.record_received(sender, &message);
        let inbound = WireInbound {
            sender,
            message: message.message,
        };
        let now = self.local_now(ctx);
        self.node_mut().handle(now, inbound);
        self.process(ctx);
    }
}

// a plain validator of the sim config
pub fn validator(seed: u64, id: u64, validators: u64) -> SimNode {
    let config = ConfigGen::sim(validators, seed);
    SimNode::new(NodeId::dummy(id), factory(move || config.node(id)))
}

// PQ_SIM_THREADS=n runs a swarm in parallel on n threads, one domain per
// node; unset, sequentially. The results are the same either way.
pub fn parallel_from_env() -> Option<Parallel<NodeId>> {
    sim_threads().map(|threads| Parallel::default().threads(threads))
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
                node.scheduled_crashes += 1;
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

pub(crate) fn restart_lost_at(swarm: &mut Swarm<SimNode>, id: NodeId, at: Time) {
    let handle = swarm.handle(&id).expect("a node");
    swarm
        .sim()
        .schedule(handle, at, "restart", |node: &mut SimNode, ctx| {
            node.wipe_stores();
            node.scheduled_restart(ctx)
        });
}

// counts deliveries that find `to` up
pub(crate) fn inject_at(
    swarm: &mut Swarm<SimNode>,
    at: Time,
    to: NodeId,
    claimed: NodeId,
    message: WireMessage,
    delivered: Arc<AtomicU64>,
) {
    let handle = swarm.handle(&to).expect("a node");
    let message = SimMessage::new(message, WirePriority::High);
    swarm.sim().schedule(
        handle,
        at,
        StepLabel::source("inject"),
        move |node: &mut SimNode, ctx| {
            if !node.down {
                delivered.fetch_add(1, Ordering::Relaxed);
            }
            node.receive(claimed, message, ctx)
        },
    );
}

pub fn restart_at(swarm: &mut Swarm<SimNode>, id: NodeId, at: Time) {
    let handle = swarm.handle(&id).expect("a node");
    swarm
        .sim()
        .schedule(handle, at, "restart", SimNode::scheduled_restart);
}
