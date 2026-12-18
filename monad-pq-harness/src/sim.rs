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

pub mod equivocator;

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use alloy_rlp::Decodable as _;
use bytes::Bytes;
use monad_mcp_common::spec::ProposalHeader as _;
use monad_mcp_node::da;
use monad_pq_api::{
    CommitPath, Component, Entry, EpochHandle, Inbound, Metablock, NodeId, Outbound, ProposalScope,
    Qos, Recipients, Slot, SlotLifecycle, Timestamp, WirePriority,
    cadence::CadenceOutput,
    chain_sync::{BlockEntry, ChainSyncMessage},
    ledger::ExecState,
    network::{AppMessage, NetworkInput, NetworkOutput, WireInbound, WireOutbound},
    persist::PersistStore,
    state_sync::{StateSyncMessage, StateSyncOutput},
    transport::TransportInput,
};
use monad_pq_cadence::CadenceWireMsg;
use monad_pq_coda::{CodaMessage, View};
use monad_pq_net::{network::node_ids, wire::WireMessage};
use monad_pq_node::{
    Node, NodeOutput, NodeStores,
    config::Config,
    ledger_sink::LedgerRecord,
    router::{Effect, NodeRouter, Observation, Routed, Router, Sink},
};
use monad_sim::{CancelToken, ClockDiff, Ctx, Handle, StepLabel, Time};
use monad_sim_swarm::{
    Geo, Link, Links, Net, Network, Parallel, Placer, RegionTable, SimClient, Swarm,
    default_last_mile,
};
use rapidhash::v3::{DEFAULT_RAPID_SECRETS, RapidStreamHasherV3, rapidhash_v3};
use serde::Serialize;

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

// a run long enough for the slots below `slots` to finish everywhere
pub fn end_of(slots: u64) -> Time {
    let margin = SLOT_INTERVAL.checked_mul(10).expect("in range");
    time_of(deadline_of_slot(slots) + margin)
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Traffic {
    pub messages: u64,
    pub bytes: u64,
}

impl Traffic {
    fn add(&mut self, message: &WireMessage) {
        self.messages += 1;
        self.bytes += message.payload().len() as u64;
    }
}

#[derive(Clone, Copy, Default, Debug)]
pub struct KindTraffic {
    pub sent: Traffic,
    // received from the network and handed to the node
    pub delivered: Traffic,
    // received while the node was down
    pub discarded: Traffic,
}

// `to`: handed to the network; `.sim_network` drop rules and link loss act after
#[derive(Clone, Debug)]
pub struct Sent {
    pub at: Time,
    pub kind: &'static str,
    pub message: WireMessage,
    pub to: Vec<(NodeId, Time)>,
}

impl Sent {
    fn first_on_wire(&self) -> Option<Time> {
        self.to.iter().map(|(_, at)| *at).min()
    }
}

#[derive(Clone, Debug)]
pub struct SentVote {
    pub key: VoteKey,
    pub message: CadenceWireMsg,
    pub eras: BTreeSet<u32>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PathMix {
    pub fast: u64,
    pub coda: u64,
    pub gadget: u64,
    pub chain_sync: u64,
    pub coda_rate: f64,
    pub gadget_rate: f64,
    pub chain_sync_rate: f64,
}

impl PathMix {
    pub fn of(paths: impl IntoIterator<Item = CommitPath>) -> Self {
        let (mut fast, mut coda, mut gadget, mut chain_sync) = (0, 0, 0, 0);
        for path in paths {
            match path {
                CommitPath::Fast => fast += 1,
                CommitPath::Coda => coda += 1,
                CommitPath::HaltingGadget => gadget += 1,
                CommitPath::ChainSync => chain_sync += 1,
            }
        }
        let total = (fast + coda + gadget + chain_sync).max(1) as f64;
        Self {
            fast,
            coda,
            gadget,
            chain_sync,
            coda_rate: coda as f64 / total,
            gadget_rate: gadget as f64 / total,
            chain_sync_rate: chain_sync as f64 / total,
        }
    }

    pub fn total(&self) -> u64 {
        self.fast + self.coda + self.gadget + self.chain_sync
    }
}

impl fmt::Display for PathMix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Fast {} Coda {} HaltingGadget {} ChainSync {} (coda_rate {:.3}, gadget_rate {:.3}, \
             chain_sync_rate {:.3})",
            self.fast,
            self.coda,
            self.gadget,
            self.chain_sync,
            self.coda_rate,
            self.gadget_rate,
            self.chain_sync_rate
        )
    }
}

// the Cadence message of a wire message, if it is one
pub fn cadence_of(message: &WireMessage) -> Option<CadenceWireMsg> {
    match message {
        WireMessage::Cadence(bytes) => CadenceWireMsg::decode(&mut &bytes[..]).ok(),
        _ => None,
    }
}

pub fn cadence_slot(message: &CadenceWireMsg) -> Slot {
    match message {
        CadenceWireMsg::Vote { slot, .. }
        | CadenceWireMsg::PathVote { slot, .. }
        | CadenceWireMsg::Finalized { slot, .. }
        | CadenceWireMsg::Coda { slot, .. } => *slot,
    }
}

pub fn message_slot(message: &WireMessage) -> Option<Slot> {
    match cadence_of(message) {
        Some(cadence) => Some(cadence_slot(&cadence)),
        None => da_scope(message).map(|scope| scope.slot),
    }
}

pub fn send_cadence<W>(sink: &mut impl Sink<Routed<W>>, to: Vec<NodeId>, message: CadenceWireMsg) {
    let qos = Qos {
        priority: WirePriority::High,
        repeat_until: None,
    };
    let outbound = Outbound {
        to: Recipients::Nodes(to),
        message: AppMessage::Cadence(message),
        qos,
    };
    sink.send(Routed::Network(NetworkInput::Send(outbound)));
}

pub fn inbound_cadence<W>(effect: &Effect<W>) -> Option<(NodeId, &CadenceWireMsg)> {
    match effect {
        Effect::Network(NetworkOutput::Received(Inbound {
            sender,
            message: AppMessage::Cadence(message),
        })) => Some((*sender, message)),
        _ => None,
    }
}

pub fn outbound_cadence<W>(effect: &Effect<W>) -> Option<&CadenceWireMsg> {
    match effect {
        Effect::Cadence(CadenceOutput::Message(outbound)) => Some(&outbound.message),
        _ => None,
    }
}

// the slot and view of a Coda message
pub fn coda_of(message: &WireMessage) -> Option<(Slot, CodaMessage)> {
    match cadence_of(message)? {
        CadenceWireMsg::Coda { slot, message } => Some((slot, message)),
        _ => None,
    }
}

// A vote a validator may send once: (slot, kind, Coda view or 0). Sending
// two different ones under one key is equivocation.
pub type VoteKey = (Slot, &'static str, View);

fn vote_key(message: &WireMessage) -> Option<VoteKey> {
    let key = match cadence_of(message)? {
        CadenceWireMsg::Vote { slot, .. } => (slot, "vote", 0),
        CadenceWireMsg::PathVote { slot, .. } => (slot, "path-vote", 0),
        CadenceWireMsg::Finalized { slot, .. } => (slot, "finalized", 0),
        CadenceWireMsg::Coda { slot, message } => match message {
            CodaMessage::Prepare { view, .. } => (slot, "coda-prepare", view),
            CodaMessage::Vote1 { view, .. } => (slot, "coda-vote1", view),
            CodaMessage::Vote2 { view, .. } => (slot, "coda-vote2", view),
            // a validator may echo several values per lane and view
            CodaMessage::Echo { .. } => return None,
        },
    };
    Some(key)
}

// a name per message kind, for meters and drop rules
pub fn wire_kind(message: &WireMessage) -> &'static str {
    match message {
        WireMessage::Cadence(bytes) => match CadenceWireMsg::decode(&mut &bytes[..]) {
            Ok(CadenceWireMsg::Vote { .. }) => "vote",
            Ok(CadenceWireMsg::PathVote { .. }) => "path-vote",
            Ok(CadenceWireMsg::Finalized { .. }) => "finalized",
            Ok(CadenceWireMsg::Coda { message, .. }) => match message {
                CodaMessage::Prepare { .. } => "coda-prepare",
                CodaMessage::Vote1 { .. } => "coda-vote1",
                CodaMessage::Vote2 { .. } => "coda-vote2",
                CodaMessage::Echo { .. } => "coda-echo",
            },
            Err(_) => "cadence-malformed",
        },
        WireMessage::SignedHeader(_) => "da-signed-header",
        WireMessage::Chunk(_) => "da-chunk",
        WireMessage::Pull(_) => "da-pull",
        WireMessage::Tx(_) => "tx",
        WireMessage::ChainSync(bytes) => match ChainSyncMessage::decode(&mut &bytes[..]) {
            Ok(ChainSyncMessage::ChainVote(_)) => "chain-vote",
            Ok(ChainSyncMessage::ProposalReq { .. }) => "proposal-req",
            Ok(ChainSyncMessage::ProposalResp { .. }) => "proposal-resp",
            Ok(ChainSyncMessage::MetablockReq { .. }) => "metablock-req",
            Ok(ChainSyncMessage::MetablockResp { .. }) => "metablock-resp",
            Err(_) => "chain-sync-malformed",
        },
        WireMessage::StateSync(bytes) => match StateSyncMessage::decode(&mut &bytes[..]) {
            Ok(StateSyncMessage::StateVote(_)) => "state-vote",
            Ok(StateSyncMessage::StateReq(_)) => "state-req",
            Ok(StateSyncMessage::StateResp(_)) => "state-resp",
            Err(_) => "state-sync-malformed",
        },
    }
}

#[derive(Clone)]
pub struct SimMessage {
    pub message: WireMessage,
    pub priority: WirePriority,
    pub kind: &'static str,
    // a Cadence message its sender already sent to this recipient (a repeat)
    pub resend: bool,
}

impl SimMessage {
    pub fn new(message: WireMessage, priority: WirePriority) -> Self {
        let kind = wire_kind(&message);
        Self {
            message,
            priority,
            kind,
            resend: false,
        }
    }
}

// a Cadence message as its sender puts it on the wire, to inject
pub fn cadence_message(message: CadenceWireMsg) -> SimMessage {
    let bytes = alloy_rlp::encode(message);
    SimMessage::new(WireMessage::Cadence(bytes.into()), WirePriority::High)
}

// a Chain Sync message on the wire, to inject
pub fn chain_sync_message(message: ChainSyncMessage) -> SimMessage {
    let bytes = alloy_rlp::encode(message);
    SimMessage::new(WireMessage::ChainSync(bytes.into()), WirePriority::High)
}

// what wire size a message has on the network: frame header, IPv4 and UDP
// headers; a hollow chunk costs its d33 chunk, and a hollow signed header
// the largest d33 one
pub fn sim_wire_size(message: &SimMessage) -> usize {
    let payload = match &message.message {
        WireMessage::Chunk(bytes) => da::nominal_chunk_len(bytes),
        WireMessage::SignedHeader(bytes) => da::nominal_signed_header_len(bytes),
        message => message.payload().len(),
    };
    9 + payload + 20 + 8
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

    pub fn is_down(&self) -> bool {
        self.down
    }

    pub fn incarnation(&self) -> u32 {
        self.incarnation
    }

    pub fn commits(&self) -> &BTreeMap<Slot, (Metablock, CommitPath, Time)> {
        &self.commits
    }

    pub fn speculated(&self) -> &BTreeMap<Slot, Metablock> {
        &self.speculated
    }

    pub fn blocks(&self) -> &BTreeMap<Slot, LedgerRecord> {
        &self.blocks
    }

    // the BlockEntries emitted again, identical, after a restart
    pub fn reemitted(&self) -> u64 {
        self.reemitted
    }

    // the Ledger's state at the last crash, and the first state the last
    // boot reported (the recovered one, before any block is re-executed)
    pub fn executed_at_crash(&self) -> Option<ExecState> {
        self.executed_at_crash
    }

    pub fn executed_at_boot(&self) -> Option<ExecState> {
        self.executed_at_boot
    }

    // the last block it had emitted when it last crashed
    pub fn last_block_at_crash(&self) -> Option<Slot> {
        self.last_block_at_crash
    }

    pub fn last_block_at_boot_state(&self) -> Option<Slot> {
        self.last_block_at_boot_state
    }

    // the Ledger's latest Executed
    pub fn executed(&self) -> Option<ExecState> {
        self.executed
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

    pub fn anchors(&self) -> &[(u32, Slot)] {
        &self.anchored
    }

    pub(crate) fn scheduled_crashes(&self) -> u32 {
        self.scheduled_crashes
    }

    pub(crate) fn scheduled_restarts(&self) -> u32 {
        self.scheduled_restarts
    }

    // sends dropped because their recipients did not resolve
    pub fn unroutable(&self) -> u64 {
        self.unroutable
    }

    // the highest CapAgreed (from a chain cert) this node saw
    pub fn agreed_cap(&self) -> Slot {
        self.agreed_cap
    }

    // the highest ExecAgreed (from a state cert) this node saw
    pub fn exec_cap(&self) -> Slot {
        self.exec_cap
    }

    pub fn traffic(&self) -> &BTreeMap<&'static str, KindTraffic> {
        &self.traffic
    }

    pub fn discarded(&self) -> u64 {
        self.traffic.values().map(|t| t.discarded.messages).sum()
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

    // every key under which this node sent two different votes, over all
    // its incarnations
    pub fn equivocations(&self) -> Vec<VoteKey> {
        self.own_votes
            .iter()
            .filter(|(_, sent)| sent.len() > 1)
            .map(|(key, _)| *key)
            .collect()
    }

    pub fn equivocations_within_persist(&self) -> Vec<VoteKey> {
        self.own_votes
            .iter()
            .filter(|(_, sent)| {
                let mut eras = BTreeSet::new();
                sent.values().flatten().any(|era| !eras.insert(*era))
            })
            .map(|(key, _)| *key)
            .collect()
    }

    pub fn own_votes(&self) -> &BTreeMap<VoteKey, BTreeMap<Vec<u8>, BTreeSet<u32>>> {
        &self.own_votes
    }

    // the highest Coda view this node sent a message of, if any
    pub fn max_coda_view(&self) -> Option<View> {
        self.own_votes
            .keys()
            .filter(|(_, kind, _)| kind.starts_with("coda"))
            .map(|(_, _, view)| *view)
            .max()
    }

    // Cadence messages sent again to a recipient that got them before
    pub fn resent(&self) -> u64 {
        self.resent
    }

    // the slots Cadence committed here on `path`
    pub fn committed_on(&self, path: CommitPath) -> Vec<Slot> {
        self.commits
            .iter()
            .filter(|(_, (_, on, _))| *on == path)
            .map(|(slot, _)| *slot)
            .collect()
    }

    // the slots whose block the ledger records with `path`
    pub fn blocks_on(&self, path: CommitPath) -> Vec<Slot> {
        self.blocks
            .iter()
            .filter(|(_, record)| record.path == path)
            .map(|(slot, _)| *slot)
            .collect()
    }

    pub fn commit_time(&self, slot: Slot) -> Option<Time> {
        self.commits.get(&slot).map(|(.., at)| *at)
    }

    pub fn block_time(&self, slot: Slot) -> Option<Time> {
        self.block_times.get(&slot).copied()
    }

    pub fn decided(&self) -> Vec<(Slot, Time, CommitPath)> {
        let mut decided: Vec<(Slot, Time, CommitPath)> = self
            .commits
            .iter()
            .map(|(slot, (_, path, at))| (*slot, *at, *path))
            .collect();
        decided.extend(
            self.blocks
                .iter()
                .filter(|(slot, record)| {
                    record.path == CommitPath::ChainSync && !self.commits.contains_key(slot)
                })
                .map(|(slot, _)| (*slot, self.block_times[slot], CommitPath::ChainSync)),
        );
        decided.sort_by_key(|(slot, ..)| *slot);
        decided
    }

    pub fn last_committed_by(&self, time: Time) -> Option<Slot> {
        self.decided()
            .into_iter()
            .filter(|(_, at, _)| *at <= time)
            .map(|(slot, ..)| slot)
            .max()
    }

    pub fn path_mix(&self) -> PathMix {
        PathMix::of(self.decided().into_iter().map(|(.., path)| path))
    }

    pub fn path_mix_between(&self, window: Range<Time>) -> PathMix {
        let decided = self.decided().into_iter();
        PathMix::of(
            decided
                .filter(|(_, at, _)| window.contains(at))
                .map(|(.., path)| path),
        )
    }

    // empty unless `log_sends` (a scenario's nodes always log)
    pub fn sends(&self) -> &[Sent] {
        self.sends.as_deref().unwrap_or_default()
    }

    pub fn first_sent_at(&self, kind: &str, slot: Slot) -> Option<Time> {
        self.sends()
            .iter()
            .filter(|sent| sent.kind == kind && message_slot(&sent.message) == Some(slot))
            .filter_map(Sent::first_on_wire)
            .min()
    }

    pub fn empty_blocks(&self) -> u64 {
        let empty = |record: &&LedgerRecord| all_excluded(&record.entry.entries);
        self.blocks.values().filter(empty).count() as u64
    }

    pub fn excluded_in_blocks(&self) -> u64 {
        let blocks = self.blocks.values();
        blocks.map(|record| excluded(&record.entry.entries)).sum()
    }

    pub fn excluded_in_votes(&self) -> u64 {
        self.sent_votes()
            .iter()
            .map(|vote| match &vote.message {
                CadenceWireMsg::Vote { entries, .. } => excluded(entries),
                _ => 0,
            })
            .sum()
    }

    pub fn sent_votes(&self) -> Vec<SentVote> {
        let mut votes = Vec::new();
        for (key, sent) in &self.own_votes {
            for (bytes, eras) in sent {
                let message = CadenceWireMsg::decode(&mut &bytes[..]).expect("a sent vote decodes");
                votes.push(SentVote {
                    key: *key,
                    message,
                    eras: eras.clone(),
                });
            }
        }
        votes
    }

    pub fn persist_era(&self) -> u32 {
        self.persist_era
    }

    pub fn sent(&self, kind: &str) -> u64 {
        self.traffic.get(kind).map_or(0, |t| t.sent.messages)
    }

    pub fn delivered(&self, kind: &str) -> u64 {
        self.traffic.get(kind).map_or(0, |t| t.delivered.messages)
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

    // slots a repeat carried to this node (see `carried`)
    pub fn carried(&self) -> &BTreeSet<Slot> {
        &self.carried
    }

    // the pids whose envelope chunks reached this node, per (slot, lane)
    pub fn chunk_pids(&self) -> &BTreeMap<(Slot, usize), BTreeSet<[u8; 32]>> {
        &self.chunk_pids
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

pub fn reliable() -> Network<NodeId, SimMessage> {
    Network::reliable(LATENCY)
}

// the uplink class of a message: the node's own WirePriority, so its
// high-priority messages (WirePriority::High = 0) go first
pub fn priority_class(message: &SimMessage) -> u8 {
    message.priority as u8
}

pub(crate) const GBIT: u64 = 1_000_000_000;

// What a post-quantum vote signature adds to a message of `kind` (see
// `wire_kind`) on the wire: Vote and PathVote carry the node's only
// signatures, and an ML-DSA-44 signature (FIPS 204) has 2420 bytes where the
// stub's RLP has 12. A size model for the uplink: nothing is signed or
// verified with ML-DSA
pub fn ml_dsa_44_surcharge(kind: &str) -> usize {
    const ML_DSA_44_SIGNATURE_LEN: usize = 2420;
    // 13 for a validator index over 127, which the model ignores
    const STUB_SIGNATURE_LEN: usize = 12;
    match kind {
        "vote" | "path-vote" => ML_DSA_44_SIGNATURE_LEN - STUB_SIGNATURE_LEN,
        _ => 0,
    }
}

// `validators` nodes placed over `table` by its weights, seeded, each with
// a last mile of 50 to 250 us
pub fn geo(table: &RegionTable, validators: u64, seed: u64) -> Geo<NodeId> {
    let placer = Placer::new(table).last_mile(default_last_mile());
    Geo::place(&placer, (0..validators).map(NodeId::dummy), seed)
}

// the network of `geo` for the nodes' messages: base latency by region,
// jitter, the uplink with the nodes' priority classes, loss
pub fn geo_network(geo: &Geo<NodeId>, links: &Links) -> Network<NodeId, SimMessage> {
    geo.network(links, sim_wire_size, priority_class)
}

// the links of a geographic scenario: up to `jitter_max` jitter, a 1 Gbit/s
// uplink with strict priority for the nodes' high-priority messages (a
// high-priority message waits behind at most one other), no loss
pub fn wan_links(jitter_max: Duration) -> Links {
    Links {
        jitter_max,
        uplink_bps: Some(GBIT),
        priority_depth: Some(1),
        loss: 0.0,
    }
}

// drops every message of `kind` (see `wire_kind`) from `from`. A network
// holds one drop_if predicate: a second call replaces the first
pub fn drop_kind(
    network: Network<NodeId, SimMessage>,
    from: NodeId,
    kind: &'static str,
) -> Network<NodeId, SimMessage> {
    network.drop_if(move |link, message: &SimMessage| link.from == from && message.kind == kind)
}

pub type DropRule = Box<dyn Fn(&Link<NodeId>, &SimMessage) -> bool + Send + Sync>;

// drops a message when any rule holds; the network's one drop_if slot
pub fn drop_any(
    network: Network<NodeId, SimMessage>,
    rules: Vec<DropRule>,
) -> Network<NodeId, SimMessage> {
    network.drop_if(move |link, message| rules.iter().any(|rule| rule(link, message)))
}

pub type DelayRule = Box<dyn Fn(Time, &WireMessage, NodeId) -> Option<Duration> + Send + Sync>;

pub(crate) struct Scoped<R> {
    pub nodes: BTreeSet<NodeId>,
    pub window: Option<Range<Time>>,
    pub rule: R,
    pub count: Arc<AtomicU64>,
}

pub(crate) type ScopedDrop = Scoped<DropRule>;
pub(crate) type ScopedDelay = Scoped<DelayRule>;

impl<R> Scoped<R> {
    fn within(&self, now: Time) -> bool {
        self.window
            .as_ref()
            .is_none_or(|window| window.contains(&now))
    }

    fn tally(&self) {
        self.count.fetch_add(1, Ordering::Relaxed);
    }
}

impl ScopedDrop {
    fn drops(&self, link: &Link<NodeId>, message: &SimMessage) -> bool {
        let scoped = self.nodes.contains(&link.from) || self.nodes.contains(&link.to);
        let fired = scoped && self.within(link.now) && (self.rule)(link, message);
        if fired {
            self.tally();
        }
        fired
    }
}

impl ScopedDelay {
    fn holds(
        &self,
        from: NodeId,
        now: Time,
        message: &WireMessage,
        to: NodeId,
    ) -> Option<Duration> {
        let scoped = self.nodes.contains(&from) && self.within(now);
        scoped.then(|| (self.rule)(now, message, to)).flatten()
    }
}

// the scope of a signed header or a chunk
pub fn da_scope(message: &WireMessage) -> Option<ProposalScope> {
    let frame: &Bytes = match message {
        WireMessage::SignedHeader(frame) => {
            let message = da::SignedHeaderMsg::read(frame.clone()).ok()?;
            return Some(message.signed_header.header.scope);
        }
        WireMessage::Chunk(frame) => frame,
        _ => return None,
    };
    Some(da::Chunk::read(frame.clone()).ok()?.header.scope)
}

fn excluded(metablock: &Metablock) -> u64 {
    let excluded = metablock.iter().filter(|entry| **entry == Entry::Excluded);
    excluded.count() as u64
}

pub(crate) fn all_excluded(metablock: &Metablock) -> bool {
    metablock.iter().all(|entry| *entry == Entry::Excluded)
}

fn proposers(config: &Config) -> impl Fn(ProposalScope) -> Option<NodeId> + Send + Sync + 'static {
    let epoch = config.node.epoch_manager().expect("epoch").genesis();
    move |scope| {
        epoch
            .proposers_at(scope.slot)
            .ok()
            .and_then(|set| set.proposer(scope.lane))
    }
}

// inverse of silent_proposers: drops only chunks relayed for other proposers' lanes
pub fn relayed_chunks(config: &Config, relays: BTreeSet<NodeId>) -> DropRule {
    let proposer = proposers(config);
    Box::new(move |link, message| {
        if !relays.contains(&link.from) || message.kind != "da-chunk" {
            return false;
        }
        let scope = da_scope(&message.message);
        scope
            .and_then(&proposer)
            .is_some_and(|author| author != link.from)
    })
}

// the signed headers and chunks of the `silent` proposers' own lanes never
// leave them: their lanes stay empty, everything else they send arrives
pub fn silent_proposers(config: &Config, silent: BTreeSet<NodeId>) -> DropRule {
    // the signer of a header is the proposer of its lane
    let proposer = proposers(config);
    Box::new(move |link, message| {
        if !silent.contains(&link.from) {
            return false;
        }
        let Some(scope) = da_scope(&message.message) else {
            return false;
        };
        proposer(scope) == Some(link.from)
    })
}

// every `every`-th slot in [from, to) where `who` holds a lane
pub fn lane_slots(config: &Config, who: NodeId, from: u64, to: u64, every: usize) -> Vec<Slot> {
    let epoch = config.node.epoch_manager().expect("epoch").genesis();
    (from..to)
        .map(Slot)
        .filter(|slot| {
            epoch
                .proposers_at(*slot)
                .is_ok_and(|set| set.lane_of(&who).is_some())
        })
        .step_by(every.max(1))
        .collect()
}

// LATENCY plus up to `jitter_max` hashed from link and send time: under constant latency the sim's
// FIFO tie-break by sender decides every race alike (an equivocator's envelope A always won)
pub fn jittered(jitter_max: Duration) -> Network<NodeId, SimMessage> {
    jittered_over(LATENCY, jitter_max)
}

pub(crate) fn jittered_over(base: Duration, jitter_max: Duration) -> Network<NodeId, SimMessage> {
    let jitter_max = u64::try_from(jitter_max.as_micros()).expect("a jitter in range");
    Network::with_link_latency(move |link, _| {
        // a hash stable across Rust releases, unlike DefaultHasher
        let key = format!("{:?} {:?} {:?}", link.from, link.to, link.now);
        base + Duration::from_micros(rapidhash_v3(key.as_bytes()) % jitter_max.max(1))
    })
    .min_latency(base)
}

// cuts `node` off from everyone during `window`
pub fn isolate(
    network: Network<NodeId, SimMessage>,
    node: NodeId,
    others: impl IntoIterator<Item = NodeId>,
    window: Range<Time>,
) -> Network<NodeId, SimMessage> {
    let others: Vec<NodeId> = others.into_iter().filter(|other| *other != node).collect();
    network.partition(window, [vec![node], others])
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

pub fn restart_at(swarm: &mut Swarm<SimNode>, id: NodeId, at: Time) {
    let handle = swarm.handle(&id).expect("a node");
    swarm
        .sim()
        .schedule(handle, at, "restart", SimNode::scheduled_restart);
}

// a digest of the run: per node, the emitted BlockEntries and every
// delivered message with its time, hashed over explicit bytes
fn path_code(path: CommitPath) -> u8 {
    match path {
        CommitPath::Fast => 0,
        CommitPath::Coda => 1,
        CommitPath::HaltingGadget => 2,
        CommitPath::ChainSync => 3,
    }
}

pub fn run_digest(swarm: &Swarm<SimNode>) -> u64 {
    let mut hasher = RapidStreamHasherV3::new(&DEFAULT_RAPID_SECRETS);
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            hasher.write(&u64::from(id).to_le_bytes());
            for (slot, record) in &node.blocks {
                hasher.write(&slot.0.to_le_bytes());
                hasher.write(&record.entry.chain_hash.0);
                for entry in record.entry.entries.iter() {
                    match entry {
                        Entry::Included(pid) => {
                            hasher.write(&[1]);
                            hasher.write(pid.as_bytes());
                        }
                        Entry::Excluded => hasher.write(&[0]),
                    }
                }
                // the ledger dir's metadata of the block
                hasher.write(&[path_code(record.path)]);
                hasher.write(&record.deadline.as_nanos().to_le_bytes());
                hasher.write(&record.finalized_at.as_nanos().to_le_bytes());
                let fast = record.fast_block_at.map_or(0, Timestamp::as_nanos);
                hasher.write(&fast.to_le_bytes());
                for proposer in &record.proposers {
                    let proposer = proposer.map_or(u64::MAX, u64::from);
                    hasher.write(&proposer.to_le_bytes());
                }
            }
            for (slot, (_, path, _)) in &node.commits {
                hasher.write(&slot.0.to_le_bytes());
                hasher.write(&[path_code(*path)]);
            }
            hasher.write(&node.agreed_cap.0.to_le_bytes());
            hasher.write(&node.exec_cap.0.to_le_bytes());
            if let Some(state) = node.executed {
                hasher.write(&state.slot.0.to_le_bytes());
                hasher.write(&state.state_root.0);
            }
            hasher.write(&node.unroutable.to_le_bytes());
            hasher.write(&node.delivery_hasher.finish().to_le_bytes());
        });
    }
    hasher.finish()
}

// every node emitted every slot below `horizon`, all with the same entry
pub fn assert_blocks_agree(swarm: &Swarm<SimNode>, horizon: Slot) -> BTreeMap<Slot, BlockEntry> {
    assert_blocks_agree_from(swarm, horizon, |_| Slot::FIRST)
}

// every node emitted every slot from `first(node)` below `horizon`, all
// with the same entry (a state-synced node has none below its anchor)
pub fn assert_blocks_agree_from(
    swarm: &Swarm<SimNode>,
    horizon: Slot,
    first: impl Fn(NodeId) -> Slot,
) -> BTreeMap<Slot, BlockEntry> {
    let mut seen: BTreeMap<Slot, BlockEntry> = BTreeMap::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            // every send resolved to recipients (none silently dropped)
            assert_eq!(node.unroutable, 0, "node {id:?} dropped unroutable sends");
            for slot in (first(id).0..horizon.0).map(Slot) {
                let record = node
                    .blocks
                    .get(&slot)
                    .unwrap_or_else(|| panic!("node {id:?} has no block for {slot:?}"));
                let first = seen.entry(slot).or_insert_with(|| record.entry.clone());
                assert_eq!(first, &record.entry, "node {id:?} disagrees on {slot:?}");
            }
        });
    }
    seen
}

// every slot that more than one node emitted has the same entry at all of
// them; no node has to have emitted any (agreement without progress)
pub fn assert_emitted_blocks_agree(swarm: &Swarm<SimNode>) {
    let mut seen: BTreeMap<Slot, (NodeId, BlockEntry)> = BTreeMap::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for (slot, record) in &node.blocks {
                let (first, agreed) = seen.entry(*slot).or_insert((id, record.entry.clone()));
                assert_eq!(
                    agreed, &record.entry,
                    "{id:?} and {first:?} emitted {slot:?}"
                );
            }
        });
    }
}

// every node committed every slot below `horizon` through Cadence on `path`
pub fn assert_committed_on(swarm: &Swarm<SimNode>, horizon: Slot, path: CommitPath) {
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for slot in (0..horizon.0).map(Slot) {
                let committed = node.commits.get(&slot).map(|(_, path, _)| *path);
                assert_eq!(committed, Some(path), "node {id:?} at {slot:?}");
            }
        });
    }
}

// every slot that more than one node committed through Cadence has the same
// metablock at all of them
pub fn assert_commits_agree(swarm: &Swarm<SimNode>) {
    let mut seen: BTreeMap<Slot, (NodeId, Metablock)> = BTreeMap::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for (slot, (metablock, ..)) in &node.commits {
                let (first, agreed) = seen.entry(*slot).or_insert((id, metablock.clone()));
                assert_eq!(agreed, metablock, "{id:?} and {first:?} committed {slot:?}");
            }
        });
    }
}

// no node sent two different votes under one key, over all incarnations
pub fn assert_no_equivocation(swarm: &Swarm<SimNode>) {
    for id in swarm.node_ids() {
        let equivocations = swarm.with_node(&id, |node| node.equivocations());
        assert!(
            equivocations.is_empty(),
            "node {id:?} equivocated on {equivocations:?}"
        );
    }
}

// a scenario's run is the same sequential and on 1 and 4 threads
pub fn assert_parallel_matches(run: impl Fn(Option<Parallel<NodeId>>) -> u64) -> u64 {
    let sequential = run(None);
    for threads in [1, 4] {
        let parallel = Parallel::default().threads(threads);
        assert_eq!(run(Some(parallel)), sequential, "{threads} threads");
    }
    sequential
}

// prints `describe` when PQ_SIM_VERBOSE is set, and returns it
pub fn summarize(name: &str, swarm: &Swarm<SimNode>) -> String {
    let summary = describe(swarm);
    if std::env::var_os("PQ_SIM_VERBOSE").is_some() {
        eprintln!("== {name}\n{summary}");
    }
    summary
}

// a summary line of each node, for failing scenarios
pub fn describe(swarm: &Swarm<SimNode>) -> String {
    let mut lines = Vec::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            let paths: Vec<String> = [
                CommitPath::Fast,
                CommitPath::Coda,
                CommitPath::HaltingGadget,
                CommitPath::ChainSync,
            ]
            .into_iter()
            .map(|path| format!("{path:?}={}", node.committed_on(path).len()))
            .collect();
            lines.push(format!(
                "{id:?}: commits {} ({}) blocks {} last {:?} cap {:?} coda-view {:?} resent {} \
                 incarnation {}",
                node.commits.len(),
                paths.join(" "),
                node.blocks.len(),
                node.blocks.keys().next_back(),
                node.agreed_cap,
                node.max_coda_view(),
                node.resent,
                node.incarnation,
            ));
        });
    }
    lines.join("\n")
}
