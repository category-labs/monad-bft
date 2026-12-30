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

#![allow(dead_code)]

use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    num::NonZeroU64,
    ops::{Range, RangeInclusive},
    time::Duration,
};

use alloy_rlp::Decodable as _;
use bytes::Bytes;
use monad_mcp_common::spec::{KeyPair as _, ProposalHeader as _};
use monad_mcp_node::{
    config::{
        CadenceConfig, DAConfig, LedgerConfig, NetworkConfig, NodeConfig, ProposalConfig,
        ProposalKeyPairs, ValidatorConfig,
    },
    da,
};
use monad_pq_api::{
    CommitPath, Component, Entry, Lane, Metablock, NodeId, ProposalScope, Slot, SlotLifecycle,
    Timestamp, TimestampDelta, WirePriority,
    chain_sync::{BlockEntry, ChainSyncMessage},
    da::Scheme,
    ledger::{ExecState, LedgerInput},
    network::{WireInbound, WireOutbound},
    persist::PersistStore,
    state_sync::StateSyncMessage,
    transport::TransportInput,
};
use monad_pq_cadence::{CadenceWireMsg, LaneMessage, WindowMessage};
use monad_pq_coda::{CodaMessage, DUMMY_VIEW, Step, View};
use monad_pq_net::wire::WireMessage;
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

pub const SLOT_INTERVAL: TimestampDelta = TimestampDelta::from_millis(100);
pub const GENESIS_DEADLINE: Timestamp = Timestamp::from_millis(200);
pub const LATENCY: Duration = Duration::from_millis(10);
// small proposals keep the runs fast; d33 chunks them as any other
pub const MAX_PROPOSAL_LEN: usize = 4 << 10;

pub fn time_of(at: Timestamp) -> Time {
    Time(i128::try_from(at.as_nanos()).expect("timestamp fits the sim clock"))
}

pub fn timestamp_of(time: Time) -> Timestamp {
    Timestamp::from_nanos(u128::try_from(time.0).expect("the sim clock is past genesis"))
}

// The natural deadline, the slot's own unless an earlier window was delayed
// (see `SimNode::deadlines`).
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

// the Cadence message of a wire message, if it is one
pub fn cadence_of(message: &WireMessage) -> Option<CadenceWireMsg> {
    match message {
        WireMessage::Cadence(bytes) => CadenceWireMsg::decode(&mut &bytes[..]).ok(),
        _ => None,
    }
}

// the slot whose consensus a message belongs to; None for the Conductor's
pub fn consensus_slot(message: &CadenceWireMsg) -> Option<Slot> {
    match message {
        CadenceWireMsg::Vote { slot, .. }
        | CadenceWireMsg::PathVote { slot, .. }
        | CadenceWireMsg::Finalized { slot, .. }
        | CadenceWireMsg::Coda { slot, .. } => Some(*slot),
        CadenceWireMsg::Window { .. } => None,
    }
}

// the slot and the lane messages of a batch of the fallback
pub fn coda_of(message: &WireMessage) -> Option<(Slot, Vec<LaneMessage>)> {
    match cadence_of(message)? {
        CadenceWireMsg::Coda { slot, messages } => Some((slot, messages)),
        _ => None,
    }
}

// the votes that decide the dummy view of Coda
pub fn is_dummy_second_vote(LaneMessage { message, .. }: &LaneMessage) -> bool {
    message.step == Step::Vote2 && message.view == DUMMY_VIEW
}

// A vote a validator may send once. Sending two different ones under one
// key is equivocation.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct VoteKey {
    // the first slot of its window for a `window-*` kind
    pub slot: Slot,
    pub kind: &'static str,
    // 0 for a kind without views
    pub view: View,
    // of a `coda-*` kind
    pub lane: Option<Lane>,
}

impl VoteKey {
    pub fn of_slot(slot: Slot, kind: &'static str) -> Self {
        Self {
            slot,
            kind,
            view: 0,
            lane: None,
        }
    }
}

// the kinds of PROPOSAL, VOTE-1 and VOTE-2
const LANE_KINDS: [&str; 3] = ["coda-proposal", "coda-vote1", "coda-vote2"];
const WINDOW_KINDS: [&str; 3] = ["window-proposal", "window-vote1", "window-vote2"];

// None: a validator may name several values in one view
fn vote_kind(step: Step, [proposal, vote1, vote2]: [&'static str; 3]) -> Option<&'static str> {
    match step {
        Step::Proposal => Some(proposal),
        Step::Vote1 => Some(vote1),
        Step::Vote2 => Some(vote2),
        Step::Candidate | Step::Safe => None,
    }
}

// The votes in a message with their bytes, one by one: a recovered validator
// batches the votes it repeats in another way.
pub fn votes_of(message: &WireMessage) -> Vec<(VoteKey, Vec<u8>)> {
    let whole = |slot, kind| {
        let bytes = message.payload().to_vec();
        vec![(VoteKey::of_slot(slot, kind), bytes)]
    };
    match cadence_of(message) {
        None => Vec::new(),
        Some(CadenceWireMsg::Vote { slot, .. }) => whole(slot, "vote"),
        Some(CadenceWireMsg::PathVote { slot, .. }) => whole(slot, "path-vote"),
        Some(CadenceWireMsg::Finalized { slot, .. }) => whole(slot, "finalized"),
        Some(CadenceWireMsg::Coda { slot, messages }) => messages
            .iter()
            .filter_map(|LaneMessage { lane, message }| {
                let key = VoteKey {
                    slot,
                    kind: vote_kind(message.step, LANE_KINDS)?,
                    view: message.view,
                    lane: Some(*lane),
                };
                Some((key, alloy_rlp::encode(message)))
            })
            .collect(),
        Some(CadenceWireMsg::Window { slot, message }) => match message {
            WindowMessage::Finalized(_) => whole(slot, "window-finalized"),
            WindowMessage::Coda(vote) => vote_kind(vote.step, WINDOW_KINDS)
                .map(|kind| {
                    let key = VoteKey {
                        view: vote.view,
                        ..VoteKey::of_slot(slot, kind)
                    };
                    (key, alloy_rlp::encode(vote))
                })
                .into_iter()
                .collect(),
        },
    }
}

// a name per message kind, for meters and drop rules
pub fn wire_kind(message: &WireMessage) -> &'static str {
    match message {
        WireMessage::Cadence(bytes) => match CadenceWireMsg::decode(&mut &bytes[..]) {
            Ok(CadenceWireMsg::Vote { .. }) => "vote",
            Ok(CadenceWireMsg::PathVote { .. }) => "path-vote",
            Ok(CadenceWireMsg::Finalized { .. }) => "finalized",
            // a batch may hold several steps
            Ok(CadenceWireMsg::Coda { .. }) => "coda",
            Ok(CadenceWireMsg::Window { message, .. }) => match message {
                WindowMessage::Coda(_) => "window-coda",
                WindowMessage::Finalized(_) => "window-finalized",
            },
            Err(_) => "cadence-malformed",
        },
        WireMessage::SignedHeader(_) => "da-signed-header",
        WireMessage::Chunk(_) => "da-chunk",
        WireMessage::Pull(_) => "da-pull",
        WireMessage::ChainSync(bytes) => match ChainSyncMessage::decode(&mut &bytes[..]) {
            Ok(ChainSyncMessage::Vote(_)) => "chain-vote",
            Ok(ChainSyncMessage::ProposalReq { .. }) => "proposal-req",
            Ok(ChainSyncMessage::ProposalResp { .. }) => "proposal-resp",
            Ok(ChainSyncMessage::MetablockReq { .. }) => "metablock-req",
            Ok(ChainSyncMessage::MetablockResp { .. }) => "metablock-resp",
            Err(_) => "chain-sync-malformed",
        },
        WireMessage::StateSync(bytes) => match StateSyncMessage::decode(&mut &bytes[..]) {
            Ok(StateSyncMessage::Vote(_)) => "state-vote",
            Ok(StateSyncMessage::StateReq { .. }) => "state-req",
            Ok(StateSyncMessage::StateResp { .. }) => "state-resp",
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

// a window message on the wire, to inject; slot: the first of its window
pub fn window_message(slot: Slot, message: WindowMessage) -> SimMessage {
    cadence_message(CadenceWireMsg::Window { slot, message })
}

// Every step for `value`, in the views an instance reaches and far ahead;
// some are malformed in the dummy view. `input` is the dummy vote.
pub fn coda_statements<V: Clone>(input: V, value: V) -> Vec<CodaMessage<V>> {
    let steps = [
        Step::Proposal,
        Step::Vote1,
        Step::Vote2,
        Step::Candidate,
        Step::Safe,
    ];
    let mut statements = Vec::new();
    for view in [DUMMY_VIEW, 1, 2, 3, 1 << 40, View::MAX] {
        for step in steps {
            let is_input = (view, step) == (DUMMY_VIEW, Step::Vote1);
            let value = if is_input { &input } else { &value }.clone();
            statements.push(CodaMessage { step, view, value });
        }
    }
    statements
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

// A running validator, whatever its router; a crash gives its stores back.
pub trait Validator:
    Component<Input = SimInbound, Output = SimOutput, PersistK = (), PersistV = ()> + Send
{
    fn into_stores(self: Box<Self>) -> NodeStores;
}

impl<R: Router<WireMessage> + Send + 'static> Validator for Node<R, WireMessage> {
    fn into_stores(self: Box<Self>) -> NodeStores {
        Node::into_stores(*self)
    }
}

pub struct CrashTrigger {
    trigger: Box<dyn Fn(&WireMessage) -> bool + Send>,
    down_for: Duration,
}

pub type SendDelay = Box<dyn Fn(Time, &WireMessage) -> Option<Duration> + Send>;

pub type CodaLoss = Box<dyn Fn(&LaneMessage) -> bool + Send>;

// the message without the lane messages `lost` matches; None if none is left
fn without_lost(message: &SimMessage, lost: &CodaLoss) -> Option<SimMessage> {
    let Some((slot, mut messages)) = coda_of(&message.message) else {
        return Some(message.clone());
    };
    messages.retain(|message| !lost(message));
    if messages.is_empty() {
        return None;
    }
    let bytes = alloy_rlp::encode(CadenceWireMsg::Coda { slot, messages });
    Some(SimMessage {
        message: WireMessage::Cadence(bytes.into()),
        ..message.clone()
    })
}

// sees every output of the node as the harness takes it: the sim time, the
// node's clock, the output
pub type OutputTap = Box<dyn FnMut(Time, Timestamp, &SimOutput) + Send>;

// builds a node over the given stores: at boot and at every restart
pub type Factory = Box<dyn FnMut(NodeStores) -> Box<dyn Validator> + Send>;

// the factory of a plain validator of this config
pub fn factory(config: impl Fn() -> Config + Send + 'static) -> Factory {
    Box::new(move |stores| {
        let node: Node = Node::new(&config(), stores).expect("config builds");
        Box::new(node)
    })
}

// A validator that receives and computes as a correct one, but none of its
// messages reaches the wire: no votes, no Coda messages, no proposals, no
// answers to pulls.
struct Mute {
    inner: NodeRouter,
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
pub fn mute(config: impl Fn() -> Config + Send + 'static) -> Factory {
    Box::new(move |stores| {
        let config = config();
        let node: Node = Node::new(&config, stores).expect("config builds");
        let router = Mute {
            inner: NodeRouter::new(config.node.proposal.encoding_scheme),
        };
        let node: Box<dyn Validator> = Box::new(node.map_router(|_| router));
        node
    })
}

// What a node does first at an instant at which messages arrive and a timer
// is due.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum TieOrder {
    // whichever step the simulation created first
    #[default]
    Created,
    // the model of the paper
    MessagesFirst,
    TimersFirst,
}

// A validator whose Ledger gets the block of `slot` only at its first route
// at or after `until`: its execution stops below `slot` until then.
struct LateBlock {
    inner: NodeRouter,
    slot: Slot,
    until: Timestamp,
    held: Option<BlockEntry>,
}

struct HoldBlock<'a, S> {
    sink: &'a mut S,
    slot: Slot,
    held: &'a mut Option<BlockEntry>,
}

impl<W, S: Sink<Routed<W>>> Sink<Routed<W>> for HoldBlock<'_, S> {
    fn send(&mut self, routed: Routed<W>) {
        match routed {
            Routed::Ledger(LedgerInput::BlockEntry(entry)) if entry.slot == self.slot => {
                *self.held = Some(entry);
            }
            routed => self.sink.send(routed),
        }
    }
}

impl<W> Router<W> for LateBlock {
    fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
        if now < self.until {
            let mut holding = HoldBlock {
                sink,
                slot: self.slot,
                held: &mut self.held,
            };
            self.inner.route(now, effect, &mut holding);
            return;
        }
        if let Some(entry) = self.held.take() {
            sink.send(Routed::Ledger(LedgerInput::BlockEntry(entry)));
        }
        self.inner.route(now, effect, sink);
    }
}

// the factory of a validator of this config whose Ledger gets the block of
// `slot` late (see `LateBlock`)
pub fn late_block(
    config: impl Fn() -> Config + Send + 'static,
    slot: Slot,
    until: Timestamp,
) -> Factory {
    Box::new(move |stores| {
        let config = config();
        let node: Node = Node::new(&config, stores).expect("config builds");
        let router = LateBlock {
            inner: NodeRouter::new(config.node.proposal.encoding_scheme),
            slot,
            until,
            held: None,
        };
        let node: Box<dyn Validator> = Box::new(node.map_router(|_| router));
        node
    })
}

pub struct SimNode {
    id: NodeId,
    factory: Factory,
    // None while down after a crash; its stores are kept in `stores`
    node: Option<Box<dyn Validator>>,
    stores: Option<NodeStores>,

    // per slot, the first Commit of each incarnation must agree
    commits: BTreeMap<Slot, (Metablock, CommitPath)>,
    speculated: BTreeMap<Slot, Metablock>,
    // the BlockEntries, in emission order (a restart may emit a slot again)
    blocks: BTreeMap<Slot, LedgerRecord>,
    // BlockEntries emitted again, the same: a restarted Chain Sync pulls them
    reemitted: u64,
    // of every slot it opened, the same in every incarnation
    deadlines: BTreeMap<Slot, Timestamp>,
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
    // every distinct own vote sent, over all incarnations
    own_votes: BTreeMap<VoteKey, BTreeSet<Vec<u8>>>,
    // Cadence messages sent again to the same recipient (the repeater)
    sent_cadence: BTreeSet<u64>,
    resent: u64,
    // crash right after sending a matching message, restart after a delay
    crash_on: Option<CrashTrigger>,
    crash_now: Option<Duration>,
    // holds a sent message back this long before it goes on the wire
    send_delay: Option<SendDelay>,
    coda_loss: Option<CodaLoss>,
    tap: Option<OutputTap>,
    // the node's clock reads sim time + clock_offset
    clock_offset: ClockDiff,
    // down: crashed, or not booted yet; it neither steps nor receives
    down: bool,
    incarnation: u32,
    due_alarm: Option<(Time, CancelToken)>,
    tie_order: TieOrder,
    // the last time a timer fired, and the messages that arrived at the very
    // instant of a timer
    last_due: Option<Time>,
    ties: u64,
    me: Option<Handle<Self>>,
    net: Option<Handle<Net<NodeId, SimMessage>>>,
}

impl SimNode {
    pub fn new(id: NodeId, mut factory: Factory) -> Self {
        let node = factory(NodeStores::in_memory());
        Self {
            id,
            factory,
            node: Some(node),
            stores: None,
            commits: BTreeMap::new(),
            speculated: BTreeMap::new(),
            blocks: BTreeMap::new(),
            reemitted: 0,
            executed: None,
            executed_at_crash: None,
            executed_at_boot: None,
            last_block_at_crash: None,
            last_block_at_boot_state: None,
            received_cadence: BTreeSet::new(),
            carried: BTreeSet::new(),
            chunk_pids: BTreeMap::new(),
            deadlines: BTreeMap::new(),
            agreed_cap: Slot::FIRST,
            exec_cap: Slot::FIRST,
            delivery_hasher: RapidStreamHasherV3::new(&DEFAULT_RAPID_SECRETS),
            traffic: BTreeMap::new(),
            own_votes: BTreeMap::new(),
            sent_cadence: BTreeSet::new(),
            resent: 0,
            crash_on: None,
            crash_now: None,
            send_delay: None,
            coda_loss: None,
            tap: None,
            clock_offset: ClockDiff(0),
            down: false,
            incarnation: 0,
            due_alarm: None,
            tie_order: TieOrder::default(),
            last_due: None,
            ties: 0,
            me: None,
            net: None,
        }
    }

    pub fn with_tie_order(mut self, order: TieOrder) -> Self {
        self.tie_order = order;
        self
    }

    // the messages that arrived at the very instant of a timer
    pub fn ties(&self) -> u64 {
        self.ties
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

    // down from time 0 until `restart`: a late start
    pub fn start_down(mut self) -> Self {
        self.down = true;
        self
    }

    // boots the node: recovery from its stores, then the first step
    pub fn init(&mut self, ctx: &mut Ctx) {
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
        if let Some(node) = self.node.take() {
            self.stores = Some(node.into_stores());
        }
        let stores = self.stores.take().unwrap_or_else(NodeStores::in_memory);
        let node = (self.factory)(stores);
        self.node = Some(node);
        self.down = false;
        self.incarnation += 1;
        self.executed_at_boot = None;
        if let Some((_, token)) = self.due_alarm.take() {
            token.cancel();
        }
        self.init(ctx);
    }

    pub fn is_down(&self) -> bool {
        self.down
    }

    pub fn incarnation(&self) -> u32 {
        self.incarnation
    }

    pub fn commits(&self) -> &BTreeMap<Slot, (Metablock, CommitPath)> {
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
    pub fn wipe_ledger_store(&mut self) {
        assert!(self.down, "wipe a store only while down");
        if let Some(stores) = &mut self.stores {
            stores.ledger = Box::new(PersistStore::default());
        }
    }

    // The deadlines of the slots Cadence opened here. A delay moves those of
    // the later windows past `deadline_of_slot`.
    pub fn deadlines(&self) -> &BTreeMap<Slot, Timestamp> {
        &self.deadlines
    }

    // What this node gave to the deadline agreements, by the first slot of
    // the window: its VOTE-1 in the dummy view.
    pub fn window_inputs(&self) -> BTreeMap<Slot, Timestamp> {
        let inputs = self
            .own_votes
            .iter()
            .filter(|(key, _)| key.kind == "window-vote1" && key.view == DUMMY_VIEW);
        inputs
            .map(|(key, sent)| {
                let vote = sent.first().expect("a key has a vote");
                let vote: CodaMessage<Timestamp> =
                    alloy_rlp::decode_exact(vote).expect("an own vote decodes");
                (key.slot, vote.value)
            })
            .collect()
    }

    // the highest CapAgreed (from Chain Sync) this node saw
    pub fn agreed_cap(&self) -> Slot {
        self.agreed_cap
    }

    // the highest ExecAgreed (from State Sync) this node saw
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
        self.last_due = Some(ctx.now());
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
                NodeOutput::Peers(_) | NodeOutput::Epoch(_) => {}
                NodeOutput::Block(record) => self.record_block(record),
                NodeOutput::Observed(observation) => self.observe(observation),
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
        self.arm_due_alarm(ctx);
    }

    // every sent message `delay` returns a duration for (from its send time
    // and content) is held back that long
    pub fn delay_sends(
        mut self,
        delay: impl Fn(Time, &WireMessage) -> Option<Duration> + Send + 'static,
    ) -> Self {
        self.send_delay = Some(Box::new(delay));
        self
    }

    // Every lane message `lost` matches is lost on the wire to everyone, and
    // the rest of its batch arrives; a drop rule can only drop the batch.
    pub fn lose_coda(mut self, lost: impl Fn(&LaneMessage) -> bool + Send + 'static) -> Self {
        self.coda_loss = Some(Box::new(lost));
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

    pub fn own_votes(&self) -> &BTreeMap<VoteKey, BTreeSet<Vec<u8>>> {
        &self.own_votes
    }

    // The highest Coda view this node sent a VOTE-2 of: the next view may
    // start, and its leader vote, while this one still decides.
    pub fn max_coda_view(&self) -> Option<View> {
        self.own_votes
            .keys()
            .filter(|key| key.kind == "coda-vote2")
            .map(|key| key.view)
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
            .filter(|(_, (_, on))| *on == path)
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

    pub fn sent(&self, kind: &str) -> u64 {
        self.traffic.get(kind).map_or(0, |t| t.sent.messages)
    }

    pub fn delivered(&self, kind: &str) -> u64 {
        self.traffic.get(kind).map_or(0, |t| t.delivered.messages)
    }

    fn record_block(&mut self, record: LedgerRecord) {
        let slot = record.entry.slot;
        if let Some(previous) = self.blocks.get(&slot) {
            // a restarted Chain Sync pulls its log again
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
    }

    fn observe(&mut self, observation: Observation) {
        match observation {
            Observation::Commit(slot, metablock, path) => {
                if let Some((previous, _)) = self.commits.get(&slot) {
                    assert_eq!(
                        previous, &metablock,
                        "node {:?} committed {slot:?} twice, differently",
                        self.id
                    );
                    return;
                }
                self.commits.insert(slot, (metablock, path));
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
            Observation::Lifecycle(SlotLifecycle::Opened { slot, deadline }) => {
                let first = *self.deadlines.entry(slot).or_insert(deadline);
                assert_eq!(first, deadline, "node {:?} at {slot:?}", self.id);
            }
            Observation::Lifecycle(SlotLifecycle::Halted { .. }) | Observation::BlockEntry(_) => {}
        }
    }

    // every message the node sends goes out through its network stack
    fn transmit(&mut self, outbound: WireOutbound<WireMessage>, ctx: &mut Ctx) {
        let net = self.net.expect("node not wired");
        let WireOutbound { to, message, qos } = outbound;
        let message = SimMessage::new(message, qos);
        let sent = &mut self.traffic.entry(message.kind).or_default().sent;
        for _ in &to {
            sent.add(&message.message);
        }
        for (key, vote) in votes_of(&message.message) {
            self.own_votes.entry(key).or_default().insert(vote);
        }
        let on_wire = match &self.coda_loss {
            Some(lost) => without_lost(&message, lost),
            None => Some(message.clone()),
        };
        let mut deliveries = Vec::with_capacity(to.len());
        for node in to {
            let mut copy = on_wire.clone();
            if let WireMessage::Cadence(bytes) = &message.message {
                let mut key = u64::from(node).to_le_bytes().to_vec();
                key.extend_from_slice(bytes);
                if !self.sent_cadence.insert(rapidhash_v3(&key)) {
                    self.resent += 1;
                    if let Some(copy) = &mut copy {
                        copy.resend = true;
                    }
                }
            }
            deliveries.extend(copy.map(|copy| (node, copy)));
        }
        if let Some(crash) = &self.crash_on
            && (crash.trigger)(&message.message)
        {
            self.crash_now = Some(crash.down_for);
            self.crash_on = None;
        }
        let held = self
            .send_delay
            .as_ref()
            .and_then(|delay| delay(ctx.now(), &message.message))
            .unwrap_or(Duration::ZERO);
        ctx.schedule(
            net,
            ctx.now() + held,
            StepLabel::source("send"),
            move |net, ctx| {
                for (node, message) in deliveries {
                    net.send(ctx, node, message);
                }
            },
        );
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
            // a delivery has the priority 0
            let priority = u32::from(self.tie_order == TieOrder::MessagesFirst);
            let label = StepLabel::source("due").priority(priority);
            let token = ctx.schedule(me, at, label, |node, ctx| node.handle_due(ctx));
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
                let Some(slot) = cadence_of(&message.message).and_then(|m| consensus_slot(&m))
                else {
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
        hasher.write(&[u8::from(message.tag())]);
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
        let armed = self
            .due_alarm
            .as_ref()
            .is_some_and(|(at, _)| *at == ctx.now());
        if armed || self.last_due == Some(ctx.now()) {
            self.ties += 1;
        }
        if armed && self.tie_order == TieOrder::TimersFirst {
            if let Some((_, token)) = self.due_alarm.take() {
                token.cancel();
            }
            self.handle_due(ctx);
            // a crash trigger may have fired
            if self.down {
                return;
            }
        }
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

// a node's seed: a function of the simulation seed and the node id
pub fn node_seed(seed: u64, id: u64) -> u64 {
    rapidhash_v3(&[seed.to_le_bytes(), id.to_le_bytes()].concat())
}

// validator `id` of `validators`, seeded from the simulation seed, with the
// mcp harness's timing (100 ms slots, the default delta)
pub fn node_config(seed: u64, id: u64, validators: u64) -> Config {
    let node_id = NodeId::dummy(id);
    let address: SocketAddr = "127.0.0.1:0".parse().expect("valid");
    let validators = (0..validators)
        .map(|id| ValidatorConfig {
            node_id: NodeId::dummy(id),
            stake: 1,
            chorus_pubkey: NodeId::dummy(id).keypair().pubkey(),
            address,
            tx_address: None,
        })
        .collect();
    let node = NodeConfig {
        node_id,
        proposal_key_pairs: ProposalKeyPairs::dummy(node_id),
        cadence_key_pair: node_id.keypair(),
        validators,
        genesis_deadline: GENESIS_DEADLINE,
        network: NetworkConfig { port: 0 },
        cadence: CadenceConfig {
            slot_interval: SLOT_INTERVAL,
            ..CadenceConfig::default()
        },
        da: DAConfig::default(),
        proposal: ProposalConfig {
            max_payload_bytes: Some(MAX_PROPOSAL_LEN),
            encoding_scheme: scheme_from_env("PQ_SIM_SCHEME"),
            ..ProposalConfig::default()
        },
        leader_election: Default::default(),
        // unused: the [pq] repeater gaps apply
        repeater: None,
        mempool: Default::default(),
        ledger: LedgerConfig {
            dir: "unused-ledger".into(),
        },
        seed: Some(node_seed(seed, id)),
    };
    Config::new(node)
}

// a plain validator of the default config
pub fn validator(seed: u64, id: u64, validators: u64) -> SimNode {
    SimNode::new(
        NodeId::dummy(id),
        factory(move || node_config(seed, id, validators)),
    )
}

// the scheme from the environment variable `var`: `d33` (default, leanSig) or
// `d33_secp`; `d33_hollow` and `d33_hollow_secp` send the same sizes without the
// data. The config spellings (`d33_leansig`, `d33_hollow_leansig`) work too.
pub fn scheme_from_env(var: &str) -> Scheme {
    match std::env::var(var).as_deref() {
        Err(_) | Ok("d33") | Ok("d33_leansig") => Scheme::D33LeanSig,
        Ok("d33_secp") => Scheme::D33Secp,
        Ok("d33_hollow") | Ok("d33_hollow_leansig") => Scheme::D33HollowLeanSig,
        Ok("d33_hollow_secp") => Scheme::D33HollowSecp,
        Ok(other) => panic!("{var} names no scheme: {other}"),
    }
}

// PQ_SIM_THREADS=n runs a swarm in parallel on n threads, one domain per
// node; unset, sequentially. The results are the same either way.
pub fn parallel_from_env() -> Option<Parallel<NodeId>> {
    let threads = std::env::var("PQ_SIM_THREADS").ok()?;
    let threads = threads.parse().expect("PQ_SIM_THREADS is a thread count");
    Some(Parallel::default().threads(threads))
}

pub fn reliable() -> Network<NodeId, SimMessage> {
    Network::reliable(LATENCY)
}

// the uplink class of a message: the node's own WirePriority, so its
// high-priority messages (WirePriority::High = 0) go first
pub fn priority_class(message: &SimMessage) -> u8 {
    message.priority as u8
}

pub const GBIT: u64 = 1_000_000_000;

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

// the timing of a wide-area run: `delta` covers the longest one-way delay,
// and proposals are sealed a delta before the deadline
pub fn wan_config(seed: u64, id: u64, validators: u64, delta: TimestampDelta) -> Config {
    let mut config = node_config(seed, id, validators);
    config.node.cadence.delta = delta;
    config.node.proposal.propose_before_deadline = delta;
    config
}

// the config with windows of `slots`, the sync boundary after `boundary`
pub fn with_windows(mut config: Config, slots: u64, boundary: u64) -> Config {
    let count = |slots| NonZeroU64::new(slots).expect("at least a slot");
    config.node.cadence.slots_per_window = count(slots);
    config.node.cadence.sync_boundary_slots = count(boundary);
    config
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

// the signed headers and chunks of the `silent` proposers' own lanes never
// leave them: their lanes stay empty, everything else they send arrives
pub fn silent_proposers(config: &Config, silent: BTreeSet<NodeId>) -> DropRule {
    // the signer of a header is the proposer of its lane
    let epoch = config.node.epoch_manager().expect("epoch").genesis();
    Box::new(move |link, message| {
        if !silent.contains(&link.from) {
            return false;
        }
        let Some(scope) = da_scope(&message.message) else {
            return false;
        };
        let proposer = epoch
            .proposers_at(scope.slot)
            .ok()
            .and_then(|set| set.proposer(scope.lane));
        proposer == Some(link.from)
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
        .schedule(handle, at, "crash", |node: &mut SimNode, _| node.crash());
}

// a restart whose Ledger store was lost; Cadence and Chain Sync keep theirs
pub fn restart_without_ledger_at(swarm: &mut Swarm<SimNode>, id: NodeId, at: Time) {
    let handle = swarm.handle(&id).expect("a node");
    swarm
        .sim()
        .schedule(handle, at, "restart", |node: &mut SimNode, ctx| {
            node.wipe_ledger_store();
            node.restart(ctx)
        });
}

pub fn restart_at(swarm: &mut Swarm<SimNode>, id: NodeId, at: Time) {
    let handle = swarm.handle(&id).expect("a node");
    swarm
        .sim()
        .schedule(handle, at, "restart", |node: &mut SimNode, ctx| {
            node.restart(ctx)
        });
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
            for (slot, (_, path)) in &node.commits {
                hasher.write(&slot.0.to_le_bytes());
                hasher.write(&[path_code(*path)]);
            }
            hasher.write(&node.agreed_cap.0.to_le_bytes());
            hasher.write(&node.exec_cap.0.to_le_bytes());
            if let Some(state) = node.executed {
                hasher.write(&state.slot.0.to_le_bytes());
                hasher.write(&state.state_root.0);
            }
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
// with the same entry (a restarted log has none below its floor)
pub fn assert_blocks_agree_from(
    swarm: &Swarm<SimNode>,
    horizon: Slot,
    first: impl Fn(NodeId) -> Slot,
) -> BTreeMap<Slot, BlockEntry> {
    let mut seen: BTreeMap<Slot, BlockEntry> = BTreeMap::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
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
                let committed = node.commits.get(&slot).map(|(_, path)| *path);
                assert_eq!(committed, Some(path), "node {id:?} at {slot:?}");
            }
        });
    }
}

// no two nodes opened a slot with different deadlines, or committed different
// metablocks for it through Cadence
pub fn assert_commits_agree(swarm: &Swarm<SimNode>) {
    let mut seen: BTreeMap<Slot, (NodeId, Metablock)> = BTreeMap::new();
    let mut deadlines: BTreeMap<Slot, (NodeId, Timestamp)> = BTreeMap::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for (slot, deadline) in &node.deadlines {
                let (first, agreed) = deadlines.entry(*slot).or_insert((id, *deadline));
                assert_eq!(agreed, deadline, "{id:?} and {first:?} opened {slot:?}");
            }
            for (slot, (metablock, _)) in &node.commits {
                let (first, agreed) = seen.entry(*slot).or_insert((id, metablock.clone()));
                assert_eq!(agreed, metablock, "{id:?} and {first:?} committed {slot:?}");
            }
        });
    }
}

// The agreement on the first deadline of a window, as a run shows it.
#[derive(Clone, Debug)]
pub struct WindowOutcome {
    pub deadline: Timestamp,
    // from the smallest to the largest input of the `correct` validators
    pub inputs: RangeInclusive<Timestamp>,
}

// Every window has one first deadline, in the range of the `correct` inputs.
// Returns the windows after the first that some node opened, by first slot.
pub fn assert_windows_agree(
    swarm: &Swarm<SimNode>,
    slots_per_window: u64,
    correct: impl Fn(NodeId) -> bool,
) -> BTreeMap<Slot, WindowOutcome> {
    let mut opened: BTreeMap<Slot, (NodeId, Timestamp)> = BTreeMap::new();
    let mut inputs: BTreeMap<Slot, Vec<Timestamp>> = BTreeMap::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for (slot, deadline) in &node.deadlines {
                let offset = slot.0 % slots_per_window;
                let since_first = SLOT_INTERVAL.checked_mul(offset).expect("in range");
                let first = deadline.saturating_sub_delta(since_first);
                let window = Slot(slot.0 - offset);
                let (other, agreed) = opened.entry(window).or_insert((id, first));
                assert_eq!(*agreed, first, "{id:?} and {other:?} at {slot:?}");
            }
            if correct(id) {
                for (window, input) in node.window_inputs() {
                    inputs.entry(window).or_default().push(input);
                }
            }
        });
    }
    if let Some((id, deadline)) = opened.remove(&Slot::FIRST) {
        assert_eq!(deadline, GENESIS_DEADLINE, "{id:?}");
    }
    let outcomes = opened.into_iter().map(|(window, (id, deadline))| {
        let given = inputs.get(&window).into_iter().flatten().copied();
        let smallest = given.clone().min().expect("a correct input");
        let largest = given.max().expect("a correct input");
        let inputs = smallest..=largest;
        assert!(
            inputs.contains(&deadline),
            "{id:?} opened {window:?} at {deadline:?}, out of {inputs:?}"
        );
        (window, WindowOutcome { deadline, inputs })
    });
    outcomes.collect()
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
