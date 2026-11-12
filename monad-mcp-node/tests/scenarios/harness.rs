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

//! A sync `Node` as a monad-sim process, and the checks the scenarios
//! share.

use std::{collections::BTreeMap, net::SocketAddr, time::Duration};

use monad_mcp_common::{
    FinalizationPath, Lane, Lanes, Slot, Timestamp, TimestampDelta, WirePriority,
};
use monad_mcp_node::{
    Component, EpochHandle, Node, NodeOutput, Router,
    cadence::{
        CadenceMessage,
        conductor::ConductorMessage,
        env::Scheme,
        slot::chorus::{ChorusMessage, Entry},
        types::ProposalId,
    },
    common::NodeId,
    component::CadenceWireMsg,
    config::{
        CadenceConfig, DAConfig, LedgerConfig, NetworkConfig, NodeConfig, ProposalConfig,
        ProposalKeyPairs, RepeaterSection, ValidatorConfig,
    },
    da,
    network::{WireAppMessage, WireInbound, WireOutbound, node_ids},
};
use monad_sim::{CancelToken, ClockDiff, Ctx, Handle, StepLabel, Time};
use monad_sim_swarm::{
    Link, Links, Net, Network, Parallel, Placer, RegionTable, SimClient, Swarm, default_last_mile,
};
use rapidhash::v3::{DEFAULT_RAPID_SECRETS, RapidStreamHasherV3, rapidhash_v3};

pub const DELTA: TimestampDelta = TimestampDelta::from_millis(200);
pub const SLOT_INTERVAL: TimestampDelta = TimestampDelta::from_millis(100);
pub const GENESIS_DEADLINE: Timestamp = Timestamp::from_millis(200);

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

// the finalized shape of a slot: which lanes committed
pub type Pattern = Lanes<Option<ProposalId>>;

// messages of one kind and their payload bytes (no frame or IP/UDP
// header): what crossed the sim's wire, and what the sim charged for it,
// which differs only for hollow chunks (see `wire_size`)
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Traffic {
    pub messages: u64,
    pub wire: u64,
    pub charged: u64,
}

impl Traffic {
    fn add(&mut self, message: &WireAppMessage) {
        self.messages += 1;
        self.wire += payload_len(message) as u64;
        self.charged += charged_len(message) as u64;
    }

    pub fn plus(self, other: Traffic) -> Traffic {
        Traffic {
            messages: self.messages + other.messages,
            wire: self.wire + other.wire,
            charged: self.charged + other.charged,
        }
    }
}

// one node's traffic of one message kind (see `wire_kind`) at its network
// boundary, one copy per recipient; messages a node sends to itself count
// too, as they cross the sim's network
#[derive(Clone, Copy, Default, Debug)]
pub struct KindTraffic {
    pub sent: Traffic,
    // received from the network and handed to the node
    pub delivered: Traffic,
    // received while the node was down
    pub discarded: Traffic,
}

pub const CHUNK_KIND: &str = "da-chunk";

// The meters' name of a wire message: DA and tx frames by their frame
// kind, a cadence message by its decoded slot or conductor message.
pub fn wire_kind(message: &WireAppMessage) -> &'static str {
    match message {
        WireAppMessage::Chunk(_) => CHUNK_KIND,
        WireAppMessage::SignedHeader(_) => "da-signed-header",
        WireAppMessage::Pull(_) => "da-pull",
        WireAppMessage::Tx(_) => "tx",
        WireAppMessage::Cadence(bytes) => cadence_kind(bytes),
    }
}

fn cadence_kind(bytes: &[u8]) -> &'static str {
    let Ok(message) = alloy_rlp::decode_exact::<CadenceWireMsg>(bytes) else {
        return "cadence-unknown";
    };
    match message {
        CadenceMessage::Slot(message) => match message {
            ChorusMessage::BatchVote(_) => "batch-vote",
            ChorusMessage::FastCommitVote(_) => "fast-commit-vote",
            ChorusMessage::FastBlock(_) => "fast-block",
            ChorusMessage::FallbackVote(_) => "fallback-vote",
            ChorusMessage::FastCommitQc(_) => "fast-commit-qc",
            ChorusMessage::EnterFallbackCert(_) => "enter-fallback-cert",
            ChorusMessage::Fallback(_) => "fallback-mvba",
            _ => "slot-unknown",
        },
        CadenceMessage::Conductor(ConductorMessage::DeadlineAgreement(_)) => "deadline-agreement",
        CadenceMessage::Conductor(ConductorMessage::CapAdvance(_)) => "cap-advance",
    }
}

fn payload_len(message: &WireAppMessage) -> usize {
    match message {
        WireAppMessage::Cadence(bytes)
        | WireAppMessage::SignedHeader(bytes)
        | WireAppMessage::Chunk(bytes)
        | WireAppMessage::Pull(bytes)
        | WireAppMessage::Tx(bytes) => bytes.len(),
    }
}

// a hollow chunk is charged as its d33 chunk, and a hollow signed header
// as the largest d33 one
fn charged_len(message: &WireAppMessage) -> usize {
    match message {
        WireAppMessage::Chunk(bytes) => da::nominal_chunk_len(bytes),
        WireAppMessage::SignedHeader(bytes) => da::nominal_signed_header_len(bytes),
        message => payload_len(message),
    }
}

// a message in the simulated network: the node's message, its priority and
// its kind. Priority and kind are simulation metadata for the network's
// priority classes, the receivers' records and the meters: the receiving
// node never sees them, and they cost no bytes
#[derive(Clone)]
pub struct SimMessage {
    pub message: WireAppMessage,
    pub priority: WirePriority,
    pub kind: &'static str,
}

impl SimMessage {
    pub fn new(message: WireAppMessage, priority: WirePriority) -> Self {
        let kind = wire_kind(&message);
        Self {
            message,
            priority,
            kind,
        }
    }

    // only the first hop of a proposal sends chunks at high priority
    fn is_first_hop(&self) -> bool {
        self.priority == WirePriority::High && matches!(self.message, WireAppMessage::Chunk(_))
    }
}

// What a recording node saw (opt-in, `SimNode::recording`), to compare a
// run with a model per validator. Times are sim times.
#[derive(Default)]
pub struct Records {
    // per (slot, lane), the first-hop chunks this node received from the
    // lane's proposer: the proposer, and the arrival times
    pub first_hop_in: BTreeMap<(Slot, Lane), (NodeId, Vec<Time>)>,
    // per own slot, each peer's first batch vote: its arrival time, and
    // whether its entry for the own lane is positive
    pub votes_in: BTreeMap<Slot, BTreeMap<NodeId, (Time, bool)>>,
}

// the scenarios run the node over its wire form, so they hash and size the
// bytes a real transport carries
pub type SimInbound = WireInbound<WireAppMessage>;
pub type SimOutput = NodeOutput<WireAppMessage>;

// batch votes on an own slot come in up to this many slots after it
const VOTE_SLOTS: u64 = 8;

// a node as a monad-sim process, boxed so one swarm can mix node kinds
pub struct SimNode {
    id: NodeId,
    node: Box<dyn Component<Input = SimInbound, Output = SimOutput> + Send>,
    // the table of a slot names the recipients of a wire message
    epoch_handle: EpochHandle,
    finalized: BTreeMap<Slot, Pattern>,
    // the lanes a slot committed whose proposal resolved invalid, for the
    // slots that have any
    invalid: BTreeMap<Slot, Vec<usize>>,
    // how each slot finalized here
    paths: BTreeMap<Slot, FinalizationPath>,
    // per own slot, when its first first-hop chunk left (the seal time, as
    // encoding is instant here), and its lane
    first_hops: BTreeMap<Slot, (Time, Lane)>,
    // receiver-side records, when recording
    records: Option<Records>,
    // hashes every message delivered to this node, with its time, in
    // delivery order
    delivery_hasher: RapidStreamHasherV3<'static>,
    // per message kind, at the network boundary
    traffic: BTreeMap<&'static str, KindTraffic>,
    // the node's clock reads sim time + clock_offset
    clock_offset: ClockDiff,
    // down: crashed, or not booted yet; it neither steps nor receives, and
    // what arrives meanwhile is lost
    down: bool,
    // how often a fresh node took this one's place (restart, late boot)
    incarnation: u32,
    // the one live timer step, at the node's last polled next_due
    due_alarm: Option<(Time, CancelToken)>,
    me: Option<Handle<Self>>,
    net: Option<Handle<Net<NodeId, SimMessage>>>,
}

impl SimNode {
    pub fn new<R>(id: NodeId, node: Node<R, WireAppMessage>) -> Self
    where
        R: Router<WireAppMessage> + Send + 'static,
    {
        let epoch_handle = node.epoch_handle().clone();
        Self::with_epoch_handle(id, node, epoch_handle)
    }

    // a component that is not a Node
    pub fn with_epoch_handle(
        id: NodeId,
        node: impl Component<Input = SimInbound, Output = SimOutput> + Send + 'static,
        epoch_handle: EpochHandle,
    ) -> Self {
        Self {
            id,
            node: Box::new(node),
            epoch_handle,
            finalized: BTreeMap::new(),
            invalid: BTreeMap::new(),
            paths: BTreeMap::new(),
            first_hops: BTreeMap::new(),
            records: None,
            delivery_hasher: RapidStreamHasherV3::new(&DEFAULT_RAPID_SECRETS),
            traffic: BTreeMap::new(),
            clock_offset: ClockDiff(0),
            down: false,
            incarnation: 0,
            due_alarm: None,
            me: None,
            net: None,
        }
    }

    // the node's clock runs `offset` ahead of sim time (behind if negative)
    pub fn with_clock_offset(mut self, offset: ClockDiff) -> Self {
        self.clock_offset = offset;
        self
    }

    // a clock step mid-run: the pending due time is re-read on the new clock
    pub fn set_clock_offset(&mut self, offset: ClockDiff, ctx: &mut Ctx) {
        self.clock_offset = offset;
        self.arm_due_alarm(ctx);
    }

    // keep receiver-side records (see `Records`)
    pub fn recording(mut self) -> Self {
        self.records = Some(Records::default());
        self
    }

    pub fn init(&mut self, ctx: &mut Ctx) {
        let _span = self.span().entered();
        if self.down {
            return;
        }
        self.process(ctx);
    }

    // a node that is down from time 0 until it is `restart`ed: a late start
    pub fn start_down(mut self) -> Self {
        self.down = true;
        self
    }

    // the node crashes: it loses its state, and every message and timer
    // until `restart`
    pub fn crash(&mut self) {
        self.down = true;
        if let Some((_, token)) = self.due_alarm.take() {
            token.cancel();
        }
    }

    // a fresh node takes this one's place and boots now, as after a crash
    // or for a late start. The harness keeps what it recorded of the
    // earlier incarnations (finalized slots, paths, records, meters,
    // delivery hash) and the clock offset
    pub fn restart<R>(&mut self, node: Node<R, WireAppMessage>, ctx: &mut Ctx)
    where
        R: Router<WireAppMessage> + Send + 'static,
    {
        self.epoch_handle = node.epoch_handle().clone();
        self.node = Box::new(node);
        self.down = false;
        self.incarnation += 1;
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

    // the messages that arrived while the node was down, all kinds
    pub fn discarded(&self) -> u64 {
        self.traffic.values().map(|t| t.discarded.messages).sum()
    }

    fn handle_due(&mut self, ctx: &mut Ctx) {
        let _span = self.span().entered();
        self.due_alarm = None;
        if self.down {
            return;
        }
        let now = self.local_now(ctx);
        self.node.handle_due(now);
        self.process(ctx);
    }

    // turn every pending node output into a sim step, then re-arm the timer
    fn process(&mut self, ctx: &mut Ctx) {
        while let Some(output) = self.node.poll() {
            match output {
                NodeOutput::Transport(outbound) => self.transmit(outbound, ctx),
                NodeOutput::Ledger(finalized) => {
                    let pattern = finalized.finalization.pids();
                    // committed, but without a message
                    let invalid: Vec<usize> = pattern
                        .indices()
                        .filter(|&lane| {
                            pattern[lane].is_some() && finalized.proposals[lane].is_none()
                        })
                        .map(usize::from)
                        .collect();
                    // a restarted node may finalize a slot again: it must
                    // be the same pattern, and the first record stays
                    if let Some(previous) = self.finalized.get(&finalized.slot) {
                        assert!(self.incarnation > 0, "{:?} finalized twice", finalized.slot);
                        assert_eq!(
                            previous, &pattern,
                            "{:?} finalized differently after a restart",
                            finalized.slot
                        );
                        continue;
                    }
                    if !invalid.is_empty() {
                        self.invalid.insert(finalized.slot, invalid);
                    }
                    self.finalized.insert(finalized.slot, pattern);
                    let path = finalized.finalization.path();
                    self.paths.insert(finalized.slot, path);
                }
            }
        }
        self.arm_due_alarm(ctx);
    }

    // the node's whole outbound path: every message it sends goes through
    // here to its network stack, which models the uplink, with the message's
    // priority (see `first_hop_priority`)
    fn transmit(&mut self, outbound: WireOutbound<WireAppMessage>, ctx: &mut Ctx) {
        let net = self.net.expect("node not wired");
        let WireOutbound { to, message, qos } = outbound;
        let to: Vec<NodeId> = node_ids(&to, &self.epoch_handle).collect();
        let priority = qos;
        let message = SimMessage::new(message, priority);
        self.record_first_hop(&message, ctx.now());
        let sent = &mut self.traffic.entry(message.kind).or_default().sent;
        for _ in &to {
            sent.add(&message.message);
        }
        ctx.schedule(
            net,
            ctx.now(),
            StepLabel::source("send"),
            move |net, ctx| {
                for node in to {
                    net.send(ctx, node, message.clone());
                }
            },
        );
    }

    // one step at next_due; a due already passed fires now
    fn arm_due_alarm(&mut self, ctx: &mut Ctx) {
        let me = self.me.expect("node not wired");
        let at = self
            .node
            .next_due()
            .map(|due| self.sim_time_of(due).max(ctx.now()));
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

    // the node's clock: every time the node sees comes from local_now, and its
    // absolute due times go back through sim_time_of. The clock reads sim
    // time plus clock_offset; before the epoch it reads the epoch.
    fn local_now(&self, ctx: &Ctx) -> Timestamp {
        let local = ctx.now() + self.clock_offset;
        timestamp_of(local.max(Time(0)))
    }

    // the sim time at which the node's clock reads `at`
    fn sim_time_of(&self, at: Timestamp) -> Time {
        time_of(at) - self.clock_offset
    }

    // the committed lanes whose proposal resolved invalid, by slot
    pub fn invalid(&self) -> &BTreeMap<Slot, Vec<usize>> {
        &self.invalid
    }

    pub fn finalized(&self) -> &BTreeMap<Slot, Pattern> {
        &self.finalized
    }

    // per message kind, what this node sent, was delivered and discarded
    pub fn traffic(&self) -> &BTreeMap<&'static str, KindTraffic> {
        &self.traffic
    }

    // the chunks delivered to this node
    pub fn chunk_bytes(&self) -> Traffic {
        self.traffic
            .get(CHUNK_KIND)
            .map(|t| t.delivered)
            .unwrap_or_default()
    }

    // how each slot finalized here
    pub fn paths(&self) -> &BTreeMap<Slot, FinalizationPath> {
        &self.paths
    }

    // per own slot, when its first hop started to leave, and its lane
    pub fn first_hops(&self) -> &BTreeMap<Slot, (Time, Lane)> {
        &self.first_hops
    }

    pub fn records(&self) -> Option<&Records> {
        self.records.as_ref()
    }

    pub fn clock_offset(&self) -> ClockDiff {
        self.clock_offset
    }

    // a proposal's first hop leaves in one burst: only the first chunk of a
    // burst is decoded for its slot
    fn record_first_hop(&mut self, message: &SimMessage, now: Time) {
        if !message.is_first_hop()
            || self.first_hops.values().next_back().map(|(at, _)| *at) == Some(now)
        {
            return;
        }
        let WireAppMessage::Chunk(bytes) = &message.message else {
            return;
        };
        let Ok(dissemination) = da::Dissemination::read(bytes.clone()) else {
            return;
        };
        let scope = dissemination.header.scope;
        self.first_hops
            .entry(scope.slot)
            .or_insert((now, scope.lane));
    }

    // a recording node's view of a delivery: first-hop chunks of others'
    // proposals, and the batch votes on its own recent slots
    fn record_inbound(&mut self, at: Time, from: NodeId, message: &SimMessage) {
        let Some(records) = &mut self.records else {
            return;
        };
        match &message.message {
            WireAppMessage::Chunk(bytes) if message.is_first_hop() => {
                let Ok(dissemination) = da::Dissemination::read(bytes.clone()) else {
                    return;
                };
                let scope = dissemination.header.scope;
                let key = (scope.slot, scope.lane);
                let (_, times) = records
                    .first_hop_in
                    .entry(key)
                    .or_insert_with(|| (from, Vec::new()));
                times.push(at);
            }
            WireAppMessage::Cadence(bytes) => {
                let recent = self
                    .first_hops
                    .keys()
                    .next_back()
                    .is_some_and(|last| time_of(deadline_of_slot(last.0 + VOTE_SLOTS)) >= at);
                if !recent {
                    return;
                }
                let Ok(CadenceMessage::Slot(ChorusMessage::BatchVote(vote))) =
                    alloy_rlp::decode_exact::<CadenceWireMsg>(bytes)
                else {
                    return;
                };
                let slot = vote.slot();
                let Some((_, own)) = self.first_hops.get(&slot) else {
                    return;
                };
                let positive = vote
                    .entries()
                    .any(|(lane, entry)| lane == *own && matches!(entry, Entry::Positive(_)));
                let votes = records.votes_in.entry(slot).or_default();
                votes.entry(from).or_insert((at, positive));
            }
            _ => {}
        }
    }

    fn record_delivery(&mut self, at: Time, from: NodeId, message: &WireAppMessage) {
        let (kind, bytes) = match message {
            WireAppMessage::Cadence(bytes) => (0u8, bytes),
            WireAppMessage::Chunk(bytes) => (1, bytes),
            WireAppMessage::Pull(bytes) => (2, bytes),
            WireAppMessage::Tx(bytes) => (3, bytes),
            WireAppMessage::SignedHeader(bytes) => (4, bytes),
        };
        let hasher = &mut self.delivery_hasher;
        hasher.write(&at.0.to_le_bytes());
        hasher.write(&u64::from(from).to_le_bytes());
        hasher.write(&[kind]);
        hasher.write(&(bytes.len() as u64).to_le_bytes());
        hasher.write(bytes);
    }

    // every log line of a step names its node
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
        self.record_inbound(ctx.now(), sender, &message);
        let message = message.message;
        let inbound = WireInbound { sender, message };
        let now = self.local_now(ctx);
        self.node.handle(now, inbound);
        self.process(ctx);
    }
}

// a node's seed: a function of the simulation seed and the node id
pub fn node_seed(seed: u64, id: u64) -> u64 {
    rapidhash_v3(&[seed.to_le_bytes(), id.to_le_bytes()].concat())
}

// validator `id` of `validators`, seeded from the simulation seed
pub fn node_config(seed: u64, id: u64, validators: u64) -> NodeConfig {
    use monad_mcp_common::spec::KeyPair as _;

    let node_id = NodeId::dummy(id);
    let address: SocketAddr = "127.0.0.1:0".parse().expect("valid");
    let validators = (0..validators)
        .map(|id| ValidatorConfig {
            node_id: NodeId::dummy(id),
            stake: 1,
            chorus_pubkey: NodeId::dummy(id).keypair().pubkey(),
            address,
        })
        .collect();
    NodeConfig {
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
        proposal: ProposalConfig::default(),
        leader_election: Default::default(),
        repeater: Some(RepeaterSection {
            interval: DELTA.checked_mul(2).unwrap(),
            ..RepeaterSection::default()
        }),
        mempool: Default::default(),
        ledger: LedgerConfig {
            dir: "unused-ledger".into(),
        },
        seed: Some(node_seed(seed, id)),
    }
}

// MCP_SIM_THREADS=n runs scenarios built with start_swarm in parallel on n
// threads, one domain per node; unset, they run sequentially. Results are the
// same either way.
pub fn parallel_from_env() -> Option<Parallel<NodeId>> {
    let threads = std::env::var("MCP_SIM_THREADS").ok()?;
    let threads = threads.parse().expect("MCP_SIM_THREADS is a thread count");
    Some(Parallel::default().threads(threads))
}

// build a swarm, sequential or parallel, and start every node at time 0
pub fn start_swarm(
    seed: u64,
    network: Network<NodeId, SimMessage>,
    nodes: Vec<(NodeId, SimNode)>,
    parallel: Option<Parallel<NodeId>>,
) -> Swarm<SimNode> {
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

// a digest of the run: per node, the finalized history and every delivered
// message with its time. Hashes explicit bytes with rapidhash v3, so the
// digest is the same on every platform and release.
pub fn run_digest(swarm: &Swarm<SimNode>) -> u64 {
    let mut hasher = RapidStreamHasherV3::new(&DEFAULT_RAPID_SECRETS);
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            hasher.write(&u64::from(id).to_le_bytes());
            for (slot, pattern) in &node.finalized {
                hasher.write(&slot.0.to_le_bytes());
                for lane in pattern.indices() {
                    match pattern.get(lane).expect("in range") {
                        Some(pid) => {
                            hasher.write(&[1]);
                            hasher.write(pid.as_bytes());
                        }
                        None => hasher.write(&[0]),
                    }
                }
            }
            hasher.write(&node.delivery_hasher.finish().to_le_bytes());
        });
    }
    hasher.finish()
}

// every slot below the horizon finalized everywhere, with agreed-upon pattern
pub fn assert_progress(swarm: &Swarm<SimNode>, horizon: Slot) {
    let mut patterns: BTreeMap<Slot, Pattern> = BTreeMap::new();
    for id in swarm.node_ids() {
        let finalized = swarm.with_node(&id, |node| node.finalized().clone());
        let last = finalized.keys().next_back().copied();
        assert!(
            last.is_some_and(|last| last >= horizon),
            "node {id:?} stalled at {last:?}, wanted {horizon:?}"
        );

        for slot in 0..horizon.0 {
            let slot = Slot(slot);
            if let Some(pattern) = finalized.get(&slot) {
                let seen = patterns.entry(slot).or_insert_with(|| pattern.clone());
                assert_eq!(seen, pattern, "node {id:?} disagrees on {slot:?}");
            } else {
                // skipped slots are allowed.
            }
        }
    }
}

// every slot below the horizon finalized everywhere, with agreed-upon pattern
pub fn assert_consistent_progress(swarm: &Swarm<SimNode>, horizon: Slot) {
    let mut patterns: BTreeMap<Slot, Pattern> = BTreeMap::new();
    for id in swarm.node_ids() {
        let finalized = swarm.with_node(&id, |node| node.finalized().clone());
        let last = finalized.keys().next_back().copied();
        assert!(
            last.is_some_and(|last| last >= horizon),
            "node {id:?} stalled at {last:?}, wanted {horizon:?}"
        );

        for slot in 0..horizon.0 {
            let slot = Slot(slot);
            let pattern = finalized
                .get(&slot)
                .unwrap_or_else(|| panic!("node {id:?} skipped {slot:?}"));
            let seen = patterns.entry(slot).or_insert_with(|| pattern.clone());
            assert_eq!(seen, pattern, "node {id:?} disagrees on {slot:?}");
        }
    }
}

// what one message costs on the wire: the frame (sender id, kind, payload)
// plus the IPv4 and UDP headers. a hollow chunk costs its d33 chunk, and
// a hollow signed header the largest d33 one.
pub fn wire_size(message: &WireAppMessage) -> usize {
    9 + charged_len(message) + 20 + 8
}

// what a simulated message costs on the wire: its node message's cost
pub fn sim_wire_size(message: &SimMessage) -> usize {
    wire_size(&message.message)
}

// Strict priority on each node's uplink for the messages it sends at high
// priority, which are the first hop of its own proposals and its pulls
// (docs/0005 §5.6), as the network's priority classes: they go on the wire
// at once, everything else waits until the uplink is idle, so a first-hop
// share waits behind at most the one message already on the wire. `network`
// must have an egress
pub fn first_hop_priority(network: Network<NodeId, SimMessage>) -> Network<NodeId, SimMessage> {
    network.priority(|message: &SimMessage| message.priority as u8, 1)
}

// validators placed over a region table (monad_sim_swarm::Geo with a
// 50-250 µs last mile per node) and the network over the placement: up to
// 1 ms jitter and a 1 Gbit/s uplink per node (Links::default())
pub struct Geo {
    pub network: Network<NodeId, SimMessage>,
    pub placement: monad_sim_swarm::Geo<NodeId>,
}

pub fn geo(table: &RegionTable, validators: u64, seed: u64) -> Geo {
    let placer = Placer::new(table).last_mile(default_last_mile());
    let placement = monad_sim_swarm::Geo::place(&placer, (0..validators).map(NodeId::dummy), seed);
    let network = placement.network(&Links::default(), sim_wire_size, |_| 0);
    Geo { network, placement }
}

// The network of `geo`, with equal stakes and the given clock offsets, as
// JSON, so a model can run on the same network: node-level one-way base
// latencies (last miles included), the jitter bound, the uplink, the clock
// offsets and the protocol timing. A scenario adds its own fields.
pub fn topology_json(geo: &Geo, clock_offsets: &[ClockDiff]) -> serde_json::Value {
    let links = Links::default();
    let n = geo.placement.addrs().len();
    let ms = |nanos: f64| (nanos / 1e3).round() / 1e3;
    let one_way: Vec<Vec<f64>> = geo
        .placement
        .one_way()
        .iter()
        .map(|row| row.iter().map(|d| ms(d.as_nanos() as f64)).collect())
        .collect();
    let offsets: Vec<f64> = clock_offsets.iter().map(|c| ms(c.0 as f64)).collect();
    serde_json::json!({
        "n": n,
        "labels": geo.placement.labels(),
        "stake": vec![1.0 / n as f64; n],
        "one_way_ms": one_way,
        "jitter_max_ms": ms(links.jitter_max.as_nanos() as f64),
        "clock_offset_ms": offsets,
        "egress_bps": links.uplink_bps.expect("an uplink") as f64,
        "delta_ms": ms(DELTA.as_nanos() as f64),
        "slot_ms": ms(SLOT_INTERVAL.as_nanos() as f64),
        "notes": "one_way_ms: base latency per node pair (row = from), last miles \
                  included; every message adds uniform jitter in [0, jitter_max_ms]. \
                  A node's clock reads sim time + clock_offset_ms. Equal stakes.",
    })
}

// the scheme of a scenario's proposals from the environment variable `var`:
// `d33_secp` (default) or `d33_leansig` with real chunks, `d33_hollow_secp`
// or `d33_hollow_leansig` for the same messages and sizes without the data
// (see docs/simulation-data.md)
pub fn scheme_from_env(var: &str) -> Scheme {
    match std::env::var(var).as_deref() {
        Err(_) | Ok("d33_secp") => Scheme::D33Secp,
        Ok("d33_leansig") => Scheme::D33LeanSig,
        Ok("d33_hollow_secp") => Scheme::D33HollowSecp,
        Ok("d33_hollow_leansig") => Scheme::D33HollowLeanSig,
        Ok(other) => panic!("{var} names no scheme: {other}"),
    }
}

// a delay added to every message on a link, as a function of the link (its
// send time included): a time-varying network
pub type LinkDelay = Box<dyn Fn(&Link<NodeId>) -> Duration + Send + Sync>;

// `geo`'s network with an extra, non-negative delay per message, built from
// each node's region. The base matrix stays each link's lower bound, which a
// parallel swarm takes as its lookahead
pub fn geo_delayed(
    table: &RegionTable,
    validators: u64,
    seed: u64,
    delay: impl FnOnce(&BTreeMap<NodeId, u32>) -> LinkDelay,
) -> Geo {
    use rand::distributions::{Distribution as _, Uniform};

    let mut delayed = geo(table, validators, seed);
    let placement = &delayed.placement;
    let region_of = placement
        .addrs()
        .iter()
        .map(|node| (*node, placement.region_of(node) as u32))
        .collect();
    let delay = delay(&region_of);
    let links = Links::default();
    let latency = std::sync::Arc::new(placement.matrix());
    let bound = latency.clone();
    let jitter = Uniform::new_inclusive(Duration::ZERO, links.jitter_max);
    delayed.network = Network::with_link_latency(move |link, rng| {
        latency.latency(&link.from, &link.to) + jitter.sample(rng) + delay(link)
    })
    .link_min_latency(move |from, to| bound.latency(from, to))
    .egress(links.uplink_bps.expect("an uplink"), sim_wire_size);
    delayed
}
