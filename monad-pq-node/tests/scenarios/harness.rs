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

//! A sync `PqNode` as a monad-sim process with the real pq DA, and the
//! checks the scenarios share.

use std::{collections::BTreeMap, net::SocketAddr, time::Duration};

use monad_mcp_common::{Slot, Timestamp, TimestampDelta, WirePriority, spec::KeyPair as _};
use monad_mcp_ledger::{Tx, decode_batch};
use monad_mcp_node::{
    Component, EpochHandle,
    common::ProposalKeyPair,
    config::{
        CadenceConfig, DAConfig, LeaderElectionConfig, LedgerConfig, NetworkConfig, NodeConfig,
        ProposalConfig, RepeaterSection, ValidatorConfig,
    },
    network::{WireAppMessage, WireInbound, WireOutbound, node_ids},
};
use monad_pq_chorus::{Evidence, PqPath, types::ProposalMap};
use monad_pq_node::{
    PqNode, PqNodeOutput,
    cadence::types::ProposalId,
    common::NodeId,
    component::PqCadenceWireMsg,
    config::{PqNodeConfig, QuantumSection},
    router::PqRouter,
    wire::{self, FORWARDED_TX_MARKER, FRAGMENT_HEADER_LEN, FRAGMENT_MARKER, MAX_PAYLOAD_LEN},
};
use monad_sim::{CancelToken, ClockDiff, Ctx, Handle, StepLabel, Time};
use monad_sim_swarm::{
    Geo, Links, Net, Network, Parallel, Placer, RegionTable, SimClient, Swarm, default_last_mile,
};
use rapidhash::v3::{DEFAULT_RAPID_SECRETS, RapidStreamHasherV3, rapidhash_v3};

pub const DELTA: TimestampDelta = TimestampDelta::from_millis(50);
pub const SLOT_INTERVAL: TimestampDelta = TimestampDelta::from_millis(100);
pub const LEAD: TimestampDelta = TimestampDelta::from_millis(100);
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

// the finalized shape of a slot: which proposal indices committed what
pub type Pattern = ProposalMap<Option<ProposalId>>;

#[derive(Clone, Debug)]
pub struct Finalized {
    pub pattern: Pattern,
    pub path: PqPath,
    // when the slot finalized at this node, in sim time (the node's clock
    // reads it shifted by its clock offset)
    pub at: Timestamp,
    // the Coda view of the decision, on the Coda path
    pub at_view: Option<u64>,
    // the txs of its committed lanes; none for a random-source payload
    pub txs: Vec<Tx>,
    // committed lanes whose payload DA never resolved here: the slot went
    // to the ledger without them
    #[allow(dead_code)] // tests/eval
    pub unresolved: usize,
}

// a message and its priority, which only the network's priority classes
// see, and its kind, which only the meters and network predicates see:
// neither costs bytes nor reaches the receiver
#[derive(Clone)]
pub struct SimMessage {
    pub message: WireAppMessage,
    pub priority: WirePriority,
    pub kind: &'static str,
}

// the kind of a cadence message that does not decode as this build's
// cadence wire message
pub const UNKNOWN_CADENCE_KIND: &str = "cadence-unknown";
// a fragment whose message the meter could not reassemble
pub const FRAGMENT_KIND: &str = "fragment";

// The meter's name of a wire message: DA, tx and forwarded-tx frames by
// their frame kind, a cadence message by `wire::kind` of its decoded value.
// `fragments` maps a fragmented message's id to its kind.
pub fn wire_kind(
    message: &WireAppMessage,
    fragments: &BTreeMap<u32, &'static str>,
) -> &'static str {
    match message {
        WireAppMessage::Chunk(_) => "da-chunk",
        WireAppMessage::ChunkRequest(_) => "da-chunk-request",
        WireAppMessage::Tx(_) => "tx",
        WireAppMessage::Cadence(payload) => match payload.first() {
            Some(&FORWARDED_TX_MARKER) => "forwarded-tx",
            Some(&FRAGMENT_MARKER) => fragment_id(payload)
                .and_then(|id| fragments.get(&id).copied())
                .unwrap_or(FRAGMENT_KIND),
            _ => cadence_kind(payload),
        },
    }
}

pub fn cadence_kind(payload: &[u8]) -> &'static str {
    alloy_rlp::decode_exact::<PqCadenceWireMsg>(payload)
        .map_or(UNKNOWN_CADENCE_KIND, |message| wire::kind(&message))
}

fn fragment_id(payload: &[u8]) -> Option<u32> {
    let id = payload.get(1..5)?;
    Some(u32::from_be_bytes(id.try_into().ok()?))
}

// the kinds of the fragmented messages whose every fragment is in
// `payloads`, by message id
fn fragment_kinds<'a>(payloads: impl Iterator<Item = &'a [u8]>) -> BTreeMap<u32, &'static str> {
    let mut parts: BTreeMap<u32, BTreeMap<u8, &[u8]>> = BTreeMap::new();
    let mut counts: BTreeMap<u32, u8> = BTreeMap::new();
    for payload in payloads {
        if payload.first() != Some(&FRAGMENT_MARKER) || payload.len() <= FRAGMENT_HEADER_LEN {
            continue;
        }
        let Some(id) = fragment_id(payload) else {
            continue;
        };
        counts.insert(id, payload[6]);
        parts
            .entry(id)
            .or_default()
            .insert(payload[5], &payload[FRAGMENT_HEADER_LEN..]);
    }
    parts
        .into_iter()
        .filter(|(id, parts)| parts.len() == usize::from(counts[id]))
        .map(|(id, parts)| {
            let whole: Vec<u8> = parts.into_values().flatten().copied().collect();
            (id, cadence_kind(&whole))
        })
        .collect()
}

#[derive(Clone, Copy, Default, Debug)]
pub struct Traffic {
    pub messages: u64,
    pub bytes: u64,
}

impl Traffic {
    fn add(&mut self, bytes: usize) {
        self.messages += 1;
        self.bytes += bytes as u64;
    }

    pub fn plus(self, other: Traffic) -> Traffic {
        Traffic {
            messages: self.messages + other.messages,
            bytes: self.bytes + other.bytes,
        }
    }
}

// one node's traffic of one kind, at its network boundary: one copy per
// recipient, payload bytes only (no udp or frame header), messages to
// itself excluded
#[derive(Clone, Copy, Default, Debug)]
pub struct KindTraffic {
    pub sent: Traffic,
    // received from the network and handed to the node
    pub delivered: Traffic,
    // received while the node was down
    pub discarded: Traffic,
}

pub fn payload_len(message: &WireAppMessage) -> usize {
    match message {
        WireAppMessage::Cadence(bytes)
        | WireAppMessage::Chunk(bytes)
        | WireAppMessage::ChunkRequest(bytes)
        | WireAppMessage::Tx(bytes) => bytes.len(),
    }
}

pub type SimInbound = WireInbound<WireAppMessage>;

// a node as a monad-sim process, boxed so one swarm can mix node kinds
pub struct SimNode {
    id: NodeId,
    node: Box<dyn Component<Input = SimInbound, Output = PqNodeOutput> + Send>,
    // the table of a slot names the recipients of a wire message
    epoch_handle: EpochHandle,
    finalized: BTreeMap<Slot, Finalized>,
    evidence: Vec<(Slot, Evidence)>,
    fragments_sent: u64,
    forwarded_sent: u64,
    // the cadence frames this node sent, indexed by WirePriority
    cadence_sent: [u64; 2],
    // per message kind, at the network boundary
    traffic: BTreeMap<&'static str, KindTraffic>,
    // down: crashed or not yet booted; it neither steps nor receives
    down: bool,
    // how often the node was replaced by a fresh one (restart, late boot)
    incarnation: u32,
    // every message delivered to this node, with its time, in delivery order
    delivery_hasher: RapidStreamHasherV3<'static>,
    // the node's clock reads sim time + clock_offset
    clock_offset: ClockDiff,
    // the one live timer step, at the node's last polled next_due
    due_alarm: Option<(Time, CancelToken)>,
    me: Option<Handle<Self>>,
    net: Option<Handle<Net<NodeId, SimMessage>>>,
}

impl SimNode {
    pub fn new<R: PqRouter + Send + 'static>(id: NodeId, node: PqNode<R>) -> Self {
        let epoch_handle = node.epoch_handle().clone();
        Self {
            id,
            node: Box::new(node),
            epoch_handle,
            finalized: BTreeMap::new(),
            evidence: Vec::new(),
            fragments_sent: 0,
            forwarded_sent: 0,
            cadence_sent: [0; 2],
            traffic: BTreeMap::new(),
            down: false,
            incarnation: 0,
            delivery_hasher: RapidStreamHasherV3::new(&DEFAULT_RAPID_SECRETS),
            clock_offset: ClockDiff(0),
            due_alarm: None,
            me: None,
            net: None,
        }
    }

    // the node's clock runs `offset` ahead of sim time (behind if negative);
    // a restart keeps it
    pub fn with_clock_offset(mut self, offset: ClockDiff) -> Self {
        self.clock_offset = offset;
        self
    }

    pub fn init(&mut self, ctx: &mut Ctx) {
        let _span = self.span().entered();
        if self.down {
            return;
        }
        self.process(ctx);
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
        let mut transports = Vec::new();
        while let Some(output) = self.node.poll() {
            match output {
                PqNodeOutput::Transport(outbound) => transports.push(outbound),
                PqNodeOutput::Ledger(finalized) => {
                    let txs = finalized
                        .proposals
                        .as_ref()
                        .into_iter()
                        .flatten()
                        .filter_map(|payload| decode_batch(payload).ok())
                        .flatten()
                        .collect();
                    let record = Finalized {
                        pattern: finalized.pids(),
                        path: finalized.path,
                        at: timestamp_of(self.sim_time_of(finalized.at)),
                        at_view: finalized.at_view,
                        txs,
                        unresolved: finalized.unresolved.len(),
                    };
                    match self.finalized.get(&finalized.slot) {
                        None => {
                            self.finalized.insert(finalized.slot, record);
                        }
                        // a restarted node may finalize a slot again: it
                        // must be the same metablock, and the first record stays
                        Some(previous) if self.incarnation > 0 => assert_eq!(
                            previous.pattern, record.pattern,
                            "{:?} finalized differently after a restart",
                            finalized.slot
                        ),
                        Some(_) => panic!("{:?} finalized twice", finalized.slot),
                    }
                }
                PqNodeOutput::Evidence(slot, evidence) => self.evidence.push((slot, evidence)),
            }
        }
        // a fragmented message leaves in one batch: name its fragments by it
        let fragments =
            fragment_kinds(
                transports
                    .iter()
                    .filter_map(|outbound| match &outbound.message {
                        WireAppMessage::Cadence(payload) => Some(payload.as_ref()),
                        _ => None,
                    }),
            );
        for outbound in transports {
            let kind = wire_kind(&outbound.message, &fragments);
            self.transmit(outbound, kind, ctx);
        }
        self.arm_due_alarm(ctx);
    }

    fn transmit(
        &mut self,
        outbound: WireOutbound<WireAppMessage>,
        kind: &'static str,
        ctx: &mut Ctx,
    ) {
        let net = self.net.expect("node not wired");
        let WireOutbound { to, message, qos } = outbound;
        if let WireAppMessage::Cadence(payload) = &message {
            // the sim does not enforce the udp frame, so check it here
            assert!(payload.len() <= MAX_PAYLOAD_LEN, "{} bytes", payload.len());
            match payload.first() {
                Some(&FRAGMENT_MARKER) => self.fragments_sent += 1,
                Some(&FORWARDED_TX_MARKER) => self.forwarded_sent += 1,
                _ => {}
            }
            self.cadence_sent[qos as usize] += 1;
        }
        let to: Vec<NodeId> = node_ids(&to, &self.epoch_handle).collect();
        let len = payload_len(&message);
        for node in &to {
            if *node != self.id {
                self.traffic.entry(kind).or_default().sent.add(len);
            }
        }
        let message = SimMessage {
            message,
            priority: qos,
            kind,
        };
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

    // the node's clock: every time the node sees comes from local_now, and
    // its absolute due times go back through sim_time_of. The clock reads
    // sim time plus clock_offset; before the epoch it reads the epoch.
    pub fn local_now(&self, ctx: &Ctx) -> Timestamp {
        let local = ctx.now() + self.clock_offset;
        timestamp_of(local.max(Time(0)))
    }

    // the sim time at which the node's clock reads `at`
    pub fn sim_time_of(&self, at: Timestamp) -> Time {
        time_of(at) - self.clock_offset
    }

    fn record_delivery(&mut self, at: Time, from: NodeId, message: &WireAppMessage) {
        let (kind, bytes) = match message {
            WireAppMessage::Cadence(bytes) => (0u8, bytes),
            WireAppMessage::Chunk(bytes) => (1, bytes),
            WireAppMessage::ChunkRequest(bytes) => (2, bytes),
            WireAppMessage::Tx(bytes) => (3, bytes),
        };
        let hasher = &mut self.delivery_hasher;
        hasher.write(&at.0.to_le_bytes());
        hasher.write(&u64::from(from).to_le_bytes());
        hasher.write(&[kind]);
        hasher.write(&(bytes.len() as u64).to_le_bytes());
        hasher.write(bytes);
    }

    pub fn finalized(&self) -> &BTreeMap<Slot, Finalized> {
        &self.finalized
    }

    pub fn evidence(&self) -> &[(Slot, Evidence)] {
        &self.evidence
    }

    pub fn fragments_sent(&self) -> u64 {
        self.fragments_sent
    }

    pub fn forwarded_sent(&self) -> u64 {
        self.forwarded_sent
    }

    // a client tx, as the rpc or mcp-tx hands it over under this node's id
    pub fn submit(&mut self, tx: &Tx, ctx: &mut Ctx) {
        let _span = self.span().entered();
        let message = WireAppMessage::Tx(tx.to_rlp());
        self.record_delivery(ctx.now(), self.id, &message);
        let inbound = WireInbound {
            sender: self.id,
            message,
        };
        let now = self.local_now(ctx);
        self.node.handle(now, inbound);
        self.process(ctx);
    }

    pub fn cadence_sent(&self, priority: WirePriority) -> u64 {
        self.cadence_sent[priority as usize]
    }

    pub fn traffic(&self) -> &BTreeMap<&'static str, KindTraffic> {
        &self.traffic
    }

    pub fn is_down(&self) -> bool {
        self.down
    }

    pub fn incarnation(&self) -> u32 {
        self.incarnation
    }

    // the node crashes: it loses every message and timer until `restart`
    pub fn crash(&mut self) {
        self.down = true;
        if let Some((_, token)) = self.due_alarm.take() {
            token.cancel();
        }
    }

    // a fresh node takes this one's place and boots now; it keeps the
    // finalized history and the meters of the earlier incarnations
    pub fn restart<R: PqRouter + Send + 'static>(&mut self, node: PqNode<R>, ctx: &mut Ctx) {
        self.epoch_handle = node.epoch_handle().clone();
        self.node = Box::new(node);
        self.down = false;
        self.incarnation += 1;
        if let Some((_, token)) = self.due_alarm.take() {
            token.cancel();
        }
        self.init(ctx);
    }

    // a node that is down from time 0 until it is `restart`ed (a late joiner)
    #[allow(dead_code)] // tests/eval
    pub fn start_down(mut self) -> Self {
        self.down = true;
        self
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
        if sender != self.id {
            let traffic = self.traffic.entry(message.kind).or_default();
            let len = payload_len(&message.message);
            match self.down {
                true => traffic.discarded.add(len),
                false => traffic.delivered.add(len),
            }
        }
        if self.down {
            return;
        }
        self.record_delivery(ctx.now(), sender, &message.message);
        let message = message.message;
        let now = self.local_now(ctx);
        self.node.handle(now, WireInbound { sender, message });
        self.process(ctx);
    }
}

// what one message costs on the wire: the frame (sender id, kind, payload)
// plus the IPv4 and UDP headers
pub fn wire_size(message: &WireAppMessage) -> usize {
    9 + payload_len(message) + 20 + 8
}

// what a simulated message costs on the wire: its node message's cost
pub fn sim_wire_size(message: &SimMessage) -> usize {
    wire_size(&message.message)
}

// the uplink class of a message: the node's own WirePriority, so its
// high-priority messages (WirePriority::High = 0) go first
pub fn priority_class(message: &SimMessage) -> u8 {
    message.priority as u8
}

pub const GBIT: u64 = 1_000_000_000;

// `validators` nodes placed over `table` by its weights, seeded, each with
// a last mile of 50–250 µs (monad_sim_swarm::Geo)
pub fn geo(table: &RegionTable, validators: u64, seed: u64) -> Geo<NodeId> {
    let placer = Placer::new(table).last_mile(default_last_mile());
    Geo::place(&placer, (0..validators).map(NodeId::dummy), seed)
}

// the network of `geo` for the nodes' messages: base latency, jitter, the
// uplink with the nodes' priority classes, loss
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

// a node's seed: a function of the simulation seed and the node id
pub fn node_seed(seed: u64, id: u64) -> u64 {
    rapidhash_v3(&[seed.to_le_bytes(), id.to_le_bytes()].concat())
}

// the local demo values (§8.3) over `validators` stub validators, seeded
// from the simulation seed
pub fn node_config(seed: u64, id: u64, validators: u64) -> PqNodeConfig {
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
    let base = NodeConfig {
        node_id,
        proposal_key_pair: ProposalKeyPair::dummy(node_id),
        cadence_key_pair: node_id.keypair(),
        validators,
        genesis_deadline: GENESIS_DEADLINE,
        network: NetworkConfig { port: 0 },
        cadence: CadenceConfig {
            delta: DELTA,
            slot_interval: SLOT_INTERVAL,
            ..CadenceConfig::default()
        },
        da: DAConfig::default(),
        proposal: ProposalConfig {
            propose_before_deadline: LEAD,
            withhold_before_deadline: TimestampDelta::from_millis(90),
            max_payload_bytes: Some(2_000),
            ..ProposalConfig::default()
        },
        leader_election: LeaderElectionConfig::default(),
        repeater: Some(RepeaterSection {
            interval: DELTA.checked_mul(4).unwrap(),
            ..RepeaterSection::default()
        }),
        mempool: Default::default(),
        ledger: LedgerConfig {
            dir: "unused-ledger".into(),
        },
        seed: Some(node_seed(seed, id)),
    };
    PqNodeConfig {
        base,
        quantum: QuantumSection::default(),
        proposal_key: id,
        has_rpc: false,
    }
}

// MCP_SIM_THREADS=n: the parallel engine on n threads, one domain per node;
// unset: sequential. Results are the same either way.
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

pub fn run_through(swarm: &mut Swarm<SimNode>, slots: u64) {
    let margin = SLOT_INTERVAL.checked_mul(10).expect("in range");
    swarm.run_until_time(time_of(deadline_of_slot(slots) + margin));
}

// a digest of the run: per node, the finalized history and every delivered
// message with its time, hashed with rapidhash v3 over explicit bytes
pub fn run_digest(swarm: &Swarm<SimNode>) -> u64 {
    let mut hasher = RapidStreamHasherV3::new(&DEFAULT_RAPID_SECRETS);
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            hasher.write(&u64::from(id).to_le_bytes());
            for (slot, record) in &node.finalized {
                hasher.write(&slot.0.to_le_bytes());
                hasher.write(&[record.path as u8]);
                for (_, pid) in record.pattern.as_ref().into_indexed_iter() {
                    match pid {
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

// every two nodes that finalized a slot finalized the same metablock
pub fn assert_agreement(swarm: &Swarm<SimNode>) {
    let mut patterns: BTreeMap<Slot, (NodeId, Pattern)> = BTreeMap::new();
    for id in swarm.node_ids() {
        let finalized = swarm.with_node(&id, |node| node.finalized().clone());
        for (slot, record) in finalized {
            let (first, seen) = patterns
                .entry(slot)
                .or_insert_with(|| (id, record.pattern.clone()));
            assert_eq!(
                *seen, record.pattern,
                "{id:?} and {first:?} disagree on {slot:?}"
            );
        }
    }
}

// agreement, and every node in `ids` finalized every slot below `horizon`
pub fn assert_consistent_progress(swarm: &Swarm<SimNode>, ids: &[NodeId], horizon: Slot) {
    assert_agreement(swarm);
    for id in ids {
        let finalized = swarm.with_node(id, |node| node.finalized().clone());
        for slot in 0..horizon.0 {
            assert!(
                finalized.contains_key(&Slot(slot)),
                "node {id:?} skipped {:?}; last {:?}",
                Slot(slot),
                finalized.keys().next_back()
            );
        }
    }
}

// agreement, and every node in `ids` reached `horizon`; skipped slots
// (a cap jump) are allowed
pub fn assert_progress(swarm: &Swarm<SimNode>, ids: &[NodeId], horizon: Slot) {
    assert_agreement(swarm);
    for id in ids {
        let last = swarm.with_node(id, |node| node.finalized().keys().next_back().copied());
        assert!(
            last.is_some_and(|last| last >= horizon),
            "node {id:?} stalled at {last:?}, wanted {horizon:?}"
        );
    }
}
