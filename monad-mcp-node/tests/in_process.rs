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

//! A lone validator stepped in virtual time: txs arriving as `AppMessage::Tx`
//! reach the ledger through proposal, DA and finalization, with no tokio and
//! no sockets. Four of them, stepped together, agree on their windows.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    sync::{Arc, OnceLock},
};

use bytes::Bytes;
use monad_mcp_cadence::ledger::{FinalizationPath, LedgerReader, LedgerWriter, Tx, decode_batch};
use monad_mcp_common::{Proposal, Timestamp, TimestampDelta};
use monad_mcp_node::{
    Component, Epochs, FinalizedSlot, Node, NodeOutput, NodeRouter, Router,
    cadence::{
        CadenceMessage,
        conductor::{ConductorMessage, acs::mvba::AcsMessage},
        slot::chorus::ChorusMessage,
    },
    common::{KeyPair, NodeId},
    component::{Proposing, ProposingInput, ProposingOutput},
    config::{CadenceConfig, NodeConfig, SourceKind, ValidatorConfig},
    da::ProposalKeyPair,
    ledger::new_block,
    network::{AppMessage, NodeAppMessage, WireInbound, WireOutbound, node_ids},
};

const GENESIS_MS: u64 = 1_000_000;

fn at(ms: u64) -> Timestamp {
    Timestamp::from_millis(ms)
}

fn tx(nonce: u64) -> Tx {
    Tx {
        sender: [0x42; 20],
        nonce,
        payload: Bytes::from(format!("in-process {nonce}")),
        sent_at_ns: 0,             // demo(tx-timeline)
        rpc_received_at_ns: 0,     // demo(tx-timeline)
        mempool_admitted_at_ns: 0, // demo(tx-timeline)
    }
}

struct Harness<R = NodeRouter> {
    node: Node<R>,
    now: Timestamp,
    finalized: Vec<FinalizedSlot>,
}

impl Harness {
    fn new(config: &NodeConfig) -> Self {
        Self::with(Node::new(config).unwrap())
    }
}

impl<R: Router<NodeAppMessage>> Harness<R> {
    // what the rpc sends: a tx under a validator's id
    fn deliver(&mut self, tx: &Tx) {
        let inbound = WireInbound {
            sender: NodeId::dummy(0),
            message: AppMessage::Tx(tx.clone()),
        };
        self.node.handle(self.now, inbound);
        self.drain();
    }

    fn with(node: Node<R>) -> Self {
        Self {
            node,
            now: at(GENESIS_MS - 1_000),
            finalized: Vec::new(),
        }
    }

    // steps every timer up to `until`
    fn run_until(&mut self, until: Timestamp) {
        while let Some(due) = self.node.next_due() {
            if due > until {
                break;
            }
            self.now = self.now.max(due);
            self.node.handle_due(self.now);
            self.drain();
        }
        self.now = self.now.max(until);
    }

    // a lone validator sends nothing: the node loops its own messages back
    fn drain(&mut self) {
        while let Some(output) = self.node.poll() {
            match output {
                NodeOutput::Ledger(finalized) => self.finalized.push(finalized),
                NodeOutput::Transport(..) => {}
            }
        }
    }

    // nonce -> slots whose committed lanes carry it
    fn committed(&self) -> BTreeMap<u64, Vec<u64>> {
        let mut committed = BTreeMap::<u64, Vec<u64>>::new();
        for finalized in &self.finalized {
            for payload in finalized.proposals.clone().into_iter().flatten() {
                for tx in decode_batch(&payload).unwrap() {
                    committed
                        .entry(tx.nonce)
                        .or_default()
                        .push(finalized.slot.0);
                }
            }
        }
        committed
    }
}

#[test]
fn a_delivered_tx_is_finalized_and_written_to_the_ledger() {
    use monad_mcp_node::cadence::types::ProposerSchedule as _;

    let config = NodeConfig::single_node(0, at(GENESIS_MS), "unused-ledger");
    let mut harness = Harness::new(&config);

    let admitted_at = harness.now.as_nanos() as u64; // demo(tx-timeline)
    harness.deliver(&tx(1));
    // a resend from the rpc is a duplicate, not a second entry
    harness.deliver(&tx(1));

    harness.run_until(at(GENESIS_MS + 3_000));
    assert!(harness.finalized.len() >= 25, "slots keep finalizing");
    let committed = harness.committed();
    assert_eq!(committed.len(), 1);
    let [slot] = committed[&1][..] else {
        panic!("committed exactly once: {committed:?}");
    };

    let finalized = harness
        .finalized
        .iter()
        .find(|finalized| finalized.slot.0 == slot)
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let writer = LedgerWriter::open(dir.path()).unwrap();
    let epoch = harness.node.epoch_handle();
    let proposers = epoch.proposers.proposers_at(finalized.slot).unwrap();
    let written = writer
        .write(&new_block(finalized, Some(&proposers)))
        .unwrap();

    let reader = LedgerReader::new(dir.path());
    assert_eq!(reader.scan().unwrap(), [slot]);
    let meta = reader.read_meta(slot).unwrap();
    assert_eq!(meta, written);
    assert_eq!(meta.path, FinalizationPath::Fast);
    assert_eq!(meta.tx_count(), 1);
    assert_eq!(meta.num_lanes as usize, config.proposal.num_lanes);
    assert_eq!(
        meta.deadline_ns,
        finalized.deadline.map(Timestamp::as_nanos)
    );
    assert!(meta.deadline_ns.unwrap() <= meta.finalized_at_ns);
    // demo(tx-timeline): the fast block forms between the deadline and finalization
    let fast_block_at = finalized.fast_block_at.unwrap().as_nanos(); // demo(tx-timeline)
    let timeline = reader.read_timeline(slot).unwrap().unwrap(); // demo(tx-timeline)
    assert_eq!(timeline.fast_block_at_ns, Some(fast_block_at)); // demo(tx-timeline)
    assert!(meta.deadline_ns.unwrap() <= fast_block_at); // demo(tx-timeline)
    assert!(fast_block_at <= meta.finalized_at_ns); // demo(tx-timeline)
    // demo(tx-timeline): a decode time for each positive lane, none for a negative one
    assert_eq!(timeline.lane_decoded_at_ns.len(), meta.lanes.len());
    for (lane, decoded_at) in meta.lanes.iter().zip(&timeline.lane_decoded_at_ns) {
        assert_eq!(lane.is_positive(), decoded_at.is_some());
        assert!(decoded_at.is_none_or(|at| at <= meta.finalized_at_ns));
    }

    let lane = meta.lanes.iter().find(|lane| lane.tx_count == 1).unwrap();
    assert_eq!(lane.proposer, Some(0));
    let payload = reader.read_lane(slot, lane.lane).unwrap().unwrap();
    // demo(tx-timeline): the mempool stamped its admission
    let admitted = Tx {
        mempool_admitted_at_ns: admitted_at,
        ..tx(1)
    };
    assert_eq!(decode_batch(&payload).unwrap(), [admitted]);
    // the proof is the finalization's certificate as it crosses the wire
    let proof = reader.read_proof(slot).unwrap();
    let certificate: ChorusMessage = alloy_rlp::decode_exact(&proof).unwrap();
    assert_eq!(certificate, finalized.finalization.certificate_message());
    // negative lanes have no lane file
    for lane in meta.lanes.iter().filter(|lane| !lane.is_positive()) {
        assert_eq!(reader.read_lane(slot, lane.lane).unwrap(), None);
    }
}

#[test]
fn a_stream_of_txs_commits_each_exactly_once_and_in_order() {
    let config = NodeConfig::single_node(0, at(GENESIS_MS), "unused-ledger");
    let mut harness = Harness::new(&config);
    let interval = TimestampDelta::from_millis(37);
    for nonce in 0..60 {
        harness.deliver(&tx(nonce));
        let next = harness.now.checked_add_delta(interval).unwrap();
        harness.run_until(next);
    }
    harness.run_until(
        harness
            .now
            .checked_add_delta(TimestampDelta::from_millis(2_000))
            .unwrap(),
    );

    let committed = harness.committed();
    assert_eq!(
        committed.keys().copied().collect::<Vec<_>>(),
        (0..60).collect::<Vec<_>>()
    );
    let slots: Vec<u64> = committed
        .values()
        .map(|slots| {
            assert_eq!(slots.len(), 1, "committed once");
            slots[0]
        })
        .collect();
    assert!(slots.is_sorted(), "fifo across slots: {slots:?}");
}

#[test]
fn a_random_source_node_drops_txs() {
    let mut config = NodeConfig::single_node(0, at(GENESIS_MS), "unused-ledger");
    config.proposal.source = SourceKind::Random;
    config.proposal.max_payload_bytes = Some(4096);
    let mut harness = Harness::new(&config);
    harness.deliver(&tx(1));

    harness.run_until(at(GENESIS_MS + 1_000));
    let payloads: Vec<Bytes> = harness
        .finalized
        .iter()
        .flat_map(|finalized| finalized.proposals.clone().into_iter().flatten())
        .collect();
    assert!(!payloads.is_empty());
    assert!(payloads.iter().all(|payload| payload.len() <= 4096));
}

// drops our first non-empty proposal, so its lane finalizes negative
struct DropFirstBatch {
    inner: Proposing,
    dropped: Arc<OnceLock<u64>>,
}

impl Component for DropFirstBatch {
    type Input = ProposingInput;
    type Output = ProposingOutput;

    fn handle(&mut self, now: Timestamp, input: ProposingInput) {
        self.inner.handle(now, input);
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.inner.next_due()
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.inner.handle_due(now);
    }

    fn poll(&mut self) -> Option<ProposingOutput> {
        let proposal = self.inner.poll()?;
        let Proposal { slot, payload, .. } = &proposal.proposal;
        let has_txs = !decode_batch(payload).unwrap().is_empty();
        if !has_txs || self.dropped.get().is_some() {
            return Some(proposal);
        }
        self.dropped.set(slot.0).expect("dropped once");
        self.inner.poll()
    }
}

#[test]
fn a_batch_left_out_of_its_block_is_proposed_again() {
    let config = NodeConfig::single_node(0, at(GENESIS_MS), "unused-ledger");
    let dropped = Arc::new(OnceLock::new());
    let node = Node::new(&config).unwrap().map_proposing(|inner| {
        let dropped = dropped.clone();
        Box::new(DropFirstBatch { inner, dropped })
    });
    let mut harness = Harness::with(node);
    for nonce in 0..3 {
        harness.deliver(&tx(nonce));
    }
    harness.run_until(at(GENESIS_MS + 3_000));

    let dropped = *dropped.get().expect("a batch was dropped");
    let block = harness
        .finalized
        .iter()
        .find(|finalized| finalized.slot.0 == dropped)
        .expect("the slot finalized");
    assert!(
        block
            .proposals
            .clone()
            .into_iter()
            .all(|lane| lane.is_none())
    );

    let committed = harness.committed();
    assert_eq!(committed.keys().copied().collect::<Vec<_>>(), [0, 1, 2]);
    for slots in committed.values() {
        let [slot] = slots[..] else {
            panic!("committed once: {slots:?}");
        };
        assert!(slot > dropped);
    }
}

const VALIDATORS: u64 = 4;
const HOP: TimestampDelta = TimestampDelta::from_millis(5);

// four validators stepped together in virtual time; a message takes one HOP
struct Cluster {
    nodes: Vec<Node>,
    // resolves validator recipients to node ids; the same at every node
    epochs: Epochs,
    now: Timestamp,
    // by (arrival, send order): sender, receiver, message
    in_flight: BTreeMap<(Timestamp, u64), (NodeId, usize, NodeAppMessage)>,
    sent: u64,
    finalized: Vec<Vec<FinalizedSlot>>,
    // (window, submitter) of every window submission put on the wire
    submissions: BTreeSet<(u64, usize)>,
}

impl Cluster {
    fn new(cadence: CadenceConfig) -> Self {
        use monad_mcp_common::spec::KeyPair as _;

        let node = |id: u64| {
            let mut config = NodeConfig::single_node(0, at(GENESIS_MS), "unused-ledger");
            config.validators = (0..VALIDATORS)
                .map(|id| ValidatorConfig {
                    node_id: NodeId::dummy(id),
                    stake: 1,
                    chorus_pubkey: KeyPair::dummy(id).pubkey(),
                    address: ([127, 0, 0, 1], 0).into(),
                })
                .collect();
            config.node_id = NodeId::dummy(id);
            config.proposal_key_pair = ProposalKeyPair::dummy(NodeId::dummy(id));
            config.cadence_key_pair = KeyPair::dummy(id);
            config.cadence = cadence;
            Node::new(&config).unwrap()
        };
        let nodes: Vec<_> = (0..VALIDATORS).map(node).collect();
        let mut cluster = Self {
            epochs: Epochs::new(nodes[0].epoch_handle().clone()),
            nodes,
            now: at(GENESIS_MS - 1_000),
            in_flight: BTreeMap::new(),
            sent: 0,
            finalized: (0..VALIDATORS).map(|_| Vec::new()).collect(),
            submissions: BTreeSet::new(),
        };
        for id in 0..cluster.nodes.len() {
            cluster.drain(id);
        }
        cluster
    }

    fn run_until(&mut self, until: Timestamp) {
        loop {
            let arrival = self.in_flight.keys().next().map(|(at, _)| *at);
            let due = self.nodes.iter().filter_map(Node::next_due).min();
            let Some(next) = [arrival, due].into_iter().flatten().min() else {
                break;
            };
            if next > until {
                break;
            }
            self.now = self.now.max(next);
            if arrival.is_some_and(|arrival| arrival <= self.now) {
                let (_, (sender, to, message)) = self.in_flight.pop_first().unwrap();
                self.nodes[to].handle(self.now, WireInbound { sender, message });
                self.drain(to);
                continue;
            }
            for id in 0..self.nodes.len() {
                if self.nodes[id].next_due().is_some_and(|due| due <= self.now) {
                    self.nodes[id].handle_due(self.now);
                    self.drain(id);
                }
            }
        }
        self.now = self.now.max(until);
    }

    fn drain(&mut self, id: usize) {
        while let Some(output) = self.nodes[id].poll() {
            match output {
                NodeOutput::Ledger(finalized) => self.finalized[id].push(finalized),
                // the network already looped what it sends to itself back
                NodeOutput::Transport(WireOutbound { to, message, .. }) => {
                    self.record_submission(&message);
                    let to: Vec<_> = node_ids(&to, &self.epochs).copied().collect();
                    for to in to {
                        self.send(id, u64::from(to) as usize, message.clone());
                    }
                }
            }
        }
    }

    fn send(&mut self, from: usize, to: usize, message: NodeAppMessage) {
        let key = (self.now.checked_add_delta(HOP).unwrap(), self.sent);
        self.sent += 1;
        let from = NodeId::dummy(from as u64);
        self.in_flight.insert(key, (from, to, message));
    }

    fn record_submission(&mut self, message: &NodeAppMessage) {
        let AppMessage::Cadence(CadenceMessage::Conductor(ConductorMessage::DeadlineAgreement(
            message,
        ))) = message
        else {
            return;
        };
        if let AcsMessage::Submission(submission) = &message.acs_message {
            let submitter = submission.submitter.get();
            self.submissions
                .insert((submission.window.get(), submitter));
        }
    }
}

// Past the genesis window a slot opens only from an installed window
// certificate, which the validators agree on among themselves (`MvbaAcs`).
#[test]
fn a_cluster_opens_each_window_from_the_certificate_it_agreed_on() {
    const WINDOW: u64 = 20;
    const SLOT_MS: u64 = 100;

    // agreement has 11 slots, 22 delta, before the next window is due
    let cadence = CadenceConfig {
        slots_per_window: NonZeroU64::new(WINDOW).unwrap(),
        sync_boundary_slots: NonZeroU64::new(10).unwrap(),
        ..CadenceConfig::local_demo()
    };
    let mut cluster = Cluster::new(cadence);
    cluster.run_until(at(GENESIS_MS + 3 * WINDOW * SLOT_MS));

    // every validator submitted an estimate for windows 1 and 2
    for window in [1, 2] {
        for submitter in 0..VALIDATORS as usize {
            assert!(cluster.submissions.contains(&(window, submitter)));
        }
    }
    let deadline_of = |finalized: &[FinalizedSlot], slot: u64| {
        let finalized = finalized.iter().find(|finalized| finalized.slot.0 == slot);
        finalized.expect("the slot finalized").deadline
    };
    for window in [1, 2] {
        let first_slot = window * WINDOW;
        let certified = deadline_of(&cluster.finalized[0], first_slot).expect("opened here");
        // on time or later, never earlier than the window before allows
        assert!(certified >= at(GENESIS_MS + first_slot * SLOT_MS));
        for finalized in &cluster.finalized {
            assert_eq!(deadline_of(finalized, first_slot), Some(certified));
        }
    }
    // no gaps: every slot through window 2's sync boundary finalized everywhere
    for finalized in &cluster.finalized {
        let slots: BTreeSet<u64> = finalized.iter().map(|finalized| finalized.slot.0).collect();
        assert!((0..2 * WINDOW + 10).all(|slot| slots.contains(&slot)));
    }
}

#[test]
fn an_oversized_tx_is_never_committed() {
    let config = NodeConfig::single_node(0, at(GENESIS_MS), "unused-ledger");
    let mut harness = Harness::new(&config);
    let oversized = Tx {
        payload: Bytes::from(vec![3; monad_mcp_cadence::ledger::MAX_TX_PAYLOAD + 1]),
        ..tx(9)
    };
    harness.deliver(&oversized);
    harness.deliver(&tx(1));
    harness.run_until(at(GENESIS_MS + 2_000));
    assert_eq!(harness.committed().keys().copied().collect::<Vec<_>>(), [1]);
}
