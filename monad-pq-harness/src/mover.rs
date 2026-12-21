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
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
};

use bytes::Bytes;
use monad_pq_api::{
    EpochHandle, NodeId, Timestamp, network::WireInbound, transport::TransportInput,
};
use monad_pq_net::{
    transport::{REASSEMBLY_TIMEOUT, Transport},
    wire::{
        FRAGMENT_PAYLOAD_LEN, Fragment, Frame, MAX_MESSAGE_LEN, WireMessage, decode_any_frame,
        frames_of,
    },
};
use monad_pq_node::config::Config;
use rapidhash::v3::rapidhash_v3;

pub(crate) fn frameable(message: &WireMessage) -> bool {
    frames_of(NodeId::dummy(0), 0, message).is_some()
}

pub(crate) const FORGER: SocketAddr =
    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 9_000));
const FINISHED_KEPT: usize = 32;
const OPEN_PARTIALS_KEPT: usize = 64;
const MSG_ID_DOMAIN: &[u8] = b"pq-harness msg-id";
const FORGED_FILL: u8 = 0xab;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Datagram {
    pub from: SocketAddr,
    pub to: SocketAddr,
    pub bytes: Bytes,
    pub(crate) origin: Origin,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Honest { digest: u64 },
    Forged,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    pub frames_sent: u64,
    pub frames_received: u64,
    pub fragmented_reassembled: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Completion {
    Honest,
    Forged,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FragmentTrace {
    pub honest_fragments: u64,
    pub honest_inner_kind: Option<u8>,
    pub honest_received: u64,
    pub forged_received: u64,
    pub completion: Option<Completion>,
}

impl FragmentTrace {
    pub fn activated(&self) -> bool {
        self.honest_fragments > 0
            && self.honest_received >= self.honest_fragments
            && self.completion.is_none()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SentFragment {
    pub msg_id: u64,
    pub count: u16,
    pub inner_kind: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartialShape {
    pub inner_kind: u8,
    pub count: u16,
    pub sent: u16,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Incomplete {
    pub messages: u64,
    pub fully_received: u64,
}

type Receiver = (u64, u32);

struct Endpoint {
    incarnation: u32,
    transport: Transport,
    last_sent: Option<SentFragment>,
}

struct TraceEntry {
    trace: FragmentTrace,
    honest_digest: Option<u64>,
    touched: Option<Timestamp>,
    watched: bool,
}

impl TraceEntry {
    fn settled_by(&self, now: Timestamp) -> bool {
        let age = self.touched.and_then(|touched| now.duration_since(touched));
        self.trace.honest_fragments > 0 && age.is_some_and(|age| age >= REASSEMBLY_TIMEOUT)
    }
}

type Settled = (u32, NodeId, u64, FragmentTrace);

struct OpenPartial {
    first_seen: Timestamp,
    count: u16,
    indices: BTreeSet<u16>,
}

#[derive(Default)]
struct SenderPartials {
    open: BTreeMap<u64, OpenPartial>,
    finished: VecDeque<u64>,
}

impl SenderPartials {
    fn finish(&mut self, msg_id: u64) -> Option<OpenPartial> {
        if self.finished.len() == FINISHED_KEPT {
            self.finished.pop_front();
        }
        self.finished.push_back(msg_id);
        self.open.remove(&msg_id)
    }
}

#[derive(Default)]
pub struct Mover {
    addresses: BTreeMap<u64, SocketAddr>,
    book: BTreeMap<SocketAddr, u64>,
    endpoints: BTreeMap<u64, Endpoint>,
    counters: BTreeMap<Receiver, Counters>,
    traces: BTreeMap<(Receiver, NodeId, u64), TraceEntry>,
    settled: BTreeMap<u64, Vec<Settled>>,
    partials: BTreeMap<Receiver, BTreeMap<NodeId, SenderPartials>>,
    incomplete: BTreeMap<(Receiver, NodeId), Incomplete>,
    evicted: BTreeMap<(Receiver, NodeId), BTreeSet<u64>>,
}

impl Mover {
    pub fn node_of(&self, address: SocketAddr) -> Option<u64> {
        self.book.get(&address).copied()
    }

    pub fn address_of(&self, node: u64) -> Option<SocketAddr> {
        self.addresses.get(&node).copied()
    }

    pub fn boot(&mut self, config: &Config, incarnation: u32, epoch: EpochHandle) {
        for validator in &config.node.validators {
            let node = u64::from(validator.node_id);
            self.addresses.insert(node, validator.address);
            self.book.insert(validator.address, node);
        }
        let node_id = config.node.node_id;
        let seed = config.node.seed.expect("a seeded config");
        let transport = Transport::new(node_id, config.peers(), epoch)
            .with_msg_id_seed(msg_id_seed(seed))
            .with_reassembly_timeout(REASSEMBLY_TIMEOUT)
            .with_eviction_log();
        self.down(u64::from(node_id));
        self.endpoints.insert(
            u64::from(node_id),
            Endpoint {
                incarnation,
                transport,
                last_sent: None,
            },
        );
    }

    pub fn down(&mut self, node: u64) {
        let Some(endpoint) = self.endpoints.remove(&node) else {
            return;
        };
        let receiver = (node, endpoint.incarnation);
        for (sender, partials) in self.partials.remove(&receiver).unwrap_or_default() {
            for partial in partials.open.into_values() {
                self.close((receiver, sender), &partial);
            }
        }
        self.settle(receiver, |_| true);
    }

    pub fn send(&mut self, node: u64, input: TransportInput<WireMessage>) -> Vec<Datagram> {
        let (Some(from), Some(endpoint)) = (self.address_of(node), self.endpoints.get_mut(&node))
        else {
            return Vec::new();
        };
        let digest = match &input {
            TransportInput::ToWire(outbound) => digest_of(&outbound.message),
            TransportInput::Epoch(_) | TransportInput::Peers(_) => 0,
        };
        let sent = endpoint.transport.handle(input);
        if let Some((_, fragment)) = sent.first().and_then(|(_, bytes)| fragment_of(bytes)) {
            endpoint.last_sent = Some(SentFragment {
                msg_id: fragment.msg_id,
                count: fragment.count,
                inner_kind: fragment.inner_kind,
            });
        }
        let incarnation = endpoint.incarnation;
        self.counters
            .entry((node, incarnation))
            .or_default()
            .frames_sent += sent.len() as u64;
        let origin = Origin::Honest { digest };
        sent.into_iter()
            .map(|(to, bytes)| Datagram {
                from,
                to,
                bytes,
                origin,
            })
            .collect()
    }

    pub(crate) fn forge_to(
        &mut self,
        receiver: u64,
        claimed: NodeId,
        msg_id: u64,
        message: &WireMessage,
    ) -> Vec<Datagram> {
        let to = self.address_of(receiver).expect("booted");
        let from = self.address_of(u64::from(claimed)).unwrap_or(FORGER);
        self.forge(from, to, claimed, msg_id, message)
            .unwrap_or_else(|| {
                panic!(
                    "an injected message of {} bytes is over the transport's largest message, \
                     so it cannot be framed: inject a smaller one",
                    message.payload().len()
                )
            })
    }

    pub(crate) fn receive_all(
        &mut self,
        now: Timestamp,
        datagrams: &[Datagram],
    ) -> Option<WireInbound<WireMessage>> {
        datagrams.iter().fold(None, |found, datagram| {
            self.receive(now, datagram).or(found)
        })
    }

    pub fn receive(
        &mut self,
        now: Timestamp,
        datagram: &Datagram,
    ) -> Option<WireInbound<WireMessage>> {
        let receiver = self.receiver_at(datagram.to)?;
        let endpoint = self.endpoints.get_mut(&receiver.0)?;
        let inbound = endpoint
            .transport
            .receive(now, &datagram.bytes, datagram.from);
        for (sender, msg_id) in endpoint.transport.take_evicted() {
            let honest = self
                .partials
                .get(&receiver)
                .and_then(|senders| senders.get(&sender))
                .is_some_and(|partials| partials.open.contains_key(&msg_id));
            if honest {
                let key = (receiver, sender);
                self.evicted.entry(key).or_default().insert(msg_id);
            }
        }
        self.counters.entry(receiver).or_default().frames_received += 1;
        self.expire_at(receiver, now);
        self.settle(receiver, |entry| entry.settled_by(now));
        let Some((sender, fragment)) = fragment_of(&datagram.bytes) else {
            return inbound;
        };
        let msg_id = fragment.msg_id;
        let forged = datagram.origin == Origin::Forged;
        if inbound.is_some() {
            self.counters
                .entry(receiver)
                .or_default()
                .fragmented_reassembled += 1;
            let senders = self.partials.entry(receiver).or_default();
            senders.entry(sender).or_default().finish(msg_id);
        } else if !forged {
            self.hold_open(receiver, sender, &fragment, now);
        }
        if let Some(entry) = self.traces.get_mut(&(receiver, sender, msg_id)) {
            entry.touched = Some(now);
            match datagram.origin {
                Origin::Forged => entry.trace.forged_received += 1,
                Origin::Honest { digest, .. } => {
                    entry.trace.honest_received += 1;
                    entry.trace.honest_fragments = u64::from(fragment.count);
                    entry.trace.honest_inner_kind = Some(fragment.inner_kind);
                    entry.honest_digest = Some(digest);
                }
            }
            if let Some(inbound) = &inbound {
                let honest = entry.honest_digest == Some(digest_of(&inbound.message));
                entry.trace.completion = Some(if honest {
                    Completion::Honest
                } else {
                    Completion::Forged
                });
            }
        }
        inbound
    }

    pub fn forge(
        &mut self,
        from: SocketAddr,
        to: SocketAddr,
        claimed: NodeId,
        msg_id: u64,
        message: &WireMessage,
    ) -> Option<Vec<Datagram>> {
        let frames = frames_of(claimed, msg_id, message)?;
        if frames.len() > 1
            && let Some(receiver) = self.receiver_at(to)
        {
            let key = (receiver, claimed, msg_id);
            self.traces.entry(key).or_insert(TraceEntry {
                trace: FragmentTrace::default(),
                honest_digest: None,
                touched: None,
                watched: false,
            });
        }
        let datagram = |bytes| Datagram {
            from,
            to,
            bytes,
            origin: Origin::Forged,
        };
        Some(frames.into_iter().map(datagram).collect())
    }

    pub fn forge_partial(
        &mut self,
        from: SocketAddr,
        to: SocketAddr,
        claimed: NodeId,
        msg_id: u64,
        shape: PartialShape,
    ) -> Vec<Datagram> {
        let len = (usize::from(shape.count) * FRAGMENT_PAYLOAD_LEN).min(MAX_MESSAGE_LEN);
        let bytes = Bytes::from(vec![FORGED_FILL; len]);
        let Some(message) = WireMessage::from_parts(shape.inner_kind, bytes) else {
            return Vec::new();
        };
        let mut datagrams = self
            .forge(from, to, claimed, msg_id, &message)
            .unwrap_or_default();
        datagrams.truncate(usize::from(shape.sent));
        let key = self
            .receiver_at(to)
            .map(|receiver| (receiver, claimed, msg_id));
        if let Some(entry) = key.and_then(|key| self.traces.get_mut(&key)) {
            entry.watched = true;
        }
        datagrams
    }

    pub fn expire(&mut self, now: Timestamp) {
        let receivers: Vec<Receiver> = self
            .endpoints
            .iter()
            .map(|(node, endpoint)| (*node, endpoint.incarnation))
            .collect();
        for receiver in receivers {
            self.expire_at(receiver, now);
            self.settle(receiver, |entry| entry.settled_by(now));
        }
    }

    pub(crate) fn take_settled(&mut self, node: u64) -> Vec<Settled> {
        self.settled.remove(&node).unwrap_or_default()
    }

    pub fn counters(&self, node: u64, incarnation: u32) -> Counters {
        self.counters
            .get(&(node, incarnation))
            .copied()
            .unwrap_or_default()
    }

    pub fn last_sent(&self, node: u64) -> Option<SentFragment> {
        self.endpoints.get(&node)?.last_sent
    }

    pub fn trace(
        &self,
        receiver: u64,
        incarnation: u32,
        claimed: NodeId,
        msg_id: u64,
    ) -> Option<FragmentTrace> {
        let key = ((receiver, incarnation), claimed, msg_id);
        self.traces.get(&key).map(|entry| entry.trace)
    }

    pub fn evicted(&self, receiver: u64, incarnation: u32, claimed: NodeId) -> BTreeSet<u64> {
        let key = ((receiver, incarnation), claimed);
        self.evicted.get(&key).cloned().unwrap_or_default()
    }

    pub fn incomplete(&self, receiver: u64, incarnation: u32, claimed: NodeId) -> Incomplete {
        let key = ((receiver, incarnation), claimed);
        self.incomplete.get(&key).copied().unwrap_or_default()
    }

    fn receiver_at(&self, address: SocketAddr) -> Option<Receiver> {
        let node = self.node_of(address)?;
        Some((node, self.endpoints.get(&node)?.incarnation))
    }

    fn settle(&mut self, receiver: Receiver, settled: impl Fn(&TraceEntry) -> bool) {
        let first = (receiver, NodeId::dummy(0), 0);
        let last = (receiver, NodeId::dummy(u64::MAX), u64::MAX);
        let traces = self
            .traces
            .extract_if(first..=last, |_, entry| settled(entry));
        for (((node, incarnation), claimed, msg_id), entry) in traces {
            if entry.watched {
                let trace = (incarnation, claimed, msg_id, entry.trace);
                self.settled.entry(node).or_default().push(trace);
            }
        }
    }

    fn hold_open(
        &mut self,
        receiver: Receiver,
        sender: NodeId,
        fragment: &Fragment,
        now: Timestamp,
    ) {
        let partials = self
            .partials
            .entry(receiver)
            .or_default()
            .entry(sender)
            .or_default();
        if partials.finished.contains(&fragment.msg_id) {
            return;
        }
        let partial = partials.open.entry(fragment.msg_id).or_insert(OpenPartial {
            first_seen: now,
            count: fragment.count,
            indices: BTreeSet::new(),
        });
        partial.indices.insert(fragment.index);
        if partials.open.len() <= OPEN_PARTIALS_KEPT {
            return;
        }
        let oldest = partials
            .open
            .iter()
            .min_by_key(|(msg_id, partial)| (partial.first_seen, **msg_id))
            .map(|(msg_id, _)| *msg_id);
        if let Some(partial) = oldest.and_then(|msg_id| partials.finish(msg_id)) {
            self.close((receiver, sender), &partial);
        }
    }

    fn expire_at(&mut self, receiver: Receiver, now: Timestamp) {
        let Some(senders) = self.partials.get_mut(&receiver) else {
            return;
        };
        let mut expired = Vec::new();
        for (sender, partials) in senders {
            let ids: Vec<u64> = partials
                .open
                .iter()
                .filter(|(_, partial)| {
                    let age = now.duration_since(partial.first_seen);
                    age.is_some_and(|age| age >= REASSEMBLY_TIMEOUT)
                })
                .map(|(msg_id, _)| *msg_id)
                .collect();
            for msg_id in ids {
                expired.extend(partials.finish(msg_id).map(|partial| (*sender, partial)));
            }
        }
        for (sender, partial) in expired {
            self.close((receiver, sender), &partial);
        }
    }

    fn close(&mut self, key: (Receiver, NodeId), partial: &OpenPartial) {
        let incomplete = self.incomplete.entry(key).or_default();
        incomplete.messages += 1;
        let fully_received = partial.indices.len() >= usize::from(partial.count);
        incomplete.fully_received += u64::from(fully_received);
    }
}

fn digest_of(message: &WireMessage) -> u64 {
    rapidhash_v3(&[&[message.kind()], &message.payload()[..]].concat())
}

fn msg_id_seed(node_seed: u64) -> u64 {
    rapidhash_v3(&[MSG_ID_DOMAIN, &node_seed.to_le_bytes()].concat())
}

fn fragment_of(bytes: &[u8]) -> Option<(NodeId, Fragment)> {
    match decode_any_frame(bytes)? {
        (sender, Frame::Fragment(fragment)) => Some((sender, fragment)),
        (_, Frame::Message(_)) => None,
    }
}

#[cfg(test)]
mod tests {
    use monad_mcp_node::da::FirstHopDissemination;
    use monad_pq_api::{
        Lane, Outbound, ProposalScope, Recipients, Slot, WirePriority, da::Scheme,
        network::AppMessage,
    };
    use monad_pq_cadence::CadenceWireMsg;
    use monad_pq_net::wire::{MAX_FRAGMENTS, SIGNED_HEADER, Wire};

    use super::*;
    use crate::{
        configgen::{ConfigGen, node_seed, synthetic_address},
        observe::{self, Observed, RunLog},
    };

    const SEED: u64 = 7;
    const NOW: Timestamp = Timestamp::from_millis(0);

    struct Net {
        generator: ConfigGen,
        epoch: EpochHandle,
        movers: Vec<Mover>,
    }

    impl Net {
        fn new(seed: u64) -> Self {
            let generator = ConfigGen::sim(4, seed)
                .scheme(Scheme::D33LeanSig)
                .synthetic_addresses();
            let epoch = generator
                .node(0)
                .node
                .epoch_manager()
                .expect("valid")
                .genesis();
            let movers = (0..4)
                .map(|id| {
                    let mut mover = Mover::default();
                    mover.boot(&generator.node(id), 0, epoch.clone());
                    mover
                })
                .collect();
            Self {
                generator,
                epoch,
                movers,
            }
        }

        fn mover(&self, node: u64) -> &Mover {
            &self.movers[node as usize]
        }

        fn mover_at(&mut self, address: SocketAddr) -> &mut Mover {
            let node = self.movers[0].node_of(address).expect("a validator");
            &mut self.movers[node as usize]
        }

        fn boot(&mut self, node: u64, incarnation: u32) {
            let config = self.generator.node_incarnation(node, incarnation);
            let epoch = self.epoch.clone();
            self.movers[node as usize].boot(&config, incarnation, epoch);
        }

        fn send(&mut self, from: u64, to: u64, message: WireMessage) -> Vec<Datagram> {
            let input = TransportInput::ToWire(Outbound {
                to: Recipients::Node(NodeId::dummy(to)),
                message,
                qos: WirePriority::Regular,
            });
            self.movers[from as usize].send(from, input)
        }

        fn deliver_at(
            &mut self,
            now: Timestamp,
            datagrams: &[Datagram],
        ) -> Vec<WireInbound<WireMessage>> {
            datagrams
                .iter()
                .filter_map(|datagram| self.mover_at(datagram.to).receive(now, datagram))
                .collect()
        }

        fn deliver(&mut self, datagrams: &[Datagram]) -> Vec<WireInbound<WireMessage>> {
            self.deliver_at(NOW, datagrams)
        }

        fn forge(&mut self, claimed: u64, msg_id: u64, message: &WireMessage) -> Vec<Datagram> {
            let (from, to) = (synthetic_address(3), synthetic_address(1));
            let claimed = NodeId::dummy(claimed);
            let forged = self.mover_at(to).forge(from, to, claimed, msg_id, message);
            forged.expect("fits")
        }

        fn expire(&mut self, now: Timestamp) {
            for mover in &mut self.movers {
                mover.expire(now);
            }
        }

        fn signed_header(&self, proposer: u64) -> WireMessage {
            let scope = ProposalScope::new(Slot(1), Lane::new_unchecked(0));
            let validators = self.epoch.validators_at(scope.slot).expect("in the epoch");
            let credential = self.generator.node(proposer).node.credential();
            let payload = Bytes::from(vec![7; 3000]);
            let first_hop = FirstHopDissemination::build(
                Scheme::D33LeanSig,
                scope,
                &payload,
                &credential,
                &validators,
            )
            .expect("fits d33");
            let message = AppMessage::<CadenceWireMsg>::SignedHeader(first_hop.signed_header_msg());
            let mut wires = WireMessage::to_wire(&message);
            wires.next().expect("one wire message")
        }

        fn observed(&self, claimed: u64) -> Option<u64> {
            let sent = self.mover(claimed).last_sent(claimed);
            sent.map(|sent| sent.msg_id)
        }

        fn next_id(&self, claimed: u64) -> u64 {
            self.observed(claimed).expect("observed") + 1
        }

        fn trace(&self, msg_id: u64) -> Option<FragmentTrace> {
            self.mover(1).trace(1, 0, NodeId::dummy(0), msg_id)
        }
    }

    fn cadence() -> WireMessage {
        WireMessage::Cadence(Bytes::from_static(b"c"))
    }

    fn chain_sync(len: usize) -> WireMessage {
        WireMessage::ChainSync(Bytes::from(vec![3; len]))
    }

    #[test]
    fn a_leansig_signed_header_is_fragmented_and_reassembled() {
        let mut net = Net::new(SEED);
        let header = net.signed_header(0);
        let datagrams = net.send(0, 1, header.clone());
        assert!(datagrams.len() > 1);
        assert!(
            datagrams
                .iter()
                .all(|datagram| fragment_of(&datagram.bytes).is_some())
        );
        assert!(datagrams.iter().all(|datagram| {
            (datagram.from, datagram.to) == (synthetic_address(0), synthetic_address(1))
        }));
        assert_eq!(net.mover(0).node_of(datagrams[0].to), Some(1));

        let inbound = net.deliver(&datagrams);
        assert_eq!(inbound.len(), 1);
        assert_eq!(inbound[0].sender, NodeId::dummy(0));
        assert_eq!(inbound[0].message, header);

        let frames = datagrams.len() as u64;
        let sent = Counters {
            frames_sent: frames,
            ..Counters::default()
        };
        let received = Counters {
            frames_received: frames,
            fragmented_reassembled: 1,
            ..Counters::default()
        };
        assert_eq!(net.mover(0).counters(0, 0), sent);
        assert_eq!(net.mover(1).counters(1, 0), received);
        net.expire(Timestamp::from_millis(5_000));
        let incomplete = net.mover(1).incomplete(1, 0, NodeId::dummy(0));
        assert_eq!(incomplete, Incomplete::default());
    }

    #[test]
    fn the_transport_rejects_non_members_and_own_id_claims_except_a_tx() {
        let mut net = Net::new(SEED);
        let mut accepted = |claimed: u64, message: WireMessage| {
            let forged = net.forge(claimed, 0, &message);
            !net.deliver(&forged).is_empty()
        };
        assert!(accepted(2, cadence()));
        assert!(!accepted(99, cadence()));
        assert!(!accepted(1, cadence()));
        assert!(!accepted(
            1,
            WireMessage::SignedHeader(Bytes::from_static(b"h"))
        ));
        assert!(accepted(1, WireMessage::Tx(Bytes::from_static(b"t"))));
        assert_eq!(net.mover(1).counters(1, 0).frames_received, 5);
    }

    #[test]
    fn msg_ids_follow_the_seed_and_the_incarnation() {
        let first_id = |net: &mut Net| {
            let datagrams = net.send(0, 1, chain_sync(3000));
            net.deliver(&datagrams);
            (net.observed(0), datagrams)
        };
        let (a, a_frames) = first_id(&mut Net::new(SEED));
        let (b, b_frames) = first_id(&mut Net::new(SEED));
        let (c, _) = first_id(&mut Net::new(SEED + 1));
        assert_eq!(a, Some(msg_id_seed(node_seed(SEED, 0, 0))));
        assert_ne!(a, Some(node_seed(SEED, 0, 0)));
        assert_eq!((a, a_frames), (b, b_frames));
        assert_ne!(a, c);

        let mut net = Net::new(SEED);
        let first = net.send(0, 1, chain_sync(3000));
        net.deliver(&first);
        net.boot(0, 1);
        assert_eq!(net.observed(0), None);
        let second = net.send(0, 1, chain_sync(1500));
        net.deliver(&second);
        let id = net.observed(0);
        assert_eq!(id, Some(msg_id_seed(node_seed(SEED, 0, 1))));
        assert_ne!(id, a);
        assert_ne!(first.len(), second.len());
        assert_eq!(net.mover(0).counters(0, 0).frames_sent, first.len() as u64);
        assert_eq!(net.mover(0).counters(0, 1).frames_sent, second.len() as u64);
    }

    #[test]
    fn a_downed_node_neither_sends_nor_receives_until_booted() {
        let mut net = Net::new(SEED);
        net.movers[1].down(1);
        assert!(net.send(1, 0, cadence()).is_empty());
        let datagrams = net.send(0, 1, cadence());
        assert!(net.deliver(&datagrams).is_empty());
        assert_eq!(net.mover(1).counters(1, 0).frames_received, 0);

        net.boot(1, 1);
        assert_eq!(net.deliver(&datagrams).len(), 1);
        assert_eq!(net.mover(1).counters(1, 1).frames_received, 1);
    }

    #[test]
    fn a_forged_conflicting_fragment_on_an_observed_id_stops_reassembly() {
        let mut net = Net::new(SEED);
        let header = net.signed_header(0);
        let honest = net.send(0, 1, header.clone());
        assert_eq!(net.deliver(&honest).len(), 1);

        let next = net.next_id(0);
        let ahead: Vec<Datagram> = (next..next + 7)
            .map(|msg_id| net.forge(0, msg_id, &chain_sync(5000)).remove(0))
            .collect();
        assert!(
            ahead
                .iter()
                .all(|datagram| datagram.origin == Origin::Forged)
        );
        assert!(net.deliver(&ahead).is_empty());

        let honest = net.send(0, 1, header);
        assert!(net.deliver(&honest).is_empty());
        assert_eq!(net.observed(0), Some(next));
        let poisoned = FragmentTrace {
            honest_fragments: honest.len() as u64,
            honest_inner_kind: Some(SIGNED_HEADER),
            honest_received: honest.len() as u64,
            forged_received: 1,
            completion: None,
        };
        assert_eq!(net.trace(next), Some(poisoned));
        assert!(poisoned.activated());
        for msg_id in next + 1..next + 7 {
            let overshot = net.trace(msg_id).expect("forged");
            assert_eq!(overshot.honest_fragments, 0);
            assert!(!overshot.activated());
        }
        assert_eq!(net.mover(1).counters(1, 0).fragmented_reassembled, 1);
    }

    #[test]
    fn the_layer_sees_the_transport_drop_a_contradicted_message() {
        let mut net = Net::new(SEED);
        let header = net.signed_header(0);
        let honest = net.send(0, 1, header.clone());
        net.deliver(&honest);
        let next = net.next_id(0);
        let forged = net.forge(0, next, &chain_sync(5000)).remove(0);
        let honest = net.send(0, 1, header);
        let run = RunLog::register(4, None).expect("in memory");
        observe::observed_on(&run, || {
            let _node = tracing::info_span!("node", id = 1_u64).entered();
            net.deliver(&[forged]);
            assert!(net.deliver(&honest).is_empty());
        });
        assert_eq!(
            run.take_observed(1),
            [Observed::ContradictingFragment { msg_id: next }]
        );
    }

    #[test]
    fn the_layer_sees_the_transport_drop_a_message_with_a_differing_fragment() {
        let mut net = Net::new(SEED);
        let header = net.signed_header(0);
        net.send(0, 2, header.clone());
        let sent = net.mover(0).last_sent(0).expect("spent");
        let shape = PartialShape {
            inner_kind: sent.inner_kind,
            count: sent.count,
            sent: 1,
        };
        let (from, to) = (synthetic_address(3), synthetic_address(1));
        let next = sent.msg_id + 1;
        let forged = net
            .mover_at(to)
            .forge_partial(from, to, NodeId::dummy(0), next, shape);
        let honest = net.send(0, 1, header);
        let run = RunLog::register(4, None).expect("in memory");
        observe::observed_on(&run, || {
            let _node = tracing::info_span!("node", id = 1_u64).entered();
            net.deliver(&forged);
            assert!(net.deliver(&honest).is_empty());
        });
        assert_eq!(
            run.take_observed(1),
            [Observed::DifferingFragment { msg_id: next }]
        );
        assert_eq!(run.fragment_drops(1), 1);
    }

    #[test]
    fn a_completion_with_a_forged_fragment_is_flagged() {
        let mut net = Net::new(SEED);
        let header = net.signed_header(0);
        let honest = net.send(0, 1, header.clone());
        net.deliver(&honest);

        let next = net.next_id(0);
        let lookalike = WireMessage::SignedHeader(Bytes::from(vec![0xab; header.payload().len()]));
        let forged = net.forge(0, next, &lookalike);
        assert_eq!(forged.len(), honest.len());
        net.forge(0, next + 1, &lookalike);

        assert!(net.deliver(&forged[..1]).is_empty());
        let honest = net.send(0, 1, header.clone());
        let inbound = net.deliver(&honest[1..]);
        assert_eq!(inbound.len(), 1);
        assert_ne!(inbound[0].message, header);
        let mixed = net.trace(next).expect("forged");
        assert_eq!(mixed.completion, Some(Completion::Forged));
        assert_eq!(mixed.honest_received + 1, mixed.honest_fragments);
        assert!(!mixed.activated());

        let honest = net.send(0, 1, header);
        assert_eq!(net.deliver(&honest).len(), 1);
        let clean = net.trace(next + 1).expect("forged");
        assert_eq!(clean.completion, Some(Completion::Honest));
        assert_eq!(clean.forged_received, 0);
    }

    #[test]
    fn a_forged_partial_is_fragments_of_its_count_and_never_a_whole_message() {
        let mut net = Net::new(SEED);
        let (from, to) = (synthetic_address(3), synthetic_address(1));
        let claimed = NodeId::dummy(0);
        for (count, sent) in [(2, 1), (MAX_FRAGMENTS as u16, MAX_FRAGMENTS as u16 - 1)] {
            let shape = PartialShape {
                inner_kind: SIGNED_HEADER,
                count,
                sent,
            };
            let forged = net.mover_at(to).forge_partial(from, to, claimed, 9, shape);
            assert_eq!(forged.len(), usize::from(sent));
            for datagram in &forged {
                let (_, fragment) = fragment_of(&datagram.bytes).expect("a fragment");
                assert_eq!(
                    (fragment.count, fragment.inner_kind),
                    (count, SIGNED_HEADER)
                );
            }
            assert!(net.deliver(&forged).is_empty());
        }
    }

    #[test]
    fn a_forged_count_mismatch_on_the_next_id_kills_the_honest_message() {
        let mut net = Net::new(SEED);
        let header = net.signed_header(0);
        net.send(0, 2, header.clone());
        let sent = net.mover(0).last_sent(0).expect("spent");
        let shape = PartialShape {
            inner_kind: sent.inner_kind,
            count: sent.count + 1,
            sent: 1,
        };
        let (from, to) = (synthetic_address(3), synthetic_address(1));
        let next = sent.msg_id + 1;
        let forged = net
            .mover_at(to)
            .forge_partial(from, to, NodeId::dummy(0), next, shape);
        assert!(net.deliver(&forged).is_empty());
        let honest = net.send(0, 1, header);
        assert!(net.deliver(&honest).is_empty());
        assert!(net.trace(next).expect("forged").activated());
    }

    #[test]
    fn traces_settle_a_reassembly_timeout_after_their_honest_fragments() {
        let mut net = Net::new(SEED);
        let header = net.signed_header(0);
        net.send(0, 2, header.clone());
        let sent = net.mover(0).last_sent(0).expect("spent");
        let shape = PartialShape {
            inner_kind: sent.inner_kind,
            count: sent.count + 1,
            sent: 1,
        };
        let (from, to) = (synthetic_address(3), synthetic_address(1));
        let next = sent.msg_id + 1;
        let forged = net
            .mover_at(to)
            .forge_partial(from, to, NodeId::dummy(0), next, shape);
        net.deliver(&forged);
        net.forge(0, next + 1, &chain_sync(3000));
        let honest = net.send(0, 1, header);
        net.deliver(&honest);
        net.expire(Timestamp::from_millis(999));
        assert!(net.trace(next).is_some());
        assert!(net.movers[1].take_settled(1).is_empty());
        net.expire(Timestamp::from_millis(1_000));
        assert_eq!(net.trace(next), None);
        assert!(net.trace(next + 1).is_some());
        let settled = net.movers[1].take_settled(1);
        assert_eq!(settled.len(), 1);
        let (incarnation, claimed, msg_id, trace) = settled[0];
        assert_eq!((incarnation, claimed, msg_id), (0, NodeId::dummy(0), next));
        assert!(trace.activated());
        net.movers[1].down(1);
        assert_eq!(net.trace(next + 1), None);
        assert!(net.movers[1].take_settled(1).is_empty());
    }

    #[test]
    fn a_victim_that_goes_down_closes_its_open_partials_as_incomplete() {
        let mut net = Net::new(SEED);
        let header = net.signed_header(0);
        let honest = net.send(0, 1, header);
        let (_, head) = honest.split_last().expect("fragments");
        assert!(net.deliver(head).is_empty());
        net.movers[1].down(1);
        let closed = Incomplete {
            messages: 1,
            fully_received: 0,
        };
        assert_eq!(net.mover(1).incomplete(1, 0, NodeId::dummy(0)), closed);
    }

    #[test]
    fn spam_partials_that_evict_an_honest_message_are_counted() {
        let mut net = Net::new(SEED);
        let header = net.signed_header(0);
        let honest = net.send(0, 1, header);
        let (last, head) = honest.split_last().expect("fragments");
        assert!(net.deliver(head).is_empty());

        let next = net.next_id(0);
        let spam: Vec<Datagram> = (next + 100..next + 108)
            .map(|msg_id| net.forge(0, msg_id, &chain_sync(3000)).remove(0))
            .collect();
        net.deliver_at(Timestamp::from_millis(10), &spam);
        let late = net.deliver_at(Timestamp::from_millis(20), std::slice::from_ref(last));
        assert!(late.is_empty());
        assert_eq!(net.trace(next - 1), None);

        let claimed = NodeId::dummy(0);
        assert_eq!(
            net.mover(1).incomplete(1, 0, claimed),
            Incomplete::default()
        );
        net.expire(Timestamp::from_millis(2_000));
        let evicted = Incomplete {
            messages: 1,
            fully_received: 1,
        };
        assert_eq!(net.mover(1).incomplete(1, 0, claimed), evicted);
        assert_eq!(
            net.mover(1).evicted(1, 0, claimed),
            BTreeSet::from([next - 1])
        );
    }

    #[test]
    fn an_honest_completion_is_honest_however_many_messages_pass_meanwhile() {
        let mut net = Net::new(SEED);
        let header = net.signed_header(0);
        let first = net.send(0, 1, header.clone());
        net.deliver(&first);

        let next = net.next_id(0);
        net.forge(0, next, &chain_sync(5000));
        let honest = net.send(0, 1, header);
        let (last, head) = honest.split_last().expect("fragments");
        assert!(net.deliver(head).is_empty());
        for _ in 0..40 {
            let other = net.send(0, 1, chain_sync(3000));
            assert_eq!(net.deliver(&other).len(), 1);
        }
        assert_eq!(net.deliver(std::slice::from_ref(last)).len(), 1);
        let trace = net.trace(next).expect("forged");
        assert_eq!(trace.completion, Some(Completion::Honest));
        assert_eq!(trace.forged_received, 0);
    }

    #[test]
    fn a_duplicate_fragment_does_not_mask_a_lost_one_nor_a_late_one_reopen() {
        let mut net = Net::new(SEED);
        let header = net.signed_header(0);
        let claimed = NodeId::dummy(0);

        let honest = net.send(0, 1, header.clone());
        let (_, head) = honest.split_last().expect("fragments");
        assert!(net.deliver(head).is_empty());
        assert!(net.deliver(&head[..1]).is_empty());

        let whole = net.send(0, 1, header);
        assert_eq!(net.deliver(&whole).len(), 1);
        assert!(net.deliver(&whole[..1]).is_empty());

        net.expire(Timestamp::from_millis(5_000));
        let lost = Incomplete {
            messages: 1,
            fully_received: 0,
        };
        assert_eq!(net.mover(1).incomplete(1, 0, claimed), lost);
        assert!(net.mover(1).evicted(1, 0, claimed).is_empty());
    }

    #[test]
    fn the_observed_id_is_the_last_one_the_sender_spent_in_its_incarnation() {
        let mut net = Net::new(SEED);
        assert_eq!(net.observed(0), None);
        net.send(0, 1, chain_sync(3000));
        let first = net.observed(0).expect("spent");
        net.send(0, 1, cadence());
        assert_eq!(net.observed(0), Some(first));
        net.send(0, 2, chain_sync(3000));
        let header = net.signed_header(0);
        let datagrams = net.send(0, 1, header);
        assert_eq!(net.observed(0), Some(first + 2));
        let sent = net.mover(0).last_sent(0).expect("spent");
        assert_eq!(usize::from(sent.count), datagrams.len());
        assert_eq!(sent.inner_kind, SIGNED_HEADER);

        net.movers[0].down(0);
        assert_eq!(net.observed(0), None);
        net.boot(0, 1);
        assert_eq!(net.observed(0), None);
        net.send(0, 1, chain_sync(3000));
        assert_eq!(net.observed(0), Some(msg_id_seed(node_seed(SEED, 0, 1))));
    }
}
