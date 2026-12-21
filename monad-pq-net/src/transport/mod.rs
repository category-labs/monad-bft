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

//! What carries the wire messages between nodes: a sans-IO core
//! ([`Transport`]) that maps inputs to datagrams and datagrams to inputs,
//! and the effectful driver around it ([`udp::UdpTransport`]).
//!
//! deviation(F-transport-unused): `TransportOutput::LinkLatency` is never
//! produced; this transport measures nothing. Peer Discovery has no
//! `AppMessage` variant and no path to the transport (F-disc-path): the peer
//! table arrives only as `TransportInput::Peers`.

mod reassembly;
pub mod udp;

use std::net::SocketAddr;

use bytes::Bytes;
use monad_mcp_common::spec::ValidatorData as _;
use monad_pq_api::{
    EpochHandle, NodeId, Timestamp, TimestampDelta,
    network::{WireInbound, WireOutbound},
    transport::{PeerTable, TransportInput, TransportOutput},
};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

#[cfg(feature = "harness_seams")]
pub use self::reassembly::{
    DEFAULT_TIMEOUT as REASSEMBLY_TIMEOUT, MAX_BYTES_PER_SENDER, MAX_IN_FLIGHT,
};
use self::reassembly::{DEFAULT_TIMEOUT, Reassembly};
use crate::{
    network::node_ids,
    wire::{Frame, MAX_FRAME_LEN, WireMessage, decode_any_frame, frames_of},
};

// the end of a channel pair: receives I, sends O
pub struct Link<I, O> {
    rx: UnboundedReceiver<I>,
    tx: UnboundedSender<O>,
}

impl<I, O> Link<I, O> {
    // the two ends of a link: what one sends the other receives
    pub fn pair() -> (Self, Link<O, I>) {
        let (to_other, from_this) = unbounded_channel();
        let (to_this, from_other) = unbounded_channel();
        let this = Self {
            rx: from_other,
            tx: to_other,
        };
        let other = Link {
            rx: from_this,
            tx: to_this,
        };
        (this, other)
    }

    // false if the other end is gone
    pub fn send(&self, message: O) -> bool {
        self.tx.send(message).is_ok()
    }

    // None once the other end is gone
    pub async fn recv(&mut self) -> Option<I> {
        self.rx.recv().await
    }
}

// the node's end of the link to its transport
pub type TransportHandle = Link<TransportOutput<WireMessage>, TransportInput<WireMessage>>;

// the transport's end of the link to the node
pub type NodeLink = Link<TransportInput<WireMessage>, TransportOutput<WireMessage>>;

// The transport without its socket. A frame leaves for the address of each
// recipient in the peer table; a datagram is accepted if its claimed sender
// is a peer or a validator.
pub struct Transport {
    self_id: NodeId,
    peers: PeerTable,
    // the validators of the epoch: the whitelist beside the peer table
    epoch_handle: EpochHandle,
    // the id of the next fragmented message
    next_msg_id: u64,
    reassembly: Reassembly,
}

impl Transport {
    pub fn new(self_id: NodeId, peers: PeerTable, epoch_handle: EpochHandle) -> Self {
        Self {
            self_id,
            peers,
            epoch_handle,
            next_msg_id: 0,
            reassembly: Reassembly::new(DEFAULT_TIMEOUT),
        }
    }

    // The first message id: a restarted node should not reuse the ids of
    // the messages its peers still hold partial.
    pub fn with_msg_id_seed(mut self, seed: u64) -> Self {
        self.next_msg_id = seed;
        self
    }

    #[cfg(feature = "harness_seams")]
    pub fn with_eviction_log(mut self) -> Self {
        self.reassembly.log_evictions();
        self
    }

    #[cfg(feature = "harness_seams")]
    pub fn take_evicted(&mut self) -> Vec<(NodeId, u64)> {
        self.reassembly.take_evicted()
    }

    // How long a partial message is held; a small multiple of the repeat
    // interval of the network above, whose repeats replace a lost message.
    pub fn with_reassembly_timeout(mut self, timeout: TimestampDelta) -> Self {
        self.reassembly = Reassembly::new(timeout);
        self
    }

    // The datagrams to send for an input, in order.
    pub fn handle(&mut self, input: TransportInput<WireMessage>) -> Vec<(SocketAddr, Bytes)> {
        match input {
            TransportInput::ToWire(outbound) => self.frames(outbound),
            TransportInput::Epoch(epoch_handle) => {
                self.epoch_handle = epoch_handle;
                Vec::new()
            }
            TransportInput::Peers(peers) => {
                self.peers = peers;
                Vec::new()
            }
        }
    }

    // the priority is not read: this transport has one queue
    fn frames(&mut self, outbound: WireOutbound<WireMessage>) -> Vec<(SocketAddr, Bytes)> {
        let msg_id = self.next_msg_id;
        let Some(frames) = frames_of(self.self_id, msg_id, &outbound.message) else {
            let (kind, len) = (outbound.message.kind(), outbound.message.payload().len());
            tracing::warn!(kind, len, "message exceeds the maximum, dropped");
            return Vec::new();
        };
        if frames.len() > 1 {
            self.next_msg_id = msg_id.wrapping_add(1);
        }
        let Some(nodes) = node_ids(&outbound.to, &self.epoch_handle) else {
            tracing::debug!("recipients of an unknown slot, dropped");
            return Vec::new();
        };
        let mut sends = Vec::new();
        for to in nodes {
            if to == self.self_id {
                continue;
            }
            let Some(address) = self.peers.get(&to) else {
                tracing::debug!(?to, "unknown recipient");
                continue;
            };
            sends.extend(frames.iter().map(|frame| (*address, frame.clone())));
        }
        sends
    }

    // None, logged, for a datagram that is malformed, too long or from an
    // unknown sender. deviation(F-sender-auth): the sender is the id the
    // frame claims, checked for membership only (as mcp, so that the rpc can
    // sign with its validator's id); authenticating the sender is the job of
    // a PQ channel in the transport, which this one lacks. A fragment is held
    // until its message is whole.
    pub fn receive(
        &mut self,
        now: Timestamp,
        datagram: &[u8],
        from: SocketAddr,
    ) -> Option<WireInbound<WireMessage>> {
        self.reassembly.evict(now);
        if datagram.len() > MAX_FRAME_LEN {
            tracing::debug!(%from, len = datagram.len(), "oversized datagram");
            return None;
        }
        let Some((sender, frame)) = decode_any_frame(datagram) else {
            tracing::debug!(%from, "malformed frame");
            return None;
        };
        // The network loops back by itself, so a frame as from this node is
        // forged, except a Tx: the rpc stamps its frames with the id of its
        // colocated validator, and may send to that validator (F-rpc-self-sender).
        let from_self_tx = matches!(frame, Frame::Message(WireMessage::Tx(_)));
        if sender == self.self_id && !from_self_tx {
            tracing::debug!(?sender, %from, "frame as from this node");
            return None;
        }
        if !self.is_member(&sender) {
            tracing::debug!(?sender, %from, "unknown sender");
            return None;
        }
        let message = match frame {
            Frame::Message(message) => message,
            Frame::Fragment(fragment) => self.reassembly.insert(now, sender, fragment)?,
        };
        Some(WireInbound { sender, message })
    }

    // deviation(F-membership): the handle has no membership query without a
    // slot and the transport has no current slot; the epoch's first slot
    // stands for the current validator set, as the epoch is static.
    fn is_member(&self, node: &NodeId) -> bool {
        if self.peers.contains_key(node) {
            return true;
        }
        let first = self.epoch_handle.slots().start;
        let validators = self.epoch_handle.validators_at(first);
        validators.is_ok_and(|validators| validators.index_of(node).is_some())
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use monad_pq_api::{
        Outbound, Recipients, Slot, ValidatorSet, WirePriority, da::Scheme, network::AppMessage,
    };

    use super::*;
    use crate::{
        test_util::{Dummy, epoch, node, signed_header},
        wire::{FRAGMENT, SIGNED_HEADER, Wire, encode_frame},
    };

    fn address(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    fn outbound(to: Recipients) -> TransportInput<WireMessage> {
        let message = WireMessage::Cadence(Bytes::from_static(b"m"));
        TransportInput::ToWire(Outbound {
            to,
            message,
            qos: WirePriority::Regular,
        })
    }

    #[test]
    fn recipients_resolve_through_the_peer_table() {
        let peers = PeerTable::from([(node(1), address(1)), (node(2), address(2))]);
        let mut transport = Transport::new(node(0), peers, epoch(3));
        let frame = encode_frame(node(0), &WireMessage::Cadence(Bytes::from_static(b"m")));

        let validators = Recipients::Validators(Slot(1), ValidatorSet::full(3));
        // node 0 has no address of its own in the table
        let sent = transport.handle(outbound(validators));
        assert_eq!(
            sent,
            vec![(address(1), frame.clone()), (address(2), frame.clone())]
        );

        let sent = transport.handle(outbound(Recipients::Nodes(vec![node(2), node(7)])));
        assert_eq!(sent, vec![(address(2), frame.clone())]);

        // Peers replaces the table, and Epoch the validators
        transport.handle(TransportInput::Peers(PeerTable::from([(
            node(2),
            address(9),
        )])));
        let sent = transport.handle(outbound(Recipients::Node(node(2))));
        assert_eq!(sent, vec![(address(9), frame)]);
        let slot_out = Recipients::Validators(Slot::MAX_CAP, ValidatorSet::full(3));
        assert!(transport.handle(outbound(slot_out)).is_empty());
    }

    #[test]
    fn a_sender_is_a_peer_or_a_validator() {
        let peers = PeerTable::from([(node(50), address(1))]);
        let mut transport = Transport::new(node(0), peers, epoch(3));
        let from = address(5);
        let datagram =
            |sender: u64| encode_frame(node(sender), &WireMessage::Tx(Bytes::from_static(b"t")));
        let receive = |transport: &mut Transport, datagram: &[u8]| {
            transport.receive(Timestamp::from_millis(0), datagram, from)
        };
        // this node's own id is never an address to send to
        let to_self = Recipients::Nodes(vec![node(0)]);
        let peers = PeerTable::from([(node(0), address(3))]);
        transport.handle(TransportInput::Peers(peers));
        assert!(transport.handle(outbound(to_self)).is_empty());
        transport.handle(TransportInput::Peers(PeerTable::from([(
            node(50),
            address(1),
        )])));

        // a validator, a peer outside the validators, a stranger
        assert!(receive(&mut transport, &datagram(2)).is_some());
        assert!(receive(&mut transport, &datagram(50)).is_some());
        assert!(receive(&mut transport, &datagram(9)).is_none());

        // a new epoch changes the validators
        transport.handle(TransportInput::Epoch(epoch(10)));
        assert!(receive(&mut transport, &datagram(9)).is_some());
    }

    // the rpc stamps its Tx frames with its colocated validator's id
    #[test]
    fn this_nodes_id_is_accepted_for_a_tx_only() {
        let mut transport = Transport::new(node(0), PeerTable::new(), epoch(3));
        let from = address(5);
        let now = Timestamp::from_millis(0);
        let payload = Bytes::from_static(b"p");
        let tx = encode_frame(node(0), &WireMessage::Tx(payload.clone()));
        let inbound = transport
            .receive(now, &tx, from)
            .expect("a tx as from self");
        assert_eq!(inbound.sender, node(0));
        assert_eq!(inbound.message, WireMessage::Tx(payload.clone()));

        let others = [
            WireMessage::Cadence(payload.clone()),
            WireMessage::SignedHeader(payload.clone()),
            WireMessage::Chunk(payload.clone()),
            WireMessage::Pull(payload.clone()),
            WireMessage::ChainSync(payload.clone()),
            WireMessage::StateSync(payload),
        ];
        for message in others {
            let frame = encode_frame(node(0), &message);
            assert!(
                transport.receive(now, &frame, from).is_none(),
                "{message:?}"
            );
        }
        // a fragment as from self, even of a Tx
        let big = WireMessage::Tx(Bytes::from(vec![1; 3000]));
        for frame in frames_of(node(0), 1, &big).expect("fragments") {
            assert!(transport.receive(now, &frame, from).is_none());
        }
    }

    fn big(len: usize) -> WireMessage {
        let bytes: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        WireMessage::ChainSync(Bytes::from(bytes))
    }

    // the datagrams a transport sends to node 1 for a message
    fn datagrams(sender: &mut Transport, message: WireMessage) -> Vec<Bytes> {
        let to = Recipients::Node(node(1));
        let outbound = Outbound {
            to,
            message,
            qos: WirePriority::Regular,
        };
        let sent = sender.handle(TransportInput::ToWire(outbound));
        sent.into_iter().map(|(_, frame)| frame).collect()
    }

    fn pair() -> (Transport, Transport) {
        let peers = PeerTable::from([(node(0), address(1)), (node(1), address(2))]);
        let sender = Transport::new(node(0), peers.clone(), epoch(3));
        (sender, Transport::new(node(1), peers, epoch(3)))
    }

    #[test]
    fn a_big_message_is_fragmented_and_reassembled() {
        let (mut sender, mut receiver) = pair();
        let message = big(5000);
        let frames = datagrams(&mut sender, message.clone());
        assert_eq!(frames.len(), 4);
        assert!(frames.iter().all(|frame| frame.len() <= MAX_FRAME_LEN));
        assert_eq!(frames[0].len(), MAX_FRAME_LEN);

        let now = Timestamp::from_millis(0);
        let mut done = None;
        for frame in &frames {
            assert!(done.is_none());
            done = receiver.receive(now, frame, address(1));
        }
        let inbound = done.expect("whole");
        assert_eq!((inbound.sender, inbound.message), (node(0), message));

        // a message that fits is one frame of the mcp layout
        let small = WireMessage::ChainSync(Bytes::from_static(b"s"));
        let frames = datagrams(&mut sender, small.clone());
        assert_eq!(frames, vec![encode_frame(node(0), &small)]);
        // a message past the maximum is dropped
        assert!(datagrams(&mut sender, big(crate::wire::MAX_MESSAGE_LEN + 1)).is_empty());
    }

    #[test]
    fn a_leansig_signed_header_is_fragmented_and_reassembled() {
        let (mut sender, mut receiver) = pair();
        let message: AppMessage<Dummy> =
            AppMessage::SignedHeader(signed_header(Scheme::D33LeanSig));
        let wires: Vec<WireMessage> = WireMessage::to_wire(&message).collect();
        assert_eq!(wires.len(), 1);
        assert_eq!(wires[0].kind(), SIGNED_HEADER);
        let frames = datagrams(&mut sender, wires[0].clone());
        assert!(frames.len() > 1);
        assert!(frames.iter().all(|frame| frame.len() <= MAX_FRAME_LEN));
        assert!(frames.iter().all(|frame| frame[8] == FRAGMENT));

        let now = Timestamp::from_millis(0);
        let mut done = None;
        for frame in &frames {
            assert!(done.is_none());
            done = receiver.receive(now, frame, address(1));
        }
        let inbound = done.expect("whole");
        assert_eq!(inbound.sender, node(0));
        let received = <WireMessage as Wire<AppMessage<Dummy>>>::from_wire(inbound.message);
        assert_eq!(received.expect("decodes"), message);
    }

    #[test]
    fn a_lost_fragment_drops_the_message_and_keeps_nothing() {
        let (mut sender, mut receiver) = pair();
        let mut frames = datagrams(&mut sender, big(5000));
        frames.remove(1);
        let now = Timestamp::from_millis(0);
        for frame in &frames {
            assert!(receiver.receive(now, frame, address(1)).is_none());
        }
        assert_eq!(receiver.reassembly.len(), 1);

        // any later datagram evicts it after the timeout
        let later = Timestamp::from_millis(5_000);
        let ping = encode_frame(node(0), &WireMessage::Cadence(Bytes::from_static(b"x")));
        assert!(receiver.receive(later, &ping, address(1)).is_some());
        assert_eq!(receiver.reassembly.len(), 0);
    }

    #[test]
    fn consecutive_big_messages_have_distinct_ids() {
        let (mut sender, mut receiver) = pair();
        let first = datagrams(&mut sender, big(3000));
        let second = datagrams(&mut sender, big(4000));
        let now = Timestamp::from_millis(0);
        // interleaved
        let mut done = Vec::new();
        for (a, b) in first.iter().zip(&second) {
            done.extend(receiver.receive(now, a, address(1)));
            done.extend(receiver.receive(now, b, address(1)));
        }
        done.extend(
            second[first.len()..]
                .iter()
                .filter_map(|f| receiver.receive(now, f, address(1))),
        );
        let messages: Vec<_> = done.into_iter().map(|inbound| inbound.message).collect();
        assert_eq!(messages, vec![big(3000), big(4000)]);
    }
}
