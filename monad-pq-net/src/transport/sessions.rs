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

//! The sessions of this node with its peers. A session says who a datagram
//! is from, and that no one else wrote or read it. The protocol below is
//! wireauth, and no caller of this module sees it: another protocol with
//! another key type can replace it.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    net::SocketAddr,
    time::{Duration, Instant, SystemTime},
};

use bytes::{Bytes, BytesMut};
use monad_mcp_common::stub::TransportKeyPair;
use monad_pq_api::{Inbound, NodeId, Outbound, WirePriority};
use monad_wireauth::{
    API, Context, DEFAULT_METRICS, DEFAULT_RETRY_ATTEMPTS,
    messages::{DataPacketHeader, Packet},
};
use secp256k1::rand::{SeedableRng as _, rngs::StdRng};
use zerocopy::IntoBytes as _;

use super::dataplane::{DataplaneInput, DataplaneOutput};
use crate::wire::WireAppTag;

// one UDP payload on an MTU of 1500, less the IPv4 and UDP headers
pub const UDP_SEG_LEN: usize = 1500 - 20 - 8;
const HEADER_LEN: usize = DataPacketHeader::SIZE;
// what one datagram carries of a message
pub const MAX_DATAGRAM_PAYLOAD_LEN: usize = UDP_SEG_LEN - HEADER_LEN;

// one UDP payload, of at most UDP_SEG_LEN
pub type Datagram = Bytes;

// what a session authenticates: a payload and the case of its message
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Tagged {
    pub tag: WireAppTag,
    pub payload: Bytes,
}

// may become a PQ key
type TransportPubKey = monad_secp::PubKey;

struct Peer {
    key: TransportPubKey,
    address: SocketAddr,
}

pub struct AuthenticatedSessions {
    // a message that waits for its handshake keeps its priority
    api: API<SessionContext, monad_secp::KeyPair, WirePriority>,
    // the nodes that `connect` named: no other key has a node id
    peers: BTreeMap<NodeId, Peer>,
    nodes: HashMap<TransportPubKey, NodeId>,
    outbox: VecDeque<DataplaneInput>,
}

impl AuthenticatedSessions {
    pub fn new(key: &TransportKeyPair, config: monad_wireauth::Config) -> Self {
        let key_pair = secp_key_pair(key.node_id());
        let context = SessionContext::start();
        let api = API::new_with_metadata(DEFAULT_METRICS, config, key_pair, context);
        Self {
            api,
            peers: BTreeMap::new(),
            nodes: HashMap::new(),
            outbox: VecDeque::new(),
        }
    }

    // this node lives at this address: keep a session with it
    pub fn connect(&mut self, to: NodeId, address: SocketAddr) {
        if let Some(peer) = self.peers.get(&to) {
            if peer.address == address {
                return;
            }
            self.disconnect(to);
        }
        let key = secp_key_pair(to).pubkey();
        self.peers.insert(to, Peer { key, address });
        self.nodes.insert(key, to);
        self.start_handshake(to);
        self.queue_packets();
    }

    pub fn disconnect(&mut self, node: NodeId) {
        let Some(peer) = self.peers.remove(&node) else {
            return;
        };
        self.nodes.remove(&peer.key);
        self.api.disconnect(&peer.key);
    }

    // Queues the datagram of a message, or holds the message while the
    // handshake runs. A message to a node that `connect` did not name is
    // dropped.
    pub fn send(&mut self, outbound: Outbound<Tagged, NodeId, WirePriority>) {
        let Outbound {
            to,
            message,
            qos: priority,
        } = outbound;
        let Some(peer) = self.peers.get(&to) else {
            tracing::debug!(?to, "unknown recipient");
            return;
        };
        let key = peer.key;
        if self.api.is_connected_public_key(&key) {
            self.encrypt(key, message, priority);
            return;
        }
        // a peer that was down has no handshake in flight: start one
        let handshake_runs = self.api.has_initiator_session_by_public_key(&key);
        if !handshake_runs && !self.start_handshake(to) {
            return;
        }
        let Tagged { tag, payload } = message;
        let held = self
            .api
            .buffer_message_with_metadata(&key, tag, payload, priority);
        if let Err(error) = held {
            tracing::debug!(?to, %error, "message dropped while the handshake runs");
        }
        self.queue_packets();
    }

    // None for a control packet, a failed check, a key that `connect` did not
    // name, or a tag that this node does not know.
    pub fn recv(&mut self, inbound: DataplaneOutput) -> Option<Inbound<Tagged, NodeId>> {
        let Inbound {
            sender: from,
            message: datagram,
        } = inbound;
        // in place when the buffer has one owner, as from the dataplane
        let mut packet = datagram
            .try_into_mut()
            .unwrap_or_else(|shared| BytesMut::from(&shared[..]));
        let opened = self.open(&mut packet, from);
        self.queue_packets();
        let (key, protocol, len) = opened?;
        let Some(sender) = self.nodes.get(&key).copied() else {
            tracing::debug!(%from, "datagram of a session with a stranger");
            return None;
        };
        let Ok(tag) = WireAppTag::try_from(protocol) else {
            tracing::debug!(?sender, protocol, "unknown tag");
            return None;
        };
        let payload = packet.freeze().slice(HEADER_LEN..HEADER_LEN + len);
        let message = Tagged { tag, payload };
        Some(Inbound { sender, message })
    }

    // data and control datagrams, for the dataplane
    pub fn poll_datagram(&mut self) -> Option<DataplaneInput> {
        self.outbox.pop_front()
    }

    pub fn next_due(&self) -> Option<Instant> {
        self.api.next_deadline()
    }

    pub fn handle_due(&mut self) {
        self.api.tick();
        self.queue_packets();
    }

    // false, logged, if the protocol refuses a new handshake now
    fn start_handshake(&mut self, to: NodeId) -> bool {
        let Some(peer) = self.peers.get(&to) else {
            return false;
        };
        let started = self
            .api
            .connect(peer.key, peer.address, DEFAULT_RETRY_ATTEMPTS);
        if let Err(error) = &started {
            tracing::debug!(?to, %error, "no handshake");
        }
        started.is_ok()
    }

    fn encrypt(&mut self, key: TransportPubKey, message: Tagged, priority: WirePriority) {
        let Tagged { tag, payload } = message;
        let mut packet = BytesMut::with_capacity(HEADER_LEN + payload.len());
        packet.resize(HEADER_LEN, 0);
        packet.extend_from_slice(&payload);
        let body = &mut packet[HEADER_LEN..];
        let Ok(header) = self
            .api
            .encrypt_by_public_key_with_protocol(&key, tag, body)
        else {
            return;
        };
        packet[..HEADER_LEN].copy_from_slice(header.as_bytes());
        let Some(to) = self.api.get_socket_by_public_key(&key) else {
            return;
        };
        self.outbox.push_back(Outbound {
            to,
            message: packet.freeze(),
            qos: priority,
        });
    }

    // Decrypts a data packet in place: the key of its session, its protocol
    // byte and the length of its plaintext, which follows the header. None
    // for a control packet, which the protocol handles here.
    fn open(
        &mut self,
        packet: &mut [u8],
        from: SocketAddr,
    ) -> Option<(TransportPubKey, u8, usize)> {
        let packet = match Packet::try_from(packet) {
            Ok(packet) => packet,
            Err(error) => {
                tracing::trace!(%from, ?error, "not a packet");
                return None;
            }
        };
        match packet {
            Packet::Control(control) => {
                if let Err(error) = self.api.dispatch_control(control, from) {
                    tracing::debug!(%from, %error, "control packet refused");
                }
                None
            }
            Packet::Data(data) => match self.api.decrypt(data, from) {
                Ok((plaintext, key)) => {
                    Some((key, plaintext.protocol(), plaintext.as_slice().len()))
                }
                Err(error) => {
                    tracing::debug!(%from, %error, "data packet refused");
                    None
                }
            },
        }
    }

    // a control packet has no priority of its own: it goes first
    fn queue_packets(&mut self) {
        while let Some((to, message, priority)) = self.api.next_packet_with_metadata() {
            let qos = priority.unwrap_or(WirePriority::High);
            self.outbox.push_back(Outbound { to, message, qos });
        }
    }
}

// time and randomness for the protocol. The time is real: a session expires
// by the wall clock of both ends.
struct SessionContext {
    rng: StdRng,
    start: Instant,
}

impl SessionContext {
    fn start() -> Self {
        Self {
            rng: StdRng::from_os_rng(),
            start: Instant::now(),
        }
    }
}

impl Context for SessionContext {
    type Rng = StdRng;

    fn system_time(&self) -> SystemTime {
        SystemTime::now()
    }

    fn duration_since_start(&self) -> Duration {
        self.start.elapsed()
    }

    fn rng(&mut self) -> &mut StdRng {
        &mut self.rng
    }

    fn convert_duration_since_start_to_deadline(&self, duration: Duration) -> Instant {
        self.start + duration
    }
}

// The key of the handshake of a stub node, from its id alone: every node can
// compute the secret of every other one. A real node id is the public key.
fn secp_key_pair(node_id: NodeId) -> monad_secp::KeyPair {
    let mut ikm = b"monad-pq-transport-stub-key".to_vec();
    ikm.extend_from_slice(&u64::from(node_id).to_le_bytes());
    monad_secp::KeyPair::from_ikm(&ikm).expect("a hash to a scalar is a key")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::node;

    fn address(id: u64) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], 9000 + id as u16))
    }

    fn sessions(id: u64) -> AuthenticatedSessions {
        let key = TransportKeyPair::dummy(node(id));
        AuthenticatedSessions::new(&key, monad_wireauth::Config::default())
    }

    // the sessions of nodes 0 and 1, each with the other as its peer
    fn pair() -> (AuthenticatedSessions, AuthenticatedSessions) {
        let (mut a, mut b) = (sessions(0), sessions(1));
        a.connect(node(1), address(1));
        b.connect(node(0), address(0));
        (a, b)
    }

    fn tagged(tag: WireAppTag, payload: &[u8]) -> Tagged {
        let payload = Bytes::copy_from_slice(payload);
        Tagged { tag, payload }
    }

    fn to(id: u64, message: Tagged, qos: WirePriority) -> Outbound<Tagged, NodeId, WirePriority> {
        let to = node(id);
        Outbound { to, message, qos }
    }

    fn datagrams(sessions: &mut AuthenticatedSessions) -> Vec<DataplaneInput> {
        std::iter::from_fn(|| sessions.poll_datagram()).collect()
    }

    // gives the datagrams of `from`, which lives at node `id`, to `to`
    fn deliver(
        from: &mut AuthenticatedSessions,
        id: u64,
        to: &mut AuthenticatedSessions,
    ) -> Vec<Inbound<Tagged, NodeId>> {
        let mut received = Vec::new();
        for datagram in datagrams(from) {
            let inbound = Inbound {
                sender: address(id),
                message: datagram.message,
            };
            received.extend(to.recv(inbound));
        }
        received
    }

    // moves datagrams between nodes 0 and 1 until both are quiet
    fn exchange(
        a: &mut AuthenticatedSessions,
        b: &mut AuthenticatedSessions,
    ) -> (Vec<Inbound<Tagged, NodeId>>, Vec<Inbound<Tagged, NodeId>>) {
        let (mut at_a, mut at_b) = (Vec::new(), Vec::new());
        loop {
            let to_b = deliver(a, 0, b);
            let to_a = deliver(b, 1, a);
            let quiet = to_a.is_empty() && to_b.is_empty();
            at_b.extend(to_b);
            at_a.extend(to_a);
            if quiet && a.outbox.is_empty() && b.outbox.is_empty() {
                return (at_a, at_b);
            }
        }
    }

    #[test]
    fn a_full_chunk_arrives_with_the_node_id_of_its_sender_and_its_tag() {
        let (mut a, mut b) = pair();
        exchange(&mut a, &mut b);

        let chunk = tagged(WireAppTag::Chunk, &[7; MAX_DATAGRAM_PAYLOAD_LEN]);
        a.send(to(1, chunk.clone(), WirePriority::Regular));
        let sent = datagrams(&mut a);
        let [datagram] = &sent[..] else {
            panic!("one datagram for one chunk");
        };
        assert_eq!(datagram.to, address(1));
        assert_eq!(datagram.message.len(), UDP_SEG_LEN);
        assert_eq!(datagram.qos, WirePriority::Regular);
        // the payload is not readable on the wire
        assert!(!datagram.message.windows(16).any(|window| window == [7; 16]));

        let inbound = Inbound {
            sender: address(0),
            message: datagram.message.clone(),
        };
        let received = b.recv(inbound).expect("the chunk");
        assert_eq!(received.sender, node(0));
        assert_eq!(received.message, chunk);
    }

    #[test]
    fn a_message_sent_before_the_handshake_ends_arrives_after_it() {
        let (mut a, mut b) = (sessions(0), sessions(1));
        b.connect(node(0), address(0));
        datagrams(&mut b);
        a.connect(node(1), address(1));
        let vote = tagged(WireAppTag::Cadence, b"vote");
        a.send(to(1, vote.clone(), WirePriority::Regular));

        let (at_a, at_b) = exchange(&mut a, &mut b);
        assert!(at_a.is_empty());
        let [received] = &at_b[..] else {
            panic!("the held message");
        };
        assert_eq!((received.sender, &received.message), (node(0), &vote));
    }

    #[test]
    fn a_held_message_keeps_its_priority_and_a_control_packet_goes_first() {
        let (mut a, mut b) = (sessions(0), sessions(1));
        b.connect(node(0), address(0));
        datagrams(&mut b);
        a.connect(node(1), address(1));
        // the handshake initiation
        let control = datagrams(&mut a);
        assert!(
            control
                .iter()
                .all(|datagram| datagram.qos == WirePriority::High)
        );
        a.send(to(
            1,
            tagged(WireAppTag::Cadence, b"vote"),
            WirePriority::Regular,
        ));
        for datagram in control {
            let inbound = Inbound {
                sender: address(0),
                message: datagram.message,
            };
            assert!(b.recv(inbound).is_none());
        }
        // the response ends the handshake at node 0, which releases the message
        deliver(&mut b, 1, &mut a);
        let released = datagrams(&mut a);
        let last = released.last().expect("the held message");
        assert_eq!(last.qos, WirePriority::Regular);
    }

    #[test]
    fn both_sides_connect_at_the_same_time_and_both_directions_work() {
        let (mut a, mut b) = pair();
        a.send(to(
            1,
            tagged(WireAppTag::ChainSync, b"from 0"),
            WirePriority::High,
        ));
        b.send(to(
            0,
            tagged(WireAppTag::StateSync, b"from 1"),
            WirePriority::High,
        ));
        let (at_a, at_b) = exchange(&mut a, &mut b);
        let messages = |received: &[Inbound<Tagged, NodeId>]| -> Vec<(NodeId, Tagged)> {
            let pairs = received.iter();
            pairs
                .map(|inbound| (inbound.sender, inbound.message.clone()))
                .collect()
        };
        assert_eq!(
            messages(&at_a),
            vec![(node(1), tagged(WireAppTag::StateSync, b"from 1"))]
        );
        assert_eq!(
            messages(&at_b),
            vec![(node(0), tagged(WireAppTag::ChainSync, b"from 0"))]
        );

        // and again on the sessions that exist now
        a.send(to(
            1,
            tagged(WireAppTag::Cadence, b"again"),
            WirePriority::Regular,
        ));
        let (_, at_b) = exchange(&mut a, &mut b);
        assert_eq!(
            messages(&at_b),
            vec![(node(0), tagged(WireAppTag::Cadence, b"again"))]
        );
    }

    #[test]
    fn a_session_with_a_node_that_connect_did_not_name_gives_no_message() {
        // node 1 names no peer, node 0 names node 1
        let (mut a, mut b) = (sessions(0), sessions(1));
        a.connect(node(1), address(1));
        a.send(to(
            1,
            tagged(WireAppTag::Cadence, b"stranger"),
            WirePriority::Regular,
        ));
        let (at_a, at_b) = exchange(&mut a, &mut b);
        // the handshake ends, so the datagram is a valid one of a session
        assert!(
            a.api
                .is_connected_public_key(&secp_key_pair(node(1)).pubkey())
        );
        assert!(at_a.is_empty() && at_b.is_empty());

        // a send to a node that is no peer leaves nothing
        b.send(to(
            0,
            tagged(WireAppTag::Cadence, b"back"),
            WirePriority::Regular,
        ));
        assert!(datagrams(&mut b).is_empty());
    }

    #[test]
    fn a_changed_byte_or_an_unknown_tag_gives_no_message() {
        let (mut a, mut b) = pair();
        exchange(&mut a, &mut b);
        let vote = tagged(WireAppTag::Cadence, b"vote");

        for index in [1, HEADER_LEN - 1, HEADER_LEN] {
            a.send(to(1, vote.clone(), WirePriority::Regular));
            let mut datagram = datagrams(&mut a).remove(0).message.to_vec();
            datagram[index] ^= 1;
            let inbound = Inbound {
                sender: address(0),
                message: Bytes::from(datagram),
            };
            assert!(b.recv(inbound).is_none(), "byte {index}");
        }

        // a tag that this node does not know, written by a peer in good standing
        let key = secp_key_pair(node(1)).pubkey();
        let mut body = b"vote".to_vec();
        let header = a
            .api
            .encrypt_by_public_key_with_protocol(&key, 99u8, &mut body)
            .expect("a session");
        let mut datagram = header.as_bytes().to_vec();
        datagram.extend_from_slice(&body);
        let inbound = Inbound {
            sender: address(0),
            message: Bytes::from(datagram),
        };
        assert!(b.recv(inbound).is_none());

        // the session still works
        a.send(to(1, vote, WirePriority::Regular));
        let (_, at_b) = exchange(&mut a, &mut b);
        assert_eq!(at_b.len(), 1);
    }

    #[test]
    fn a_disconnected_node_gets_nothing_and_gives_nothing() {
        let (mut a, mut b) = pair();
        exchange(&mut a, &mut b);
        b.send(to(
            0,
            tagged(WireAppTag::Cadence, b"late"),
            WirePriority::Regular,
        ));
        let late = datagrams(&mut b);

        a.disconnect(node(1));
        a.send(to(
            1,
            tagged(WireAppTag::Cadence, b"vote"),
            WirePriority::Regular,
        ));
        assert!(datagrams(&mut a).is_empty());
        for datagram in late {
            let inbound = Inbound {
                sender: address(1),
                message: datagram.message,
            };
            assert!(a.recv(inbound).is_none());
        }
    }

    #[test]
    fn each_node_id_has_its_own_key() {
        let keys: Vec<_> = (0..4).map(|id| secp_key_pair(node(id)).pubkey()).collect();
        for (i, key) in keys.iter().enumerate() {
            assert_eq!(*key, secp_key_pair(node(i as u64)).pubkey());
            assert!(keys[..i].iter().all(|other| other != key));
        }
    }
}
