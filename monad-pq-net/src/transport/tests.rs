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

use std::{collections::BTreeMap, net::SocketAddr, time::Duration};

use bytes::Bytes;
use monad_leanudp::metrics::{
    COUNTER_LEANUDP_DECODE_FRAGMENTS_DEDICATED, COUNTER_LEANUDP_DECODE_FRAGMENTS_PRIORITY,
    COUNTER_LEANUDP_DECODE_FRAGMENTS_REGULAR,
};
use monad_pq_api::{WirePriority, da::Scheme, network::AppMessage, transport::NameRecord};
use tokio::time::timeout;

use super::{
    dataplane::{Dataplane, DataplaneInput},
    *,
};
use crate::{
    test_util::{Dummy, epoch, node, signed_header},
    wire::{MAX_MESSAGE_LEN, Wire},
};

fn address(id: u64) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 9000 + id as u16))
}

fn table(ids: &[u64]) -> PeerTable {
    let record = |id: &u64| {
        let address = address(*id);
        (node(*id), NameRecord { address })
    };
    ids.iter().map(record).collect()
}

// the transport of node `id` with the peers `peers`, and no socket
fn transport(id: u64, peers: &[u64]) -> Transport {
    let (dataplane, _socket) = Link::pair();
    let key = TransportKeyPair::dummy(node(id));
    let mut transport = Transport::new(&key, &NetworkConfig::new(0), dataplane);
    transport.handle(TransportInput::Peers(table(peers)));
    transport
}

// nodes 0..n, each with all of them as its peers
struct Swarm {
    nodes: Vec<Transport>,
    received: BTreeMap<u64, Vec<WireInbound<WireMessage>>>,
}

impl Swarm {
    fn new(n: u64) -> Self {
        let ids: Vec<u64> = (0..n).collect();
        let nodes = ids.iter().map(|id| transport(*id, &ids)).collect();
        let mut swarm = Self {
            nodes,
            received: BTreeMap::new(),
        };
        // the handshakes
        swarm.run();
        swarm
    }

    fn send(&mut self, from: u64, to: &[u64], message: WireMessage) {
        let to = to.iter().copied().map(node).collect();
        let qos = WirePriority::Regular;
        let outbound = Outbound { to, message, qos };
        self.nodes[from as usize].handle(TransportInput::ToWire(outbound));
    }

    // the datagrams that node `from` has to send
    fn datagrams(&mut self, from: u64) -> Vec<DataplaneInput> {
        let sessions = &mut self.nodes[from as usize].sessions;
        std::iter::from_fn(|| sessions.poll_datagram()).collect()
    }

    fn deliver(&mut self, from: u64, datagram: DataplaneInput) {
        let to = (datagram.to.port() - 9000) as u64;
        let inbound = Inbound {
            sender: address(from),
            message: datagram.message,
        };
        let message = self.nodes[to as usize].receive(inbound);
        self.received.entry(to).or_default().extend(message);
    }

    // moves datagrams until no node has one
    fn run(&mut self) {
        loop {
            let mut moved = false;
            for from in 0..self.nodes.len() as u64 {
                for datagram in self.datagrams(from) {
                    self.deliver(from, datagram);
                    moved = true;
                }
            }
            if !moved {
                return;
            }
        }
    }

    // what node `id` received since the last call
    fn take(&mut self, id: u64) -> Vec<(NodeId, WireMessage)> {
        let received = self.received.remove(&id).unwrap_or_default();
        let pairs = received.into_iter();
        pairs
            .map(|inbound| (inbound.sender, inbound.message))
            .collect()
    }

    // the fragments that node `id` gave to each pool: priority, regular, dedicated
    fn pooled_fragments(&mut self, id: u64) -> [u64; 3] {
        let metrics = self.nodes[id as usize].decoder.metrics();
        let mut count = |pool| metrics.gauge(pool).get();
        [
            count(COUNTER_LEANUDP_DECODE_FRAGMENTS_PRIORITY),
            count(COUNTER_LEANUDP_DECODE_FRAGMENTS_REGULAR),
            count(COUNTER_LEANUDP_DECODE_FRAGMENTS_DEDICATED),
        ]
    }
}

fn big(len: usize) -> WireMessage {
    let bytes: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
    WireMessage::ChainSync(Bytes::from(bytes))
}

#[test]
fn a_message_to_two_nodes_arrives_at_both_from_its_sender() {
    let mut swarm = Swarm::new(3);
    let vote = WireMessage::Cadence(Bytes::from_static(b"vote"));
    // this node and a node outside the table are skipped
    swarm.send(0, &[0, 1, 2, 7], vote.clone());
    swarm.run();
    assert_eq!(swarm.take(1), vec![(node(0), vote.clone())]);
    assert_eq!(swarm.take(2), vec![(node(0), vote)]);
    assert!(swarm.take(0).is_empty());
}

#[test]
fn a_chunk_is_one_full_datagram_and_a_small_message_is_one_fragment() {
    let mut swarm = Swarm::new(2);
    let chunk = WireMessage::Chunk(Bytes::from(vec![5; MAX_DATAGRAM_PAYLOAD_LEN]));
    swarm.send(0, &[1], chunk.clone());
    let sent = swarm.datagrams(0);
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message.len(), UDP_SEG_LEN);
    for datagram in sent {
        swarm.deliver(0, datagram);
    }
    assert_eq!(swarm.take(1), vec![(node(0), chunk)]);

    // a chunk over one datagram is dropped: it is never fragmented
    let long = WireMessage::Chunk(Bytes::from(vec![5; MAX_DATAGRAM_PAYLOAD_LEN + 1]));
    swarm.send(0, &[1], long);
    assert!(swarm.datagrams(0).is_empty());

    let vote = WireMessage::Cadence(Bytes::from_static(b"vote"));
    swarm.send(0, &[1], vote.clone());
    let sent = swarm.datagrams(0);
    assert_eq!(sent.len(), 1);
    assert!(sent[0].message.len() < UDP_SEG_LEN);
    for datagram in sent {
        swarm.deliver(0, datagram);
    }
    assert_eq!(swarm.take(1), vec![(node(0), vote)]);
}

#[test]
fn a_big_message_is_fragmented_and_reassembled_in_any_order() {
    let mut swarm = Swarm::new(2);
    let message = big(100 * 1024);
    swarm.send(0, &[1], message.clone());
    let mut sent = swarm.datagrams(0);
    assert!(sent.len() > 70);
    assert!(
        sent.iter()
            .all(|datagram| datagram.message.len() <= UDP_SEG_LEN)
    );
    assert_eq!(sent[0].message.len(), UDP_SEG_LEN);
    sent.reverse();
    for datagram in sent {
        assert!(swarm.take(1).is_empty());
        swarm.deliver(0, datagram);
    }
    assert_eq!(swarm.take(1), vec![(node(0), message)]);
}

#[test]
fn two_big_messages_of_one_sender_do_not_mix() {
    let mut swarm = Swarm::new(2);
    swarm.send(0, &[1], big(3000));
    let first = swarm.datagrams(0);
    swarm.send(0, &[1], big(4000));
    let second = swarm.datagrams(0);
    for (a, b) in first.into_iter().zip(second) {
        swarm.deliver(0, a);
        swarm.deliver(0, b);
    }
    swarm.run();
    assert_eq!(
        swarm.take(1),
        vec![(node(0), big(3000)), (node(0), big(4000))]
    );
}

#[test]
fn a_lost_fragment_loses_its_message_only() {
    let mut swarm = Swarm::new(2);
    swarm.send(0, &[1], big(5000));
    let mut sent = swarm.datagrams(0);
    assert_eq!(sent.len(), 4);
    sent.remove(1);
    for datagram in sent {
        swarm.deliver(0, datagram);
    }
    assert!(swarm.take(1).is_empty());

    swarm.send(0, &[1], big(6000));
    swarm.run();
    assert_eq!(swarm.take(1), vec![(node(0), big(6000))]);
}

#[test]
fn the_longest_message_crosses_and_a_longer_one_is_dropped_at_the_sender() {
    let mut swarm = Swarm::new(2);
    swarm.send(0, &[1], big(MAX_MESSAGE_LEN + 1));
    assert!(swarm.datagrams(0).is_empty());

    swarm.send(0, &[1], big(MAX_MESSAGE_LEN));
    swarm.run();
    assert_eq!(swarm.take(1), vec![(node(0), big(MAX_MESSAGE_LEN))]);
}

#[test]
fn a_leansig_signed_header_is_fragmented_and_reassembled() {
    let mut swarm = Swarm::new(2);
    let message: AppMessage<Dummy> = AppMessage::SignedHeader(signed_header(Scheme::D33LeanSig));
    let wires: Vec<WireMessage> = WireMessage::to_wire(&message).collect();
    assert_eq!(wires.len(), 1);
    swarm.send(0, &[1], wires[0].clone());
    let sent = swarm.datagrams(0);
    assert!(sent.len() > 1);
    for datagram in sent {
        swarm.deliver(0, datagram);
    }
    let mut received = swarm.take(1);
    let (sender, wire) = received.pop().expect("whole");
    assert_eq!(sender, node(0));
    let decoded = <WireMessage as Wire<AppMessage<Dummy>>>::from_wire(wire);
    assert_eq!(decoded.expect("decodes"), message);
}

#[test]
fn a_node_that_leaves_the_table_gets_nothing_and_gives_nothing() {
    let mut swarm = Swarm::new(3);
    let vote = WireMessage::Cadence(Bytes::from_static(b"vote"));
    swarm.send(2, &[0], vote.clone());
    let late = swarm.datagrams(2);

    // node 0 loses node 2
    swarm.nodes[0].handle(TransportInput::Peers(table(&[0, 1])));
    swarm.send(0, &[1, 2], vote.clone());
    for datagram in late {
        swarm.deliver(2, datagram);
    }
    swarm.run();
    assert_eq!(swarm.take(1), vec![(node(0), vote.clone())]);
    assert!(swarm.take(2).is_empty());
    assert!(swarm.take(0).is_empty());

    // and gets it back: a new session
    swarm.nodes[0].handle(TransportInput::Peers(table(&[0, 1, 2])));
    swarm.send(0, &[2], vote.clone());
    swarm.run();
    assert_eq!(swarm.take(2), vec![(node(0), vote)]);
}

#[test]
fn a_validator_is_reassembled_with_priority_and_another_peer_is_not() {
    let mut swarm = Swarm::new(3);
    swarm.send(1, &[0], big(3000));
    swarm.run();
    assert_eq!(swarm.pooled_fragments(0), [0, 3, 0]);

    // validators 0 and 1: node 2 is a peer and no validator
    swarm.nodes[0].handle(TransportInput::Epoch(epoch(2)));
    swarm.send(1, &[0], big(3000));
    swarm.send(2, &[0], big(5000));
    swarm.run();
    assert_eq!(swarm.pooled_fragments(0), [3, 7, 0]);
    assert_eq!(swarm.take(0).len(), 3);
}

#[test]
fn the_monad_dataplane_is_the_default_on_linux_only() {
    let monad_udp = DataplaneVariant::default() == DataplaneVariant::MonadUdp;
    assert_eq!(monad_udp, cfg!(target_os = "linux"));
}

// the transport of node `id` on a loopback socket, and its address
async fn start(id: u64) -> (SocketAddr, TransportHandle) {
    start_on(id, DataplaneVariant::TokioUdp).await
}

async fn start_on(id: u64, dataplane_variant: DataplaneVariant) -> (SocketAddr, TransportHandle) {
    let config = NetworkConfig {
        dataplane_variant,
        ..NetworkConfig::new(0)
    };
    let dataplane = Dataplane::bind(&config).await.expect("binds");
    let port = dataplane.local_addr().expect("bound").port();
    let key = TransportKeyPair::dummy(node(id));
    let transport = Transport::new(&key, &config, dataplane.spawn());
    (SocketAddr::from(([127, 0, 0, 1], port)), spawn(transport))
}

async fn next(handle: &mut TransportHandle) -> Option<(NodeId, WireMessage)> {
    let output = timeout(Duration::from_secs(5), handle.recv())
        .await
        .ok()??;
    match output {
        TransportOutput::FromWire(inbound) => Some((inbound.sender, inbound.message)),
        TransportOutput::LinkLatency(_) => panic!("link latency is never produced"),
    }
}

#[tokio::test]
async fn two_transports_exchange_messages_over_loopback() {
    exchange_over_loopback(DataplaneVariant::TokioUdp, DataplaneVariant::TokioUdp).await;
}

// the monad dataplane, and one node on each variant: the wire is the same
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_transports_exchange_messages_over_the_monad_dataplane() {
    exchange_over_loopback(DataplaneVariant::MonadUdp, DataplaneVariant::MonadUdp).await;
    exchange_over_loopback(DataplaneVariant::MonadUdp, DataplaneVariant::TokioUdp).await;
}

#[cfg(not(target_os = "linux"))]
#[tokio::test]
async fn the_monad_dataplane_is_refused_off_linux() {
    let config = NetworkConfig {
        dataplane_variant: DataplaneVariant::MonadUdp,
        ..NetworkConfig::new(0)
    };
    let refused = Dataplane::bind(&config).await.err().expect("refused");
    assert_eq!(refused.kind(), std::io::ErrorKind::Unsupported);
}

async fn exchange_over_loopback(variant_0: DataplaneVariant, variant_1: DataplaneVariant) {
    let (address_0, mut node_0) = start_on(0, variant_0).await;
    let (address_1, mut node_1) = start_on(1, variant_1).await;
    let record = |address| NameRecord { address };
    let peers: PeerTable = [(node(0), record(address_0)), (node(1), record(address_1))]
        .into_iter()
        .collect();
    node_0.send(TransportInput::Peers(peers.clone()));
    node_1.send(TransportInput::Peers(peers));

    let to = |id: u64, message: WireMessage| {
        let to = vec![node(id)];
        let qos = WirePriority::High;
        TransportInput::ToWire(Outbound { to, message, qos })
    };
    let hello = WireMessage::Cadence(Bytes::from_static(b"hello"));
    node_0.send(to(1, hello.clone()));
    assert_eq!(next(&mut node_1).await, Some((node(0), hello)));

    let chunk = WireMessage::Chunk(Bytes::from(vec![3; MAX_DATAGRAM_PAYLOAD_LEN]));
    node_1.send(to(0, chunk.clone()));
    assert_eq!(next(&mut node_0).await, Some((node(1), chunk)));

    // a ProposalResp of 100 KiB: 72 datagrams
    node_0.send(to(1, big(100 * 1024)));
    assert_eq!(next(&mut node_1).await, Some((node(0), big(100 * 1024))));
}

// a datagram that is no packet of a session, from any address
#[tokio::test]
async fn a_datagram_of_no_session_gives_nothing() {
    let (address, mut node_0) = start(0).await;
    node_0.send(TransportInput::Peers(table(&[0, 1])));
    let client = std::net::UdpSocket::bind("127.0.0.1:0").expect("binds");
    for datagram in [&b"junk"[..], &[4u8; 64][..], &[1u8; 200][..]] {
        client.send_to(datagram, address).expect("sends");
    }
    let quiet = timeout(Duration::from_millis(300), node_0.recv()).await;
    assert!(quiet.is_err(), "a datagram got through");
}
