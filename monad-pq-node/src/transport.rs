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

//! UDP between configured peers: monad-mcp-node's `transport::udp` with a
//! source-address check. One datagram carries one frame: sender node id
//! (8 bytes, little endian), packet type (1 byte), payload. A frame that
//! does not fit the MTU is dropped at the sender, a frame from a sender
//! outside the validator set at the receiver.
//!
//! The receiver also drops a validator frame (everything but a client tx)
//! whose source address is not the configured address of the id it claims.
//! Finalized, RangeFinalized, Status and Coda messages are unsigned and the
//! paper assumes authenticated links. This check is not authentication: UDP
//! has no handshake, so anyone who can send IP packets with a forged source
//! address (off-path too: the attack needs no reply) passes it as any
//! validator. It only catches senders that do not forge, such as a
//! misconfigured peer or a NAT that rewrites ports; networks that filter
//! forged sources at ingress (BCP 38) narrow the attackers to on-path ones.
//! With the fixed schedule, forged Finalized / RangeFinalized from f+1
//! (2f+1) ids decide (halt) slots (R-1, docs/pq-fixed-schedule-findings.md).
//! It is no substitute for authenticated channels (see deploy/README.md).

use std::{
    collections::{HashMap, HashSet},
    io,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use bytes::{BufMut, Bytes, BytesMut};
use monad_mcp_node::{
    EpochHandle,
    component::Link,
    network::{AppMessage, WireAppMessage, WireInbound, WireOutbound, node_ids},
};
use tokio::{net::UdpSocket, task::JoinHandle};
use tracing::{Instrument as _, Span};

use crate::common::NodeId;

// the transport's end of the link to the node
type NodeLink = Link<WireInbound<WireAppMessage>, WireOutbound<WireAppMessage>>;

const CADENCE: u8 = 1;
const CHUNK: u8 = 2;
const CHUNK_REQUEST: u8 = 3;
const TX: u8 = 4;

const SENDER_LEN: usize = 8;
pub const HEADER_LEN: usize = SENDER_LEN + 1;

// MTU 1500 less the IPv4 and UDP headers
pub const MAX_FRAME_LEN: usize = 1500 - 20 - 8;

// per claimed sender, so a spoofer of one id cannot silence another's
const MAX_WARNED_SOURCES_PER_PEER: usize = 4;

pub struct UdpTransport {
    socket: UdpSocket,
    self_id: NodeId,
    peers: HashMap<NodeId, SocketAddr>,
    // the table of a slot names the recipients of a wire message
    epoch_handle: EpochHandle,
    // validator frames whose source is not the claimed sender's address
    spoofed: Arc<AtomicU64>,
    warned: Warned,
}

// the mismatched sources warned about, per configured peer; never iterated
#[derive(Default)]
struct Warned(HashMap<NodeId, HashSet<SocketAddr>>);

impl Warned {
    // whether to warn: once per source, up to the cap of the claimed sender
    fn first(&mut self, sender: NodeId, from: SocketAddr) -> bool {
        let sources = self.0.entry(sender).or_default();
        sources.len() < MAX_WARNED_SOURCES_PER_PEER && sources.insert(from)
    }
}

impl UdpTransport {
    pub async fn bind(
        self_id: NodeId,
        port: u16,
        peers: HashMap<NodeId, SocketAddr>,
        epoch_handle: EpochHandle,
    ) -> io::Result<Self> {
        let socket = UdpSocket::bind(("0.0.0.0", port)).await?;
        tracing::info!(address = %socket.local_addr()?, "udp bound");
        Ok(Self {
            socket,
            self_id,
            peers,
            epoch_handle,
            spoofed: Arc::default(),
            warned: Warned::default(),
        })
    }

    // the count of validator frames dropped for their source address
    pub fn spoofed(&self) -> Arc<AtomicU64> {
        self.spoofed.clone()
    }

    pub fn spawn(self, link: NodeLink) -> JoinHandle<()> {
        tokio::spawn(self.run(link).instrument(Span::current()))
    }

    pub async fn run(mut self, mut link: NodeLink) {
        let mut buffer = vec![0u8; MAX_FRAME_LEN];
        loop {
            tokio::select! {
                received = self.socket.recv_from(&mut buffer) => match received {
                    Ok((len, from)) => self.receive(&buffer[..len], from, &link),
                    Err(error) => tracing::warn!(%error, "udp receive failed"),
                },
                outbound = link.recv() => {
                    let Some(outbound) = outbound else {
                        return;
                    };
                    self.send(outbound).await;
                }
            }
        }
    }

    fn receive(&mut self, frame: &[u8], from: SocketAddr, link: &NodeLink) {
        let Some((sender, message)) = decode_frame(frame) else {
            tracing::debug!(%from, "malformed frame");
            return;
        };
        let Some(address) = self.peers.get(&sender) else {
            tracing::debug!(?sender, %from, "unknown sender");
            return;
        };
        // the rpc and mcp-tx send client txs under a validator's id from
        // their own sockets, so only validator frames are bound to an address
        if !matches!(message, AppMessage::Tx(_)) && *address != from {
            let spoofed = self.spoofed.fetch_add(1, Ordering::Relaxed) + 1;
            // once per source: a NAT or multi-homed peer shows up, a flood does not
            if self.warned.first(sender, from) {
                tracing::warn!(?sender, %from, expected = %address, spoofed, "source address mismatch, dropped");
            } else {
                tracing::debug!(?sender, %from, expected = %address, spoofed, "source address mismatch, dropped");
            }
            return;
        }
        link.send(WireInbound { sender, message });
    }

    // the priority is not read: this transport has one queue
    async fn send(&self, outbound: WireOutbound<WireAppMessage>) {
        let Some(frame) = self.frame(&outbound.message) else {
            return;
        };
        for to in node_ids(&outbound.to, &self.epoch_handle) {
            let Some(address) = self.peers.get(&to) else {
                tracing::debug!(?to, "unknown recipient");
                continue;
            };
            self.send_to(&frame, *address).await;
        }
    }

    // None, logged, if the frame does not fit one datagram
    fn frame(&self, message: &WireAppMessage) -> Option<Bytes> {
        let frame = encode_frame(self.self_id, message);
        if frame.len() > MAX_FRAME_LEN {
            let (kind, _) = parts(message);
            tracing::warn!(kind, len = frame.len(), "frame exceeds the mtu, dropped");
            return None;
        }
        Some(frame)
    }

    async fn send_to(&self, frame: &[u8], address: SocketAddr) {
        if let Err(error) = self.socket.send_to(frame, address).await {
            tracing::warn!(%error, %address, "udp send failed");
        }
    }
}

fn parts(message: &WireAppMessage) -> (u8, &Bytes) {
    match message {
        AppMessage::Cadence(payload) => (CADENCE, payload),
        AppMessage::Chunk(payload) => (CHUNK, payload),
        AppMessage::ChunkRequest(payload) => (CHUNK_REQUEST, payload),
        AppMessage::Tx(payload) => (TX, payload),
    }
}

fn from_parts(kind: u8, payload: Bytes) -> Option<WireAppMessage> {
    match kind {
        CADENCE => Some(AppMessage::Cadence(payload)),
        CHUNK => Some(AppMessage::Chunk(payload)),
        CHUNK_REQUEST => Some(AppMessage::ChunkRequest(payload)),
        TX => Some(AppMessage::Tx(payload)),
        _ => None,
    }
}

pub fn encode_frame(sender: NodeId, message: &WireAppMessage) -> Bytes {
    let (kind, payload) = parts(message);
    let mut frame = BytesMut::with_capacity(HEADER_LEN + payload.len());
    frame.put_u64_le(u64::from(sender));
    frame.put_u8(kind);
    frame.put_slice(payload);
    frame.freeze()
}

pub fn decode_frame(frame: &[u8]) -> Option<(NodeId, WireAppMessage)> {
    let (sender, rest) = frame.split_first_chunk::<SENDER_LEN>()?;
    let (kind, payload) = rest.split_first()?;
    let sender = NodeId::dummy(u64::from_le_bytes(*sender));
    let message = from_parts(*kind, Bytes::copy_from_slice(payload))?;
    Some((sender, message))
}

#[cfg(test)]
mod tests {
    use std::{net::UdpSocket as StdUdpSocket, time::Duration};

    use monad_mcp_common::Timestamp;
    use monad_mcp_ledger::Tx;
    use monad_mcp_node::{
        config::NodeConfig,
        proposing::source::mempool::largest_tx,
        transport::{TransportHandle, udp as mcp_udp},
    };

    use super::*;

    #[test]
    fn frames_roundtrip_and_reject_unknown_types() {
        let sender = NodeId::dummy(7);
        let payload = Bytes::from_static(b"hello");
        let messages = [
            WireAppMessage::Cadence(payload.clone()),
            WireAppMessage::Chunk(payload.clone()),
            WireAppMessage::ChunkRequest(payload.clone()),
            WireAppMessage::Tx(payload.clone()),
        ];
        for original in messages {
            let frame = encode_frame(sender, &original);
            assert_eq!(frame.len(), HEADER_LEN + payload.len());
            let (decoded_sender, decoded) = decode_frame(&frame).unwrap();
            assert_eq!(decoded_sender, sender);
            assert_eq!(parts(&decoded), parts(&original));
        }

        let mut bad_kind = encode_frame(sender, &WireAppMessage::Cadence(payload)).to_vec();
        bad_kind[SENDER_LEN] = 9;
        assert!(decode_frame(&bad_kind).is_none());
        assert!(decode_frame(&bad_kind[..HEADER_LEN - 1]).is_none());
    }

    // byte-identical to monad-mcp-node's frames, which the rpc sends
    #[test]
    fn frames_match_the_mcp_transport() {
        let message = WireAppMessage::Tx(largest_tx().to_rlp());
        let ours = encode_frame(NodeId::dummy(3), &message);
        let theirs = mcp_udp::encode_frame(NodeId::dummy(3), &message);
        assert_eq!(ours, theirs);
        assert!(ours.len() <= MAX_FRAME_LEN);
        let (_, decoded) = decode_frame(&ours).unwrap();
        let WireAppMessage::Tx(bytes) = decoded else {
            panic!("a tx message");
        };
        assert_eq!(Tx::decode_exact(&bytes), Ok(largest_tx()));
    }

    #[test]
    fn mismatch_warnings_are_capped_per_claimed_sender() {
        let mut warned = Warned::default();
        let source = |port: u16| SocketAddr::from(([10, 0, 0, 1], port));
        let (spoofed, other) = (NodeId::dummy(1), NodeId::dummy(2));
        for port in 0..MAX_WARNED_SOURCES_PER_PEER as u16 {
            assert!(warned.first(spoofed, source(port)));
            assert!(!warned.first(spoofed, source(port)), "warned twice");
        }
        assert!(!warned.first(spoofed, source(1_000)));
        // a flood under one id leaves another's warnings intact
        assert!(warned.first(other, source(1_000)));
    }

    struct Bound {
        node: TransportHandle,
        port: u16,
        spoofed: Arc<AtomicU64>,
        _task: JoinHandle<()>,
    }

    // a transport for node 0 whose peer 1 lives at `peer`
    async fn bind(peer: SocketAddr) -> Bound {
        let peers = HashMap::from([
            (NodeId::dummy(0), SocketAddr::from(([127, 0, 0, 1], 1))),
            (NodeId::dummy(1), peer),
        ]);
        let config = NodeConfig::single_node(0, Timestamp::from_millis(0), "unused-ledger");
        let epoch_handle = config.epoch_manager().expect("config builds").genesis();
        let udp = UdpTransport::bind(NodeId::dummy(0), 0, peers, epoch_handle)
            .await
            .unwrap();
        let port = udp.socket.local_addr().unwrap().port();
        let spoofed = udp.spoofed();
        let (node, transport) = TransportHandle::pair();
        Bound {
            node,
            port,
            spoofed,
            _task: udp.spawn(transport),
        }
    }

    async fn next(
        node: &mut TransportHandle,
        wait: Duration,
    ) -> Option<WireInbound<WireAppMessage>> {
        tokio::time::timeout(wait, node.recv()).await.ok().flatten()
    }

    // a validator frame from another address than the claimed sender's is
    // dropped; a client tx under a validator id passes from anywhere
    #[tokio::test]
    async fn a_spoofed_validator_frame_is_dropped() {
        let peer = StdUdpSocket::bind("127.0.0.1:0").unwrap();
        let mut bound = bind(peer.local_addr().unwrap()).await;
        let to = ("127.0.0.1", bound.port);
        let spoofer = StdUdpSocket::bind("127.0.0.1:0").unwrap();
        let frame =
            |sender: u64, message: WireAppMessage| encode_frame(NodeId::dummy(sender), &message);
        let finalized = || WireAppMessage::Cadence(Bytes::from_static(b"finalized"));

        for message in [
            finalized(),
            WireAppMessage::Chunk(Bytes::from_static(b"chunk")),
            WireAppMessage::ChunkRequest(Bytes::from_static(b"pull")),
        ] {
            spoofer.send_to(&frame(1, message), to).unwrap();
        }
        spoofer
            .send_to(
                &frame(9, WireAppMessage::Tx(Bytes::from_static(b"stranger"))),
                to,
            )
            .unwrap();
        spoofer
            .send_to(
                &frame(1, WireAppMessage::Tx(Bytes::from_static(b"client"))),
                to,
            )
            .unwrap();
        peer.send_to(&frame(1, finalized()), to).unwrap();

        let wait = Duration::from_secs(5);
        let client = next(&mut bound.node, wait).await.unwrap();
        assert_eq!(client.sender, NodeId::dummy(1));
        assert_eq!(
            client.message,
            WireAppMessage::Tx(Bytes::from_static(b"client"))
        );
        let genuine = next(&mut bound.node, wait).await.unwrap();
        assert_eq!(genuine.sender, NodeId::dummy(1));
        assert_eq!(genuine.message, finalized());
        assert!(
            next(&mut bound.node, Duration::from_millis(200))
                .await
                .is_none(),
            "a spoofed frame got through"
        );
        assert_eq!(bound.spoofed.load(Ordering::Relaxed), 3);
    }
}
