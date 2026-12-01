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

//! UDP between configured peers. One datagram carries one frame:
//! sender node id (8 bytes, little endian), packet type (1 byte),
//! payload. A frame that does not fit the MTU is dropped at the
//! sender, a frame from a sender outside the validator set at the
//! receiver.

use std::{collections::HashMap, io, net::SocketAddr};

use bytes::{BufMut, Bytes, BytesMut};
use tokio::{net::UdpSocket, task::JoinHandle};
use tracing::Span;

use crate::{
    common::NodeId,
    component::Link,
    epoch::EpochHandle,
    network::{AppMessage, WireAppMessage, WireInbound, WireOutbound, node_ids},
};

// the transport's end of the link to the node
type NodeLink = Link<WireInbound<WireAppMessage>, WireOutbound<WireAppMessage>>;

const CADENCE: u8 = 1;
const CHUNK: u8 = 2;
const CHUNK_REQUEST: u8 = 3;
const TX: u8 = 4;
const SIGNED_HEADER: u8 = 5;

const SENDER_LEN: usize = 8;
const HEADER_LEN: usize = SENDER_LEN + 1;

// MTU 1500 less the IPv4 and UDP headers
const MAX_FRAME_LEN: usize = 1500 - 20 - 8;

pub struct UdpTransport {
    socket: UdpSocket,
    self_id: NodeId,
    peers: HashMap<NodeId, SocketAddr>,
    // the table of a slot names the recipients of a wire message
    epoch_handle: EpochHandle,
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
        })
    }

    pub fn spawn(self, link: NodeLink) -> JoinHandle<()> {
        use tracing::Instrument as _;

        tokio::spawn(self.run(link).instrument(Span::current()))
    }

    pub async fn run(self, mut link: NodeLink) {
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

    fn receive(&self, frame: &[u8], from: SocketAddr, link: &NodeLink) {
        let Some((sender, message)) = decode_frame(frame) else {
            tracing::debug!(%from, "malformed frame");
            return;
        };
        if !self.peers.contains_key(&sender) {
            tracing::debug!(?sender, %from, "unknown sender");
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
        AppMessage::SignedHeader(payload) => (SIGNED_HEADER, payload),
        AppMessage::Chunk(payload) => (CHUNK, payload),
        AppMessage::ChunkRequest(payload) => (CHUNK_REQUEST, payload),
        AppMessage::Tx(payload) => (TX, payload),
    }
}

fn from_parts(kind: u8, payload: Bytes) -> Option<WireAppMessage> {
    match kind {
        CADENCE => Some(AppMessage::Cadence(payload)),
        SIGNED_HEADER => Some(AppMessage::SignedHeader(payload)),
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
    use std::time::Duration;

    use monad_mcp_common::Timestamp;

    use super::*;
    use crate::{config::NodeConfig, transport::TransportHandle};

    #[test]
    fn frames_roundtrip_and_reject_unknown_types() {
        let sender = NodeId::dummy(7);
        let payload = Bytes::from_static(b"hello");
        let messages = [
            WireAppMessage::Cadence(payload.clone()),
            WireAppMessage::SignedHeader(payload.clone()),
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

    // the largest tx the node accepts fits one datagram from the rpc
    #[test]
    fn the_largest_tx_fits_the_mtu() {
        let tx = crate::proposing::source::mempool::largest_tx();
        let message = WireAppMessage::Tx(tx.to_rlp());
        let frame = encode_frame(NodeId::dummy(u64::MAX), &message);
        assert!(frame.len() <= MAX_FRAME_LEN);
        let (_, decoded) = decode_frame(&frame).unwrap();
        let WireAppMessage::Tx(bytes) = decoded else {
            panic!("a tx message");
        };
        assert_eq!(monad_mcp_ledger::Tx::decode_exact(&bytes), Ok(tx));
    }

    // the rpc signs frames with its colocated validator's id: only the sender id
    // is checked, against the validator set, whatever address the datagram came from
    #[tokio::test]
    async fn only_frames_from_a_validator_id_reach_the_node() {
        let peers = HashMap::from([
            (NodeId::dummy(0), SocketAddr::from(([127, 0, 0, 1], 1))),
            (NodeId::dummy(1), SocketAddr::from(([127, 0, 0, 1], 2))),
        ]);
        let config = NodeConfig::single_node(0, Timestamp::from_millis(0), "unused-ledger");
        let epoch_handle = config.epoch_manager().expect("config builds").genesis();
        let udp = UdpTransport::bind(NodeId::dummy(0), 0, peers, epoch_handle)
            .await
            .unwrap();
        let port = udp.socket.local_addr().unwrap().port();
        let (mut node, transport) = TransportHandle::pair();
        let _task = udp.spawn(transport);

        let client = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let tx = |sender: u64, body: &'static [u8]| {
            let message = WireAppMessage::Tx(Bytes::from_static(body));
            encode_frame(NodeId::dummy(sender), &message)
        };
        for frame in [
            tx(9, b"stranger"),
            Bytes::from_static(b"junk"),
            tx(1, b"peer"),
        ] {
            client.send_to(&frame, ("127.0.0.1", port)).unwrap();
        }
        let inbound = tokio::time::timeout(Duration::from_secs(5), node.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(inbound.sender, NodeId::dummy(1));
        let WireAppMessage::Tx(body) = inbound.message else {
            panic!("a tx message");
        };
        assert_eq!(&body[..], b"peer");
        let next = tokio::time::timeout(Duration::from_millis(200), node.recv()).await;
        assert!(
            next.is_err(),
            "a frame outside the validator set got through"
        );
    }
}
