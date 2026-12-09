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

//! UDP between peers. One datagram carries one frame (see `wire`). A message
//! that does not fit one frame is sent as fragments (and dropped at the
//! sender past 64 KiB); a frame from a sender outside the peer table and the
//! validator set is dropped at the receiver.

use std::{
    io,
    net::SocketAddr,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use monad_pq_api::{
    EpochHandle, NodeId, Timestamp, TimestampDelta,
    transport::{PeerTable, TransportOutput},
};
use tokio::{net::UdpSocket, task::JoinHandle};
use tracing::Span;

use super::{NodeLink, Transport};
use crate::wire::MAX_FRAME_LEN;

pub struct UdpTransport {
    socket: UdpSocket,
    transport: Transport,
}

impl UdpTransport {
    pub async fn bind(
        self_id: NodeId,
        address: SocketAddr,
        peers: PeerTable,
        epoch_handle: EpochHandle,
    ) -> io::Result<Self> {
        let socket = UdpSocket::bind(address).await?;
        tracing::info!(address = %socket.local_addr()?, "udp bound");
        // the ids of fragmented messages start at the time of the start, so a
        // restart does not reuse the ids a peer still holds partial
        let seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_nanos() as u64);
        Ok(Self {
            socket,
            transport: Transport::new(self_id, peers, epoch_handle).with_msg_id_seed(seed),
        })
    }

    // how long a partial message is held, for the timeout of the repeats
    pub fn with_reassembly_timeout(mut self, timeout: TimestampDelta) -> Self {
        self.transport = self.transport.with_reassembly_timeout(timeout);
        self
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    pub fn spawn(self, link: NodeLink) -> JoinHandle<()> {
        use tracing::Instrument as _;

        tokio::spawn(self.run(link).instrument(Span::current()))
    }

    // until the node's end of the link is dropped
    pub async fn run(mut self, mut link: NodeLink) {
        // one byte more than a frame, to tell a longer datagram from a frame
        let mut buffer = vec![0u8; MAX_FRAME_LEN + 1];
        // the transport's clock, for the timeout of partial messages
        let start = Instant::now();
        let now = || Timestamp::from_nanos(start.elapsed().as_nanos());
        loop {
            tokio::select! {
                received = self.socket.recv_from(&mut buffer) => match received {
                    Ok((len, from)) => {
                        if let Some(inbound) = self.transport.receive(now(), &buffer[..len], from) {
                            link.send(TransportOutput::FromWire(inbound));
                        }
                    }
                    Err(error) => tracing::warn!(%error, "udp receive failed"),
                },
                input = link.recv() => {
                    let Some(input) = input else {
                        return;
                    };
                    for (address, frame) in self.transport.handle(input) {
                        if let Err(error) = self.socket.send_to(&frame, address).await {
                            tracing::warn!(%error, %address, "udp send failed");
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use monad_pq_api::{Outbound, Recipients, WirePriority, transport::TransportInput};
    use tokio::time::timeout;

    use super::*;
    use crate::{
        test_util::{epoch, node},
        transport::{Link, TransportHandle},
        wire::{MAX_MESSAGE_LEN, WireMessage, encode_frame},
    };

    const LOCALHOST: SocketAddr =
        SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0);

    // a transport of validator `id` of three, bound to a free port
    async fn start(id: u64) -> (SocketAddr, TransportHandle) {
        let udp = UdpTransport::bind(node(id), LOCALHOST, PeerTable::new(), epoch(3))
            .await
            .expect("binds");
        let address = udp.local_addr().expect("bound");
        let (handle, link) = Link::pair();
        udp.spawn(link);
        (address, handle)
    }

    fn to_node(id: u64, message: WireMessage) -> TransportInput<WireMessage> {
        let to = Recipients::Node(node(id));
        TransportInput::ToWire(Outbound {
            to,
            message,
            qos: WirePriority::Regular,
        })
    }

    async fn next(handle: &mut TransportHandle) -> Option<(NodeId, WireMessage)> {
        let output = timeout(Duration::from_millis(500), handle.recv())
            .await
            .ok()??;
        match output {
            TransportOutput::FromWire(inbound) => Some((inbound.sender, inbound.message)),
            TransportOutput::LinkLatency(_) => panic!("link latency is never produced"),
        }
    }

    #[tokio::test]
    async fn two_transports_exchange_frames_over_loopback() {
        let (address_0, mut node_0) = start(0).await;
        let (address_1, mut node_1) = start(1).await;
        let peers = PeerTable::from([(node(0), address_0), (node(1), address_1)]);
        node_0.send(TransportInput::Peers(peers.clone()));
        node_1.send(TransportInput::Peers(peers));

        let hello = WireMessage::Cadence(Bytes::from_static(b"hello"));
        node_0.send(to_node(1, hello.clone()));
        assert_eq!(next(&mut node_1).await, Some((node(0), hello)));

        let sync = WireMessage::ChainSync(Bytes::from_static(b"sync"));
        node_1.send(to_node(0, sync.clone()));
        assert_eq!(next(&mut node_0).await, Some((node(1), sync)));

        // a recipient outside the peer table is skipped, the rest are sent
        let to = Recipients::Nodes(vec![node(2), node(1)]);
        let message = WireMessage::StateSync(Bytes::from_static(b"state"));
        let qos = WirePriority::High;
        let outbound = Outbound {
            to,
            message: message.clone(),
            qos,
        };
        node_0.send(TransportInput::ToWire(outbound));
        assert_eq!(next(&mut node_1).await, Some((node(0), message)));
    }

    #[tokio::test]
    async fn only_frames_from_a_member_that_fit_reach_the_node() {
        let (address, mut node_0) = start(0).await;
        // the peer table is empty: the validator set is the whitelist
        let client = std::net::UdpSocket::bind("127.0.0.1:0").expect("binds");
        let frame = |sender: u64, body: &'static [u8]| {
            let message = WireMessage::Tx(Bytes::from_static(body));
            encode_frame(node(sender), &message)
        };
        let oversized = WireMessage::Tx(Bytes::from(vec![0; MAX_FRAME_LEN]));
        for datagram in [
            frame(9, b"stranger"),
            Bytes::from_static(b"junk"),
            encode_frame(node(1), &oversized),
            frame(1, b"member"),
        ] {
            client.send_to(&datagram, address).expect("sends");
        }
        let (sender, message) = next(&mut node_0).await.expect("the member's frame");
        assert_eq!(sender, node(1));
        assert_eq!(message, WireMessage::Tx(Bytes::from_static(b"member")));
        assert_eq!(next(&mut node_0).await, None, "a frame got through");
    }

    #[tokio::test]
    async fn a_message_past_the_maximum_is_dropped_at_the_sender() {
        let (address_0, node_0) = start(0).await;
        let (address_1, mut node_1) = start(1).await;
        let peers = PeerTable::from([(node(0), address_0), (node(1), address_1)]);
        node_0.send(TransportInput::Peers(peers));

        let largest = WireMessage::Cadence(Bytes::from(vec![1; MAX_MESSAGE_LEN]));
        let too_large = WireMessage::Cadence(Bytes::from(vec![1; MAX_MESSAGE_LEN + 1]));
        node_0.send(to_node(1, too_large));
        node_0.send(to_node(1, largest.clone()));
        let received = timeout(Duration::from_secs(5), node_1.recv()).await;
        let Ok(Some(TransportOutput::FromWire(inbound))) = received else {
            panic!("the largest message");
        };
        assert_eq!(inbound.message, largest);
        assert_eq!(next(&mut node_1).await, None);
    }

    // a ProposalResp of 5 KB: four frames over real sockets
    #[tokio::test]
    async fn a_five_kb_chain_sync_message_crosses_two_transports() {
        use monad_pq_api::{
            Lane, ProposalScope, Slot, chain_sync::ChainSyncMessage, network::AppMessage,
        };
        use monad_pq_test_util::{epoch_of, header};

        use crate::{test_util::Dummy, wire::Wire};

        let (address_0, node_0) = start(0).await;
        let (address_1, mut node_1) = start(1).await;
        let peers = PeerTable::from([(node(0), address_0), (node(1), address_1)]);
        node_0.send(TransportInput::Peers(peers));

        let scope = ProposalScope::new(Slot(4), Lane::new_unchecked(1));
        let bytes = Bytes::from(vec![9; 5000]);
        let message: AppMessage<Dummy> = AppMessage::ChainSync(ChainSyncMessage::ProposalResp {
            scope,
            header: header(&epoch_of(4), scope, &bytes),
            bytes: Some(bytes),
        });
        let wires: Vec<WireMessage> = WireMessage::to_wire(&message).collect();
        assert_eq!(wires.len(), 1);
        node_0.send(to_node(1, wires[0].clone()));

        let (sender, wire) = next(&mut node_1).await.expect("reassembled");
        assert_eq!(sender, node(0));
        let received = <WireMessage as Wire<AppMessage<Dummy>>>::from_wire(wire);
        assert_eq!(received.expect("decodes"), message);
    }
}
