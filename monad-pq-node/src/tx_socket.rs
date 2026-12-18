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

//! The UDP input of the mempool. One datagram is one transaction in the tx
//! frame of monad-mcp-node, which monad-mcp-rpc and `mcp-tx` send. The
//! sender id of the frame is not read: nothing here is authenticated, and
//! what the mempool admits is its own decision.

use std::{
    io,
    net::SocketAddr,
    sync::mpsc::{SyncSender, TrySendError},
};

use monad_mcp_node::{network::WireAppMessage, transport::udp::decode_frame};
use monad_pq_api::Tx;
use tokio::net::UdpSocket;

// larger than every tx frame, so a longer datagram is seen and dropped
const BUFFER_LEN: usize = 2048;

pub struct TxSocket {
    socket: UdpSocket,
    feed: SyncSender<Tx>,
}

impl TxSocket {
    pub async fn bind(address: SocketAddr, feed: SyncSender<Tx>) -> io::Result<Self> {
        let socket = UdpSocket::bind(address).await?;
        tracing::info!(address = %socket.local_addr()?, "tx socket bound");
        Ok(Self { socket, feed })
    }

    #[cfg(test)]
    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    // until the mempool is gone
    pub async fn run(self) {
        let mut buffer = vec![0u8; BUFFER_LEN];
        loop {
            let (len, from) = match self.socket.recv_from(&mut buffer).await {
                Ok(received) => received,
                Err(error) => {
                    tracing::warn!(%error, "tx receive failed");
                    continue;
                }
            };
            let Some(tx) = tx_of(&buffer[..len]) else {
                tracing::debug!(%from, len, "not a tx frame");
                continue;
            };
            match self.feed.try_send(tx) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => tracing::debug!(%from, "tx ingress full, dropped"),
                Err(TrySendError::Disconnected(_)) => return,
            }
        }
    }
}

fn tx_of(frame: &[u8]) -> Option<Tx> {
    let (_sender, message) = decode_frame(frame)?;
    let WireAppMessage::Tx(bytes) = message else {
        return None;
    };
    Tx::decode_exact(&bytes).ok()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use monad_mcp_node::{common::NodeId, transport::udp::encode_frame};
    use monad_pq_proposing::TxIngress;

    use super::*;

    fn tx(nonce: u64) -> Tx {
        Tx {
            sender: [5; 20],
            nonce,
            payload: Bytes::from_static(b"ingress"),
            sent_at_ns: 0,
            rpc_received_at_ns: 0,
            mempool_admitted_at_ns: 0,
        }
    }

    fn frame(tx: &Tx) -> Bytes {
        encode_frame(NodeId::dummy(9), &WireAppMessage::Tx(tx.to_rlp()))
    }

    #[test]
    fn only_a_tx_frame_is_a_tx() {
        assert_eq!(tx_of(&frame(&tx(1))), Some(tx(1)));
        assert_eq!(tx_of(b"junk"), None);
        let vote = WireAppMessage::Cadence(tx(1).to_rlp());
        assert_eq!(tx_of(&encode_frame(NodeId::dummy(9), &vote)), None);
        let mut long = frame(&tx(1)).to_vec();
        long.push(0);
        assert_eq!(tx_of(&long), None);
    }

    // the frames of any sender reach the ingress, and a full ingress drops
    #[tokio::test]
    async fn frames_sent_to_the_socket_wait_at_the_ingress() {
        let (feed, mut ingress) = TxIngress::bounded(2);
        let address = SocketAddr::from(([127, 0, 0, 1], 0));
        let socket = TxSocket::bind(address, feed).await.expect("binds");
        let address = socket.local_addr().expect("bound");
        let task = tokio::spawn(socket.run());

        let client = std::net::UdpSocket::bind("127.0.0.1:0").expect("binds");
        for nonce in 0..3 {
            client.send_to(&frame(&tx(nonce)), address).expect("sends");
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        let waiting: Vec<Tx> = std::iter::from_fn(|| ingress.try_next()).collect();
        assert_eq!(waiting, vec![tx(0), tx(1)]);

        // the socket task ends when the mempool is gone
        drop(ingress);
        client.send_to(&frame(&tx(3)), address).expect("sends");
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the task ends")
            .expect("no panic");
    }
}
