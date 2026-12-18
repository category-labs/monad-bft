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

//! The socket of the transport. It moves datagrams and knows nothing of
//! sessions or messages. It is the only part of the transport that does IO.

use std::{io, net::SocketAddr};

use bytes::Bytes;
use monad_pq_api::{Inbound, Outbound, WirePriority};
use serde::Deserialize;
use tokio::net::UdpSocket;
use tracing::Span;

use super::{
    Link, NetworkConfig,
    sessions::{Datagram, UDP_SEG_LEN},
};

#[derive(Clone, Copy, Default, PartialEq, Eq, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DataplaneVariant {
    // a tokio socket, for local runs and tests. It has one queue, so it does
    // not read the priority.
    #[default]
    TokioUdp,
}

pub type DataplaneInput = Outbound<Datagram, SocketAddr, WirePriority>;
pub type DataplaneOutput = Inbound<Datagram, SocketAddr>;

// the transport's end of the link to its dataplane
// todo: bound the channel
pub type DataplaneHandle = Link<DataplaneOutput, DataplaneInput>;

// the dataplane's end
type TransportLink = Link<DataplaneInput, DataplaneOutput>;

pub enum Dataplane {
    TokioUdp(UdpSocket),
}

impl Dataplane {
    // binds the port of the config on every address of the host
    pub async fn bind(config: &NetworkConfig) -> io::Result<Self> {
        let address = SocketAddr::from(([0, 0, 0, 0], config.port));
        let dataplane = match config.dataplane_variant {
            DataplaneVariant::TokioUdp => Self::TokioUdp(UdpSocket::bind(address).await?),
        };
        tracing::info!(address = %dataplane.local_addr()?, "udp bound");
        Ok(dataplane)
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::TokioUdp(socket) => socket.local_addr(),
        }
    }

    // Starts the task of the socket. The task ends when the handle is dropped.
    pub fn spawn(self) -> DataplaneHandle {
        use tracing::Instrument as _;

        let (handle, link) = Link::pair();
        match self {
            Self::TokioUdp(socket) => {
                tokio::spawn(run_tokio_udp(socket, link).instrument(Span::current()));
            }
        }
        handle
    }
}

async fn run_tokio_udp(socket: UdpSocket, mut link: TransportLink) {
    // one byte more than a datagram, to tell a longer one from a full one
    let mut buffer = vec![0u8; UDP_SEG_LEN + 1];
    loop {
        tokio::select! {
            received = socket.recv_from(&mut buffer) => {
                let (len, from) = match received {
                    Ok(received) => received,
                    Err(error) => {
                        tracing::warn!(%error, "udp receive failed");
                        continue;
                    }
                };
                if len > UDP_SEG_LEN {
                    tracing::debug!(%from, "oversized datagram");
                    continue;
                }
                let message = Bytes::copy_from_slice(&buffer[..len]);
                if !link.send(Inbound { sender: from, message }) {
                    return;
                }
            }
            outbound = link.recv() => {
                let Some(Outbound { to, message, .. }) = outbound else {
                    return;
                };
                if let Err(error) = socket.send_to(&message, to).await {
                    tracing::warn!(%error, %to, "udp send failed");
                }
            }
        }
    }
}
