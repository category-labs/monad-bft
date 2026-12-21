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

use std::{io, net::SocketAddr, time::Duration};

use bytes::Bytes;
use monad_dataplane::{DataplaneBuilder, RecvUdpMsg, UdpSocketHandle, UdpSocketId, UnicastMsg};
use monad_pq_api::{Inbound, Outbound, WirePriority};
use monad_types::UdpPriority;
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
    // a tokio socket, the default where monad-dataplane does not run. It has
    // one queue, so it does not read the priority.
    #[cfg_attr(not(target_os = "linux"), default)]
    TokioUdp,
    // monad-dataplane: io_uring in a thread of its own, a queue for each
    // priority, and pacing by the uplink. Linux only, and the default there.
    #[cfg_attr(target_os = "linux", default)]
    MonadUdp,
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
    MonadUdp(MonadUdp),
}

// The socket of monad-dataplane. The rest of that dataplane stays here, so
// that its thread keeps what it holds.
pub struct MonadUdp {
    socket: UdpSocketHandle,
    _dataplane: monad_dataplane::Dataplane,
}

// monad-dataplane names its sockets by a closed list. This case is the one
// for authenticated traffic. The name shows in its logs and metrics only.
const MONAD_UDP_SOCKET: UdpSocketId = UdpSocketId::AuthenticatedRaptorcast;
const MONAD_UDP_READY_TIMEOUT: Duration = Duration::from_secs(10);

impl Dataplane {
    // binds the port of the config on every address of the host
    pub async fn bind(config: &NetworkConfig) -> io::Result<Self> {
        let address = SocketAddr::from(([0, 0, 0, 0], config.port));
        let dataplane = match config.dataplane_variant {
            DataplaneVariant::TokioUdp => Self::TokioUdp(UdpSocket::bind(address).await?),
            DataplaneVariant::MonadUdp => {
                Self::MonadUdp(MonadUdp::bind(address, config.uplink_mbps).await?)
            }
        };
        tracing::info!(address = %dataplane.local_addr()?, "udp bound");
        Ok(dataplane)
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::TokioUdp(socket) => socket.local_addr(),
            Self::MonadUdp(monad_udp) => Ok(monad_udp.socket.local_addr()),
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
            Self::MonadUdp(monad_udp) => {
                tokio::spawn(run_monad_udp(monad_udp, link).instrument(Span::current()));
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

impl MonadUdp {
    async fn bind(address: SocketAddr, uplink_mbps: u64) -> io::Result<Self> {
        if !cfg!(target_os = "linux") {
            let reason = "the monad-udp dataplane needs linux";
            return Err(io::Error::new(io::ErrorKind::Unsupported, reason));
        }
        // the build waits for the thread of the dataplane, and panics if the
        // port is taken
        let build = move || {
            let sockets = [(MONAD_UDP_SOCKET, address)];
            let builder = DataplaneBuilder::new(uplink_mbps).with_udp_sockets(sockets);
            let mut dataplane = builder.build();
            let ready = dataplane.block_until_ready(MONAD_UDP_READY_TIMEOUT);
            let socket = dataplane.udp_sockets.take(MONAD_UDP_SOCKET);
            (ready, socket, dataplane)
        };
        let built = tokio::task::spawn_blocking(build).await;
        let (ready, socket, dataplane) = built.map_err(io::Error::other)?;
        let (true, Some(socket)) = (ready, socket) else {
            return Err(io::Error::other("the monad dataplane did not start"));
        };
        Ok(Self {
            socket,
            _dataplane: dataplane,
        })
    }
}

fn udp_priority(priority: WirePriority) -> UdpPriority {
    match priority {
        WirePriority::High => UdpPriority::High,
        WirePriority::Regular => UdpPriority::Regular,
    }
}

async fn run_monad_udp(monad_udp: MonadUdp, mut link: TransportLink) {
    let MonadUdp {
        mut socket,
        _dataplane,
    } = monad_udp;
    loop {
        tokio::select! {
            received = socket.recv() => {
                let RecvUdpMsg { src_addr, payload, .. } = received;
                if payload.len() > UDP_SEG_LEN {
                    tracing::debug!(from = %src_addr, "oversized datagram");
                    continue;
                }
                let inbound = Inbound {
                    sender: src_addr,
                    message: payload,
                };
                if !link.send(inbound) {
                    return;
                }
            }
            outbound = link.recv() => {
                let Some(Outbound { to, message, qos }) = outbound else {
                    return;
                };
                // one datagram: the stride is its length
                let stride = message.len() as u16;
                let msgs = vec![(to, message)];
                let unicast = UnicastMsg { msgs, stride };
                socket.write_unicast_with_priority(unicast, udp_priority(qos));
            }
        }
    }
}
