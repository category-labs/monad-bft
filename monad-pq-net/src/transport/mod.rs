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

//! What carries the wire messages between nodes. A message goes down
//! through three layers, each with its own address:
//!
//! - the transport takes a wire message for node ids. A chunk fills one
//!   datagram. Every other message is fragmented (leanudp).
//! - the sessions ([`sessions`]) take a tagged payload for one node id, and
//!   give an encrypted datagram for a socket address. An inbound datagram
//!   gets the node id of its session, so every message that the node sees is
//!   from a peer that the peer table names.
//! - the dataplane ([`dataplane`]) moves datagrams. It is the only layer
//!   that does IO.
//!
//! deviation(F-transport-unused): `TransportOutput::LinkLatency` is never
//! produced; this transport measures nothing. Peer Discovery has no
//! `AppMessage` variant and no path to the transport (F-disc-path): the peer
//! table arrives only as `TransportInput::Peers`.

pub mod dataplane;
pub mod sessions;

use std::{future::pending, time::Instant};

use bytes::{Bytes, BytesMut};
use monad_leanudp::{DecodeOutcome, Decoder, Encoder, FragmentPolicy, IdentityScore, SystemClock};
use monad_mcp_common::stub::TransportKeyPair;
use monad_pq_api::{
    Inbound, NodeId, Outbound,
    network::{WireInbound, WireOutbound},
    transport::{PeerTable, TransportInput, TransportOutput},
};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tracing::Span;
use zerocopy::IntoBytes as _;

pub use self::sessions::{MAX_DATAGRAM_PAYLOAD_LEN, UDP_SEG_LEN};
use self::{
    dataplane::{DataplaneHandle, DataplaneOutput, DataplaneVariant},
    sessions::{AuthenticatedSessions, Tagged},
};
use crate::wire::{WireAppTag, WireMessage};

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
type NodeLink = Link<TransportInput<WireMessage>, TransportOutput<WireMessage>>;

#[derive(Clone)]
pub struct NetworkConfig {
    // the UDP port of the transport
    pub port: u16,
    pub dataplane_variant: DataplaneVariant,
    // the uplink of the host, for a dataplane that paces
    pub uplink_mbps: u64,
    // opaque to the transport: only leanudp and the sessions read them
    pub leanudp_config: monad_leanudp::Config,
    pub wireauth_config: monad_wireauth::Config,
}

impl NetworkConfig {
    pub fn new(port: u16) -> Self {
        Self {
            port,
            dataplane_variant: DataplaneVariant::default(),
            uplink_mbps: 1_000,
            leanudp_config: monad_leanudp::Config::default(),
            wireauth_config: monad_wireauth::Config::default(),
        }
    }
}

// Each peer of the table has a reassembly pool of its own. No other sender
// is preferred: a policy by node id comes with the first reason for one.
struct Regular;

impl IdentityScore for Regular {
    type Identity = NodeId;

    fn score(&self, _node: &NodeId) -> FragmentPolicy {
        FragmentPolicy::Regular
    }
}

pub struct Transport {
    me: NodeId,
    sessions: AuthenticatedSessions,
    // the nodes that have a session, as last told
    peers: PeerTable,
    encoder: Encoder,
    decoder: Decoder<NodeId, Regular, SystemClock>,
    // a longer message is dropped here: the receiver would drop it
    max_message_len: usize,
    dataplane: DataplaneHandle,
}

impl Transport {
    pub fn new(key: &TransportKeyPair, config: &NetworkConfig, dataplane: DataplaneHandle) -> Self {
        let sessions = AuthenticatedSessions::new(key, config.wireauth_config.clone());
        // a fragment with its header fills the datagram of a session
        let mut leanudp = config.leanudp_config.clone();
        leanudp.max_fragment_payload = MAX_DATAGRAM_PAYLOAD_LEN;
        let max_message_size = leanudp.max_message_size;
        let (encoder, decoder) = leanudp.build(Regular);
        let max_message_len = max_message_size.min(encoder.max_payload_size());
        Self {
            me: key.node_id(),
            sessions,
            peers: PeerTable::default(),
            encoder,
            decoder,
            max_message_len,
            dataplane,
        }
    }

    fn handle(&mut self, input: TransportInput<WireMessage>) {
        match input {
            TransportInput::ToWire(outbound) => self.send(outbound),
            TransportInput::Peers(peers) => self.set_peers(peers),
            // the peer table is the allow list
            TransportInput::Epoch(_) => {}
        }
    }

    // A new node or a new address gets a session, and a node that left the
    // table loses its session.
    fn set_peers(&mut self, peers: PeerTable) {
        let known = self.peers.iter().map(|(node, _)| *node);
        let removed: Vec<NodeId> = known.filter(|node| peers.get(node).is_none()).collect();
        for node in removed {
            self.sessions.disconnect(node);
        }
        let me = self.me;
        let others = || peers.iter().filter(move |(node, _)| **node != me);
        for (node, record) in others() {
            self.sessions.connect(*node, record.address);
        }
        self.decoder
            .set_dedicated_identities(others().map(|(node, _)| *node));
        self.peers = peers;
    }

    fn send(&mut self, outbound: WireOutbound<WireMessage>) {
        let Outbound { to, message, qos } = outbound;
        let tag = message.tag();
        let Some(payloads) = self.datagram_payloads(message) else {
            return;
        };
        for node in to {
            if node == self.me {
                continue;
            }
            if self.peers.get(&node).is_none() {
                tracing::debug!(to = ?node, "unknown recipient");
                continue;
            }
            for payload in &payloads {
                let payload = payload.clone();
                let message = Tagged { tag, payload };
                let to = node;
                self.sessions.send(Outbound { to, message, qos });
            }
        }
    }

    // The payload of each datagram of a message: a chunk as it is, another
    // message as its fragments. None, logged, for a message that is too long.
    fn datagram_payloads(&mut self, message: WireMessage) -> Option<Vec<Bytes>> {
        let (tag, len) = (message.tag(), message.payload().len());
        let limit = match tag {
            WireAppTag::Chunk => MAX_DATAGRAM_PAYLOAD_LEN,
            _ => self.max_message_len,
        };
        if len > limit {
            tracing::warn!(?tag, len, limit, "message exceeds the maximum, dropped");
            return None;
        }
        let payload = message.into_payload();
        if tag == WireAppTag::Chunk {
            return Some(vec![payload]);
        }
        let fragments = self.encoder.fragment(payload).ok()?;
        let payloads = fragments.map(|(header, data)| {
            let mut fragment = BytesMut::with_capacity(header.as_bytes().len() + data.len());
            fragment.extend_from_slice(header.as_bytes());
            fragment.extend_from_slice(&data);
            fragment.freeze()
        });
        Some(payloads.collect())
    }

    // The message that a datagram completes, from the node of its session.
    fn receive(&mut self, datagram: DataplaneOutput) -> Option<WireInbound<WireMessage>> {
        let Inbound { sender, message } = self.sessions.recv(datagram)?;
        let Tagged { tag, payload } = message;
        if tag == WireAppTag::Chunk {
            let message = WireMessage::from_parts(tag, payload);
            return Some(Inbound { sender, message });
        }
        match self.decoder.decode(sender, payload) {
            Ok(DecodeOutcome::Complete(payload)) => {
                let message = WireMessage::from_parts(tag, payload);
                Some(Inbound { sender, message })
            }
            Ok(DecodeOutcome::Pending) => None,
            Err(error) => {
                tracing::debug!(?sender, ?tag, %error, "fragment refused");
                None
            }
        }
    }

    // until the node or the dataplane is gone
    async fn run(mut self, mut node: NodeLink) {
        loop {
            tokio::select! {
                input = node.recv() => {
                    let Some(input) = input else {
                        return;
                    };
                    self.handle(input);
                }
                datagram = self.dataplane.recv() => {
                    let Some(datagram) = datagram else {
                        return;
                    };
                    if let Some(inbound) = self.receive(datagram) {
                        node.send(TransportOutput::FromWire(inbound));
                    }
                }
                () = sleep_until_due(self.sessions.next_due()) => self.sessions.handle_due(),
            }
            while let Some(datagram) = self.sessions.poll_datagram() {
                self.dataplane.send(datagram);
            }
        }
    }
}

// Starts the loop of the transport in a task. The task ends when the handle
// is dropped, and the dataplane with it.
pub fn spawn(transport: Transport) -> TransportHandle {
    use tracing::Instrument as _;

    let (handle, link) = Link::pair();
    tokio::spawn(transport.run(link).instrument(Span::current()));
    handle
}

// pends forever while no timer is armed
async fn sleep_until_due(due: Option<Instant>) {
    let Some(due) = due else {
        return pending().await;
    };
    tokio::time::sleep_until(due.into()).await
}

#[cfg(test)]
mod tests;
