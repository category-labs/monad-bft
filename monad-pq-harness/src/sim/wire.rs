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

use alloy_rlp::Decodable as _;
use bytes::Bytes;
use monad_mcp_node::da;
use monad_pq_api::{
    Inbound, NodeId, Outbound, ProposalScope, Qos, Recipients, Slot, WirePriority,
    cadence::CadenceOutput,
    chain_sync::ChainSyncMessage,
    network::{AppMessage, NetworkInput, NetworkOutput},
    state_sync::StateSyncMessage,
};
use monad_pq_cadence::CadenceWireMsg;
use monad_pq_coda::{CodaMessage, View};
use monad_pq_net::wire::WireMessage;
use monad_pq_node::router::{Effect, Routed, Sink};

// the Cadence message of a wire message, if it is one
pub fn cadence_of(message: &WireMessage) -> Option<CadenceWireMsg> {
    match message {
        WireMessage::Cadence(bytes) => CadenceWireMsg::decode(&mut &bytes[..]).ok(),
        _ => None,
    }
}

pub fn cadence_slot(message: &CadenceWireMsg) -> Slot {
    match message {
        CadenceWireMsg::Vote { slot, .. }
        | CadenceWireMsg::PathVote { slot, .. }
        | CadenceWireMsg::Finalized { slot, .. }
        | CadenceWireMsg::Coda { slot, .. } => *slot,
    }
}

pub fn message_slot(message: &WireMessage) -> Option<Slot> {
    match cadence_of(message) {
        Some(cadence) => Some(cadence_slot(&cadence)),
        None => da_scope(message).map(|scope| scope.slot),
    }
}

pub fn send_cadence<W>(sink: &mut impl Sink<Routed<W>>, to: Vec<NodeId>, message: CadenceWireMsg) {
    let qos = Qos {
        priority: WirePriority::High,
        repeat_until: None,
    };
    let outbound = Outbound {
        to: Recipients::Nodes(to),
        message: AppMessage::Cadence(message),
        qos,
    };
    sink.send(Routed::Network(NetworkInput::Send(outbound)));
}

pub fn inbound_cadence<W>(effect: &Effect<W>) -> Option<(NodeId, &CadenceWireMsg)> {
    match effect {
        Effect::Network(NetworkOutput::Received(Inbound {
            sender,
            message: AppMessage::Cadence(message),
        })) => Some((*sender, message)),
        _ => None,
    }
}

pub fn outbound_cadence<W>(effect: &Effect<W>) -> Option<&CadenceWireMsg> {
    match effect {
        Effect::Cadence(CadenceOutput::Message(outbound)) => Some(&outbound.message),
        _ => None,
    }
}

// the slot and view of a Coda message
pub fn coda_of(message: &WireMessage) -> Option<(Slot, CodaMessage)> {
    match cadence_of(message)? {
        CadenceWireMsg::Coda { slot, message } => Some((slot, message)),
        _ => None,
    }
}

// A vote a validator may send once: (slot, kind, Coda view or 0). Sending
// two different ones under one key is equivocation.
pub type VoteKey = (Slot, &'static str, View);

pub(super) fn vote_key(message: &WireMessage) -> Option<VoteKey> {
    let key = match cadence_of(message)? {
        CadenceWireMsg::Vote { slot, .. } => (slot, "vote", 0),
        CadenceWireMsg::PathVote { slot, .. } => (slot, "path-vote", 0),
        CadenceWireMsg::Finalized { slot, .. } => (slot, "finalized", 0),
        CadenceWireMsg::Coda { slot, message } => match message {
            CodaMessage::Prepare { view, .. } => (slot, "coda-prepare", view),
            CodaMessage::Vote1 { view, .. } => (slot, "coda-vote1", view),
            CodaMessage::Vote2 { view, .. } => (slot, "coda-vote2", view),
            // a validator may echo several values per lane and view
            CodaMessage::Echo { .. } => return None,
        },
    };
    Some(key)
}

// a name per message kind, for meters and drop rules
pub fn wire_kind(message: &WireMessage) -> &'static str {
    match message {
        WireMessage::Cadence(bytes) => match CadenceWireMsg::decode(&mut &bytes[..]) {
            Ok(CadenceWireMsg::Vote { .. }) => "vote",
            Ok(CadenceWireMsg::PathVote { .. }) => "path-vote",
            Ok(CadenceWireMsg::Finalized { .. }) => "finalized",
            Ok(CadenceWireMsg::Coda { message, .. }) => match message {
                CodaMessage::Prepare { .. } => "coda-prepare",
                CodaMessage::Vote1 { .. } => "coda-vote1",
                CodaMessage::Vote2 { .. } => "coda-vote2",
                CodaMessage::Echo { .. } => "coda-echo",
            },
            Err(_) => "cadence-malformed",
        },
        WireMessage::SignedHeader(_) => "da-signed-header",
        WireMessage::Chunk(_) => "da-chunk",
        WireMessage::Pull(_) => "da-pull",
        WireMessage::Tx(_) => "tx",
        WireMessage::ChainSync(bytes) => match ChainSyncMessage::decode(&mut &bytes[..]) {
            Ok(ChainSyncMessage::ChainVote(_)) => "chain-vote",
            Ok(ChainSyncMessage::ProposalReq { .. }) => "proposal-req",
            Ok(ChainSyncMessage::ProposalResp { .. }) => "proposal-resp",
            Ok(ChainSyncMessage::MetablockReq { .. }) => "metablock-req",
            Ok(ChainSyncMessage::MetablockResp { .. }) => "metablock-resp",
            Err(_) => "chain-sync-malformed",
        },
        WireMessage::StateSync(bytes) => match StateSyncMessage::decode(&mut &bytes[..]) {
            Ok(StateSyncMessage::StateVote(_)) => "state-vote",
            Ok(StateSyncMessage::StateReq(_)) => "state-req",
            Ok(StateSyncMessage::StateResp(_)) => "state-resp",
            Err(_) => "state-sync-malformed",
        },
    }
}

#[derive(Clone)]
pub struct SimMessage {
    pub message: WireMessage,
    pub priority: WirePriority,
    pub kind: &'static str,
    // a Cadence message its sender already sent to this recipient (a repeat)
    pub resend: bool,
}

impl SimMessage {
    pub fn new(message: WireMessage, priority: WirePriority) -> Self {
        let kind = wire_kind(&message);
        Self {
            message,
            priority,
            kind,
            resend: false,
        }
    }
}

// a Cadence message as its sender puts it on the wire, to inject
pub fn cadence_message(message: CadenceWireMsg) -> SimMessage {
    let bytes = alloy_rlp::encode(message);
    SimMessage::new(WireMessage::Cadence(bytes.into()), WirePriority::High)
}

// a Chain Sync message on the wire, to inject
pub fn chain_sync_message(message: ChainSyncMessage) -> SimMessage {
    let bytes = alloy_rlp::encode(message);
    SimMessage::new(WireMessage::ChainSync(bytes.into()), WirePriority::High)
}

// what wire size a message has on the network: frame header, IPv4 and UDP
// headers; a hollow chunk costs its d33 chunk, and a hollow signed header
// the largest d33 one
pub fn sim_wire_size(message: &SimMessage) -> usize {
    let payload = match &message.message {
        WireMessage::Chunk(bytes) => da::nominal_chunk_len(bytes),
        WireMessage::SignedHeader(bytes) => da::nominal_signed_header_len(bytes),
        message => message.payload().len(),
    };
    9 + payload + 20 + 8
}

// What a post-quantum vote signature adds to a message of `kind` (see
// `wire_kind`) on the wire: Vote and PathVote carry the node's only
// signatures, and an ML-DSA-44 signature (FIPS 204) has 2420 bytes where the
// stub's RLP has 12. A size model for the uplink: nothing is signed or
// verified with ML-DSA
pub fn ml_dsa_44_surcharge(kind: &str) -> usize {
    const ML_DSA_44_SIGNATURE_LEN: usize = 2420;
    // 13 for a validator index over 127, which the model ignores
    const STUB_SIGNATURE_LEN: usize = 12;
    match kind {
        "vote" | "path-vote" => ML_DSA_44_SIGNATURE_LEN - STUB_SIGNATURE_LEN,
        _ => 0,
    }
}

// the scope of a signed header or a chunk
pub fn da_scope(message: &WireMessage) -> Option<ProposalScope> {
    let frame: &Bytes = match message {
        WireMessage::SignedHeader(frame) => {
            let message = da::SignedHeaderMsg::read(frame.clone()).ok()?;
            return Some(message.signed_header.header.scope);
        }
        WireMessage::Chunk(frame) => frame,
        _ => return None,
    };
    Some(da::Chunk::read(frame.clone()).ok()?.header.scope)
}
