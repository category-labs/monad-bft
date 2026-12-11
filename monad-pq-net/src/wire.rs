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

//! The wire form of an app message and the frame that carries it. The frame
//! is the one of monad-mcp-node's udp transport, so the rpc's `mcp-tx` and
//! the rpc send Tx frames unchanged: sender node id (8 bytes, little
//! endian), kind (1 byte), payload; one frame per datagram, a fragment of a
//! larger message included.
//!
//! Kinds: 1 Cadence, 2 Chunk (one 1440-byte v2 chunk packet), 3 Pull, 4 Tx,
//! 5 ChainSync, 6 StateSync, 7 Fragment, 8 SignedHeader. Kinds 1 to 4 are
//! mcp's, byte-identical for a message that fits one frame. deviation
//! (F-pq-kinds): mcp's kind 5 is its SignedHeader; pq keeps 5 and 6 for
//! Chain Sync and State Sync, so its SignedHeader is 8, and mcp has no 6 to 8.
//!
//! deviation(F-pq-datagram): a message over [`MAX_FRAME_LEN`] (a ML-DSA vote
//! of 2420 B, a leanSig signed header, a `ProposalResp`) is split into
//! frames of kind 7, a [`Fragment`], and reassembled by the receiving
//! transport. The rpc never sends kind 7.

use std::{convert::Infallible, fmt::Debug};

use alloy_rlp::{Decodable, Encodable};
use bytes::{BufMut, Bytes, BytesMut};
use monad_mcp_da::stub::MalformedPacket;
use monad_mcp_ledger::TxError;
use monad_pq_api::{
    NodeId, Tx,
    da::{Dissemination, SignedHeaderMsg},
    network::AppMessage,
};

// the packet kinds of the frame header
pub const CADENCE: u8 = 1;
pub const CHUNK: u8 = 2;
pub const PULL: u8 = 3;
pub const TX: u8 = 4;
pub const CHAIN_SYNC: u8 = 5;
pub const STATE_SYNC: u8 = 6;
pub const FRAGMENT: u8 = 7;
pub const SIGNED_HEADER: u8 = 8;

const SENDER_LEN: usize = 8;
pub const HEADER_LEN: usize = SENDER_LEN + 1;

// MTU 1500 less the IPv4 and UDP headers
pub const MAX_FRAME_LEN: usize = 1500 - 20 - 8;

// msg_id (8), index (2), count (2), inner kind (1)
const FRAGMENT_FIELDS_LEN: usize = 13;
// every fragment but the last of a message carries exactly this many bytes
pub const FRAGMENT_PAYLOAD_LEN: usize = MAX_FRAME_LEN - HEADER_LEN - FRAGMENT_FIELDS_LEN;
// bounds of a fragmented message
pub const MAX_MESSAGE_LEN: usize = 64 * 1024;
pub const MAX_FRAGMENTS: usize = MAX_MESSAGE_LEN.div_ceil(FRAGMENT_PAYLOAD_LEN);

// Whether a wire message can cross the transport, in one frame or
// fragmented: one that cannot is dropped there, so there is no point in
// repeating it.
pub trait Datagram {
    fn fits(&self) -> bool;
}

impl Datagram for WireMessage {
    fn fits(&self) -> bool {
        self.payload().len() <= MAX_MESSAGE_LEN
    }
}

impl<C> Datagram for AppMessage<C> {
    fn fits(&self) -> bool {
        true
    }
}

// A form of M on the wire. One message can need several wire messages.
pub trait Wire<M>: Clone + PartialEq + Sized + Datagram {
    type Malformed: Debug;

    fn to_wire(message: &M) -> impl Iterator<Item = Self>;

    fn from_wire(wire: Self) -> Result<M, Self::Malformed>;
}

// the app message of the transport: the kind is a field of the frame header
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum WireMessage {
    Cadence(Bytes),
    // a signed header in the v2 layout of DA
    SignedHeader(Bytes),
    // one chunk packet in the v2 layout of DA
    Chunk(Bytes),
    Pull(Bytes),
    Tx(Bytes),
    ChainSync(Bytes),
    StateSync(Bytes),
}

impl WireMessage {
    pub fn kind(&self) -> u8 {
        match self {
            Self::Cadence(_) => CADENCE,
            Self::SignedHeader(_) => SIGNED_HEADER,
            Self::Chunk(_) => CHUNK,
            Self::Pull(_) => PULL,
            Self::Tx(_) => TX,
            Self::ChainSync(_) => CHAIN_SYNC,
            Self::StateSync(_) => STATE_SYNC,
        }
    }

    pub fn payload(&self) -> &Bytes {
        match self {
            Self::Cadence(payload)
            | Self::SignedHeader(payload)
            | Self::Chunk(payload)
            | Self::Pull(payload)
            | Self::Tx(payload)
            | Self::ChainSync(payload)
            | Self::StateSync(payload) => payload,
        }
    }

    // None for an unknown kind
    pub fn from_parts(kind: u8, payload: Bytes) -> Option<Self> {
        let message = match kind {
            CADENCE => Self::Cadence(payload),
            SIGNED_HEADER => Self::SignedHeader(payload),
            CHUNK => Self::Chunk(payload),
            PULL => Self::Pull(payload),
            TX => Self::Tx(payload),
            CHAIN_SYNC => Self::ChainSync(payload),
            STATE_SYNC => Self::StateSync(payload),
            _ => return None,
        };
        Some(message)
    }
}

pub fn encode_frame(sender: NodeId, message: &WireMessage) -> Bytes {
    let payload = message.payload();
    let mut frame = BytesMut::with_capacity(HEADER_LEN + payload.len());
    frame.put_u64_le(u64::from(sender));
    frame.put_u8(message.kind());
    frame.put_slice(payload);
    frame.freeze()
}

// None for a frame without a header or of an unknown kind. The length is not
// bounded here: the receiver bounds its datagram.
pub fn decode_frame(frame: &[u8]) -> Option<(NodeId, WireMessage)> {
    let (sender, rest) = frame.split_first_chunk::<SENDER_LEN>()?;
    let (kind, payload) = rest.split_first()?;
    let sender = NodeId::dummy(u64::from_le_bytes(*sender));
    let message = WireMessage::from_parts(*kind, Bytes::copy_from_slice(payload))?;
    Some((sender, message))
}

// a piece of a message that does not fit one frame
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Fragment {
    // tells the fragments of one sender's messages apart
    pub msg_id: u64,
    pub index: u16,
    pub count: u16,
    // the kind of the whole message
    pub inner_kind: u8,
    pub bytes: Bytes,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Frame {
    Message(WireMessage),
    Fragment(Fragment),
}

// None for a frame without a header or fields, or of an unknown kind
pub fn decode_any_frame(frame: &[u8]) -> Option<(NodeId, Frame)> {
    let (sender, rest) = frame.split_first_chunk::<SENDER_LEN>()?;
    let (kind, payload) = rest.split_first()?;
    let sender = NodeId::dummy(u64::from_le_bytes(*sender));
    if *kind != FRAGMENT {
        let message = WireMessage::from_parts(*kind, Bytes::copy_from_slice(payload))?;
        return Some((sender, Frame::Message(message)));
    }
    let (msg_id, payload) = payload.split_first_chunk::<8>()?;
    let (index, payload) = payload.split_first_chunk::<2>()?;
    let (count, payload) = payload.split_first_chunk::<2>()?;
    let (inner_kind, bytes) = payload.split_first()?;
    let fragment = Fragment {
        msg_id: u64::from_le_bytes(*msg_id),
        index: u16::from_le_bytes(*index),
        count: u16::from_le_bytes(*count),
        inner_kind: *inner_kind,
        bytes: Bytes::copy_from_slice(bytes),
    };
    Some((sender, Frame::Fragment(fragment)))
}

// The frames of a message: one frame, byte-identical to `encode_frame`, if it
// fits, else fragments. None if it is over MAX_MESSAGE_LEN.
pub fn frames_of(sender: NodeId, msg_id: u64, message: &WireMessage) -> Option<Vec<Bytes>> {
    let frame = encode_frame(sender, message);
    if frame.len() <= MAX_FRAME_LEN {
        return Some(vec![frame]);
    }
    let payload = message.payload();
    if payload.len() > MAX_MESSAGE_LEN {
        return None;
    }
    let count = payload.len().div_ceil(FRAGMENT_PAYLOAD_LEN);
    let mut frames = Vec::with_capacity(count);
    for (index, piece) in payload.chunks(FRAGMENT_PAYLOAD_LEN).enumerate() {
        let mut frame = BytesMut::with_capacity(HEADER_LEN + FRAGMENT_FIELDS_LEN + piece.len());
        frame.put_u64_le(u64::from(sender));
        frame.put_u8(FRAGMENT);
        frame.put_u64_le(msg_id);
        frame.put_u16_le(index as u16);
        frame.put_u16_le(count as u16);
        frame.put_u8(message.kind());
        frame.put_slice(piece);
        frames.push(frame.freeze());
    }
    Some(frames)
}

#[derive(Debug)]
pub enum Malformed {
    Cadence(alloy_rlp::Error),
    SignedHeader(MalformedPacket),
    Chunk(MalformedPacket),
    Pull(alloy_rlp::Error),
    Tx(TxError),
    ChainSync(alloy_rlp::Error),
    StateSync(alloy_rlp::Error),
}

// rlp, except a signed header and a chunk (the v2 layout of DA). A dissemination
// is one packet per chunk; a received packet is a one-chunk dissemination.
impl<C> Wire<AppMessage<C>> for WireMessage
where
    C: Encodable + Decodable,
{
    type Malformed = Malformed;

    fn to_wire(message: &AppMessage<C>) -> impl Iterator<Item = Self> {
        let (one, packets) = match message {
            AppMessage::Cadence(message) => {
                let bytes = alloy_rlp::encode(message).into();
                (Some(Self::Cadence(bytes)), Vec::new())
            }
            AppMessage::SignedHeader(message) => {
                (Some(Self::SignedHeader(message.write())), Vec::new())
            }
            AppMessage::Chunk(dissemination) => (None, dissemination.write()),
            AppMessage::Pull(pull) => {
                let bytes = alloy_rlp::encode(pull).into();
                (Some(Self::Pull(bytes)), Vec::new())
            }
            AppMessage::Tx(tx) => (Some(Self::Tx(tx.to_rlp())), Vec::new()),
            AppMessage::ChainSync(message) => {
                let bytes = alloy_rlp::encode(message).into();
                (Some(Self::ChainSync(bytes)), Vec::new())
            }
            AppMessage::StateSync(message) => {
                let bytes = alloy_rlp::encode(message).into();
                (Some(Self::StateSync(bytes)), Vec::new())
            }
        };
        one.into_iter().chain(packets.into_iter().map(Self::Chunk))
    }

    fn from_wire(wire: Self) -> Result<AppMessage<C>, Malformed> {
        let message = match wire {
            Self::Cadence(bytes) => {
                let message = alloy_rlp::decode_exact(&bytes).map_err(Malformed::Cadence)?;
                AppMessage::Cadence(message)
            }
            Self::SignedHeader(bytes) => {
                let message = SignedHeaderMsg::read(bytes).map_err(Malformed::SignedHeader)?;
                AppMessage::SignedHeader(message)
            }
            Self::Chunk(bytes) => {
                let dissemination = Dissemination::read(bytes).map_err(Malformed::Chunk)?;
                AppMessage::Chunk(dissemination)
            }
            Self::Pull(bytes) => {
                let pull = alloy_rlp::decode_exact(&bytes).map_err(Malformed::Pull)?;
                AppMessage::Pull(pull)
            }
            Self::Tx(bytes) => {
                let tx = Tx::decode_exact(&bytes).map_err(Malformed::Tx)?;
                AppMessage::Tx(tx)
            }
            Self::ChainSync(bytes) => {
                let message = alloy_rlp::decode_exact(&bytes).map_err(Malformed::ChainSync)?;
                AppMessage::ChainSync(message)
            }
            Self::StateSync(bytes) => {
                let message = alloy_rlp::decode_exact(&bytes).map_err(Malformed::StateSync)?;
                AppMessage::StateSync(message)
            }
        };
        Ok(message)
    }
}

// a node whose wire form is the typed message does no ser/de. deviation
// (F-wire-bounds): dedup in the repeater needs C: PartialEq.
impl<C: Clone + PartialEq> Wire<AppMessage<C>> for AppMessage<C> {
    type Malformed = Infallible;

    fn to_wire(message: &AppMessage<C>) -> impl Iterator<Item = Self> {
        std::iter::once(message.clone())
    }

    fn from_wire(wire: Self) -> Result<AppMessage<C>, Infallible> {
        Ok(wire)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use alloy_rlp::Decodable as _;
    use monad_mcp_da::stub::ChunksSubset;
    use monad_pq_api::{
        Lane, ProposalId, ProposalScope, Slot,
        chain_sync::{ChainHash, ChainSyncMessage, ChainVote},
        da::{Pull, Scheme},
        ledger::{ExecState, ExecStateData, StateRoot},
        state_sync::{StateSyncMessage, StateSyncResponse},
    };

    use super::*;
    use crate::test_util::{Dummy, dissemination, node, signed_header, tx};

    type Msg = AppMessage<Dummy>;

    // a v2 chunk packet fills one udp segment
    const CHUNK_PACKET_LEN: usize = 1440;

    // the messages of the wire kinds that are one wire message
    fn pid() -> ProposalId {
        let bytes = alloy_rlp::encode([3u8; 32]);
        ProposalId::decode(&mut bytes.as_slice()).expect("32 bytes")
    }

    fn pull() -> Pull {
        Pull {
            scope: ProposalScope::new(Slot(5), Lane::new_unchecked(1)),
            pid: pid(),
            signed_header: true,
            mine: ChunksSubset::All,
            yours: ChunksSubset::Narrowed(BTreeSet::from([2, 9, 300])),
        }
    }

    fn one_wire_messages() -> Vec<(u8, Msg)> {
        let vote = ChainVote {
            cap: Slot(8),
            chain_hash: ChainHash([1; 32]),
        };
        let state = ExecState {
            slot: Slot(7),
            state_root: StateRoot([2; 32]),
            chain_hash: ChainHash([1; 32]),
        };
        let response = StateSyncResponse {
            data: ExecStateData { state },
        };
        let scope = ProposalScope::new(Slot(5), Lane::new_unchecked(1));
        vec![
            (CADENCE, AppMessage::Cadence(Dummy { value: 77 })),
            (PULL, AppMessage::Pull(pull())),
            (
                SIGNED_HEADER,
                AppMessage::SignedHeader(signed_header(Scheme::D33Secp)),
            ),
            (
                SIGNED_HEADER,
                AppMessage::SignedHeader(signed_header(Scheme::D33LeanSig)),
            ),
            (TX, AppMessage::Tx(tx(3))),
            (
                CHAIN_SYNC,
                AppMessage::ChainSync(ChainSyncMessage::ChainVote(vote)),
            ),
            (
                CHAIN_SYNC,
                AppMessage::ChainSync(ChainSyncMessage::MetablockReq {
                    slots: Slot(1)..Slot(9),
                }),
            ),
            (
                STATE_SYNC,
                AppMessage::StateSync(StateSyncMessage::StateResp(response)),
            ),
            (
                CHAIN_SYNC,
                AppMessage::ChainSync(ChainSyncMessage::ProposalReq { scope, pid: pid() }),
            ),
        ]
    }

    fn roundtrip(message: &Msg) -> Msg {
        let wires: Vec<WireMessage> = WireMessage::to_wire(message).collect();
        assert_eq!(wires.len(), 1);
        let frame = encode_frame(node(7), &wires[0]);
        let (sender, wire) = decode_frame(&frame).expect("a frame");
        assert_eq!(sender, node(7));
        assert_eq!(wire, wires[0]);
        WireMessage::from_wire(wire).expect("decodes")
    }

    #[test]
    fn every_kind_survives_the_frame() {
        for (kind, message) in one_wire_messages() {
            let wires: Vec<WireMessage> = WireMessage::to_wire(&message).collect();
            assert_eq!(wires[0].kind(), kind);
            assert_eq!(roundtrip(&message), message);
        }
    }

    #[test]
    fn a_dissemination_crosses_as_one_frame_per_chunk() {
        let dissemination = dissemination(3000);
        assert!(dissemination.chunks.len() > 1);
        let message: Msg = AppMessage::Chunk(dissemination.clone());
        let wires: Vec<WireMessage> = WireMessage::to_wire(&message).collect();
        assert_eq!(wires.len(), dissemination.chunks.len());

        for (wire, chunk) in wires.into_iter().zip(&dissemination.chunks) {
            assert_eq!(wire.kind(), CHUNK);
            let frame = encode_frame(node(2), &wire);
            assert_eq!(frame.len(), HEADER_LEN + CHUNK_PACKET_LEN);
            assert!(frame.len() <= MAX_FRAME_LEN);
            let (_, packet) = decode_frame(&frame).expect("a frame");
            let received = <WireMessage as Wire<Msg>>::from_wire(packet).expect("a packet");
            let single = Dissemination {
                header: dissemination.header.clone(),
                chunks: vec![chunk.clone()],
            };
            assert_eq!(received, AppMessage::Chunk(single));
        }
    }

    // a leanSig header needs fragments (the transport tests reassemble one)
    #[test]
    fn a_secp_signed_header_fits_a_frame_and_a_leansig_one_does_not() {
        let frame_of = |scheme| {
            let message: Msg = AppMessage::SignedHeader(signed_header(scheme));
            let wires: Vec<WireMessage> = WireMessage::to_wire(&message).collect();
            assert_eq!(wires.len(), 1);
            encode_frame(node(2), &wires[0]).len()
        };
        assert!(frame_of(Scheme::D33Secp) <= MAX_FRAME_LEN);
        assert!(frame_of(Scheme::D33LeanSig) > MAX_FRAME_LEN);
    }

    #[test]
    fn the_in_memory_form_is_the_message() {
        let message: Msg = AppMessage::Tx(tx(1));
        let wires: Vec<Msg> = Msg::to_wire(&message).collect();
        assert_eq!(wires, vec![message.clone()]);
        assert_eq!(Msg::from_wire(message.clone()), Ok(message));
    }

    #[test]
    fn malformed_payloads_are_errors() {
        let junk = Bytes::from_static(b"junk");
        for wire in [
            WireMessage::Cadence(junk.clone()),
            WireMessage::SignedHeader(junk.clone()),
            WireMessage::Chunk(junk.clone()),
            WireMessage::Pull(junk.clone()),
            WireMessage::Tx(junk.clone()),
            WireMessage::ChainSync(junk.clone()),
            WireMessage::StateSync(junk),
        ] {
            let decoded = <WireMessage as Wire<Msg>>::from_wire(wire.clone());
            let kind = match decoded {
                Err(Malformed::Cadence(_)) => CADENCE,
                Err(Malformed::SignedHeader(_)) => SIGNED_HEADER,
                Err(Malformed::Chunk(_)) => CHUNK,
                Err(Malformed::Pull(_)) => PULL,
                Err(Malformed::Tx(_)) => TX,
                Err(Malformed::ChainSync(_)) => CHAIN_SYNC,
                Err(Malformed::StateSync(_)) => STATE_SYNC,
                Ok(_) => panic!("{wire:?} decoded"),
            };
            assert_eq!(kind, wire.kind(), "{wire:?}");
        }
        // a DA packet of the right length but a bad version is malformed
        let mut chunk = dissemination(3000).write()[0].to_vec();
        // v2: the version byte follows scheme (1) and data_1 (64)
        chunk[65] = 0xff;
        let decoded = <WireMessage as Wire<Msg>>::from_wire(WireMessage::Chunk(chunk.into()));
        assert!(matches!(
            decoded,
            Err(Malformed::Chunk(MalformedPacket::UnknownVersion(0xff)))
        ));
        let mut header = signed_header(Scheme::D33LeanSig).write().to_vec();
        header.truncate(header.len() - 1);
        let decoded =
            <WireMessage as Wire<Msg>>::from_wire(WireMessage::SignedHeader(header.into()));
        assert!(matches!(decoded, Err(Malformed::SignedHeader(_))));
        // a trailing byte is an error too
        let mut tx = tx(1).to_rlp().to_vec();
        tx.push(0);
        let decoded = <WireMessage as Wire<Msg>>::from_wire(WireMessage::Tx(tx.into()));
        assert!(decoded.is_err());
    }

    #[test]
    fn frames_are_malformed_without_a_header_or_with_an_unknown_kind() {
        let message = WireMessage::Cadence(Bytes::from_static(b"hello"));
        let frame = encode_frame(node(7), &message);
        assert_eq!(frame.len(), HEADER_LEN + 5);
        assert_eq!(&frame[..8], &7u64.to_le_bytes());
        assert_eq!(frame[8], CADENCE);

        for kind in [0u8, 7, 9, 255] {
            let mut bad = frame.to_vec();
            bad[8] = kind;
            assert!(decode_frame(&bad).is_none(), "kind {kind}");
        }
        assert!(decode_frame(&frame[..HEADER_LEN - 1]).is_none());
        // an empty payload is a frame
        assert!(decode_frame(&frame[..HEADER_LEN]).is_some());
    }

    // the frames of the rpc and of mcp-tx, made by the mcp transport
    #[test]
    fn an_mcp_tx_frame_decodes_as_a_tx() {
        use monad_mcp_node::{
            common::NodeId as McpNodeId, network::WireAppMessage,
            transport::udp::encode_frame as mcp_frame,
        };

        let tx = tx(9);
        let frame = mcp_frame(McpNodeId::dummy(4), &WireAppMessage::Tx(tx.to_rlp()));

        let (sender, wire) = decode_frame(&frame).expect("a frame");
        assert_eq!(sender, node(4));
        let message = <WireMessage as Wire<Msg>>::from_wire(wire).expect("a tx");
        assert_eq!(message, AppMessage::Tx(tx.clone()));
        // and the other way: our frame has the bytes of theirs
        let ours = encode_frame(node(4), &WireMessage::Tx(tx.to_rlp()));
        assert_eq!(ours, frame);
    }

    #[test]
    fn a_vote_with_a_pq_signature_would_not_fit_a_frame() {
        // ML-DSA-44 signatures are 2420 bytes
        let vote = WireMessage::Cadence(Bytes::from(vec![0; 2420]));
        assert!(encode_frame(node(1), &vote).len() > MAX_FRAME_LEN);
    }
}
