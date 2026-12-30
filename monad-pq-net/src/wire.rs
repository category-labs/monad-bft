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

//! The wire form of an app message: its bytes and its tag. The transport
//! sends the tag as the protocol byte of the session, so no frame of this
//! crate goes around the bytes.
//!
//! deviation(F-pq-datagram): a message over one datagram (a ML-DSA vote of
//! 2420 B, a leanSig signed header, a `ProposalResp`) is fragmented by the
//! transport. A chunk is never fragmented: a v2 chunk packet fills one
//! datagram.

use std::{convert::Infallible, fmt::Debug};

use alloy_rlp::{Decodable, Encodable};
use bytes::Bytes;
use monad_mcp_da::stub::MalformedPacket;
use monad_pq_api::{
    da::{Dissemination, SignedHeaderMsg},
    network::AppMessage,
};

use crate::transport::MAX_DATAGRAM_PAYLOAD_LEN;

// The case of a wire message, in one byte.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum WireAppTag {
    // 0 is the legacy value of the session protocol
    Cadence = 1,
    Chunk = 2,
    SignedHeader = 3,
    ChunkPull = 4,
    ChainSync = 5,
    StateSync = 6,
}

impl From<WireAppTag> for u8 {
    fn from(tag: WireAppTag) -> Self {
        tag as u8
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct UnknownTag(pub u8);

impl TryFrom<u8> for WireAppTag {
    type Error = UnknownTag;

    fn try_from(byte: u8) -> Result<Self, UnknownTag> {
        let tag = match byte {
            1 => Self::Cadence,
            2 => Self::Chunk,
            3 => Self::SignedHeader,
            4 => Self::ChunkPull,
            5 => Self::ChainSync,
            6 => Self::StateSync,
            _ => return Err(UnknownTag(byte)),
        };
        Ok(tag)
    }
}

// the longest message the transport fragments: the receiver drops a longer one
pub const MAX_MESSAGE_LEN: usize = 512 * 1024;

// Whether a wire message can cross the transport, in one datagram or
// fragmented: one that cannot is dropped there, so there is no point in
// repeating it.
pub trait Fits {
    fn fits(&self) -> bool;
}

impl Fits for WireMessage {
    fn fits(&self) -> bool {
        let limit = match self {
            Self::Chunk(_) => MAX_DATAGRAM_PAYLOAD_LEN,
            _ => MAX_MESSAGE_LEN,
        };
        self.payload().len() <= limit
    }
}

impl<C> Fits for AppMessage<C> {
    fn fits(&self) -> bool {
        true
    }
}

// A form of M on the wire. One message can need several wire messages.
pub trait Wire<M>: Clone + PartialEq + Sized + Fits {
    type Malformed: Debug;

    fn to_wire(message: &M) -> impl Iterator<Item = Self>;

    fn from_wire(wire: Self) -> Result<M, Self::Malformed>;
}

// the app message of the transport: its case is the tag
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum WireMessage {
    Cadence(Bytes),
    // a signed header in the v2 layout of DA
    SignedHeader(Bytes),
    // one chunk packet in the v2 layout of DA
    Chunk(Bytes),
    Pull(Bytes),
    ChainSync(Bytes),
    StateSync(Bytes),
}

impl WireMessage {
    pub fn tag(&self) -> WireAppTag {
        match self {
            Self::Cadence(_) => WireAppTag::Cadence,
            Self::SignedHeader(_) => WireAppTag::SignedHeader,
            Self::Chunk(_) => WireAppTag::Chunk,
            Self::Pull(_) => WireAppTag::ChunkPull,
            Self::ChainSync(_) => WireAppTag::ChainSync,
            Self::StateSync(_) => WireAppTag::StateSync,
        }
    }

    pub fn payload(&self) -> &Bytes {
        match self {
            Self::Cadence(payload)
            | Self::SignedHeader(payload)
            | Self::Chunk(payload)
            | Self::Pull(payload)
            | Self::ChainSync(payload)
            | Self::StateSync(payload) => payload,
        }
    }

    pub fn into_payload(self) -> Bytes {
        match self {
            Self::Cadence(payload)
            | Self::SignedHeader(payload)
            | Self::Chunk(payload)
            | Self::Pull(payload)
            | Self::ChainSync(payload)
            | Self::StateSync(payload) => payload,
        }
    }

    pub fn from_parts(tag: WireAppTag, payload: Bytes) -> Self {
        match tag {
            WireAppTag::Cadence => Self::Cadence(payload),
            WireAppTag::SignedHeader => Self::SignedHeader(payload),
            WireAppTag::Chunk => Self::Chunk(payload),
            WireAppTag::ChunkPull => Self::Pull(payload),
            WireAppTag::ChainSync => Self::ChainSync(payload),
            WireAppTag::StateSync => Self::StateSync(payload),
        }
    }
}

#[derive(Debug)]
pub enum Malformed {
    Cadence(alloy_rlp::Error),
    SignedHeader(MalformedPacket),
    Chunk(MalformedPacket),
    Pull(alloy_rlp::Error),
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
        chain_sync::{ChainHash, ChainPrefix, ChainSyncMessage, ChainVote},
        da::{Pull, Scheme},
        ledger::{ExecState, ExecStateData, StateRoot},
        state_sync::{StateSyncMessage, StateSyncResponse},
    };

    use super::*;
    use crate::test_util::{Dummy, dissemination, signed_header};

    type Msg = AppMessage<Dummy>;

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

    // the messages that are one wire message, with the tag of each
    fn one_wire_messages() -> Vec<(WireAppTag, Msg)> {
        let vote = ChainVote {
            prefix: ChainPrefix {
                cap: Slot(8),
                hash: ChainHash([1; 32]),
            },
            held_from: Slot(2),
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
            (
                WireAppTag::Cadence,
                AppMessage::Cadence(Dummy { value: 77 }),
            ),
            (WireAppTag::ChunkPull, AppMessage::Pull(pull())),
            (
                WireAppTag::SignedHeader,
                AppMessage::SignedHeader(signed_header(Scheme::D33Secp)),
            ),
            (
                WireAppTag::SignedHeader,
                AppMessage::SignedHeader(signed_header(Scheme::D33LeanSig)),
            ),
            (
                WireAppTag::ChainSync,
                AppMessage::ChainSync(ChainSyncMessage::Vote(vote)),
            ),
            (
                WireAppTag::ChainSync,
                AppMessage::ChainSync(ChainSyncMessage::MetablockReq {
                    slots: Slot(1)..Slot(9),
                }),
            ),
            (
                WireAppTag::StateSync,
                AppMessage::StateSync(StateSyncMessage::StateResp(response)),
            ),
            (
                WireAppTag::ChainSync,
                AppMessage::ChainSync(ChainSyncMessage::ProposalReq { scope, pid: pid() }),
            ),
        ]
    }

    #[test]
    fn every_case_survives_its_tag_and_bytes() {
        for (tag, message) in one_wire_messages() {
            let wires: Vec<WireMessage> = WireMessage::to_wire(&message).collect();
            assert_eq!(wires.len(), 1);
            assert_eq!(wires[0].tag(), tag);
            // what the transport carries: the byte of the tag and the payload
            let byte = u8::from(wires[0].tag());
            let tag = WireAppTag::try_from(byte).expect("a tag");
            let wire = WireMessage::from_parts(tag, wires[0].payload().clone());
            assert_eq!(wire, wires[0]);
            assert_eq!(WireMessage::from_wire(wire).expect("decodes"), message);
        }
    }

    #[test]
    fn a_byte_that_is_no_tag_is_refused() {
        for byte in [0u8, 7, 8, 255] {
            assert_eq!(WireAppTag::try_from(byte), Err(UnknownTag(byte)));
        }
    }

    #[test]
    fn a_dissemination_crosses_as_one_datagram_per_chunk() {
        let dissemination = dissemination(3000);
        assert!(dissemination.chunks.len() > 1);
        let message: Msg = AppMessage::Chunk(dissemination.clone());
        let wires: Vec<WireMessage> = WireMessage::to_wire(&message).collect();
        assert_eq!(wires.len(), dissemination.chunks.len());

        for (wire, chunk) in wires.into_iter().zip(&dissemination.chunks) {
            assert_eq!(wire.tag(), WireAppTag::Chunk);
            // a v2 chunk packet fills the datagram: no byte is left for a header
            assert_eq!(wire.payload().len(), MAX_DATAGRAM_PAYLOAD_LEN);
            assert!(wire.fits());
            let received = <WireMessage as Wire<Msg>>::from_wire(wire).expect("a packet");
            let single = Dissemination {
                header: dissemination.header.clone(),
                chunks: vec![chunk.clone()],
            };
            assert_eq!(received, AppMessage::Chunk(single));
        }
    }

    #[test]
    fn a_chunk_over_one_datagram_does_not_fit_and_another_message_does() {
        let len = MAX_DATAGRAM_PAYLOAD_LEN + 1;
        assert!(!WireMessage::Chunk(Bytes::from(vec![0; len])).fits());
        assert!(WireMessage::Cadence(Bytes::from(vec![0; len])).fits());
        assert!(WireMessage::Cadence(Bytes::from(vec![0; MAX_MESSAGE_LEN])).fits());
        assert!(!WireMessage::Cadence(Bytes::from(vec![0; MAX_MESSAGE_LEN + 1])).fits());
    }

    // a leanSig header needs fragments (the transport tests reassemble one)
    #[test]
    fn a_secp_signed_header_fits_a_datagram_and_a_leansig_one_does_not() {
        let len_of = |scheme| {
            let message: Msg = AppMessage::SignedHeader(signed_header(scheme));
            let wires: Vec<WireMessage> = WireMessage::to_wire(&message).collect();
            assert_eq!(wires.len(), 1);
            wires[0].payload().len()
        };
        assert!(len_of(Scheme::D33Secp) <= MAX_DATAGRAM_PAYLOAD_LEN);
        assert!(len_of(Scheme::D33LeanSig) > MAX_DATAGRAM_PAYLOAD_LEN);
    }

    #[test]
    fn the_in_memory_form_is_the_message() {
        let message: Msg = AppMessage::Cadence(Dummy { value: 1 });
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
            WireMessage::ChainSync(junk.clone()),
            WireMessage::StateSync(junk),
        ] {
            let decoded = <WireMessage as Wire<Msg>>::from_wire(wire.clone());
            let tag = match decoded {
                Err(Malformed::Cadence(_)) => WireAppTag::Cadence,
                Err(Malformed::SignedHeader(_)) => WireAppTag::SignedHeader,
                Err(Malformed::Chunk(_)) => WireAppTag::Chunk,
                Err(Malformed::Pull(_)) => WireAppTag::ChunkPull,
                Err(Malformed::ChainSync(_)) => WireAppTag::ChainSync,
                Err(Malformed::StateSync(_)) => WireAppTag::StateSync,
                Ok(_) => panic!("{wire:?} decoded"),
            };
            assert_eq!(tag, wire.tag(), "{wire:?}");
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
        let mut vote = alloy_rlp::encode(Dummy { value: 1 });
        vote.push(0);
        let decoded = <WireMessage as Wire<Msg>>::from_wire(WireMessage::Cadence(vote.into()));
        assert!(decoded.is_err());
    }
}
