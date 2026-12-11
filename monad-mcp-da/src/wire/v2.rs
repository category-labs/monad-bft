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

//! The v2 frames. A chunk is one frame of FRAME_LEN bytes:
//!
//! scheme(1) slot(8) lane(1) msg_len(3) root(32) chunk_id(2) proof_count(1)
//! zero(17) version(1) proof(32 * proof_count) symbol
//!
//! A signed header message is:
//!
//! scheme(1) slot(8) lane(1) msg_len(3) root(32) zero(20) version(1)
//! signature frontier(32 * nodes)
//!
//! The signature scheme of the header fixes the length of the signature. A
//! leanSig message is longer than FRAME_LEN, so the transport must fragment it.
//!
//! Integers are little-endian. The version byte is where a v1 packet has
//! its version, so a v1 reader rejects both frames.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use monad_mcp_common::spec::ProposalHeader as _;

use super::super::{
    chunk::{ChunkData, WireChunkId},
    scheme::{MerkleFrontier, d33::MAX_MESSAGE_LEN, signature},
    types::{
        Lane, MerkleHash, MerkleRoot, ProposalHeader, ProposalId, ProposalScope,
        ProposalSignatureBytes, Scheme, SignedProposalHeader, Slot,
    },
};
use crate::spec::{DAMerkleRoot as _, ROOT_LEN};

pub const VERSION: u8 = 2;

// a chunk fills one udp segment
pub const FRAME_LEN: usize = 1440;

pub const HASH_LEN: usize = 32;
pub const MSG_LEN_LEN: usize = 3;

// scheme(1) slot(8) lane(1) msg_len(3) root(32)
const HEADER_LEN: usize = 1 + 8 + 1 + MSG_LEN_LEN + ROOT_LEN;
const VERSION_OFFSET: usize = 65;
// what follows the version byte
const BODY_OFFSET: usize = VERSION_OFFSET + 1;
// the proof and the symbol of a chunk
pub const BODY_LEN: usize = FRAME_LEN - BODY_OFFSET;

// chunk_id(2) proof_count(1)
const CHUNK_FIELDS_LEN: usize = 3;
const CHUNK_PADDING: usize = VERSION_OFFSET - HEADER_LEN - CHUNK_FIELDS_LEN;
const SIGNED_HEADER_PADDING: usize = VERSION_OFFSET - HEADER_LEN;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MalformedPacket {
    BadLength(usize),
    UnknownVersion(u8),
    UnknownScheme(u8),
    SlotOutOfRange(u64),
    LaneOutOfRange(u8),
    MsgLenOutOfRange(u32),
    NonZeroPadding,
    // the proof does not fit the frame, or the scheme has another count
    BadProofCount(u8),
    BadRoot,
    // the nodes after the signature are not one layer of a tree
    BadFrontier(usize),
}

// One chunk of a proposal under its unsigned header.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Chunk {
    pub header: ProposalHeader,
    pub chunk_id: WireChunkId,
    pub data: ChunkData,
}

// The proposer's signature on a header, with one layer of the tree
// under the header's root.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SignedHeaderMsg {
    pub signed_header: SignedProposalHeader,
    pub frontier: MerkleFrontier,
}

impl Chunk {
    pub fn write(&self) -> Bytes {
        write_chunk(&self.header, self.chunk_id, &self.data)
    }

    // checks what needs no validator set: the fields are in range, and the
    // frame has the length that the scheme gives a chunk
    pub fn read(bytes: Bytes) -> Result<Self, MalformedPacket> {
        check_frame(&bytes)?;
        let mut fields = &bytes[..VERSION_OFFSET];
        let header = read_header(&mut fields)?;
        let chunk_id = fields.get_u16_le();
        let proof_count = fields.get_u8();
        check_padding(fields)?;

        let body = bytes.slice(BODY_OFFSET..);
        let proof_len = usize::from(proof_count) * HASH_LEN;
        if proof_len > body.len() {
            return Err(MalformedPacket::BadProofCount(proof_count));
        }
        let symbol = body.slice(proof_len..);
        let proof = hashes(&body[..proof_len]).into_boxed_slice();

        let well_formed = match header.scheme {
            Scheme::D33Secp | Scheme::D33LeanSig => bytes.len() == FRAME_LEN && !symbol.is_empty(),
            #[cfg(feature = "enable_hollow")]
            Scheme::D33HollowSecp | Scheme::D33HollowLeanSig => {
                proof_count == 1 && symbol.is_empty()
            }
        };
        if !well_formed {
            return Err(MalformedPacket::BadLength(bytes.len()));
        }

        let data = ChunkData { symbol, proof };
        Ok(Self {
            header,
            chunk_id,
            data,
        })
    }
}

pub(crate) fn write_chunk(
    header: &ProposalHeader,
    chunk_id: WireChunkId,
    data: &ChunkData,
) -> Bytes {
    let proof_count = u8::try_from(data.proof.len()).expect("a proof fits one frame");
    let body_len = data.proof.len() * HASH_LEN + data.symbol.len();
    let mut out = BytesMut::with_capacity(BODY_OFFSET + body_len);
    write_header(header, &mut out);
    out.put_u16_le(chunk_id);
    out.put_u8(proof_count);
    out.put_bytes(0, CHUNK_PADDING);
    out.put_u8(VERSION);
    for hash in &data.proof {
        out.put_slice(&hash.0);
    }
    out.put_slice(&data.symbol);
    out.freeze()
}

impl SignedHeaderMsg {
    pub fn pid(&self) -> ProposalId {
        self.signed_header.header.pid()
    }

    pub fn write(&self) -> Bytes {
        let SignedProposalHeader { header, sig } = &self.signed_header;
        let nodes = self.frontier.nodes();
        let len = BODY_OFFSET + sig.as_bytes().len() + nodes.len() * HASH_LEN;
        let mut out = BytesMut::with_capacity(len);
        write_header(header, &mut out);
        out.put_bytes(0, SIGNED_HEADER_PADDING);
        out.put_u8(VERSION);
        out.put_slice(sig.as_bytes());
        for node in nodes {
            out.put_slice(&node.0);
        }
        out.freeze()
    }

    // checks what needs no validator set: the fields are in range, and the
    // frontier is one layer that the scheme permits
    pub fn read(bytes: Bytes) -> Result<Self, MalformedPacket> {
        check_frame(&bytes)?;
        let mut fields = &bytes[..VERSION_OFFSET];
        let header = read_header(&mut fields)?;
        check_padding(fields)?;

        let body = bytes.slice(BODY_OFFSET..);
        let signature_len = signature::field_len(header.scheme);
        if body.len() < signature_len {
            return Err(MalformedPacket::BadLength(bytes.len()));
        }
        let sig = ProposalSignatureBytes::new(body.slice(..signature_len));
        let nodes = &body[signature_len..];

        let bad_frontier = MalformedPacket::BadFrontier(nodes.len());
        if !nodes.len().is_multiple_of(HASH_LEN) {
            return Err(bad_frontier);
        }
        let nodes = hashes(nodes);
        let max_nodes = match header.scheme {
            Scheme::D33Secp | Scheme::D33LeanSig => 1 << signature::frontier_layer(header.scheme),
            #[cfg(feature = "enable_hollow")]
            Scheme::D33HollowSecp | Scheme::D33HollowLeanSig => 1,
        };
        if nodes.len() > max_nodes {
            return Err(bad_frontier);
        }
        let frontier = MerkleFrontier::new(nodes).ok_or(bad_frontier)?;

        let signed_header = SignedProposalHeader { header, sig };
        Ok(Self {
            signed_header,
            frontier,
        })
    }
}

// the bytes a chunk frame stands for on a real network: a hollow chunk
// stands for the segment its d33 chunk fills
#[cfg(feature = "enable_hollow")]
pub fn nominal_chunk_len(frame: &Bytes) -> usize {
    match frame.first().copied().and_then(Scheme::from_u8) {
        Some(Scheme::D33HollowSecp | Scheme::D33HollowLeanSig) => FRAME_LEN,
        _ => frame.len(),
    }
}

// The bytes a signed header frame stands for on a real network: a hollow
// one stands for the largest d33 one under its signature scheme, which all
// but small proposals have.
#[cfg(feature = "enable_hollow")]
pub fn nominal_signed_header_len(frame: &Bytes) -> usize {
    let scheme = match frame.first().copied().and_then(Scheme::from_u8) {
        Some(scheme @ (Scheme::D33HollowSecp | Scheme::D33HollowLeanSig)) => scheme,
        _ => return frame.len(),
    };
    let signature_len = signature::field_len(scheme);
    let frontier_layer = signature::frontier_layer(scheme);
    BODY_OFFSET + signature_len + (HASH_LEN << frontier_layer)
}

// the version first, so a v1 packet is told apart before any field is read
fn check_frame(bytes: &Bytes) -> Result<(), MalformedPacket> {
    let Some(version) = bytes.get(VERSION_OFFSET) else {
        return Err(MalformedPacket::BadLength(bytes.len()));
    };
    if *version != VERSION {
        return Err(MalformedPacket::UnknownVersion(*version));
    }
    Ok(())
}

fn check_padding(padding: &[u8]) -> Result<(), MalformedPacket> {
    if padding.iter().any(|byte| *byte != 0) {
        return Err(MalformedPacket::NonZeroPadding);
    }
    Ok(())
}

fn write_header(header: &ProposalHeader, out: &mut impl BufMut) {
    out.put_u8(header.scheme as u8);
    out.put_u64_le(header.scope.slot.get());
    out.put_u8(usize::from(header.scope.lane) as u8);
    out.put_uint_le(u64::from(header.msg_len), MSG_LEN_LEN);
    header.root.to_bytes(out);
}

// the caller must pass at least HEADER_LEN bytes
fn read_header(bytes: &mut impl Buf) -> Result<ProposalHeader, MalformedPacket> {
    let scheme = bytes.get_u8();
    let scheme = Scheme::from_u8(scheme).ok_or(MalformedPacket::UnknownScheme(scheme))?;

    let slot = bytes.get_u64_le();
    let slot = Slot::from_u64(slot).ok_or(MalformedPacket::SlotOutOfRange(slot))?;
    let lane = bytes.get_u8();
    let lane = Lane::from_u8(lane).ok_or(MalformedPacket::LaneOutOfRange(lane))?;

    let msg_len = bytes.get_uint_le(MSG_LEN_LEN) as u32;
    if msg_len == 0 || msg_len as usize > MAX_MESSAGE_LEN {
        return Err(MalformedPacket::MsgLenOutOfRange(msg_len));
    }

    let mut root = [0u8; ROOT_LEN];
    bytes.copy_to_slice(&mut root);
    let root = MerkleRoot::from_bytes(&root).ok_or(MalformedPacket::BadRoot)?;

    Ok(ProposalHeader {
        scheme,
        scope: ProposalScope::new(slot, lane),
        msg_len,
        root,
    })
}

// the caller must pass a whole number of hashes
fn hashes(bytes: &[u8]) -> Vec<MerkleHash> {
    let mut hashes = Vec::with_capacity(bytes.len() / HASH_LEN);
    for hash in bytes.chunks_exact(HASH_LEN) {
        hashes.push(MerkleHash(hash.try_into().expect("HASH_LEN bytes")));
    }
    hashes
}

const _: () = {
    assert!(HEADER_LEN == 45);
    assert!(CHUNK_PADDING == 17);
    assert!(SIGNED_HEADER_PADDING == 20);
    assert!(BODY_LEN == 1374);
    assert!(HASH_LEN == ROOT_LEN);
};

#[cfg(test)]
mod tests {
    use super::{
        super::super::{
            test_util::{SLOT, context, context_for, proposal_chunks, proposal_chunks_under},
            types::NodeId,
        },
        *,
    };

    fn scope() -> ProposalScope {
        ProposalScope::new(SLOT, Lane::new_unchecked(0))
    }

    fn corrupted<T>(
        frame: Bytes,
        read: impl FnOnce(Bytes) -> Result<T, MalformedPacket>,
        corrupt: impl FnOnce(&mut Vec<u8>),
    ) -> Result<T, MalformedPacket> {
        let mut bytes = frame.to_vec();
        corrupt(&mut bytes);
        read(Bytes::from(bytes))
    }

    #[test]
    fn a_chunk_is_one_segment_at_the_v2_offsets() {
        // 100 validators need a tree deeper than the frontier, so a proof
        let context = context_for(NodeId::dummy(1), 100);
        let (msg, chunks) = proposal_chunks(&context, 1);
        let header = msg.signed_header.header;
        let chunk = &chunks[3];
        assert_eq!(chunk.data.proof.len(), 2);

        let bytes = chunk.write();
        assert_eq!(bytes.len(), FRAME_LEN);
        assert_eq!(bytes[0], 0x00);
        assert_eq!(bytes[1..9], SLOT.get().to_le_bytes());
        assert_eq!(bytes[9], 0);
        assert_eq!(bytes[10..13], header.msg_len.to_le_bytes()[..3]);
        assert_eq!(bytes[13..45], header.root.0.0);
        assert_eq!(bytes[45..47], chunk.chunk_id.to_le_bytes());
        assert_eq!(bytes[47], 2);
        assert_eq!(bytes[48..65], [0; 17]);
        assert_eq!(bytes[65], VERSION);
        assert_eq!(bytes[66..98], chunk.data.proof[0].0);
        assert_eq!(bytes[66 + 2 * 32..], chunk.data.symbol);
    }

    #[test]
    fn a_signed_header_message_is_at_the_v2_offsets() {
        let (msg, _) = proposal_chunks(&context(), 1);
        let header = msg.signed_header.header.clone();
        let signature = msg.signed_header.sig.as_bytes();

        let bytes = msg.write();
        // 16 leaves: the frontier is the leaf layer
        assert_eq!(bytes.len(), 66 + 65 + 16 * 32);
        assert_eq!(bytes[0], 0x00);
        assert_eq!(bytes[1..9], SLOT.get().to_le_bytes());
        assert_eq!(bytes[9], 0);
        assert_eq!(bytes[10..13], header.msg_len.to_le_bytes()[..3]);
        assert_eq!(bytes[13..45], header.root.0.0);
        assert_eq!(bytes[45..65], [0; 20]);
        assert_eq!(bytes[65], VERSION);
        assert_eq!(bytes[66..131], *signature);
        assert_eq!(bytes[131..163], msg.frontier.nodes()[0].0);
    }

    #[test]
    fn a_leansig_header_has_a_longer_signature_and_a_higher_frontier() {
        let (msg, chunks) = proposal_chunks_under(&context(), Scheme::D33LeanSig, scope(), 0, 1);

        let bytes = msg.write();
        // 16 leaves under layer 3: the frontier has 8 nodes, a chunk one proof hash
        assert_eq!(bytes.len(), 66 + 2464 + 8 * 32);
        assert_eq!(bytes[0], 0x01);
        assert_eq!(bytes[66..2530], *msg.signed_header.sig.as_bytes());
        assert_eq!(bytes[2530..2562], msg.frontier.nodes()[0].0);
        assert_eq!(SignedHeaderMsg::read(bytes), Ok(msg));

        let chunk = &chunks[0];
        assert_eq!(chunk.data.proof.len(), 1);
        assert_eq!(chunk.write().len(), FRAME_LEN);
        assert_eq!(Chunk::read(chunk.write()).as_ref(), Ok(chunk));
    }

    #[test]
    fn frames_round_trip() {
        for context in [context(), context_for(NodeId::dummy(1), 100)] {
            let (msg, chunks) = proposal_chunks(&context, 1);
            assert_eq!(SignedHeaderMsg::read(msg.write()), Ok(msg));
            for chunk in chunks {
                assert_eq!(Chunk::read(chunk.write()), Ok(chunk));
            }
        }
    }

    #[test]
    fn a_v1_packet_is_rejected_by_its_version() {
        let (msg, chunks) = proposal_chunks(&context(), 1);
        let as_v1 = |bytes: &mut Vec<u8>| bytes[65] = 1;
        let chunk = corrupted(chunks[0].write(), Chunk::read, as_v1);
        assert_eq!(chunk, Err(MalformedPacket::UnknownVersion(1)));
        let header = corrupted(msg.write(), SignedHeaderMsg::read, as_v1);
        assert_eq!(header, Err(MalformedPacket::UnknownVersion(1)));

        let short = Chunk::read(chunks[0].write().slice(..65));
        assert_eq!(short, Err(MalformedPacket::BadLength(65)));
    }

    #[test]
    fn malformed_chunk_fields_are_rejected() {
        let (_, chunks) = proposal_chunks(&context(), 1);
        let read = |corrupt: fn(&mut Vec<u8>)| corrupted(chunks[0].write(), Chunk::read, corrupt);

        let scheme = read(|b| b[0] = 0x02);
        assert_eq!(scheme, Err(MalformedPacket::UnknownScheme(2)));
        let slot = read(|b| b[1..9].copy_from_slice(&u64::MAX.to_le_bytes()));
        assert_eq!(slot, Err(MalformedPacket::SlotOutOfRange(u64::MAX)));
        let lane = read(|b| b[9] = 200);
        assert_eq!(lane, Err(MalformedPacket::LaneOutOfRange(200)));
        let empty = read(|b| b[10..13].fill(0));
        assert_eq!(empty, Err(MalformedPacket::MsgLenOutOfRange(0)));
        let long = read(|b| b[10..13].fill(0xff));
        assert_eq!(long, Err(MalformedPacket::MsgLenOutOfRange(0xff_ffff)));
        let padding = read(|b| b[64] = 1);
        assert_eq!(padding, Err(MalformedPacket::NonZeroPadding));
        let proof_count = read(|b| b[47] = 43);
        assert_eq!(proof_count, Err(MalformedPacket::BadProofCount(43)));

        let shorter = read(|b| b.truncate(1439));
        assert_eq!(shorter, Err(MalformedPacket::BadLength(1439)));
        let longer = read(|b| b.push(0));
        assert_eq!(longer, Err(MalformedPacket::BadLength(1441)));
    }

    #[test]
    fn malformed_signed_header_fields_are_rejected() {
        let (msg, _) = proposal_chunks(&context(), 1);
        let read = |corrupt: fn(&mut Vec<u8>)| {
            let frame = msg.write();
            corrupted(frame, SignedHeaderMsg::read, corrupt)
        };

        let padding = read(|b| b[45] = 1);
        assert_eq!(padding, Err(MalformedPacket::NonZeroPadding));
        let no_signature = read(|b| b.truncate(100));
        assert_eq!(no_signature, Err(MalformedPacket::BadLength(100)));

        // 16 nodes are a layer. 15 nodes and a half are not, nor are 12
        // or none, and 64 are more than the signature permits.
        let half = read(|b| b.truncate(b.len() - 16));
        assert_eq!(half, Err(MalformedPacket::BadFrontier(15 * 32 + 16)));
        let twelve = read(|b| b.truncate(131 + 12 * 32));
        assert_eq!(twelve, Err(MalformedPacket::BadFrontier(12 * 32)));
        let none = read(|b| b.truncate(131));
        assert_eq!(none, Err(MalformedPacket::BadFrontier(0)));
        let many = read(|b| b.resize(131 + 64 * 32, 0));
        assert_eq!(many, Err(MalformedPacket::BadFrontier(64 * 32)));
    }

    #[cfg(feature = "enable_hollow")]
    #[test]
    fn a_hollow_frame_counts_as_its_d33_frame() {
        use super::super::super::test_util::hollow_proposal_chunks;

        let context = context();
        let (msg, chunks) = hollow_proposal_chunks(&context, 1);
        let chunk = chunks[0].write();
        assert_eq!(chunk.len(), 66 + 32);
        assert_eq!(Chunk::read(chunk.clone()), Ok(chunks[0].clone()));
        assert_eq!(nominal_chunk_len(&chunk), FRAME_LEN);

        let header = msg.write();
        assert_eq!(header.len(), 66 + 65 + 32);
        assert_eq!(SignedHeaderMsg::read(header.clone()), Ok(msg));
        assert_eq!(nominal_signed_header_len(&header), 1155);

        let scheme = Scheme::D33HollowLeanSig;
        let (leansig_msg, _) = proposal_chunks_under(&context, scheme, scope(), 0, 1);
        let leansig_header = leansig_msg.write();
        assert_eq!(leansig_header.len(), 66 + 2464 + 32);
        assert_eq!(nominal_signed_header_len(&leansig_header), 2786);

        let (d33_msg, d33_chunks) = proposal_chunks(&context, 1);
        assert_eq!(nominal_chunk_len(&d33_chunks[0].write()), FRAME_LEN);
        let d33_header = d33_msg.write();
        assert_eq!(nominal_signed_header_len(&d33_header), d33_header.len());
    }
}
