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

pub mod d33;

#[cfg(feature = "enable_hollow")]
pub mod hollow;
mod merkle;
mod proposal_chunks;
mod reed_solomon;
pub(crate) mod signature;

use bytes::Bytes;

pub(crate) use self::{
    d33::ChunkingDimension,
    merkle::PartialRoot,
    proposal_chunks::{Chunks, Encoded, ProposalChunks},
};
use self::{
    d33::{D33Decoder, D33Encoded},
    proposal_chunks::Decoder,
};
pub use self::{
    merkle::MerkleFrontier,
    proposal_chunks::{InvalidEncoding, Resolved},
};
use super::{
    assignment::{ChunkAssignment, ChunkId},
    chunk::{ChunkData, InvalidChunk, PartiallyVerifiedChunk},
    types::{NodeId, ProposalHeader, Scheme, Seed, ValidatorData},
};

// The scheme of a header specifies the symbol code, the tree over the
// symbols, the chunk assignment and the signature of the header. Every
// function here takes what the header fixes: its seed and, among the
// validators, its dimension.

// None: no tree fits a message of this length among the validators
pub(crate) fn dimension(
    scheme: Scheme,
    msg_len: u32,
    num_validators: usize,
) -> Option<ChunkingDimension> {
    let max_frontier_layer = signature::frontier_layer(scheme);
    ChunkingDimension::of(msg_len, num_validators, max_frontier_layer)
}

// who is assigned which chunk.
// Note: can be expensive to calculate. Avoid recomputing when possible.
pub(crate) fn assignment(
    seed: &Seed,
    dimension: &ChunkingDimension,
    proposer: &NodeId,
    validator_data: &ValidatorData,
) -> ChunkAssignment {
    d33::assignment(seed, dimension, proposer, validator_data)
}

// the nodes that the signed header message of the scheme carries
pub(crate) fn num_frontier_nodes(scheme: Scheme, dimension: &ChunkingDimension) -> usize {
    match scheme {
        Scheme::D33Secp | Scheme::D33LeanSig => dimension.num_frontier_nodes(),
        #[cfg(feature = "enable_hollow")]
        Scheme::D33HollowSecp | Scheme::D33HollowLeanSig => 1,
    }
}

// folds a chunk of the scheme's sizes to its partial root
pub(crate) fn check(
    chunk_id: ChunkId,
    data: ChunkData,
    scheme: Scheme,
    seed: &Seed,
    dimension: &ChunkingDimension,
) -> Result<PartiallyVerifiedChunk, InvalidChunk> {
    match scheme {
        Scheme::D33Secp | Scheme::D33LeanSig => d33::check(chunk_id, data, seed, dimension),
        #[cfg(feature = "enable_hollow")]
        Scheme::D33HollowSecp | Scheme::D33HollowLeanSig => hollow::check(chunk_id, data),
    }
}

// every chunk of a message. The caller must pass the dimension of the
// message's length.
pub(crate) fn encode(
    message: &Bytes,
    scheme: Scheme,
    seed: &Seed,
    dimension: &ChunkingDimension,
    num_chunks: usize,
) -> Box<dyn Encoded + Send> {
    match scheme {
        Scheme::D33Secp | Scheme::D33LeanSig => {
            Box::new(D33Encoded::encode(message, seed, dimension, num_chunks))
        }
        #[cfg(feature = "enable_hollow")]
        Scheme::D33HollowSecp | Scheme::D33HollowLeanSig => Box::new(hollow::encode(message)),
    }
}

// the chunks of the header's proposal, of which none is received yet
pub(crate) fn decoder(
    header: &ProposalHeader,
    seed: Seed,
    dimension: ChunkingDimension,
    num_chunks: usize,
) -> Box<dyn ProposalChunks> {
    match header.scheme {
        Scheme::D33Secp | Scheme::D33LeanSig => {
            let msg_len = header.msg_len as usize;
            let decoder = D33Decoder::new(seed, dimension, msg_len, num_chunks);
            decoding(decoder)
        }
        #[cfg(feature = "enable_hollow")]
        Scheme::D33HollowSecp | Scheme::D33HollowLeanSig => {
            let num_source_chunks = dimension.num_source_chunks();
            let decoder = hollow::HollowDecoder::new(header.root, num_source_chunks, num_chunks);
            decoding(decoder)
        }
    }
}

fn decoding<D>(decoder: D) -> Box<dyn ProposalChunks>
where
    D: Decoder + Send + 'static,
    D::Encoded: Send,
{
    Box::new(Chunks::Decoding(decoder))
}
