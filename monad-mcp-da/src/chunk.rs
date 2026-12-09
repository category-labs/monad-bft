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

use bytes::Bytes;

use super::{scheme::PartialRoot, types::MerkleHash};

// a chunk id as carried on the wire, not yet checked against an
// assignment.
pub type WireChunkId = u16;

// the chunk-specific half of a chunk
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ChunkData {
    pub(crate) symbol: Bytes,
    // the siblings from the leaf up to the frontier, the lowest first
    pub(crate) proof: Box<[MerkleHash]>,
}

// A chunk whose proof was folded to its partial root, not yet compared
// with a frontier.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct PartiallyVerifiedChunk {
    pub(crate) data: ChunkData,
    pub(crate) leaf: MerkleHash,
    pub(crate) partial_root: PartialRoot,
}

// A chunk whose partial root is a node of the signed frontier.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct VerifiedChunk {
    pub(crate) data: ChunkData,
    pub(crate) leaf: MerkleHash,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[expect(clippy::enum_variant_names)]
pub(crate) enum InvalidChunk {
    // chunk id out of assignment
    InvalidChunkId,
    // the sender is not the one the chunk must come from
    UnexpectedSender,
    // the chunk does not bind to the frontier, or its proof has another length
    BadProof,
    BadSymbolLen,
}
