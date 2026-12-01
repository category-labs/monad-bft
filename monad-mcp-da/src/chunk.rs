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

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;

use super::{
    assignment::ChunkId,
    scheme::PartialRoot,
    types::{MerkleHash, ProposalHeader, ProposalId},
    wire::v2::Chunk,
};

// a chunk id as carried on the wire, not yet checked against an
// assignment.
pub type WireChunkId = u16;

// the chunks of the type (your-chunks/my-chunks)
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ChunksSubset {
    All,
    HeaderOnly,
    // non-empty
    Narrowed(BTreeSet<WireChunkId>),
}

impl ChunksSubset {
    // the caller must ensure chunk_ids is not empty.
    pub fn narrowed(chunk_ids: impl IntoIterator<Item = ChunkId>) -> Self {
        let chunk_ids: BTreeSet<_> = chunk_ids.into_iter().map(ChunkId::to_wire).collect();
        assert!(!chunk_ids.is_empty());
        Self::Narrowed(chunk_ids)
    }

    pub fn restrict<'a>(
        &'a self,
        chunk_ids: impl IntoIterator<Item = ChunkId> + 'a,
    ) -> impl Iterator<Item = ChunkId> + 'a {
        chunk_ids.into_iter().filter(move |id| match self {
            Self::All => true,
            Self::HeaderOnly => false,
            Self::Narrowed(named) => named.contains(&id.to_wire()),
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum ChunkRequestType {
    MyChunks,
    YourChunks,
}

impl ChunkRequestType {
    // whose chunks the request names, seen from the requester
    pub fn owner<T: Copy>(self, requester: T, peer: T) -> T {
        match self {
            Self::MyChunks => requester,
            Self::YourChunks => peer,
        }
    }
}

// the chunks of one owner of a proposal, the requester's or the peer's
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ChunkRequest {
    pub(crate) pid: ProposalId,
    pub(crate) kind: ChunkRequestType,
    pub(crate) subset: ChunksSubset,
}

#[cfg(test)]
impl ChunkRequest {
    // the full set of chunks of the kind
    pub(crate) fn all(pid: ProposalId, kind: ChunkRequestType) -> Self {
        Self {
            pid,
            kind,
            subset: ChunksSubset::All,
        }
    }
}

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

// some chunks of one proposal under its unsigned header. the unit of both
// dissemination and ingestion.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ProposalEnvelope {
    header: ProposalHeader,
    chunks: BTreeMap<WireChunkId, ChunkData>,
}

impl ProposalEnvelope {
    pub(crate) fn new(header: ProposalHeader, chunks: BTreeMap<WireChunkId, ChunkData>) -> Self {
        Self { header, chunks }
    }

    pub fn from_chunk(chunk: Chunk) -> Self {
        let Chunk {
            header,
            chunk_id,
            data,
        } = chunk;
        Self::new(header, BTreeMap::from([(chunk_id, data)]))
    }

    pub fn num_chunks(&self) -> usize {
        self.chunks.len()
    }

    // None unless the envelope holds exactly one chunk
    pub fn into_chunk(self) -> Option<Chunk> {
        let mut chunks = self.chunks;
        let (chunk_id, data) = chunks.pop_first()?;
        if !chunks.is_empty() {
            return None;
        }
        Some(Chunk {
            header: self.header,
            chunk_id,
            data,
        })
    }

    // group chunks by header. each header appears once, in the order of
    // its first chunk.
    pub fn group(chunks: impl IntoIterator<Item = Chunk>) -> impl Iterator<Item = Self> {
        // usually one or two headers: a linear search, newest group first
        let mut groups: Vec<(ProposalHeader, BTreeMap<WireChunkId, ChunkData>)> = Vec::new();
        for chunk in chunks {
            let i = match groups.iter().rposition(|(seen, _)| *seen == chunk.header) {
                Some(i) => i,
                None => {
                    groups.push((chunk.header, BTreeMap::new()));
                    groups.len() - 1
                }
            };
            groups[i].1.insert(chunk.chunk_id, chunk.data);
        }
        groups
            .into_iter()
            .map(|(header, chunks)| Self::new(header, chunks))
    }

    pub fn header(&self) -> &ProposalHeader {
        &self.header
    }

    pub fn chunk_data(&self) -> &BTreeMap<WireChunkId, ChunkData> {
        &self.chunks
    }

    pub(crate) fn insert(&mut self, chunk_id: WireChunkId, data: ChunkData) {
        self.chunks.insert(chunk_id, data);
    }

    pub(crate) fn into_parts(self) -> (ProposalHeader, BTreeMap<WireChunkId, ChunkData>) {
        (self.header, self.chunks)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::test_util::{context, group, proposal_chunks},
        *,
    };

    #[test]
    fn grouping_collects_each_proposal_once() {
        let context = context();
        let (header_a, a) = proposal_chunks(&context, 1);
        let (header_b, b) = proposal_chunks(&context, 2);

        let mixed = [a[0].clone(), b[0].clone(), a[1].clone()];
        let mut envelopes: Vec<_> = ProposalEnvelope::group(mixed).collect();
        envelopes.sort_by_key(|envelope| envelope.chunk_data().len());
        assert_eq!(envelopes.len(), 2);
        assert_eq!(envelopes[0].header(), &header_b.signed_header.header);
        assert_eq!(envelopes[0].chunk_data().len(), 1);
        assert_eq!(envelopes[1].header(), &header_a.signed_header.header);
        assert_eq!(envelopes[1].chunk_data().len(), 2);
    }

    #[test]
    fn only_a_single_chunk_envelope_is_a_chunk() {
        let (_, chunks) = proposal_chunks(&context(), 1);
        let single = ProposalEnvelope::from_chunk(chunks[2].clone());
        assert_eq!(single.into_chunk(), Some(chunks[2].clone()));
        assert_eq!(group(&chunks[1..3]).into_chunk(), None);
    }

    #[test]
    fn restrict_keeps_the_named_ids() {
        let ids = [
            ChunkId::unchecked(1),
            ChunkId::unchecked(2),
            ChunkId::unchecked(3),
        ];

        let all: Vec<_> = ChunksSubset::All.restrict(ids).collect();
        assert_eq!(all, ids);

        let narrowed = ChunksSubset::narrowed([ChunkId::unchecked(2), ChunkId::unchecked(9)]);
        let kept: Vec<_> = narrowed.restrict(ids).collect();
        assert_eq!(kept, [ChunkId::unchecked(2)]);
    }
}
