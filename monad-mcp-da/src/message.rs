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

use std::collections::BTreeSet;

use super::{
    assignment::ChunkId,
    chunk::{ChunkData, WireChunkId},
    types::{ProposalHeader, ProposalId, ProposalScope},
    wire::v2::{Chunk, SignedHeaderMsg},
};

// What the DA of one node sends to the DA of another.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum DAMessage {
    SignedHeader(SignedHeaderMsg),
    Dissemination(Dissemination),
    Pull(Pull),
}

impl DAMessage {
    pub fn scope(&self) -> ProposalScope {
        match self {
            Self::SignedHeader(message) => message.signed_header.header.scope,
            Self::Dissemination(dissemination) => dissemination.header.scope,
            Self::Pull(pull) => pull.scope,
        }
    }
}

// Chunks of one proposal under its unsigned header, for one set of nodes.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Dissemination {
    pub header: ProposalHeader,
    pub chunks: Vec<(WireChunkId, ChunkData)>,
}

impl From<Chunk> for Dissemination {
    fn from(chunk: Chunk) -> Self {
        let Chunk {
            header,
            chunk_id,
            data,
        } = chunk;
        let chunks = vec![(chunk_id, data)];
        Self { header, chunks }
    }
}

// A request for the parts of one proposal that the requester lacks.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Pull {
    pub scope: ProposalScope,
    pub pid: ProposalId,
    // the signed header message
    pub signed_header: bool,
    // of the chunks that the requester owns
    pub mine: ChunksSubset,
    // of the chunks that the receiver owns
    pub yours: ChunksSubset,
}

impl Pull {
    // A pull with this many ids fits one frame.
    pub const MAX_CHUNK_IDS: usize = 400;

    // a pull asks for something, and it names no more ids than fit a frame
    pub fn is_well_formed(&self) -> bool {
        let asks_chunks = self.mine != ChunksSubset::None || self.yours != ChunksSubset::None;
        let num_ids = self.mine.num_ids() + self.yours.num_ids();
        (self.signed_header || asks_chunks) && num_ids <= Self::MAX_CHUNK_IDS
    }
}

// some of the chunks that one node owns
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ChunksSubset {
    None,
    All,
    // non-empty
    Narrowed(BTreeSet<WireChunkId>),
}

impl ChunksSubset {
    // the named chunks, or None when there are none to name
    pub(crate) fn narrowed(chunk_ids: impl IntoIterator<Item = ChunkId>) -> Self {
        let chunk_ids: BTreeSet<_> = chunk_ids.into_iter().map(ChunkId::to_wire).collect();
        if chunk_ids.is_empty() {
            return Self::None;
        }
        Self::Narrowed(chunk_ids)
    }

    pub(crate) fn restrict<'a>(
        &'a self,
        chunk_ids: impl IntoIterator<Item = ChunkId> + 'a,
    ) -> impl Iterator<Item = ChunkId> + 'a {
        chunk_ids.into_iter().filter(move |id| match self {
            Self::None => false,
            Self::All => true,
            Self::Narrowed(named) => named.contains(&id.to_wire()),
        })
    }

    pub(crate) fn num_ids(&self) -> usize {
        match self {
            Self::None | Self::All => 0,
            Self::Narrowed(named) => named.len(),
        }
    }

    // at most `limit` of the named ids, the lowest first
    pub(crate) fn truncated(self, limit: usize) -> Self {
        let Self::Narrowed(named) = self else {
            return self;
        };
        let named: BTreeSet<_> = named.into_iter().take(limit).collect();
        if named.is_empty() {
            return Self::None;
        }
        Self::Narrowed(named)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::test_util::{SLOT, context, proposal_chunks},
        *,
    };
    use crate::stub::types::Lane;

    #[test]
    fn restrict_keeps_the_named_ids() {
        let ids = [
            ChunkId::unchecked(1),
            ChunkId::unchecked(2),
            ChunkId::unchecked(3),
        ];

        let all: Vec<_> = ChunksSubset::All.restrict(ids).collect();
        assert_eq!(all, ids);
        assert_eq!(ChunksSubset::None.restrict(ids).count(), 0);

        let narrowed = ChunksSubset::narrowed([ChunkId::unchecked(2), ChunkId::unchecked(9)]);
        let kept: Vec<_> = narrowed.restrict(ids).collect();
        assert_eq!(kept, [ChunkId::unchecked(2)]);

        assert_eq!(ChunksSubset::narrowed([]), ChunksSubset::None);
    }

    #[test]
    fn a_pull_asks_for_something_that_fits_a_frame() {
        let (header, _) = proposal_chunks(&context(), 1);
        let pull = |signed_header, mine, yours| Pull {
            scope: ProposalScope::new(SLOT, Lane::new_unchecked(0)),
            pid: header.pid(),
            signed_header,
            mine,
            yours,
        };
        let ids = |count: u16| ChunksSubset::Narrowed((0..count).collect());
        let none = ChunksSubset::None;

        assert!(!pull(false, none.clone(), none.clone()).is_well_formed());
        assert!(pull(true, none.clone(), none.clone()).is_well_formed());
        assert!(pull(false, ChunksSubset::All, none.clone()).is_well_formed());
        assert!(pull(false, none, ids(1)).is_well_formed());

        let max = Pull::MAX_CHUNK_IDS as u16;
        assert!(pull(false, ids(max - 1), ids(1)).is_well_formed());
        assert!(!pull(false, ids(max), ids(1)).is_well_formed());
    }
}
