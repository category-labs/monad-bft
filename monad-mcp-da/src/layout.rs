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
use monad_mcp_cadence::spec::ProposalHeader as _;
use monad_mcp_common::spec::ValidatorData as _;

use super::{
    assignment::{ChunkAssignment, ChunkId},
    chunk::{ChunkData, InvalidChunk, PartiallyVerifiedChunk},
    scheme::{self, ChunkingDimension, Encoded, ProposalChunks},
    types::{NodeId, ProposalHeader, ProposalId, ProposalScope, Scheme, Seed, ValidatorData},
};

// A header with all that it fixes among the validators of its slot: the
// proposal id, the seed, the dimension of the tree and the chunk assignment.
pub(crate) struct ProposalLayout {
    header: ProposalHeader,
    pid: ProposalId,
    seed: Seed,
    dimension: ChunkingDimension,
    assignment: ChunkAssignment,
}

impl ProposalLayout {
    // None: no tree fits the header's message among the validators
    pub(crate) fn new(
        header: ProposalHeader,
        proposer: &NodeId,
        validators: &ValidatorData,
    ) -> Option<Self> {
        let dimension = scheme::dimension(header.msg_len, validators.len())?;
        let seed = header.seed();
        let assignment = scheme::assignment(&seed, &dimension, proposer, validators);
        Some(Self {
            pid: header.pid(),
            header,
            seed,
            dimension,
            assignment,
        })
    }

    // The layout of a message that this node proposes, with its encoding,
    // which gives the root of the header.
    // None: no tree fits the message among the validators
    pub(crate) fn encode(
        message: &Bytes,
        scheme: Scheme,
        scope: ProposalScope,
        proposer: &NodeId,
        validators: &ValidatorData,
    ) -> Option<(Self, Box<dyn Encoded + Send>)> {
        let msg_len = u32::try_from(message.len()).ok()?;
        let dimension = scheme::dimension(msg_len, validators.len())?;
        let seed = Seed::new(scheme, scope, msg_len);
        let assignment = scheme::assignment(&seed, &dimension, proposer, validators);

        let num_chunks = assignment.num_chunks();
        let encoded = scheme::encode(message, scheme, &seed, &dimension, num_chunks);
        let header = ProposalHeader {
            scheme,
            scope,
            msg_len,
            root: encoded.root(),
        };
        let layout = Self {
            pid: header.pid(),
            header,
            seed,
            dimension,
            assignment,
        };
        Some((layout, encoded))
    }

    pub(crate) fn header(&self) -> &ProposalHeader {
        &self.header
    }

    pub(crate) fn pid(&self) -> ProposalId {
        self.pid
    }

    pub(crate) fn assignment(&self) -> &ChunkAssignment {
        &self.assignment
    }

    // the nodes of the tree layer that the signed header message carries
    pub(crate) fn num_frontier_nodes(&self) -> usize {
        scheme::num_frontier_nodes(self.header.scheme, &self.dimension)
    }

    // folds a chunk of the scheme's sizes to its partial root
    pub(crate) fn check(
        &self,
        chunk_id: ChunkId,
        data: ChunkData,
    ) -> Result<PartiallyVerifiedChunk, InvalidChunk> {
        let scheme = self.header.scheme;
        scheme::check(chunk_id, data, scheme, &self.seed, &self.dimension)
    }

    // the chunks of the proposal, of which none is received yet
    pub(crate) fn decoder(&self) -> Box<dyn ProposalChunks> {
        let num_chunks = self.assignment.num_chunks();
        scheme::decoder(&self.header, self.seed, self.dimension, num_chunks)
    }
}
