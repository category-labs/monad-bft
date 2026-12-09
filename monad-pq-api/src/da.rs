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
pub use monad_mcp_da::stub::{ChunkPull, Dissemination, ProposalEnvelope, ProposalScheme};

use crate::{
    ChorusDACommand, ChorusDAEvent, Inbound, NodeId, Outbound, Proposal, ProposalScope,
    SignedProposalHeader, Slot, SlotLifecycle,
};

// deviation(F-da-merge): the page's Chunk + ChunkHeader inputs are one
// `ProposalEnvelope` in mcp-da (a header with zero or more chunks), so the
// "todo: merge these da message types" is already done there.
pub enum DAInput {
    Chunk(Inbound<ProposalEnvelope, NodeId>),
    ChunkPull(Inbound<ChunkPull, NodeId>),
    Lifecycle(SlotLifecycle),
    Command(Slot, ChorusDACommand),
    // from Proposing (option 1): DA owns encoding and first-hop dissemination
    Propose {
        scheme: ProposalScheme,
        proposal: Proposal<Bytes>,
    },
}

pub enum DAOutput {
    Consensus(Slot, ChorusDAEvent),
    // None: the proposal decoded but does not re-encode to its root. With the
    // proposer's header (its pid is the proposal's), so a peer can check it.
    Resolved {
        scope: ProposalScope,
        header: SignedProposalHeader,
        message: Option<Bytes>,
    },
    // chunks and/or headers, addressed by node id
    Chunks(Dissemination),
    Pull(Outbound<ChunkPull, NodeId>),
}
