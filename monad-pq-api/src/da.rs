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
pub use monad_mcp_common::stub::Scheme;
pub use monad_mcp_da::stub::{DAMessage, DAOutbound, Dissemination, Pull, SignedHeaderMsg};

use crate::{
    ChorusDACommand, ChorusDAEvent, Inbound, NodeId, Proposal, ProposalScope, SignedProposalHeader,
    Slot, SlotLifecycle,
};

// deviation(F-da-v2): the page's Chunk, ChunkHeader and ChunkPull inputs are
// mcp-da's v2 messages: a signed header, chunks under an unsigned header, a pull.
pub enum DAInput {
    Message(Inbound<DAMessage, NodeId>),
    Lifecycle(SlotLifecycle),
    Command(Slot, ChorusDACommand),
    // from Proposing (option 1): DA owns encoding and first-hop dissemination
    Propose {
        scheme: Scheme,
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
    // signed headers, chunks and pulls, addressed by node id
    Send(DAOutbound),
}
