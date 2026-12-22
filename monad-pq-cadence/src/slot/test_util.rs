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

//! DA events and headers for the tests of the slot and of the crate.

use bytes::Bytes;
use monad_mcp_cadence::stub::slot::chorus::InvalidEncoding;
use monad_pq_api::{Lane, ProposalDAEvent, ProposalId, ProposalScope, SignedProposalHeader, Slot};
use monad_pq_test_util::{epoch_with, header};

// the header of the lane's proposer; variants are different proposals
pub(crate) fn proposal_header(slot: u64, lane: u8, variant: u8) -> SignedProposalHeader {
    let scope = ProposalScope::new(Slot(slot), Lane::new_unchecked(lane));
    let payload = Bytes::from(vec![variant, lane, slot as u8]);
    header(&epoch_with(5, 5), scope, &payload)
}

pub(crate) fn decoded(pid: ProposalId) -> ProposalDAEvent {
    ProposalDAEvent::Resolved(pid, Ok(Bytes::new()))
}

pub(crate) fn invalid(pid: ProposalId) -> ProposalDAEvent {
    ProposalDAEvent::Resolved(pid, Err(InvalidEncoding))
}
