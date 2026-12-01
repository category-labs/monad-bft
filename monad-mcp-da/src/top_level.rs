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

use super::env::{cadence, common, epoch};

mod assignment;
pub(crate) mod chunk;
mod egress;
mod header;
mod instance_rc;
mod layout;
mod pending_chunk_store;
mod proposer_rc;
mod runtime;
pub(crate) mod scheme;
mod send_order;
mod slot_rc;
pub(crate) mod types;
pub(crate) mod wire;

#[cfg(test)]
pub(crate) mod test_util;

pub use chunk::{ChunkRequest, ProposalEnvelope};
pub use egress::{Dissemination, HeaderDissemination};
pub use header::{InvalidProposalHeader, validate_header};
pub use runtime::{ChunkPull, DAConfig, DAContext, DAOutput, DARuntime};
#[cfg(feature = "enable_hollow")]
pub use scheme::hollow::taint;
pub use scheme::{InvalidEncoding, MerkleFrontier, Resolved};
#[cfg(feature = "enable_hollow")]
pub use wire::v2::{nominal_chunk_len, nominal_signed_header_len};
pub use wire::{
    Chunk, MalformedPacket, SignedHeaderMsg, proposal::AuthoredProposal, read_envelope,
    write_envelope,
};
