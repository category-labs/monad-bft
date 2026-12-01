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

use bytes::BufMut;
use monad_mcp_cadence::spec as cadence_spec;
use monad_mcp_common::spec as common_spec;

// the signature field of a signed header message
pub const SIGNATURE_LEN: usize = 65;

// The deepest tree layer that a signed header message carries under this
// signature: its 32 nodes and the signature fit in one frame.
pub const FRONTIER_LAYER: u8 = 5;

// the bytes a merkle root serializes to
pub const ROOT_LEN: usize = 32;

pub trait DAMerkleRoot: cadence_spec::MerkleRoot {
    // writes exactly ROOT_LEN bytes
    fn to_bytes(&self, out: &mut impl BufMut);
    fn from_bytes(field: &[u8]) -> Option<Self>;
}

pub trait DAProposalHeader: cadence_spec::ProposalHeader {
    type Scheme;

    fn scheme(&self) -> &Self::Scheme;
}

// the signature field of a signed header message, which only DA writes
pub trait DAProposalSignature:
    common_spec::ProposalSignature + std::hash::Hash + std::fmt::Debug
{
    // writes exactly SIGNATURE_LEN bytes
    fn to_bytes(&self, out: &mut impl BufMut);
    fn from_bytes(field: &[u8]) -> Option<Self>;
}

// Statically checks an env's proposal types against the spec
pub const fn assert_env<
    NodeId,
    MerkleRoot,
    Scheme,
    ProposalHeader,
    SignedProposalHeader,
    ProposalSignature,
    ProposalKeyPair,
>()
where
    NodeId: common_spec::NodeId,
    MerkleRoot: DAMerkleRoot,
    ProposalHeader: DAProposalHeader<Root = MerkleRoot, Scheme = Scheme>,
    SignedProposalHeader: DAProposalHeader<Root = MerkleRoot, Scheme = Scheme>
        + cadence_spec::SignedProposalHeader<Sig = ProposalSignature>,
    ProposalSignature: DAProposalSignature<NodeId = NodeId>,
    ProposalKeyPair: common_spec::ProposalKeyPair<Signature = ProposalSignature>,
{
}
