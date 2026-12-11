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
use monad_mcp_common::spec as common_spec;

// the bytes a merkle root serializes to
pub const ROOT_LEN: usize = 32;

pub trait DAMerkleRoot: common_spec::MerkleRoot {
    // writes exactly ROOT_LEN bytes
    fn to_bytes(&self, out: &mut impl BufMut);
    fn from_bytes(field: &[u8]) -> Option<Self>;
}

pub trait DAProposalHeader: common_spec::ProposalHeader {
    type Scheme;

    fn scheme(&self) -> &Self::Scheme;
}

// The S of D33<S>: a proposal signature, with what it fixes in a signed
// header message.
pub trait DAProposalSignature: common_spec::ProposalSignature {
    // the bytes of the signature field
    const LEN: usize;
    // the deepest tree layer that a signed header message carries
    const FRONTIER_LAYER: u8;

    // writes exactly LEN bytes
    fn to_bytes(&self, out: &mut impl BufMut);
    // None unless the field is LEN bytes of a signature
    fn from_bytes(field: &[u8]) -> Option<Self>;
}

// Statically checks an env's proposal types against the spec
pub const fn assert_env<
    NodeId,
    MerkleRoot,
    Scheme,
    ProposalHeader,
    SignedProposalHeader,
    ValidatorData,
    SecpProposalKeyPair,
    LeanSigProposalKeyPair,
>()
where
    NodeId: common_spec::NodeId,
    MerkleRoot: DAMerkleRoot,
    ProposalHeader: DAProposalHeader<Root = MerkleRoot, Scheme = Scheme>,
    SignedProposalHeader:
        DAProposalHeader<Root = MerkleRoot, Scheme = Scheme> + common_spec::SignedProposalHeader,
    ValidatorData: common_spec::ValidatorData<NodeId = NodeId>,
    SecpProposalKeyPair: common_spec::ProposalKeyPair,
    SecpProposalKeyPair::Signature: DAProposalSignature<PubKey = ValidatorData::SecpProposalPubKey>,
    LeanSigProposalKeyPair: common_spec::ProposalKeyPair,
    LeanSigProposalKeyPair::Signature:
        DAProposalSignature<PubKey = ValidatorData::LeanSigProposalPubKey>,
{
}
