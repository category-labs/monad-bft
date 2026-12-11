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
pub(crate) use monad_mcp_cadence::stub as cadence;
pub(crate) use monad_mcp_common::stub as common;
pub(crate) use monad_mcp_epoch::stub as epoch;

use self::{
    cadence::env::{MerkleHash, MerkleRoot, ProposalHeader, Scheme, SignedProposalHeader},
    common::{
        LeanSigProposalKeyPair, LeanSigProposalSignature, NodeId, ProposalSignatureOf,
        SecpProposalKeyPair, SecpProposalSignature, ValidatorData,
    },
};
use crate::spec::{DAMerkleRoot, DAProposalHeader, DAProposalSignature};

impl DAProposalSignature for SecpProposalSignature {
    const LEN: usize = 65;
    // its 32 nodes and the signature fit in one frame
    const FRONTIER_LAYER: u8 = 5;

    fn to_bytes(&self, out: &mut impl BufMut) {
        write_padded(self, Self::LEN, out);
    }

    fn from_bytes(field: &[u8]) -> Option<Self> {
        read_padded(field, Self::LEN)
    }
}

impl DAProposalSignature for LeanSigProposalSignature {
    const LEN: usize = 2464;
    // its 8 nodes and the signature fit in two frames
    const FRONTIER_LAYER: u8 = 3;

    fn to_bytes(&self, out: &mut impl BufMut) {
        write_padded(self, Self::LEN, out);
    }

    fn from_bytes(field: &[u8]) -> Option<Self> {
        read_padded(field, Self::LEN)
    }
}

const CHECKSUM_LEN: usize = 8;

// the checksum of the stub signature, zero padded to a field of len bytes
fn write_padded<Family>(sig: &ProposalSignatureOf<Family>, len: usize, out: &mut impl BufMut) {
    out.put_u64_le(sig.checksum());
    out.put_bytes(0, len - CHECKSUM_LEN);
}

fn read_padded<Family>(field: &[u8], len: usize) -> Option<ProposalSignatureOf<Family>> {
    if field.len() != len {
        return None;
    }
    let (checksum, padding) = field.split_first_chunk::<CHECKSUM_LEN>()?;
    if padding.iter().any(|byte| *byte != 0) {
        return None;
    }
    let checksum = u64::from_le_bytes(*checksum);
    Some(ProposalSignatureOf::from_checksum(checksum))
}

impl DAMerkleRoot for MerkleRoot {
    fn to_bytes(&self, out: &mut impl BufMut) {
        out.put_slice(&self.0.0);
    }

    fn from_bytes(field: &[u8]) -> Option<Self> {
        let hash = field.try_into().ok()?;
        Some(MerkleRoot(MerkleHash(hash)))
    }
}

impl DAProposalHeader for ProposalHeader {
    type Scheme = Scheme;

    fn scheme(&self) -> &Scheme {
        &self.scheme
    }
}

impl DAProposalHeader for SignedProposalHeader {
    type Scheme = Scheme;

    fn scheme(&self) -> &Scheme {
        &self.header.scheme
    }
}

const _: () = crate::spec::assert_env::<
    NodeId,
    MerkleRoot,
    Scheme,
    ProposalHeader,
    SignedProposalHeader,
    ValidatorData,
    SecpProposalKeyPair,
    LeanSigProposalKeyPair,
>();
