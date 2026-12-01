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

use super::{
    scheme,
    types::{NodeId, SignedProposalHeader, ValidatorData},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InvalidProposalHeader {
    SlotOutOfRange,
    // not signed by a proposer of the slot, or no tree fits its message
    Unauthenticated,
}

// The header check that consensus and DA share: a tree fits the message
// among the validators, and the proposer signed the proposal id.
pub fn validate_header(
    signed: &SignedProposalHeader,
    validators: &ValidatorData,
    proposer: &NodeId,
) -> bool {
    use monad_mcp_cadence::spec::ProposalHeader as _;
    use monad_mcp_common::spec::{ProposalSignature as _, ValidatorData as _};

    let header = &signed.header;
    if scheme::dimension(header.msg_len, validators.len()).is_none() {
        return false;
    }
    let pid = header.pid();
    signed.sig.recover_author(pid.as_bytes()).as_ref() == Some(proposer)
}

#[cfg(test)]
mod tests {
    use super::{
        super::{
            scheme::d33::MAX_MESSAGE_LEN,
            test_util::{
                SLOT, author, context, proposal_chunks, proposal_chunks_from, signed_header,
            },
            types::{MerkleHash, MerkleRoot, SignedProposalHeader},
        },
        validate_header,
    };

    #[test]
    fn authentication_needs_a_fitting_message_signed_by_the_proposer() {
        let context = context();
        let auth = |header: &SignedProposalHeader| {
            validate_header(header, &context.validator_data, &author())
        };
        let (msg, _) = proposal_chunks(&context, 1);
        let header = msg.signed_header;
        assert!(auth(&header));

        // signed by a non-proposer
        let (other, _) = proposal_chunks_from(&context, 2, SLOT, 1);
        assert!(!auth(&other.signed_header));

        // the signature no longer covers the header
        let mut tampered = header.clone();
        tampered.header.root = MerkleRoot(MerkleHash([9; 32]));
        assert!(!auth(&tampered));
        let mut longer = header.clone();
        longer.header.msg_len += 1;
        assert!(!auth(&longer));

        // validly signed, but no tree fits the message
        let mut oversized = header.header;
        oversized.msg_len = MAX_MESSAGE_LEN as u32 + 1;
        assert!(!auth(&signed_header(oversized, 0)));
    }
}
