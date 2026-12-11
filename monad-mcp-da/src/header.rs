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
    wire::SignedHeaderMsg,
};

// The header check that consensus and DA share: a tree fits the message
// among the validators, and the proposer signed the proposal id.
pub fn validate_header(
    signed: &SignedProposalHeader,
    validators: &ValidatorData,
    proposer: &NodeId,
) -> bool {
    use monad_mcp_common::spec::{ProposalHeader as _, ValidatorData as _};

    let header = &signed.header;
    if scheme::dimension(header.scheme, header.msg_len, validators.len()).is_none() {
        return false;
    }
    let Some(proposer) = validators.index_of(proposer) else {
        return false;
    };
    let pid = header.pid();
    scheme::signature::verify(&signed.sig, header.scheme, &pid, validators, proposer)
}

// A signed header message is valid when its header is, and its frontier is
// the layer that the header's scheme carries under the signed root.
pub(crate) fn validate_signed_header_msg(
    message: &SignedHeaderMsg,
    validators: &ValidatorData,
    proposer: &NodeId,
) -> bool {
    use monad_mcp_common::spec::ValidatorData as _;

    let header = &message.signed_header.header;
    let Some(dimension) = scheme::dimension(header.scheme, header.msg_len, validators.len()) else {
        return false;
    };
    let frontier = &message.frontier;
    let num_frontier_nodes = scheme::num_frontier_nodes(header.scheme, &dimension);
    if frontier.nodes().len() != num_frontier_nodes || frontier.root() != header.root {
        return false;
    }
    validate_header(&message.signed_header, validators, proposer)
}

#[cfg(test)]
mod tests {
    use super::{
        super::{
            scheme::{MerkleFrontier, d33::MAX_MESSAGE_LEN},
            test_util::{
                SLOT, author, context, proposal_chunks, proposal_chunks_from, signed_header,
            },
            types::{MerkleHash, MerkleRoot, ProposalSignatureBytes, SignedProposalHeader},
            wire::SignedHeaderMsg,
        },
        validate_header, validate_signed_header_msg,
    };

    #[test]
    fn a_signed_header_message_needs_the_layer_under_its_root() {
        let context = context();
        let (message, _) = proposal_chunks(&context, 1);
        let (other, _) = proposal_chunks(&context, 2);
        let valid = |message: &SignedHeaderMsg| {
            validate_signed_header_msg(message, &context.validator_data, &author())
        };
        let with = |frontier: MerkleFrontier| SignedHeaderMsg {
            signed_header: message.signed_header.clone(),
            frontier,
        };
        assert!(valid(&message));

        // the layer of another proposal
        assert!(!valid(&with(other.frontier)));
        // a layer above: it folds to the root, and no chunk leads to it
        let root = MerkleFrontier::new(vec![message.frontier.root().0]);
        assert!(!valid(&with(root.expect("one node"))));
        let forged = MerkleFrontier::new(vec![MerkleHash([7; 32]); 16]);
        assert!(!valid(&with(forged.expect("a layer"))));

        // the right layer under a header that the proposer did not sign
        let (unsigned, _) = proposal_chunks_from(&context, 2, SLOT, 1);
        assert!(!valid(&unsigned));
    }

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

        // a field of the scheme's length that holds no signature
        let mut forged = header.clone();
        forged.sig = ProposalSignatureBytes::new(vec![0xff; 65].into());
        assert!(!auth(&forged));

        // validly signed, but no tree fits the message
        let mut oversized = header.header;
        oversized.msg_len = MAX_MESSAGE_LEN as u32 + 1;
        assert!(!auth(&signed_header(oversized, 0)));
    }
}
