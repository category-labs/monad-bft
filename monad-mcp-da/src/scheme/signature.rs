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

// The signature part of a scheme. Only this file knows which signature a
// scheme uses.

use bytes::BytesMut;
use monad_mcp_common::{
    ValidatorIndex,
    spec::{ProposalKeyPair, ValidatorData as _},
};

use super::super::types::{
    LeanSigProposalSignature, NodeCredential, ProposalId, ProposalSignatureBytes, Scheme,
    SecpProposalSignature, ValidatorData,
};
use crate::spec::DAProposalSignature;

enum SignatureScheme {
    Secp,
    LeanSig,
}

fn signature_scheme(scheme: Scheme) -> SignatureScheme {
    match scheme {
        Scheme::D33Secp => SignatureScheme::Secp,
        Scheme::D33LeanSig => SignatureScheme::LeanSig,
        #[cfg(feature = "enable_hollow")]
        Scheme::D33HollowSecp => SignatureScheme::Secp,
        #[cfg(feature = "enable_hollow")]
        Scheme::D33HollowLeanSig => SignatureScheme::LeanSig,
    }
}

// the bytes of the signature field of a signed header message
pub(crate) fn field_len(scheme: Scheme) -> usize {
    match signature_scheme(scheme) {
        SignatureScheme::Secp => SecpProposalSignature::LEN,
        SignatureScheme::LeanSig => LeanSigProposalSignature::LEN,
    }
}

// the deepest tree layer that a signed header message carries
pub(crate) fn frontier_layer(scheme: Scheme) -> u8 {
    match signature_scheme(scheme) {
        SignatureScheme::Secp => SecpProposalSignature::FRONTIER_LAYER,
        SignatureScheme::LeanSig => LeanSigProposalSignature::FRONTIER_LAYER,
    }
}

pub(crate) fn sign(
    pid: &ProposalId,
    scheme: Scheme,
    credential: &NodeCredential,
) -> ProposalSignatureBytes {
    match signature_scheme(scheme) {
        SignatureScheme::Secp => sign_with(&*credential.secp_proposal_key, pid),
        SignatureScheme::LeanSig => sign_with(&*credential.leansig_proposal_key, pid),
    }
}

// whether the validator at `proposer` signed the proposal id
pub(crate) fn verify(
    sig: &ProposalSignatureBytes,
    scheme: Scheme,
    pid: &ProposalId,
    validators: &ValidatorData,
    proposer: ValidatorIndex,
) -> bool {
    match signature_scheme(scheme) {
        SignatureScheme::Secp => {
            let key = validators.secp_proposal_key(proposer);
            verify_as::<SecpProposalSignature>(sig, pid, key)
        }
        SignatureScheme::LeanSig => {
            let key = validators.leansig_proposal_key(proposer);
            verify_as::<LeanSigProposalSignature>(sig, pid, key)
        }
    }
}

fn sign_with<K>(key: &K, pid: &ProposalId) -> ProposalSignatureBytes
where
    K: ProposalKeyPair,
    K::Signature: DAProposalSignature,
{
    let sig = key.sign(pid.as_bytes());
    let mut field = BytesMut::with_capacity(K::Signature::LEN);
    sig.to_bytes(&mut field);
    ProposalSignatureBytes::new(field.freeze())
}

fn verify_as<S: DAProposalSignature>(
    sig: &ProposalSignatureBytes,
    pid: &ProposalId,
    signer: &S::PubKey,
) -> bool {
    let Some(typed) = S::from_bytes(sig.as_bytes()) else {
        return false;
    };
    typed.verify(pid.as_bytes(), signer)
}

#[cfg(test)]
mod tests {
    use monad_mcp_common::spec::ProposalHeader as _;

    use super::{
        super::super::{
            test_util::{SLOT, header_at},
            types::Lane,
        },
        *,
    };

    const SCHEMES: [Scheme; 2] = [Scheme::D33Secp, Scheme::D33LeanSig];

    fn pid() -> ProposalId {
        header_at(SLOT, Lane::new_unchecked(0)).pid()
    }

    #[test]
    fn a_signature_fills_the_field_of_its_scheme() {
        let credential = NodeCredential::dummy(1);
        for scheme in SCHEMES {
            let sig = sign(&pid(), scheme, &credential);
            assert_eq!(sig.as_bytes().len(), field_len(scheme));
        }
        assert_eq!(field_len(Scheme::D33Secp), 65);
        assert_eq!(field_len(Scheme::D33LeanSig), 2464);
    }

    #[cfg(feature = "enable_hollow")]
    #[test]
    fn a_hollow_scheme_has_the_signature_of_its_d33_scheme() {
        let same = |hollow: Scheme, d33: Scheme| {
            field_len(hollow) == field_len(d33) && frontier_layer(hollow) == frontier_layer(d33)
        };
        assert!(same(Scheme::D33HollowSecp, Scheme::D33Secp));
        assert!(same(Scheme::D33HollowLeanSig, Scheme::D33LeanSig));
    }

    #[test]
    fn a_signature_verifies_only_for_its_proposer_and_its_proposal() {
        let validators = ValidatorData::dummy(4);
        let proposer = ValidatorData::dummy_index(1);
        let other = ValidatorData::dummy_index(2);
        let credential = NodeCredential::dummy(1);
        let other_pid = header_at(SLOT, Lane::new_unchecked(1)).pid();

        for scheme in SCHEMES {
            let sig = sign(&pid(), scheme, &credential);
            assert!(verify(&sig, scheme, &pid(), &validators, proposer));
            assert!(!verify(&sig, scheme, &pid(), &validators, other));
            assert!(!verify(&sig, scheme, &other_pid, &validators, proposer));
        }
    }

    #[test]
    fn a_signature_does_not_verify_under_the_other_scheme() {
        let validators = ValidatorData::dummy(4);
        let proposer = ValidatorData::dummy_index(1);
        let credential = NodeCredential::dummy(1);

        let secp = sign(&pid(), Scheme::D33Secp, &credential);
        let leansig = sign(&pid(), Scheme::D33LeanSig, &credential);
        let verifies = |sig, scheme| verify(sig, scheme, &pid(), &validators, proposer);
        assert!(!verifies(&secp, Scheme::D33LeanSig));
        assert!(!verifies(&leansig, Scheme::D33Secp));
    }
}
