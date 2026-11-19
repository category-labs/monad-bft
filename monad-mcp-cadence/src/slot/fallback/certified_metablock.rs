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

//! The value the slot's fallback MVBA agrees on: a metablock with the
//! certificate that admits it

use alloy_rlp::{Decodable, Encodable};

use super::{
    super::types::Lanes,
    EnterFallbackCert, Entry, Metablock, ValidateCert, ValidateInput, Votable,
    monad_mvba::{MakesValidationContext, MvbaContext, ValidationContext},
};

const FAST_TAG: u8 = 1;
const NON_FAST_TAG: u8 = 2;

const UNKNOWN_TAG: alloy_rlp::Error = alloy_rlp::Error::Custom("unknown CertifiedMetablock tag");
const TAG_MISMATCH: alloy_rlp::Error =
    alloy_rlp::Error::Custom("CertifiedMetablock tag disagrees with its block");

/// A metablock as the fallback MVBA runs over it, so the certificate admitting
/// it travels wherever the block does. A fast metablock stands alone; any other
/// one carries the `fbcert` the paper makes a field of it
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct CertifiedMetablock(Certified);

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
enum Certified {
    Fast(Metablock),
    NonFast {
        block: Metablock,
        fbcert: EnterFallbackCert,
    },
}

impl CertifiedMetablock {
    /// `None` unless `block` is fast
    pub fn fast(block: Metablock) -> Option<Self> {
        block.is_fast().then_some(Self(Certified::Fast(block)))
    }

    /// A block with an fbcert in hand; the cert is dropped if the block is fast
    pub fn with_fbcert(block: Metablock, fbcert: EnterFallbackCert) -> Self {
        if block.is_fast() {
            Self(Certified::Fast(block))
        } else {
            Self(Certified::NonFast { block, fbcert })
        }
    }

    pub fn block(&self) -> &Metablock {
        match &self.0 {
            Certified::Fast(block) | Certified::NonFast { block, .. } => block,
        }
    }

    pub fn fbcert(&self) -> Option<&EnterFallbackCert> {
        match &self.0 {
            Certified::Fast(_) => None,
            Certified::NonFast { fbcert, .. } => Some(fbcert),
        }
    }

    fn rlp_fields(&self) -> Vec<&dyn Encodable> {
        match &self.0 {
            Certified::Fast(block) => vec![&FAST_TAG, block],
            Certified::NonFast { block, fbcert } => vec![&NON_FAST_TAG, block, fbcert],
        }
    }
}

impl Encodable for CertifiedMetablock {
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        alloy_rlp::encode_list::<_, dyn Encodable>(&self.rlp_fields(), out);
    }

    fn length(&self) -> usize {
        alloy_rlp::list_length::<_, dyn Encodable>(&self.rlp_fields())
    }
}

impl Decodable for CertifiedMetablock {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let value = match u8::decode(&mut payload)? {
            FAST_TAG => Self::fast(Metablock::decode(&mut payload)?).ok_or(TAG_MISMATCH)?,
            NON_FAST_TAG => {
                let block = Metablock::decode(&mut payload)?;
                let fbcert = EnterFallbackCert::decode(&mut payload)?;
                if block.is_fast() {
                    return Err(TAG_MISMATCH);
                }
                Self(Certified::NonFast { block, fbcert })
            }
            _ => return Err(UNKNOWN_TAG),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(value)
    }
}

impl ValidateInput for CertifiedMetablock {
    type Context = ValidationContext;

    /// `Metablock.is_valid`; a non-fast metablock's fbcert must be valid too
    fn validate(&self, context: &Self::Context) -> bool {
        match &self.0 {
            Certified::Fast(block) => block.validate(context),
            Certified::NonFast { block, fbcert } => {
                block.validate(context) && fbcert.validate(context)
            }
        }
    }
}

impl Votable for CertifiedMetablock {
    type Entries = Lanes<Entry>;

    fn entries(&self) -> Self::Entries {
        self.block().entries()
    }
}

impl MakesValidationContext<CertifiedMetablock> for MvbaContext {
    fn make_validation_context(&self) -> ValidationContext {
        MakesValidationContext::<Metablock>::make_validation_context(self)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use monad_mcp_common::SlotDeadline;

    use super::{
        super::{
            super::{
                super::{
                    conductor::{CadenceConductor, acs::median::MedianAcs},
                    message::CadenceWireMsg,
                    test_utils::assert_roundtrip,
                },
                chorus,
                fast::EnterFallbackVote,
                types::{HeaderAuth, Slot},
            },
            monad_mvba::{
                MvbaMessage, PrePrepareMsg,
                test_helpers::{
                    NUM_LANES, SLOT, commit_qc_message, enter_fallback_cert, leader_of, metablock,
                    mixed_evidence_metablock, prepare_qc_in, quorum, strong_qc,
                    timeout_certificate, timeout_certificate_in, validator_data, view,
                },
            },
        },
        *,
    };

    type Wire = CadenceWireMsg<chorus::Chorus, CadenceConductor<MedianAcs<SlotDeadline>>>;

    fn fast_value() -> CertifiedMetablock {
        CertifiedMetablock::fast(metablock(1, &validator_data())).expect("a fast metablock")
    }

    fn non_fast_value() -> CertifiedMetablock {
        let validator_data = validator_data();
        CertifiedMetablock::with_fbcert(
            mixed_evidence_metablock(1, &validator_data),
            enter_fallback_cert(&validator_data),
        )
    }

    fn validation_context() -> ValidationContext {
        ValidationContext {
            slot: SLOT,
            num_lanes: NUM_LANES,
            validator_data: validator_data(),
            header_auth: Arc::new(HeaderAuth::new(|_| false)),
        }
    }

    fn encoded_list(fields: &[&dyn Encodable]) -> Vec<u8> {
        let mut out = Vec::new();
        alloy_rlp::encode_list::<_, dyn Encodable>(fields, &mut out);
        out
    }

    fn decoded(bytes: &[u8]) -> alloy_rlp::Result<CertifiedMetablock> {
        alloy_rlp::decode_exact(bytes)
    }

    fn leading_tag(value: &CertifiedMetablock) -> u8 {
        let encoded = alloy_rlp::encode(value);
        let mut payload =
            alloy_rlp::Header::decode_bytes(&mut encoded.as_slice(), true).expect("a list");
        u8::decode(&mut payload).expect("a tag")
    }

    #[test]
    fn the_constructors_pair_certificates_with_exactly_the_non_fast_blocks() {
        let validator_data = validator_data();
        let fast = metablock(1, &validator_data);
        let non_fast = mixed_evidence_metablock(1, &validator_data);
        let fbcert = enter_fallback_cert(&validator_data);

        assert!(CertifiedMetablock::fast(non_fast.clone()).is_none());
        assert_eq!(
            CertifiedMetablock::with_fbcert(fast.clone(), fbcert.clone()),
            CertifiedMetablock::fast(fast).expect("a fast metablock"),
            "a fast block drops the cert it was handed"
        );
        let value = CertifiedMetablock::with_fbcert(non_fast.clone(), fbcert.clone());
        assert_eq!(value.block(), &non_fast);
        assert_eq!(value.fbcert(), Some(&fbcert));
    }

    #[test]
    fn both_variants_roundtrip() {
        for value in [fast_value(), non_fast_value()] {
            assert_eq!(assert_roundtrip(&value), value);
        }
        assert_eq!(leading_tag(&fast_value()), FAST_TAG);
        assert_eq!(leading_tag(&non_fast_value()), NON_FAST_TAG);
    }

    #[test]
    fn decode_rejects_an_unknown_tag() {
        let block = metablock(1, &validator_data());
        assert_eq!(decoded(&encoded_list(&[&3u8, &block])), Err(UNKNOWN_TAG));
    }

    #[test]
    fn decode_rejects_a_tag_that_disagrees_with_the_block() {
        let validator_data = validator_data();
        let fast = metablock(1, &validator_data);
        let non_fast = mixed_evidence_metablock(1, &validator_data);
        let fbcert = enter_fallback_cert(&validator_data);

        let fast_tagged_non_fast = encoded_list(&[&NON_FAST_TAG, &fast, &fbcert]);
        assert_eq!(decoded(&fast_tagged_non_fast), Err(TAG_MISMATCH));

        let non_fast_tagged_fast = encoded_list(&[&FAST_TAG, &non_fast]);
        assert_eq!(decoded(&non_fast_tagged_fast), Err(TAG_MISMATCH));
    }

    #[test]
    fn decode_rejects_trailing_bytes() {
        let validator_data = validator_data();
        let fast = metablock(1, &validator_data);
        let non_fast = mixed_evidence_metablock(1, &validator_data);
        let fbcert = enter_fallback_cert(&validator_data);

        // a fast value with a certificate after it, and a non-fast one with two
        let fast_with_cert = encoded_list(&[&FAST_TAG, &fast, &fbcert]);
        assert_eq!(
            decoded(&fast_with_cert),
            Err(alloy_rlp::Error::UnexpectedLength)
        );
        let doubled_cert = encoded_list(&[&NON_FAST_TAG, &non_fast, &fbcert, &fbcert]);
        assert_eq!(
            decoded(&doubled_cert),
            Err(alloy_rlp::Error::UnexpectedLength)
        );
    }

    #[test]
    fn validate_checks_the_fbcert_of_a_non_fast_block() {
        let validator_data = validator_data();
        let context = validation_context();
        assert!(fast_value().validate(&context));
        assert!(non_fast_value().validate(&context));

        // genuinely aggregated, but it admits another slot to the fallback path
        let foreign = strong_qc(
            Slot(SLOT.get() + 1),
            EnterFallbackVote,
            &quorum(),
            &validator_data,
        );
        let value =
            CertifiedMetablock::with_fbcert(mixed_evidence_metablock(1, &validator_data), foreign);
        assert!(!value.validate(&context));
    }

    #[test]
    fn mvba_messages_roundtrip_inside_the_chorus_and_cadence_framing() {
        let validator_data = validator_data();
        let tc = timeout_certificate(view(1), None, &validator_data);
        let MvbaMessage::CommitQc(commit_qc) =
            commit_qc_message(view(1), &metablock(1, &validator_data), &validator_data)
        else {
            unreachable!("the helper builds a commit certificate");
        };

        let mut messages = vec![
            MvbaMessage::<CertifiedMetablock>::CommitQc(commit_qc),
            MvbaMessage::Tc(tc.clone()),
        ];
        for value in [fast_value(), non_fast_value()] {
            for (v, tc) in [(view(1), None), (view(2), Some(tc.clone()))] {
                let leader = leader_of(v).keypair();
                let pre_prepare = PrePrepareMsg::new_signed(SLOT, v, value.clone(), tc, &leader);
                messages.push(MvbaMessage::PrePrepare(pre_prepare));
            }
        }
        for message in messages {
            assert_roundtrip(&Wire::Slot(chorus::ChorusMessage::Fallback(message)));
        }
    }

    const CORE_PROPOSAL_ON_THE_WIRE: &str = concat!(
        "f9013801f9013407f9013001f9012c82012c02f89802f87ef83d03f83ac28080e201a06400000000",
        "00000000000000000000000000000000000000ca921c003c6a84a9d307885c92938ad78b029f889c",
        "193e643a837ee2f83d01f83ac28001e201a065000000000000000000000000000000000000000000",
        "00001247f49ada4dbc84d307887a6a1f94db438ce088b7cc372ead930430d680c0d30788d796de8e",
        "f674a16d88b43c1f9ccd512fdaf880f87e82012c01d6d501d307885c8b9107af7d9569885f23715b",
        "c6c59e2ff861c482012c01f846e201a0640000000000000000000000000000000000000000000000",
        "ca921c003c6a84a9e201a06500000000000000000000000000000000000000000000001247f49ada",
        "4dbc84d30788a2ed314c2ccea4ad8846b67f729dbf3c5ccb0288decd1af1aad9f0b580",
    );

    /// A view-2 proposal of a non-fast value under a lock in slot 300, in the
    /// Chorus and Cadence framing, as hex. A refactor must leave the literal alone
    #[test]
    fn the_wire_bytes_of_a_core_proposal_are_pinned() {
        // a multiple of the cluster size, so `leader_of` holds in it too
        let slot = Slot(300);
        let validators = validator_data();
        let key = leader_of(view(2)).keypair();
        let value = non_fast_value();
        let lock = prepare_qc_in(slot, view(1), &value.entries(), &validators);
        let tc = timeout_certificate_in(slot, view(1), Some(lock), &validators);
        let proposal = PrePrepareMsg::new_signed(slot, view(2), value, Some(tc), &key);
        let wire = Wire::Slot(chorus::ChorusMessage::Fallback(MvbaMessage::PrePrepare(
            proposal,
        )));

        // the roundtrip check holds the network bytes to this encoding
        assert_roundtrip(&wire);
        assert_eq!(
            hex::encode(alloy_rlp::encode(&wire)),
            CORE_PROPOSAL_ON_THE_WIRE
        );
    }
}
