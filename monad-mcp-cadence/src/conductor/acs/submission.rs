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

use alloy_rlp::{Decodable, Encodable};
use bytes::Bytes;
use monad_mcp_common::{
    MAX_VALIDATORS,
    spec::{KeyPair as _, Signature as _},
};

use super::types::{KeyPair, Signature, Timestamp, ValidatorData, ValidatorIndex, WindowId};
use crate::spec::{
    validator::ValidatorData as _,
    vote::{SigningDomain, assert_signing_prefix, signing_bytes_of},
};

pub struct SubmissionDomain;
const _: () = assert_signing_prefix::<SubmissionDomain>();

impl SigningDomain for SubmissionDomain {
    const PREFIX: &'static [u8] = b"\x1Fmonad/cadence/acs-submission/1\n";
}

/// One validator's signed estimate for a window: `deadline` for its first
/// slot, given that the window before it started at `prev_deadline`
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Submission {
    pub window: WindowId,
    pub submitter: ValidatorIndex,
    pub prev_deadline: Timestamp,
    pub deadline: Timestamp,
    pub signature: Signature,
}

impl Submission {
    pub fn new_signed(
        window: WindowId,
        submitter: ValidatorIndex,
        prev_deadline: Timestamp,
        deadline: Timestamp,
        key: &KeyPair,
    ) -> Self {
        let signature = key.sign(&signed_bytes(window, prev_deadline, deadline));

        Self {
            window,
            submitter,
            prev_deadline,
            deadline,
            signature,
        }
    }

    /// Whether the submitter is in the committee and signed this estimate
    pub fn verify(&self, validator_data: &ValidatorData) -> bool {
        if self.submitter.get() >= validator_data.len() {
            return false;
        }
        let data = signed_bytes(self.window, self.prev_deadline, self.deadline);
        self.signature
            .verify(&data, validator_data.vote_key(self.submitter))
    }
}

/// The submitter is not signed over: the signature verifies under its key only
fn signed_bytes(window: WindowId, prev_deadline: Timestamp, deadline: Timestamp) -> Bytes {
    signing_bytes_of::<SubmissionDomain>(&[&window, &prev_deadline, &deadline])
}

/// A validator index on the wire. Decoding bounds it by `MAX_VALIDATORS` only;
/// whether it is in a committee is for whoever holds the validator data
pub(super) struct WireIndex(pub(super) ValidatorIndex);

impl Encodable for WireIndex {
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        self.0.get().encode(out);
    }

    fn length(&self) -> usize {
        self.0.get().length()
    }
}

impl Decodable for WireIndex {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let index = u16::decode(buf)?;
        ValidatorIndex::new(usize::from(index), MAX_VALIDATORS)
            .map(Self)
            .ok_or(alloy_rlp::Error::Custom("validator index out of range"))
    }
}

// ValidatorIndex has no codec of its own, so the derives do not apply
impl Encodable for Submission {
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        let fields: [&dyn Encodable; 5] = [
            &self.window,
            &WireIndex(self.submitter),
            &self.prev_deadline,
            &self.deadline,
            &self.signature,
        ];
        alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
    }

    fn length(&self) -> usize {
        let fields: [&dyn Encodable; 5] = [
            &self.window,
            &WireIndex(self.submitter),
            &self.prev_deadline,
            &self.deadline,
            &self.signature,
        ];
        alloy_rlp::list_length::<_, dyn Encodable>(&fields)
    }
}

impl Decodable for Submission {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let result = Self {
            window: WindowId::decode(&mut payload)?,
            submitter: WireIndex::decode(&mut payload)?.0,
            prev_deadline: Timestamp::decode(&mut payload)?,
            deadline: Timestamp::decode(&mut payload)?,
            signature: Signature::decode(&mut payload)?,
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::super::super::{
            slot::fallback::monad_mvba::test_helpers as h,
            test_utils::{assert_roundtrip, dummy_index},
        },
        *,
    };

    const WINDOW: WindowId = WindowId(4);
    const PREV: Timestamp = Timestamp::from_nanos(1_000);
    const DEADLINE: Timestamp = Timestamp::from_nanos(2_000);

    fn submission() -> Submission {
        let node = h::nodes()[1];
        Submission::new_signed(WINDOW, dummy_index(node), PREV, DEADLINE, &node.keypair())
    }

    #[test]
    fn the_signature_covers_the_prefix_and_the_three_values() {
        let signed = signed_bytes(WINDOW, PREV, DEADLINE);
        let list = [0xc7, 4, 0x82, 0x03, 0xe8, 0x82, 0x07, 0xd0];
        assert_eq!(signed, [SubmissionDomain::PREFIX, &list].concat());
    }

    #[test]
    fn a_submission_verifies_under_its_submitter_only() {
        let validators = h::validator_data();
        let genuine = submission();
        assert!(genuine.verify(&validators));

        let other_submitter = Submission {
            submitter: dummy_index(h::nodes()[2]),
            ..genuine.clone()
        };
        assert!(!other_submitter.verify(&validators));

        let outside_committee = Submission {
            submitter: ValidatorIndex::new(validators.len(), MAX_VALIDATORS).expect("in range"),
            ..genuine
        };
        assert!(!outside_committee.verify(&validators));
    }

    #[test]
    fn a_changed_value_breaks_the_signature() {
        let validators = h::validator_data();
        let genuine = submission();

        let changed = [
            Submission {
                window: WindowId(5),
                ..genuine.clone()
            },
            Submission {
                prev_deadline: Timestamp::from_nanos(1_001),
                ..genuine.clone()
            },
            Submission {
                deadline: Timestamp::from_nanos(2_001),
                ..genuine
            },
        ];
        for submission in changed {
            assert!(!submission.verify(&validators), "{submission:?}");
        }
    }

    #[test]
    fn a_submission_roundtrips_and_still_verifies() {
        let decoded = assert_roundtrip(&submission());
        assert!(decoded.verify(&h::validator_data()));
    }

    #[test]
    fn an_index_past_the_validator_limit_does_not_decode() {
        let genuine = submission();
        let encode = |index: usize| {
            let fields: [&dyn Encodable; 5] = [
                &genuine.window,
                &index,
                &genuine.prev_deadline,
                &genuine.deadline,
                &genuine.signature,
            ];
            let mut out = Vec::new();
            alloy_rlp::encode_list::<_, dyn Encodable>(&fields, &mut out);
            out
        };

        let last = alloy_rlp::decode_exact::<Submission>(&encode(MAX_VALIDATORS - 1));
        assert_eq!(last.map(|s| s.submitter.get()), Ok(MAX_VALIDATORS - 1));
        assert!(alloy_rlp::decode_exact::<Submission>(&encode(MAX_VALIDATORS)).is_err());
        assert!(alloy_rlp::decode_exact::<Submission>(&encode(usize::from(u16::MAX) + 1)).is_err());
    }
}
