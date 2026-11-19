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

use alloy_rlp::{RlpDecodable, RlpEncodable};
use monad_mcp_common::spec::Stake as _;

use super::{
    super::super::slot::fallback::{FallbackCommitQc, Votable},
    candidate_set::{CandidateSet, SetEntry},
    types::{Timestamp, TimestampDelta, ValidatorData, WindowId},
};
use crate::spec::validator::ValidatorData as _;

/// A window's schedule, provable to a validator that took no part in the
/// agreement: the decided set and the commit certificate over its entries
#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable, RlpDecodable)]
pub struct WindowCertificate {
    pub window: WindowId,
    pub set: CandidateSet,
    pub commit_qc: FallbackCommitQc<Vec<SetEntry>>,
}

impl WindowCertificate {
    /// `window_length` is `slots_per_window * slot_interval`
    pub fn verify(&self, window_length: TimestampDelta, validator_data: &ValidatorData) -> bool {
        self.commit_qc.scope.id == self.window
            && self.commit_qc.verdict.0 == self.set.entries()
            && self.commit_qc.verify(validator_data)
            && self
                .set
                .is_valid(self.window, window_length, validator_data)
    }

    /// The first deadline of the window before this one
    pub fn prev_first_deadline(&self) -> Timestamp {
        self.set.prev_deadline()
    }

    /// The stake-weighted lower median of the submitted deadlines. The caller
    /// must guarantee that the certificate verified against `validator_data`
    pub fn first_deadline(&self, validator_data: &ValidatorData) -> Timestamp {
        let mut estimates: Vec<(Timestamp, u128)> = self
            .set
            .submissions()
            .iter()
            .map(|submission| {
                let stake = validator_data.stake(submission.submitter).amount();
                (submission.deadline, u128::from(stake))
            })
            .collect();
        estimates.sort_unstable_by_key(|(deadline, _)| *deadline);

        let total: u128 = estimates.iter().map(|(_, stake)| stake).sum();
        let mut running = 0u128;
        estimates
            .into_iter()
            .find(|(_, stake)| {
                running += stake;
                2 * running >= total
            })
            .map(|(deadline, _)| deadline)
            .expect("a candidate set holds at least one submission")
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{
        super::{
            super::super::{
                slot::fallback::monad_mvba::test_helpers as h, test_utils::assert_roundtrip,
            },
            candidate_set::test_helpers::{LENGTH, PREV, WINDOW, estimate, signed, staked},
            submission::Submission,
        },
        *,
    };

    /// The set of `submissions` with a commit certificate by validators 0 to 2
    fn certificate(
        submissions: Vec<Submission>,
        validator_data: &Arc<ValidatorData>,
    ) -> WindowCertificate {
        let set = CandidateSet::new(submissions);
        let commit_qc = h::commit_qc_in(
            WINDOW,
            h::view(1),
            set.entries(),
            &h::quorum(),
            validator_data,
        );
        WindowCertificate {
            window: WINDOW,
            set,
            commit_qc,
        }
    }

    /// One estimate per validator from 0 on, `late_ms[i]` past the earliest
    fn estimates(late_ms: &[u64]) -> Vec<Submission> {
        (0u64..)
            .zip(late_ms)
            .map(|(i, late)| estimate(i, *late))
            .collect()
    }

    fn late(ms: u64) -> Timestamp {
        PREV + LENGTH + TimestampDelta::from_millis(ms)
    }

    #[test]
    fn a_certificate_roundtrips_and_verifies_without_having_taken_part() {
        let validators = h::validator_data();
        let certificate = certificate(estimates(&[30, 10, 20]), &validators);
        assert!(certificate.verify(LENGTH, &validators));

        let decoded = assert_roundtrip(&certificate);
        assert!(decoded.verify(LENGTH, &validators));
        assert_eq!(decoded.prev_first_deadline(), PREV);
        assert_eq!(decoded.first_deadline(&validators), late(20));
    }

    #[test]
    fn a_certificate_for_another_window_does_not_verify() {
        let validators = h::validator_data();
        let genuine = certificate(estimates(&[30, 10, 20]), &validators);

        let relabelled = WindowCertificate {
            window: WindowId(5),
            ..genuine.clone()
        };
        assert!(!relabelled.verify(LENGTH, &validators));

        let entries = genuine.set.entries();
        let commit_qc =
            h::commit_qc_in(WindowId(5), h::view(1), entries, &h::quorum(), &validators);
        let other_instance = WindowCertificate {
            commit_qc: commit_qc.clone(),
            ..genuine.clone()
        };
        assert!(!other_instance.verify(LENGTH, &validators));

        // consistently window 5, but the submissions are signed for window 4
        let moved = WindowCertificate {
            window: WindowId(5),
            commit_qc,
            ..genuine
        };
        assert!(!moved.verify(LENGTH, &validators));
    }

    #[test]
    fn a_certificate_over_other_entries_does_not_verify() {
        let validators = h::validator_data();
        let decided = certificate(estimates(&[30, 10, 20]), &validators);
        let other = certificate(estimates(&[30, 10, 25]), &validators);
        assert!(other.verify(LENGTH, &validators));

        let swapped = WindowCertificate {
            set: other.set,
            ..decided
        };
        assert!(!swapped.verify(LENGTH, &validators));
    }

    #[test]
    fn a_certificate_over_an_invalid_set_does_not_verify() {
        let validators = h::validator_data();
        let two = certificate(estimates(&[30, 10]), &validators);
        assert!(two.commit_qc.verify(&validators));
        assert!(!two.verify(LENGTH, &validators));

        let too_early = vec![
            estimate(0, 0),
            estimate(1, 0),
            signed(2, WINDOW, PREV, PREV),
        ];
        assert!(!certificate(too_early, &validators).verify(LENGTH, &validators));
    }

    #[test]
    fn a_certificate_does_not_verify_against_another_committee() {
        let validators = h::validator_data();
        let certificate = certificate(estimates(&[30, 10, 20]), &validators);
        assert!(!certificate.verify(LENGTH, &staked(&[1, 1, 1, 1, 1])));
        assert!(!certificate.verify(LENGTH, &staked(&[1, 1])));
    }

    /// The window, the entries and the set are right, but the votes were cast
    /// in another view
    #[test]
    fn a_certificate_with_votes_of_another_view_does_not_verify() {
        let validators = h::validator_data();
        let genuine = certificate(estimates(&[30, 10, 20]), &validators);
        assert!(genuine.verify(LENGTH, &validators));

        let entries = genuine.set.entries();
        let other_view = h::commit_qc_in(WINDOW, h::view(2), entries, &h::quorum(), &validators);
        let mut forged = genuine;
        forged.commit_qc.sigcol = other_view.sigcol;
        assert!(forged.set.is_valid(WINDOW, LENGTH, &validators));
        assert!(!forged.verify(LENGTH, &validators));
    }

    /// The commit signers are a quorum of a lopsided committee, and half of
    /// the stake of the one the certificate is checked against
    #[test]
    fn a_certificate_short_of_a_commit_quorum_does_not_verify() {
        let validators = h::validator_data();
        let signers = [h::nodes()[2], h::nodes()[3]];
        let mut few = certificate(estimates(&[30, 10, 20]), &validators);
        few.commit_qc = h::commit_qc_in(
            WINDOW,
            h::view(1),
            few.set.entries(),
            &signers,
            &staked(&[1, 1, 5, 5]),
        );
        assert!(few.set.is_valid(WINDOW, LENGTH, &validators));
        assert!(!few.verify(LENGTH, &validators));
    }

    #[test]
    fn equal_stakes_take_the_lower_median() {
        let validators = h::validator_data();
        let odd = certificate(estimates(&[30, 10, 20]), &validators);
        assert_eq!(odd.first_deadline(&validators), late(20));

        let even = certificate(estimates(&[40, 10, 30, 20]), &validators);
        assert_eq!(even.first_deadline(&validators), late(20));

        let tied = certificate(estimates(&[10, 30, 10, 30]), &validators);
        assert_eq!(tied.first_deadline(&validators), late(10));
    }

    #[test]
    fn unequal_stakes_weigh_the_median() {
        let validators = staked(&[5, 1, 1, 1]);
        let heavy_last = certificate(estimates(&[30, 10, 20]), &validators);
        assert!(heavy_last.verify(LENGTH, &validators));
        assert_eq!(heavy_last.first_deadline(&validators), late(30));

        let heavy_first = certificate(estimates(&[10, 30, 20]), &validators);
        assert_eq!(heavy_first.first_deadline(&validators), late(10));

        // half of the set's stake is reached exactly at the lighter estimates
        let validators = staked(&[2, 1, 1, 1]);
        let split = certificate(estimates(&[30, 10, 20]), &validators);
        assert_eq!(split.first_deadline(&validators), late(20));
    }

    /// Set validity rule 6 and the median together space the windows
    #[test]
    fn a_verified_first_deadline_is_a_window_after_the_previous_one() {
        let validators = h::validator_data();
        let certificate = certificate(estimates(&[0, 0, 0]), &validators);
        assert!(certificate.verify(LENGTH, &validators));
        assert_eq!(
            certificate.first_deadline(&validators),
            certificate.prev_first_deadline() + LENGTH
        );
    }
}
