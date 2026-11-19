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

use std::collections::HashSet;

use alloy_rlp::{Decodable, RlpDecodable, RlpEncodable};

use super::{
    super::{
        super::types::{IsVote, SignatureCollection, StrongQc, ValidatorData, ValidatorSet},
        FallbackView, IdOf, MvbaEntries, MvbaScope,
    },
    messages::{FallbackCommitVote, PrepareVote, TimeoutVote},
};

/// `prepareQC_{id, v}`: 2f+1 prepare votes on the same entries
pub(crate) type PrepareQc<E> = StrongQc<PrepareVote<E>>;

/// `CommitQC`: 2f+1 commit votes on the same entries
pub type FallbackCommitQc<E> = StrongQc<FallbackCommitVote<E>>;

/// `TC_{id, v}`: 2f+1 timeouts for view `v` from distinct senders
#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable)]
#[rlp(trailing)]
pub struct TimeoutCertificate<E: MvbaEntries> {
    pub id: IdOf<E>,
    pub view: FallbackView,
    // exposing raw signature collection for BLS multisig optimization
    pub groups: Vec<TimeoutGroup<E>>,
    pub high_prep_qc: Option<PrepareQc<E>>,
}

impl<E> Decodable for TimeoutCertificate<E>
where
    E: MvbaEntries + Decodable,
{
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let id = IdOf::<E>::decode(&mut payload)?;
        let view = FallbackView::decode(&mut payload)?;
        let groups = Vec::<TimeoutGroup<E>>::decode(&mut payload)?;
        let high_prep_qc = match payload.is_empty() {
            true => None,
            false => Some(PrepareQc::<E>::decode(&mut payload)?),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        let tc = Self {
            id,
            view,
            groups,
            high_prep_qc,
        };
        if !tc.is_well_formed() {
            return Err(alloy_rlp::Error::Custom(
                "timeout claims and certificate disagree",
            ));
        }
        Ok(tc)
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable, RlpDecodable)]
pub struct TimeoutGroup<E> {
    pub vote: TimeoutVote<E>,
    pub sigcol: SignatureCollection,
}

impl<E: MvbaEntries> TimeoutCertificate<E> {
    pub(crate) fn verify(&self, validator_data: &ValidatorData) -> bool {
        use monad_mcp_common::spec::Stake as _;

        use crate::spec::{validator::ValidatorData as _, vote::SignatureCollection as _};

        let scope = MvbaScope::new(self.id, self.view);

        let mut signers = ValidatorSet::new();
        for TimeoutGroup { vote, sigcol } in &self.groups {
            let data = vote.signing_bytes(&scope);
            let Some(group_signers) = sigcol.verify(&data, validator_data) else {
                return false;
            };
            // equivocating signers invalidates the certificate
            if !signers.is_disjoint(&group_signers) {
                return false;
            }
            signers.union_with(&group_signers);
        }

        let stake = validator_data.sum_stake(&signers);

        if stake <= validator_data.total_stake().supermajority_threshold() {
            return false;
        }

        self.high_prep_qc
            .as_ref()
            .is_none_or(|qc| qc.verify(validator_data))
    }

    /// A real view, one group per distinct vote, and the carried prepare
    /// certificate is the one the highest claim names
    pub(crate) fn is_well_formed(&self) -> bool {
        let votes: HashSet<&TimeoutVote<E>> = self.groups.iter().map(|group| &group.vote).collect();
        let real_view = self.view >= FallbackView::FIRST;
        let has_groups = !self.groups.is_empty();
        let one_group_per_vote = votes.len() == self.groups.len();
        if !(real_view && has_groups && one_group_per_vote) {
            return false;
        }

        let highest_claim = self
            .groups
            .iter()
            .map(|group| group.vote.high_prep_view)
            .max()
            // view 0 is the "no lock" claim
            .filter(|view| *view != FallbackView::GENESIS);

        match (highest_claim, &self.high_prep_qc) {
            (None, None) => true,
            (Some(claimed_view), Some(qc)) => {
                qc.scope == MvbaScope::new(self.id, claimed_view)
                    // no validator can hold a prepare certificate from a view
                    // later than the one it is abandoning
                    && claimed_view <= self.view
            }
            _ => false,
        }
    }

    /// `lock(J) = entries(highPrepQC(J))`: what the next leader must extend
    pub(crate) fn lock(&self) -> Option<&E> {
        self.high_prep_qc.as_ref().map(|qc| &qc.verdict.0)
    }
}
