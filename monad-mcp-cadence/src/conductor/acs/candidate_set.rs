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

use std::sync::Arc;

use alloy_rlp::{Decodable, Encodable, RlpEncodableWrapper};
use monad_mcp_common::spec::Stake as _;

use super::{
    super::super::slot::fallback::{MvbaEntries, MvbaKind, ValidateInput, Votable},
    submission::{Submission, WireIndex},
    types::{
        RepeatUntil, Timestamp, TimestampDelta, ValidatorData, ValidatorIndex, ValidatorSet,
        WindowId,
    },
};
use crate::spec::{
    validator::ValidatorData as _,
    vote::{SigningDomain, assert_signing_prefix},
};

/// One instance per window, over the entries of a candidate set. Its four
/// `acs-*` domains keep its signatures apart from the slot kind's
pub struct WindowKind;

impl MvbaKind for WindowKind {
    type Id = WindowId;
    type PrePrepareDomain = WindowPrePrepareDomain;
    type PrepareDomain = WindowPrepareDomain;
    type CommitDomain = WindowCommitDomain;
    type TimeoutDomain = WindowTimeoutDomain;

    fn leader_seed(window: WindowId) -> u64 {
        window.get()
    }

    /// Sent once: a validator the decision leaves behind needs the window
    /// certificate, which carries the set as well
    fn commit_qc_repeat(_: WindowId) -> Option<RepeatUntil> {
        None
    }
}

pub struct WindowPrePrepareDomain;
const _: () = assert_signing_prefix::<WindowPrePrepareDomain>();

impl SigningDomain for WindowPrePrepareDomain {
    const PREFIX: &'static [u8] = b"\x20monad/cadence/acs-pre-prepare/1\n";
}

pub struct WindowPrepareDomain;
const _: () = assert_signing_prefix::<WindowPrepareDomain>();

impl SigningDomain for WindowPrepareDomain {
    const PREFIX: &'static [u8] = b"\x1Cmonad/cadence/acs-prepare/1\n";
}

pub struct WindowCommitDomain;
const _: () = assert_signing_prefix::<WindowCommitDomain>();

impl SigningDomain for WindowCommitDomain {
    const PREFIX: &'static [u8] = b"\x1Bmonad/cadence/acs-commit/1\n";
}

pub struct WindowTimeoutDomain;
const _: () = assert_signing_prefix::<WindowTimeoutDomain>();

impl SigningDomain for WindowTimeoutDomain {
    const PREFIX: &'static [u8] = b"\x1Cmonad/cadence/acs-timeout/1\n";
}

/// What one submission adds to `entries(x)`: the estimate without its
/// signature, so sets of the same estimates are voted on as one
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct SetEntry {
    pub submitter: ValidatorIndex,
    pub prev_deadline: Timestamp,
    pub deadline: Timestamp,
}

impl MvbaEntries for Vec<SetEntry> {
    type Kind = WindowKind;
}

/// The value a window's MVBA agrees on: submissions in ascending order of
/// submitter, at least one. Whether they form a quorum is for `is_valid`
#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodableWrapper)]
pub struct CandidateSet(Vec<Submission>);

impl CandidateSet {
    /// Puts `submissions` in submitter order. The caller passes at least one
    pub fn new(mut submissions: Vec<Submission>) -> Self {
        assert!(
            !submissions.is_empty(),
            "a candidate set holds at least one submission"
        );
        submissions.sort_by_key(|submission| submission.submitter);
        Self(submissions)
    }

    pub fn submissions(&self) -> &[Submission] {
        &self.0
    }

    /// The `prev_deadline` of the first submission, which a valid set shares
    pub fn prev_deadline(&self) -> Timestamp {
        self.0[0].prev_deadline
    }

    /// The paper's `valid_acs_set` for `window`, whose length is
    /// `window_length`. Reads nothing but its arguments
    pub(crate) fn is_valid(
        &self,
        window: WindowId,
        window_length: TimestampDelta,
        validator_data: &ValidatorData,
    ) -> bool {
        let above_genesis = window > WindowId::FIRST;
        let ascending = self
            .0
            .windows(2)
            .all(|pair| pair[0].submitter < pair[1].submitter);
        let in_committee = self
            .0
            .iter()
            .all(|submission| submission.submitter.get() < validator_data.len());
        // the stake and signature checks below index by submitter
        if !(above_genesis && ascending && in_committee) {
            return false;
        }

        let submitters: ValidatorSet = self.0.iter().map(|s| s.submitter).collect();
        let stake = validator_data.sum_stake(&submitters);
        if stake <= validator_data.total_stake().supermajority_threshold() {
            return false;
        }

        let prev_deadline = self.prev_deadline();
        let Some(earliest) = prev_deadline.checked_add_delta(window_length) else {
            return false;
        };
        self.0.iter().all(|submission| {
            let signed = submission.window == window && submission.verify(validator_data);
            let same_prev = submission.prev_deadline == prev_deadline;
            signed && same_prev && submission.deadline >= earliest
        })
    }
}

impl Decodable for CandidateSet {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let submissions = Vec::<Submission>::decode(buf)?;
        if submissions.is_empty() {
            return Err(alloy_rlp::Error::Custom("candidate set has no submission"));
        }
        Ok(Self(submissions))
    }
}

/// What a candidate set is checked against: the instance's window and the
/// committee, never the checker's own state
#[derive(Clone)]
pub struct SetContext {
    pub window: WindowId,
    /// `slots_per_window * slot_interval`
    pub window_length: TimestampDelta,
    pub validator_data: Arc<ValidatorData>,
}

impl ValidateInput for CandidateSet {
    type Context = SetContext;

    fn validate(&self, context: &Self::Context) -> bool {
        self.is_valid(
            context.window,
            context.window_length,
            &context.validator_data,
        )
    }
}

impl Votable for CandidateSet {
    type Entries = Vec<SetEntry>;

    fn entries(&self) -> Self::Entries {
        self.0
            .iter()
            .map(|submission| SetEntry {
                submitter: submission.submitter,
                prev_deadline: submission.prev_deadline,
                deadline: submission.deadline,
            })
            .collect()
    }
}

// ValidatorIndex has no codec of its own, so the derives do not apply
impl Encodable for SetEntry {
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        let fields: [&dyn Encodable; 3] = [
            &WireIndex(self.submitter),
            &self.prev_deadline,
            &self.deadline,
        ];
        alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
    }

    fn length(&self) -> usize {
        let fields: [&dyn Encodable; 3] = [
            &WireIndex(self.submitter),
            &self.prev_deadline,
            &self.deadline,
        ];
        alloy_rlp::list_length::<_, dyn Encodable>(&fields)
    }
}

impl Decodable for SetEntry {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let result = Self {
            submitter: WireIndex::decode(&mut payload)?.0,
            prev_deadline: Timestamp::decode(&mut payload)?,
            deadline: Timestamp::decode(&mut payload)?,
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(result)
    }
}

#[cfg(test)]
pub(super) mod test_helpers {
    use std::{collections::HashMap, sync::Arc};

    use monad_mcp_common::spec::KeyPair as _;

    use super::{
        super::{
            super::super::test_utils::dummy_index,
            types::{NodeId, Stake, Timestamp, TimestampDelta, ValidatorData, WindowId},
        },
        Submission,
    };

    // a multiple of the four-validator cluster, so the MVBA helpers' leader
    // rule holds in it
    pub(crate) const WINDOW: WindowId = WindowId(4);
    pub(crate) const LENGTH: TimestampDelta = TimestampDelta::from_millis(1_000);
    pub(crate) const PREV: Timestamp = Timestamp::from_millis(5_000);

    /// Validators `0..stakes.len()` holding `stakes`
    pub(crate) fn staked(stakes: &[u64]) -> Arc<ValidatorData> {
        let nodes = (0u64..).map(NodeId::dummy).zip(stakes);
        let valset: HashMap<_, _> = nodes
            .clone()
            .map(|(node, stake)| (node, Stake::from(*stake)))
            .collect();
        let mapping: HashMap<_, _> = nodes
            .map(|(node, _)| (node, node.keypair().pubkey()))
            .collect();

        Arc::new(ValidatorData::new(valset, mapping))
    }

    /// Validator `i`'s own, well-signed submission
    pub(crate) fn signed(
        i: u64,
        window: WindowId,
        prev_deadline: Timestamp,
        deadline: Timestamp,
    ) -> Submission {
        let node = NodeId::dummy(i);
        Submission::new_signed(
            window,
            dummy_index(node),
            prev_deadline,
            deadline,
            &node.keypair(),
        )
    }

    /// [`signed`] for [`WINDOW`], `late_ms` after the earliest deadline it allows
    pub(crate) fn estimate(i: u64, late_ms: u64) -> Submission {
        let deadline = PREV + LENGTH + TimestampDelta::from_millis(late_ms);
        signed(i, WINDOW, PREV, deadline)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use monad_mcp_common::{
        rlp::RlpNone,
        spec::{KeyPair as _, Signature as _},
    };

    use super::{
        super::{
            super::super::{
                message::{Outbound, SlotRecipients},
                slot::fallback::{
                    Entry, MVBAOutput, Mvba, MvbaScope, SlotKind,
                    monad_mvba::{
                        MonadMvba, MvbaContext, MvbaMessage, PrePrepareMsg, TimerEvent,
                        test_helpers as h,
                    },
                },
                test_utils::{assert_roundtrip, dummy_index},
            },
            submission::SubmissionDomain,
            types::{IsVote, Lanes, NodeId, Slot},
        },
        test_helpers::{LENGTH, PREV, WINDOW, estimate, signed, staked},
        *,
    };
    use crate::spec::vote::signing_bytes_of;

    fn context() -> SetContext {
        SetContext {
            window: WINDOW,
            window_length: LENGTH,
            validator_data: h::validator_data(),
        }
    }

    /// Three of four equal validators, each with its own estimate
    fn quorum() -> Vec<Submission> {
        (0..3).map(|i| estimate(i, i)).collect()
    }

    fn with(i: usize, submission: Submission) -> CandidateSet {
        let mut submissions = quorum();
        submissions[i] = submission;
        CandidateSet(submissions)
    }

    #[test]
    fn a_quorum_of_signed_estimates_is_valid() {
        assert!(CandidateSet::new(quorum()).validate(&context()));
        let everyone = (0..4).map(|i| estimate(i, 0)).collect();
        assert!(CandidateSet::new(everyone).validate(&context()));
    }

    #[test]
    fn new_orders_by_submitter() {
        let mut reversed = quorum();
        reversed.reverse();
        assert_eq!(CandidateSet::new(reversed), CandidateSet::new(quorum()));
    }

    #[test]
    fn rule_1_the_genesis_window_has_no_valid_set() {
        let genesis = WindowId::FIRST;
        let earliest = PREV + LENGTH;
        let set = CandidateSet::new((0..3).map(|i| signed(i, genesis, PREV, earliest)).collect());
        assert!(!set.is_valid(genesis, LENGTH, &h::validator_data()));

        let next = WindowId(1);
        let set = CandidateSet::new((0..3).map(|i| signed(i, next, PREV, earliest)).collect());
        assert!(set.is_valid(next, LENGTH, &h::validator_data()));
    }

    #[test]
    fn rule_2_a_repeated_submitter_is_invalid() {
        let mut submissions = quorum();
        submissions.insert(1, submissions[1].clone());
        assert!(!CandidateSet(submissions).validate(&context()));
    }

    #[test]
    fn rule_2_submitters_out_of_order_are_invalid() {
        let mut submissions = quorum();
        submissions.swap(0, 1);
        assert!(!CandidateSet(submissions).validate(&context()));
    }

    #[test]
    fn rule_2_a_submitter_outside_the_committee_is_invalid() {
        let mut submissions = quorum();
        submissions.push(estimate(4, 0));
        assert!(!CandidateSet(submissions).validate(&context()));
    }

    #[test]
    fn rule_3_less_than_a_quorum_is_invalid() {
        let two = quorum()[..2].to_vec();
        assert!(!CandidateSet::new(two).validate(&context()));
    }

    #[test]
    fn rule_3_the_quorum_is_of_stake_not_of_validators() {
        let context = SetContext {
            validator_data: staked(&[5, 1, 1, 1]),
            ..context()
        };
        let heavy = CandidateSet::new(vec![estimate(0, 0), estimate(1, 0)]);
        assert!(heavy.validate(&context));
        let light = CandidateSet::new((1..4).map(|i| estimate(i, 0)).collect());
        assert!(!light.validate(&context));
    }

    #[test]
    fn rule_4_a_signature_by_another_validator_is_invalid() {
        let other = NodeId::dummy(3);
        let genuine = estimate(1, 1);
        let forged = Submission::new_signed(
            WINDOW,
            genuine.submitter,
            genuine.prev_deadline,
            genuine.deadline,
            &other.keypair(),
        );
        assert!(!with(1, forged).validate(&context()));
    }

    #[test]
    fn rule_4_a_deadline_changed_after_signing_is_invalid() {
        let changed = Submission {
            deadline: estimate(1, 2).deadline,
            ..estimate(1, 1)
        };
        assert!(!with(1, changed).validate(&context()));
    }

    #[test]
    fn rule_4_a_submission_for_another_window_is_invalid() {
        let other = signed(1, WindowId(5), PREV, PREV + LENGTH);
        assert!(!with(1, other.clone()).validate(&context()));

        let relabelled = Submission {
            window: WINDOW,
            ..other
        };
        assert!(!with(1, relabelled).validate(&context()));
    }

    #[test]
    fn rule_5_a_different_prev_deadline_is_invalid() {
        let deadline = estimate(0, 0).deadline;
        let earlier = signed(2, WINDOW, PREV.saturating_sub_delta(LENGTH), deadline);
        assert!(!with(2, earlier).validate(&context()));

        let first = signed(0, WINDOW, PREV.saturating_sub_delta(LENGTH), deadline);
        assert!(!with(0, first).validate(&context()));
    }

    #[test]
    fn rule_6_a_deadline_less_than_a_window_after_prev_is_invalid() {
        let earliest = PREV + LENGTH;
        assert!(with(1, signed(1, WINDOW, PREV, earliest)).validate(&context()));

        let early = earliest.saturating_sub_delta(TimestampDelta::from_nanos(1));
        assert!(!with(1, signed(1, WINDOW, PREV, early)).validate(&context()));
    }

    #[test]
    fn rule_6_a_prev_deadline_at_the_end_of_time_is_invalid() {
        let end = Timestamp::from_nanos(u128::MAX);
        let set = CandidateSet::new((0..3).map(|i| signed(i, WINDOW, end, end)).collect());
        assert!(!set.validate(&context()));
    }

    #[test]
    fn the_entries_are_the_estimates_without_signatures() {
        let set = CandidateSet::new(quorum());
        let submissions = set.submissions();
        let entries = set.entries();
        assert_eq!(entries.len(), submissions.len());
        for (entry, submission) in entries.iter().zip(submissions) {
            assert_eq!(entry.submitter, submission.submitter);
            assert_eq!(entry.prev_deadline, submission.prev_deadline);
            assert_eq!(entry.deadline, submission.deadline);
        }

        let mut other_signature = quorum();
        other_signature[1].signature.make_invalid();
        assert_eq!(CandidateSet(other_signature).entries(), entries);
    }

    #[test]
    fn a_set_and_its_entries_roundtrip() {
        let set = CandidateSet::new(quorum());
        assert!(assert_roundtrip(&set).validate(&context()));
        assert_roundtrip(&set.entries());
        assert!(alloy_rlp::decode_exact::<CandidateSet>(&[0xc0]).is_err());
    }

    #[test]
    fn the_mvba_messages_of_a_window_roundtrip() {
        type M = MvbaMessage<CandidateSet>;
        let validators = h::validator_data();
        let set = CandidateSet::new(quorum());
        let leader = h::leader_of(h::view(1));

        let proposal =
            PrePrepareMsg::new_signed(WINDOW, h::view(1), set.clone(), None, &leader.keypair());
        let commit_qc =
            h::commit_qc_in(WINDOW, h::view(1), set.entries(), &h::quorum(), &validators);
        assert_roundtrip(&M::PrePrepare(proposal));
        assert_roundtrip(&M::CommitQc(commit_qc));
    }

    fn prefixes<K: MvbaKind>() -> [&'static [u8]; 4] {
        [
            <K::PrePrepareDomain as SigningDomain>::PREFIX,
            <K::PrepareDomain as SigningDomain>::PREFIX,
            <K::CommitDomain as SigningDomain>::PREFIX,
            <K::TimeoutDomain as SigningDomain>::PREFIX,
        ]
    }

    /// No signature of a window instance or submission can be read as another
    /// message of either kind
    #[test]
    fn the_window_and_slot_kinds_sign_under_distinct_prefixes() {
        let mut all = prefixes::<SlotKind>().to_vec();
        all.extend(prefixes::<WindowKind>());
        all.push(SubmissionDomain::PREFIX);
        for (i, prefix) in all.iter().enumerate() {
            assert!(!all[..i].contains(prefix));
        }
    }

    /// Each message of a window instance has the `acs-*` prefix of its own name
    #[test]
    fn the_window_kind_signs_under_the_acs_prefixes() {
        assert_eq!(
            prefixes::<WindowKind>(),
            [
                b"\x20monad/cadence/acs-pre-prepare/1\n".as_slice(),
                b"\x1Cmonad/cadence/acs-prepare/1\n",
                b"\x1Bmonad/cadence/acs-commit/1\n",
                b"\x1Cmonad/cadence/acs-timeout/1\n",
            ]
        );
    }

    /// Slot 7 and window 7 with no entries encode alike, so the domain is all
    /// that keeps a vote of one kind from counting in the other
    #[test]
    fn a_slot_vote_does_not_verify_as_a_window_vote() {
        let validators = h::validator_data();
        let signers = h::quorum();
        let view = h::view(1);
        let no_lanes = Lanes::new(0, |_| Entry::Negative);
        let slot_qc = h::commit_qc_in(Slot(7), view, no_lanes, &signers, &validators);
        let no_entries = Vec::<SetEntry>::new();
        let window_qc = h::commit_qc_in(WindowId(7), view, no_entries, &signers, &validators);

        let slot_signed = slot_qc.verdict.signing_bytes(&slot_qc.scope);
        let window_signed = window_qc.verdict.signing_bytes(&window_qc.scope);
        let slot_body = slot_signed
            .strip_prefix(<<SlotKind as MvbaKind>::CommitDomain as SigningDomain>::PREFIX)
            .expect("signed under the slot domain");
        let window_body = window_signed
            .strip_prefix(WindowCommitDomain::PREFIX)
            .expect("signed under the window domain");
        assert_eq!(slot_body, window_body);

        let key = signers[0].keypair();
        let slot_vote = key.sign(&slot_signed);
        assert!(slot_vote.verify(&slot_signed, &key.pubkey()));
        assert!(!slot_vote.verify(&window_signed, &key.pubkey()));

        assert!(slot_qc.verify(&validators));
        assert!(window_qc.verify(&validators));
        let mut slot_votes_for_a_window = window_qc.clone();
        slot_votes_for_a_window.sigcol = slot_qc.sigcol.clone();
        assert!(!slot_votes_for_a_window.verify(&validators));
        let mut window_votes_for_a_slot = slot_qc;
        window_votes_for_a_slot.sigcol = window_qc.sigcol;
        assert!(!window_votes_for_a_slot.verify(&validators));
    }

    /// The set runs as the value of a window's MVBA: a follower prepares a
    /// valid proposal under the window domain and ignores an invalid one
    #[test]
    fn a_window_instance_prepares_only_a_valid_set() {
        let validators = h::validator_data();
        let leader = h::leader_of(h::view(1));
        let follower = h::nodes()
            .into_iter()
            .find(|node| *node != leader)
            .expect("four validators, one leader");
        let own = CandidateSet::new(quorum());

        let prepared = |proposed: CandidateSet| {
            let mut instance = MonadMvba::<CandidateSet>::new(
                MvbaContext {
                    id: WINDOW,
                    delta: h::DELTA,
                    self_index: dummy_index(follower),
                    key: Arc::new(follower.keypair()),
                    validator_data: validators.clone(),
                },
                context(),
            );
            instance.propose(own.clone());
            let proposal =
                PrePrepareMsg::new_signed(WINDOW, h::view(1), proposed, None, &leader.keypair());
            instance.handle_message(dummy_index(leader), MvbaMessage::PrePrepare(proposal));
            std::iter::from_fn(|| instance.poll()).find_map(|output| match output {
                MVBAOutput::Send(Outbound {
                    to: SlotRecipients::Broadcast,
                    message: MvbaMessage::Prepare(vote),
                    ..
                }) => Some(vote),
                _ => None,
            })
        };

        let everyone = CandidateSet::new((0..4).map(|i| estimate(i, 0)).collect());
        let vote = prepared(everyone.clone()).expect("a valid set is prepared");
        assert_eq!(vote.scope, MvbaScope::new(WINDOW, h::view(1)));
        assert_eq!(vote.vote.0, everyone.entries());
        let signed = vote.vote.signing_bytes(&vote.scope);
        assert!(signed.starts_with(WindowPrepareDomain::PREFIX));
        assert!(
            vote.signature
                .verify(&signed, validators.vote_key(dummy_index(follower)))
        );

        let two = CandidateSet::new(quorum()[..2].to_vec());
        assert!(prepared(two).is_none());
    }

    /// The leader's signature covers the window pre-prepare domain, rebuilt
    /// here from its prefix and not through the kind
    #[test]
    fn a_window_pre_prepare_signs_under_the_window_domain() {
        let leader = h::leader_of(h::view(1));
        let set = CandidateSet::new(quorum());
        let proposal =
            PrePrepareMsg::new_signed(WINDOW, h::view(1), set.clone(), None, &leader.keypair());

        let items: [&dyn Encodable; 4] = [&WINDOW, &h::view(1), &set.entries(), &RlpNone];
        let window_signed = signing_bytes_of::<WindowPrePrepareDomain>(&items);
        let slot_signed = signing_bytes_of::<<SlotKind as MvbaKind>::PrePrepareDomain>(&items);
        let pubkey = leader.keypair().pubkey();
        assert!(proposal.signature.verify(&window_signed, &pubkey));
        assert!(!proposal.signature.verify(&slot_signed, &pubkey));
    }

    /// A window instance whose first view times out signs its timeout under
    /// the window timeout domain
    #[test]
    fn a_window_timeout_signs_under_the_window_domain() {
        let validators = h::validator_data();
        let node = h::nodes()[0];
        let mut instance = MonadMvba::<CandidateSet>::new(
            MvbaContext {
                id: WINDOW,
                delta: h::DELTA,
                self_index: dummy_index(node),
                key: Arc::new(node.keypair()),
                validator_data: validators.clone(),
            },
            context(),
        );
        instance.propose(CandidateSet::new(quorum()));
        instance.handle_timer(TimerEvent::ViewTimeout(h::view(1)));
        let timeout = std::iter::from_fn(|| instance.poll())
            .find_map(|output| match output {
                MVBAOutput::Send(Outbound {
                    to: SlotRecipients::Broadcast,
                    message: MvbaMessage::Timeout(msg),
                    ..
                }) => Some(msg),
                _ => None,
            })
            .expect("a timed-out view sends a timeout");

        assert_eq!(timeout.vote.scope, MvbaScope::new(WINDOW, h::view(1)));
        let signed = timeout.vote.vote.signing_bytes(&timeout.vote.scope);
        assert!(signed.starts_with(WindowTimeoutDomain::PREFIX));
        assert!(
            timeout
                .vote
                .signature
                .verify(&signed, validators.vote_key(dummy_index(node)))
        );
    }
}
