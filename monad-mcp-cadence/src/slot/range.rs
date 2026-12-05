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

//! Range messages (spec §2.6): one signature over a run of slots `[a, b)`
//! stands for the per-slot `⊥` votes, or the empty fast commit votes, of
//! every slot in the run. They decide nothing by themselves: a slot instance
//! takes them in as per-slot votes (`entry_vote`, `commit_vote`), and the
//! multi-slot certificates certify each slot they cover with a strong quorum.

use alloy_rlp::{Decodable, Encodable, RlpDecodable, RlpEncodable};
use monad_mcp_common::spec::{KeyPair as _, Signature as _};

use super::{
    fast::{Entry, FastBlock, FastCommitQc, FastCommitVote},
    types::{
        KeyPair, Lanes, ProposalScope, PubKey, RangeDomain, Signature, SignatureCollection, Slot,
        SlotRange, StrongQc, ValidatorData, ValidatorIndex, VoteMsg,
    },
};
use crate::spec::vote::{SignatureCollection as _, covers_with_quorum};

/// `RangeVote(a, b)`: `⊥` on every lane of every slot of the range, signed
/// over `⟨range-vote, a, b⟩`. The sender is the voter.
#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable, RlpDecodable)]
pub struct RangeVoteMsg {
    range: SlotRange,
    signature: Signature,
}

/// `RangeCommit(a, b)`: the empty fast commit vote of every slot of the
/// range, signed over `⟨range-commit, a, b⟩`. The sender is the voter.
#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable, RlpDecodable)]
pub struct RangeCommitMsg {
    range: SlotRange,
    signature: Signature,
}

/// The all-`⊥` fast block of every slot of the range: range votes whose
/// signers are a strong quorum at each slot.
#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable, RlpDecodable)]
pub struct RangeFastBlock {
    range: SlotRange,
    sigcol: SignatureCollection,
}

/// The empty fast commit certificate of every slot of the range: range
/// commits whose signers are a strong quorum at each slot.
#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable, RlpDecodable)]
pub struct RangeCommitQc {
    range: SlotRange,
    sigcol: SignatureCollection,
}

/// The range messages, as they cross the wire (`CadenceMessage::Range`).
/// They are not slot-scoped: the runtime keeps them and hands them to the
/// instances of the slots they contain.
#[derive(derive_more::From, Clone, PartialEq, Eq, Hash, Debug)]
pub enum RangeMessage {
    Vote(RangeVoteMsg),
    Commit(RangeCommitMsg),
    FastBlock(RangeFastBlock),
    CommitQc(RangeCommitQc),
}

impl RangeMessage {
    pub fn range(&self) -> SlotRange {
        match self {
            Self::Vote(vote) => vote.range,
            Self::Commit(commit) => commit.range,
            Self::FastBlock(block) => block.range,
            Self::CommitQc(qc) => qc.range,
        }
    }
}

impl Encodable for RangeMessage {
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        alloy_rlp::encode_list::<_, dyn Encodable>(&self.fields(), out);
    }

    fn length(&self) -> usize {
        alloy_rlp::list_length::<_, dyn Encodable>(&self.fields())
    }
}

impl RangeMessage {
    fn fields(&self) -> [&dyn Encodable; 2] {
        match self {
            Self::Vote(message) => [&1u8, message],
            Self::Commit(message) => [&2u8, message],
            Self::FastBlock(message) => [&3u8, message],
            Self::CommitQc(message) => [&4u8, message],
        }
    }
}

impl Decodable for RangeMessage {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let result = match <u8 as Decodable>::decode(&mut payload)? {
            1 => Self::Vote(RangeVoteMsg::decode(&mut payload)?),
            2 => Self::Commit(RangeCommitMsg::decode(&mut payload)?),
            3 => Self::FastBlock(RangeFastBlock::decode(&mut payload)?),
            4 => Self::CommitQc(RangeCommitQc::decode(&mut payload)?),
            _ => return Err(alloy_rlp::Error::Custom("unknown RangeMessage tag")),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(result)
    }
}

fn sign(domain: RangeDomain, range: SlotRange, key: &KeyPair) -> Signature {
    key.sign(&domain.signing_bytes(range))
}

fn verify(domain: RangeDomain, range: SlotRange, signature: &Signature, key: &PubKey) -> bool {
    signature.verify(&domain.signing_bytes(range), key)
}

// the groups verify under the domain, and cover every slot of the range
// with a strong quorum
fn certifies(
    domain: RangeDomain,
    range: SlotRange,
    sigcol: &SignatureCollection,
    validator_data: &ValidatorData,
) -> bool {
    let Some(groups) = sigcol.verify_ranges(domain, validator_data) else {
        return false;
    };
    covers_with_quorum(&groups, range, validator_data)
}

// the range votes as one collection; the caller verified each and gives one
// per voter
fn aggregate<'a>(
    votes: impl IntoIterator<Item = (ValidatorIndex, SlotRange, &'a Signature)>,
    validator_data: &ValidatorData,
) -> SignatureCollection {
    let sigs = votes
        .into_iter()
        .map(|(voter, range, signature)| (voter, signature, Some(range)));
    SignatureCollection::aggregate_mixed(sigs, validator_data)
}

// every group of the collection holds the whole range: the certificate is
// then the per-slot one of each slot of the range
fn uniform(sigcol: &SignatureCollection, range: SlotRange) -> bool {
    let groups = sigcol.range_groups();
    groups.iter().all(|(group, _)| group.contains_range(&range))
}

// the collection as the per-slot certificate of `slot`: only if every range
// in it contains the slot, since a per-slot certificate admits no others
// (D8), and an aggregate cannot drop a signer
fn usable_at(sigcol: &SignatureCollection, slot: Slot) -> bool {
    let groups = sigcol.range_groups();
    groups.iter().all(|(range, _)| range.contains(slot))
}

impl RangeVoteMsg {
    pub fn new_signed(range: SlotRange, key: &KeyPair) -> Self {
        let signature = sign(RangeDomain::Vote, range, key);
        Self { range, signature }
    }

    pub fn range(&self) -> SlotRange {
        self.range
    }

    pub fn signature(&self) -> &Signature {
        &self.signature
    }

    pub fn verify(&self, key: &PubKey) -> bool {
        verify(RangeDomain::Vote, self.range, &self.signature, key)
    }

    /// The `⊥` vote at `scope` this stands for, signed by the range. None
    /// if the range does not contain the scope's slot.
    pub fn entry_vote(&self, scope: ProposalScope) -> Option<VoteMsg<Entry>> {
        let signature = self.signature.clone();
        VoteMsg::from_range(scope, Entry::Negative, self.range, signature)
    }
}

impl RangeCommitMsg {
    pub fn new_signed(range: SlotRange, key: &KeyPair) -> Self {
        let signature = sign(RangeDomain::Commit, range, key);
        Self { range, signature }
    }

    pub fn range(&self) -> SlotRange {
        self.range
    }

    pub fn signature(&self) -> &Signature {
        &self.signature
    }

    pub fn verify(&self, key: &PubKey) -> bool {
        verify(RangeDomain::Commit, self.range, &self.signature, key)
    }

    /// The empty fast commit vote of `slot`, over `num_lanes` lanes, this
    /// stands for, signed by the range. None if the range does not contain
    /// the slot.
    pub fn commit_vote(&self, slot: Slot, num_lanes: usize) -> Option<VoteMsg<FastCommitVote>> {
        let signature = self.signature.clone();
        VoteMsg::from_range(slot, empty_commit(num_lanes), self.range, signature)
    }
}

fn empty_commit(num_lanes: usize) -> FastCommitVote {
    FastCommitVote {
        entries: Lanes::new(num_lanes, |_| Entry::Negative),
    }
}

impl RangeFastBlock {
    pub fn new(range: SlotRange, sigcol: SignatureCollection) -> Self {
        Self { range, sigcol }
    }

    /// The certificate over `range` from range votes, one per voter, each
    /// verified by the caller. Whether it covers the range is checked by
    /// [`Self::verify`].
    pub fn aggregate<'a>(
        range: SlotRange,
        votes: impl IntoIterator<Item = (ValidatorIndex, &'a RangeVoteMsg)>,
        validator_data: &ValidatorData,
    ) -> Self {
        let votes = votes
            .into_iter()
            .map(|(voter, vote)| (voter, vote.range, &vote.signature));
        Self::new(range, aggregate(votes, validator_data))
    }

    pub fn range(&self) -> SlotRange {
        self.range
    }

    pub fn sigcol(&self) -> &SignatureCollection {
        &self.sigcol
    }

    /// The signatures verify and every slot of the range is covered by a
    /// strong quorum.
    pub fn verify(&self, validator_data: &ValidatorData) -> bool {
        certifies(RangeDomain::Vote, self.range, &self.sigcol, validator_data)
    }

    /// Every range in the collection holds the certificate's range, so
    /// [`Self::fast_block_at`] succeeds at each of its slots. Honest
    /// validators form only uniform certificates.
    pub fn is_uniform(&self) -> bool {
        uniform(&self.sigcol, self.range)
    }

    /// The all-`⊥` fast block of `slot`, over `num_lanes` lanes, with this
    /// collection in every lane. None unless every range in the collection
    /// contains the slot.
    pub fn fast_block_at(&self, slot: Slot, num_lanes: usize) -> Option<FastBlock> {
        if !self.range.contains(slot) || !usable_at(&self.sigcol, slot) {
            return None;
        }
        let qcs = Lanes::new(num_lanes, |lane| StrongQc {
            scope: ProposalScope::new(slot, lane),
            verdict: Entry::Negative,
            sigcol: self.sigcol.clone(),
        });
        Some(FastBlock::from_qcs(qcs))
    }
}

impl RangeCommitQc {
    pub fn new(range: SlotRange, sigcol: SignatureCollection) -> Self {
        Self { range, sigcol }
    }

    /// The certificate over `range` from range commits, one per voter, each
    /// verified by the caller. Whether it covers the range is checked by
    /// [`Self::verify`].
    pub fn aggregate<'a>(
        range: SlotRange,
        commits: impl IntoIterator<Item = (ValidatorIndex, &'a RangeCommitMsg)>,
        validator_data: &ValidatorData,
    ) -> Self {
        let commits = commits
            .into_iter()
            .map(|(voter, commit)| (voter, commit.range, &commit.signature));
        Self::new(range, aggregate(commits, validator_data))
    }

    pub fn range(&self) -> SlotRange {
        self.range
    }

    pub fn sigcol(&self) -> &SignatureCollection {
        &self.sigcol
    }

    /// The signatures verify and every slot of the range is covered by a
    /// strong quorum.
    pub fn verify(&self, validator_data: &ValidatorData) -> bool {
        certifies(
            RangeDomain::Commit,
            self.range,
            &self.sigcol,
            validator_data,
        )
    }

    /// Every range in the collection holds the certificate's range, so
    /// [`Self::commit_qc_at`] succeeds at each of its slots. Honest
    /// validators form only uniform certificates.
    pub fn is_uniform(&self) -> bool {
        uniform(&self.sigcol, self.range)
    }

    /// The empty fast commit certificate of `slot`, over `num_lanes` lanes.
    /// None unless every range in the collection contains the slot.
    pub fn commit_qc_at(&self, slot: Slot, num_lanes: usize) -> Option<FastCommitQc> {
        if !self.range.contains(slot) || !usable_at(&self.sigcol, slot) {
            return None;
        }
        Some(StrongQc {
            scope: slot,
            verdict: empty_commit(num_lanes),
            sigcol: self.sigcol.clone(),
        })
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl RangeVoteMsg {
    /// Bypasses the honest code paths: any range with any signature. For
    /// simulation and testing only.
    pub fn new_for_test(range: SlotRange, signature: Signature) -> Self {
        Self { range, signature }
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl RangeCommitMsg {
    /// Bypasses the honest code paths: any range with any signature. For
    /// simulation and testing only.
    pub fn new_for_test(range: SlotRange, signature: Signature) -> Self {
        Self { range, signature }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use monad_mcp_common::spec::KeyPair as _;

    use super::{
        super::{
            super::test_utils::{assert_roundtrip, dummy_index},
            fast::FastCommitQc,
            types::{Lane, NodeId, VotePool},
        },
        *,
    };

    // validators 0 to 3 of stake 1: a strong quorum is 3
    fn validator_data() -> Arc<ValidatorData> {
        Arc::new(ValidatorData::dummy(4))
    }

    fn node(id: u64) -> NodeId {
        NodeId::dummy(id)
    }

    fn range(start: u64, end: u64) -> SlotRange {
        SlotRange::new(Slot(start), Slot(end)).unwrap()
    }

    const SLOT: Slot = Slot(5);

    fn scope() -> ProposalScope {
        ProposalScope::new(SLOT, Lane::new_unchecked(0))
    }

    #[test]
    fn a_fast_qc_forms_from_per_slot_and_range_votes() {
        let validator_data = validator_data();
        let mut pool = VotePool::new(scope(), validator_data.clone());
        // 0 votes per slot, 1 and 2 by different ranges holding the slot
        pool.add_vote(
            dummy_index(node(0)),
            VoteMsg::new_signed(scope(), Entry::Negative, &node(0).keypair()),
        );
        for (id, range) in [(1, range(3, 6)), (2, range(5, 9))] {
            let vote = RangeVoteMsg::new_signed(range, &node(id).keypair());
            pool.add_vote(dummy_index(node(id)), vote.entry_vote(scope()).unwrap());
        }

        let qc = pool.tally().strong_qc().expect("three of four");
        assert_eq!(qc.verdict, Entry::Negative);
        assert_eq!(qc.sigcol.range_groups().len(), 2);
        assert!(qc.verify(&validator_data));
        assert_roundtrip(&qc);

        // the same collection at a slot one of its ranges does not hold
        let mut elsewhere = qc.clone();
        elsewhere.scope = ProposalScope::new(Slot(6), Lane::new_unchecked(0));
        assert!(!elsewhere.verify(&validator_data));
    }

    #[test]
    fn a_range_cannot_sign_a_positive_entry() {
        let validator_data = validator_data();
        let pid = |byte| {
            use crate::spec::proposal::ProposalHeader as _;
            crate::env::stub::ProposalHeader {
                root: crate::env::stub::MerkleRoot(crate::env::stub::MerkleHash([byte; 20])),
                scheme: crate::env::stub::EncodingScheme::dummy(SLOT),
            }
            .pid()
        };
        let positive = Entry::Positive(pid(1));
        let vote = RangeVoteMsg::new_signed(range(3, 6), &node(1).keypair());
        let signature = vote.signature().clone();
        assert!(
            VoteMsg::from_range(scope(), positive.clone(), range(3, 6), signature.clone())
                .is_none()
        );
        // nor a ⊥ at a slot outside the range
        let outside = ProposalScope::new(Slot(6), Lane::new_unchecked(0));
        assert!(vote.entry_vote(outside).is_none());

        // forced into a vote, it is not counted, and not decoded
        let forced = VoteMsg {
            range: Some(range(3, 6)),
            ..VoteMsg::new(scope(), positive.clone(), signature)
        };
        let mut pool = VotePool::new(scope(), validator_data);
        pool.add_vote(dummy_index(node(1)), forced.clone());
        assert!(pool.voters().is_empty());
        assert!(alloy_rlp::decode_exact::<VoteMsg<Entry>>(alloy_rlp::encode(&forced)).is_err());

        // a ⊥ signed by a range travels with its range
        assert_roundtrip(&vote.entry_vote(scope()).unwrap());
    }

    #[test]
    fn a_negative_said_twice_is_one_vote() {
        let validator_data = validator_data();
        let mut pool = VotePool::new(scope(), validator_data.clone());
        let voter = dummy_index(node(1));
        pool.add_vote(
            voter,
            VoteMsg::new_signed(scope(), Entry::Negative, &node(1).keypair()),
        );
        let vote = RangeVoteMsg::new_signed(range(3, 6), &node(1).keypair());
        pool.add_vote(voter, vote.entry_vote(scope()).unwrap());
        let tally = pool.tally();
        assert!(tally.stake() == crate::stub::types::Stake::from(1));
        assert!(
            tally
                .groups()
                .all(|(_, sigcol)| sigcol.range_groups().is_empty())
        );
    }

    #[test]
    fn an_empty_commit_qc_forms_from_range_commits() {
        let validator_data = validator_data();
        let lanes = 2;
        let mut pool = VotePool::<FastCommitVote>::new(SLOT, validator_data.clone());
        for id in 0..3 {
            let commit = RangeCommitMsg::new_signed(range(id, 6 + id), &node(id).keypair());
            assert!(commit.verify(&node(id).keypair().pubkey()));
            pool.add_vote(
                dummy_index(node(id)),
                commit.commit_vote(SLOT, lanes).unwrap(),
            );
        }
        let qc: FastCommitQc = pool.tally().strong_qc().expect("three of four");
        assert!(qc.verify(&validator_data));
        // a range vote is no range commit
        let vote = RangeVoteMsg::new_signed(range(0, 6), &node(3).keypair());
        let wrong = RangeCommitMsg::new_for_test(vote.range(), vote.signature().clone());
        assert!(!wrong.verify(&node(3).keypair().pubkey()));
    }

    #[test]
    fn a_range_fast_block_certifies_the_slots_it_covers() {
        let validator_data = validator_data();
        let votes: Vec<_> = [
            (0, range(0, 10)),
            (1, range(0, 4)),
            (2, range(2, 10)),
            (3, range(4, 7)),
        ]
        .into_iter()
        .map(|(id, range)| {
            (
                dummy_index(node(id)),
                RangeVoteMsg::new_signed(range, &node(id).keypair()),
            )
        })
        .collect();
        let votes = || votes.iter().map(|(index, vote)| (*index, vote));

        // per slot: 0..2 has 0, 1; 2..4 has 0, 1, 2; 4..7 has 0, 2, 3;
        // 7..10 has 0, 2
        let block = |target| RangeFastBlock::aggregate(target, votes(), &validator_data);
        assert!(block(range(2, 7)).verify(&validator_data));
        assert!(!block(range(1, 7)).verify(&validator_data));
        assert!(!block(range(2, 8)).verify(&validator_data));
        assert_roundtrip(&block(range(2, 7)));

        // under the wrong domain
        let commit = RangeCommitQc::new(range(2, 7), block(range(2, 7)).sigcol().clone());
        assert!(!commit.verify(&validator_data));

        // as the fast block of one slot, only where every range holds it
        let holding: Vec<_> = votes()
            .filter(|(_, vote)| vote.range().contains(Slot(5)))
            .collect();
        let at_five = RangeFastBlock::aggregate(range(4, 7), holding, &validator_data);
        assert!(at_five.verify(&validator_data));
        let fast_block = at_five.fast_block_at(Slot(5), 2).unwrap();
        assert!(fast_block.is_empty());
        assert!(fast_block.qcs().iter().all(|qc| qc.verify(&validator_data)));
        assert!(at_five.fast_block_at(Slot(3), 2).is_none());
        assert!(block(range(2, 7)).fast_block_at(Slot(5), 2).is_none());
    }

    #[test]
    fn range_messages_round_trip() {
        let key = node(1).keypair();
        assert_roundtrip(&RangeVoteMsg::new_signed(range(1, 2), &key));
        assert_roundtrip(&RangeCommitMsg::new_signed(range(1, 2), &key));
        let commits: Vec<_> = (0..3)
            .map(|id| {
                (
                    dummy_index(node(id)),
                    RangeCommitMsg::new_signed(range(0, 4), &node(id).keypair()),
                )
            })
            .collect();
        let validator_data = validator_data();
        let qc = RangeCommitQc::aggregate(
            range(0, 4),
            commits.iter().map(|(i, c)| (*i, c)),
            &validator_data,
        );
        assert!(qc.verify(&validator_data));
        assert!(qc.commit_qc_at(Slot(3), 1).unwrap().verify(&validator_data));
        assert_roundtrip(&qc);
    }
}
