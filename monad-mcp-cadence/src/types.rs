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

use std::{hash::Hash, sync::Arc};

use alloy_rlp::{Decodable, Encodable, RlpEncodable};
use arrayvec::ArrayVec;
use bytes::Bytes;
use monad_mcp_common::spec::{KeyPair as _, Stake as _, ValidatorData as _};
pub(crate) use monad_mcp_common::{
    FinalizationPath, Lane, Lanes, ProposalScope, RepeatUntil, Slot, SlotLifecycle, SlotScoped,
    Timestamp, TimestampDelta,
};
pub use monad_mcp_common::{ValidatorIndex, ValidatorMap, ValidatorSet};

// the environment this module subtree is instantiated.
pub(crate) use super::env::{
    KeyPair, NodeCredential, NodeId, PubKey, Signature, Stake, ValidatorData,
};
pub use super::env::{
    MerkleRoot, ProposalHeader, ProposalId, SignatureCollection, SignedProposalHeader,
    VoteAggregation,
    epoch::{EpochHandle, SlotOutOfBound, election::ProposerSet},
};
pub use crate::spec::vote::{RangeDomain, SlotRange};
use crate::spec::vote::{SignatureCollection as _, SigningDomain, signing_bytes};

// Whether a proposal header is well formed for the validators of its slot,
// and signed by the proposer of its lane. The DA layer supplies the check.
pub type HeaderAuth = dyn Fn(&SignedProposalHeader, &ValidatorData, &NodeId) -> bool + Send + Sync;

pub trait IsVote: Clone + Hash + Eq + Encodable {
    type Scope: Clone + Hash + Eq + std::fmt::Debug + Encodable + Decodable;
    type SigningDomain: SigningDomain;

    fn signing_bytes(&self, scope: &Self::Scope) -> Bytes {
        signing_bytes::<Self::SigningDomain>(scope, self)
    }

    // The range domain whose signature may stand for this vote, at a
    // range containing the slot of its scope. Most votes are per slot only.
    fn range_domain(&self) -> Option<RangeDomain> {
        None
    }

    // The slot a range signature for a vote of this scope must contain.
    // Consulted only for votes with a range domain.
    fn scope_slot(_scope: &Self::Scope) -> Option<Slot> {
        None
    }

    // the domain and slot a range signature for this vote is checked at
    fn range_target(&self, scope: &Self::Scope) -> Option<(RangeDomain, Slot)> {
        Some((self.range_domain()?, Self::scope_slot(scope)?))
    }

    // whether `range` may sign this vote at this scope
    fn admits_range(&self, scope: &Self::Scope, range: SlotRange) -> bool {
        self.range_target(scope)
            .is_some_and(|(_, slot)| range.contains(slot))
    }
}

// Verifies a collection of signatures on `vote` at `scope`, some of which may
// be range signatures standing for it. Returns the signers.
pub(crate) fn verify_votes<V: IsVote>(
    scope: &V::Scope,
    vote: &V,
    sigcol: &SignatureCollection,
    validator_data: &ValidatorData,
) -> Option<ValidatorSet> {
    let data = vote.signing_bytes(scope);
    match vote.range_target(scope) {
        Some((domain, slot)) => sigcol.verify_mixed(&data, Some(domain), slot, validator_data),
        None => sigcol.verify(&data, validator_data),
    }
}

#[derive(Clone)]
pub struct VotePool<V>
where
    V: IsVote,
{
    scope: <V as IsVote>::Scope,
    // the voters are validators of this table, and a tally reads its stakes
    validator_data: Arc<ValidatorData>,
    // each distinct vote with its voters, in the order the vote was first
    // cast; a tally orders them canonically. Usually one to three, never more
    // than the voters (an empty bucket is dropped), so a linear search.
    buckets: Vec<(V, ValidatorSet)>,
    // each voter's signature, and the range it signed if it is a range
    // signature standing for the vote; every one verified on admission
    votes: ValidatorMap<(Signature, Option<SlotRange>)>,
}

impl<V> VotePool<V>
where
    V: IsVote,
{
    pub fn new(scope: <V as IsVote>::Scope, validator_data: Arc<ValidatorData>) -> Self {
        let votes = ValidatorMap::new(validator_data.len());
        Self {
            scope,
            validator_data,
            buckets: Vec::new(),
            votes,
        }
    }

    // the caller should ensure that the voter is of the pool's validator data
    pub fn add_vote(&mut self, voter: ValidatorIndex, msg: VoteMsg<V>) {
        assert!(msg.scope == self.scope);

        // first write wins: a sender's later vote never displaces its first.
        if self.votes.contains_key(voter) {
            return;
        }
        self.add_or_replace_vote(voter, msg)
    }

    /// As [`VotePool::add_vote`], for a vote whose signature the caller
    /// verified already: a range signature, checked once for the range
    /// message it came in, stands for votes in many pools.
    pub fn add_verified_vote(&mut self, voter: ValidatorIndex, msg: VoteMsg<V>) {
        assert!(msg.scope == self.scope);
        if self.votes.contains_key(voter) {
            return;
        }
        self.admit(voter, msg, true)
    }

    /// Like [`VotePool::add_vote`], except a sender's later vote always
    /// replaces its earlier one. The sender still occupies exactly one bucket
    /// afterwards, so the partition the aggregation counts stake over is
    /// preserved; what replacement concedes is that the pool's answer can
    /// change between polls, which is only sound where every certificate over
    /// the scope certifies the same fact.
    pub fn add_or_replace_vote(&mut self, voter: ValidatorIndex, msg: VoteMsg<V>) {
        assert!(msg.scope == self.scope);
        self.admit(voter, msg, false)
    }

    // A vote with a bad signature is not recorded, so it takes no voter's
    // place: the voter's valid vote still counts when it comes. The check
    // is made once, here; a tally aggregates what is held as it is.
    fn admit(&mut self, voter: ValidatorIndex, msg: VoteMsg<V>, verified: bool) {
        use monad_mcp_common::spec::Signature as _;

        if !msg.signature.is_well_formed() {
            return;
        }
        // a range signature counts only for a vote it may stand for, at a
        // slot it contains
        if msg
            .range
            .is_some_and(|range| !msg.vote.admits_range(&self.scope, range))
        {
            return;
        }
        if !verified {
            let data = match (msg.range, msg.vote.range_domain()) {
                (Some(range), Some(domain)) => domain.signing_bytes(range),
                _ => msg.vote.signing_bytes(&self.scope),
            };
            if !msg
                .signature
                .verify(&data, self.validator_data.vote_key(voter))
            {
                return;
            }
        }

        if self.votes.contains_key(voter) {
            let held = self
                .buckets
                .iter()
                .position(|(_, voters)| voters.contains(voter))
                .expect("a recorded sender is in exactly one bucket");

            // move the sender, dropping a bucket left empty: an empty bucket is
            // indistinguishable from a missing one everywhere else.
            let voters = &mut self.buckets[held].1;
            voters.remove(voter);
            if voters.is_empty() {
                self.buckets.remove(held);
            }
        }

        match self.buckets.iter_mut().find(|(vote, _)| *vote == msg.vote) {
            Some((_, voters)) => {
                voters.insert(voter);
            }
            None => self
                .buckets
                .push((msg.vote, ValidatorSet::from_iter([voter]))),
        }
        self.votes.insert(voter, (msg.signature, msg.range));
    }

    pub fn scope(&self) -> &<V as IsVote>::Scope {
        &self.scope
    }

    pub fn validator_data(&self) -> &ValidatorData {
        &self.validator_data
    }

    // everyone who voted, whatever for
    pub fn voters(&self) -> ValidatorSet {
        let mut voters = ValidatorSet::new();
        for (_, bucket) in &self.buckets {
            voters.union_with(bucket);
        }
        voters
    }

    // the distinct votes cast, each with its voters, in first-vote order. For
    // logging only: anything that decides behavior goes through a tally, which
    // orders the buckets canonically
    pub(crate) fn buckets(&self) -> impl Iterator<Item = (&V, &ValidatorSet)> {
        self.buckets.iter().map(|(vote, voters)| (vote, voters))
    }

    pub fn tally(&self) -> Tally<'_, V> {
        let validator_data: &ValidatorData = &self.validator_data;

        let mut buckets = vec![];
        for (vote, voters) in &self.buckets {
            let data = vote.signing_bytes(&self.scope);
            let votes = voters.iter().map(|voter| {
                let (signature, range) = &self.votes[voter];
                (voter, signature, *range)
            });

            // every signature was verified on admission, and no bucket is
            // empty. Per-slot and range signatures of one vote aggregate
            // into one collection.
            let sigcol = SignatureCollection::aggregate_mixed(votes, validator_data);

            let signers = sigcol
                .signers(validator_data)
                .expect("aggregation returns a collection consistent with the validator set");
            let stake = validator_data.sum_stake(&signers);
            buckets.push((data, vote, sigcol, stake));
        }

        // canonical order, by the bytes each vote signs: every node lists the
        // same votes the same way whatever order they arrived in, so the qc it
        // picks and the certificates it builds do not depend on arrival
        buckets.sort_unstable_by(|(a, ..), (b, ..)| a.cmp(b));
        let buckets = buckets
            .into_iter()
            .map(|(_, vote, sigcol, stake)| (vote, sigcol, stake))
            .collect();

        Tally {
            scope: &self.scope,
            validator_data,
            buckets,
        }
    }

    // short-circuit when the pool's total stake is below the threshold
    pub fn tally_at_least(&self, stake: Stake) -> Option<Tally<'_, V>> {
        let received = self.validator_data.sum_stake(&self.voters());
        if received < stake {
            return None;
        }

        Some(self.tally())
    }
}

pub trait Gate<V> {
    fn admits(&self, vote: &V) -> bool;
}

// invariant: every signature verified, no bucket empty
pub struct Tally<'a, V: IsVote> {
    scope: &'a <V as IsVote>::Scope,
    validator_data: &'a ValidatorData,
    buckets: Vec<(&'a V, SignatureCollection, Stake)>,
}

impl<'a, V> Tally<'a, V>
where
    V: IsVote,
{
    pub fn narrow<G>(mut self, gate: G) -> Tally<'a, V>
    where
        G: Gate<V>,
    {
        self.buckets.retain(|(vote, _, _)| gate.admits(vote));
        self
    }

    // buckets partition the pool, so their stakes add up without
    // deduplicating signers
    pub fn stake(&self) -> Stake {
        let mut stake = Stake::ZERO;
        for (_, _, bucket_stake) in &self.buckets {
            stake = stake + *bucket_stake;
        }
        stake
    }

    pub fn strong_qc(&self) -> Option<StrongQc<V>> {
        let target_stake = self.validator_data.total_stake().supermajority_threshold();
        for (vote, sigcol, stake) in &self.buckets {
            if *stake <= target_stake {
                continue;
            }
            return Some(StrongQc {
                scope: self.scope.clone(),
                verdict: (*vote).clone(),
                sigcol: sigcol.clone(),
            });
        }
        None
    }

    // there are at most two weak qcs.
    pub fn weak_qcs(&self) -> ArrayVec<WeakQc<V>, 2> {
        let target_stake = self.validator_data.total_stake().honest_threshold();
        let mut qcs = ArrayVec::new();
        for (vote, sigcol, stake) in &self.buckets {
            if *stake <= target_stake {
                continue;
            }
            qcs.push(WeakQc {
                scope: self.scope.clone(),
                verdict: (*vote).clone(),
                sigcol: sigcol.clone(),
            });
        }
        qcs
    }

    /// One signature collection per bucket, for votes that agree on the act
    /// while legitimately differing in verdict -- timeouts abandon the same
    /// view but each names the lock its sender holds -- where a per-bucket
    /// quorum would never form. The caller checks the quorum over the scope
    /// with [`Tally::stake`].
    pub fn groups(&self) -> impl Iterator<Item = (&'a V, &SignatureCollection)> {
        self.buckets.iter().map(|(vote, sigcol, _)| (*vote, sigcol))
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct VoteMsg<V>
where
    V: IsVote,
{
    pub scope: <V as IsVote>::Scope,
    pub vote: V,
    pub signature: Signature,
    // Some when the signature is a range signature standing for the vote:
    // it signs the range under the vote's range domain, not the vote
    pub range: Option<SlotRange>,
}

impl<V> VoteMsg<V>
where
    V: IsVote,
{
    pub fn new(scope: <V as IsVote>::Scope, vote: V, signature: Signature) -> Self {
        Self {
            scope,
            vote,
            signature,
            range: None,
        }
    }

    // The vote at `scope` that a range signature over `range` stands for.
    // None if the vote takes no range signature or the range does not
    // contain the scope's slot. The signature is checked where votes are
    // aggregated, as a per-slot one is.
    pub fn from_range(
        scope: <V as IsVote>::Scope,
        vote: V,
        range: SlotRange,
        signature: Signature,
    ) -> Option<Self> {
        vote.admits_range(&scope, range).then_some(Self {
            scope,
            vote,
            signature,
            range: Some(range),
        })
    }

    // the bytes the signature covers; None for a range it cannot cover
    pub fn signed_bytes(&self) -> Option<Bytes> {
        match self.range {
            None => Some(self.vote.signing_bytes(&self.scope)),
            Some(range) => {
                let (domain, slot) = self.vote.range_target(&self.scope)?;
                range.contains(slot).then(|| domain.signing_bytes(range))
            }
        }
    }

    pub fn new_signed(scope: <V as IsVote>::Scope, vote: V, key: &KeyPair) -> Self {
        let serialized_vote = vote.signing_bytes(&scope);
        let sig = key.sign(&serialized_vote);
        Self::new(scope, vote, sig)
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct StrongQc<V>
where
    V: IsVote,
{
    pub scope: <V as IsVote>::Scope,
    pub verdict: V,
    // 2f+1 votes
    pub sigcol: SignatureCollection,
}

impl<V> StrongQc<V>
where
    V: IsVote,
{
    pub fn verify(&self, validator_data: &ValidatorData) -> bool {
        let signers = verify_votes(&self.scope, &self.verdict, &self.sigcol, validator_data);
        let Some(signers) = signers else {
            return false;
        };

        let stake = validator_data.sum_stake(&signers);
        stake > validator_data.total_stake().supermajority_threshold()
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct WeakQc<V>
where
    V: IsVote,
{
    pub scope: <V as IsVote>::Scope,
    pub verdict: V,
    // f+1 votes
    pub sigcol: SignatureCollection,
}

impl<V> WeakQc<V>
where
    V: IsVote,
{
    pub fn verify(&self, validator_data: &ValidatorData) -> bool {
        let signers = verify_votes(&self.scope, &self.verdict, &self.sigcol, validator_data);
        let Some(signers) = signers else {
            return false;
        };

        let stake = validator_data.sum_stake(&signers);
        stake > validator_data.total_stake().honest_threshold()
    }
}

// The scope is `V::Scope`, which Alloy's derives cannot bound, so the vote
// containers encode their three fields as a list by hand. A vote signed by a
// range carries the range as a fourth.
impl<V> VoteMsg<V>
where
    V: IsVote,
{
    fn fields(&self) -> ArrayVec<&dyn Encodable, 4> {
        let mut fields: ArrayVec<&dyn Encodable, 4> = ArrayVec::new();
        fields.push(&self.scope);
        fields.push(&self.vote);
        fields.push(&self.signature);
        if let Some(range) = &self.range {
            fields.push(range);
        }
        fields
    }
}

impl<V> Encodable for VoteMsg<V>
where
    V: IsVote,
{
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        alloy_rlp::encode_list::<_, dyn Encodable>(&self.fields(), out);
    }

    fn length(&self) -> usize {
        alloy_rlp::list_length::<_, dyn Encodable>(&self.fields())
    }
}

impl<V> Decodable for VoteMsg<V>
where
    V: IsVote + Decodable,
{
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let scope = <V::Scope as Decodable>::decode(&mut payload)?;
        let vote = <V as Decodable>::decode(&mut payload)?;
        let signature = <Signature as Decodable>::decode(&mut payload)?;
        if payload.is_empty() {
            return Ok(Self::new(scope, vote, signature));
        }
        let range = SlotRange::decode(&mut payload)?;
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Self::from_range(scope, vote, range, signature).ok_or(alloy_rlp::Error::Custom(
            "a range that cannot sign the vote",
        ))
    }
}

impl<V> Encodable for StrongQc<V>
where
    V: IsVote,
{
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        let fields: [&dyn Encodable; 3] = [&self.scope, &self.verdict, &self.sigcol];
        alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
    }

    fn length(&self) -> usize {
        let fields: [&dyn Encodable; 3] = [&self.scope, &self.verdict, &self.sigcol];
        alloy_rlp::list_length::<_, dyn Encodable>(&fields)
    }
}

impl<V> Decodable for StrongQc<V>
where
    V: IsVote + Decodable,
{
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let scope = <V::Scope as Decodable>::decode(&mut payload)?;
        let verdict = <V as Decodable>::decode(&mut payload)?;
        let sigcol = <SignatureCollection as Decodable>::decode(&mut payload)?;
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(Self {
            scope,
            verdict,
            sigcol,
        })
    }
}

impl<V> Encodable for WeakQc<V>
where
    V: IsVote,
{
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        let fields: [&dyn Encodable; 3] = [&self.scope, &self.verdict, &self.sigcol];
        alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
    }

    fn length(&self) -> usize {
        let fields: [&dyn Encodable; 3] = [&self.scope, &self.verdict, &self.sigcol];
        alloy_rlp::list_length::<_, dyn Encodable>(&fields)
    }
}

impl<V> Decodable for WeakQc<V>
where
    V: IsVote + Decodable,
{
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let scope = <V::Scope as Decodable>::decode(&mut payload)?;
        let verdict = <V as Decodable>::decode(&mut payload)?;
        let sigcol = <SignatureCollection as Decodable>::decode(&mut payload)?;
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(Self {
            scope,
            verdict,
            sigcol,
        })
    }
}

// invariant: .0.pid() != .1.pid() and both properly signed.
#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable)]
pub struct EquivCert(pub SignedProposalHeader, pub SignedProposalHeader);

impl Decodable for EquivCert {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        use crate::spec::proposal::ProposalHeader as _;

        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let a = SignedProposalHeader::decode(&mut payload)?;
        let b = SignedProposalHeader::decode(&mut payload)?;
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        if a.pid() == b.pid() {
            return Err(alloy_rlp::Error::Custom("equivocation over one proposal"));
        }
        if a.scope() != b.scope() {
            return Err(alloy_rlp::Error::Custom("equivocation across scopes"));
        }
        Ok(Self(a, b))
    }
}

#[cfg(test)]
mod tests {
    use alloy_rlp::{RlpDecodableWrapper, RlpEncodableWrapper};

    use super::{super::test_utils::dummy_index, *};
    use crate::spec::vote::assert_signing_prefix;

    /// A vote whose verdict is a bare number, standing in for the claims
    /// timeouts differ on.
    #[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodableWrapper, RlpDecodableWrapper)]
    struct Claim(u64);

    struct ClaimDomain;
    const _: () = assert_signing_prefix::<ClaimDomain>();

    impl SigningDomain for ClaimDomain {
        const PREFIX: &'static [u8] = b"\x1Bmonad/cadence/test-claim/1\n";
    }

    impl IsVote for Claim {
        type Scope = u64;
        type SigningDomain = ClaimDomain;
    }

    /// Seven validators of stake one each, as in the aggregation tests.
    fn claim_setup() -> (Vec<NodeId>, Arc<ValidatorData>) {
        let nodes: Vec<NodeId> = (0..NUM_VALIDATORS as u64).map(NodeId::dummy).collect();
        (nodes, Arc::new(ValidatorData::dummy(NUM_VALIDATORS as u64)))
    }

    const SCOPE: u64 = 7;
    const NUM_VALIDATORS: usize = 7;

    fn claim_pool(
        votes: &[(NodeId, Claim)],
        validator_data: &Arc<ValidatorData>,
    ) -> VotePool<Claim> {
        let mut pool = VotePool::new(SCOPE, validator_data.clone());
        for (node, claim) in votes {
            pool.add_vote(
                dummy_index(node),
                VoteMsg::new_signed(SCOPE, claim.clone(), &node.keypair()),
            );
        }

        pool
    }

    /// Neither claim holds a supermajority alone; together they do, and each
    /// comes back as its own collection.
    #[test]
    fn a_quorum_spanning_buckets_forms_one_group_per_bucket() {
        let (nodes, validator_data) = claim_setup();
        let votes: Vec<_> = nodes[..6]
            .iter()
            .enumerate()
            .map(|(i, node)| (*node, Claim(i as u64 % 2)))
            .collect();
        let pool = claim_pool(&votes, &validator_data);

        // no bucket reaches a supermajority on its own: three each of seven.
        assert!(pool.tally().strong_qc().is_none());

        let tally = pool.tally();
        assert!(
            tally.stake() > Stake::from(4),
            "six of seven exceeds the target across both buckets"
        );
        let mut groups: Vec<_> = tally.groups().collect();
        groups.sort_by_key(|(claim, _)| claim.0);

        let claims: Vec<_> = groups.iter().map(|(claim, _)| (*claim).clone()).collect();
        assert_eq!(claims, vec![Claim(0), Claim(1)]);

        for (claim, sigcol) in &groups {
            let signers = sigcol
                .verify(&claim.signing_bytes(&SCOPE), &validator_data)
                .expect("each group verifies over the digest its bucket signed");
            assert_eq!(signers.len(), 3);
        }
    }

    /// A tally lists its buckets in the same order whatever order the votes
    /// arrived in, so every node picks the same qc and builds the same
    /// certificate from the same votes.
    #[test]
    fn a_tally_does_not_depend_on_arrival_order() {
        let (nodes, validator_data) = claim_setup();
        let votes: Vec<_> = nodes[..6]
            .iter()
            .enumerate()
            .map(|(i, node)| (*node, Claim(i as u64 % 3)))
            .collect();
        let mut reversed = votes.clone();
        reversed.reverse();

        let groups = |votes: &[(NodeId, Claim)]| {
            let pool = claim_pool(votes, &validator_data);
            let tally = pool.tally();
            tally
                .groups()
                .map(|(claim, sigcol)| (claim.clone(), sigcol.clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(groups(&votes), groups(&reversed));
    }

    /// The target is over the whole pool, so a pool short of it forms nothing
    /// even though every bucket is well signed.
    #[test]
    fn a_pool_below_the_target_forms_no_groups() {
        let (nodes, validator_data) = claim_setup();
        let votes: Vec<_> = nodes[..4]
            .iter()
            .enumerate()
            .map(|(i, node)| (*node, Claim(i as u64 % 2)))
            .collect();

        assert!(claim_pool(&votes, &validator_data).tally().stake() <= Stake::from(4));
    }

    /// The quorum requires strictly more than the target: stake equal to the
    /// target forms nothing, one less tips it.
    #[test]
    fn the_target_boundary_is_strict() {
        let (nodes, validator_data) = claim_setup();
        let votes: Vec<_> = nodes[..5].iter().map(|node| (*node, Claim(0))).collect();
        let pool = claim_pool(&votes, &validator_data);

        let stake = pool.tally().stake();
        assert!(stake <= Stake::from(5));
        assert!(stake > Stake::from(4));
    }

    /// Well-formed signatures that do not verify are dropped, and the stake
    /// they carried with them: five valid signers clear a target of four, four
    /// of them do not.
    #[test]
    fn invalid_signatures_are_dropped_before_the_quorum_is_counted() {
        let (nodes, validator_data) = claim_setup();
        let mut pool = VotePool::new(SCOPE, validator_data.clone());
        for (i, node) in nodes.iter().enumerate() {
            let mut msg = VoteMsg::new_signed(SCOPE, Claim(i as u64 % 2), &node.keypair());
            // two of seven sign garbage, one in each bucket.
            if i < 2 {
                msg.signature.make_invalid();
            }
            pool.add_vote(dummy_index(node), msg);
        }

        let tally = pool.tally();
        assert!(
            tally.stake() > Stake::from(4),
            "the five valid signers exceed the target"
        );
        let groups: Vec<_> = tally.groups().collect();
        let signers: usize = groups
            .iter()
            .map(|(claim, sigcol)| {
                sigcol
                    .verify(&claim.signing_bytes(&SCOPE), &validator_data)
                    .expect("only verified signatures are aggregated")
                    .len()
            })
            .sum();
        assert_eq!(signers, 5);

        assert!(tally.stake() <= Stake::from(5));
    }

    /// A bucket left with no valid signer disappears rather than coming back
    /// empty.
    #[test]
    fn a_bucket_of_only_invalid_signatures_is_dropped() {
        let (nodes, validator_data) = claim_setup();
        let mut pool = VotePool::new(SCOPE, validator_data);
        for (i, node) in nodes.iter().enumerate() {
            // one lone dissenter, and its signature is garbage.
            let claim = Claim(u64::from(i == 0));
            let mut msg = VoteMsg::new_signed(SCOPE, claim, &node.keypair());
            if i == 0 {
                msg.signature.make_invalid();
            }
            pool.add_vote(dummy_index(node), msg);
        }

        let tally = pool.tally();
        assert!(
            tally.stake() > Stake::from(4),
            "the six honest signers exceed the target"
        );
        let groups: Vec<_> = tally.groups().collect();
        let claims: Vec<_> = groups.iter().map(|(claim, _)| (*claim).clone()).collect();
        assert_eq!(claims, vec![Claim(0)]);
    }

    /// A replacing insert moves the sender rather than adding it, so the
    /// buckets still partition the pool and the one it emptied is gone.
    #[test]
    fn a_replacing_vote_moves_the_sender_between_buckets() {
        let (nodes, validator_data) = claim_setup();
        let mut pool = VotePool::new(SCOPE, validator_data.clone());
        // five agree, one dissents alone.
        for (i, node) in nodes[..6].iter().enumerate() {
            let claim = Claim(u64::from(i == 5));
            pool.add_vote(
                dummy_index(node),
                VoteMsg::new_signed(SCOPE, claim, &node.keypair()),
            );
        }

        let raiser = nodes[5];
        pool.add_or_replace_vote(
            dummy_index(raiser),
            VoteMsg::new_signed(SCOPE, Claim(2), &raiser.keypair()),
        );

        let tally = pool.tally();
        assert!(
            tally.stake() > Stake::from(4),
            "the same six senders still exceed the target"
        );
        let mut groups: Vec<_> = tally.groups().collect();
        groups.sort_by_key(|(claim, _)| claim.0);

        let counted: Vec<_> = groups
            .iter()
            .map(|(claim, sigcol)| {
                let signers = sigcol
                    .verify(&claim.signing_bytes(&SCOPE), &validator_data)
                    .expect("each group verifies over the digest its bucket signed");
                (claim.0, signers.len())
            })
            .collect();

        assert_eq!(
            counted,
            vec![(0, 5), (2, 1)],
            "the sender is counted once, under its new claim"
        );
    }

    /// A repeated [`VotePool::add_vote`] changes nothing: the first is still
    /// the one aggregated, under the signature it arrived with.
    #[test]
    fn a_repeated_add_vote_leaves_the_first_standing() {
        let (nodes, validator_data) = claim_setup();
        let mut pool = VotePool::new(SCOPE, validator_data.clone());
        for node in &nodes[..5] {
            pool.add_vote(
                dummy_index(node),
                VoteMsg::new_signed(SCOPE, Claim(1), &node.keypair()),
            );
        }

        let sender = nodes[4];
        pool.add_vote(
            dummy_index(sender),
            VoteMsg::new_signed(SCOPE, Claim(0), &sender.keypair()),
        );

        let tally = pool.tally();
        assert!(
            tally.stake() > Stake::from(4),
            "five of seven exceeds the target"
        );
        let groups: Vec<_> = tally.groups().collect();
        let claims: Vec<_> = groups.iter().map(|(claim, _)| (*claim).clone()).collect();
        assert_eq!(claims, vec![Claim(1)]);

        let (claim, sigcol) = &groups[0];
        let signers = sigcol
            .verify(&claim.signing_bytes(&SCOPE), &validator_data)
            .expect("the stored signatures are the ones that arrived first");
        assert_eq!(signers.len(), 5);
    }

    // admits the listed claims only
    struct Listed<'a>(&'a [Claim]);

    impl Gate<Claim> for Listed<'_> {
        fn admits(&self, vote: &Claim) -> bool {
            self.0.contains(vote)
        }
    }

    #[test]
    fn a_narrowed_tally_forms_no_qc_on_a_rejected_vote() {
        let (nodes, validator_data) = claim_setup();
        let votes: Vec<_> = nodes[..5].iter().map(|node| (*node, Claim(1))).collect();
        let pool = claim_pool(&votes, &validator_data);

        let rejecting = pool.tally().narrow(Listed(&[Claim(2)]));
        assert!(rejecting.strong_qc().is_none());
        assert!(rejecting.weak_qcs().is_empty());

        let admitting = pool.tally().narrow(Listed(&[Claim(1)]));
        assert!(admitting.strong_qc().is_some());
        assert_eq!(admitting.weak_qcs().len(), 1);
    }

    #[test]
    fn a_narrowed_tally_leaves_rejected_buckets_out_of_the_stake() {
        let (nodes, validator_data) = claim_setup();
        let mut votes: Vec<_> = nodes[..3].iter().map(|node| (*node, Claim(1))).collect();
        votes.extend(nodes[3..5].iter().map(|node| (*node, Claim(2))));
        let pool = claim_pool(&votes, &validator_data);

        assert!(pool.tally().stake() == Stake::from(5));
        let one_bucket = pool.tally().narrow(Listed(&[Claim(1)]));
        assert!(one_bucket.stake() == Stake::from(3));
    }

    #[test]
    fn a_narrowed_tally_keeps_only_the_admitted_buckets() {
        let (nodes, validator_data) = claim_setup();
        let mut votes: Vec<_> = nodes[..3].iter().map(|node| (*node, Claim(1))).collect();
        votes.extend(nodes[3..5].iter().map(|node| (*node, Claim(2))));
        let pool = claim_pool(&votes, &validator_data);

        let narrowed = pool.tally().narrow(Listed(&[Claim(2)]));
        assert!(narrowed.stake() == Stake::from(2));

        let claims: Vec<_> = narrowed.groups().map(|(claim, _)| claim).collect();
        assert_eq!(claims, vec![&Claim(2)]);
    }
}
