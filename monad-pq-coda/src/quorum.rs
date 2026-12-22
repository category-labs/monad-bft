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

//! Local counts of authenticated votes. An agreement has no codec and no
//! public constructor: holding one means that this process counted it.

use std::{collections::BTreeMap, sync::Arc};

use monad_mcp_common::{
    spec::{Stake as _, ValidatorData as _},
    stub::{Stake, ValidatorData},
};
use monad_pq_api::{ValidatorIndex, ValidatorSet};

// The thresholds of one validator table, by stake.
#[derive(Clone)]
pub struct Quorums {
    validators: Arc<ValidatorData>,
}

impl Quorums {
    pub fn new(validators: Arc<ValidatorData>) -> Self {
        Self { validators }
    }

    pub fn num_validators(&self) -> usize {
        self.validators.len()
    }

    pub fn stake(&self, voters: &ValidatorSet) -> Stake {
        self.validators.sum_stake(voters)
    }

    // the paper's 2f+1: more than 2/3 of the stake
    pub fn is_strong(&self, voters: &ValidatorSet) -> bool {
        self.stake(voters) > self.validators.total_stake().supermajority_threshold()
    }

    // the paper's f+1: more than 1/3 of the stake
    pub fn is_weak(&self, voters: &ValidatorSet) -> bool {
        self.stake(voters) > self.validators.total_stake().honest_threshold()
    }
}

// 2f+1 validators named `verdict`
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct StrongAgreement<V> {
    verdict: V,
    voters: ValidatorSet,
}

// f+1 validators named `verdict`
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct WeakAgreement<V> {
    verdict: V,
    voters: ValidatorSet,
}

impl<V> StrongAgreement<V> {
    pub fn verdict(&self) -> &V {
        &self.verdict
    }

    pub fn into_verdict(self) -> V {
        self.verdict
    }

    pub fn voters(&self) -> &ValidatorSet {
        &self.voters
    }
}

impl<V> WeakAgreement<V> {
    pub fn verdict(&self) -> &V {
        &self.verdict
    }

    pub fn into_verdict(self) -> V {
        self.verdict
    }

    pub fn voters(&self) -> &ValidatorSet {
        &self.voters
    }
}

// Exact counts of the first vote of each validator, in arrival order.
#[derive(Clone, Debug)]
pub struct VotePool<V> {
    voters: ValidatorSet,
    // a voter is in one bucket
    buckets: Vec<(V, ValidatorSet)>,
}

impl<V> Default for VotePool<V> {
    fn default() -> Self {
        Self {
            voters: ValidatorSet::new(),
            buckets: Vec::new(),
        }
    }
}

impl<V: Clone + PartialEq> VotePool<V> {
    // false if the validator voted before, whatever it said
    pub fn add(&mut self, voter: ValidatorIndex, vote: V) -> bool {
        if self.voters.contains(voter) {
            return false;
        }
        self.voters.insert(voter);
        add_to_bucket(&mut self.buckets, voter, vote);
        true
    }

    pub fn has_voted(&self, voter: ValidatorIndex) -> bool {
        self.voters.contains(voter)
    }

    pub fn voters(&self) -> &ValidatorSet {
        &self.voters
    }

    // forgets the vote, so that the validator may vote again
    pub(crate) fn remove(&mut self, voter: ValidatorIndex) {
        self.voters.remove(voter);
        remove_from_buckets(&mut self.buckets, voter);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.buckets.is_empty()
    }

    pub fn voters_of(&self, vote: &V) -> ValidatorSet {
        voters_of(&self.buckets, vote)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&V, &ValidatorSet)> {
        self.buckets.iter().map(|(vote, voters)| (vote, voters))
    }

    // two quorums share a correct validator, so there is at most one
    pub fn strong(&self, quorums: &Quorums) -> Option<StrongAgreement<V>> {
        strong(&self.buckets, quorums).next()
    }

    // at most two, in arrival order of their first vote
    pub fn weak(&self, quorums: &Quorums) -> impl Iterator<Item = WeakAgreement<V>> {
        weak(&self.buckets, quorums)
    }
}

// Counts of statements a validator may make about several values, each value
// once: CANDIDATE and SAFE.
#[derive(Clone, Debug)]
pub struct MultiPool<V> {
    // values one validator may name, which bounds what a faulty one stores
    values_per_voter: usize,
    // how many each validator named
    num_named: BTreeMap<ValidatorIndex, usize>,
    buckets: Vec<(V, ValidatorSet)>,
}

impl<V: Clone + PartialEq> MultiPool<V> {
    pub fn new(values_per_voter: usize) -> Self {
        Self {
            values_per_voter,
            num_named: BTreeMap::new(),
            buckets: Vec::new(),
        }
    }

    // false for a repeat, and past the bound
    pub fn add(&mut self, voter: ValidatorIndex, value: V) -> bool {
        let named = self.num_named.get(&voter).copied().unwrap_or(0);
        if named >= self.values_per_voter || self.voters_of(&value).contains(voter) {
            return false;
        }
        self.num_named.insert(voter, named + 1);
        add_to_bucket(&mut self.buckets, voter, value);
        true
    }

    // whether the validator named any value
    pub(crate) fn has_voted(&self, voter: ValidatorIndex) -> bool {
        self.num_named.contains_key(&voter)
    }

    #[cfg(test)]
    pub(crate) fn values(&self) -> impl Iterator<Item = &V> {
        self.buckets.iter().map(|(value, _)| value)
    }

    // forgets every value the validator named
    pub(crate) fn remove(&mut self, voter: ValidatorIndex) {
        self.num_named.remove(&voter);
        remove_from_buckets(&mut self.buckets, voter);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.buckets.is_empty()
    }

    pub fn voters_of(&self, value: &V) -> ValidatorSet {
        voters_of(&self.buckets, value)
    }

    // several values may qualify
    pub fn strong(&self, quorums: &Quorums) -> impl Iterator<Item = StrongAgreement<V>> {
        strong(&self.buckets, quorums)
    }

    pub fn weak(&self, quorums: &Quorums) -> impl Iterator<Item = WeakAgreement<V>> {
        weak(&self.buckets, quorums)
    }
}

fn add_to_bucket<V: PartialEq>(
    buckets: &mut Vec<(V, ValidatorSet)>,
    voter: ValidatorIndex,
    vote: V,
) {
    match buckets.iter_mut().find(|(seen, _)| *seen == vote) {
        Some((_, voters)) => {
            voters.insert(voter);
        }
        None => buckets.push((vote, ValidatorSet::from_iter([voter]))),
    }
}

// an empty bucket goes too, or evictions would grow the list without bound
fn remove_from_buckets<V>(buckets: &mut Vec<(V, ValidatorSet)>, voter: ValidatorIndex) {
    buckets.retain_mut(|(_, voters)| {
        voters.remove(voter);
        !voters.is_empty()
    });
}

fn voters_of<V: PartialEq>(buckets: &[(V, ValidatorSet)], vote: &V) -> ValidatorSet {
    let bucket = buckets.iter().find(|(seen, _)| seen == vote);
    bucket.map_or_else(ValidatorSet::new, |(_, voters)| *voters)
}

fn strong<V: Clone>(
    buckets: &[(V, ValidatorSet)],
    quorums: &Quorums,
) -> impl Iterator<Item = StrongAgreement<V>> {
    let reached = buckets
        .iter()
        .filter(|(_, voters)| quorums.is_strong(voters));
    reached.map(|(vote, voters)| StrongAgreement {
        verdict: vote.clone(),
        voters: *voters,
    })
}

fn weak<V: Clone>(
    buckets: &[(V, ValidatorSet)],
    quorums: &Quorums,
) -> impl Iterator<Item = WeakAgreement<V>> {
    let reached = buckets.iter().filter(|(_, voters)| quorums.is_weak(voters));
    reached.map(|(vote, voters)| WeakAgreement {
        verdict: vote.clone(),
        voters: *voters,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use monad_pq_api::Slot;
    use monad_pq_test_util::epoch_with_stakes;

    use super::*;

    // validator i has stakes[i]
    pub(crate) fn quorums(stakes: &[u64]) -> Quorums {
        let epoch = epoch_with_stakes(stakes, 1);
        Quorums::new(epoch.validators_at(Slot::FIRST).expect("in the epoch"))
    }

    pub(crate) fn index(i: usize) -> ValidatorIndex {
        ValidatorIndex::new_unchecked(i)
    }

    fn set(voters: &[usize]) -> ValidatorSet {
        voters.iter().copied().map(index).collect()
    }

    fn verdicts<V>(agreements: impl Iterator<Item = WeakAgreement<V>>) -> Vec<V> {
        agreements.map(WeakAgreement::into_verdict).collect()
    }

    #[test]
    fn thresholds_of_equal_stakes_are_2f_plus_1_and_f_plus_1() {
        for f in 1..5 {
            let quorums = quorums(&vec![1; 3 * f + 1]);
            assert!(!quorums.is_weak(&ValidatorSet::full(f)));
            assert!(quorums.is_weak(&ValidatorSet::full(f + 1)));
            assert!(!quorums.is_strong(&ValidatorSet::full(2 * f)));
            assert!(quorums.is_strong(&ValidatorSet::full(2 * f + 1)));
        }
    }

    #[test]
    fn thresholds_count_stake_not_heads() {
        // total 10: weak above 3, strong above 6
        let quorums = quorums(&[6, 1, 1, 1, 1]);
        assert!(quorums.is_weak(&set(&[0])));
        assert!(!quorums.is_strong(&set(&[0])));
        assert!(quorums.is_strong(&set(&[0, 1])));
        assert!(!quorums.is_strong(&set(&[1, 2, 3, 4])));
    }

    #[test]
    fn the_first_vote_of_a_validator_wins() {
        let quorums = quorums(&[1; 4]);
        let mut pool = VotePool::default();
        assert!(pool.add(index(0), 'a'));
        assert!(!pool.add(index(0), 'b'));
        assert!(!pool.add(index(0), 'a'));
        assert!(pool.add(index(1), 'b'));
        assert_eq!(pool.voters_of(&'a'), set(&[0]));
        assert_eq!(pool.voters_of(&'b'), set(&[1]));
        assert_eq!(pool.voters(), &set(&[0, 1]));
        assert_eq!(verdicts(pool.weak(&quorums)), []);

        assert!(pool.add(index(2), 'b'));
        assert_eq!(verdicts(pool.weak(&quorums)), ['b']);
        assert!(pool.strong(&quorums).is_none());

        assert!(pool.add(index(3), 'b'));
        let agreement = pool.strong(&quorums).expect("three votes for b");
        assert_eq!(agreement.verdict(), &'b');
        assert_eq!(agreement.voters(), &set(&[1, 2, 3]));
    }

    #[test]
    fn a_removed_voter_may_vote_again() {
        let mut pool = VotePool::default();
        pool.add(index(0), 'a');
        pool.add(index(1), 'b');
        pool.remove(index(0));
        assert!(!pool.has_voted(index(0)));
        assert_eq!(pool.iter().collect::<Vec<_>>(), [(&'b', &set(&[1]))]);
        assert!(pool.add(index(0), 'b'));
        assert_eq!(pool.voters_of(&'b'), set(&[0, 1]));
    }

    #[test]
    fn a_multi_pool_bounds_the_values_of_one_validator_only() {
        let mut pool = MultiPool::new(2);
        assert!(pool.add(index(0), 'a'));
        assert!(!pool.add(index(0), 'a'));
        assert!(pool.add(index(0), 'b'));
        assert!(!pool.add(index(0), 'c'));
        assert!(pool.add(index(1), 'c'));
        assert_eq!(pool.voters_of(&'c'), set(&[1]));
    }

    #[test]
    fn several_values_of_a_multi_pool_qualify() {
        let quorums = quorums(&[1; 4]);
        let mut pool = MultiPool::new(5);
        for voter in 0..3 {
            pool.add(index(voter), 'a');
            pool.add(index(voter), 'b');
        }
        let strong: Vec<_> = pool
            .strong(&quorums)
            .map(StrongAgreement::into_verdict)
            .collect();
        assert_eq!(strong, ['a', 'b']);
        assert_eq!(verdicts(pool.weak(&quorums)), ['a', 'b']);
    }

    #[test]
    fn removal_from_a_multi_pool_takes_every_value_and_leaves_no_bucket() {
        let mut pool = MultiPool::new(2);
        pool.add(index(0), 'a');
        pool.add(index(0), 'b');
        pool.add(index(1), 'b');
        pool.remove(index(0));
        assert!(!pool.has_voted(index(0)));
        assert_eq!(pool.buckets, [('b', set(&[1]))]);
        assert!(pool.add(index(0), 'c'));
        assert!(pool.add(index(0), 'd'));

        pool.remove(index(0));
        pool.remove(index(1));
        assert!(pool.is_empty());
    }
}
