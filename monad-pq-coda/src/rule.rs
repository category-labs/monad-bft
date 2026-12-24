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

//! What differs between the uses of Coda: the values, and which of them the
//! first votes of a view support.

use std::{fmt::Debug, marker::PhantomData};

use alloy_rlp::{Decodable, Encodable};
use monad_pq_api::ValidatorSet;

use super::{
    message::Choice,
    quorum::{Quorums, VotePool},
};

pub trait CodaValue: Clone + PartialEq + Debug + Encodable + Decodable {}

impl<T: Clone + PartialEq + Debug + Encodable + Decodable> CodaValue for T {}

pub trait Rule {
    // V of the sheet
    type Input: CodaValue;
    // what messages and decisions carry: V, or V and EMPTY
    type Value: CodaValue;

    fn from_input(input: Self::Input) -> Self::Value;

    // whether the value may be a vote in the dummy view
    fn is_input(value: &Self::Value) -> bool;

    // how many values of CANDIDATE and of SAFE are kept of a sender in a view:
    // no correct one names more
    fn max_candidates(num_validators: usize) -> usize;

    fn max_safe(num_validators: usize) -> usize;

    // the values with support >= 2f+1, which VOTE-2 may name
    fn supported(votes: &VotePool<Self::Value>, quorums: &Quorums) -> Vec<Self::Value>;

    // the values CANDIDATE may name
    fn candidates(votes: &VotePool<Self::Value>, quorums: &Quorums) -> Vec<Self::Value>;
}

// Algorithm 1: decides an input, or EMPTY if the inputs differ.
pub struct Exact<T>(PhantomData<T>);

// Algorithm 2: decides a value between the smallest and the largest input of
// the correct validators.
pub struct InRange<T>(PhantomData<T>);

// The voters outside the largest group for one value of V: support(w, EMPTY).
fn outside_largest_group<T: CodaValue>(
    votes: &VotePool<Choice<T>>,
    quorums: &Quorums,
) -> ValidatorSet {
    let groups = votes.iter().filter(|(vote, _)| **vote != Choice::Empty);
    let largest = groups
        .map(|(_, voters)| *voters)
        .max_by_key(|voters| quorums.stake(voters))
        .unwrap_or_default();
    let outside = votes.voters().iter();
    outside.filter(|voter| !largest.contains(*voter)).collect()
}

fn exact_support<T: CodaValue>(
    votes: &VotePool<Choice<T>>,
    quorums: &Quorums,
    reached: impl Fn(&ValidatorSet) -> bool,
) -> Vec<Choice<T>> {
    let values = votes
        .iter()
        .filter(|(vote, voters)| **vote != Choice::Empty && reached(voters))
        .map(|(vote, _)| vote.clone());
    let empty = reached(&outside_largest_group(votes, quorums)).then_some(Choice::Empty);
    values.chain(empty).collect()
}

impl<T: CodaValue> Rule for Exact<T> {
    type Input = T;
    type Value = Choice<T>;

    fn from_input(input: T) -> Choice<T> {
        Choice::Value(input)
    }

    fn is_input(value: &Choice<T>) -> bool {
        *value != Choice::Empty
    }

    fn max_candidates(_: usize) -> usize {
        4
    }

    fn max_safe(_: usize) -> usize {
        4
    }

    fn supported(votes: &VotePool<Choice<T>>, quorums: &Quorums) -> Vec<Choice<T>> {
        exact_support(votes, quorums, |voters| quorums.is_strong(voters))
    }

    fn candidates(votes: &VotePool<Choice<T>>, quorums: &Quorums) -> Vec<Choice<T>> {
        exact_support(votes, quorums, |voters| quorums.is_weak(voters))
    }
}

impl<T: CodaValue + Ord> Rule for InRange<T> {
    type Input = T;
    type Value = T;

    fn from_input(input: T) -> T {
        input
    }

    fn is_input(_: &T) -> bool {
        true
    }

    // the f+1 and 2f+1 of the sheet assume equal stake; n and 2n always hold
    fn max_candidates(num_validators: usize) -> usize {
        num_validators
    }

    fn max_safe(num_validators: usize) -> usize {
        2 * num_validators
    }

    fn supported(votes: &VotePool<T>, quorums: &Quorums) -> Vec<T> {
        let agreement = votes.strong(quorums);
        agreement
            .map(|agreement| agreement.into_verdict())
            .into_iter()
            .collect()
    }

    // f+1 votes at or below the value, and f+1 at or above it
    fn candidates(votes: &VotePool<T>, quorums: &Quorums) -> Vec<T> {
        let voters_where = |keep: &dyn Fn(&T) -> bool| -> ValidatorSet {
            let groups = votes.iter().filter(|(vote, _)| keep(vote));
            groups.flat_map(|(_, voters)| voters.iter()).collect()
        };
        votes
            .iter()
            .map(|(value, _)| value)
            .filter(|value| {
                quorums.is_weak(&voters_where(&|vote| vote <= *value))
                    && quorums.is_weak(&voters_where(&|vote| vote >= *value))
            })
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::quorum::tests::{index, quorums};

    const A: Choice<u64> = Choice::Value(1);
    const B: Choice<u64> = Choice::Value(2);
    const C: Choice<u64> = Choice::Value(3);
    const EMPTY: Choice<u64> = Choice::Empty;

    // validator i votes votes[i]
    fn pool<V: CodaValue>(votes: &[V]) -> VotePool<V> {
        let mut pool = VotePool::default();
        for (voter, vote) in votes.iter().enumerate() {
            pool.add(index(voter), vote.clone());
        }
        pool
    }

    fn exact(stakes: &[u64], votes: &[Choice<u64>]) -> (Vec<Choice<u64>>, Vec<Choice<u64>>) {
        let (votes, quorums) = (pool(votes), quorums(stakes));
        (
            Exact::supported(&votes, &quorums),
            Exact::candidates(&votes, &quorums),
        )
    }

    fn in_range(stakes: &[u64], votes: &[u64]) -> (Vec<u64>, Vec<u64>) {
        let (votes, quorums) = (pool(votes), quorums(stakes));
        (
            InRange::supported(&votes, &quorums),
            InRange::candidates(&votes, &quorums),
        )
    }

    #[test]
    fn empty_has_the_votes_outside_the_largest_group() {
        let outside = |votes: &[Choice<u64>]| {
            let votes = pool(votes);
            outside_largest_group(&votes, &quorums(&[1; 7])).len()
        };
        // the example of the sheet
        assert_eq!(outside(&[A, A, B, C, EMPTY]), 3);
        assert_eq!(outside(&[]), 0);
        assert_eq!(outside(&[A, A]), 0);
        // a group of EMPTY is never the largest one
        assert_eq!(outside(&[EMPTY, EMPTY, EMPTY]), 3);
        assert_eq!(outside(&[EMPTY, EMPTY, EMPTY, A]), 3);
    }

    #[test]
    fn exact_support_at_the_thresholds() {
        let equal = [1; 4];
        assert_eq!(exact(&equal, &[A]), (vec![], vec![]));
        assert_eq!(exact(&equal, &[A, A]), (vec![], vec![A]));
        assert_eq!(exact(&equal, &[A, A, A]), (vec![A], vec![A]));
        assert_eq!(exact(&equal, &[A, B]), (vec![], vec![]));
        assert_eq!(exact(&equal, &[A, B, C]), (vec![], vec![EMPTY]));
        assert_eq!(exact(&equal, &[A, B, C, EMPTY]), (vec![EMPTY], vec![EMPTY]));
        assert_eq!(exact(&equal, &[A, A, B, B]), (vec![], vec![A, B, EMPTY]));
        assert_eq!(exact(&equal, &[EMPTY; 3]), (vec![EMPTY], vec![EMPTY]));
    }

    #[test]
    fn exact_support_weighs_stake() {
        // total 10: f+1 is above 3, 2f+1 above 6
        let stakes = [4, 1, 1, 1, 3];
        assert_eq!(exact(&stakes, &[A]), (vec![], vec![A]));
        // B has more heads, but A more stake: 3 are outside
        assert_eq!(exact(&stakes, &[A, B, B, B]), (vec![], vec![A]));
        assert_eq!(exact(&stakes, &[A, B, B, B, C]), (vec![], vec![A, EMPTY]));
        assert_eq!(exact(&stakes, &[A, B, B, B, A]), (vec![A], vec![A]));
    }

    #[test]
    fn only_a_value_is_an_input_of_exact() {
        assert!(Exact::is_input(&A));
        assert!(!Exact::<u64>::is_input(&EMPTY));
        assert_eq!(Exact::from_input(1), A);
    }

    #[test]
    fn a_range_candidate_has_f_plus_1_votes_on_both_sides() {
        let equal = [1; 4];
        // the example of the sheet, in every order
        for votes in [[3, 5, 8], [5, 3, 8], [8, 5, 3]] {
            assert_eq!(in_range(&equal, &votes), (vec![], vec![5]));
        }
        assert_eq!(in_range(&equal, &[3]), (vec![], vec![]));
        assert_eq!(in_range(&equal, &[3, 5]), (vec![], vec![]));
        assert_eq!(in_range(&equal, &[3, 3]), (vec![], vec![3]));
        assert_eq!(in_range(&equal, &[3, 5, 8, 9]), (vec![], vec![5, 8]));
        assert_eq!(in_range(&equal, &[5, 5, 5, 0]), (vec![5], vec![5]));
    }

    #[test]
    fn range_candidates_weigh_stake() {
        // total 10: f+1 is above 3, 2f+1 above 6
        let stakes = [4, 1, 1, 1, 3];
        // 9 alone has f+1 on both sides; 1, 2 and 3 have only 3 at or below
        assert_eq!(in_range(&stakes, &[9, 1, 2, 3]), (vec![], vec![9]));
        assert_eq!(
            in_range(&stakes, &[9, 1, 2, 3, 0]),
            (vec![], vec![9, 1, 2, 3])
        );
        assert_eq!(in_range(&stakes, &[9, 1, 2, 3, 9]), (vec![9], vec![9]));
    }
}
