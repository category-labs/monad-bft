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

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::RangeBounds,
};

use monad_pq_api::{NodeId, ValidatorSet};

use super::quorum::Electorate;

// The `depth` highest points of each validator. A position only moves
// forward, so the highest is the latest, in whatever order the votes
// arrive. Stake is read from the electorate at each count, so a vote stays
// a vote of its node.
pub(crate) struct RecentVotes<P> {
    depth: usize,
    by_validator: BTreeMap<NodeId, BTreeSet<P>>,
    // Invariant: a node is a voter of a point iff the point is among its votes.
    voters: BTreeMap<P, BTreeSet<NodeId>>,
}

impl<P> RecentVotes<P> {
    pub(crate) fn new(depth: usize) -> Self {
        Self {
            depth: depth.max(1),
            by_validator: BTreeMap::new(),
            voters: BTreeMap::new(),
        }
    }

    // true if the vote is a new latest of `from`
    pub(crate) fn record(&mut self, from: NodeId, vote: P) -> bool
    where
        P: Copy + Ord,
    {
        let votes = self.by_validator.entry(from).or_default();
        if !votes.insert(vote) {
            return false;
        }
        self.voters.entry(vote).or_default().insert(from);
        if votes.len() > self.depth {
            let evicted = votes.pop_first().expect("over the depth");
            if let Some(voters) = self.voters.get_mut(&evicted) {
                voters.remove(&from);
                if voters.is_empty() {
                    self.voters.remove(&evicted);
                }
            }
        }
        votes.last() == Some(&vote)
    }

    pub(crate) fn latest(&self, from: &NodeId) -> Option<P>
    where
        P: Copy + Ord,
    {
        self.by_validator.get(from)?.last().copied()
    }

    // the nodes whose recent votes include `point`
    pub(crate) fn voters(&self, point: &P) -> Vec<NodeId>
    where
        P: Ord,
    {
        let Some(voters) = self.voters.get(point) else {
            return Vec::new();
        };
        voters.iter().copied().collect()
    }

    pub(crate) fn voted(&self, from: &NodeId, point: &P) -> bool
    where
        P: Ord,
    {
        self.voters
            .get(point)
            .is_some_and(|voters| voters.contains(from))
    }

    // the highest point that validators with more than a third of the stake
    // voted exactly
    pub(crate) fn agreed(&self, electorate: &Electorate) -> Option<P>
    where
        P: Copy + Ord,
    {
        self.highest_agreed_in(.., electorate)
    }

    pub(crate) fn highest_agreed_in(
        &self,
        points: impl RangeBounds<P>,
        electorate: &Electorate,
    ) -> Option<P>
    where
        P: Copy + Ord,
    {
        for (point, voters) in self.voters.range(points).rev() {
            if electorate.is_small(&electorate.set_of(voters)) {
                return Some(*point);
            }
        }
        None
    }

    pub(crate) fn is_agreed(&self, point: &P, electorate: &Electorate) -> bool
    where
        P: Ord,
    {
        let Some(voters) = self.voters.get(point) else {
            return false;
        };
        electorate.is_small(&electorate.set_of(voters))
    }

    // the highest point that the latest votes of more than two-thirds of the
    // stake reach
    pub(crate) fn reached_by_two_thirds(&self, electorate: &Electorate) -> Option<P>
    where
        P: Copy + Ord,
    {
        let mut latest = Vec::new();
        for (node, votes) in &self.by_validator {
            let (Some(voter), Some(vote)) = (electorate.index_of(node), votes.last()) else {
                continue;
            };
            latest.push((*vote, voter));
        }
        latest.sort_unstable_by(|(a, _), (b, _)| b.cmp(a));
        let mut reached = ValidatorSet::default();
        for (vote, voter) in latest {
            reached.insert(voter);
            if electorate.is_quorum(&reached) {
                return Some(vote);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::Slot;
    use monad_pq_test_util::{epoch_of, epoch_with_stakes};

    use super::*;

    fn electorate(n: u64) -> Electorate {
        Electorate::at(&epoch_of(n), Slot(0), &NodeId::dummy(0)).unwrap()
    }

    fn vote(votes: &mut RecentVotes<u64>, from: u64, points: &[u64]) {
        for point in points {
            votes.record(NodeId::dummy(from), *point);
        }
    }

    // 2 of 4 equal stakes are more than a third; one voter alone is not
    #[test]
    fn the_agreed_point_is_the_highest_that_more_than_a_third_voted_exactly() {
        let electorate = electorate(4);
        let mut votes = RecentVotes::new(8);
        vote(&mut votes, 0, &[3, 4, 5, 6]);
        vote(&mut votes, 1, &[4, 5]);
        vote(&mut votes, 2, &[9]);
        assert_eq!(votes.agreed(&electorate), Some(5));
        assert_eq!(votes.highest_agreed_in(..5, &electorate), Some(4));
        assert_eq!(votes.highest_agreed_in(6.., &electorate), None);
        assert!(votes.is_agreed(&4, &electorate));
        assert!(!votes.is_agreed(&3, &electorate));
        assert_eq!(votes.voters(&5), [NodeId::dummy(0), NodeId::dummy(1)]);
        assert!(votes.voted(&NodeId::dummy(1), &5));
        assert!(!votes.voted(&NodeId::dummy(2), &5));
        // a non-validator does not count
        vote(&mut votes, 7, &[9]);
        assert_eq!(votes.agreed(&electorate), Some(5));
        assert!(votes.voters(&8).is_empty());
        vote(&mut votes, 3, &[6]);
        assert_eq!(votes.agreed(&electorate), Some(6));
    }

    // the latest votes 9, 7, 5 and 2: three of four reach 5
    #[test]
    fn two_thirds_reach_the_point_of_their_lowest_latest_vote() {
        let electorate = electorate(4);
        let mut votes = RecentVotes::new(8);
        assert_eq!(votes.reached_by_two_thirds(&electorate), None);
        vote(&mut votes, 0, &[1, 9]);
        vote(&mut votes, 1, &[7]);
        vote(&mut votes, 2, &[3, 5]);
        assert_eq!(votes.reached_by_two_thirds(&electorate), Some(5));
        vote(&mut votes, 3, &[2]);
        assert_eq!(votes.reached_by_two_thirds(&electorate), Some(5));
        vote(&mut votes, 3, &[8]);
        assert_eq!(votes.reached_by_two_thirds(&electorate), Some(7));
    }

    #[test]
    fn stake_not_count_decides() {
        // stakes 5, 1, 1, 1 (total 8): a quorum needs more than 5
        let epoch = epoch_with_stakes(&[5, 1, 1, 1], 2);
        let electorate = Electorate::at(&epoch, Slot(0), &NodeId::dummy(0)).unwrap();
        let mut votes = RecentVotes::new(4);
        vote(&mut votes, 0, &[3]);
        assert_eq!(votes.agreed(&electorate), Some(3));
        vote(&mut votes, 1, &[9]);
        vote(&mut votes, 2, &[9]);
        vote(&mut votes, 3, &[9]);
        assert_eq!(votes.agreed(&electorate), Some(9));
        assert_eq!(votes.reached_by_two_thirds(&electorate), Some(3));
    }

    #[test]
    fn a_validator_keeps_its_highest_depth_votes_and_the_highest_is_the_latest() {
        let electorate = electorate(4);
        let mut votes = RecentVotes::new(2);
        vote(&mut votes, 0, &[1, 2, 3]);
        vote(&mut votes, 1, &[1]);
        // 1 was evicted at validator 0
        assert_eq!(votes.agreed(&electorate), None);
        assert_eq!(votes.latest(&NodeId::dummy(0)), Some(3));
        // a refresh of the latest vote changes nothing
        assert!(!votes.record(NodeId::dummy(0), 3));
        // a vote below the kept ones, as from a validator that lost its
        // store, is dropped
        assert!(!votes.record(NodeId::dummy(0), 1));
        assert!(!votes.voted(&NodeId::dummy(0), &1));
        assert_eq!(votes.latest(&NodeId::dummy(5)), None);
        vote(&mut votes, 1, &[3]);
        assert_eq!(votes.agreed(&electorate), Some(3));
    }

    // the network delivers 2 after 3
    #[test]
    fn a_vote_that_arrives_after_a_higher_one_stays_below_it() {
        let electorate = electorate(4);
        let mut votes = RecentVotes::new(4);
        assert!(votes.record(NodeId::dummy(0), 3));
        assert!(!votes.record(NodeId::dummy(0), 2));
        assert_eq!(votes.latest(&NodeId::dummy(0)), Some(3));
        // it still counts toward an agreed point
        vote(&mut votes, 1, &[2]);
        assert_eq!(votes.agreed(&electorate), Some(2));
    }
}
