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
    collections::{BTreeMap, BTreeSet, VecDeque},
    ops::RangeBounds,
};

use monad_pq_api::{NodeId, ValidatorSet};

use super::quorum::Electorate;

// The last `depth` votes of each validator, newest last. Stake is read from
// the electorate at each count, so a vote stays a vote of its node.
pub(crate) struct RecentVotes<P> {
    depth: usize,
    by_validator: BTreeMap<NodeId, VecDeque<P>>,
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

    // A vote equal to a kept one becomes the newest again: a refresh, or a
    // point the validator votes again after a restart. True if the latest
    // vote of `from` changed.
    pub(crate) fn record(&mut self, from: NodeId, vote: P) -> bool
    where
        P: Copy + Ord,
    {
        let votes = self.by_validator.entry(from).or_default();
        if votes.back() == Some(&vote) {
            return false;
        }
        match votes.iter().position(|kept| *kept == vote) {
            Some(kept) => {
                votes.remove(kept);
            }
            None => {
                self.voters.entry(vote).or_default().insert(from);
            }
        }
        votes.push_back(vote);
        if votes.len() <= self.depth {
            return true;
        }
        let evicted = votes.pop_front().expect("over the depth");
        if let Some(voters) = self.voters.get_mut(&evicted) {
            voters.remove(&from);
            if voters.is_empty() {
                self.voters.remove(&evicted);
            }
        }
        true
    }

    pub(crate) fn latest(&self, from: &NodeId) -> Option<P>
    where
        P: Copy,
    {
        self.by_validator.get(from)?.back().copied()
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
            let (Some(voter), Some(vote)) = (electorate.index_of(node), votes.back()) else {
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
    fn a_validator_keeps_its_last_depth_votes_and_a_repeat_is_the_newest() {
        let electorate = electorate(4);
        let mut votes = RecentVotes::new(2);
        vote(&mut votes, 0, &[1, 2, 3]);
        vote(&mut votes, 1, &[1]);
        // 1 was evicted at validator 0
        assert_eq!(votes.agreed(&electorate), None);
        assert_eq!(votes.latest(&NodeId::dummy(0)), Some(3));
        // a refresh of the latest vote changes nothing
        assert!(!votes.record(NodeId::dummy(0), 3));
        // a restarted validator votes 2 again, then 1
        assert!(votes.record(NodeId::dummy(0), 2));
        assert_eq!(votes.latest(&NodeId::dummy(0)), Some(2));
        vote(&mut votes, 0, &[1]);
        assert_eq!(votes.latest(&NodeId::dummy(0)), Some(1));
        assert_eq!(votes.agreed(&electorate), Some(1));
        assert_eq!(votes.latest(&NodeId::dummy(5)), None);
        // 3 was evicted at validator 0 with the vote for 1
        vote(&mut votes, 1, &[3]);
        assert_eq!(votes.agreed(&electorate), Some(1));
    }
}
