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

//! Vote counting shared by Chain Sync and State Sync: one vote per validator
//! per cap, weighed by stake as monad-mcp-cadence weighs its QCs.
//!
//! A vote is cumulative: it attests everything below its cap. `VoteTally`
//! keeps the votes as they were cast, for a receiver that cannot check them
//! yet; `Support` keeps, per validator, the highest cap at which one of its
//! votes was checked against the receiver's own chain or state, and counts
//! the validator for every cap up to it (F-cs-cumulative).

use std::{
    collections::{BTreeMap, btree_map::Entry},
    sync::Arc,
};

use monad_mcp_common::{
    spec::{Stake as _, ValidatorData as _},
    stub::{Stake, ValidatorData},
};
use monad_pq_api::{EpochHandle, NodeId, Slot, ValidatorIndex, ValidatorSet};

// whether a vote weighs the same under both handles: equal validators and
// stakes in index order. Reads one slot: assumes one table per handle.
pub(crate) fn same_validators(a: &EpochHandle, b: &EpochHandle) -> bool {
    let (Ok(a), Ok(b)) = (
        a.validators_at(a.slots().start),
        b.validators_at(b.slots().start),
    ) else {
        return false;
    };
    Arc::ptr_eq(&a, &b)
        || (a.len() == b.len()
            && (0..a.len())
                .map(ValidatorIndex::new_unchecked)
                .all(|index| {
                    a.node_id(index) == b.node_id(index) && a.stake(index) == b.stake(index)
                }))
}

// the validators of the epoch at a slot, as the tally needs them
pub(crate) struct Electorate {
    pub(crate) me: Option<ValidatorIndex>,
    validators: Arc<ValidatorData>,
}

impl Electorate {
    pub(crate) fn at(epoch: &EpochHandle, slot: Slot, me: &NodeId) -> Option<Self> {
        let validators = epoch.validators_at(slot).ok()?;
        Some(Self {
            me: validators.index_of(me),
            validators,
        })
    }

    pub(crate) fn index_of(&self, node: &NodeId) -> Option<ValidatorIndex> {
        self.validators.index_of(node)
    }

    // checked: None for an index of another epoch's set (tallies outlive epochs)
    fn checked(&self, index: ValidatorIndex) -> Option<ValidatorIndex> {
        ValidatorIndex::new(index.get(), self.validators.len())
    }

    pub(crate) fn node(&self, index: ValidatorIndex) -> Option<NodeId> {
        Some(*self.validators.node_id(self.checked(index)?))
    }

    // the stake of the voters of this set; indices past it weigh nothing
    fn stake_of(&self, voters: &ValidatorSet) -> Stake {
        voters
            .iter()
            .filter_map(|voter| self.checked(voter))
            .map(|voter| *self.validators.stake(voter))
            .sum()
    }

    // more than 2/3 of the stake (n - f of n equal stakes)
    pub(crate) fn is_quorum(&self, voters: &ValidatorSet) -> bool {
        self.stake_of(voters) > self.validators.total_stake().supermajority_threshold()
    }

    // more than 1/3 of the stake: at least one correct validator (f + 1)
    pub(crate) fn is_small(&self, voters: &ValidatorSet) -> bool {
        self.stake_of(voters) > self.validators.total_stake().honest_threshold()
    }

    pub(crate) fn everyone(&self) -> ValidatorSet {
        ValidatorSet::full(self.validators.len())
    }

    pub(crate) fn others(&self) -> ValidatorSet {
        let mut others = self.everyone();
        if let Some(me) = self.me {
            others.remove(me);
        }
        others
    }
}

// One vote per validator per cap; a validator's later, different vote for
// the same cap is ignored. Memory is bounded per validator, so a validator
// voting far-ahead caps only evicts its own votes.
pub(crate) struct VoteTally<H> {
    by_validator: BTreeMap<ValidatorIndex, BTreeMap<Slot, H>>,
    counts: BTreeMap<Slot, BTreeMap<H, ValidatorSet>>,
    floor: Slot,
    per_validator: usize,
}

impl<H: Copy + Ord> VoteTally<H> {
    pub(crate) fn new(per_validator: usize) -> Self {
        Self {
            by_validator: BTreeMap::new(),
            counts: BTreeMap::new(),
            floor: Slot::FIRST,
            per_validator: per_validator.max(1),
        }
    }

    // the voters of (cap, value) after this vote, None if the vote is
    // below the floor, a duplicate or a conflicting second vote
    pub(crate) fn insert(
        &mut self,
        voter: ValidatorIndex,
        cap: Slot,
        value: H,
    ) -> Option<ValidatorSet> {
        if cap < self.floor {
            return None;
        }
        let votes = self.by_validator.entry(voter).or_default();
        match votes.entry(cap) {
            Entry::Occupied(_) => return None,
            Entry::Vacant(vacant) => {
                vacant.insert(value);
            }
        }
        let mut evicted = Vec::new();
        while votes.len() > self.per_validator {
            evicted.push(votes.pop_first().expect("over the bound"));
        }
        for (old_cap, old_value) in evicted {
            self.uncount(voter, old_cap, old_value);
        }
        let still_counted = self
            .by_validator
            .get(&voter)
            .is_some_and(|votes| votes.contains_key(&cap));
        if still_counted {
            let voters = self
                .counts
                .entry(cap)
                .or_default()
                .entry(value)
                .or_default();
            voters.insert(voter);
        }
        Some(self.voters(cap, value))
    }

    fn uncount(&mut self, voter: ValidatorIndex, cap: Slot, value: H) {
        let Some(values) = self.counts.get_mut(&cap) else {
            return;
        };
        if let Some(voters) = values.get_mut(&value) {
            voters.remove(voter);
            if voters.is_empty() {
                values.remove(&value);
            }
        }
        if values.is_empty() {
            self.counts.remove(&cap);
        }
    }

    pub(crate) fn voters(&self, cap: Slot, value: H) -> ValidatorSet {
        self.counts
            .get(&cap)
            .and_then(|values| values.get(&value))
            .cloned()
            .unwrap_or_default()
    }

    // a value at cap whose voters `reach` (Electorate::is_small, is_quorum)
    pub(crate) fn matching(&self, cap: Slot, reach: impl Fn(&ValidatorSet) -> bool) -> Option<H> {
        let values = self.counts.get(&cap)?;
        values
            .iter()
            .find(|(_, voters)| reach(voters))
            .map(|(value, _)| *value)
    }

    // the highest (cap, value) up to `limit` whose voters `reach`
    pub(crate) fn highest_matching(
        &self,
        reach: impl Fn(&ValidatorSet) -> bool,
        limit: Slot,
    ) -> Option<(Slot, H)> {
        self.counts.range(..=limit).rev().find_map(|(cap, values)| {
            values
                .iter()
                .find(|(_, voters)| reach(voters))
                .map(|(value, _)| (*cap, *value))
        })
    }

    // whether `voter` has voted exactly this before: the vote is a repeat
    pub(crate) fn has(&self, voter: ValidatorIndex, cap: Slot, value: H) -> bool {
        let votes = self.by_validator.get(&voter);
        votes.is_some_and(|votes| votes.get(&cap) == Some(&value))
    }

    // the highest cap up to `limit` that `voter` voted
    pub(crate) fn highest_of(&self, voter: ValidatorIndex, limit: Slot) -> Option<Slot> {
        let votes = self.by_validator.get(&voter)?;
        votes.range(..=limit).next_back().map(|(cap, _)| *cap)
    }

    // per validator, the highest cap up to `limit` it voted, highest first
    pub(crate) fn claims(&self, limit: Slot) -> Vec<(ValidatorIndex, Slot)> {
        let mut claims: Vec<(ValidatorIndex, Slot)> = self
            .by_validator
            .iter()
            .filter_map(|(voter, votes)| {
                let (cap, _) = votes.range(..=limit).next_back()?;
                Some((*voter, *cap))
            })
            .collect();
        claims.sort_by_key(|(_, cap)| std::cmp::Reverse(*cap));
        claims
    }

    // every (cap, value) voted within `caps`, with its voters
    pub(crate) fn voted_in(
        &self,
        caps: impl std::ops::RangeBounds<Slot>,
    ) -> impl Iterator<Item = (Slot, H, &ValidatorSet)> {
        self.counts.range(caps).flat_map(|(cap, values)| {
            values
                .iter()
                .map(move |(value, voters)| (*cap, *value, voters))
        })
    }

    // the validators whose votes reach cap or beyond
    pub(crate) fn voters_from(&self, cap: Slot) -> ValidatorSet {
        self.by_validator
            .iter()
            .filter(|(_, votes)| votes.range(cap..).next().is_some())
            .map(|(voter, _)| *voter)
            .collect()
    }

    // votes below this cap are dropped
    pub(crate) fn floor(&self) -> Slot {
        self.floor
    }

    // withdraws `voter`'s votes at `from` and above, so it may vote them anew
    pub(crate) fn forget(&mut self, voter: ValidatorIndex, from: Slot) {
        let Some(votes) = self.by_validator.get_mut(&voter) else {
            return;
        };
        let withdrawn = votes.split_off(&from);
        for (cap, value) in withdrawn {
            self.uncount(voter, cap, value);
        }
    }

    // every vote, the floor stays
    pub(crate) fn clear(&mut self) {
        self.by_validator.clear();
        self.counts.clear();
    }

    pub(crate) fn prune_below(&mut self, floor: Slot) {
        if floor <= self.floor {
            return;
        }
        self.floor = floor;
        for votes in self.by_validator.values_mut() {
            *votes = votes.split_off(&floor);
        }
        self.by_validator.retain(|_, votes| !votes.is_empty());
        self.counts = self.counts.split_off(&floor);
    }
}

// Per validator, the highest cap (Chain Sync) or slot (State Sync) at which
// a vote of it equals what this node holds there. A vote attests everything
// below it, and what this node holds below a point is fixed by the point
// (the chain hash covers the chain; execution is a function of the chain),
// so the validator supports every point up to its highest checked one.
#[derive(Default)]
pub(crate) struct Support {
    highest: BTreeMap<ValidatorIndex, Slot>,
}

impl Support {
    // whether `voter`'s highest checked point rose
    pub(crate) fn raise(&mut self, voter: ValidatorIndex, point: Slot) -> bool {
        match self.highest.entry(voter) {
            Entry::Occupied(known) if *known.get() >= point => false,
            Entry::Occupied(mut known) => {
                known.insert(point);
                true
            }
            Entry::Vacant(vacant) => {
                vacant.insert(point);
                true
            }
        }
    }

    pub(crate) fn clear(&mut self) {
        self.highest.clear();
    }

    // The highest point past `above` whose supporters (the validators
    // checked at it or beyond) `reach`, with them. None above: any point.
    pub(crate) fn highest_reached(
        &self,
        above: Option<Slot>,
        reach: impl Fn(Slot, &ValidatorSet) -> bool,
    ) -> Option<(Slot, ValidatorSet)> {
        let mut points: Vec<(Slot, ValidatorIndex)> = self
            .highest
            .iter()
            .filter(|(_, point)| above.is_none_or(|above| **point > above))
            .map(|(voter, point)| (*point, *voter))
            .collect();
        points.sort_by_key(|(point, _)| std::cmp::Reverse(*point));
        let mut supporters = ValidatorSet::default();
        let mut points = points.into_iter().peekable();
        while let Some((point, voter)) = points.next() {
            supporters.insert(voter);
            // every validator checked at this very point first
            if points.peek().is_some_and(|(next, _)| *next == point) {
                continue;
            }
            if reach(point, &supporters) {
                return Some((point, supporters));
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_test_util::{epoch_of, epoch_with_stakes};

    use super::*;

    fn voter(index: usize) -> ValidatorIndex {
        ValidatorIndex::new_unchecked(index)
    }

    fn set(voters: &[usize]) -> ValidatorSet {
        voters.iter().map(|index| voter(*index)).collect()
    }

    // the smallest number of equal-stake voters that reach each threshold
    fn counts_at(n: u64) -> (usize, usize) {
        let electorate = Electorate::at(&epoch_of(n), Slot(0), &NodeId::dummy(0)).unwrap();
        let least = |reach: &dyn Fn(&ValidatorSet) -> bool| {
            (1..=n as usize)
                .find(|k| reach(&set(&(0..*k).collect::<Vec<_>>())))
                .unwrap()
        };
        (
            least(&|voters| electorate.is_quorum(voters)),
            least(&|voters| electorate.is_small(voters)),
        )
    }

    // equal stakes: n - f and f + 1 at n = 3f + 1; at n = 9 more than a
    // third of the stake is 4 voters, not f + 1 = 3
    #[test]
    fn equal_stakes_give_the_count_thresholds() {
        assert_eq!(counts_at(1), (1, 1));
        assert_eq!(counts_at(4), (3, 2));
        assert_eq!(counts_at(7), (5, 3));
        assert_eq!(counts_at(8), (6, 3));
        assert_eq!(counts_at(9), (7, 4));
        assert_eq!(counts_at(10), (7, 4));
    }

    #[test]
    fn thresholds_weigh_stake_not_count() {
        // stakes 5, 1, 1, 1 (total 8): quorum > 5, small > 2
        let epoch = epoch_with_stakes(&[5, 1, 1, 1], 2);
        let electorate = Electorate::at(&epoch, Slot(0), &NodeId::dummy(0)).unwrap();
        assert!(electorate.is_quorum(&set(&[0, 1])));
        assert!(!electorate.is_quorum(&set(&[1, 2, 3])));
        assert!(electorate.is_small(&set(&[0])));
        assert!(electorate.is_small(&set(&[1, 2, 3])));
        assert!(!electorate.is_small(&set(&[1, 2])));
        // an index of another (larger) table weighs nothing
        assert!(!electorate.is_small(&set(&[1, 2, 9])));
    }

    #[test]
    fn a_validator_votes_once_per_cap_within_its_bound() {
        let mut tally = VoteTally::new(2);
        assert_eq!(tally.insert(voter(0), Slot(5), 'a'), Some(set(&[0])));
        assert_eq!(tally.insert(voter(1), Slot(5), 'a'), Some(set(&[0, 1])));
        // a repeat and a second opinion are ignored
        assert_eq!(tally.insert(voter(1), Slot(5), 'a'), None);
        assert_eq!(tally.insert(voter(1), Slot(5), 'b'), None);
        let two = |voters: &ValidatorSet| voters.len() >= 2;
        let one = |voters: &ValidatorSet| !voters.is_empty();
        assert_eq!(tally.matching(Slot(5), two), Some('a'));

        // far-ahead votes evict only the voter's own oldest
        tally.insert(voter(1), Slot(90), 'x');
        tally.insert(voter(1), Slot(91), 'x');
        assert_eq!(tally.voters(Slot(5), 'a').len(), 1);
        assert_eq!(
            tally.highest_matching(one, Slot::MAX_CAP),
            Some((Slot(91), 'x'))
        );
        assert_eq!(tally.highest_matching(one, Slot(90)), Some((Slot(90), 'x')));
        assert_eq!(tally.highest_matching(two, Slot::MAX_CAP), None);

        tally.prune_below(Slot(6));
        assert_eq!(tally.insert(voter(2), Slot(5), 'a'), None);
        assert!(tally.voters(Slot(5), 'a').is_empty());
        assert_eq!(tally.voters_from(Slot(91)).len(), 1);
    }

    #[test]
    fn the_tally_knows_repeats_and_each_validators_highest_vote() {
        let mut tally = VoteTally::new(8);
        for (index, cap) in [(0, 3), (0, 9), (1, 5), (2, 40)] {
            tally.insert(voter(index), Slot(cap), 'a');
        }
        assert!(tally.has(voter(0), Slot(3), 'a'));
        assert!(!tally.has(voter(0), Slot(3), 'b'));
        assert!(!tally.has(voter(1), Slot(3), 'a'));
        assert_eq!(tally.highest_of(voter(0), Slot::MAX_CAP), Some(Slot(9)));
        assert_eq!(tally.highest_of(voter(0), Slot(8)), Some(Slot(3)));
        assert_eq!(tally.highest_of(voter(0), Slot(2)), None);
        assert_eq!(
            tally.claims(Slot(20)),
            vec![(voter(0), Slot(9)), (voter(1), Slot(5))]
        );
        let voted: Vec<(Slot, char)> = tally
            .voted_in(Slot(4)..=Slot(9))
            .map(|(cap, value, _)| (cap, value))
            .collect();
        assert_eq!(voted, vec![(Slot(5), 'a'), (Slot(9), 'a')]);
    }

    // a validator checked at a point supports every point below it
    #[test]
    fn support_counts_a_validator_for_every_point_up_to_its_highest() {
        let mut support = Support::default();
        assert!(support.raise(voter(0), Slot(10)));
        assert!(support.raise(voter(1), Slot(7)));
        assert!(support.raise(voter(2), Slot(7)));
        assert!(support.raise(voter(3), Slot(4)));
        assert!(!support.raise(voter(3), Slot(4)));
        assert!(!support.raise(voter(0), Slot(2)));
        let at_least = |count: usize| move |_: Slot, voters: &ValidatorSet| voters.len() >= count;
        assert_eq!(
            support.highest_reached(None, at_least(1)),
            Some((Slot(10), set(&[0])))
        );
        // both validators at 7 count there, with the one beyond
        assert_eq!(
            support.highest_reached(None, at_least(2)),
            Some((Slot(7), set(&[0, 1, 2])))
        );
        assert_eq!(
            support.highest_reached(None, at_least(4)),
            Some((Slot(4), set(&[0, 1, 2, 3])))
        );
        assert_eq!(support.highest_reached(Some(Slot(4)), at_least(4)), None);
        assert_eq!(support.highest_reached(None, at_least(5)), None);
        assert!(support.raise(voter(3), Slot(8)));
        assert_eq!(
            support.highest_reached(Some(Slot(4)), at_least(4)),
            Some((Slot(7), set(&[0, 1, 2, 3])))
        );
    }

    #[test]
    fn a_forgotten_vote_may_be_cast_again() {
        let mut tally = VoteTally::new(8);
        for cap in [3, 5, 7] {
            tally.insert(voter(0), Slot(cap), 'a');
        }
        tally.insert(voter(1), Slot(5), 'a');
        tally.forget(voter(0), Slot(5));
        assert_eq!(tally.voters(Slot(3), 'a'), set(&[0]));
        assert_eq!(tally.voters(Slot(5), 'a'), set(&[1]));
        assert!(tally.voters(Slot(7), 'a').is_empty());
        // a different value for a withdrawn cap now counts
        assert_eq!(tally.insert(voter(0), Slot(5), 'b'), Some(set(&[0])));
    }
}
