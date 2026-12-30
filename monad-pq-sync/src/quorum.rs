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

//! Vote counting shared by Chain Sync and State Sync, weighed by stake as
//! monad-mcp-cadence weighs its QCs.

use std::sync::Arc;

use monad_mcp_common::{
    spec::{Stake as _, ValidatorData as _},
    stub::{Stake, ValidatorData},
};
use monad_pq_api::{EpochHandle, NodeId, Slot, ValidatorIndex, ValidatorSet};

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

    // the validators among `nodes`
    pub(crate) fn set_of<'a>(&self, nodes: impl IntoIterator<Item = &'a NodeId>) -> ValidatorSet {
        nodes
            .into_iter()
            .filter_map(|node| self.index_of(node))
            .collect()
    }

    // checked: None for an index of another epoch's set (tallies outlive epochs)
    fn checked(&self, index: ValidatorIndex) -> Option<ValidatorIndex> {
        ValidatorIndex::new(index.get(), self.validators.len())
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

    // the others have at most a third of the stake (n - f of n equal stakes)
    pub(crate) fn is_at_least_two_thirds(&self, voters: &ValidatorSet) -> bool {
        let mut others = self.everyone();
        for voter in voters.iter() {
            others.remove(voter);
        }
        !self.is_small(&others)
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

    // n - f: 3 of 4 and 4 of 6 equal stakes, where a quorum of 6 is 5
    #[test]
    fn at_least_two_thirds_leaves_at_most_a_third() {
        let electorate = |n| Electorate::at(&epoch_of(n), Slot(0), &NodeId::dummy(0)).unwrap();
        let (four, six) = (electorate(4), electorate(6));
        assert!(four.is_at_least_two_thirds(&set(&[0, 1, 2])));
        assert!(!four.is_at_least_two_thirds(&set(&[0, 1])));
        assert!(six.is_at_least_two_thirds(&set(&[0, 1, 2, 3])));
        assert!(!six.is_quorum(&set(&[0, 1, 2, 3])));
        assert!(!six.is_at_least_two_thirds(&set(&[0, 1, 2])));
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
        // at least 2/3 of 8 leaves at most 2 to the others
        assert!(electorate.is_at_least_two_thirds(&set(&[0, 1])));
        assert!(!electorate.is_at_least_two_thirds(&set(&[0])));
        assert!(!electorate.is_at_least_two_thirds(&set(&[1, 2, 3])));
    }
}
