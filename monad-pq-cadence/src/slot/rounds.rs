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

//! The two voting rounds of Alg. 1. Every rule here is a pure function of the
//! votes counted so far and of DA's verdicts, for one lane; when a rule
//! applies is up to `chorus`.

use std::cmp::Reverse;

use monad_pq_api::{Entry, Lane, Lanes, ProposalId, ValidatorIndex, ValidatorSet};
use monad_pq_coda::{Quorums, VotePool};

use super::{super::message::PathEntry, availability::Availability};

// The vectors received in one round, the first of each validator, counted
// lane by lane.
pub(super) struct Round<V> {
    voters: ValidatorSet,
    lanes: Lanes<VotePool<V>>,
}

impl<V: Copy + PartialEq> Round<V> {
    pub fn new(num_lanes: usize) -> Self {
        Self {
            voters: ValidatorSet::new(),
            lanes: Lanes::new(num_lanes, |_| VotePool::default()),
        }
    }

    // the caller checked the number of lanes
    pub fn add(&mut self, voter: ValidatorIndex, entries: &Lanes<V>) {
        self.voters.insert(voter);
        for (pool, entry) in self.lanes.iter_mut().zip(entries.iter()) {
            pool.add(voter, *entry);
        }
    }

    pub fn voters(&self) -> &ValidatorSet {
        &self.voters
    }

    pub fn lane(&self, lane: Lane) -> &VotePool<V> {
        &self.lanes[lane]
    }
}

// Both rounds of one lane.
#[derive(Clone, Copy)]
pub(super) struct LaneRounds<'a> {
    pub quorums: &'a Quorums,
    pub votes: &'a VotePool<Entry>,
    pub path_votes: &'a VotePool<PathEntry>,
    pub availability: &'a Availability,
}

impl LaneRounds<'_> {
    // the entry that 2f+1 Votes name
    pub fn matching_votes(&self) -> Option<Entry> {
        let agreement = self.votes.strong(self.quorums)?;
        Some(agreement.into_verdict())
    }

    // the roots that f+1 Votes name, with their voters
    pub fn candidates(&self) -> impl Iterator<Item = (ProposalId, ValidatorSet)> {
        let named = self.votes.weak(self.quorums);
        named.filter_map(|agreement| Some((agreement.verdict().pid()?, *agreement.voters())))
    }

    // Step 3; None while it depends on an unresolved root. deviation(P-tie): of
    // the decoded roots, the one with the most stake, then the lowest pid.
    pub fn path_entry(&self) -> Option<PathEntry> {
        if let Some(value) = self.matching_votes() {
            return Some(PathEntry::Fast(value));
        }
        let is_decoded = |pid| {
            let entry = Entry::Included(pid);
            self.availability.checked(entry) == Some(entry)
        };
        let decoded = self.candidates().filter(|(pid, _)| is_decoded(*pid));
        if let Some(root) = self.preferred(decoded) {
            return Some(PathEntry::Fallback(Entry::Included(root)));
        }
        let mut candidates = self.candidates();
        let all_failed = candidates.all(|(pid, _)| self.availability.is_resolved(&pid));
        all_failed.then_some(PathEntry::Fallback(Entry::Excluded))
    }

    // The value of the fast path: 2f+1 PathVotes with the same fast entry,
    // f+1 Votes behind a root, and its encoding checked.
    pub fn fast_value(&self) -> Option<Entry> {
        let agreement = self.path_votes.strong(self.quorums)?;
        let PathEntry::Fast(value) = agreement.into_verdict() else {
            return None;
        };
        if value.is_included() && !self.has_support(value) {
            return None;
        }
        self.availability.checked(value)
    }

    fn has_support(&self, value: Entry) -> bool {
        self.quorums.is_weak(&self.votes.voters_of(&value))
    }

    // Step 4: whether a received second-round entry counts
    fn accepts(&self, entry: PathEntry) -> bool {
        match entry {
            PathEntry::Fallback(_) => true,
            PathEntry::Fast(value) => {
                self.has_support(value) && self.availability.checked(value).is_some()
            }
        }
    }

    fn accepted(&self) -> impl Iterator<Item = (PathEntry, &ValidatorSet)> {
        let entries = self
            .path_votes
            .iter()
            .map(|(entry, voters)| (*entry, voters));
        entries.filter(|(entry, _)| self.accepts(*entry))
    }

    // Steps 4 and 5 with D-chorus-020. A clean set adopts no root that the largest
    // of its kind (one fast value and all fallback entries, or only those) does not.
    pub fn adopt(&self) -> Option<Entry> {
        let fallback: ValidatorSet = self
            .accepted()
            .filter(|(entry, _)| !entry.is_fast())
            .flat_map(|(_, voters)| voters.iter())
            .collect();

        let mut adoptable: Vec<Entry> = Vec::new();
        for (entry, voters) in self.accepted() {
            if let PathEntry::Fast(value) = entry
                && self.quorums.is_strong(&voters.union(&fallback))
            {
                adoptable.extend(self.availability.checked(value));
            }
        }
        if self.quorums.is_strong(&fallback) {
            let named = self.path_votes.weak(self.quorums);
            adoptable.extend(named.filter_map(|agreement| match agreement.verdict() {
                PathEntry::Fallback(value) => Some(*value),
                PathEntry::Fast(_) => None,
            }));
            adoptable.push(Entry::Excluded);
        }

        if adoptable.is_empty() {
            return None;
        }
        let roots = adoptable.into_iter().filter_map(Entry::pid);
        let root = self.preferred(roots.map(|pid| (pid, self.accepted_for(pid))));
        Some(Entry::from(root))
    }

    // who names the root in an accepted entry
    fn accepted_for(&self, pid: ProposalId) -> ValidatorSet {
        let accepted = self.accepted();
        let naming = accepted.filter(|(entry, _)| entry.value() == Entry::Included(pid));
        naming.flat_map(|(_, voters)| voters.iter()).collect()
    }

    // the most stake, then the lowest pid, whatever the order of arrival
    fn preferred(
        &self,
        roots: impl Iterator<Item = (ProposalId, ValidatorSet)>,
    ) -> Option<ProposalId> {
        let rank = |(pid, voters): &(ProposalId, ValidatorSet)| {
            (self.quorums.stake(voters), Reverse(*pid.as_bytes()))
        };
        roots.max_by_key(rank).map(|(pid, _)| pid)
    }
}

#[cfg(test)]
mod tests {
    use monad_mcp_common::stub::ValidatorData;
    use monad_pq_api::Slot;
    use monad_pq_test_util::{epoch_with_stakes, pid};

    use super::{
        super::test_util::{decoded, invalid},
        *,
    };

    const A: u8 = 1;
    const B: u8 = 2;
    const OUT: Entry = Entry::Excluded;

    fn root(byte: u8) -> Entry {
        Entry::Included(pid(byte))
    }

    fn fast(value: Entry) -> PathEntry {
        PathEntry::Fast(value)
    }

    fn fallback(value: Entry) -> PathEntry {
        PathEntry::Fallback(value)
    }

    struct Fixture {
        quorums: Quorums,
        votes: VotePool<Entry>,
        path_votes: VotePool<PathEntry>,
        availability: Availability,
    }

    fn pool<V: Copy + PartialEq>(votes: &[V]) -> VotePool<V> {
        let mut pool = VotePool::default();
        for (voter, vote) in votes.iter().enumerate() {
            pool.add(ValidatorIndex::new_unchecked(voter), *vote);
        }
        pool
    }

    // validator i has stakes[i], votes[i] and path_votes[i]
    fn fixture(stakes: &[u64], votes: &[Entry], path_votes: &[PathEntry]) -> Fixture {
        let epoch = epoch_with_stakes(stakes, 1);
        Fixture {
            quorums: Quorums::new(epoch.validators_at(Slot(0)).unwrap()),
            votes: pool(votes),
            path_votes: pool(path_votes),
            availability: Availability::default(),
        }
    }

    impl Fixture {
        fn decoded(mut self, byte: u8) -> Self {
            self.availability.ingest(decoded(pid(byte)), false);
            self
        }

        fn invalid(mut self, byte: u8) -> Self {
            self.availability.ingest(invalid(pid(byte)), false);
            self
        }

        fn lane(&self) -> LaneRounds<'_> {
            LaneRounds {
                quorums: &self.quorums,
                votes: &self.votes,
                path_votes: &self.path_votes,
                availability: &self.availability,
            }
        }
    }

    #[test]
    fn a_path_entry_is_fast_on_a_quorum_and_waits_for_a_candidate() {
        let path_entry = |votes: &[Entry]| fixture(&[1; 4], votes, &[]).lane().path_entry();
        // a fast entry does not wait for DA
        assert_eq!(path_entry(&[root(A); 3]), Some(fast(root(A))));
        assert_eq!(path_entry(&[OUT, root(A), OUT, OUT]), Some(fast(OUT)));
        assert_eq!(path_entry(&[root(A), OUT, OUT]), Some(fallback(OUT)));

        let votes = [root(A), root(A), OUT, OUT];
        assert_eq!(path_entry(&votes), None);
        let decoded = fixture(&[1; 4], &votes, &[]).decoded(A);
        assert_eq!(decoded.lane().path_entry(), Some(fallback(root(A))));
        let failed = fixture(&[1; 4], &votes, &[]).invalid(A);
        assert_eq!(failed.lane().path_entry(), Some(fallback(OUT)));
    }

    #[test]
    fn a_decoded_candidate_goes_before_its_rival() {
        let votes = [root(B), root(B), root(A), root(A)];
        let entry = |f: Fixture| f.lane().path_entry();
        let lane = || fixture(&[1; 4], &votes, &[]);
        assert_eq!(entry(lane().decoded(B)), Some(fallback(root(B))));
        assert_eq!(entry(lane().invalid(B)), None);
        assert_eq!(entry(lane().invalid(B).invalid(A)), Some(fallback(OUT)));
        // equal stake: the lower pid, though the other arrived first
        let both = lane().decoded(B).decoded(A);
        assert_eq!(entry(both), Some(fallback(root(A))));
        // more stake first
        let heavy = fixture(&[2, 2, 2, 1], &votes, &[]);
        assert_eq!(entry(heavy.decoded(A).decoded(B)), Some(fallback(root(B))));
    }

    #[test]
    fn the_fast_path_needs_path_votes_support_and_a_verdict() {
        let path = [fast(root(A)); 3];
        let value = |f: Fixture| f.lane().fast_value();
        let votes = [root(A), root(A)];
        assert_eq!(value(fixture(&[1; 4], &votes, &path)), None);
        let decoded = fixture(&[1; 4], &votes, &path).decoded(A);
        assert_eq!(value(decoded), Some(root(A)));
        let failed = fixture(&[1; 4], &votes, &path).invalid(A);
        assert_eq!(value(failed), Some(OUT));
        let unsupported = fixture(&[1; 4], &votes[..1], &path).decoded(A);
        assert_eq!(value(unsupported), None);
        let short = fixture(&[1; 4], &votes, &path[..2]).decoded(A);
        assert_eq!(value(short), None);
        // 2f+1 fast entries for ⊥ need nothing else
        assert_eq!(value(fixture(&[1; 4], &[], &[fast(OUT); 3])), Some(OUT));
        let slow = fixture(&[1; 4], &votes, &[fallback(root(A)); 4]).decoded(A);
        assert_eq!(value(slow), None);
    }

    #[test]
    fn a_fast_entry_is_accepted_with_support_and_a_verdict() {
        let lane = fixture(&[1; 4], &[root(A), root(A), root(B), OUT], &[]);
        assert!(!lane.lane().accepts(fast(root(A))));
        let lane = lane.decoded(A).decoded(B);
        assert!(lane.lane().accepts(fast(root(A))));
        assert!(!lane.lane().accepts(fast(root(B))));
        assert!(!lane.lane().accepts(fast(OUT)));
        assert!(lane.lane().accepts(fallback(root(9))));
        let excluded = fixture(&[1; 4], &[OUT, OUT], &[]);
        assert!(excluded.lane().accepts(fast(OUT)));
        // an invalid encoding is a verdict too
        let failed = fixture(&[1; 4], &[root(A), root(A)], &[]).invalid(A);
        assert!(failed.lane().accepts(fast(root(A))));
    }

    // D-chorus-020: {0, 1, 2} adopts ⊥ and {1, 2, 3} adopts A
    #[test]
    fn a_clean_set_that_adopts_a_root_is_preferred() {
        let votes = [OUT, root(A), root(A), OUT];
        let path = [
            fast(OUT),
            fallback(root(A)),
            fallback(root(A)),
            fallback(OUT),
        ];
        let lane = fixture(&[1; 4], &votes, &path);
        assert_eq!(lane.lane().adopt(), Some(root(A)));
        // a fast root, too, goes before a clean set around a fast ⊥
        let path = [fast(OUT), fast(root(A)), fallback(OUT), fallback(OUT)];
        let lane = fixture(&[1; 4], &votes, &path).decoded(A);
        assert_eq!(lane.lane().adopt(), Some(root(A)));
        let lane = fixture(&[1; 4], &votes, &path).invalid(A);
        assert_eq!(lane.lane().adopt(), Some(OUT));
        // without a verdict the fast root is not accepted
        let lane = fixture(&[1; 4], &votes, &path);
        assert_eq!(lane.lane().adopt(), Some(OUT));
    }

    // Fast(A) of a Byzantine validator, with no or one Vote for A
    #[test]
    fn an_unsupported_fast_root_is_not_adopted() {
        let path = [fast(root(A)), fallback(OUT), fallback(OUT), fallback(OUT)];
        for votes in [[OUT; 4], [root(A), OUT, OUT, OUT]] {
            let lane = fixture(&[1; 4], &votes, &path).decoded(A);
            assert_eq!(lane.lane().adopt(), Some(OUT));
        }
        let lane = fixture(&[1; 4], &[root(A), root(A), OUT, OUT], &path).decoded(A);
        assert_eq!(lane.lane().adopt(), Some(root(A)));
    }

    #[test]
    fn conflicting_fast_entries_make_no_clean_set() {
        let votes = [root(A), root(A), OUT, OUT];
        let path = [fast(root(A)), fast(root(A)), fast(OUT), fast(OUT)];
        let lane = fixture(&[1; 4], &votes, &path).decoded(A);
        assert_eq!(lane.lane().adopt(), None);
        let lane = fixture(&[1; 4], &votes, &[fallback(OUT); 2]);
        assert_eq!(lane.lane().adopt(), None);
    }

    // every value that some clean set adopts, read off the paper's rules one
    // set after the other
    fn adoptable_by_enumeration(
        stakes: &[u64],
        path_votes: &[PathEntry],
        lane: LaneRounds<'_>,
    ) -> Vec<Entry> {
        let total: u64 = stakes.iter().sum();
        let stake = |ids: &[usize]| ids.iter().map(|id| stakes[*id]).sum::<u64>();
        let mut values = Vec::new();
        for mask in 0u32..1 << path_votes.len() {
            let set: Vec<usize> = (0..path_votes.len())
                .filter(|id| mask & (1 << id) != 0 && lane.accepts(path_votes[*id]))
                .collect();
            let mut fasts = set.iter().filter(|id| path_votes[**id].is_fast());
            let first = fasts.next().map(|id| path_votes[*id].value());
            let is_clean = fasts.all(|id| Some(path_votes[*id].value()) == first);
            if stake(&set) <= 2 * total / 3 || !is_clean {
                continue;
            }
            if let Some(value) = first {
                values.extend(lane.availability.checked(value));
                continue;
            }
            // n > 3f+1 leaves room for two such roots in one set
            let is_backed = |value: &Entry| {
                let ids = set.iter().copied();
                let naming: Vec<usize> =
                    ids.filter(|id| path_votes[*id].value() == *value).collect();
                stake(&naming) > total / 3
            };
            let backed = [root(A), root(B)].into_iter().filter(is_backed);
            let before = values.len();
            values.extend(backed);
            if values.len() == before {
                values.push(OUT);
            }
        }
        values
    }

    #[test]
    fn adoption_agrees_with_an_enumeration_of_all_clean_sets() {
        let entries = [
            fast(OUT),
            fast(root(A)),
            fast(root(B)),
            fallback(OUT),
            fallback(root(A)),
            fallback(root(B)),
        ];
        let cases: [(&[u64], &[Entry]); 4] = [
            (&[1; 4], &[root(A), root(A), OUT, OUT]),
            (&[1; 5], &[root(A), root(A), root(B), root(B), OUT]),
            (&[3, 2, 2, 1, 1], &[root(A), OUT, OUT, root(B), root(B)]),
            (&[4, 1, 1, 1, 1], &[root(B), root(A), root(A), root(A), OUT]),
        ];
        let (mut roots, mut excluded, mut none) = (0, 0, 0);
        for (stakes, votes) in cases {
            for code in 0..entries.len().pow(stakes.len() as u32) {
                let digit = |i: usize| code / entries.len().pow(i as u32) % entries.len();
                let path: Vec<PathEntry> = (0..stakes.len()).map(|i| entries[digit(i)]).collect();
                let lane = fixture(stakes, votes, &path).decoded(A).invalid(B);
                let adopted = lane.lane().adopt();
                let possible = adoptable_by_enumeration(stakes, &path, lane.lane());
                match adopted {
                    None => {
                        assert!(possible.is_empty(), "{path:?}");
                        none += 1;
                    }
                    Some(value) => {
                        assert!(possible.contains(&value), "{path:?}: {value:?}");
                        let has_root = possible.iter().any(|value| value.is_included());
                        assert_eq!(value.is_included(), has_root, "{path:?}");
                        roots += usize::from(has_root);
                        excluded += usize::from(!has_root);
                    }
                }
            }
        }
        assert!(roots > 100 && excluded > 100 && none > 100);
    }

    #[test]
    fn adoption_does_not_depend_on_the_order_of_arrival() {
        // two fallback roots with f+1 each: by stake a tie is possible
        let path = [fallback(root(B)), fallback(root(A)), fallback(OUT)];
        let lane = fixture(&[2, 2, 1], &[], &path);
        assert_eq!(lane.lane().adopt(), Some(root(A)));
        let heavier = fixture(&[4, 3, 1], &[], &path);
        assert_eq!(heavier.lane().adopt(), Some(root(B)));
    }

    #[test]
    fn a_round_counts_the_first_vector_of_a_validator() {
        let stakes = [1; 4];
        let quorums = Quorums::new(ValidatorData::dummy(stakes.len() as u64).into());
        let mut round = Round::new(2);
        let voter = ValidatorIndex::new_unchecked(1);
        let first = Lanes::from_vec(vec![root(A), OUT]).unwrap();
        round.add(voter, &first);
        round.add(voter, &Lanes::from_vec(vec![OUT, OUT]).unwrap());
        let lane = |j| round.lane(Lane::new_unchecked(j));
        assert_eq!(lane(0).voters_of(&root(A)).len(), 1);
        assert!(lane(0).voters_of(&OUT).is_empty());
        assert_eq!(lane(1).voters_of(&OUT).len(), 1);
        assert!(!quorums.is_weak(round.voters()));
    }
}
