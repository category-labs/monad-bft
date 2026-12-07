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

//! The receiver state of range messages (design §7.3): per validator a few
//! range votes and range commits, and a few certificates of each kind,
//! whatever the length of a stall. Coverage is computed per range, not per
//! slot.

use std::collections::BTreeMap;

use monad_mcp_common::spec::{Stake as _, ValidatorData as _};

use super::{
    slot::range::{RangeCommitMsg, RangeCommitQc, RangeFastBlock, RangeVoteMsg},
    types::{Slot, SlotRange, ValidatorData, ValidatorIndex, ValidatorSet},
};

/// Range votes and range commits kept per validator (`K`).
pub const RANGES_PER_VALIDATOR: usize = 4;
/// Certificates kept per kind.
pub const CERTIFICATES_PER_KIND: usize = 4;

pub trait Ranged {
    fn range(&self) -> SlotRange;
}

impl Ranged for RangeVoteMsg {
    fn range(&self) -> SlotRange {
        self.range()
    }
}

impl Ranged for RangeCommitMsg {
    fn range(&self) -> SlotRange {
        self.range()
    }
}

impl Ranged for RangeFastBlock {
    fn range(&self) -> SlotRange {
        self.range()
    }
}

impl Ranged for RangeCommitQc {
    fn range(&self) -> SlotRange {
        self.range()
    }
}

impl Ranged for SlotRange {
    fn range(&self) -> SlotRange {
        *self
    }
}

/// A set of slots as disjoint, non-adjacent runs. Small: the runs come from
/// the gate's declines and the ranges kept, not from single slots.
#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct SlotRanges {
    // start -> end
    runs: BTreeMap<Slot, Slot>,
}

impl SlotRanges {
    pub fn contains(&self, slot: Slot) -> bool {
        self.runs
            .range(..=slot)
            .next_back()
            .is_some_and(|(_, end)| slot < *end)
    }

    pub fn contains_range(&self, range: SlotRange) -> bool {
        self.runs
            .range(..=range.start())
            .next_back()
            .is_some_and(|(_, end)| range.end() <= *end)
    }

    pub fn insert(&mut self, range: SlotRange) {
        let (mut start, mut end) = (range.start(), range.end());
        // runs that touch or overlap [start, end) merge into it
        if let Some((s, e)) = self.runs.range(..=start).next_back()
            && *e >= start
        {
            start = *s;
            end = end.max(*e);
        }
        let touching: Vec<Slot> = self.runs.range(start..=end).map(|(s, _)| *s).collect();
        for s in touching {
            let e = self.runs.remove(&s).expect("listed");
            end = end.max(e);
        }
        self.runs.insert(start, end);
    }

    pub fn insert_slot(&mut self, slot: Slot) {
        if let Some(range) = slot
            .checked_next()
            .and_then(|end| SlotRange::new(slot, end))
        {
            self.insert(range);
        }
    }

    /// Drops every slot below `cap`.
    pub fn prune(&mut self, cap: Slot) {
        let mut kept = self.runs.split_off(&cap);
        if let Some((_, end)) = self.runs.pop_last()
            && end > cap
        {
            kept.insert(cap, end);
        }
        self.runs = kept;
    }

    pub fn iter(&self) -> impl Iterator<Item = SlotRange> + '_ {
        self.runs
            .iter()
            .filter_map(|(start, end)| SlotRange::new(*start, *end))
    }

    /// The parts of `range` in the set, in order.
    pub fn intersect(&self, range: SlotRange) -> Vec<SlotRange> {
        let first = self
            .runs
            .range(..=range.start())
            .next_back()
            .map_or(range.start(), |(start, _)| *start);
        self.runs
            .range(first..range.end())
            .filter_map(|(start, end)| {
                SlotRange::new((*start).max(range.start()), (*end).min(range.end()))
            })
            .collect()
    }

    /// The parts of `range` not in the set, in order.
    pub fn subtract_from(&self, range: SlotRange) -> Vec<SlotRange> {
        let mut out = Vec::new();
        let mut at = range.start();
        for part in self.intersect(range) {
            if let Some(gap) = SlotRange::new(at, part.start()) {
                out.push(gap);
            }
            at = part.end();
        }
        if let Some(gap) = SlotRange::new(at, range.end()) {
            out.push(gap);
        }
        out
    }

    pub fn last(&self) -> Option<SlotRange> {
        let (start, end) = self.runs.last_key_value()?;
        SlotRange::new(*start, *end)
    }

    pub fn len(&self) -> usize {
        self.runs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }
}

// Which of a full set of ranges goes: the one starting furthest from the
// cap, of those the shortest. The ranges near the cap are the ones the
// finalized prefix waits on, and the cap passing them makes room for the
// next; a sender's newer runs come back with its resend. A Byzantine
// sender crowds out only its own ranges, and of certificates only with
// valid ones, which a range containing them displaces.
fn eviction_key(range: SlotRange) -> (Slot, std::cmp::Reverse<Slot>) {
    (range.start(), std::cmp::Reverse(range.end()))
}

// Whether `range` would be kept beside `kept`, at most `limit` of them:
// not held by one of them, and, with those it holds dropped, not the one
// to go. Checked before a signature is.
fn keeps<M: Ranged>(kept: &[M], range: SlotRange, cap: Slot, limit: usize) -> bool {
    if range.end() <= cap || kept.iter().any(|held| held.range().contains_range(&range)) {
        return false;
    }
    let mut remaining = kept
        .iter()
        .map(Ranged::range)
        .filter(|held| !range.contains_range(held));
    if remaining.clone().count() < limit {
        return true;
    }
    remaining.any(|held| eviction_key(held) > eviction_key(range))
}

// Keeps `message` in `kept` if `keeps` admits it, evicting as it says.
fn keep<M: Ranged>(kept: &mut Vec<M>, message: M, cap: Slot, limit: usize) -> bool {
    let range = message.range();
    if !keeps(kept, range, cap, limit) {
        return false;
    }
    kept.retain(|held| !range.contains_range(&held.range()));
    kept.push(message);
    if kept.len() > limit {
        let evicted = (0..kept.len())
            .max_by_key(|i| eviction_key(kept[*i].range()))
            .expect("not empty");
        kept.swap_remove(evicted);
    }
    true
}

/// Range messages of one kind, at most [`RANGES_PER_VALIDATOR`] per
/// validator, each ending above the cap; when full, the one starting
/// furthest from the cap goes. A range contained in another of the same
/// validator adds nothing: a `⊥` said twice is one vote.
///
/// TODO: keyed by the validator index of the range's epoch; a store that
/// spans an epoch boundary must be split per epoch, or keyed by node.
pub struct SignedRanges<M> {
    by: BTreeMap<ValidatorIndex, Vec<M>>,
}

impl<M> Default for SignedRanges<M> {
    fn default() -> Self {
        Self {
            by: BTreeMap::new(),
        }
    }
}

/// A run of slots that a strong quorum covers, each signer by one range
/// that holds the whole run.
pub struct Segment<'a, M> {
    pub range: SlotRange,
    pub signers: Vec<(ValidatorIndex, &'a M)>,
}

impl<M: Ranged> SignedRanges<M> {
    /// Whether a message of `voter` over `range` would be kept: checked
    /// before its signature is.
    pub fn admits(&self, voter: ValidatorIndex, range: SlotRange, cap: Slot) -> bool {
        let kept = self.by.get(&voter).map(Vec::as_slice).unwrap_or_default();
        keeps(kept, range, cap, RANGES_PER_VALIDATOR)
    }

    /// Keeps a verified message the store admits. Returns whether it is
    /// kept.
    pub fn insert(&mut self, voter: ValidatorIndex, message: M, cap: Slot) -> bool {
        let kept = self.by.entry(voter).or_default();
        let kept_it = keep(kept, message, cap, RANGES_PER_VALIDATOR);
        if kept.is_empty() {
            self.by.remove(&voter);
        }
        kept_it
    }

    pub fn prune(&mut self, cap: Slot) {
        for kept in self.by.values_mut() {
            kept.retain(|held| held.range().end() > cap);
        }
        self.by.retain(|_, kept| !kept.is_empty());
    }

    pub fn len(&self) -> usize {
        self.by.values().map(Vec::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.by.is_empty()
    }

    /// Of each validator, the kept message containing `slot` that reaches
    /// furthest.
    pub fn containing(&self, slot: Slot) -> impl Iterator<Item = (ValidatorIndex, &M)> {
        self.by.iter().filter_map(move |(voter, kept)| {
            let holding = kept.iter().filter(|held| held.range().contains(slot));
            let furthest = holding.max_by_key(|held| held.range().end())?;
            Some((*voter, furthest))
        })
    }

    pub fn of(&self, voter: ValidatorIndex) -> impl Iterator<Item = &M> {
        self.by.get(&voter).into_iter().flatten()
    }

    /// The run of slots from `slot` on that a strong quorum covers with
    /// ranges each holding the whole run: the validators whose ranges reach
    /// furthest, until their stake is a strong quorum. None if `slot` is
    /// not covered.
    pub fn segment_at(&self, slot: Slot, validator_data: &ValidatorData) -> Option<Segment<'_, M>> {
        let mut candidates: Vec<(ValidatorIndex, &M)> = self.containing(slot).collect();
        candidates.sort_by_key(|(voter, held)| (std::cmp::Reverse(held.range().end()), *voter));
        let threshold = validator_data.total_stake().supermajority_threshold();
        let mut signers = ValidatorSet::new();
        for (count, (voter, _)) in candidates.iter().enumerate() {
            if voter.get() >= validator_data.len() {
                continue;
            }
            signers.insert(*voter);
            if validator_data.sum_stake(&signers) > threshold {
                let chosen = &candidates[..=count];
                let end = chosen.last().expect("not empty").1.range().end();
                let start = chosen
                    .iter()
                    .map(|(_, held)| held.range().start())
                    .max()
                    .expect("not empty");
                let range = SlotRange::new(start, end).expect("every range holds slot");
                let signers = chosen
                    .iter()
                    .filter(|(voter, _)| voter.get() < validator_data.len())
                    .copied()
                    .collect();
                return Some(Segment { range, signers });
            }
        }
        None
    }

    /// The covered runs of `within`, in order. Coverage only grows at the
    /// start of a range, so a slot that is not covered skips to the next
    /// start.
    pub fn segments(
        &self,
        within: SlotRange,
        validator_data: impl Fn(Slot) -> Option<std::sync::Arc<ValidatorData>>,
    ) -> Vec<Segment<'_, M>> {
        let mut out = Vec::new();
        let mut at = within.start();
        while at < within.end() {
            let Some(validators) = validator_data(at) else {
                break;
            };
            match self.segment_at(at, &validators) {
                Some(segment) => {
                    at = segment.range.end();
                    out.push(segment);
                }
                None => {
                    let next = self
                        .by
                        .values()
                        .flatten()
                        .map(|held| held.range().start())
                        .filter(|start| *start > at)
                        .min();
                    match next {
                        Some(next) => at = next,
                        None => break,
                    }
                }
            }
        }
        out
    }
}

/// Received certificates of one kind, at most [`CERTIFICATES_PER_KIND`];
/// when full, the one starting furthest from the cap goes.
pub struct Certificates<M> {
    kept: Vec<M>,
}

impl<M> Default for Certificates<M> {
    fn default() -> Self {
        Self { kept: Vec::new() }
    }
}

impl<M: Ranged> Certificates<M> {
    pub fn admits(&self, range: SlotRange, cap: Slot) -> bool {
        keeps(&self.kept, range, cap, CERTIFICATES_PER_KIND)
    }

    /// Keeps a verified certificate the store admits. Returns whether it is
    /// kept.
    pub fn insert(&mut self, certificate: M, cap: Slot) -> bool {
        keep(&mut self.kept, certificate, cap, CERTIFICATES_PER_KIND)
    }

    pub fn prune(&mut self, cap: Slot) {
        self.kept.retain(|held| held.range().end() > cap);
    }

    pub fn containing(&self, slot: Slot) -> impl Iterator<Item = &M> {
        self.kept
            .iter()
            .filter(move |held| held.range().contains(slot))
    }

    pub fn iter(&self) -> impl Iterator<Item = &M> {
        self.kept.iter()
    }

    pub fn len(&self) -> usize {
        self.kept.len()
    }

    pub fn is_empty(&self) -> bool {
        self.kept.is_empty()
    }
}

/// The range messages a validator keeps, beside its slot instances.
#[derive(Default)]
pub struct RangeStore {
    pub votes: SignedRanges<RangeVoteMsg>,
    pub commits: SignedRanges<RangeCommitMsg>,
    pub fast_blocks: Certificates<RangeFastBlock>,
    pub commit_qcs: Certificates<RangeCommitQc>,
}

impl RangeStore {
    pub fn prune(&mut self, cap: Slot) {
        self.votes.prune(cap);
        self.commits.prune(cap);
        self.fast_blocks.prune(cap);
        self.commit_qcs.prune(cap);
    }

    /// Messages kept, of all kinds.
    pub fn len(&self) -> usize {
        self.votes.len() + self.commits.len() + self.fast_blocks.len() + self.commit_qcs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {

    use super::{
        super::{
            test_utils::dummy_index,
            types::{KeyPair, NodeId},
        },
        *,
    };

    fn range(start: u64, end: u64) -> SlotRange {
        SlotRange::new(Slot(start), Slot(end)).unwrap()
    }

    fn vote(id: u64, start: u64, end: u64) -> RangeVoteMsg {
        RangeVoteMsg::new_signed(range(start, end), &KeyPair::dummy(id))
    }

    fn index(id: u64) -> ValidatorIndex {
        dummy_index(NodeId::dummy(id))
    }

    #[test]
    fn slot_ranges_merge_and_prune() {
        let mut set = SlotRanges::default();
        set.insert(range(5, 8));
        set.insert(range(10, 12));
        set.insert_slot(Slot(8));
        assert_eq!(set.iter().collect::<Vec<_>>(), [range(5, 9), range(10, 12)]);
        set.insert_slot(Slot(9));
        assert_eq!(set.iter().collect::<Vec<_>>(), [range(5, 12)]);
        assert!(set.contains(Slot(11)) && !set.contains(Slot(12)));
        assert!(set.contains_range(range(6, 12)));
        set.insert(range(20, 30));
        assert_eq!(set.intersect(range(10, 25)), [range(10, 12), range(20, 25)]);
        assert_eq!(
            set.subtract_from(range(0, 25)),
            [range(0, 5), range(12, 20)]
        );
        set.prune(Slot(7));
        assert_eq!(
            set.iter().collect::<Vec<_>>(),
            [range(7, 12), range(20, 30)]
        );
        set.prune(Slot(40));
        assert!(set.is_empty());
    }

    #[test]
    fn a_validator_keeps_at_most_k_ranges_above_the_cap() {
        let mut votes = SignedRanges::default();
        let voter = index(1);
        // contained in a kept one: dropped; containing: replaces
        assert!(votes.insert(voter, vote(1, 10, 20), Slot(0)));
        assert!(!votes.admits(voter, range(12, 15), Slot(0)));
        assert!(votes.insert(voter, vote(1, 10, 25), Slot(0)));
        assert_eq!(votes.len(), 1);

        // disjoint ranges: those nearest the cap stay; one further on is
        // not admitted, one nearer displaces the furthest
        for start in 0..6 {
            let start = 100 + 10 * start;
            votes.insert(voter, vote(1, start, start + 1), Slot(0));
        }
        assert_eq!(votes.len(), RANGES_PER_VALIDATOR);
        let starts = |votes: &SignedRanges<RangeVoteMsg>| -> Vec<u64> {
            let mut starts: Vec<_> = votes
                .of(voter)
                .map(|held| held.range().start().get())
                .collect();
            starts.sort();
            starts
        };
        assert_eq!(starts(&votes), [10, 100, 110, 120]);
        assert!(!votes.admits(voter, range(200, 201), Slot(0)));
        assert!(votes.insert(voter, vote(1, 50, 51), Slot(0)));
        assert_eq!(starts(&votes), [10, 50, 100, 110]);

        // below the cap: not kept, and pruned
        assert!(!votes.admits(voter, range(0, 5), Slot(5)));
        votes.prune(Slot(101));
        assert_eq!(starts(&votes), [110]);
    }

    #[test]
    fn segments_are_runs_a_quorum_holds_whole() {
        let validators = std::sync::Arc::new(ValidatorData::dummy(4));
        let mut votes = SignedRanges::default();
        for (id, start, end) in [(0, 0, 10), (1, 0, 4), (2, 2, 10), (3, 4, 7)] {
            votes.insert(index(id), vote(id, start, end), Slot(0));
        }
        // 2..4 by 0, 1, 2; 4..7 by 0, 2, 3; nothing past 7 or before 2
        let segments = votes.segments(range(0, 12), |_| Some(validators.clone()));
        let runs: Vec<_> = segments.iter().map(|segment| segment.range).collect();
        assert_eq!(runs, [range(2, 4), range(4, 7)]);
        for segment in &segments {
            assert!(
                segment
                    .signers
                    .iter()
                    .all(|(_, held)| held.range().contains_range(&segment.range))
            );
        }
    }

    #[test]
    fn certificates_are_bounded_per_kind() {
        let mut certificates = Certificates::default();
        for start in 0..10 {
            certificates.insert(range(start * 10, start * 10 + 5), Slot(0));
        }
        // the four nearest the cap stay, whatever came after
        assert_eq!(certificates.len(), CERTIFICATES_PER_KIND);
        assert!(!certificates.admits(range(91, 93), Slot(0)));
        assert!(certificates.admits(range(6, 7), Slot(0)));
        // one holding some of them makes room
        assert!(certificates.insert(range(0, 100), Slot(0)));
        assert_eq!(certificates.len(), 1);
        certificates.prune(Slot(100));
        assert!(certificates.is_empty());
    }
}
