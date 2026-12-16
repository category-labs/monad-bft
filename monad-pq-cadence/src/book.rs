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

//! The decline book: the state of the slots a validator has declined and
//! not opened, kept as interval sets so that a stall of any length costs a
//! constant amount of memory and work (docs/pq-fixed-schedule.md §4).
//!
//! Per validator `v`, for the slots at or above the cap:
//! - `V[v]`: `v` cast the all-⊥ vote (in a range, or per slot);
//! - `P[v]`: `v` cast the all-fast-⊥ path vote;
//! - `F[v]`: `v` sent `Finalized` of the empty metablock;
//!
//! and a sparse tally of the non-empty `Finalized` per slot. The own sets
//! hold the validator's own messages of these kinds: those of the slots it
//! declined, and those its opened slots cast at or after their deadline.
//!
//! For a slot that is declined, not opened, not halted and without an
//! instance, these are all the steps of Alg. 1 a validator may take:
//! 1. a quorum in `V` ⟹ the own all-fast-⊥ path vote (into `P[me]`);
//! 2. a quorum in `P` ⟹ finalize the empty metablock on the fast path
//!    (into `F[me]`);
//! 3. the halting gadget: f+1 matching `Finalized` ⟹ finalize that
//!    metablock (empty: into `F[me]`; non-empty: an instance takes over),
//!    a quorum ⟹ halt.
//!
//! Thresholds weigh stake as the slot instances do (P-quorum). The book
//! verifies nothing: the caller checks a signature only after `admits`
//! says the message would add something.

use std::{collections::BTreeMap, ops::Range, sync::Arc};

use monad_mcp_common::{
    spec::{Stake as _, ValidatorData as _},
    stub::ValidatorData,
};
use monad_pq_api::{Metablock, ValidatorIndex, ValidatorSet};

use super::{
    interval::{IntervalSet, weighted_cover},
    message::RangeKind,
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct BookLimits {
    /// Runs kept per sender and kind; beyond it the highest run is dropped.
    pub runs_per_sender: usize,
    /// Non-empty `Finalized` kept per sender.
    pub finalized_per_sender: usize,
    /// Non-empty `Finalized` are kept for `[cap, cap + window)` only.
    pub window: u64,
}

impl Default for BookLimits {
    fn default() -> Self {
        Self {
            runs_per_sender: 8,
            finalized_per_sender: 2_048,
            window: 1_024,
        }
    }
}

/// The validator's own messages of the empty outcome and what it decided
/// without an instance. This is what Cadence persists of the book: a
/// restarted validator must not vote again in a slot it declined.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub struct OwnRanges {
    /// all-⊥ votes: declined slots, and opened slots that voted ⊥ at or
    /// after the deadline
    pub votes: IntervalSet,
    /// all-fast-⊥ path votes
    pub path_votes: IntervalSet,
    /// `Finalized` of the empty metablock
    pub finalized: IntervalSet,
    /// of `finalized`, the slots the book finalized on the fast path
    pub fast: IntervalSet,
    /// the slots that halted without an instance
    pub halted: IntervalSet,
}

impl OwnRanges {
    pub fn of(&self, kind: RangeKind) -> &IntervalSet {
        match kind {
            RangeKind::Vote => &self.votes,
            RangeKind::PathVote => &self.path_votes,
            RangeKind::Finalized => &self.finalized,
        }
    }

    // A run that reaches the floor or above stays whole: the range message
    // that carries it keeps its start, and so its place in the repeater.
    fn trim(&mut self, floor: u64) {
        for set in [&mut self.votes, &mut self.path_votes, &mut self.finalized] {
            let below: Vec<Range<u64>> = set.iter().take_while(|run| run.end <= floor).collect();
            for run in below {
                set.remove(run);
            }
        }
        self.fast.trim_below(floor);
        self.halted.trim_below(floor);
    }
}

/// The slots the rules may act on, as the gate and the runtime see them.
#[derive(Clone, Debug)]
pub struct Regions {
    /// Declined at the deadline and not opened.
    pub declined: Range<u64>,
    /// Halted or with an instance: the book does not act on these.
    pub excluded: IntervalSet,
}

/// What one evaluation decided; the own sets already include it.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub struct BookStep {
    /// Rule 1: new own all-fast-⊥ path votes.
    pub path_votes: IntervalSet,
    /// Rule 2: finalized empty on the fast path.
    pub fast: IntervalSet,
    /// Rule 3: finalized empty through the gadget.
    pub gadget: IntervalSet,
    /// Rule 3: halted (empty).
    pub halts: IntervalSet,
    /// Rule 3: f+1 matching non-empty `Finalized`; the caller materializes
    /// an instance.
    pub materialize: Vec<(u64, Metablock)>,
}

impl BookStep {
    pub fn is_empty(&self) -> bool {
        self.path_votes.is_empty()
            && self.fast.is_empty()
            && self.gadget.is_empty()
            && self.halts.is_empty()
            && self.materialize.is_empty()
    }
}

/// The other validators' entries of one slot, to seed an instance.
#[derive(Clone, Default, Debug)]
pub struct SlotEntries {
    pub votes: Vec<ValidatorIndex>,
    pub path_votes: Vec<ValidatorIndex>,
    pub finalized_empty: Vec<ValidatorIndex>,
    pub finalized: Vec<(ValidatorIndex, Metablock)>,
}

pub struct DeclineBook {
    validators: Arc<ValidatorData>,
    me: ValidatorIndex,
    limits: BookLimits,
    cap: u64,
    // per validator index; the own entry stays empty
    votes: Vec<IntervalSet>,
    path_votes: Vec<IntervalSet>,
    finalized: Vec<IntervalSet>,
    // non-empty Finalized: slot → sender → metablock, the first of a sender
    nonempty: BTreeMap<u64, BTreeMap<ValidatorIndex, Metablock>>,
    nonempty_per_sender: Vec<usize>,
    // slot → a metablock with f+1 of the stake behind it
    weak_reached: BTreeMap<u64, Metablock>,
    own: OwnRanges,
    // slots handed to an instance by rule 3
    materialized: IntervalSet,
}

impl DeclineBook {
    pub fn new(
        validators: Arc<ValidatorData>,
        me: ValidatorIndex,
        limits: BookLimits,
        cap: u64,
        own: OwnRanges,
    ) -> Self {
        let n = validators.len();
        Self {
            validators,
            me,
            limits,
            cap,
            votes: vec![IntervalSet::new(); n],
            path_votes: vec![IntervalSet::new(); n],
            finalized: vec![IntervalSet::new(); n],
            nonempty: BTreeMap::new(),
            nonempty_per_sender: vec![0; n],
            weak_reached: BTreeMap::new(),
            own,
            materialized: IntervalSet::new(),
        }
    }

    pub fn cap(&self) -> u64 {
        self.cap
    }

    pub fn own(&self) -> &OwnRanges {
        &self.own
    }

    /// Whether the own sets hold something the agreed cap `floor` lets go.
    pub fn own_below(&self, floor: u64) -> bool {
        let done = |set: &IntervalSet| set.iter().next().is_some_and(|run| run.end <= floor);
        let own = &self.own;
        [&own.votes, &own.path_votes, &own.finalized]
            .into_iter()
            .any(done)
            || [&own.fast, &own.halted]
                .into_iter()
                .any(|set| set.first().is_some_and(|first| first < floor))
    }

    fn index(&self, sender: ValidatorIndex) -> Option<usize> {
        let index = sender.get();
        (sender != self.me && index < self.validators.len()).then_some(index)
    }

    fn weight(&self, index: usize) -> u64 {
        self.validators
            .stake(ValidatorIndex::new_unchecked(index))
            .amount()
    }

    // "2f+1": more than this much stake
    fn quorum(&self) -> u64 {
        self.validators
            .total_stake()
            .supermajority_threshold()
            .amount()
    }

    // "f+1": more than this much stake
    fn small(&self) -> u64 {
        self.validators.total_stake().honest_threshold().amount()
    }

    fn sets(&self, kind: RangeKind) -> &[IntervalSet] {
        match kind {
            RangeKind::Vote => &self.votes,
            RangeKind::PathVote => &self.path_votes,
            RangeKind::Finalized => &self.finalized,
        }
    }

    fn sets_mut(&mut self, kind: RangeKind) -> &mut [IntervalSet] {
        match kind {
            RangeKind::Vote => &mut self.votes,
            RangeKind::PathVote => &mut self.path_votes,
            RangeKind::Finalized => &mut self.finalized,
        }
    }

    /// `range` clipped to `[cap, horizon)`: what the book keeps of a range.
    pub fn clip(&self, range: Range<u64>, horizon: u64) -> Option<Range<u64>> {
        let clipped = range.start.max(self.cap)..range.end.min(horizon);
        (!clipped.is_empty()).then_some(clipped)
    }

    /// Whether a message of `kind` from `sender` covering `clipped` (see
    /// [`Self::clip`]) would add anything. Messages of the validator itself
    /// are never admitted: the own sets hold them.
    pub fn admits(&self, sender: ValidatorIndex, kind: RangeKind, clipped: &Range<u64>) -> bool {
        self.index(sender)
            .is_some_and(|i| self.sets(kind)[i].admits(clipped, self.limits.runs_per_sender))
    }

    /// Records a message of `kind` from `sender` for `clipped`: an all-⊥
    /// vote, an all-fast-⊥ path vote or `Finalized(empty)`, verified by the
    /// caller where it is signed.
    pub fn insert(&mut self, sender: ValidatorIndex, kind: RangeKind, clipped: Range<u64>) -> bool {
        let limit = self.limits.runs_per_sender;
        let Some(i) = self.index(sender) else {
            return false;
        };
        if kind != RangeKind::Finalized {
            return self.sets_mut(kind)[i].insert_bounded(clipped, limit);
        }
        // one Finalized per sender and slot, the first kept: the empty one
        // does not cover a slot the sender finalized with roots before
        let taken: Vec<u64> = self
            .nonempty
            .range(clipped.clone())
            .filter(|(_, senders)| senders.contains_key(&sender))
            .map(|(slot, _)| *slot)
            .collect();
        let mut changed = false;
        let mut start = clipped.start;
        for slot in taken.into_iter().chain([clipped.end]) {
            if start < slot {
                changed |= self.finalized[i].insert_bounded(start..slot, limit);
            }
            start = slot.saturating_add(1);
        }
        changed
    }

    /// Whether the book holds a message of `kind` from `sender` for `slot`.
    pub fn holds(&self, sender: ValidatorIndex, kind: RangeKind, slot: u64) -> bool {
        self.index(sender)
            .is_some_and(|i| self.sets(kind)[i].contains(slot))
    }

    /// Records a non-empty `Finalized` of `sender` for `slot`: one per
    /// sender and slot, the first kept, within `[cap, cap + window)`.
    /// Beyond the per-sender limit the sender's highest slot is dropped.
    pub fn insert_finalized(
        &mut self,
        sender: ValidatorIndex,
        slot: u64,
        metablock: Metablock,
    ) -> bool {
        let Some(i) = self.index(sender) else {
            return false;
        };
        if slot < self.cap || slot >= self.cap.saturating_add(self.limits.window) {
            return false;
        }
        // the first Finalized of a sender is kept: it sent the empty one
        if self.finalized[i].contains(slot) {
            return false;
        }
        let senders = self.nonempty.entry(slot).or_default();
        if senders.contains_key(&sender) {
            return false;
        }
        senders.insert(sender, metablock);
        self.nonempty_per_sender[i] += 1;
        self.retally(slot);
        if self.nonempty_per_sender[i] > self.limits.finalized_per_sender {
            let highest = self
                .nonempty
                .iter()
                .rev()
                .find(|(_, senders)| senders.contains_key(&sender))
                .map(|(slot, _)| *slot)
                .expect("the sender has entries");
            self.remove_nonempty(highest, sender);
            return highest != slot;
        }
        true
    }

    fn remove_nonempty(&mut self, slot: u64, sender: ValidatorIndex) {
        let Some(senders) = self.nonempty.get_mut(&slot) else {
            return;
        };
        if senders.remove(&sender).is_none() {
            return;
        }
        self.nonempty_per_sender[sender.get()] -= 1;
        if senders.is_empty() {
            self.nonempty.remove(&slot);
        }
        self.retally(slot);
    }

    // one slot's tally, on a change of that slot only; a metablock that
    // reached f+1 stays the slot's unless it lost its senders
    fn retally(&mut self, slot: u64) {
        let mut tally: Vec<(&Metablock, ValidatorSet)> = Vec::new();
        for (sender, metablock) in self.nonempty.get(&slot).into_iter().flatten() {
            match tally.iter_mut().find(|(seen, _)| *seen == metablock) {
                Some((_, senders)) => {
                    senders.insert(*sender);
                }
                None => tally.push((metablock, ValidatorSet::from_iter([*sender]))),
            }
        }
        let small = self.small();
        let weak = |metablock: &Metablock| {
            tally
                .iter()
                .any(|(seen, senders)| *seen == metablock && self.stake(senders) > small)
        };
        if self.weak_reached.get(&slot).is_some_and(weak) {
            return;
        }
        let reached = tally
            .iter()
            .find(|(_, senders)| self.stake(senders) > small)
            .map(|(metablock, _)| (*metablock).clone());
        match reached {
            Some(metablock) => self.weak_reached.insert(slot, metablock),
            None => self.weak_reached.remove(&slot),
        };
    }

    fn stake(&self, senders: &ValidatorSet) -> u64 {
        self.validators.sum_stake(senders).amount()
    }

    /// Own messages of `kind` for `slots`: the all-⊥ votes of declined
    /// slots, and what the instances of opened slots cast in ranges.
    /// Returns the slots that are new.
    pub fn add_own(&mut self, kind: RangeKind, slots: &IntervalSet) -> IntervalSet {
        let set = match kind {
            RangeKind::Vote => &mut self.own.votes,
            RangeKind::PathVote => &mut self.own.path_votes,
            RangeKind::Finalized => &mut self.own.finalized,
        };
        let new = slots.difference(set);
        for run in new.iter() {
            set.insert(run);
        }
        new
    }

    /// Applies the rules to a fixpoint over `regions`.
    pub fn evaluate(&mut self, regions: &Regions) -> BookStep {
        let mut out = BookStep::default();
        let excluded = regions
            .excluded
            .union(&self.own.halted)
            .union(&self.materialized);
        let declined = regions.declined.start.max(self.cap)..regions.declined.end;
        let mut active = IntervalSet::from_range(declined).difference(&excluded);
        let Some(bounds) = active.first().zip(active.last()) else {
            return out;
        };
        let bounds = bounds.0..bounds.1.saturating_add(1);
        loop {
            let mut changed = false;

            // rule 1
            let path = self
                .cover(RangeKind::Vote, self.quorum(), &bounds)
                .intersection(&active)
                .difference(&self.own.path_votes);
            if !path.is_empty() {
                self.add_own(RangeKind::PathVote, &path);
                out.path_votes = out.path_votes.union(&path);
                changed = true;
            }

            // rule 2
            let fast = self
                .cover(RangeKind::PathVote, self.quorum(), &bounds)
                .intersection(&active)
                .difference(&self.own.finalized);
            if !fast.is_empty() {
                self.own.fast = self.own.fast.union(&fast);
                self.add_own(RangeKind::Finalized, &fast);
                out.fast = out.fast.union(&fast);
                changed = true;
            }

            // rule 3, empty
            let gadget = self
                .cover(RangeKind::Finalized, self.small(), &bounds)
                .intersection(&active)
                .difference(&self.own.finalized);
            if !gadget.is_empty() {
                self.add_own(RangeKind::Finalized, &gadget);
                out.gadget = out.gadget.union(&gadget);
                changed = true;
            }
            let halts = self
                .cover(RangeKind::Finalized, self.quorum(), &bounds)
                .intersection(&active);
            if !halts.is_empty() {
                debug_assert!(self.own.finalized.covers_set(&halts));
                self.own.halted = self.own.halted.union(&halts);
                active = active.difference(&halts);
                out.halts = out.halts.union(&halts);
                changed = true;
            }

            // rule 3, non-empty: an instance takes over
            let materialize: Vec<(u64, Metablock)> = self
                .weak_reached
                .range(bounds.clone())
                .filter(|(slot, _)| active.contains(**slot) && !self.own.finalized.contains(**slot))
                .map(|(slot, metablock)| (*slot, metablock.clone()))
                .collect();
            for (slot, _) in &materialize {
                self.materialized.insert(*slot..*slot + 1);
                active.remove(*slot..*slot + 1);
            }
            if !materialize.is_empty() {
                out.materialize.extend(materialize);
                changed = true;
            }

            if !changed {
                break;
            }
        }
        out
    }

    // the slots of `bounds` where the senders of `kind`, this validator
    // included, hold more than `threshold` of the stake
    fn cover(&self, kind: RangeKind, threshold: u64, bounds: &Range<u64>) -> IntervalSet {
        let others = self.sets(kind).iter().enumerate();
        let own = (self.own.of(kind), self.me.get());
        let sets = others
            .filter(|(i, _)| *i != self.me.get())
            .map(|(i, set)| (set, i))
            .chain([own])
            .map(|(set, i)| (set, self.weight(i)));
        weighted_cover(sets, threshold, bounds.clone())
    }

    /// The other validators' entries of `slot`, to seed an instance.
    pub fn entries(&self, slot: u64) -> SlotEntries {
        let holders = |sets: &[IntervalSet]| -> Vec<ValidatorIndex> {
            let indices = sets
                .iter()
                .enumerate()
                .filter(|(_, set)| set.contains(slot));
            indices
                .map(|(i, _)| ValidatorIndex::new_unchecked(i))
                .collect()
        };
        let nonempty = self.nonempty.get(&slot).into_iter().flatten();
        SlotEntries {
            votes: holders(&self.votes),
            path_votes: holders(&self.path_votes),
            finalized_empty: holders(&self.finalized),
            finalized: nonempty
                .map(|(sender, metablock)| (*sender, metablock.clone()))
                .collect(),
        }
    }

    /// The first slot the validator has not halted in moved to `cap`: the
    /// other validators' entries below it are dropped. The own sets are
    /// kept down to `agreed`, the cap of the last chain certificate: the
    /// own messages repeat until then, and a restart sends them again.
    pub fn trim(&mut self, cap: u64, agreed: u64) {
        self.own.trim(agreed);
        if cap <= self.cap {
            return;
        }
        self.cap = cap;
        for kind in [RangeKind::Vote, RangeKind::PathVote, RangeKind::Finalized] {
            for set in self.sets_mut(kind) {
                set.trim_below(cap);
            }
        }
        let above = self.nonempty.split_off(&cap);
        for senders in std::mem::replace(&mut self.nonempty, above).into_values() {
            for sender in senders.into_keys() {
                self.nonempty_per_sender[sender.get()] -= 1;
            }
        }
        self.weak_reached = self.weak_reached.split_off(&cap);
        self.materialized.trim_below(cap);
    }

    /// Runs and tally entries kept of the other validators, for the memory
    /// bound tests.
    #[cfg(test)]
    pub fn footprint(&self) -> usize {
        let runs = |sets: &[IntervalSet]| sets.iter().map(IntervalSet::runs).sum::<usize>();
        runs(&self.votes)
            + runs(&self.path_votes)
            + runs(&self.finalized)
            + self.nonempty_per_sender.iter().sum::<usize>()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use monad_pq_api::{Entry, Lanes, Slot};
    use proptest::prelude::*;

    use super::*;
    use crate::message::tests::included;

    const N: usize = 4;

    fn validators(stakes: &[u64]) -> Arc<ValidatorData> {
        monad_pq_test_util::epoch_with_stakes(stakes, 1)
            .validators_at(Slot(0))
            .unwrap()
    }

    fn book_of(stakes: &[u64], limits: BookLimits) -> DeclineBook {
        DeclineBook::new(
            validators(stakes),
            ValidatorIndex::new_unchecked(0),
            limits,
            0,
            OwnRanges::default(),
        )
    }

    fn book(limits: BookLimits) -> DeclineBook {
        book_of(&[1; N], limits)
    }

    fn v(index: usize) -> ValidatorIndex {
        ValidatorIndex::new_unchecked(index)
    }

    fn set(range: Range<u64>) -> IntervalSet {
        IntervalSet::from_range(range)
    }

    fn regions(declined: Range<u64>) -> Regions {
        Regions {
            declined,
            excluded: IntervalSet::new(),
        }
    }

    fn x(byte: u8) -> Metablock {
        Lanes::from_vec(vec![included(byte), Entry::Excluded]).unwrap()
    }

    #[test]
    fn a_stall_is_decided_in_one_evaluation_per_rule() {
        let mut book = book(BookLimits::default());
        let declined = set(10..1_010);
        assert_eq!(book.add_own(RangeKind::Vote, &declined), declined);
        assert_eq!(book.own().votes.runs(), 1, "one run for the whole stall");
        for sender in 1..3 {
            assert!(book.admits(v(sender), RangeKind::Vote, &(10..1_010)));
            assert!(book.insert(v(sender), RangeKind::Vote, 10..1_010));
            assert!(!book.admits(v(sender), RangeKind::Vote, &(10..1_010)));
        }
        let step = book.evaluate(&regions(10..1_010));
        assert_eq!(step.path_votes, declined);
        assert!(step.fast.is_empty(), "the others' path votes are missing");
        assert_eq!(book.own().path_votes, declined);
        for sender in 1..3 {
            book.insert(v(sender), RangeKind::PathVote, 10..1_010);
        }
        let step = book.evaluate(&regions(10..1_010));
        assert_eq!(step.fast, declined);
        assert!(
            step.halts.is_empty(),
            "the own Finalized alone is no quorum"
        );
        for sender in 1..3 {
            book.insert(v(sender), RangeKind::Finalized, 10..1_010);
        }
        let step = book.evaluate(&regions(10..1_010));
        assert_eq!(step.halts, declined);
        assert!(book.own().fast.contains(500));
        assert_eq!(book.own().halted, declined);
        // nothing more to do; the footprint is per range, not per slot
        assert!(book.evaluate(&regions(10..1_010)).is_empty());
        assert!(book.footprint() <= 3 * 2);
    }

    #[test]
    fn the_own_messages_are_never_taken_from_the_network() {
        let mut book = book(BookLimits::default());
        assert!(!book.admits(v(0), RangeKind::Vote, &(0..4)));
        assert!(!book.insert(v(0), RangeKind::Vote, 0..4));
        assert!(!book.insert_finalized(v(0), 1, x(1)));
        // nor those of a stranger
        assert!(!book.admits(v(N), RangeKind::Vote, &(0..4)));
        assert!(!book.insert(v(N), RangeKind::Finalized, 0..4));
        assert_eq!(book.footprint(), 0);
    }

    #[test]
    fn excluded_and_opened_slots_are_left_alone() {
        let mut book = book(BookLimits::default());
        book.add_own(RangeKind::Vote, &set(0..10));
        for sender in 1..3 {
            book.insert(v(sender), RangeKind::Vote, 0..10);
        }
        let mut regions = regions(3..10);
        regions.excluded.insert(5..6);
        let step = book.evaluate(&regions);
        assert_eq!(step.path_votes, IntervalSet::from_iter([3..5, 6..10]));
    }

    // "2f+1" and "f+1" weigh stake, as in the slot instances
    #[test]
    fn the_rules_weigh_stake() {
        // total 8: a quorum is more than 5, f+1 more than 2
        let mut book = book_of(&[1, 1, 1, 5], BookLimits::default());
        book.add_own(RangeKind::Vote, &set(0..10));
        book.insert(v(1), RangeKind::Vote, 0..10);
        book.insert(v(2), RangeKind::Vote, 0..10);
        assert!(
            book.evaluate(&regions(0..10)).is_empty(),
            "three of four validators, stake 3"
        );
        book.insert(v(3), RangeKind::Vote, 2..4);
        let step = book.evaluate(&regions(0..10));
        assert_eq!(step.path_votes, set(2..4), "the heavy validator decides");
        // the heavy validator's Finalized alone is f+1; with the own, a quorum
        book.insert(v(3), RangeKind::Finalized, 6..7);
        let step = book.evaluate(&regions(0..10));
        assert_eq!(step.gadget, set(6..7));
        assert_eq!(step.halts, set(6..7));
        // two light ones are not f+1
        book.insert(v(1), RangeKind::Finalized, 8..9);
        book.insert(v(2), RangeKind::Finalized, 8..9);
        assert!(book.evaluate(&regions(0..10)).is_empty());
        // one light non-empty Finalized is not f+1, the heavy one's is
        book.insert_finalized(v(1), 9, x(1));
        assert!(book.evaluate(&regions(0..10)).is_empty());
        book.insert_finalized(v(3), 9, x(2));
        assert_eq!(book.evaluate(&regions(0..10)).materialize, vec![(9, x(2))]);
    }

    #[test]
    fn non_empty_finalized_materializes_once_at_weak() {
        let mut book = book(BookLimits::default());
        book.add_own(RangeKind::Vote, &set(0..10));
        book.insert_finalized(v(1), 4, x(1));
        book.insert_finalized(v(2), 4, x(2));
        assert!(book.evaluate(&regions(0..10)).is_empty(), "no two match");
        book.insert_finalized(v(3), 4, x(1));
        let step = book.evaluate(&regions(0..10));
        assert_eq!(step.materialize, vec![(4, x(1))]);
        assert!(book.evaluate(&regions(0..10)).is_empty());
        let entries = book.entries(4);
        assert_eq!(entries.finalized.len(), 3);
        assert!(entries.votes.is_empty());
    }

    // the tally is kept for [cap, cap + window) and updated on eviction: a
    // slot that lost its senders does not materialize
    #[test]
    fn the_nonempty_tally_is_windowed_and_incremental() {
        let limits = BookLimits {
            runs_per_sender: 8,
            finalized_per_sender: 1,
            window: 10,
        };
        let mut book = book(limits);
        book.add_own(RangeKind::Vote, &set(0..20));
        assert!(!book.insert_finalized(v(1), 10, x(1)), "beyond the window");
        book.insert_finalized(v(1), 4, x(1));
        book.insert_finalized(v(2), 5, x(1));
        // sender 2's second entry evicts its highest, slot 5
        book.insert_finalized(v(2), 4, x(1));
        book.insert_finalized(v(3), 5, x(1));
        let step = book.evaluate(&regions(0..20));
        assert_eq!(
            step.materialize,
            vec![(4, x(1))],
            "slot 5 has one sender left"
        );
        book.trim(5, 0);
        assert!(book.insert_finalized(v(1), 14, x(1)), "the window moved");
    }

    #[test]
    fn the_tally_and_the_ranges_stay_bounded_per_sender() {
        let limits = BookLimits {
            runs_per_sender: 2,
            finalized_per_sender: 3,
            window: 1_000,
        };
        let mut book = book(limits);
        for slot in 0..100 {
            book.insert_finalized(v(3), slot, x(slot as u8));
            book.insert(v(3), RangeKind::Vote, slot * 2..slot * 2 + 1);
        }
        assert_eq!(book.footprint(), 2 + 3);
        // the slots nearest the cap are the ones kept
        assert_eq!(book.entries(1).finalized.len(), 1);
        assert_eq!(book.entries(2).votes.len(), 1);
        assert!(book.entries(50).finalized.is_empty());
        book.trim(2, 0);
        assert_eq!(book.footprint(), 1 + 1);
    }

    // the own ranges repeat until the agreed cap: a run that reaches it
    // stays whole, so the message that carries it keeps its start
    #[test]
    fn the_own_ranges_are_kept_whole_down_to_the_agreed_cap() {
        let mut book = book(BookLimits::default());
        book.add_own(RangeKind::Vote, &IntervalSet::from_iter([0..2, 3..9]));
        book.add_own(RangeKind::Vote, &set(9..12));
        assert_eq!(book.own().votes.runs(), 2);
        for sender in 1..3 {
            book.insert(v(sender), RangeKind::Vote, 0..12);
        }
        // the halted prefix moves the cap; the agreed cap stays
        book.trim(6, 0);
        assert_eq!(book.own().votes, IntervalSet::from_iter([0..2, 3..12]));
        assert!(book.entries(5).votes.is_empty());
        assert_eq!(book.entries(6).votes.len(), 2);
        assert!(book.own_below(2));
        book.trim(6, 2);
        assert_eq!(book.own().votes, set(3..12), "the run below went");
        assert!(!book.own_below(6));
        book.trim(6, 6);
        assert_eq!(book.own().votes, set(3..12), "kept whole");
        book.trim(12, 12);
        assert!(book.own().votes.is_empty());
    }

    // a per-slot reference of the three rules
    #[derive(Default, Debug)]
    struct Model {
        v: BTreeMap<u64, BTreeSet<u64>>,
        p: BTreeMap<u64, BTreeSet<u64>>,
        f: BTreeMap<u64, BTreeSet<u64>>,
        x: BTreeMap<u64, BTreeMap<u64, u8>>,
        own_p: BTreeSet<u64>,
        finalized: BTreeSet<u64>,
        halted: BTreeSet<u64>,
        materialized: BTreeSet<u64>,
    }

    impl Model {
        fn evaluate(&mut self, stakes: &[u64], declined: &Range<u64>, excluded: &BTreeSet<u64>) {
            let total: u64 = stakes.iter().sum();
            let (strong, weak) = (total * 2 / 3, total / 3);
            let weigh = |senders: &BTreeSet<u64>| -> u64 {
                senders.iter().map(|s| stakes[*s as usize]).sum()
            };
            let stake = |m: &BTreeMap<u64, BTreeSet<u64>>, s: u64| m.get(&s).map_or(0, weigh);
            loop {
                let mut changed = false;
                for s in 0..64u64 {
                    let active = declined.contains(&s)
                        && !excluded.contains(&s)
                        && !self.halted.contains(&s)
                        && !self.materialized.contains(&s);
                    if !active {
                        continue;
                    }
                    if stake(&self.v, s) > strong && self.own_p.insert(s) {
                        self.p.entry(s).or_default().insert(0);
                        changed = true;
                    }
                    if stake(&self.p, s) > strong && self.finalized.insert(s) {
                        self.f.entry(s).or_default().insert(0);
                        changed = true;
                    }
                    if stake(&self.f, s) > weak && self.finalized.insert(s) {
                        self.f.entry(s).or_default().insert(0);
                        changed = true;
                    }
                    if stake(&self.f, s) > strong && self.halted.insert(s) {
                        changed = true;
                    }
                    if !self.finalized.contains(&s) && !self.halted.contains(&s) {
                        let mut tally: BTreeMap<u8, BTreeSet<u64>> = BTreeMap::new();
                        for (sender, byte) in self.x.get(&s).into_iter().flatten() {
                            tally.entry(*byte).or_default().insert(*sender);
                        }
                        if tally.values().any(|senders| weigh(senders) > weak) {
                            self.materialized.insert(s);
                            changed = true;
                        }
                    }
                }
                if !changed {
                    break;
                }
            }
        }
    }

    #[derive(Clone, Debug)]
    enum Op {
        Decline(Range<u64>),
        Insert(usize, RangeKind, Range<u64>),
        NonEmpty(usize, u64, u8),
        Evaluate { declined: Range<u64>, excluded: u64 },
    }

    fn range() -> impl Strategy<Value = Range<u64>> {
        (0u64..56, 1u64..12).prop_map(|(start, len)| start..start + len)
    }

    fn kind() -> impl Strategy<Value = RangeKind> {
        prop_oneof![
            Just(RangeKind::Vote),
            Just(RangeKind::PathVote),
            Just(RangeKind::Finalized)
        ]
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            2 => range().prop_map(Op::Decline),
            9 => (1usize..N, kind(), range()).prop_map(|(s, k, r)| Op::Insert(s, k, r)),
            2 => (1usize..N, 0u64..64, 0u8..2).prop_map(|(s, slot, b)| Op::NonEmpty(s, slot, b)),
            3 => (range(), 0u64..64).prop_map(|(declined, excluded)| {
                Op::Evaluate { declined, excluded }
            }),
        ]
    }

    fn stakes() -> impl Strategy<Value = Vec<u64>> {
        prop_oneof![Just(vec![1; N]), prop::collection::vec(1u64..6, N),]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn the_book_matches_a_per_slot_model(
            stakes in stakes(),
            ops in prop::collection::vec(op(), 1..40),
        ) {
            let limits = BookLimits {
                runs_per_sender: 1_000,
                finalized_per_sender: 1_000,
                window: 1_000,
            };
            let mut book = book_of(&stakes, limits);
            let mut model = Model::default();
            let mut excluded_all = BTreeSet::new();
            let mut out = BookStep::default();
            for op in ops {
                match op {
                    Op::Decline(r) => {
                        book.add_own(RangeKind::Vote, &set(r.clone()));
                        for s in r {
                            model.v.entry(s).or_default().insert(0);
                        }
                    }
                    Op::Insert(sender, kind, r) => {
                        book.insert(v(sender), kind, r.clone());
                        let map = match kind {
                            RangeKind::Vote => &mut model.v,
                            RangeKind::PathVote => &mut model.p,
                            RangeKind::Finalized => &mut model.f,
                        };
                        for s in r {
                            // one Finalized per sender and slot, the first
                            let nonempty = model.x.get(&s).is_some_and(|x| x.contains_key(&(sender as u64)));
                            if kind != RangeKind::Finalized || !nonempty {
                                map.entry(s).or_default().insert(sender as u64);
                            }
                        }
                    }
                    Op::NonEmpty(sender, slot, byte) => {
                        let first = book.insert_finalized(v(sender), slot, x(byte));
                        let empty = model.f.get(&slot).is_some_and(|f| f.contains(&(sender as u64)));
                        let entry = model.x.entry(slot).or_default();
                        prop_assert_eq!(first, !empty && !entry.contains_key(&(sender as u64)));
                        if !empty {
                            entry.entry(sender as u64).or_insert(byte);
                        }
                    }
                    Op::Evaluate { declined, excluded } => {
                        // an excluded slot stays excluded (an instance or a halt)
                        excluded_all.insert(excluded);
                        let regions = Regions {
                            declined: declined.clone(),
                            excluded: excluded_all.iter().map(|s| *s..*s + 1).collect(),
                        };
                        let step = book.evaluate(&regions);
                        out.path_votes = out.path_votes.union(&step.path_votes);
                        out.halts = out.halts.union(&step.halts);
                        out.fast = out.fast.union(&step.fast);
                        out.gadget = out.gadget.union(&step.gadget);
                        for (slot, _) in &step.materialize {
                            prop_assert!(!out.materialize.iter().any(|(s, _)| s == slot), "twice");
                        }
                        out.materialize.extend(step.materialize);
                        model.evaluate(&stakes, &declined, &excluded_all);
                        let own_p: BTreeSet<u64> = book.own().path_votes.elements().collect();
                        prop_assert_eq!(&own_p, &model.own_p);
                        let fin: BTreeSet<u64> = book.own().finalized.elements().collect();
                        prop_assert_eq!(&fin, &model.finalized);
                        let halted: BTreeSet<u64> = out.halts.elements().collect();
                        prop_assert_eq!(&halted, &model.halted);
                        let mat: BTreeSet<u64> = out.materialize.iter().map(|(s, _)| *s).collect();
                        prop_assert_eq!(&mat, &model.materialized);
                        // fast and gadget are disjoint and make up the finalized set
                        prop_assert!(out.fast.intersection(&out.gadget).is_empty());
                        prop_assert_eq!(&out.fast.union(&out.gadget), &book.own().finalized);
                        prop_assert_eq!(&out.fast, &book.own().fast);
                        prop_assert_eq!(&out.halts, &book.own().halted);
                        prop_assert!(book.own().finalized.covers_set(&out.halts));
                    }
                }
            }
        }
    }
}
