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

//! Sets of slot numbers kept as runs, so that a stall of any length costs a
//! constant amount of memory and work.
//!
//! - [`IntervalSet`]: disjoint, non-adjacent half-open runs, merged on
//!   insert, optionally bounded in the number of runs.
//! - [`weighted_cover`]: the slots whose covering sets weigh more than a
//!   threshold, by a sweep over the endpoints.

use std::{collections::BTreeMap, ops::Range};

/// A set of `u64` kept as disjoint, non-adjacent half-open runs.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub struct IntervalSet {
    // start → end, end exclusive; runs neither overlap nor touch
    runs: BTreeMap<u64, u64>,
}

impl IntervalSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_range(range: Range<u64>) -> Self {
        let mut set = Self::new();
        set.insert(range);
        set
    }

    pub fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    /// The number of runs.
    pub fn runs(&self) -> usize {
        self.runs.len()
    }

    /// The number of elements.
    pub fn len(&self) -> u64 {
        self.runs.iter().map(|(start, end)| end - start).sum()
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = Range<u64>> + '_ {
        self.runs.iter().map(|(start, end)| *start..*end)
    }

    /// Every element, in order. Only for small sets and tests.
    pub fn elements(&self) -> impl Iterator<Item = u64> + '_ {
        self.iter().flatten()
    }

    pub fn first(&self) -> Option<u64> {
        self.runs.keys().next().copied()
    }

    /// The largest element.
    pub fn last(&self) -> Option<u64> {
        self.runs.values().next_back().map(|end| end - 1)
    }

    /// The run containing `x`.
    pub fn run_of(&self, x: u64) -> Option<Range<u64>> {
        let (start, end) = self.runs.range(..=x).next_back()?;
        (x < *end).then_some(*start..*end)
    }

    pub fn contains(&self, x: u64) -> bool {
        self.run_of(x).is_some()
    }

    /// True if every element of `range` is in the set.
    pub fn covers(&self, range: Range<u64>) -> bool {
        if range.is_empty() {
            return true;
        }
        self.run_of(range.start)
            .is_some_and(|run| range.end <= run.end)
    }

    /// True if every element of `other` is in the set.
    pub fn covers_set(&self, other: &IntervalSet) -> bool {
        other.iter().all(|run| self.covers(run))
    }

    /// Adds `range`; returns true if any element was new.
    pub fn insert(&mut self, range: Range<u64>) -> bool {
        if range.is_empty() || self.covers(range.clone()) {
            return false;
        }
        let mut start = range.start;
        let mut end = range.end;
        // a run starting at or before `start` that reaches it merges
        if let Some((s, e)) = self.runs.range(..=start).next_back()
            && *e >= start
        {
            start = *s;
            end = end.max(*e);
        }
        // runs starting inside [start, end] merge
        let absorbed: Vec<u64> = self.runs.range(start..=end).map(|(s, _)| *s).collect();
        for s in absorbed {
            let e = self.runs.remove(&s).expect("listed run");
            end = end.max(e);
        }
        self.runs.insert(start, end);
        true
    }

    /// Removes `range`; returns true if any element was removed.
    pub fn remove(&mut self, range: Range<u64>) -> bool {
        if range.is_empty() {
            return false;
        }
        let overlapping: Vec<(u64, u64)> = self
            .runs
            .range(..range.end)
            .rev()
            .take_while(|(_, e)| **e > range.start)
            .map(|(s, e)| (*s, *e))
            .collect();
        if overlapping.is_empty() {
            return false;
        }
        for (s, e) in overlapping {
            self.runs.remove(&s);
            if s < range.start {
                self.runs.insert(s, range.start);
            }
            if range.end < e {
                self.runs.insert(range.end, e);
            }
        }
        true
    }

    /// Drops every element below `floor`.
    pub fn trim_below(&mut self, floor: u64) {
        if floor > 0 {
            self.remove(0..floor);
        }
    }

    pub fn union(&self, other: &Self) -> Self {
        let mut out = self.clone();
        for run in other.iter() {
            out.insert(run);
        }
        out
    }

    pub fn intersection(&self, other: &Self) -> Self {
        let mut out = Self::new();
        let mut a = self.iter().peekable();
        let mut b = other.iter().peekable();
        while let (Some(x), Some(y)) = (a.peek(), b.peek()) {
            let start = x.start.max(y.start);
            let end = x.end.min(y.end);
            if start < end {
                out.runs.insert(start, end);
            }
            if x.end <= y.end {
                a.next();
            } else {
                b.next();
            }
        }
        out
    }

    /// The elements of `self` not in `other`.
    pub fn difference(&self, other: &Self) -> Self {
        let mut out = self.clone();
        for run in other.iter() {
            out.remove(run);
        }
        out
    }

    /// The elements inside `range`.
    pub fn clip(&self, range: Range<u64>) -> Self {
        self.intersection(&Self::from_range(range))
    }
}

impl FromIterator<Range<u64>> for IntervalSet {
    fn from_iter<I: IntoIterator<Item = Range<u64>>>(iter: I) -> Self {
        let mut set = Self::new();
        for range in iter {
            set.insert(range);
        }
        set
    }
}

impl IntervalSet {
    /// Whether [`Self::insert_bounded`] of `range` would change the set.
    /// Asked before a signature is verified, so that a repeated range
    /// costs no verification.
    pub fn admits(&self, range: &Range<u64>, limit: usize) -> bool {
        let mut probe = self.clone();
        probe.insert_bounded(range.clone(), limit)
    }

    /// Inserts `range` and keeps at most `limit` runs: beyond that the run
    /// starting furthest up is dropped (the sender repeats it, and the
    /// slots nearest the cap matter first). Returns true if the set changed.
    pub fn insert_bounded(&mut self, range: Range<u64>, limit: usize) -> bool {
        let before = self.runs.clone();
        if !self.insert(range) {
            return false;
        }
        while self.runs.len() > limit.max(1) {
            self.runs.pop_last();
        }
        self.runs != before
    }
}

/// The elements of `within` at which the weights of the sets that contain
/// the element sum to more than `threshold`.
pub fn weighted_cover<'a>(
    sets: impl IntoIterator<Item = (&'a IntervalSet, u64)>,
    threshold: u64,
    within: Range<u64>,
) -> IntervalSet {
    let mut out = IntervalSet::new();
    if within.is_empty() {
        return out;
    }
    // +w at every run start, -w at every run end, clipped to `within`
    let mut events: BTreeMap<u64, i128> = BTreeMap::new();
    for (set, weight) in sets {
        for run in set.iter() {
            let start = run.start.max(within.start);
            let end = run.end.min(within.end);
            if start < end {
                *events.entry(start).or_default() += i128::from(weight);
                *events.entry(end).or_default() -= i128::from(weight);
            }
        }
    }
    let threshold = i128::from(threshold);
    let mut sum = 0i128;
    let mut open: Option<u64> = None;
    for (at, delta) in events {
        sum += delta;
        match (open, sum > threshold) {
            (None, true) => open = Some(at),
            (Some(start), false) => {
                out.insert(start..at);
                open = None;
            }
            _ => {}
        }
    }
    debug_assert!(open.is_none(), "every run ends");
    out
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use proptest::prelude::*;

    use super::*;

    fn model(set: &IntervalSet) -> BTreeSet<u64> {
        set.elements().collect()
    }

    fn well_formed(set: &IntervalSet) {
        let runs: Vec<_> = set.iter().collect();
        for run in &runs {
            assert!(run.start < run.end, "empty run {run:?}");
        }
        for pair in runs.windows(2) {
            assert!(pair[0].end < pair[1].start, "runs touch: {runs:?}");
        }
    }

    #[test]
    fn insert_merges_touching_and_overlapping_runs() {
        let mut set = IntervalSet::new();
        assert!(set.insert(5..8));
        assert!(set.insert(10..12));
        assert!(set.insert(8..10));
        assert_eq!(set.iter().collect::<Vec<_>>(), vec![5..12]);
        assert!(!set.insert(6..11));
        assert!(set.insert(0..3));
        assert!(set.insert(2..40));
        assert_eq!(set.iter().collect::<Vec<_>>(), vec![0..40]);
        assert_eq!(set.len(), 40);
    }

    #[test]
    fn remove_splits_runs() {
        let mut set = IntervalSet::from_range(0..10);
        assert!(set.remove(3..5));
        assert_eq!(set.iter().collect::<Vec<_>>(), vec![0..3, 5..10]);
        assert!(!set.remove(3..5));
        set.trim_below(6);
        assert_eq!(set.iter().collect::<Vec<_>>(), vec![6..10]);
        assert_eq!(set.run_of(7), Some(6..10));
        assert_eq!(set.run_of(10), None);
        assert_eq!((set.first(), set.last()), (Some(6), Some(9)));
    }

    #[test]
    fn a_bounded_set_drops_its_highest_run() {
        let mut set = IntervalSet::new();
        assert!(set.insert_bounded(10..20, 2));
        assert!(!set.admits(&(12..15), 2), "contained");
        assert!(set.insert_bounded(10..25, 2), "an extension");
        assert_eq!(set.runs(), 1);
        assert!(set.insert_bounded(40..50, 2));
        // full: a run above everything kept would be dropped at once
        assert!(!set.admits(&(60..70), 2));
        assert!(set.insert_bounded(30..35, 2), "drops 40..50");
        assert_eq!(set.iter().collect::<Vec<_>>(), vec![10..25, 30..35]);
        // a run that joins two kept ones frees a place
        assert!(set.insert_bounded(25..30, 2));
        assert_eq!(set.iter().collect::<Vec<_>>(), vec![10..35]);
    }

    #[test]
    fn weighted_cover_sums_each_set_once() {
        let a = IntervalSet::from_iter([0..10, 20..30]);
        let b = IntervalSet::from_range(5..25);
        let c = IntervalSet::from_iter([8..9, 29..40]);
        let sets = || [(&a, 1), (&b, 1), (&c, 1)];
        let two = weighted_cover(sets(), 1, 0..100);
        assert_eq!(two.iter().collect::<Vec<_>>(), vec![5..10, 20..25, 29..30]);
        let three = weighted_cover(sets(), 2, 0..100);
        assert_eq!(three.iter().collect::<Vec<_>>(), vec![8..9]);
        assert_eq!(
            weighted_cover(sets(), 0, 6..22),
            IntervalSet::from_range(6..22)
        );
        // one heavy set outweighs two light ones
        let heavy = weighted_cover([(&a, 5), (&b, 1), (&c, 1)], 4, 0..100);
        assert_eq!(heavy, a);
    }

    fn range_strategy() -> impl Strategy<Value = Range<u64>> {
        (0u64..60, 0u64..12).prop_map(|(start, len)| start..start + len)
    }

    #[derive(Clone, Debug)]
    enum Op {
        Insert(Range<u64>),
        Remove(Range<u64>),
        Trim(u64),
    }

    fn op_strategy() -> impl Strategy<Value = Op> {
        prop_oneof![
            4 => range_strategy().prop_map(Op::Insert),
            2 => range_strategy().prop_map(Op::Remove),
            1 => (0u64..60).prop_map(Op::Trim),
        ]
    }

    proptest! {
        #[test]
        fn interval_set_matches_a_set_of_slots(ops in prop::collection::vec(op_strategy(), 0..40)) {
            let mut set = IntervalSet::new();
            let mut naive = BTreeSet::new();
            for op in ops {
                match op {
                    Op::Insert(range) => {
                        let new = range.clone().any(|x| !naive.contains(&x));
                        naive.extend(range.clone());
                        prop_assert_eq!(set.insert(range), new);
                    }
                    Op::Remove(range) => {
                        let gone = range.clone().any(|x| naive.contains(&x));
                        for x in range.clone() {
                            naive.remove(&x);
                        }
                        prop_assert_eq!(set.remove(range), gone);
                    }
                    Op::Trim(floor) => {
                        naive.retain(|x| *x >= floor);
                        set.trim_below(floor);
                    }
                }
                well_formed(&set);
                prop_assert_eq!(model(&set), naive.clone());
            }
            for x in 0..80 {
                prop_assert_eq!(set.contains(x), naive.contains(&x));
            }
        }

        #[test]
        fn set_algebra_matches_the_model(
            a in prop::collection::vec(range_strategy(), 0..8),
            b in prop::collection::vec(range_strategy(), 0..8),
            clip in range_strategy(),
        ) {
            let a: IntervalSet = a.into_iter().collect();
            let b: IntervalSet = b.into_iter().collect();
            let (ma, mb) = (model(&a), model(&b));
            let union = a.union(&b);
            let inter = a.intersection(&b);
            let diff = a.difference(&b);
            for set in [&union, &inter, &diff] {
                well_formed(set);
            }
            prop_assert_eq!(model(&union), ma.union(&mb).copied().collect::<BTreeSet<_>>());
            prop_assert_eq!(model(&inter), ma.intersection(&mb).copied().collect::<BTreeSet<_>>());
            prop_assert_eq!(model(&diff), ma.difference(&mb).copied().collect::<BTreeSet<_>>());
            let clipped: BTreeSet<u64> = ma.iter().copied().filter(|x| clip.contains(x)).collect();
            prop_assert_eq!(model(&a.clip(clip.clone())), clipped);
            let covered = clip.clone().all(|x| ma.contains(&x));
            prop_assert_eq!(a.covers(clip), covered);
        }

        #[test]
        fn weighted_cover_matches_summing(
            sets in prop::collection::vec((prop::collection::vec(range_strategy(), 0..5), 1u64..4), 0..7),
            threshold in 0u64..8,
            within in range_strategy(),
        ) {
            let sets: Vec<(IntervalSet, u64)> = sets
                .into_iter()
                .map(|(runs, weight)| (runs.into_iter().collect(), weight))
                .collect();
            let cover = weighted_cover(sets.iter().map(|(set, weight)| (set, *weight)), threshold, within.clone());
            well_formed(&cover);
            for x in 0..80 {
                let sum: u64 = sets.iter().filter(|(set, _)| set.contains(x)).map(|(_, weight)| weight).sum();
                prop_assert_eq!(cover.contains(x), within.contains(&x) && sum > threshold, "x = {}", x);
            }
        }

        #[test]
        fn a_bounded_set_stays_bounded_and_admits_what_changes_it(
            inserts in prop::collection::vec(range_strategy(), 0..30),
            limit in 1usize..4,
        ) {
            let mut set = IntervalSet::new();
            for range in inserts {
                let admitted = set.admits(&range, limit);
                let before = set.clone();
                prop_assert_eq!(set.insert_bounded(range.clone(), limit), admitted);
                well_formed(&set);
                prop_assert!(set.runs() <= limit);
                if !admitted {
                    prop_assert_eq!(&set, &before);
                }
                // only the top is ever dropped: what stays is a prefix of
                // the unbounded union
                let mut unbounded = before.clone();
                unbounded.insert(range);
                let kept: Vec<_> = set.iter().collect();
                let all: Vec<_> = unbounded.iter().collect();
                prop_assert_eq!(&kept[..], &all[..kept.len()]);
            }
        }
    }
}
