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

//! Sets of slot numbers kept as runs, so that a stall of `K` slots costs a
//! constant amount of memory and work (design §4.1).
//!
//! - [`IntervalSet`]: disjoint, non-adjacent half-open runs, merged on
//!   insert.
//! - [`KeptRanges`]: one sender's ranges of one kind as received, with a
//!   payload (a signature) per range; at most `limit` of them, never
//!   merged, so the payload stays verifiable.
//! - [`quorum_cover`]: the slots that at least `threshold` of a family of
//!   sets cover, by a sweep over the endpoints.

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

/// One sender's ranges of one kind, each with its payload, as received.
/// A range contained in a kept one adds nothing and is not kept; a new range
/// drops the kept ranges it contains. Beyond `limit` ranges the one starting
/// furthest up is evicted: the sender retransmits, and the slots nearest the
/// cap matter first.
#[derive(Clone, Debug)]
pub struct KeptRanges<P> {
    ranges: Vec<(Range<u64>, P)>,
}

impl<P> Default for KeptRanges<P> {
    fn default() -> Self {
        Self { ranges: Vec::new() }
    }
}

impl<P> KeptRanges<P> {
    pub fn len(&self) -> usize {
        self.ranges.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &(Range<u64>, P)> {
        self.ranges.iter()
    }

    /// Whether inserting `range` would change anything. Checked before the
    /// payload is verified, so that a repeated range costs no verification.
    pub fn admits(&self, range: &Range<u64>, limit: usize) -> bool {
        if range.is_empty() || self.ranges.iter().any(|(kept, _)| contains(kept, range)) {
            return false;
        }
        // kept ranges the new one replaces do not count against the limit
        let remaining = self
            .ranges
            .iter()
            .filter(|(kept, _)| !contains(range, kept))
            .count();
        // full: the new range is kept only if it starts below the highest
        remaining < limit
            || self
                .ranges
                .iter()
                .filter(|(kept, _)| !contains(range, kept))
                .any(|(kept, _)| {
                    (kept.start, std::cmp::Reverse(kept.end))
                        > (range.start, std::cmp::Reverse(range.end))
                })
    }

    /// Inserts `range` if [`Self::admits`] it; returns true if kept.
    pub fn insert(&mut self, range: Range<u64>, payload: P, limit: usize) -> bool {
        if !self.admits(&range, limit) {
            return false;
        }
        self.ranges.retain(|(kept, _)| !contains(&range, kept));
        self.ranges.push((range.clone(), payload));
        while self.ranges.len() > limit.max(1) {
            let evict = self
                .ranges
                .iter()
                .enumerate()
                .max_by_key(|(_, (kept, _))| (kept.start, std::cmp::Reverse(kept.end)))
                .map(|(index, _)| index)
                .expect("non-empty");
            self.ranges.swap_remove(evict);
        }
        true
    }

    /// The kept range containing `x`, if any.
    pub fn covering(&self, x: u64) -> Option<&(Range<u64>, P)> {
        self.ranges.iter().find(|(range, _)| range.contains(&x))
    }

    /// The union of the kept ranges.
    pub fn union(&self) -> IntervalSet {
        self.ranges.iter().map(|(range, _)| range.clone()).collect()
    }

    /// Drops the ranges that end at or below `floor`. A range reaching
    /// above it stays whole: its payload covers the whole range.
    pub fn trim_below(&mut self, floor: u64) {
        self.ranges.retain(|(range, _)| range.end > floor);
    }
}

fn contains(outer: &Range<u64>, inner: &Range<u64>) -> bool {
    outer.start <= inner.start && inner.end <= outer.end
}

/// The elements of `within` that at least `threshold` of `sets` contain.
pub fn quorum_cover<'a>(
    sets: impl IntoIterator<Item = &'a IntervalSet>,
    threshold: usize,
    within: Range<u64>,
) -> IntervalSet {
    let mut out = IntervalSet::new();
    if threshold == 0 {
        out.insert(within);
        return out;
    }
    if within.is_empty() {
        return out;
    }
    // +1 at every run start, -1 at every run end, clipped to `within`
    let mut events: BTreeMap<u64, i64> = BTreeMap::new();
    for set in sets {
        for run in set.iter() {
            let start = run.start.max(within.start);
            let end = run.end.min(within.end);
            if start < end {
                *events.entry(start).or_default() += 1;
                *events.entry(end).or_default() -= 1;
            }
        }
    }
    let threshold = threshold as i64;
    let mut count = 0i64;
    let mut open: Option<u64> = None;
    for (at, delta) in events {
        count += delta;
        match (open, count >= threshold) {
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
    fn kept_ranges_replace_contained_and_evict_the_highest() {
        let mut kept = KeptRanges::default();
        assert!(kept.insert(10..20, 'a', 2));
        assert!(!kept.admits(&(12..15), 2), "contained");
        assert!(kept.insert(10..25, 'b', 2), "extension replaces");
        assert_eq!(kept.len(), 1);
        assert!(kept.insert(40..50, 'c', 2));
        // full: a range above everything kept would be evicted at once
        assert!(!kept.admits(&(60..70), 2));
        assert!(kept.insert(30..35, 'd', 2), "evicts 40..50");
        assert_eq!(
            kept.union().iter().collect::<Vec<_>>(),
            vec![10..25, 30..35]
        );
        assert_eq!(kept.covering(31).map(|(_, p)| *p), Some('d'));
        kept.trim_below(25);
        assert_eq!(kept.union().iter().collect::<Vec<_>>(), vec![30..35]);
    }

    #[test]
    fn quorum_cover_counts_each_set_once() {
        let a = IntervalSet::from_iter([0..10, 20..30]);
        let b = IntervalSet::from_range(5..25);
        let c = IntervalSet::from_iter([8..9, 29..40]);
        let two = quorum_cover([&a, &b, &c], 2, 0..100);
        assert_eq!(two.iter().collect::<Vec<_>>(), vec![5..10, 20..25, 29..30]);
        let three = quorum_cover([&a, &b, &c], 3, 0..100);
        assert_eq!(three.iter().collect::<Vec<_>>(), vec![8..9]);
        assert_eq!(
            quorum_cover([&a, &b, &c], 1, 6..22),
            IntervalSet::from_range(6..22)
        );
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
        fn quorum_cover_matches_counting(
            sets in prop::collection::vec(prop::collection::vec(range_strategy(), 0..5), 0..7),
            threshold in 1usize..5,
            within in range_strategy(),
        ) {
            let sets: Vec<IntervalSet> = sets.into_iter().map(|runs| runs.into_iter().collect()).collect();
            let cover = quorum_cover(&sets, threshold, within.clone());
            well_formed(&cover);
            for x in 0..80 {
                let count = sets.iter().filter(|set| set.contains(x)).count();
                prop_assert_eq!(cover.contains(x), within.contains(&x) && count >= threshold, "x = {}", x);
            }
        }

        #[test]
        fn kept_ranges_stay_bounded_and_cover_what_they_keep(
            inserts in prop::collection::vec(range_strategy(), 0..30),
            limit in 1usize..4,
        ) {
            let mut kept = KeptRanges::default();
            for (i, range) in inserts.into_iter().enumerate() {
                let admitted = kept.admits(&range, limit);
                let before = kept.union();
                prop_assert_eq!(kept.insert(range.clone(), i, limit), admitted);
                prop_assert!(kept.len() <= limit);
                if admitted {
                    // the new range is kept whole, with its own payload
                    let payload = kept.iter().find(|(r, _)| *r == range).map(|(_, p)| *p);
                    prop_assert_eq!(payload, Some(i));
                } else {
                    prop_assert_eq!(kept.union(), before);
                }
                // no kept range contains another
                for (a, _) in kept.iter() {
                    for (b, _) in kept.iter() {
                        prop_assert!(a == b || !contains(a, b));
                    }
                }
            }
        }
    }
}
