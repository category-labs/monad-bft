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

//! The decline book (design §4.1): the instance-less state of every slot at
//! or above the cap, as interval sets, and the three rules a validator that
//! only declined (or is passive in) a slot may take.
//!
//! Per validator `v` the book keeps the slots for which `v` sent
//!
//! - `V[v]`: an all-⊥ vote (range or per-slot),
//! - `P[v]`: an all-fast-⊥ path vote,
//! - `F[v]`: `Finalized(empty)`,
//!
//! and a sparse tally of non-empty `Finalized`, one per sender and slot.
//! The own sets `V[me]`, `P[me]`, `F[me]` are the validator's own all-⊥
//! messages: for the slots it declined, and those its opened instances cast
//! at or after the deadline (design §5: a vote with every entry ⊥ is the
//! same message either way). The rules never act on a slot with an
//! instance, so the own sets count only where the slot was declined.
//!
//! The rules, for a slot `s` the caller says is declined and not opened
//! (passive: rule 3 only), not halted and without an instance:
//!
//! 1. `|{v : s ∈ V[v]}| ≥ strong` ⟹ `s ∈ P[me]` (the all-fast-⊥ path vote),
//! 2. `|{v : s ∈ P[v]}| ≥ strong` ⟹ finalize `s` empty, `s ∈ F[me]`,
//! 3. `weak` matching `Finalized` ⟹ finalize (empty: `s ∈ F[me]`; non-empty:
//!    the caller materializes an instance), `strong` matching ⟹ halt.
//!
//! The book verifies nothing; its caller admits only validated, verified
//! messages, and asks [`DeclineBook::admits_range`] first so that a repeated
//! range costs no verification.

use std::{
    collections::{BTreeMap, btree_map::Entry as MapEntry},
    ops::Range,
    sync::Arc,
};

use super::{
    interval::{IntervalSet, KeptRanges, quorum_cover},
    message::{RangeKind, SignedRange, SlotRange},
};
use crate::{
    quorum::Quorum,
    sig::PqSigner,
    slot::{HeldPathVote, HeldVote},
    types::{Entry, Metablock, NodeId, OrdMap, Slot},
};

/// Which per-sender set a message goes to.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Vote,
    PathVote,
    Finalized,
}

#[derive(Clone, Copy, Debug)]
pub struct BookLimits {
    /// Ranges kept per sender and kind (`MAX_INTERVALS`).
    pub ranges_per_sender: usize,
    /// Non-empty `Finalized` kept per sender.
    pub finalized_per_sender: usize,
    /// Non-empty `Finalized` are kept for `[cap, cap + window)` only (R-5):
    /// the slots a serving covers.
    pub window: u64,
}

impl Default for BookLimits {
    fn default() -> Self {
        Self {
            ranges_per_sender: 8,
            finalized_per_sender: 512,
            window: 1_024,
        }
    }
}

/// The slots the rules may act on, as the caller (gate + instances) sees
/// them.
#[derive(Clone, Debug)]
pub struct Regions {
    /// Declined at the deadline and not opened.
    pub declined: Range<u64>,
    /// Boot-guarded.
    pub passive: Range<u64>,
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
    /// Rule 3: `weak` matching non-empty `Finalized`; the caller
    /// materializes an instance.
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

/// The book's entries of one slot, for seeding an instance (design §4.2):
/// the other validators' messages; the own ones go in the seed.
#[derive(Clone, Default, Debug)]
pub struct SlotEntries {
    pub votes: Vec<(NodeId, HeldVote)>,
    pub path_votes: Vec<(NodeId, HeldPathVote)>,
    /// senders of `Finalized(empty)`
    pub finalized_empty: Vec<NodeId>,
    pub finalized: Vec<(NodeId, Metablock)>,
}

/// The validator's own ranges of one signed kind: the set, and a signature
/// for every run it signed.
#[derive(Clone, Debug)]
pub struct OwnRanges<K> {
    set: IntervalSet,
    // run start → the newest signature of the run; a run that grew or
    // merged replaces the signatures it contains, so this stays one per run
    // however long a stall lasts
    signed: BTreeMap<u64, SignedRange<K>>,
}

impl<K> Default for OwnRanges<K> {
    fn default() -> Self {
        Self {
            set: IntervalSet::new(),
            signed: BTreeMap::new(),
        }
    }
}

impl<K: RangeKind> OwnRanges<K> {
    pub fn set(&self) -> &IntervalSet {
        &self.set
    }

    /// Adds `slots`; signs the maximal runs that grew, one signature each
    /// (design §5: "one signature per kind per instant"), and returns them
    /// to broadcast.
    pub fn extend(
        &mut self,
        slots: &IntervalSet,
        me: NodeId,
        signer: &dyn PqSigner,
    ) -> Vec<SignedRange<K>> {
        let new = slots.difference(&self.set);
        self.insert_unsigned(&new);
        self.sign_touching(&new, me, signer)
    }

    /// Adds `slots` without signing; [`Self::sign_touching`] signs them.
    pub fn insert_unsigned(&mut self, slots: &IntervalSet) {
        for range in slots.iter() {
            self.set.insert(range);
        }
    }

    /// Signs every maximal run containing an element of `slots`, once each.
    pub fn sign_touching(
        &mut self,
        slots: &IntervalSet,
        me: NodeId,
        signer: &dyn PqSigner,
    ) -> Vec<SignedRange<K>> {
        let mut runs: Vec<Range<u64>> = slots
            .iter()
            .filter_map(|range| self.set.run_of(range.start))
            .collect();
        runs.dedup();
        runs.into_iter()
            .map(|run| self.sign(run, me, signer))
            .collect()
    }

    fn sign(&mut self, run: Range<u64>, me: NodeId, signer: &dyn PqSigner) -> SignedRange<K> {
        let range = SlotRange::from_range(run.clone()).expect("a non-empty run");
        let signed = SignedRange::<K>::sign(range, me, signer);
        let contained: Vec<u64> = self
            .signed
            .range(run.clone())
            .map(|(start, _)| *start)
            .collect();
        for start in contained {
            self.signed.remove(&start);
        }
        self.signed.insert(run.start, signed.clone());
        signed
    }

    /// A signed own range containing `slot`.
    pub fn covering(&self, slot: u64) -> Option<SignedRange<K>> {
        self.signed
            .range(..=slot)
            .next_back()
            .map(|(_, signed)| signed)
            .filter(|signed| signed.range.contains(Slot(slot)))
            .cloned()
    }

    /// The signed maximal runs reaching above `floor`, for retransmission.
    pub fn runs_above(&self, floor: u64) -> Vec<SignedRange<K>> {
        self.set
            .iter()
            .filter(|run| run.end > floor)
            .filter_map(|run| {
                let signed = self.signed.get(&run.start)?;
                (signed.range.as_range() == run).then(|| signed.clone())
            })
            .collect()
    }

    pub fn trim_below(&mut self, floor: u64) {
        // a run reaching above the floor stays whole: its signature covers it
        let keep: Vec<Range<u64>> = self.set.iter().filter(|run| run.end > floor).collect();
        self.set = keep.into_iter().collect();
        self.signed
            .retain(|_, signed| signed.range.to().get() > floor);
    }
}

pub struct DeclineBook {
    q: Quorum,
    validators: Arc<[NodeId]>,
    me: NodeId,
    limits: BookLimits,
    cap: u64,
    // per validator index, others only
    votes: Vec<KeptRanges<HeldVote>>,
    path_votes: Vec<KeptRanges<HeldPathVote>>,
    finalized: Vec<KeptRanges<()>>,
    // slot → sender index → non-empty metablock
    nonempty: BTreeMap<u64, BTreeMap<usize, Metablock>>,
    // R-5, kept on insert and removal: slot → metablock → senders, and the
    // slots where one metablock has `weak` senders
    tally: BTreeMap<u64, BTreeMap<OrdMap<Entry>, usize>>,
    weak_reached: BTreeMap<u64, Metablock>,
    nonempty_per_sender: Vec<usize>,
    own_votes: OwnRanges<super::message::VoteKind>,
    own_path_votes: OwnRanges<super::message::PathVoteKind>,
    // F[me]: own Finalized(empty), also the slots the book finalized
    own_finalized: IntervalSet,
    // the subset of own_finalized finalized on the fast path (rule 2)
    fast: IntervalSet,
    halted: IntervalSet,
    materialized: IntervalSet,
}

impl DeclineBook {
    pub fn new(
        q: Quorum,
        validators: Arc<[NodeId]>,
        me: NodeId,
        limits: BookLimits,
        cap: u64,
    ) -> Self {
        let n = validators.len();
        Self {
            q,
            validators,
            me,
            limits,
            cap,
            votes: vec![KeptRanges::default(); n],
            path_votes: vec![KeptRanges::default(); n],
            finalized: vec![KeptRanges::default(); n],
            nonempty: BTreeMap::new(),
            tally: BTreeMap::new(),
            weak_reached: BTreeMap::new(),
            nonempty_per_sender: vec![0; n],
            own_votes: OwnRanges::default(),
            own_path_votes: OwnRanges::default(),
            own_finalized: IntervalSet::new(),
            fast: IntervalSet::new(),
            halted: IntervalSet::new(),
            materialized: IntervalSet::new(),
        }
    }

    pub fn cap(&self) -> u64 {
        self.cap
    }

    fn index(&self, node: &NodeId) -> Option<usize> {
        self.validators.binary_search(node).ok()
    }

    /// `range` clipped to `[cap, horizon)`: what the book keeps of a range.
    pub fn clip(&self, range: Range<u64>, horizon: u64) -> Option<Range<u64>> {
        let clipped = range.start.max(self.cap)..range.end.min(horizon);
        (!clipped.is_empty()).then_some(clipped)
    }

    /// Whether a message of `kind` from `sender` covering `clipped` (see
    /// [`Self::clip`]) would add anything. Messages from the validator itself
    /// are never admitted: the own sets hold them.
    pub fn admits(&self, sender: &NodeId, kind: Kind, clipped: &Range<u64>) -> bool {
        if *sender == self.me {
            return false;
        }
        let Some(i) = self.index(sender) else {
            return false;
        };
        let limit = self.limits.ranges_per_sender;
        match kind {
            Kind::Vote => self.votes[i].admits(clipped, limit),
            Kind::PathVote => self.path_votes[i].admits(clipped, limit),
            Kind::Finalized => self.finalized[i].admits(clipped, limit),
        }
    }

    /// Records a verified all-⊥ vote of `sender` covering `clipped`.
    pub fn insert_vote(&mut self, sender: &NodeId, clipped: Range<u64>, vote: HeldVote) -> bool {
        let limit = self.limits.ranges_per_sender;
        match self.index(sender).filter(|_| *sender != self.me) {
            Some(i) => self.votes[i].insert(clipped, vote, limit),
            None => false,
        }
    }

    /// Records a verified all-fast-⊥ path vote.
    pub fn insert_path_vote(
        &mut self,
        sender: &NodeId,
        clipped: Range<u64>,
        path_vote: HeldPathVote,
    ) -> bool {
        let limit = self.limits.ranges_per_sender;
        match self.index(sender).filter(|_| *sender != self.me) {
            Some(i) => self.path_votes[i].insert(clipped, path_vote, limit),
            None => false,
        }
    }

    /// Records `Finalized(empty)` of `sender` for `clipped`.
    pub fn insert_finalized_empty(&mut self, sender: &NodeId, clipped: Range<u64>) -> bool {
        let limit = self.limits.ranges_per_sender;
        match self.index(sender).filter(|_| *sender != self.me) {
            Some(i) => self.finalized[i].insert(clipped, (), limit),
            None => false,
        }
    }

    /// Records a non-empty `Finalized` of `sender` for `slot` (one per
    /// sender and slot, the first kept). Beyond the per-sender limit the
    /// sender's highest slot is dropped: the slots nearest the cap first.
    pub fn insert_finalized(&mut self, sender: &NodeId, slot: u64, metablock: Metablock) -> bool {
        let Some(i) = self.index(sender).filter(|_| *sender != self.me) else {
            return false;
        };
        if slot < self.cap || slot >= self.cap.saturating_add(self.limits.window) {
            return false;
        }
        match self.nonempty.entry(slot).or_default().entry(i) {
            MapEntry::Occupied(_) => return false,
            MapEntry::Vacant(vacant) => {
                vacant.insert(metablock.clone());
            }
        }
        let count = self
            .tally
            .entry(slot)
            .or_default()
            .entry(OrdMap(metablock.clone()))
            .or_default();
        *count += 1;
        if *count >= self.q.weak {
            self.weak_reached.entry(slot).or_insert(metablock);
        }
        self.nonempty_per_sender[i] += 1;
        if self.nonempty_per_sender[i] > self.limits.finalized_per_sender {
            let highest = self
                .nonempty
                .iter()
                .rev()
                .find(|(_, senders)| senders.contains_key(&i))
                .map(|(slot, _)| *slot)
                .expect("the sender has entries");
            self.remove_nonempty(highest, i);
            return highest != slot;
        }
        true
    }

    fn remove_nonempty(&mut self, slot: u64, i: usize) {
        let Some(senders) = self.nonempty.get_mut(&slot) else {
            return;
        };
        let Some(metablock) = senders.remove(&i) else {
            return;
        };
        self.nonempty_per_sender[i] -= 1;
        if senders.is_empty() {
            self.nonempty.remove(&slot);
        }
        let tally = self.tally.get_mut(&slot).expect("tallied");
        let key = OrdMap(metablock);
        let count = tally.get_mut(&key).expect("tallied");
        *count -= 1;
        if *count == 0 {
            tally.remove(&key);
        }
        if self.weak_reached.get(&slot) == Some(&key.0)
            && tally.get(&key).is_none_or(|c| *c < self.q.weak)
        {
            self.weak_reached.remove(&slot);
            // another metablock may still have weak senders (f + 1 < n)
            if let Some((OrdMap(other), _)) = tally.iter().find(|(_, c)| **c >= self.q.weak) {
                self.weak_reached.insert(slot, other.clone());
            }
        }
        if tally.is_empty() {
            self.tally.remove(&slot);
        }
    }

    /// The validator declined `slots`: its all-⊥ votes. Returns the grown
    /// runs, signed, to broadcast.
    pub fn decline(
        &mut self,
        slots: &IntervalSet,
        signer: &dyn PqSigner,
    ) -> Vec<SignedRange<super::message::VoteKind>> {
        self.own_votes.extend(slots, self.me, signer)
    }

    /// Own all-⊥ votes, of declined slots or cast by opened instances
    /// (`BotCast::Vote`), into `V[me]` unsigned; [`Self::sign_votes`] signs
    /// them, once per grown run for everything added at one instant.
    pub fn add_votes(&mut self, slots: &IntervalSet) {
        self.own_votes
            .insert_unsigned(&slots.difference(self.own_votes.set()));
    }

    /// Signs the runs containing `slots`, one signature each.
    pub fn sign_votes(
        &mut self,
        slots: &IntervalSet,
        signer: &dyn PqSigner,
    ) -> Vec<SignedRange<super::message::VoteKind>> {
        self.own_votes.sign_touching(slots, self.me, signer)
    }

    /// Own all-fast-⊥ path votes cast by instances (`BotCast::PathVote`),
    /// unsigned as rule 1's; [`Self::sign_path_votes`] signs them.
    pub fn add_path_votes(&mut self, slots: &IntervalSet) {
        self.own_path_votes
            .insert_unsigned(&slots.difference(self.own_path_votes.set()));
    }

    /// `Finalized(empty)` of instances (`BotCast::Finalized`), into `F[me]`.
    /// Their slots have an instance, so the rules do not read them as the
    /// book's own decisions.
    pub fn add_finalized(&mut self, slots: &IntervalSet) {
        self.own_finalized = self.own_finalized.union(slots);
    }

    /// Signs the own path votes rule 1 added (they are in the set already).
    pub fn sign_path_votes(
        &mut self,
        slots: &IntervalSet,
        signer: &dyn PqSigner,
    ) -> Vec<SignedRange<super::message::PathVoteKind>> {
        self.own_path_votes.sign_touching(slots, self.me, signer)
    }

    pub fn own_votes(&self) -> &OwnRanges<super::message::VoteKind> {
        &self.own_votes
    }

    pub fn own_path_votes(&self) -> &OwnRanges<super::message::PathVoteKind> {
        &self.own_path_votes
    }

    pub fn own_finalized(&self) -> &IntervalSet {
        &self.own_finalized
    }

    /// How the book finalized `slot`, if it did: on the fast path (rule 2)
    /// or through the gadget (rule 3).
    pub fn finalized_path(&self, slot: u64) -> Option<crate::finalization::PqPath> {
        use crate::finalization::PqPath;
        match (self.own_finalized.contains(slot), self.fast.contains(slot)) {
            (false, _) => None,
            (true, true) => Some(PqPath::Fast),
            (true, false) => Some(PqPath::Gadget),
        }
    }

    /// Applies the rules to fixpoint over `regions`. Rule 1 adds to `P[me]`
    /// but signs nothing: the caller signs [`BookStep::path_votes`] with
    /// [`Self::sign_path_votes`].
    pub fn evaluate(&mut self, regions: &Regions) -> BookStep {
        let mut out = BookStep::default();
        let excluded = regions
            .excluded
            .union(&self.halted)
            .union(&self.materialized);
        let declined = IntervalSet::from_range(regions.declined.clone()).difference(&excluded);
        let mut active = declined
            .union(&IntervalSet::from_range(regions.passive.clone()))
            .difference(&excluded);
        active.trim_below(self.cap);
        let declined = declined.clip(self.cap..u64::MAX);
        let Some(bounds) = active.first().zip(active.last()) else {
            return out;
        };
        let bounds = bounds.0..bounds.1 + 1;
        loop {
            let mut changed = false;

            // rule 1, declined slots only
            let votes = self.unions(Kind::Vote, &bounds);
            let path = quorum_cover(&votes, self.q.strong, bounds.clone())
                .intersection(&declined)
                .difference(self.own_path_votes.set());
            if !path.is_empty() {
                self.own_path_votes.insert_unsigned(&path);
                out.path_votes = out.path_votes.union(&path);
                changed = true;
            }

            // rule 2, declined slots only
            let path_votes = self.unions(Kind::PathVote, &bounds);
            let fast = quorum_cover(&path_votes, self.q.strong, bounds.clone())
                .intersection(&declined)
                .difference(&self.own_finalized);
            if !fast.is_empty() {
                self.fast = self.fast.union(&fast);
                self.own_finalized = self.own_finalized.union(&fast);
                out.fast = out.fast.union(&fast);
                changed = true;
            }

            // rule 3, empty
            let finalized = self.unions(Kind::Finalized, &bounds);
            let gadget = quorum_cover(&finalized, self.q.weak, bounds.clone())
                .intersection(&active)
                .difference(&self.own_finalized);
            if !gadget.is_empty() {
                self.own_finalized = self.own_finalized.union(&gadget);
                out.gadget = out.gadget.union(&gadget);
                changed = true;
            }
            let halts = quorum_cover(&finalized, self.q.strong, bounds.clone())
                .intersection(&active)
                .difference(&self.halted);
            if !halts.is_empty() {
                debug_assert!(self.own_finalized.covers_set(&halts));
                self.halted = self.halted.union(&halts);
                active = active.difference(&halts);
                out.halts = out.halts.union(&halts);
                changed = true;
            }

            // rule 3, non-empty: an instance takes over (R-5: from the
            // slots that reached weak, not a recount)
            let materialize: Vec<(u64, Metablock)> = self
                .weak_reached
                .range(bounds.clone())
                .filter(|(slot, _)| active.contains(**slot) && !self.own_finalized.contains(**slot))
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

    // the per-validator sets of `kind` within `bounds`, the own one included
    fn unions(&self, kind: Kind, bounds: &Range<u64>) -> Vec<IntervalSet> {
        let me = self.index(&self.me);
        let mut sets: Vec<IntervalSet> = match kind {
            Kind::Vote => self.votes.iter().map(KeptRanges::union).collect(),
            Kind::PathVote => self.path_votes.iter().map(KeptRanges::union).collect(),
            Kind::Finalized => self.finalized.iter().map(KeptRanges::union).collect(),
        };
        if let Some(me) = me {
            sets[me] = match kind {
                Kind::Vote => self.own_votes.set().clone(),
                Kind::PathVote => self.own_path_votes.set().clone(),
                Kind::Finalized => self.own_finalized.clone(),
            };
        }
        sets.into_iter()
            .map(|set| set.clip(bounds.clone()))
            .filter(|set| !set.is_empty())
            .collect()
    }

    /// The other validators' entries for `slot`, to seed an instance.
    pub fn entries(&self, slot: u64) -> SlotEntries {
        let mut entries = SlotEntries::default();
        for (i, node) in self.validators.iter().enumerate() {
            if *node == self.me {
                continue;
            }
            if let Some((_, vote)) = self.votes[i].covering(slot) {
                entries.votes.push((*node, vote.clone()));
            }
            if let Some((_, path_vote)) = self.path_votes[i].covering(slot) {
                entries.path_votes.push((*node, path_vote.clone()));
            }
            if self.finalized[i].covering(slot).is_some() {
                entries.finalized_empty.push(*node);
            }
        }
        if let Some(senders) = self.nonempty.get(&slot) {
            for (i, metablock) in senders {
                entries
                    .finalized
                    .push((self.validators[*i], metablock.clone()));
            }
        }
        entries
    }

    /// The instance of `slot` is gone (halted); the book has nothing more
    /// to do there.
    pub fn mark_halted(&mut self, slot: u64) {
        if slot >= self.cap {
            self.halted.insert(slot..slot + 1);
        }
    }

    /// Drops everything below the new cap.
    pub fn trim(&mut self, cap: u64) {
        if cap <= self.cap {
            return;
        }
        self.cap = cap;
        for kept in &mut self.votes {
            kept.trim_below(cap);
        }
        for kept in &mut self.path_votes {
            kept.trim_below(cap);
        }
        for kept in &mut self.finalized {
            kept.trim_below(cap);
        }
        let above = self.nonempty.split_off(&cap);
        for senders in std::mem::replace(&mut self.nonempty, above).into_values() {
            for i in senders.into_keys() {
                self.nonempty_per_sender[i] -= 1;
            }
        }
        self.tally = self.tally.split_off(&cap);
        self.weak_reached = self.weak_reached.split_off(&cap);
        self.own_votes.trim_below(cap);
        self.own_path_votes.trim_below(cap);
        for set in [
            &mut self.own_finalized,
            &mut self.fast,
            &mut self.halted,
            &mut self.materialized,
        ] {
            set.trim_below(cap);
        }
    }

    /// Kept ranges and tally entries, for the memory bound tests.
    pub fn footprint(&self) -> usize {
        let ranges: usize = self.votes.iter().map(KeptRanges::len).sum::<usize>()
            + self.path_votes.iter().map(KeptRanges::len).sum::<usize>()
            + self.finalized.iter().map(KeptRanges::len).sum::<usize>();
        ranges + self.nonempty_per_sender.iter().sum::<usize>()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use proptest::prelude::*;

    use super::*;
    use crate::{
        schedule::message::{RangePathVote, RangeVote},
        sig::StubPq,
        slot::Held,
        types::ProposalMap,
    };

    const N: usize = 4;

    fn ids() -> Arc<[NodeId]> {
        (0..N as u64).map(NodeId::dummy).collect()
    }

    fn book(limits: BookLimits) -> DeclineBook {
        DeclineBook::new(Quorum::new(N), ids(), NodeId::dummy(0), limits, 0)
    }

    fn vote(sender: u64, range: Range<u64>) -> HeldVote {
        let id = NodeId::dummy(sender);
        Held::Range(RangeVote::sign(
            SlotRange::from_range(range).unwrap(),
            id,
            &StubPq::default().signer(id),
        ))
    }

    fn path_vote(sender: u64, range: Range<u64>) -> HeldPathVote {
        let id = NodeId::dummy(sender);
        Held::Range(RangePathVote::sign(
            SlotRange::from_range(range).unwrap(),
            id,
            &StubPq::default().signer(id),
        ))
    }

    fn regions(declined: Range<u64>) -> Regions {
        Regions {
            declined,
            passive: 0..0,
            excluded: IntervalSet::new(),
        }
    }

    fn signer() -> crate::sig::StubPqSigner {
        StubPq::default().signer(NodeId::dummy(0))
    }

    fn x(byte: u8) -> Metablock {
        ProposalMap::new(2, |j| match j {
            0 => Entry::Root(crate::types::test_util::pid(byte)),
            _ => Entry::Bot,
        })
    }

    #[test]
    fn a_stall_is_decided_in_one_evaluation_per_rule() {
        let mut book = book(BookLimits::default());
        let declined = IntervalSet::from_range(10..1_010);
        let own = book.decline(&declined, &signer());
        assert_eq!(own.len(), 1, "one signature for the whole run");
        assert_eq!(own[0].range.as_range(), 10..1_010);
        for sender in 1..3 {
            let id = NodeId::dummy(sender);
            assert!(book.admits(&id, Kind::Vote, &(10..1_010)));
            book.insert_vote(&id, 10..1_010, vote(sender, 10..1_010));
        }
        let step = book.evaluate(&regions(10..1_010));
        assert_eq!(step.path_votes, declined);
        assert!(step.fast.is_empty(), "the others' path votes are missing");
        let signed = book.sign_path_votes(&step.path_votes, &signer());
        assert_eq!(signed.len(), 1);
        for sender in 1..3 {
            book.insert_path_vote(
                &NodeId::dummy(sender),
                10..1_010,
                path_vote(sender, 10..1_010),
            );
        }
        let step = book.evaluate(&regions(10..1_010));
        assert_eq!(step.fast, declined);
        assert!(step.halts.is_empty(), "our Finalized alone is not 2f+1");
        for sender in 1..3 {
            book.insert_finalized_empty(&NodeId::dummy(sender), 10..1_010);
        }
        let step = book.evaluate(&regions(10..1_010));
        assert_eq!(step.halts, declined);
        assert_eq!(
            book.finalized_path(500),
            Some(crate::finalization::PqPath::Fast)
        );
        // nothing more to do; the footprint is per range, not per slot
        assert!(book.evaluate(&regions(10..1_010)).is_empty());
        assert!(book.footprint() <= 3 * 2);
    }

    #[test]
    fn excluded_and_opened_slots_are_left_alone() {
        let mut book = book(BookLimits::default());
        book.decline(&IntervalSet::from_range(0..10), &signer());
        for sender in 1..3 {
            book.insert_vote(&NodeId::dummy(sender), 0..10, vote(sender, 0..10));
        }
        let mut regions = regions(3..10);
        regions.excluded.insert(5..6);
        let step = book.evaluate(&regions);
        assert_eq!(step.path_votes, IntervalSet::from_iter([3..5, 6..10]));
    }

    #[test]
    fn passive_slots_only_run_the_gadget() {
        let mut book = book(BookLimits::default());
        for sender in 1..4 {
            let id = NodeId::dummy(sender);
            book.insert_vote(&id, 0..10, vote(sender, 0..10));
            book.insert_path_vote(&id, 0..10, path_vote(sender, 0..10));
        }
        let regions = Regions {
            declined: 0..0,
            passive: 0..10,
            excluded: IntervalSet::new(),
        };
        assert!(book.evaluate(&regions).is_empty());
        book.insert_finalized_empty(&NodeId::dummy(1), 0..10);
        assert!(book.evaluate(&regions).is_empty(), "f + 1 = 2");
        book.insert_finalized_empty(&NodeId::dummy(2), 0..4);
        let step = book.evaluate(&regions);
        assert_eq!(step.gadget, IntervalSet::from_range(0..4));
        // with our own Finalized: 2f+1 = 3
        assert_eq!(step.halts, IntervalSet::from_range(0..4));
        assert!(book.own_votes().set().is_empty() && book.own_path_votes().set().is_empty());
    }

    #[test]
    fn non_empty_finalized_materializes_once_at_weak() {
        let mut book = book(BookLimits::default());
        book.decline(&IntervalSet::from_range(0..10), &signer());
        book.insert_finalized(&NodeId::dummy(1), 4, x(1));
        book.insert_finalized(&NodeId::dummy(2), 4, x(2));
        assert!(book.evaluate(&regions(0..10)).is_empty(), "no two match");
        book.insert_finalized(&NodeId::dummy(3), 4, x(1));
        let step = book.evaluate(&regions(0..10));
        assert_eq!(step.materialize, vec![(4, x(1))]);
        assert!(book.evaluate(&regions(0..10)).is_empty());
        let entries = book.entries(4);
        assert_eq!(entries.finalized.len(), 3);
        assert!(entries.votes.is_empty());
    }

    // R-5: the tally is kept for [cap, cap + window) and updated on
    // eviction: a slot that lost its weak senders does not materialize
    #[test]
    fn the_nonempty_tally_is_windowed_and_incremental() {
        let limits = BookLimits {
            ranges_per_sender: 8,
            finalized_per_sender: 1,
            window: 10,
        };
        let mut book = book(limits);
        book.decline(&IntervalSet::from_range(0..20), &signer());
        assert!(
            !book.insert_finalized(&NodeId::dummy(1), 10, x(1)),
            "beyond the window"
        );
        book.insert_finalized(&NodeId::dummy(1), 4, x(1));
        book.insert_finalized(&NodeId::dummy(2), 5, x(1));
        // sender 2's second entry evicts its highest, slot 5
        book.insert_finalized(&NodeId::dummy(2), 4, x(1));
        book.insert_finalized(&NodeId::dummy(3), 5, x(1));
        let step = book.evaluate(&regions(0..20));
        assert_eq!(
            step.materialize,
            vec![(4, x(1))],
            "slot 5 has one sender left"
        );
        book.trim(5);
        assert!(
            book.insert_finalized(&NodeId::dummy(1), 14, x(1)),
            "the window moved"
        );
    }

    #[test]
    fn the_tally_and_the_ranges_stay_bounded_per_sender() {
        let limits = BookLimits {
            ranges_per_sender: 2,
            finalized_per_sender: 3,
            window: 1_000,
        };
        let mut book = book(limits);
        let byzantine = NodeId::dummy(3);
        for slot in 0..100 {
            book.insert_finalized(&byzantine, slot, x(slot as u8));
            book.insert_vote(
                &byzantine,
                slot * 2..slot * 2 + 1,
                vote(3, slot * 2..slot * 2 + 1),
            );
        }
        assert_eq!(book.footprint(), 2 + 3);
        // the slots nearest the cap are the ones kept
        assert_eq!(book.entries(1).finalized.len(), 1);
        assert_eq!(book.entries(2).votes.len(), 1);
        assert!(book.entries(50).finalized.is_empty());
        book.trim(2);
        assert_eq!(book.footprint(), 1 + 1);
    }

    #[test]
    fn own_ranges_sign_grown_runs_and_keep_a_proof_per_slot() {
        let mut own = OwnRanges::<super::super::message::VoteKind>::default();
        let me = NodeId::dummy(0);
        let signed = own.extend(&IntervalSet::from_iter([3..5, 8..9]), me, &signer());
        assert_eq!(signed.len(), 2);
        let signed = own.extend(&IntervalSet::from_range(5..8), me, &signer());
        assert_eq!(
            signed
                .iter()
                .map(|s| s.range.as_range())
                .collect::<Vec<_>>(),
            vec![3..9]
        );
        assert!(
            own.extend(&IntervalSet::from_range(4..6), me, &signer())
                .is_empty()
        );
        assert_eq!(own.covering(4).unwrap().range.as_range(), 3..9);
        assert_eq!(own.runs_above(0).len(), 1);
        own.trim_below(6);
        assert_eq!(own.runs_above(6)[0].range.as_range(), 3..9, "kept whole");
        own.trim_below(9);
        assert!(own.runs_above(0).is_empty());
        assert!(own.covering(8).is_none());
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
        fn evaluate(
            &mut self,
            declined: &Range<u64>,
            passive: &Range<u64>,
            excluded: &BTreeSet<u64>,
        ) {
            let q = Quorum::new(N);
            let count =
                |m: &BTreeMap<u64, BTreeSet<u64>>, s: u64| m.get(&s).map_or(0, BTreeSet::len);
            loop {
                let mut changed = false;
                for s in 0..64u64 {
                    let is_declined = declined.contains(&s);
                    let active = (is_declined || passive.contains(&s))
                        && !excluded.contains(&s)
                        && !self.halted.contains(&s)
                        && !self.materialized.contains(&s);
                    if !active {
                        continue;
                    }
                    if is_declined && count(&self.v, s) >= q.strong && self.own_p.insert(s) {
                        self.p.entry(s).or_default().insert(0);
                        changed = true;
                    }
                    if is_declined && count(&self.p, s) >= q.strong && self.finalized.insert(s) {
                        self.f.entry(s).or_default().insert(0);
                        changed = true;
                    }
                    if count(&self.f, s) >= q.weak && self.finalized.insert(s) {
                        self.f.entry(s).or_default().insert(0);
                        changed = true;
                    }
                    if count(&self.f, s) >= q.strong && self.halted.insert(s) {
                        changed = true;
                    }
                    if !self.finalized.contains(&s) && !self.halted.contains(&s) {
                        let mut tally: BTreeMap<u8, usize> = BTreeMap::new();
                        for byte in self.x.get(&s).into_iter().flat_map(|m| m.values()) {
                            *tally.entry(*byte).or_default() += 1;
                        }
                        if tally.values().any(|c| *c >= q.weak) {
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
        Vote(u64, Range<u64>),
        PathVote(u64, Range<u64>),
        Finalized(u64, Range<u64>),
        NonEmpty(u64, u64, u8),
        Evaluate {
            declined: Range<u64>,
            passive_end: u64,
            excluded: u64,
        },
    }

    fn range() -> impl Strategy<Value = Range<u64>> {
        (0u64..56, 1u64..12).prop_map(|(start, len)| start..start + len)
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            2 => range().prop_map(Op::Decline),
            3 => (1u64..4, range()).prop_map(|(s, r)| Op::Vote(s, r)),
            3 => (1u64..4, range()).prop_map(|(s, r)| Op::PathVote(s, r)),
            3 => (1u64..4, range()).prop_map(|(s, r)| Op::Finalized(s, r)),
            2 => (1u64..4, 0u64..64, 0u8..2).prop_map(|(s, slot, b)| Op::NonEmpty(s, slot, b)),
            3 => (range(), 0u64..20, 0u64..64).prop_map(|(declined, passive_end, excluded)| {
                Op::Evaluate { declined, passive_end, excluded }
            }),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn the_book_matches_a_per_slot_model(ops in prop::collection::vec(op(), 1..40)) {
            let mut book = book(BookLimits { ranges_per_sender: 1_000, finalized_per_sender: 1_000, window: 1_000 });
            let mut model = Model::default();
            let mut excluded_all = BTreeSet::new();
            let mut out = BookStep::default();
            for op in ops {
                match op {
                    Op::Decline(r) => {
                        book.decline(&IntervalSet::from_range(r.clone()), &signer());
                        for s in r {
                            model.v.entry(s).or_default().insert(0);
                        }
                    }
                    Op::Vote(sender, r) => {
                        book.insert_vote(&NodeId::dummy(sender), r.clone(), vote(sender, r.clone()));
                        for s in r {
                            model.v.entry(s).or_default().insert(sender);
                        }
                    }
                    Op::PathVote(sender, r) => {
                        book.insert_path_vote(&NodeId::dummy(sender), r.clone(), path_vote(sender, r.clone()));
                        for s in r {
                            model.p.entry(s).or_default().insert(sender);
                        }
                    }
                    Op::Finalized(sender, r) => {
                        book.insert_finalized_empty(&NodeId::dummy(sender), r.clone());
                        for s in r {
                            model.f.entry(s).or_default().insert(sender);
                        }
                    }
                    Op::NonEmpty(sender, slot, byte) => {
                        let first = book.insert_finalized(&NodeId::dummy(sender), slot, x(byte));
                        let entry = model.x.entry(slot).or_default();
                        prop_assert_eq!(first, !entry.contains_key(&sender));
                        entry.entry(sender).or_insert(byte);
                    }
                    Op::Evaluate { declined, passive_end, excluded } => {
                        // an excluded slot stays excluded (an instance or a halt)
                        excluded_all.insert(excluded);
                        let regions = Regions {
                            declined: declined.clone(),
                            passive: 0..passive_end,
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
                        model.evaluate(&declined, &(0..passive_end), &excluded_all);
                        let own_p: BTreeSet<u64> = book.own_path_votes().set().elements().collect();
                        prop_assert_eq!(&own_p, &model.own_p);
                        let fin: BTreeSet<u64> = book.own_finalized().elements().collect();
                        prop_assert_eq!(&fin, &model.finalized);
                        let halted: BTreeSet<u64> = out.halts.elements().collect();
                        prop_assert_eq!(&halted, &model.halted);
                        let mat: BTreeSet<u64> = out.materialize.iter().map(|(s, _)| *s).collect();
                        prop_assert_eq!(&mat, &model.materialized);
                        // fast and gadget are disjoint and make up the finalized set
                        prop_assert!(out.fast.intersection(&out.gadget).is_empty());
                        prop_assert_eq!(out.fast.union(&out.gadget), book.own_finalized().clone());
                        // never a path vote or a fast finalization outside a declined region
                        prop_assert!(book.own_finalized().covers_set(&out.halts));
                    }
                }
            }
        }
    }
}
