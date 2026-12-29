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

//! One instance of Quantum Chorus (paper Alg. 1). A handler records its event
//! and then applies every rule whose condition holds, in the order of the
//! steps; no step enables an earlier one, so one pass is enough. The time
//! guards read `now`, never which timer woke the instance.
//!
//! On the fixed schedule a slot has two modes. An opened slot participates:
//! every rule of Alg. 1. A slot the gate declined at its deadline does not,
//! until the gate opens it: its all-⊥ vote is cast, and it takes only the
//! steps of the empty outcome (the all-fast-⊥ path vote from a quorum of ⊥
//! votes on every lane, the fast finalization of the empty metablock) and
//! of the halting gadget, for any metablock. It never votes for a root,
//! never casts a fallback entry, adopts or runs the fallback, and it takes
//! only all-⊥ votes and all-fast-⊥ path votes from the others: the rest is
//! owed to it from its opening, by the senders' repeats. So it holds no
//! vote for a root of another validator: it has no candidate to pin, and
//! its path vote waits for no data. A metablock with a root that it
//! finalizes through the gadget is pinned as in an opened slot, and at the
//! halt with every validator.
//!
//! An own message with every entry ⊥ that is cast at or after the deadline
//! is not broadcast per slot: the instance reports it ([`PqSlotOutput::Ranged`])
//! and the runtime sends it in the validator's range of that kind. A range
//! of another validator that covers the slot reaches the instance through
//! [`QuantumChorus::inject`], as that sender's per-slot message.
//!
//! deviation(P-fallback-on-demand): a validator that finalized the slot, on
//! any path, before it started the fallback starts it only once another
//! validator sent it a Coda message for the slot. A validator that has not
//! finalized starts it as in Alg. 1, so whoever needs the fallback asks for
//! it with its first Coda message, and the others join within Δ. Without
//! the rule every validator starts the fallback in every slot that it
//! finalizes after `D + 2Δ`, also when all of them finalize on the fast
//! path together and the halting gadget ends the slot one message later:
//! after a long stall that is every slot that was open in it.

use std::{
    collections::{BTreeMap, VecDeque},
    mem,
};

use monad_mcp_common::{SlotRecipients, SlotScoped as _};
use monad_mcp_epoch::stub::{EpochHandle, SlotOutOfBound};
use monad_pq_api::{
    ChorusDACommand, ChorusDAEvent, CommitPath, Entry, Lane, Lanes, Metablock, NodeId, Outbound,
    ProposalId, RepeatUntil, Slot, Timestamp, ValidatorIndex, ValidatorSet,
};
use monad_pq_coda::Choice;

pub use super::context::{ChorusConfig, ChorusContext};
use super::{
    super::{
        halting::HaltingGadget,
        message::{CadenceWireMsg, LaneMessage, PathEntry, RangeKind},
        persist::SlotPersist,
    },
    PqSlotConsensus, PqSlotOutput,
    availability::Availability,
    fallback::Fallback,
    pins::Pins,
    rounds::{LaneRounds, Round},
};

// deviation(F-dedup-first): the failed checks remembered under each sender id.
// No sender is cut off for them: its id may be forged (F-transport-auth).
const MAX_FORGERIES: usize = 8;

// Wakes only: every rule reads the time itself.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ChorusTimer {
    // D + Delta
    PathVote,
    // D + 2 Delta
    Adoption,
    // the earliest timer of the fallback
    Coda,
}

/// Which of the own messages of a slot travel in the validator's ranges.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub struct InRanges {
    pub vote: bool,
    pub path_vote: bool,
    pub finalized: bool,
}

/// What a validator already cast, without an instance, in a slot it
/// declined: the all-⊥ vote always, and what the decline book decided.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub struct DeclineSeed {
    /// the all-fast-⊥ path vote
    pub path_vote: bool,
    /// finalized the empty metablock on this path; committed already
    pub finalized: Option<CommitPath>,
}

pub struct QuantumChorus {
    context: ChorusContext,
    deadline: Timestamp,
    // a rule ran at or after the deadline
    past_deadline: bool,
    // false: declined and not opened
    participating: bool,
    in_ranges: InRanges,

    // the own messages and decisions; every broadcast is in it before it
    // leaves. `unsaved`: it changed in the running call.
    record: SlotPersist,
    unsaved: bool,

    availability: Lanes<Availability>,
    votes: Round<Entry>,
    path_votes: Round<PathEntry>,
    fallback: Fallback,
    halting: HaltingGadget<Metablock>,

    speculated: bool,
    pins: Pins,
    // digests, the oldest first
    forgeries: BTreeMap<ValidatorIndex, VecDeque<[u8; 32]>>,
    coda_wake: Option<Timestamp>,
    // Another validator sent a Coda message for the slot while it took part.
    // Not in the record: the senders repeat their Coda messages for as
    // long as they have not halted the slot.
    asked: bool,
    // the fallback's record of a recovered slot, resumed when the gate
    // opens the slot again
    fallback_deferred: bool,
    steps_scheduled: bool,
    outputs: VecDeque<PqSlotOutput<Self>>,
}

impl PqSlotConsensus for QuantumChorus {
    type Config = ChorusConfig;
    type Context = ChorusContext;
    type Message = CadenceWireMsg;
    type Timer = ChorusTimer;
    type LocalIn = ChorusDAEvent;
    type LocalOut = ChorusDACommand;
    type Persist = SlotPersist;

    fn context_at(
        config: &ChorusConfig,
        slot: Slot,
        epoch_handle: &EpochHandle,
    ) -> Result<ChorusContext, SlotOutOfBound> {
        ChorusContext::at(config, slot, epoch_handle)
    }

    fn new(context: ChorusContext, deadline: Timestamp) -> Self {
        let mut chorus = Self::with_record(context, deadline, SlotPersist::default());
        chorus.schedule_steps();
        chorus
    }

    fn recover(context: ChorusContext, deadline: Timestamp, record: SlotPersist) -> Self {
        Self::with_record(context, deadline, record)
    }

    // deviation(F-recover-replay): the signatures are deterministic, so the
    // messages are the ones sent before. What travels in the validator's
    // ranges is sent again by the runtime.
    fn resume(&mut self, now: Timestamp) {
        let first = self.outputs.len();
        let me = self.context.me;
        let record = self.record.clone();
        if let Some(entries) = record.vote {
            self.votes.add(me, &entries);
            if !self.in_ranges.vote {
                self.send_vote(entries);
            }
        }
        if let Some(entries) = record.path_vote {
            self.path_votes.add(me, &entries);
            if !self.in_ranges.path_vote {
                self.send_path_vote(entries);
            }
        }
        // A slot recovered before the gate opens it again takes no step of
        // the fallback: it may stay declined, outside the B slots the gate
        // counts. A halted slot sends its fallback messages again.
        if let Some(lanes) = record.coda {
            if self.participating || record.halted {
                self.fallback = Fallback::recover(&self.context, &lanes, now);
                self.collect_fallback();
            } else {
                self.fallback_deferred = true;
            }
        }
        if let Some((metablock, path)) = record.finalized {
            self.announce(metablock, path, true);
        }
        if record.halted {
            self.complete();
        } else {
            if self.participating {
                self.schedule_steps();
            }
            self.apply_rules(now);
        }
        // the fallback may have sent something new while it recovered
        self.save(first);
    }

    fn is_halted(&self) -> bool {
        self.record.halted
    }

    fn handle_deadline(&mut self, now: Timestamp) {
        self.advance(now);
    }

    fn handle_message(&mut self, now: Timestamp, sender: NodeId, message: CadenceWireMsg) {
        let Some(sender) = self.context.validator(&sender) else {
            return;
        };
        // deviation(P-self-direct): an own message counts when it is sent
        if self.is_halted() || sender == self.context.me || message.slot() != self.context.slot {
            return;
        }
        if self.record_message(now, sender, message) {
            self.advance(now);
        }
    }

    fn handle_timer(&mut self, now: Timestamp, timer: ChorusTimer) {
        if self.is_halted() {
            return;
        }
        if timer == ChorusTimer::Coda {
            self.fallback.handle_due(now);
        }
        self.advance(now);
    }

    fn handle_input(&mut self, now: Timestamp, ChorusDAEvent { j, event }: ChorusDAEvent) {
        if self.is_halted() || !self.context.has_proposer(j) {
            return;
        }
        self.availability[j].ingest(event, now <= self.deadline);
        self.advance(now);
    }

    fn poll(&mut self) -> Option<PqSlotOutput<Self>> {
        self.outputs.pop_front()
    }
}

// the fixed schedule: declined slots and the ranges
impl QuantumChorus {
    /// An instance for a slot the validator declined at its deadline and
    /// has not opened: its all-⊥ vote is cast, in the validator's range. It
    /// sends nothing that conflicts with the seed and does not commit again
    /// what the seed finalized.
    pub fn declined(context: ChorusContext, deadline: Timestamp, seed: DeclineSeed) -> Self {
        let mut chorus = Self::with_record(context, deadline, SlotPersist::default());
        chorus.participating = false;
        chorus.past_deadline = true;
        let me = chorus.context.me;
        let vote = chorus.empty();
        chorus.votes.add(me, &vote);
        chorus.record.vote = Some(vote);
        chorus.in_ranges.vote = true;
        if seed.path_vote {
            let path_vote = chorus.all_fast_empty();
            chorus.path_votes.add(me, &path_vote);
            chorus.record.path_vote = Some(path_vote);
            chorus.in_ranges.path_vote = true;
        }
        if let Some(path) = seed.finalized {
            let empty = chorus.empty();
            chorus.halting.record(me, empty.clone());
            chorus.record.finalized = Some((empty, path));
            chorus.in_ranges.finalized = true;
            chorus.speculated = true;
        }
        chorus.unsaved = true;
        chorus
    }

    /// As `recover`, for the fixed schedule: the instance does not
    /// participate until the gate opens the slot again, and `in_ranges`
    /// names the own messages that the validator's persisted ranges cover.
    /// A message a range covers and the record lacks was cast with every
    /// entry ⊥: the record is completed, so the slot casts no other.
    pub fn recovered(
        context: ChorusContext,
        deadline: Timestamp,
        mut record: SlotPersist,
        in_ranges: InRanges,
        range_path: CommitPath,
    ) -> Self {
        let num_lanes = context.num_lanes();
        let empty = || Lanes::new(num_lanes, |_| Entry::Excluded);
        let mut unsaved = false;
        if in_ranges.vote && record.vote.is_none() {
            record.vote = Some(empty());
            unsaved = true;
        }
        if in_ranges.path_vote && record.path_vote.is_none() {
            record.path_vote = Some(Lanes::new(num_lanes, |_| PathEntry::Fast(Entry::Excluded)));
            unsaved = true;
        }
        if in_ranges.finalized && record.finalized.is_none() {
            record.finalized = Some((empty(), range_path));
            unsaved = true;
        }
        let mut chorus = Self::recover(context, deadline, record);
        chorus.participating = false;
        chorus.in_ranges = in_ranges;
        chorus.unsaved = unsaved;
        chorus
    }

    pub fn is_participating(&self) -> bool {
        self.participating
    }

    /// The gate opened the slot: every rule of Alg. 1 from now on. The time
    /// guards stay relative to the deadline.
    pub fn participate(&mut self, now: Timestamp) {
        if self.participating {
            return;
        }
        self.participating = true;
        if self.is_halted() {
            return;
        }
        if mem::take(&mut self.fallback_deferred)
            && let Some(lanes) = self.record.coda.clone()
        {
            self.fallback = Fallback::recover(&self.context, &lanes, now);
        }
        self.schedule_steps();
        self.advance(now);
    }

    /// The deadline passed and the slot is not open: the all-⊥ vote, unless
    /// the slot voted before.
    pub fn decline(&mut self, now: Timestamp) {
        if self.participating || self.is_halted() {
            return;
        }
        let first = self.outputs.len();
        self.past_deadline = true;
        if self.record.vote.is_none() {
            self.cast_vote(self.empty());
        }
        self.apply_rules(now);
        self.save(first);
    }

    /// Messages with every entry ⊥ that the caller holds of other
    /// validators, from their ranges: each counts as that sender's per-slot
    /// message, the first of a sender kept. The caller verified them.
    pub fn inject(
        &mut self,
        now: Timestamp,
        casts: impl IntoIterator<Item = (ValidatorIndex, RangeKind)>,
    ) {
        if self.is_halted() {
            return;
        }
        for (sender, kind) in casts {
            if !self.is_other(sender) {
                continue;
            }
            match kind {
                RangeKind::Vote => {
                    if !self.votes.voters().contains(sender) {
                        self.votes.add(sender, &self.empty());
                    }
                }
                RangeKind::PathVote => {
                    if !self.path_votes.voters().contains(sender) {
                        self.path_votes.add(sender, &self.all_fast_empty());
                    }
                }
                RangeKind::Finalized => {
                    self.halting.record(sender, self.empty());
                }
            }
        }
        self.advance(now);
    }

    /// Whether a range of `sender` of this kind would add its message to
    /// the slot: the instance runs and holds no message of the sender of
    /// that kind.
    pub fn lacks(&self, sender: ValidatorIndex, kind: RangeKind) -> bool {
        if self.is_halted() || !self.is_other(sender) {
            return false;
        }
        match kind {
            RangeKind::Vote => !self.votes.voters().contains(sender),
            RangeKind::PathVote => !self.path_votes.voters().contains(sender),
            RangeKind::Finalized => !self.halting.has_recorded(sender),
        }
    }

    /// A `Finalized` the caller holds of another validator, received while
    /// the slot had no instance.
    pub fn inject_finalized(
        &mut self,
        now: Timestamp,
        sender: ValidatorIndex,
        metablock: Metablock,
    ) {
        if self.is_halted()
            || !self.is_other(sender)
            || !self.context.is_well_formed(&metablock, |entry| *entry)
        {
            return;
        }
        self.halting.record(sender, metablock);
        self.advance(now);
    }

    fn is_other(&self, sender: ValidatorIndex) -> bool {
        sender != self.context.me && sender.get() < self.context.quorums.num_validators()
    }

    fn empty(&self) -> Metablock {
        Lanes::new(self.context.num_lanes(), |_| Entry::Excluded)
    }

    fn all_fast_empty(&self) -> Lanes<PathEntry> {
        Lanes::new(self.context.num_lanes(), |_| {
            PathEntry::Fast(Entry::Excluded)
        })
    }
}

// received messages
impl QuantumChorus {
    // false if the message changes nothing. deviation(F-dedup-first): the
    // first valid vector of a sender counts, and a repeat is not verified.
    fn record_message(
        &mut self,
        now: Timestamp,
        sender: ValidatorIndex,
        message: CadenceWireMsg,
    ) -> bool {
        if !self.participating && !Self::is_owed_while_declined(&message) {
            return false;
        }
        match &message {
            CadenceWireMsg::Vote { entries, .. } => {
                let is_new = !self.votes.voters().contains(sender)
                    && self.context.is_well_formed(entries, |entry| *entry)
                    && self.is_signed_by(sender, &message);
                if is_new {
                    self.votes.add(sender, entries);
                }
                is_new
            }
            CadenceWireMsg::PathVote { entries, .. } => {
                let is_new = !self.path_votes.voters().contains(sender)
                    && self.context.is_well_formed(entries, PathEntry::value)
                    && self.is_signed_by(sender, &message);
                if is_new {
                    self.path_votes.add(sender, entries);
                }
                is_new
            }
            CadenceWireMsg::Finalized { metablock, .. } => {
                self.context.is_well_formed(metablock, |entry| *entry)
                    && self.halting.record(sender, metablock.clone())
            }
            CadenceWireMsg::Coda { messages, .. } => {
                for LaneMessage { lane, message } in messages {
                    let named = match message.value {
                        Choice::Value(entry) => entry,
                        Choice::Empty => Entry::Excluded,
                    };
                    if self.context.may_name(*lane, named) {
                        // counted before the own input, if this starts it
                        self.fallback.handle_message(now, sender, *lane, *message);
                        self.asked = true;
                    }
                }
                true
            }
            // the runtime verifies a range once and injects it
            CadenceWireMsg::RangeVote { .. }
            | CadenceWireMsg::RangePathVote { .. }
            | CadenceWireMsg::RangeFinalized { .. } => false,
        }
    }

    // a declined slot takes the messages of the empty outcome and of the
    // halting gadget only
    fn is_owed_while_declined(message: &CadenceWireMsg) -> bool {
        match message {
            CadenceWireMsg::Vote { entries, .. } => is_empty(entries),
            CadenceWireMsg::PathVote { entries, .. } => is_all_fast_empty(entries),
            CadenceWireMsg::Finalized { .. } => true,
            _ => false,
        }
    }

    fn is_signed_by(&mut self, sender: ValidatorIndex, message: &CadenceWireMsg) -> bool {
        let digest = *blake3::hash(&alloy_rlp::encode(message)).as_bytes();
        let known = self.forgeries.get(&sender);
        if known.is_some_and(|known| known.contains(&digest)) {
            return false;
        }
        if message.signature_valid(self.context.vote_key(sender)) {
            return true;
        }
        let known = self.forgeries.entry(sender).or_default();
        if known.len() == MAX_FORGERIES {
            known.pop_front();
        }
        known.push_back(digest);
        false
    }
}

// the steps of Alg. 1
impl QuantumChorus {
    fn with_record(context: ChorusContext, deadline: Timestamp, record: SlotPersist) -> Self {
        let num_lanes = context.num_lanes();
        Self {
            fallback: Fallback::new(&context),
            context,
            deadline,
            past_deadline: false,
            participating: true,
            in_ranges: InRanges::default(),
            record,
            unsaved: false,
            availability: Lanes::new_default(num_lanes),
            votes: Round::new(num_lanes),
            path_votes: Round::new(num_lanes),
            halting: HaltingGadget::default(),
            speculated: false,
            pins: Pins::default(),
            forgeries: BTreeMap::new(),
            coda_wake: None,
            asked: false,
            fallback_deferred: false,
            steps_scheduled: false,
            outputs: VecDeque::new(),
        }
    }

    // D + deltas * Delta
    fn after_deadline(&self, deltas: usize) -> Timestamp {
        self.deadline + self.context.delta * deltas
    }

    fn lane(&self, lane: Lane) -> LaneRounds<'_> {
        LaneRounds {
            quorums: &self.context.quorums,
            votes: self.votes.lane(lane),
            path_votes: self.path_votes.lane(lane),
            availability: &self.availability[lane],
        }
    }

    // the value of the rule for every lane, or None if it holds for one not
    fn every_lane<T>(&self, rule: impl Fn(LaneRounds<'_>) -> Option<T>) -> Option<Lanes<T>> {
        let lanes = self.availability.indices();
        let values: Option<Vec<T>> = lanes.map(|lane| rule(self.lane(lane))).collect();
        Lanes::from_vec(values?)
    }

    fn advance(&mut self, now: Timestamp) {
        if self.is_halted() {
            return;
        }
        let first = self.outputs.len();
        self.apply_rules(now);
        self.save(first);
    }

    fn apply_rules(&mut self, now: Timestamp) {
        self.past_deadline |= now >= self.deadline;
        self.vote(now);
        self.path_vote(now);
        self.speculate();
        // a declined slot finalizes only the empty metablock on the fast path
        if let Some(metablock) = self.every_lane(|lane| lane.fast_value())
            && (self.participating || is_empty(&metablock))
        {
            self.finalize(metablock, CommitPath::Fast);
        }
        self.adopt(now);
        self.collect_fallback();
        if let Some(metablock) = self.fallback.decision() {
            self.finalize(metablock, CommitPath::Coda);
        }
        if let Some(metablock) = self.halting.finalizable(&self.context.quorums) {
            self.finalize(metablock, CommitPath::HaltingGadget);
        }
        self.pin_unresolved(now);
        self.halt();
        self.schedule_coda();
    }

    // Step 2, at D, or earlier with a proposal from every proposer
    fn vote(&mut self, now: Timestamp) {
        if self.record.vote.is_some() || !self.participating {
            return;
        }
        let targets = self.availability.as_ref().map(Availability::vote_target);
        let entries = targets.map(Entry::from);
        if now < self.deadline && !self.has_every_proposal(&entries) {
            return;
        }
        self.cast_vote(entries);
    }

    fn cast_vote(&mut self, entries: Metablock) {
        self.record.vote = Some(entries.clone());
        self.unsaved = true;
        self.votes.add(self.context.me, &entries);
        if self.past_deadline && is_empty(&entries) {
            self.in_ranges.vote = true;
            self.push(PqSlotOutput::Ranged(RangeKind::Vote));
        } else {
            self.send_vote(entries);
        }
    }

    // false on a slot without any proposer, where nothing is early
    fn has_every_proposal(&self, entries: &Metablock) -> bool {
        let mut lanes = entries.indexed_iter();
        entries.iter().any(|entry| entry.is_included())
            && lanes.all(|(lane, entry)| entry.is_included() || !self.context.has_proposer(lane))
    }

    // Step 3. deviation(P-fallback-wait): without chunks on the votes, a root
    // that DA has not resolved holds the vote back until Step 5 at most.
    fn path_vote(&mut self, now: Timestamp) {
        if self.record.path_vote.is_some() {
            return;
        }
        if !self.participating {
            // only the all-fast-⊥ path vote, from a quorum of ⊥ on every lane
            let votes = self.every_lane(|lane| lane.matching_votes());
            if votes.is_some_and(|votes| is_empty(&votes)) {
                self.cast_path_vote(self.all_fast_empty());
            }
            return;
        }
        let round_is_over =
            now >= self.after_deadline(1) && self.context.quorums.is_strong(self.votes.voters());
        if !round_is_over && self.every_lane(|lane| lane.matching_votes()).is_none() {
            return;
        }
        let gives_up = now >= self.after_deadline(2);
        let unresolved = gives_up.then_some(PathEntry::Fallback(Entry::Excluded));
        if let Some(entries) = self.every_lane(|lane| lane.path_entry().or(unresolved)) {
            self.cast_path_vote(entries);
        }
    }

    fn cast_path_vote(&mut self, entries: Lanes<PathEntry>) {
        self.record.path_vote = Some(entries.clone());
        self.unsaved = true;
        self.path_votes.add(self.context.me, &entries);
        if self.past_deadline && is_all_fast_empty(&entries) {
            self.in_ranges.path_vote = true;
            self.push(PqSlotOutput::Ranged(RangeKind::PathVote));
        } else {
            self.send_path_vote(entries);
        }
    }

    // deviation(P-speculate-wait): once DA resolved every root
    fn speculate(&mut self) {
        if self.speculated || self.record.finalized.is_some() || !self.participating {
            return;
        }
        let Some(own) = &self.record.path_vote else {
            return;
        };
        let checked = own.indexed_iter().map(|(lane, entry)| match entry {
            PathEntry::Fast(value) => self.availability[lane].checked(*value),
            PathEntry::Fallback(_) => None,
        });
        let checked: Option<Vec<Entry>> = checked.collect();
        if let Some(metablock) = checked.and_then(Lanes::from_vec) {
            self.speculated = true;
            self.push(PqSlotOutput::SpeculativeCommit(metablock));
        }
    }

    // Steps 4 and 5, which start the fallback.
    // deviation(P-fallback-on-demand): after finalizing only once another
    // validator sent a Coda message for the slot. The fallback runs until
    // the halt from then on.
    fn adopt(&mut self, now: Timestamp) {
        if !self.participating || self.record.adopted.is_some() || now < self.after_deadline(2) {
            return;
        }
        if self.record.finalized.is_some() && !self.asked {
            return;
        }
        if let Some(adopted) = self.every_lane(|lane| lane.adopt()) {
            self.fallback.start(now, &adopted);
            self.record.adopted = Some(adopted);
            self.unsaved = true;
        }
    }

    fn collect_fallback(&mut self) {
        let outputs = self.fallback.drain();
        if outputs.record_changed {
            self.record.coda = Some(self.fallback.record());
            self.unsaved = true;
        }
        if !outputs.messages.is_empty() {
            self.broadcast(CadenceWireMsg::Coda {
                slot: self.context.slot,
                messages: outputs.messages,
            });
        }
    }

    fn finalize(&mut self, metablock: Metablock, path: CommitPath) {
        if self.record.finalized.is_some() {
            return;
        }
        self.record.finalized = Some((metablock.clone(), path));
        self.unsaved = true;
        self.announce(metablock, path, false);
    }

    // `replay`: after a restart, when the runtime sends its ranges again
    fn announce(&mut self, metablock: Metablock, path: CommitPath, replay: bool) {
        self.halting.record(self.context.me, metablock.clone());
        if !replay && self.past_deadline && is_empty(&metablock) {
            self.in_ranges.finalized = true;
            self.push(PqSlotOutput::Ranged(RangeKind::Finalized));
        } else if !(replay && self.in_ranges.finalized) {
            self.broadcast(CadenceWireMsg::Finalized {
                slot: self.context.slot,
                metablock: metablock.clone(),
            });
        }
        // DA is asked for the proposals before the commit that needs them
        for (lane, pid) in roots(&metablock) {
            self.pin(lane, pid, self.named_by(lane, pid));
        }
        self.push(PqSlotOutput::Commit(metablock, path));
    }

    fn halt(&mut self) {
        let Some((metablock, _)) = &self.record.finalized else {
            return;
        };
        let matching = self.halting.voters_of(metablock);
        if self.context.quorums.is_strong(&matching) {
            self.record.halted = true;
            self.unsaved = true;
            self.complete();
        }
    }

    // DA outlives the instance and is told what it still has to get.
    fn complete(&mut self) {
        let Some((metablock, _)) = self.record.finalized.clone() else {
            return;
        };
        for (lane, pid) in roots(&metablock) {
            if !self.availability[lane].is_resolved(&pid) {
                self.pin(lane, pid, self.context.all_others());
            }
        }
        for (j, entry) in metablock.into_indexed_iter() {
            let pid = entry.pid();
            self.push(PqSlotOutput::Local(ChorusDACommand::Halt { j, pid }));
        }
        self.push(PqSlotOutput::Halt);
    }
}

// pins
impl QuantumChorus {
    fn pin(&mut self, lane: Lane, pid: ProposalId, holders: ValidatorSet) {
        let holders = self.context.others(holders);
        if let Some(command) = self.pins.pin(lane, pid, holders) {
            self.push(PqSlotOutput::Local(command));
        }
    }

    // Every root that a rule can wait for. Before the own vote only the
    // finalized one: a pull must not bring what the vote is on.
    fn pin_unresolved(&mut self, now: Timestamp) {
        let mut wanted: Vec<(Lane, ProposalId)> = Vec::new();
        if let Some(vote) = &self.record.vote {
            wanted.extend(roots(vote));
            for lane in vote.indices() {
                let rounds = self.lane(lane);
                wanted.extend(rounds.candidates().map(|(pid, _)| (lane, pid)));
            }
        }
        if let Some((metablock, _)) = &self.record.finalized {
            wanted.extend(roots(metablock));
        }
        // who decodes a root after its path vote on ⊥ names it nowhere
        let asks_all = now >= self.after_deadline(2) && self.record.path_vote.is_some();
        for (lane, pid) in wanted {
            if !self.availability[lane].is_resolved(&pid) {
                let holders = if asks_all {
                    self.context.all_others()
                } else {
                    self.named_by(lane, pid)
                };
                self.pin(lane, pid, holders);
            }
        }
    }

    // Everyone who named the root in either round or finalized it. A path
    // voter that voted for another entry can be the only one that decoded it.
    fn named_by(&self, lane: Lane, pid: ProposalId) -> ValidatorSet {
        let root = Entry::Included(pid);
        let mut holders = self.votes.lane(lane).voters_of(&root);
        for entry in [PathEntry::Fast(root), PathEntry::Fallback(root)] {
            holders.union_with(&self.path_votes.lane(lane).voters_of(&entry));
        }
        if let Some((metablock, _)) = &self.record.finalized
            && metablock[lane] == root
        {
            holders.union_with(&self.halting.voters_of(metablock));
        }
        holders
    }
}

// outputs
impl QuantumChorus {
    fn push(&mut self, output: PqSlotOutput<Self>) {
        self.outputs.push_back(output);
    }

    fn broadcast(&mut self, message: CadenceWireMsg) {
        let repeat = RepeatUntil::CapAdvanced(self.context.slot);
        let outbound: Outbound<_, SlotRecipients> = Outbound::broadcast(message);
        self.push(PqSlotOutput::Send(outbound.repeat_until(repeat)));
    }

    fn send_vote(&mut self, entries: Metablock) {
        let (slot, key) = (self.context.slot, &self.context.key);
        self.broadcast(CadenceWireMsg::signed_vote(slot, entries, key));
    }

    fn send_path_vote(&mut self, entries: Lanes<PathEntry>) {
        let (slot, key) = (self.context.slot, &self.context.key);
        self.broadcast(CadenceWireMsg::signed_path_vote(slot, entries, key));
    }

    // the changed record goes before the outputs that this call added
    fn save(&mut self, first: usize) {
        if mem::take(&mut self.unsaved) {
            let record = PqSlotOutput::Persist(self.record.clone());
            self.outputs.insert(first, record);
        }
    }

    fn schedule_steps(&mut self) {
        if mem::replace(&mut self.steps_scheduled, true) {
            return;
        }
        let path_vote = self.after_deadline(1);
        self.push(PqSlotOutput::ScheduleAt(path_vote, ChorusTimer::PathVote));
        let adoption = self.after_deadline(2);
        self.push(PqSlotOutput::ScheduleAt(adoption, ChorusTimer::Adoption));
    }

    fn schedule_coda(&mut self) {
        let due = self.fallback.next_due();
        if due == self.coda_wake {
            return;
        }
        self.coda_wake = due;
        if let Some(due) = due {
            self.push(PqSlotOutput::ScheduleAt(due, ChorusTimer::Coda));
        }
    }
}

fn is_empty(entries: &Metablock) -> bool {
    entries.iter().all(|entry| entry.is_excluded())
}

fn is_all_fast_empty(entries: &Lanes<PathEntry>) -> bool {
    let mut entries = entries.iter();
    entries.all(|entry| *entry == PathEntry::Fast(Entry::Excluded))
}

fn roots(metablock: &Metablock) -> Vec<(Lane, ProposalId)> {
    let entries = metablock.indexed_iter();
    entries
        .filter_map(|(lane, entry)| Some((lane, entry.pid()?)))
        .collect()
}

#[cfg(test)]
mod tests;
