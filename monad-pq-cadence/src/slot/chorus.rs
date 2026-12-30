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
//! deviation(P-fallback-on-demand): a validator that finalized the slot, on
//! any path, before it started the fallback starts it only once another
//! validator sent it a Coda message for the slot. A validator that has not
//! finalized starts it as in Alg. 1, so whoever needs the fallback asks for
//! it with its first Coda message, and the others join within Δ. Without
//! the rule every validator starts the fallback in every slot that it
//! finalizes after `D + 2Δ`, also when all of them finalize on the fast
//! path together and the halting gadget ends the slot one message later:
//! after a stall that is every slot that was open in it.
//!
//! Safety: the input to Coda is the adoption of a clean set as before, only
//! later, and Coda is safe whenever a validator gives its input. A Coda
//! message is unsigned, and a forged one starts the fallback no earlier
//! than it started without the rule.
//!
//! Termination: a slot ends at a validator when it finalized and holds a
//! quorum of `Finalized`. If every correct validator finalized, their
//! `Finalized` are that quorum and nobody needs the fallback. Otherwise a
//! correct validator that has not finalized starts the fallback by the rule
//! of Alg. 1, which reads the votes, the path votes and DA only and no
//! Coda message. Its first Coda message is a broadcast that repeats until
//! the agreed cap passes the slot, and it reaches every validator that
//! still runs the slot within Δ. Coda counts the messages it receives
//! before its input, so the message that asks is not lost. A validator
//! that halted the slot does not answer: its `Finalized` repeats, and a
//! quorum of them is behind its halt, f + 1 of them correct, which
//! finalizes the others through the halting gadget. The request is not in
//! the record: after a restart the next repeat asks again.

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
        message::{CadenceWireMsg, LaneMessage, PathEntry},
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

pub struct QuantumChorus {
    context: ChorusContext,
    deadline: Timestamp,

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
    // Another validator sent a Coda message for the slot. Not in the
    // record: the senders repeat their Coda messages until the agreed cap
    // passes the slot.
    asked: bool,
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
    // messages are the ones sent before
    fn resume(&mut self, now: Timestamp) {
        let first = self.outputs.len();
        let me = self.context.me;
        let record = self.record.clone();
        if let Some(entries) = record.vote {
            self.votes.add(me, &entries);
            self.send_vote(entries);
        }
        if let Some(entries) = record.path_vote {
            self.path_votes.add(me, &entries);
            self.send_path_vote(entries);
        }
        if let Some(lanes) = record.coda {
            self.fallback = Fallback::recover(&self.context, &lanes, now);
            self.collect_fallback();
        }
        if let Some((metablock, path)) = record.finalized {
            self.announce(metablock, path);
        }
        if record.halted {
            self.complete();
        } else {
            self.schedule_steps();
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
            // the Conductor's
            CadenceWireMsg::Window { .. } => false,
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
        self.vote(now);
        self.path_vote(now);
        self.speculate();
        if let Some(metablock) = self.every_lane(|lane| lane.fast_value()) {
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
        if self.record.vote.is_some() {
            return;
        }
        let targets = self.availability.as_ref().map(Availability::vote_target);
        let entries = targets.map(Entry::from);
        if now < self.deadline && !self.has_every_proposal(&entries) {
            return;
        }
        self.record.vote = Some(entries.clone());
        self.unsaved = true;
        self.votes.add(self.context.me, &entries);
        self.send_vote(entries);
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
        let round_is_over =
            now >= self.after_deadline(1) && self.context.quorums.is_strong(self.votes.voters());
        if !round_is_over && self.every_lane(|lane| lane.matching_votes()).is_none() {
            return;
        }
        let gives_up = now >= self.after_deadline(2);
        let unresolved = gives_up.then_some(PathEntry::Fallback(Entry::Excluded));
        let Some(entries) = self.every_lane(|lane| lane.path_entry().or(unresolved)) else {
            return;
        };
        self.record.path_vote = Some(entries.clone());
        self.unsaved = true;
        self.path_votes.add(self.context.me, &entries);
        self.send_path_vote(entries);
    }

    // deviation(P-speculate-wait): once DA resolved every root
    fn speculate(&mut self) {
        if self.speculated || self.record.finalized.is_some() {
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
        if self.record.adopted.is_some() || now < self.after_deadline(2) {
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
        self.announce(metablock, path);
    }

    fn announce(&mut self, metablock: Metablock, path: CommitPath) {
        self.halting.record(self.context.me, metablock.clone());
        self.broadcast(CadenceWireMsg::Finalized {
            slot: self.context.slot,
            metablock: metablock.clone(),
        });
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

fn roots(metablock: &Metablock) -> Vec<(Lane, ProposalId)> {
    let entries = metablock.indexed_iter();
    entries
        .filter_map(|(lane, entry)| Some((lane, entry.pid()?)))
        .collect()
}

#[cfg(test)]
mod tests;
