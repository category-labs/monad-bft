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

//! Quantum Chorus (paper Alg. 1) for one slot, with Coda as its fallback.
//!
//! deviation(P-no-chunks): votes carry no chunks (paper §7); DA relays them.
//! Every "decode from f+1 chunks and re-encode" of Alg. 1 is a wait for DA's
//! Resolved(pid, Ok) / Resolved(pid, Err), the latter read as ⊥.
//! deviation(P-quorum, F-quorum): thresholds weigh stake as mcp-cadence's
//! QCs: "2f+1" is more than 2/3 of it, "f+1" more than 1/3. Tags of the other
//! deviations here: P-fallback-wait, P-tie, P-clean, P-speculate-wait,
//! P-self-direct, F-da-wait, F-cadence-abandon.
//!
//! On the fixed schedule a slot has two modes. An opened slot participates:
//! every rule of Alg. 1. A slot the gate declined at its deadline does not,
//! until the gate opens it: its all-⊥ vote is cast, and it takes only the
//! steps of the empty outcome (the all-fast-⊥ path vote from a quorum of ⊥
//! votes on every lane, the fast finalization of the empty metablock) and
//! of the halting gadget, for any metablock. It never votes for a root,
//! never casts a fallback entry, accepts, adopts or runs Coda, and it takes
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

use std::{collections::VecDeque, mem, sync::Arc};

use monad_mcp_common::{
    SlotRecipients,
    spec::{Stake as _, ValidatorData as _},
    stub::{KeyPair, NodeCredential, Stake, ValidatorData},
};
use monad_mcp_epoch::stub::{EpochHandle, SlotOutOfBound, election::ProposerSet};
use monad_pq_api::{
    ChorusDACommand, ChorusDAEvent, CommitPath, Entry, Lane, Lanes, Metablock, NodeId, Outbound,
    ProposalId, RepeatUntil, Slot, Timestamp, TimestampDelta, ValidatorIndex, ValidatorSet,
};
use monad_pq_coda::{Coda, CodaConfig, CodaOutput, CodaValue};

use super::{PqSlotConsensus, PqSlotOutput, availability::Availability};
use crate::{
    message::{CadenceWireMsg, PathEntry, RangeKind},
    persist::SlotPersist,
    rejected::{FailedChecks, check_digest},
};

// What every slot instance of this node shares.
#[derive(Clone)]
pub struct ChorusConfig {
    // capital Delta of the paper
    pub delta: TimestampDelta,
    pub credential: NodeCredential,
}

// The config joined with the validators and the proposers of one slot.
pub struct ChorusContext {
    slot: Slot,
    delta: TimestampDelta,
    me: ValidatorIndex,
    key: Arc<KeyPair>,
    validators: Arc<ValidatorData>,
    proposers: ProposerSet,
}

impl ChorusContext {
    fn stake(&self, voters: &ValidatorSet) -> Stake {
        self.validators.sum_stake(voters)
    }

    // "2f+1" of Alg. 1: more than 2/3 of the stake, as mcp-cadence's QCs
    fn is_quorum(&self, voters: &ValidatorSet) -> bool {
        self.stake(voters) > self.validators.total_stake().supermajority_threshold()
    }

    // "f+1" of Alg. 1: more than 1/3 of the stake
    fn is_small(&self, voters: &ValidatorSet) -> bool {
        self.stake(voters) > self.validators.total_stake().honest_threshold()
    }

    fn num_lanes(&self) -> usize {
        self.proposers.num_lanes()
    }

    fn coda_config(&self) -> CodaConfig {
        CodaConfig {
            validators: self.validators.clone(),
            me: self.me,
            num_lanes: self.num_lanes(),
            view_timeout: self.delta * 5,
        }
    }

    // one entry per lane, and a root only on a lane with a proposer
    fn lanes_valid<T>(&self, entries: &Lanes<T>, root: impl Fn(&T) -> Option<ProposalId>) -> bool {
        entries.size() == self.num_lanes()
            && entries.indexed_iter().all(|(lane, entry)| {
                root(entry).is_none() || self.proposers.proposer(lane).is_some()
            })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ChorusTimer {
    // D + Δ: Step 3
    PathVote,
    // D + 2Δ: Step 5
    Adopt,
    // D + 3Δ: the data deadline of Step 3, the first pull plus one round trip
    DataDeadline,
    // Coda's own next_due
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
    ctx: ChorusContext,
    deadline: Timestamp,
    deadline_reached: bool,
    // a handler ran at or after the deadline
    past_deadline: bool,
    // false: declined and not opened
    participating: bool,
    in_ranges: InRanges,

    availability: Lanes<Availability>,
    // own sent messages, decisions and Coda's memory, as persisted
    record: SlotPersist,
    dirty: bool,

    // first valid message of each validator, own included
    votes: Vec<(ValidatorIndex, Metablock)>,
    path_votes: Vec<(ValidatorIndex, Lanes<PathEntry>)>,
    finalized: Vec<(ValidatorIndex, Metablock)>,
    // the votes and path votes whose signature check failed
    rejected: FailedChecks,

    // Step 4: the first clean set obtained per lane, frozen
    clean: Lanes<Option<Vec<(ValidatorIndex, PathEntry)>>>,
    speculated: bool,
    // the proposals pinned under each lane, each with the holders last named
    pinned: Lanes<Vec<(ProposalId, ValidatorSet)>>,

    coda: Coda,
    coda_wake: Option<Timestamp>,
    // Coda's persisted memory of a recovered slot, resumed when the gate
    // opens the slot again
    coda_deferred: bool,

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
        let validators = epoch_handle.validators_at(slot)?;
        let proposers = epoch_handle.proposers_at(slot)?;
        // todo: a full node, which runs no slot instance
        let me = validators
            .index_of(&config.credential.node_id)
            .expect("this node is not a validator of the slot");
        Ok(ChorusContext {
            slot,
            delta: config.delta,
            me,
            key: config.credential.vote_key.clone(),
            validators,
            proposers,
        })
    }

    fn new(ctx: ChorusContext, deadline: Timestamp) -> Self {
        let num_lanes = ctx.num_lanes();
        let coda = Coda::new(ctx.coda_config());
        // a correct proposer has one root; n + 1 leaves room for rivals
        let pid_cap = ctx.validators.len() + 1;
        Self {
            ctx,
            deadline,
            deadline_reached: false,
            past_deadline: false,
            participating: true,
            in_ranges: InRanges::default(),
            availability: Lanes::new(num_lanes, |_| Availability::new(pid_cap)),
            record: SlotPersist::default(),
            dirty: false,
            votes: Vec::new(),
            path_votes: Vec::new(),
            finalized: Vec::new(),
            rejected: FailedChecks::new(MAX_REJECTED),
            clean: Lanes::new_default(num_lanes),
            speculated: false,
            pinned: Lanes::new_default(num_lanes),
            coda,
            coda_wake: None,
            coda_deferred: false,
            outputs: VecDeque::new(),
        }
    }

    // Coda's memory is handed over whole; its recover() needs `now`, so it
    // runs in resume()
    fn recover(ctx: ChorusContext, deadline: Timestamp, record: SlotPersist) -> Self {
        let mut chorus = Self::new(ctx, deadline);
        let me = chorus.ctx.me;
        if let Some(vote) = &record.vote {
            chorus.votes.push((me, vote.clone()));
        }
        if let Some(path_vote) = &record.path_vote {
            chorus.path_votes.push((me, path_vote.clone()));
        }
        if let Some((metablock, _)) = &record.finalized {
            chorus.finalized.push((me, metablock.clone()));
            chorus.speculated = true;
        }
        chorus.record = record;
        chorus
    }

    // what travels in the ranges the runtime sends again
    fn resume(&mut self, now: Timestamp) {
        self.observe(now);
        // A slot recovered before the gate opens it again takes no Coda
        // step: it may stay declined, outside the B slots the gate counts.
        // A halted slot sends its Coda messages again.
        if let Some(coda) = self.record.coda.clone() {
            if self.participating || self.record.halted {
                self.coda = Coda::recover(self.ctx.coda_config(), coda, now);
            } else {
                self.coda_deferred = true;
            }
        }
        if let Some(entries) = self.record.vote.clone() {
            // a restarted DA holds no pin: keep what this node voted for
            self.pin_vote(&entries);
            if !self.in_ranges.vote {
                self.broadcast(CadenceWireMsg::signed_vote(
                    self.ctx.slot,
                    entries,
                    &self.ctx.key,
                ));
            }
        }
        if let Some(entries) = self.record.path_vote.clone()
            && !self.in_ranges.path_vote
        {
            let message = CadenceWireMsg::signed_path_vote(self.ctx.slot, entries, &self.ctx.key);
            self.broadcast(message);
        }
        // deviation(F-recover-replay): the commit and the halt are replayed
        if let Some((metablock, path)) = self.record.finalized.clone() {
            self.announce_finalized(metablock, path, true);
        }
        if self.record.halted {
            // the final pins keep no holders here; Chain Sync's proposal pull is the backstop
            // Coda's own messages too stay alive until CapAgreed
            self.drain_coda(now);
            self.flush();
            self.push(PqSlotOutput::Halt);
            return;
        }
        self.progress(now);
        self.flush();
    }

    fn is_halted(&self) -> bool {
        self.record.halted
    }

    fn handle_deadline(&mut self, now: Timestamp) {
        if self.record.halted {
            return;
        }
        self.observe(now);
        self.deadline_reached = true;
        let delta = self.ctx.delta;
        self.push(PqSlotOutput::ScheduleAt(
            self.deadline + delta,
            ChorusTimer::PathVote,
        ));
        self.push(PqSlotOutput::ScheduleAt(
            self.deadline + delta * 2,
            ChorusTimer::Adopt,
        ));
        self.push(PqSlotOutput::ScheduleAt(
            self.deadline + delta * 3,
            ChorusTimer::DataDeadline,
        ));
        self.progress(now);
        self.flush();
    }

    fn handle_message(&mut self, now: Timestamp, sender: NodeId, message: CadenceWireMsg) {
        if self.record.halted {
            return;
        }
        let Some(sender) = self.ctx.validators.index_of(&sender) else {
            return;
        };
        self.observe(now);
        if !self.participating && !Self::owed_while_declined(&message) {
            return;
        }
        match message {
            // the runtime verifies a range once and injects it
            CadenceWireMsg::RangeVote { .. }
            | CadenceWireMsg::RangePathVote { .. }
            | CadenceWireMsg::RangeFinalized { .. } => return,
            CadenceWireMsg::Coda { message, .. } => {
                self.coda.handle_message(now, sender, message);
            }
            CadenceWireMsg::Finalized { metablock, .. } => {
                if !self.ctx.lanes_valid(&metablock, |entry| entry.pid()) {
                    return;
                }
                if self.finalized.iter().all(|(voter, _)| *voter != sender) {
                    self.finalized.push((sender, metablock));
                }
            }
            message => {
                // deviation(F-dedup-first): the first message of a sender
                // counts: a repeat or a rival
                // is dropped before its signature is checked, and so is
                // a message whose check failed before
                let seen = match &message {
                    CadenceWireMsg::Vote { .. } => {
                        self.votes.iter().any(|(voter, _)| *voter == sender)
                    }
                    _ => self.path_votes.iter().any(|(voter, _)| *voter == sender),
                };
                if seen || !self.signature_valid(sender, &message) {
                    return;
                }
                match message {
                    CadenceWireMsg::Vote { entries, .. } => self.add_vote(sender, entries),
                    CadenceWireMsg::PathVote { entries, .. } => {
                        if self.ctx.lanes_valid(&entries, |entry| entry.value().pid())
                            && self.path_votes.iter().all(|(voter, _)| *voter != sender)
                        {
                            self.path_votes.push((sender, entries));
                        }
                    }
                    CadenceWireMsg::Finalized { .. }
                    | CadenceWireMsg::Coda { .. }
                    | CadenceWireMsg::RangeVote { .. }
                    | CadenceWireMsg::RangePathVote { .. }
                    | CadenceWireMsg::RangeFinalized { .. } => {}
                }
            }
        }
        self.progress(now);
        self.flush();
    }

    fn handle_timer(&mut self, now: Timestamp, timer: ChorusTimer) {
        if self.record.halted {
            return;
        }
        self.observe(now);
        match timer {
            ChorusTimer::Coda => {
                self.coda_wake = None;
                if self.coda.next_due().is_some_and(|due| due <= now) {
                    self.coda.handle_due(now);
                }
            }
            // DA retries its own pulls for a pin, so the timers only wake
            // the time-bound rules
            ChorusTimer::PathVote | ChorusTimer::Adopt | ChorusTimer::DataDeadline => {}
        }
        self.progress(now);
        self.flush();
    }

    fn handle_input(&mut self, now: Timestamp, input: ChorusDAEvent) {
        if self.record.halted {
            return;
        }
        let ChorusDAEvent { j, event } = input;
        if usize::from(j) >= self.ctx.num_lanes() {
            return;
        }
        self.observe(now);
        let in_time = now <= self.deadline;
        self.availability[j].ingest(event, in_time);
        self.progress(now);
        self.flush();
    }

    fn poll(&mut self) -> Option<PqSlotOutput<Self>> {
        self.outputs.pop_front()
    }
}

// a value with the validators that named it
type Tally<T> = Vec<(T, ValidatorSet)>;

fn tally<T: PartialEq + Copy>(entries: impl Iterator<Item = (ValidatorIndex, T)>) -> Tally<T> {
    let mut tally: Tally<T> = Vec::new();
    for (voter, value) in entries {
        match tally.iter_mut().find(|(seen, _)| *seen == value) {
            Some((_, voters)) => {
                voters.insert(voter);
            }
            None => tally.push((value, ValidatorSet::from_iter([voter]))),
        }
    }
    tally
}

// The failed signature checks a slot remembers, the oldest forgotten when
// full.
const MAX_REJECTED: usize = 256;

impl QuantumChorus {
    /// An instance for a slot the validator declined at its deadline and
    /// has not opened: its all-⊥ vote is cast, in the validator's range. It
    /// sends nothing that conflicts with the seed and does not commit again
    /// what the seed finalized.
    pub fn declined(ctx: ChorusContext, deadline: Timestamp, seed: DeclineSeed) -> Self {
        let mut chorus = Self::new(ctx, deadline);
        chorus.participating = false;
        chorus.past_deadline = true;
        let me = chorus.ctx.me;
        let vote = chorus.empty();
        chorus.votes.push((me, vote.clone()));
        chorus.record.vote = Some(vote);
        chorus.in_ranges.vote = true;
        if seed.path_vote {
            let path_vote = chorus.empty_path_vote();
            chorus.path_votes.push((me, path_vote.clone()));
            chorus.record.path_vote = Some(path_vote);
            chorus.in_ranges.path_vote = true;
        }
        if let Some(path) = seed.finalized {
            let empty = chorus.empty();
            chorus.finalized.push((me, empty.clone()));
            chorus.record.finalized = Some((empty, path));
            chorus.in_ranges.finalized = true;
            chorus.speculated = true;
        }
        chorus.dirty = true;
        chorus
    }

    /// As `recover`, for the fixed schedule: the instance does not
    /// participate until the gate opens the slot again, and `in_ranges`
    /// names the own messages that the validator's persisted ranges cover.
    /// A message a range covers and the record lacks was cast with every
    /// entry ⊥: the record is completed, so the slot casts no other.
    pub fn recovered(
        ctx: ChorusContext,
        deadline: Timestamp,
        record: SlotPersist,
        in_ranges: InRanges,
        range_path: CommitPath,
    ) -> Self {
        let mut record = record;
        let mut dirty = false;
        let num_lanes = ctx.num_lanes();
        if in_ranges.vote && record.vote.is_none() {
            record.vote = Some(Lanes::new(num_lanes, |_| Entry::Excluded));
            dirty = true;
        }
        if in_ranges.path_vote && record.path_vote.is_none() {
            record.path_vote = Some(Lanes::new(num_lanes, |_| PathEntry::Fast(Entry::Excluded)));
            dirty = true;
        }
        if in_ranges.finalized && record.finalized.is_none() {
            record.finalized = Some((Lanes::new(num_lanes, |_| Entry::Excluded), range_path));
            dirty = true;
        }
        let mut chorus = Self::recover(ctx, deadline, record);
        chorus.participating = false;
        chorus.in_ranges = in_ranges;
        chorus.dirty = dirty;
        chorus
    }

    pub fn is_participating(&self) -> bool {
        self.participating
    }

    /// The gate opened the slot: every rule of Alg. 1 from now on. The time
    /// guards stay relative to the deadline; after it, the caller follows
    /// with `handle_deadline`.
    pub fn participate(&mut self, now: Timestamp) {
        if self.participating {
            return;
        }
        self.participating = true;
        if self.record.halted {
            return;
        }
        self.observe(now);
        if std::mem::take(&mut self.coda_deferred)
            && let Some(coda) = self.record.coda.clone()
        {
            self.coda = Coda::recover(self.ctx.coda_config(), coda, now);
        }
        self.progress(now);
        self.flush();
    }

    /// The deadline passed and the slot is not open: the all-⊥ vote, unless
    /// the slot voted before.
    pub fn decline(&mut self, now: Timestamp) {
        if self.participating || self.record.halted {
            return;
        }
        self.observe(now);
        if self.record.vote.is_none() {
            let entries = self.empty();
            self.record.vote = Some(entries.clone());
            self.dirty = true;
            self.votes.push((self.ctx.me, entries));
            self.in_ranges.vote = true;
            self.push(PqSlotOutput::Ranged(RangeKind::Vote));
        }
        self.progress(now);
        self.flush();
    }

    /// Messages with every entry ⊥ that the caller holds of other
    /// validators, from their ranges: each counts as that sender's per-slot
    /// message, the first of a sender kept. The caller verified them.
    pub fn inject(
        &mut self,
        now: Timestamp,
        casts: impl IntoIterator<Item = (ValidatorIndex, RangeKind)>,
    ) {
        if self.record.halted {
            return;
        }
        self.observe(now);
        for (sender, kind) in casts {
            if sender == self.ctx.me || sender.get() >= self.ctx.validators.len() {
                continue;
            }
            match kind {
                RangeKind::Vote => self.add_vote(sender, self.empty()),
                RangeKind::PathVote => {
                    if self.path_votes.iter().all(|(voter, _)| *voter != sender) {
                        self.path_votes.push((sender, self.empty_path_vote()));
                    }
                }
                RangeKind::Finalized => {
                    if self.finalized.iter().all(|(voter, _)| *voter != sender) {
                        self.finalized.push((sender, self.empty()));
                    }
                }
            }
        }
        self.progress(now);
        self.flush();
    }

    /// Whether a range of `sender` of this kind would add its message to
    /// the slot: the instance runs and holds no message of the sender of
    /// that kind.
    pub fn lacks(&self, sender: ValidatorIndex, kind: RangeKind) -> bool {
        if self.record.halted || sender == self.ctx.me || sender.get() >= self.ctx.validators.len()
        {
            return false;
        }
        match kind {
            RangeKind::Vote => self.votes.iter().all(|(voter, _)| *voter != sender),
            RangeKind::PathVote => self.path_votes.iter().all(|(voter, _)| *voter != sender),
            RangeKind::Finalized => self.finalized.iter().all(|(voter, _)| *voter != sender),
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
        if self.record.halted
            || sender.get() >= self.ctx.validators.len()
            || !self.ctx.lanes_valid(&metablock, |entry| entry.pid())
        {
            return;
        }
        self.observe(now);
        if self.finalized.iter().all(|(voter, _)| *voter != sender) {
            self.finalized.push((sender, metablock));
        }
        self.progress(now);
        self.flush();
    }

    fn observe(&mut self, now: Timestamp) {
        self.past_deadline |= now >= self.deadline;
    }

    fn empty(&self) -> Metablock {
        Lanes::new(self.ctx.num_lanes(), |_| Entry::Excluded)
    }

    fn empty_path_vote(&self) -> Lanes<PathEntry> {
        Lanes::new(self.ctx.num_lanes(), |_| PathEntry::Fast(Entry::Excluded))
    }

    // a declined slot takes the messages of the empty outcome and of the
    // halting gadget only
    fn owed_while_declined(message: &CadenceWireMsg) -> bool {
        match message {
            CadenceWireMsg::Vote { entries, .. } => {
                entries.iter().all(|entry| *entry == Entry::Excluded)
            }
            CadenceWireMsg::PathVote { entries, .. } => entries
                .iter()
                .all(|entry| *entry == PathEntry::Fast(Entry::Excluded)),
            CadenceWireMsg::Finalized { .. } => true,
            _ => false,
        }
    }

    // deviation(F-dedup-first): see FailedChecks
    fn signature_valid(&mut self, sender: ValidatorIndex, message: &CadenceWireMsg) -> bool {
        let digest = check_digest(sender, message);
        if self.rejected.contains(&digest) {
            return false;
        }
        let valid = message.signature_valid(self.ctx.validators.vote_key(sender));
        if !valid {
            self.rejected.insert(digest);
        }
        valid
    }

    fn add_vote(&mut self, sender: ValidatorIndex, entries: Metablock) {
        if !self.ctx.lanes_valid(&entries, |entry| entry.pid())
            || self.votes.iter().any(|(voter, _)| *voter == sender)
        {
            return;
        }
        self.votes.push((sender, entries));
    }

    // DA adds the holders of a pin to those it has, so a pin is sent once
    // for each set of holders.
    fn pin(&mut self, j: Lane, pid: ProposalId, holders: ValidatorSet) {
        let sent = self.pinned[j].iter_mut().find(|(pinned, _)| *pinned == pid);
        match sent {
            Some((_, named)) if *named == holders => return,
            Some((_, named)) => *named = holders,
            None => self.pinned[j].push((pid, holders)),
        }
        self.command_da(ChorusDACommand::Pin { j, pid, holders });
    }

    // the own positive entries: the fast path decodes what it votes for
    fn pin_vote(&mut self, entries: &Metablock) {
        if self.record.finalized.is_some() {
            return;
        }
        for (j, entry) in entries.indexed_iter() {
            if let Entry::Included(pid) = entry {
                self.pin(j, *pid, ValidatorSet::new());
            }
        }
    }

    // A candidate is a root with f+1 positive votes. Each one is pinned
    // with its voters, and again with each later voter, until DA resolves
    // it: the own fallback entry and the acceptance of a fast entry both
    // need it decoded. A node takes part until it halts, so this goes on
    // after its finalization.
    fn pin_candidates(&mut self) {
        // not before the own vote: a pull must not bring what the vote is on
        if self.record.vote.is_none() {
            return;
        }
        for lane in self.lanes() {
            for (pid, _) in self.candidates(lane) {
                if self.resolution(lane, pid).is_some() {
                    continue;
                }
                let mut holders = self.positive_votes(lane, pid);
                holders.remove(self.ctx.me);
                self.pin(lane, pid, holders);
            }
        }
    }

    // the roots with f+1 positive votes, the best-backed (by stake) first
    fn candidates(&self, lane: Lane) -> Vec<(ProposalId, Stake)> {
        let mut candidates: Vec<(ProposalId, Stake)> = self
            .vote_tally(lane)
            .iter()
            .filter(|(_, voters)| self.ctx.is_small(voters))
            .filter_map(|(value, voters)| value.pid().map(|pid| (pid, self.ctx.stake(voters))))
            .collect();
        candidates.sort_by(|(a, ca), (b, cb)| cb.cmp(ca).then(a.as_bytes().cmp(b.as_bytes())));
        candidates
    }

    // Validators to pull a finalized proposal from: its positive voters, the
    // path voters that named it, and the senders of the same Finalized.
    fn final_holders(&self, lane: Lane, pid: ProposalId, metablock: &Metablock) -> ValidatorSet {
        let mut holders = self.positive_votes(lane, pid);
        let named = self
            .path_votes
            .iter()
            .filter(|(_, entries)| entries[lane].value() == Entry::Included(pid))
            .map(|(voter, _)| *voter);
        holders.extend(named);
        let finalized = self
            .finalized
            .iter()
            .filter(|(_, finalized)| finalized == metablock)
            .map(|(voter, _)| *voter);
        holders.extend(finalized);
        holders.remove(self.ctx.me);
        holders
    }

    // The pin of each unresolved finalized lane, re-sent as its holders
    // grow. The halt pins every validator, so it ends this.
    fn pin_final(&mut self) {
        if self.record.halted {
            return;
        }
        let Some((metablock, _)) = self.record.finalized.clone() else {
            return;
        };
        for (j, entry) in metablock.indexed_iter() {
            let Entry::Included(pid) = *entry else {
                continue;
            };
            if self.resolution(j, pid).is_some() {
                continue;
            }
            let holders = self.final_holders(j, pid, &metablock);
            self.pin(j, pid, holders);
        }
    }

    // At the halt DA pulls only the finalized proposals, and from every
    // validator: a node that decoded one can be a node that no message
    // names. Before the halt the other pins stay, because the node still
    // takes part and its own path vote can need a candidate decoded.
    fn halt_da(&mut self) {
        let Some((metablock, _)) = self.record.finalized.clone() else {
            return;
        };
        let mut everyone: ValidatorSet = self.ctx.validators.indices().collect();
        everyone.remove(self.ctx.me);
        for (j, entry) in metablock.indexed_iter() {
            let pid = entry.pid();
            self.command_da(ChorusDACommand::Halt { j, pid });
            if let Some(pid) = pid
                && self.resolution(j, pid).is_none()
            {
                self.pin(j, pid, everyone);
            }
        }
    }

    fn lanes(&self) -> Vec<Lane> {
        self.availability.indices().collect()
    }

    fn vote_tally(&self, lane: Lane) -> Tally<Entry> {
        tally(
            self.votes
                .iter()
                .map(|(voter, entries)| (*voter, entries[lane])),
        )
    }

    fn voters_of(&self, lane: Lane, entry: Entry) -> ValidatorSet {
        self.votes
            .iter()
            .filter(|(_, entries)| entries[lane] == entry)
            .map(|(voter, _)| *voter)
            .collect()
    }

    fn positive_votes(&self, lane: Lane, pid: ProposalId) -> ValidatorSet {
        self.voters_of(lane, Entry::Included(pid))
    }

    fn negative_votes(&self, lane: Lane) -> ValidatorSet {
        self.voters_of(lane, Entry::Excluded)
    }

    // the votes that are negative or for another root
    fn votes_against(&self, lane: Lane, pid: ProposalId) -> ValidatorSet {
        let against = self
            .votes
            .iter()
            .filter(|(_, entries)| entries[lane] != Entry::Included(pid));
        against.map(|(voter, _)| *voter).collect()
    }

    fn resolution(&self, lane: Lane, pid: ProposalId) -> Option<bool> {
        self.availability[lane].resolution(&pid)
    }

    // the DA-checked value of a root: itself if it re-encodes, else ⊥
    fn checked(&self, lane: Lane, value: Entry) -> Option<Entry> {
        match value {
            Entry::Excluded => Some(Entry::Excluded),
            Entry::Included(pid) => self
                .resolution(lane, pid)
                .map(|valid| Entry::from(valid.then_some(pid))),
        }
    }

    // every rule fires as soon as its condition holds, to a fixpoint
    fn progress(&mut self, now: Timestamp) {
        while !self.record.halted {
            // before try_path_vote, which may fire right after the own vote
            self.pin_candidates();
            let fired = self.try_vote(now)
                || self.try_path_vote(now)
                || self.try_speculate()
                || self.try_fast_finalize()
                || self.try_clean_sets()
                || self.try_adopt(now)
                || self.drain_coda(now)
                || self.try_halting_gadget();
            if !fired {
                break;
            }
        }
        // outside the loop, so the message that halts still adds holders
        self.pin_final();
        self.rearm_coda();
    }

    // Step 2, at D, or early once every lane is positive (early voting)
    fn try_vote(&mut self, now: Timestamp) -> bool {
        if self.record.vote.is_some() || !self.participating {
            return false;
        }
        let at_deadline = self.deadline_reached || now >= self.deadline;
        let targets = self.availability.as_ref().map(Availability::vote_target);
        let all_positive = self.availability.indexed_iter().all(|(lane, _)| {
            self.ctx.proposers.proposer(lane).is_none() || targets[lane].is_some()
        });
        if !at_deadline && !all_positive {
            return false;
        }
        let entries = targets
            .map_indexed(|lane, target| Entry::from(self.ctx.proposers.proposer(lane).and(target)));
        self.record.vote = Some(entries.clone());
        self.dirty = true;
        // deviation(P-self-direct): own messages count when sent
        self.votes.push((self.ctx.me, entries.clone()));
        self.pin_vote(&entries);
        if at_deadline && entries.iter().all(|entry| *entry == Entry::Excluded) {
            self.in_ranges.vote = true;
            self.push(PqSlotOutput::Ranged(RangeKind::Vote));
            return true;
        }
        self.broadcast(CadenceWireMsg::signed_vote(
            self.ctx.slot,
            entries,
            &self.ctx.key,
        ));
        true
    }

    // Step 3. Returns None while a lane waits for DA.
    fn path_entry(&self, lane: Lane, now: Timestamp) -> Option<PathEntry> {
        let tally = self.vote_tally(lane);
        if let Some((value, _)) = tally.iter().find(|(_, voters)| self.ctx.is_quorum(voters)) {
            return Some(PathEntry::Fast(*value));
        }
        // deviation(P-tie): among roots with f+1 positive votes, one DA
        // decoded wins, then the best-backed (by stake); Alg. 1 breaks ties arbitrarily
        let candidates = self.candidates(lane);
        if let Some((pid, _)) = candidates
            .iter()
            .find(|(pid, _)| self.resolution(lane, *pid) == Some(true))
        {
            return Some(PathEntry::Fallback(Entry::Included(*pid)));
        }
        // deviation(P-fallback-wait): without chunks on votes, f+1 positive
        // votes may name a root that never decodes. The entry is ⊥ once the
        // data deadline D + 3Δ passed and f+1 votes are against each such
        // root: a speculation on the root then proves a double vote, as in
        // the paper. Until then the lane waits, for DA or for more votes.
        let mut unresolved = candidates
            .iter()
            .filter(|(pid, _)| self.resolution(lane, *pid).is_none());
        let data_is_due = now >= self.deadline + self.ctx.delta * 3;
        let waits = unresolved.any(|(pid, _)| {
            let outvoted = self.ctx.is_small(&self.votes_against(lane, *pid));
            !(data_is_due && outvoted)
        });
        if waits {
            return None;
        }
        Some(PathEntry::Fallback(Entry::Excluded))
    }

    fn try_path_vote(&mut self, now: Timestamp) -> bool {
        if self.record.path_vote.is_some() {
            return false;
        }
        if !self.participating {
            // only the all-fast-⊥ path vote, from a quorum of ⊥ on every lane
            let all_bot = self
                .lanes()
                .into_iter()
                .all(|lane| self.ctx.is_quorum(&self.negative_votes(lane)));
            return all_bot && self.cast_path_vote(self.empty_path_vote());
        }
        let voted: ValidatorSet = self.votes.iter().map(|(voter, _)| *voter).collect();
        let round_over = now >= self.deadline + self.ctx.delta && self.ctx.is_quorum(&voted);
        // the D + Δ shortcut: every lane already has a matching quorum
        let all_fast = self.lanes().into_iter().all(|lane| {
            self.vote_tally(lane)
                .iter()
                .any(|(_, voters)| self.ctx.is_quorum(voters))
        });
        if !round_over && !all_fast {
            return false;
        }
        let mut entries = Vec::new();
        for lane in self.lanes() {
            let Some(entry) = self.path_entry(lane, now) else {
                return false;
            };
            entries.push(entry);
        }
        let entries = Lanes::from_vec(entries).expect("one entry per lane");
        self.cast_path_vote(entries)
    }

    fn cast_path_vote(&mut self, entries: Lanes<PathEntry>) -> bool {
        self.record.path_vote = Some(entries.clone());
        self.dirty = true;
        self.path_votes.push((self.ctx.me, entries.clone()));
        let all_fast_bot = entries
            .iter()
            .all(|entry| *entry == PathEntry::Fast(Entry::Excluded));
        if self.past_deadline && all_fast_bot {
            self.in_ranges.path_vote = true;
            self.push(PqSlotOutput::Ranged(RangeKind::PathVote));
            return true;
        }
        let message = CadenceWireMsg::signed_path_vote(self.ctx.slot, entries, &self.ctx.key);
        self.broadcast(message);
        true
    }

    // deviation(P-speculate-wait), F-da-wait (a)
    // Alg. 1 line speculate: every own path-vote entry fast, after the DA
    // check of each root (which terminates: a quorum of positive votes has
    // f+1 correct chunk holders, whose relays let DA decode)
    fn try_speculate(&mut self) -> bool {
        if self.speculated || self.record.finalized.is_some() || !self.participating {
            return false;
        }
        let Some(entries) = &self.record.path_vote else {
            return false;
        };
        if !entries.iter().all(PathEntry::is_fast) {
            self.speculated = true;
            return false;
        }
        let mut metablock = Vec::new();
        for (lane, entry) in entries.indexed_iter() {
            let Some(value) = self.checked(lane, entry.value()) else {
                return false;
            };
            metablock.push(value);
        }
        self.speculated = true;
        let metablock = Lanes::from_vec(metablock).expect("one entry per lane");
        self.push(PqSlotOutput::SpeculativeCommit(metablock));
        true
    }

    // the fast path, at any time: a quorum of matching fast entries per lane,
    // f+1 positive votes behind each root, and DA's check of each root
    fn try_fast_finalize(&mut self) -> bool {
        if self.record.finalized.is_some() {
            return false;
        }
        let mut metablock = Vec::new();
        for lane in self.lanes() {
            let fast =
                tally(
                    self.path_votes
                        .iter()
                        .filter_map(|(voter, entries)| match entries[lane] {
                            PathEntry::Fast(value) => Some((*voter, value)),
                            PathEntry::Fallback(_) => None,
                        }),
                );
            let quorate = fast
                .into_iter()
                .find(|(_, voters)| self.ctx.is_quorum(voters));
            let Some((value, _)) = quorate else {
                return false;
            };
            if let Entry::Included(pid) = value
                && !self.ctx.is_small(&self.positive_votes(lane, pid))
            {
                return false;
            }
            let Some(value) = self.checked(lane, value) else {
                return false;
            };
            metablock.push(value);
        }
        let metablock = Lanes::from_vec(metablock).expect("one entry per lane");
        // a declined slot finalizes only the empty metablock on the fast path
        if !self.participating && metablock.iter().any(|entry| *entry != Entry::Excluded) {
            return false;
        }
        self.finalize(metablock, CommitPath::Fast);
        true
    }

    // deviation(F-da-wait) (a), (b)
    // Step 4: a fallback entry is accepted on receipt; a fast root once f+1
    // positive votes name it and DA resolved it; a fast ⊥ once f+1 negative
    fn accepted(&self, lane: Lane, entry: PathEntry) -> bool {
        match entry {
            PathEntry::Fallback(_) => true,
            PathEntry::Fast(Entry::Excluded) => self.ctx.is_small(&self.negative_votes(lane)),
            PathEntry::Fast(Entry::Included(pid)) => {
                self.ctx.is_small(&self.positive_votes(lane, pid))
                    && self.resolution(lane, pid).is_some()
            }
        }
    }

    // deviation(P-clean)
    // accepted entries of a quorum (by stake) whose fast entries agree: the
    // fast value with the most stake, then fallback entries until a quorum
    fn find_clean_set(&self, lane: Lane) -> Option<Vec<(ValidatorIndex, PathEntry)>> {
        let accepted: Vec<(ValidatorIndex, PathEntry)> = self
            .path_votes
            .iter()
            .map(|(voter, entries)| (*voter, entries[lane]))
            .filter(|(_, entry)| self.accepted(lane, *entry))
            .collect();
        let fast = tally(
            accepted
                .iter()
                .copied()
                .filter(|(_, entry)| entry.is_fast()),
        );
        // the first-seen value among equally heavy ones
        let heaviest = fast
            .into_iter()
            .rev()
            .max_by_key(|(_, voters)| self.ctx.stake(voters));
        let mut set: Vec<(ValidatorIndex, PathEntry)> = match heaviest {
            Some((value, voters)) => voters.iter().map(|voter| (voter, value)).collect(),
            None => Vec::new(),
        };
        let fallback = accepted.into_iter().filter(|(_, entry)| !entry.is_fast());
        let mut voters: ValidatorSet = set.iter().map(|(voter, _)| *voter).collect();
        for (voter, entry) in fallback {
            if self.ctx.is_quorum(&voters) {
                break;
            }
            voters.insert(voter);
            set.push((voter, entry));
        }
        self.ctx.is_quorum(&voters).then_some(set)
    }

    fn try_clean_sets(&mut self) -> bool {
        if !self.participating {
            return false;
        }
        let mut found = false;
        for lane in self.lanes() {
            if self.clean[lane].is_some() {
                continue;
            }
            if let Some(set) = self.find_clean_set(lane) {
                self.clean[lane] = Some(set);
                found = true;
            }
        }
        found
    }

    // Step 5's adoption rule on a clean set
    fn adopt(&self, lane: Lane, set: &[(ValidatorIndex, PathEntry)]) -> Entry {
        if let Some((_, fast)) = set.iter().find(|(_, entry)| entry.is_fast()) {
            // accepted, so DA resolved it
            return self.checked(lane, fast.value()).unwrap_or(Entry::Excluded);
        }
        // two roots can both reach f+1 (by stake, short of n = 3f + 1): the
        // most backed, then the lowest, wins
        let roots = tally(
            set.iter()
                .filter_map(|(voter, entry)| entry.value().pid().map(|pid| (*voter, pid))),
        );
        let adopted = roots
            .iter()
            .filter(|(_, voters)| self.ctx.is_small(voters))
            .max_by(|(a, va), (b, vb)| {
                let backing = self.ctx.stake(va).cmp(&self.ctx.stake(vb));
                backing.then(b.as_bytes().cmp(a.as_bytes()))
            })
            .map(|(pid, _)| *pid);
        Entry::from(adopted)
    }

    fn try_adopt(&mut self, now: Timestamp) -> bool {
        if !self.participating
            || self.record.adopted.is_some()
            || now < self.deadline + self.ctx.delta * 2
        {
            return false;
        }
        if self.clean.iter().any(Option::is_none) {
            return false;
        }
        let adopted = self.clean.as_ref().map_indexed(|lane, set| {
            self.adopt(lane, set.as_deref().expect("every clean set found"))
        });
        self.record.adopted = Some(adopted.clone());
        self.dirty = true;
        // inputting and starting Coda form one handler with the adoption
        self.coda
            .start(now, adopted.map(|entry| CodaValue::Value(entry.pid())));
        true
    }

    // Step 6
    fn drain_coda(&mut self, _now: Timestamp) -> bool {
        let mut any = false;
        while let Some(output) = self.coda.poll() {
            any = true;
            match output {
                CodaOutput::Broadcast(message) => {
                    let slot = self.ctx.slot;
                    self.broadcast(CadenceWireMsg::Coda { slot, message });
                }
                // deviation(F-cadence-abandon): a repeat ends only at CapAgreed;
                // the network qos has no per-message cancel
                CodaOutput::Abandon { .. } => {}
                CodaOutput::Decide(decision) => {
                    let metablock = decision.map(|value| match value {
                        CodaValue::Value(value) => Entry::from(value),
                        CodaValue::Empty => Entry::Excluded,
                    });
                    self.finalize(metablock, CommitPath::Coda);
                }
                CodaOutput::PersistChanged => {
                    self.record.coda = Some(self.coda.persistent());
                    self.dirty = true;
                }
            }
        }
        any
    }

    fn rearm_coda(&mut self) {
        if let Some(due) = self.coda.next_due()
            && self.coda_wake != Some(due)
        {
            self.coda_wake = Some(due);
            self.push(PqSlotOutput::ScheduleAt(due, ChorusTimer::Coda));
        }
    }

    // f+1 matching Finalized: finalize; a quorum: halt (paper "On halting")
    fn try_halting_gadget(&mut self) -> bool {
        let counts = tally(
            self.finalized
                .iter()
                .map(|(voter, metablock)| (*voter, metablock)),
        );
        let heaviest = counts
            .into_iter()
            .max_by_key(|(_, voters)| self.ctx.stake(voters));
        let Some((metablock, voters)) = heaviest else {
            return false;
        };
        let metablock = metablock.clone();
        let mut fired = false;
        if self.ctx.is_small(&voters) && self.record.finalized.is_none() {
            self.finalize(metablock, CommitPath::HaltingGadget);
            fired = true;
        }
        if self.ctx.is_quorum(&voters) && self.record.finalized.is_some() {
            self.halt_da();
            self.record.halted = true;
            self.dirty = true;
            self.push(PqSlotOutput::Halt);
            fired = true;
        }
        fired
    }

    fn finalize(&mut self, metablock: Metablock, path: CommitPath) {
        if self.record.finalized.is_some() {
            return;
        }
        self.record.finalized = Some((metablock.clone(), path));
        self.dirty = true;
        self.finalized.push((self.ctx.me, metablock.clone()));
        self.announce_finalized(metablock, path, false);
    }

    // `replay`: after a restart; the runtime sends its ranges again itself
    fn announce_finalized(&mut self, metablock: Metablock, path: CommitPath, replay: bool) {
        let slot = self.ctx.slot;
        let empty = metablock.iter().all(|entry| *entry == Entry::Excluded);
        if !replay && empty && self.past_deadline {
            self.in_ranges.finalized = true;
            self.push(PqSlotOutput::Ranged(RangeKind::Finalized));
        } else if !(replay && self.in_ranges.finalized) {
            self.broadcast(CadenceWireMsg::Finalized {
                slot,
                metablock: metablock.clone(),
            });
        }
        // the pin of each included lane, before the commit
        for (j, entry) in metablock.indexed_iter() {
            if let Entry::Included(pid) = *entry {
                let holders = self.final_holders(j, pid, &metablock);
                self.pin(j, pid, holders);
            }
        }
        self.push(PqSlotOutput::Commit(metablock, path));
    }

    // halting does not abandon a broadcast: it repeats until CapAgreed
    fn broadcast(&mut self, message: CadenceWireMsg) {
        let outbound = Outbound::<_, SlotRecipients>::broadcast(message)
            .repeat_until(RepeatUntil::CapAdvanced(self.ctx.slot));
        self.push(PqSlotOutput::Send(outbound));
    }

    fn command_da(&mut self, command: ChorusDACommand) {
        self.push(PqSlotOutput::Local(command));
    }

    fn flush(&mut self) {
        if mem::take(&mut self.dirty) {
            self.push(PqSlotOutput::Persist(self.record.clone()));
        }
    }

    fn push(&mut self, output: PqSlotOutput<Self>) {
        self.outputs.push_back(output);
    }
}

// Guards against hostile input, on one instance fed raw messages.
#[cfg(test)]
pub(crate) mod tests {
    use bytes::Bytes;
    use monad_mcp_cadence::stub::slot::chorus::InvalidEncoding;
    use monad_mcp_common::{
        ProposalScope,
        spec::ProposalHeader as _,
        stub::{KeyPair, MerkleHash, MerkleRoot, ProposalHeader, ProposalSignatureBytes},
    };
    use monad_mcp_epoch::stub::election::{
        FixedProposerSchedule, ProposerScheduleConfig, RotatingProposerSchedule,
        RoundRobinLeaderSchedule,
    };
    use monad_pq_api::{ProposalDAEvent, SignedProposalHeader};
    use monad_pq_test_util::SCHEME;

    use super::*;

    // consensus never checks the proposer's signature: DA does
    pub(crate) fn proposal_header(slot: u64, lane: u8, variant: u8) -> SignedProposalHeader {
        let mut root = [0; 32];
        root[..4].copy_from_slice(&[slot as u8, lane, variant, 7]);
        SignedProposalHeader {
            header: ProposalHeader {
                scheme: SCHEME,
                scope: ProposalScope::new(Slot(slot), Lane::new_unchecked(lane)),
                msg_len: 100 + u32::from(variant),
                root: MerkleRoot(MerkleHash(root)),
            },
            sig: ProposalSignatureBytes::new(Bytes::new()),
        }
    }

    pub(crate) fn decoded(pid: ProposalId) -> ProposalDAEvent {
        ProposalDAEvent::Resolved(pid, Ok(Bytes::new()))
    }

    pub(crate) fn invalid(pid: ProposalId) -> ProposalDAEvent {
        ProposalDAEvent::Resolved(pid, Err(InvalidEncoding))
    }

    const DEADLINE: Timestamp = Timestamp::from_millis(100);

    fn fixed_epoch(n: u64, lanes: u64) -> EpochHandle {
        let proposers = (0..lanes).map(NodeId::dummy).collect();
        EpochHandle::new(
            ValidatorData::dummy(n),
            FixedProposerSchedule::new(proposers),
        )
    }

    fn instance(epoch: &EpochHandle) -> QuantumChorus {
        let config = ChorusConfig {
            delta: TimestampDelta::from_millis(50),
            credential: NodeCredential::dummy(0),
        };
        let ctx = QuantumChorus::context_at(&config, Slot(0), epoch).unwrap();
        QuantumChorus::new(ctx, DEADLINE)
    }

    fn lanes<T>(values: Vec<T>) -> Lanes<T> {
        Lanes::from_vec(values).unwrap()
    }

    fn metablock_of(values: Vec<Option<ProposalId>>) -> Metablock {
        lanes(values).map(Entry::from)
    }

    fn pid(lane: u8, variant: u8) -> ProposalId {
        proposal_header(0, lane, variant).pid()
    }

    fn fast(value: Option<ProposalId>) -> PathEntry {
        PathEntry::Fast(Entry::from(value))
    }

    fn fallback(value: Option<ProposalId>) -> PathEntry {
        PathEntry::Fallback(Entry::from(value))
    }

    fn vote(from: u64, entries: Vec<Option<ProposalId>>) -> CadenceWireMsg {
        CadenceWireMsg::signed_vote(Slot(0), metablock_of(entries), &KeyPair::dummy(from))
    }

    fn path_vote(from: u64, entries: Vec<PathEntry>) -> CadenceWireMsg {
        CadenceWireMsg::signed_path_vote(Slot(0), lanes(entries), &KeyPair::dummy(from))
    }

    fn deliver(chorus: &mut QuantumChorus, from: u64, message: CadenceWireMsg) {
        chorus.handle_message(Timestamp::from_millis(1), NodeId::dummy(from), message);
    }

    #[test]
    fn a_vote_with_the_wrong_lane_count_is_dropped() {
        let mut chorus = instance(&fixed_epoch(4, 2));
        deliver(&mut chorus, 1, vote(1, vec![Some(pid(0, 0))]));
        deliver(&mut chorus, 2, vote(2, vec![None, None, None]));
        let wide = path_vote(3, vec![fast(None); 3]);
        deliver(&mut chorus, 3, wide);
        assert!(chorus.votes.is_empty());
        assert!(chorus.path_votes.is_empty());
        // the same sender's well-formed vote still counts afterwards
        deliver(&mut chorus, 1, vote(1, vec![Some(pid(0, 0)), None]));
        assert_eq!(chorus.votes.len(), 1);
    }

    #[test]
    fn a_root_on_a_vacant_lane_is_dropped() {
        let cfg = ProposerScheduleConfig {
            concurrent_proposers: 5,
            observation_cutoff: 1,
            rotation_slack: 1,
            slots_per_epoch: 100,
        };
        let validators = ValidatorData::dummy(4);
        let schedule = RotatingProposerSchedule::new(
            cfg.clone(),
            RoundRobinLeaderSchedule::new(&cfg),
            &validators,
        )
        .unwrap();
        let epoch = EpochHandle::new(validators, schedule);
        let proposers = epoch.proposers_at(Slot(0)).unwrap();
        let vacant = (0..5u8)
            .find(|lane| proposers.proposer(Lane::new_unchecked(*lane)).is_none())
            .expect("4 validators leave a lane of 5 vacant");
        let mut chorus = instance(&epoch);
        let mut entries = vec![None; 5];
        entries[usize::from(vacant)] = Some(pid(vacant, 0));
        deliver(&mut chorus, 1, vote(1, entries.clone()));
        let mut path = vec![fallback(None); 5];
        path[usize::from(vacant)] = fallback(Some(pid(vacant, 0)));
        deliver(&mut chorus, 1, path_vote(1, path));
        let finalized = CadenceWireMsg::Finalized {
            slot: Slot(0),
            metablock: metablock_of(entries),
        };
        deliver(&mut chorus, 1, finalized);
        assert!(chorus.votes.is_empty());
        assert!(chorus.path_votes.is_empty());
        assert!(chorus.finalized.is_empty());
        // ⊥ on the vacant lane is fine
        deliver(&mut chorus, 2, vote(2, vec![None; 5]));
        assert_eq!(chorus.votes.len(), 1);
    }

    #[test]
    fn a_bad_signature_or_a_stranger_is_dropped() {
        let mut chorus = instance(&fixed_epoch(4, 2));
        // signed by validator 2, sent as validator 1
        deliver(&mut chorus, 1, vote(2, vec![None, None]));
        deliver(&mut chorus, 1, path_vote(2, vec![fast(None); 2]));
        // signed by and sent from a node outside the validator set
        deliver(&mut chorus, 99, vote(99, vec![None, None]));
        let finalized = CadenceWireMsg::Finalized {
            slot: Slot(0),
            metablock: metablock_of(vec![None, None]),
        };
        deliver(&mut chorus, 99, finalized);
        assert!(chorus.votes.is_empty());
        assert!(chorus.path_votes.is_empty());
        assert!(chorus.finalized.is_empty());
        // a rejected forgery does not use up the real sender's vote
        deliver(&mut chorus, 1, vote(1, vec![None, None]));
        assert_eq!(chorus.votes.len(), 1);
    }

    fn verifies() -> u64 {
        monad_mcp_common::stub::verify_stats().single_verifies
    }

    // deviation(F-dedup-first)
    #[test]
    fn a_re_sent_invalid_message_is_rejected_without_a_second_check() {
        let mut chorus = instance(&fixed_epoch(4, 2));
        // signed by validator 2, sent as validator 1
        let forged = [vote(2, vec![None, None]), path_vote(2, vec![fast(None); 2])];
        let start = verifies();
        for message in &forged {
            deliver(&mut chorus, 1, message.clone());
        }
        assert_eq!(verifies() - start, 2);
        for message in forged.iter().cycle().take(10) {
            deliver(&mut chorus, 1, message.clone());
        }
        assert_eq!(verifies() - start, 2, "remembered");
        assert!(chorus.votes.is_empty() && chorus.path_votes.is_empty());

        // the memory is of the sender and the exact message: another
        // sender's and another message are checked
        deliver(&mut chorus, 3, forged[0].clone());
        deliver(&mut chorus, 1, vote(3, vec![None, None]));
        assert_eq!(verifies() - start, 4);
        assert!(chorus.votes.is_empty());

        // the sender's valid messages are checked and take its seats
        deliver(&mut chorus, 1, vote(1, vec![None, None]));
        deliver(&mut chorus, 1, path_vote(1, vec![fast(None); 2]));
        assert_eq!(verifies() - start, 6);
        assert_eq!(chorus.votes.len(), 1);
        assert_eq!(chorus.path_votes.len(), 1);
    }

    #[test]
    fn past_the_bound_the_oldest_failed_check_is_made_again_and_still_fails() {
        let mut chorus = instance(&fixed_epoch(4, 2));
        // one forgery more than is remembered, each under another key,
        // votes and path votes alternating
        let forged = |key: u64| match key % 2 {
            0 => vote(key, vec![None, None]),
            _ => path_vote(key, vec![fast(None); 2]),
        };
        let keys = 100..=100 + MAX_REJECTED as u64;
        let start = verifies();
        for key in keys.clone() {
            deliver(&mut chorus, 1, forged(key));
        }
        assert_eq!(verifies() - start, MAX_REJECTED as u64 + 1);
        assert_eq!(chorus.rejected.len(), MAX_REJECTED);

        // again, the newest first: only the oldest was forgotten, and its
        // check fails again
        let start = verifies();
        for key in keys.rev() {
            deliver(&mut chorus, 1, forged(key));
        }
        assert_eq!(verifies() - start, 1);
        assert_eq!(chorus.rejected.len(), MAX_REJECTED);
        assert!(chorus.votes.is_empty() && chorus.path_votes.is_empty());
        // a new forgery is remembered too: the memory never stops learning
        let start = verifies();
        for _ in 0..3 {
            deliver(&mut chorus, 1, forged(7));
        }
        assert_eq!(verifies() - start, 1);

        // a full memory does not keep a valid message out
        deliver(&mut chorus, 1, vote(1, vec![None, None]));
        deliver(&mut chorus, 1, path_vote(1, vec![fast(None); 2]));
        assert_eq!((chorus.votes.len(), chorus.path_votes.len()), (1, 1));
    }

    // deviation(P-self-direct): the own messages count when sent, so their
    // loopback copies are repeats of a seated sender
    #[test]
    fn the_own_looped_back_messages_are_not_verified() {
        let mut chorus = instance(&fixed_epoch(4, 2));
        chorus.handle_deadline(DEADLINE);
        for from in 1..4 {
            deliver(&mut chorus, from, vote(from, vec![None, None]));
        }
        let (own_vote, own_path_vote) =
            (chorus.record.vote.clone(), chorus.record.path_vote.clone());
        let own_vote = own_vote.expect("voted at the deadline");
        let own_path_vote = own_path_vote.expect("path-voted on a quorum of votes");
        let key = KeyPair::dummy(0);

        let start = verifies();
        deliver(
            &mut chorus,
            0,
            CadenceWireMsg::signed_vote(Slot(0), own_vote, &key),
        );
        let looped = CadenceWireMsg::signed_path_vote(Slot(0), own_path_vote, &key);
        deliver(&mut chorus, 0, looped);
        assert_eq!(verifies() - start, 0);
        assert!(chorus.rejected.is_empty());
    }

    #[test]
    fn an_equivocating_voter_counts_once() {
        let mut chorus = instance(&fixed_epoch(4, 1));
        deliver(&mut chorus, 1, vote(1, vec![Some(pid(0, 0))]));
        deliver(&mut chorus, 1, vote(1, vec![None]));
        deliver(&mut chorus, 1, vote(1, vec![Some(pid(0, 1))]));
        assert_eq!(
            chorus.votes,
            vec![(
                ValidatorIndex::new_unchecked(1),
                metablock_of(vec![Some(pid(0, 0))])
            )]
        );
        deliver(&mut chorus, 2, path_vote(2, vec![fast(None)]));
        deliver(&mut chorus, 2, path_vote(2, vec![fallback(None)]));
        assert_eq!(chorus.path_votes.len(), 1);
        assert_eq!(chorus.path_votes[0].1[Lane::new_unchecked(0)], fast(None));
        // a rival Finalized of the same sender is ignored too
        let finalized = |entry| CadenceWireMsg::Finalized {
            slot: Slot(0),
            metablock: metablock_of(vec![entry]),
        };
        deliver(&mut chorus, 3, finalized(None));
        deliver(&mut chorus, 3, finalized(Some(pid(0, 0))));
        assert_eq!(chorus.finalized.len(), 1);
    }

    #[test]
    fn two_accepted_fast_values_on_a_lane_give_a_clean_set_of_one() {
        // n = 7: f = 2, small 3, quorum 5. Between D and D + Δ, so this
        // validator votes ⊥ and sends no path vote of its own.
        let mut chorus = instance(&fixed_epoch(7, 1));
        let now = DEADLINE + TimestampDelta::from_millis(10);
        let (a, b) = (pid(0, 1), pid(0, 2));
        let lane = Lane::new_unchecked(0);
        for (variant, pid) in [(1, a), (2, b)] {
            for event in [
                ProposalDAEvent::HeaderReceived(proposal_header(0, 0, variant)),
                decoded(pid),
            ] {
                chorus.handle_input(now, ChorusDAEvent { j: lane, event });
            }
        }
        // f+1 positive votes behind each root: both fast entries accepted
        for (from, entry) in [(1, a), (2, a), (3, a), (4, b), (5, b), (6, b)] {
            let message = vote(from, vec![Some(entry)]);
            chorus.handle_message(now, NodeId::dummy(from), message);
        }
        assert!(chorus.accepted(lane, fast(Some(a))));
        assert!(chorus.accepted(lane, fast(Some(b))));
        let send = |chorus: &mut QuantumChorus, from: u64, entry| {
            let message = path_vote(from, vec![entry]);
            chorus.handle_message(now, NodeId::dummy(from), message);
        };
        send(&mut chorus, 1, fast(Some(a)));
        send(&mut chorus, 4, fast(Some(b)));
        send(&mut chorus, 2, fallback(None));
        send(&mut chorus, 3, fallback(Some(a)));
        assert!(
            chorus.clean[lane].is_none(),
            "fast a with fast b is not clean"
        );
        send(&mut chorus, 5, fallback(None));
        send(&mut chorus, 6, fallback(Some(b)));
        let set = chorus.clean[lane].clone().expect("clean set");
        assert_eq!(set.len(), 5);
        let entries: Vec<PathEntry> = set.iter().map(|(_, entry)| *entry).collect();
        let fast_entries: Vec<_> = entries.iter().filter(|entry| entry.is_fast()).collect();
        assert_eq!(fast_entries, vec![&fast(Some(a))]);
        assert!(!entries.contains(&fast(Some(b))));
        assert_eq!(chorus.adopt(lane, &set), Entry::Included(a));
        assert!(chorus.record.path_vote.is_none());
    }

    // two fallback roots of more than F each in one clean set: the one with
    // more stake is adopted, on equal stake the lower pid
    #[test]
    fn two_fallback_roots_over_f_adopt_by_stake_then_lower_pid() {
        let lane = Lane::new_unchecked(0);
        let now = DEADLINE + TimestampDelta::from_millis(10);
        let mut roots = [pid(0, 1), pid(0, 2)];
        roots.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        let [low, high] = roots;
        // T=14, F=4, Q=9: the higher root has more stake (6 > 5); T=13, F=4,
        // Q=8: equal stake (5), the lower root arrives second
        for (stakes, first, second, adopted) in [
            ([1, 5, 6, 1, 1], low, high, high),
            ([1, 5, 5, 1, 1], high, low, low),
        ] {
            let epoch = monad_pq_test_util::epoch_with_stakes(&stakes, 1);
            let mut chorus = instance(&epoch);
            for (from, root) in [(1, first), (2, second)] {
                let message = path_vote(from, vec![fallback(Some(root))]);
                chorus.handle_message(now, NodeId::dummy(from), message);
            }
            let set = chorus.find_clean_set(lane).expect("clean set");
            let expected = vec![
                (ValidatorIndex::new_unchecked(1), fallback(Some(first))),
                (ValidatorIndex::new_unchecked(2), fallback(Some(second))),
            ];
            assert_eq!(set, expected, "stakes {stakes:?}");
            assert_eq!(chorus.adopt(lane, &set), Entry::Included(adopted));
        }
    }

    #[test]
    fn f_forged_finalized_do_not_finalize_and_f_plus_one_do() {
        // n = 7: f = 2, small 3, quorum 5
        let mut chorus = instance(&fixed_epoch(7, 1));
        let forged = CadenceWireMsg::Finalized {
            slot: Slot(0),
            metablock: metablock_of(vec![Some(pid(0, 9))]),
        };
        for from in [1, 1, 2, 2] {
            deliver(&mut chorus, from, forged.clone());
        }
        assert!(chorus.record.finalized.is_none(), "f senders");
        deliver(&mut chorus, 3, forged.clone());
        let (metablock, path) = chorus.record.finalized.clone().expect("f+1 senders");
        assert_eq!(path, CommitPath::HaltingGadget);
        assert_eq!(metablock, metablock_of(vec![Some(pid(0, 9))]));
        assert!(!chorus.record.halted, "f+1 and the own Finalized: 4 < 5");
        deliver(&mut chorus, 4, forged);
        assert!(chorus.record.halted, "a quorum with the own Finalized");
    }

    #[test]
    fn junk_decodes_past_the_cap_do_not_hide_a_quorum_root() {
        // n = 4: cap n + 1 = 5. A Byzantine proposer gets 7 rival roots
        // decoded before D; the root R the others voted for resolves after.
        let mut chorus = instance(&fixed_epoch(4, 1));
        let lane = Lane::new_unchecked(0);
        let before = Timestamp::from_millis(1);
        for variant in 1..=7 {
            let header = proposal_header(0, 0, variant);
            for event in [
                ProposalDAEvent::HeaderReceived(header.clone()),
                decoded(header.pid()),
            ] {
                chorus.handle_input(before, ChorusDAEvent { j: lane, event });
            }
        }
        let root = pid(0, 0);
        let after = DEADLINE + TimestampDelta::from_millis(5);
        for event in [
            ProposalDAEvent::HeaderReceived(proposal_header(0, 0, 0)),
            decoded(root),
        ] {
            chorus.handle_input(after, ChorusDAEvent { j: lane, event });
        }
        for from in 1..4 {
            let message = vote(from, vec![Some(root)]);
            chorus.handle_message(after, NodeId::dummy(from), message);
        }
        assert_eq!(chorus.resolution(lane, root), Some(true));
        assert!(chorus.accepted(lane, fast(Some(root))));
        for from in 1..4 {
            let message = path_vote(from, vec![fast(Some(root))]);
            chorus.handle_message(after, NodeId::dummy(from), message);
        }
        let (metablock, path) = chorus.record.finalized.clone().expect("finalized");
        assert_eq!(metablock, metablock_of(vec![Some(root)]));
        assert_eq!(path, CommitPath::Fast);
    }

    // stakes 1, 1, 1, 5 (total 8: a quorum is more than 5, f+1 more than 2):
    // this validator and the heavy one, 2 of 4, vote and fast-finalize the
    // lane, where a count of n - f = 3 would be needed
    #[test]
    fn a_high_stake_minority_count_quorum_finalizes_a_lane() {
        let epoch = monad_pq_test_util::epoch_with_stakes(&[1, 1, 1, 5], 1);
        let mut chorus = instance(&epoch);
        let lane = Lane::new_unchecked(0);
        let after = DEADLINE + TimestampDelta::from_millis(5);
        let root = pid(0, 0);
        // decoded before the deadline: this validator votes the root
        for event in [
            ProposalDAEvent::HeaderReceived(proposal_header(0, 0, 0)),
            decoded(root),
        ] {
            let before = Timestamp::from_millis(1);
            chorus.handle_input(before, ChorusDAEvent { j: lane, event });
        }
        chorus.handle_message(after, NodeId::dummy(3), vote(3, vec![Some(root)]));
        // own vote and the heavy one's: stake 6, a quorum, so a fast path vote
        assert_eq!(chorus.votes.len(), 2);
        assert_eq!(chorus.record.path_vote, Some(lanes(vec![fast(Some(root))])));
        assert!(chorus.record.finalized.is_none());
        let message = path_vote(3, vec![fast(Some(root))]);
        chorus.handle_message(after, NodeId::dummy(3), message);
        assert_eq!(chorus.path_votes.len(), 2);
        let (metablock, path) = chorus.record.finalized.clone().expect("finalized");
        assert_eq!(metablock, metablock_of(vec![Some(root)]));
        assert_eq!(path, CommitPath::Fast);
    }

    // the three light validators alone (stake 3 of 8) are no quorum
    #[test]
    fn a_majority_count_without_stake_does_not_finalize() {
        let epoch = monad_pq_test_util::epoch_with_stakes(&[1, 1, 1, 5], 1);
        let mut chorus = instance(&epoch);
        let lane = Lane::new_unchecked(0);
        let after = DEADLINE + TimestampDelta::from_millis(5);
        let root = pid(0, 0);
        // decoded before the deadline: this validator votes the root
        for event in [
            ProposalDAEvent::HeaderReceived(proposal_header(0, 0, 0)),
            decoded(root),
        ] {
            let before = Timestamp::from_millis(1);
            chorus.handle_input(before, ChorusDAEvent { j: lane, event });
        }
        for from in 1..3 {
            chorus.handle_message(after, NodeId::dummy(from), vote(from, vec![Some(root)]));
        }
        assert_eq!(chorus.votes.len(), 3);
        assert!(chorus.record.path_vote.is_none());
        for from in 1..3 {
            let message = path_vote(from, vec![fast(Some(root))]);
            chorus.handle_message(after, NodeId::dummy(from), message);
        }
        assert!(chorus.record.finalized.is_none());
    }

    #[test]
    fn a_da_event_for_a_lane_out_of_range_is_ignored() {
        let mut chorus = instance(&fixed_epoch(4, 2));
        let header = proposal_header(0, 4, 0);
        let j = Lane::new_unchecked(4);
        let now = Timestamp::from_millis(1);
        for event in [
            ProposalDAEvent::HeaderReceived(header.clone()),
            ProposalDAEvent::ObligationFulfilled(header.pid()),
            decoded(header.pid()),
        ] {
            chorus.handle_input(now, ChorusDAEvent { j, event });
        }
        assert!(
            chorus
                .availability
                .iter()
                .all(|lane| lane.vote_target().is_none())
        );
    }

    fn drain_pins(chorus: &mut QuantumChorus) -> Vec<ChorusDACommand> {
        let mut pins = Vec::new();
        while let Some(output) = chorus.poll() {
            if let PqSlotOutput::Local(command) = output {
                pins.push(command);
            }
        }
        pins
    }

    fn pin<const N: usize>(lane: u8, pid: ProposalId, holders: [usize; N]) -> ChorusDACommand {
        ChorusDACommand::Pin {
            j: Lane::new_unchecked(lane),
            pid,
            holders: holders
                .map(ValidatorIndex::new_unchecked)
                .into_iter()
                .collect(),
        }
    }

    fn available(chorus: &mut QuantumChorus, header: SignedProposalHeader) {
        let (j, pid) = (header.header.scope.lane, header.pid());
        let now = Timestamp::from_millis(1);
        for event in [
            ProposalDAEvent::HeaderReceived(header),
            ProposalDAEvent::ObligationFulfilled(pid),
        ] {
            chorus.handle_input(now, ChorusDAEvent { j, event });
        }
    }

    #[test]
    fn the_vote_pins_its_positive_roots_without_holders() {
        let mut chorus = instance(&fixed_epoch(4, 2));
        available(&mut chorus, proposal_header(0, 0, 0));
        // lane 1 is unavailable: no early vote, and nothing pinned before it
        assert!(drain_pins(&mut chorus).is_empty());

        chorus.handle_deadline(DEADLINE);
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, pid(0, 0), [])]);
    }

    // An equivocating proposer gets f+1 votes for another root. It is pinned
    // beside the root that this node voted for.
    #[test]
    fn each_root_with_f_plus_one_is_pinned_beside_the_own_vote() {
        let mut chorus = instance(&fixed_epoch(4, 1));
        let now = DEADLINE + TimestampDelta::from_millis(10);
        let (ours, other) = (pid(0, 0), pid(0, 1));
        available(&mut chorus, proposal_header(0, 0, 0));
        chorus.handle_deadline(DEADLINE);
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, ours, [])]);

        chorus.handle_message(now, NodeId::dummy(1), vote(1, vec![Some(ours)]));
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, ours, [1])]);
        chorus.handle_message(now, NodeId::dummy(2), vote(2, vec![Some(other)]));
        assert!(drain_pins(&mut chorus).is_empty(), "below f+1");
        chorus.handle_message(now, NodeId::dummy(3), vote(3, vec![Some(other)]));
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, other, [2, 3])]);
    }

    // n = 11: f+1 is 4 votes
    #[test]
    fn an_undecided_lane_pins_each_root_with_f_plus_one() {
        let mut chorus = instance(&fixed_epoch(11, 1));
        let now = DEADLINE + TimestampDelta::from_millis(10);
        let (first, second) = (pid(0, 1), pid(0, 2));
        chorus.handle_deadline(DEADLINE);
        assert!(drain_pins(&mut chorus).is_empty(), "a negative vote");

        let mut send = |from: u64, root| {
            chorus.handle_message(now, NodeId::dummy(from), vote(from, vec![Some(root)]));
            drain_pins(&mut chorus)
        };
        for from in 1..4 {
            assert!(send(from, first).is_empty(), "below f+1");
        }
        assert_eq!(send(4, first), vec![pin(0, first, [1, 2, 3, 4])]);
        assert_eq!(send(5, first), vec![pin(0, first, [1, 2, 3, 4, 5])]);
        // a second root with f+1 is pinned too
        for from in 6..9 {
            assert!(send(from, second).is_empty(), "below f+1");
        }
        assert_eq!(send(9, second), vec![pin(0, second, [6, 7, 8, 9])]);

        // once DA resolved it, a new voter is not added to the pin
        let lane = Lane::new_unchecked(0);
        chorus.handle_input(
            now,
            ChorusDAEvent {
                j: lane,
                event: invalid(first),
            },
        );
        assert!(drain_pins(&mut chorus).is_empty());
        chorus.handle_message(now, NodeId::dummy(10), vote(10, vec![Some(first)]));
        assert!(drain_pins(&mut chorus).is_empty());
    }

    // n = 7: the halting gadget finalizes on f+1 = 3 Finalized, short of a
    // halt. Their senders are the holders, and a lane of ⊥ is not pinned.
    #[test]
    fn finalization_pins_each_included_lane_before_the_commit() {
        let mut chorus = instance(&fixed_epoch(7, 2));
        let finalized = CadenceWireMsg::Finalized {
            slot: Slot(0),
            metablock: metablock_of(vec![Some(pid(0, 0)), None]),
        };
        for from in 1..4 {
            deliver(&mut chorus, from, finalized.clone());
        }
        assert!(!chorus.record.halted);

        let mut order = Vec::new();
        while let Some(output) = chorus.poll() {
            match output {
                PqSlotOutput::Local(command) => order.push(Ok(command)),
                PqSlotOutput::Commit(_, path) => order.push(Err(path)),
                _ => {}
            }
        }
        let pinned = pin(0, pid(0, 0), [1, 2, 3]);
        assert_eq!(order, vec![Ok(pinned), Err(CommitPath::HaltingGadget)]);

        // the own vote after finalization pins nothing more
        available(&mut chorus, proposal_header(0, 1, 0));
        chorus.handle_deadline(DEADLINE);
        assert!(drain_pins(&mut chorus).is_empty());
    }

    // n = 7: a quorum is 5 Finalized. At the halt DA stops every other pull
    // and asks every validator for the finalized proposal.
    #[test]
    fn the_halt_stops_the_other_pulls_and_pins_every_validator() {
        let mut chorus = instance(&fixed_epoch(7, 2));
        let root = pid(0, 0);
        let finalized = CadenceWireMsg::Finalized {
            slot: Slot(0),
            metablock: metablock_of(vec![Some(root), None]),
        };
        for from in 1..5 {
            deliver(&mut chorus, from, finalized.clone());
        }
        assert!(chorus.record.halted);

        let halt = |lane: u8, pid| ChorusDACommand::Halt {
            j: Lane::new_unchecked(lane),
            pid,
        };
        let expected = vec![
            pin(0, root, [1, 2, 3]),
            halt(0, Some(root)),
            pin(0, root, [1, 2, 3, 4, 5, 6]),
            halt(1, None),
        ];
        assert_eq!(drain_pins(&mut chorus), expected);
    }

    fn resolve(chorus: &mut QuantumChorus, now: Timestamp, variant: u8) {
        let header = proposal_header(0, 0, variant);
        let j = Lane::new_unchecked(0);
        for event in [
            ProposalDAEvent::HeaderReceived(header.clone()),
            decoded(header.pid()),
        ] {
            chorus.handle_input(now, ChorusDAEvent { j, event });
        }
    }

    // n = 7: this node voted ⊥, decoded A and path-voted Fallback(A). A rival B
    // that reaches f+1 is pinned too: DA keeps A, and a fast entry for B needs
    // B decoded.
    #[test]
    fn after_the_path_vote_a_new_root_with_f_plus_one_is_pinned() {
        let mut chorus = instance(&fixed_epoch(7, 1));
        let now = DEADLINE + TimestampDelta::from_millis(60);
        let (a, b) = (pid(0, 1), pid(0, 2));
        chorus.handle_deadline(DEADLINE);
        assert!(drain_pins(&mut chorus).is_empty(), "a negative vote");
        resolve(&mut chorus, now, 1);
        for (from, root) in [(1, a), (2, a), (3, a), (4, b)] {
            chorus.handle_message(now, NodeId::dummy(from), vote(from, vec![Some(root)]));
        }
        assert_eq!(
            chorus.record.path_vote,
            Some(lanes(vec![fallback(Some(a))]))
        );
        assert!(drain_pins(&mut chorus).is_empty());
        chorus.handle_message(now, NodeId::dummy(5), vote(5, vec![Some(b)]));
        assert!(drain_pins(&mut chorus).is_empty(), "below f+1");
        chorus.handle_message(now, NodeId::dummy(6), vote(6, vec![Some(b)]));
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, b, [4, 5, 6])]);
    }

    // n = 7, before the path vote: a rival B with f+1 is pinned beside a
    // decoded A with f+1
    #[test]
    fn a_rival_with_f_plus_one_is_pinned_beside_a_decoded_root() {
        let mut chorus = instance(&fixed_epoch(7, 1));
        let now = DEADLINE + TimestampDelta::from_millis(10);
        let (a, b) = (pid(0, 1), pid(0, 2));
        chorus.handle_deadline(DEADLINE);
        resolve(&mut chorus, now, 1);
        for (from, root) in [(1, a), (2, a), (3, a), (4, b), (5, b), (6, b)] {
            chorus.handle_message(now, NodeId::dummy(from), vote(from, vec![Some(root)]));
        }
        assert!(chorus.record.path_vote.is_none());
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, b, [4, 5, 6])]);
    }

    // the I-1 stall: a decoded admitted A without f+1 is no fallback entry,
    // and a rival B with f+1 is pinned, to accept a Fast(B) entry
    #[test]
    fn a_rival_with_f_plus_one_is_pinned_beside_a_decoded_root_without() {
        let mut chorus = instance(&fixed_epoch(7, 1));
        let now = DEADLINE + TimestampDelta::from_millis(10);
        let b = pid(0, 2);
        chorus.handle_deadline(DEADLINE);
        resolve(&mut chorus, now, 1);
        for from in 1..3 {
            chorus.handle_message(now, NodeId::dummy(from), vote(from, vec![Some(b)]));
        }
        assert!(drain_pins(&mut chorus).is_empty(), "below f+1");
        chorus.handle_message(now, NodeId::dummy(3), vote(3, vec![Some(b)]));
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, b, [1, 2, 3])]);
    }

    // an admitted A that decoded invalid is ⊥, even with f+1: a rival B is pinned
    #[test]
    fn a_rival_with_f_plus_one_is_pinned_beside_an_invalid_root() {
        let mut chorus = instance(&fixed_epoch(7, 1));
        let now = DEADLINE + TimestampDelta::from_millis(10);
        let (a, b) = (pid(0, 1), pid(0, 2));
        let j = Lane::new_unchecked(0);
        chorus.handle_deadline(DEADLINE);
        for event in [
            ProposalDAEvent::HeaderReceived(proposal_header(0, 0, 1)),
            invalid(a),
        ] {
            chorus.handle_input(now, ChorusDAEvent { j, event });
        }
        for (from, root) in [(1, a), (2, a), (3, a), (4, b), (5, b)] {
            chorus.handle_message(now, NodeId::dummy(from), vote(from, vec![Some(root)]));
        }
        assert!(drain_pins(&mut chorus).is_empty());
        chorus.handle_message(now, NodeId::dummy(6), vote(6, vec![Some(b)]));
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, b, [4, 5, 6])]);
    }

    // the I-2 stall: the own path entry is ⊥ before B reaches f+1, so B is
    // pinned after the path vote, to accept another node's Fast(B)
    #[test]
    fn after_a_negative_path_entry_a_new_f_plus_one_root_is_pinned() {
        let mut chorus = instance(&fixed_epoch(7, 1));
        let now = DEADLINE + TimestampDelta::from_millis(60);
        let b = pid(0, 2);
        chorus.handle_deadline(DEADLINE);
        for (from, root) in [(1, Some(b)), (2, Some(b)), (3, None), (4, None)] {
            chorus.handle_message(now, NodeId::dummy(from), vote(from, vec![root]));
        }
        assert_eq!(chorus.record.path_vote, Some(lanes(vec![fallback(None)])));
        assert!(drain_pins(&mut chorus).is_empty());
        chorus.handle_message(now, NodeId::dummy(5), vote(5, vec![Some(b)]));
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, b, [1, 2, 5])]);
    }

    // a fast path vote sent before the own ⊥ vote: the own vote pins the root
    // with its voters, so DA can resolve it for the fast path
    #[test]
    fn a_path_vote_before_the_own_vote_pins_its_fast_root() {
        let mut chorus = instance(&fixed_epoch(4, 1));
        let root = pid(0, 0);
        for from in 1..4 {
            deliver(&mut chorus, from, vote(from, vec![Some(root)]));
        }
        assert_eq!(chorus.record.path_vote, Some(lanes(vec![fast(Some(root))])));
        assert!(chorus.record.vote.is_none());
        assert!(drain_pins(&mut chorus).is_empty());
        chorus.handle_deadline(DEADLINE);
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, root, [1, 2, 3])]);
    }

    // n = 7, f+1 = 3: B has f+1 votes and never decodes. With f+1 votes
    // against it the entry is ⊥ at the data deadline D + 3Δ, not before.
    #[test]
    fn an_outvoted_root_without_data_is_bottom_at_the_data_deadline() {
        let mut chorus = instance(&fixed_epoch(7, 1));
        let b = pid(0, 2);
        let delta = TimestampDelta::from_millis(50);
        chorus.handle_deadline(DEADLINE);
        let votes = [
            (1, Some(b)),
            (2, Some(b)),
            (3, Some(b)),
            (4, None),
            (5, None),
        ];
        for (from, root) in votes {
            let now = DEADLINE + delta;
            chorus.handle_message(now, NodeId::dummy(from), vote(from, vec![root]));
        }
        chorus.handle_timer(DEADLINE + delta * 2, ChorusTimer::Adopt);
        assert!(chorus.record.path_vote.is_none());

        chorus.handle_timer(DEADLINE + delta * 3, ChorusTimer::DataDeadline);
        assert_eq!(chorus.record.path_vote, Some(lanes(vec![fallback(None)])));
    }

    // With fewer than f+1 votes against B, 2f+1 votes for it can exist at
    // another node, which then speculates on it: the entry waits.
    #[test]
    fn a_root_without_data_waits_for_f_plus_one_votes_against_it() {
        let mut chorus = instance(&fixed_epoch(7, 1));
        let b = pid(0, 2);
        let late = DEADLINE + TimestampDelta::from_millis(50) * 3;
        chorus.handle_deadline(DEADLINE);
        for (from, root) in [(1, Some(b)), (2, Some(b)), (3, Some(b)), (4, None)] {
            chorus.handle_message(late, NodeId::dummy(from), vote(from, vec![root]));
        }
        chorus.handle_timer(late, ChorusTimer::DataDeadline);
        assert!(chorus.record.path_vote.is_none());

        // the third vote against it
        chorus.handle_message(late, NodeId::dummy(5), vote(5, vec![None]));
        assert_eq!(chorus.record.path_vote, Some(lanes(vec![fallback(None)])));
    }

    // n = 7: finalized on f+1 = 3 Finalized. Later votes, path votes and
    // Finalized naming the root join the final pin's holders until it resolves.
    #[test]
    fn the_final_pin_gains_holders_until_the_lane_resolves() {
        let mut chorus = instance(&fixed_epoch(7, 1));
        let root = pid(0, 0);
        let finalized = CadenceWireMsg::Finalized {
            slot: Slot(0),
            metablock: metablock_of(vec![Some(root)]),
        };
        for from in 1..4 {
            deliver(&mut chorus, from, finalized.clone());
        }
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, root, [1, 2, 3])]);

        deliver(&mut chorus, 4, vote(4, vec![Some(root)]));
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, root, [1, 2, 3, 4])]);
        deliver(&mut chorus, 5, path_vote(5, vec![fallback(Some(root))]));
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, root, [1, 2, 3, 4, 5])]);
        // a holder already named adds nothing
        deliver(&mut chorus, 4, path_vote(4, vec![fast(Some(root))]));
        assert!(drain_pins(&mut chorus).is_empty());

        resolve(&mut chorus, Timestamp::from_millis(1), 0);
        deliver(&mut chorus, 6, vote(6, vec![Some(root)]));
        assert!(drain_pins(&mut chorus).is_empty());
    }

    // a restarted finalized slot knows only its own messages: its final pin
    // names no holder, then gains each validator that names the root
    #[test]
    fn a_resumed_finalized_slot_re_pins_as_holders_arrive() {
        let epoch = fixed_epoch(7, 1);
        let config = ChorusConfig {
            delta: TimestampDelta::from_millis(50),
            credential: NodeCredential::dummy(0),
        };
        let ctx = QuantumChorus::context_at(&config, Slot(0), &epoch).unwrap();
        let root = pid(0, 0);
        let metablock = metablock_of(vec![Some(root)]);
        let record = SlotPersist {
            finalized: Some((metablock.clone(), CommitPath::HaltingGadget)),
            ..SlotPersist::default()
        };
        let mut chorus = QuantumChorus::recover(ctx, DEADLINE, record);
        chorus.resume(Timestamp::from_millis(1));
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, root, [])]);

        let finalized = CadenceWireMsg::Finalized {
            slot: Slot(0),
            metablock,
        };
        deliver(&mut chorus, 1, finalized);
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, root, [1])]);
        deliver(&mut chorus, 2, vote(2, vec![Some(root)]));
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, root, [1, 2])]);
    }

    // ---- the declined mode and the range hand-off

    fn context(epoch: &EpochHandle) -> ChorusContext {
        let config = ChorusConfig {
            delta: TimestampDelta::from_millis(50),
            credential: NodeCredential::dummy(0),
        };
        QuantumChorus::context_at(&config, Slot(0), epoch).unwrap()
    }

    fn declined(epoch: &EpochHandle, seed: DeclineSeed) -> QuantumChorus {
        QuantumChorus::declined(context(epoch), DEADLINE, seed)
    }

    #[derive(Default)]
    struct Outs {
        sent: Vec<CadenceWireMsg>,
        ranged: Vec<RangeKind>,
        commits: Vec<(Metablock, CommitPath)>,
        wakes: Vec<Timestamp>,
        persisted: usize,
        halted: bool,
    }

    fn drain(chorus: &mut QuantumChorus) -> Outs {
        let mut outs = Outs::default();
        while let Some(output) = chorus.poll() {
            match output {
                PqSlotOutput::Send(outbound) => outs.sent.push(outbound.message),
                PqSlotOutput::Ranged(kind) => outs.ranged.push(kind),
                PqSlotOutput::Commit(metablock, path) => outs.commits.push((metablock, path)),
                PqSlotOutput::ScheduleAt(at, _) => outs.wakes.push(at),
                PqSlotOutput::Persist(_) => outs.persisted += 1,
                PqSlotOutput::Halt => outs.halted = true,
                PqSlotOutput::Local(_) | PqSlotOutput::SpeculativeCommit(_) => {}
            }
        }
        outs
    }

    fn v(index: usize) -> ValidatorIndex {
        ValidatorIndex::new_unchecked(index)
    }

    fn after(millis: u64) -> Timestamp {
        DEADLINE + TimestampDelta::from_millis(millis)
    }

    fn empty() -> Metablock {
        metablock_of(vec![None, None])
    }

    fn finalized(metablock: Metablock) -> CadenceWireMsg {
        let slot = Slot(0);
        CadenceWireMsg::Finalized { slot, metablock }
    }

    #[test]
    fn a_declined_slot_takes_the_empty_outcome_steps() {
        let epoch = fixed_epoch(4, 2);
        let mut chorus = declined(&epoch, DeclineSeed::default());
        assert!(!chorus.is_participating());
        assert_eq!(chorus.record.vote, Some(empty()), "the vote is cast");
        let outs = drain(&mut chorus);
        assert!(outs.sent.is_empty() && outs.ranged.is_empty());

        // a quorum of ⊥ on every lane: the all-fast-⊥ path vote, in the range
        chorus.inject(after(5), [(v(1), RangeKind::Vote)]);
        assert!(chorus.record.path_vote.is_none());
        chorus.inject(after(5), [(v(2), RangeKind::Vote)]);
        let outs = drain(&mut chorus);
        assert_eq!(outs.ranged, vec![RangeKind::PathVote]);
        assert!(outs.sent.is_empty());
        let all_fast = lanes(vec![fast(None), fast(None)]);
        assert_eq!(chorus.record.path_vote, Some(all_fast));

        // a quorum of those: the empty metablock, on the fast path
        let path_votes = [(v(1), RangeKind::PathVote), (v(2), RangeKind::PathVote)];
        chorus.inject(after(6), path_votes);
        let outs = drain(&mut chorus);
        assert_eq!(outs.ranged, vec![RangeKind::Finalized]);
        assert_eq!(outs.commits, vec![(empty(), CommitPath::Fast)]);
        assert!(outs.sent.is_empty() && !outs.halted);

        // the halting gadget
        let finalized = [(v(1), RangeKind::Finalized), (v(2), RangeKind::Finalized)];
        chorus.inject(after(7), finalized);
        let outs = drain(&mut chorus);
        assert!(outs.halted && outs.sent.is_empty() && outs.ranged.is_empty());
        assert!(outs.wakes.is_empty(), "no timer in a declined slot");
    }

    // n = 7, declined: f+1 = 3 Finalized with a root finalize it and pin it
    // with their senders; a quorum of 5 halts, which ends the pull on the
    // lane without a root and asks every validator for the root.
    #[test]
    fn a_declined_slot_pins_what_the_gadget_finalizes_and_halts_da() {
        let epoch = fixed_epoch(7, 2);
        let mut chorus = declined(&epoch, DeclineSeed::default());
        let root = pid(0, 0);
        let metablock = metablock_of(vec![Some(root), None]);
        // votes for the root are not taken: no candidate, no pin
        for from in 1..6 {
            let message = vote(from, vec![Some(root), None]);
            chorus.handle_message(after(5), NodeId::dummy(from), message);
        }
        assert!(drain_pins(&mut chorus).is_empty());
        for from in 1..4 {
            chorus.handle_message(after(6), NodeId::dummy(from), finalized(metablock.clone()));
        }
        assert_eq!(
            chorus.record.finalized.as_ref().map(|f| &f.0),
            Some(&metablock)
        );
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, root, [1, 2, 3])]);
        chorus.handle_message(after(7), NodeId::dummy(4), finalized(metablock));
        assert!(chorus.record.halted && !chorus.is_participating());
        let halt = |lane: u8, pid| ChorusDACommand::Halt {
            j: Lane::new_unchecked(lane),
            pid,
        };
        let expected = vec![
            halt(0, Some(root)),
            pin(0, root, [1, 2, 3, 4, 5, 6]),
            halt(1, None),
        ];
        assert_eq!(drain_pins(&mut chorus), expected);
    }

    // n = 7, f+1 = 3: a root with f+1 votes never decodes. The all-⊥ votes
    // of two ranges and the own one are the f+1 votes against it, and the
    // range that arrives after the data deadline ends the wait of Step 3.
    #[test]
    fn the_votes_of_ranges_count_against_a_root_without_data() {
        let epoch = fixed_epoch(7, 1);
        let mut chorus = instance(&epoch);
        let root = pid(0, 2);
        chorus.handle_deadline(DEADLINE);
        for from in 1..4 {
            let message = vote(from, vec![Some(root)]);
            chorus.handle_message(after(10), NodeId::dummy(from), message);
        }
        chorus.inject(after(20), [(v(4), RangeKind::Vote)]);
        assert_eq!(drain_pins(&mut chorus), vec![pin(0, root, [1, 2, 3])]);
        chorus.handle_timer(after(150), ChorusTimer::DataDeadline);
        assert!(chorus.record.path_vote.is_none(), "two votes against it");
        assert!(chorus.lacks(v(5), RangeKind::Vote));
        chorus.inject(after(160), [(v(5), RangeKind::Vote)]);
        assert_eq!(chorus.record.path_vote, Some(lanes(vec![fallback(None)])));
    }

    #[test]
    fn a_declined_slot_drops_positive_votes_and_never_enters_coda() {
        let epoch = fixed_epoch(4, 2);
        let mut chorus = declined(&epoch, DeclineSeed::default());
        let root = pid(0, 0);
        for from in 1..4 {
            let message = vote(from, vec![Some(root), None]);
            chorus.handle_message(after(5), NodeId::dummy(from), message);
        }
        assert_eq!(chorus.votes.len(), 1, "only the own vote");
        for from in 1..4 {
            let message = path_vote(from, vec![fallback(Some(root)), fast(None)]);
            chorus.handle_message(after(60), NodeId::dummy(from), message);
        }
        assert!(chorus.path_votes.is_empty());
        // the time-bound rules do not run
        chorus.handle_timer(after(50), ChorusTimer::PathVote);
        chorus.handle_timer(after(100), ChorusTimer::Adopt);
        chorus.handle_timer(after(400), ChorusTimer::Coda);
        assert!(chorus.record.path_vote.is_none() && chorus.record.adopted.is_none());
        assert!(chorus.record.coda.is_none());
        let outs = drain(&mut chorus);
        assert!(outs.sent.is_empty() && outs.ranged.is_empty() && outs.commits.is_empty());

        // a per-slot all-⊥ vote is taken, as one in a range
        chorus.handle_message(after(110), NodeId::dummy(1), vote(1, vec![None, None]));
        chorus.handle_message(after(110), NodeId::dummy(2), vote(2, vec![None, None]));
        assert_eq!(drain(&mut chorus).ranged, vec![RangeKind::PathVote]);

        // the halting gadget, for any metablock: f+1 finalize it, and with
        // the own Finalized they are a quorum here
        let decided = metablock_of(vec![Some(root), None]);
        chorus.handle_message(after(120), NodeId::dummy(1), finalized(decided.clone()));
        assert!(chorus.record.finalized.is_none());
        chorus.handle_message(after(120), NodeId::dummy(2), finalized(decided.clone()));
        let outs = drain(&mut chorus);
        assert_eq!(
            outs.commits,
            vec![(decided.clone(), CommitPath::HaltingGadget)]
        );
        assert_eq!(outs.sent, vec![finalized(decided)]);
        assert!(outs.ranged.is_empty() && outs.halted);
    }

    #[test]
    fn a_seeded_path_vote_and_finalization_are_never_cast_again() {
        let epoch = fixed_epoch(4, 2);
        let seed = DeclineSeed {
            path_vote: true,
            finalized: Some(CommitPath::Fast),
        };
        let mut chorus = declined(&epoch, seed);
        let casts = (1..4).flat_map(|i| {
            [RangeKind::Vote, RangeKind::PathVote]
                .into_iter()
                .map(move |kind| (v(i), kind))
        });
        chorus.inject(after(5), casts);
        let outs = drain(&mut chorus);
        assert!(outs.sent.is_empty() && outs.ranged.is_empty());
        assert!(outs.commits.is_empty(), "committed by the book already");
        let finalized = [(v(1), RangeKind::Finalized), (v(2), RangeKind::Finalized)];
        chorus.inject(after(6), finalized);
        let outs = drain(&mut chorus);
        assert!(outs.halted);
        assert!(outs.sent.is_empty() && outs.ranged.is_empty() && outs.commits.is_empty());
    }

    // a declined slot the gate opens late: its vote stays, and the time
    // guards count from the deadline, so those that passed hold at once
    #[test]
    fn a_late_opener_finds_the_time_guards_passed() {
        let epoch = fixed_epoch(4, 2);
        let mut chorus = declined(&epoch, DeclineSeed::default());
        chorus.inject(after(5), [(v(1), RangeKind::Vote)]);
        drain(&mut chorus);
        let root = pid(0, 0);
        let late = after(150);
        chorus.participate(late);
        chorus.handle_deadline(late);
        assert!(chorus.is_participating());
        // the positive votes are taken from the opening
        for from in 2..4 {
            let message = vote(from, vec![Some(root), None]);
            chorus.handle_message(late, NodeId::dummy(from), message);
        }
        let outs = drain(&mut chorus);
        assert_eq!(chorus.record.vote, Some(empty()), "no second vote");
        assert!(
            !outs
                .sent
                .iter()
                .any(|m| matches!(m, CadenceWireMsg::Vote { .. }))
        );
        // the data deadline D + 3Δ passed and f+1 votes are against the
        // unresolved root: it is not waited for
        let expected = lanes(vec![fallback(None), fast(None)]);
        assert_eq!(chorus.record.path_vote, Some(expected.clone()));
        let sent = CadenceWireMsg::signed_path_vote(Slot(0), expected, &KeyPair::dummy(0));
        assert!(outs.sent.contains(&sent), "a fallback entry goes per slot");
        assert!(outs.ranged.is_empty());
    }

    #[test]
    fn an_early_late_opener_waits_out_the_rest_of_the_guards() {
        let epoch = fixed_epoch(4, 2);
        let mut chorus = declined(&epoch, DeclineSeed::default());
        chorus.inject(after(5), [(v(1), RangeKind::Vote)]);
        let root = pid(0, 0);
        let opened = after(20);
        chorus.participate(opened);
        chorus.handle_deadline(opened);
        for from in 2..4 {
            let message = vote(from, vec![Some(root), None]);
            chorus.handle_message(opened, NodeId::dummy(from), message);
        }
        let outs = drain(&mut chorus);
        for wake in [50, 100, 150] {
            assert!(outs.wakes.contains(&after(wake)), "D + {wake} ms");
        }
        assert!(chorus.record.path_vote.is_none(), "before D + Δ");
        chorus.handle_timer(after(50), ChorusTimer::PathVote);
        assert!(chorus.record.path_vote.is_none(), "the root may resolve");
        chorus.handle_timer(after(100), ChorusTimer::Adopt);
        assert!(
            chorus.record.path_vote.is_none(),
            "before the data deadline"
        );
        chorus.handle_timer(after(150), ChorusTimer::DataDeadline);
        let expected = lanes(vec![fallback(None), fast(None)]);
        assert_eq!(chorus.record.path_vote, Some(expected));
    }

    #[test]
    fn an_opened_slot_casts_its_empty_outcome_in_ranges() {
        let epoch = fixed_epoch(4, 2);
        let mut chorus = instance(&epoch);
        chorus.handle_deadline(DEADLINE);
        let outs = drain(&mut chorus);
        assert_eq!(outs.ranged, vec![RangeKind::Vote]);
        assert!(outs.sent.is_empty(), "no per-slot vote");
        assert_eq!(chorus.record.vote, Some(empty()));
        for from in 1..3 {
            let message = vote(from, vec![None, None]);
            chorus.handle_message(after(5), NodeId::dummy(from), message);
        }
        let outs = drain(&mut chorus);
        assert_eq!(outs.ranged, vec![RangeKind::PathVote]);
        assert!(outs.sent.is_empty());
        for from in 1..3 {
            let message = path_vote(from, vec![fast(None), fast(None)]);
            chorus.handle_message(after(6), NodeId::dummy(from), message);
        }
        let outs = drain(&mut chorus);
        assert_eq!(outs.ranged, vec![RangeKind::Finalized]);
        assert_eq!(outs.commits, vec![(empty(), CommitPath::Fast)]);
        assert!(outs.sent.is_empty());
    }

    #[test]
    fn a_vote_with_a_root_and_a_partial_path_vote_stay_per_slot() {
        let epoch = fixed_epoch(4, 2);
        let mut chorus = instance(&epoch);
        let root = pid(0, 0);
        available(&mut chorus, proposal_header(0, 0, 0));
        chorus.handle_deadline(DEADLINE);
        let outs = drain(&mut chorus);
        assert!(outs.ranged.is_empty());
        assert_eq!(outs.sent, vec![vote(0, vec![Some(root), None])]);
        for from in 1..3 {
            let message = vote(from, vec![Some(root), None]);
            chorus.handle_message(after(5), NodeId::dummy(from), message);
        }
        let outs = drain(&mut chorus);
        assert!(outs.ranged.is_empty());
        let expected = path_vote(0, vec![fast(Some(root)), fast(None)]);
        assert!(outs.sent.contains(&expected));
    }

    // a range is an encoding of per-slot messages: the first message of a
    // sender counts, in either form
    #[test]
    fn a_range_vote_counts_as_the_per_slot_vote_and_the_first_is_kept() {
        let epoch = fixed_epoch(4, 2);
        let mut chorus = instance(&epoch);
        let root = pid(0, 0);
        let before = Timestamp::from_millis(1);
        chorus.inject(before, [(v(1), RangeKind::Vote)]);
        let positive = vote(1, vec![Some(root), None]);
        chorus.handle_message(before, NodeId::dummy(1), positive);
        chorus.handle_message(before, NodeId::dummy(2), vote(2, vec![Some(root), None]));
        chorus.inject(before, [(v(2), RangeKind::Vote), (v(2), RangeKind::Vote)]);
        let of = |chorus: &QuantumChorus, index: usize| {
            let mut votes = chorus.votes.iter().filter(|(voter, _)| *voter == v(index));
            let first = votes.next().map(|(_, entries)| entries.clone());
            assert!(votes.next().is_none(), "one seat per sender");
            first
        };
        assert_eq!(of(&chorus, 1), Some(empty()));
        assert_eq!(of(&chorus, 2), Some(metablock_of(vec![Some(root), None])));
        // the own message is never taken from a range, nor a stranger's
        chorus.inject(before, [(v(0), RangeKind::Vote), (v(9), RangeKind::Vote)]);
        assert_eq!(chorus.votes.len(), 2);
        // with the own ⊥ and one more, the injected vote makes the quorum
        chorus.handle_deadline(after(3));
        chorus.inject(after(4), [(v(3), RangeKind::Vote)]);
        assert_eq!(
            chorus.record.path_vote,
            Some(lanes(vec![fast(None), fast(None)]))
        );
    }

    #[test]
    fn a_recovered_slot_does_not_send_per_slot_what_its_ranges_carry() {
        let epoch = fixed_epoch(4, 2);
        // the range of votes covers the slot and the record lacks the vote:
        // the vote was the all-⊥ one
        let in_ranges = InRanges {
            vote: true,
            ..InRanges::default()
        };
        let mut chorus = QuantumChorus::recovered(
            context(&epoch),
            DEADLINE,
            SlotPersist::default(),
            in_ranges,
            CommitPath::Fast,
        );
        assert_eq!(chorus.record.vote, Some(empty()));
        chorus.resume(after(5));
        let outs = drain(&mut chorus);
        assert!(outs.sent.is_empty() && outs.ranged.is_empty());
        assert_eq!(outs.persisted, 1, "the completed record is written");
        assert!(!chorus.is_participating());

        // a vote with a root is sent again per slot; the finalization the
        // range carries is committed again and not sent
        let root = pid(0, 0);
        let record = SlotPersist {
            vote: Some(metablock_of(vec![Some(root), None])),
            path_vote: Some(lanes(vec![fast(None), fast(None)])),
            finalized: Some((empty(), CommitPath::Fast)),
            ..SlotPersist::default()
        };
        let in_ranges = InRanges {
            vote: false,
            path_vote: true,
            finalized: true,
        };
        let path = CommitPath::HaltingGadget;
        let mut chorus =
            QuantumChorus::recovered(context(&epoch), DEADLINE, record, in_ranges, path);
        chorus.resume(after(5));
        let outs = drain(&mut chorus);
        assert_eq!(outs.sent, vec![vote(0, vec![Some(root), None])]);
        assert_eq!(outs.commits, vec![(empty(), CommitPath::Fast)]);
        assert!(outs.ranged.is_empty());
    }

    // A crash after the gate opened a slot late and Coda started in it,
    // before the conductor's value was written: the restarted gate may
    // decline the slot. Its recovered instance takes no Coda step and sends
    // no Coda message until the gate opens it again.
    #[test]
    fn a_recovered_slot_resumes_coda_only_when_opened_again() {
        let epoch = fixed_epoch(4, 2);
        let mut chorus = QuantumChorus::new(context(&epoch), DEADLINE);
        chorus.handle_deadline(after(0));
        for from in 1..4 {
            let message = path_vote(from, vec![fallback(None), fallback(None)]);
            chorus.handle_message(after(60), NodeId::dummy(from), message);
        }
        chorus.handle_timer(after(100), ChorusTimer::Adopt);
        let record = chorus.record.clone();
        assert!(record.coda.is_some(), "Coda started");

        let path = CommitPath::Fast;
        let mut chorus =
            QuantumChorus::recovered(context(&epoch), DEADLINE, record, InRanges::default(), path);
        let is_coda = |message: &CadenceWireMsg| matches!(message, CadenceWireMsg::Coda { .. });
        chorus.resume(after(500));
        chorus.handle_timer(after(2_000), ChorusTimer::Coda);
        chorus.decline(after(2_000));
        let outs = drain(&mut chorus);
        assert!(!outs.sent.iter().any(is_coda), "{:?}", outs.sent);
        chorus.participate(after(2_100));
        let outs = drain(&mut chorus);
        assert!(outs.sent.iter().any(is_coda), "{:?}", outs.sent);
    }

    // the gate declines a slot whose instance is not open: after a restart
    #[test]
    fn a_decline_casts_the_empty_vote_unless_the_slot_voted() {
        let epoch = fixed_epoch(4, 2);
        let recover = |record| {
            let in_ranges = InRanges::default();
            let path = CommitPath::Fast;
            QuantumChorus::recovered(context(&epoch), DEADLINE, record, in_ranges, path)
        };
        let mut chorus = recover(SlotPersist::default());
        chorus.resume(after(5));
        chorus.decline(after(5));
        assert_eq!(drain(&mut chorus).ranged, vec![RangeKind::Vote]);
        assert_eq!(chorus.record.vote, Some(empty()));
        chorus.decline(after(6));
        assert!(drain(&mut chorus).ranged.is_empty());

        let root = pid(0, 0);
        let voted = metablock_of(vec![Some(root), None]);
        let mut chorus = recover(SlotPersist {
            vote: Some(voted.clone()),
            ..SlotPersist::default()
        });
        chorus.resume(after(5));
        drain(&mut chorus);
        chorus.decline(after(5));
        assert!(drain(&mut chorus).ranged.is_empty());
        assert_eq!(chorus.record.vote, Some(voted));
    }
}
