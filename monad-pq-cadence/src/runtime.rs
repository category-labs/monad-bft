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

//! The slots of a validator on the fixed schedule: the gate opens and
//! declines them, a slot instance runs each opened slot, and the decline
//! book holds the declined ones, of which a stall leaves many.
//!
//! Every entry point handles its event and then settles: drain the
//! instances, apply the rules of the book, step the gate (open, then
//! decline), to quiescence; then sign and send the own ranges that grew,
//! once per kind and run. A message is handled, by its instance or by the
//! book, before the gate is stepped, and a slot is declined only at its
//! deadline on the local clock.
//!
//! Commit and completion are separate: a slot completes when it halts, in
//! its instance or in the book, and only a chain cert closes slots. Every
//! slot commits: the book commits the empty metablock for the slots it
//! finalizes, since Chain Sync's log is dense.
//!
//! deviation(F-fixed-schedule-restart): nothing but what `Recovered` holds
//! survives a restart. The gate starts from the agreed cap and the halted
//! slots, so it opens and declines again what the time and the cap allow; a
//! slot in the own range of votes is declined, whatever the time.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    mem,
    num::NonZeroU64,
    ops::Range,
    sync::Arc,
};

use monad_mcp_common::{SlotRecipients, SlotScoped, spec::ValidatorData as _, stub::ValidatorData};
use monad_mcp_epoch::stub::EpochHandle;
use monad_pq_api::{
    ChorusDACommand, ChorusDAEvent, CommitPath, Entry, Lanes, Metablock, NodeId, Outbound,
    RepeatUntil, Slot, SlotLifecycle, Timestamp, TimestampDelta, ValidatorIndex,
};
use tracing::{trace, warn};

use super::{
    book::{BookLimits, DeclineBook, OwnRanges, Regions},
    gate::{Gate, NEVER, Schedule},
    interval::IntervalSet,
    message::{CadenceWireMsg, PathEntry, RangeKind, SlotRange},
    persist::{ConductorPersist, SlotPersist},
    rejected::{FailedChecks, check_digest},
    slot::{
        PqSlotConsensus, PqSlotOutput,
        chorus::{ChorusConfig, ChorusContext, ChorusTimer, DeclineSeed, InRanges, QuantumChorus},
    },
    timers::Timers,
};

#[derive(Clone)]
pub struct RuntimeConfig {
    pub chorus: ChorusConfig,
    pub schedule: Schedule,
    // B: the gate opens slot s only below cap + B
    pub concurrency: NonZeroU64,
    // a message for a slot that starts within the skew is not from the future
    pub clock_skew: TimestampDelta,
    pub limits: BookLimits,
}

// What the store returned at a restart.
#[derive(Default)]
pub struct Recovered {
    pub conductor: ConductorPersist,
    pub records: BTreeMap<Slot, SlotPersist>,
}

pub enum RuntimeOutput {
    Message(Outbound<CadenceWireMsg>),
    Lifecycle(SlotLifecycle),
    Local(Slot, ChorusDACommand),
    SpeculativeCommit(Slot, Metablock),
    Commit(Slot, Metablock, CommitPath),
    PersistSlot(Slot, SlotPersist),
    PersistConductor(ConductorPersist),
    ForgetBelow(Slot),
}

enum Wake {
    // the gate's alarm, with the time it was armed for
    Gate(Timestamp),
    Deadline(u64),
    Slot(u64, ChorusTimer),
}

// Messages per sender kept for slots that are not open yet. A sender has
// one seat per slot and kind (vote, path vote) and the slots are those that
// start within the clock skew, so this is a backstop for a large skew.
const EARLY_PER_SENDER: usize = 64;

// The failed signature checks of ranges and of messages for slots without
// an instance that are remembered, the oldest forgotten when full.
const MAX_REJECTED: usize = 4096;

const KINDS: [RangeKind; 3] = [RangeKind::Vote, RangeKind::PathVote, RangeKind::Finalized];

fn kind_index(kind: RangeKind) -> usize {
    match kind {
        RangeKind::Vote => 0,
        RangeKind::PathVote => 1,
        RangeKind::Finalized => 2,
    }
}

fn one(slot: u64) -> Range<u64> {
    slot..slot.saturating_add(1)
}

pub struct Runtime {
    config: RuntimeConfig,
    epoch_handle: EpochHandle,
    // deviation(F-book-validators): the book weighs one validator set, that
    // of the epoch at the start
    validators: Arc<ValidatorData>,
    gate: Gate,
    book: DeclineBook,
    // an opened, unhalted slot, or a materialized one
    instances: BTreeMap<u64, QuantumChorus>,
    // the cap of the last chain cert
    agreed_cap: u64,
    exec_cap: Slot,
    // slots at or above the cap whose Opened was emitted
    announced: IntervalSet,
    // the own messages added to the ranges since they were last sent
    grown: [IntervalSet; 3],
    conductor_dirty: bool,
    // the cap of a chain cert whose records are forgotten once the value
    // that holds it is written: a Forget the store keeps without the cap
    // would let a restart open again, and decline, slots it voted in
    forget: Option<Slot>,
    // every slot from the gate's next slot to open up to here is known to
    // the epoch handle
    known_end: u64,
    // the instances with outputs to drain, and whether the book holds
    // something its rules have not seen: an input costs what it touches
    touched: BTreeSet<u64>,
    book_dirty: bool,
    // messages that are not of the empty outcome, for slots neither open
    // nor declined yet that start within the clock skew: replayed at the
    // opening, dropped when the slot is declined
    early: BTreeMap<u64, Vec<(ValidatorIndex, NodeId, CadenceWireMsg)>>,
    early_per_sender: Vec<usize>,
    rejected: FailedChecks,
    timers: Timers<Wake>,
    gate_alarm: Option<Timestamp>,
    outputs: VecDeque<RuntimeOutput>,
    // every slot the gate declined, for the monitor of the tests
    #[cfg(test)]
    declined_log: IntervalSet,
}

impl Runtime {
    // From the genesis with nothing recovered, else from the store: the
    // slots of the persisted records are rebuilt, halted ones included
    // (their commit and halt are replayed); the own ranges are sent again.
    pub fn new(
        config: RuntimeConfig,
        epoch_handle: EpochHandle,
        recovered: Recovered,
        now: Timestamp,
    ) -> Self {
        let Recovered {
            conductor: ConductorPersist { agreed_cap, own },
            mut records,
        } = recovered;
        let agreed = agreed_cap.get();
        // a record below the agreed cap is one Forget did not reach
        records.retain(|slot, _| *slot >= agreed_cap);
        // todo: a full node, which runs no slot instance
        let validators = epoch_handle
            .validators_at(agreed_cap)
            .expect("the epoch of the agreed cap is known");
        let me = validators
            .index_of(&config.chorus.credential.node_id)
            .expect("this node is not a validator");

        let mut gate = Gate::new(config.schedule, config.concurrency, agreed);
        for run in own.halted.iter() {
            for slot in run.start.max(agreed)..run.end {
                gate.halt(slot);
            }
        }
        for (slot, record) in &records {
            if record.halted {
                gate.halt(slot.get());
            }
        }
        let book = DeclineBook::new(validators.clone(), me, config.limits, gate.cap(), own);
        let n = validators.len();
        let mut runtime = Self {
            config,
            epoch_handle,
            validators,
            gate,
            book,
            instances: BTreeMap::new(),
            agreed_cap: agreed,
            exec_cap: Slot::FIRST,
            announced: IntervalSet::new(),
            grown: Default::default(),
            conductor_dirty: false,
            forget: None,
            known_end: 0,
            touched: BTreeSet::new(),
            book_dirty: true,
            early: BTreeMap::new(),
            early_per_sender: vec![0; n],
            rejected: FailedChecks::new(MAX_REJECTED),
            timers: Timers::default(),
            gate_alarm: None,
            outputs: VecDeque::new(),
            #[cfg(test)]
            declined_log: IntervalSet::new(),
        };
        runtime.trim();
        let participated = runtime.replay(records, now);
        // A slot the validator took part in before the crash was opened by
        // the gate, and so was every slot below it: they participate again
        // whatever the clock reads now, or a clock that is behind after the
        // restart would keep them declined, dropping the votes with roots
        // and the Coda messages owed to them. They count against B as
        // before the crash.
        runtime.bound(now);
        if let Some(slot) = participated {
            for slot in runtime.gate.reopen(slot.saturating_add(1)) {
                runtime.open(now, slot);
            }
        }
        runtime.settle(now);
        runtime
    }

    // A record shows that the slot was opened and took part: an own vote
    // with a root, a path vote that is not all-fast-⊥, an adopted
    // metablock or Coda's memory. A declined or materialized slot casts
    // none of them. Neither does an opened slot that has only cast ⊥: one
    // before its vote, or one that finalized the empty metablock and
    // started no fallback (P-fallback-on-demand). After a restart with a
    // clock behind its start, such a slot takes part again when the clock
    // reaches the start, where the gate opens it; until then it drops the
    // Coda messages, which their senders repeat.
    fn participated(record: &SlotPersist) -> bool {
        let root = |entries: &Metablock| entries.iter().any(|entry| *entry != Entry::Excluded);
        let not_fast_bot = |entries: &Lanes<PathEntry>| {
            entries
                .iter()
                .any(|entry| *entry != PathEntry::Fast(Entry::Excluded))
        };
        record.vote.as_ref().is_some_and(root)
            || record.path_vote.as_ref().is_some_and(not_fast_bot)
            || record.adopted.is_some()
            || record.coda.is_some()
    }

    // Returns the highest slot whose record shows that it took part.
    fn replay(&mut self, records: BTreeMap<Slot, SlotPersist>, now: Timestamp) -> Option<u64> {
        let agreed = self.agreed_cap;
        let participated = records
            .iter()
            .rev()
            .find(|(_, record)| Self::participated(record))
            .map(|(slot, _)| slot.get());
        // A record's message with every entry ⊥ whose slot is past its
        // deadline travels in the range of its kind. A crash between the
        // write of the record and that of the own ranges leaves it out of
        // the range; it was never sent, and the range takes it now.
        for (slot, record) in &records {
            let s = slot.get();
            if self.config.schedule.deadline(s) > now {
                continue;
            }
            let slots = IntervalSet::from_range(one(s));
            let bot = |entries: &Metablock| entries.iter().all(|entry| *entry == Entry::Excluded);
            if record.vote.as_ref().is_some_and(bot) {
                self.add_own(RangeKind::Vote, &slots);
            }
            let fast_bot = |entries: &Lanes<PathEntry>| {
                entries
                    .iter()
                    .all(|entry| *entry == PathEntry::Fast(Entry::Excluded))
            };
            if record.path_vote.as_ref().is_some_and(fast_bot) {
                self.add_own(RangeKind::PathVote, &slots);
            }
            if record
                .finalized
                .as_ref()
                .is_some_and(|(metablock, _)| bot(metablock))
            {
                self.add_own(RangeKind::Finalized, &slots);
            }
        }
        let own = self.book.own().clone();
        // deviation(F-recover-replay): the commit and the halt of a slot the
        // book decided are replayed as those of an instance are. A run of
        // the own sets that reaches the agreed cap is kept whole, from a
        // start that may lie far below it: the replay starts at the cap.
        let above = agreed..u64::MAX;
        for slot in own.finalized.clip(above.clone()).elements() {
            if records.contains_key(&Slot(slot)) {
                continue;
            }
            let path = Self::range_path(&own, slot);
            self.commit_empty(slot, path);
        }
        for slot in own.halted.clip(above).elements() {
            let slot = Slot(slot);
            self.push(RuntimeOutput::Lifecycle(SlotLifecycle::Completed { slot }));
        }
        let mut resumed = Vec::new();
        for (slot, record) in records {
            let s = slot.get();
            let Some(context) = self.context(s) else {
                warn!(?slot, "a persisted slot out of bound");
                continue;
            };
            let deadline = self.config.schedule.deadline(s);
            let in_ranges = InRanges {
                vote: own.votes.contains(s),
                path_vote: own.path_votes.contains(s),
                finalized: own.finalized.contains(s),
            };
            let instance = QuantumChorus::recovered(
                context,
                deadline,
                record,
                in_ranges,
                Self::range_path(&own, s),
            );
            self.instances.insert(s, instance);
            self.announce_opened(s, deadline);
            resumed.push(s);
        }
        for slot in resumed {
            if let Some(instance) = self.instance(slot) {
                instance.resume(now);
            }
            self.seed_instance(now, slot);
        }
        // the own ranges are sent again: the repeater kept none of them
        for kind in KINDS {
            self.grown[kind_index(kind)] = own.of(kind).clone();
        }
        participated
    }

    fn range_path(own: &OwnRanges, slot: u64) -> CommitPath {
        match own.fast.contains(slot) {
            true => CommitPath::Fast,
            false => CommitPath::HaltingGadget,
        }
    }

    // A new handle may know slots the last one did not: the gate's limit is
    // found again, and the gate resumes past it.
    pub fn set_epoch(&mut self, now: Timestamp, epoch_handle: EpochHandle) {
        self.epoch_handle = epoch_handle;
        self.known_end = 0;
        self.gate.set_limit(u64::MAX);
        self.settle(now);
    }

    pub fn receive(&mut self, now: Timestamp, sender: NodeId, message: CadenceWireMsg) {
        match message.range() {
            Some((kind, range)) => self.receive_range(now, sender, kind, range, &message),
            None => self.receive_slot(now, sender, message),
        }
        self.settle(now);
    }

    pub fn handle_input(&mut self, now: Timestamp, slot: Slot, input: ChorusDAEvent) {
        if let Some(instance) = self.instance(slot.get()) {
            instance.handle_input(now, input);
        }
        self.settle(now);
    }

    // Every slot strictly below cap is finalized at 2f+1 validators. This is
    // the only way the cap passes a slot this validator has not halted in.
    pub fn handle_chain_cert(&mut self, now: Timestamp, cap: Slot) {
        let agreed = cap.get();
        if agreed > self.agreed_cap {
            self.agreed_cap = agreed;
            self.gate.jump(agreed);
            self.instances = self.instances.split_off(&agreed);
            self.timers.retain(|wake| match wake {
                Wake::Gate(_) => true,
                Wake::Deadline(slot) | Wake::Slot(slot, _) => *slot >= agreed,
            });
            self.trim();
            self.push(RuntimeOutput::Lifecycle(SlotLifecycle::CapAgreed { cap }));
            self.forget = Some(cap);
            self.conductor_dirty = true;
        }
        self.settle(now);
    }

    // deviation(F-statecert): a pure pass-through to ExecAgreed
    pub fn handle_state_cert(&mut self, cap: Slot) {
        if cap > self.exec_cap {
            self.exec_cap = cap;
            self.push(RuntimeOutput::Lifecycle(SlotLifecycle::ExecAgreed { cap }));
        }
    }

    pub fn handle_due(&mut self, now: Timestamp) {
        while let Some(wake) = self.timers.pop_due(now) {
            match wake {
                Wake::Gate(at) => {
                    if self.gate_alarm == Some(at) {
                        self.gate_alarm = None;
                    }
                }
                Wake::Deadline(slot) => {
                    if let Some(instance) = self.instance(slot) {
                        instance.handle_deadline(now);
                    }
                }
                Wake::Slot(slot, timer) => {
                    if let Some(instance) = self.instance(slot) {
                        instance.handle_timer(now, timer);
                    }
                }
            }
            self.settle(now);
        }
    }

    pub fn next_due(&self) -> Option<Timestamp> {
        self.timers.next_due()
    }

    pub fn poll(&mut self) -> Option<RuntimeOutput> {
        self.outputs.pop_front()
    }

    fn push(&mut self, output: RuntimeOutput) {
        self.outputs.push_back(output);
    }

    // The first slot that is from the future: one whose start is more than
    // the clock skew away. Nothing is kept for it.
    fn horizon(&self, now: Timestamp) -> u64 {
        match now.checked_add_delta(self.config.clock_skew) {
            Some(latest) => self.config.schedule.first_start_after(latest),
            None => u64::MAX,
        }
    }

    // The first slot that is from the future or that the epoch handle does
    // not know; the gate stops at the first unknown slot. Each slot is
    // looked up once per handle: the scan resumes where it stopped.
    fn bound(&mut self, now: Timestamp) -> u64 {
        let from = self.gate.next_open();
        self.known_end = self.known_end.max(from);
        let horizon = self.horizon(now);
        let limit = self.gate.limit();
        // an unknown slot stays unknown until a new handle
        if limit != u64::MAX && limit >= from {
            return limit.min(horizon);
        }
        let mut limit = u64::MAX;
        while self.known_end < horizon {
            if !self.knows(self.known_end) {
                limit = self.known_end;
                break;
            }
            self.known_end += 1;
        }
        self.gate.set_limit(limit);
        limit.min(horizon)
    }

    fn knows(&self, slot: u64) -> bool {
        let Some(slot) = Slot::from_u64(slot) else {
            return false;
        };
        let handle = &self.epoch_handle;
        handle.validators_at(slot).is_ok() && handle.proposers_at(slot).is_ok()
    }

    // the instance of a slot, for a call that may leave outputs
    fn instance(&mut self, slot: u64) -> Option<&mut QuantumChorus> {
        let instance = self.instances.get_mut(&slot)?;
        self.touched.insert(slot);
        Some(instance)
    }

    fn context(&self, slot: u64) -> Option<ChorusContext> {
        let slot = Slot::from_u64(slot)?;
        QuantumChorus::context_at(&self.config.chorus, slot, &self.epoch_handle).ok()
    }

    fn num_lanes(&self, slot: u64) -> Option<usize> {
        let proposers = self.epoch_handle.proposers_at(Slot::from_u64(slot)?).ok()?;
        Some(proposers.num_lanes())
    }

    // ---- messages

    fn receive_range(
        &mut self,
        now: Timestamp,
        sender: NodeId,
        kind: RangeKind,
        range: SlotRange,
        message: &CadenceWireMsg,
    ) {
        let Some(sender) = self.validators.index_of(&sender) else {
            return;
        };
        let bound = self.bound(now);
        let Some(clipped) = self.book.clip(range.as_range(), bound) else {
            trace!(?sender, ?range, "a range below the cap or from the future");
            return;
        };
        // The book and the instances of the range's slots each decide what
        // the range adds; a range that adds nothing to either is dropped
        // before its signature is checked: one check per useful message,
        // none per covered slot. An instance takes it only if it lacks the
        // sender's message of the kind, so a repeat costs no fan-out.
        let admitted = self.book.admits(sender, kind, &clipped);
        let wanting: Vec<u64> = self
            .instances
            .range(clipped.clone())
            .filter(|(_, instance)| instance.lacks(sender, kind))
            .map(|(slot, _)| *slot)
            .collect();
        if (!admitted && wanting.is_empty()) || !self.verified(sender, message) {
            return;
        }
        for slot in wanting {
            if let Some(instance) = self.instance(slot) {
                instance.inject(now, [(sender, kind)]);
            }
        }
        if !admitted {
            return;
        }
        // one message per sender, slot and kind, the first kept: a message
        // with a root kept for a slot that is not open yet came first
        let mut slots = IntervalSet::from_range(clipped.clone());
        for (slot, kept) in self.early.range(clipped) {
            let first = kept
                .iter()
                .any(|(from, _, early)| *from == sender && Self::kind_of(early) == Some(kind));
            if first {
                slots.remove(one(*slot));
            }
        }
        for run in slots.iter() {
            self.book_dirty |= self.book.insert(sender, kind, run);
        }
    }

    fn receive_slot(&mut self, now: Timestamp, sender: NodeId, message: CadenceWireMsg) {
        let slot = message.slot().get();
        if let Some(instance) = self.instance(slot) {
            instance.handle_message(now, sender, message);
            return;
        }
        if self.gate.is_halted(slot) || slot >= self.bound(now) {
            trace!(
                slot,
                ?sender,
                "message for a halted slot or from the future"
            );
            return;
        }
        let Some(index) = self.validators.index_of(&sender) else {
            return;
        };
        // without an instance the slot takes the messages of the empty
        // outcome and of the halting gadget; the book holds them
        if let Some(kind) = self.empty_kind(slot, &message) {
            let clipped = one(slot);
            let signed = kind != RangeKind::Finalized;
            if self.book.admits(index, kind, &clipped)
                && (!signed || self.verified(index, &message))
            {
                self.book_dirty |= self.book.insert(index, kind, clipped);
            }
            return;
        }
        match message {
            CadenceWireMsg::Finalized { metablock, .. } => {
                if Some(metablock.size()) == self.num_lanes(slot) {
                    self.book_dirty |= self.book.insert_finalized(index, slot, metablock);
                }
            }
            // owed to the slot from its opening
            message if slot >= self.gate.next_decline() => {
                self.keep_early(slot, index, sender, message);
            }
            _ => trace!(slot, ?sender, "message a declined slot does not take"),
        }
    }

    fn empty_kind(&self, slot: u64, message: &CadenceWireMsg) -> Option<RangeKind> {
        let lanes = self.num_lanes(slot)?;
        match message {
            CadenceWireMsg::Vote { entries, .. } => (entries.size() == lanes
                && entries.iter().all(|entry| *entry == Entry::Excluded))
            .then_some(RangeKind::Vote),
            CadenceWireMsg::PathVote { entries, .. } => (entries.size() == lanes
                && entries
                    .iter()
                    .all(|entry| *entry == PathEntry::Fast(Entry::Excluded)))
            .then_some(RangeKind::PathVote),
            CadenceWireMsg::Finalized { metablock, .. } => (metablock.size() == lanes
                && metablock.iter().all(|entry| *entry == Entry::Excluded))
            .then_some(RangeKind::Finalized),
            _ => None,
        }
    }

    // The memory of failed checks decides whether a check is made, never
    // what it returns (as F-dedup-first in the instances).
    fn verified(&mut self, sender: ValidatorIndex, message: &CadenceWireMsg) -> bool {
        if matches!(message, CadenceWireMsg::RangeFinalized { .. }) {
            // unsigned, as Finalized (F-cadence-unsigned)
            return true;
        }
        let digest = check_digest(sender, message);
        if self.rejected.contains(&digest) {
            return false;
        }
        let valid = message.signature_valid(self.validators.vote_key(sender));
        if !valid {
            self.rejected.insert(digest);
        }
        valid
    }

    // the range kind of the same message with every entry ⊥
    fn kind_of(message: &CadenceWireMsg) -> Option<RangeKind> {
        match message {
            CadenceWireMsg::Vote { .. } => Some(RangeKind::Vote),
            CadenceWireMsg::PathVote { .. } => Some(RangeKind::PathVote),
            _ => None,
        }
    }

    // A vote or path vote with a root, for a slot that is neither open nor
    // declined and starts within the clock skew, waits for the opening. A
    // sender has one seat per slot and kind, the first message kept, as in
    // the instance (F-dedup-first) and the book, so a later message under
    // the sender's id, a spoof included, does not replace a real early
    // vote. Each kept message is bounded by the codec: at most
    // MAX_PROPOSER_SET_SIZE entries and one signature. Nothing is checked
    // here: a spoof that comes first takes the seat until the opening,
    // where the instance rejects it and the sender's repeats bring its real
    // message (F-transport-auth: the transport key is a stub). Coda
    // messages are not kept: a correct validator sends them from its
    // D + 2Δ on, when this validator's clock has passed the deadline and
    // the slot is open or declined; the repeats bring them after the
    // opening.
    fn keep_early(
        &mut self,
        slot: u64,
        index: ValidatorIndex,
        sender: NodeId,
        message: CadenceWireMsg,
    ) {
        let Some(kind) = Self::kind_of(&message) else {
            trace!(slot, ?sender, "a Coda message for a slot that is not open");
            return;
        };
        // the sender's range for the slot came first and is kept
        if self.book.holds(index, kind, slot) {
            return;
        }
        let kept = self.early.entry(slot).or_default();
        let seated = kept
            .iter()
            .any(|(from, _, seen)| *from == index && Self::kind_of(seen) == Some(kind));
        if seated || self.early_per_sender[index.get()] >= EARLY_PER_SENDER {
            if kept.is_empty() {
                self.early.remove(&slot);
            }
            return;
        }
        self.early_per_sender[index.get()] += 1;
        kept.push((index, sender, message));
    }

    fn take_early(&mut self, slot: u64) -> Vec<(NodeId, CadenceWireMsg)> {
        let kept = self.early.remove(&slot).unwrap_or_default();
        let mut messages = Vec::with_capacity(kept.len());
        for (index, sender, message) in kept {
            self.early_per_sender[index.get()] -= 1;
            messages.push((sender, message));
        }
        messages
    }

    // ---- the settle loop

    fn settle(&mut self, now: Timestamp) {
        loop {
            let mut changed = self.drain_instances();
            self.trim();
            // before the gate: a slot the messages at hand halt is not opened
            changed |= self.evaluate_book(now);
            self.trim();
            self.bound(now);
            let step = self.gate.step(now);
            for slot in step.opened.clone() {
                self.open(now, slot);
            }
            if !step.declined.is_empty() {
                #[cfg(test)]
                self.declined_log.insert(step.declined.clone());
                self.decline(now, step.declined.clone());
            }
            changed |= !step.is_empty();
            // the gate passed them: declined, or closed by a chain cert
            let passed = self.gate.next_decline().max(self.gate.cap());
            while let Some(slot) = self.early.keys().next().copied() {
                if slot >= passed {
                    break;
                }
                self.take_early(slot);
            }
            if !changed {
                break;
            }
        }
        self.send_ranges();
        if mem::take(&mut self.conductor_dirty) {
            let conductor = ConductorPersist {
                agreed_cap: Slot(self.agreed_cap),
                own: self.book.own().clone(),
            };
            self.push(RuntimeOutput::PersistConductor(conductor));
        }
        // after the value with the agreed cap: every prefix of the commands
        // of a call leaves a store a restart reads consistently
        if let Some(cap) = self.forget.take() {
            self.push(RuntimeOutput::ForgetBelow(cap));
        }
        // past the gate's limit the alarm is the next epoch handle
        let alarm = self.gate.next_alarm();
        if alarm != NEVER && self.gate_alarm != Some(alarm) {
            self.gate_alarm = Some(alarm);
            self.timers.schedule(alarm, Wake::Gate(alarm));
        }
    }

    // the book and the Opened marks follow the cap; the own ranges stay
    // down to the agreed cap, where their repeats end
    fn trim(&mut self) {
        let cap = self.gate.cap();
        if cap > self.book.cap() || self.book.own_below(self.agreed_cap) {
            // the window of the book moved
            self.book_dirty |= cap > self.book.cap();
            self.book.trim(cap, self.agreed_cap);
        }
        self.announced.trim_below(cap);
    }

    fn drain_instances(&mut self) -> bool {
        let mut any = false;
        for slot in mem::take(&mut self.touched) {
            while let Some(instance) = self.instances.get_mut(&slot) {
                let Some(output) = instance.poll() else {
                    break;
                };
                any = true;
                self.handle_slot_output(slot, output);
            }
            // a halted slot runs no more handlers: its instance is dropped
            if self.gate.is_halted(slot) {
                self.instances.remove(&slot);
            }
        }
        any
    }

    fn handle_slot_output(&mut self, s: u64, output: PqSlotOutput<QuantumChorus>) {
        let slot = Slot(s);
        match output {
            PqSlotOutput::ScheduleAt(at, timer) => {
                self.timers.schedule(at, Wake::Slot(s, timer));
            }
            // deviation(F-epoch-recipients): sized by the current epoch handle
            PqSlotOutput::Send(Outbound { to, message, qos }) => {
                let Ok(validators) = self.epoch_handle.validators_at(slot) else {
                    return;
                };
                let to = to.at(slot, validators.len());
                self.push(RuntimeOutput::Message(Outbound { to, message, qos }));
            }
            PqSlotOutput::Local(command) => self.push(RuntimeOutput::Local(slot, command)),
            PqSlotOutput::SpeculativeCommit(metablock) => {
                self.push(RuntimeOutput::SpeculativeCommit(slot, metablock));
            }
            PqSlotOutput::Commit(metablock, path) => {
                self.push(RuntimeOutput::Commit(slot, metablock, path));
            }
            PqSlotOutput::Persist(record) => self.push(RuntimeOutput::PersistSlot(slot, record)),
            PqSlotOutput::Ranged(kind) => self.add_own(kind, &IntervalSet::from_range(one(s))),
            // deviation(F-lifecycle-origin): completion is the halt
            PqSlotOutput::Halt => {
                self.push(RuntimeOutput::Lifecycle(SlotLifecycle::Completed { slot }));
                self.gate.halt(s);
            }
        }
    }

    fn add_own(&mut self, kind: RangeKind, slots: &IntervalSet) {
        let new = self.book.add_own(kind, slots);
        if new.is_empty() {
            return;
        }
        let grown = &mut self.grown[kind_index(kind)];
        *grown = grown.union(&new);
        self.conductor_dirty = true;
        self.book_dirty = true;
    }

    fn announce_opened(&mut self, s: u64, deadline: Timestamp) {
        if self.announced.insert(one(s)) {
            let slot = Slot(s);
            self.push(RuntimeOutput::Lifecycle(SlotLifecycle::Opened {
                slot,
                deadline,
            }));
        }
    }

    // What the validator cast in the slot without an instance.
    fn seed(&self, slot: u64) -> DeclineSeed {
        let own = self.book.own();
        DeclineSeed {
            path_vote: own.path_votes.contains(slot),
            finalized: own
                .finalized
                .contains(slot)
                .then(|| Self::range_path(own, slot)),
        }
    }

    // What the book holds of the other validators for the slot.
    fn seed_instance(&mut self, now: Timestamp, slot: u64) {
        let entries = self.book.entries(slot);
        let Some(instance) = self.instance(slot) else {
            return;
        };
        let votes = entries.votes.into_iter().map(|v| (v, RangeKind::Vote));
        let path_votes = entries
            .path_votes
            .into_iter()
            .map(|v| (v, RangeKind::PathVote));
        let finalized = entries
            .finalized_empty
            .into_iter()
            .map(|v| (v, RangeKind::Finalized));
        instance.inject(now, votes.chain(path_votes).chain(finalized));
        for (sender, metablock) in entries.finalized {
            instance.inject_finalized(now, sender, metablock);
        }
    }

    // The gate opened the slot: at its start, or later, after its deadline
    // and its decline, once the cap admitted it.
    fn open(&mut self, now: Timestamp, slot: u64) {
        if self.gate.is_halted(slot) {
            return;
        }
        let deadline = self.config.schedule.deadline(slot);
        if !self.instances.contains_key(&slot) {
            let Some(context) = self.context(slot) else {
                warn!(slot, "refuse to open a slot out of bound");
                return;
            };
            // one vote per slot: that of a declined slot is cast
            let instance = match self.book.own().votes.contains(slot) {
                true => QuantumChorus::declined(context, deadline, self.seed(slot)),
                false => QuantumChorus::new(context, deadline),
            };
            self.instances.insert(slot, instance);
            self.announce_opened(slot, deadline);
            self.seed_instance(now, slot);
        }
        let early = self.take_early(slot);
        self.touched.insert(slot);
        let Some(instance) = self.instances.get_mut(&slot) else {
            return;
        };
        instance.participate(now);
        // the timers of a slot run from its deadline, however late it opens
        match now >= deadline {
            true => instance.handle_deadline(now),
            false => self.timers.schedule(deadline, Wake::Deadline(slot)),
        }
        for (sender, message) in early {
            instance.handle_message(now, sender, message);
        }
    }

    // The deadline of these slots passed and they are not open: the all-⊥
    // vote in each, as one run of the own range.
    fn decline(&mut self, now: Timestamp, slots: Range<u64>) {
        let mut declined = IntervalSet::from_range(slots.clone());
        declined = declined.difference(self.gate.halted_above_cap());
        for (slot, instance) in self.instances.range_mut(slots) {
            // it casts its own vote, if it has none
            instance.decline(now);
            self.touched.insert(*slot);
            declined.remove(one(*slot));
        }
        self.add_own(RangeKind::Vote, &declined);
    }

    fn commit_empty(&mut self, slot: u64, path: CommitPath) {
        let Some(lanes) = self.num_lanes(slot) else {
            warn!(slot, "no commit for a slot out of bound");
            return;
        };
        let metablock = Lanes::new(lanes, |_| Entry::Excluded);
        self.push(RuntimeOutput::Commit(Slot(slot), metablock, path));
    }

    fn evaluate_book(&mut self, now: Timestamp) -> bool {
        if !mem::take(&mut self.book_dirty) {
            return false;
        }
        let cap = self.gate.cap();
        let declined = self.gate.declined_region();
        // the book decides nothing beyond its window
        let end = declined
            .end
            .min(cap.saturating_add(self.config.limits.window));
        let mut excluded = self.gate.halted_above_cap().clone();
        for slot in self.instances.keys() {
            excluded.insert(one(*slot));
        }
        let regions = Regions {
            declined: declined.start..end,
            excluded,
        };
        let step = self.book.evaluate(&regions);
        if step.is_empty() {
            return false;
        }
        self.conductor_dirty = true;
        let path_votes = &mut self.grown[kind_index(RangeKind::PathVote)];
        *path_votes = path_votes.union(&step.path_votes);
        let finalized = &mut self.grown[kind_index(RangeKind::Finalized)];
        *finalized = finalized.union(&step.fast).union(&step.gadget);

        // every slot commits, in order
        let fast = step.fast.elements().map(|slot| (slot, CommitPath::Fast));
        let gadget = step.gadget.elements();
        let mut commits: Vec<(u64, CommitPath)> = fast
            .chain(gadget.map(|slot| (slot, CommitPath::HaltingGadget)))
            .collect();
        commits.sort_unstable_by_key(|(slot, _)| *slot);
        for (slot, path) in commits {
            self.commit_empty(slot, path);
        }
        for s in step.halts.elements() {
            let slot = Slot(s);
            self.push(RuntimeOutput::Lifecycle(SlotLifecycle::Completed { slot }));
            self.gate.halt(s);
        }
        for (slot, _) in step.materialize {
            self.materialize(now, slot);
        }
        true
    }

    // f+1 of the stake finalized a metablock with a root in a slot this
    // validator declined: an instance takes the slot over, so that the
    // finalization pins the proposals and DA pulls them. It stays declined:
    // it is not opened, and the gate does not count it.
    fn materialize(&mut self, now: Timestamp, slot: u64) {
        if self.instances.contains_key(&slot) || self.gate.is_halted(slot) {
            return;
        }
        let Some(context) = self.context(slot) else {
            return;
        };
        let deadline = self.config.schedule.deadline(slot);
        let instance = QuantumChorus::declined(context, deadline, self.seed(slot));
        self.instances.insert(slot, instance);
        // DA drops everything for a slot that is not open
        self.announce_opened(slot, deadline);
        self.seed_instance(now, slot);
    }

    // One signature per kind and grown run. A run keeps its start while it
    // grows at its end, so the message replaces its predecessor in the
    // repeater (F-repeat-supersede), and it contains what that one covered.
    fn send_ranges(&mut self) {
        for kind in KINDS {
            let grown = mem::take(&mut self.grown[kind_index(kind)]);
            let own = self.book.own().of(kind);
            let runs: BTreeSet<(u64, u64)> = grown
                .iter()
                .filter_map(|part| own.run_of(part.start))
                .map(|run| (run.start, run.end))
                .collect();
            for (start, end) in runs {
                let Some(range) = SlotRange::new(start..end) else {
                    continue;
                };
                let last = range.last();
                let Ok(validators) = self.epoch_handle.validators_at(last) else {
                    continue;
                };
                let key = &self.config.chorus.credential.vote_key;
                let message = match kind {
                    RangeKind::Vote => CadenceWireMsg::signed_range_vote(range, key),
                    RangeKind::PathVote => CadenceWireMsg::signed_range_path_vote(range, key),
                    RangeKind::Finalized => CadenceWireMsg::RangeFinalized { range },
                };
                // alive until the agreed cap passes the range, as every
                // other message of Cadence (P-repeat-alive)
                let Outbound { to, message, qos } =
                    Outbound::<_, SlotRecipients>::broadcast(message)
                        .repeat_until(RepeatUntil::CapAdvanced(last));
                let to = to.at(last, validators.len());
                self.push(RuntimeOutput::Message(Outbound { to, message, qos }));
            }
        }
    }
}

#[cfg(test)]
impl Runtime {
    pub fn gate(&self) -> &Gate {
        &self.gate
    }

    pub fn book(&self) -> &DeclineBook {
        &self.book
    }

    pub fn instance_slots(&self) -> Vec<u64> {
        self.instances.keys().copied().collect()
    }

    pub fn participating_slots(&self) -> Vec<u64> {
        let instances = self.instances.iter();
        let participating = instances.filter(|(_, instance)| instance.is_participating());
        participating.map(|(slot, _)| *slot).collect()
    }

    pub fn coda_instances(&self) -> usize {
        self.instances
            .values()
            .filter(|instance| instance.is_participating())
            .count()
    }

    pub fn early_kept(&self) -> usize {
        self.early.values().map(Vec::len).sum()
    }

    pub fn agreed_cap(&self) -> u64 {
        self.agreed_cap
    }

    pub fn timers_len(&self) -> usize {
        self.timers.len()
    }

    pub fn rejected_len(&self) -> usize {
        self.rejected.len()
    }

    pub fn limit(&self) -> u64 {
        self.gate.limit()
    }

    pub fn declined_log(&self) -> &IntervalSet {
        &self.declined_log
    }
}

// The bounds of one runtime, driven by hand.
#[cfg(test)]
mod tests {
    use monad_mcp_common::{
        spec::ProposalHeader as _,
        stub::{KeyPair, NodeCredential},
    };
    use monad_mcp_epoch::stub::election::FixedProposerSchedule;

    use super::*;
    use crate::{message::LaneMessage, slot::test_util::proposal_header};

    const DELTA: TimestampDelta = TimestampDelta::from_millis(50);

    fn at(millis: u64) -> Timestamp {
        Timestamp::from_millis(millis)
    }

    // D_s = 200 + 100 s ms, start(s) = D_s − 100 ms, B = 2, skew 50 ms
    fn runtime(now: Timestamp) -> Runtime {
        let proposers = (0..2).map(NodeId::dummy).collect();
        let epoch = EpochHandle::new(
            ValidatorData::dummy(4),
            FixedProposerSchedule::new(proposers),
        );
        let interval = TimestampDelta::from_millis(100);
        let config = RuntimeConfig {
            chorus: ChorusConfig {
                delta: DELTA,
                credential: NodeCredential::dummy(0),
            },
            schedule: Schedule::new(at(200), interval, interval),
            concurrency: NonZeroU64::new(2).unwrap(),
            clock_skew: DELTA,
            limits: BookLimits::default(),
        };
        Runtime::new(config, epoch, Recovered::default(), now)
    }

    fn positive_vote(from: u64, slot: u64, variant: u8) -> CadenceWireMsg {
        let root = proposal_header(slot, 0, variant).pid();
        let entries = Lanes::from_vec(vec![Entry::Included(root), Entry::Excluded]).unwrap();
        CadenceWireMsg::signed_vote(Slot(slot), entries, &KeyPair::dummy(from))
    }

    fn positive_path_vote(from: u64, slot: u64) -> CadenceWireMsg {
        let root = proposal_header(slot, 0, 0).pid();
        let entries = Lanes::from_vec(vec![
            PathEntry::Fast(Entry::Included(root)),
            PathEntry::Fast(Entry::Excluded),
        ])
        .unwrap();
        CadenceWireMsg::signed_path_vote(Slot(slot), entries, &KeyPair::dummy(from))
    }

    fn coda_message(slot: u64) -> CadenceWireMsg {
        let message = monad_pq_coda::CodaMessage {
            step: monad_pq_coda::Step::Vote1,
            view: 1,
            value: monad_pq_coda::Choice::Empty,
        };
        let lane = monad_pq_api::Lane::new_unchecked(0);
        CadenceWireMsg::Coda {
            slot: Slot(slot),
            messages: vec![LaneMessage { lane, message }],
        }
    }

    fn range_vote(signer: u64, range: Range<u64>) -> CadenceWireMsg {
        let range = SlotRange::new(range).unwrap();
        CadenceWireMsg::signed_range_vote(range, &KeyPair::dummy(signer))
    }

    fn messages(runtime: &mut Runtime) -> Vec<CadenceWireMsg> {
        let mut sent = Vec::new();
        while let Some(output) = runtime.poll() {
            if let RuntimeOutput::Message(outbound) = output {
                sent.push(outbound.message);
            }
        }
        sent
    }

    fn verifies() -> u64 {
        monad_mcp_common::stub::verify_stats().single_verifies
    }

    fn v(index: usize) -> ValidatorIndex {
        ValidatorIndex::new_unchecked(index)
    }

    // A vote or path vote with a root, for a slot that is not open yet and
    // starts within the clock skew, waits for the opening: the first of a
    // sender per slot and kind, and nothing is sent for it. A Coda message
    // is not kept.
    #[test]
    fn early_messages_wait_for_the_opening_bounded_and_unsent() {
        let mut runtime = runtime(at(0));
        assert!(runtime.instance_slots().is_empty());
        // start(0) = 100 ms is within the skew of 60 ms; start(1) is not
        let now = at(60);
        for variant in 0..100 {
            runtime.receive(now, NodeId::dummy(1), positive_vote(1, 0, variant));
        }
        assert_eq!(runtime.early_kept(), 1, "the first of the sender");
        runtime.receive(now, NodeId::dummy(1), positive_path_vote(1, 0));
        runtime.receive(now, NodeId::dummy(2), positive_vote(2, 0, 0));
        runtime.receive(now, NodeId::dummy(2), positive_vote(2, 0, 0));
        assert_eq!(runtime.early_kept(), 3, "one per sender and kind");
        runtime.receive(now, NodeId::dummy(2), coda_message(0));
        runtime.receive(now, NodeId::dummy(2), positive_vote(2, 1, 0));
        runtime.receive(now, NodeId::dummy(9), positive_vote(9, 0, 0));
        assert_eq!(runtime.early_kept(), 3);
        assert!(messages(&mut runtime).is_empty());
        assert!(runtime.instance_slots().is_empty());

        runtime.handle_due(at(100));
        assert_eq!(runtime.instance_slots(), vec![0]);
        assert_eq!(runtime.early_kept(), 0, "replayed at the opening");

        // slot 3 starts at 400 ms and the cap, 0, does not admit it: what
        // is kept for it is dropped when it is declined, at 500 ms
        runtime.handle_due(at(450));
        assert_eq!(runtime.instance_slots(), vec![0, 1]);
        assert_eq!(runtime.gate().declined_region(), 2..3);
        runtime.receive(at(450), NodeId::dummy(1), positive_vote(1, 3, 0));
        // slot 2 is declined: it does not take the vote
        runtime.receive(at(450), NodeId::dummy(1), positive_vote(1, 2, 0));
        assert_eq!(runtime.early_kept(), 1);
        runtime.handle_due(at(500));
        assert_eq!(runtime.gate().declined_region(), 2..4);
        assert_eq!(runtime.early_kept(), 0);
        assert_eq!(runtime.instance_slots(), vec![0, 1]);
        assert_eq!(runtime.book().footprint(), 0);
    }

    // A real early vote is not replaced by a later message under the same
    // sender id, and it counts at the opening.
    #[test]
    fn a_later_spoof_does_not_evict_a_real_early_vote() {
        let mut runtime = runtime(at(0));
        let now = at(60);
        runtime.receive(now, NodeId::dummy(1), positive_vote(1, 0, 0));
        // signed by 3, sent as 1
        runtime.receive(now, NodeId::dummy(1), positive_vote(3, 0, 1));
        assert_eq!(runtime.early_kept(), 1);
        let checks = verifies();
        runtime.handle_due(at(100));
        assert_eq!(verifies(), checks + 1, "the real vote is checked once");
        assert_eq!(runtime.early_kept(), 0);
    }

    // With a clock skew of 5 s the slots of the next 50 starts may hold
    // early messages, two seats each: the per-sender bound caps them.
    #[test]
    fn the_early_messages_of_a_sender_are_bounded() {
        let proposers = (0..2).map(NodeId::dummy).collect();
        let epoch = EpochHandle::new(
            ValidatorData::dummy(4),
            FixedProposerSchedule::new(proposers),
        );
        let interval = TimestampDelta::from_millis(100);
        let config = RuntimeConfig {
            chorus: ChorusConfig {
                delta: DELTA,
                credential: NodeCredential::dummy(0),
            },
            schedule: Schedule::new(at(200), interval, interval),
            concurrency: NonZeroU64::new(2).unwrap(),
            clock_skew: TimestampDelta::from_millis(5_000),
            limits: BookLimits::default(),
        };
        let mut runtime = Runtime::new(config, epoch, Recovered::default(), at(0));
        for slot in 2..45 {
            runtime.receive(at(60), NodeId::dummy(1), positive_vote(1, slot, 0));
            runtime.receive(at(60), NodeId::dummy(1), positive_path_vote(1, slot));
        }
        assert_eq!(runtime.early_kept(), EARLY_PER_SENDER);
    }

    // A range is kept up to the first slot from the future, and its
    // signature is checked once: not when it adds nothing, not again when
    // the check failed, and never for the validator's own.
    #[test]
    fn a_range_is_clipped_at_the_horizon_and_verified_once() {
        let mut runtime = runtime(at(0));
        runtime.handle_due(at(450));
        messages(&mut runtime);
        let checks = verifies();
        // start(4) = 500 ms is within the skew, start(5) is not
        let range = range_vote(1, 2..1_000);
        runtime.receive(at(450), NodeId::dummy(1), range.clone());
        assert_eq!(verifies(), checks + 1);
        assert_eq!(runtime.book().entries(4).votes, vec![v(1)]);
        assert!(runtime.book().entries(5).votes.is_empty());
        assert_eq!(runtime.book().footprint(), 1);
        runtime.receive(at(450), NodeId::dummy(1), range.clone());
        assert_eq!(verifies(), checks + 1, "it adds nothing");
        // the same message later: the slots that are no longer from the
        // future are new
        runtime.receive(at(460), NodeId::dummy(1), range);
        assert_eq!(verifies(), checks + 1, "nothing new within 10 ms");

        // signed by 3, sent as 2
        let forged = range_vote(3, 2..10);
        runtime.receive(at(450), NodeId::dummy(2), forged.clone());
        assert_eq!(verifies(), checks + 2);
        runtime.receive(at(450), NodeId::dummy(2), forged);
        assert_eq!(verifies(), checks + 2, "a failed check is remembered");
        assert!(runtime.book().entries(2).votes == vec![v(1)]);

        // the own range, from the network; and a stranger's
        runtime.receive(at(450), NodeId::dummy(0), range_vote(0, 2..10));
        runtime.receive(at(450), NodeId::dummy(9), range_vote(9, 2..10));
        assert_eq!(verifies(), checks + 2);
        assert_eq!(runtime.book().footprint(), 1);
        // below the cap nothing is kept: all of it is behind
        let mut runtime = self::runtime(at(0));
        runtime.handle_chain_cert(at(450), Slot(8));
        runtime.receive(at(450), NodeId::dummy(1), range_vote(1, 2..8));
        assert_eq!(runtime.book().footprint(), 0);
    }

    // The memory of failed range checks forgets the oldest when full: past
    // MAX_REJECTED forgeries a new one is still remembered.
    #[test]
    fn the_failed_range_checks_forget_the_oldest() {
        let mut runtime = runtime(at(0));
        runtime.handle_due(at(450));
        messages(&mut runtime);
        // signed by 3, sent as 2, each a different range
        let forged = |i: u64| range_vote(3, 2..2 + i);
        let now = at(450);
        let checks = verifies();
        for i in 1..=MAX_REJECTED as u64 + 1 {
            runtime.receive(now, NodeId::dummy(2), forged(i));
        }
        assert_eq!(verifies(), checks + MAX_REJECTED as u64 + 1);
        assert_eq!(runtime.rejected_len(), MAX_REJECTED);
        // the newest are remembered, the oldest is checked again
        runtime.receive(now, NodeId::dummy(2), forged(MAX_REJECTED as u64 + 1));
        assert_eq!(verifies(), checks + MAX_REJECTED as u64 + 1);
        runtime.receive(now, NodeId::dummy(2), forged(1));
        assert_eq!(verifies(), checks + MAX_REJECTED as u64 + 2);
        // and a new forgery is remembered
        let new = range_vote(3, 3..10);
        runtime.receive(now, NodeId::dummy(2), new.clone());
        runtime.receive(now, NodeId::dummy(2), new);
        assert_eq!(verifies(), checks + MAX_REJECTED as u64 + 3);
    }

    // A validator that hears nothing for a thousand slots: B open slots,
    // one run of votes, and no state per declined slot.
    #[test]
    fn a_stuck_validator_keeps_b_slots_and_one_range() {
        let mut runtime = runtime(at(0));
        let mut ranges = 0;
        for slot in 0..1_000u64 {
            runtime.handle_due(at(200 + 100 * slot));
            assert!(runtime.gate().opened_unhalted() <= 2);
            let sent = messages(&mut runtime);
            assert!(sent.len() <= 1, "slot {slot}: {sent:?}");
            ranges += sent.iter().filter(|m| m.range().is_some()).count();
        }
        assert_eq!(ranges, 1_000, "one range of votes per deadline");
        assert_eq!(runtime.instance_slots(), vec![0, 1]);
        assert_eq!(runtime.coda_instances(), 2);
        let own = runtime.book().own();
        assert_eq!(own.votes, IntervalSet::from_range(0..1_000));
        assert!(own.path_votes.is_empty() && own.finalized.is_empty());
        assert_eq!(runtime.book().footprint(), 0);
        assert_eq!(runtime.early_kept(), 0);
        // the wakes are those of the two open slots and of the gate
        assert!(runtime.timers.len() <= 8, "{}", runtime.timers.len());

        // a single late step declines the same in one run, with one message
        let mut late = self::runtime(at(0));
        late.handle_due(at(200 + 100 * 999));
        let sent = messages(&mut late);
        assert_eq!(sent, vec![range_vote(0, 0..1_000)]);
    }

    // B = 40, cap 0, slots 0..19 open: validators 1 and 2 voted all-⊥ in
    // the odd slots 1..17 only, one range each. The book keeps 8 runs of a
    // sender, so it does not admit the ninth; the open instance of slot 17
    // takes it all the same, with one check of the signature, and casts the
    // path vote. A repeat is not checked again.
    #[test]
    fn a_range_the_book_does_not_admit_still_reaches_an_open_instance() {
        let wide = || {
            let proposers = (0..2).map(NodeId::dummy).collect();
            let epoch = EpochHandle::new(
                ValidatorData::dummy(4),
                FixedProposerSchedule::new(proposers),
            );
            let interval = TimestampDelta::from_millis(100);
            let config = RuntimeConfig {
                chorus: ChorusConfig {
                    delta: DELTA,
                    credential: NodeCredential::dummy(0),
                },
                schedule: Schedule::new(at(200), interval, interval),
                concurrency: NonZeroU64::new(40).unwrap(),
                clock_skew: DELTA,
                limits: BookLimits::default(),
            };
            let mut runtime = Runtime::new(config, epoch, Recovered::default(), at(0));
            runtime.handle_due(at(2_000));
            runtime
        };
        let mut runtime = wide();
        assert_eq!(runtime.gate().cap(), 0);
        assert!(runtime.instance_slots().contains(&17));
        for from in 1..3 {
            for slot in (1..=17).step_by(2) {
                runtime.receive(
                    at(2_000),
                    NodeId::dummy(from),
                    range_vote(from, slot..slot + 1),
                );
            }
        }
        let path_votes = &runtime.book().own().path_votes;
        for slot in (1..=17).step_by(2) {
            assert!(path_votes.contains(slot), "slot {slot}: {path_votes:?}");
        }
        let checks = verifies();
        for from in 1..3 {
            runtime.receive(at(2_010), NodeId::dummy(from), range_vote(from, 17..18));
        }
        assert_eq!(verifies(), checks, "a repeat adds nothing");
    }

    // After a stall far longer than anything Chain Sync left open, the own
    // runs reach from deep below the agreed cap to just above it. A restart
    // replays the commits and the halts of the slots at or above the cap
    // only, and its cost does not depend on how far below the runs start.
    #[test]
    fn a_restart_replays_nothing_below_the_agreed_cap() {
        let proposers = (0..2).map(NodeId::dummy).collect();
        let epoch = EpochHandle::new(
            ValidatorData::dummy(4),
            FixedProposerSchedule::new(proposers),
        );
        let interval = TimestampDelta::from_millis(100);
        let config = RuntimeConfig {
            chorus: ChorusConfig {
                delta: DELTA,
                credential: NodeCredential::dummy(0),
            },
            schedule: Schedule::new(at(200), interval, interval),
            concurrency: NonZeroU64::new(2).unwrap(),
            clock_skew: DELTA,
            limits: BookLimits::default(),
        };
        // a run of 2^40 slots: walking it would not end
        let agreed = 1 << 40;
        let run = 0..agreed + 4;
        let own = OwnRanges {
            votes: IntervalSet::from_range(run.clone()),
            path_votes: IntervalSet::from_range(run.clone()),
            finalized: IntervalSet::from_range(run.clone()),
            fast: IntervalSet::from_range(run),
            halted: IntervalSet::from_range(agreed..agreed + 4),
        };
        let recovered = Recovered {
            conductor: ConductorPersist {
                agreed_cap: Slot(agreed),
                own,
            },
            records: BTreeMap::new(),
        };
        let mut runtime = Runtime::new(config, epoch, recovered, at(0));
        let mut commits = Vec::new();
        let mut completed = Vec::new();
        while let Some(output) = runtime.poll() {
            match output {
                RuntimeOutput::Commit(slot, _, path) => commits.push((slot.get(), path)),
                RuntimeOutput::Lifecycle(SlotLifecycle::Completed { slot }) => {
                    completed.push(slot.get())
                }
                _ => {}
            }
        }
        let above: Vec<u64> = (agreed..agreed + 4).collect();
        let fast: Vec<(u64, CommitPath)> = above.iter().map(|s| (*s, CommitPath::Fast)).collect();
        assert_eq!(commits, fast);
        assert_eq!(completed, above);
        assert_eq!(runtime.gate().cap(), agreed + 4);
    }

    // The book decides nothing at or beyond cap + W.
    #[test]
    fn the_book_decides_nothing_beyond_its_window() {
        let proposers = (0..2).map(NodeId::dummy).collect();
        let epoch = EpochHandle::new(
            ValidatorData::dummy(4),
            FixedProposerSchedule::new(proposers),
        );
        let interval = TimestampDelta::from_millis(100);
        let config = RuntimeConfig {
            chorus: ChorusConfig {
                delta: DELTA,
                credential: NodeCredential::dummy(0),
            },
            schedule: Schedule::new(at(200), interval, interval),
            concurrency: NonZeroU64::new(2).unwrap(),
            clock_skew: DELTA,
            limits: BookLimits {
                window: 10,
                ..BookLimits::default()
            },
        };
        let mut runtime = Runtime::new(config, epoch, Recovered::default(), at(0));
        let now = at(200 + 100 * 40);
        runtime.handle_due(now);
        for from in 1..3 {
            runtime.receive(now, NodeId::dummy(from), range_vote(from, 0..41));
        }
        let own = runtime.book().own();
        assert_eq!(own.path_votes, IntervalSet::from_range(0..10));
        assert_eq!(own.votes, IntervalSet::from_range(0..41));
    }
}
