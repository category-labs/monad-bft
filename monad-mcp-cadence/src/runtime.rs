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

use std::{collections::VecDeque, num::NonZeroU64, sync::Arc};

use monad_mcp_common::spec::ValidatorData as _;
use tracing::{debug, trace};

use super::{
    conductor::{Conductor, ConductorOutput},
    message::{CadenceMessage, CadenceWireMsg, Inbound, Outbound, Recipients},
    range_store::{RangeStore, SlotRanges},
    slot::{
        SlotConsensus, SlotOutput,
        range::{RangeCommitMsg, RangeCommitQc, RangeFastBlock, RangeMessage, RangeVoteMsg},
    },
    slot_manager::SlotManager,
    timers::Timers,
    types::{
        EpochHandle, NodeCredential, NodeId, Slot, SlotLifecycle, SlotRange, SlotScoped, Timestamp,
        TimestampDelta, ValidatorData, ValidatorSet,
    },
};

// A Runtime is a process that exchanges messages with peers, takes local
// inputs and produces local outputs, and owns its timers.
pub trait Runtime {
    type Message;
    type LocalIn;
    type LocalOut;

    fn receive(&mut self, now: Timestamp, inbound: Inbound<Self::Message>);
    fn poll_msg(&mut self) -> Option<Outbound<Self::Message>>;

    fn handle_input(&mut self, now: Timestamp, input: Self::LocalIn);
    fn poll_output(&mut self) -> Option<Self::LocalOut>;

    fn handle_due(&mut self, now: Timestamp);
    fn next_due(&self) -> Option<Timestamp>;
}

// without a conductor's horizon: the bound of the input buffer
const DEFAULT_MATERIALIZE_HORIZON: u64 = 256;

/// The runtime's own knobs for range messages (design §7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeConfig {
    /// How far past the cap a declined slot is materialized on a per-slot
    /// message or input. None: the conductor's (`B + lag_threshold` for the
    /// gate).
    pub materialize_horizon: Option<u64>,
    /// An own range is re-sent once it grew by this many slots since it was
    /// last sent; 1 sends at every extension.
    pub range_send_every: NonZeroU64,
    /// Each own range message that still holds a slot not finalized here
    /// is re-sent when it was last sent this long ago. None: never.
    pub range_resend: Option<TimestampDelta>,
    /// false: every declined slot gets an instance and votes per slot, as
    /// in the first pass; for comparison.
    pub ranges: bool,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            materialize_horizon: None,
            range_send_every: NonZeroU64::MIN,
            // the production repeater's interval
            range_resend: Some(TimestampDelta::from_millis(5_000)),
            ranges: true,
        }
    }
}

/// What the range machinery did, for evaluation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RangeStats {
    pub sent_votes: u64,
    pub sent_commits: u64,
    pub sent_fast_blocks: u64,
    pub sent_commit_qcs: u64,
    /// slots finalized without an instance
    pub finalized_without_instance: u64,
    /// slots materialized after a decline
    pub materialized: u64,
    pub max_instances: usize,
    pub max_store: usize,
}

// This validator's own ranges: the run of slots it declined (its vote
// range) and the latest run it commits empty.
#[derive(Default)]
struct OwnRanges {
    vote: Option<SlotRange>,
    vote_sent: Option<RangeVoteMsg>,
    commit: Option<SlotRange>,
    commit_sent: Option<RangeCommitMsg>,
    // every slot range-committed, from the cap on: binds an instance
    // materialized later, whatever the store kept
    committed: SlotRanges,
    // commit ranges below the current one, sent at the next flush
    commit_pieces: Vec<SlotRange>,
    // certificates formed here, sent at the next flush
    formed: Vec<RangeMessage>,
    // Every message sent, each with when it was last: re-sent until each
    // of its slots is finalized here, each run on its own. Bounded by the
    // runs above the cap: vote runs break only at slots opened on time,
    // below cap + B; commit runs at instances, within the horizon.
    outstanding: Vec<(RangeMessage, Timestamp)>,
    resend_armed: bool,
    flush_armed: bool,
}

impl OwnRanges {
    // the latest own range grew past what was sent of it
    fn unsent(&self) -> bool {
        let unsent = |range: Option<SlotRange>, sent: Option<SlotRange>| {
            range.is_some_and(|range| Some(range) != sent)
        };
        unsent(self.vote, self.vote_sent.as_ref().map(RangeVoteMsg::range))
            || unsent(
                self.commit,
                self.commit_sent.as_ref().map(RangeCommitMsg::range),
            )
    }

    // the own message of this kind holding `slot`, as sent
    fn sent_holding(&self, slot: Slot, kind: fn(&RangeMessage) -> bool) -> Option<&RangeMessage> {
        let mut sent = self.outstanding.iter().map(|(message, _)| message);
        sent.find(|message| kind(message) && message.range().contains(slot))
    }
}

// A canonical runtime implementation for cadence.
pub struct CadenceRuntime<S, C>
where
    S: SlotConsensus,
    C: Conductor,
{
    clock: Timestamp,
    slot_manager: SlotManager<S>,
    conductor: C,
    // gives the recipients of a slot instance their table
    epoch_handle: EpochHandle,
    timers: Timers<PendingWake<S::Timer, C::Alarm>>,
    outbox: VecDeque<Outbound<CadenceWireMsg<S, C>>>,
    outputs: VecDeque<CadenceOutput<S>>,

    config: RuntimeConfig,
    materialize_horizon: u64,
    // Some: declined slots go without an instance, as range slots
    range_credential: Option<NodeCredential>,
    ranges: RangeStore,
    own: OwnRanges,
    // slots this validator declined, from the cap on
    declined: SlotRanges,
    // slots whose all-⊥ fast block is known from range votes or certificates
    fast_known: SlotRanges,
    // slots of a range fast block or commit certificate sent or kept here:
    // a certificate formed for them is not sent again
    fast_certified: SlotRanges,
    commit_certified: SlotRanges,
    // one past the highest slot finalized here: the horizon of
    // materialization counts from here when the cap lags behind it
    finalized_high: Slot,
    stats: RangeStats,
}

// Invariant: a slot's Finalized precedes its Lifecycle(Completed).
//
// A slot that finalizes while declined has Lifecycle(Declined), Finalized
// and Completed but no Opened, before or after: the gate passes over a
// completed slot without opening it, as the participate, complete and
// abandon of §2.5 in one step that sends nothing. A consumer must not take
// Opened as a prerequisite of Finalized.
pub enum CadenceOutput<S: SlotConsensus> {
    Lifecycle(SlotLifecycle),
    Local(Slot, S::LocalOut),
    // todo: attach FastCommitVote/FastBlock as data
    CommitOptimistic(Slot),
    Finalized(Slot, S::FinalizationData),
}

enum PendingWake<Timer, Alarm> {
    Deadline(Slot),
    SlotTimer(Slot, Timer),
    Alarm(Alarm),
    RangeResend,
    RangeFlush,
}

impl<S, C> CadenceRuntime<S, C>
where
    S: SlotConsensus,
    C: Conductor,
{
    pub fn new(slot_manager: SlotManager<S>, conductor: C, epoch_handle: EpochHandle) -> Self {
        Self::with_config(
            slot_manager,
            conductor,
            epoch_handle,
            RuntimeConfig::default(),
        )
    }

    pub fn with_config(
        slot_manager: SlotManager<S>,
        conductor: C,
        epoch_handle: EpochHandle,
        config: RuntimeConfig,
    ) -> Self {
        let materialize_horizon = config
            .materialize_horizon
            .or(conductor.materialize_horizon())
            .unwrap_or(DEFAULT_MATERIALIZE_HORIZON);
        let range_credential = S::range_credential(slot_manager.config())
            .filter(|_| config.ranges)
            .cloned();
        let mut runtime = Self {
            clock: Timestamp::GENESIS,
            slot_manager,
            conductor,
            epoch_handle,
            timers: Timers::default(),
            outbox: VecDeque::new(),
            outputs: VecDeque::new(),
            config,
            materialize_horizon,
            range_credential,
            ranges: RangeStore::default(),
            own: OwnRanges::default(),
            declined: SlotRanges::default(),
            fast_known: SlotRanges::default(),
            fast_certified: SlotRanges::default(),
            commit_certified: SlotRanges::default(),
            finalized_high: Slot::FIRST,
            stats: RangeStats::default(),
        };
        runtime.step();
        runtime
    }

    // in actual runtime this can be controlled by the system clock.
    pub fn advance_clock(&mut self, now: Timestamp) {
        assert!(now >= self.clock);
        self.clock = now;
    }

    pub fn range_stats(&self) -> RangeStats {
        self.stats
    }

    /// Slot instances held now, closed ones until the cap passes them.
    pub fn instances(&self) -> usize {
        self.slot_manager.instances()
    }

    /// Slot instances not yet closed.
    pub fn live_instances(&self) -> usize {
        self.slot_manager.live_instances()
    }

    /// Range messages and certificates kept now.
    pub fn range_store_len(&self) -> usize {
        self.ranges.len()
    }

    fn handle_wake(&mut self, wake: PendingWake<S::Timer, C::Alarm>) {
        match wake {
            PendingWake::Alarm(alarm) => {
                self.conductor.handle_alarm(self.clock, alarm);
            }
            PendingWake::Deadline(slot)
                if let Some(instance) = self.slot_manager.slot_instance(slot) =>
            {
                instance.handle_deadline();
            }
            PendingWake::SlotTimer(slot, timer)
                if let Some(instance) = self.slot_manager.slot_instance(slot) =>
            {
                instance.handle_timer(timer);
            }
            PendingWake::Deadline(slot) | PendingWake::SlotTimer(slot, _) => {
                debug!(?slot, "wake for a slot without instance");
            }
            PendingWake::RangeResend => self.resend_ranges(),
            PendingWake::RangeFlush => self.flush_ranges(),
        }
    }

    fn handle_message(&mut self, sender: NodeId, message: CadenceWireMsg<S, C>) {
        let now = self.clock;
        match message {
            CadenceMessage::Conductor(message) => {
                self.conductor.handle_message(now, sender, message);
            }
            CadenceMessage::Range(message) => {
                self.handle_range_message(sender, message);
            }
            CadenceMessage::Slot(message) => {
                let slot = message.slot();
                if !self.slot_manager.has_instance(slot) && self.may_materialize(slot) {
                    self.materialize(slot);
                }
                match self.slot_manager.slot_instance(slot) {
                    Some(instance) => instance.handle_message(sender, message),
                    None => trace!(?slot, ?sender, "message for a slot without instance"),
                }
                // a materialized slot's empty commit joins the own commit range
                if self.ranges_on() && self.declined.contains(slot) {
                    self.advance_range_slots();
                }
            }
        }
    }

    fn step(&mut self) {
        while self.step_once() {}
        let live = self.slot_manager.live_instances();
        self.stats.max_instances = self.stats.max_instances.max(live);
        self.stats.max_store = self.stats.max_store.max(self.ranges.len());
    }

    // returns true if any progress was made
    fn step_once(&mut self) -> bool {
        // todo: use a fair poll order to avoid starvation
        if let Some((slot, out)) = self.slot_manager.poll_any() {
            self.handle_slot_output(slot, out);
            return true;
        }

        if let Some(out) = self.conductor.poll() {
            self.handle_conductor_output(out);
            return true;
        }

        false
    }

    fn handle_slot_output(&mut self, slot: Slot, out: SlotOutput<S>) {
        let now = self.clock;
        match out {
            SlotOutput::ScheduleTimer(delta, timer) => {
                self.timers
                    .schedule(now + delta, PendingWake::SlotTimer(slot, timer));
            }
            SlotOutput::Send(outbound) => {
                let Outbound { to, message, qos } = outbound;
                debug_assert_eq!(message.slot(), slot);
                let Ok(validators) = self.epoch_handle.validators_at(slot) else {
                    return;
                };
                let to = to.at(slot, validators.len());
                let message = CadenceMessage::Slot(message);
                self.outbox.push_back(Outbound { to, message, qos });
            }
            SlotOutput::Local(command) => {
                self.outputs.push_back(CadenceOutput::Local(slot, command));
            }
            SlotOutput::CommitOptimistic(_) => {
                self.outputs
                    .push_back(CadenceOutput::CommitOptimistic(slot));
            }
            SlotOutput::Finalize(data) => {
                self.finalize(slot, data);
            }
            SlotOutput::Fault { reason } => {
                tracing::warn!(?slot, reason = %reason, "slot faulted");
                self.complete(slot);
            }
        }
    }

    fn finalize(&mut self, slot: Slot, data: S::FinalizationData) {
        if let Some(next) = slot.checked_next() {
            self.finalized_high = self.finalized_high.max(next);
        }
        self.outputs.push_back(CadenceOutput::Finalized(slot, data));
        self.conductor.handle_slot_finalization(self.clock, slot);
        self.complete(slot);
    }

    fn complete(&mut self, slot: Slot) {
        let completed = SlotLifecycle::Completed { slot };
        self.outputs.push_back(CadenceOutput::Lifecycle(completed));
        self.slot_manager.close(slot);
    }

    fn handle_conductor_output(&mut self, out: ConductorOutput<C>) {
        match out {
            ConductorOutput::Send(outbound) => {
                let outbound = outbound.map(CadenceMessage::Conductor);
                self.outbox.push_back(outbound);
            }
            ConductorOutput::ScheduleAlarm(at, alarm) => {
                self.timers.schedule(at, PendingWake::Alarm(alarm));
            }
            ConductorOutput::CloseSlots { cap } => {
                self.slot_manager.advance_cap(cap);
                let cap = self.slot_manager.cap();
                self.ranges.prune(cap);
                self.declined.prune(cap);
                self.fast_known.prune(cap);
                self.fast_certified.prune(cap);
                self.commit_certified.prune(cap);
                self.own.committed.prune(cap);
                let advance = SlotLifecycle::CapAdvance { cap };
                self.outputs.push_back(CadenceOutput::Lifecycle(advance));
            }
            ConductorOutput::OpenSlot { slot, deadline } => {
                let late_by = self.clock.duration_since(deadline);
                let late_by = late_by.unwrap_or(TimestampDelta::ZERO);
                if self.ranges_on() {
                    match late_by == TimestampDelta::ZERO {
                        // it may vote positive: the vote range ends here
                        true => self.break_vote_range(),
                        // opened late, it votes ⊥ as a declined slot does
                        false => self.extend_vote_range(slot),
                    }
                    if !self.slot_manager.has_instance(slot) && self.declined.contains(slot) {
                        self.materialize(slot);
                    }
                }
                let Some(instance) = self.slot_manager.get_or_create(slot) else {
                    return;
                };
                instance.participate(late_by);
                // a deadline already passed fires at once
                self.timers.schedule(deadline, PendingWake::Deadline(slot));
                let opened = SlotLifecycle::Opened { slot, deadline };
                self.outputs.push_back(CadenceOutput::Lifecycle(opened));
            }
            ConductorOutput::DeclineSlot { slot, deadline } if self.ranges_on() => {
                // no instance: the slot is a range slot until a per-slot
                // message or input materializes it (§7.4)
                if self.slot_manager.is_closed(slot) {
                    return;
                }
                self.declined.insert_slot(slot);
                if let Some(instance) = self.slot_manager.slot_instance(slot) {
                    instance.handle_deadline();
                }
                self.extend_vote_range(slot);
                // the slot's chunks are kept from here on (§2.3)
                let declined = SlotLifecycle::Declined { slot, deadline };
                self.outputs.push_back(CadenceOutput::Lifecycle(declined));
                self.advance_range_slots();
            }
            ConductorOutput::DeclineSlot { slot, deadline } => {
                let Some(instance) = self.slot_manager.get_or_create(slot) else {
                    return;
                };
                instance.handle_deadline();
                // the slot's chunks are kept from here on (§2.3)
                let declined = SlotLifecycle::Declined { slot, deadline };
                self.outputs.push_back(CadenceOutput::Lifecycle(declined));
            }
        }
    }
}

// ---- range messages and range slots (design §7) ----

impl<S, C> CadenceRuntime<S, C>
where
    S: SlotConsensus,
    C: Conductor,
{
    fn ranges_on(&self) -> bool {
        self.range_credential.is_some()
    }

    // a range slot: declined here, at or above the cap, without an instance
    // and not completed
    fn is_range_slot(&self, slot: Slot) -> bool {
        self.declined.contains(slot)
            && !self.slot_manager.has_instance(slot)
            && !self.slot_manager.is_closed(slot)
    }

    // A per-slot message or input for a declined slot near the finalized
    // prefix creates its instance; beyond the horizon it is dropped, which
    // bounds what a Byzantine sender can materialize. The horizon counts
    // from the cap, or from the highest finalized slot when the cap is held
    // back by a few missed slots: the jump counts missed slots, not the
    // distance, so such a validator does not jump, and its peers' per-slot
    // messages are all it gets for the slots they opened. Live instances
    // stay bounded: below the highest finalized slot fewer than
    // lag_threshold slots are not completed, or the validator jumps.
    fn may_materialize(&self, slot: Slot) -> bool {
        let base = self.slot_manager.cap().max(self.finalized_high);
        self.ranges_on()
            && self.is_range_slot(slot)
            && slot.get() < base.get().saturating_add(self.materialize_horizon)
    }

    // The validators of the range's epoch; None if the range crosses an
    // epoch boundary.
    fn validators_of(&self, range: SlotRange) -> Option<Arc<ValidatorData>> {
        let first = self.epoch_handle.validators_at(range.start()).ok()?;
        let last = range.end().checked_sub(1)?;
        let last = self.epoch_handle.validators_at(last).ok()?;
        Arc::ptr_eq(&first, &last).then_some(first)
    }

    fn same_epoch(&self, start: Slot, end: Slot) -> bool {
        SlotRange::new(start, end).is_some_and(|range| self.validators_of(range).is_some())
    }

    // The instance of a declined slot, seeded with what it missed: its own
    // decline and its own range commit, from this validator's own record,
    // then every kept range vote and commit containing it, and every
    // certificate held for it (§7.4). Participation, if the gate opened it,
    // comes after.
    fn materialize(&mut self, slot: Slot) {
        let Ok(validators) = self.epoch_handle.validators_at(slot) else {
            return;
        };
        let Some(credential) = self.range_credential.clone() else {
            return;
        };
        let is_vote = |message: &RangeMessage| matches!(message, RangeMessage::Vote(_));
        let is_commit = |message: &RangeMessage| matches!(message, RangeMessage::Commit(_));
        let is_block = |message: &RangeMessage| matches!(message, RangeMessage::FastBlock(_));
        // the own range vote holding the slot is the decline; a per-slot one
        // would say ⊥ twice
        let covered = self.own.vote.is_some_and(|vote| vote.contains(slot))
            || self.own.sent_holding(slot, is_vote).is_some();
        // the own range commit binds the instance whatever the store kept:
        // a commit voter casts no fallback vote
        let own_commit = match self.own.committed.contains(slot) {
            false => None,
            true => Some(match self.own.sent_holding(slot, is_commit) {
                Some(commit) => commit.clone(),
                None => {
                    let range = slot
                        .checked_next()
                        .and_then(|end| SlotRange::new(slot, end));
                    let Some(range) = range else {
                        return;
                    };
                    RangeCommitMsg::new_signed(range, &credential.vote_key).into()
                }
            }),
        };
        // the all-⊥ fast block, from a certificate kept or sent here, or
        // formed from the range votes kept
        let mut fast_blocks: Vec<RangeFastBlock> =
            self.ranges.fast_blocks.containing(slot).cloned().collect();
        if let Some(RangeMessage::FastBlock(block)) = self.own.sent_holding(slot, is_block) {
            fast_blocks.push(block.clone());
        }
        if fast_blocks.is_empty()
            && self.fast_known.contains(slot)
            && let Some(segment) = self.ranges.votes.segment_at(slot, &validators)
        {
            let signers = segment.signers.iter().copied();
            fast_blocks.push(RangeFastBlock::aggregate(
                segment.range,
                signers,
                &validators,
            ));
        }

        let Self {
            slot_manager,
            ranges,
            stats,
            ..
        } = self;
        let Some(instance) = slot_manager.get_or_create(slot) else {
            return;
        };
        stats.materialized += 1;
        debug!(?slot, "declined slot materialized");
        match covered {
            true => instance.handle_covered_deadline(),
            false => instance.handle_deadline(),
        }
        if let Some(commit) = own_commit {
            instance.handle_range(credential.node_id, &commit);
        }
        let node = |voter| *validators.node_id(voter);
        for (voter, vote) in ranges.votes.containing(slot) {
            instance.handle_range(node(voter), &RangeMessage::Vote(vote.clone()));
        }
        for (voter, commit) in ranges.commits.containing(slot) {
            instance.handle_range(node(voter), &RangeMessage::Commit(commit.clone()));
        }
        // a certificate's sender does not matter
        let anyone = credential.node_id;
        for block in fast_blocks {
            instance.handle_range(anyone, &RangeMessage::FastBlock(block));
        }
        for qc in ranges.commit_qcs.containing(slot) {
            instance.handle_range(anyone, &RangeMessage::CommitQc(qc.clone()));
        }
    }

    // Verified, kept, and handed to the instances of the slots it contains.
    // A message the store holds already, by a range containing it, is
    // dropped before its signature is checked.
    fn handle_range_message(&mut self, sender: NodeId, message: RangeMessage) {
        if !self.ranges_on() {
            return;
        }
        let range = message.range();
        let Some(validators) = self.validators_of(range) else {
            debug!(
                ?range,
                ?sender,
                "range message across an epoch boundary dropped"
            );
            return;
        };
        let cap = self.slot_manager.cap();
        let kept = match &message {
            RangeMessage::Vote(vote) => {
                let Some(voter) = validators.index_of(&sender) else {
                    return;
                };
                if !self.ranges.votes.admits(voter, range, cap) {
                    return;
                }
                if !vote.verify(validators.vote_key(voter)) {
                    debug!(?range, ?sender, "range vote with a bad signature");
                    return;
                }
                self.ranges.votes.insert(voter, vote.clone(), cap)
            }
            RangeMessage::Commit(commit) => {
                let Some(voter) = validators.index_of(&sender) else {
                    return;
                };
                if !self.ranges.commits.admits(voter, range, cap) {
                    return;
                }
                if !commit.verify(validators.vote_key(voter)) {
                    debug!(?range, ?sender, "range commit with a bad signature");
                    return;
                }
                self.ranges.commits.insert(voter, commit.clone(), cap)
            }
            RangeMessage::FastBlock(block) => {
                // what this validator certified already is not checked again
                if validators.index_of(&sender).is_none()
                    || self.fast_certified.contains_range(range)
                    || !self.ranges.fast_blocks.admits(range, cap)
                {
                    return;
                }
                // a uniform certificate is the per-slot one of each of its
                // slots; correct validators form only those
                if !block.is_uniform() || !block.verify(&validators) {
                    debug!(?range, ?sender, "range fast block rejected");
                    return;
                }
                self.fast_known.insert(range);
                self.fast_certified.insert(range);
                self.ranges.fast_blocks.insert(block.clone(), cap)
            }
            RangeMessage::CommitQc(qc) => {
                if validators.index_of(&sender).is_none()
                    || self.commit_certified.contains_range(range)
                    || !self.ranges.commit_qcs.admits(range, cap)
                {
                    return;
                }
                if !qc.is_uniform() || !qc.verify(&validators) {
                    debug!(?range, ?sender, "range commit certificate rejected");
                    return;
                }
                self.commit_certified.insert(range);
                self.ranges.commit_qcs.insert(qc.clone(), cap)
            }
        };
        if !kept {
            return;
        }
        self.feed_instances(sender, &message);
        self.advance_range_slots();
    }

    fn feed_instances(&mut self, sender: NodeId, message: &RangeMessage) {
        let range = message.range();
        for instance in self.slot_manager.instances_in(range.start(), range.end()) {
            instance.handle_range(sender, message);
        }
    }

    // ---- the sender's ranges ----

    // The vote range grows over a declined slot, or starts at it after an
    // on-time opening, an epoch boundary or a cap jump.
    fn extend_vote_range(&mut self, slot: Slot) {
        let Some(end) = slot.checked_next() else {
            return;
        };
        let extended = match self.own.vote {
            Some(run)
                if run.start() <= slot
                    && slot <= run.end()
                    && self.same_epoch(run.start(), end) =>
            {
                SlotRange::new(run.start(), run.end().max(end))
            }
            _ => {
                self.flush_vote_range();
                SlotRange::new(slot, end)
            }
        };
        self.own.vote = extended;
        self.send_vote_range(false);
    }

    fn break_vote_range(&mut self) {
        self.flush_vote_range();
        self.own.vote = None;
    }

    fn flush_vote_range(&mut self) {
        self.send_vote_range(true);
    }

    // sends the vote range if it grew by range_send_every since last sent,
    // or, flushing, at all
    fn send_vote_range(&mut self, flush: bool) {
        let Some(range) = self.own.vote else {
            return;
        };
        let sent = self.own.vote_sent.as_ref().map(|sent| sent.range());
        if !self.due(range, sent, flush) {
            return;
        }
        let Some(credential) = &self.range_credential else {
            return;
        };
        let vote = RangeVoteMsg::new_signed(range, &credential.vote_key);
        self.own.vote_sent = Some(vote.clone());
        self.stats.sent_votes += 1;
        self.send_own(RangeMessage::Vote(vote));
    }

    fn send_commit_range(&mut self, flush: bool) {
        let Some(range) = self.own.commit else {
            return;
        };
        let sent = self.own.commit_sent.as_ref().map(|sent| sent.range());
        if !self.due(range, sent, flush) {
            return;
        }
        let Some(credential) = &self.range_credential else {
            return;
        };
        let commit = RangeCommitMsg::new_signed(range, &credential.vote_key);
        self.own.commit_sent = Some(commit.clone());
        self.stats.sent_commits += 1;
        self.send_own(RangeMessage::Commit(commit));
    }

    // a one-off commit range below the current one
    fn send_commit_piece(&mut self, range: SlotRange) {
        let Some(credential) = &self.range_credential else {
            return;
        };
        let commit = RangeCommitMsg::new_signed(range, &credential.vote_key);
        self.stats.sent_commits += 1;
        self.send_own(RangeMessage::Commit(commit));
    }

    fn due(&self, range: SlotRange, sent: Option<SlotRange>, flush: bool) -> bool {
        match sent {
            Some(sent) if sent == range => false,
            Some(sent) if sent.start() == range.start() && !flush => {
                let grown = range.end().get().saturating_sub(sent.end().get());
                grown >= self.config.range_send_every.get()
            }
            _ => true,
        }
    }

    // An own message: kept and fed to the instances as a peer's would be,
    // then broadcast. Its copy that comes back is held already.
    fn send_own(&mut self, message: RangeMessage) {
        let Some(credential) = &self.range_credential else {
            return;
        };
        let node = credential.node_id;
        let range = message.range();
        let Some(validators) = self.validators_of(range) else {
            return;
        };
        let cap = self.slot_manager.cap();
        if let Some(own) = validators.index_of(&node) {
            match &message {
                RangeMessage::Vote(vote) => {
                    self.ranges.votes.insert(own, vote.clone(), cap);
                }
                RangeMessage::Commit(commit) => {
                    self.ranges.commits.insert(own, commit.clone(), cap);
                }
                RangeMessage::FastBlock(block) => {
                    self.ranges.fast_blocks.insert(block.clone(), cap);
                }
                RangeMessage::CommitQc(qc) => {
                    self.ranges.commit_qcs.insert(qc.clone(), cap);
                }
            }
        }
        self.feed_instances(node, &message);
        self.broadcast(range, &validators, message.clone());
        // a message of the same kind it holds is superseded: the extension
        // of a run, a certificate over more slots
        let kind = std::mem::discriminant(&message);
        self.own.outstanding.retain(|(sent, _)| {
            std::mem::discriminant(sent) != kind || !range.contains_range(&sent.range())
        });
        self.own.outstanding.push((message, self.clock));
        self.arm_resend();
    }

    fn broadcast(&mut self, range: SlotRange, validators: &ValidatorData, message: RangeMessage) {
        let to = Recipients::Validators(range.start(), ValidatorSet::full(validators.len()));
        let message = CadenceMessage::Range(message);
        let qos = Default::default();
        self.outbox.push_back(Outbound { to, message, qos });
    }

    fn arm_resend(&mut self) {
        let Some(interval) = self.config.range_resend else {
            return;
        };
        if self.own.resend_armed {
            return;
        }
        // when the message sent longest ago is due
        let oldest = self.own.outstanding.iter().map(|(_, at)| *at).min();
        let from = match oldest {
            Some(at) => at,
            None if self.own.unsent() => self.clock,
            None => return,
        };
        self.own.resend_armed = true;
        let at = (from + interval).max(self.clock);
        self.timers.schedule(at, PendingWake::RangeResend);
    }

    // A lost range message is covered by the next extension of its run;
    // the last one of each run, and the certificates formed here, are
    // re-sent while they hold a slot not finalized here, each on its own:
    // runs are never merged across a slot opened in between. Growth not
    // sent yet, held back by range_send_every, goes out first.
    fn resend_ranges(&mut self) {
        self.own.resend_armed = false;
        let Some(interval) = self.config.range_resend else {
            return;
        };
        self.send_vote_range(true);
        self.send_commit_range(true);

        let slot_manager = &self.slot_manager;
        self.own
            .outstanding
            .retain(|(message, _)| !slot_manager.open_parts(message.range()).is_empty());
        let now = self.clock;
        let mut due = Vec::new();
        for (message, at) in &mut self.own.outstanding {
            if now
                .duration_since(*at)
                .is_some_and(|quiet| quiet >= interval)
            {
                *at = now;
                due.push(message.clone());
            }
        }
        for message in due {
            let range = message.range();
            if let Some(validators) = self.validators_of(range) {
                self.broadcast(range, &validators, message);
            }
        }
        self.arm_resend();
    }

    // ---- the range slots ----

    // What the kept range messages decide for the range slots, at once;
    // what this validator sends about it, at the end of the instant, so a
    // burst of range messages (the backlog of a stall arriving at GST)
    // gets one answer rather than one per message.
    fn advance_range_slots(&mut self) {
        if !self.ranges_on() {
            return;
        }
        self.decide_range_slots();
        if !self.own.flush_armed {
            self.own.flush_armed = true;
            self.timers.schedule(self.clock, PendingWake::RangeFlush);
        }
    }

    // the range slots from the cap to the latest decline
    fn range_window(&self) -> Option<SlotRange> {
        let latest = self.declined.last()?;
        SlotRange::new(self.slot_manager.cap(), latest.end())
    }

    // The all-⊥ fast blocks known, the own commit range extended over them,
    // and the range slots finalized empty, in order.
    fn decide_range_slots(&mut self) {
        let Some(within) = self.range_window() else {
            return;
        };
        let epoch_handle = self.epoch_handle.clone();
        let validators_at = |slot| epoch_handle.validators_at(slot).ok();

        // all-⊥ fast blocks, from range votes; a run no certificate held
        // here covers gets one, sent at the flush
        let mut formed = Vec::new();
        for segment in self.ranges.votes.segments(within, validators_at) {
            self.fast_known.insert(segment.range);
            if self.fast_certified.contains_range(segment.range) {
                continue;
            }
            let Some(validators) = validators_at(segment.range.start()) else {
                continue;
            };
            self.fast_certified.insert(segment.range);
            let signers = segment.signers.iter().copied();
            let block = RangeFastBlock::aggregate(segment.range, signers, &validators);
            formed.push(RangeMessage::FastBlock(block));
        }

        self.extend_commit_range(within);

        // empty commit certificates, from range commits and received ones
        let mut certificates = Vec::new();
        for segment in self.ranges.commits.segments(within, validators_at) {
            let Some(validators) = validators_at(segment.range.start()) else {
                continue;
            };
            let signers = segment.signers.iter().copied();
            let qc = RangeCommitQc::aggregate(segment.range, signers, &validators);
            if !self.commit_certified.contains_range(segment.range) {
                self.commit_certified.insert(segment.range);
                formed.push(RangeMessage::CommitQc(qc.clone()));
            }
            certificates.push(qc);
        }
        self.own.formed.extend(formed);
        certificates.extend(self.ranges.commit_qcs.iter().cloned());
        certificates.sort_by_key(|qc| qc.range().start());
        for qc in &certificates {
            let Some(range) = SlotRange::new(
                qc.range().start().max(within.start()),
                qc.range().end().min(within.end()),
            ) else {
                continue;
            };
            // closed slots are runs: a stall finalized is skipped at once
            for part in self.declined.intersect(range) {
                for open in self.slot_manager.open_parts(part) {
                    for slot in (open.start().get()..open.end().get()).map(Slot) {
                        self.finalize_range_slot(slot, qc);
                    }
                }
            }
        }
    }

    // The own commit range as it grew, and the certificates formed since
    // the last flush, but those another of them holds.
    fn flush_ranges(&mut self) {
        self.own.flush_armed = false;
        let sent = self.stats.sent_commits;
        for piece in std::mem::take(&mut self.own.commit_pieces) {
            self.send_commit_piece(piece);
        }
        self.send_commit_range(false);
        if self.stats.sent_commits != sent {
            // the own commit may complete a quorum
            self.decide_range_slots();
        }

        let formed = std::mem::take(&mut self.own.formed);
        let held = |message: &RangeMessage| {
            formed.iter().any(|other| {
                std::mem::discriminant(other) == std::mem::discriminant(message)
                    && other.range() != message.range()
                    && other.range().contains_range(&message.range())
            })
        };
        let formed: Vec<RangeMessage> = formed.iter().filter(|m| !held(m)).cloned().collect();
        for message in formed {
            match &message {
                RangeMessage::FastBlock(_) => self.stats.sent_fast_blocks += 1,
                _ => self.stats.sent_commit_qcs += 1,
            }
            self.send_own(message);
        }
    }

    fn finalize_range_slot(&mut self, slot: Slot, qc: &RangeCommitQc) {
        if !self.is_range_slot(slot) {
            return;
        }
        let Ok(proposers) = self.epoch_handle.proposers_at(slot) else {
            return;
        };
        let Some(qc) = qc.commit_qc_at(slot, proposers.num_lanes()) else {
            return;
        };
        let Some(data) = S::empty_finalization(qc) else {
            return;
        };
        trace!(?slot, "range slot finalized empty");
        self.stats.finalized_without_instance += 1;
        self.finalize(slot, data);
    }

    // The own commit range covers the declined slots whose all-⊥ fast block
    // is known and that have no instance, and those whose instance cast the
    // empty commit vote: a materialized slot does not split it. Never a
    // slot whose instance commit-voted otherwise or not yet. The latest run
    // grows; a run below it is sent once on its own.
    fn extend_commit_range(&mut self, within: SlotRange) {
        let mut candidates = SlotRanges::default();
        for known in self.fast_known.intersect(within) {
            for declined in self.declined.intersect(known) {
                candidates.insert(declined);
            }
        }
        // the instances split the candidates, but where they committed empty
        let mut splits = Vec::new();
        for declined in self.declined.intersect(within) {
            for slot in self
                .slot_manager
                .instance_slots(declined.start(), declined.end())
            {
                let instance = self.slot_manager.instance(slot);
                match instance.is_some_and(S::committed_empty) {
                    true => candidates.insert_slot(slot),
                    false => splits.push(slot),
                }
            }
        }
        let mut pieces = Vec::new();
        for candidate in candidates.iter() {
            let mut at = candidate.start();
            let inside = splits
                .iter()
                .copied()
                .filter(|slot| candidate.contains(*slot));
            for slot in inside.chain([candidate.end()]) {
                if let Some(piece) = SlotRange::new(at, slot) {
                    pieces.extend(self.own.committed.subtract_from(piece));
                }
                at = slot.checked_next().unwrap_or(slot);
            }
        }
        for piece in pieces {
            self.own.committed.insert(piece);
            match self.own.commit {
                Some(run)
                    if run.end() == piece.start() && self.same_epoch(run.start(), piece.end()) =>
                {
                    self.own.commit = SlotRange::new(run.start(), piece.end());
                }
                Some(run) if piece.end() <= run.start() => self.own.commit_pieces.push(piece),
                _ => {
                    self.send_commit_range(true);
                    self.own.commit = Some(piece);
                }
            }
        }
    }
}

impl<S, C> Runtime for CadenceRuntime<S, C>
where
    S: SlotConsensus,
    C: Conductor,
{
    type Message = CadenceWireMsg<S, C>;
    type LocalIn = (Slot, S::LocalIn);
    type LocalOut = CadenceOutput<S>;

    fn receive(&mut self, now: Timestamp, inbound: Inbound<CadenceWireMsg<S, C>>) {
        let Inbound { sender, message } = inbound;
        self.advance_clock(now);
        self.handle_message(sender, message);
        self.step();
    }

    fn poll_msg(&mut self) -> Option<Outbound<CadenceWireMsg<S, C>>> {
        self.outbox.pop_front()
    }

    fn handle_input(&mut self, now: Timestamp, (slot, event): (Slot, S::LocalIn)) {
        self.advance_clock(now);
        // kept for a slot without an instance yet: a chunk that arrives
        // before the slot opens is recorded when it opens. A declined slot
        // is not materialized for it: its instance would vote ⊥ whatever
        // it holds, and the chunks matter only once the gate opens it,
        // which creates the instance and replays them
        self.slot_manager.handle_input(slot, event);
        self.step();
    }

    fn poll_output(&mut self) -> Option<CadenceOutput<S>> {
        self.outputs.pop_front()
    }

    // wakes are handled one at a time, each to quiescence
    fn handle_due(&mut self, now: Timestamp) {
        self.advance_clock(now);
        while let Some(wake) = self.timers.pop_due(now) {
            self.handle_wake(wake);
            self.step();
        }
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.timers.next_due()
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::{
        super::{
            conductor::{GateConductor, GateConfig},
            slot::chorus::{
                BatchVoteMsg, Chorus, ChorusConfig, ChorusDAEvent, ChorusMessage, Entry,
                ProposalDAEvent,
            },
            test_utils::{accept_dummy_signature, dummy_index, dummy_signature, epoch_handle},
            types::{Lane, NodeCredential, SignedProposalHeader, TimestampDelta},
        },
        *,
    };
    use crate::{
        env::stub::{EncodingScheme, MerkleHash, MerkleRoot, ProposalHeader},
        spec::{ProposalHeader as _, vote::SignatureCollection as _},
    };

    // validator 1 among 4; validator 0 proposes at the only lane. Slot s has
    // its deadline at (s + 1) · 100 ms and opens 50 ms before it, at most
    // two slots past the completed prefix.
    fn runtime() -> CadenceRuntime<Chorus, GateConductor> {
        let epoch_handle = epoch_handle(4, 1);
        let config = GateConfig::new(
            Timestamp::from_millis(100),
            TimestampDelta::from_millis(100),
            TimestampDelta::from_millis(50),
            NonZeroU64::new(2).unwrap(),
            NonZeroU64::new(10).unwrap(),
        )
        .unwrap();
        let conductor = GateConductor::genesis(config, epoch_handle.clone());
        let chorus = ChorusConfig {
            delta: TimestampDelta::from_millis(100),
            credential: NodeCredential::dummy(1),
            header_auth: accept_dummy_signature(),
        };
        let slot_manager = SlotManager::new(chorus, epoch_handle.clone());
        CadenceRuntime::new(slot_manager, conductor, epoch_handle)
    }

    fn header(slot: Slot) -> SignedProposalHeader {
        SignedProposalHeader {
            header: ProposalHeader {
                root: MerkleRoot(MerkleHash([1; 20])),
                scheme: EncodingScheme::dummy(slot),
            },
            sig: dummy_signature(NodeId::dummy(0)),
        }
    }

    fn make_available(runtime: &mut CadenceRuntime<Chorus, GateConductor>, at: u64, slot: Slot) {
        let header = header(slot);
        let pid = header.pid();
        let j = Lane::new_unchecked(0);
        let now = Timestamp::from_millis(at);
        for event in [
            ProposalDAEvent::HeaderSeen(header),
            ProposalDAEvent::Decoded(pid),
        ] {
            runtime.handle_input(now, (slot, ChorusDAEvent { j, event }));
        }
    }

    // the entries of the batch votes sent, per slot
    fn batch_votes(runtime: &mut CadenceRuntime<Chorus, GateConductor>) -> Vec<(Slot, Vec<Entry>)> {
        let mut votes = Vec::new();
        while let Some(outbound) = runtime.poll_msg() {
            if let CadenceMessage::Slot(ChorusMessage::BatchVote(vote)) = outbound.message {
                let entries = vote.entries().map(|(_, entry)| entry.clone()).collect();
                votes.push((vote.slot(), entries));
            }
        }
        votes
    }

    fn opened(runtime: &mut CadenceRuntime<Chorus, GateConductor>) -> Vec<Slot> {
        let (opened, _) = opened_and_declined(runtime);
        opened
    }

    fn opened_and_declined(
        runtime: &mut CadenceRuntime<Chorus, GateConductor>,
    ) -> (Vec<Slot>, Vec<Slot>) {
        let (mut opened, mut declined) = (Vec::new(), Vec::new());
        while let Some(output) = runtime.poll_output() {
            match output {
                CadenceOutput::Lifecycle(SlotLifecycle::Opened { slot, .. }) => opened.push(slot),
                CadenceOutput::Lifecycle(SlotLifecycle::Declined { slot, .. }) => {
                    declined.push(slot)
                }
                _ => {}
            }
        }
        (opened, declined)
    }

    #[test]
    fn availability_before_the_slot_opens_is_kept_for_the_vote() {
        let mut runtime = runtime();

        // slot 0 opens at 50 ms; its proposal is available before
        make_available(&mut runtime, 10, Slot(0));
        assert!(opened(&mut runtime).is_empty());

        runtime.handle_due(Timestamp::from_millis(50));
        assert_eq!(opened(&mut runtime), [Slot(0)]);

        runtime.handle_due(Timestamp::from_millis(100));
        let positive = Entry::Positive(header(Slot(0)).pid());
        assert_eq!(batch_votes(&mut runtime), [(Slot(0), vec![positive])]);
    }

    #[test]
    fn an_unopened_slot_is_declined_at_its_deadline() {
        let mut runtime = runtime();

        // slots 0 and 1 open; slot 2 waits for slot 0, which never completes
        make_available(&mut runtime, 10, Slot(2));
        for at in [50, 150, 300] {
            runtime.handle_due(Timestamp::from_millis(at));
        }
        let (opened, declined) = opened_and_declined(&mut runtime);
        assert_eq!(opened, [Slot(0), Slot(1)]);
        // the decline is a lifecycle event, for the chunks to be kept
        assert_eq!(declined, [Slot(2)]);

        // slot 2 votes negative by a range vote, although its proposal is
        // available, and has no instance
        let (votes, ranges) = sent(&mut runtime);
        let negative = vec![Entry::Negative];
        assert_eq!(
            votes,
            [(Slot(0), negative.clone()), (Slot(1), negative.clone())]
        );
        assert_eq!(vote_ranges(&ranges), [range(2, 3)]);
        assert_eq!(runtime.instances(), 2);
    }

    // ---- range messages and range slots ----

    fn range(start: u64, end: u64) -> SlotRange {
        SlotRange::new(Slot(start), Slot(end)).unwrap()
    }

    fn deliver(
        runtime: &mut CadenceRuntime<Chorus, GateConductor>,
        at: u64,
        sender: u64,
        message: CadenceWireMsg<Chorus, GateConductor>,
    ) {
        let sender = NodeId::dummy(sender);
        let now = Timestamp::from_millis(at);
        runtime.receive(now, Inbound { sender, message });
        // what is due at once: the flush of the own range messages
        runtime.handle_due(now);
    }

    fn range_vote(sender: u64, range: SlotRange) -> CadenceWireMsg<Chorus, GateConductor> {
        let key = NodeId::dummy(sender).keypair();
        CadenceMessage::Range(RangeMessage::Vote(RangeVoteMsg::new_signed(range, &key)))
    }

    fn range_commit(sender: u64, range: SlotRange) -> CadenceWireMsg<Chorus, GateConductor> {
        let key = NodeId::dummy(sender).keypair();
        CadenceMessage::Range(RangeMessage::Commit(RangeCommitMsg::new_signed(
            range, &key,
        )))
    }

    // the batch votes and the range messages sent
    fn sent(
        runtime: &mut CadenceRuntime<Chorus, GateConductor>,
    ) -> (Vec<(Slot, Vec<Entry>)>, Vec<RangeMessage>) {
        let (mut votes, mut ranges) = (Vec::new(), Vec::new());
        while let Some(outbound) = runtime.poll_msg() {
            match outbound.message {
                CadenceMessage::Slot(ChorusMessage::BatchVote(vote)) => {
                    let entries = vote.entries().map(|(_, entry)| entry.clone()).collect();
                    votes.push((vote.slot(), entries));
                }
                CadenceMessage::Range(message) => ranges.push(message),
                _ => {}
            }
        }
        (votes, ranges)
    }

    // as sent, with the own per-slot messages delivered to this validator,
    // as the network does, until none is left
    fn sent_looped(
        runtime: &mut CadenceRuntime<Chorus, GateConductor>,
        at: u64,
    ) -> (Vec<(Slot, Vec<Entry>)>, Vec<RangeMessage>) {
        let (mut votes, mut ranges) = (Vec::new(), Vec::new());
        loop {
            let outbound: Vec<_> = std::iter::from_fn(|| runtime.poll_msg()).collect();
            if outbound.is_empty() {
                return (votes, ranges);
            }
            for outbound in outbound {
                match outbound.message {
                    CadenceMessage::Slot(message) => {
                        if let ChorusMessage::BatchVote(vote) = &message {
                            let entries = vote.entries().map(|(_, e)| e.clone()).collect();
                            votes.push((vote.slot(), entries));
                        }
                        deliver(runtime, at, 1, CadenceMessage::Slot(message));
                    }
                    CadenceMessage::Range(message) => ranges.push(message),
                    CadenceMessage::Conductor(_) => {}
                }
            }
        }
    }

    fn vote_ranges(messages: &[RangeMessage]) -> Vec<SlotRange> {
        let votes = messages.iter().filter_map(|message| match message {
            RangeMessage::Vote(vote) => Some(vote.range()),
            _ => None,
        });
        votes.collect()
    }

    fn finalized(runtime: &mut CadenceRuntime<Chorus, GateConductor>) -> Vec<Slot> {
        let mut finalized = Vec::new();
        while let Some(output) = runtime.poll_output() {
            if let CadenceOutput::Finalized(slot, data) = output {
                assert!(data.pids().iter().all(Option::is_none));
                finalized.push(slot);
            }
        }
        finalized
    }

    // slot 0 never completes, so from slot 2 on every slot is declined;
    // the deadline of slot s is at (s + 1) · 100 ms
    fn stalled(declined_until: u64) -> CadenceRuntime<Chorus, GateConductor> {
        let mut runtime = runtime();
        step_until(&mut runtime, (declined_until + 1) * 100);
        runtime
    }

    // every 50 ms, for slots to open on time
    fn step_until(runtime: &mut CadenceRuntime<Chorus, GateConductor>, end: u64) {
        step_between(runtime, 50, end);
    }

    fn step_between(runtime: &mut CadenceRuntime<Chorus, GateConductor>, start: u64, end: u64) {
        for at in (start..=end).step_by(50) {
            runtime.handle_due(Timestamp::from_millis(at));
        }
    }

    #[test]
    fn a_long_stall_has_no_instances_and_finalizes_from_ranges() {
        let mut runtime = stalled(201);
        let (votes, ranges) = sent_looped(&mut runtime, 20_200);
        // per-slot votes only for the two open slots; one range vote per
        // decline, each the whole run so far
        assert_eq!(votes.len(), 2);
        let vote_ranges = vote_ranges(&ranges);
        assert_eq!(vote_ranges.len(), 200);
        assert_eq!(vote_ranges.last(), Some(&range(2, 202)));
        assert_eq!(runtime.instances(), 2);

        // a quorum's ranges arrive, covering the open slots too
        let at = 20_250;
        for peer in [0, 2] {
            deliver(&mut runtime, at, peer, range_vote(peer, range(0, 202)));
        }
        let (_, ranges) = sent_looped(&mut runtime, at);
        assert!(
            ranges
                .iter()
                .any(|m| matches!(m, RangeMessage::FastBlock(b) if b.range() == range(2, 202)))
        );
        let commit = ranges.iter().find_map(|message| match message {
            RangeMessage::Commit(commit) => Some(commit.range()),
            _ => None,
        });
        assert_eq!(commit, Some(range(2, 202)));
        assert!(finalized(&mut runtime).is_empty());

        for peer in [0, 2] {
            deliver(&mut runtime, at, peer, range_commit(peer, range(0, 202)));
        }
        sent_looped(&mut runtime, at);
        let finalized = finalized(&mut runtime);
        // the open slots finalize in their instances, the rest without
        assert_eq!(finalized.len(), 202);
        let stats = runtime.range_stats();
        assert_eq!(stats.finalized_without_instance, 200);
        assert_eq!(stats.materialized, 0);
        assert!(stats.max_instances <= 2);
        assert!(runtime.range_stats().sent_commit_qcs > 0);

        // the cap passed the stall: the store is empty again
        assert_eq!(runtime.slot_manager.cap(), Slot(202));
        assert_eq!(runtime.range_store_len(), 0);
    }

    #[test]
    fn a_lost_range_vote_is_covered_by_the_next_extension() {
        let mut runtime = stalled(4);
        let (_, ranges) = sent(&mut runtime);
        // [2, 3) and [2, 4) were lost; [2, 5) holds both
        assert_eq!(
            vote_ranges(&ranges),
            [range(2, 3), range(2, 4), range(2, 5)]
        );
    }

    #[test]
    fn range_send_every_paces_the_extensions() {
        let epoch_handle = epoch_handle(4, 1);
        let config = GateConfig::new(
            Timestamp::from_millis(100),
            TimestampDelta::from_millis(100),
            TimestampDelta::from_millis(50),
            NonZeroU64::new(2).unwrap(),
            NonZeroU64::new(10).unwrap(),
        )
        .unwrap();
        let conductor = GateConductor::genesis(config, epoch_handle.clone());
        let chorus = ChorusConfig {
            delta: TimestampDelta::from_millis(100),
            credential: NodeCredential::dummy(1),
            header_auth: accept_dummy_signature(),
        };
        let slot_manager = SlotManager::new(chorus, epoch_handle.clone());
        let config = RuntimeConfig {
            range_send_every: NonZeroU64::new(3).unwrap(),
            ..Default::default()
        };
        let mut runtime =
            CadenceRuntime::with_config(slot_manager, conductor, epoch_handle, config);
        step_until(&mut runtime, 600);
        let (_, ranges) = sent(&mut runtime);
        assert_eq!(vote_ranges(&ranges), [range(2, 3), range(2, 6)]);
    }

    #[test]
    fn unsent_growth_goes_out_with_the_resend() {
        let epoch_handle = epoch_handle(4, 1);
        let config = GateConfig::new(
            Timestamp::from_millis(100),
            TimestampDelta::from_millis(100),
            TimestampDelta::from_millis(50),
            NonZeroU64::new(2).unwrap(),
            NonZeroU64::new(10).unwrap(),
        )
        .unwrap();
        let conductor = GateConductor::genesis(config, epoch_handle.clone());
        let chorus = ChorusConfig {
            delta: TimestampDelta::from_millis(100),
            credential: NodeCredential::dummy(1),
            header_auth: accept_dummy_signature(),
        };
        let slot_manager = SlotManager::new(chorus, epoch_handle.clone());
        let config = RuntimeConfig {
            range_send_every: NonZeroU64::new(1_000).unwrap(),
            ..Default::default()
        };
        let mut runtime =
            CadenceRuntime::with_config(slot_manager, conductor, epoch_handle, config);
        // the first decline is sent; then nothing for the re-send interval
        step_until(&mut runtime, 5_400);
        let (_, ranges) = sent(&mut runtime);
        let ranges = vote_ranges(&ranges);
        assert_eq!(ranges.len(), 2, "{ranges:?}");
        assert_eq!(ranges[0], range(2, 3));
        assert_eq!(ranges[1].start(), Slot(2));
        assert!(ranges[1].end() >= Slot(52));
    }

    fn positive_vote(sender: u64, slot: Slot) -> CadenceWireMsg<Chorus, GateConductor> {
        let entries = vec![Entry::Positive(header(slot).pid())];
        let key = NodeId::dummy(sender).keypair();
        let vote = BatchVoteMsg::new_signed_for_test(slot, entries, &key);
        CadenceMessage::Slot(ChorusMessage::BatchVote(vote))
    }

    #[test]
    fn a_per_slot_vote_materializes_a_declined_slot_within_the_horizon() {
        // horizon: B + lag_threshold = 12 slots past the cap, which is 0
        let mut runtime = stalled(20);
        sent(&mut runtime);
        assert_eq!(runtime.instances(), 2);

        deliver(&mut runtime, 2_150, 0, positive_vote(0, Slot(11)));
        assert_eq!(runtime.instances(), 3);
        // seeded with its own decline, which its range vote cast already:
        // no per-slot vote
        let (votes, _) = sent(&mut runtime);
        assert!(votes.is_empty());

        // beyond the horizon, and ahead of the gate: dropped
        deliver(&mut runtime, 2_150, 0, positive_vote(0, Slot(12)));
        deliver(&mut runtime, 2_150, 0, positive_vote(0, Slot(30)));
        assert_eq!(runtime.instances(), 3);
        assert_eq!(runtime.range_stats().materialized, 1);
    }

    #[test]
    fn a_materialized_slot_forms_a_fast_qc_from_per_slot_and_range_votes() {
        let mut runtime = stalled(6);
        sent(&mut runtime);

        // 0 votes per slot, which materializes slot 5; this validator's own
        // vote is its range vote
        let key = NodeId::dummy(0).keypair();
        let vote = BatchVoteMsg::new_signed_for_test(Slot(5), vec![Entry::Negative], &key);
        deliver(&mut runtime, 750, 0, CadenceMessage::Slot(vote.into()));
        // 2 by a range
        deliver(&mut runtime, 750, 2, range_vote(2, range(3, 7)));

        let mut fast_block = None;
        while let Some(outbound) = runtime.poll_msg() {
            if let CadenceMessage::Slot(ChorusMessage::FastBlock(block)) = outbound.message {
                fast_block = Some(block);
            }
        }
        let fast_block = fast_block.expect("the materialized slot forms a fast block");
        assert_eq!(fast_block.slot(), Slot(5));
        let qc = &fast_block.qcs()[Lane::new_unchecked(0)];
        let validators = ValidatorData::dummy(4);
        assert!(qc.verify(&validators));
        assert_eq!(qc.sigcol.range_groups().len(), 2);
    }

    fn negative_vote(sender: u64, slot: Slot) -> CadenceWireMsg<Chorus, GateConductor> {
        let key = NodeId::dummy(sender).keypair();
        let vote = BatchVoteMsg::new_signed_for_test(slot, vec![Entry::Negative], &key);
        CadenceMessage::Slot(ChorusMessage::BatchVote(vote))
    }

    /// The own range commit of a slot, evicted from the store with every
    /// certificate holding the slot, still binds the slot's instance when a
    /// per-slot message materializes it: once the gate opens it late, it
    /// casts no fallback vote, as a commit voter must not.
    #[test]
    fn a_range_committed_slot_casts_no_fallback_vote_after_eviction() {
        let mut runtime = stalled(6);
        sent(&mut runtime);
        for peer in [0, 2] {
            deliver(&mut runtime, 750, peer, range_vote(peer, range(2, 7)));
        }
        let (_, ranges) = sent(&mut runtime);
        let commits: Vec<_> = ranges
            .iter()
            .filter_map(|message| match message {
                RangeMessage::Commit(commit) => Some(commit.range()),
                _ => None,
            })
            .collect();
        assert_eq!(commits, [range(2, 7)]);

        // Byzantine sub-range certificates and the own commit pieces push
        // them out of the bounded store
        runtime.ranges = RangeStore::default();

        // 0 votes positive, 2 and 3 ⊥ per slot: f + 1 ⊥ decide the lane for
        // the fallback path
        deliver(&mut runtime, 760, 0, positive_vote(0, Slot(5)));
        assert_eq!(runtime.range_stats().materialized, 1);
        for peer in [2, 3] {
            deliver(&mut runtime, 760, peer, negative_vote(peer, Slot(5)));
        }
        // the gate opens it late
        let deadline = Timestamp::from_millis(600);
        let open = ConductorOutput::OpenSlot {
            slot: Slot(5),
            deadline,
        };
        runtime.handle_conductor_output(open);
        runtime.step();
        for at in [800, 1_000, 2_000] {
            runtime.handle_due(Timestamp::from_millis(at));
        }
        let mut fallback_votes = 0;
        while let Some(outbound) = runtime.poll_msg() {
            if let CadenceMessage::Slot(ChorusMessage::FallbackVote(vote)) = outbound.message {
                assert_ne!(vote.slot(), Slot(5), "a commit voter voted fallback");
                fallback_votes += 1;
            }
        }
        assert_eq!(fallback_votes, 0);
    }

    fn commit_ranges(messages: &[RangeMessage]) -> Vec<SlotRange> {
        let commits = messages.iter().filter_map(|message| match message {
            RangeMessage::Commit(commit) => Some(commit.range()),
            _ => None,
        });
        commits.collect()
    }

    /// A run broken by a slot opened on time keeps being re-sent on its own,
    /// beside the next run, until its slots finalize here: its last
    /// extension, lost, still reaches the peers, and the run finalizes.
    #[test]
    fn a_lost_final_extension_of_an_earlier_run_is_resent_until_final() {
        let mut runtime = stalled(6);
        // [2, 7) and every extension before it are lost
        sent(&mut runtime);
        // slot 7 opens on time: the run [2, 7) ends there
        let open = ConductorOutput::OpenSlot {
            slot: Slot(7),
            deadline: Timestamp::from_millis(800),
        };
        runtime.advance_clock(Timestamp::from_millis(750));
        runtime.handle_conductor_output(open);
        runtime.step();
        step_between(&mut runtime, 800, 1_500);
        let (_, ranges) = sent(&mut runtime);
        let next_run = *vote_ranges(&ranges).last().unwrap();
        assert!(next_run.start() >= Slot(7));

        // the re-send: each run on its own
        step_between(&mut runtime, 1_550, 7_000);
        let (_, ranges) = sent(&mut runtime);
        let resent = vote_ranges(&ranges);
        assert!(resent.contains(&range(2, 7)), "{resent:?}");
        assert!(resent.iter().any(|run| run.start() == next_run.start()));

        // the peers, which now hold [2, 7), vote and commit it with this
        // validator: slots 2 to 6 finalize without an instance
        for peer in [0, 2] {
            deliver(&mut runtime, 7_000, peer, range_vote(peer, range(2, 7)));
        }
        let (_, ranges) = sent(&mut runtime);
        assert_eq!(commit_ranges(&ranges), [range(2, 7)]);
        for peer in [0, 2] {
            deliver(&mut runtime, 7_000, peer, range_commit(peer, range(2, 7)));
        }
        let finalized = finalized(&mut runtime);
        assert_eq!(finalized, (2..7).map(Slot).collect::<Vec<_>>());

        // final here: no longer re-sent
        step_between(&mut runtime, 7_050, 13_000);
        let (_, ranges) = sent(&mut runtime);
        let resent = vote_ranges(&ranges);
        assert!(!resent.contains(&range(2, 7)), "{resent:?}");
        assert!(!commit_ranges(&ranges).contains(&range(2, 7)));
    }

    /// The vote range ended by an on-time opening leaves nothing unsent:
    /// the re-send timer stops once no own message holds an open slot.
    #[test]
    fn an_ended_vote_range_is_not_unsent() {
        let vote = RangeVoteMsg::new_signed(range(2, 7), &NodeId::dummy(1).keypair());
        let own = OwnRanges {
            vote: None,
            vote_sent: Some(vote),
            ..Default::default()
        };
        assert!(!own.unsent());
        let own = OwnRanges {
            vote: Some(range(2, 8)),
            vote_sent: own.vote_sent,
            ..Default::default()
        };
        assert!(own.unsent());
    }

    /// A materialized slot whose instance commits empty joins the own
    /// commit range rather than splitting it, and sends no per-slot commit
    /// vote: the range commit is that vote.
    #[test]
    fn a_materialized_slot_that_commits_empty_joins_the_commit_range() {
        let mut runtime = stalled(6);
        sent(&mut runtime);
        // 3 votes positive per slot; this validator, 0 and 2 ⊥ by ranges
        deliver(&mut runtime, 750, 3, positive_vote(3, Slot(4)));
        assert_eq!(runtime.range_stats().materialized, 1);
        for peer in [0, 2] {
            deliver(&mut runtime, 750, peer, range_vote(peer, range(2, 7)));
        }
        let mut ranges = Vec::new();
        let mut commit_votes = Vec::new();
        while let Some(outbound) = runtime.poll_msg() {
            match outbound.message {
                CadenceMessage::Range(message) => ranges.push(message),
                CadenceMessage::Slot(ChorusMessage::FastCommitVote(vote)) => {
                    commit_votes.push(vote)
                }
                _ => {}
            }
        }
        assert_eq!(commit_ranges(&ranges), [range(2, 7)]);
        assert!(commit_votes.is_empty());
        assert!(
            runtime
                .slot_manager
                .instance(Slot(4))
                .unwrap()
                .committed_empty()
        );
    }

    #[test]
    fn the_store_stays_bounded_under_many_ranges() {
        let mut runtime = stalled(30);
        sent(&mut runtime);
        // a validator's disjoint small ranges and a huge one
        for start in 0..50 {
            deliver(
                &mut runtime,
                3_150,
                0,
                range_vote(0, range(start, start + 1)),
            );
            deliver(
                &mut runtime,
                3_150,
                0,
                range_commit(0, range(start, start + 1)),
            );
        }
        deliver(&mut runtime, 3_150, 3, range_vote(3, range(0, u64::MAX)));
        use crate::stub::range_store::{CERTIFICATES_PER_KIND, RANGES_PER_VALIDATOR};
        // node 0 keeps its K ranges of each kind nearest the cap, which with
        // node 3's and the own vote range cover slots 2 and 3: the own commit
        // and certificates join them, and nothing past the bound
        let bound = 2 * RANGES_PER_VALIDATOR * 4 + 2 * CERTIFICATES_PER_KIND;
        assert!(runtime.range_stats().max_store <= bound);
        let mut starts: Vec<_> = runtime
            .ranges
            .votes
            .of(dummy_index(NodeId::dummy(0)))
            .map(|v| v.range().start().get())
            .collect();
        starts.sort();
        assert_eq!(starts, [0, 1, 2, 3]);
        // no quorum of commits: nothing finalizes
        assert!(finalized(&mut runtime).is_empty());
    }
}
