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
    /// An own range that still holds a slot at or above the cap is re-sent
    /// when nothing was sent for this long. None: never.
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
// range) and the latest run it commits empty without an instance.
#[derive(Default)]
struct OwnRanges {
    vote: Option<SlotRange>,
    vote_sent: Option<RangeVoteMsg>,
    commit: Option<SlotRange>,
    commit_sent: Option<RangeCommitMsg>,
    // every slot range-committed, from the cap on
    committed: SlotRanges,
    // commit ranges below the current one, sent at the next flush
    commit_pieces: Vec<SlotRange>,
    // certificates formed here, sent at the next flush
    formed: Vec<RangeMessage>,
    last_sent_at: Option<Timestamp>,
    resend_armed: bool,
    flush_armed: bool,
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
    // decline, every kept range vote and commit containing it, then every
    // kept certificate (§7.4). Participation, if the gate opened it, comes
    // after.
    fn materialize(&mut self, slot: Slot) {
        let Ok(validators) = self.epoch_handle.validators_at(slot) else {
            return;
        };
        let Self {
            slot_manager,
            ranges,
            stats,
            range_credential,
            ..
        } = self;
        let Some(instance) = slot_manager.get_or_create(slot) else {
            return;
        };
        stats.materialized += 1;
        debug!(?slot, "declined slot materialized");
        // the own range vote holding the slot is the decline; a per-slot one
        // would say ⊥ twice
        let own = range_credential.as_ref();
        let own = own.and_then(|credential| validators.index_of(&credential.node_id));
        let covered = own.is_some_and(|own| {
            let mut kept = ranges.votes.of(own);
            kept.any(|vote| vote.range().contains(slot))
        });
        match covered {
            true => instance.handle_covered_deadline(),
            false => instance.handle_deadline(),
        }
        let node = |voter| *validators.node_id(voter);
        for (voter, vote) in ranges.votes.containing(slot) {
            instance.handle_range(node(voter), &RangeMessage::Vote(vote.clone()));
        }
        for (voter, commit) in ranges.commits.containing(slot) {
            instance.handle_range(node(voter), &RangeMessage::Commit(commit.clone()));
        }
        // a certificate's sender does not matter; any validator will do
        let Some(anyone) = validators.indices().next().map(node) else {
            return;
        };
        for block in ranges.fast_blocks.containing(slot) {
            instance.handle_range(anyone, &RangeMessage::FastBlock(block.clone()));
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
                if validators.index_of(&sender).is_none()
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
        self.broadcast(range, &validators, message);
        self.own.last_sent_at = Some(self.clock);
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
        self.own.resend_armed = true;
        let from = self.own.last_sent_at.unwrap_or(self.clock);
        self.timers
            .schedule(from + interval, PendingWake::RangeResend);
    }

    // A lost range message is covered by the next extension; once the
    // ranges stop growing, they are re-sent while they hold a slot the cap
    // has not passed.
    fn resend_ranges(&mut self) {
        self.own.resend_armed = false;
        let Some(interval) = self.config.range_resend else {
            return;
        };
        let cap = self.slot_manager.cap();
        let outstanding = [
            self.own.vote_sent.clone().map(RangeMessage::Vote),
            self.own.commit_sent.clone().map(RangeMessage::Commit),
        ]
        .map(|message| message.filter(|message| message.range().end() > cap));
        let unsent = self.own.vote != self.own.vote_sent.as_ref().map(|m| m.range())
            || self.own.commit != self.own.commit_sent.as_ref().map(|m| m.range());
        if outstanding.iter().all(Option::is_none) && !unsent {
            return;
        }

        let quiet = self
            .own
            .last_sent_at
            .and_then(|at| self.clock.duration_since(at))
            .is_none_or(|quiet| quiet >= interval);
        if quiet {
            // growth not sent yet goes out signed afresh, the rest as sent
            let sent = (self.stats.sent_votes, self.stats.sent_commits);
            self.send_vote_range(true);
            self.send_commit_range(true);
            let fresh = [
                self.stats.sent_votes != sent.0,
                self.stats.sent_commits != sent.1,
            ];
            for (message, fresh) in outstanding.into_iter().zip(fresh) {
                let Some(message) = message else {
                    continue;
                };
                let range = message.range();
                if fresh {
                    continue;
                }
                let Some(validators) = self.validators_of(range) else {
                    continue;
                };
                self.broadcast(range, &validators, message);
            }
            self.own.last_sent_at = Some(self.clock);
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
            for part in self.declined.intersect(range) {
                for slot in (part.start().get()..part.end().get()).map(Slot) {
                    self.finalize_range_slot(slot, qc);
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

    // The own commit range covers the declined slots without an instance
    // whose all-⊥ fast block is known: the latest run grows, a run below it
    // is sent once on its own.
    fn extend_commit_range(&mut self, within: SlotRange) {
        let mut pieces = Vec::new();
        for known in self.fast_known.intersect(within) {
            for declined in self.declined.intersect(known) {
                // split at the slots with an instance: they commit there
                let mut at = declined.start();
                let instances: Vec<Slot> = self
                    .slot_manager
                    .instance_slots(declined.start(), declined.end())
                    .collect();
                for slot in instances.into_iter().chain([declined.end()]) {
                    if let Some(piece) = SlotRange::new(at, slot) {
                        pieces.extend(self.own.committed.subtract_from(piece));
                    }
                    at = slot.checked_next().unwrap_or(slot);
                }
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
            test_utils::{accept_dummy_signature, dummy_signature, epoch_handle},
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
        for at in (50..=end).step_by(50) {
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
        let per_validator = crate::stub::range_store::RANGES_PER_VALIDATOR;
        // node 0's, node 3's and the own vote range
        assert!(runtime.range_store_len() <= 2 * per_validator + 2);
        assert!(runtime.range_stats().max_store <= 2 * per_validator + 2);
        assert!(finalized(&mut runtime).is_empty());
    }
}
