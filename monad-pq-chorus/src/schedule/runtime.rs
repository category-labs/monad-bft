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

//! `FixedScheduleRuntime` (design §2, §5, §6, §7): the gate, the slot
//! instances, the decline book, the in-order outcome log, range
//! retransmission and the status-driven serving of `Finalized`, behind the
//! driver interface of the classic `CadenceRuntime`.
//!
//! Every input runs to quiescence (`settle`): instance outputs are drained,
//! the gate is stepped (so it re-steps eagerly whenever the cap advanced),
//! and the book's rules are evaluated when anything they read changed.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    num::NonZeroU64,
    ops::Range,
    sync::Arc,
};

use monad_mcp_cadence::stub::{
    CadenceMessage, Inbound, Outbound, Runtime, SlotConsensus, SlotOutput,
    types::{EpochHandle, ProposerSet},
};
use monad_mcp_common::{Recipients, SlotRecipients};
use tracing::{debug, trace, warn};

use super::{
    book::{BookLimits, BookStep, DeclineBook, Kind, Regions},
    gate::{Gate, GateStep, Schedule},
    interval::IntervalSet,
    message::{FixedScheduleWire, ScheduleMessage, SlotRange},
    timers::{Wake, Wakes},
};
use crate::{
    config::{PqSlotConfig, PqSlotContext, QuantumConfig, QuantumContext},
    da::ChorusDAEvent,
    finalization::{PqEvent, PqHalt, PqPath},
    message::{PqMessage, PqSlotMessage},
    slot::{BotCast, DeclineSeed, Held, PqLocalOut, QuantumChorus, verify::RejectedChecks},
    types::{
        Entry, Metablock, NodeId, PathEntry, ProposalMap, Slot, Timestamp, TimestampDelta, lane,
    },
};

/// The parameters of the fixed schedule (design §8).
#[derive(Clone, Debug)]
pub struct ScheduleConfig {
    pub schedule: Schedule,
    /// `B`
    pub concurrency: NonZeroU64,
    /// The clock tolerance: ranges are kept up to the slots with
    /// `D_s ≤ now + skew`, and the boot guard covers `start(s) ≤ boot + skew`.
    pub clock_skew: TimestampDelta,
    /// How often the own ranges at or above the cap are re-broadcast.
    pub retransmit_interval: TimestampDelta,
    /// How often `Status{cap}` is broadcast, at most.
    pub status_interval: TimestampDelta,
    /// `Some(d)`: `Status` goes out only while the validator lags, i.e.
    /// while the deadline of its cap is more than `d` past (FS-11): none in
    /// steady state. `None`: every `status_interval`, unconditionally.
    pub status_lag: Option<TimestampDelta>,
    /// The least time between two servings to one peer.
    pub serve_interval: TimestampDelta,
    /// `W`: slots served per serving.
    pub serve_window: u64,
    /// A slot is served once its deadline is this far past. Zero: a Status
    /// that shows a lag is served at once (FS-4); with `status_lag` a peer
    /// only asks once it lags.
    pub serve_delay: TimestampDelta,
    /// How often a validator re-broadcasts its own `Finalized` of a slot
    /// after halting it, one `retransmit_interval` apart (FS-4); 0: never,
    /// laggards rely on `Status` serving. Measured under clock offsets
    /// within the skew (`review.rs::measure_finalized_repeats_under_skew`):
    /// 1 does not shorten any append delay, adds 25-40 % send events, and
    /// only saves a few Status under 10 % loss; 0 is the default.
    pub finalized_repeats: u32,
    /// Finalized slots kept to serve.
    pub finalized_retention: u64,
    pub limits: BookLimits,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ScheduleConfigError {
    ServeWindowBelowTwiceConcurrency,
    RetentionBelowServeWindow,
    ZeroInterval,
}

impl std::fmt::Display for ScheduleConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ServeWindowBelowTwiceConcurrency => write!(f, "serve_window must be at least 2B"),
            Self::RetentionBelowServeWindow => {
                write!(f, "finalized_retention must be at least serve_window")
            }
            Self::ZeroInterval => write!(f, "intervals must be positive"),
        }
    }
}

impl std::error::Error for ScheduleConfigError {}

impl ScheduleConfig {
    /// The defaults for `n` validators with the slot parameters `quantum`:
    /// `lead = Δ`, `B` from [`Self::default_concurrency`].
    pub fn new(
        genesis_deadline: Timestamp,
        slot_interval: TimestampDelta,
        quantum: &QuantumConfig,
        n: usize,
    ) -> Self {
        Self::with_lead(
            genesis_deadline,
            slot_interval,
            quantum,
            n,
            quantum.delta,
            None,
        )
    }

    /// The defaults for the given `lead` and, if set, `B`; `W`, the
    /// retention and the tally limit follow `B`.
    pub fn with_lead(
        genesis_deadline: Timestamp,
        slot_interval: TimestampDelta,
        quantum: &QuantumConfig,
        n: usize,
        lead: TimestampDelta,
        concurrency: Option<NonZeroU64>,
    ) -> Self {
        let delta = quantum.delta;
        let schedule = Schedule::new(genesis_deadline, slot_interval, lead);
        let concurrency = concurrency
            .unwrap_or_else(|| Self::default_concurrency(n, quantum, lead, slot_interval));
        // a laggard catches up W slots per serve interval: K/W · 2Δ
        // (FS-21); 1024 Finalized are a few hundred KB per serving
        let serve_window = (2 * concurrency.get()).max(1_024);
        Self {
            schedule,
            concurrency,
            clock_skew: delta,
            retransmit_interval: quantum.retransmit_interval,
            status_interval: delta * 2,
            status_lag: Some(delta * 2),
            serve_interval: delta * 2,
            serve_window,
            serve_delay: TimestampDelta::ZERO,
            finalized_repeats: 0,
            finalized_retention: serve_window.max(4_096),
            limits: BookLimits {
                ranges_per_sender: 8,
                finalized_per_sender: (2 * serve_window) as usize,
                window: serve_window,
            },
        }
    }

    /// The least `B` with `lead + Λ ≤ B·τ`, `Λ = 9Δ + ℓ_fb`,
    /// `ℓ_fb = ((T + 4)k + 5)Δ`, `k = f + 1` (design §3), `T` the Coda view
    /// timeout in Δ: a view takes its timer plus 4Δ, so the proven
    /// `(9k + 5)Δ` is the `T = 5` case (R-10).
    pub fn default_concurrency(
        n: usize,
        quantum: &QuantumConfig,
        lead: TimestampDelta,
        slot_interval: TimestampDelta,
    ) -> NonZeroU64 {
        let delta = quantum.delta;
        let f = (n.max(1) as u64 - 1) / 3;
        let k = f + 1;
        let view = u64::from(quantum.coda_timeout_deltas) + 4;
        let lambda = delta.as_nanos() * (9 + view * k + 5);
        let need = lead.as_nanos() + lambda;
        let b = need.div_ceil(slot_interval.as_nanos().max(1));
        NonZeroU64::new(b.max(1)).expect("at least one")
    }

    pub fn validate(&self) -> Result<(), ScheduleConfigError> {
        if self.serve_window < 2 * self.concurrency.get() {
            return Err(ScheduleConfigError::ServeWindowBelowTwiceConcurrency);
        }
        if self.finalized_retention < self.serve_window {
            return Err(ScheduleConfigError::RetentionBelowServeWindow);
        }
        let zero = TimestampDelta::ZERO;
        if [
            self.retransmit_interval,
            self.status_interval,
            self.serve_interval,
        ]
        .contains(&zero)
        {
            return Err(ScheduleConfigError::ZeroInterval);
        }
        Ok(())
    }
}

// R-4: messages kept per sender for slots not open yet; a correct sender
// has a few per slot (vote, path vote, Coda) and at most skew / τ + 1 slots
// ahead, retransmissions included
const EARLY_PER_SENDER: usize = 64;

// R-12: failed signature checks of the runtime's own (book and range)
// verifications remembered, a hash each; instances keep their own
// (slot::verify, as for the classic runtime)
const REJECTED_CHECKS: usize = 4_096;

/// Where a validator starts.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Start {
    /// At genesis: no slot was voted in before, nothing is passive.
    Genesis,
    /// After a restart: every slot below `cap` is in the ledger; the slots
    /// that may have started before `boot` (plus the skew) are passive,
    /// since nothing is persisted (design §7).
    Restart { cap: Slot, boot: Timestamp },
}

/// What the node learns about slots, for DA, ingress and the planner.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Lifecycle {
    /// The gate opened the slot; its instance participates.
    Opened { slot: Slot, deadline: Timestamp },
    /// An instance exists for a non-empty outcome of an unopened slot: DA
    /// needs the slot to retrieve the proposals.
    Materialized { slot: Slot, deadline: Timestamp },
    /// The deadlines of these slots passed while they were not open.
    Declined { slots: SlotRange },
    /// Every slot below `cap` halted.
    CapAdvance { cap: Slot },
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ScheduleOutput {
    Lifecycle(Lifecycle),
    /// A slot instance's effect, and the `Final` events of slots the book
    /// finalized (empty, without per-slot path votes).
    Local(Slot, PqLocalOut),
    /// The validator halted in the slot.
    Halted(Slot, PqHalt),
    /// The log grew: the finalized meta-block of the next slot, in slot
    /// order, without gaps.
    Appended {
        slot: Slot,
        metablock: Metablock,
        path: PqPath,
    },
}

/// Counters for tests and metrics.
#[derive(Clone, Copy, Default, Debug)]
pub struct RuntimeStats {
    pub range_votes_signed: u64,
    pub range_path_votes_signed: u64,
    pub materialized: u64,
    pub served: u64,
    pub max_instances: usize,
    /// The most slots opened and not halted at once (≤ B, §5).
    pub max_open: u64,
    /// The most unhalted instances in the fallback (Coda) at once.
    pub max_coda: usize,
}

pub struct FixedScheduleRuntime {
    cfg: ScheduleConfig,
    slot_cfg: PqSlotConfig,
    // the slot config's context: this validator, its keys and the validators
    ctx: Arc<QuantumContext>,
    // names each slot's proposers, as for the slot manager
    epoch_handle: EpochHandle,
    me: NodeId,
    n: usize,
    clock: Timestamp,
    gate: Gate,
    book: DeclineBook,
    book_dirty: bool,
    instances: BTreeMap<u64, QuantumChorus>,
    // R-5: per-message work is proportional to what the message touched:
    // the instances handed an input since the last drain, the slots with an
    // instance (for the book's exclusions) and those in Coda (for stats)
    touched: BTreeSet<u64>,
    instance_slots: IntervalSet,
    coda: BTreeSet<u64>,
    // FS-17: an instance or the book made progress after a backoff
    backoff_progress: bool,
    // design §5: own all-⊥ messages added to the own runs (declines, the
    // book's rules, and the instances' casts) and not yet sent: signed and
    // broadcast once per kind and grown run at the end of a settle round
    pending_votes: IntervalSet,
    pending_path_votes: IntervalSet,
    pending_finalized: IntervalSet,
    // the own runs broadcast at `broadcast_at` (kind, run): a retransmission
    // at the same instant would repeat them
    broadcast_at: Timestamp,
    broadcast_now: BTreeSet<(u8, u64, u64)>,
    rejected: RejectedChecks,
    // finalized, not yet appended (at or above log_next)
    pending: BTreeMap<u64, (Metablock, PqPath)>,
    log_next: u64,
    // the retained log, to serve Finalized
    retained_from: u64,
    retained_empty: IntervalSet,
    retained: BTreeMap<u64, Metablock>,
    wakes: Wakes,
    next_retransmit: Timestamp,
    next_status: Timestamp,
    // own Finalized to repeat: (due, slot, repeats left), in due order
    repeats: VecDeque<(Timestamp, u64, u32)>,
    last_served: HashMap<NodeId, Timestamp>,
    // R-4: per-slot messages the book does not keep, for slots the gate may
    // still open and that start within the clock skew (a peer whose clock
    // runs ahead): replayed into the instance when the slot opens
    early: BTreeMap<u64, Vec<(NodeId, PqSlotMessage)>>,
    early_per_sender: HashMap<NodeId, usize>,
    // the cap last reported as beyond the peers' retention
    stuck_warned: Option<u64>,
    outbox: VecDeque<Outbound<FixedScheduleWire>>,
    outputs: VecDeque<ScheduleOutput>,
    stats: RuntimeStats,
}

impl FixedScheduleRuntime {
    pub fn new(
        cfg: ScheduleConfig,
        slot_cfg: PqSlotConfig,
        epoch_handle: EpochHandle,
        start: Start,
        now: Timestamp,
    ) -> Self {
        let ctx = slot_cfg.context.clone();
        let schedule = cfg.schedule;
        let (cap, first_active) = match start {
            Start::Genesis => (0, 0),
            Start::Restart { cap, boot } => {
                let first = schedule.first_start_after(boot + cfg.clock_skew);
                (cap.get(), first.max(cap.get()))
            }
        };
        let gate = Gate::new(schedule, cfg.concurrency, cap, first_active);
        let mut limits = cfg.limits;
        limits.window = limits.window.min(cfg.serve_window);
        let book = DeclineBook::new(
            ctx.quorum(),
            ctx.validators().clone(),
            ctx.node_id,
            limits,
            cap,
        );
        let mut runtime = Self {
            me: ctx.node_id,
            n: ctx.validators().len(),
            clock: now,
            gate,
            book,
            book_dirty: true,
            instances: BTreeMap::new(),
            touched: BTreeSet::new(),
            instance_slots: IntervalSet::new(),
            coda: BTreeSet::new(),
            backoff_progress: false,
            pending_votes: IntervalSet::new(),
            pending_path_votes: IntervalSet::new(),
            pending_finalized: IntervalSet::new(),
            broadcast_at: now,
            broadcast_now: BTreeSet::new(),
            rejected: RejectedChecks::new(REJECTED_CHECKS),
            pending: BTreeMap::new(),
            log_next: cap,
            retained_from: cap,
            retained_empty: IntervalSet::new(),
            retained: BTreeMap::new(),
            wakes: Wakes::default(),
            next_retransmit: now + cfg.retransmit_interval,
            // a restarted validator asks at once
            next_status: now,
            repeats: VecDeque::new(),
            last_served: HashMap::new(),
            early: BTreeMap::new(),
            early_per_sender: HashMap::new(),
            stuck_warned: None,
            outbox: VecDeque::new(),
            outputs: VecDeque::new(),
            stats: RuntimeStats::default(),
            cfg,
            slot_cfg,
            ctx,
            epoch_handle,
        };
        if first_active > cap {
            debug!(cap, first_active, "boot guard: passive slots");
        }
        runtime.settle();
        runtime
    }

    pub fn gate(&self) -> &Gate {
        &self.gate
    }

    pub fn book(&self) -> &DeclineBook {
        &self.book
    }

    /// The next slot the log appends.
    pub fn log_next(&self) -> Slot {
        Slot(self.log_next)
    }

    pub fn instance(&self, slot: Slot) -> Option<&QuantumChorus> {
        self.instances.get(&slot.get())
    }

    pub fn instances(&self) -> impl Iterator<Item = &QuantumChorus> {
        self.instances.values()
    }

    pub fn stats(&self) -> RuntimeStats {
        self.stats
    }

    /// Messages waiting for their slot to open (R-4).
    pub fn early_messages(&self) -> usize {
        self.early.values().map(Vec::len).sum()
    }

    pub fn config(&self) -> &ScheduleConfig {
        &self.cfg
    }

    pub fn me(&self) -> NodeId {
        self.me
    }

    fn advance_clock(&mut self, now: Timestamp) {
        assert!(now >= self.clock, "the clock runs forward");
        self.clock = now;
    }

    // the slots below have start(s) ≤ now + skew: a validator whose clock
    // runs ahead by up to the skew may already have opened them, so their
    // messages are kept (R-4); nothing above is owed (design §4.1)
    fn horizon(&self) -> u64 {
        self.cfg
            .schedule
            .first_start_after(self.clock + self.cfg.clock_skew)
    }

    // R-4: a message for a slot the gate may still open waits for it, up to
    // EARLY_PER_SENDER per sender. Nothing is sent: a slot that never
    // opens (declined, passive) drops its messages
    fn keep_early(&mut self, sender: NodeId, message: PqSlotMessage) {
        let slot = message.slot.get();
        let openable = slot >= self.gate.next_decline().max(self.gate.next_open());
        if !openable || self.ctx.validators().binary_search(&sender).is_err() {
            return;
        }
        let count = self.early_per_sender.entry(sender).or_default();
        if *count >= EARLY_PER_SENDER {
            trace!(slot, ?sender, "early message beyond the per-sender bound");
            return;
        }
        *count += 1;
        self.early.entry(slot).or_default().push((sender, message));
    }

    fn take_early(&mut self, slot: u64) -> Vec<(NodeId, PqSlotMessage)> {
        let messages = self.early.remove(&slot).unwrap_or_default();
        for (sender, _) in &messages {
            if let Some(count) = self.early_per_sender.get_mut(sender) {
                *count -= 1;
            }
        }
        messages
    }

    // the waiting messages of slots the gate passed without opening them
    fn drop_early(&mut self) {
        let floor = self.gate.next_decline().max(self.gate.cap());
        while let Some((&slot, _)) = self.early.first_key_value()
            && slot < floor
        {
            self.take_early(slot);
        }
    }

    fn proposer_set(&self, slot: u64) -> Option<ProposerSet> {
        self.epoch_handle.proposers_at(Slot(slot)).ok()
    }

    // a slot whose proposers cannot be named has no lanes (its instance is
    // inert, `QuantumChorus::context_at`)
    fn lanes(&self, slot: u64) -> usize {
        self.proposer_set(slot).map_or(0, |set| set.num_lanes())
    }

    // as the slot manager opens a slot: its proposers from the epoch handle
    // its all-⊥ messages go out in the own ranges (design §5)
    fn slot_context(&self, slot: u64) -> PqSlotContext {
        let mut context = QuantumChorus::context_at(&self.slot_cfg, Slot(slot), &self.epoch_handle)
            .expect("never fails");
        context.bot_in_ranges = true;
        context
    }

    fn empty(&self, slot: u64) -> Metablock {
        ProposalMap::new(self.lanes(slot), |_| Entry::Bot)
    }

    // an instance about to get an input: drained at the next settle
    fn instance_mut(&mut self, slot: u64) -> Option<&mut QuantumChorus> {
        if self.instances.contains_key(&slot) {
            self.touched.insert(slot);
        }
        self.instances.get_mut(&slot)
    }

    fn insert_instance(&mut self, slot: u64, instance: QuantumChorus) {
        self.touched.insert(slot);
        self.instance_slots.insert(slot..slot + 1);
        self.instances.insert(slot, instance);
    }

    // FS-17: progress anywhere ends the stall for every backed-off slot
    fn reset_backoffs(&mut self) {
        let slots: Vec<u64> = self.instances.keys().copied().collect();
        for slot in slots {
            self.instance_mut(slot).expect("listed").reset_backoff();
        }
    }

    fn remove_instance(&mut self, slot: u64) {
        self.instances.remove(&slot);
        self.instance_slots.remove(slot..slot + 1);
        self.coda.remove(&slot);
        self.touched.remove(&slot);
    }

    // ---------------------------------------------------------------- input

    fn on_slot_message(&mut self, sender: NodeId, message: PqSlotMessage) {
        let slot = message.slot.get();
        if slot < self.gate.cap() {
            return;
        }
        if let Some(instance) = self.instance_mut(slot) {
            instance.handle_message(sender, message);
            return;
        }
        if sender == self.me || self.gate.is_halted(slot) || slot >= self.horizon() {
            trace!(slot, ?sender, "slot message not kept");
            return;
        }
        let Some(proposers) = self.proposer_set(slot) else {
            return;
        };
        let k = proposers.num_lanes();
        // the book keeps all-⊥ votes, all-fast-⊥ path votes and Finalized;
        // the rest only matters to an instance
        let for_book = match &message.message {
            PqMessage::Vote(vote) => vote
                .body
                .entries
                .as_ref()
                .into_iter()
                .all(|e| *e == Entry::Bot),
            PqMessage::PathVote(path_vote) => path_vote
                .body
                .entries
                .as_ref()
                .into_iter()
                .all(|e| *e == PathEntry::Fast(Entry::Bot)),
            PqMessage::Finalized(_) => true,
            PqMessage::Coda(_) => false,
        };
        if !for_book {
            self.keep_early(sender, message);
            return;
        }
        let occupied = |entries: &mut dyn Iterator<Item = Entry>| {
            entries.enumerate().all(|(j, entry)| {
                entry == Entry::Bot || lane(j).and_then(|l| proposers.proposer(l)).is_some()
            })
        };
        let one = slot..slot + 1;
        let verifier = self.ctx.verifier.clone();
        match message.message {
            PqMessage::Vote(vote) => {
                let all_bot = vote
                    .body
                    .entries
                    .as_ref()
                    .into_iter()
                    .all(|e| *e == Entry::Bot);
                if vote.body.entries.size() == k
                    && all_bot
                    && self.book.admits(&sender, Kind::Vote, &one)
                    && (self.rejected).check((sender, &vote), || {
                        vote.verify(Slot(slot), sender, verifier.as_ref())
                    })
                {
                    self.book.insert_vote(&sender, one, Held::Slot(vote));
                    self.book_dirty = true;
                }
            }
            PqMessage::PathVote(path_vote) => {
                let all_fast_bot = path_vote
                    .body
                    .entries
                    .as_ref()
                    .into_iter()
                    .all(|e| *e == PathEntry::Fast(Entry::Bot));
                if path_vote.body.entries.size() == k
                    && all_fast_bot
                    && self.book.admits(&sender, Kind::PathVote, &one)
                    && (self.rejected).check((sender, &path_vote), || {
                        path_vote.verify(Slot(slot), sender, verifier.as_ref())
                    })
                {
                    self.book
                        .insert_path_vote(&sender, one, Held::Slot(path_vote));
                    self.book_dirty = true;
                }
            }
            PqMessage::Finalized(metablock) => {
                if metablock.size() != k || !occupied(&mut metablock.as_ref().into_iter().copied())
                {
                    return;
                }
                let inserted = match metablock.as_ref().into_iter().all(|e| *e == Entry::Bot) {
                    true => self.book.insert_finalized_empty(&sender, one),
                    false => self.book.insert_finalized(&sender, slot, metablock),
                };
                self.book_dirty |= inserted;
            }
            // Coda only runs in opened slots
            PqMessage::Coda(_) => {}
        }
    }

    fn on_schedule_message(&mut self, sender: NodeId, message: ScheduleMessage) {
        if sender == self.me || self.ctx.validators().binary_search(&sender).is_err() {
            return;
        }
        let horizon = self.horizon();
        match message {
            ScheduleMessage::RangeVote(range) => {
                let Some(clipped) = self.book.clip(range.range.as_range(), horizon) else {
                    return;
                };
                let admitted = self.book.admits(&sender, Kind::Vote, &clipped);
                let feeds: Vec<u64> = self
                    .instances
                    .range(clipped.clone())
                    .filter(|(_, instance)| instance.wants_range_vote(&sender))
                    .map(|(slot, _)| *slot)
                    .collect();
                if (!admitted && feeds.is_empty())
                    || !(self.rejected).check((sender, &range), || {
                        range.verify(sender, self.ctx.verifier.as_ref())
                    })
                {
                    return;
                }
                if admitted {
                    self.book
                        .insert_vote(&sender, clipped, Held::Range(range.clone()));
                    self.book_dirty = true;
                }
                for slot in feeds {
                    let instance = self.instance_mut(slot).expect("listed");
                    instance.inject_vote(sender, Held::Range(range.clone()));
                }
            }
            ScheduleMessage::RangePathVote(range) => {
                let Some(clipped) = self.book.clip(range.range.as_range(), horizon) else {
                    return;
                };
                let admitted = self.book.admits(&sender, Kind::PathVote, &clipped);
                let feeds: Vec<u64> = self
                    .instances
                    .range(clipped.clone())
                    .filter(|(_, instance)| instance.wants_range_path_vote(&sender))
                    .map(|(slot, _)| *slot)
                    .collect();
                if (!admitted && feeds.is_empty())
                    || !(self.rejected).check((sender, &range), || {
                        range.verify(sender, self.ctx.verifier.as_ref())
                    })
                {
                    return;
                }
                if admitted {
                    self.book
                        .insert_path_vote(&sender, clipped, Held::Range(range.clone()));
                    self.book_dirty = true;
                }
                for slot in feeds {
                    let instance = self.instance_mut(slot).expect("listed");
                    instance.inject_path_vote(sender, Held::Range(range.clone()));
                }
            }
            ScheduleMessage::RangeFinalized(range) => {
                let Some(clipped) = self.book.clip(range.as_range(), horizon) else {
                    return;
                };
                // R-5: a run the book already holds of this sender reached
                // the instances that existed then and seeded the later ones
                if !self.book.admits(&sender, Kind::Finalized, &clipped) {
                    return;
                }
                if self.book.insert_finalized_empty(&sender, clipped.clone()) {
                    self.book_dirty = true;
                }
                let slots: Vec<u64> = self
                    .instances
                    .range(clipped)
                    .filter(|(_, instance)| instance.wants_finalized(&sender))
                    .map(|(s, _)| *s)
                    .collect();
                for slot in slots {
                    let message = PqSlotMessage {
                        slot: Slot(slot),
                        message: PqMessage::Finalized(self.empty(slot)),
                    };
                    let instance = self.instance_mut(slot).expect("listed");
                    instance.handle_message(sender, message);
                }
            }
            ScheduleMessage::Status { cap } => self.serve(sender, cap.get()),
        }
    }

    // ------------------------------------------------------------- settling

    fn settle(&mut self) {
        loop {
            let mut progress = self.drain_instances();
            if std::mem::take(&mut self.backoff_progress) {
                self.reset_backoffs();
                progress = true;
            }
            let step = self.gate.step(self.clock);
            if !step.is_empty() {
                progress = true;
                self.on_gate_step(step);
            }
            if self.book_dirty {
                self.book_dirty = false;
                // R-6: the book decides nothing beyond cap + W, so a cap
                // stuck for good holds at most W finalized slots above it
                let bound = self.gate.cap().saturating_add(self.cfg.serve_window);
                let clip = |r: Range<u64>| r.start.min(bound)..r.end.min(bound);
                let regions = Regions {
                    declined: clip(self.gate.declined_region()),
                    passive: clip(self.gate.passive_region()),
                    excluded: self.excluded(),
                };
                let step = self.book.evaluate(&regions);
                if !step.is_empty() {
                    progress = true;
                    let quantum = &self.slot_cfg.quantum;
                    self.backoff_progress |=
                        quantum.retransmit_backoff_limit > quantum.retransmit_interval;
                    self.apply(step);
                }
            }
            progress |= self.flush_own_ranges();
            if !progress {
                break;
            }
        }
        self.drop_early();
        self.append_log();
        self.stats.max_instances = self.stats.max_instances.max(self.instances.len());
        self.stats.max_open = self.stats.max_open.max(self.gate.opened_unhalted());
        self.stats.max_coda = self.stats.max_coda.max(self.coda.len());
        #[cfg(debug_assertions)]
        for (slot, instance) in &self.instances {
            debug_assert!(
                !instance.has_output(),
                "slot {slot}: output of an untouched instance"
            );
        }
    }

    // halted slots above the cap and slots with an instance
    fn excluded(&self) -> IntervalSet {
        self.gate.halted_above_cap().union(&self.instance_slots)
    }

    fn drain_instances(&mut self) -> bool {
        let mut progress = false;
        while let Some(slot) = self.touched.pop_first() {
            let mut halted = None;
            while let Some(output) = self.instances.get_mut(&slot).and_then(SlotConsensus::poll) {
                progress = true;
                match output {
                    SlotOutput::ScheduleTimer(delta, timer) => {
                        self.wakes
                            .schedule(self.clock + delta, slot, Wake::Timer(timer));
                    }
                    SlotOutput::Send(Outbound { to, message, qos }) => {
                        debug_assert_eq!(message.slot.get(), slot);
                        let to = to.at(Slot(slot), self.n);
                        let message = CadenceMessage::Slot(message);
                        self.outbox.push_back(Outbound { to, message, qos });
                    }
                    SlotOutput::Local(out) => {
                        if let PqLocalOut::Event(PqEvent::Final {
                            metablock, path, ..
                        }) = &out
                        {
                            self.record_final(slot, metablock.clone(), *path);
                        }
                        self.outputs
                            .push_back(ScheduleOutput::Local(Slot(slot), out));
                    }
                    SlotOutput::CommitOptimistic(never) => match never {},
                    SlotOutput::Finalize(halt) => halted = Some(halt),
                    SlotOutput::Fault { reason } => {
                        warn!(slot, %reason, "slot faulted");
                    }
                }
            }
            if let Some(instance) = self.instances.get_mut(&slot) {
                self.backoff_progress |= instance.take_backoff_reset();
                let one = IntervalSet::from_range(slot..slot + 1);
                for cast in instance.take_bot_casts() {
                    match cast {
                        BotCast::Vote => {
                            self.book.add_votes(&one);
                            self.pending_votes.insert(slot..slot + 1);
                        }
                        BotCast::PathVote => {
                            self.book.add_path_votes(&one);
                            self.pending_path_votes.insert(slot..slot + 1);
                        }
                        BotCast::Finalized => {
                            self.book.add_finalized(&one);
                            self.pending_finalized.insert(slot..slot + 1);
                        }
                    }
                }
                match instance.in_fallback() && !instance.is_halted() {
                    true => self.coda.insert(slot),
                    false => self.coda.remove(&slot),
                };
            }
            if let Some(halt) = halted {
                self.remove_instance(slot);
                self.wakes.cancel(slot);
                self.outputs
                    .push_back(ScheduleOutput::Halted(Slot(slot), halt));
                self.on_halt(slot);
            }
        }
        progress
    }

    // design §5: the own all-⊥ messages added since the last flush (the
    // declines, the book's rules, the instances' casts) go out in the same
    // input, before any later gate step or materialization reads their
    // signatures: one signature per kind and grown run, so a stall costs
    // one per deadline and a heal one per kind, however many slots were
    // opened. The signed range is the instance's own vote (path vote). The
    // runtime's range retransmission repeats them; the instances do not.
    fn flush_own_ranges(&mut self) -> bool {
        let votes = std::mem::take(&mut self.pending_votes);
        let path_votes = std::mem::take(&mut self.pending_path_votes);
        let finalized = std::mem::take(&mut self.pending_finalized);
        if votes.is_empty() && path_votes.is_empty() && finalized.is_empty() {
            return false;
        }
        let signer = self.ctx.signer.clone();
        if !votes.is_empty() {
            for vote in self.book.sign_votes(&votes, signer.as_ref()) {
                self.stats.range_votes_signed += 1;
                self.broadcast_own(0, vote.range.as_range());
                self.broadcast(ScheduleMessage::RangeVote(vote));
            }
            let opened = votes.intersection(&self.instance_slots);
            for slot in opened.elements() {
                let range = self.book.own_votes().covering(slot).expect("signed");
                let instance = self.instance_mut(slot).expect("listed");
                instance.own_range_vote(range);
            }
        }
        if !path_votes.is_empty() {
            for path_vote in self.book.sign_path_votes(&path_votes, signer.as_ref()) {
                self.stats.range_path_votes_signed += 1;
                self.broadcast_own(1, path_vote.range.as_range());
                self.broadcast(ScheduleMessage::RangePathVote(path_vote));
            }
            let opened = path_votes.intersection(&self.instance_slots);
            for slot in opened.elements() {
                let range = self.book.own_path_votes().covering(slot).expect("signed");
                let instance = self.instance_mut(slot).expect("listed");
                instance.own_range_path_vote(range);
            }
        }
        if !finalized.is_empty() {
            self.broadcast_finalized_runs(&finalized);
        }
        true
    }

    // an own run sent now: no retransmission of it at this instant
    fn broadcast_own(&mut self, kind: u8, run: Range<u64>) {
        if self.broadcast_at != self.clock {
            self.broadcast_at = self.clock;
            self.broadcast_now.clear();
        }
        self.broadcast_now.insert((kind, run.start, run.end));
    }

    fn sent_now(&self, kind: u8, run: &Range<u64>) -> bool {
        self.broadcast_at == self.clock && self.broadcast_now.contains(&(kind, run.start, run.end))
    }

    // the own Finalized(empty) runs that contain `grown`, one message each
    fn broadcast_finalized_runs(&mut self, grown: &IntervalSet) {
        let mut runs: Vec<Range<u64>> = grown
            .iter()
            .filter_map(|range| self.book.own_finalized().run_of(range.start))
            .collect();
        runs.dedup();
        for run in runs {
            self.broadcast_own(2, run.clone());
            let range = SlotRange::from_range(run).expect("non-empty");
            self.broadcast(ScheduleMessage::RangeFinalized(range));
        }
    }

    fn record_final(&mut self, slot: u64, metablock: Metablock, path: PqPath) {
        if slot < self.log_next {
            return;
        }
        let previous = self.pending.insert(slot, (metablock.clone(), path));
        debug_assert!(
            previous.is_none_or(|(x, _)| x == metablock),
            "slot {slot} finalized twice differently"
        );
    }

    fn on_halt(&mut self, slot: u64) {
        if self.cfg.finalized_repeats > 0 {
            let due = self.clock + self.cfg.retransmit_interval;
            self.repeats
                .push_back((due, slot, self.cfg.finalized_repeats));
        }
        self.book.mark_halted(slot);
        if self.gate.halt(slot) {
            let cap = self.gate.cap();
            self.book.trim(cap);
            self.book_dirty = true;
            self.outputs
                .push_back(ScheduleOutput::Lifecycle(Lifecycle::CapAdvance {
                    cap: Slot(cap),
                }));
        }
    }

    fn on_gate_step(&mut self, step: GateStep) {
        for slot in step.opened {
            self.open(slot);
        }
        if !step.declined.is_empty() {
            self.decline(step.declined);
        }
    }

    fn open(&mut self, slot: u64) {
        if self.gate.is_halted(slot) {
            // halted while only declined: complete at once
            return;
        }
        let deadline = self.cfg.schedule.deadline(slot);
        let since = self.clock.duration_since(deadline);
        if let Some(instance) = self.instance_mut(slot) {
            // materialized, and now opened late
            instance.participate(since.unwrap_or(TimestampDelta::ZERO));
        } else if self.book.own_votes().set().contains(slot) {
            let seed = self.seed(slot);
            let mut instance = QuantumChorus::not_participating(self.slot_context(slot), seed);
            self.feed_entries(&mut instance, slot);
            instance.participate(since.unwrap_or(TimestampDelta::ZERO));
            self.insert_instance(slot, instance);
        } else {
            let mut instance = QuantumChorus::new(self.slot_context(slot));
            self.feed_entries(&mut instance, slot);
            match since {
                // at or past the deadline (lead 0, or the runtime ran late):
                // its timers run from the deadline, not from now (FS-6)
                Some(since) => instance.deadline_passed_since(since),
                None => self.wakes.schedule(deadline, slot, Wake::Deadline),
            }
            self.insert_instance(slot, instance);
        }
        for (sender, message) in self.take_early(slot) {
            let instance = self.instance_mut(slot).expect("opened");
            instance.handle_message(sender, message);
        }
        self.book_dirty = true;
        self.outputs
            .push_back(ScheduleOutput::Lifecycle(Lifecycle::Opened {
                slot: Slot(slot),
                deadline,
            }));
    }

    // what the validator already sent for an unopened slot
    fn seed(&self, slot: u64) -> DeclineSeed {
        let own_path_vote = match self.book.own_path_votes().set().contains(slot) {
            true => {
                let signed = self.book.own_path_votes().covering(slot);
                debug_assert!(signed.is_some(), "own path votes are signed when cast");
                signed
            }
            false => None,
        };
        DeclineSeed {
            own_vote: self.book.own_votes().covering(slot),
            own_path_vote,
            finalized: self.book.finalized_path(slot),
        }
    }

    // the book's entries of the slot, already verified
    fn feed_entries(&self, instance: &mut QuantumChorus, slot: u64) {
        let entries = self.book.entries(slot);
        for (sender, vote) in entries.votes {
            instance.inject_vote(sender, vote);
        }
        for (sender, path_vote) in entries.path_votes {
            instance.inject_path_vote(sender, path_vote);
        }
        let empty = self.empty(slot);
        let finalized = entries
            .finalized_empty
            .into_iter()
            .map(|sender| (sender, empty.clone()))
            .chain(entries.finalized);
        for (sender, metablock) in finalized {
            let message = PqSlotMessage {
                slot: Slot(slot),
                message: PqMessage::Finalized(metablock),
            };
            instance.handle_message(sender, message);
        }
    }

    fn decline(&mut self, slots: Range<u64>) {
        let range = SlotRange::from_range(slots.clone()).expect("non-empty");
        self.outputs
            .push_back(ScheduleOutput::Lifecycle(Lifecycle::Declined {
                slots: range,
            }));
        let voting = IntervalSet::from_range(slots).difference(self.gate.halted_above_cap());
        // signed and sent with this round's other own all-⊥ messages
        self.book.add_votes(&voting);
        self.pending_votes = self.pending_votes.union(&voting);
        self.book_dirty = true;
    }

    fn apply(&mut self, step: BookStep) {
        // rule 1 added these to P[me]; signed with this round's others
        self.pending_path_votes = self.pending_path_votes.union(&step.path_votes);
        let finalized = step.fast.union(&step.gadget);
        for (set, path) in [(&step.fast, PqPath::Fast), (&step.gadget, PqPath::Gadget)] {
            for slot in set.elements() {
                let metablock = self.empty(slot);
                self.record_final(slot, metablock.clone(), path);
                let event = PqEvent::Final {
                    metablock,
                    path,
                    at_view: None,
                    path_votes: Vec::new(),
                };
                self.outputs
                    .push_back(ScheduleOutput::Local(Slot(slot), PqLocalOut::Event(event)));
            }
        }
        // the own Finalized(empty): the runs that grew, one message each,
        // with this round's others
        self.pending_finalized = self.pending_finalized.union(&finalized);
        for slot in step.halts.elements() {
            let path = self.book.finalized_path(slot).expect("halted ⇒ finalized");
            let halt = PqHalt {
                metablock: self.empty(slot),
                path,
            };
            self.outputs
                .push_back(ScheduleOutput::Halted(Slot(slot), halt));
            self.on_halt(slot);
        }
        if !step.materialize.is_empty() {
            // a materialized instance is seeded with the signed own ranges
            self.flush_own_ranges();
        }
        for (slot, metablock) in step.materialize {
            self.materialize(slot, metablock);
        }
    }

    // design §4.3: an instance in declined (or passive) mode performs the
    // finalize side effects and halts through the gadget
    fn materialize(&mut self, slot: u64, metablock: Metablock) {
        debug!(slot, ?metablock, "materializing a non-empty outcome");
        let seed = self.seed(slot);
        debug_assert!(seed.finalized.is_none());
        let mut instance = QuantumChorus::not_participating(self.slot_context(slot), seed);
        self.feed_entries(&mut instance, slot);
        self.insert_instance(slot, instance);
        self.stats.materialized += 1;
        let deadline = self.cfg.schedule.deadline(slot);
        self.outputs
            .push_back(ScheduleOutput::Lifecycle(Lifecycle::Materialized {
                slot: Slot(slot),
                deadline,
            }));
    }

    fn append_log(&mut self) {
        while let Some((metablock, path)) = self.pending.remove(&self.log_next) {
            let slot = self.log_next;
            match metablock.as_ref().into_iter().all(|e| *e == Entry::Bot) {
                true => {
                    self.retained_empty.insert(slot..slot + 1);
                }
                false => {
                    self.retained.insert(slot, metablock.clone());
                }
            }
            self.outputs.push_back(ScheduleOutput::Appended {
                slot: Slot(slot),
                metablock,
                path,
            });
            self.log_next += 1;
        }
        debug_assert!(self.log_next >= self.gate.cap(), "halted ⇒ finalized");
        let floor = self.log_next.saturating_sub(self.cfg.finalized_retention);
        if floor > self.retained_from {
            self.retained_from = floor;
            self.retained_empty.trim_below(floor);
            self.retained = self.retained.split_off(&floor);
        }
    }

    // ------------------------------------------------------ retransmission

    fn broadcast(&mut self, message: ScheduleMessage) {
        let to = SlotRecipients::Broadcast.at(Slot(self.gate.cap()), self.n);
        self.outbox.push_back(Outbound {
            to,
            message: CadenceMessage::Conductor(message),
            qos: Default::default(),
        });
    }

    fn unicast(&mut self, to: NodeId, message: FixedScheduleWire) {
        self.outbox.push_back(Outbound {
            to: Recipients::Node(to),
            message,
            qos: Default::default(),
        });
    }

    // design §6: the merged own ranges at or above the cap, one message per
    // run and kind, whatever the stall's length
    fn retransmit(&mut self) {
        let cap = self.gate.cap();
        let halted = self.gate.halted_above_cap().clone();
        let unhalted = |range: Range<u64>| {
            !IntervalSet::from_range(range.start.max(cap)..range.end)
                .difference(&halted)
                .is_empty()
        };
        let votes: Vec<_> = self
            .book
            .own_votes()
            .runs_above(cap)
            .into_iter()
            .filter(|vote| unhalted(vote.range.as_range()))
            .collect();
        let path_votes: Vec<_> = self
            .book
            .own_path_votes()
            .runs_above(cap)
            .into_iter()
            .filter(|vote| unhalted(vote.range.as_range()))
            .collect();
        let finalized: Vec<_> = self
            .book
            .own_finalized()
            .iter()
            .filter(|run| run.end > cap && unhalted(run.clone()))
            .filter_map(SlotRange::from_range)
            .collect();
        // a run sent at this instant (it grew) is not repeated
        for vote in votes {
            if !self.sent_now(0, &vote.range.as_range()) {
                self.broadcast(ScheduleMessage::RangeVote(vote));
            }
        }
        for path_vote in path_votes {
            if !self.sent_now(1, &path_vote.range.as_range()) {
                self.broadcast(ScheduleMessage::RangePathVote(path_vote));
            }
        }
        for range in finalized {
            if !self.sent_now(2, &range.as_range()) {
                self.broadcast(ScheduleMessage::RangeFinalized(range));
            }
        }
    }

    fn status(&mut self) {
        let cap = self.gate.cap();
        // FS-3 / R-6: peers retain finalized_retention slots; a cap further
        // behind cannot be served and needs state sync
        let behind = self.cfg.schedule.first_deadline_after(self.clock);
        if behind.saturating_sub(cap) > self.cfg.finalized_retention
            && self.stuck_warned != Some(cap)
        {
            self.stuck_warned = Some(cap);
            warn!(
                cap,
                behind,
                retention = self.cfg.finalized_retention,
                "the cap is further behind than peers retain: state sync needed"
            );
        }
        self.broadcast(ScheduleMessage::Status { cap: Slot(cap) });
    }

    // when the next Status is due: every status interval, and with a
    // status lag only once the cap's deadline is that far past
    fn status_due(&self) -> Timestamp {
        match self.cfg.status_lag {
            None => self.next_status,
            Some(lag) => {
                let lagging = self.cfg.schedule.deadline(self.gate.cap()) + lag;
                self.next_status.max(lagging)
            }
        }
    }

    // the own Finalized of recently halted slots, again: per slot as
    // halted, an empty run as one range
    fn repeat_finalized(&mut self, now: Timestamp) {
        let mut empty = IntervalSet::new();
        while let Some(&(due, slot, left)) = self.repeats.front()
            && due <= now
        {
            self.repeats.pop_front();
            if left > 1 {
                self.repeats
                    .push_back((now + self.cfg.retransmit_interval, slot, left - 1));
            }
            // R-3: a slot found nowhere (trimmed by the retention) is not
            // repeated; it is never assumed empty
            let metablock = self
                .pending
                .get(&slot)
                .map(|(metablock, _)| metablock.clone())
                .or_else(|| self.retained.get(&slot).cloned())
                .or_else(|| self.retained_empty.contains(slot).then(|| self.empty(slot)));
            match metablock {
                None => {
                    debug!(slot, "not repeating a slot no longer retained");
                }
                Some(metablock) if metablock.as_ref().into_iter().any(|e| *e != Entry::Bot) => {
                    let message = PqSlotMessage {
                        slot: Slot(slot),
                        message: PqMessage::Finalized(metablock),
                    };
                    self.outbox.push_back(Outbound {
                        to: SlotRecipients::Broadcast.at(Slot(slot), self.n),
                        message: CadenceMessage::Slot(message),
                        qos: Default::default(),
                    });
                }
                Some(_) => {
                    empty.insert(slot..slot + 1);
                }
            }
        }
        for run in empty.iter() {
            let range = SlotRange::from_range(run).expect("non-empty");
            self.broadcast(ScheduleMessage::RangeFinalized(range));
        }
    }

    // a peer at `cap` below ours: its Finalized for [cap, cap + W), at most
    // once per serve interval; Status is only a hint
    fn serve(&mut self, peer: NodeId, cap: u64) {
        let from = cap.max(self.retained_from);
        let due = self
            .cfg
            .schedule
            .first_deadline_after(self.clock.saturating_sub_delta(self.cfg.serve_delay));
        let to = cap
            .saturating_add(self.cfg.serve_window)
            .min(self.log_next)
            .min(due);
        if from >= to {
            return;
        }
        if let Some(last) = self.last_served.get(&peer)
            && *last + self.cfg.serve_interval > self.clock
        {
            return;
        }
        self.last_served.insert(peer, self.clock);
        self.stats.served += 1;
        for run in self.retained_empty.clip(from..to).iter() {
            let range = SlotRange::from_range(run).expect("non-empty");
            self.unicast(
                peer,
                CadenceMessage::Conductor(ScheduleMessage::RangeFinalized(range)),
            );
        }
        let nonempty: Vec<(u64, Metablock)> = self
            .retained
            .range(from..to)
            .map(|(slot, x)| (*slot, x.clone()))
            .collect();
        for (slot, metablock) in nonempty {
            let message = PqSlotMessage {
                slot: Slot(slot),
                message: PqMessage::Finalized(metablock),
            };
            self.unicast(peer, CadenceMessage::Slot(message));
        }
    }

    fn handle_wake(&mut self, slot: u64, wake: Wake) {
        let Some(instance) = self.instance_mut(slot) else {
            return;
        };
        match wake {
            Wake::Deadline => instance.handle_deadline(),
            Wake::Timer(timer) => instance.handle_timer(timer),
        }
    }

    fn next_periodic(&self) -> Timestamp {
        let periodic = self.next_retransmit.min(self.status_due());
        match self.repeats.front() {
            Some((due, ..)) => periodic.min(*due),
            None => periodic,
        }
    }
}

impl Runtime for FixedScheduleRuntime {
    type Message = FixedScheduleWire;
    type LocalIn = (Slot, ChorusDAEvent);
    type LocalOut = ScheduleOutput;

    // the message first, then the gate catches up with `now` (R-9): a halt
    // arriving at D_s lets the gate open s rather than decline it. A
    // message for a slot starting now waits for the open (`keep_early`) or
    // is in the book, which seeds the instance; deadlines are wakes, which
    // this does not fire
    fn receive(&mut self, now: Timestamp, inbound: Inbound<FixedScheduleWire>) {
        self.advance_clock(now);
        let Inbound { sender, message } = inbound;
        match message {
            CadenceMessage::Slot(message) => self.on_slot_message(sender, message),
            CadenceMessage::Conductor(message) => self.on_schedule_message(sender, message),
        }
        self.settle();
    }

    fn poll_msg(&mut self) -> Option<Outbound<FixedScheduleWire>> {
        self.outbox.pop_front()
    }

    fn handle_input(&mut self, now: Timestamp, (slot, event): (Slot, ChorusDAEvent)) {
        self.advance_clock(now);
        self.settle();
        if let Some(instance) = self.instance_mut(slot.get()) {
            instance.handle_input(event);
        }
        self.settle();
    }

    fn poll_output(&mut self) -> Option<ScheduleOutput> {
        self.outputs.pop_front()
    }

    // wakes one at a time, each to quiescence; then the gate and the
    // periodic sends
    fn handle_due(&mut self, now: Timestamp) {
        self.advance_clock(now);
        while let Some((slot, wake)) = self.wakes.pop_due(now) {
            self.handle_wake(slot, wake);
            self.settle();
        }
        // the gate first: a run that grows now goes out once, not also as
        // a retransmission of its shorter self
        self.settle();
        if now >= self.next_retransmit {
            self.retransmit();
            self.next_retransmit = now + self.cfg.retransmit_interval;
        }
        if now >= self.status_due() {
            self.status();
            self.next_status = now + self.cfg.status_interval;
        }
        self.repeat_finalized(now);
        self.settle();
    }

    fn next_due(&self) -> Option<Timestamp> {
        let periodic = self.next_periodic();
        let gate = self.gate.next_alarm();
        Some(
            self.wakes
                .next_due()
                .map_or(periodic, |due| due.min(periodic))
                .min(gate),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(x: u64) -> TimestampDelta {
        TimestampDelta::from_millis(x)
    }

    #[test]
    fn default_concurrency_covers_lead_and_fallback() {
        let q = |delta: u64| QuantumConfig::with_delta(ms(delta));
        // n = 4: k = 2, Λ = (9 + 18 + 5)·50 = 1600, + lead 50 → 17 slots
        assert_eq!(
            ScheduleConfig::default_concurrency(4, &q(50), ms(50), ms(100)).get(),
            17
        );
        // n = 7: k = 3, Λ = 41·50 = 2050, + 50 → 21
        assert_eq!(
            ScheduleConfig::default_concurrency(7, &q(50), ms(50), ms(100)).get(),
            21
        );
        // R-10: a 7Δ view timer: Λ = (9 + 11·3 + 5)·50 = 2350, + 50 → 24
        let mut slow = q(50);
        slow.coda_timeout_deltas = 7;
        assert_eq!(
            ScheduleConfig::default_concurrency(7, &slow, ms(50), ms(100)).get(),
            24
        );
        // exact multiples are not rounded up
        assert_eq!(
            ScheduleConfig::default_concurrency(1, &q(10), ms(0), ms(230)).get(),
            1
        );
        assert_eq!(
            ScheduleConfig::default_concurrency(1, &q(10), ms(10), ms(230)).get(),
            2
        );
    }

    #[test]
    fn validation() {
        let quantum = QuantumConfig::with_delta(ms(50));
        let mut cfg = ScheduleConfig::new(Timestamp::from_millis(100), ms(100), &quantum, 4);
        assert_eq!(cfg.validate(), Ok(()));
        assert!(cfg.serve_window >= 2 * cfg.concurrency.get());
        cfg.serve_window = 2 * cfg.concurrency.get() - 1;
        assert_eq!(
            cfg.validate(),
            Err(ScheduleConfigError::ServeWindowBelowTwiceConcurrency)
        );
        cfg.serve_window = cfg.finalized_retention + 1;
        assert_eq!(
            cfg.validate(),
            Err(ScheduleConfigError::RetentionBelowServeWindow)
        );
        cfg.serve_window = 64;
        cfg.status_interval = TimestampDelta::ZERO;
        assert_eq!(cfg.validate(), Err(ScheduleConfigError::ZeroInterval));
    }
}
