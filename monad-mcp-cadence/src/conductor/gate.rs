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

//! The gate: slots on a schedule fixed from genesis, `D_s = D_0 + s·τ`.
//!
//! A slot `s` opens at the first time at which the time is at least
//! `start(s) = D_s − open_lead`, every smaller slot is open, and every slot
//! `s'` with `s' + B ≤ s` is completed. A slot that is not open when its
//! deadline passes is declined. The rules are `FixedSchedule.md` §2.1 and
//! §2.5 of the formalization; see `docs/fixed-schedule-handoff.md`.

use std::{
    collections::{BTreeSet, VecDeque},
    fmt,
    num::NonZeroU64,
};

use alloy_rlp::{Decodable, Encodable, RlpEncodable};
use thiserror::Error;
use tracing::{info, warn};

use super::{
    super::message::{Outbound, Recipients},
    Conductor, ConductorOutput,
    types::{EpochHandle, NodeId, Slot, Timestamp, TimestampDelta, ValidatorIndex, ValidatorSet},
};

// Unsigned announcement of the sender's local finalization cap. Every slot
// strictly below `cap` has finalized at the sender. This is a simplified
// version of the finalization certificate message
#[derive(Debug, Clone, Copy, PartialEq, Eq, RlpEncodable)]
pub struct CapAdvance {
    pub cap: Slot,
}

// a cap may be Slot::MAX_CAP, past every slot number
impl Decodable for CapAdvance {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let cap = Slot(u64::decode(&mut payload)?);
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(Self { cap })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConductorMessage {
    CapAdvance(CapAdvance),
}

// tag 1 was the deadline agreement; it is not reused
const CAP_ADVANCE_TAG: u8 = 2;

impl Encodable for ConductorMessage {
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        let Self::CapAdvance(message) = self;
        let fields: [&dyn Encodable; 2] = [&CAP_ADVANCE_TAG, message];
        alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
    }

    fn length(&self) -> usize {
        let Self::CapAdvance(message) = self;
        let fields: [&dyn Encodable; 2] = [&CAP_ADVANCE_TAG, message];
        alloy_rlp::list_length::<_, dyn Encodable>(&fields)
    }
}

impl Decodable for ConductorMessage {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let result = match <u8 as Decodable>::decode(&mut payload)? {
            CAP_ADVANCE_TAG => Self::CapAdvance(<CapAdvance as Decodable>::decode(&mut payload)?),
            _ => return Err(alloy_rlp::Error::Custom("unknown ConductorMessage tag")),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(result)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateConfig {
    // `D_0`, the deadline of the first slot. Config field for now; can be
    // moved into a chain parameter in the future.
    genesis_deadline: Timestamp,
    // `τ`
    slot_interval: TimestampDelta,
    // How long before its deadline a slot may open: `start(s) = D_s −
    // open_lead`. At least the proposer's lead, so that chunks find the slot
    // open.
    open_lead: TimestampDelta,
    // `B`: a slot opens only once every slot `B` or more below it is
    // completed. Assumes `open_lead + Λ ≤ B·τ`.
    concurrency: NonZeroU64,
    // Minimum number of slots below a peer's announced cap that are not
    // completed locally before the cap is applied as a jump. Counting missing
    // slots rather than the distance between caps keeps a node that is only
    // finishing one slot from being jumped past it when a backlog of declined
    // slots finalizes in a burst.
    lag_threshold: NonZeroU64,
}

impl GateConfig {
    pub fn new(
        genesis_deadline: Timestamp,
        slot_interval: TimestampDelta,
        open_lead: TimestampDelta,
        concurrency: NonZeroU64,
        lag_threshold: NonZeroU64,
    ) -> Result<Self, ConductorError> {
        if slot_interval == TimestampDelta::ZERO {
            return Err(ConductorError::InvalidConfig(
                "slot_interval must be positive",
            ));
        }

        Ok(Self {
            genesis_deadline,
            slot_interval,
            open_lead,
            concurrency,
            lag_threshold,
        })
    }

    pub fn genesis_deadline(&self) -> Timestamp {
        self.genesis_deadline
    }

    pub fn slot_interval(&self) -> TimestampDelta {
        self.slot_interval
    }

    pub fn open_lead(&self) -> TimestampDelta {
        self.open_lead
    }

    pub fn concurrency(&self) -> NonZeroU64 {
        self.concurrency
    }

    pub fn lag_threshold(&self) -> NonZeroU64 {
        self.lag_threshold
    }

    // `D_s`; None past the timestamp range
    pub fn deadline(&self, slot: Slot) -> Option<Timestamp> {
        self.genesis_deadline
            .checked_add_deltas(self.slot_interval, slot.get())
    }

    // `start(s) = D_s − open_lead`
    pub fn start(&self, slot: Slot) -> Option<Timestamp> {
        let deadline = self.deadline(slot)?;
        Some(deadline.saturating_sub_delta(self.open_lead))
    }

    // The first slot whose start is at or after `now`: slot 0 up to its
    // start. None past the slot range.
    pub fn first_slot_starting_from(&self, now: Timestamp) -> Option<Slot> {
        if self.start(Slot::FIRST)? >= now {
            return Some(Slot::FIRST);
        }
        // now > start(0) ≥ 0, so start(s) ≥ now ⇔ D_0 + s·τ ≥ now + open_lead,
        // and now + open_lead > D_0
        let target = now
            .as_nanos()
            .checked_add(self.open_lead.as_nanos().into())?;
        let behind = target - self.genesis_deadline.as_nanos();
        let slots = behind.div_ceil(self.slot_interval.as_nanos().into());
        Slot::from_u64(u64::try_from(slots).ok()?)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ConductorError {
    #[error("invalid conductor config: {0}")]
    InvalidConfig(&'static str),
    #[error("invalid conductor slot: {0:?}")]
    InvalidSlot(Slot),
    #[error("conductor arithmetic overflow")]
    ArithmeticOverflow,
}

// Tracks completed slots and the finalization cap.
//
// Invariant: every slot strictly below `cap` is completed, and `completed`
// holds exactly the slots at or above `cap` completed out of order.
#[derive(Debug)]
struct CompletionTracker {
    cap: Slot,
    completed: BTreeSet<Slot>,
}

impl CompletionTracker {
    // every slot below `cap` counts as completed
    fn starting_at(cap: Slot) -> Self {
        Self {
            cap,
            completed: BTreeSet::new(),
        }
    }

    fn cap(&self) -> Slot {
        self.cap
    }

    // Number of slots in `[cap, until)` not completed.
    fn missing_below(&self, until: Slot) -> u64 {
        let Some(span) = until.slots_since(self.cap) else {
            return 0;
        };
        span - self.completed.range(..until).count() as u64
    }

    fn is_completed(&self, slot: Slot) -> bool {
        slot < self.cap || self.completed.contains(&slot)
    }

    // Records `slot` completed, returning the new cap when the contiguous
    // completed prefix carried it forward.
    fn advance_on_completion(&mut self, slot: Slot) -> Result<Option<Slot>, ConductorError> {
        // slots up to Slot::MAX may be represented in the cap notation
        assert!(slot <= Slot::MAX);
        if slot < self.cap {
            warn!(
                ?slot,
                cap = ?self.cap,
                "rejecting completed slot below completed cap"
            );
            return Err(ConductorError::InvalidSlot(slot));
        }

        if !self.completed.insert(slot) {
            warn!(?slot, "rejecting duplicate slot completion");
            return Err(ConductorError::InvalidSlot(slot));
        }

        let cap_before = self.cap;
        self.try_advance_cap()?;
        Ok((self.cap > cap_before).then_some(self.cap))
    }

    // Moves the cap forward unconditionally, discarding the out-of-order
    // completions the jump subsumes. Retained completions can carry the
    // returned cap past `cap`.
    fn jump_to(&mut self, cap: Slot) -> Result<Slot, ConductorError> {
        // the only caller jumps on a peer cap with `lag_threshold` slots missing below
        assert!(cap > self.cap, "jump target must be above the local cap");

        self.cap = cap;
        self.completed = self.completed.split_off(&cap);
        self.try_advance_cap()?;
        Ok(self.cap)
    }

    fn try_advance_cap(&mut self) -> Result<(), ConductorError> {
        while self.completed.remove(&self.cap) {
            self.cap = self
                .cap
                .checked_next()
                .ok_or(ConductorError::ArithmeticOverflow)?;
        }

        Ok(())
    }
}

pub struct GateConductor {
    config: GateConfig,
    epoch_handle: EpochHandle,

    // Exclusive: every slot below is opened, or was completed before the
    // gate reached it.
    next_open: Slot,
    // Exclusive: every slot below has had its deadline processed.
    next_deadline: Slot,
    completion_tracker: CompletionTracker,
    // the one alarm asked for and not yet fired
    alarm: Option<Timestamp>,

    outputs: VecDeque<ConductorOutput<Self>>,
}

impl fmt::Debug for GateConductor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GateConductor")
            .field("config", &self.config)
            .field("next_open", &self.next_open)
            .field("next_deadline", &self.next_deadline)
            .field("completion_tracker", &self.completion_tracker)
            .finish_non_exhaustive()
    }
}

impl GateConductor {
    // Nothing is open at genesis; the first alarm is at the start of slot 0.
    pub fn genesis(config: GateConfig, epoch_handle: EpochHandle) -> Self {
        Self::resume(config, epoch_handle, Slot::FIRST)
    }

    // A gate that starts at `first_slot`: every slot below counts as
    // completed, as after a `CapAdvance` jump to `first_slot`, and is closed
    // without finalizing locally. Nothing is open; the first alarm is at the
    // start of `first_slot`.
    //
    // A node that starts late starts at the first slot that starts at or
    // after the present (`GateConfig::first_slot_starting_from`), and the
    // slots before it are left to catch-up. This stands in until a chain
    // certificate or persisted state says where a restarted validator
    // resumes: without either, the slots below `first_slot` are never in its
    // log, and it casts no decline vote for them.
    pub fn resume(config: GateConfig, epoch_handle: EpochHandle, first_slot: Slot) -> Self {
        let mut conductor = Self {
            config,
            epoch_handle,
            next_open: first_slot,
            next_deadline: first_slot,
            completion_tracker: CompletionTracker::starting_at(first_slot),
            alarm: None,
            outputs: Default::default(),
        };
        if first_slot > Slot::FIRST {
            let cap = first_slot;
            conductor
                .outputs
                .push_back(ConductorOutput::CloseSlots { cap });
        }
        conductor.schedule_alarm();
        conductor
    }

    pub fn config(&self) -> &GateConfig {
        &self.config
    }

    pub fn completed_cap(&self) -> Slot {
        self.completion_tracker.cap()
    }

    pub fn next_open(&self) -> Slot {
        self.next_open
    }

    // opened slots not completed; at most `B`
    pub fn open_slot_count(&self) -> u64 {
        let cap = self.completion_tracker.cap();
        let tracked = self.next_open.slots_since(cap).unwrap_or(0);
        let completed = self.completion_tracker.completed.range(..self.next_open);
        tracked - completed.count() as u64
    }

    // `cap + B > s`: every slot `s'` with `s' + B ≤ s` is completed
    fn gate_admits(&self, slot: Slot) -> bool {
        let cap = self.completion_tracker.cap().get();
        cap.saturating_add(self.config.concurrency.get()) > slot.get()
    }

    // Opens what the gate admits, then declines the unopened slots whose
    // deadline passed. Opening comes first, so a slot whose start and
    // deadline coincide with `now` opens.
    fn step(&mut self, now: Timestamp) {
        while self.gate_admits(self.next_open)
            && let Some(start) = self.config.start(self.next_open)
            && start <= now
        {
            let slot = self.next_open;
            // a slot completed while declined, or below a jumped cap: it is
            // participated in, completed and abandoned in one step that
            // sends nothing
            if !self.completion_tracker.is_completed(slot) {
                let deadline = self.config.deadline(slot).expect("start is in range");
                self.outputs
                    .push_back(ConductorOutput::OpenSlot { slot, deadline });
            }
            let Some(next) = slot.checked_next() else {
                break;
            };
            self.next_open = next;
        }

        while let Some(deadline) = self.config.deadline(self.next_deadline)
            && deadline <= now
        {
            let slot = self.next_deadline;
            if slot >= self.next_open && !self.completion_tracker.is_completed(slot) {
                self.outputs
                    .push_back(ConductorOutput::DeclineSlot { slot, deadline });
            }
            let Some(next) = slot.checked_next() else {
                break;
            };
            self.next_deadline = next;
        }

        self.schedule_alarm();
    }

    // The earliest of the next deadline and, if the gate waits on time only,
    // the next start.
    fn schedule_alarm(&mut self) {
        let deadline = self.config.deadline(self.next_deadline);
        let start = self
            .gate_admits(self.next_open)
            .then(|| self.config.start(self.next_open))
            .flatten();
        let at = match (deadline, start) {
            (Some(deadline), Some(start)) => Some(deadline.min(start)),
            (deadline, start) => deadline.or(start),
        };

        let Some(at) = at else {
            return;
        };
        if self.alarm.is_some_and(|alarm| alarm <= at) {
            return;
        }
        self.alarm = Some(at);
        self.outputs
            .push_back(ConductorOutput::ScheduleAlarm(at, ()));
    }

    fn handle_slot_completed(&mut self, at: Timestamp, slot: Slot) -> Result<(), ConductorError> {
        if let Some(cap) = self.completion_tracker.advance_on_completion(slot)? {
            self.outputs.push_back(ConductorOutput::CloseSlots { cap });
            self.announce_cap(cap);
        }

        self.step(at);
        Ok(())
    }

    // The announcement goes to the validators of the last slot below the cap.
    fn announce_cap(&mut self, cap: Slot) {
        use monad_mcp_common::spec::ValidatorData as _;

        let Some(last) = cap.checked_sub(1) else {
            return;
        };
        let Ok(validators) = self.epoch_handle.validators_at(last) else {
            return;
        };
        let everyone = ValidatorSet::full(validators.len());
        let outbound = Outbound {
            to: Recipients::Validators(last, everyone),
            message: ConductorMessage::CapAdvance(CapAdvance { cap }),
            qos: Default::default(),
        };
        self.outputs.push_back(ConductorOutput::Send(outbound));
    }

    fn validator_at(&self, slot: Slot, node_id: &NodeId) -> Option<ValidatorIndex> {
        use monad_mcp_common::spec::ValidatorData as _;

        let validators = self.epoch_handle.validators_at(slot).ok()?;
        validators.index_of(node_id)
    }

    // A peer cap below which at least `lag_threshold` slots are not completed
    // locally is trusted as a certificate: the slots it skips close without
    // ever finalizing locally. This will be converted to
    // handle_chain_certificate after proper chain certificate implementation
    fn handle_cap_advance(&mut self, at: Timestamp, cap: Slot) -> Result<(), ConductorError> {
        let local_cap = self.completion_tracker.cap();
        if self.completion_tracker.missing_below(cap) < self.config.lag_threshold().get() {
            return Ok(());
        }

        let cap = self.completion_tracker.jump_to(cap)?;
        info!(?local_cap, new_cap = ?cap, "jumped the finalization cap on a peer cap advance");
        self.outputs.push_back(ConductorOutput::CloseSlots { cap });

        self.next_open = self.next_open.max(cap);
        self.next_deadline = self.next_deadline.max(cap);
        self.step(at);
        Ok(())
    }

    // The author of a cap announcement is a validator of the last slot below
    // the cap.
    fn handle_cap_advance_msg(
        &mut self,
        at: Timestamp,
        sender: NodeId,
        cap: Slot,
    ) -> Result<(), ConductorError> {
        let Some(last) = cap.checked_sub(1) else {
            return Ok(());
        };
        if self.validator_at(last, &sender).is_none() {
            return Ok(());
        }
        self.handle_cap_advance(at, cap)
    }
}

impl Conductor for GateConductor {
    type Alarm = ();
    type Message = ConductorMessage;

    // B + lag_threshold: correct validators open only below their cap + B,
    // and a validator whose cap lags by lag_threshold jumps
    fn materialize_horizon(&self) -> Option<u64> {
        let config = &self.config;
        Some(
            config
                .concurrency
                .get()
                .saturating_add(config.lag_threshold.get()),
        )
    }

    fn handle_message(&mut self, at: Timestamp, sender: NodeId, message: Self::Message) {
        let ConductorMessage::CapAdvance(CapAdvance { cap }) = message;
        if let Err(error) = self.handle_cap_advance_msg(at, sender, cap) {
            warn!(%error, ?sender, "failed to handle conductor message");
        }
    }

    fn handle_alarm(&mut self, at: Timestamp, (): ()) {
        if self.alarm.is_some_and(|alarm| alarm <= at) {
            self.alarm = None;
        }
        self.step(at);
    }

    fn handle_slot_finalization(&mut self, at: Timestamp, slot: Slot) {
        if let Err(error) = self.handle_slot_completed(at, slot) {
            warn!(%error, ?slot, ?at, "failed to handle slot finalization");
        }
    }

    fn poll(&mut self) -> Option<ConductorOutput<Self>> {
        self.outputs.pop_front()
    }
}

#[cfg(test)]
mod tests {
    use super::{super::super::test_utils::epoch_handle, *};

    const GENESIS_DEADLINE: Timestamp = Timestamp::from_nanos(100);
    const SLOT_INTERVAL: TimestampDelta = TimestampDelta::from_nanos(10);
    // start(s) = D_s − 25, so slot s opens two and a half slots early
    const OPEN_LEAD: TimestampDelta = TimestampDelta::from_nanos(25);
    const CONCURRENCY: NonZeroU64 = NonZeroU64::new(4).unwrap();
    const LAG_THRESHOLD: NonZeroU64 = NonZeroU64::new(10).unwrap();

    fn config() -> GateConfig {
        GateConfig::new(
            GENESIS_DEADLINE,
            SLOT_INTERVAL,
            OPEN_LEAD,
            CONCURRENCY,
            LAG_THRESHOLD,
        )
        .unwrap()
    }

    fn conductor() -> GateConductor {
        GateConductor::genesis(config(), epoch_handle(4, 1))
    }

    fn at(nanos: u128) -> Timestamp {
        Timestamp::from_nanos(nanos)
    }

    fn deadline(slot: u64) -> Timestamp {
        config().deadline(Slot(slot)).unwrap()
    }

    fn drain(conductor: &mut GateConductor) -> Vec<ConductorOutput<GateConductor>> {
        std::iter::from_fn(|| conductor.poll()).collect()
    }

    fn alarm(conductor: &mut GateConductor, nanos: u128) -> Vec<ConductorOutput<GateConductor>> {
        conductor.handle_alarm(at(nanos), ());
        drain(conductor)
    }

    fn finalize(
        conductor: &mut GateConductor,
        slot: u64,
        nanos: u128,
    ) -> Vec<ConductorOutput<GateConductor>> {
        conductor.handle_slot_finalization(at(nanos), Slot(slot));
        drain(conductor)
    }

    fn cap_advance(
        conductor: &mut GateConductor,
        cap: u64,
        nanos: u128,
    ) -> Vec<ConductorOutput<GateConductor>> {
        let message = ConductorMessage::CapAdvance(CapAdvance { cap: Slot(cap) });
        conductor.handle_message(at(nanos), NodeId::dummy(1), message);
        drain(conductor)
    }

    fn opened(outputs: &[ConductorOutput<GateConductor>]) -> Vec<u64> {
        let opened = outputs.iter().filter_map(|output| match output {
            ConductorOutput::OpenSlot { slot, deadline: d } => {
                assert_eq!(*d, deadline(slot.get()));
                Some(slot.get())
            }
            _ => None,
        });
        opened.collect()
    }

    fn declined(outputs: &[ConductorOutput<GateConductor>]) -> Vec<u64> {
        let declined = outputs.iter().filter_map(|output| match output {
            ConductorOutput::DeclineSlot { slot, deadline: d } => {
                assert_eq!(*d, deadline(slot.get()));
                Some(slot.get())
            }
            _ => None,
        });
        declined.collect()
    }

    fn alarms(outputs: &[ConductorOutput<GateConductor>]) -> Vec<Timestamp> {
        let alarms = outputs.iter().filter_map(|output| match output {
            ConductorOutput::ScheduleAlarm(at, ()) => Some(*at),
            _ => None,
        });
        alarms.collect()
    }

    fn closed_caps(outputs: &[ConductorOutput<GateConductor>]) -> Vec<Slot> {
        let caps = outputs.iter().filter_map(|output| match output {
            ConductorOutput::CloseSlots { cap } => Some(*cap),
            _ => None,
        });
        caps.collect()
    }

    fn announced_caps(outputs: &[ConductorOutput<GateConductor>]) -> Vec<Slot> {
        let caps = outputs.iter().filter_map(|output| match output {
            ConductorOutput::Send(Outbound {
                message: ConductorMessage::CapAdvance(CapAdvance { cap }),
                ..
            }) => Some(*cap),
            _ => None,
        });
        caps.collect()
    }

    #[test]
    fn a_cap_advance_carries_the_max_cap() {
        let cap = CapAdvance { cap: Slot::MAX_CAP };
        let decoded = alloy_rlp::decode_exact::<CapAdvance>(alloy_rlp::encode(cap));
        assert_eq!(decoded.ok(), Some(cap));
    }

    #[test]
    fn config_rejects_a_zero_slot_interval() {
        let config = GateConfig::new(
            GENESIS_DEADLINE,
            TimestampDelta::ZERO,
            OPEN_LEAD,
            CONCURRENCY,
            LAG_THRESHOLD,
        );
        assert!(config.is_err());
    }

    #[test]
    fn the_schedule_is_fixed_from_genesis() {
        let config = config();
        assert_eq!(config.deadline(Slot(0)), Some(at(100)));
        assert_eq!(config.deadline(Slot(7)), Some(at(170)));
        assert_eq!(config.start(Slot(7)), Some(at(145)));
        // a start before the epoch of the clock saturates
        let early = GateConfig::new(at(10), SLOT_INTERVAL, OPEN_LEAD, CONCURRENCY, LAG_THRESHOLD);
        assert_eq!(early.unwrap().start(Slot(0)), Some(Timestamp::GENESIS));
    }

    #[test]
    fn completion_tracker_advances_cap_through_contiguous_prefix() {
        let mut tracker = CompletionTracker::starting_at(Slot::FIRST);

        assert_eq!(tracker.advance_on_completion(Slot(1)).unwrap(), None);
        assert_eq!(tracker.cap(), Slot(0));
        assert!(tracker.is_completed(Slot(1)));
        assert!(!tracker.is_completed(Slot(0)));

        assert_eq!(
            tracker.advance_on_completion(Slot(0)).unwrap(),
            Some(Slot(2))
        );
        assert_eq!(tracker.cap(), Slot(2));
        assert!(tracker.is_completed(Slot(0)));
    }

    #[test]
    fn completion_tracker_rejects_invalid_completions() {
        let mut tracker = CompletionTracker::starting_at(Slot::FIRST);

        tracker.advance_on_completion(Slot(0)).unwrap();
        // Below the cap.
        assert!(matches!(
            tracker.advance_on_completion(Slot(0)),
            Err(ConductorError::InvalidSlot(Slot(0)))
        ));
        // Duplicate above the cap.
        tracker.advance_on_completion(Slot(5)).unwrap();
        assert!(matches!(
            tracker.advance_on_completion(Slot(5)),
            Err(ConductorError::InvalidSlot(Slot(5)))
        ));
        assert_eq!(tracker.cap(), Slot(1));
    }

    #[test]
    fn genesis_asks_for_an_alarm_at_the_start_of_the_first_slot() {
        let mut conductor = conductor();
        let outputs = drain(&mut conductor);
        assert_eq!(alarms(&outputs), [at(75)]);
        assert!(opened(&outputs).is_empty());
    }

    #[test]
    fn a_slot_opens_at_its_start() {
        let mut conductor = conductor();
        drain(&mut conductor);

        // start(0) = 75, start(1) = 85
        let outputs = alarm(&mut conductor, 74);
        assert!(opened(&outputs).is_empty());
        let outputs = alarm(&mut conductor, 75);
        assert_eq!(opened(&outputs), [0]);
        assert_eq!(alarms(&outputs), [at(85)]);
        let outputs = alarm(&mut conductor, 85);
        assert_eq!(opened(&outputs), [1]);

        // a late alarm opens every slot whose start passed, in order
        let outputs = alarm(&mut conductor, 100);
        assert_eq!(opened(&outputs), [2]);
        assert_eq!(conductor.next_open(), Slot(3));
        assert!(declined(&outputs).is_empty());
    }

    #[test]
    fn the_gate_never_opens_more_than_b_uncompleted_slots() {
        let mut conductor = conductor();
        drain(&mut conductor);

        let outputs = alarm(&mut conductor, 135);
        // slots 0..4 open; slot 4 waits for slot 0 although start(4) = 115
        assert_eq!(opened(&outputs), [0, 1, 2, 3]);
        assert_eq!(conductor.open_slot_count(), 4);

        // completing slot 1 out of order does not move the gate
        let outputs = finalize(&mut conductor, 1, 136);
        assert!(opened(&outputs).is_empty());
        assert_eq!(conductor.open_slot_count(), 3);

        // completing slot 0 completes 0 and 1, so slots 4 and 5 open
        let outputs = finalize(&mut conductor, 0, 137);
        assert_eq!(opened(&outputs), [4, 5]);
        assert_eq!(conductor.open_slot_count(), 4);
    }

    #[test]
    fn an_unopened_slot_is_declined_at_its_deadline() {
        let mut conductor = conductor();
        drain(&mut conductor);

        // slots 0..4 opened; slot 4 is blocked on completion and slot 0's
        // deadline is the runtime's
        let outputs = alarm(&mut conductor, 135);
        assert_eq!(opened(&outputs), [0, 1, 2, 3]);
        assert!(declined(&outputs).is_empty());
        // the gate is blocked on completion, so only deadlines wake it
        assert_eq!(alarms(&outputs), [at(140)]);

        let outputs = alarm(&mut conductor, 140);
        assert_eq!(declined(&outputs), [4]);
        let outputs = alarm(&mut conductor, 165);
        assert_eq!(declined(&outputs), [5, 6]);
        assert_eq!(alarms(&outputs), [at(170)]);

        // a declined slot is still opened once the gate reaches it
        let outputs = finalize(&mut conductor, 0, 166);
        assert_eq!(opened(&outputs), [4]);
        assert!(declined(&outputs).is_empty());
    }

    #[test]
    fn a_slot_whose_start_and_deadline_coincide_opens_rather_than_declines() {
        let config = GateConfig::new(
            GENESIS_DEADLINE,
            SLOT_INTERVAL,
            TimestampDelta::ZERO,
            CONCURRENCY,
            LAG_THRESHOLD,
        )
        .unwrap();
        let mut conductor = GateConductor::genesis(config, epoch_handle(4, 1));
        drain(&mut conductor);

        let outputs = alarm(&mut conductor, 100);
        assert_eq!(opened(&outputs), [0]);
        assert!(declined(&outputs).is_empty());
    }

    #[test]
    fn a_slot_completed_before_the_gate_reaches_it_is_skipped() {
        let mut conductor = conductor();
        drain(&mut conductor);

        let _ = alarm(&mut conductor, 145);
        // slot 4 declined at 140 and finalized empty while declined
        let outputs = finalize(&mut conductor, 4, 146);
        assert!(opened(&outputs).is_empty());
        assert!(closed_caps(&outputs).is_empty());

        // the gate passes slot 4 without opening it; slot 5 waits for slot 1
        let outputs = finalize(&mut conductor, 0, 147);
        assert!(opened(&outputs).is_empty());
        assert_eq!(conductor.next_open(), Slot(5));
        assert_eq!(conductor.open_slot_count(), 3);

        let outputs = finalize(&mut conductor, 1, 148);
        assert_eq!(opened(&outputs), [5]);
        assert_eq!(conductor.open_slot_count(), 3);
    }

    #[test]
    fn completions_close_and_announce_the_cap() {
        let mut conductor = conductor();
        drain(&mut conductor);
        let _ = alarm(&mut conductor, 100);

        let outputs = finalize(&mut conductor, 1, 120);
        assert!(closed_caps(&outputs).is_empty());
        assert!(announced_caps(&outputs).is_empty());

        let outputs = finalize(&mut conductor, 0, 121);
        assert_eq!(closed_caps(&outputs), [Slot(2)]);
        assert_eq!(announced_caps(&outputs), [Slot(2)]);

        // a duplicate changes nothing
        assert!(finalize(&mut conductor, 0, 122).is_empty());
        assert_eq!(conductor.completed_cap(), Slot(2));
    }

    #[test]
    fn a_cap_advance_below_the_lag_threshold_is_ignored() {
        let mut conductor = conductor();
        drain(&mut conductor);

        assert!(cap_advance(&mut conductor, LAG_THRESHOLD.get() - 1, 50).is_empty());
        assert_eq!(conductor.completed_cap(), Slot(0));
    }

    // a node finishing one slot while the slots after it completed is not
    // jumped past it, however far the peer cap is ahead
    #[test]
    fn a_cap_advance_counts_missing_slots_not_distance() {
        let mut conductor = conductor();
        drain(&mut conductor);
        // at 300 every deadline up to slot 20 has passed: 0..4 open, the rest declined
        let _ = alarm(&mut conductor, 300);
        for slot in 1..=LAG_THRESHOLD.get() + 1 {
            let _ = finalize(&mut conductor, slot, 300);
        }
        assert_eq!(conductor.completed_cap(), Slot(0));

        let peer_cap = LAG_THRESHOLD.get() + 2;
        assert!(closed_caps(&cap_advance(&mut conductor, peer_cap, 301)).is_empty());
        assert_eq!(conductor.completed_cap(), Slot(0));
    }

    #[test]
    fn a_jump_moves_the_gate_and_the_deadlines_to_the_cap() {
        let mut conductor = conductor();
        drain(&mut conductor);
        // slots 0..4 open, 4..7 declined
        let _ = alarm(&mut conductor, 165);
        let _ = finalize(&mut conductor, 12, 166);

        // at 300, every deadline up to slot 20 has passed
        let outputs = cap_advance(&mut conductor, 10, 300);

        // slot 12 was completed, so the gate opens 10, 11, 13 and stops at
        // cap + B = 14
        assert_eq!(closed_caps(&outputs), [Slot(10)]);
        // a jump is not a local finalization, so it announces nothing
        assert!(announced_caps(&outputs).is_empty());
        assert_eq!(opened(&outputs), [10, 11, 13]);
        // slots 7..10 are below the cap and never declined
        assert_eq!(declined(&outputs), (14..=20).collect::<Vec<_>>());
        assert_eq!(conductor.next_open(), Slot(14));
    }

    #[test]
    fn the_first_slot_starting_from_a_time() {
        let config = config();
        // start(0) = 75, start(s) = 75 + 10·s
        assert_eq!(config.first_slot_starting_from(at(0)), Some(Slot(0)));
        assert_eq!(config.first_slot_starting_from(at(75)), Some(Slot(0)));
        assert_eq!(config.first_slot_starting_from(at(76)), Some(Slot(1)));
        assert_eq!(config.first_slot_starting_from(at(85)), Some(Slot(1)));
        assert_eq!(
            config.first_slot_starting_from(at(86_400)),
            Some(Slot(8633))
        );
        // a start that saturates at the epoch of the clock
        let early = GateConfig::new(at(10), SLOT_INTERVAL, OPEN_LEAD, CONCURRENCY, LAG_THRESHOLD);
        let early = early.unwrap();
        assert_eq!(early.first_slot_starting_from(at(0)), Some(Slot(0)));
        // start(1) = 0, start(2) = 5
        assert_eq!(early.first_slot_starting_from(at(1)), Some(Slot(2)));
        for nanos in [0, 1, 76, 86_400] {
            let slot = config.first_slot_starting_from(at(nanos)).unwrap();
            assert!(config.start(slot).unwrap() >= at(nanos));
            if let Some(before) = slot.checked_sub(1) {
                assert!(config.start(before).unwrap() < at(nanos));
            }
        }
    }

    #[test]
    fn a_late_start_resumes_at_the_present() {
        // a day of slots after genesis
        let now = 86_400;
        let first = config().first_slot_starting_from(at(now)).unwrap();
        let mut conductor = GateConductor::resume(config(), epoch_handle(4, 1), first);

        // the slots before are closed as by a jump, and nothing is declined
        let outputs = drain(&mut conductor);
        assert_eq!(closed_caps(&outputs), [first]);
        assert!(announced_caps(&outputs).is_empty());
        assert_eq!(alarms(&outputs), [config().start(first).unwrap()]);
        let outputs = alarm(&mut conductor, now);
        assert!(opened(&outputs).is_empty());
        assert!(declined(&outputs).is_empty());
        assert_eq!(conductor.completed_cap(), first);

        // the gate goes on from there
        let start = config().start(first).unwrap().as_nanos();
        let outputs = alarm(&mut conductor, start);
        assert_eq!(opened(&outputs), [first.get()]);
        let outputs = finalize(&mut conductor, first.get(), start + 1);
        assert_eq!(closed_caps(&outputs), [Slot(first.get() + 1)]);

        // a peer cap far ahead still jumps it
        let target = first.get() + 1 + LAG_THRESHOLD.get();
        let outputs = cap_advance(&mut conductor, target, start + 2);
        assert_eq!(closed_caps(&outputs), [Slot(target)]);
    }

    #[test]
    fn resuming_at_the_first_slot_is_genesis() {
        let mut resumed = GateConductor::resume(config(), epoch_handle(4, 1), Slot::FIRST);
        let outputs = drain(&mut resumed);
        assert!(closed_caps(&outputs).is_empty());
        assert_eq!(alarms(&outputs), [at(75)]);
    }
}
