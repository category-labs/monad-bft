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

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt,
    num::NonZeroU64,
    sync::Arc,
};

use alloy_rlp::{Decodable, Encodable, RlpEncodable};
use thiserror::Error;
use tracing::{info, warn};

pub mod acs;
pub mod deadline_agreement;
pub mod dummy;

use acs::{Acs, DeadlineProposal, WindowDecision};
use deadline_agreement::AgreementOutput;
pub use deadline_agreement::{DeadlineAgreementManager, DeadlineAgreementMessage};

use super::{
    message::{Outbound, SlotRecipients},
    types::{
        self, NodeId, Slot, Timestamp, TimestampDelta, ValidatorData, ValidatorIndex, WindowId,
    },
};

pub trait Conductor
where
    Self: Sized,
{
    type Alarm;
    type Message;

    fn handle_message(&mut self, at: Timestamp, sender: NodeId, message: Self::Message);
    fn handle_alarm(&mut self, at: Timestamp, alarm: Self::Alarm);
    fn handle_slot_finalization(&mut self, at: Timestamp, slot: Slot);

    fn poll(&mut self) -> Option<ConductorOutput<Self>>;
}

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
pub enum ConductorMessage<M> {
    DeadlineAgreement(DeadlineAgreementMessage<M>),
    CapAdvance(CapAdvance),
}

impl<M> Encodable for ConductorMessage<M>
where
    M: Encodable,
{
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        match self {
            Self::DeadlineAgreement(message) => {
                let fields: [&dyn Encodable; 2] = [&1u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::CapAdvance(message) => {
                let fields: [&dyn Encodable; 2] = [&2u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
        }
    }

    fn length(&self) -> usize {
        match self {
            Self::DeadlineAgreement(message) => {
                let fields: [&dyn Encodable; 2] = [&1u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::CapAdvance(message) => {
                let fields: [&dyn Encodable; 2] = [&2u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
        }
    }
}

impl<M> Decodable for ConductorMessage<M>
where
    M: Decodable,
{
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let result = match <u8 as Decodable>::decode(&mut payload)? {
            1 => Self::DeadlineAgreement(<DeadlineAgreementMessage<M> as Decodable>::decode(
                &mut payload,
            )?),
            2 => Self::CapAdvance(<CapAdvance as Decodable>::decode(&mut payload)?),
            _ => return Err(alloy_rlp::Error::Custom("unknown ConductorMessage tag")),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(result)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConductorAlarm<T> {
    // A timer of the ACS instance agreeing on `window`.
    Acs { window: WindowId, timer: T },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConductorOutput<C>
where
    C: Conductor,
{
    Send(Outbound<C::Message>),
    ScheduleAlarm(Timestamp, C::Alarm),

    // Open a batch of slots each with its deadline.
    // Invariant: the slots must be contiguous.
    OpenSlots(BTreeMap<Slot, Timestamp>),

    // Close all slots strictly earlier than the cap.
    CloseSlots { cap: Slot },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConductorConfig {
    slots_per_window: NonZeroU64,
    sync_boundary_slots: NonZeroU64,
    slot_interval: TimestampDelta,
    // Deadline of the first slot at genesis. Config field for now; can be
    // moved into a chain parameter in the future.
    genesis_deadline: Timestamp,
    // Minimum distance a peer's announced cap must be ahead of the local cap
    // before it is applied as a jump.
    lag_threshold: NonZeroU64,
    // Message delay bound.
    delta: TimestampDelta,
    // How often a pending submission is broadcast again.
    submission_retransmit_interval: TimestampDelta,
    // How often an overdue validator without a pending submission asks peers
    // for their newest window certificate.
    window_cert_request_interval: TimestampDelta,
}

impl ConductorConfig {
    // The two intervals default to 2 and 4 `delta`.
    pub fn new(
        slots_per_window: NonZeroU64,
        sync_boundary_slots: NonZeroU64,
        slot_interval: TimestampDelta,
        genesis_deadline: Timestamp,
        lag_threshold: NonZeroU64,
        delta: TimestampDelta,
    ) -> Result<Self, ConductorError> {
        if sync_boundary_slots > slots_per_window {
            return Err(ConductorError::InvalidConfig(
                "sync_boundary_slots must not exceed slots_per_window",
            ));
        }
        if delta == TimestampDelta::ZERO {
            return Err(ConductorError::InvalidConfig("delta must be positive"));
        }

        let config = Self {
            slots_per_window,
            sync_boundary_slots,
            slot_interval,
            genesis_deadline,
            lag_threshold,
            delta,
            submission_retransmit_interval: delta
                .checked_mul(2)
                .ok_or(ConductorError::ArithmeticOverflow)?,
            window_cert_request_interval: delta
                .checked_mul(4)
                .ok_or(ConductorError::ArithmeticOverflow)?,
        };

        Ok(config)
    }

    pub fn with_submission_retransmit_interval(
        mut self,
        interval: TimestampDelta,
    ) -> Result<Self, ConductorError> {
        if interval == TimestampDelta::ZERO {
            return Err(ConductorError::InvalidConfig(
                "submission_retransmit_interval must be positive",
            ));
        }
        self.submission_retransmit_interval = interval;
        Ok(self)
    }

    pub fn with_window_cert_request_interval(
        mut self,
        interval: TimestampDelta,
    ) -> Result<Self, ConductorError> {
        if interval == TimestampDelta::ZERO {
            return Err(ConductorError::InvalidConfig(
                "window_cert_request_interval must be positive",
            ));
        }
        self.window_cert_request_interval = interval;
        Ok(self)
    }

    pub fn slots_per_window(&self) -> NonZeroU64 {
        self.slots_per_window
    }

    pub fn sync_boundary_slots(&self) -> NonZeroU64 {
        self.sync_boundary_slots
    }

    pub fn slot_interval(&self) -> TimestampDelta {
        self.slot_interval
    }

    pub fn genesis_deadline(&self) -> Timestamp {
        self.genesis_deadline
    }

    pub fn lag_threshold(&self) -> NonZeroU64 {
        self.lag_threshold
    }

    pub fn delta(&self) -> TimestampDelta {
        self.delta
    }

    pub fn submission_retransmit_interval(&self) -> TimestampDelta {
        self.submission_retransmit_interval
    }

    pub fn window_cert_request_interval(&self) -> TimestampDelta {
        self.window_cert_request_interval
    }

    pub fn first_slot(&self, window: WindowId) -> Result<Slot, ConductorError> {
        window
            .get()
            .checked_mul(self.slots_per_window().get())
            .map(Slot)
            .ok_or(ConductorError::ArithmeticOverflow)
    }

    pub fn window_of(&self, slot: Slot) -> Result<WindowId, ConductorError> {
        Ok(WindowId(slot.get() / self.slots_per_window()))
    }

    pub fn sync_boundary_slot(&self, window: WindowId) -> Result<Slot, ConductorError> {
        let first = self.first_slot(window)?;
        first
            .checked_add(self.sync_boundary_slots().get() - 1)
            .ok_or(ConductorError::ArithmeticOverflow)
    }

    // Distance between the first deadlines of two on-time windows.
    pub fn window_length(&self) -> Result<TimestampDelta, ConductorError> {
        self.slot_interval
            .checked_mul(self.slots_per_window.get())
            .ok_or(ConductorError::ArithmeticOverflow)
    }

    pub fn natural_first_slot_deadline(
        &self,
        window: WindowId,
    ) -> Result<Timestamp, ConductorError> {
        let first_slot = self.first_slot(window)?;
        self.genesis_deadline
            .checked_add_deltas(self.slot_interval(), first_slot.get())
            .ok_or(ConductorError::ArithmeticOverflow)
    }

    fn deadline_for_slot(
        &self,
        window: WindowId,
        first_deadline: Timestamp,
        slot: Slot,
    ) -> Result<Timestamp, ConductorError> {
        let next_window = window
            .checked_next()
            .ok_or(ConductorError::ArithmeticOverflow)?;
        let slot_start = self.first_slot(window)?;
        let slot_end = self.first_slot(next_window)?;

        if slot < slot_start || slot >= slot_end {
            return Err(ConductorError::InvalidSlot(slot));
        }

        let offset = slot
            .slots_since(slot_start)
            .ok_or(ConductorError::ArithmeticOverflow)?;
        first_deadline
            .checked_add_deltas(self.slot_interval, offset)
            .ok_or(ConductorError::ArithmeticOverflow)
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
    #[error("slot {slot:?} is not open; open slot cap is {open_slot_cap:?}")]
    SlotNotOpen { slot: Slot, open_slot_cap: Slot },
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
    fn new() -> Self {
        Self {
            cap: Slot::FIRST,
            completed: BTreeSet::new(),
        }
    }

    fn cap(&self) -> Slot {
        self.cap
    }

    // Number of slots in `[cap, open_slot_cap)` not yet completed.
    fn open_slot_count(&self, open_slot_cap: Slot) -> Result<u64, ConductorError> {
        open_slot_cap
            .slots_since(self.cap)
            .and_then(|tracked| tracked.checked_sub(self.completed.len() as u64))
            .ok_or(ConductorError::ArithmeticOverflow)
    }

    // Records `slot` completed, returning the new cap when the contiguous
    // completed prefix carried it forward.
    fn advance_on_completion(&mut self, slot: Slot) -> Result<Option<Slot>, ConductorError> {
        // slots up to u64::MAX - 1 may be represented in the cap notation
        assert!(slot.get() <= u64::MAX - 1);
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
        // the only caller jumps on a peer cap at least `lag_threshold` ahead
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

pub struct CadenceConductor<A>
where
    A: Acs<Input = DeadlineProposal>,
{
    config: ConductorConfig,
    // todo: one table for each epoch
    validator_data: Arc<ValidatorData>,
    deadline_agreement_manager: DeadlineAgreementManager<A>,
    // Exclusive: every window strictly below the cap is open.
    open_window_cap: WindowId,
    // First deadline of the newest opened window, the `prev_deadline` of the
    // next proposal.
    newest_first_deadline: Timestamp,

    completion_tracker: CompletionTracker,

    outputs: VecDeque<ConductorOutput<Self>>,
}

impl<A> fmt::Debug for CadenceConductor<A>
where
    A: Acs<Input = DeadlineProposal>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CadenceConductor")
            .field("config", &self.config)
            .field("open_window_cap", &self.open_window_cap)
            .field("completion_tracker", &self.completion_tracker)
            .finish_non_exhaustive()
    }
}

impl<A> CadenceConductor<A>
where
    A: Acs<Input = DeadlineProposal>,
{
    pub fn genesis(
        config: ConductorConfig,
        validator_data: Arc<ValidatorData>,
        context: A::Context,
    ) -> Result<Self, ConductorError> {
        let genesis_deadline = config.genesis_deadline();
        let mut conductor = Self {
            config,
            validator_data,
            deadline_agreement_manager: DeadlineAgreementManager::<A>::new(context),
            open_window_cap: WindowId::FIRST,
            newest_first_deadline: genesis_deadline,
            completion_tracker: CompletionTracker::new(),
            outputs: VecDeque::new(),
        };

        conductor.open_window(genesis_deadline)?;

        Ok(conductor)
    }

    pub fn config(&self) -> ConductorConfig {
        self.config.clone()
    }

    pub fn open_window_cap(&self) -> WindowId {
        self.open_window_cap
    }

    pub fn completed_cap(&self) -> Slot {
        self.completion_tracker.cap()
    }

    pub fn open_slot_count(&self) -> Result<u64, ConductorError> {
        self.completion_tracker
            .open_slot_count(self.open_slot_cap()?)
    }

    fn handle_slot_completed(
        &mut self,
        slot: Slot,
        slot_completion: Timestamp,
    ) -> Result<(), ConductorError> {
        let open_slot_cap = self.open_slot_cap()?;
        if slot >= open_slot_cap {
            return Err(ConductorError::SlotNotOpen {
                slot,
                open_slot_cap,
            });
        }
        if let Some(cap) = self.completion_tracker.advance_on_completion(slot)? {
            self.outputs.push_back(ConductorOutput::CloseSlots { cap });
            self.announce_cap(cap);
        }

        self.try_run_deadline_agreement(slot_completion)
    }

    // The announcement goes to the validators of the last slot below the cap.
    fn announce_cap(&mut self, cap: Slot) {
        let Some(last) = cap.checked_sub(1) else {
            return;
        };
        self.broadcast(last, ConductorMessage::CapAdvance(CapAdvance { cap }));
    }

    // to each validator of the slot
    fn broadcast(&mut self, slot: Slot, message: ConductorMessage<A::Message>) {
        self.send(slot, Outbound::broadcast(message));
    }

    // the recipients are validators of the slot
    fn send(
        &mut self,
        slot: Slot,
        outbound: Outbound<ConductorMessage<A::Message>, SlotRecipients>,
    ) {
        use crate::spec::validator::ValidatorData as _;

        let Outbound { to, message, qos } = outbound;
        let to = to.at(slot, self.validator_data.len());
        let outbound = Outbound { to, message, qos };
        self.outputs.push_back(ConductorOutput::Send(outbound));
    }

    // todo: look the validator up in the table of the slot, once epochs exist
    fn validator_at(&self, _slot: Slot, node_id: &NodeId) -> Option<ValidatorIndex> {
        use crate::spec::validator::ValidatorData as _;

        self.validator_data.index_of(node_id)
    }

    // A peer cap at least `lag_threshold` ahead is trusted as a certificate:
    // the slots it skips close without ever finalizing locally. This will be
    // converted to handle_chain_certificate after proper chain certificate
    // implementation
    fn handle_cap_advance(&mut self, at: Timestamp, cap: Slot) -> Result<(), ConductorError> {
        let local_cap = self.completion_tracker.cap();
        let threshold = local_cap
            .checked_add(self.config.lag_threshold().get())
            .ok_or(ConductorError::ArithmeticOverflow)?;
        if cap < threshold {
            return Ok(());
        }

        let cap = self.completion_tracker.jump_to(cap)?;
        info!(?local_cap, new_cap = ?cap, "jumped the finalization cap on a peer cap advance");
        self.outputs.push_back(ConductorOutput::CloseSlots { cap });

        while self.open_slot_cap()? <= cap {
            self.open_window_after_jump(cap)?;
        }

        self.try_run_deadline_agreement(at)
    }

    fn try_run_deadline_agreement(
        &mut self,
        slot_completion: Timestamp,
    ) -> Result<(), ConductorError> {
        self.deadline_agreement_manager
            .handle_completion_cap_advance(
                &self.config,
                self.completion_tracker.cap(),
                self.newest_first_deadline,
                slot_completion,
            )?;
        self.poll_deadline_agreement(slot_completion)
    }

    // The author of a deadline agreement message is a validator of the
    // first slot of its window.
    fn handle_deadline_agreement_msg(
        &mut self,
        at: Timestamp,
        sender: NodeId,
        msg: DeadlineAgreementMessage<A::Message>,
    ) -> Result<(), ConductorError> {
        let first = self.config.first_slot(msg.window)?;
        let Some(sender) = self.validator_at(first, &sender) else {
            return Ok(());
        };
        self.deadline_agreement_manager.handle_message(sender, msg);
        self.poll_deadline_agreement(at)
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

    fn poll_deadline_agreement(&mut self, at: Timestamp) -> Result<(), ConductorError> {
        while let Some(output) = self.deadline_agreement_manager.poll(at) {
            match output {
                AgreementOutput::Send(outbound) => {
                    let first = self.config.first_slot(outbound.message.window)?;
                    self.send(first, outbound.map(ConductorMessage::DeadlineAgreement));
                }
                AgreementOutput::ScheduleAlarm(due, alarm) => {
                    self.outputs
                        .push_back(ConductorOutput::ScheduleAlarm(due, alarm));
                }
            }
        }

        // The decision always targets the window at the open-window cap: the
        // manager's active round is kept in lockstep by `open_window`.
        if let Some(decision) = self.deadline_agreement_manager.decision() {
            let context = self.deadline_agreement_manager.context();
            let window = self.open_window_cap;
            if decision.window() != window || !decision.verify(context) {
                warn!(?window, "ignoring an invalid deadline agreement decision");
                return Ok(());
            }
            let first_deadline = decision.first_deadline(context);
            self.open_window(first_deadline)?;
        }

        Ok(())
    }

    fn compute_open_slots(
        &self,
        window: WindowId,
        first_deadline: Timestamp,
    ) -> Result<BTreeMap<Slot, Timestamp>, ConductorError> {
        let next_window = window
            .checked_next()
            .ok_or(ConductorError::ArithmeticOverflow)?;
        let slot_start = self.config.first_slot(window)?;
        let slot_end = self.config.first_slot(next_window)?;
        let mut slots = BTreeMap::new();
        for slot in slot_start.get()..slot_end.get() {
            let slot = Slot(slot);
            let deadline = self
                .config
                .deadline_for_slot(window, first_deadline, slot)?;
            slots.insert(slot, deadline);
        }
        Ok(slots)
    }

    // Opens every slot of the window at the cap, advances the cap, and
    // rotates the deadline agreement round to target the new cap. Fallible
    // steps run first so a failure leaves the conductor untouched.
    fn open_window(&mut self, first_deadline: Timestamp) -> Result<(), ConductorError> {
        let window = self.open_window_cap;
        let next_window_cap = window
            .checked_next()
            .ok_or(ConductorError::ArithmeticOverflow)?;
        let slots = self.compute_open_slots(window, first_deadline)?;

        info!(
            ?window,
            ?first_deadline,
            "opened window on deadline agreement"
        );
        self.outputs.push_back(ConductorOutput::OpenSlots(slots));
        self.open_window_cap = next_window_cap;
        self.newest_first_deadline = first_deadline;
        self.deadline_agreement_manager.start_round(next_window_cap);
        Ok(())
    }

    // Slots below the cap stay closed and skipped windows keep their natural
    // deadline schedule, matching the TODO at deadline_agreement.rs:70.
    fn open_window_after_jump(&mut self, cap: Slot) -> Result<(), ConductorError> {
        let window = self.open_window_cap;
        let next_window_cap = window
            .checked_next()
            .ok_or(ConductorError::ArithmeticOverflow)?;
        let first_deadline = self.config.natural_first_slot_deadline(window)?;
        let mut slots = self.compute_open_slots(window, first_deadline)?;
        slots.retain(|slot, _| *slot >= cap);

        info!(
            ?window,
            ?first_deadline,
            ?cap,
            opened = slots.len(),
            "opened window after cap jump"
        );
        if !slots.is_empty() {
            self.outputs.push_back(ConductorOutput::OpenSlots(slots));
        }
        self.open_window_cap = next_window_cap;
        self.newest_first_deadline = first_deadline;
        self.deadline_agreement_manager.reset_round(next_window_cap);
        Ok(())
    }

    // Exclusive: every slot strictly below the cap is open.
    fn open_slot_cap(&self) -> Result<Slot, ConductorError> {
        self.config.first_slot(self.open_window_cap)
    }
}

impl<A> Conductor for CadenceConductor<A>
where
    A: Acs<Input = DeadlineProposal>,
{
    type Alarm = ConductorAlarm<A::Timer>;
    type Message = ConductorMessage<A::Message>;

    fn handle_message(&mut self, at: Timestamp, sender: NodeId, message: Self::Message) {
        let result = match message {
            ConductorMessage::DeadlineAgreement(message) => {
                self.handle_deadline_agreement_msg(at, sender, message)
            }
            ConductorMessage::CapAdvance(CapAdvance { cap }) => {
                self.handle_cap_advance_msg(at, sender, cap)
            }
        };

        if let Err(error) = result {
            warn!(%error, ?sender, "failed to handle conductor message");
        }
    }

    fn handle_alarm(&mut self, at: Timestamp, alarm: Self::Alarm) {
        let ConductorAlarm::Acs { window, timer } = alarm;
        self.deadline_agreement_manager
            .handle_timer(at, window, timer);

        if let Err(error) = self.poll_deadline_agreement(at) {
            warn!(%error, ?window, ?at, "failed to handle conductor alarm");
        }
    }

    fn handle_slot_finalization(&mut self, at: Timestamp, slot: Slot) {
        if let Err(error) = self.handle_slot_completed(slot, at) {
            warn!(%error, ?slot, ?at, "failed to handle slot finalization");
        }
    }

    fn poll(&mut self) -> Option<ConductorOutput<Self>> {
        self.outputs.pop_front()
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, convert::Infallible, sync::Arc};

    use rand::{SeedableRng, rngs::StdRng, seq::SliceRandom};

    use super::{
        super::{
            message::{CadenceMessage, Inbound, Recipients},
            runtime::{CadenceRuntime, Runtime as _},
            slot::dummy::{DummySlotConsensus, DummySlotConsensusConfig},
            slot_manager::SlotManager,
            types::ValidatorSet,
        },
        acs::{
            AcsOutput,
            nop::{NopAcs, NopDecision},
        },
        *,
    };

    const GENESIS_DEADLINE: Timestamp = Timestamp::from_millis(100);
    // One window of `config()`: a peer must be a full window ahead to jump us.
    const LAG_THRESHOLD: NonZeroU64 = NonZeroU64::new(10).unwrap();
    const WINDOW_LENGTH: TimestampDelta = TimestampDelta::from_nanos(100);
    const DELTA: TimestampDelta = TimestampDelta::from_nanos(1);

    fn nz(value: u64) -> NonZeroU64 {
        NonZeroU64::new(value).unwrap()
    }

    fn config() -> ConductorConfig {
        ConductorConfig::new(
            nz(10),
            nz(8),
            TimestampDelta::from_nanos(10),
            GENESIS_DEADLINE,
            LAG_THRESHOLD,
            DELTA,
        )
        .unwrap()
    }

    fn validator_data() -> Arc<ValidatorData> {
        Arc::new(ValidatorData::dummy(4))
    }

    fn genesis_plus(nanos: u64) -> Timestamp {
        GENESIS_DEADLINE
            .checked_add_delta(TimestampDelta::from_nanos(nanos))
            .unwrap()
    }

    // Broadcasts the `prev_deadline` it is proposed on, then decides the
    // deadline carried by the first message after it.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct MessageAcs {
        window: WindowId,
        prev_deadline: Option<Timestamp>,
        outbox: Option<Timestamp>,
        decision: Option<NopDecision>,
    }

    impl Acs for MessageAcs {
        type Input = DeadlineProposal;
        type Decision = NopDecision;
        type Message = Timestamp;
        type Timer = Infallible;
        type Context = TimestampDelta;

        fn new(_ctx: &Self::Context, window: WindowId) -> Self {
            Self {
                window,
                prev_deadline: None,
                outbox: None,
                decision: None,
            }
        }

        fn propose(&mut self, input: DeadlineProposal) {
            self.prev_deadline = Some(input.prev_deadline);
            self.outbox = Some(input.prev_deadline);
        }

        fn handle_message(&mut self, _sender: ValidatorIndex, message: Self::Message) {
            let Some(prev_first_deadline) = self.prev_deadline else {
                return;
            };
            self.decision = Some(NopDecision {
                window: self.window,
                prev_first_deadline,
                first_deadline: message,
            });
        }

        fn handle_timer(&mut self, timer: Self::Timer) {
            match timer {}
        }

        fn abandon(&mut self) {}

        fn decision(&self) -> Option<&NopDecision> {
            self.decision.as_ref()
        }

        fn poll(&mut self) -> Option<AcsOutput<Self::Message, Self::Timer>> {
            self.outbox.take().map(AcsOutput::Broadcast)
        }
    }

    const TIMER_FIRED: u64 = 0;

    // On a message carrying a delay it echoes the message to its sender and
    // arms its one timer; when the timer fires it broadcasts `TIMER_FIRED`.
    #[derive(Default)]
    struct TimerAcs {
        outbox: VecDeque<AcsOutput<u64, ()>>,
    }

    impl Acs for TimerAcs {
        type Input = DeadlineProposal;
        type Decision = NopDecision;
        type Message = u64;
        type Timer = ();
        type Context = TimestampDelta;

        fn new(_ctx: &Self::Context, _window: WindowId) -> Self {
            Self::default()
        }

        fn propose(&mut self, _input: DeadlineProposal) {}

        fn handle_message(&mut self, sender: ValidatorIndex, delay: Self::Message) {
            self.outbox.push_back(AcsOutput::Unicast {
                to: sender,
                message: delay,
            });
            self.outbox.push_back(AcsOutput::ScheduleTimer {
                duration: TimestampDelta::from_nanos(delay),
                timer: (),
            });
        }

        fn handle_timer(&mut self, (): Self::Timer) {
            self.outbox.push_back(AcsOutput::Broadcast(TIMER_FIRED));
        }

        fn abandon(&mut self) {}

        fn decision(&self) -> Option<&NopDecision> {
            None
        }

        fn poll(&mut self) -> Option<AcsOutput<Self::Message, Self::Timer>> {
            self.outbox.pop_front()
        }
    }

    fn genesis<A>(config: ConductorConfig) -> CadenceConductor<A>
    where
        A: Acs<Input = DeadlineProposal, Context = TimestampDelta>,
    {
        let window_length = config.window_length().unwrap();
        CadenceConductor::genesis(config, validator_data(), window_length).unwrap()
    }

    fn timer_conductor() -> CadenceConductor<TimerAcs> {
        let mut conductor = genesis(config());
        let _ = conductor.poll().unwrap();
        conductor
    }

    fn timer_message(delay: u64) -> ConductorMessage<u64> {
        ConductorMessage::DeadlineAgreement(DeadlineAgreementMessage {
            window: WindowId(1),
            acs_message: delay,
        })
    }

    const TIMER_ALARM: ConductorAlarm<()> = ConductorAlarm::Acs {
        window: WindowId(1),
        timer: (),
    };

    // `NodeId::dummy(1)` alone, addressed at the first slot of window 1
    fn to_peer_of_window_1() -> Recipients {
        let peer = ValidatorSet::from_iter([ValidatorIndex::new_unchecked(1)]);
        Recipients::Validators(Slot(10), peer)
    }

    fn timer_firings(outputs: &[ConductorOutput<CadenceConductor<TimerAcs>>]) -> usize {
        outputs
            .iter()
            .filter(|output| {
                matches!(
                    output,
                    ConductorOutput::Send(Outbound { message, .. })
                        if *message == timer_message(TIMER_FIRED)
                )
            })
            .count()
    }

    // `MessageAcs` broadcasts the `prev_deadline` of each proposal.
    fn extract_proposed_prev_deadlines(
        outputs: &[ConductorOutput<CadenceConductor<MessageAcs>>],
    ) -> Vec<(WindowId, Timestamp)> {
        outputs
            .iter()
            .filter_map(|output| match output {
                ConductorOutput::Send(Outbound {
                    message: ConductorMessage::DeadlineAgreement(message),
                    ..
                }) => Some((message.window, message.acs_message)),
                _ => None,
            })
            .collect()
    }

    fn conductor() -> CadenceConductor<NopAcs> {
        let mut conductor = genesis(config());
        assert!(matches!(
            conductor.poll(),
            Some(ConductorOutput::OpenSlots(_))
        ));
        assert!(conductor.poll().is_none());
        conductor
    }

    fn drain_outputs<A: Acs<Input = DeadlineProposal>>(
        conductor: &mut CadenceConductor<A>,
    ) -> Vec<ConductorOutput<CadenceConductor<A>>> {
        std::iter::from_fn(|| conductor.poll()).collect()
    }

    fn complete_slot<A: Acs<Input = DeadlineProposal>>(
        conductor: &mut CadenceConductor<A>,
        slot: u64,
        time: u64,
    ) -> Result<Vec<ConductorOutput<CadenceConductor<A>>>, ConductorError> {
        conductor.handle_slot_completed(Slot(slot), Timestamp::from_nanos(u128::from(time)))?;
        Ok(drain_outputs(conductor))
    }

    fn extract_open_slots<A: Acs<Input = DeadlineProposal>>(
        outputs: &[ConductorOutput<CadenceConductor<A>>],
    ) -> BTreeMap<Slot, Timestamp> {
        let batches = outputs
            .iter()
            .filter_map(|output| match output {
                ConductorOutput::OpenSlots(slots) => Some(slots),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(batches.len(), 1, "expected exactly one open-slots output");
        batches[0].clone()
    }

    fn receive_cap_advance<A: Acs<Input = DeadlineProposal>>(
        conductor: &mut CadenceConductor<A>,
        cap: u64,
        time: u64,
    ) -> Vec<ConductorOutput<CadenceConductor<A>>> {
        conductor.handle_message(
            Timestamp::from_nanos(u128::from(time)),
            NodeId::dummy(1),
            ConductorMessage::CapAdvance(CapAdvance { cap: Slot(cap) }),
        );
        drain_outputs(conductor)
    }

    fn extract_closed_caps<A: Acs<Input = DeadlineProposal>>(
        outputs: &[ConductorOutput<CadenceConductor<A>>],
    ) -> Vec<Slot> {
        outputs
            .iter()
            .filter_map(|output| match output {
                ConductorOutput::CloseSlots { cap } => Some(*cap),
                _ => None,
            })
            .collect()
    }

    fn extract_cap_advances<A: Acs<Input = DeadlineProposal>>(
        outputs: &[ConductorOutput<CadenceConductor<A>>],
    ) -> Vec<Slot> {
        outputs
            .iter()
            .filter_map(|output| match output {
                ConductorOutput::Send(Outbound {
                    message: ConductorMessage::CapAdvance(CapAdvance { cap }),
                    ..
                }) => Some(*cap),
                _ => None,
            })
            .collect()
    }

    fn assert_no_window_opened<A: Acs<Input = DeadlineProposal>>(
        outputs: &[ConductorOutput<CadenceConductor<A>>],
    ) {
        assert!(
            !outputs
                .iter()
                .any(|output| matches!(output, ConductorOutput::OpenSlots(_))),
            "expected no window to open"
        );
    }

    fn extract_runtime_open_slots<A: Acs<Input = DeadlineProposal>>(
        output: ConductorOutput<CadenceConductor<A>>,
    ) -> BTreeMap<Slot, Timestamp> {
        match output {
            ConductorOutput::OpenSlots(slots) => slots,
            _ => panic!("expected runtime open-slots output"),
        }
    }

    #[test]
    fn a_cap_advance_carries_the_max_cap() {
        let cap = CapAdvance { cap: Slot::MAX_CAP };
        let decoded = alloy_rlp::decode_exact::<CapAdvance>(alloy_rlp::encode(cap));
        assert_eq!(decoded.ok(), Some(cap));
    }

    #[test]
    fn config_validation_rejects_invalid_values() {
        assert!(
            ConductorConfig::new(
                nz(4),
                nz(5),
                TimestampDelta::from_nanos(10),
                GENESIS_DEADLINE,
                LAG_THRESHOLD,
                DELTA,
            )
            .is_err()
        );
        assert!(
            ConductorConfig::new(
                nz(10),
                nz(8),
                TimestampDelta::from_nanos(10),
                GENESIS_DEADLINE,
                LAG_THRESHOLD,
                TimestampDelta::ZERO,
            )
            .is_err()
        );
        assert!(
            config()
                .with_submission_retransmit_interval(TimestampDelta::ZERO)
                .is_err()
        );
        assert!(
            config()
                .with_window_cert_request_interval(TimestampDelta::ZERO)
                .is_err()
        );
    }

    #[test]
    fn the_intervals_default_to_multiples_of_delta() {
        let delta = TimestampDelta::from_nanos(150);
        let config = ConductorConfig::new(
            nz(10),
            nz(8),
            TimestampDelta::from_nanos(10),
            GENESIS_DEADLINE,
            LAG_THRESHOLD,
            delta,
        )
        .unwrap();
        assert_eq!(config.delta(), delta);
        assert_eq!(
            config.submission_retransmit_interval(),
            TimestampDelta::from_nanos(300)
        );
        assert_eq!(
            config.window_cert_request_interval(),
            TimestampDelta::from_nanos(600)
        );

        let config = config
            .with_submission_retransmit_interval(TimestampDelta::from_nanos(7))
            .unwrap()
            .with_window_cert_request_interval(TimestampDelta::from_nanos(9))
            .unwrap();
        assert_eq!(config.delta(), delta);
        assert_eq!(
            config.submission_retransmit_interval(),
            TimestampDelta::from_nanos(7)
        );
        assert_eq!(
            config.window_cert_request_interval(),
            TimestampDelta::from_nanos(9)
        );
    }

    #[test]
    fn a_delta_whose_default_intervals_overflow_is_rejected() {
        assert_eq!(
            ConductorConfig::new(
                nz(10),
                nz(8),
                TimestampDelta::from_nanos(10),
                GENESIS_DEADLINE,
                LAG_THRESHOLD,
                TimestampDelta::from_nanos(u64::MAX / 3),
            ),
            Err(ConductorError::ArithmeticOverflow)
        );
    }

    #[test]
    fn window_arithmetic() {
        let config = config();

        assert_eq!(config.first_slot(WindowId(0)).unwrap(), Slot(0));
        assert_eq!(config.first_slot(WindowId(1)).unwrap(), Slot(10));
        assert_eq!(config.first_slot(WindowId(2)).unwrap(), Slot(20));
        assert_eq!(config.window_of(Slot(0)).unwrap(), WindowId(0));
        assert_eq!(config.window_of(Slot(9)).unwrap(), WindowId(0));
        assert_eq!(config.window_of(Slot(10)).unwrap(), WindowId(1));
        assert_eq!(config.sync_boundary_slot(WindowId(0)).unwrap(), Slot(7));
        assert_eq!(config.sync_boundary_slot(WindowId(1)).unwrap(), Slot(17));
        assert_eq!(
            config
                .deadline_for_slot(WindowId(0), Timestamp::from_nanos(100), Slot(9))
                .unwrap(),
            Timestamp::from_nanos(190)
        );
    }

    #[test]
    fn completion_tracker_advances_cap_through_contiguous_prefix() {
        let mut tracker = CompletionTracker::new();

        assert_eq!(tracker.advance_on_completion(Slot(1)).unwrap(), None);
        assert_eq!(tracker.cap(), Slot(0));

        assert_eq!(
            tracker.advance_on_completion(Slot(0)).unwrap(),
            Some(Slot(2))
        );
        assert_eq!(tracker.cap(), Slot(2));

        assert_eq!(tracker.advance_on_completion(Slot(3)).unwrap(), None);
        assert_eq!(tracker.cap(), Slot(2));

        assert_eq!(
            tracker.advance_on_completion(Slot(2)).unwrap(),
            Some(Slot(4))
        );
        assert_eq!(tracker.cap(), Slot(4));
    }

    #[test]
    fn completion_tracker_rejects_invalid_completions() {
        let mut tracker = CompletionTracker::new();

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
    fn completion_tracker_open_slot_count_tracks_completions() {
        let mut tracker = CompletionTracker::new();
        assert_eq!(tracker.open_slot_count(Slot(10)).unwrap(), 10);

        tracker.advance_on_completion(Slot(4)).unwrap();
        assert_eq!(tracker.open_slot_count(Slot(10)).unwrap(), 9);

        tracker.advance_on_completion(Slot(0)).unwrap();
        assert_eq!(tracker.open_slot_count(Slot(10)).unwrap(), 8);

        // Opening another window grows the count by its slots.
        assert_eq!(tracker.open_slot_count(Slot(20)).unwrap(), 18);
    }

    #[test]
    fn completion_beyond_open_slot_cap_is_rejected() {
        let mut conductor = conductor();

        assert!(matches!(
            complete_slot(&mut conductor, 10, 100),
            Err(ConductorError::SlotNotOpen {
                slot: Slot(10),
                open_slot_cap: Slot(10),
            })
        ));
    }

    #[test]
    fn genesis_opens_exactly_one_window() {
        let mut conductor = genesis::<NopAcs>(config());
        let schedules = extract_runtime_open_slots(conductor.poll().unwrap());
        let slot_interval = config().slot_interval();
        let expected_schedules = (0..10)
            .map(|slot| {
                (
                    Slot(slot),
                    GENESIS_DEADLINE
                        .checked_add_delta(slot_interval.checked_mul(slot).unwrap())
                        .unwrap(),
                )
            })
            .collect::<BTreeMap<_, _>>();

        assert_eq!(schedules, expected_schedules);
        assert!(conductor.poll().is_none());
        assert_eq!(conductor.open_window_cap(), WindowId(1));
        assert_eq!(conductor.completed_cap(), Slot(0));
        assert_eq!(conductor.open_slot_count().unwrap(), 10);
    }

    #[test]
    fn genesis_effect_is_available_through_runtime_poll() {
        let mut conductor = genesis::<NopAcs>(config());
        let slots = extract_runtime_open_slots(conductor.poll().unwrap());

        assert_eq!(
            slots,
            (0..10)
                .map(|slot| (Slot(slot), genesis_plus(slot * 10)))
                .collect()
        );
        assert!(conductor.poll().is_none());
    }

    #[test]
    fn runtime_finalization_closes_slots_and_opens_next_window() {
        let runtime_config = ConductorConfig::new(
            nz(4),
            nz(2),
            TimestampDelta::from_nanos(10),
            GENESIS_DEADLINE,
            nz(4),
            DELTA,
        )
        .unwrap();
        let mut conductor = genesis::<NopAcs>(runtime_config);
        let _ = conductor.poll().unwrap();

        conductor.handle_slot_finalization(Timestamp::from_nanos(11), Slot(0));
        let outputs = drain_outputs(&mut conductor);
        assert_no_window_opened(&outputs);
        assert_eq!(extract_closed_caps(&outputs), [Slot(1)]);
        assert_eq!(extract_cap_advances(&outputs), [Slot(1)]);

        conductor.handle_slot_finalization(Timestamp::from_nanos(12), Slot(1));
        let outputs = drain_outputs(&mut conductor);
        assert_eq!(extract_closed_caps(&outputs), [Slot(2)]);
        assert_eq!(extract_cap_advances(&outputs), [Slot(2)]);
        let slots = extract_open_slots(&outputs);
        assert_eq!(
            slots.keys().copied().collect::<Vec<_>>(),
            (4..8).map(Slot).collect::<Vec<_>>()
        );
        assert_eq!(slots[&Slot(4)], genesis_plus(40));
        assert_eq!(slots[&Slot(7)], genesis_plus(70));
    }

    #[test]
    fn duplicate_completion_is_rejected() {
        let mut conductor = conductor();

        let outputs = complete_slot(&mut conductor, 0, 100).unwrap();
        assert_no_window_opened(&outputs);
        assert_eq!(extract_closed_caps(&outputs), [Slot(1)]);
        assert_eq!(extract_cap_advances(&outputs), [Slot(1)]);

        assert!(matches!(
            complete_slot(&mut conductor, 0, 100),
            Err(ConductorError::InvalidSlot(slot)) if slot == Slot(0)
        ));
        assert_eq!(conductor.completed_cap(), Slot(1));
        assert_eq!(conductor.open_slot_count().unwrap(), 9);
    }

    #[test]
    fn out_of_order_completions_only_advance_cap_through_contiguous_slots() {
        let mut conductor = conductor();

        assert!(complete_slot(&mut conductor, 1, 100).unwrap().is_empty());
        assert_eq!(conductor.completed_cap(), Slot(0));

        let outputs = complete_slot(&mut conductor, 0, 100).unwrap();
        assert_eq!(extract_closed_caps(&outputs), [Slot(2)]);
        assert_eq!(extract_cap_advances(&outputs), [Slot(2)]);
        assert_eq!(conductor.completed_cap(), Slot(2));

        assert!(complete_slot(&mut conductor, 3, 100).unwrap().is_empty());
        assert_eq!(conductor.completed_cap(), Slot(2));

        let outputs = complete_slot(&mut conductor, 2, 100).unwrap();
        assert_eq!(extract_closed_caps(&outputs), [Slot(4)]);
        assert_eq!(extract_cap_advances(&outputs), [Slot(4)]);
        assert_eq!(conductor.completed_cap(), Slot(4));
    }

    #[test]
    fn no_proposal_before_sync_boundary() {
        let mut conductor = conductor();

        for slot in 0..7 {
            let outputs = complete_slot(&mut conductor, slot, 100).unwrap();
            assert_no_window_opened(&outputs);
            assert_eq!(extract_cap_advances(&outputs), [Slot(slot + 1)]);
        }
    }

    #[test]
    fn new_slot_only_opened_once() {
        let mut conductor = conductor();

        for slot in 0..7 {
            let _ = complete_slot(&mut conductor, slot, 100).unwrap();
        }
        assert!(complete_slot(&mut conductor, 8, 100).unwrap().is_empty());

        let output = complete_slot(&mut conductor, 7, 100).unwrap();
        let schedules = extract_open_slots(&output);
        assert_eq!(schedules.keys().next(), Some(&Slot(10)));

        assert!(matches!(
            complete_slot(&mut conductor, 7, 100),
            Err(ConductorError::InvalidSlot(slot)) if slot == Slot(7)
        ));
    }

    #[test]
    fn deadline_selection_ignores_event_time_and_uses_natural_deadline() {
        let mut conductor = conductor();

        for slot in 0..7 {
            let _ = complete_slot(&mut conductor, slot, 200).unwrap();
        }
        let output = complete_slot(&mut conductor, 7, 200).unwrap();
        let schedules = extract_open_slots(&output);

        // Window 1's first slot opens at its natural deadline: GENESIS_DEADLINE
        // + slot_interval * slots_per_window = GENESIS_DEADLINE + 10 * 10,
        // despite that window 0 slots finish much later.
        assert_eq!(schedules[&Slot(10)], genesis_plus(100));
    }

    #[test]
    fn deadline_decision_opens_next_window_and_derives_first_slot() {
        let mut conductor = genesis::<MessageAcs>(config());
        let _ = conductor.poll().unwrap();
        let mut outputs = Vec::new();
        for slot in 0..=7 {
            outputs = complete_slot(&mut conductor, slot, 100).unwrap();
            assert_no_window_opened(&outputs);
        }
        // the first proposal builds on the genesis window's first deadline
        assert_eq!(
            extract_proposed_prev_deadlines(&outputs),
            [(WindowId(1), GENESIS_DEADLINE)]
        );
        conductor.handle_message(
            Timestamp::from_nanos(110),
            NodeId::dummy(1),
            ConductorMessage::DeadlineAgreement(DeadlineAgreementMessage {
                window: WindowId(1),
                acs_message: Timestamp::from_nanos(110),
            }),
        );
        assert_eq!(conductor.open_window_cap(), WindowId(2));
        let schedules = extract_open_slots(&drain_outputs(&mut conductor));

        assert_eq!(schedules.len(), 10);
        assert_eq!(schedules[&Slot(10)], Timestamp::from_nanos(110));
        assert_eq!(schedules[&Slot(19)], Timestamp::from_nanos(200));
        assert_eq!(conductor.open_window_cap(), WindowId(2));

        // the next proposal builds on the decided deadline, not the natural one
        for slot in 8..=17 {
            outputs = complete_slot(&mut conductor, slot, 300).unwrap();
        }
        assert_eq!(
            extract_proposed_prev_deadlines(&outputs),
            [(WindowId(2), Timestamp::from_nanos(110))]
        );
    }

    #[test]
    fn acs_unicast_and_timer_become_conductor_outputs() {
        let mut conductor = timer_conductor();
        let peer = NodeId::dummy(1);

        conductor.handle_message(Timestamp::from_nanos(50), peer, timer_message(30));
        // the timer's duration counts from the time of the event that armed it
        assert!(matches!(
            drain_outputs(&mut conductor).as_slice(),
            [
                ConductorOutput::Send(Outbound { to, message, .. }),
                ConductorOutput::ScheduleAlarm(due, TIMER_ALARM),
            ] if *to == to_peer_of_window_1() && *message == timer_message(30)
                && *due == Timestamp::from_nanos(80)
        ));

        conductor.handle_alarm(Timestamp::from_nanos(80), TIMER_ALARM);
        assert_eq!(timer_firings(&drain_outputs(&mut conductor)), 1);
    }

    #[test]
    fn an_alarm_from_an_earlier_arm_is_dropped() {
        let mut conductor = timer_conductor();
        let peer = NodeId::dummy(1);

        // armed at 50 to fire at 80, then again at 60 to fire at 100
        conductor.handle_message(Timestamp::from_nanos(50), peer, timer_message(30));
        conductor.handle_message(Timestamp::from_nanos(60), peer, timer_message(40));
        let _ = drain_outputs(&mut conductor);

        conductor.handle_alarm(Timestamp::from_nanos(80), TIMER_ALARM);
        assert!(drain_outputs(&mut conductor).is_empty());

        conductor.handle_alarm(Timestamp::from_nanos(100), TIMER_ALARM);
        assert_eq!(timer_firings(&drain_outputs(&mut conductor)), 1);

        // once fired the timer is disarmed, so the earlier arm firing late is
        // dropped too
        conductor.handle_alarm(Timestamp::from_nanos(100), TIMER_ALARM);
        assert!(drain_outputs(&mut conductor).is_empty());
    }

    #[test]
    fn a_rearm_with_an_earlier_due_time_wins() {
        let mut conductor = timer_conductor();
        let peer = NodeId::dummy(1);

        // armed at 50 to fire at 130, then again at 60 to fire at 70
        conductor.handle_message(Timestamp::from_nanos(50), peer, timer_message(80));
        conductor.handle_message(Timestamp::from_nanos(60), peer, timer_message(10));
        let _ = drain_outputs(&mut conductor);

        conductor.handle_alarm(Timestamp::from_nanos(70), TIMER_ALARM);
        assert_eq!(timer_firings(&drain_outputs(&mut conductor)), 1);

        conductor.handle_alarm(Timestamp::from_nanos(130), TIMER_ALARM);
        assert!(drain_outputs(&mut conductor).is_empty());
    }

    #[test]
    fn an_alarm_of_a_replaced_round_is_dropped() {
        let mut conductor = timer_conductor();

        conductor.handle_message(
            Timestamp::from_nanos(50),
            NodeId::dummy(1),
            timer_message(30),
        );
        // the cap jump rotates the round to window 2 before the alarm fires
        let _ = receive_cap_advance(&mut conductor, 10, 70);
        assert_eq!(conductor.open_window_cap(), WindowId(2));

        // the new round arms the same timer, due at 75
        conductor.handle_message(
            Timestamp::from_nanos(70),
            NodeId::dummy(1),
            ConductorMessage::DeadlineAgreement(DeadlineAgreementMessage {
                window: WindowId(2),
                acs_message: 5,
            }),
        );
        let _ = drain_outputs(&mut conductor);

        conductor.handle_alarm(Timestamp::from_nanos(80), TIMER_ALARM);
        assert!(drain_outputs(&mut conductor).is_empty());
    }

    #[test]
    fn runtime_sends_acs_unicast_and_fires_acs_alarm_at_its_clock() {
        use crate::spec::validator::ValidatorData as _;

        let conductor = genesis::<TimerAcs>(config());
        let slot_manager = SlotManager::<DummySlotConsensus>::new(
            DummySlotConsensusConfig::default(),
            Arc::new(NodeId::dummy(0).keypair()),
        );
        let mut runtime = CadenceRuntime::new(slot_manager, conductor, validator_data());
        let inbound = Inbound {
            sender: NodeId::dummy(1),
            message: CadenceMessage::Conductor(timer_message(30)),
        };

        runtime.receive(Timestamp::from_nanos(50), inbound);
        assert!(matches!(
            runtime.poll_msg(),
            Some(Outbound { to, message: CadenceMessage::Conductor(message), .. })
                if to == to_peer_of_window_1() && message == timer_message(30)
        ));
        assert!(runtime.poll_msg().is_none());

        // the alarm precedes every slot deadline; a clock other than the
        // runtime's would make the conductor drop it as an earlier arm
        assert_eq!(runtime.next_due(), Some(Timestamp::from_nanos(80)));
        runtime.handle_due(Timestamp::from_nanos(80));
        let everyone = ValidatorSet::full(validator_data().len());
        assert!(matches!(
            runtime.poll_msg(),
            Some(Outbound { to, message: CadenceMessage::Conductor(message), .. })
                if to == Recipients::Validators(Slot(10), everyone)
                    && message == timer_message(TIMER_FIRED)
        ));
        assert!(runtime.poll_msg().is_none());
    }

    #[test]
    fn randomized_completion_orders_preserve_cap_invariant() {
        let mut rng = StdRng::seed_from_u64(0x5eed);
        for _case in 0..25 {
            let mut order: Vec<u64> = (0..10).collect();
            order.shuffle(&mut rng);

            let mut conductor = conductor();
            let mut completed = BTreeSet::new();

            for slot in order {
                let _ = complete_slot(&mut conductor, slot, 110).unwrap();
                completed.insert(slot);

                let expected_cap =
                    (0..10).take_while(|slot| completed.contains(slot)).count() as u64;
                assert_eq!(conductor.completed_cap().get(), expected_cap);
            }
        }
    }

    #[test]
    fn multi_window_run_never_opens_a_slot_twice() {
        let mut conductor = conductor();
        let mut opened: BTreeSet<Slot> = (0..10).map(Slot).collect();

        for window_id in 0..5 {
            let sync_boundary = config()
                .sync_boundary_slot(WindowId(window_id))
                .unwrap()
                .get();
            let mut output = Vec::new();
            for slot in conductor.completed_cap().get()..=sync_boundary {
                output = complete_slot(&mut conductor, slot, 1_000 + slot).unwrap();
            }

            for slot in extract_open_slots(&output).into_keys() {
                assert!(opened.insert(slot), "opened {:?} twice", slot);
            }
        }
    }

    #[test]
    fn bounded_open_invariant_holds_in_stalled_simulation() {
        let config = ConductorConfig::new(
            nz(10),
            nz(8),
            TimestampDelta::from_nanos(10),
            GENESIS_DEADLINE,
            LAG_THRESHOLD,
            DELTA,
        )
        .unwrap();
        let bound = 2 * config.slots_per_window().get() - config.sync_boundary_slots().get();
        let mut conductor = genesis::<NopAcs>(config.clone());
        let _ = conductor.poll().unwrap();

        for window_id in 0..4 {
            let sync_boundary = config
                .sync_boundary_slot(WindowId(window_id))
                .unwrap()
                .get();
            let mut output = Vec::new();
            for slot in conductor.completed_cap().get()..=sync_boundary {
                output = complete_slot(&mut conductor, slot, 10_000 + slot).unwrap();
                assert!(conductor.open_slot_count().unwrap() <= bound);
            }

            assert_eq!(
                extract_open_slots(&output).len(),
                config.slots_per_window().get() as usize
            );
            assert!(conductor.open_slot_count().unwrap() <= bound);
        }
    }

    #[test]
    fn out_of_order_completion_leaving_the_cap_put_announces_nothing() {
        let mut conductor = conductor();

        let outputs = complete_slot(&mut conductor, 1, 100).unwrap();
        assert_eq!(conductor.completed_cap(), Slot(0));
        assert!(extract_closed_caps(&outputs).is_empty());
        assert!(extract_cap_advances(&outputs).is_empty());
    }

    #[test]
    fn cap_advance_below_the_lag_threshold_is_ignored() {
        let mut conductor = conductor();

        let outputs = receive_cap_advance(&mut conductor, LAG_THRESHOLD.get() - 1, 100);
        assert!(outputs.is_empty());
        assert_eq!(conductor.completed_cap(), Slot(0));
        assert_eq!(conductor.open_window_cap(), WindowId(1));
    }

    #[test]
    fn stale_cap_advance_is_ignored() {
        let mut conductor = conductor();
        let _ = complete_slot(&mut conductor, 0, 100).unwrap();

        for cap in [0, 1] {
            assert!(receive_cap_advance(&mut conductor, cap, 100).is_empty());
        }
        assert_eq!(conductor.completed_cap(), Slot(1));
    }

    #[test]
    fn cap_advance_at_the_lag_threshold_jumps_the_cap_and_opens_the_target_window() {
        let mut conductor = conductor();

        let outputs = receive_cap_advance(&mut conductor, 10, 100);

        assert_eq!(conductor.completed_cap(), Slot(10));
        assert_eq!(conductor.open_window_cap(), WindowId(2));
        assert_eq!(extract_closed_caps(&outputs), [Slot(10)]);
        // A jump is not a local finalization, so it announces nothing.
        assert!(extract_cap_advances(&outputs).is_empty());

        let slots = extract_open_slots(&outputs);
        assert_eq!(
            slots.keys().copied().collect::<Vec<_>>(),
            (10..20).map(Slot).collect::<Vec<_>>()
        );
        assert_eq!(slots[&Slot(10)], genesis_plus(100));
        assert_eq!(slots[&Slot(19)], genesis_plus(190));
    }

    #[test]
    fn a_jump_landing_inside_the_open_window_opens_no_new_window() {
        // 100 slots per window, so a jump from cap 10 to cap 30 stays inside
        // the window opened at genesis.
        let wide_config = ConductorConfig::new(
            nz(100),
            nz(80),
            TimestampDelta::from_nanos(10),
            GENESIS_DEADLINE,
            nz(20),
            DELTA,
        )
        .unwrap();
        let mut conductor = genesis::<NopAcs>(wide_config);
        let _ = conductor.poll().unwrap();
        for slot in 0..10 {
            let _ = complete_slot(&mut conductor, slot, 100 + slot).unwrap();
        }
        assert_eq!(conductor.open_window_cap(), WindowId(1));

        let outputs = receive_cap_advance(&mut conductor, 30, 200);

        assert_eq!(conductor.completed_cap(), Slot(30));
        assert_eq!(extract_closed_caps(&outputs), [Slot(30)]);
        assert_no_window_opened(&outputs);
        assert_eq!(conductor.open_window_cap(), WindowId(1));

        // the untouched window machinery still rolls over at the sync boundary
        let mut outputs = Vec::new();
        for slot in 30..=79 {
            outputs = complete_slot(&mut conductor, slot, 300 + slot).unwrap();
        }
        assert_eq!(conductor.open_window_cap(), WindowId(2));
        assert_eq!(extract_open_slots(&outputs).keys().next(), Some(&Slot(100)));
    }

    #[test]
    fn cap_advance_spanning_two_windows_only_opens_slots_at_or_above_the_cap() {
        let mut conductor = conductor();

        let outputs = receive_cap_advance(&mut conductor, 25, 100);

        assert_eq!(conductor.completed_cap(), Slot(25));
        assert_eq!(conductor.open_window_cap(), WindowId(3));
        assert_eq!(extract_closed_caps(&outputs), [Slot(25)]);

        // Window 1 is skipped entirely; window 2 opens from the cap onwards at
        // its natural deadlines.
        let slots = extract_open_slots(&outputs);
        assert_eq!(
            slots.keys().copied().collect::<Vec<_>>(),
            (25..30).map(Slot).collect::<Vec<_>>()
        );
        assert_eq!(slots[&Slot(25)], genesis_plus(250));
        assert_eq!(slots[&Slot(29)], genesis_plus(290));
    }

    #[test]
    fn a_jump_keeps_out_of_order_completions_at_or_above_the_new_cap() {
        let mut conductor = conductor();
        let _ = receive_cap_advance(&mut conductor, 10, 100);

        let outputs = complete_slot(&mut conductor, 11, 110).unwrap();
        assert_eq!(conductor.completed_cap(), Slot(10));
        assert!(extract_cap_advances(&outputs).is_empty());

        let outputs = complete_slot(&mut conductor, 10, 120).unwrap();
        assert_eq!(conductor.completed_cap(), Slot(12));
        assert_eq!(extract_closed_caps(&outputs), [Slot(12)]);
        assert_eq!(extract_cap_advances(&outputs), [Slot(12)]);
    }

    #[test]
    fn a_jump_drops_subsumed_completions_and_advances_past_retained_ones() {
        let mut conductor = conductor();
        for slot in 0..=7 {
            let _ = complete_slot(&mut conductor, slot, 100 + slot).unwrap();
        }
        assert_eq!(conductor.open_window_cap(), WindowId(2));
        let _ = complete_slot(&mut conductor, 13, 200).unwrap();
        let _ = complete_slot(&mut conductor, 18, 210).unwrap();

        let outputs = receive_cap_advance(&mut conductor, 18, 220);

        // slot 18 was already completed, so the cap lands past the received one
        assert_eq!(conductor.completed_cap(), Slot(19));
        assert_eq!(extract_closed_caps(&outputs), [Slot(19)]);
        // A jump is not a local finalization, so it announces nothing.
        assert!(extract_cap_advances(&outputs).is_empty());
        // cap 19 clears window 1's sync boundary, so window 2 is proposed
        assert_eq!(conductor.open_window_cap(), WindowId(3));
        assert_eq!(extract_open_slots(&outputs).keys().next(), Some(&Slot(20)));

        // slot 13 was subsumed by the jump, not retained
        assert!(matches!(
            complete_slot(&mut conductor, 13, 230),
            Err(ConductorError::InvalidSlot(slot)) if slot == Slot(13)
        ));
    }

    #[test]
    fn the_window_after_a_jump_is_proposed_normally() {
        let mut conductor = conductor();
        let _ = receive_cap_advance(&mut conductor, 10, 100);

        let mut outputs = Vec::new();
        for slot in 10..=17 {
            outputs = complete_slot(&mut conductor, slot, 200 + slot).unwrap();
        }

        assert_eq!(conductor.open_window_cap(), WindowId(3));
        let slots = extract_open_slots(&outputs);
        assert_eq!(slots.keys().next(), Some(&Slot(20)));
        assert_eq!(slots[&Slot(20)], genesis_plus(200));
    }
}
