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
    message::{Outbound, Recipients, SlotRecipients},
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
pub enum ConductorMessage<M, D> {
    DeadlineAgreement(DeadlineAgreementMessage<M>),
    CapAdvance(CapAdvance),
    // The sender's newest installed window certificate.
    WindowCert(D),
    // Asks the receiver for its newest installed window certificate.
    WindowCertRequest,
}

impl<M, D> Encodable for ConductorMessage<M, D>
where
    M: Encodable,
    D: Encodable,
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
            Self::WindowCert(certificate) => {
                let fields: [&dyn Encodable; 2] = [&3u8, certificate];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::WindowCertRequest => {
                let fields: [&dyn Encodable; 1] = [&4u8];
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
            Self::WindowCert(certificate) => {
                let fields: [&dyn Encodable; 2] = [&3u8, certificate];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::WindowCertRequest => {
                let fields: [&dyn Encodable; 1] = [&4u8];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
        }
    }
}

impl<M, D> Decodable for ConductorMessage<M, D>
where
    M: Decodable,
    D: Decodable,
{
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let result = match <u8 as Decodable>::decode(&mut payload)? {
            1 => Self::DeadlineAgreement(<DeadlineAgreementMessage<M> as Decodable>::decode(
                &mut payload,
            )?),
            2 => Self::CapAdvance(<CapAdvance as Decodable>::decode(&mut payload)?),
            3 => Self::WindowCert(<D as Decodable>::decode(&mut payload)?),
            4 => Self::WindowCertRequest,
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
    // Time to ask peers for a window certificate, if the next window is overdue.
    RequestWindowCert,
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
    // Exclusive: the installed window is the one just below the cap.
    open_window_cap: WindowId,
    // The newest installed certificate, of the installed window. `None` in
    // the genesis window, whose first deadline is `genesis_deadline`.
    installed: Option<A::Decision>,
    // Due time of the latest armed certificate request. An alarm firing
    // before it comes from an earlier arm and is dropped.
    request_due: Timestamp,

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
            installed: None,
            request_due: Timestamp::MIN,
            completion_tracker: CompletionTracker::new(),
            outputs: VecDeque::new(),
        };

        let next_window_cap = WindowId::FIRST
            .checked_next()
            .ok_or(ConductorError::ArithmeticOverflow)?;
        let overdue = conductor.next_window_overdue(genesis_deadline)?;
        let slots = conductor.compute_open_slots(WindowId::FIRST, genesis_deadline)?;
        conductor
            .outputs
            .push_back(ConductorOutput::OpenSlots(slots));
        conductor.enter_window(next_window_cap, overdue);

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
        // a cap jumped past the open windows leaves no slot open
        let open_slot_cap = self.open_slot_cap()?.max(self.completion_tracker.cap());
        self.completion_tracker.open_slot_count(open_slot_cap)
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
    fn broadcast(&mut self, slot: Slot, message: ConductorMessage<A::Message, A::Decision>) {
        self.send(slot, Outbound::broadcast(message));
    }

    // the recipients are validators of the slot
    fn send(
        &mut self,
        slot: Slot,
        outbound: Outbound<ConductorMessage<A::Message, A::Decision>, SlotRecipients>,
    ) {
        use crate::spec::validator::ValidatorData as _;

        let Outbound { to, message, qos } = outbound;
        let to = to.at(slot, self.validator_data.len());
        let outbound = Outbound { to, message, qos };
        self.outputs.push_back(ConductorOutput::Send(outbound));
    }

    // A certificate goes to the node that asked, validator or not.
    fn reply_window_cert(&mut self, to: NodeId, certificate: A::Decision) {
        let outbound = Outbound {
            to: Recipients::Node(to),
            message: ConductorMessage::WindowCert(certificate),
            qos: Default::default(),
        };
        self.outputs.push_back(ConductorOutput::Send(outbound));
    }

    // To the validators of the first window not installed.
    fn request_window_cert(&mut self) -> Result<(), ConductorError> {
        let first = self.open_slot_cap()?;
        self.broadcast(first, ConductorMessage::WindowCertRequest);
        Ok(())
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

        self.try_run_deadline_agreement(at)?;

        // slots past the open windows open from a certificate alone
        if cap > self.open_slot_cap()? {
            self.request_window_cert()?;
        }
        Ok(())
    }

    // Proposes once ready and installs what the round decides. With the cap
    // far ahead each install readies the next proposal, hence the loop.
    fn try_run_deadline_agreement(&mut self, at: Timestamp) -> Result<(), ConductorError> {
        loop {
            self.deadline_agreement_manager
                .handle_completion_cap_advance(
                    &self.config,
                    self.completion_tracker.cap(),
                    self.installed_first_deadline(),
                    at,
                )?;
            self.poll_deadline_agreement(at)?;

            let Some(decision) = self.deadline_agreement_manager.decision() else {
                return Ok(());
            };
            let decision = decision.clone();
            debug_assert_eq!(decision.window(), self.open_window_cap);
            if !self.install(decision)? {
                return Ok(());
            }
        }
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
        Ok(())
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
        let Some(sender_index) = self.validator_at(first, &sender) else {
            return Ok(());
        };

        // A submission to a window already installed doubles as a request for
        // the newest certificate. Only its own submitter is answered.
        if let Some(certificate) = &self.installed
            && msg.window < self.open_window_cap
        {
            let context = self.deadline_agreement_manager.context();
            if A::submitter(context, msg.window, &msg.acs_message) == Some(sender_index) {
                let certificate = certificate.clone();
                self.reply_window_cert(sender, certificate);
            }
            return Ok(());
        }

        self.deadline_agreement_manager
            .handle_message(sender_index, msg);
        self.try_run_deadline_agreement(at)
    }

    fn handle_window_cert(
        &mut self,
        at: Timestamp,
        certificate: A::Decision,
    ) -> Result<(), ConductorError> {
        if self.install(certificate)? {
            self.try_run_deadline_agreement(at)?;
        }
        Ok(())
    }

    fn serve_window_cert(&mut self, to: NodeId) {
        if let Some(certificate) = &self.installed {
            let certificate = certificate.clone();
            self.reply_window_cert(to, certificate);
        }
    }

    // The window after the installed one is overdue. A pending submission
    // doubles as the request; the alarm goes on either way, until an install.
    fn handle_window_cert_request_alarm(&mut self, at: Timestamp) -> Result<(), ConductorError> {
        if at < self.request_due {
            return Ok(());
        }

        if !self.deadline_agreement_manager.has_pending_submission() {
            self.request_window_cert()?;
        }
        self.arm_window_cert_request(at + self.config.window_cert_request_interval());
        Ok(())
    }

    fn arm_window_cert_request(&mut self, due: Timestamp) {
        self.request_due = due;
        self.outputs.push_back(ConductorOutput::ScheduleAlarm(
            due,
            ConductorAlarm::RequestWindowCert,
        ));
    }

    // First deadline of the installed window, the `prev_deadline` of the next
    // proposal. An installed certificate has verified.
    fn installed_first_deadline(&self) -> Timestamp {
        match &self.installed {
            Some(certificate) => {
                certificate.first_deadline(self.deadline_agreement_manager.context())
            }
            None => self.config.genesis_deadline(),
        }
    }

    // The earliest time the window after one starting at `first_deadline` can
    // open: past it, a validator still without that window is overdue.
    fn next_window_overdue(&self, first_deadline: Timestamp) -> Result<Timestamp, ConductorError> {
        first_deadline
            .checked_add_delta(self.config.window_length()?)
            .map(|next| next.saturating_sub_delta(self.config.delta()))
            .ok_or(ConductorError::ArithmeticOverflow)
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

    // Installs `certificate`, a local decision or a peer's, if it verifies for
    // a window not yet installed, and returns whether it did.
    fn install(&mut self, certificate: A::Decision) -> Result<bool, ConductorError> {
        let context = self.deadline_agreement_manager.context();
        let window = certificate.window();
        // the genesis window opens from config, never from a certificate
        let Some(predecessor) = window.checked_prev() else {
            return Ok(false);
        };
        if window < self.open_window_cap {
            return Ok(false);
        }
        if !certificate.verify(context) {
            warn!(
                ?window,
                "ignoring a window certificate that does not verify"
            );
            return Ok(false);
        }
        let first_deadline = certificate.first_deadline(context);
        let prev_first_deadline = certificate.prev_first_deadline();

        // every fallible step but the cap jump below runs before any change
        let next_window_cap = window
            .checked_next()
            .ok_or(ConductorError::ArithmeticOverflow)?;
        let overdue = self.next_window_overdue(first_deadline)?;
        // the certificate proves a correct validator finalized through the
        // predecessor's sync boundary; the cap is exclusive
        let boundary_cap = self
            .config
            .sync_boundary_slot(predecessor)?
            .checked_next()
            .ok_or(ConductorError::ArithmeticOverflow)?;
        let mut slots = self.compute_open_slots(predecessor, prev_first_deadline)?;
        slots.extend(self.compute_open_slots(window, first_deadline)?);
        let open_slot_cap = self.open_slot_cap()?;

        // persist-before-send: the certificate, before anything acts on it
        if self.completion_tracker.cap() < boundary_cap {
            let cap = self.completion_tracker.jump_to(boundary_cap)?;
            self.outputs.push_back(ConductorOutput::CloseSlots { cap });
        }
        let cap = self.completion_tracker.cap();
        slots.retain(|slot, _| *slot >= cap && *slot >= open_slot_cap);

        info!(
            ?window,
            ?first_deadline,
            ?cap,
            opened = slots.len(),
            "installed window certificate"
        );
        if !slots.is_empty() {
            self.outputs.push_back(ConductorOutput::OpenSlots(slots));
        }
        self.installed = Some(certificate);
        self.enter_window(next_window_cap, overdue);
        Ok(true)
    }

    // Moves the open-window cap to `next_window_cap`: abandons the active
    // round for the one of that window and arms the certificate request.
    fn enter_window(&mut self, next_window_cap: WindowId, overdue: Timestamp) {
        self.open_window_cap = next_window_cap;
        self.deadline_agreement_manager.start_round(next_window_cap);
        self.arm_window_cert_request(overdue);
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
    type Message = ConductorMessage<A::Message, A::Decision>;

    fn handle_message(&mut self, at: Timestamp, sender: NodeId, message: Self::Message) {
        let result = match message {
            ConductorMessage::DeadlineAgreement(message) => {
                self.handle_deadline_agreement_msg(at, sender, message)
            }
            ConductorMessage::CapAdvance(CapAdvance { cap }) => {
                self.handle_cap_advance_msg(at, sender, cap)
            }
            ConductorMessage::WindowCert(certificate) => self.handle_window_cert(at, certificate),
            ConductorMessage::WindowCertRequest => {
                self.serve_window_cert(sender);
                Ok(())
            }
        };

        if let Err(error) = result {
            warn!(%error, ?sender, "failed to handle conductor message");
        }
    }

    fn handle_alarm(&mut self, at: Timestamp, alarm: Self::Alarm) {
        let result = match alarm {
            ConductorAlarm::Acs { window, timer } => {
                self.deadline_agreement_manager
                    .handle_timer(at, window, timer);
                self.try_run_deadline_agreement(at)
            }
            ConductorAlarm::RequestWindowCert => self.handle_window_cert_request_alarm(at),
        };

        if let Err(error) = result {
            warn!(%error, ?at, "failed to handle conductor alarm");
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
    use std::{cell::RefCell, collections::BTreeSet, convert::Infallible, rc::Rc, sync::Arc};

    use rand::{SeedableRng, rngs::StdRng, seq::SliceRandom};

    use super::{
        super::{
            message::{CadenceMessage, Inbound, Recipients},
            runtime::{CadenceRuntime, Runtime as _},
            slot::dummy::{DummySlotConsensus, DummySlotConsensusConfig},
            slot_manager::SlotManager,
            test_utils::dummy_index,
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

        fn submitter(
            _ctx: &Self::Context,
            _window: WindowId,
            _message: &Self::Message,
        ) -> Option<ValidatorIndex> {
            None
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

        fn has_pending_submission(&self) -> bool {
            false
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

        fn submitter(
            _ctx: &Self::Context,
            _window: WindowId,
            _message: &Self::Message,
        ) -> Option<ValidatorIndex> {
            None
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

        fn has_pending_submission(&self) -> bool {
            false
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
        let _ = drain_outputs(&mut conductor);
        conductor
    }

    // The windows whose instance was abandoned, in order
    type AbandonLog = Rc<RefCell<Vec<WindowId>>>;

    // A certificate that verifies as told, and whose first deadline may only
    // be read once it has
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct TestCert {
        window: WindowId,
        prev_first_deadline: Timestamp,
        first_deadline: Timestamp,
        valid: bool,
    }

    impl WindowDecision for TestCert {
        type Context = AbandonLog;

        fn window(&self) -> WindowId {
            self.window
        }

        fn prev_first_deadline(&self) -> Timestamp {
            self.prev_first_deadline
        }

        fn first_deadline(&self, _ctx: &AbandonLog) -> Timestamp {
            assert!(self.valid, "read the deadline of an unverified certificate");
            self.first_deadline
        }

        fn verify(&self, _ctx: &AbandonLog) -> bool {
            self.valid
        }
    }

    // A submission is valid when it names its submitter.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct TestSubmission {
        submitter: Option<ValidatorIndex>,
        proposal: DeadlineProposal,
    }

    // Never decides, so a window opens from a `WindowCert` alone. Its proposal
    // goes out as a submission that stays pending until it is abandoned.
    struct CertAcs {
        window: WindowId,
        abandoned: AbandonLog,
        pending: bool,
        outbox: Option<TestSubmission>,
    }

    impl Acs for CertAcs {
        type Input = DeadlineProposal;
        type Decision = TestCert;
        type Message = TestSubmission;
        type Timer = Infallible;
        type Context = AbandonLog;

        fn new(abandoned: &AbandonLog, window: WindowId) -> Self {
            Self {
                window,
                abandoned: abandoned.clone(),
                pending: false,
                outbox: None,
            }
        }

        fn submitter(
            _ctx: &AbandonLog,
            _window: WindowId,
            message: &TestSubmission,
        ) -> Option<ValidatorIndex> {
            message.submitter
        }

        fn propose(&mut self, proposal: DeadlineProposal) {
            self.pending = true;
            self.outbox = Some(TestSubmission {
                submitter: Some(ValidatorIndex::new_unchecked(0)),
                proposal,
            });
        }

        fn handle_message(&mut self, _sender: ValidatorIndex, _message: TestSubmission) {}

        fn handle_timer(&mut self, timer: Self::Timer) {
            match timer {}
        }

        fn abandon(&mut self) {
            self.pending = false;
            self.abandoned.borrow_mut().push(self.window);
        }

        fn decision(&self) -> Option<&TestCert> {
            None
        }

        fn has_pending_submission(&self) -> bool {
            self.pending
        }

        fn poll(&mut self) -> Option<AcsOutput<Self::Message, Self::Timer>> {
            self.outbox.take().map(AcsOutput::Broadcast)
        }
    }

    // Past genesis, with the log holding what is abandoned from here on.
    fn cert_conductor() -> (CadenceConductor<CertAcs>, AbandonLog) {
        let log = AbandonLog::default();
        let mut conductor =
            CadenceConductor::genesis(config(), validator_data(), log.clone()).unwrap();
        let _ = drain_outputs(&mut conductor);
        log.borrow_mut().clear();
        (conductor, log)
    }

    // A valid certificate with deadlines in nanoseconds past genesis.
    fn cert(window: u64, prev_first_deadline: u64, first_deadline: u64) -> TestCert {
        TestCert {
            window: WindowId(window),
            prev_first_deadline: genesis_plus(prev_first_deadline),
            first_deadline: genesis_plus(first_deadline),
            valid: true,
        }
    }

    fn receive_cert(
        conductor: &mut CadenceConductor<CertAcs>,
        certificate: &TestCert,
        time: u64,
    ) -> Vec<ConductorOutput<CadenceConductor<CertAcs>>> {
        conductor.handle_message(
            Timestamp::from_nanos(u128::from(time)),
            NodeId::dummy(1),
            ConductorMessage::WindowCert(certificate.clone()),
        );
        drain_outputs(conductor)
    }

    fn submission(
        window: u64,
        submitter: Option<NodeId>,
    ) -> ConductorMessage<TestSubmission, TestCert> {
        ConductorMessage::DeadlineAgreement(DeadlineAgreementMessage {
            window: WindowId(window),
            acs_message: TestSubmission {
                submitter: submitter.map(dummy_index),
                proposal: DeadlineProposal {
                    prev_deadline: GENESIS_DEADLINE,
                    deadline: genesis_plus(100),
                },
            },
        })
    }

    // What `CertAcs` broadcast as its own submissions.
    fn extract_proposals(
        outputs: &[ConductorOutput<CadenceConductor<CertAcs>>],
    ) -> Vec<(WindowId, DeadlineProposal)> {
        outputs
            .iter()
            .filter_map(|output| match output {
                ConductorOutput::Send(Outbound {
                    message: ConductorMessage::DeadlineAgreement(message),
                    ..
                }) => Some((message.window, message.acs_message.proposal)),
                _ => None,
            })
            .collect()
    }

    fn count_cert_requests<A: Acs<Input = DeadlineProposal>>(
        outputs: &[ConductorOutput<CadenceConductor<A>>],
    ) -> usize {
        outputs
            .iter()
            .filter(|output| {
                matches!(
                    output,
                    ConductorOutput::Send(Outbound {
                        message: ConductorMessage::WindowCertRequest,
                        ..
                    })
                )
            })
            .count()
    }

    fn extract_cert_replies<A: Acs<Input = DeadlineProposal>>(
        outputs: &[ConductorOutput<CadenceConductor<A>>],
    ) -> Vec<(NodeId, A::Decision)> {
        outputs
            .iter()
            .filter_map(|output| match output {
                ConductorOutput::Send(Outbound {
                    to: Recipients::Node(to),
                    message: ConductorMessage::WindowCert(certificate),
                    ..
                }) => Some((*to, certificate.clone())),
                _ => None,
            })
            .collect()
    }

    fn extract_request_alarms<A: Acs<Input = DeadlineProposal>>(
        outputs: &[ConductorOutput<CadenceConductor<A>>],
    ) -> Vec<Timestamp> {
        outputs
            .iter()
            .filter_map(|output| match output {
                ConductorOutput::ScheduleAlarm(due, ConductorAlarm::RequestWindowCert) => {
                    Some(*due)
                }
                _ => None,
            })
            .collect()
    }

    fn fire_request_alarm<A: Acs<Input = DeadlineProposal>>(
        conductor: &mut CadenceConductor<A>,
        at: Timestamp,
    ) -> Vec<ConductorOutput<CadenceConductor<A>>> {
        conductor.handle_alarm(at, ConductorAlarm::RequestWindowCert);
        drain_outputs(conductor)
    }

    fn timer_message(delay: u64) -> ConductorMessage<u64, NopDecision> {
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
            drain_outputs(&mut conductor).as_slice(),
            [
                ConductorOutput::OpenSlots(_),
                ConductorOutput::ScheduleAlarm(_, ConductorAlarm::RequestWindowCert),
            ]
        ));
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
    fn a_window_length_that_overflows_is_an_error_at_genesis() {
        let config = ConductorConfig::new(
            nz(2),
            nz(1),
            TimestampDelta::from_nanos(u64::MAX),
            GENESIS_DEADLINE,
            nz(2),
            DELTA,
        )
        .unwrap();
        assert_eq!(
            config.window_length(),
            Err(ConductorError::ArithmeticOverflow)
        );
        assert_eq!(
            CadenceConductor::<NopAcs>::genesis(config, validator_data(), WINDOW_LENGTH).err(),
            Some(ConductorError::ArithmeticOverflow)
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
        // Window-Certificate Delivery: overdue at D_1 + W tau - Delta
        assert_eq!(
            extract_request_alarms(&drain_outputs(&mut conductor)),
            [genesis_plus(99)]
        );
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
        assert!(matches!(
            drain_outputs(&mut conductor).as_slice(),
            [ConductorOutput::ScheduleAlarm(..)]
        ));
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
        let _ = drain_outputs(&mut conductor);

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
    fn deadline_selection_is_the_later_of_event_time_plus_delta_and_one_window_on() {
        let propose_at = |time: u64| {
            let (mut conductor, _) = cert_conductor();
            let mut outputs = Vec::new();
            for slot in 0..=7 {
                outputs = complete_slot(&mut conductor, slot, time).unwrap();
            }
            extract_proposals(&outputs)
        };
        let proposal = |deadline| DeadlineProposal {
            prev_deadline: GENESIS_DEADLINE,
            deadline: genesis_plus(deadline),
        };
        let genesis_nanos = u64::try_from(GENESIS_DEADLINE.as_nanos()).unwrap();

        // Normal Window Progression: on time, D* = D_prev + W tau
        assert_eq!(propose_at(200), [(WindowId(1), proposal(100))]);
        assert_eq!(
            propose_at(genesis_nanos + 99),
            [(WindowId(1), proposal(100))]
        );
        // Normal Window Progression: late, D* = t_cur + Delta
        assert_eq!(
            propose_at(genesis_nanos + 150),
            [(WindowId(1), proposal(151))]
        );
    }

    #[test]
    fn the_no_op_acs_keeps_the_window_spacing_whenever_it_is_proposed_to() {
        let mut conductor = conductor();

        let genesis_nanos = u64::try_from(GENESIS_DEADLINE.as_nanos()).unwrap();
        let mut outputs = Vec::new();
        for slot in 0..=7 {
            outputs = complete_slot(&mut conductor, slot, genesis_nanos + 150).unwrap();
        }

        // NopAcs stands in for agreement: D_prev + W tau, whatever is proposed
        assert_eq!(extract_open_slots(&outputs)[&Slot(10)], genesis_plus(100));
    }

    #[test]
    fn deadline_decision_opens_next_window_and_derives_first_slot() {
        let mut conductor = genesis::<MessageAcs>(config());
        let _ = drain_outputs(&mut conductor);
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
        // a peer's certificate rotates the round to window 2 before the alarm
        // fires
        conductor.handle_message(
            Timestamp::from_nanos(70),
            NodeId::dummy(1),
            ConductorMessage::WindowCert(NopDecision {
                window: WindowId(1),
                prev_first_deadline: GENESIS_DEADLINE,
                first_deadline: genesis_plus(100),
            }),
        );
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
        let _ = drain_outputs(&mut conductor);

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
    fn cap_advance_at_the_lag_threshold_jumps_the_cap_and_opens_nothing_before_a_certificate() {
        let (mut conductor, _) = cert_conductor();

        let outputs = receive_cap_advance(&mut conductor, 10, 100);

        assert_eq!(conductor.completed_cap(), Slot(10));
        assert_eq!(extract_closed_caps(&outputs), [Slot(10)]);
        // A jump is not a local finalization, so it announces nothing.
        assert!(extract_cap_advances(&outputs).is_empty());
        // Window Certificates and Installation: only an install opens slots
        assert_no_window_opened(&outputs);
        assert_eq!(conductor.open_window_cap(), WindowId(1));
        // chain-state handler: try_propose_next follows the new frontier
        assert_eq!(extract_proposals(&outputs).len(), 1);
        // chain-state handler: no request unless c is past the installed window
        assert_eq!(count_cert_requests(&outputs), 0);

        let outputs = receive_cert(&mut conductor, &cert(1, 0, 130), 110);

        // eq. slot-deadline: D_s = D_w + offset(s) tau, from the certificate
        let slots = extract_open_slots(&outputs);
        assert_eq!(
            slots.keys().copied().collect::<Vec<_>>(),
            (10..20).map(Slot).collect::<Vec<_>>()
        );
        assert_eq!(slots[&Slot(10)], genesis_plus(130));
        assert_eq!(slots[&Slot(19)], genesis_plus(220));
        // Monotone installation: the installed window advances, no frontier does
        assert_eq!(conductor.open_window_cap(), WindowId(2));
        assert_eq!(conductor.completed_cap(), Slot(10));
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
        let _ = drain_outputs(&mut conductor);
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
    fn cap_advance_spanning_two_windows_requests_a_certificate_and_opens_from_it_above_the_cap() {
        let (mut conductor, _) = cert_conductor();

        let outputs = receive_cap_advance(&mut conductor, 25, 100);

        assert_eq!(conductor.completed_cap(), Slot(25));
        assert_eq!(extract_closed_caps(&outputs), [Slot(25)]);
        // Window Certificates and Installation: only an install opens slots
        assert_no_window_opened(&outputs);
        assert_eq!(conductor.open_window_cap(), WindowId(1));
        // chain-state handler: every open slot the certificate covers retires
        assert_eq!(conductor.open_slot_count().unwrap(), 0);
        // chain-state handler: c past the installed window requests a certificate
        assert_eq!(count_cert_requests(&outputs), 1);

        let outputs = receive_cert(&mut conductor, &cert(2, 130, 260), 110);

        // Monotone installation: a direct jump over window 1, never opened
        assert_eq!(conductor.open_window_cap(), WindowId(3));
        // live-filter line: slots already committed are not opened
        let slots = extract_open_slots(&outputs);
        assert_eq!(
            slots.keys().copied().collect::<Vec<_>>(),
            (25..30).map(Slot).collect::<Vec<_>>()
        );
        // eq. slot-deadline: D_s = D_w + offset(s) tau, from the certificate
        assert_eq!(slots[&Slot(25)], genesis_plus(310));
        assert_eq!(slots[&Slot(29)], genesis_plus(350));
        // Live-range invariant: the cap is already past a_w, so it stays
        assert_eq!(conductor.completed_cap(), Slot(25));
        assert!(extract_closed_caps(&outputs).is_empty());
        // live-filter line: the live set is the uncommitted slots of the range
        assert_eq!(conductor.open_slot_count().unwrap(), 5);
    }

    #[test]
    fn a_jump_keeps_out_of_order_completions_at_or_above_the_new_cap() {
        let mut conductor = conductor();
        let _ = receive_cap_advance(&mut conductor, 10, 100);
        // chain-state handler: try_propose_next, which the no-op ACS decides on
        assert_eq!(conductor.open_window_cap(), WindowId(2));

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
    fn the_window_after_a_jump_is_proposed_on_the_certified_deadline() {
        let (mut conductor, _) = cert_conductor();
        let _ = receive_cap_advance(&mut conductor, 10, 100);
        let _ = receive_cert(&mut conductor, &cert(1, 0, 130), 110);

        let mut outputs = Vec::new();
        for slot in 10..=17 {
            outputs = complete_slot(&mut conductor, slot, 200 + slot).unwrap();
        }

        // Normal Window Progression: D_prev is copied from the installed window
        assert_eq!(
            extract_proposals(&outputs),
            [(
                WindowId(2),
                DeadlineProposal {
                    prev_deadline: genesis_plus(130),
                    deadline: genesis_plus(230),
                }
            )]
        );
    }

    #[test]
    fn a_far_jump_under_the_no_op_acs_opens_every_window_up_to_the_cap() {
        let mut conductor = conductor();

        let outputs = receive_cap_advance(&mut conductor, 25, 100);

        // each no-op decision readies the next proposal, D_prev + W tau apart
        assert_eq!(conductor.open_window_cap(), WindowId(3));
        let slots = extract_open_slots(&outputs);
        assert_eq!(
            slots.keys().copied().collect::<Vec<_>>(),
            (25..30).map(Slot).collect::<Vec<_>>()
        );
        assert_eq!(slots[&Slot(25)], genesis_plus(250));
        assert_eq!(count_cert_requests(&outputs), 0);
    }

    #[test]
    fn a_certificate_for_a_later_window_installs_with_certified_deadlines() {
        let (mut conductor, log) = cert_conductor();

        let outputs = receive_cert(&mut conductor, &cert(2, 130, 260), 110);

        // Monotone installation: a direct jump, without window 1's certificate
        assert_eq!(conductor.open_window_cap(), WindowId(3));
        // design, Install and serve, Install step 1: the cap rises to the
        // predecessor's sync boundary
        assert_eq!(conductor.completed_cap(), Slot(18));
        assert_eq!(extract_closed_caps(&outputs), [Slot(18)]);
        // A jump is not a local finalization, so it announces nothing.
        assert!(extract_cap_advances(&outputs).is_empty());

        let slots = extract_open_slots(&outputs);
        assert_eq!(
            slots.keys().copied().collect::<Vec<_>>(),
            (18..30).map(Slot).collect::<Vec<_>>()
        );
        // tail-deadlines line: D_s = D_{w-1} + offset(s) tau
        assert_eq!(slots[&Slot(18)], genesis_plus(210));
        assert_eq!(slots[&Slot(19)], genesis_plus(220));
        // window-deadlines line: D_s = D_w + offset(s) tau
        assert_eq!(slots[&Slot(20)], genesis_plus(260));
        assert_eq!(slots[&Slot(29)], genesis_plus(350));
        // retire-acs line: the instance at or below the window is abandoned
        assert_eq!(*log.borrow(), [WindowId(1)]);
        // Window-Certificate Delivery: overdue at D_w + W tau - Delta
        assert_eq!(extract_request_alarms(&outputs), [genesis_plus(359)]);
    }

    #[test]
    fn a_certificate_install_that_readies_the_next_window_proposes_at_once() {
        let (mut conductor, _) = cert_conductor();
        let _ = receive_cap_advance(&mut conductor, 28, 100);

        let outputs = receive_cert(&mut conductor, &cert(2, 130, 260), 110);

        assert_eq!(conductor.open_window_cap(), WindowId(3));
        // wc-receive line: install_window, then try_propose_next
        assert_eq!(
            extract_proposals(&outputs),
            [(
                WindowId(3),
                DeadlineProposal {
                    prev_deadline: genesis_plus(260),
                    deadline: genesis_plus(360),
                }
            )]
        );
    }

    #[test]
    fn a_certificate_for_the_next_window_raises_a_lagging_cap_to_the_sync_boundary() {
        let (mut conductor, _) = cert_conductor();
        let _ = complete_slot(&mut conductor, 0, 100).unwrap();

        let outputs = receive_cert(&mut conductor, &cert(1, 0, 130), 110);

        // design, Install and serve, Install step 1: the cap rises to the
        // predecessor's sync boundary
        assert_eq!(conductor.completed_cap(), Slot(8));
        assert_eq!(extract_closed_caps(&outputs), [Slot(8)]);
        // slots 8 and 9 stay open on their genesis deadlines, not opened again
        assert_eq!(
            extract_open_slots(&outputs)
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            (10..20).map(Slot).collect::<Vec<_>>()
        );
        assert_eq!(conductor.open_slot_count().unwrap(), 12);
    }

    #[test]
    fn a_certificate_that_does_not_verify_installs_nothing() {
        let (mut conductor, log) = cert_conductor();
        let forged = TestCert {
            valid: false,
            ..cert(2, 130, 260)
        };

        // `TestCert` panics if its deadline is read, as a real one may
        let outputs = receive_cert(&mut conductor, &forged, 110);

        // wc-receive line: only a valid window certificate is installed
        assert!(outputs.is_empty());
        assert_eq!(conductor.open_window_cap(), WindowId(1));
        assert_eq!(conductor.completed_cap(), Slot(0));
        assert!(log.borrow().is_empty());
        conductor.handle_message(
            Timestamp::from_nanos(120),
            NodeId::dummy(1),
            ConductorMessage::WindowCertRequest,
        );
        assert!(drain_outputs(&mut conductor).is_empty());
    }

    #[test]
    fn an_older_or_equal_certificate_changes_nothing() {
        let (mut conductor, log) = cert_conductor();
        let installed = cert(2, 130, 260);
        let _ = receive_cert(&mut conductor, &installed, 110);

        let forged = TestCert {
            valid: false,
            ..cert(1, 0, 100)
        };
        for stale in [
            installed.clone(),
            cert(2, 130, 300),
            cert(1, 0, 130),
            forged,
        ] {
            // install line: a window at or below the installed one returns
            assert!(receive_cert(&mut conductor, &stale, 120).is_empty());
        }
        assert_eq!(conductor.open_window_cap(), WindowId(3));
        assert_eq!(conductor.completed_cap(), Slot(18));
        assert_eq!(*log.borrow(), [WindowId(1)]);

        let peer = NodeId::dummy(1);
        conductor.handle_message(
            Timestamp::from_nanos(130),
            peer,
            ConductorMessage::WindowCertRequest,
        );
        // Window-certificate service: replaced only with a newer one
        assert_eq!(
            extract_cert_replies(&drain_outputs(&mut conductor)),
            [(peer, installed)]
        );
    }

    #[test]
    fn a_certificate_request_is_answered_once_with_the_newest_certificate() {
        let (mut conductor, _) = cert_conductor();
        let peer = NodeId::dummy(2);
        let request = |conductor: &mut CadenceConductor<CertAcs>| {
            conductor.handle_message(
                Timestamp::from_nanos(200),
                peer,
                ConductorMessage::WindowCertRequest,
            );
            drain_outputs(conductor)
        };

        // the genesis window has no certificate to serve
        assert!(request(&mut conductor).is_empty());

        let _ = receive_cert(&mut conductor, &cert(1, 0, 130), 110);
        let newest = cert(3, 260, 390);
        let _ = receive_cert(&mut conductor, &newest, 120);

        // serve-window line: reply to the requester with wc_i
        let outputs = request(&mut conductor);
        assert_eq!(outputs.len(), 1);
        assert_eq!(extract_cert_replies(&outputs), [(peer, newest)]);
    }

    #[test]
    fn a_stale_submission_is_answered_once_and_only_to_its_own_sender() {
        let (mut conductor, _) = cert_conductor();
        let submitter = NodeId::dummy(3);
        let receive = |conductor: &mut CadenceConductor<CertAcs>, sender, message| {
            conductor.handle_message(Timestamp::from_nanos(200), sender, message);
            drain_outputs(conductor)
        };

        // nothing is installed yet, so nothing is stale
        assert!(receive(&mut conductor, submitter, submission(1, Some(submitter))).is_empty());

        let installed = cert(2, 130, 260);
        let _ = receive_cert(&mut conductor, &installed, 110);

        for window in [1, 2] {
            // serve-stale line: a valid submission to w' <= window_i gets wc_i
            let outputs = receive(
                &mut conductor,
                submitter,
                submission(window, Some(submitter)),
            );
            assert_eq!(outputs.len(), 1);
            assert_eq!(
                extract_cert_replies(&outputs),
                [(submitter, installed.clone())]
            );
        }

        // design, Install and serve, Serve: answered only when the network
        // sender is the submitter, so a relay gets none
        let relay = NodeId::dummy(1);
        assert!(receive(&mut conductor, relay, submission(1, Some(submitter))).is_empty());
        // serve-stale line: only a valid submission is answered
        assert!(receive(&mut conductor, submitter, submission(1, None)).is_empty());
        // a submission to the window being agreed on is for its instance
        assert!(receive(&mut conductor, submitter, submission(3, Some(submitter))).is_empty());
    }

    #[test]
    fn an_overdue_validator_requests_the_certificate_every_interval_until_it_installs() {
        let (mut conductor, _) = cert_conductor();

        // the genesis arm is due at 99; an alarm of any earlier arm is dropped
        assert!(fire_request_alarm(&mut conductor, genesis_plus(98)).is_empty());

        for due in [99, 103, 107] {
            let outputs = fire_request_alarm(&mut conductor, genesis_plus(due));
            // bootstrap-periodic line: every rho_wc while overdue and unsubmitted
            assert_eq!(count_cert_requests(&outputs), 1);
            assert_eq!(extract_request_alarms(&outputs), [genesis_plus(due + 4)]);
            assert_eq!(outputs.len(), 2);
        }

        let outputs = receive_cert(&mut conductor, &cert(1, 0, 130), 110);
        assert_eq!(extract_request_alarms(&outputs), [genesis_plus(229)]);

        // Window-Certificate Delivery: requests end once a newer window installs
        assert!(fire_request_alarm(&mut conductor, genesis_plus(111)).is_empty());
        assert!(fire_request_alarm(&mut conductor, genesis_plus(228)).is_empty());
        // Window-Certificate Delivery: overdue again at D_w + W tau - Delta
        let outputs = fire_request_alarm(&mut conductor, genesis_plus(229));
        assert_eq!(count_cert_requests(&outputs), 1);
        assert_eq!(extract_request_alarms(&outputs), [genesis_plus(233)]);
    }

    #[test]
    fn an_install_already_overdue_leaves_one_request_per_interval() {
        let (mut conductor, _) = cert_conductor();
        let _ = fire_request_alarm(&mut conductor, genesis_plus(300));

        // installed at 302 with the next window overdue since 229: the earlier
        // chain's alarm at 304 and the new one both fire
        let certificate = cert(1, 0, 130);
        conductor.handle_message(
            genesis_plus(302),
            NodeId::dummy(1),
            ConductorMessage::WindowCert(certificate),
        );
        let _ = drain_outputs(&mut conductor);

        let outputs = fire_request_alarm(&mut conductor, genesis_plus(302));
        assert_eq!(count_cert_requests(&outputs), 1);
        assert_eq!(extract_request_alarms(&outputs), [genesis_plus(306)]);
        assert!(fire_request_alarm(&mut conductor, genesis_plus(304)).is_empty());
        assert_eq!(
            count_cert_requests(&fire_request_alarm(&mut conductor, genesis_plus(306))),
            1
        );
    }

    #[test]
    fn a_pending_submission_stands_in_for_the_request() {
        let (mut conductor, _) = cert_conductor();
        let mut outputs = Vec::new();
        for slot in 0..=7 {
            outputs = complete_slot(&mut conductor, slot, 100 + slot).unwrap();
        }
        assert_eq!(extract_proposals(&outputs).len(), 1);

        let outputs = fire_request_alarm(&mut conductor, genesis_plus(99));
        // bootstrap-periodic line: a pending submission doubles as the request
        assert_eq!(count_cert_requests(&outputs), 0);
        // the alarm goes on: only an install ends it
        assert_eq!(extract_request_alarms(&outputs), [genesis_plus(103)]);
    }

    #[test]
    fn a_proposer_whose_acs_submitted_nothing_still_requests() {
        // `TimerAcs` drops its proposal as `MvbaAcs` does outside the committee
        let mut conductor = timer_conductor();
        for slot in 0..=7 {
            let _ = complete_slot(&mut conductor, slot, 100 + slot).unwrap();
        }

        let outputs = fire_request_alarm(&mut conductor, genesis_plus(99));
        // bootstrap-periodic line: without a submission the request is explicit
        assert_eq!(count_cert_requests(&outputs), 1);
        assert_eq!(extract_request_alarms(&outputs), [genesis_plus(103)]);
    }
}
