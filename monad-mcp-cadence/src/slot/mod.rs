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

mod availability;
pub mod chorus;
pub mod context;
pub mod dummy;
pub mod fallback;
mod fast;
pub mod range;

use super::{
    message::{Outbound, SlotRecipients},
    types::{
        self, EpochHandle, NodeCredential, NodeId, Slot, SlotOutOfBound, SlotScoped, TimestampDelta,
    },
};

/// A single-slot consensus algorithm
pub trait SlotConsensus: Sized {
    // the same for each slot
    type Config;
    // what an instance knows about its one slot
    type Context;

    type Message: Clone + SlotScoped;
    type Timer: PartialEq + Eq + std::hash::Hash + Clone;
    type OptimisticCommitData: Clone;
    type FinalizationData: Clone;

    type LocalIn;
    type LocalOut: Clone;

    fn context_at(
        config: &Self::Config,
        slot: Slot,
        epoch_handle: &EpochHandle,
    ) -> Result<Self::Context, SlotOutOfBound>;

    /// An instance starts out not participating.
    fn new(context: Self::Context) -> Self;

    /// The slot is opened: participate from now on. `late_by` is how long
    /// after the deadline the slot opened, zero if before it.
    fn participate(&mut self, late_by: TimestampDelta);

    /// Called on the deadline of the slot. An instance that does not
    /// participate declines the slot. A second call does nothing.
    fn handle_deadline(&mut self);

    /// Handle a received message from a peer.
    fn handle_message(&mut self, sender: NodeId, message: Self::Message);

    /// Handle a timer event.
    fn handle_timer(&mut self, _timer: Self::Timer) {}

    /// Handle an local input
    fn handle_input(&mut self, _input: Self::LocalIn) {}

    /// Poll for output actions to be taken by the conductor.
    fn poll(&mut self) -> Option<SlotOutput<Self>>;

    // ---- range messages (design §7); the defaults opt out ----

    /// The credential this validator signs range messages with. Some if
    /// the instance takes range messages: the runtime then declines a slot
    /// without creating an instance, and handles it by range messages until
    /// a per-slot message or input materializes it. None keeps an instance
    /// for every declined slot.
    fn range_credential(_config: &Self::Config) -> Option<&NodeCredential> {
        None
    }

    /// The deadline, declined by a range vote already sent: as
    /// `handle_deadline`, without sending the per-slot vote again.
    fn handle_covered_deadline(&mut self) {
        self.handle_deadline();
    }

    /// Whether this validator's commit vote for the slot is cast, and is
    /// the empty one: the own range commit may then hold the slot.
    fn committed_empty(&self) -> bool {
        false
    }

    /// A range message whose range contains the slot, from a validator of
    /// the slot. The runtime checked its signature, and that a certificate
    /// covers its range uniformly.
    fn handle_range(&mut self, _sender: NodeId, _message: &range::RangeMessage) {}

    /// What an instance outputs on finalizing empty by `qc`; the runtime
    /// finalizes a slot without an instance with it.
    fn empty_finalization(_qc: fast::FastCommitQc) -> Option<Self::FinalizationData> {
        None
    }
}

#[derive(Clone)]
pub enum SlotOutput<S: SlotConsensus> {
    /// (Re-)schedule a timer event to trigger on now+Delta. When
    /// scheduling the same timer event multiple times, the last one
    /// wins.
    ScheduleTimer(TimestampDelta, S::Timer),

    /// Send a message to validators of the slot. A recipient can be this
    /// validator: the message then comes back through handle_message.
    Send(Outbound<S::Message, SlotRecipients>),

    /// Effect directed at a local component
    Local(S::LocalOut),

    /// Signal execution for optimistic execution
    CommitOptimistic(S::OptimisticCommitData),

    /// Finalize the slot. Signal conductor for slot closure.
    Finalize(S::FinalizationData),

    /// Report an unrecoverable fault raised within the slot. Signal
    /// conductor for slot closure.
    Fault { reason: String },
}
