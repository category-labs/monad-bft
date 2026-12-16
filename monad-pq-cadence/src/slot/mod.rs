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

//! The single-slot consensus trait of the PQ runtime, duplicated from
//! monad_mcp_cadence::slot::SlotConsensus. It differs in three ways: every
//! handler takes `now` (Coda keeps absolute timers), finalizing (`Commit`) is
//! separate from completion (`Halt`, paper §6), and an instance persists its
//! record and is rebuilt from it.

mod availability;
pub mod chorus;
mod context;
mod fallback;
mod pins;
mod rounds;
#[cfg(test)]
pub(crate) mod test_util;

use monad_mcp_common::{SlotRecipients, SlotScoped};
use monad_mcp_epoch::stub::{EpochHandle, SlotOutOfBound};
use monad_pq_api::{CommitPath, Metablock, NodeId, Outbound, Slot, Timestamp};

use crate::message::RangeKind;

pub trait PqSlotConsensus: Sized {
    type Config;
    type Context;
    type Message: SlotScoped;
    type Timer;
    type LocalIn;
    type LocalOut;
    type Persist: Clone;

    fn context_at(
        config: &Self::Config,
        slot: Slot,
        epoch_handle: &EpochHandle,
    ) -> Result<Self::Context, SlotOutOfBound>;

    fn new(context: Self::Context, deadline: Timestamp) -> Self;

    // rebuilt from its persisted record; it sends nothing before `resume`
    fn recover(context: Self::Context, deadline: Timestamp, record: Self::Persist) -> Self;

    // after recovery: re-initiate own broadcasts, replay the commit and the
    // halt, and continue
    fn resume(&mut self, now: Timestamp);

    fn is_halted(&self) -> bool;

    fn handle_deadline(&mut self, now: Timestamp);

    fn handle_message(&mut self, now: Timestamp, sender: NodeId, message: Self::Message);

    fn handle_timer(&mut self, now: Timestamp, timer: Self::Timer);

    fn handle_input(&mut self, now: Timestamp, input: Self::LocalIn);

    fn poll(&mut self) -> Option<PqSlotOutput<Self>>;
}

pub enum PqSlotOutput<S: PqSlotConsensus> {
    // a wake at an absolute time; a stale wake is harmless
    ScheduleAt(Timestamp, S::Timer),
    Send(Outbound<S::Message, SlotRecipients>),
    Local(S::LocalOut),
    SpeculativeCommit(Metablock),
    // finalized, at most once and before Halt
    Commit(Metablock, CommitPath),
    // the record changed; it is written before the outputs of the same call
    // are released
    Persist(S::Persist),
    // an own message of this kind with every entry ⊥, cast at or after the
    // deadline: it is not sent per slot but in the validator's range
    Ranged(RangeKind),
    // halted: the slot is complete and its instance is dropped
    Halt,
}
