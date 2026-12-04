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

pub mod dummy;
pub mod gate;

pub use gate::{CapAdvance, ConductorError, ConductorMessage, GateConductor, GateConfig};

use super::{
    message::Outbound,
    types::{self, NodeId, Slot, Timestamp},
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConductorOutput<C>
where
    C: Conductor,
{
    Send(Outbound<C::Message>),
    ScheduleAlarm(Timestamp, C::Alarm),

    // Participate in a slot, with its deadline. Slots open in order.
    OpenSlot { slot: Slot, deadline: Timestamp },

    // The deadline of a slot that is not open passed: decline it.
    DeclineSlot { slot: Slot, deadline: Timestamp },

    // Close all slots strictly earlier than the cap.
    CloseSlots { cap: Slot },
}
