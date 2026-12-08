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

//! The cadence: Quantum Chorus slots on the fixed schedule
//! (`FixedScheduleRuntime`, docs/pq-fixed-schedule.md §8).

use monad_mcp_common::{Slot, Timestamp};
use monad_pq_chorus::{
    PqEvent, PqHalt, PqLocalOut, PqPath,
    da::{ChorusDAEvent, PqDACommand},
    schedule::{FixedScheduleRuntime, FixedScheduleWire, Lifecycle, RuntimeStats, ScheduleOutput},
    types::Metablock,
};

use super::Component;
use crate::cadence::{Inbound, Outbound, Runtime as _};

pub type PqCadenceWireMsg = FixedScheduleWire;

pub enum PqCadenceInput {
    Message(Inbound<PqCadenceWireMsg>),
    DAEvent(Slot, ChorusDAEvent),
}

pub enum PqCadenceOutput {
    Outbound(Outbound<PqCadenceWireMsg>),
    Lifecycle(Lifecycle),
    DACommand(Slot, PqDACommand),
    // the slot's observer channel (§3.2): speculation, finalization, evidence
    Event(Timestamp, Slot, PqEvent),
    // the slot halted and closed (D4), after its finalization
    Halted(Timestamp, Slot, PqHalt),
    // the in-order log grew by this slot: every slot below is appended
    Appended {
        at: Timestamp,
        slot: Slot,
        metablock: Metablock,
        path: PqPath,
    },
}

pub struct PqCadence {
    runtime: FixedScheduleRuntime,
    // the time of the latest input, which stamps the events it causes
    now: Timestamp,
}

impl PqCadence {
    pub fn new(runtime: FixedScheduleRuntime, now: Timestamp) -> Self {
        Self { runtime, now }
    }

    pub fn runtime(&self) -> &FixedScheduleRuntime {
        &self.runtime
    }

    pub fn stats(&self) -> RuntimeStats {
        self.runtime.stats()
    }
}

impl Component for PqCadence {
    type Input = PqCadenceInput;
    type Output = PqCadenceOutput;

    fn handle(&mut self, now: Timestamp, input: PqCadenceInput) {
        // inputs are stamped by the node's clock, which never runs back
        self.now = now.max(self.now);
        let now = self.now;
        match input {
            PqCadenceInput::Message(inbound) => self.runtime.receive(now, inbound),
            PqCadenceInput::DAEvent(slot, event) => self.runtime.handle_input(now, (slot, event)),
        }
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.runtime.next_due()
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.now = now.max(self.now);
        self.runtime.handle_due(self.now);
    }

    fn poll(&mut self) -> Option<PqCadenceOutput> {
        if let Some(outbound) = self.runtime.poll_msg() {
            return Some(PqCadenceOutput::Outbound(outbound));
        }
        let output = match self.runtime.poll_output()? {
            ScheduleOutput::Lifecycle(event) => PqCadenceOutput::Lifecycle(event),
            ScheduleOutput::Local(slot, PqLocalOut::DA(command)) => {
                PqCadenceOutput::DACommand(slot, command)
            }
            ScheduleOutput::Local(slot, PqLocalOut::Event(event)) => {
                PqCadenceOutput::Event(self.now, slot, event)
            }
            ScheduleOutput::Halted(slot, halt) => PqCadenceOutput::Halted(self.now, slot, halt),
            ScheduleOutput::Appended {
                slot,
                metablock,
                path,
            } => PqCadenceOutput::Appended {
                at: self.now,
                slot,
                metablock,
                path,
            },
        };
        Some(output)
    }
}
