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

use monad_mcp_common::{Slot, SlotDeadline, Timestamp};
use monad_pq_chorus::{
    PqEvent, PqHalt, PqLocalOut, QuantumChorus,
    da::{ChorusDAEvent, PqDACommand},
};

use super::Component;
use crate::cadence::{
    CadenceOutput as LocalOut, CadenceRuntime, CadenceWireMsg, Inbound, Outbound, Runtime as _,
    SlotLifecycle, SlotManager,
    conductor::{CadenceConductor, acs::nop::NopAcs},
    types::EpochHandle,
};

pub type Conductor = CadenceConductor<NopAcs<SlotDeadline>>;
pub type PqCadenceWireMsg = CadenceWireMsg<QuantumChorus, Conductor>;

pub enum PqCadenceInput {
    Message(Inbound<PqCadenceWireMsg>),
    DAEvent(Slot, ChorusDAEvent),
}

pub enum PqCadenceOutput {
    Outbound(Outbound<PqCadenceWireMsg>),
    Lifecycle(SlotLifecycle),
    DACommand(Slot, PqDACommand),
    // the slot's observer channel (§3.2): speculation, finalization, evidence
    Event(Timestamp, Slot, PqEvent),
    // the slot halted and closed (D4), after its finalization
    Halted(Timestamp, Slot, PqHalt),
}

// the unchanged cadence runtime over QuantumChorus
pub struct PqCadence {
    runtime: CadenceRuntime<QuantumChorus, Conductor>,
    // the time of the latest input, which stamps the events it causes
    now: Timestamp,
}

impl PqCadence {
    pub fn new(
        slot_manager: SlotManager<QuantumChorus>,
        conductor: Conductor,
        epoch_handle: EpochHandle,
    ) -> Self {
        Self {
            runtime: CadenceRuntime::new(slot_manager, conductor, epoch_handle),
            now: Timestamp::GENESIS,
        }
    }
}

impl Component for PqCadence {
    type Input = PqCadenceInput;
    type Output = PqCadenceOutput;

    fn handle(&mut self, now: Timestamp, input: PqCadenceInput) {
        self.now = now;
        match input {
            PqCadenceInput::Message(inbound) => self.runtime.receive(now, inbound),
            PqCadenceInput::DAEvent(slot, event) => self.runtime.handle_input(now, (slot, event)),
        }
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.runtime.next_due()
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.now = now;
        self.runtime.handle_due(now);
    }

    // The ledger hangs on PqEvent::Final, so every runtime output is matched
    // by name: the runtime drops CommitOptimistic data, which pq never emits.
    fn poll(&mut self) -> Option<PqCadenceOutput> {
        if let Some(outbound) = self.runtime.poll_msg() {
            return Some(PqCadenceOutput::Outbound(outbound));
        }
        let output = match self.runtime.poll_output()? {
            LocalOut::Lifecycle(event) => PqCadenceOutput::Lifecycle(event),
            LocalOut::Local(slot, PqLocalOut::DA(command)) => {
                PqCadenceOutput::DACommand(slot, command)
            }
            LocalOut::Local(slot, PqLocalOut::Event(event)) => {
                PqCadenceOutput::Event(self.now, slot, event)
            }
            LocalOut::Finalized(slot, halt) => PqCadenceOutput::Halted(self.now, slot, halt),
            // OptimisticCommitData is Infallible
            LocalOut::CommitOptimistic(slot) => unreachable!("optimistic commit of {slot:?}"),
        };
        Some(output)
    }
}
