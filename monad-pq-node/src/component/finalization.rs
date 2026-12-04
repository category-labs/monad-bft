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

use monad_mcp_common::{Slot, Timestamp};
use monad_pq_chorus::types::ProposalIndex;

use super::Component;
use crate::{
    cadence::{SlotLifecycle, types::ProposalId},
    da::Resolved,
    finalization::{PqFinal, PqFinalizationCollector, PqFinalizedSlot},
};

pub enum PqFinalizationInput {
    Lifecycle(SlotLifecycle),
    // `ln:qv:speculate`, stamped when cadence emitted it
    Speculative(Timestamp, Slot),
    // `PqEvent::Final`, stamped when cadence emitted it
    Final(Timestamp, Slot, PqFinal),
    Resolved {
        at: Timestamp,
        slot: Slot,
        j: ProposalIndex,
        pid: ProposalId,
        message: Resolved,
    },
}

impl Component for PqFinalizationCollector {
    type Input = PqFinalizationInput;
    type Output = PqFinalizedSlot;

    fn handle(&mut self, _now: Timestamp, input: PqFinalizationInput) {
        match input {
            PqFinalizationInput::Lifecycle(event) => self.handle_lifecycle(event),
            PqFinalizationInput::Speculative(at, slot) => self.handle_speculative(at, slot),
            PqFinalizationInput::Final(at, slot, finalized) => {
                self.handle_final(at, slot, finalized);
            }
            PqFinalizationInput::Resolved {
                at,
                slot,
                j,
                pid,
                message,
            } => self.handle_resolved(at, slot, j, pid, message),
        }
    }

    fn poll(&mut self) -> Option<PqFinalizedSlot> {
        PqFinalizationCollector::poll(self)
    }
}
