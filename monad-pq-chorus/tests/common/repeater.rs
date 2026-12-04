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

//! The node's post-halt Repeater (§7), emulated: a halted slot's
//! `Finalized(x)` is re-broadcast every interval while the slot is at least
//! `cap − retention`.

use std::collections::BTreeMap;

use monad_mcp_cadence::stub::{CadenceMessage, Outbound};
use monad_mcp_common::{Slot, SlotRecipients, Timestamp, TimestampDelta};
use monad_pq_chorus::{PqHalt, PqMessage, PqSlotMessage, types::Metablock};

use super::Wire;

pub struct Repeater {
    halted: BTreeMap<Slot, Metablock>,
    retention: u64,
    interval: TimestampDelta,
    next: Timestamp,
    num_validators: usize,
}

impl Repeater {
    pub fn new(interval: TimestampDelta, retention: u64, num_validators: usize) -> Self {
        Self {
            halted: BTreeMap::new(),
            retention,
            interval,
            next: Timestamp::GENESIS + interval,
            num_validators,
        }
    }

    /// A slot halted: keep its Finalized message alive.
    pub fn record(&mut self, slot: Slot, halt: &PqHalt) {
        self.halted.insert(slot, halt.metablock.clone());
    }

    /// Drop the halts below the retention.
    pub fn cap_advance(&mut self, cap: Slot) {
        let floor = Slot(cap.get().saturating_sub(self.retention));
        self.halted.retain(|slot, _| *slot >= floor);
    }

    pub fn next_due(&self) -> Option<Timestamp> {
        (!self.halted.is_empty()).then_some(self.next)
    }

    /// The re-broadcasts due at `now`.
    pub fn tick(&mut self, now: Timestamp) -> Vec<Outbound<Wire>> {
        if now < self.next {
            return Vec::new();
        }
        self.next = now + self.interval;
        self.halted
            .iter()
            .map(|(slot, x)| {
                let message = PqSlotMessage {
                    slot: *slot,
                    message: PqMessage::Finalized(x.clone()),
                };
                Outbound {
                    to: SlotRecipients::Broadcast.at(*slot, self.num_validators),
                    message: CadenceMessage::Slot(message),
                    qos: Default::default(),
                }
            })
            .collect()
    }
}
