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

//! Duplicated from monad_mcp_cadence::slot_manager over PqSlotConsensus.
//! A halted slot is closed (its instance dropped); the cap is the agreed cap.

use std::collections::{BTreeMap, BTreeSet};

use monad_mcp_epoch::stub::EpochHandle;
use monad_pq_api::{Slot, Timestamp};
use tracing::warn;

use super::slot::{PqSlotConsensus, PqSlotOutput};

pub struct SlotManager<S: PqSlotConsensus> {
    slots: BTreeMap<Slot, S>,
    closed_slots: BTreeSet<Slot>,
    cap: Slot,
    config: S::Config,
    epoch_handle: EpochHandle,
}

impl<S: PqSlotConsensus> SlotManager<S> {
    pub fn new(config: S::Config, epoch_handle: EpochHandle) -> Self {
        Self {
            slots: BTreeMap::new(),
            closed_slots: BTreeSet::new(),
            cap: Slot::MIN,
            config,
            epoch_handle,
        }
    }

    pub fn set_epoch(&mut self, epoch_handle: EpochHandle) {
        self.epoch_handle = epoch_handle;
    }

    pub fn epoch_handle(&self) -> &EpochHandle {
        &self.epoch_handle
    }

    // Some(record): rebuild the instance from it
    pub fn open(&mut self, slot: Slot, deadline: Timestamp, record: Option<S::Persist>) -> bool {
        if slot < self.cap || self.closed_slots.contains(&slot) || self.slots.contains_key(&slot) {
            return false;
        }
        let Ok(context) = S::context_at(&self.config, slot, &self.epoch_handle) else {
            warn!(?slot, "refuse to open a slot out of bound");
            return false;
        };
        let instance = match record {
            Some(record) => S::recover(context, deadline, record),
            None => S::new(context, deadline),
        };
        self.slots.insert(slot, instance);
        true
    }

    pub fn slot_instance(&mut self, slot: Slot) -> Option<&mut S> {
        if slot < self.cap || self.closed_slots.contains(&slot) {
            return None;
        }
        self.slots.get_mut(&slot)
    }

    pub fn poll_any(&mut self) -> Option<(Slot, PqSlotOutput<S>)> {
        for (slot, instance) in self.slots.iter_mut() {
            if let Some(output) = instance.poll() {
                return Some((*slot, output));
            }
        }
        None
    }

    // the slots below the cap whose instances had not halted: the cap halts them
    pub fn advance_cap(&mut self, cap: Slot) -> Vec<Slot> {
        self.cap = self.cap.max(cap);
        let closed = &self.closed_slots;
        let below = self.slots.range(..self.cap).map(|(slot, _)| *slot);
        let halted = below.filter(|slot| !closed.contains(slot)).collect();
        self.slots = self.slots.split_off(&self.cap);
        self.closed_slots = self.closed_slots.split_off(&self.cap);
        halted
    }

    // drops the instance once its outputs are drained
    pub fn close(&mut self, slot: Slot) {
        if slot < self.cap {
            return;
        }
        self.closed_slots.insert(slot);
    }

    pub fn drop_closed(&mut self) {
        let closed = &self.closed_slots;
        self.slots.retain(|slot, _| !closed.contains(slot));
    }
}
