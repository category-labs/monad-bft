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

use std::collections::{BTreeMap, BTreeSet};

use super::{
    slot::{SlotConsensus, SlotOutput},
    types::{EpochHandle, Slot},
};

pub struct SlotManager<S>
where
    S: SlotConsensus,
{
    slots: BTreeMap<Slot, S>,

    closed_slots: BTreeSet<Slot>,
    cap: Slot,

    // local inputs for slots without an instance yet, replayed into the
    // instance on creation
    pending_inputs: BTreeMap<Slot, Vec<S::LocalIn>>,

    config: S::Config,
    epoch_handle: EpochHandle,
}

impl<S> SlotManager<S>
where
    S: SlotConsensus,
{
    pub fn new(config: S::Config, epoch_handle: EpochHandle) -> Self {
        Self {
            slots: BTreeMap::new(),
            closed_slots: BTreeSet::new(),
            cap: Slot::MIN,
            pending_inputs: BTreeMap::new(),
            config,
            epoch_handle,
        }
    }

    /// The instance of a slot, created if it has none. An instance exists
    /// from the earlier of opening and declining until the cap passes it.
    pub fn get_or_create(&mut self, slot: Slot) -> Option<&mut S> {
        if slot < self.cap {
            tracing::warn!("Refuse to create a slot below the cap: {:?}", slot);
            return None;
        } else if self.closed_slots.contains(&slot) {
            tracing::warn!("Refuse to create an already-closed slot: {:?}", slot);
            return None;
        }

        if !self.slots.contains_key(&slot) {
            let Ok(context) = S::context_at(&self.config, slot, &self.epoch_handle) else {
                tracing::warn!("Refuse to create a slot out of bound: {:?}", slot);
                return None;
            };
            let mut instance = S::new(context);
            for input in self.pending_inputs.remove(&slot).into_iter().flatten() {
                instance.handle_input(input);
            }
            self.slots.insert(slot, instance);
        }

        self.slots.get_mut(&slot)
    }

    /// The instance for a created, not-yet-closed slot, if any.
    pub fn slot_instance(&mut self, slot: Slot) -> Option<&mut S> {
        if slot < self.cap || self.closed_slots.contains(&slot) {
            return None;
        }

        self.slots.get_mut(&slot)
    }

    /// Hands a local input to the slot's instance, or keeps it for the
    /// instance to come. Dropped for a closed slot.
    pub fn handle_input(&mut self, slot: Slot, input: S::LocalIn) {
        if slot < self.cap || self.closed_slots.contains(&slot) {
            return;
        }

        match self.slots.get_mut(&slot) {
            Some(instance) => instance.handle_input(input),
            None => self.pending_inputs.entry(slot).or_default().push(input),
        }
    }

    pub fn poll_any(&mut self) -> Option<(Slot, SlotOutput<S>)> {
        for (slot, instance) in self.slots.iter_mut() {
            if let Some(output) = instance.poll() {
                return Some((*slot, output));
            }
        }

        None
    }

    pub fn advance_cap(&mut self, cap: Slot) {
        let cap = self.cap.max(cap); // refuse regression
        self.cap = cap;

        let retained_slots = self.slots.split_off(&cap); // slots >= cap
        let expired_slots = std::mem::replace(&mut self.slots, retained_slots);
        // maybe signal slot close events
        drop(expired_slots);

        self.closed_slots = self.closed_slots.split_off(&cap);
        self.pending_inputs = self.pending_inputs.split_off(&cap);
    }

    pub fn close(&mut self, slot: Slot) {
        if slot < self.cap {
            return;
        }

        self.closed_slots.insert(slot);
    }
}
