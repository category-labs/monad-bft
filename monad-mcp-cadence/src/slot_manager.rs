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

use std::collections::BTreeMap;

use super::{
    range_store::SlotRanges,
    slot::{SlotConsensus, SlotOutput},
    types::{EpochHandle, Slot, SlotRange},
};

// Local inputs are kept for a slot without an instance only below
// cap + PENDING_HORIZON, and at most PENDING_PER_SLOT of them per slot: a
// source of inputs for slots far ahead cannot grow the buffer without bound.
// In the node, availability events come only for slots opened or declined,
// which have an instance; the buffer serves runtimes that feed inputs
// ahead of the slot.
const PENDING_HORIZON: u64 = 256;
const PENDING_PER_SLOT: usize = 64;

pub struct SlotManager<S>
where
    S: SlotConsensus,
{
    slots: BTreeMap<Slot, S>,

    // as runs: a stall's slots finalized without an instance are one
    closed_slots: SlotRanges,
    cap: Slot,

    // local inputs for slots without an instance yet, replayed into the
    // instance on creation; bounded by PENDING_HORIZON and PENDING_PER_SLOT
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
            closed_slots: SlotRanges::default(),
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
        } else if self.closed_slots.contains(slot) {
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
        if self.is_closed(slot) {
            return None;
        }

        self.slots.get_mut(&slot)
    }

    /// Hands a local input to the slot's instance, or keeps it for the
    /// instance to come. Dropped for a closed slot, and, for a slot without
    /// an instance, past the bounds of the buffer.
    pub fn handle_input(&mut self, slot: Slot, input: S::LocalIn) {
        if self.is_closed(slot) {
            return;
        }

        if let Some(instance) = self.slots.get_mut(&slot) {
            instance.handle_input(input);
            return;
        }
        if slot.get() >= self.cap.get().saturating_add(PENDING_HORIZON) {
            tracing::debug!(?slot, cap = ?self.cap, "dropping an input for a slot far ahead");
            return;
        }
        let pending = self.pending_inputs.entry(slot).or_default();
        if pending.len() >= PENDING_PER_SLOT {
            tracing::debug!(?slot, "dropping an input past the buffer for the slot");
            return;
        }
        pending.push(input);
    }

    pub fn cap(&self) -> Slot {
        self.cap
    }

    pub fn config(&self) -> &S::Config {
        &self.config
    }

    /// Whether the slot has an instance, closed or not.
    pub fn has_instance(&self, slot: Slot) -> bool {
        self.slots.contains_key(&slot)
    }

    pub fn is_closed(&self, slot: Slot) -> bool {
        slot < self.cap || self.closed_slots.contains(slot)
    }

    /// The parts of `range` not closed, from the cap on.
    pub fn open_parts(&self, range: SlotRange) -> Vec<SlotRange> {
        let Some(range) = SlotRange::new(range.start().max(self.cap), range.end()) else {
            return Vec::new();
        };
        self.closed_slots.subtract_from(range)
    }

    /// The instance of a slot, closed or not.
    pub fn instance(&self, slot: Slot) -> Option<&S> {
        self.slots.get(&slot)
    }

    /// Instances held, closed ones included until the cap passes them.
    pub fn instances(&self) -> usize {
        self.slots.len()
    }

    /// Instances not closed.
    pub fn live_instances(&self) -> usize {
        let closed = &self.closed_slots;
        self.slots
            .keys()
            .filter(|slot| !closed.contains(**slot))
            .count()
    }

    /// The slots in `[start, end)` that have an instance, in order.
    pub fn instance_slots(&self, start: Slot, end: Slot) -> impl Iterator<Item = Slot> + '_ {
        self.slots.range(start..end).map(|(slot, _)| *slot)
    }

    /// The open instances of the slots in `[start, end)`.
    pub fn instances_in(&mut self, start: Slot, end: Slot) -> impl Iterator<Item = &mut S> {
        let closed = &self.closed_slots;
        self.slots
            .range_mut(start.max(self.cap)..end.max(self.cap))
            .filter(|(slot, _)| !closed.contains(**slot))
            .map(|(_, instance)| instance)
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

        self.closed_slots.prune(cap);
        self.pending_inputs = self.pending_inputs.split_off(&cap);
    }

    pub fn close(&mut self, slot: Slot) {
        if slot < self.cap {
            return;
        }

        self.closed_slots.insert_slot(slot);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{
        super::{
            slot::dummy::{DummySlotConsensus, DummySlotConsensusConfig},
            test_utils::epoch_handle,
            types::KeyPair,
        },
        *,
    };

    fn manager() -> SlotManager<DummySlotConsensus> {
        let config = DummySlotConsensusConfig {
            quorum: 3,
            key: Arc::new(KeyPair::dummy(0)),
        };
        SlotManager::new(config, epoch_handle(4, 1))
    }

    fn pending(manager: &SlotManager<DummySlotConsensus>, slot: u64) -> usize {
        manager.pending_inputs.get(&Slot(slot)).map_or(0, Vec::len)
    }

    #[test]
    fn inputs_for_slots_without_an_instance_are_bounded() {
        let mut manager = manager();
        manager.advance_cap(Slot(10));

        // per slot
        for _ in 0..PENDING_PER_SLOT + 5 {
            manager.handle_input(Slot(11), ());
        }
        assert_eq!(pending(&manager, 11), PENDING_PER_SLOT);

        // ahead of the cap
        let last = 10 + PENDING_HORIZON - 1;
        manager.handle_input(Slot(last), ());
        manager.handle_input(Slot(last + 1), ());
        assert_eq!(pending(&manager, last), 1);
        assert_eq!(pending(&manager, last + 1), 0);

        // below the cap
        manager.handle_input(Slot(9), ());
        assert_eq!(pending(&manager, 9), 0);

        // replayed into the instance on creation
        assert!(manager.get_or_create(Slot(11)).is_some());
        assert_eq!(pending(&manager, 11), 0);
    }
}
