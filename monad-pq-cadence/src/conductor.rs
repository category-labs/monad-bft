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

//! The conductor of Quantum Cadence, duplicated from
//! monad_mcp_cadence::conductor::cadence with its NopAcs deadline agreement
//! inlined: a window opens at its natural deadline once the completed prefix
//! passes the sync boundary slot of the window before it.
//! deviation(F-conductor-cap): no CapAdvance message. The mcp conductor
//! trusts one peer's unsigned CapAdvance >= lag_threshold as a certificate;
//! here the only jump is `handle_chain_cert`, from a ChainCert of Chain Sync.
//! Completion is halting (paper §6), and it never closes a slot.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::NonZeroU64,
};

use monad_pq_api::{Slot, Timestamp, TimestampDelta};
use tracing::{info, warn};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConductorConfig {
    slots_per_window: NonZeroU64,
    sync_boundary_slots: NonZeroU64,
    slot_interval: TimestampDelta,
    genesis_deadline: Timestamp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidConductorConfig;

impl ConductorConfig {
    pub fn new(
        slots_per_window: NonZeroU64,
        sync_boundary_slots: NonZeroU64,
        slot_interval: TimestampDelta,
        genesis_deadline: Timestamp,
    ) -> Result<Self, InvalidConductorConfig> {
        if sync_boundary_slots > slots_per_window {
            return Err(InvalidConductorConfig);
        }
        Ok(Self {
            slots_per_window,
            sync_boundary_slots,
            slot_interval,
            genesis_deadline,
        })
    }

    fn first_slot(&self, window: u64) -> Slot {
        Slot(window.saturating_mul(self.slots_per_window.get()))
    }

    fn window_of(&self, slot: Slot) -> u64 {
        slot.get() / self.slots_per_window.get()
    }

    fn sync_boundary_slot(&self, window: u64) -> Slot {
        let first = self.first_slot(window).get();
        Slot(first.saturating_add(self.sync_boundary_slots.get() - 1))
    }

    // NopAcs decides the natural deadline of every window, so a slot's
    // deadline is a function of its number; past the representable range it
    // is clamped (such a deadline is never reached)
    pub fn deadline_of(&self, slot: Slot) -> Timestamp {
        self.genesis_deadline
            .checked_add_deltas(self.slot_interval, slot.get())
            .unwrap_or(Timestamp::from_nanos(u128::MAX))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConductorOutput {
    // contiguous slots with their deadlines
    OpenSlots(BTreeMap<Slot, Timestamp>),
    // every slot strictly below cap: consensus stops (CapAgreed)
    CloseSlots { cap: Slot },
}

// Invariant: every slot strictly below `cap` is complete, and `completed`
// holds exactly the slots at or above `cap` completed out of order.
#[derive(Debug)]
struct CompletionTracker {
    cap: Slot,
    completed: BTreeSet<Slot>,
}

impl CompletionTracker {
    fn advance_on_completion(&mut self, slot: Slot) -> bool {
        if slot < self.cap || !self.completed.insert(slot) {
            return false;
        }
        self.try_advance_cap();
        true
    }

    fn jump_to(&mut self, cap: Slot) {
        if cap <= self.cap {
            return;
        }
        self.cap = cap;
        self.completed = self.completed.split_off(&cap);
        self.try_advance_cap();
    }

    fn try_advance_cap(&mut self) {
        while self.completed.remove(&self.cap) {
            self.cap = self.cap.checked_next().expect("slot overflow");
        }
    }
}

#[derive(Debug)]
pub struct Conductor {
    config: ConductorConfig,
    completion: CompletionTracker,
    // every window strictly below it is open
    open_window_cap: u64,
    // the highest ChainCert cap seen; slots below it are closed
    agreed_cap: Slot,
    outputs: VecDeque<ConductorOutput>,
}

impl Conductor {
    pub fn genesis(config: ConductorConfig) -> Self {
        Self::recover(config, Slot::FIRST, BTreeSet::new())
    }

    // Reopen from persisted progress: the agreed cap and the slots that
    // halted at or above it. Windows below the agreed cap are not replayed.
    pub fn recover(config: ConductorConfig, agreed_cap: Slot, halted: BTreeSet<Slot>) -> Self {
        let mut completion = CompletionTracker {
            cap: agreed_cap,
            completed: BTreeSet::new(),
        };
        for slot in halted {
            completion.advance_on_completion(slot);
        }
        let open_window_cap = config.window_of(agreed_cap);
        let mut conductor = Self {
            config,
            completion,
            open_window_cap,
            agreed_cap,
            outputs: VecDeque::new(),
        };
        conductor.open_next_window();
        conductor.try_open_windows();
        conductor
    }

    pub fn agreed_cap(&self) -> Slot {
        self.agreed_cap
    }

    pub fn completed_cap(&self) -> Slot {
        self.completion.cap
    }

    pub fn deadline_of(&self, slot: Slot) -> Timestamp {
        self.config.deadline_of(slot)
    }

    pub fn handle_slot_completed(&mut self, slot: Slot) {
        if slot >= self.open_slot_cap() {
            warn!(?slot, "completion of a slot that is not open");
            return;
        }
        if self.completion.advance_on_completion(slot) {
            self.try_open_windows();
        }
    }

    // A chain certificate: 2f+1 validators finalized every slot below cap.
    // Returns whether the agreed cap advanced.
    pub fn handle_chain_cert(&mut self, cap: Slot) -> bool {
        if cap <= self.agreed_cap {
            return false;
        }
        self.agreed_cap = cap;
        self.outputs.push_back(ConductorOutput::CloseSlots { cap });
        if cap > self.completion.cap {
            info!(local_cap = ?self.completion.cap, ?cap, "jumped the completion cap on a chain cert");
            self.completion.jump_to(cap);
        }
        // the windows wholly below the cap are skipped, not opened one by one
        self.open_window_cap = self.open_window_cap.max(self.config.window_of(cap));
        self.try_open_windows();
        true
    }

    pub fn poll(&mut self) -> Option<ConductorOutput> {
        self.outputs.pop_front()
    }

    // the NopAcs round for window w decides once the completed prefix is
    // past the sync boundary slot of window w - 1
    fn try_open_windows(&mut self) {
        while let Some(previous) = self.open_window_cap.checked_sub(1)
            && self.completion.cap > self.config.sync_boundary_slot(previous)
        {
            if self.open_window_cap == u64::MAX {
                break;
            }
            self.open_next_window();
        }
    }

    // opens the window at the cap, without the slots below the completed cap
    // (those a chain cert skipped)
    fn open_next_window(&mut self) {
        let window = self.open_window_cap;
        let first = self.config.first_slot(window);
        let end = self.config.first_slot(window.saturating_add(1));
        let from = first.max(self.completion.cap);
        let slots: BTreeMap<Slot, Timestamp> = (from.get()..end.get())
            .map(Slot)
            .filter(|slot| !self.completion.completed.contains(slot))
            .map(|slot| (slot, self.config.deadline_of(slot)))
            .collect();
        self.open_window_cap = window.saturating_add(1);
        if !slots.is_empty() {
            self.outputs.push_back(ConductorOutput::OpenSlots(slots));
        }
    }

    fn open_slot_cap(&self) -> Slot {
        self.config.first_slot(self.open_window_cap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> ConductorConfig {
        let nz = |value| NonZeroU64::new(value).unwrap();
        ConductorConfig::new(
            nz(4),
            nz(2),
            TimestampDelta::from_millis(10),
            Timestamp::from_millis(100),
        )
        .unwrap()
    }

    fn drain(conductor: &mut Conductor) -> Vec<ConductorOutput> {
        std::iter::from_fn(|| conductor.poll()).collect()
    }

    fn opened(outputs: &[ConductorOutput]) -> Vec<u64> {
        outputs
            .iter()
            .flat_map(|output| match output {
                ConductorOutput::OpenSlots(slots) => slots.keys().map(|slot| slot.get()).collect(),
                ConductorOutput::CloseSlots { .. } => Vec::new(),
            })
            .collect()
    }

    #[test]
    fn genesis_opens_the_first_window_at_natural_deadlines() {
        let mut conductor = Conductor::genesis(config());
        let outputs = drain(&mut conductor);
        let ConductorOutput::OpenSlots(slots) = &outputs[0] else {
            panic!("expected open slots");
        };
        assert_eq!(slots.len(), 4);
        assert_eq!(slots[&Slot(0)], Timestamp::from_millis(100));
        assert_eq!(slots[&Slot(3)], Timestamp::from_millis(130));
    }

    #[test]
    fn a_window_opens_past_the_sync_boundary_and_completion_never_closes() {
        let mut conductor = Conductor::genesis(config());
        drain(&mut conductor);
        // out of order: slot 1 alone does not move the cap
        conductor.handle_slot_completed(Slot(1));
        assert!(drain(&mut conductor).is_empty());
        conductor.handle_slot_completed(Slot(0));
        // cap 2 is past the sync boundary slot 1 of window 0
        let outputs = drain(&mut conductor);
        assert_eq!(opened(&outputs), vec![4, 5, 6, 7]);
        assert!(
            outputs
                .iter()
                .all(|output| !matches!(output, ConductorOutput::CloseSlots { .. }))
        );
    }

    #[test]
    fn a_chain_cert_closes_and_jumps_once() {
        let mut conductor = Conductor::genesis(config());
        drain(&mut conductor);
        assert!(conductor.handle_chain_cert(Slot(9)));
        let outputs = drain(&mut conductor);
        assert_eq!(outputs[0], ConductorOutput::CloseSlots { cap: Slot(9) });
        // window 1 lies below the cap; window 2 opens without slot 8
        assert_eq!(opened(&outputs), vec![9, 10, 11]);
        assert!(!conductor.handle_chain_cert(Slot(9)));
        assert!(!conductor.handle_chain_cert(Slot(3)));
        assert!(drain(&mut conductor).is_empty());
    }

    #[test]
    fn a_huge_chain_cert_neither_panics_nor_opens_every_window() {
        for cap in [Slot(u64::MAX / 2), Slot::MAX, Slot::MAX_CAP] {
            let mut conductor = Conductor::genesis(config());
            drain(&mut conductor);
            assert!(conductor.handle_chain_cert(cap));
            let outputs = drain(&mut conductor);
            assert_eq!(outputs[0], ConductorOutput::CloseSlots { cap });
            assert!(opened(&outputs).len() <= 8);
            assert!(opened(&outputs).iter().all(|slot| *slot >= cap.get()));
        }
    }

    #[test]
    fn a_chain_cert_below_the_completed_cap_still_agrees() {
        let mut conductor = Conductor::genesis(config());
        drain(&mut conductor);
        for slot in 0..3 {
            conductor.handle_slot_completed(Slot(slot));
        }
        drain(&mut conductor);
        assert!(conductor.handle_chain_cert(Slot(2)));
        assert_eq!(
            drain(&mut conductor),
            vec![ConductorOutput::CloseSlots { cap: Slot(2) }]
        );
        assert_eq!(conductor.completed_cap(), Slot(3));
    }

    #[test]
    fn recovery_reopens_from_the_agreed_cap_without_halted_slots() {
        let halted = [Slot(5), Slot(6)].into_iter().collect();
        let mut conductor = Conductor::recover(config(), Slot(5), halted);
        // cap 7 > sync boundary 5 of window 1, so window 2 opens too
        assert_eq!(opened(&drain(&mut conductor)), vec![7, 8, 9, 10, 11]);
        assert_eq!(conductor.completed_cap(), Slot(7));
    }
}
