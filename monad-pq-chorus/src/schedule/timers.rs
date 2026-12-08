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

//! The per-slot wakes of the runtime. Unlike the classic `Timers`, an
//! identical wake (same slot, timer and time) is kept once, and the wakes of
//! a slot are dropped when its instance goes.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use crate::{slot::PqTimer, types::Timestamp};

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum Wake {
    /// `handle_deadline` of an opened instance at `D_s`.
    Deadline,
    Timer(PqTimer),
}

#[derive(Default)]
pub struct Wakes {
    pending: BTreeMap<(Timestamp, u64), (u64, Wake)>,
    by_slot: BTreeMap<u64, BTreeSet<(Timestamp, u64)>>,
    keys: HashSet<(u64, Timestamp, Wake)>,
    seq: u64,
}

impl Wakes {
    /// Schedules `wake` of `slot` at `at`; an identical pending wake is
    /// kept once.
    pub fn schedule(&mut self, at: Timestamp, slot: u64, wake: Wake) {
        if !self.keys.insert((slot, at, wake.clone())) {
            return;
        }
        self.seq += 1;
        let key = (at, self.seq);
        self.pending.insert(key, (slot, wake));
        self.by_slot.entry(slot).or_default().insert(key);
    }

    pub fn next_due(&self) -> Option<Timestamp> {
        self.pending.keys().next().map(|(at, _)| *at)
    }

    /// The earliest wake due at `now`.
    pub fn pop_due(&mut self, now: Timestamp) -> Option<(u64, Wake)> {
        let (&key, _) = self
            .pending
            .iter()
            .next()
            .filter(|((at, _), _)| *at <= now)?;
        let (slot, wake) = self.pending.remove(&key).expect("listed");
        self.unindex(slot, key, &wake);
        Some((slot, wake))
    }

    fn unindex(&mut self, slot: u64, key: (Timestamp, u64), wake: &Wake) {
        self.keys.remove(&(slot, key.0, wake.clone()));
        if let Some(keys) = self.by_slot.get_mut(&slot) {
            keys.remove(&key);
            if keys.is_empty() {
                self.by_slot.remove(&slot);
            }
        }
    }

    /// Drops every wake of `slot`.
    pub fn cancel(&mut self, slot: u64) {
        for key in self.by_slot.remove(&slot).unwrap_or_default() {
            if let Some((_, wake)) = self.pending.remove(&key) {
                self.keys.remove(&(slot, key.0, wake));
            }
        }
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.pending.len()
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(t: u64) -> Timestamp {
        Timestamp::from_millis(t)
    }

    #[test]
    fn dedupes_orders_and_cancels() {
        let mut wakes = Wakes::default();
        wakes.schedule(ms(20), 1, Wake::Timer(PqTimer::Adoption));
        wakes.schedule(ms(10), 2, Wake::Deadline);
        wakes.schedule(ms(10), 2, Wake::Deadline);
        wakes.schedule(ms(10), 1, Wake::Timer(PqTimer::Retransmit(0)));
        assert_eq!(wakes.len(), 3);
        assert_eq!(wakes.next_due(), Some(ms(10)));
        assert_eq!(wakes.pop_due(ms(10)), Some((2, Wake::Deadline)));
        // popped: the same wake may be scheduled again
        wakes.schedule(ms(30), 2, Wake::Deadline);
        wakes.cancel(1);
        assert_eq!(wakes.len(), 1);
        assert_eq!(wakes.pop_due(ms(25)), None);
        assert_eq!(wakes.pop_due(ms(30)), Some((2, Wake::Deadline)));
        assert!(wakes.is_empty());
    }
}
