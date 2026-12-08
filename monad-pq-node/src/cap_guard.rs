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
//! A filter for peers' `CapAdvance` before it reaches the conductor.
//!
//! The classic conductor trusts a single unsigned peer cap at least
//! `lag_threshold` above its own (pq-cadence.md D13): it closes every slot below it
//! without finalizing and opens the windows at that cap. One Byzantine
//! validator (or anyone who can forge a validator's source address) could
//! so make every correct node skip any number of slots, past ones and
//! future ones, and with a cap near `u64::MAX` spin it through windows.
//!
//! The guard forwards a peer cap only when
//! - it is plausible: no correct node can have completed a slot whose
//!   deadline is further ahead than the windows open plus the proposal lead
//!   and a skew margin, and
//! - `weak` (f + 1) validators announced it or more: at least one correct
//!   validator completed every slot below it.
//!
//! It forwards the highest cap that meets both: the `weak`-th highest of
//! the latest cap each validator announced.

use std::collections::HashMap;

use monad_mcp_common::{Slot, Timestamp, TimestampDelta};

use crate::common::NodeId;

pub struct CapGuard {
    weak: usize,
    // deadline of slot 0 and the slot interval
    genesis: Timestamp,
    slot_interval: TimestampDelta,
    // how far ahead of its deadline a slot can complete
    ahead: TimestampDelta,
    announced: HashMap<NodeId, Slot>,
    forwarded: Slot,
}

impl CapGuard {
    pub fn new(
        weak: usize,
        genesis: Timestamp,
        slot_interval: TimestampDelta,
        ahead: TimestampDelta,
    ) -> Self {
        Self {
            weak: weak.max(1),
            genesis,
            slot_interval,
            ahead,
            announced: HashMap::new(),
            forwarded: Slot(0),
        }
    }

    /// The cap to hand the conductor for `sender`'s announcement, if any.
    pub fn admit(&mut self, now: Timestamp, sender: NodeId, cap: Slot) -> Option<Slot> {
        let bound = self.plausible(now);
        if cap > bound {
            tracing::warn!(
                ?sender,
                cap = cap.0,
                bound = bound.0,
                "dropped an implausible peer cap advance"
            );
            return None;
        }
        let latest = self.announced.entry(sender).or_insert(cap);
        *latest = (*latest).max(cap);
        let mut caps: Vec<Slot> = self.announced.values().copied().collect();
        if caps.len() < self.weak {
            return None;
        }
        caps.sort_unstable_by(|a, b| b.cmp(a));
        let supported = caps[self.weak - 1];
        (supported > self.forwarded).then(|| {
            self.forwarded = supported;
            supported
        })
    }

    // one past the last slot whose deadline is at most now + ahead
    fn plausible(&self, now: Timestamp) -> Slot {
        let horizon = now
            .as_nanos()
            .saturating_add(u128::from(self.ahead.as_nanos()));
        let Some(since) = horizon.checked_sub(self.genesis.as_nanos()) else {
            return Slot(0);
        };
        let interval = u128::from(self.slot_interval.as_nanos().max(1));
        let slots = (since / interval).saturating_add(1);
        Slot(u64::try_from(slots).unwrap_or(u64::MAX))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn guard() -> CapGuard {
        // weak 3 (n = 8); slot s has deadline 1 000 + 100·s ms; 500 ms ahead
        CapGuard::new(
            3,
            Timestamp::from_millis(1_000),
            TimestampDelta::from_millis(100),
            TimestampDelta::from_millis(500),
        )
    }

    fn id(i: u64) -> NodeId {
        NodeId::dummy(i)
    }

    #[test]
    fn a_single_validator_cannot_move_the_cap() {
        let mut guard = guard();
        let now = Timestamp::from_millis(10_000);
        assert_eq!(guard.admit(now, id(7), Slot(80)), None);
        assert_eq!(guard.admit(now, id(7), Slot(85)), None);
        assert_eq!(guard.admit(now, id(6), Slot(85)), None);
    }

    #[test]
    fn the_weak_highest_announced_cap_is_forwarded_once() {
        let mut guard = guard();
        let now = Timestamp::from_millis(10_000);
        assert_eq!(guard.admit(now, id(1), Slot(60)), None);
        assert_eq!(guard.admit(now, id(2), Slot(70)), None);
        // a Byzantine high cap counts only up to the weak-th highest
        assert_eq!(guard.admit(now, id(7), Slot(90)), Some(Slot(60)));
        assert_eq!(guard.admit(now, id(7), Slot(90)), None);
        assert_eq!(guard.admit(now, id(1), Slot(75)), Some(Slot(70)));
    }

    #[test]
    fn a_cap_past_the_plausible_horizon_is_dropped() {
        let mut guard = guard();
        // at 10 s slots up to deadline 10.5 s can have completed: 0..=95
        let now = Timestamp::from_millis(10_000);
        for i in 0..3 {
            assert_eq!(guard.admit(now, id(i), Slot(97)), None);
        }
        for i in 0..2 {
            assert_eq!(guard.admit(now, id(i), Slot(96)), None);
        }
        assert_eq!(guard.admit(now, id(2), Slot(96)), Some(Slot(96)));
        assert_eq!(guard.admit(now, id(3), Slot(u64::MAX)), None);
        // before genesis nothing completed
        let early = Timestamp::from_millis(100);
        assert_eq!(guard.admit(early, id(4), Slot(1)), None);
    }
}
