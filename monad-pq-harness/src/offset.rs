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

use std::{
    fmt,
    ops::{Add, Sub},
    time::{Duration, Instant},
};

use monad_pq_api::Timestamp;
use monad_pq_node::harness::Clock;
use serde::Serialize;

use crate::configgen::{GENESIS_DEADLINE, SLOT_INTERVAL, deadline_of_slot};

#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct Offset(i128);

impl Offset {
    pub const ZERO: Self = Self(0);

    pub const fn from_nanos(nanos: i128) -> Self {
        Self(nanos)
    }

    pub const fn from_millis(millis: i64) -> Self {
        Self(millis as i128 * 1_000_000)
    }

    fn nanos_of(duration: Duration) -> i128 {
        i128::try_from(duration.as_nanos()).expect("an offset fits")
    }

    fn at(timestamp: Timestamp) -> Self {
        Self(i128::try_from(timestamp.as_nanos()).expect("an offset fits"))
    }

    pub fn deadline(slot: u64) -> Self {
        Self::at(deadline_of_slot(slot))
    }

    pub fn end_of(slots: u64) -> Self {
        let margin = SLOT_INTERVAL.checked_mul(10).expect("in range");
        Self::at(deadline_of_slot(slots) + margin)
    }

    pub const fn as_nanos(self) -> i128 {
        self.0
    }

    pub fn magnitude(self) -> Duration {
        Duration::from_nanos_u128(self.0.unsigned_abs())
    }

    pub(crate) fn since(self, earlier: Self) -> Duration {
        Duration::from_nanos_u128(u128::try_from(self.0 - earlier.0).unwrap_or_default())
    }

    pub fn slot(self) -> u64 {
        let since = self.0 - Self::at(GENESIS_DEADLINE).0;
        let interval = i128::from(SLOT_INTERVAL.as_nanos());
        u64::try_from(since.max(0) / interval).expect("a slot")
    }
}

impl fmt::Debug for Offset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 < 0 {
            write!(f, "-{:?}", self.magnitude())
        } else {
            write!(f, "{:?}", self.magnitude())
        }
    }
}

impl Add<Duration> for Offset {
    type Output = Self;

    fn add(self, by: Duration) -> Self {
        Self(self.0 + Self::nanos_of(by))
    }
}

impl Sub<Duration> for Offset {
    type Output = Self;

    fn sub(self, by: Duration) -> Self {
        Self(self.0 - Self::nanos_of(by))
    }
}

#[derive(Clone, Copy)]
pub(crate) struct WallClock {
    clock: Clock,
    origin: Timestamp,
}

impl WallClock {
    pub(crate) fn genesis_after(clock: Clock, lead: Duration) -> Self {
        let genesis = clock.now().as_nanos() + lead.as_nanos();
        Self {
            clock,
            origin: Timestamp::from_nanos(genesis - GENESIS_DEADLINE.as_nanos()),
        }
    }

    pub(crate) fn at_genesis(clock: Clock, genesis_deadline: Timestamp) -> Self {
        Self {
            clock,
            origin: Timestamp::from_nanos(
                genesis_deadline.as_nanos() - GENESIS_DEADLINE.as_nanos(),
            ),
        }
    }

    pub(crate) fn node_clock(&self) -> Clock {
        self.clock
    }

    pub(crate) fn genesis_deadline(&self) -> Timestamp {
        Timestamp::from_nanos(self.origin.as_nanos() + GENESIS_DEADLINE.as_nanos())
    }

    fn offset_of(&self, at: Timestamp) -> Offset {
        let nanos = |at: Timestamp| i128::try_from(at.as_nanos()).expect("an offset fits");
        Offset(nanos(at) - nanos(self.origin))
    }

    pub(crate) fn now(&self) -> Offset {
        self.offset_of(self.clock.now())
    }

    pub(crate) fn instant_of(&self, offset: Offset) -> Option<Instant> {
        if offset < self.now() {
            return None;
        }
        let since_origin = u128::try_from(offset.0).ok()?;
        let at = Timestamp::from_nanos(self.origin.as_nanos() + since_origin);
        Some(self.clock.instant_of(at))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_offset_maps_to_the_slot_whose_deadline_it_follows() {
        assert_eq!(Offset::from_nanos(-1).slot(), 0);
        assert_eq!(Offset::ZERO.slot(), 0);
        assert_eq!((Offset::deadline(0) - Duration::from_nanos(1)).slot(), 0);
        assert_eq!(Offset::deadline(0).slot(), 0);
        assert_eq!(Offset::deadline(7).slot(), 7);
        assert_eq!((Offset::deadline(8) - Duration::from_nanos(1)).slot(), 7);
    }

    #[test]
    fn since_is_the_gap_to_an_earlier_offset_and_zero_before_it() {
        let (earlier, later) = (Offset::from_millis(-150), Offset::from_millis(1_400));
        assert_eq!(later.since(earlier), Duration::from_millis(1_550));
        assert_eq!(earlier.since(later), Duration::ZERO);
        assert_eq!(later.since(later), Duration::ZERO);
    }

    #[test]
    fn a_negative_offset_prints_with_a_sign() {
        assert_eq!(format!("{:?}", Offset::from_millis(-150)), "-150ms");
        assert_eq!(format!("{:?}", Offset::from_millis(1_400)), "1.4s");
    }

    #[test]
    fn wall_time_maps_to_offsets_from_timestamp_zero_of_the_run() {
        let lead = Duration::from_millis(700);
        let clock = WallClock::genesis_after(Clock::start(), lead);
        let now = clock.now();
        assert!(now >= Offset::deadline(0) - lead);
        assert!(now < Offset::deadline(0) - lead + Duration::from_millis(50));
        let until_genesis = clock
            .genesis_deadline()
            .duration_since(clock.node_clock().now());
        let until_genesis = until_genesis.expect("genesis is ahead").as_duration();
        assert!(until_genesis <= lead);
        assert!(until_genesis > lead - Duration::from_millis(50));
        let deadline = clock.instant_of(Offset::deadline(0)).expect("ahead");
        let left = deadline.duration_since(Instant::now());
        assert!(left <= lead && left > lead - Duration::from_millis(50));
        assert_eq!(clock.instant_of(Offset::from_millis(-600)), None);
    }
}
