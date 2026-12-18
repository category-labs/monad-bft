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

use std::{num::NonZeroU32, time::Duration};

pub(crate) struct Gcra {
    rate: u128,
    token_cost: u128,
    burst_tolerance: u128,
}

impl Gcra {
    pub(crate) fn new(rate: NonZeroU32, period: Duration, burst: NonZeroU32) -> Self {
        let token_cost = period.as_nanos();
        Self {
            rate: u128::from(rate.get()),
            token_cost,
            burst_tolerance: token_cost.saturating_mul(u128::from(burst.get() - 1)),
        }
    }

    pub(crate) fn next_arrival(&self, arrival: u128, now: Duration) -> Option<u128> {
        let now = now.as_nanos().saturating_mul(self.rate);
        if now < arrival.saturating_sub(self.burst_tolerance) {
            return None;
        }
        Some(arrival.max(now).saturating_add(self.token_cost))
    }
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU32, time::Duration};

    use proptest::prelude::*;

    use super::Gcra;

    proptest! {
        #[test]
        fn per_ip_burst_refills_at_the_configured_rate(
            quota in 1u32..=64,
            burst in 1u32..=32,
            window_ms in 1u64..=60_000,
        ) {
            let window = Duration::from_millis(window_ms);
            let limit = Gcra::new(
                NonZeroU32::new(quota).unwrap(),
                window,
                NonZeroU32::new(burst).unwrap(),
            );
            let mut arrival = 0;
            for _ in 0..burst {
                arrival = limit.next_arrival(arrival, Duration::ZERO).unwrap();
            }
            prop_assert_eq!(limit.next_arrival(arrival, Duration::ZERO), None);

            let quota = u128::from(quota);
            let token_cost = window.as_nanos();
            let capacity = token_cost * u128::from(burst);
            let mut nanos = 0;
            let mut credit = 0;
            for _ in 0..16 {
                let elapsed = (token_cost - credit).div_ceil(quota);
                nanos += elapsed;
                let now = Duration::from_nanos(u64::try_from(nanos).unwrap());
                prop_assert_eq!(limit.next_arrival(arrival, now - Duration::from_nanos(1)), None);
                arrival = limit.next_arrival(arrival, now).unwrap();
                prop_assert_eq!(limit.next_arrival(arrival, now), None);
                credit = (credit + elapsed * quota).min(capacity) - token_cost;
            }
        }
    }
}
