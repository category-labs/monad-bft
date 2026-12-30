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

use monad_pq_api::{Timestamp, TimestampDelta};

// A component's position, sent again at a fixed interval: it repairs a lost
// last vote and tells a restarted peer where we are.
pub(crate) struct Refresher<V> {
    interval: TimestampDelta,
    last: Option<(Timestamp, V)>,
}

impl<V> Refresher<V> {
    pub(crate) fn new(interval: TimestampDelta) -> Self {
        Self {
            interval,
            last: None,
        }
    }

    // the position moved: replaces the old one, restarts the timer
    pub(crate) fn sent(&mut self, now: Timestamp, position: V) {
        self.last = Some((now, position));
    }

    pub(crate) fn position(&self) -> Option<&V> {
        let (_, position) = self.last.as_ref()?;
        Some(position)
    }

    pub(crate) fn next_due(&self) -> Option<Timestamp> {
        let (sent, _) = self.last.as_ref()?;
        Some(*sent + self.interval)
    }

    // the position to send again, if it is due
    pub(crate) fn refresh(&mut self, now: Timestamp) -> Option<V>
    where
        V: Clone,
    {
        let (sent, position) = self.last.as_mut()?;
        if now < *sent + self.interval {
            return None;
        }
        *sent = now;
        Some(position.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(millis: u64) -> Timestamp {
        Timestamp::from_millis(millis)
    }

    #[test]
    fn the_latest_position_is_sent_again_each_interval_after_the_last_send() {
        let mut refresher = Refresher::new(TimestampDelta::from_millis(300));
        assert_eq!(refresher.next_due(), None);
        assert_eq!(refresher.refresh(at(1_000)), None);

        refresher.sent(at(100), 'a');
        assert_eq!(refresher.next_due(), Some(at(400)));
        assert_eq!(refresher.refresh(at(399)), None);
        // a move restarts the timer
        refresher.sent(at(350), 'b');
        assert_eq!(refresher.refresh(at(400)), None);
        assert_eq!(refresher.refresh(at(650)), Some('b'));
        assert_eq!(refresher.next_due(), Some(at(950)));
        assert_eq!(refresher.position(), Some(&'b'));
    }
}
