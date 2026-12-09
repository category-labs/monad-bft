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

//! Re-sends the outbound messages of a slot over a transport that may drop
//! packets, until the slot's consensus is stopped by a chain certificate.
//!
//! deviation(F-repeat): the mcp repeater stops a slot at `Completed` and
//! keeps one finalization certificate per finalized slot. Under the paper a
//! slot's broadcasts must stay alive after the slot halts locally, since a
//! peer may still need them to halt; and a post-quantum certificate is a
//! local count, not a message (F-cert-local). So here `Completed` is
//! ignored, there is no certificate path, and a message of slot s repeats
//! until `SlotLifecycle::CapAgreed { cap }` with s < cap. Both
//! `RepeatUntil::Commit(s)` and `RepeatUntil::CapAdvanced(s)` mean exactly
//! that: a slot commits locally before it is safe to stop (a laggard still
//! needs its messages), and the only event that ends the need is the cap.
//! The traffic now grows with the slots since the last chain certificate;
//! this is not bounded here.

use std::collections::BTreeMap;

use monad_mcp_common::{Slot, Timestamp, TimestampDelta};
use monad_pq_api::{SlotLifecycle, network::WireOutbound};

#[derive(Clone, Copy)]
pub struct RepeaterConfig {
    /// Tick period, and the age of a send after which it is repeated
    pub interval: TimestampDelta,
}

struct Entry<W> {
    delivery: WireOutbound<W>,
    last_sent: Timestamp,
}

pub(crate) struct Repeater<W> {
    config: RepeaterConfig,
    // slot order, and insertion order within a slot: a deterministic output
    slots: BTreeMap<Slot, Vec<Entry<W>>>,
    // the highest cap agreed: a slot below it is closed
    cap: Slot,
    // armed while anything is pending
    next_tick: Option<Timestamp>,
}

impl<W> Repeater<W> {
    pub(crate) fn new(config: RepeaterConfig) -> Self {
        Self {
            config,
            slots: BTreeMap::new(),
            cap: Slot::MIN,
            next_tick: None,
        }
    }

    /// Remember a message of a slot, sent at `now`. One entry per recipients
    /// and message; a slot below the cap records nothing, or it would repeat
    /// until the next cap.
    pub(crate) fn record(&mut self, now: Timestamp, slot: Slot, delivery: WireOutbound<W>)
    where
        W: PartialEq,
    {
        if slot < self.cap {
            return;
        }
        let entries = self.slots.entry(slot).or_default();
        let known = entries.iter().any(|entry| {
            entry.delivery.to == delivery.to && entry.delivery.message == delivery.message
        });
        if !known {
            entries.push(Entry {
                delivery,
                last_sent: now,
            });
            let due = now + self.config.interval;
            self.next_tick = Some(self.next_tick.map_or(due, |tick| tick.min(due)));
        }
    }

    // Opened, Completed and ExecAgreed are not read: a completed slot keeps
    // repeating, and execution does not bear on consensus messages
    pub(crate) fn handle_lifecycle(&mut self, event: SlotLifecycle) {
        let SlotLifecycle::CapAgreed { cap } = event else {
            return;
        };
        if cap > self.cap {
            self.cap = cap;
            self.slots = self.slots.split_off(&cap);
        }
    }

    // stops the tick once nothing is pending; `record` and `tick` set it to
    // the earliest time a message is due
    pub(crate) fn arm(&mut self, _now: Timestamp) {
        if self.slots.is_empty() {
            self.next_tick = None;
        }
    }

    pub(crate) fn next_due(&self) -> Option<Timestamp> {
        self.next_tick
    }

    /// The repeats owed at `now`: each recorded message at least `interval`
    /// after its last send.
    pub(crate) fn tick(&mut self, now: Timestamp) -> Vec<WireOutbound<W>>
    where
        W: Clone,
    {
        let interval = self.config.interval;
        let mut due = Vec::new();
        for entry in self.slots.values_mut().flatten() {
            let Some(age) = now.duration_since(entry.last_sent) else {
                continue;
            };
            if age < interval {
                continue;
            }
            entry.last_sent = now;
            due.push(entry.delivery.clone());
        }
        let entries = self.slots.values().flatten();
        self.next_tick = entries.map(|entry| entry.last_sent + interval).min();
        due
    }
}

#[cfg(test)]
mod tests {
    use monad_mcp_common::{Outbound, WirePriority};
    use monad_pq_api::{NodeId, Recipients};

    use super::*;

    const INTERVAL: TimestampDelta = TimestampDelta::from_millis(5_000);

    fn repeater() -> Repeater<u64> {
        Repeater::new(RepeaterConfig { interval: INTERVAL })
    }

    fn at(millis: u64) -> Timestamp {
        Timestamp::from_millis(millis)
    }

    // a message to the nodes 1..4, with a body that tells messages apart
    fn note(body: u64) -> WireOutbound<u64> {
        note_to_nodes(&[1, 2, 3], body)
    }

    fn note_to_nodes(nodes: &[u64], body: u64) -> WireOutbound<u64> {
        let nodes = nodes.iter().copied().map(NodeId::dummy).collect();
        Outbound {
            to: Recipients::Nodes(nodes),
            message: body,
            qos: WirePriority::Regular,
        }
    }

    #[test]
    fn an_equal_re_record_is_deduped() {
        let mut repeater = repeater();
        repeater.record(at(0), Slot(1), note(7));
        repeater.record(at(1_000), Slot(1), note(7));
        repeater.record(at(1_000), Slot(1), note_to_nodes(&[3], 7));
        repeater.record(at(1_000), Slot(1), note(8));

        assert_eq!(
            repeater.tick(at(6_000)),
            vec![note(7), note_to_nodes(&[3], 7), note(8)]
        );
    }

    #[test]
    fn a_message_repeats_interval_after_its_last_send() {
        let mut repeater = repeater();
        repeater.record(at(1_000), Slot(1), note(7));
        repeater.record(at(3_000), Slot(1), note(8));

        assert!(repeater.tick(at(5_999)).is_empty());
        assert_eq!(repeater.tick(at(6_000)), vec![note(7)]);
        assert_eq!(repeater.tick(at(8_000)), vec![note(8)]);
        assert!(repeater.tick(at(8_000)).is_empty());
        assert_eq!(repeater.tick(at(11_000)), vec![note(7)]);
    }

    #[test]
    fn the_tick_is_due_when_the_earliest_message_is() {
        let mut repeater = repeater();
        repeater.record(at(1_000), Slot(1), note(7));
        repeater.record(at(3_000), Slot(1), note(8));
        assert_eq!(repeater.next_due(), Some(at(6_000)));

        repeater.tick(at(6_000));
        assert_eq!(repeater.next_due(), Some(at(8_000)));
        repeater.tick(at(8_000));
        assert_eq!(repeater.next_due(), Some(at(11_000)));
    }

    #[test]
    fn a_completed_slot_keeps_repeating() {
        let mut repeater = repeater();
        repeater.record(at(0), Slot(1), note(7));
        repeater.handle_lifecycle(SlotLifecycle::Completed { slot: Slot(1) });

        assert_eq!(repeater.tick(at(5_000)), vec![note(7)]);
    }

    #[test]
    fn the_cap_stops_the_slots_strictly_below_it() {
        let mut repeater = repeater();
        for slot in 0..6 {
            repeater.record(at(0), Slot(slot), note(slot));
        }

        repeater.handle_lifecycle(SlotLifecycle::CapAgreed { cap: Slot(4) });
        assert_eq!(repeater.tick(at(5_000)), vec![note(4), note(5)]);

        // a lower or equal cap changes nothing
        repeater.handle_lifecycle(SlotLifecycle::CapAgreed { cap: Slot(2) });
        repeater.handle_lifecycle(SlotLifecycle::ExecAgreed { cap: Slot(9) });
        assert_eq!(repeater.tick(at(10_000)), vec![note(4), note(5)]);

        repeater.handle_lifecycle(SlotLifecycle::CapAgreed { cap: Slot(6) });
        assert!(repeater.tick(at(15_000)).is_empty());
    }

    #[test]
    fn a_send_for_a_closed_slot_is_not_recorded() {
        let mut repeater = repeater();
        repeater.handle_lifecycle(SlotLifecycle::CapAgreed { cap: Slot(4) });
        repeater.record(at(0), Slot(3), note(3));
        repeater.record(at(0), Slot(4), note(4));

        assert_eq!(repeater.tick(at(5_000)), vec![note(4)]);
    }

    #[test]
    fn the_tick_is_armed_only_while_something_is_pending() {
        let mut repeater = repeater();
        repeater.arm(at(0));
        assert_eq!(repeater.next_due(), None);

        repeater.record(at(0), Slot(1), note(1));
        repeater.arm(at(0));
        assert_eq!(repeater.next_due(), Some(at(5_000)));
        // armed once
        repeater.arm(at(1_000));
        assert_eq!(repeater.next_due(), Some(at(5_000)));

        repeater.handle_lifecycle(SlotLifecycle::CapAgreed { cap: Slot(2) });
        repeater.arm(at(2_000));
        assert_eq!(repeater.next_due(), None);
    }
}
