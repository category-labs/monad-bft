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

//! Re-sends a fact over a transport that may drop packets, until the stage of
//! its slot that the sender named. It never reads a message.
//!
//! Nothing resets the back-off: a reset when a peer returns would send every
//! kept message at once, at the worst time. The offsets of the gaps spread
//! the messages of many slots that were sent together.

use std::collections::BTreeMap;

use monad_mcp_common::{Slot, Timestamp, TimestampDelta};
use monad_pq_api::{SlotLifecycle, SlotStage, network::WireOutbound};

// the default gaps, in multiples of delta
const FIRST_GAP_DELTAS: u64 = 2;
const MAX_GAP_DELTAS: u64 = 8;

// the offset of a gap is at most the gap divided by this
const OFFSET_DIVISOR: u64 = 8;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RepeaterConfig {
    /// From a send to its first repeat
    pub first_gap: TimestampDelta,
    /// The longest gap between two repeats; the gap doubles up to it
    pub max_gap: TimestampDelta,
}

impl RepeaterConfig {
    /// The default gaps for the delay bound `delta`.
    pub fn new(delta: TimestampDelta) -> Self {
        Self {
            first_gap: delta.checked_mul(FIRST_GAP_DELTAS).expect("in range"),
            max_gap: delta.checked_mul(MAX_GAP_DELTAS).expect("in range"),
        }
    }

    /// The longest time between two sends of a kept message
    pub fn longest_gap(&self) -> TimestampDelta {
        let offset = self.max_gap.as_nanos() / OFFSET_DIVISOR;
        TimestampDelta::from_nanos(self.max_gap.as_nanos() + offset)
    }

    // first_gap * 2^repeats, at most max_gap
    fn gap(&self, repeats: u32) -> TimestampDelta {
        let doublings = repeats.min(32);
        let gap = self.first_gap.as_nanos().saturating_mul(1 << doublings);
        TimestampDelta::from_nanos(gap).min(self.max_gap)
    }

    // the next send of a message of `slot`, after a send at `sent` that
    // brought it to `repeats` repeats
    fn due(&self, sent: Timestamp, slot: Slot, repeats: u32) -> Timestamp {
        let gap = self.gap(repeats);
        sent + gap + offset(gap, slot, repeats)
    }
}

// The same for the same slot and repeat, so the component stays deterministic.
fn offset(gap: TimestampDelta, slot: Slot, repeats: u32) -> TimestampDelta {
    let span = gap.as_nanos() / OFFSET_DIVISOR + 1;
    let seed = slot.get() ^ (u64::from(repeats) << 32);
    TimestampDelta::from_nanos(mix(seed) % span)
}

// the finalizer of splitmix64
fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

struct Kept<W> {
    delivery: WireOutbound<W>,
    until: SlotStage,
    repeats: u32,
    due: Timestamp,
}

pub(crate) struct Repeater<W> {
    config: RepeaterConfig,
    // by the slot of their stage, in insertion order: a deterministic output
    slots: BTreeMap<Slot, Vec<Kept<W>>>,
    // the highest cap agreed: a slot below it is closed
    cap: Slot,
}

impl<W> Repeater<W> {
    pub(crate) fn new(config: RepeaterConfig) -> Self {
        Self {
            config,
            slots: BTreeMap::new(),
            cap: Slot::MIN,
        }
    }

    /// Keep a message sent at `now` until the stage of its slot. One entry
    /// per recipients and message; a slot below the cap keeps nothing, or
    /// it would repeat until the next cap.
    pub(crate) fn record(&mut self, now: Timestamp, until: SlotStage, delivery: WireOutbound<W>)
    where
        W: PartialEq,
    {
        let slot = until.slot();
        if slot < self.cap {
            return;
        }
        let kept = self.slots.entry(slot).or_default();
        let known = kept.iter().any(|entry| {
            entry.delivery.to == delivery.to && entry.delivery.message == delivery.message
        });
        if known {
            return;
        }
        let due = self.config.due(now, slot, 0);
        kept.push(Kept {
            delivery,
            until,
            repeats: 0,
            due,
        });
    }

    // Opened and ExecAgreed are not read: execution does not bear on the
    // messages kept here
    pub(crate) fn handle_lifecycle(&mut self, event: SlotLifecycle) {
        match event {
            SlotLifecycle::Halted { slot } => self.halted(slot),
            SlotLifecycle::CapAgreed { cap } => self.cap_agreed(cap),
            SlotLifecycle::Opened { .. } | SlotLifecycle::ExecAgreed { .. } => {}
        }
    }

    fn halted(&mut self, slot: Slot) {
        let Some(kept) = self.slots.get_mut(&slot) else {
            return;
        };
        let stage = SlotStage::Halted(slot);
        kept.retain(|entry| entry.until != stage);
        if kept.is_empty() {
            self.slots.remove(&slot);
        }
    }

    fn cap_agreed(&mut self, cap: Slot) {
        if cap <= self.cap {
            return;
        }
        self.cap = cap;
        self.slots = self.slots.split_off(&cap);
    }

    pub(crate) fn next_due(&self) -> Option<Timestamp> {
        self.slots.values().flatten().map(|entry| entry.due).min()
    }

    /// The repeats owed at `now`.
    pub(crate) fn tick(&mut self, now: Timestamp) -> Vec<WireOutbound<W>>
    where
        W: Clone,
    {
        let config = self.config;
        let mut owed = Vec::new();
        for entry in self.slots.values_mut().flatten() {
            if entry.due <= now {
                entry.repeats = entry.repeats.saturating_add(1);
                entry.due = config.due(now, entry.until.slot(), entry.repeats);
                owed.push(entry.delivery.clone());
            }
        }
        owed
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use monad_pq_api::{NodeId, WirePriority};

    use super::*;

    const FIRST: TimestampDelta = TimestampDelta::from_millis(5_000);

    const MAX: TimestampDelta = TimestampDelta::from_millis(20_000);

    const CONFIG: RepeaterConfig = RepeaterConfig {
        first_gap: FIRST,
        max_gap: MAX,
    };

    fn repeater() -> Repeater<u64> {
        Repeater::new(CONFIG)
    }

    fn at(millis: u64) -> Timestamp {
        Timestamp::from_millis(millis)
    }

    fn halted(slot: u64) -> SlotStage {
        SlotStage::Halted(Slot(slot))
    }

    fn cap_agreed(slot: u64) -> SlotStage {
        SlotStage::CapAgreed(Slot(slot))
    }

    // a message to the nodes 1..4, with a body that tells messages apart
    fn note(body: u64) -> WireOutbound<u64> {
        note_to_nodes(&[1, 2, 3], body)
    }

    fn note_to_nodes(nodes: &[u64], body: u64) -> WireOutbound<u64> {
        let nodes = nodes.iter().copied().map(NodeId::dummy).collect();
        WireOutbound {
            to: nodes,
            message: body,
            qos: WirePriority::Regular,
        }
    }

    // a gap of `base` plus its offset
    fn is_gap(gap: TimestampDelta, base: TimestampDelta) -> bool {
        let offset = TimestampDelta::from_nanos(base.as_nanos() / OFFSET_DIVISOR);
        base <= gap && gap <= base + offset
    }

    // the next `count` sends of the repeater, with their times
    fn sends(repeater: &mut Repeater<u64>, count: usize) -> Vec<(Timestamp, u64)> {
        let mut sends = Vec::new();
        while sends.len() < count {
            let due = repeater.next_due().expect("armed");
            let owed = repeater.tick(due);
            sends.extend(owed.into_iter().map(|note| (due, note.message)));
        }
        sends
    }

    #[test]
    fn an_equal_re_record_is_deduped() {
        let mut repeater = repeater();
        repeater.record(at(0), halted(1), note(7));
        repeater.record(at(1_000), halted(1), note(7));
        repeater.record(at(1_000), halted(1), note_to_nodes(&[3], 7));
        repeater.record(at(1_000), halted(1), note(8));

        assert_eq!(
            repeater.tick(at(7_000)),
            vec![note(7), note_to_nodes(&[3], 7), note(8)]
        );
    }

    #[test]
    fn the_first_repeat_comes_a_first_gap_after_the_send() {
        let mut repeater = repeater();
        repeater.record(at(1_000), halted(1), note(7));
        let due = repeater.next_due().expect("armed");
        let gap = due.duration_since(at(1_000)).unwrap();
        assert!(is_gap(gap, FIRST), "{gap:?}");

        let before = due.saturating_sub_delta(TimestampDelta::from_nanos(1));
        assert!(repeater.tick(before).is_empty());
        assert_eq!(repeater.tick(due), vec![note(7)]);
    }

    #[test]
    fn the_gap_doubles_up_to_the_max_gap() {
        let mut repeater = repeater();
        repeater.record(at(0), halted(1), note(7));
        let sends = sends(&mut repeater, 6);
        let bases = [5_000, 10_000, 20_000, 20_000, 20_000, 20_000];
        let mut last = at(0);
        for ((time, _), base) in sends.into_iter().zip(bases) {
            let gap = time.duration_since(last).unwrap();
            assert!(is_gap(gap, TimestampDelta::from_millis(base)), "{gap:?}");
            assert!(gap <= CONFIG.longest_gap(), "{gap:?}");
            last = time;
        }
    }

    // a new message, a known one, other slots' events and a cap at the slot
    // leave the gap of a kept message as it was
    #[test]
    fn nothing_resets_the_gap() {
        let mut repeater = repeater();
        repeater.record(at(0), halted(1), note(7));
        let three = sends(&mut repeater, 3);
        let due = repeater.next_due().expect("armed");
        assert!(is_gap(due.duration_since(three[2].0).unwrap(), MAX));

        let now = three[2].0 + TimestampDelta::from_millis(1_000);
        repeater.record(now, halted(1), note(7));
        repeater.record(now, halted(1), note(8));
        repeater.record(now, halted(2), note(9));
        repeater.handle_lifecycle(SlotLifecycle::Halted { slot: Slot(2) });
        repeater.handle_lifecycle(SlotLifecycle::Opened {
            slot: Slot(3),
            deadline: now,
        });
        repeater.handle_lifecycle(SlotLifecycle::CapAgreed { cap: Slot(1) });

        let next = sends(&mut repeater, 4);
        let seven = next.iter().find(|(_, note)| *note == 7).expect("repeated");
        assert_eq!(seven.0, due);
    }

    #[test]
    fn the_offsets_are_deterministic_small_and_apart() {
        let first_repeats = || {
            let mut repeater = repeater();
            for slot in 0..16 {
                repeater.record(at(0), halted(slot), note(slot));
            }
            sends(&mut repeater, 16)
        };
        let times = first_repeats();
        assert_eq!(times, first_repeats());
        for (time, _) in &times {
            assert!(is_gap(time.duration_since(at(0)).unwrap(), FIRST));
        }
        let apart: BTreeSet<Timestamp> = times.iter().map(|(time, _)| *time).collect();
        assert_eq!(apart.len(), 16);
    }

    #[test]
    fn a_halt_drops_only_the_messages_until_the_halt_of_its_slot() {
        let mut repeater = repeater();
        repeater.record(at(0), halted(1), note(1));
        repeater.record(at(0), cap_agreed(1), note(2));
        repeater.record(at(0), halted(2), note(3));
        repeater.record(at(0), cap_agreed(2), note(4));

        repeater.handle_lifecycle(SlotLifecycle::Halted { slot: Slot(1) });
        assert_eq!(repeater.tick(at(6_000)), vec![note(2), note(3), note(4)]);

        repeater.handle_lifecycle(SlotLifecycle::Halted { slot: Slot(2) });
        assert_eq!(repeater.tick(at(30_000)), vec![note(2), note(4)]);
    }

    #[test]
    fn a_cap_drops_every_message_below_it() {
        let mut repeater = repeater();
        for slot in 0..6 {
            repeater.record(at(0), halted(slot), note(slot));
            repeater.record(at(0), cap_agreed(slot), note(10 + slot));
        }

        repeater.handle_lifecycle(SlotLifecycle::CapAgreed { cap: Slot(4) });
        let kept = vec![note(4), note(14), note(5), note(15)];
        assert_eq!(repeater.tick(at(6_000)), kept);

        // a lower or equal cap changes nothing, nor does execution
        repeater.handle_lifecycle(SlotLifecycle::CapAgreed { cap: Slot(2) });
        repeater.handle_lifecycle(SlotLifecycle::ExecAgreed { cap: Slot(9) });
        assert_eq!(repeater.tick(at(30_000)), kept);

        repeater.handle_lifecycle(SlotLifecycle::CapAgreed { cap: Slot(6) });
        assert!(repeater.tick(at(60_000)).is_empty());
    }

    #[test]
    fn a_send_for_a_closed_slot_is_not_recorded() {
        let mut repeater = repeater();
        repeater.handle_lifecycle(SlotLifecycle::CapAgreed { cap: Slot(4) });
        repeater.record(at(0), cap_agreed(3), note(3));
        repeater.record(at(0), halted(4), note(4));

        assert_eq!(repeater.tick(at(6_000)), vec![note(4)]);
    }

    #[test]
    fn nothing_is_due_while_nothing_is_kept() {
        let mut repeater = repeater();
        assert_eq!(repeater.next_due(), None);

        repeater.record(at(0), halted(1), note(1));
        assert!(repeater.next_due().is_some());

        repeater.handle_lifecycle(SlotLifecycle::Halted { slot: Slot(1) });
        assert_eq!(repeater.next_due(), None);
    }

    #[test]
    fn the_tick_is_due_when_the_earliest_message_is() {
        let mut repeater = repeater();
        repeater.record(at(3_000), halted(1), note(8));
        let later = repeater.next_due().expect("armed");
        repeater.record(at(1_000), halted(2), note(7));
        let earlier = repeater.next_due().expect("armed");
        assert!(earlier < later);

        assert_eq!(repeater.tick(earlier), vec![note(7)]);
        assert_eq!(repeater.next_due(), Some(later));
    }
}
