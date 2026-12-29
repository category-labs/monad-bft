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
//!
//! deviation(F-repeat-backoff): a slot that nothing ends keeps every message
//! of it on the wire, and in a stall without a quorum that is every slot
//! due since the stall began. So the gap between the repeats of a message
//! grows while its slot makes no progress: the interval up to the repeat
//! after [`BACKOFF_AFTER`], then twice the gap each time up to
//! `backoff_limit`. Progress puts every message of a slot back to the
//! interval, counted from its last send, so one already older than that
//! goes out at the next tick. It is either of:
//! - a new message of this node for the slot;
//! - the first message of a peer on a slot: the peer reaches this node
//!   (again), which is progress of every slot it was not heard on. This is
//!   what a heal looks like. The validators vote on a slot at the same time,
//!   so their backed-off repeats of it stay in phase and the first of them
//!   can be a whole gap after the heal; the slots are out of phase with
//!   each other, so the first message of any slot crosses soon, and every
//!   slot answers it within the interval.
//!
//! A later message of a known peer is not progress, or the repeats of the
//! peers on the same side of a cut would keep each other at the interval.
//! Without progress two repeats are at most `backoff_limit` apart. The node
//! sets it to Coda's view timeout by default: a validator inside a view
//! sends a new message of the slot before its repeats back off, so the
//! limit is what a slot that stalled waits for a message again.
//!
//! deviation(F-repeat-supersede): a message may carry a repeat key. It then
//! replaces the recorded message with the same key and recipients, in
//! whatever slot that one is filed: the later message says everything the
//! earlier one did. Cadence keys its range messages, one message for a run
//! of slots, which it re-sends longer each time the run grows; without the
//! rule every earlier form would repeat until the cap passed it. The
//! replacement is a new message of its slot, and progress as any other.
//! A keyed message is filed under the last slot it covers and covers its
//! kind from the slot of its key on, so it also replaces a message of the
//! same kind and recipients whose key starts later and that is filed at or
//! below it: what that one said lies inside it. This ends the earlier form
//! of a run that grew at its start, or that two runs merged into.

use std::collections::{BTreeMap, BTreeSet};

use monad_mcp_common::{Slot, Timestamp, TimestampDelta};
use monad_pq_api::{
    NodeId, SlotLifecycle,
    network::{RepeatKey, WireOutbound},
};

/// Repeats of a message without progress that are still followed by the
/// interval; each later one doubles the gap.
pub const BACKOFF_AFTER: u32 = 3;

/// The default `backoff_limit`, in multiples of the interval.
pub const BACKOFF_FACTOR: u64 = 2;

#[derive(Clone, Copy)]
pub struct RepeaterConfig {
    /// Tick period, and the age of a send after which it is repeated
    pub interval: TimestampDelta,
    /// The longest gap between two repeats of a message whose slot makes no
    /// progress; the interval itself turns the back-off off
    pub backoff_limit: TimestampDelta,
}

impl RepeaterConfig {
    /// The default back-off: up to [`BACKOFF_FACTOR`] times the interval.
    pub fn new(interval: TimestampDelta) -> Self {
        let backoff_limit = interval.checked_mul(BACKOFF_FACTOR).expect("in range");
        Self {
            interval,
            backoff_limit,
        }
    }

    // the gap after `repeats` repeats without progress:
    // interval * 2^(repeats - BACKOFF_AFTER), at most the limit
    fn gap(&self, repeats: u32) -> TimestampDelta {
        let doublings = repeats.saturating_sub(BACKOFF_AFTER).min(32);
        let gap = self.interval.as_nanos().saturating_mul(1 << doublings);
        TimestampDelta::from_nanos(gap)
            .min(self.backoff_limit)
            .max(self.interval)
    }
}

struct Entry<W> {
    delivery: WireOutbound<W>,
    // set: a later message with this key and these recipients replaces it
    key: Option<RepeatKey>,
    last_sent: Timestamp,
    // repeats since the last progress of the slot
    repeats: u32,
}

struct Pending<W> {
    // in insertion order
    entries: Vec<Entry<W>>,
    // the peers heard since the slot has a message: validators only
    heard: BTreeSet<NodeId>,
}

impl<W> Default for Pending<W> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            heard: BTreeSet::new(),
        }
    }
}

impl<W> Pending<W> {
    // back to the interval; the earliest time a message is due then
    fn progress(&mut self, config: &RepeaterConfig) -> Option<Timestamp> {
        for entry in &mut self.entries {
            entry.repeats = 0;
        }
        let due = self.entries.iter().map(|entry| entry.due(config));
        due.min()
    }
}

impl<W> Entry<W> {
    fn due(&self, config: &RepeaterConfig) -> Timestamp {
        self.last_sent + config.gap(self.repeats)
    }
}

pub(crate) struct Repeater<W> {
    config: RepeaterConfig,
    // slot order, and insertion order within a slot: a deterministic output
    slots: BTreeMap<Slot, Pending<W>>,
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
    /// until the next cap. A new message is progress of its slot.
    #[cfg(test)]
    pub(crate) fn record(&mut self, now: Timestamp, slot: Slot, delivery: WireOutbound<W>)
    where
        W: PartialEq,
    {
        self.record_keyed(now, slot, delivery, None);
    }

    /// [`Self::record`] of a message that, with a key, replaces the one
    /// recorded before under the same key for the same recipients.
    pub(crate) fn record_keyed(
        &mut self,
        now: Timestamp,
        slot: Slot,
        delivery: WireOutbound<W>,
        key: Option<RepeatKey>,
    ) where
        W: PartialEq,
    {
        if slot < self.cap {
            return;
        }
        if let Some(key) = key {
            // the same key, or a range inside this one; the same message
            // again replaces nothing
            let covers = |filed: Slot, earlier: RepeatKey| {
                earlier.kind == key.kind
                    && (earlier.from == key.from || (earlier.from > key.from && filed <= slot))
            };
            self.slots.retain(|filed, pending| {
                pending.entries.retain(|entry| {
                    !entry.key.is_some_and(|earlier| covers(*filed, earlier))
                        || entry.delivery.to != delivery.to
                        || entry.delivery.message == delivery.message
                });
                !pending.entries.is_empty()
            });
        }
        let pending = self.slots.entry(slot).or_default();
        let known = pending.entries.iter().any(|entry| {
            entry.delivery.to == delivery.to && entry.delivery.message == delivery.message
        });
        if !known {
            pending.entries.push(Entry {
                delivery,
                key,
                last_sent: now,
                repeats: 0,
            });
            let due = pending.progress(&self.config);
            self.wake(due);
        }
    }

    /// Whether a message of `sender` on `slot` would be its first: only a
    /// slot with a message to repeat keeps track.
    pub(crate) fn is_new_peer(&self, slot: Slot, sender: &NodeId) -> bool {
        let pending = self.slots.get(&slot);
        pending.is_some_and(|pending| !pending.heard.contains(sender))
    }

    /// The first message of a validator of `slot` on it. The peer reaches
    /// this node (again): that is progress of every slot it was not heard
    /// on, and it counts as heard on them. The caller vouches for the
    /// sender, which bounds the sets.
    pub(crate) fn heard(&mut self, slot: Slot, sender: NodeId) {
        if !self.is_new_peer(slot, &sender) {
            return;
        }
        let mut due: Option<Timestamp> = None;
        for pending in self.slots.values_mut() {
            if pending.heard.insert(sender) {
                due = due.into_iter().chain(pending.progress(&self.config)).min();
            }
        }
        self.wake(due);
    }

    fn wake(&mut self, due: Option<Timestamp>) {
        self.next_tick = match (self.next_tick, due) {
            (Some(tick), Some(due)) => Some(tick.min(due)),
            (tick, due) => tick.or(due),
        };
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

    // stops the tick once nothing is pending; `record`, `heard` and `tick`
    // set it to the earliest time a message is due
    pub(crate) fn arm(&mut self, _now: Timestamp) {
        if self.slots.is_empty() {
            self.next_tick = None;
        }
    }

    pub(crate) fn next_due(&self) -> Option<Timestamp> {
        self.next_tick
    }

    /// The repeats owed at `now`: each recorded message at least its gap
    /// after its last send.
    pub(crate) fn tick(&mut self, now: Timestamp) -> Vec<WireOutbound<W>>
    where
        W: Clone,
    {
        let config = self.config;
        let mut due = Vec::new();
        let mut next_tick: Option<Timestamp> = None;
        let entries = self.slots.values_mut().flat_map(|slot| &mut slot.entries);
        for entry in entries {
            if entry.due(&config) <= now {
                entry.last_sent = now;
                entry.repeats = entry.repeats.saturating_add(1);
                due.push(entry.delivery.clone());
            }
            let at = entry.due(&config);
            next_tick = Some(next_tick.map_or(at, |tick| tick.min(at)));
        }
        self.next_tick = next_tick;
        due
    }
}

#[cfg(test)]
mod tests {
    use monad_mcp_common::{Outbound, WirePriority};
    use monad_pq_api::NodeId;

    use super::*;

    const INTERVAL: TimestampDelta = TimestampDelta::from_millis(5_000);

    const LIMIT: TimestampDelta = TimestampDelta::from_millis(20_000);

    fn repeater() -> Repeater<u64> {
        Repeater::new(RepeaterConfig {
            interval: INTERVAL,
            backoff_limit: LIMIT,
        })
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
            to: nodes,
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

    fn key(from: u64) -> Option<RepeatKey> {
        Some(RepeatKey {
            kind: 0,
            from: Slot(from),
        })
    }

    #[test]
    fn a_keyed_message_replaces_its_predecessor_in_any_slot() {
        let mut repeater = repeater();
        // a run from slot 2, filed under its last slot, grows twice
        repeater.record_keyed(at(0), Slot(4), note(24), key(2));
        repeater.record_keyed(at(1_000), Slot(5), note(25), key(2));
        repeater.record_keyed(at(2_000), Slot(9), note(29), key(2));
        assert_eq!(repeater.tick(at(7_000)), vec![note(29)]);

        // the cap still ends it, at the slot it is filed under
        repeater.handle_lifecycle(SlotLifecycle::CapAgreed { cap: Slot(9) });
        assert_eq!(repeater.tick(at(12_000)), vec![note(29)]);
        repeater.handle_lifecycle(SlotLifecycle::CapAgreed { cap: Slot(10) });
        assert!(repeater.tick(at(17_000)).is_empty());
        repeater.arm(at(17_000));
        assert_eq!(repeater.next_due(), None);
    }

    #[test]
    fn a_keyed_message_leaves_the_others_alone() {
        let mut repeater = repeater();
        repeater.record(at(0), Slot(4), note(1));
        repeater.record_keyed(at(0), Slot(4), note(24), key(2));
        // another key that reaches beyond, other recipients, another kind
        // and no key
        repeater.record_keyed(at(0), Slot(8), note(38), key(3));
        repeater.record_keyed(at(0), Slot(4), note_to_nodes(&[3], 24), key(2));
        let other_kind = Some(RepeatKey {
            kind: 1,
            from: Slot(3),
        });
        repeater.record_keyed(at(0), Slot(4), note(44), other_kind);
        // a key that starts below
        repeater.record_keyed(at(0), Slot(1), note(11), key(1));

        repeater.record_keyed(at(0), Slot(6), note(26), key(2));
        assert_eq!(
            repeater.tick(at(5_000)),
            vec![
                note(11),
                note(1),
                note_to_nodes(&[3], 24),
                note(44),
                note(26),
                note(38),
            ]
        );
    }

    // A run of slots 7..=20 grows at its start to 6, and two runs 0..=4
    // and 7..=20 merge into 0..=20: the earlier forms lie inside the new
    // range and end with it.
    #[test]
    fn a_keyed_message_replaces_the_ranges_inside_it() {
        let mut repeater = repeater();
        repeater.record_keyed(at(0), Slot(20), note(720), key(7));
        repeater.record_keyed(at(1_000), Slot(20), note(620), key(6));
        assert_eq!(repeater.tick(at(6_000)), vec![note(620)]);

        let mut repeater = self::repeater();
        repeater.record_keyed(at(0), Slot(4), note(4), key(0));
        repeater.record_keyed(at(0), Slot(20), note(720), key(7));
        repeater.record_keyed(at(1_000), Slot(20), note(20), key(0));
        assert_eq!(repeater.tick(at(6_000)), vec![note(20)]);

        // a range that grew at its start and stops short of the earlier
        // one's end does not replace it
        let mut repeater = self::repeater();
        repeater.record_keyed(at(0), Slot(20), note(720), key(7));
        repeater.record_keyed(at(1_000), Slot(19), note(619), key(6));
        assert_eq!(repeater.tick(at(6_000)), vec![note(619), note(720)]);
    }

    #[test]
    fn the_same_keyed_message_again_is_deduped_and_keeps_its_clock() {
        let mut repeater = repeater();
        repeater.record_keyed(at(0), Slot(4), note(24), key(2));
        repeater.record_keyed(at(3_000), Slot(4), note(24), key(2));
        assert_eq!(repeater.next_due(), Some(at(5_000)));
        assert_eq!(repeater.tick(at(5_000)), vec![note(24)]);
    }

    #[test]
    fn a_replacement_is_progress_of_its_slot_only() {
        let mut repeater = repeater();
        repeater.record(at(0), Slot(1), note(1));
        repeater.record_keyed(at(0), Slot(4), note(24), key(2));
        // both slots back off: 5 s gaps up to the repeat after the third
        assert_eq!(repeats(&mut repeater, 5), [5, 10, 15, 20, 30]);
        // the run grows within its slot: slot 4 is back at the interval,
        // slot 1 keeps its gap
        repeater.record(at(31_000), Slot(4), note(9));
        repeater.record_keyed(at(31_000), Slot(4), note(25), key(2));
        let mut next = Vec::new();
        while next.len() < 4 {
            let due = repeater.next_due().expect("armed");
            for repeat in repeater.tick(due) {
                next.push((due, repeat));
            }
        }
        assert_eq!(
            next,
            vec![
                (at(36_000), note(9)),
                (at(36_000), note(25)),
                (at(41_000), note(9)),
                (at(41_000), note(25))
            ]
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

    // the times of the next `count` ticks that repeat something, in seconds
    fn repeats(repeater: &mut Repeater<u64>, count: usize) -> Vec<u64> {
        let mut times = Vec::new();
        while times.len() < count {
            let due = repeater.next_due().expect("armed");
            if !repeater.tick(due).is_empty() {
                times.push(due.duration_since(at(0)).unwrap().as_millis() / 1_000);
            }
        }
        times
    }

    #[test]
    fn a_slot_without_progress_backs_off_to_the_limit() {
        let mut repeater = repeater();
        repeater.record(at(0), Slot(1), note(7));
        // gaps: the interval four times, then 10 s, then the limit
        assert_eq!(
            repeats(&mut repeater, 8),
            vec![5, 10, 15, 20, 30, 50, 70, 90]
        );
    }

    #[test]
    fn the_interval_as_limit_turns_the_back_off_off() {
        for backoff_limit in [INTERVAL, TimestampDelta::from_millis(1)] {
            let mut repeater = Repeater::new(RepeaterConfig {
                interval: INTERVAL,
                backoff_limit,
            });
            repeater.record(at(0), Slot(1), note(7));
            assert_eq!(repeats(&mut repeater, 6), vec![5, 10, 15, 20, 25, 30]);
        }
    }

    #[test]
    fn the_default_limit_is_twice_the_interval() {
        let mut repeater = Repeater::new(RepeaterConfig::new(INTERVAL));
        repeater.record(at(0), Slot(1), note(7));
        assert_eq!(repeats(&mut repeater, 7), vec![5, 10, 15, 20, 30, 40, 50]);
    }

    #[test]
    fn a_new_message_resets_the_back_off_of_its_slot() {
        let mut repeater = repeater();
        repeater.record(at(0), Slot(1), note(7));
        repeater.record(at(0), Slot(2), note(9));
        assert_eq!(repeats(&mut repeater, 5), vec![5, 10, 15, 20, 30]);
        assert_eq!(repeater.next_due(), Some(at(50_000)));

        // a known message is no progress
        repeater.record(at(31_000), Slot(1), note(7));
        assert_eq!(repeater.next_due(), Some(at(50_000)));

        // a new one is: the old message is due the interval after its last
        // send, and the back-off starts over
        repeater.record(at(32_000), Slot(1), note(8));
        assert_eq!(repeater.next_due(), Some(at(35_000)));
        assert_eq!(repeater.tick(at(35_000)), vec![note(7)]);
        assert_eq!(repeater.tick(at(37_000)), vec![note(8)]);
        assert_eq!(repeater.tick(at(40_000)), vec![note(7)]);
        assert_eq!(repeater.tick(at(42_000)), vec![note(8)]);
        // the other slot stayed backed off
        assert_eq!(repeater.tick(at(49_999)), vec![note(7), note(8)]);
        assert_eq!(repeater.tick(at(50_000)), vec![note(9)]);
        assert_eq!(repeater.tick(at(69_999)), vec![note(7), note(8)]);
        assert_eq!(repeater.tick(at(70_000)), vec![note(9)]);
    }

    #[test]
    fn the_first_message_of_a_peer_resets_the_back_off_of_its_slot() {
        let peer = NodeId::dummy(1);
        let mut repeater = repeater();
        repeater.record(at(0), Slot(1), note(7));
        assert!(repeater.is_new_peer(Slot(1), &peer));
        repeater.heard(Slot(1), peer);
        // nothing was backed off: nothing moves
        assert_eq!(repeater.next_due(), Some(at(5_000)));
        assert_eq!(repeats(&mut repeater, 6), vec![5, 10, 15, 20, 30, 50]);
        assert_eq!(repeater.next_due(), Some(at(70_000)));

        // a later message of the same peer is no progress
        assert!(!repeater.is_new_peer(Slot(1), &peer));
        repeater.heard(Slot(1), peer);
        assert_eq!(repeater.next_due(), Some(at(70_000)));

        // another peer, 2 s after the last send: due the interval after it
        repeater.heard(Slot(1), NodeId::dummy(2));
        assert_eq!(repeater.next_due(), Some(at(55_000)));
        assert_eq!(repeats(&mut repeater, 6), vec![55, 60, 65, 70, 80, 100]);

        // and one more than the interval after the last send: due at once
        assert_eq!(repeater.next_due(), Some(at(120_000)));
        repeater.heard(Slot(1), NodeId::dummy(3));
        assert_eq!(repeater.next_due(), Some(at(105_000)));
        assert_eq!(repeater.tick(at(110_000)), vec![note(7)]);
        assert_eq!(repeater.next_due(), Some(at(115_000)));
    }

    #[test]
    fn a_peer_back_on_one_slot_resets_every_slot_it_was_not_heard_on() {
        let (known, back) = (NodeId::dummy(1), NodeId::dummy(2));
        let mut repeater = repeater();
        // three slots, out of phase by a second; the last had both peers
        // before the others had a message
        for slot in [3, 1, 2] {
            repeater.record(at(slot * 1_000), Slot(slot), note(slot));
            repeater.heard(Slot(slot), known);
            if slot == 3 {
                repeater.heard(Slot(slot), back);
            }
        }
        // every slot is backed off to the limit
        while repeater.next_due() < Some(at(51_000)) {
            repeater.tick(repeater.next_due().unwrap());
        }
        assert_eq!(repeater.tick(at(51_000)), vec![note(1)]);
        assert_eq!(repeater.tick(at(52_000)), vec![note(2)]);
        assert_eq!(repeater.tick(at(53_000)), vec![note(3)]);
        assert_eq!(repeater.next_due(), Some(at(71_000)));

        // a known peer on any slot changes nothing
        repeater.heard(Slot(1), known);
        assert_eq!(repeater.next_due(), Some(at(71_000)));

        // the peer is back on slot 1: slot 2 follows, slot 3 knew it
        repeater.heard(Slot(1), back);
        assert_eq!(repeater.next_due(), Some(at(56_000)));
        assert_eq!(repeater.tick(at(60_000)), vec![note(1), note(2)]);
        assert_eq!(repeater.next_due(), Some(at(65_000)));
        assert!(!repeater.is_new_peer(Slot(2), &back));
        assert_eq!(repeater.tick(at(72_999)), vec![note(1), note(2)]);
        assert_eq!(repeater.tick(at(73_000)), vec![note(3)]);
    }

    #[test]
    fn a_peer_is_tracked_only_on_a_slot_with_a_message() {
        let peer = NodeId::dummy(1);
        let mut repeater = repeater();
        repeater.record(at(0), Slot(4), note(7));
        assert!(!repeater.is_new_peer(Slot(5), &peer));
        repeater.heard(Slot(5), peer);
        assert_eq!(repeater.slots.len(), 1);

        // the cap drops the peers with the slot
        repeater.heard(Slot(4), peer);
        repeater.handle_lifecycle(SlotLifecycle::CapAgreed { cap: Slot(5) });
        assert!(!repeater.is_new_peer(Slot(4), &peer));
        assert!(repeater.slots.is_empty());
    }
}
