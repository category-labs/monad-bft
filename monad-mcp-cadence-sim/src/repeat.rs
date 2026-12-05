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

//! The repeats of a node's outbound messages, as the production network
//! layer does them (monad-mcp-node/src/network/repeater.rs): a message with
//! `RepeatUntil::Commit(slot)` is re-sent every interval while the slot is
//! undecided locally; one with `RepeatUntil::CapAdvanced(slot)` (a
//! certificate) replaces the messages of its slot and is re-sent until the
//! local cap is more than `certificate_retention` slots past it, and at
//! least once.

use std::collections::BTreeMap;

use monad_mcp_common::{RepeatUntil, Slot, SlotLifecycle, Timestamp, TimestampDelta, stub::NodeId};

#[derive(Clone, Copy, Debug)]
pub struct RepeatConfig {
    /// Tick period, and the age after which an undecided slot is repeated
    pub interval: TimestampDelta,
    /// A certificate is repeated until its slot < cap - retention
    pub certificate_retention: u64,
}

impl Default for RepeatConfig {
    // the defaults of the production [repeater] table
    fn default() -> Self {
        Self {
            interval: TimestampDelta::from_millis(5_000),
            certificate_retention: 50,
        }
    }
}

/// What a node is repeating, for tests.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct RepeatStatus {
    /// slots whose messages are repeated until they commit
    pub undecided: Vec<Slot>,
    /// slots whose certificate is repeated until the cap passes them
    pub certified: Vec<Slot>,
    /// message copies put on the network by repeats so far
    pub sent: u64,
}

// one message for its recipients, this node excluded
pub(crate) type Delivery<M> = (Vec<NodeId>, M);

struct Undecided<M> {
    since: Timestamp,
    deliveries: Vec<Delivery<M>>,
}

struct Certificate<M> {
    delivery: Delivery<M>,
    repeated: bool,
}

pub(crate) struct Repeater<M> {
    config: RepeatConfig,
    // message equality, for the dedup of re-recorded messages
    same: fn(&M, &M) -> bool,
    undecided: BTreeMap<Slot, Undecided<M>>,
    finalized: BTreeMap<Slot, Certificate<M>>,
    // armed while anything is pending
    next_tick: Option<Timestamp>,
    sent: u64,
}

impl<M: Clone> Repeater<M> {
    pub(crate) fn new(config: RepeatConfig, same: fn(&M, &M) -> bool) -> Self {
        Self {
            config,
            same,
            undecided: BTreeMap::new(),
            finalized: BTreeMap::new(),
            next_tick: None,
            sent: 0,
        }
    }

    fn is_pending(&self) -> bool {
        !self.undecided.is_empty() || !self.finalized.is_empty()
    }

    pub(crate) fn handle_send(
        &mut self,
        now: Timestamp,
        rule: RepeatUntil,
        to: Vec<NodeId>,
        message: M,
    ) {
        if to.is_empty() {
            return;
        }
        match rule {
            RepeatUntil::Commit(slot) => self.record(now, slot, (to, message)),
            RepeatUntil::CapAdvanced(slot) => self.certify(slot, (to, message)),
        }
    }

    fn record(&mut self, now: Timestamp, slot: Slot, delivery: Delivery<M>) {
        if self.finalized.contains_key(&slot) {
            return;
        }
        let same = self.same;
        let undecided = self.undecided.entry(slot).or_insert_with(|| Undecided {
            since: now,
            deliveries: Vec::new(),
        });
        let known = undecided
            .deliveries
            .iter()
            .any(|(to, message)| *to == delivery.0 && same(message, &delivery.1));
        if !known {
            undecided.deliveries.push(delivery);
        }
    }

    fn certify(&mut self, slot: Slot, delivery: Delivery<M>) {
        self.undecided.remove(&slot);
        let certificate = Certificate {
            delivery,
            repeated: false,
        };
        self.finalized.insert(slot, certificate);
    }

    pub(crate) fn handle_lifecycle(&mut self, event: SlotLifecycle) {
        match event {
            SlotLifecycle::Opened { .. } | SlotLifecycle::Declined { .. } => {}
            // finalized or faulted: nothing of the slot is repeated further
            SlotLifecycle::Completed { slot } => {
                self.undecided.remove(&slot);
            }
            SlotLifecycle::CapAdvance { cap } => {
                // a cap jump closes slots without a local finalization
                self.undecided = self.undecided.split_off(&cap);
                let floor = cap
                    .checked_sub(self.config.certificate_retention)
                    .unwrap_or(Slot::MIN);
                self.finalized
                    .retain(|slot, certificate| *slot >= floor || !certificate.repeated);
            }
        }
    }

    // starts the tick once something is pending
    pub(crate) fn arm(&mut self, now: Timestamp) {
        if self.is_pending() && self.next_tick.is_none() {
            self.next_tick = Some(now + self.config.interval);
        }
    }

    pub(crate) fn next_due(&self) -> Option<Timestamp> {
        self.next_tick
    }

    /// The repeats owed at `now`: every message of an undecided slot first
    /// sent at least `interval` ago, and every retained certificate.
    pub(crate) fn tick(&mut self, now: Timestamp) -> Vec<Delivery<M>> {
        let mut due = Vec::new();
        for undecided in self.undecided.values() {
            let Some(age) = now.duration_since(undecided.since) else {
                continue;
            };
            if age >= self.config.interval {
                due.extend(undecided.deliveries.iter().cloned());
            }
        }
        for certificate in self.finalized.values_mut() {
            certificate.repeated = true;
            due.push(certificate.delivery.clone());
        }
        self.sent += due.iter().map(|(to, _)| to.len() as u64).sum::<u64>();
        self.next_tick = self.is_pending().then(|| now + self.config.interval);
        due
    }

    pub(crate) fn status(&self) -> RepeatStatus {
        RepeatStatus {
            undecided: self.undecided.keys().copied().collect(),
            certified: self.finalized.keys().copied().collect(),
            sent: self.sent,
        }
    }
}
