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

//! The fixed slot schedule and the gate, the conductor of Quantum Cadence
//! on a fixed schedule (docs/pq-fixed-schedule.md §3).
//!
//! ```text
//! D_s = D_0 + s·τ                     start(s) = D_s − lead
//! open s    at the first time now ≥ start(s), every smaller slot is open,
//!           and s < cap + B
//! decline s at D_s if s is not open
//! ```
//!
//! `cap` is the first slot the validator has not halted in: the end of the
//! contiguous prefix of halted slots, opened or not, or the cap of a chain
//! certificate above it. Within one [`Gate::step`] the gate opens first and
//! declines second, so a slot it may open at `D_s` is never declined.
//! deviation(F-conductor-cap): there is no window, no deadline agreement and
//! no conductor message; the only jump of the cap is [`Gate::jump`], from a
//! ChainCert of Chain Sync.

use std::{num::NonZeroU64, ops::Range};

use monad_pq_api::{Timestamp, TimestampDelta};

use super::interval::IntervalSet;

/// A time that is never reached.
pub const NEVER: Timestamp = Timestamp::from_nanos(u128::MAX);

/// The fixed schedule: deadlines and start times of every slot.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Schedule {
    /// `D_0`, the deadline of slot 0
    pub genesis_deadline: Timestamp,
    /// `τ`, positive
    pub slot_interval: TimestampDelta,
    /// `start(s) = D_s − lead`
    pub lead: TimestampDelta,
}

impl Schedule {
    /// Panics on a zero slot interval: the claims are vacuous at `τ = 0`.
    pub fn new(
        genesis_deadline: Timestamp,
        slot_interval: TimestampDelta,
        lead: TimestampDelta,
    ) -> Self {
        assert!(slot_interval > TimestampDelta::ZERO, "zero slot interval");
        Self {
            genesis_deadline,
            slot_interval,
            lead,
        }
    }

    /// Past the representable range a deadline is clamped: it is never
    /// reached.
    pub fn deadline(&self, slot: u64) -> Timestamp {
        self.genesis_deadline
            .checked_add_deltas(self.slot_interval, slot)
            .unwrap_or(NEVER)
    }

    pub fn start(&self, slot: u64) -> Timestamp {
        self.deadline(slot).saturating_sub_delta(self.lead)
    }

    /// The first slot whose deadline is after `t`: every slot below has
    /// `D_s ≤ t`.
    pub fn first_deadline_after(&self, t: Timestamp) -> u64 {
        let d0 = self.genesis_deadline.as_nanos();
        let t = t.as_nanos();
        if t < d0 {
            return 0;
        }
        let tau = u128::from(self.slot_interval.as_nanos());
        u64::try_from((t - d0) / tau + 1).unwrap_or(u64::MAX)
    }

    /// The first slot whose start is after `t`.
    pub fn first_start_after(&self, t: Timestamp) -> u64 {
        match t.checked_add_delta(self.lead) {
            Some(t) => self.first_deadline_after(t),
            None => u64::MAX,
        }
    }
}

/// What one [`Gate::step`] did.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct GateStep {
    /// Slots opened, in order. A slot already halted is opened as well; it
    /// is complete at once.
    pub opened: Range<u64>,
    /// Slots whose deadline passed while not open. Some may have halted
    /// already; they cast no vote.
    pub declined: Range<u64>,
}

impl GateStep {
    pub fn is_empty(&self) -> bool {
        self.opened.is_empty() && self.declined.is_empty()
    }
}

/// The gate of one validator.
#[derive(Clone, Debug)]
pub struct Gate {
    schedule: Schedule,
    concurrency: u64,
    cap: u64,
    // halted slots at or above the cap
    halted: IntervalSet,
    // every slot below is open
    next_open: u64,
    // every slot below is open or declined
    next_decline: u64,
    // the first slot the epoch handle does not know: it and the slots
    // above are neither opened nor declined until a handle knows it
    limit: u64,
}

impl Gate {
    /// A gate whose slots below `cap` are halted. Nothing at or above it
    /// is open or declined: after a restart the first [`Self::step`] opens
    /// and declines again what the time and the cap allow.
    pub fn new(schedule: Schedule, concurrency: NonZeroU64, cap: u64) -> Self {
        Self {
            schedule,
            concurrency: concurrency.get(),
            cap,
            halted: IntervalSet::new(),
            next_open: cap,
            next_decline: cap,
            limit: u64::MAX,
        }
    }

    /// The first slot the epoch handle does not know. The gate neither
    /// opens nor declines it, nor any slot above, until a later limit
    /// passes it: the validators and the proposers of the slot are needed
    /// to take part in it and to weigh its messages, and a slot skipped
    /// would leave a gap in the log.
    pub fn set_limit(&mut self, limit: u64) {
        self.limit = limit;
    }

    pub fn limit(&self) -> u64 {
        self.limit
    }

    pub fn schedule(&self) -> &Schedule {
        &self.schedule
    }

    pub fn concurrency(&self) -> u64 {
        self.concurrency
    }

    pub fn cap(&self) -> u64 {
        self.cap
    }

    pub fn next_open(&self) -> u64 {
        self.next_open
    }

    pub fn next_decline(&self) -> u64 {
        self.next_decline
    }

    /// The halted slots at or above the cap.
    pub fn halted_above_cap(&self) -> &IntervalSet {
        &self.halted
    }

    pub fn is_halted(&self, slot: u64) -> bool {
        slot < self.cap || self.halted.contains(slot)
    }

    pub fn is_opened(&self, slot: u64) -> bool {
        slot < self.next_open
    }

    /// Declined at its deadline and not opened since.
    pub fn is_declined(&self, slot: u64) -> bool {
        (self.declined_region()).contains(&slot)
    }

    /// The declined, unopened slots (halted ones included).
    pub fn declined_region(&self) -> Range<u64> {
        self.next_open..self.next_decline
    }

    fn admits(&self, slot: u64) -> bool {
        slot < self.cap.saturating_add(self.concurrency)
    }

    /// Opens what can be opened at `now`, then declines what is due.
    pub fn step(&mut self, now: Timestamp) -> GateStep {
        let first_opened = self.next_open;
        while self.admits(self.next_open)
            && self.next_open < self.limit
            && self.schedule.start(self.next_open) <= now
        {
            self.next_open += 1;
        }
        let opened = first_opened..self.next_open;

        let due = self.schedule.first_deadline_after(now).min(self.limit);
        let mut declined = 0..0;
        if due > self.next_decline {
            let first = self.next_decline.max(self.next_open);
            if due > first {
                declined = first..due;
            }
            self.next_decline = due;
        }
        // an opened slot counts as handled at its deadline
        self.next_decline = self.next_decline.max(self.next_open);
        GateStep { opened, declined }
    }

    /// Records a halt; returns true if the cap advanced. The caller steps
    /// the gate again then (eager opening).
    pub fn halt(&mut self, slot: u64) -> bool {
        if slot < self.cap || !self.halted.insert(slot..slot.saturating_add(1)) {
            return false;
        }
        self.advance_over_halted()
    }

    /// A chain certificate: every slot below `cap` is finalized at a quorum,
    /// which counts as halted here. Returns true if the cap advanced. The
    /// slots the jump passes are neither opened nor declined any more.
    pub fn jump(&mut self, cap: u64) -> bool {
        if cap <= self.cap {
            return false;
        }
        self.cap = cap;
        self.halted.trim_below(cap);
        self.advance_over_halted();
        self.next_open = self.next_open.max(self.cap);
        self.next_decline = self.next_decline.max(self.cap);
        true
    }

    /// After a restart: the validator took part in a slot below `end`
    /// before the crash, so the gate had opened every slot below `end`.
    /// They are opened again whatever the time, as far as the cap admits
    /// them. Returns the slots opened.
    pub fn reopen(&mut self, end: u64) -> Range<u64> {
        let first = self.next_open;
        let end = end
            .min(self.cap.saturating_add(self.concurrency))
            .min(self.limit);
        if end <= first {
            return first..first;
        }
        self.next_open = end;
        self.next_decline = self.next_decline.max(end);
        first..end
    }

    fn advance_over_halted(&mut self) -> bool {
        let Some(run) = self.halted.run_of(self.cap) else {
            return false;
        };
        self.cap = run.end;
        self.halted.trim_below(self.cap);
        true
    }

    /// When the gate needs to be stepped next, unless the cap advances
    /// or the limit moves first: the start of the next slot to open if the
    /// cap admits it, and the next deadline, below the limit. [`NEVER`]
    /// when neither is.
    pub fn next_alarm(&self) -> Timestamp {
        let deadline = match self.next_decline < self.limit {
            true => self.schedule.deadline(self.next_decline),
            false => NEVER,
        };
        match self.admits(self.next_open) && self.next_open < self.limit {
            true => deadline.min(self.schedule.start(self.next_open)),
            false => deadline,
        }
    }

    /// The number of opened slots that have not halted.
    pub fn opened_unhalted(&self) -> u64 {
        let opened = self.cap..self.next_open.max(self.cap);
        let halted = self.halted.clip(opened.clone()).len();
        opened.end - opened.start - halted
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use proptest::prelude::*;

    use super::*;

    const TAU: u64 = 100;
    const LEAD: u64 = 50;

    fn ms(t: u64) -> Timestamp {
        Timestamp::from_millis(t)
    }

    fn schedule() -> Schedule {
        Schedule::new(
            ms(1_000),
            TimestampDelta::from_millis(TAU),
            TimestampDelta::from_millis(LEAD),
        )
    }

    fn gate(b: u64) -> Gate {
        Gate::new(schedule(), NonZeroU64::new(b).unwrap(), 0)
    }

    #[test]
    fn schedule_arithmetic() {
        let s = schedule();
        assert_eq!(s.deadline(0), ms(1_000));
        assert_eq!(s.deadline(3), ms(1_300));
        assert_eq!(s.start(3), ms(1_250));
        assert_eq!(s.first_deadline_after(ms(999)), 0);
        assert_eq!(s.first_deadline_after(ms(1_000)), 1);
        assert_eq!(s.first_deadline_after(ms(1_299)), 3);
        assert_eq!(s.first_deadline_after(ms(1_300)), 4);
        assert_eq!(s.first_start_after(ms(1_249)), 3);
        assert_eq!(s.first_start_after(ms(1_250)), 4);
        // a start before the epoch saturates
        let early = Schedule::new(
            ms(10),
            TimestampDelta::from_millis(TAU),
            TimestampDelta::from_millis(LEAD),
        );
        assert_eq!(early.start(0), ms(0));
    }

    #[test]
    fn opens_at_start_and_declines_nothing_in_steady_state() {
        let mut g = gate(2);
        assert_eq!(g.next_alarm(), ms(950));
        assert!(g.step(ms(949)).is_empty());
        assert_eq!(
            g.step(ms(950)),
            GateStep {
                opened: 0..1,
                declined: 0..0
            }
        );
        // slot 0's deadline needs no alarm: it is open
        assert_eq!(g.next_alarm(), ms(1_050));
        assert!(g.step(ms(1_000)).is_empty());
        assert_eq!(g.step(ms(1_050)).opened, 1..2);
        // B = 2: slot 2 waits for slot 0 to halt; slot 1's deadline needs
        // no alarm, it is open
        assert_eq!(g.next_alarm(), ms(1_200));
        assert_eq!(g.opened_unhalted(), 2);
        assert!(g.halt(0));
        assert_eq!(g.cap(), 1);
        assert_eq!(g.next_alarm(), ms(1_150));
        let step = g.step(ms(1_150));
        assert_eq!(step.opened, 2..3);
        assert!(step.declined.is_empty());
    }

    #[test]
    fn a_blocked_slot_is_declined_at_its_deadline_and_opened_late() {
        let mut g = gate(1);
        g.step(ms(950));
        // slot 0 never halts: slots 1, 2 are declined at their deadlines
        assert_eq!(g.step(ms(1_100)).declined, 1..2);
        assert_eq!(g.next_alarm(), ms(1_200));
        assert_eq!(g.step(ms(1_250)).declined, 2..3);
        assert!(g.is_declined(1) && g.is_declined(2) && !g.is_declined(3));
        // the halt of slot 0 opens slot 1 late, eagerly
        assert!(g.halt(0));
        let step = g.step(ms(1_260));
        assert_eq!(step.opened, 1..2);
        assert!(step.declined.is_empty());
        assert!(g.is_opened(1) && !g.is_declined(1));
    }

    #[test]
    fn start_equal_to_deadline_opens_rather_than_declines() {
        let s = Schedule::new(
            ms(1_000),
            TimestampDelta::from_millis(TAU),
            TimestampDelta::ZERO,
        );
        let mut g = Gate::new(s, NonZeroU64::new(1).unwrap(), 0);
        let step = g.step(ms(1_000));
        assert_eq!(
            step,
            GateStep {
                opened: 0..1,
                declined: 0..0
            }
        );
    }

    #[test]
    fn halted_slots_ahead_of_the_cap_complete_on_opening() {
        let mut g = gate(1);
        g.step(ms(1_350));
        assert!(g.is_opened(0));
        assert_eq!(g.declined_region(), 1..4);
        for slot in [2, 1] {
            assert!(!g.halt(slot), "the cap waits for slot 0");
        }
        assert!(g.halt(0));
        assert_eq!(g.cap(), 3);
        // slots 1..3 halted: opened as no-ops; 3 opens and blocks 4
        let step = g.step(ms(1_350));
        assert_eq!(step.opened, 1..4);
        assert_eq!(g.opened_unhalted(), 1);
    }

    #[test]
    fn a_jump_passes_slots_without_opening_or_declining_them() {
        let mut g = gate(2);
        g.step(ms(1_350));
        assert_eq!((g.next_open(), g.next_decline()), (2, 4));
        assert!(!g.halt(6), "above the cap");
        assert!(g.jump(6));
        // slot 6 had halted: the cap passes it too
        assert_eq!(g.cap(), 7);
        assert_eq!((g.next_open(), g.next_decline()), (7, 7));
        assert_eq!(g.opened_unhalted(), 0);
        assert!(!g.jump(7) && !g.jump(3));
        // the slots from the cap on follow the schedule again
        let step = g.step(ms(1_750));
        assert_eq!(step.opened, 7..9);
        assert!(step.declined.is_empty());
    }

    #[test]
    fn a_restarted_gate_opens_what_the_cap_admits_and_declines_the_rest() {
        let mut g = Gate::new(schedule(), NonZeroU64::new(2).unwrap(), 5);
        assert!(!g.halt(6));
        // slots 5..11 are due at 2 000: B = 2 admits 5 and 6
        let step = g.step(ms(2_000));
        assert_eq!(step.opened, 5..7);
        assert_eq!(step.declined, 7..11);
        assert_eq!(g.opened_unhalted(), 1);
    }

    #[test]
    fn a_restarted_gate_reopens_what_it_had_opened_whatever_the_time() {
        let mut g = Gate::new(schedule(), NonZeroU64::new(3).unwrap(), 5);
        assert!(!g.halt(6));
        // the clock is behind every start; slots 5..7 had been opened
        assert_eq!(g.reopen(8), 5..8);
        assert_eq!(g.opened_unhalted(), 2);
        assert!(g.step(ms(0)).is_empty());
        // within the cap's bound only, and never twice
        let mut g = Gate::new(schedule(), NonZeroU64::new(2).unwrap(), 5);
        assert_eq!(g.reopen(9), 5..7);
        assert_eq!(g.reopen(9), 7..7);
        assert_eq!(g.reopen(3), 7..7);
    }

    #[test]
    fn a_slot_at_the_limit_is_neither_opened_nor_declined() {
        let mut g = gate(2);
        g.set_limit(3);
        // at 1 450 slots 0..4 are due and 4 is openable
        let step = g.step(ms(1_450));
        assert_eq!(step.opened, 0..2);
        assert_eq!(step.declined, 2..3);
        assert_eq!(g.next_alarm(), NEVER);
        assert!(g.step(ms(5_000)).is_empty());
        assert_eq!(g.reopen(9), 2..2);
        // the halts let the declined slot 2 open late; slot 3 waits
        g.halt(0);
        g.halt(1);
        let step = g.step(ms(5_000));
        assert_eq!((step.opened, step.declined), (2..3, 0..0));
        assert_eq!(g.next_alarm(), NEVER);
        // a handle that knows slot 3 arrives: it opens late, the rest is
        // declined
        g.set_limit(u64::MAX);
        let step = g.step(ms(5_000));
        assert_eq!((step.opened, step.declined), (3..4, 4..41));
    }

    #[test]
    fn a_cap_out_of_range_neither_panics_nor_opens() {
        for cap in [u64::MAX / 2, u64::MAX - 1, u64::MAX] {
            let mut g = gate(4);
            g.step(ms(1_000));
            assert!(g.jump(cap));
            let step = g.step(ms(5_000));
            assert!(step.is_empty(), "{step:?}");
            assert!(g.next_alarm() > ms(5_000));
            g.halt(cap);
        }
    }

    // a per-slot reference gate: everything the gate's runs encode
    struct Model {
        b: u64,
        opened: BTreeSet<u64>,
        declined: BTreeMap<u64, Timestamp>,
        halted: BTreeSet<u64>,
    }

    impl Model {
        fn cap(&self) -> u64 {
            (0..).find(|s| !self.halted.contains(s)).unwrap()
        }

        fn step(&mut self, s: &Schedule, now: Timestamp) {
            let mut next = 0;
            while self.opened.contains(&next) {
                next += 1;
            }
            while next < self.cap() + self.b && s.start(next) <= now {
                self.opened.insert(next);
                next += 1;
            }
            for slot in 0..s.first_deadline_after(now) {
                if !self.opened.contains(&slot) {
                    self.declined.entry(slot).or_insert(now);
                }
            }
        }
    }

    #[derive(Clone, Debug)]
    enum Op {
        Advance(u64),
        // halt the i-th unhalted slot at or above the cap among the first few
        Halt(u64),
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            3 => (0u64..160).prop_map(Op::Advance),
            2 => (0u64..6).prop_map(Op::Halt),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn the_gate_keeps_its_invariants(b in 1u64..5, ops in prop::collection::vec(op(), 1..80)) {
            let s = schedule();
            let mut g = gate(b);
            let mut model = Model { b, opened: BTreeSet::new(), declined: BTreeMap::new(), halted: BTreeSet::new() };
            let mut now = ms(900);
            let mut ever_declined: BTreeMap<u64, Timestamp> = BTreeMap::new();
            for op in ops {
                match op {
                    Op::Advance(by) => {
                        // the driver never sleeps past the alarm
                        let target = now + TimestampDelta::from_millis(by);
                        while g.next_alarm() <= target {
                            let alarm = g.next_alarm().max(now);
                            // nothing happens strictly before the alarm
                            if alarm > now {
                                let mut probe = g.clone();
                                prop_assert!(probe.step(alarm.saturating_sub_delta(TimestampDelta::from_nanos(1))).is_empty());
                            }
                            now = alarm;
                            let step = g.step(now);
                            prop_assert!(!step.is_empty(), "an alarm without effect at {:?}", now);
                            for slot in step.declined.clone() {
                                ever_declined.insert(slot, now);
                            }
                            model.step(&s, now);
                        }
                        now = target;
                        let step = g.step(now);
                        for slot in step.declined.clone() {
                            ever_declined.insert(slot, now);
                        }
                        model.step(&s, now);
                    }
                    Op::Halt(i) => {
                        let candidates: Vec<u64> = (g.cap()..g.cap() + 8).filter(|x| !g.is_halted(*x)).collect();
                        let slot = candidates[i as usize % candidates.len()];
                        g.halt(slot);
                        model.halted.insert(slot);
                        // eager re-step on every cap advance
                        let step = g.step(now);
                        for slot in step.declined.clone() {
                            ever_declined.insert(slot, now);
                        }
                        model.step(&s, now);
                    }
                }
                // agreement with the per-slot reference
                prop_assert_eq!(g.cap(), model.cap());
                let opened: BTreeSet<u64> = (0..g.next_open()).collect();
                prop_assert_eq!(&opened, &model.opened);
                for (slot, at) in &model.declined {
                    prop_assert_eq!(ever_declined.get(slot), Some(at), "slot {}", slot);
                }
                prop_assert_eq!(ever_declined.len(), model.declined.len());
                // at most B opened and unhalted
                let unhalted = model.opened.iter().filter(|x| !model.halted.contains(x)).count() as u64;
                prop_assert!(unhalted <= b);
                prop_assert_eq!(g.opened_unhalted(), unhalted);
                // opened only after its start, and sequentially (the range form)
                for slot in &model.opened {
                    prop_assert!(s.start(*slot) <= now);
                }
                // eager: nothing openable is left unopened
                let next = g.next_open();
                prop_assert!(!(next < g.cap() + b && s.start(next) <= now));
                // declined exactly at the deadline, never early, and only unopened
                for (slot, at) in &ever_declined {
                    prop_assert_eq!(*at, s.deadline(*slot));
                    prop_assert!(!model.opened.contains(slot) || g.is_opened(*slot));
                }
                // punctual: every slot whose deadline passed is opened or declined
                for slot in 0..s.first_deadline_after(now) {
                    prop_assert!(model.opened.contains(&slot) || ever_declined.contains_key(&slot));
                }
            }
        }
    }
}
