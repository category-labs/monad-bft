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

//! The invariant monitor (design §9), run on every correct node after every
//! runtime input: the gate's bound and punctual decline, quiescence (nothing
//! sent for a future slot, only empty-outcome messages and `Finalized` for
//! a declined unopened slot, nothing but `Finalized` for a passive one, Coda
//! only in opened slots), no own conflicting messages across book,
//! instances and incarnations, and an in-order gapless log. Violations are
//! recorded; `Outcome::assert_safety` reports them.

use std::{collections::BTreeMap, ops::Range};

use monad_mcp_cadence::stub::CadenceMessage;
use monad_mcp_common::Timestamp;
use monad_pq_chorus::{
    PqMessage,
    schedule::{Gate, IntervalSet, Lifecycle, ScheduleConfig, ScheduleMessage, ScheduleOutput},
    types::{Entry, Metablock, PathEntry, ProposalMap},
};

use super::{Sent, Wire};

#[derive(Default, Debug)]
pub struct Monitor {
    pub violations: Vec<String>,
    // own sends, across incarnations: all-⊥ as sets, the rest per slot
    bot_votes: IntervalSet,
    votes: BTreeMap<u64, Metablock>,
    bot_path_votes: IntervalSet,
    path_votes: BTreeMap<u64, ProposalMap<PathEntry>>,
    empty_finalized: IntervalSet,
    finalized: BTreeMap<u64, Metablock>,
    // slots declined at their deadline, and slots opened, over all
    // incarnations
    declined: IntervalSet,
    opened: IntervalSet,
    // this incarnation
    last_opened: Option<u64>,
    next_append: u64,
    cap: u64,
}

fn all_bot(entries: &ProposalMap<Entry>) -> bool {
    entries.as_ref().into_iter().all(|e| *e == Entry::Bot)
}

fn all_fast_bot(entries: &ProposalMap<PathEntry>) -> bool {
    entries
        .as_ref()
        .into_iter()
        .all(|e| *e == PathEntry::Fast(Entry::Bot))
}

fn ms(at: Timestamp) -> u128 {
    at.as_nanos() / 1_000_000
}

impl Monitor {
    fn violation(&mut self, now: Timestamp, what: String) {
        self.violations.push(format!("at {} ms: {what}", ms(now)));
    }

    /// A new incarnation starts at `cap`.
    pub fn start(&mut self, cap: u64) {
        self.last_opened = None;
        self.next_append = cap;
        self.cap = cap;
    }

    /// The next slot the log must append; for a restart, slots above it may
    /// be appended again.
    pub fn next_append(&self) -> u64 {
        self.next_append
    }

    /// One outbound message, at `now`, with the gate as the input left it.
    pub fn send(
        &mut self,
        now: Timestamp,
        gate: &Gate,
        cfg: &ScheduleConfig,
        message: &Wire,
    ) -> Sent {
        let schedule = cfg.schedule;
        let past = |slot: u64| schedule.deadline(slot) <= now;
        let within_skew = |slot: u64| schedule.deadline(slot) <= now + cfg.clock_skew;
        let first_active = gate.first_active();
        match message {
            CadenceMessage::Slot(message) => {
                let s = message.slot.get();
                let opened = gate.is_opened(s);
                match &message.message {
                    PqMessage::Vote(vote) => {
                        let entries = &vote.body.entries;
                        if !opened {
                            if !all_bot(entries) {
                                self.violation(
                                    now,
                                    format!("a positive vote in unopened slot {s}"),
                                );
                            }
                            if !past(s) {
                                self.violation(now, format!("a vote for future slot {s}"));
                            }
                            if s < first_active {
                                self.violation(now, format!("a vote in passive slot {s}"));
                            }
                        }
                        self.own_vote(now, s..s + 1, Some(entries));
                        Sent::Vote(s)
                    }
                    PqMessage::PathVote(path_vote) => {
                        let entries = &path_vote.body.entries;
                        if !opened {
                            if !all_fast_bot(entries) {
                                self.violation(
                                    now,
                                    format!("a non-empty path vote in unopened slot {s}"),
                                );
                            }
                            if !past(s) {
                                self.violation(now, format!("a path vote for future slot {s}"));
                            }
                            if s < first_active {
                                self.violation(now, format!("a path vote in passive slot {s}"));
                            }
                        }
                        self.own_path_vote(now, s..s + 1, Some(entries));
                        Sent::PathVote(s)
                    }
                    PqMessage::Finalized(metablock) => {
                        if !opened && !within_skew(s) {
                            self.violation(now, format!("Finalized for future slot {s}"));
                        }
                        self.own_finalized(now, s..s + 1, Some(metablock));
                        Sent::Finalized(s)
                    }
                    PqMessage::Coda(_) => {
                        if !opened {
                            self.violation(now, format!("Coda in unopened slot {s}"));
                        }
                        Sent::Coda(s)
                    }
                }
            }
            CadenceMessage::Conductor(message) => match message {
                ScheduleMessage::RangeVote(vote) => {
                    let r = vote.range.as_range();
                    self.declined_range(now, "range vote", &r, first_active);
                    if !past(r.end - 1) {
                        self.violation(
                            now,
                            format!("a range vote reaching future slot {}", r.end - 1),
                        );
                    }
                    self.own_vote(now, r.clone(), None);
                    Sent::RangeVote(r)
                }
                ScheduleMessage::RangePathVote(path_vote) => {
                    let r = path_vote.range.as_range();
                    self.declined_range(now, "range path vote", &r, first_active);
                    if !past(r.end - 1) {
                        self.violation(
                            now,
                            format!("a range path vote reaching future slot {}", r.end - 1),
                        );
                    }
                    self.own_path_vote(now, r.clone(), None);
                    Sent::RangePathVote(r)
                }
                ScheduleMessage::RangeFinalized(range) => {
                    let r = range.as_range();
                    if !within_skew(r.end - 1) {
                        self.violation(
                            now,
                            format!("RangeFinalized reaching future slot {}", r.end - 1),
                        );
                    }
                    self.own_finalized(now, r.clone(), None);
                    Sent::RangeFinalized(r)
                }
                ScheduleMessage::Status { cap } => Sent::Status(cap.get()),
            },
        }
    }

    // a range vote covers only declined or opened slots (never passive
    // ones): the all-⊥ votes of opened slots travel in ranges too (design
    // §5); that they are past their deadline is checked by the caller
    fn declined_range(&mut self, now: Timestamp, what: &str, r: &Range<u64>, first_active: u64) {
        if r.start < first_active {
            self.violation(now, format!("a {what} {r:?} reaching passive slots"));
        }
        if !self.declined.union(&self.opened).covers(r.clone()) {
            self.violation(
                now,
                format!("a {what} {r:?} over slots neither declined nor opened"),
            );
        }
    }

    fn own_vote(&mut self, now: Timestamp, r: Range<u64>, entries: Option<&Metablock>) {
        match entries.filter(|e| !all_bot(e)) {
            None => {
                if let Some((s, _)) = self.votes.range(r.clone()).next() {
                    let s = *s;
                    self.violation(
                        now,
                        format!("an all-⊥ vote over {r:?} after a positive vote in {s}"),
                    );
                }
                self.bot_votes.insert(r);
            }
            Some(entries) => {
                let s = r.start;
                if self.bot_votes.contains(s) {
                    self.violation(now, format!("a positive vote in {s} after an all-⊥ one"));
                }
                if let Some(old) = self.votes.insert(s, entries.clone())
                    && old != *entries
                {
                    self.violation(now, format!("two different votes in {s}"));
                }
            }
        }
    }

    fn own_path_vote(
        &mut self,
        now: Timestamp,
        r: Range<u64>,
        entries: Option<&ProposalMap<PathEntry>>,
    ) {
        match entries.filter(|e| !all_fast_bot(e)) {
            None => {
                if let Some((s, _)) = self.path_votes.range(r.clone()).next() {
                    let s = *s;
                    self.violation(
                        now,
                        format!("an all-fast-⊥ path vote over {r:?} after another in {s}"),
                    );
                }
                self.bot_path_votes.insert(r);
            }
            Some(entries) => {
                let s = r.start;
                if self.bot_path_votes.contains(s) {
                    self.violation(now, format!("a path vote in {s} after an all-fast-⊥ one"));
                }
                if let Some(old) = self.path_votes.insert(s, entries.clone())
                    && old != *entries
                {
                    self.violation(now, format!("two different path votes in {s}"));
                }
            }
        }
    }

    fn own_finalized(&mut self, now: Timestamp, r: Range<u64>, metablock: Option<&Metablock>) {
        match metablock.filter(|x| !all_bot(x)) {
            None => {
                if let Some((s, _)) = self.finalized.range(r.clone()).next() {
                    let s = *s;
                    self.violation(
                        now,
                        format!("Finalized(empty) over {r:?} after a non-empty one in {s}"),
                    );
                }
                self.empty_finalized.insert(r);
            }
            Some(metablock) => {
                let s = r.start;
                if self.empty_finalized.contains(s) {
                    self.violation(
                        now,
                        format!("a non-empty Finalized in {s} after an empty one"),
                    );
                }
                if let Some(old) = self.finalized.insert(s, metablock.clone())
                    && old != *metablock
                {
                    self.violation(now, format!("two different Finalized in {s}"));
                }
            }
        }
    }

    /// One runtime output.
    pub fn output(
        &mut self,
        now: Timestamp,
        gate: &Gate,
        cfg: &ScheduleConfig,
        output: &ScheduleOutput,
    ) {
        let schedule = cfg.schedule;
        match output {
            ScheduleOutput::Lifecycle(Lifecycle::Opened { slot, .. }) => {
                let s = slot.get();
                if self.last_opened.is_some_and(|last| s <= last) {
                    self.violation(now, format!("slot {s} opened out of order"));
                }
                self.last_opened = Some(s);
                if schedule.start(s) > now {
                    self.violation(now, format!("slot {s} opened before its start"));
                }
                if s < gate.first_active() {
                    self.violation(now, format!("passive slot {s} opened"));
                }
                self.opened.insert(s..s + 1);
            }
            ScheduleOutput::Lifecycle(Lifecycle::Declined { slots }) => {
                let r = slots.as_range();
                for s in r.clone() {
                    // alarms are exact in simulation: punctual means at D_s
                    if schedule.deadline(s) != now {
                        self.violation(
                            now,
                            format!("slot {s} declined at {} ms, not at its deadline", ms(now)),
                        );
                    }
                    if gate.is_opened(s) && self.last_opened.is_some_and(|last| s <= last) {
                        self.violation(now, format!("opened slot {s} declined"));
                    }
                }
                if r.start < gate.first_active() {
                    self.violation(now, format!("passive slots {r:?} declined"));
                }
                self.declined.insert(r);
            }
            ScheduleOutput::Lifecycle(Lifecycle::CapAdvance { cap }) => {
                if cap.get() <= self.cap {
                    self.violation(now, format!("the cap went from {} to {cap:?}", self.cap));
                }
                self.cap = cap.get();
            }
            ScheduleOutput::Appended { slot, .. } => {
                if slot.get() != self.next_append {
                    self.violation(
                        now,
                        format!("appended {slot:?}, expected {}", self.next_append),
                    );
                }
                self.next_append = slot.get() + 1;
            }
            ScheduleOutput::Lifecycle(Lifecycle::Materialized { .. })
            | ScheduleOutput::Local(..)
            | ScheduleOutput::Halted(..) => {}
        }
    }

    /// After every input: at most `B` opened, unhalted slots, and every
    /// slot whose deadline passed opened, declined or passive.
    pub fn after(&mut self, now: Timestamp, gate: &Gate, cfg: &ScheduleConfig) {
        let b = cfg.concurrency.get();
        if gate.opened_unhalted() > b {
            self.violation(
                now,
                format!("{} opened unhalted slots, B = {b}", gate.opened_unhalted()),
            );
        }
        let due = cfg.schedule.first_deadline_after(now);
        let handled = gate
            .next_decline()
            .max(gate.next_open())
            .max(gate.first_active());
        if handled < due {
            self.violation(
                now,
                format!("slots {handled}..{due} past their deadline, neither opened nor declined"),
            );
        }
        if gate.cap() > self.next_append {
            self.violation(
                now,
                format!(
                    "cap {} above the log's end {}",
                    gate.cap(),
                    self.next_append
                ),
            );
        }
    }
}
