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

//! The invariant monitor of one correct validator. It sees every output of
//! every call into the validator's Cadence, in order, and after each call
//! the state of the gate and the store, and checks the rules of the fixed
//! schedule on the validator's own clock. What it keeps of the sent
//! messages and the commits spans the validator's restarts.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
};

use monad_mcp_common::SlotScoped;
use monad_pq_api::{
    CommitPath, Entry, Lanes, Metablock, Recipients, Slot, SlotLifecycle, Timestamp,
    cadence::CadenceOutput, persist::PersistStore,
};

use crate::{
    CadenceWireMsg, PathEntry, Schedule,
    cadence::Probe,
    interval::IntervalSet,
    message::RangeKind,
    persist::{PersistKey, PersistValue, SlotPersist},
};

const KINDS: [RangeKind; 3] = [RangeKind::Vote, RangeKind::PathVote, RangeKind::Finalized];

fn kind_index(kind: RangeKind) -> usize {
    match kind {
        RangeKind::Vote => 0,
        RangeKind::PathVote => 1,
        RangeKind::Finalized => 2,
    }
}

fn one(slot: u64) -> Range<u64> {
    slot..slot + 1
}

fn all_bot(entries: &Metablock) -> bool {
    entries.iter().all(|entry| *entry == Entry::Excluded)
}

fn all_fast_bot(entries: &Lanes<PathEntry>) -> bool {
    entries
        .iter()
        .all(|entry| *entry == PathEntry::Fast(Entry::Excluded))
}

// what one incarnation did, as the monitor saw it
#[derive(Clone, Default)]
struct Incarnation {
    started: bool,
    // the gate's next slot to open after the last call
    next_open: u64,
    // Opened events
    opened_events: IntervalSet,
    // slots the gate opened, from the probes
    gate_opened: IntervalSet,
    declined: IntervalSet,
    completed: IntervalSet,
    committed: IntervalSet,
    // per kind, the end of the last range sent with each start
    range_ends: [BTreeMap<u64, u64>; 3],
    // the slots with a record in the store at the restart: their Opened
    // is that of the previous incarnation, whatever the clock reads now
    recovered: IntervalSet,
    // every slot below took part before the restart, or lies below one
    // that did: the gate opens them again whatever the clock reads now
    reopened: u64,
}

// a per-slot message of this call, for the checks at its end
#[derive(Clone)]
struct PerSlot {
    slot: u64,
    message: CadenceWireMsg,
}

#[derive(Clone)]
pub(super) struct Monitor {
    pub node: u64,
    schedule: Schedule,
    b: u64,

    // across incarnations
    votes: BTreeMap<u64, Metablock>,
    bot_votes: IntervalSet,
    path_votes: BTreeMap<u64, Lanes<PathEntry>>,
    bot_path_votes: IntervalSet,
    finalized: BTreeMap<u64, Metablock>,
    empty_finalized: IntervalSet,
    // the slots with a per-slot message of the empty outcome, by kind
    per_slot_empty: [IntervalSet; 3],
    ranges_sent: [IntervalSet; 3],
    commits: BTreeMap<u64, Metablock>,
    committed: IntervalSet,
    gate_opened_ever: IntervalSet,
    coda_slots: BTreeSet<u64>,
    agreed: u64,
    pub incarnations: usize,
    pub violations: Vec<String>,

    inc: Incarnation,
    call: Vec<PerSlot>,
    call_commits: Vec<(u64, Metablock, CommitPath)>,
    call_opened: Vec<u64>,
    // the call sent a message or moved the agreed cap
    call_touched: bool,
}

impl Monitor {
    pub fn new(node: u64, schedule: Schedule, b: u64) -> Self {
        Self {
            node,
            schedule,
            b,
            votes: BTreeMap::new(),
            bot_votes: IntervalSet::new(),
            path_votes: BTreeMap::new(),
            bot_path_votes: IntervalSet::new(),
            finalized: BTreeMap::new(),
            empty_finalized: IntervalSet::new(),
            per_slot_empty: Default::default(),
            ranges_sent: Default::default(),
            commits: BTreeMap::new(),
            committed: IntervalSet::new(),
            gate_opened_ever: IntervalSet::new(),
            coda_slots: BTreeSet::new(),
            agreed: 0,
            incarnations: 1,
            violations: Vec::new(),
            inc: Incarnation::default(),
            call: Vec::new(),
            call_commits: Vec::new(),
            call_opened: Vec::new(),
            call_touched: false,
        }
    }

    /// The validator restarted from its store.
    pub fn restart(&mut self, store: &PersistStore<PersistKey, PersistValue>) {
        self.incarnations += 1;
        self.inc = Incarnation::default();
        for (key, value) in store.entries() {
            let (PersistKey::Slot(slot), PersistValue::Slot(record)) = (key, value) else {
                continue;
            };
            let s = slot.get();
            self.inc.recovered.insert(one(s));
            let took_part = record.vote.as_ref().is_some_and(|v| !all_bot(v))
                || record.path_vote.as_ref().is_some_and(|v| !all_fast_bot(v))
                || record.adopted.is_some()
                || record.coda.is_some();
            if took_part {
                self.inc.reopened = self.inc.reopened.max(s + 1);
            }
        }
    }

    fn violation(&mut self, now: Timestamp, what: String) {
        let ms = now.as_nanos() / 1_000_000;
        self.violations.push(format!(
            "node {} (incarnation {}) at {ms} ms: {what}",
            self.node, self.incarnations
        ));
    }

    pub fn agreed(&self) -> u64 {
        self.agreed
    }

    /// The end of the validator's log: every slot below it is committed or
    /// below the agreed cap, which Chain Sync covers.
    pub fn log_end(&self) -> u64 {
        let mut held = self.committed.clone();
        if self.agreed > 0 {
            held.insert(0..self.agreed);
        }
        held.run_of(0).map_or(0, |run| run.end)
    }

    pub fn coda_slots(&self) -> &BTreeSet<u64> {
        &self.coda_slots
    }

    pub fn gate_opened(&self) -> &IntervalSet {
        &self.gate_opened_ever
    }

    fn active(&self, slot: u64, now: Timestamp) -> bool {
        self.inc.opened_events.contains(slot)
            || self.inc.gate_opened.contains(slot)
            || self.schedule.deadline(slot) <= now
    }

    /// One output of a call, in order.
    pub fn output(&mut self, now: Timestamp, output: &CadenceOutput<CadenceWireMsg>) {
        match output {
            CadenceOutput::Message(outbound) => {
                self.call_touched = true;
                self.sent(now, &outbound.message)
            }
            CadenceOutput::Lifecycle(event) => self.lifecycle(now, *event),
            CadenceOutput::Commit(slot, metablock, path) => {
                self.commit(now, *slot, metablock, *path)
            }
            CadenceOutput::SpeculativeCommit(slot, _) | CadenceOutput::DACommand(slot, _) => {
                let s = slot.get();
                if !self.active(s, now) {
                    self.violation(now, format!("a local output for inactive slot {s}"));
                }
            }
        }
    }

    fn lifecycle(&mut self, now: Timestamp, event: SlotLifecycle) {
        match event {
            SlotLifecycle::Opened { slot, deadline } => {
                let s = slot.get();
                if deadline != self.schedule.deadline(s) {
                    self.violation(now, format!("slot {s} opened with deadline {deadline:?}"));
                }
                let recovered = self.inc.recovered.contains(s) || s < self.inc.reopened;
                if self.schedule.start(s) > now && !recovered {
                    self.violation(now, format!("slot {s} opened before its start"));
                }
                if !self.inc.opened_events.insert(one(s)) {
                    self.violation(now, format!("slot {s} opened twice"));
                }
                if s < self.agreed {
                    self.violation(now, format!("slot {s} opened below the agreed cap"));
                }
                self.call_opened.push(s);
            }
            SlotLifecycle::Completed { slot } => {
                let s = slot.get();
                if !self.inc.committed.contains(s) {
                    self.violation(now, format!("slot {s} completed before its commit"));
                }
                if !self.inc.completed.insert(one(s)) {
                    self.violation(now, format!("slot {s} completed twice"));
                }
            }
            SlotLifecycle::CapAgreed { cap } => {
                self.call_touched = true;
                if cap.get() <= self.agreed {
                    self.violation(
                        now,
                        format!("the agreed cap went from {} to {cap:?}", self.agreed),
                    );
                }
                self.agreed = self.agreed.max(cap.get());
            }
            SlotLifecycle::ExecAgreed { .. } => {}
        }
    }

    fn commit(&mut self, now: Timestamp, slot: Slot, metablock: &Metablock, path: CommitPath) {
        let s = slot.get();
        if !self.active(s, now) {
            self.violation(now, format!("slot {s} committed while inactive"));
        }
        if path == CommitPath::ChainSync {
            self.violation(now, format!("slot {s} committed on Chain Sync's path"));
        }
        if !self.inc.committed.insert(one(s)) {
            self.violation(now, format!("slot {s} committed twice in one incarnation"));
        }
        match self.commits.get(&s) {
            Some(earlier) if earlier != metablock => {
                self.violation(
                    now,
                    format!("slot {s} committed differently after a restart"),
                );
            }
            Some(_) => {}
            None => {
                self.commits.insert(s, metablock.clone());
            }
        }
        self.committed.insert(one(s));
        self.call_commits.push((s, metablock.clone(), path));
    }

    fn sent(&mut self, now: Timestamp, message: &CadenceWireMsg) {
        if let Some((kind, range)) = message.range() {
            return self.sent_range(now, kind, range.as_range());
        }
        let s = message.slot().get();
        if s < self.agreed {
            self.violation(now, format!("a message for slot {s} below the agreed cap"));
        }
        if !self.active(s, now) {
            self.violation(
                now,
                format!("a message for slot {s} before it was opened or declined"),
            );
        }
        let past = self.schedule.deadline(s) <= now;
        match message {
            CadenceWireMsg::Vote { entries, .. } => {
                if all_bot(entries) {
                    self.empty_per_slot(now, RangeKind::Vote, s, past);
                    if self.votes.contains_key(&s) {
                        self.violation(now, format!("an all-⊥ vote in {s} after a positive one"));
                    }
                    self.bot_votes.insert(one(s));
                } else {
                    if self.bot_votes.contains(s) {
                        self.violation(now, format!("a positive vote in {s} after an all-⊥ one"));
                    }
                    if self.votes.get(&s).is_some_and(|earlier| earlier != entries) {
                        self.violation(now, format!("two different votes in {s}"));
                    }
                    self.votes.insert(s, entries.clone());
                }
            }
            CadenceWireMsg::PathVote { entries, .. } => {
                if all_fast_bot(entries) {
                    self.empty_per_slot(now, RangeKind::PathVote, s, past);
                    if self.path_votes.contains_key(&s) {
                        self.violation(
                            now,
                            format!("an all-fast-⊥ path vote in {s} after another"),
                        );
                    }
                    self.bot_path_votes.insert(one(s));
                } else {
                    if self.bot_path_votes.contains(s) {
                        self.violation(now, format!("a path vote in {s} after an all-fast-⊥ one"));
                    }
                    if self
                        .path_votes
                        .get(&s)
                        .is_some_and(|earlier| earlier != entries)
                    {
                        self.violation(now, format!("two different path votes in {s}"));
                    }
                    self.path_votes.insert(s, entries.clone());
                }
            }
            CadenceWireMsg::Finalized { metablock, .. } => {
                if all_bot(metablock) {
                    self.empty_per_slot(now, RangeKind::Finalized, s, past);
                    if self.finalized.contains_key(&s) {
                        self.violation(
                            now,
                            format!("Finalized(empty) in {s} after a non-empty one"),
                        );
                    }
                    self.empty_finalized.insert(one(s));
                } else {
                    if self.empty_finalized.contains(s) {
                        self.violation(
                            now,
                            format!("a non-empty Finalized in {s} after an empty one"),
                        );
                    }
                    if self
                        .finalized
                        .get(&s)
                        .is_some_and(|earlier| earlier != metablock)
                    {
                        self.violation(now, format!("two different Finalized in {s}"));
                    }
                    self.finalized.insert(s, metablock.clone());
                }
            }
            CadenceWireMsg::Coda { .. } => {
                self.coda_slots.insert(s);
            }
            CadenceWireMsg::RangeVote { .. }
            | CadenceWireMsg::RangePathVote { .. }
            | CadenceWireMsg::RangeFinalized { .. } => unreachable!("handled above"),
        }
        self.call.push(PerSlot {
            slot: s,
            message: message.clone(),
        });
    }

    // a message of the empty outcome cast at or after the deadline travels
    // in a range; the same message again (a restart's repeat) may go per
    // slot
    fn empty_per_slot(&mut self, now: Timestamp, kind: RangeKind, s: u64, past: bool) {
        let first = self.per_slot_empty[kind_index(kind)].insert(one(s));
        if first && past {
            self.violation(
                now,
                format!("a {kind:?} of the empty outcome in {s} sent per slot after its deadline"),
            );
        }
    }

    fn sent_range(&mut self, now: Timestamp, kind: RangeKind, range: Range<u64>) {
        let last = range.end - 1;
        if range.end <= self.agreed {
            self.violation(
                now,
                format!(
                    "a {kind:?} range {range:?} below the agreed cap {}",
                    self.agreed
                ),
            );
        }
        if self.schedule.deadline(last) > now {
            self.violation(
                now,
                format!("a {kind:?} range {range:?} reaching slot {last} before its deadline"),
            );
        }
        let conflicts: Vec<u64> = match kind {
            RangeKind::Vote => self.votes.range(range.clone()).map(|(s, _)| *s).collect(),
            RangeKind::PathVote => self
                .path_votes
                .range(range.clone())
                .map(|(s, _)| *s)
                .collect(),
            RangeKind::Finalized => self
                .finalized
                .range(range.clone())
                .map(|(s, _)| *s)
                .collect(),
        };
        if let Some(s) = conflicts.first() {
            self.violation(
                now,
                format!("a {kind:?} range {range:?} over a message with a root in {s}"),
            );
        }
        match kind {
            RangeKind::Vote => self.bot_votes.insert(range.clone()),
            RangeKind::PathVote => self.bot_path_votes.insert(range.clone()),
            RangeKind::Finalized => self.empty_finalized.insert(range.clone()),
        };
        let i = kind_index(kind);
        self.ranges_sent[i].insert(range.clone());
        // a range replaces its predecessor of the same start in the
        // repeater: it must cover what that one covered at or above the
        // agreed cap
        if let Some(end) = self.inc.range_ends[i].get(&range.start).copied()
            && range.end < end
            && end > self.agreed
        {
            self.violation(
                now,
                format!(
                    "the {kind:?} range from {} shrank from {end} to {}",
                    range.start, range.end
                ),
            );
        }
        let end = self.inc.range_ends[i].entry(range.start).or_default();
        *end = (*end).max(range.end);
    }

    /// After every call: the state of the gate, the store as written and
    /// the messages the network repeats for the validator.
    pub fn after(
        &mut self,
        now: Timestamp,
        probe: &Probe,
        store: &PersistStore<PersistKey, PersistValue>,
        live: &[(Slot, Recipients, CadenceWireMsg)],
    ) {
        let call = std::mem::take(&mut self.call);
        let commits = std::mem::take(&mut self.call_commits);
        let opened = std::mem::take(&mut self.call_opened);

        let first_call = !self.inc.started;
        if !self.inc.started {
            self.inc.started = true;
            self.inc.next_open = probe.agreed_cap;
            // a cap agreed before a crash whose CapAgreed was never released
            self.agreed = self.agreed.max(probe.agreed_cap);
        }
        if probe.agreed_cap != self.agreed {
            self.violation(
                now,
                format!(
                    "the gate's agreed cap {} is not {}",
                    probe.agreed_cap, self.agreed
                ),
            );
        }

        // the slots the gate opened in this call; a chain cert passes slots
        // without opening them
        let first = self.inc.next_open.max(self.agreed);
        if probe.next_open > first {
            let newly = first..probe.next_open;
            let reopened = newly.end <= self.inc.reopened;
            if self.schedule.start(newly.end - 1) > now && !reopened {
                self.violation(now, format!("slots {newly:?} opened before their start"));
            }
            self.inc.gate_opened.insert(newly.clone());
            self.gate_opened_ever.insert(newly.clone());
            // an opened slot that has not halted announces itself
            let silent = IntervalSet::from_range(newly)
                .difference(&self.inc.opened_events)
                .difference(&self.inc.completed);
            if let Some(s) = silent.first() {
                self.violation(now, format!("slot {s} opened without Opened"));
            }
        }
        self.inc.next_open = self.inc.next_open.max(probe.next_open);

        // declined only at or after the deadline, each with its all-⊥ vote
        let declined = probe.declined.difference(&self.inc.declined);
        for run in declined.iter() {
            if self.schedule.deadline(run.end - 1) > now {
                self.violation(now, format!("slots {run:?} declined before their deadline"));
            }
        }
        let unvoted = declined
            .difference(&self.bot_votes)
            .difference(&self.inc.completed);
        for s in unvoted.elements() {
            if !self.votes.contains_key(&s) {
                self.violation(now, format!("slot {s} declined without its all-⊥ vote"));
                break;
            }
        }
        self.inc.declined = probe.declined.clone();

        // an Opened is the gate's, or a materialized declined slot's
        for s in opened {
            if !self.inc.gate_opened.contains(s)
                && !self.inc.recovered.contains(s)
                && !(self.inc.declined.contains(s) && self.schedule.deadline(s) <= now)
            {
                self.violation(
                    now,
                    format!("slot {s} announced neither opened nor declined"),
                );
            }
        }

        // a slot the validator only declined sends no vote, path vote or
        // Coda message per slot, and only the Finalized of a root
        for PerSlot { slot, message } in &call {
            let participates = self.inc.gate_opened.contains(*slot);
            let what = match message {
                CadenceWireMsg::Vote { .. } => "a vote",
                CadenceWireMsg::PathVote { .. } => "a path vote",
                CadenceWireMsg::Coda { .. } => "a Coda message",
                CadenceWireMsg::Finalized { metablock, .. } if all_bot(metablock) => {
                    "Finalized(empty)"
                }
                _ => continue,
            };
            if !participates {
                self.violation(
                    now,
                    format!("{what} per slot in slot {slot}, which it only declined"),
                );
            }
        }
        // a slot that never participated finalizes only the empty metablock
        // or one f+1 others finalized
        for (s, metablock, path) in &commits {
            if !self.gate_opened_ever.contains(*s)
                && !all_bot(metablock)
                && *path != CommitPath::HaltingGadget
            {
                self.violation(
                    now,
                    format!("slot {s} it never opened committed a root on {path:?}"),
                );
            }
        }

        // the gate: at most B opened unhalted slots and Coda instances,
        // eager opening, punctual declines
        let mut halted = self.inc.completed.clone();
        if self.agreed > 0 {
            halted.insert(0..self.agreed);
        }
        let unhalted = self.inc.gate_opened.difference(&halted).len();
        if unhalted > self.b || probe.opened_unhalted > self.b {
            self.violation(
                now,
                format!(
                    "{unhalted} opened unhalted slots ({} by the gate), B = {}",
                    probe.opened_unhalted, self.b
                ),
            );
        }
        if probe.coda_instances as u64 > self.b {
            self.violation(
                now,
                format!("{} Coda instances, B = {}", probe.coda_instances, self.b),
            );
        }
        let cap = halted.run_of(0).map_or(0, |run| run.end);
        if probe.cap != cap {
            self.violation(now, format!("the gate's cap {} is not {cap}", probe.cap));
        }
        // a slot the epoch handle does not know, and those above it, wait
        // for a handle that knows it
        let next = probe.next_open;
        if next < cap.saturating_add(self.b)
            && next < probe.limit
            && self.schedule.start(next) <= now
        {
            self.violation(now, format!("slot {next} openable and not opened"));
        }
        let due = self.schedule.first_deadline_after(now).min(probe.limit);
        let handled = halted
            .union(&self.inc.gate_opened)
            .union(&self.inc.declined);
        let missing = IntervalSet::from_range(0..due.max(1)).difference(&handled);
        if let Some(s) = missing.first().filter(|s| *s < due) {
            self.violation(
                now,
                format!("slot {s} past its deadline, neither opened nor declined"),
            );
        }

        // no gap: the cap passes a slot only once it is committed or
        // agreed
        let passed = IntervalSet::from_range(self.agreed..probe.cap.max(self.agreed));
        if let Some(s) = passed.difference(&self.committed).first() {
            self.violation(
                now,
                format!("the cap {} passed slot {s} uncommitted", probe.cap),
            );
        }

        // what the store and the repeats hold changes only with a send
        if std::mem::take(&mut self.call_touched) || first_call {
            self.check_store(now, &call, store);
            self.check_live(now, live);
        }
    }

    // what was sent is what the store holds, so a restart sends nothing
    // else
    fn check_store(
        &mut self,
        now: Timestamp,
        call: &[PerSlot],
        store: &PersistStore<PersistKey, PersistValue>,
    ) {
        let mut records: BTreeMap<u64, &SlotPersist> = BTreeMap::new();
        let mut conductor = None;
        for (key, value) in store.entries() {
            match (key, value) {
                (PersistKey::Slot(slot), PersistValue::Slot(record)) => {
                    records.insert(slot.get(), record);
                }
                (PersistKey::Conductor, PersistValue::Conductor(value)) => conductor = Some(value),
                _ => {}
            }
        }
        let own = conductor.map(|c| c.own.clone()).unwrap_or_default();
        let stored_agreed = conductor.map_or(0, |c| c.agreed_cap.get());
        for PerSlot { slot, message } in call {
            let record = records.get(slot);
            let held = match message {
                CadenceWireMsg::Vote { entries, .. } => {
                    record.and_then(|r| r.vote.as_ref()) == Some(entries)
                        || (all_bot(entries) && own.votes.contains(*slot))
                }
                CadenceWireMsg::PathVote { entries, .. } => {
                    record.and_then(|r| r.path_vote.as_ref()) == Some(entries)
                        || (all_fast_bot(entries) && own.path_votes.contains(*slot))
                }
                CadenceWireMsg::Finalized { metablock, .. } => {
                    record.and_then(|r| r.finalized.as_ref()).map(|f| &f.0) == Some(metablock)
                        || (all_bot(metablock) && own.finalized.contains(*slot))
                }
                CadenceWireMsg::Coda { .. } => record.is_some_and(|r| r.coda.is_some()),
                _ => true,
            };
            if !held {
                self.violation(now, format!("{message:?} sent and not persisted"));
            }
        }
        for kind in KINDS {
            let sent = self.ranges_sent[kind_index(kind)].clip(stored_agreed..u64::MAX);
            if let Some(s) = sent.difference(own.of(kind)).first() {
                self.violation(
                    now,
                    format!("slot {s} sent in a {kind:?} range and not persisted"),
                );
            }
        }
    }

    // every slot the validator sent in a range stays covered by one live
    // range message of that kind until the agreed cap passes it
    fn check_live(&mut self, now: Timestamp, live: &[(Slot, Recipients, CadenceWireMsg)]) {
        let mut covered: [IntervalSet; 3] = Default::default();
        for (_, _, message) in live {
            if let Some((kind, range)) = message.range() {
                covered[kind_index(kind)].insert(range.as_range());
            }
        }
        for kind in KINDS {
            let i = kind_index(kind);
            let sent = self.ranges_sent[i].clip(self.agreed..u64::MAX);
            if let Some(s) = sent.difference(&covered[i]).first() {
                self.violation(
                    now,
                    format!("slot {s} of the {kind:?} ranges is not repeated"),
                );
            }
        }
    }
}

// Each check fires on a run that breaks it.
#[cfg(test)]
mod checks {
    use monad_mcp_common::{spec::ProposalHeader as _, stub::KeyPair};
    use monad_pq_api::{Outbound, Qos, ValidatorSet};

    use super::*;
    use crate::{
        SlotRange,
        persist::ConductorPersist,
        tests::{deadline, schedule},
    };

    // B = 2, two lanes; start(s) = 100 + 100 s ms, D_s = 200 + 100 s ms
    fn monitor() -> Monitor {
        Monitor::new(0, schedule(), 2)
    }

    fn ms(t: u64) -> Timestamp {
        Timestamp::from_millis(t)
    }

    fn out(message: CadenceWireMsg) -> CadenceOutput<CadenceWireMsg> {
        CadenceOutput::Message(Outbound {
            to: Recipients::Validators(message.slot(), ValidatorSet::full(4)),
            message,
            qos: Qos::default(),
        })
    }

    fn vote(slot: u64, root: bool) -> CadenceWireMsg {
        let entry = match root {
            true => Entry::Included(crate::tests::header(slot, 0, 0).pid()),
            false => Entry::Excluded,
        };
        let entries = Lanes::from_vec(vec![entry, Entry::Excluded]).unwrap();
        CadenceWireMsg::signed_vote(Slot(slot), entries, &KeyPair::dummy(0))
    }

    fn range_vote(range: Range<u64>) -> CadenceWireMsg {
        let range = SlotRange::new(range).unwrap();
        CadenceWireMsg::signed_range_vote(range, &KeyPair::dummy(0))
    }

    fn probe(next_open: u64, cap: u64, declined: Range<u64>) -> Probe {
        Probe {
            next_open,
            limit: u64::MAX,
            cap,
            agreed_cap: 0,
            declined: IntervalSet::from_range(declined),
            opened_unhalted: next_open - cap,
            coda_instances: 0,
            participating: Vec::new(),
            instances: 0,
            early: 0,
            book_footprint: 0,
            timers: 0,
            rejected: 0,
        }
    }

    // the store and the repeats of a validator that persisted and repeats
    // everything
    fn store(own_votes: Range<u64>) -> PersistStore<PersistKey, PersistValue> {
        let mut store = PersistStore::default();
        let mut conductor = ConductorPersist::default();
        conductor.own.votes = IntervalSet::from_range(own_votes);
        store.apply(monad_pq_api::PersistCommand::Persist(
            PersistKey::Conductor,
            PersistValue::Conductor(conductor),
        ));
        store
    }

    fn found(monitor: &Monitor, what: &str) -> bool {
        monitor.violations.iter().any(|v| v.contains(what))
    }

    #[test]
    fn a_correct_run_passes() {
        let mut m = monitor();
        let empty = store(0..0);
        // slot 0 opens at its start, votes, commits, completes
        let now = ms(100);
        let opened = SlotLifecycle::Opened {
            slot: Slot(0),
            deadline: deadline(0),
        };
        m.output(now, &CadenceOutput::Lifecycle(opened));
        m.after(now, &probe(1, 0, 0..0), &empty, &[]);
        assert!(m.violations.is_empty(), "{:?}", m.violations);
    }

    #[test]
    fn the_gate_checks_fire() {
        // an Opened before the start
        let mut m = monitor();
        let early = SlotLifecycle::Opened {
            slot: Slot(5),
            deadline: deadline(5),
        };
        m.output(ms(300), &CadenceOutput::Lifecycle(early));
        assert!(found(&m, "opened before its start"));

        // more than B opened unhalted, and the cap not where the halts put it
        let mut m = monitor();
        for s in 0..3 {
            let opened = SlotLifecycle::Opened {
                slot: Slot(s),
                deadline: deadline(s),
            };
            m.output(ms(300), &CadenceOutput::Lifecycle(opened));
        }
        m.after(ms(300), &probe(3, 0, 0..0), &store(0..0), &[]);
        assert!(found(&m, "opened unhalted slots"));

        // slot 1 openable at 200 ms and not opened
        let mut m = monitor();
        let opened = SlotLifecycle::Opened {
            slot: Slot(0),
            deadline: deadline(0),
        };
        m.output(ms(200), &CadenceOutput::Lifecycle(opened));
        m.after(ms(200), &probe(1, 0, 0..0), &store(0..0), &[]);
        assert!(found(&m, "openable and not opened"));

        // at 450 ms slots 0..3 are due: none opened or declined
        let mut m = monitor();
        m.after(ms(450), &probe(0, 0, 0..0), &store(0..0), &[]);
        assert!(found(&m, "neither opened nor declined"));

        // declined before the deadline, and without a vote
        let mut m = monitor();
        m.after(ms(250), &probe(0, 0, 0..2), &store(0..0), &[]);
        assert!(found(&m, "declined before their deadline"));
        assert!(found(&m, "declined without its all-⊥ vote"));

        // an opened slot gives no Opened
        let mut m = monitor();
        m.after(ms(100), &probe(1, 0, 0..0), &store(0..0), &[]);
        assert!(found(&m, "opened without Opened"));
    }

    #[test]
    fn the_message_checks_fire() {
        // a vote for a slot neither opened nor declined
        let mut m = monitor();
        m.output(ms(300), &out(vote(7, true)));
        assert!(found(&m, "before it was opened or declined"));

        // a range reaching a slot whose deadline has not passed
        let mut m = monitor();
        m.output(ms(500), &out(range_vote(0..5)));
        assert!(found(&m, "before its deadline"));

        // a positive vote, then an all-⊥ range over it; and the reverse
        let mut m = monitor();
        m.output(ms(500), &out(vote(1, true)));
        m.output(ms(500), &out(range_vote(0..3)));
        assert!(found(&m, "over a message with a root in 1"));
        let mut m = monitor();
        m.output(ms(500), &out(range_vote(0..3)));
        m.output(ms(500), &out(vote(1, true)));
        assert!(found(&m, "a positive vote in 1 after an all-⊥ one"));

        // an all-⊥ vote per slot after the deadline
        let mut m = monitor();
        m.output(ms(500), &out(vote(1, false)));
        assert!(found(&m, "sent per slot after its deadline"));

        // a vote per slot in a slot only declined; not persisted either
        let mut m = monitor();
        m.output(ms(450), &out(vote(1, true)));
        m.after(ms(450), &probe(0, 0, 0..3), &store(0..3), &[]);
        assert!(found(&m, "which it only declined"));
        assert!(found(&m, "sent and not persisted"));

        // a range that shrinks, one not persisted and one not repeated
        let mut m = monitor();
        m.output(ms(500), &out(range_vote(0..3)));
        m.output(ms(500), &out(range_vote(0..2)));
        assert!(found(&m, "shrank"));
        m.after(ms(500), &probe(0, 0, 0..4), &store(0..1), &[]);
        assert!(found(&m, "not persisted"));
        assert!(found(&m, "is not repeated"));
    }

    #[test]
    fn the_lifecycle_and_log_checks_fire() {
        let mut m = monitor();
        let completed = SlotLifecycle::Completed { slot: Slot(0) };
        m.output(ms(300), &CadenceOutput::Lifecycle(completed));
        assert!(found(&m, "completed before its commit"));

        let mut m = monitor();
        let cap = |c| CadenceOutput::Lifecycle(SlotLifecycle::CapAgreed { cap: Slot(c) });
        m.output(ms(300), &cap(3));
        m.output(ms(300), &cap(3));
        assert!(found(&m, "the agreed cap went from 3"));

        let mut m = monitor();
        let empty = Lanes::new(2, |_| Entry::Excluded);
        let full = Lanes::from_vec(vec![
            Entry::Included(crate::tests::header(0, 0, 0).pid()),
            Entry::Excluded,
        ])
        .unwrap();
        m.output(
            ms(300),
            &CadenceOutput::Commit(Slot(0), empty, CommitPath::Fast),
        );
        m.restart(&PersistStore::default());
        m.output(
            ms(400),
            &CadenceOutput::Commit(Slot(0), full.clone(), CommitPath::Fast),
        );
        assert!(found(&m, "committed differently after a restart"));

        // a root committed on the fast path in a slot never opened
        let mut m = monitor();
        m.output(
            ms(300),
            &CadenceOutput::Commit(Slot(0), full, CommitPath::Fast),
        );
        m.after(ms(300), &probe(0, 1, 0..1), &store(0..1), &[]);
        assert!(found(&m, "it never opened committed a root"));
        // the cap passed slot 1 uncommitted
        assert!(!found(&m, "passed slot"));
        let mut m = monitor();
        m.after(ms(300), &probe(0, 2, 0..1), &store(0..1), &[]);
        assert!(found(&m, "passed slot 0 uncommitted"));
    }
}
