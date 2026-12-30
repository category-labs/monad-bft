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

//! One instance of one-shot Coda, for any [`Rule`]. "L36" is line 36 of
//! Algorithm 1 of the sheet, and "rule C" is the one of its Algorithm 4.

use std::{
    collections::{BTreeMap, VecDeque},
    ops::Bound,
};

use monad_pq_api::{Timestamp, TimestampDelta, ValidatorIndex, ValidatorSet};

use super::{
    message::{CodaMessage, CodaPersist, CountedVote, DUMMY_VIEW, Step, View},
    quorum::{MultiPool, Quorums, StrongAgreement, VotePool},
    rule::{CodaValue, Rule},
};

// The timer of a view, in units of Delta. The last one is rule C.
const DUMMY_TIMEOUT: u64 = 2;
pub const VIEW_TIMEOUT: u64 = 5;
const SILENT_LEADER_TIMEOUT: u64 = 2;

#[derive(Clone)]
pub struct CodaConfig {
    pub quorums: Quorums,
    pub me: ValidatorIndex,
    // capital Delta of the paper
    pub delta: TimestampDelta,
}

impl CodaConfig {
    // round robin from validator 0 in view 1; the dummy view has no leader
    pub fn leader(&self, view: View) -> Option<ValidatorIndex> {
        let turn = view.checked_sub(1)? % self.quorums.num_validators() as u64;
        Some(ValidatorIndex::new_unchecked(turn as usize))
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum CodaOutput<V> {
    // to every other validator: the own message is counted already
    Broadcast(CodaMessage<V>),
    // once per process: a recovered instance that had decided repeats it
    Decide(V),
    // persistent() changed; it is written before the other outputs of the
    // same call are released
    PersistChanged,
}

// The messages of one source view, the own ones included.
struct ViewState<V> {
    leader: Option<ValidatorIndex>,
    // who has a message in here
    senders: ValidatorSet,
    proposal: Option<V>,
    first_votes: VotePool<V>,
    second_votes: VotePool<V>,
    // for the next view
    candidates: MultiPool<V>,
    // for this view
    safe: MultiPool<V>,
}

impl<V: CodaValue> ViewState<V> {
    // false if the message changes nothing
    fn add(&mut self, sender: ValidatorIndex, step: Step, value: V) -> bool {
        self.senders.insert(sender);
        match step {
            Step::Proposal => {
                let is_first = self.proposal.is_none();
                self.proposal.get_or_insert(value);
                is_first
            }
            Step::Vote1 => self.first_votes.add(sender, value),
            Step::Vote2 => self.second_votes.add(sender, value),
            Step::Candidate => self.candidates.add(sender, value),
            Step::Safe => self.safe.add(sender, value),
        }
    }

    fn remove(&mut self, sender: ValidatorIndex) {
        if !self.senders.remove(sender) {
            return;
        }
        self.proposal.take_if(|_| self.leader == Some(sender));
        self.first_votes.remove(sender);
        self.second_votes.remove(sender);
        self.candidates.remove(sender);
        self.safe.remove(sender);
    }
}

pub struct Coda<R: Rule> {
    config: CodaConfig,
    record: CodaPersist<R::Value>,
    // PersistChanged is queued for the running call
    persist_queued: bool,
    // by source view: the current one, which is always there, and higher ones
    views: BTreeMap<View, ViewState<R::Value>>,
    // counted, and the rules that they may enable did not run yet
    unprocessed: VecDeque<CodaMessage<R::Value>>,
    outputs: VecDeque<CodaOutput<R::Value>>,
}

impl<R: Rule> Coda<R> {
    // takes part from here on; the dummy vote and its timer wait for `start`
    pub fn new(config: CodaConfig) -> Self {
        Self::with_record(config, CodaPersist::default())
    }

    // broadcasts every recorded message again
    pub fn recover(config: CodaConfig, record: CodaPersist<R::Value>, now: Timestamp) -> Self {
        let mut coda = Self::with_record(config, record.clone());
        let num_validators = coda.config.quorums.num_validators();
        for CountedVote { sender, value } in record.counted {
            if sender.get() < num_validators {
                let (step, view) = (Step::Vote1, record.view);
                coda.store(sender, CodaMessage { step, view, value });
            }
        }
        for message in record.sent {
            coda.store(coda.config.me, message.clone());
            coda.outputs.push_back(CodaOutput::Broadcast(message));
        }
        coda.outputs.extend(record.decided.map(CodaOutput::Decide));
        coda.apply_rules(now);
        coda
    }

    fn with_record(config: CodaConfig, record: CodaPersist<R::Value>) -> Self {
        let view = record.view;
        let mut coda = Self {
            config,
            record,
            persist_queued: false,
            views: BTreeMap::new(),
            unprocessed: VecDeque::new(),
            outputs: VecDeque::new(),
        };
        coda.state_mut(view);
        coda
    }

    // L15-17. A view that was left gets no vote, so a late start only counts.
    pub fn start(&mut self, now: Timestamp, input: R::Input) {
        if self.record.started {
            return;
        }
        self.change().started = true;
        if self.record.view == DUMMY_VIEW {
            self.change().timer_start = Some(now);
            self.send(Step::Vote1, DUMMY_VIEW, R::from_input(input));
        }
        self.apply_rules(now);
    }

    // The caller authenticated the sender, a validator of the table. L7: this
    // never fires the timer, so messages of an instant go before handle_due.
    pub fn handle_message(
        &mut self,
        now: Timestamp,
        sender: ValidatorIndex,
        message: CodaMessage<R::Value>,
    ) {
        // an own message was counted when it was sent
        if sender == self.config.me || !self.is_well_formed(sender, &message) {
            return;
        }
        let view = message.source_view();
        let me = self.config.me;
        if view < self.record.view || self.is_discarded(me, view) || self.is_discarded(sender, view)
        {
            return;
        }
        self.store(sender, message);
        self.apply_rules(now);
    }

    // rule C: 2 Delta without an own VOTE-1 and without a SAFE of the leader
    pub fn next_due(&self) -> Option<Timestamp> {
        let view = self.record.view;
        let start = self.record.timer_start.filter(|_| !self.record.expired)?;
        let deltas = match self.config.leader(view) {
            None => DUMMY_TIMEOUT,
            Some(leader)
                if !self.has_sent(Step::Vote1, view) && !self.current().safe.has_voted(leader) =>
            {
                SILENT_LEADER_TIMEOUT
            }
            Some(_) => VIEW_TIMEOUT,
        };
        start.checked_add_deltas(self.config.delta, deltas)
    }

    pub fn handle_due(&mut self, now: Timestamp) {
        if self.next_due().is_some_and(|due| due <= now) {
            self.expire();
            self.apply_rules(now);
        }
    }

    pub fn poll(&mut self) -> Option<CodaOutput<R::Value>> {
        self.outputs.pop_front()
    }

    pub fn decided(&self) -> Option<&R::Value> {
        self.record.decided.as_ref()
    }

    pub fn persistent(&self) -> &CodaPersist<R::Value> {
        &self.record
    }

    pub fn config(&self) -> &CodaConfig {
        &self.config
    }

    #[cfg(test)]
    pub(crate) fn num_views(&self) -> usize {
        self.views.len()
    }

    // every message that is kept, with its sender
    #[cfg(test)]
    pub(crate) fn stored(&self) -> Vec<(ValidatorIndex, CodaMessage<R::Value>)> {
        let mut stored = Vec::new();
        for (view, state) in &self.views {
            let mut add = |step, view, value: &R::Value, senders: ValidatorSet| {
                let value = value.clone();
                let message = CodaMessage { step, view, value };
                stored.extend(senders.iter().map(|sender| (sender, message.clone())));
            };
            if let Some((leader, value)) = state.leader.zip(state.proposal.as_ref()) {
                add(Step::Proposal, *view, value, [leader].into_iter().collect());
            }
            for (value, voters) in state.first_votes.iter() {
                add(Step::Vote1, *view, value, *voters);
            }
            for (value, voters) in state.second_votes.iter() {
                add(Step::Vote2, *view, value, *voters);
            }
            for value in state.candidates.values() {
                let voters = state.candidates.voters_of(value);
                add(Step::Candidate, *view + 1, value, voters);
            }
            for value in state.safe.values() {
                add(Step::Safe, *view, value, state.safe.voters_of(value));
            }
        }
        stored
    }

    // every rule, on every value of every view, has nothing to do
    #[cfg(test)]
    pub(crate) fn assert_nothing_left(&mut self, now: Timestamp) {
        let before = self.record.clone();
        let num_outputs = self.outputs.len();
        for (view, state) in &self.views {
            let voted = state.first_votes.iter().chain(state.second_votes.iter());
            let named = state.candidates.values().chain(state.safe.values());
            let values = voted.map(|(value, _)| value).chain(named);
            for value in values.chain(&state.proposal) {
                for (step, view) in [
                    (Step::Proposal, Some(*view)),
                    (Step::Vote1, Some(*view)),
                    (Step::Vote2, Some(*view)),
                    (Step::Candidate, view.checked_add(1)),
                    (Step::Safe, Some(*view)),
                ] {
                    let value = value.clone();
                    let message = view.map(|view| CodaMessage { step, view, value });
                    self.unprocessed.extend(message);
                }
            }
        }
        self.apply_rules(now);
        assert_eq!(self.record, before, "a rule was left");
        assert_eq!(self.outputs.len(), num_outputs);
    }
}

// storage (L40-45)
impl<R: Rule> Coda<R> {
    // every change of the record goes through here
    fn change(&mut self) -> &mut CodaPersist<R::Value> {
        if !self.persist_queued {
            self.persist_queued = true;
            self.outputs.push_back(CodaOutput::PersistChanged);
        }
        &mut self.record
    }

    fn current(&self) -> &ViewState<R::Value> {
        &self.views[&self.record.view]
    }

    fn state_mut(&mut self, view: View) -> &mut ViewState<R::Value> {
        let config = &self.config;
        self.views.entry(view).or_insert_with(|| {
            let num_validators = config.quorums.num_validators();
            ViewState {
                leader: config.leader(view),
                senders: ValidatorSet::new(),
                proposal: None,
                first_votes: VotePool::default(),
                second_votes: VotePool::default(),
                candidates: MultiPool::new(R::max_candidates(num_validators)),
                safe: MultiPool::new(R::max_safe(num_validators)),
            }
        })
    }

    fn is_well_formed(&self, sender: ValidatorIndex, message: &CodaMessage<R::Value>) -> bool {
        match (message.view, message.step) {
            (DUMMY_VIEW, Step::Vote1) => R::is_input(&message.value),
            (DUMMY_VIEW, Step::Vote2) => true,
            (DUMMY_VIEW, _) => false,
            (view, Step::Proposal) => self.config.leader(view) == Some(sender),
            _ => true,
        }
    }

    // The lower of the two highest future views with a message of the sender.
    // None if there are fewer than two.
    fn lowest_kept(&self, sender: ValidatorIndex) -> Option<View> {
        let future = (Bound::Excluded(self.record.view), Bound::Unbounded);
        let views = self.views.range(future).rev();
        let mut kept = views.filter(|(_, state)| state.senders.contains(sender));
        kept.nth(1).map(|(view, _)| *view)
    }

    // L43. For the own messages this is L45: such a view is never entered,
    // and it stays skipped, because the two kept views only grow.
    fn is_discarded(&self, sender: ValidatorIndex, view: View) -> bool {
        let lowest = self.lowest_kept(sender);
        view > self.record.view && lowest.is_some_and(|lowest| view < lowest)
    }

    // counts a message of a view that is not discarded
    fn store(&mut self, sender: ValidatorIndex, message: CodaMessage<R::Value>) {
        let state = self.state_mut(message.source_view());
        if state.add(sender, message.step, message.value.clone()) {
            self.unprocessed.push_back(message);
        }
        let Some(lowest) = self.lowest_kept(sender) else {
            return;
        };
        let current = self.record.view;
        if sender == self.config.me {
            let is_kept = |view: View| view <= current || view >= lowest;
            self.views.retain(|view, _| is_kept(*view));
            let sent = &mut self.record.sent;
            sent.retain(|message| is_kept(message.source_view()));
        } else {
            let discarded = (Bound::Excluded(current), Bound::Excluded(lowest));
            for (_, state) in self.views.range_mut(discarded) {
                state.remove(sender);
            }
            self.views
                .retain(|view, state| *view == current || !state.senders.is_empty());
        }
    }

    // The sending rules read the record: a restart loses received messages.
    fn has_sent(&self, step: Step, view: View) -> bool {
        let mut sent = self.record.sent.iter();
        sent.any(|message| message.step == step && message.view == view)
    }

    // VOTE-2 for a value and CANDIDATE for another one, from the same view
    fn contradicts_sent(&self, message: &CodaMessage<R::Value>) -> bool {
        self.record.sent.iter().any(|sent| {
            matches!(
                (sent.step, message.step),
                (Step::Vote2, Step::Candidate) | (Step::Candidate, Step::Vote2)
            ) && sent.source_view() == message.source_view()
                && sent.value != message.value
        })
    }

    // once per view and value, and never in a skipped view
    fn send(&mut self, step: Step, view: View, value: R::Value) {
        let message = CodaMessage { step, view, value };
        let is_skipped = self.is_discarded(self.config.me, message.source_view());
        if is_skipped || self.record.sent.contains(&message) {
            return;
        }
        debug_assert!(!self.contradicts_sent(&message), "{message:?}");
        if matches!(step, Step::Vote2 | Step::Candidate) {
            self.record_first_votes();
        }
        self.change().sent.push(message.clone());
        self.outputs
            .push_back(CodaOutput::Broadcast(message.clone()));
        self.store(self.config.me, message);
    }

    // All votes of the current view: support for EMPTY depends on each one.
    // The own vote is among the messages sent.
    fn record_first_votes(&mut self) {
        let me = self.config.me;
        let mut counted = Vec::new();
        for (value, voters) in self.current().first_votes.iter() {
            counted.extend(voters.iter().filter(|sender| *sender != me).map(|sender| {
                CountedVote {
                    sender,
                    value: value.clone(),
                }
            }));
        }
        self.change().counted = counted;
    }
}

// the rules
impl<R: Rule> Coda<R> {
    // Ends every call that may change the record. A rule that reads only the
    // current view is also run by `enter` and `expire`.
    fn apply_rules(&mut self, now: Timestamp) {
        while let Some(message) = self.unprocessed.pop_front() {
            let view = message.source_view();
            let is_current = view == self.record.view;
            match message.step {
                Step::Proposal => self.vote_for_proposal(view),
                Step::Safe => {
                    self.relay_safe(view, &message.value);
                    self.vote_for_proposal(view);
                    self.enter(view, message.value, now);
                }
                Step::Vote1 if is_current => self.use_first_votes(),
                Step::Vote2 if is_current => self.decide(),
                Step::Candidate if is_current => self.send_safe(message.value),
                Step::Vote1 | Step::Vote2 | Step::Candidate => {}
            }
        }
        self.persist_queued = false;
    }

    // L18-23
    fn enter(&mut self, view: View, value: R::Value, now: Timestamp) {
        let Some(state) = self.views.get(&view) else {
            return;
        };
        let voters = state.safe.voters_of(&value);
        if view <= self.record.view || !self.config.quorums.is_strong(&voters) {
            return;
        }
        let record = self.change();
        record.view = view;
        record.timer_start = Some(now);
        record.expired = false;
        record.entry_value = Some(value.clone());
        record.counted.clear();
        record.sent.retain(|sent| sent.source_view() >= view);
        self.views = self.views.split_off(&view);

        if self.config.leader(view) == Some(self.config.me) {
            self.send(Step::Proposal, view, value);
        }
        self.use_first_votes();
        self.decide();
    }

    // L24-26
    fn vote_for_proposal(&mut self, view: View) {
        let Some(state) = self.views.get(&view) else {
            return;
        };
        let Some(value) = state.proposal.clone() else {
            return;
        };
        let voters = state.safe.voters_of(&value);
        if self.config.quorums.is_weak(&voters) && !self.has_sent(Step::Vote1, view) {
            self.send(Step::Vote1, view, value);
        }
    }

    // L27-29, and L36 for the CANDIDATE that came before the expiry
    fn expire(&mut self) {
        self.change().expired = true;
        let view = self.record.view;
        if !self.has_sent(Step::Vote1, view)
            && let Some(value) = self.record.entry_value.clone()
        {
            self.send(Step::Vote1, view, value);
        }
        let candidates = self.current().candidates.strong(&self.config.quorums);
        let values: Vec<_> = candidates.map(StrongAgreement::into_verdict).collect();
        for value in values {
            self.send_safe(value);
        }
    }

    // L30-31 and L34-35
    fn use_first_votes(&mut self) {
        let view = self.record.view;
        let votes = &self.current().first_votes;
        let supported = R::supported(votes, &self.config.quorums);
        let candidates = R::candidates(votes, &self.config.quorums);
        for value in supported {
            if !self.has_sent(Step::Vote2, view) {
                self.send(Step::Vote2, view, value);
            }
        }
        if let Some(next) = view.checked_add(1) {
            for value in candidates {
                self.send(Step::Candidate, next, value);
            }
        }
    }

    // L32-33
    fn decide(&mut self) {
        let agreement = self.current().second_votes.strong(&self.config.quorums);
        if self.record.decided.is_none()
            && let Some(agreement) = agreement
        {
            let value = agreement.into_verdict();
            self.change().decided = Some(value.clone());
            self.outputs.push_back(CodaOutput::Decide(value));
        }
    }

    // L36-37
    fn send_safe(&mut self, value: R::Value) {
        let voters = self.current().candidates.voters_of(&value);
        if self.record.expired
            && self.config.quorums.is_strong(&voters)
            && let Some(next) = self.record.view.checked_add(1)
        {
            self.send(Step::Safe, next, value);
        }
    }

    // L38-39
    fn relay_safe(&mut self, view: View, value: &R::Value) {
        let Some(state) = self.views.get(&view) else {
            return;
        };
        if self.config.quorums.is_weak(&state.safe.voters_of(value)) {
            self.send(Step::Safe, view, value.clone());
        }
    }
}
