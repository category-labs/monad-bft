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

//! One instance of one-shot Coda, for any [`Rule`].

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    ops::Bound,
};

use monad_pq_api::{Timestamp, TimestampDelta, ValidatorIndex, ValidatorSet};

use super::{
    message::{CodaMessage, CodaPersist, CountedVote, DUMMY_VIEW, Step, View},
    quorum::{MultiPool, Quorums, VotePool},
    rule::{CodaValue, Rule},
};

// Views above the current one that are kept of each other validator, the
// highest: enough for V - 1 to V + 2 of a correct one, see may_vote_in. What
// is dropped has to come again: the caller repeats every message of the
// record at a bounded interval, until it drops the instance.
const MAX_FUTURE_VIEWS: usize = 4;

// time to first vote after entering a view, in units of Delta
const TIMEOUT: u64 = 4;

// the same if the leader was not heard in the view: the SAFE of a correct
// leader arrives within 2 Delta of the first entry
const QUICK_TIMEOUT: u64 = 2;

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

// The first 2f+1 matching SAFE of a view.
struct Entry<V> {
    at: Timestamp,
    value: V,
}

// What was received in one view, and the own messages of it.
struct ViewState<V> {
    // with its sender, the leader of the view
    proposal: Option<(ValidatorIndex, V)>,
    first_votes: VotePool<V>,
    second_votes: VotePool<V>,
    // both name this view as the one they prepare
    candidates: MultiPool<V>,
    safe: MultiPool<V>,
    entry: Option<Entry<V>>,
}

impl<V: CodaValue> ViewState<V> {
    fn new(num_validators: usize) -> Self {
        // CANDIDATE: at most a value per first vote. SAFE: the values of the
        // correct voters, fewer than two more per faulty one, and EMPTY.
        let values_per_voter = 2 * num_validators;
        Self {
            proposal: None,
            first_votes: VotePool::default(),
            second_votes: VotePool::default(),
            candidates: MultiPool::new(values_per_voter),
            safe: MultiPool::new(values_per_voter),
            entry: None,
        }
    }

    // false if the message changes nothing
    fn add(&mut self, sender: ValidatorIndex, step: Step, value: V) -> bool {
        match step {
            Step::Proposal => {
                let first = self.proposal.is_none();
                self.proposal.get_or_insert((sender, value));
                first
            }
            Step::Vote1 => self.first_votes.add(sender, value),
            Step::Vote2 => self.second_votes.add(sender, value),
            Step::Candidate => self.candidates.add(sender, value),
            Step::Safe => self.safe.add(sender, value),
        }
    }

    // CANDIDATE does not count: it belongs to the work of the view before
    fn heard(&self, sender: ValidatorIndex) -> bool {
        let proposed = self.proposal.as_ref().is_some_and(|(by, _)| *by == sender);
        proposed
            || self.first_votes.has_voted(sender)
            || self.second_votes.has_voted(sender)
            || self.safe.has_voted(sender)
    }

    fn remove(&mut self, sender: ValidatorIndex) {
        self.proposal.take_if(|(by, _)| *by == sender);
        self.first_votes.remove(sender);
        self.second_votes.remove(sender);
        self.candidates.remove(sender);
        self.safe.remove(sender);
    }

    fn is_empty(&self) -> bool {
        self.proposal.is_none()
            && self.first_votes.is_empty()
            && self.second_votes.is_empty()
            && self.candidates.is_empty()
            && self.safe.is_empty()
    }
}

pub struct Coda<R: Rule> {
    config: CodaConfig,
    record: CodaPersist<R::Value>,
    // PersistChanged is queued for the running call
    persist_queued: bool,
    // the highest view entered
    current: View,
    // Past views stay: a view passes with f+1 correct validators, and the
    // votes that decide it may come from the slowest one, much later.
    views: BTreeMap<View, ViewState<R::Value>>,
    // where the record has the messages of a view, and a counted vote
    sent_in: BTreeMap<View, Vec<usize>>,
    counted_at: BTreeMap<(View, ValidatorIndex), usize>,
    // the views above the current one that hold messages of a sender
    future_views: BTreeMap<ValidatorIndex, BTreeSet<View>>,
    // the views entered without a VOTE-1: their timers run
    waiting: BTreeSet<View>,
    // the views whose rules may have something to do, with the values that
    // CANDIDATE and SAFE named: a faulty validator can fill a pool with others
    changed: BTreeMap<View, Vec<R::Value>>,
    outputs: VecDeque<CodaOutput<R::Value>>,
    #[cfg(test)]
    checks_rules: bool,
}

impl<R: Rule> Coda<R> {
    // takes part from the start; only the dummy vote waits for the input
    pub fn new(config: CodaConfig) -> Self {
        Self {
            config,
            record: CodaPersist::default(),
            persist_queued: false,
            current: DUMMY_VIEW,
            views: BTreeMap::new(),
            sent_in: BTreeMap::new(),
            counted_at: BTreeMap::new(),
            future_views: BTreeMap::new(),
            waiting: BTreeSet::new(),
            changed: BTreeMap::new(),
            outputs: VecDeque::new(),
            #[cfg(test)]
            checks_rules: false,
        }
    }

    // broadcasts every recorded message again
    pub fn recover(config: CodaConfig, record: CodaPersist<R::Value>, now: Timestamp) -> Self {
        let mut coda = Self::new(config);
        for vote in record.counted {
            coda.count_recorded(vote.clone());
            coda.record_counted(vote);
        }
        for message in record.sent {
            coda.count(coda.config.me, message.clone());
            coda.record_sent(message.clone());
            coda.outputs.push_back(CodaOutput::Broadcast(message));
        }
        coda.record.decided = record.decided.clone();
        coda.outputs.extend(record.decided.map(CodaOutput::Decide));
        coda.apply_rules(now);
        coda
    }

    // votes for the input in the dummy view, at most once per instance
    pub fn start(&mut self, now: Timestamp, input: R::Input) {
        if !self.has_sent(Step::Vote1, DUMMY_VIEW) {
            self.send(Step::Vote1, DUMMY_VIEW, R::from_input(input));
        }
        self.apply_rules(now);
    }

    // the caller authenticated the sender, a validator of the table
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
        if message.view > self.current && !self.make_room(sender, message.view) {
            return;
        }
        if self.count(sender, message) {
            self.apply_rules(now);
        }
    }

    pub fn next_due(&self) -> Option<Timestamp> {
        self.waiting.iter().filter_map(|view| self.due(*view)).min()
    }

    pub fn handle_due(&mut self, now: Timestamp) {
        for view in self.waiting.clone() {
            if self.due(view).is_some_and(|due| due <= now) {
                self.time_out(view);
            }
        }
        self.apply_rules(now);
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

    #[cfg(test)]
    pub(crate) fn current_view(&self) -> View {
        self.current
    }

    // now, and at the end of every call from here on
    #[cfg(test)]
    pub(crate) fn check_rules(&mut self, now: Timestamp) {
        self.checks_rules = true;
        self.assert_nothing_left(now);
    }

    // A view that is not marked as changed has nothing to do: every rule on
    // every view, with every value named in it, does nothing.
    #[cfg(test)]
    fn assert_nothing_left(&mut self, now: Timestamp) {
        if self.is_finished() {
            return;
        }
        let state = |coda: &Self| {
            let entered = coda.views.values().filter(|state| state.entry.is_some());
            (coda.outputs.len(), coda.current, entered.count())
        };
        let before = state(self);
        for view in self.views.keys().copied().collect::<Vec<_>>() {
            let pools = &self.views[&view];
            let named = pools.candidates.values().chain(pools.safe.values());
            let named: Vec<_> = named.cloned().collect();
            self.run_rules(view, &named, now);
            assert_eq!(state(self), before, "view {view} was not marked");
            assert!(self.changed.is_empty(), "view {view} marked another one");
        }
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

    // false if the message changes nothing
    fn count(&mut self, sender: ValidatorIndex, message: CodaMessage<R::Value>) -> bool {
        let CodaMessage { step, view, value } = message;
        let num_validators = self.config.quorums.num_validators();
        let state = self
            .views
            .entry(view)
            .or_insert_with(|| ViewState::new(num_validators));
        if !state.add(sender, step, value.clone()) {
            return false;
        }
        let named = self.changed.entry(view).or_default();
        if matches!(step, Step::Candidate | Step::Safe) {
            named.push(value);
        }
        true
    }

    // Keeps the highest future views of a sender: the network moves on in
    // them, and a node that was away jumps to the newest.
    fn make_room(&mut self, sender: ValidatorIndex, view: View) -> bool {
        let current = self.current;
        let kept = self.future_views.entry(sender).or_default();
        kept.retain(|view| *view > current);
        kept.insert(view);
        if kept.len() <= MAX_FUTURE_VIEWS {
            return true;
        }
        match kept.pop_first() {
            Some(lowest) if lowest != view => {
                self.evict(sender, lowest);
                true
            }
            _ => false,
        }
    }

    // all but a recorded vote, which the sender could change otherwise
    fn evict(&mut self, sender: ValidatorIndex, view: View) {
        let recorded = self.counted_at.get(&(view, sender));
        let recorded = recorded.map(|at| self.record.counted[*at].value.clone());
        let Some(state) = self.views.get_mut(&view) else {
            return;
        };
        state.remove(sender);
        if let Some(value) = recorded {
            state.first_votes.add(sender, value);
        }
        if state.is_empty() {
            self.views.remove(&view);
        }
    }

    // the sending rules read the record, never the pools: those are lost in
    // a crash
    fn sent(&self, step: Step, view: View) -> impl Iterator<Item = &R::Value> {
        let sent = self.sent_in.get(&view).into_iter().flatten();
        sent.map(|at| &self.record.sent[*at])
            .filter(move |message| message.step == step)
            .map(|message| &message.value)
    }

    fn has_sent(&self, step: Step, view: View) -> bool {
        self.sent(step, view).next().is_some()
    }

    fn has_sent_value(&self, step: Step, view: View, value: &R::Value) -> bool {
        self.sent(step, view).any(|sent| sent == value)
    }

    fn has_sent_other(&self, step: Step, view: View, value: &R::Value) -> bool {
        self.sent(step, view).any(|sent| sent != value)
    }

    fn record_sent(&mut self, message: CodaMessage<R::Value>) {
        let at = self.record.sent.len();
        self.sent_in.entry(message.view).or_default().push(at);
        self.record.sent.push(message);
    }

    fn record_counted(&mut self, vote: CountedVote<R::Value>) {
        let at = self.record.counted.len();
        self.counted_at
            .entry((vote.view, vote.sender))
            .or_insert(at);
        self.record.counted.push(vote);
    }

    fn count_recorded(&mut self, vote: CountedVote<R::Value>) {
        if vote.sender.get() < self.config.quorums.num_validators() {
            let message = CodaMessage {
                step: Step::Vote1,
                view: vote.view,
                value: vote.value,
            };
            self.count(vote.sender, message);
        }
    }

    // the votes counted in a view that are not recorded yet; the own one is
    // among the messages sent
    fn record_first_votes(&mut self, view: View) {
        let Some(state) = self.views.get(&view) else {
            return;
        };
        let mut votes = Vec::new();
        for (value, voters) in state.first_votes.iter() {
            for sender in voters {
                if sender != self.config.me && !self.counted_at.contains_key(&(view, sender)) {
                    votes.push(CountedVote {
                        view,
                        sender,
                        value: value.clone(),
                    });
                }
            }
        }
        for vote in votes {
            self.record_counted(vote);
        }
    }

    fn queue_persist(&mut self) {
        if !self.persist_queued {
            self.persist_queued = true;
            self.outputs.push_back(CodaOutput::PersistChanged);
        }
    }

    fn send(&mut self, step: Step, view: View, value: R::Value) {
        let message = CodaMessage { step, view, value };
        self.queue_persist();
        self.record_sent(message.clone());
        self.count(self.config.me, message.clone());
        self.outputs.push_back(CodaOutput::Broadcast(message));
        if step == Step::Vote1 {
            self.waiting.remove(&view);
        }
    }

    // A quorum by itself would pass views forever in one call. It stops at the
    // decision: its VOTE-2 is all that the others need.
    fn is_finished(&self) -> bool {
        let alone = ValidatorSet::from_iter([self.config.me]);
        self.record.decided.is_some() && self.config.quorums.is_strong(&alone)
    }

    // Votes stay within one view of the current one. So correct validators
    // name no view above V + 2, V being the highest that one of them entered.
    fn may_vote_in(&self, view: View) -> bool {
        view <= self.current.saturating_add(1)
    }

    // Ends every call that may change the record. The rules of a view read its
    // state, the own messages of it and of the next one, which only rule a
    // send out, and `current`. So a view is due again when a message is
    // counted in it, an own one included, or when `current` lets it vote.
    fn apply_rules(&mut self, now: Timestamp) {
        while !self.is_finished()
            && let Some((view, named)) = self.changed.pop_first()
        {
            self.run_rules(view, &named, now);
        }
        self.changed.clear();
        self.persist_queued = false;
        #[cfg(test)]
        if self.checks_rules {
            self.assert_nothing_left(now);
        }
    }

    fn run_rules(&mut self, view: View, named: &[R::Value], now: Timestamp) {
        self.send_safe(view, named);
        self.enter(view, named, now);
        self.decide(view);
        if self.may_vote_in(view) {
            self.vote_for_proposal(view);
            // before CANDIDATE, which could rule the second vote out
            self.send_second_vote(view);
            self.send_candidates(view);
        }
    }

    // 2f+1 CANDIDATE or f+1 SAFE: SAFE
    fn send_safe(&mut self, view: View, named: &[R::Value]) {
        for value in named {
            let Some(state) = self.views.get(&view) else {
                return;
            };
            let quorums = &self.config.quorums;
            let is_safe = quorums.is_strong(&state.candidates.voters_of(value))
                || quorums.is_weak(&state.safe.voters_of(value));
            if is_safe && !self.has_sent_value(Step::Safe, view, value) {
                self.send(Step::Safe, view, value.clone());
            }
        }
    }

    // the first 2f+1 SAFE: start the timer, and propose as the leader
    fn enter(&mut self, view: View, named: &[R::Value], now: Timestamp) {
        let Some(state) = self.views.get_mut(&view) else {
            return;
        };
        if state.entry.is_some() {
            return;
        }
        let quorums = &self.config.quorums;
        let has_quorum = |value: &&R::Value| quorums.is_strong(&state.safe.voters_of(value));
        let Some(value) = named.iter().find(has_quorum).cloned() else {
            return;
        };
        state.entry = Some(Entry {
            at: now,
            value: value.clone(),
        });
        if !self.has_sent(Step::Vote1, view) {
            self.waiting.insert(view);
        }
        if self.config.leader(view) == Some(self.config.me) && !self.has_sent(Step::Proposal, view)
        {
            self.send(Step::Proposal, view, value);
        }
        self.advance(view);
    }

    // the views up to the one after `view` may vote now
    fn advance(&mut self, view: View) {
        if view > self.current {
            let allowed = (
                Bound::Excluded(self.current.saturating_add(1)),
                Bound::Included(view.saturating_add(1)),
            );
            for (allowed, _) in self.views.range(allowed) {
                self.changed.entry(*allowed).or_default();
            }
            self.current = view;
        }
    }

    // the leader's PROPOSAL and f+1 SAFE for its value: VOTE-1
    fn vote_for_proposal(&mut self, view: View) {
        let Some(state) = self.views.get(&view) else {
            return;
        };
        let Some((_, value)) = &state.proposal else {
            return;
        };
        let is_safe = self.config.quorums.is_weak(&state.safe.voters_of(value));
        if is_safe && !self.has_sent(Step::Vote1, view) {
            self.send(Step::Vote1, view, value.clone());
        }
    }

    // when the timer of a waiting view expires
    fn due(&self, view: View) -> Option<Timestamp> {
        let state = self.views.get(&view)?;
        let entry = state.entry.as_ref()?;
        let leader = self.config.leader(view)?;
        let deltas = if state.heard(leader) {
            TIMEOUT
        } else {
            QUICK_TIMEOUT
        };
        entry.at.checked_add_deltas(self.config.delta, deltas)
    }

    // VOTE-1 for the value that started the timer
    fn time_out(&mut self, view: View) {
        let state = self.views.get(&view);
        let Some(entry) = state.and_then(|state| state.entry.as_ref()) else {
            return;
        };
        self.send(Step::Vote1, view, entry.value.clone());
    }

    // support >= 2f+1: VOTE-2, unless a CANDIDATE named another value
    fn send_second_vote(&mut self, view: View) {
        let Some(state) = self.views.get(&view) else {
            return;
        };
        if self.has_sent(Step::Vote2, view) {
            return;
        }
        let supported = R::supported(&state.first_votes, &self.config.quorums);
        let next = view.checked_add(1);
        let allowed = |value: &R::Value| {
            next.is_none_or(|next| !self.has_sent_other(Step::Candidate, next, value))
        };
        if let Some(value) = supported.into_iter().find(allowed) {
            self.send(Step::Vote2, view, value);
        }
    }

    // 2f+1 VOTE-2: decide
    fn decide(&mut self, view: View) {
        let Some(state) = self.views.get(&view) else {
            return;
        };
        if self.record.decided.is_some() {
            return;
        }
        if let Some(agreement) = state.second_votes.strong(&self.config.quorums) {
            let value = agreement.into_verdict();
            self.queue_persist();
            self.record.decided = Some(value.clone());
            self.outputs.push_back(CodaOutput::Decide(value));
        }
    }

    // the values the first votes support: CANDIDATE for the next view, unless
    // the VOTE-2 of this one named another value
    fn send_candidates(&mut self, view: View) {
        let Some(state) = self.views.get(&view) else {
            return;
        };
        let Some(next) = view.checked_add(1) else {
            return;
        };
        let mut values = R::candidates(&state.first_votes, &self.config.quorums);
        values.retain(|value| {
            !self.has_sent_value(Step::Candidate, next, value)
                && !self.has_sent_other(Step::Vote2, view, value)
        });
        if values.is_empty() {
            return;
        }
        self.record_first_votes(view);
        for value in values {
            self.send(Step::Candidate, next, value);
        }
    }
}
