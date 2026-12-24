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

//! Literal reference of one-shot CODA, sheet coda_1 (2026-12-22): Algorithm 1 and Algorithm 2,
//! each with rule C of Algorithm 4. Every guard is recomputed from plain sets of messages.
//!
//! Line numbers are "A1:n / A2:n / A4:n" for Algorithm 1, 2 and 4.

// diff_tests.rs uses a part of it
#![allow(dead_code)]

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Debug,
};

/// 0 is the dummy view, 1.. are the numbered views.
pub type View = u64;
/// Milliseconds.
pub type Time = u64;

pub const DUMMY: View = 0;

/// Algorithm 1: a single value, the decision may be EMPTY.
pub type Alg1<V> = Validator<V, 1>;
/// Algorithm 2: range validity, for the Conductor. EMPTY is malformed here.
pub type Alg2<V> = Validator<V, 2>;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Value<V> {
    /// A value of the input domain V (the sheet's bottom is one of them).
    Of(V),
    Empty,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Step {
    Proposal,
    Vote1,
    Vote2,
    Candidate,
    Safe,
}

/// For Candidate and Safe, `view` is the view they prepare, as in the sheet.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Message<V> {
    pub step: Step,
    pub view: View,
    pub value: Value<V>,
}

impl<V> Message<V> {
    pub fn new(step: Step, view: View, value: Value<V>) -> Self {
        Self { step, view, value }
    }

    /// The view whose state holds this message. A1:42 / A2:39: a candidate stays with its source.
    pub fn state_view(&self) -> View {
        match self.step {
            Step::Candidate => self.view - 1,
            _ => self.view,
        }
    }
}

/// What a rule wants to do.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Action<V> {
    /// Enter the view; the value is the one with a quorum of SAFE, which a leader proposes.
    Enter(View, Value<V>),
    Broadcast(Message<V>),
    Decide(View, Value<V>),
}

/// Deliberate bugs, to prove that the checkers work. Line numbers are those of Algorithm 1.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Bug {
    /// 2f instead of 2f+1 at this line (18, 28, 30, 32 or 36).
    QuorumTwoF(u32),
    /// f instead of f+1 at this line (24, 34 or 38).
    WeakF(u32),
    /// Line 36 without the wait for the timer.
    NoTimerBeforeSafe,
    /// Line 45 missing.
    NoSkip,
    /// Lines 43 and 45 with one future view instead of two.
    OneFutureView,
    /// support(EMPTY) = m.
    EmptyCountsAll,
    /// support(EMPTY) = number of votes for EMPTY.
    EmptyCountsExact,
    /// The largest group r may be the group of EMPTY.
    EmptyLargestIncludesEmpty,
    /// Line 24 without the SAFE messages.
    VoteWithoutSafe,
    /// Line 27 even if I have voted.
    VoteTwice,
    /// Lines 38-39 missing.
    NoRelay,
    /// A crash loses what I sent, but not what I received from others.
    CrashForgetsSent,
    /// Every first vote of a sender counts, not only its first one.
    CountEveryFirstVote,
    /// Algorithm 2: only the test of line A2:30.
    CandidateOneSided,
    /// Rule C missing.
    NoRuleC,
    /// Rule C even if the leader sent SAFE.
    RuleCAlways,
    /// 3 Delta instead of 5 Delta.
    ShortTimer,
}

/// Everything the sheet preserves across crashes (A1:40 / A2:37).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct State<V> {
    pub started: bool,
    /// w, my current view.
    pub view: View,
    pub entered_at: Time,
    /// The ordinary deadline of the timer.
    pub deadline: Time,
    pub expired: bool,
    pub decided: Option<Value<V>>,
    /// Retained messages by sender, my own included.
    pub received: BTreeSet<(usize, Message<V>)>,
    /// My broadcasts whose state is not discarded: these are retransmitted.
    pub sent: BTreeSet<Message<V>>,
}

#[derive(Clone, Debug)]
pub struct Validator<V, const ALG: u8> {
    n: usize,
    me: usize,
    delta: Time,
    state: State<V>,
    outbox: Vec<Message<V>>,
    preferred: BTreeMap<View, Value<V>>,
    fired: BTreeMap<&'static str, u64>,
    bug: Option<Bug>,
    unlimited: bool,
}

impl<V: Clone + Ord + Debug, const ALG: u8> Validator<V, ALG> {
    pub fn new(n: usize, me: usize, delta: Time) -> Self {
        assert!(ALG == 1 || ALG == 2);
        assert!(n % 3 == 1 && me < n);
        Self {
            n,
            me,
            delta,
            state: State {
                started: false,
                view: DUMMY,
                entered_at: 0,
                deadline: 0,
                expired: false,
                decided: None,
                received: BTreeSet::new(),
                sent: BTreeSet::new(),
            },
            outbox: Vec::new(),
            preferred: BTreeMap::new(),
            fired: BTreeMap::new(),
            bug: None,
            unlimited: false,
        }
    }

    /// Resume from a preserved state.
    pub fn from_state(n: usize, me: usize, delta: Time, state: State<V>) -> Self {
        let mut validator = Self::new(n, me, delta);
        validator.state = state;
        validator
    }

    /// Test only: plant a deliberate bug.
    #[doc(hidden)]
    pub fn with_bug(mut self, bug: Option<Bug>) -> Self {
        self.bug = bug;
        self
    }

    /// Explorer only: drop the storage limits A1:43-45 / A2:40, 42, 43. The first vote stays first.
    #[doc(hidden)]
    pub fn without_limits(mut self) -> Self {
        self.unlimited = true;
        self
    }

    // ----- events -----

    /// A1:15-17 / A2:11-13. Enter the dummy view, start the timer for 2 Delta, vote for my input.
    pub fn start(&mut self, now: Time, input: V) {
        assert!(!self.state.started, "started twice");
        self.state.started = true;
        self.state.view = DUMMY;
        self.state.entered_at = now;
        self.state.deadline = now + 2 * self.delta;
        self.state.expired = false;
        self.count("15-17 start");
        self.broadcast(Message::new(Step::Vote1, DUMMY, Value::Of(input)));
        self.apply_rules(now);
    }

    /// Never fires the timer. Before `start` the message is only stored.
    pub fn handle_message(&mut self, now: Time, sender: usize, message: Message<V>) {
        self.observe(sender, message);
        self.apply_rules(now);
    }

    /// When the timer fires next. The rules say nothing before that without a new message.
    pub fn next_due(&self) -> Option<Time> {
        if !self.state.started || self.state.expired {
            return None;
        }
        if self.leader_is_silent() {
            return Some(
                self.state
                    .deadline
                    .min(self.state.entered_at + 2 * self.delta),
            );
        }
        Some(self.state.deadline)
    }

    /// Call it after every message due at `now` (A1:7 / A2:7).
    pub fn handle_due(&mut self, now: Time) {
        if self.next_due().is_some_and(|due| due <= now) {
            if now < self.state.deadline {
                self.count("C silent leader");
            }
            self.expire(now);
        }
    }

    /// Explorer only: the timer fires now, whatever the clock says.
    #[doc(hidden)]
    pub fn expire(&mut self, now: Time) {
        self.state.expired = true;
        self.apply_rules(now);
    }

    /// A1:40 / A2:37. The timer (an absolute deadline), the decision and the retained state
    /// survive. The restarted validator broadcasts its retained messages again.
    pub fn crash_and_recover(&mut self, now: Time) {
        if self.bug == Some(Bug::CrashForgetsSent) {
            self.state.sent.clear();
        }
        self.outbox = self.state.sent.iter().cloned().collect();
        self.apply_rules(now);
    }

    /// The messages broadcast since the last call, in order.
    pub fn take_broadcasts(&mut self) -> Vec<Message<V>> {
        std::mem::take(&mut self.outbox)
    }

    // ----- queries -----

    pub fn decided(&self) -> Option<&Value<V>> {
        self.state.decided.as_ref()
    }

    pub fn current_view(&self) -> View {
        self.state.view
    }

    pub fn state(&self) -> &State<V> {
        &self.state
    }

    /// A1:42 / A2:39. What to retransmit: my broadcasts whose state is not discarded.
    pub fn retained_broadcasts(&self) -> Vec<Message<V>> {
        self.state.sent.iter().cloned().collect()
    }

    /// Whether the rules permit broadcasting this now. A retained broadcast may always be repeated.
    /// The proposal is sent on entry, so another value is not permitted after that.
    pub fn allowed(&self, message: &Message<V>) -> bool {
        self.state.sent.contains(message)
            || self.enabled().contains(&Action::Broadcast(message.clone()))
    }

    /// What the rules oblige me to have sent and I have not: empty after every call.
    /// For a free choice this lists every permitted value.
    pub fn due_messages(&self) -> Vec<Message<V>> {
        self.enabled()
            .into_iter()
            .filter_map(|action| match action {
                Action::Broadcast(message) => Some(message),
                _ => None,
            })
            .collect()
    }

    /// A1:28 / A2:24. The values I may vote for when the timer expires in the current view.
    pub fn timeout_choices(&self) -> Vec<Value<V>> {
        self.safe_with_quorum(self.state.view, 28)
    }

    /// A1:18, 22 / A2:14, 18. The values I may propose if I enter `view` now as its leader.
    pub fn proposal_choices(&self, view: View) -> Vec<Value<V>> {
        self.safe_with_quorum(view, 18)
    }

    /// At the next free choice in `view` (timeout vote, proposal) take this value if permitted.
    /// Without a preference the smallest permitted value is taken.
    pub fn prefer(&mut self, view: View, value: Value<V>) {
        self.preferred.insert(view, value);
    }

    /// How often each rule fired.
    pub fn fired(&self) -> &BTreeMap<&'static str, u64> {
        &self.fired
    }

    pub fn leader(&self, view: View) -> usize {
        ((view - 1) % self.n as u64) as usize
    }

    /// Every action some rule enables now, all free choices included.
    pub fn enabled(&self) -> Vec<Action<V>> {
        Self::RULES
            .iter()
            .flat_map(|(_, rule)| rule(self))
            .collect()
    }

    // ----- thresholds and counts -----

    fn f(&self) -> usize {
        (self.n - 1) / 3
    }

    /// 2f + 1
    fn quorum(&self, line: u32) -> usize {
        2 * self.f() + usize::from(self.bug != Some(Bug::QuorumTwoF(line)))
    }

    /// f + 1
    fn weak(&self, line: u32) -> usize {
        self.f() + usize::from(self.bug != Some(Bug::WeakF(line)))
    }

    /// A1:5 / A2:5. Distinct senders of exactly this message, myself included.
    fn senders(&self, step: Step, view: View, value: &Value<V>) -> usize {
        self.state
            .received
            .iter()
            .filter(|(_, m)| m.step == step && m.view == view && m.value == *value)
            .count()
    }

    /// The distinct values some sender named in this step and view.
    fn values(&self, step: Step, view: View) -> BTreeSet<Value<V>> {
        self.state
            .received
            .iter()
            .filter(|(_, m)| m.step == step && m.view == view)
            .map(|(_, m)| m.value.clone())
            .collect()
    }

    /// The views in which some sender sent this step.
    fn views(&self, step: Step) -> BTreeSet<View> {
        self.state
            .received
            .iter()
            .filter(|(_, m)| m.step == step)
            .map(|(_, m)| m.view)
            .collect()
    }

    fn safe_with_quorum(&self, view: View, line: u32) -> Vec<Value<V>> {
        self.values(Step::Safe, view)
            .into_iter()
            .filter(|x| self.senders(Step::Safe, view, x) >= self.quorum(line))
            .collect()
    }

    fn has_sent(&self, step: Step, view: View) -> bool {
        self.state
            .sent
            .iter()
            .any(|m| m.step == step && m.view == view)
    }

    /// The first votes of the current view, one per sender (A1:8 / A2:8-9).
    fn first_votes(&self) -> Vec<Value<V>> {
        self.state
            .received
            .iter()
            .filter(|(_, m)| m.step == Step::Vote1 && m.view == self.state.view)
            .map(|(_, m)| m.value.clone())
            .collect()
    }

    /// A1:9-14 / A2:10. support(w, x).
    pub fn support(&self, x: &Value<V>) -> usize {
        let votes = self.first_votes();
        let count = |y: &Value<V>| votes.iter().filter(|z| *z == y).count();
        if ALG == 2 || *x != Value::Empty {
            return count(x);
        }
        if self.bug == Some(Bug::EmptyCountsExact) {
            return count(x);
        }
        let m = votes.len();
        let r = votes
            .iter()
            .filter(|y| **y != Value::Empty || self.bug == Some(Bug::EmptyLargestIncludesEmpty))
            .map(count)
            .max()
            .unwrap_or(0);
        if self.bug == Some(Bug::EmptyCountsAll) {
            m
        } else {
            m - r
        }
    }

    /// The values whose support may be positive.
    fn supported_values(&self) -> BTreeSet<Value<V>> {
        let mut values: BTreeSet<_> = self.first_votes().into_iter().collect();
        if ALG == 1 {
            values.insert(Value::Empty);
        }
        values
    }

    // ----- the rules, in the order of the sheet -----

    #[allow(clippy::type_complexity)]
    const RULES: [(&'static str, fn(&Self) -> Vec<Action<V>>); 8] = [
        ("18-23 enter view", Self::rule_enter_view),
        ("24-26 first vote", Self::rule_first_vote),
        ("27-29 timeout vote", Self::rule_timeout_vote),
        ("30-31 second vote", Self::rule_second_vote),
        ("32-33 decide", Self::rule_decide),
        ("34-35 candidate", Self::rule_candidate),
        ("36-37 safe", Self::rule_safe),
        ("38-39 relay safe", Self::rule_relay_safe),
    ];

    /// A1:18-23 / A2:14-19. 2f+1 matching SAFE for a higher view.
    fn rule_enter_view(&self) -> Vec<Action<V>> {
        let mut actions = Vec::new();
        for v in self.views(Step::Safe) {
            if v > self.state.view && !self.skipped(v) {
                for x in self.safe_with_quorum(v, 18) {
                    actions.push(Action::Enter(v, x));
                }
            }
        }
        actions
    }

    /// A1:24-26 / A2:20-22. Proposal of the leader and f+1 SAFE for it, also before entering v.
    fn rule_first_vote(&self) -> Vec<Action<V>> {
        let mut actions = Vec::new();
        for (sender, m) in &self.state.received {
            if m.step == Step::Proposal
                && m.view >= self.state.view
                && *sender == self.leader(m.view)
                && !self.skipped(m.view)
                && (self.senders(Step::Safe, m.view, &m.value) >= self.weak(24)
                    || self.bug == Some(Bug::VoteWithoutSafe))
                && !self.has_sent(Step::Vote1, m.view)
            {
                let vote = Message::new(Step::Vote1, m.view, m.value.clone());
                actions.push(Action::Broadcast(vote));
            }
        }
        actions
    }

    /// A1:27-29 / A2:23-25. The timer has expired and I have not voted: any x with 2f+1 SAFE.
    fn rule_timeout_vote(&self) -> Vec<Action<V>> {
        let w = self.state.view;
        let voted = self.has_sent(Step::Vote1, w) && self.bug != Some(Bug::VoteTwice);
        if w == DUMMY || !self.state.expired || voted {
            return Vec::new();
        }
        self.timeout_choices()
            .into_iter()
            .map(|x| Message::new(Step::Vote1, w, x))
            .filter(|vote| !self.state.sent.contains(vote))
            .map(Action::Broadcast)
            .collect()
    }

    /// A1:30-31 / A2:26-27. 2f+1 support. At most one second vote per view (A1:41 / A2:38).
    fn rule_second_vote(&self) -> Vec<Action<V>> {
        let w = self.state.view;
        if self.has_sent(Step::Vote2, w) {
            return Vec::new();
        }
        self.supported_values()
            .into_iter()
            .filter(|x| self.support(x) >= self.quorum(30))
            .map(|x| Action::Broadcast(Message::new(Step::Vote2, w, x)))
            .collect()
    }

    /// A1:32-33 / A2:28-29. 2f+1 second votes of the current view.
    fn rule_decide(&self) -> Vec<Action<V>> {
        let w = self.state.view;
        if self.state.decided.is_some() {
            return Vec::new();
        }
        self.values(Step::Vote2, w)
            .into_iter()
            .filter(|x| self.senders(Step::Vote2, w, x) >= self.quorum(32))
            .map(|x| Action::Decide(w, x))
            .collect()
    }

    /// A1:34-35. f+1 support.
    /// A2:30-32. x is one of the votes, f+1 votes are <= x and f+1 votes are >= x.
    fn rule_candidate(&self) -> Vec<Action<V>> {
        let u = self.state.view + 1;
        let votes = self.first_votes();
        self.supported_values()
            .into_iter()
            .filter(|x| {
                if ALG == 1 {
                    return self.support(x) >= self.weak(34);
                }
                let below = votes.iter().filter(|y| *y <= x).count();
                let above = votes.iter().filter(|y| *y >= x).count();
                below >= self.weak(34)
                    && (above >= self.weak(34) || self.bug == Some(Bug::CandidateOneSided))
            })
            .map(|x| Message::new(Step::Candidate, u, x))
            .filter(|candidate| !self.state.sent.contains(candidate))
            .map(Action::Broadcast)
            .collect()
    }

    /// A1:36-37 / A2:33-34. The timer has expired and 2f+1 CANDIDATE for the next view.
    fn rule_safe(&self) -> Vec<Action<V>> {
        let u = self.state.view + 1;
        let expired = self.state.expired || self.bug == Some(Bug::NoTimerBeforeSafe);
        if !expired || self.skipped(u) {
            return Vec::new();
        }
        self.values(Step::Candidate, u)
            .into_iter()
            .filter(|x| self.senders(Step::Candidate, u, x) >= self.quorum(36))
            .map(|x| Message::new(Step::Safe, u, x))
            .filter(|safe| !self.state.sent.contains(safe))
            .map(Action::Broadcast)
            .collect()
    }

    /// A1:38-39 / A2:35-36. f+1 SAFE for the current or any higher view.
    fn rule_relay_safe(&self) -> Vec<Action<V>> {
        let mut actions = Vec::new();
        if self.bug == Some(Bug::NoRelay) {
            return actions;
        }
        for v in self.views(Step::Safe) {
            if v < self.state.view || self.skipped(v) {
                continue;
            }
            for x in self.values(Step::Safe, v) {
                let safe = Message::new(Step::Safe, v, x);
                if self.senders(Step::Safe, v, &safe.value) >= self.weak(38)
                    && !self.state.sent.contains(&safe)
                {
                    actions.push(Action::Broadcast(safe));
                }
            }
        }
        actions
    }

    /// A4:6-7, rule C. In a numbered view, no first vote sent, no SAFE for it from its leader.
    fn leader_is_silent(&self) -> bool {
        let w = self.state.view;
        if w == DUMMY || self.has_sent(Step::Vote1, w) || self.bug == Some(Bug::NoRuleC) {
            return false;
        }
        let leader = self.leader(w);
        self.bug == Some(Bug::RuleCAlways)
            || !self
                .state
                .received
                .iter()
                .any(|(s, m)| *s == leader && m.step == Step::Safe && m.view == w)
    }

    // ----- applying the rules -----

    /// A1:7 / A2:7. Loop over the rules, in the order of the sheet, until nothing changes.
    fn apply_rules(&mut self, now: Time) {
        if !self.state.started {
            return;
        }
        loop {
            let mut changed = false;
            for (name, rule) in Self::RULES {
                while let Some(action) = self.choose(rule(self)) {
                    self.count(name);
                    self.perform(now, action);
                    changed = true;
                }
            }
            if !changed {
                return;
            }
        }
    }

    /// The first enabled action, or among the actions like it the one with the preferred value.
    fn choose(&self, actions: Vec<Action<V>>) -> Option<Action<V>> {
        let first = actions.first()?.clone();
        let wanted = match &first {
            Action::Enter(v, _) => self.preferred.get(v).map(|x| Action::Enter(*v, x.clone())),
            Action::Broadcast(m) if m.step == Step::Vote1 => {
                let preferred = self.preferred.get(&m.view);
                preferred.map(|x| Action::Broadcast(Message::new(m.step, m.view, x.clone())))
            }
            _ => None,
        };
        match wanted {
            Some(action) if actions.contains(&action) => Some(action),
            _ => Some(first),
        }
    }

    /// Carry out one enabled action, without looking at the other rules.
    #[doc(hidden)]
    pub fn perform(&mut self, now: Time, action: Action<V>) {
        match action {
            Action::Enter(v, x) => {
                let timer = if self.bug == Some(Bug::ShortTimer) {
                    3
                } else {
                    5
                };
                self.state.view = v;
                self.state.entered_at = now;
                self.state.deadline = now + timer * self.delta;
                self.state.expired = false;
                // A1:20 / A2:16. An early vote in v is state of view v, so it stays.
                self.state.received.retain(|(_, m)| m.state_view() >= v);
                self.state.sent.retain(|m| m.state_view() >= v);
                self.preferred.retain(|view, _| *view >= v);
                if self.me == self.leader(v) {
                    self.broadcast(Message::new(Step::Proposal, v, x));
                }
            }
            Action::Broadcast(message) => self.broadcast(message),
            Action::Decide(_, x) => self.state.decided = Some(x),
        }
    }

    /// I receive my own message at once (A1:5 / A2:5).
    fn broadcast(&mut self, message: Message<V>) {
        self.state.sent.insert(message.clone());
        self.observe(self.me, message.clone());
        self.outbox.push(message);
    }

    fn count(&mut self, name: &'static str) {
        *self.fired.entry(name).or_insert(0) += 1;
    }

    // ----- storage -----

    /// A1:3-4 / A2:3. Malformed messages are ignored.
    fn well_formed(&self, sender: usize, message: &Message<V>) -> bool {
        let view_ok = match message.step {
            Step::Vote1 | Step::Vote2 => true,
            Step::Proposal | Step::Candidate | Step::Safe => message.view != DUMMY,
        };
        let value_ok = message.value != Value::Empty
            || (ALG == 1 && !(message.step == Step::Vote1 && message.view == DUMMY));
        sender < self.n && view_ok && value_ok
    }

    /// Store a message under the storage rules, without applying any rule of the protocol.
    #[doc(hidden)]
    pub fn observe(&mut self, sender: usize, message: Message<V>) {
        if !self.well_formed(sender, &message) {
            return;
        }
        let view = message.state_view();
        // A1:42 / A2:39. Ignore old views.
        if view < self.state.view {
            return;
        }
        // A1:43 / A2:40. Only the two highest future views of each sender.
        if view > self.state.view && !self.unlimited {
            let mut future = self.future_views(sender);
            future.insert(view);
            let lowest = *future.first().unwrap();
            // The planted bug NoSkip keeps acting in a view it has discarded.
            let revive = self.bug == Some(Bug::NoSkip) && sender == self.me && view == lowest;
            if future.len() > self.future_limit() && !revive {
                self.state
                    .received
                    .retain(|(s, m)| *s != sender || m.state_view() != lowest);
                if sender == self.me {
                    self.state.sent.retain(|m| m.state_view() != lowest);
                }
                if view == lowest {
                    return;
                }
            }
        }
        // A1:44 / A2:41-42. The first proposal, vote-1 and vote-2, a few CANDIDATE and SAFE.
        let same_kind = self
            .state
            .received
            .iter()
            .filter(|(s, m)| *s == sender && m.step == message.step && m.view == message.view)
            .count();
        let limit = match message.step {
            Step::Vote1 if self.bug == Some(Bug::CountEveryFirstVote) => usize::MAX,
            Step::Proposal | Step::Vote1 | Step::Vote2 => 1,
            _ if self.unlimited => usize::MAX,
            Step::Candidate => self.candidate_limit(),
            Step::Safe => self.safe_limit(),
        };
        if same_kind < limit {
            self.state.received.insert((sender, message));
        }
    }

    /// A1:44 / A2:42.
    pub fn candidate_limit(&self) -> usize {
        if ALG == 1 { 4 } else { self.f() + 1 }
    }

    /// A1:44 / A2:42.
    pub fn safe_limit(&self) -> usize {
        if ALG == 1 { 4 } else { 2 * self.f() + 1 }
    }

    fn future_limit(&self) -> usize {
        if self.bug == Some(Bug::OneFutureView) {
            1
        } else {
            2
        }
    }

    fn future_views(&self, sender: usize) -> BTreeSet<View> {
        self.state
            .received
            .iter()
            .filter(|(s, m)| *s == sender && m.state_view() > self.state.view)
            .map(|(_, m)| m.state_view())
            .collect()
    }

    /// A1:45 / A2:43. A future view below both of my own buffered future views: I neither send
    /// anything in it nor enter it.
    fn skipped(&self, view: View) -> bool {
        if self.unlimited || self.bug == Some(Bug::NoSkip) {
            return false;
        }
        let mine = self.future_views(self.me);
        view > self.state.view
            && mine.len() >= self.future_limit()
            && mine.first().is_some_and(|lowest| view < *lowest)
    }
}
