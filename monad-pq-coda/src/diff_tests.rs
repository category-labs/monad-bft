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

//! `Coda` in lockstep with [`reference`](super::reference), a model written
//! from the sheet alone: one instance of each on the same inputs.
//!
//! It cannot see the order of `PersistChanged` and the broadcasts, unequal
//! stake, the encoding of the record, and views near `u64::MAX`. `tests.rs`
//! and the tests of `message.rs` cover these.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Debug,
    ops::Range,
};

use monad_pq_api::{Timestamp, TimestampDelta};

use super::{
    coda::{Coda, CodaConfig, CodaOutput},
    message::{Choice, CodaMessage, Step as CodaStep},
    quorum::{
        Quorums,
        tests::{index, quorums},
    },
    reference::{Action, Bug, DUMMY, Message, State, Step, Time, Validator, Value, View},
    rule::{Exact, InRange, Rule},
};

// ms
const DELTA: Time = 100;

// A rule of both sides: algorithm 1 is Exact, algorithm 2 is InRange.
trait Twin: Rule<Input = u64> {
    fn to_model(value: &Self::Value) -> Value<u64>;

    // None if no message of ours can say it
    fn from_model(value: Value<u64>) -> Option<Self::Value>;
}

impl Twin for Exact<u64> {
    fn to_model(value: &Choice<u64>) -> Value<u64> {
        match value {
            Choice::Value(value) => Value::Of(*value),
            Choice::Empty => Value::Empty,
        }
    }

    fn from_model(value: Value<u64>) -> Option<Choice<u64>> {
        Some(match value {
            Value::Of(value) => Choice::Value(value),
            Value::Empty => Choice::Empty,
        })
    }
}

impl Twin for InRange<u64> {
    fn to_model(value: &u64) -> Value<u64> {
        Value::Of(*value)
    }

    fn from_model(value: Value<u64>) -> Option<u64> {
        match value {
            Value::Of(value) => Some(value),
            Value::Empty => None,
        }
    }
}

const STEPS: [(CodaStep, Step); 5] = [
    (CodaStep::Proposal, Step::Proposal),
    (CodaStep::Vote1, Step::Vote1),
    (CodaStep::Vote2, Step::Vote2),
    (CodaStep::Candidate, Step::Candidate),
    (CodaStep::Safe, Step::Safe),
];

fn to_model<R: Twin>(message: &CodaMessage<R::Value>) -> Message<u64> {
    let step = STEPS.iter().find(|(ours, _)| *ours == message.step);
    let (_, step) = step.expect("every step is listed");
    Message::new(*step, message.view, R::to_model(&message.value))
}

fn from_model<R: Twin>(message: &Message<u64>) -> Option<CodaMessage<R::Value>> {
    let step = STEPS.iter().find(|(_, theirs)| *theirs == message.step);
    let (step, _) = step.expect("every step is listed");
    Some(CodaMessage {
        step: *step,
        view: message.view,
        value: R::from_model(message.value)?,
    })
}

fn ms(millis: Time) -> Timestamp {
    Timestamp::from_millis(millis)
}

fn config(quorums: &Quorums, me: usize) -> CodaConfig {
    CodaConfig {
        quorums: quorums.clone(),
        me: index(me),
        delta: TimestampDelta::from_millis(DELTA),
    }
}

// SplitMix64
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn pick<T: Clone>(&mut self, items: &[T]) -> T {
        items[self.below(items.len() as u64) as usize].clone()
    }

    fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.below(i as u64 + 1) as usize);
        }
    }
}

// CODA_DIFF_SEEDS=a..b, else the default
fn seeds(default: Range<u64>) -> Range<u64> {
    let number = |text: &str| -> u64 { text.trim().parse().expect("a seed is a number") };
    let Ok(range) = std::env::var("CODA_DIFF_SEEDS") else {
        return default;
    };
    let (from, to) = range.split_once("..").expect("CODA_DIFF_SEEDS=a..b");
    number(from)..number(to)
}

#[test]
#[ignore = "the long run: 5000 seeds, or those of CODA_DIFF_SEEDS; --nocapture prints the counts"]
fn a_long_comparison() {
    let seeds = seeds(0..5000);
    agree::<Exact<u64>, 1>(seeds.clone());
    agree::<InRange<u64>, 2>(seeds);
}

type Said = Message<u64>;

type Coverage = BTreeMap<&'static str, u64>;

#[derive(Clone, Debug)]
enum Input {
    Start(u64),
    Hear(usize, Said),
    Due,
    // what others said is lost
    Crash,
    // what others said is lost, and all of it repeated at once
    CrashAndRepeats,
}

#[derive(Clone, Debug)]
struct Event {
    at: Time,
    input: Input,
}

// The reference, and the intended differences as changes of its state from
// outside. Each has a method and a count of its own.
struct Model<const ALG: u8> {
    validator: Validator<u64, ALG>,
    n: usize,
    me: usize,
    bug: Option<Bug>,
    has_input: bool,
    // of the running call
    sent: Vec<Said>,
    // our choice, where the sheet leaves one
    preferred: Option<(View, Value<u64>)>,
    // the values that could lead into the current view
    entry: Vec<Value<u64>>,
    // the first votes of others behind a CANDIDATE or VOTE-2 of the view
    recorded: BTreeSet<(usize, Said)>,
    // the view of the last crash that lost messages
    lost_in: Option<View>,
    coverage: Coverage,
}

impl<const ALG: u8> Model<ALG> {
    fn new(n: usize, me: usize, bug: Option<Bug>) -> Self {
        Self {
            validator: Validator::new(n, me, DELTA).with_bug(bug),
            n,
            me,
            bug,
            has_input: false,
            sent: Vec::new(),
            preferred: None,
            entry: Vec::new(),
            recorded: BTreeSet::new(),
            lost_in: None,
            coverage: Coverage::new(),
        }
    }

    fn count(&mut self, what: &'static str) {
        *self.coverage.entry(what).or_insert(0) += 1;
    }

    fn state(&self) -> &State<u64> {
        self.validator.state()
    }

    fn view(&self) -> View {
        self.state().view
    }

    fn drain(&mut self) {
        self.sent.extend(self.validator.take_broadcasts());
    }

    fn add_fired(&mut self) {
        for (name, times) in self.validator.fired().clone() {
            *self.coverage.entry(name).or_insert(0) += times;
        }
    }

    fn edit(&mut self, edit: impl FnOnce(&mut State<u64>)) {
        self.drain();
        self.add_fired();
        let mut state = self.state().clone();
        edit(&mut state);
        let validator = Validator::from_state(self.n, self.me, DELTA, state);
        self.validator = validator.with_bug(self.bug);
        if let Some((view, value)) = self.preferred {
            self.validator.prefer(view, value);
        }
    }

    fn prefer(&mut self, view: View, value: Value<u64>) {
        self.preferred = Some((view, value));
        self.validator.prefer(view, value);
    }

    // a message of nobody is ignored, and the rules run
    fn apply_rules(&mut self, now: Time) {
        let nothing = Message::new(Step::Safe, DUMMY, Value::Empty);
        self.validator.handle_message(now, self.n, nothing);
    }

    fn has_voted(&self, view: View) -> bool {
        let mut sent = self.state().sent.iter();
        sent.any(|said| said.step == Step::Vote1 && said.view == view)
    }

    // Intended difference: before its start a node counts, relays and
    // enters views. It has no timer in the dummy view.
    fn takes_part_before_its_start(&mut self) {
        if !self.state().started {
            self.count("tolerated: took part before the start");
            self.edit(|state| {
                state.started = true;
                state.deadline = Time::MAX;
            });
        }
    }

    // Intended difference: a node that left the dummy view before its start
    // sends no dummy vote.
    fn starts_too_late(&mut self) -> bool {
        let is_late = self.view() != DUMMY;
        if is_late {
            self.count("tolerated: no dummy vote after the dummy view");
        }
        is_late
    }

    // Intended difference: n and 2n values of a sender are kept, where
    // A2:42 keeps f+1 and 2f+1.
    fn is_kept_beyond_the_sheet(&self, sender: usize, said: &Said) -> bool {
        let (sheet, ours) = match said.step {
            Step::Candidate => (self.validator.candidate_limit(), self.n),
            Step::Safe => (self.validator.safe_limit(), 2 * self.n),
            _ => return false,
        };
        let received = &self.state().received;
        let named = received
            .iter()
            .filter(|(from, m)| (*from, m.step, m.view) == (sender, said.step, said.view));
        ALG == 2 && (sheet..ours).contains(&named.count()) && !received.contains(&(sender, *said))
    }

    // The other half of that difference: an own SAFE past 2f+1 counts too.
    fn count_own_beyond_the_sheet(&mut self, now: Time) {
        loop {
            let mut sent = self.state().sent.iter();
            let Some(said) = sent.find(|said| self.is_kept_beyond_the_sheet(self.me, said)) else {
                return;
            };
            let kept = (self.me, *said);
            self.count("tolerated: an own value beyond A2:42 counts");
            self.edit(|state| {
                state.received.insert(kept);
            });
            self.apply_rules(now);
        }
    }

    // Intended difference: a crash loses what others said, except the
    // first votes behind an own CANDIDATE or VOTE-2.
    fn forget(&mut self) {
        self.count("tolerated: a crash lost messages");
        self.lost_in = Some(self.view());
        let (me, recorded) = (self.me, self.recorded.clone());
        let due = self.next_due();
        self.edit(|state| {
            let received = &mut state.received;
            received.retain(|kept| kept.0 == me || recorded.contains(kept));
        });
        if self.next_due() != due {
            self.count("tolerated: a crash lost the SAFE of the leader, rule C is due");
        }
    }

    // Intended difference: VOTE-1 at the timeout names the value that led
    // into the view, though a crash lost its 2f+1 SAFE.
    fn votes_for_a_lost_entry(&mut self, now: Time, entry: Option<Value<u64>>) {
        let view = self.view();
        let Some(entry) = entry.filter(|entry| self.entry.contains(entry)) else {
            return;
        };
        if self.lost_in == Some(view)
            && !self.has_voted(view)
            && !self.validator.timeout_choices().contains(&entry)
        {
            self.count("tolerated: a timeout vote without the lost SAFE");
            let vote = Message::new(Step::Vote1, view, entry);
            self.validator.perform(now, Action::Broadcast(vote));
        }
    }

    fn start(&mut self, now: Time, input: u64) {
        if self.has_input {
            return;
        }
        self.has_input = true;
        if self.state().started {
            if self.starts_too_late() {
                return;
            }
            self.edit(|state| state.started = false);
        }
        self.validator.start(now, input);
    }

    fn leads(&self, sender: usize, view: View) -> bool {
        view > DUMMY && self.validator.leader(view) == sender
    }

    // Our reading of L5: a PROPOSAL of a validator that does not lead its
    // view is malformed. In the reference it takes a place of L43.
    fn is_a_future_proposal_of_no_leader(&self, sender: usize, said: &Said) -> bool {
        said.step == Step::Proposal && said.view > self.view() && !self.leads(sender, said.view)
    }

    // What ours should store too: the reference also keeps what can have
    // no effect, PROPOSAL of no leader and messages of skipped views.
    fn stored(&self) -> BTreeSet<(usize, Said)> {
        let received = self.state().received.iter();
        let useful = received.filter(|(sender, said)| {
            !self.is_skipped(said.state_view())
                && (said.step != Step::Proposal || self.leads(*sender, said.view))
        });
        useful.copied().collect()
    }

    fn hear(&mut self, now: Time, sender: usize, said: Said) {
        self.takes_part_before_its_start();
        if self.is_a_future_proposal_of_no_leader(sender, &said) {
            self.count("tolerated: a future proposal of no leader is dropped");
            return;
        }
        if self.is_kept_beyond_the_sheet(sender, &said) {
            self.count("tolerated: a value beyond A2:42 is kept");
            self.edit(|state| {
                state.received.insert((sender, said));
            });
        }
        self.validator.handle_message(now, sender, said);
    }

    // None before the start in the dummy view
    fn next_due(&self) -> Option<Time> {
        self.validator.next_due().filter(|due| *due != Time::MAX)
    }

    fn fire(&mut self, now: Time, entry: Option<Value<u64>>) {
        let Some(due) = self.next_due().filter(|due| *due <= now) else {
            self.validator.handle_due(now);
            return;
        };
        if due < self.state().deadline {
            self.count("rule C");
        }
        self.votes_for_a_lost_entry(now, entry);
        self.validator.expire(now);
    }

    // The end of a call: what it sent.
    fn finish(&mut self, now: Time, before: &State<u64>, is_crash: bool) -> Vec<Said> {
        self.count_own_beyond_the_sheet(now);
        self.drain();
        let view = self.view();
        if view != before.view {
            self.recorded.clear();
            self.entry = self.validator.timeout_choices();
        }
        let sent = std::mem::take(&mut self.sent);
        let counts_votes = |said: &Said| {
            matches!(said.step, Step::Vote2 | Step::Candidate) && said.state_view() == view
        };
        if !is_crash && sent.iter().any(counts_votes) {
            let votes = self.state().received.iter().filter(|(sender, said)| {
                *sender != self.me && said.step == Step::Vote1 && said.view == view
            });
            self.recorded = votes.cloned().collect();
        }
        sent
    }

    // the views above the current one with a message of the sender
    fn future_views(state: &State<u64>, sender: usize) -> BTreeSet<View> {
        let of_sender = state.received.iter().filter(|(from, _)| *from == sender);
        let views = of_sender.map(|(_, said)| said.state_view());
        views.filter(|view| *view > state.view).collect()
    }

    // L45: below both own future views
    fn is_skipped(&self, view: View) -> bool {
        let own = Self::future_views(self.state(), self.me);
        view > self.view() && own.len() == 2 && own.first().is_some_and(|lowest| view < *lowest)
    }

    // what the call did, by its effects
    fn cover(&mut self, before: &State<u64>, sent: &[Said], input: &Input) {
        let after = self.state().clone();
        let entered = after.view > before.view;
        if entered {
            self.count("entry");
            if after.view > before.view + 1 {
                self.count("entry past a view");
            }
        }
        if before.decided.is_none() && after.decided.is_some() {
            self.count("decision");
            if after.view > DUMMY {
                self.count("decision after an entry");
            }
            if entered {
                self.count("decision by an entry");
            }
            if after.decided == Some(Value::Empty) {
                self.count("decision for EMPTY");
            }
        }
        let is_new = |said: &&Said| !before.sent.contains(said);
        for said in sent.iter().filter(is_new) {
            match said.step {
                Step::Vote1 if said.view > after.view => self.count("vote before the entry"),
                Step::Candidate if sent.iter().filter(|m| m.step == said.step).count() > 1 => {
                    self.count("candidates for two values at once");
                }
                _ => {}
            }
        }
        if matches!(input, Input::Crash | Input::CrashAndRepeats) {
            return;
        }
        for sender in 0..self.n {
            let kept = Self::future_views(&after, sender);
            let old = Self::future_views(before, sender);
            if old
                .iter()
                .any(|view| *view > after.view && !kept.contains(view))
            {
                self.count(if sender == self.me {
                    "eviction of an own future view"
                } else {
                    "eviction of a future view"
                });
            }
        }
        if let Input::Hear(_, said) = input
            && said.step == Step::Safe
            && self.is_skipped(said.view)
        {
            self.count("SAFE for a skipped view");
            let named = |(_, m): &&(usize, Said)| m == said;
            if after.received.iter().filter(named).count() > 2 * (self.n / 3) {
                self.count("2f+1 SAFE for a skipped view");
            }
        }
    }
}

struct Lockstep<R: Rule, const ALG: u8> {
    coda: Coda<R>,
    model: Model<ALG>,
}

impl<R: Twin, const ALG: u8> Lockstep<R, ALG> {
    fn new(quorums: &Quorums, me: usize, bug: Option<Bug>) -> Self {
        Self {
            coda: Coda::new(config(quorums, me)),
            model: Model::new(quorums.num_validators(), me, bug),
        }
    }

    // an error is a mismatch
    fn apply(&mut self, event: &Event) -> Result<(), String> {
        let now = event.at;
        let before = self.model.state().clone();
        match &event.input {
            Input::Start(input) => self.coda.start(ms(now), *input),
            Input::Hear(sender, said) => self.tell_coda(now, *sender, said),
            Input::Due => self.coda.handle_due(ms(now)),
            Input::Crash | Input::CrashAndRepeats => {
                let record = self.coda.persistent().clone();
                self.coda = Coda::recover(self.coda.config().clone(), record, ms(now));
            }
        }
        if matches!(event.input, Input::CrashAndRepeats) {
            for (sender, said) in &before.received {
                self.tell_coda(now, *sender, said);
            }
        }

        let (sent, announced) = self.poll();
        let record = self.coda.persistent();
        let entry = record.entry_value.as_ref().map(R::to_model);
        if let Some(entry) = entry {
            self.model.prefer(record.view, entry);
        }

        match &event.input {
            Input::Start(input) => self.model.start(now, *input),
            Input::Hear(sender, said) => self.model.hear(now, *sender, *said),
            Input::Due => self.model.fire(now, entry),
            Input::Crash => {
                self.model.forget();
                self.model.validator.crash_and_recover(now);
            }
            Input::CrashAndRepeats => {
                self.model.count("crash with repeats");
                self.model.validator.crash_and_recover(now);
            }
        }
        let is_crash = matches!(event.input, Input::Crash | Input::CrashAndRepeats);
        let expected = self.model.finish(now, &before, is_crash);
        self.model.cover(&before, &expected, &event.input);
        same_messages("sent", &sent, &expected)?;
        self.compare(&before, &announced, is_crash)
    }

    fn tell_coda(&mut self, now: Time, sender: usize, said: &Said) {
        if let Some(said) = from_model::<R>(said) {
            self.coda.handle_message(ms(now), index(sender), said);
        }
    }

    fn poll(&mut self) -> (Vec<Said>, Vec<Value<u64>>) {
        let (mut sent, mut announced) = (Vec::new(), Vec::new());
        while let Some(output) = self.coda.poll() {
            match output {
                CodaOutput::Broadcast(said) => sent.push(to_model::<R>(&said)),
                CodaOutput::Decide(value) => announced.push(R::to_model(&value)),
                CodaOutput::PersistChanged => {}
            }
        }
        (sent, announced)
    }

    fn compare(
        &self,
        before: &State<u64>,
        announced: &[Value<u64>],
        is_crash: bool,
    ) -> Result<(), String> {
        let record = self.coda.persistent();
        let state = self.model.state();
        same("has its input", &record.started, &self.model.has_input)?;
        same("view", &record.view, &state.view)?;
        same("expired", &record.expired, &state.expired)?;
        let next_due = self.model.next_due().map(ms);
        same("next_due", &self.coda.next_due(), &next_due)?;

        let decided = self.coda.decided().map(R::to_model);
        same("decided", &decided, &state.decided)?;
        let is_news = is_crash || before.decided.is_none();
        let news = Vec::from_iter(state.decided.filter(|_| is_news));
        same("announced", &announced, &news.as_slice())?;

        let retained: Vec<_> = record.sent.iter().map(to_model::<R>).collect();
        let expected: Vec<_> = state.sent.iter().copied().collect();
        same_messages("retained", &retained, &expected)?;
        let stored = self.coda.stored().into_iter();
        let stored = stored.map(|(sender, said)| (sender.get(), to_model::<R>(&said)));
        same("stored", &stored.collect(), &self.model.stored())?;

        let recorded = record.counted.iter().map(|vote| {
            let value = R::to_model(&vote.value);
            let said = Message::new(Step::Vote1, record.view, value);
            (vote.sender.get(), said)
        });
        same("recorded votes", &recorded.collect(), &self.model.recorded)?;
        let entry = record.entry_value.as_ref().map(R::to_model);
        let is_allowed = match entry {
            None => state.view == DUMMY,
            Some(entry) => self.model.entry.contains(&entry),
        };
        same("the entry value has 2f+1 SAFE", &is_allowed, &true)
    }
}

fn same<T: PartialEq + Debug>(what: &str, ours: &T, reference: &T) -> Result<(), String> {
    if ours == reference {
        return Ok(());
    }
    Err(format!("{what}: {ours:?}, the reference {reference:?}"))
}

// the sheet fixes no order
fn same_messages(what: &str, ours: &[Said], reference: &[Said]) -> Result<(), String> {
    let sorted = |messages: &[Said]| {
        let mut messages = messages.to_vec();
        messages.sort();
        messages
    };
    same(what, &sorted(ours), &sorted(reference))
}

// Random inputs that aim at quorums: groups of senders say the same thing,
// in a random order and between other events.
struct Generator {
    rng: Rng,
    n: usize,
    me: usize,
    now: Time,
    palette: Vec<Value<u64>>,
    planned: Vec<(usize, Said)>,
    // else the planned messages come in a random order
    in_order: bool,
    heard: Vec<(usize, Said)>,
    // the start comes with this chance, one in so many
    start: u64,
    has_started: bool,
}

impl Generator {
    fn new<const ALG: u8>(mut rng: Rng, n: usize, me: usize) -> Self {
        let palette = if ALG == 1 {
            let values = 1 + rng.below(4);
            let empty = [Value::Empty];
            (1..=values).map(Value::Of).chain(empty).collect()
        } else {
            let values = rng.pick(&[2, 3, 3, 5, 9]);
            (1..=values).map(|i| Value::Of(10 * i)).collect()
        };
        Self {
            n,
            me,
            now: rng.below(DELTA),
            palette,
            planned: Vec::new(),
            in_order: false,
            heard: Vec::new(),
            start: rng.pick(&[1, 1, 10, 60]),
            has_started: false,
            rng,
        }
    }

    fn next<const ALG: u8>(&mut self, model: &Model<ALG>) -> Event {
        let input = self.input(model);
        Event {
            at: self.now,
            input,
        }
    }

    fn input<const ALG: u8>(&mut self, model: &Model<ALG>) -> Input {
        if !self.has_started && self.rng.one_in(self.start) {
            self.has_started = true;
            return Input::Start(self.input_value());
        }
        loop {
            if !self.planned.is_empty() && !self.rng.one_in(8) {
                let next = if self.in_order {
                    0
                } else {
                    self.rng.below(self.planned.len() as u64) as usize
                };
                let (sender, said) = self.planned.remove(next);
                self.heard.push((sender, said));
                return Input::Hear(sender, said);
            }
            if self.planned.is_empty() {
                self.in_order = self.rng.one_in(2);
            }
            match self.rng.below(40) {
                0 => self.plan_a_skipped_view(model.view()),
                1..18 => self.plan_a_group(model.view()),
                18..24 => self.plan_noise(model.view()),
                24..26 => self.plan_many_values(model.view()),
                26..28 if !self.heard.is_empty() => {
                    let again = self.rng.pick(&self.heard);
                    self.planned.push(again);
                }
                28..36 => {
                    let late = self.rng.one_in(3);
                    if let Some(due) = model.next_due() {
                        self.now = self.now.max(due);
                    }
                    if late {
                        self.now += self.rng.below(2 * DELTA);
                    }
                    return Input::Due;
                }
                36 => self.now += self.rng.below(3 * DELTA),
                37 if self.rng.one_in(2) => return Input::Crash,
                38 if self.rng.one_in(2) => return Input::CrashAndRepeats,
                39 if self.has_started && self.rng.one_in(4) => {
                    return Input::Start(self.input_value());
                }
                _ => return Input::Due,
            }
        }
    }

    fn input_value(&mut self) -> u64 {
        match self.rng.pick(&self.palette) {
            Value::Of(value) => value,
            Value::Empty => 1,
        }
    }

    fn others(&mut self) -> Vec<usize> {
        let mut others: Vec<_> = (0..self.n).filter(|node| *node != self.me).collect();
        self.rng.shuffle(&mut others);
        others
    }

    // most messages of a view name the same value
    fn value(&mut self, view: View) -> Value<u64> {
        if self.rng.one_in(4) {
            return self.rng.pick(&self.palette);
        }
        self.palette[view as usize % self.palette.len()]
    }

    fn near(&mut self, view: View) -> View {
        let ahead = self.rng.pick(&[0, 1, 1, 1, 2, 2, 3, 4]);
        view + ahead
    }

    fn far(&mut self, view: View) -> View {
        view + self.rng.pick(&[5, 11, 100, 1 << 40])
    }

    // a number of senders around a threshold says one thing
    fn plan_a_group(&mut self, current: View) {
        let f = self.n / 3;
        let size = self.rng.pick(&[f, f + 1, 2 * f, 2 * f + 1, 3 * f]);
        let ahead = if self.rng.one_in(12) {
            self.far(current)
        } else {
            self.near(current)
        };
        let kind = self.rng.below(12);
        let (step, view) = match kind {
            0..3 => (Step::Vote1, self.rng.pick(&[current, current, ahead])),
            3..5 => (Step::Vote2, self.rng.pick(&[current, current, ahead])),
            5..8 => (Step::Candidate, self.rng.pick(&[current + 1, ahead + 1])),
            _ => (Step::Safe, ahead),
        };
        let value = self.value(view);
        let splits = step == Step::Vote1 && self.rng.one_in(2);
        for sender in self.others().into_iter().take(size) {
            let value = if splits { self.value(view + 1) } else { value };
            self.planned.push((sender, Message::new(step, view, value)));
        }
        if kind >= 10 && view > DUMMY {
            let leader = ((view - 1) % self.n as u64) as usize;
            if leader != self.me {
                let proposal = Message::new(Step::Proposal, view, value);
                self.planned.push((leader, proposal));
            }
        }
    }

    // L45: relays for two views, then a quorum for one below them. With
    // four validators a relay completes the quorum, so none is skipped.
    fn plan_a_skipped_view(&mut self, current: View) {
        self.in_order = true;
        let f = self.n / 3;
        for (ahead, size) in [(2, f + 1), (3, f + 1), (1, 2 * f + 1)] {
            let value = self.value(current + ahead);
            for sender in self.others().into_iter().take(size) {
                let said = Message::new(Step::Safe, current + ahead, value);
                self.planned.push((sender, said));
            }
        }
    }

    fn plan_noise(&mut self, current: View) {
        let view = match self.rng.below(6) {
            0 => current.saturating_sub(1),
            1 => self.far(current),
            2 => DUMMY,
            _ => self.near(current),
        };
        let (_, step) = self.rng.pick(&STEPS);
        let value = self.value(view);
        let sender = self.others()[0];
        self.planned.push((sender, Message::new(step, view, value)));
    }

    // more than are kept of one sender
    fn plan_many_values(&mut self, current: View) {
        let step = self.rng.pick(&[Step::Candidate, Step::Safe]);
        let view = self.rng.pick(&[current + 1, current + 2]);
        let senders = 1 + self.rng.below(self.n as u64 - 1) as usize;
        for sender in self.others().into_iter().take(senders) {
            for value in self.palette.clone() {
                self.planned.push((sender, Message::new(step, view, value)));
            }
        }
    }
}

// One validator among n, and what happens to it.
struct Case {
    quorums: Quorums,
    me: usize,
    bug: Option<Bug>,
}

impl Case {
    fn replay<R: Twin, const ALG: u8>(&self, events: &[Event]) -> Result<Coverage, String> {
        let mut lockstep = Lockstep::<R, ALG>::new(&self.quorums, self.me, self.bug);
        for (position, event) in events.iter().enumerate() {
            let result = lockstep.apply(event);
            result.map_err(|mismatch| format!("event {position}: {mismatch}"))?;
        }
        lockstep.model.add_fired();
        Ok(lockstep.model.coverage)
    }

    // the events up to the mismatch, if there is one
    fn explore<R: Twin, const ALG: u8>(
        &self,
        rng: Rng,
        length: usize,
    ) -> Result<Coverage, Vec<Event>> {
        let n = self.quorums.num_validators();
        let mut lockstep = Lockstep::<R, ALG>::new(&self.quorums, self.me, self.bug);
        let mut generator = Generator::new::<ALG>(rng, n, self.me);
        let mut events = Vec::new();
        for _ in 0..length {
            let event = generator.next(&lockstep.model);
            events.push(event);
            if lockstep.apply(&events[events.len() - 1]).is_err() {
                return Err(events);
            }
        }
        lockstep.model.add_fired();
        Ok(lockstep.model.coverage)
    }

    // Leaves out events for as long as some mismatch remains.
    fn reduce<R: Twin, const ALG: u8>(&self, mut events: Vec<Event>) -> Vec<Event> {
        let mut size = events.len().div_ceil(2);
        loop {
            let mut from = 0;
            let mut found = false;
            while from < events.len() {
                let mut fewer = events.clone();
                fewer.drain(from..events.len().min(from + size));
                if self.replay::<R, ALG>(&fewer).is_err() {
                    events = fewer;
                    found = true;
                } else {
                    from += size;
                }
            }
            if size == 1 && !found {
                return events;
            }
            size = size.div_ceil(2);
        }
    }

    fn describe<R: Twin, const ALG: u8>(&self, events: &[Event]) -> String {
        let n = self.quorums.num_validators();
        let mismatch = self.replay::<R, ALG>(events).err();
        let lines = events.iter().map(|event| format!("\n  {event:?}"));
        let lines: String = lines.collect();
        format!(
            "algorithm {ALG}, validator {} of {n}: {mismatch:?}{lines}",
            self.me
        )
    }
}

const SIZES: [usize; 3] = [4, 7, 10];

const LENGTH: usize = 200;

// the first mismatch of these seeds, reduced
fn search<R: Twin, const ALG: u8>(
    seeds: Range<u64>,
    bug: Option<Bug>,
) -> Result<Coverage, (u64, Case, Vec<Event>)> {
    let tables = SIZES.map(|n| quorums(&vec![1; n]));
    let mut total = Coverage::new();
    for seed in seeds {
        let mut rng = Rng(seed);
        let quorums = rng.pick(&tables);
        let me = rng.below(quorums.num_validators() as u64) as usize;
        let case = Case { quorums, me, bug };
        match case.explore::<R, ALG>(rng, LENGTH) {
            Ok(coverage) => {
                if !coverage.keys().any(|what| what.starts_with("tolerated")) {
                    *total.entry("run that tolerates nothing").or_insert(0) += 1;
                }
                for (what, times) in coverage {
                    *total.entry(what).or_insert(0) += times;
                }
            }
            Err(events) => {
                let events = case.reduce::<R, ALG>(events);
                return Err((seed, case, events));
            }
        }
    }
    Ok(total)
}

fn agree<R: Twin, const ALG: u8>(seeds: Range<u64>) -> Coverage {
    match search::<R, ALG>(seeds.clone(), None) {
        Ok(coverage) => {
            eprintln!("algorithm {ALG}, seeds {seeds:?}: {coverage:#?}");
            coverage
        }
        Err((seed, case, events)) => {
            panic!("seed {seed}, {}", case.describe::<R, ALG>(&events));
        }
    }
}

// What 600 seeds reach at least, about half of what they do reach. Else
// the inputs have become too tame to compare anything.
const REACHED: [(&str, u64); 22] = [
    ("entry", 2000),
    ("entry past a view", 1000),
    ("24-26 first vote", 1000),
    ("vote before the entry", 200),
    ("27-29 timeout vote", 500),
    ("rule C", 120),
    ("30-31 second vote", 400),
    ("34-35 candidate", 900),
    ("36-37 safe", 500),
    ("38-39 relay safe", 3000),
    ("decision after an entry", 150),
    ("decision by an entry", 8),
    ("eviction of a future view", 1500),
    ("eviction of an own future view", 100),
    ("2f+1 SAFE for a skipped view", 80),
    ("crash with repeats", 200),
    ("tolerated: a crash lost messages", 250),
    ("tolerated: took part before the start", 100),
    ("tolerated: no dummy vote after the dummy view", 50),
    ("tolerated: a timeout vote without the lost SAFE", 15),
    ("tolerated: a future proposal of no leader is dropped", 200),
    ("run that tolerates nothing", 15),
];

fn check_reached(coverage: &Coverage, reached: &[(&str, u64)]) {
    for (what, least) in reached {
        let times = coverage.get(what).copied().unwrap_or(0);
        assert!(times >= *least, "{what}: {times}, less than {least}");
    }
}

#[test]
fn exact_follows_the_reference() {
    let coverage = agree::<Exact<u64>, 1>(0..600);
    check_reached(&coverage, &REACHED);
    check_reached(&coverage, &[("decision for EMPTY", 50)]);
}

#[test]
fn in_range_follows_the_reference() {
    let coverage = agree::<InRange<u64>, 2>(0..600);
    check_reached(&coverage, &REACHED);
    let kept = "tolerated: a value beyond A2:42 is kept";
    check_reached(&coverage, &[(kept, 1500)]);
}

fn said(sender: usize, step: Step, view: View) -> Event {
    let input = Input::Hear(sender, Message::new(step, view, Value::Of(1)));
    Event { at: 0, input }
}

// Validator 1 does not lead view 3, so its PROPOSAL is malformed (L5). Its
// SAFE for view 1 stays, and the last message completes the relay.
#[test]
fn a_proposal_of_no_leader_evicts_nothing() {
    let events = [
        said(1, Step::Safe, 1),
        said(1, Step::Safe, 2),
        said(1, Step::Proposal, 3),
        said(0, Step::Safe, 1),
    ];
    let case = Case {
        quorums: quorums(&[1; 4]),
        me: 3,
        bug: None,
    };
    let exact = case.replay::<Exact<u64>, 1>(&events).err();
    let in_range = case.replay::<InRange<u64>, 2>(&events).err();
    assert_eq!((exact, in_range), (None, None));
}

const BUGS: [Bug; 23] = [
    Bug::QuorumTwoF(18),
    Bug::QuorumTwoF(28),
    Bug::QuorumTwoF(30),
    Bug::QuorumTwoF(32),
    Bug::QuorumTwoF(36),
    Bug::WeakF(24),
    Bug::WeakF(34),
    Bug::WeakF(38),
    Bug::NoTimerBeforeSafe,
    Bug::NoSkip,
    Bug::OneFutureView,
    Bug::EmptyCountsAll,
    Bug::EmptyCountsExact,
    Bug::EmptyLargestIncludesEmpty,
    Bug::VoteWithoutSafe,
    Bug::VoteTwice,
    Bug::NoRelay,
    Bug::CrashForgetsSent,
    Bug::CountEveryFirstVote,
    Bug::CandidateOneSided,
    Bug::NoRuleC,
    Bug::RuleCAlways,
    Bug::ShortTimer,
];

// why no input shows the bug
fn is_hidden(bug: Bug, algorithm: u8) -> Option<&'static str> {
    match (bug, algorithm) {
        (Bug::QuorumTwoF(28), _) => {
            Some("it permits more values at the timeout, and ours is still among them")
        }
        (Bug::EmptyCountsAll | Bug::EmptyCountsExact | Bug::EmptyLargestIncludesEmpty, 2) => {
            Some("algorithm 2 has no EMPTY")
        }
        (Bug::CandidateOneSided, 1) => Some("algorithm 1 has no order"),
        _ => None,
    }
}

fn check_bug<R: Twin, const ALG: u8>(bug: Bug) {
    let found = search::<R, ALG>(0..100, Some(bug)).err();
    let hidden = is_hidden(bug, ALG);
    assert_eq!(found.is_none(), hidden.is_some(), "{bug:?}: {hidden:?}");
    if let Some((seed, mut case, events)) = found {
        eprintln!("{bug:?}, seed {seed}, {}", case.describe::<R, ALG>(&events));
        case.bug = None;
        let without = case.replay::<R, ALG>(&events).err();
        assert_eq!(without, None, "{bug:?} is not the cause");
    }
}

#[test]
fn planted_bugs_are_found() {
    for bug in BUGS {
        check_bug::<Exact<u64>, 1>(bug);
        check_bug::<InRange<u64>, 2>(bug);
    }
}
