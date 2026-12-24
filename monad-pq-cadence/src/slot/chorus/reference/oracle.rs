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

//! The refinement oracle: which outputs the paper permits now, and which it demands.
//!
//! Usage, for every input the implementation handles, in its own order:
//! `state.receive(input)`; for each output `allows(&state, &out)?` then
//! `state.follow(&out)`; at the end `overdue(&state)` must be empty.
//! At a guard instant (D, D+Δ, D+2Δ), deliver the messages of that instant before
//! `Input::Clock`, or ask `overdue` only once they are all in; see the tie at D in
//! `rule_vote` and `receive_chunk`.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    DaCall, Entry, Guard, Lane, Message, MetaBlock, NeededCheck, Output, Root, State, Value,
};

/// The rules of Algorithm 1 that produce outputs.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Rule {
    /// L30-36 (tex:52-58)
    Disseminate,
    /// A decode that another rule waits for. L25, L52, L60, L64 (tex:45, 80, 88, 94)
    Decode,
    /// L39-46 (tex:65-72)
    Vote,
    /// L47-58 (tex:75-86)
    PathVote,
    /// L59-62 (tex:87-90)
    Speculate,
    /// L66-70 (tex:98-102)
    Adopt,
    /// L65, L73, L75, L77 (tex:95, 107, 111, 113)
    Finalize,
    /// The broadcast on the same lines as `Finalize`.
    Announce,
    /// L76-77 (tex:112-113)
    Halt,
}

/// What a rule demands, with every permitted choice.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Due {
    Disseminate {
        lane: Lane,
        root: Root,
    },
    /// Decode at least one of these roots.
    Decode(NeededCheck),
    Vote(Vec<Value>),
    /// One entry of each set.
    PathVote(Vec<BTreeSet<Entry>>),
    Speculate(MetaBlock),
    /// One value of each set.
    FallbackInput(Vec<BTreeSet<Value>>),
    /// One of these; they are all equal unless agreement is violated.
    Finalize(BTreeSet<MetaBlock>),
    Announce(MetaBlock),
    Halt,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Obligation {
    pub rule: Rule,
    /// Dissemination before D-Δ, a vote before D, or a path vote before D+Δ: Alg. 1 demands
    /// these, but section 2 makes voting early a choice, so a caller may relax them.
    pub early: bool,
    pub due: Due,
}

/// Why an output is not permitted.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Reason {
    NotParticipating,
    Halted,
    /// "A handler runs to completion before the next one starts": this is still due.
    HandlerOpen(Due),
    /// The rule runs once and has run.
    AlreadyDone(Rule),
    /// The guard of the rule does not hold.
    NotEnabled(Rule),
    /// The rule may fire, but with another value; these are the permitted ones.
    WrongValue(Due),
    /// The rule needs the result of a decode that is not known.
    NeedsDecode(Vec<NeededCheck>),
}

impl Due {
    pub fn rule(&self) -> Rule {
        match self {
            Due::Disseminate { .. } => Rule::Disseminate,
            Due::Decode(_) => Rule::Decode,
            Due::Vote(_) => Rule::Vote,
            Due::PathVote(_) => Rule::PathVote,
            Due::Speculate(_) => Rule::Speculate,
            Due::FallbackInput(_) => Rule::Adopt,
            Due::Finalize(_) => Rule::Finalize,
            Due::Announce(_) => Rule::Announce,
            Due::Halt => Rule::Halt,
        }
    }

    /// One output that meets the demand; `choose(k)` returns an index below `k`.
    pub fn pick(&self, choose: &mut dyn FnMut(usize) -> usize) -> Output {
        match self {
            Due::Disseminate { lane, root } => Output::Da(DaCall::Disseminate {
                lane: *lane,
                root: *root,
            }),
            Due::Decode(NeededCheck { lane, any_of }) => Output::Da(DaCall::Decode {
                lane: *lane,
                root: pick_one(any_of, choose),
            }),
            Due::Vote(values) => Output::Broadcast(vote_message(values)),
            Due::PathVote(lanes) => {
                let entries: Vec<_> = lanes.iter().map(|set| pick_one(set, choose)).collect();
                Output::Broadcast(path_vote_message(&entries))
            }
            Due::Speculate(x) => Output::Speculate(x.clone()),
            Due::FallbackInput(lanes) => {
                Output::FallbackInput(lanes.iter().map(|set| pick_one(set, choose)).collect())
            }
            Due::Finalize(blocks) => Output::Finalize(pick_one(blocks, choose)),
            Due::Announce(x) => Output::Broadcast(Message::Finalized(x.clone())),
            Due::Halt => Output::Halt,
        }
    }

    /// Every output that meets the demand; exponential in the number of lanes.
    pub fn outputs(&self) -> Vec<Output> {
        let mut outputs = Vec::new();
        // Runs `pick` under an odometer over the choices it asks for.
        let mut digits: Vec<(usize, usize)> = Vec::new();
        loop {
            let mut position = 0;
            outputs.push(self.pick(&mut |bound| {
                if position == digits.len() {
                    digits.push((0, bound));
                }
                position += 1;
                digits[position - 1].0
            }));
            while digits
                .last()
                .is_some_and(|(digit, bound)| digit + 1 == *bound)
            {
                digits.pop();
            }
            match digits.last_mut() {
                Some((digit, _)) => *digit += 1,
                None => return outputs,
            }
        }
    }
}

fn pick_one<T: Clone>(set: &BTreeSet<T>, choose: &mut dyn FnMut(usize) -> usize) -> T {
    set.iter()
        .nth(choose(set.len()))
        .expect("a choice below the bound")
        .clone()
}

/// L42-46 (tex:68-72): the vote with one entry per lane and the chunk of each root.
pub fn vote_message(values: &[Value]) -> Message {
    let entries: BTreeMap<_, _> = values.iter().copied().enumerate().collect();
    let chunk = |(lane, value): (&Lane, &Value)| match value {
        Value::Root(root) => Some((*lane, *root)),
        Value::Bot => None,
    };
    let chunks = entries.iter().filter_map(chunk).collect();
    Message::Vote { entries, chunks }
}

/// L56-58 (tex:84-86)
pub fn path_vote_message(entries: &[Entry]) -> Message {
    Message::PathVote {
        entries: entries.iter().copied().enumerate().collect(),
    }
}

/// The rest of a handler that has begun and not finished.
fn open_handler(state: &State) -> Option<Due> {
    match (&state.finalized, &state.finalized_sent) {
        (Some(x), None) => return Some(Due::Announce(x.clone())),
        (None, Some(x)) => return Some(Due::Finalize(BTreeSet::from([x.clone()]))),
        _ => {}
    }
    match state.rule_speculate() {
        Guard::On(x) => Some(Due::Speculate(x)),
        _ => None,
    }
}

/// Is `output` permitted by some rule in the present state?
pub fn allows(state: &State, output: &Output) -> Result<(), Reason> {
    if !state.participating {
        return Err(Reason::NotParticipating);
    }
    if state.halted {
        return Err(Reason::Halted);
    }
    if let Some(due) = open_handler(state) {
        let finishes = due.outputs().contains(output);
        return if finishes {
            Ok(())
        } else {
            Err(Reason::HandlerOpen(due))
        };
    }
    match output {
        Output::Da(DaCall::Disseminate { lane, root }) => {
            if state.disseminated.contains(lane) {
                return Err(Reason::AlreadyDone(Rule::Disseminate));
            }
            match state.rule_disseminate().get(lane) {
                None => Err(Reason::NotEnabled(Rule::Disseminate)),
                Some(due) if due != root => Err(Reason::WrongValue(Due::Disseminate {
                    lane: *lane,
                    root: *due,
                })),
                Some(_) => Ok(()),
            }
        }
        // Decoding is a local computation: permitted as soon as f+1 chunks are there.
        Output::Da(DaCall::Decode { lane, root }) => {
            if state.decodes_called.contains(&(*lane, *root)) {
                Err(Reason::AlreadyDone(Rule::Decode))
            } else if state.is_corroborated(*lane, Value::Root(*root)) {
                Ok(())
            } else {
                Err(Reason::NotEnabled(Rule::Decode))
            }
        }
        Output::Broadcast(message @ Message::Vote { .. }) => {
            if state.vote_sent.is_some() {
                return Err(Reason::AlreadyDone(Rule::Vote));
            }
            match state.rule_vote() {
                None => Err(Reason::NotEnabled(Rule::Vote)),
                Some(values) if vote_message(&values) == *message => Ok(()),
                Some(values) => Err(Reason::WrongValue(Due::Vote(values))),
            }
        }
        Output::Broadcast(Message::PathVote { entries }) => {
            if state.path_vote_sent.is_some() {
                return Err(Reason::AlreadyDone(Rule::PathVote));
            }
            let choices = enabled(state.rule_path_vote(), Rule::PathVote)?;
            let covers = entries.len() == choices.len();
            let permitted = |(lane, set): (Lane, &BTreeSet<Entry>)| {
                entries.get(&lane).is_some_and(|entry| set.contains(entry))
            };
            if covers && choices.iter().enumerate().all(permitted) {
                Ok(())
            } else {
                Err(Reason::WrongValue(Due::PathVote(choices)))
            }
        }
        // The rest of the path-vote handler, reached only while its decode is out.
        Output::Speculate(_) => {
            if state.speculated.is_some() {
                return Err(Reason::AlreadyDone(Rule::Speculate));
            }
            enabled(state.rule_speculate(), Rule::Speculate).map(|_| ())
        }
        Output::FallbackInput(block) => {
            if state.adopted.is_some() {
                return Err(Reason::AlreadyDone(Rule::Adopt));
            }
            let choices = enabled(state.rule_adopt(), Rule::Adopt)?;
            let covers = block.len() == choices.len();
            if covers
                && block
                    .iter()
                    .zip(&choices)
                    .all(|(value, set)| set.contains(value))
            {
                Ok(())
            } else {
                Err(Reason::WrongValue(Due::FallbackInput(choices)))
            }
        }
        // One handler does both; the order of the two within it is not observable.
        Output::Finalize(x) | Output::Broadcast(Message::Finalized(x)) => {
            if state.finalized.is_some() {
                return Err(Reason::AlreadyDone(Rule::Finalize));
            }
            let blocks = state.finalizable();
            if blocks.contains(x) {
                Ok(())
            } else if !blocks.is_empty() {
                Err(Reason::WrongValue(Due::Finalize(blocks)))
            } else {
                enabled(state.rule_fast_path(), Rule::Finalize).map(|_| ())
            }
        }
        Output::Halt => match state.rule_halt() {
            None => Err(Reason::NotEnabled(Rule::Halt)),
            Some(x) if state.finalized.is_none() => {
                Err(Reason::HandlerOpen(Due::Finalize(BTreeSet::from([x]))))
            }
            Some(_) => Ok(()),
        },
    }
}

fn enabled<T>(guard: Guard<T>, rule: Rule) -> Result<T, Reason> {
    match guard {
        Guard::Off => Err(Reason::NotEnabled(rule)),
        Guard::Needs(checks) => Err(Reason::NeedsDecode(checks)),
        Guard::On(choices) => Ok(choices),
    }
}

/// Everything a correct validator must do now, in any order; an open handler is returned
/// alone. Ask again after each `follow`: one output can enable or cancel others.
pub fn overdue(state: &State) -> Vec<Obligation> {
    if !state.participating || state.halted {
        return Vec::new();
    }
    let obligation = |early, due: Due| Obligation {
        rule: due.rule(),
        early,
        due,
    };
    if let Some(due) = open_handler(state) {
        return vec![obligation(false, due)];
    }
    let mut due = Vec::new();
    let mut needed: Vec<NeededCheck> = Vec::new();
    for (lane, root) in state.rule_disseminate() {
        let early = state.now + state.cfg.delta < state.cfg.deadline;
        due.push(obligation(early, Due::Disseminate { lane, root }));
    }
    if let Some(values) = state.rule_vote() {
        due.push(obligation(
            state.now < state.cfg.deadline,
            Due::Vote(values),
        ));
    }
    match state.rule_path_vote() {
        Guard::Off => {}
        Guard::Needs(checks) => needed.extend(checks),
        Guard::On(entries) => {
            due.push(obligation(
                !state.path_vote_due_by_time(),
                Due::PathVote(entries),
            ));
        }
    }
    if let Guard::Needs(checks) = state.rule_speculate() {
        needed.extend(checks);
    }
    match state.rule_adopt() {
        Guard::Off => {}
        Guard::Needs(checks) => needed.extend(checks),
        Guard::On(values) => due.push(obligation(false, Due::FallbackInput(values))),
    }
    let blocks = state.finalizable();
    if !blocks.is_empty() {
        due.push(obligation(false, Due::Finalize(blocks)));
    } else if let Guard::Needs(checks) = state.rule_fast_path() {
        needed.extend(checks);
    }
    if state.finalized.is_some() && state.rule_halt().is_some() {
        due.push(obligation(false, Due::Halt));
    }
    // A decode already called is the data-availability layer's to answer.
    let called = |c: &NeededCheck| {
        c.any_of
            .iter()
            .any(|root| state.decodes_called.contains(&(c.lane, *root)))
    };
    for (i, check) in needed.iter().enumerate() {
        if !called(check) && !needed[..i].contains(check) {
            due.push(obligation(false, Due::Decode(check.clone())));
        }
    }
    due
}

impl State {
    /// Record an output the validator made, without judging it; see [`allows`].
    pub fn follow(&mut self, output: &Output) {
        match output {
            Output::Da(DaCall::Disseminate { lane, .. }) => {
                self.disseminated.insert(*lane);
            }
            Output::Da(DaCall::Decode { lane, root }) => {
                self.decodes_called.insert((*lane, *root));
            }
            Output::Broadcast(Message::Vote { entries, .. }) => {
                self.vote_sent = Some(entries.values().copied().collect());
            }
            Output::Broadcast(Message::PathVote { entries }) => {
                self.path_vote_sent = Some(entries.values().copied().collect());
            }
            Output::Broadcast(Message::Finalized(x)) => self.finalized_sent = Some(x.clone()),
            Output::Speculate(x) => self.speculated = Some(x.clone()),
            Output::FallbackInput(x) => self.adopted = Some(x.clone()),
            Output::Finalize(x) => self.finalized = Some(x.clone()),
            Output::Halt => self.halted = true,
        }
    }
}
