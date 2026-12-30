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

//! `QuantumChorus` in lockstep with [`reference`](super::reference), a model
//! written from the paper alone: one instance of each on the same inputs. The
//! paper leaves choices open, so every output of ours must be permitted, and
//! nothing that the paper demands may be missing.
//!
//! Coda itself is trusted here, and has such a test in its own crate. One more
//! instance of it for each lane gets what ours has to pass on: it checks what
//! the slot sends and stores of Coda, and its decision goes to the reference.
//!
//! The comparison cannot see:
//! - dissemination, and lanes without a proposer or with more than 8 proposals;
//! - the envelope of a sent message: its slot, signature, recipients, repeats;
//! - of the pins, more than that a root with f+1 votes is pinned at its voters
//!   once a rule waits for it, and what DA is told with `Halt`;
//! - messages of other slots, and those before the slot opens;
//! - received Coda messages of a view past 1, or a PROPOSAL of any view: the
//!   generator makes only the others, of views 0 and 1;
//! - whether the record is written before what it covers is sent.

use std::{
    any::Any,
    collections::{BTreeMap, BTreeSet},
    fmt::Debug,
    iter,
    ops::Range,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, OnceLock},
};

use monad_mcp_common::{
    spec::ProposalHeader as _,
    stub::{KeyPair, NodeCredential},
};
use monad_pq_api::{ProposalDAEvent, SignedProposalHeader, TimestampDelta};
use monad_pq_coda::{Coda, CodaConfig, CodaMessage, CodaOutput, Exact, Quorums, Step, VotePool};
use monad_pq_test_util::epoch_with_stakes;

use super::{
    super::test_util::{decoded, invalid, proposal_header},
    reference::{
        Config, DaCall, DaEvent, Entry as ModelEntry, FallbackValue, Guard, Ignored,
        Input as ModelInput, Message, MetaBlock, NeededCheck, Output, Root, State, Value,
        oracle::{Due, Reason, allows, overdue, path_vote_message, vote_message},
    },
    *,
};

const SLOT: Slot = Slot(3);

// ms
const D: u64 = 1000;
const DELTA: u64 = 100;

const VARIANTS: u8 = 3;

// one more than any case has, for vectors that are too long
const NAMED_LANES: usize = 4;

// a proposal of a lane by its variant, or ⊥
type Name = Option<u8>;

fn at(millis: u64) -> Timestamp {
    Timestamp::from_millis(millis)
}

fn header(lane: usize, variant: u8) -> &'static SignedProposalHeader {
    static HEADERS: OnceLock<Vec<SignedProposalHeader>> = OnceLock::new();
    let headers = HEADERS.get_or_init(|| {
        let of_lane = |lane| (0..VARIANTS).map(move |v| proposal_header(SLOT.get(), lane, v));
        (0..NAMED_LANES as u8).flat_map(of_lane).collect()
    });
    &headers[lane * usize::from(VARIANTS) + usize::from(variant)]
}

fn entry(lane: usize, name: Name) -> Entry {
    Entry::from(name.map(|variant| header(lane, variant).pid()))
}

fn lanes<T, U>(values: &[T], convert: impl Fn(usize, &T) -> U) -> Lanes<U> {
    let values = values.iter().enumerate();
    let values = values.map(|(lane, value)| convert(lane, value)).collect();
    Lanes::from_vec(values).expect("few lanes")
}

fn metablock(names: &[Name]) -> Metablock {
    lanes(names, |lane, name| entry(lane, *name))
}

fn root(pid: ProposalId) -> Root {
    Root(*pid.as_bytes())
}

fn value(entry: &Entry) -> Value {
    entry.pid().map_or(Value::Bot, |pid| Value::Root(root(pid)))
}

fn values(metablock: &Metablock) -> MetaBlock {
    metablock.iter().map(value).collect()
}

fn path_entry(entry: &PathEntry) -> ModelEntry {
    match entry {
        PathEntry::Fast(entry) => ModelEntry::Fast(value(entry)),
        PathEntry::Fallback(entry) => ModelEntry::Fallback(value(entry)),
    }
}

fn path_entries(entries: &Lanes<PathEntry>) -> Vec<ModelEntry> {
    entries.iter().map(path_entry).collect()
}

fn fallback_value(choice: &Choice<Entry>) -> FallbackValue {
    match choice {
        Choice::Value(entry) => FallbackValue::Value(value(entry)),
        Choice::Empty => FallbackValue::Empty,
    }
}

// None for a message that Algorithm 1 does not have
fn model_message(message: &CadenceWireMsg) -> Option<Message> {
    match message {
        CadenceWireMsg::Vote { entries, .. } => Some(vote_message(&values(entries))),
        CadenceWireMsg::PathVote { entries, .. } => Some(path_vote_message(&path_entries(entries))),
        CadenceWireMsg::Finalized { metablock, .. } => Some(Message::Finalized(values(metablock))),
        CadenceWireMsg::Coda { .. } | CadenceWireMsg::Window { .. } => None,
    }
}

// What a validator says.
#[derive(Clone, PartialEq, Debug)]
enum Say {
    Vote(Vec<Name>),
    // whether the entry is fast, and its value
    PathVote(Vec<(bool, Name)>),
    Finalized(Vec<Name>),
    // None for a lane without a message
    Coda(Step, u64, Vec<Option<Choice<Name>>>),
}

impl Say {
    fn wire(&self, signer: usize) -> CadenceWireMsg {
        let (slot, key) = (SLOT, KeyPair::dummy(signer as u64));
        match self {
            Self::Vote(names) => CadenceWireMsg::signed_vote(slot, metablock(names), &key),
            Self::PathVote(entries) => {
                let entries = lanes(entries, |lane, (is_fast, name)| match is_fast {
                    true => PathEntry::Fast(entry(lane, *name)),
                    false => PathEntry::Fallback(entry(lane, *name)),
                });
                CadenceWireMsg::signed_path_vote(slot, entries, &key)
            }
            Self::Finalized(names) => {
                let metablock = metablock(names);
                CadenceWireMsg::Finalized { slot, metablock }
            }
            Self::Coda(step, view, names) => {
                let (step, view) = (*step, *view);
                let messages = names.iter().enumerate().filter_map(|(lane, name)| {
                    let value = match name.as_ref()? {
                        Choice::Value(name) => Choice::Value(entry(lane, *name)),
                        Choice::Empty => Choice::Empty,
                    };
                    let message = CodaMessage { step, view, value };
                    let lane = Lane::new_unchecked(lane as u8);
                    Some(LaneMessage { lane, message })
                });
                let messages = messages.collect();
                CadenceWireMsg::Coda { slot, messages }
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Report {
    Header,
    OwnChunk,
    // whether the encoding is valid
    Resolved(bool),
}

#[derive(Clone, PartialEq, Debug)]
enum Input {
    // of DA about a variant of a lane
    Da(usize, u8, Report),
    Hear(usize, Say),
    // signed by another validator
    Forged(usize, Say),
    // every wake that is due fires
    Wake,
    // what others said is lost, and what DA reported
    Crash,
}

#[derive(Clone, Debug)]
struct Event {
    // ms
    at: u64,
    input: Input,
}

type Coverage = BTreeMap<&'static str, u64>;

// The reference, and the known differences as changes of its state from
// outside. Each has a method or an arm and a count of its own.
struct Model {
    state: State,
    // the parts of a chunk that DA reported
    headers: BTreeSet<(usize, u8)>,
    own_chunks: BTreeSet<(usize, u8)>,
    pins: BTreeMap<(usize, Root), ValidatorSet>,
    // what a restart has to repeat
    replays: Vec<Output>,
    has_crashed: bool,
    coverage: Coverage,
}

impl Model {
    fn new(case: &Case) -> Self {
        let config = Config {
            stakes: case.stakes.iter().map(|stake| (*stake).into()).collect(),
            proposers: (0..case.num_lanes).collect(),
            deadline: D,
            delta: DELTA,
        };
        let mut model = Self {
            state: State::new(Arc::new(config), case.me),
            headers: BTreeSet::new(),
            own_chunks: BTreeSet::new(),
            pins: BTreeMap::new(),
            replays: Vec::new(),
            has_crashed: false,
            coverage: Coverage::new(),
        };
        // dissemination is not the slot's
        let proposals = BTreeMap::new();
        model.receive(ModelInput::Start { proposals });
        model
    }

    fn count(&mut self, what: &'static str) {
        *self.coverage.entry(what).or_insert(0) += 1;
    }

    // `compare` sees what it ignored
    fn receive(&mut self, input: ModelInput) {
        let _ = self.state.receive(input);
    }

    // P-no-chunks: a chunk of the paper is the header and the own chunks, and
    // the decoded proposal gives the own chunks too.
    fn learn(&mut self, lane: usize, variant: u8, report: Report) {
        let root = root(header(lane, variant).pid());
        let of_lane = |event| ModelInput::Da { lane, event };
        match report {
            Report::Header => self.headers.insert((lane, variant)),
            Report::OwnChunk | Report::Resolved(true) => self.own_chunks.insert((lane, variant)),
            Report::Resolved(false) => false,
        };
        let known = self.state.chunks.len();
        if self.headers.contains(&(lane, variant)) && self.own_chunks.contains(&(lane, variant)) {
            self.receive(of_lane(DaEvent::Chunk { root }));
        }
        if let Report::Resolved(matches) = report {
            self.receive(of_lane(DaEvent::Reencoded { root, matches }));
            if self.state.chunks.len() > known {
                self.count("tolerated: a decoded proposal stands for the own chunk");
            }
        }
    }

    fn hear(&mut self, from: usize, said: &Say) {
        let State { cfg, votes, .. } = &self.state;
        let num_lanes = cfg.proposers.len();
        let is_sent = match said {
            Say::Vote(_) => votes.contains_key(&from),
            Say::PathVote(_) => self.state.path_votes.contains_key(&from),
            Say::Finalized(_) | Say::Coda(..) => self.state.finalized_msgs.contains_key(&from),
        };
        let dropped = match said {
            // P-self-direct: ours never takes an own message from the network,
            // and before the own one is sent it can only be forged
            _ if from == self.state.me && !is_sent => {
                Some("tolerated: a message under the own id is dropped")
            }
            // our reading of tex:30: an entry for no proposer is malformed
            Say::Vote(names) if names.len() > num_lanes => {
                let is_first = from < cfg.stakes.len() && !votes.contains_key(&from);
                is_first.then_some("tolerated: a vote with a superfluous lane is dropped")
            }
            // our reading of tex:31: a path vote covers exactly the proposers
            Say::PathVote(entries) if entries.len() != num_lanes => {
                Some("tolerated: a path vote for other lanes is dropped")
            }
            _ => None,
        };
        if let Some(why) = dropped {
            self.count(why);
        } else if let Some(message) = model_message(&said.wire(from)) {
            self.receive(ModelInput::Message { from, message });
        }
    }

    // P-persist-received, F-recover-replay: a crash loses what others said and
    // what DA reported, and the restart repeats the own messages.
    fn forget(&mut self) {
        self.count(match &self.state {
            state if state.halted => "restart after the halt",
            state if state.finalized.is_some() => "restart after finalizing",
            state if state.adopted.is_some() => "restart after the adoption",
            state if state.path_vote_sent.is_some() => "restart after the path vote",
            state if state.vote_sent.is_some() => "restart after the vote",
            _ => "restart before the vote",
        });
        if self.state.vote_sent.is_none() && !self.state.chunks.is_empty() {
            self.count("tolerated: a crash lost a chunk before the vote");
        }
        let state = &mut self.state;
        // a halted node owes the others only its Finalized
        let (vote, path_vote) = match state.halted {
            true => (None, None),
            false => (
                state.vote_sent.as_deref().map(vote_message),
                state.path_vote_sent.as_deref().map(path_vote_message),
            ),
        };
        let finalized = state.finalized.clone();
        let messages = [vote, path_vote, finalized.clone().map(Message::Finalized)];
        let messages = messages.into_iter().flatten().map(Output::Broadcast);
        let halt = state.halted.then_some(Output::Halt);
        let decisions = finalized.map(Output::Finalize).into_iter().chain(halt);
        self.replays = messages.chain(decisions).collect();

        state.votes.retain(|from, _| *from == state.me);
        state.path_votes.retain(|from, _| *from == state.me);
        state.finalized_msgs.retain(|from, _| *from == state.me);
        state.chunks.clear();
        state.reencoded.clear();
        state.decodes_called.clear();
        state.speculated = None;
        self.has_crashed = true;
        self.headers.clear();
        self.own_chunks.clear();
        self.pins.clear();
    }

    // Coda is the fallback consensus of the paper.
    fn fallback_decides(&mut self, output: Vec<FallbackValue>) {
        if self.state.fallback_output.is_some() || self.state.halted {
            return;
        }
        if output.contains(&FallbackValue::Empty) {
            self.count("the fallback decides EMPTY");
        }
        let input = ModelInput::FallbackOutput(output.clone());
        if self.state.receive(input) == Err(Ignored::FallbackNotStarted) {
            // P-coda-before-start: tex:105 has no such guard
            self.count("tolerated: the fallback decides before the own input");
            self.state.fallback_output = Some(output);
        }
    }

    fn perform(&mut self, output: Output) -> Result<(), String> {
        if let Some(position) = self.replays.iter().position(|replay| *replay == output) {
            self.replays.remove(position);
            return Ok(());
        }
        let verdict = match (allows(&self.state, &output), &output) {
            (Err(Reason::NeedsDecode(checks)), Output::Broadcast(Message::PathVote { .. })) => {
                self.gives_up_on_unresolved_roots(&output, checks)
            }
            (Err(Reason::NeedsDecode(_)), Output::FallbackInput(_)) => {
                self.does_not_accept_unresolved_roots(&output)
            }
            (Err(Reason::HandlerOpen(due)), Output::Broadcast(Message::Vote { .. })) => {
                self.votes_before_a_late_speculation(&output, due)
            }
            (verdict, _) => verdict,
        };
        verdict.map_err(|reason| format!("{output:?} is not permitted: {reason:?}"))?;
        self.cover(&output);
        self.state.follow(&output);
        if let Output::Broadcast(message) = output {
            // P-self-direct: an own message counts when it is sent
            let from = self.state.me;
            self.receive(ModelInput::Message { from, message });
        }
        Ok(())
    }

    // P-fallback-wait: from D + 2Δ on a path vote names ⊥ for a root that DA
    // did not resolve.
    fn gives_up_on_unresolved_roots(
        &mut self,
        output: &Output,
        checks: Vec<NeededCheck>,
    ) -> Result<(), Reason> {
        if self.state.now < D + 2 * DELTA {
            return Err(Reason::NeedsDecode(checks));
        }
        let mut assumed = self.state.clone();
        for NeededCheck { lane, any_of } in checks {
            let unresolved = any_of.into_iter().map(|root| ((lane, root), false));
            assumed.reencoded.extend(unresolved);
        }
        self.count("tolerated: a path vote gives up on an unresolved root");
        allows(&assumed, output)
    }

    // "no data deadline" of tasks/pq-core-rewrite.md: a fast entry for an
    // unresolved root is not accepted yet, and other clean sets are read.
    fn does_not_accept_unresolved_roots(&mut self, output: &Output) -> Result<(), Reason> {
        self.count("tolerated: adopts from a clean set without the unresolved root");
        allows(&self.without_unresolved_entries(), output)
    }

    fn without_unresolved_entries(&self) -> State {
        let mut accepting = self.state.clone();
        let reencoded = &accepting.reencoded;
        for entries in accepting.path_votes.values_mut() {
            entries.retain(|lane, entry| match entry {
                ModelEntry::Fast(Value::Root(root)) => reencoded.contains_key(&(*lane, *root)),
                _ => true,
            });
        }
        accepting
    }

    // P-speculate-wait: the speculation is the end of the path-vote handler,
    // and DA's verdict that it waited for can enable the own vote as well.
    fn votes_before_a_late_speculation(&mut self, vote: &Output, due: Due) -> Result<(), Reason> {
        let Due::Speculate(x) = due else {
            return Err(Reason::HandlerOpen(due));
        };
        let mut speculated = self.state.clone();
        speculated.speculated = Some(x);
        self.count("tolerated: the own vote goes before a late speculation");
        allows(&speculated, vote)
    }

    fn is_corroborated(&self, lane: usize, root: Root) -> bool {
        self.state.is_corroborated(lane, Value::Root(root))
    }

    fn pin(&mut self, lane: usize, root: Root, holders: ValidatorSet) -> Result<(), String> {
        self.pins.insert((lane, root), holders);
        // F-pin: the own root at the vote, and a finalized root
        let names_it = |block: &MetaBlock| block[lane] == Value::Root(root);
        let is_own = self.state.vote_sent.as_ref().is_some_and(names_it)
            || self.state.finalized_sent.as_ref().is_some_and(names_it);
        match self.is_corroborated(lane, root) {
            true => {}
            false if is_own => {
                self.count("tolerated: a root is pinned before f+1 votes name it");
            }
            false => return Err(format!("pinned for no reason: {root:?} on lane {lane}")),
        }
        Ok(())
    }

    // A pin is the decode of the paper once f+1 votes name the root. DA must
    // know everyone who voted for it, as the paper takes the chunks of all.
    fn decode_pinned(&mut self) -> Result<(), String> {
        for ((lane, root), holders) in self.pins.clone() {
            if self.state.halted || !self.is_corroborated(lane, root) {
                continue;
            }
            let decode = DaCall::Decode { lane, root };
            self.state.follow(&Output::Da(decode));
            let mut voters = self.state.voters(lane, Value::Root(root));
            voters.remove(&self.state.me);
            let is_holder = |voter: &usize| holders.contains(ValidatorIndex::new_unchecked(*voter));
            let is_resolved = self.state.reencoded.contains_key(&(lane, root));
            if !is_resolved && !voters.iter().all(is_holder) {
                return Err(format!(
                    "pinned at too few: {root:?} at {holders:?} of {voters:?}"
                ));
            }
        }
        Ok(())
    }

    // Voting early is a choice of the paper and a decision of ours, so an
    // early obligation counts as well.
    fn check_overdue(&mut self) -> Result<(), String> {
        for obligation in overdue(&self.state) {
            let (rule, due) = (obligation.rule, &obligation.due);
            let why = self.leaves_open(due);
            self.count(why.ok_or_else(|| format!("overdue {rule:?}: {due:?}"))?);
        }
        self.check_overdue_without_da()
    }

    // The paper decodes at once and has no such duty. Ours waits for DA, but
    // not beyond what the two deviations on unresolved roots allow.
    fn check_overdue_without_da(&self) -> Result<(), String> {
        if self.state.now >= D + 2 * DELTA
            && let Guard::Needs(checks) = self.state.rule_path_vote()
        {
            return Err(format!("overdue PathVote: gives up on {checks:?}"));
        }
        if let Guard::Needs(checks) = self.state.rule_adopt()
            && let Guard::On(values) = self.without_unresolved_entries().rule_adopt()
        {
            return Err(format!("overdue Adopt: {values:?} without {checks:?}"));
        }
        Ok(())
    }

    fn leaves_open(&self, due: &Due) -> Option<&'static str> {
        let state = &self.state;
        match due {
            Due::PathVote(entries) if self.waits_for_a_rival(entries) => {
                Some("tolerated: a path vote waits for the rival of an invalid root")
            }
            // F-pin: a pull must not bring what the vote is on
            Due::Decode(_) if state.vote_sent.is_none() => {
                Some("tolerated: no pin before the own vote")
            }
            Due::Decode(NeededCheck { lane, any_of }) if self.has_crashed => {
                let mut roots = any_of.iter();
                let is_named = roots.any(|root| self.is_corroborated(*lane, *root));
                (!is_named).then_some("tolerated: a crash lost the votes behind a speculation")
            }
            // only with more than f faulty validators
            Due::Halt if state.rule_halt() != state.finalized => {
                Some("tolerated: no halt on 2f+1 for another value than the own")
            }
            _ => None,
        }
    }

    // P-tie, P-fallback-wait: "some Merkle root" of tex:79 is one that DA did
    // not resolve yet, though another with f+1 votes is known to be invalid.
    fn waits_for_a_rival(&self, entries: &[BTreeSet<ModelEntry>]) -> bool {
        let state = &self.state;
        let given_up = BTreeSet::from([ModelEntry::Fallback(Value::Bot)]);
        let is_open = |lane: usize, value: Value| {
            matches!(value, Value::Root(root) if self.is_corroborated(lane, root)
                && !state.reencoded.contains_key(&(lane, root)))
        };
        let mut lanes = entries.iter().enumerate();
        state.now < D + 2 * DELTA
            && lanes.any(|(lane, choices)| {
                let mut votes = state.votes.values();
                *choices == given_up && votes.any(|vote| is_open(lane, vote[lane]))
            })
    }

    // what is new about a permitted output
    fn cover(&mut self, output: &Output) {
        let (now, state) = (self.state.now, &self.state);
        let what = match output {
            Output::Broadcast(Message::Vote { .. }) if now < D => vec!["early vote"],
            Output::Broadcast(Message::Vote { .. }) => vec!["vote"],
            Output::Broadcast(Message::PathVote { entries }) => {
                let early = (now < D + DELTA).then_some("early path vote");
                let entries = entries.values().map(|entry| match entry {
                    ModelEntry::Fast(Value::Root(_)) => "fast entry for a root",
                    ModelEntry::Fast(Value::Bot) => "fast entry for ⊥",
                    ModelEntry::Fallback(Value::Root(_)) => "fallback entry for a root",
                    ModelEntry::Fallback(Value::Bot) => "fallback entry for ⊥",
                });
                entries.chain(early).collect()
            }
            Output::Speculate(_) => vec!["speculation"],
            Output::FallbackInput(adopted) => {
                let is_invalid = |lane: usize, entry: &ModelEntry| {
                    matches!(entry, ModelEntry::Fast(Value::Root(root))
                        if state.reencoded.get(&(lane, *root)) == Some(&false))
                };
                let adopted = adopted.iter().enumerate();
                let adopted = adopted.map(|(lane, value)| {
                    let accepted = state.accepted(lane);
                    match value {
                        Value::Root(_) => "adopts a root",
                        _ if accepted.values().any(|entry| is_invalid(lane, entry)) => {
                            "adopts ⊥ after a fast entry for an invalid root"
                        }
                        _ => "adopts ⊥",
                    }
                });
                adopted.collect()
            }
            Output::Finalize(x) if state.speculated.as_ref().is_some_and(|y| y != x) => {
                vec!["a speculation is reversed"]
            }
            Output::Halt if state.vote_sent.is_none() => vec!["halt before the vote"],
            Output::Halt if state.path_vote_sent.is_none() => vec!["halt before the path vote"],
            Output::Halt => vec!["halt"],
            _ => vec![],
        };
        what.into_iter().for_each(|what| self.count(what));
    }
}

struct Lockstep<'a> {
    case: &'a Case,
    ours: QuantumChorus,
    // the last record written
    stored: SlotPersist,
    // None is the deadline, which the runtime schedules
    wakes: Vec<(Timestamp, Option<ChorusTimer>)>,
    // every metablock that somebody finalized
    announced: Vec<Metablock>,
    model: Model,
    // the Coda of every lane once more, with what ours has to pass on
    codas: Vec<Coda<Exact<Entry>>>,
    // of ours in the running call
    sent_by_coda: Vec<LaneMessage>,
}

impl<'a> Lockstep<'a> {
    fn new(case: &'a Case) -> Self {
        Self {
            case,
            ours: QuantumChorus::new(case.context(), at(D)),
            stored: SlotPersist::default(),
            wakes: vec![(at(D), None)],
            announced: Vec::new(),
            model: Model::new(case),
            codas: (0..case.num_lanes)
                .map(|_| Coda::new(case.coda_config()))
                .collect(),
            sent_by_coda: Vec::new(),
        }
    }

    // a panic is a mismatch too, so that its events are reduced and shown
    fn step(&mut self, event: &Event) -> Result<(), String> {
        let applied = catch_unwind(AssertUnwindSafe(|| self.apply(event)));
        applied.unwrap_or_else(|panic| Err(format!("a panic: {}", panic_message(&*panic))))
    }

    fn next_wake(&self, now: u64) -> Option<usize> {
        self.wakes.iter().position(|(due, _)| *due <= at(now))
    }

    // An error is a mismatch. Ours reads the time in every call, so the clock
    // goes first; what is due waits in `judge` for the wakes of the instant.
    fn apply(&mut self, event: &Event) -> Result<(), String> {
        let now = event.at;
        self.model.receive(ModelInput::Clock(now));
        match &event.input {
            Input::Da(lane, variant, report) => {
                let header = header(*lane, *variant).clone();
                let event = match report {
                    Report::OwnChunk => ProposalDAEvent::ObligationFulfilled(header.pid()),
                    Report::Resolved(true) => decoded(header.pid()),
                    Report::Resolved(false) => invalid(header.pid()),
                    Report::Header => ProposalDAEvent::HeaderReceived(header),
                };
                let j = Lane::new_unchecked(*lane as u8);
                let event = ChorusDAEvent { j, event };
                self.ours.handle_input(at(now), event);
                self.model.learn(*lane, *variant, *report);
            }
            Input::Hear(from, said) => {
                if let Say::Finalized(names) = said {
                    self.announced.push(metablock(names));
                }
                let message = said.wire(*from);
                if let CadenceWireMsg::Coda { messages, .. } = &message {
                    self.tell_codas(now, *from, messages);
                }
                self.tell(now, *from, message);
                self.model.hear(*from, said);
            }
            Input::Forged(from, said) => self.tell(now, *from, said.wire(from + 1)),
            Input::Wake => {
                while let Some(next) = self.next_wake(now) {
                    let timer = self.wakes.remove(next).1;
                    match timer {
                        None => self.ours.handle_deadline(at(now)),
                        Some(timer) => self.ours.handle_timer(at(now), timer),
                    }
                    if timer == Some(ChorusTimer::Coda) && !self.model.state.halted {
                        let codas = self.codas.iter_mut();
                        codas.for_each(|coda| coda.handle_due(at(now)));
                    }
                    self.judge(now)?;
                }
            }
            Input::Crash => {
                let record = self.stored.clone();
                self.wakes = vec![(at(D), None)];
                self.ours = QuantumChorus::recover(self.case.context(), at(D), record);
                self.model.forget();
                let halted = self.model.state.halted;
                for coda in &mut self.codas {
                    let record = coda.persistent().clone();
                    if !record.sent.is_empty() {
                        self.model.count("a Coda that sent something restarts");
                    }
                    *coda = Coda::recover(self.case.coda_config(), record, at(now));
                    // Coda messages repeat only until the halt
                    if halted {
                        while coda.poll().is_some() {}
                    }
                }
                self.ours.resume(at(now));
                self.judge(now)?;
                same("to be repeated", &self.model.replays, &Vec::new())?;
            }
        }
        self.judge(now)
    }

    fn tell(&mut self, now: u64, from: usize, message: CadenceWireMsg) {
        let sender = NodeId::dummy(from as u64);
        self.ours.handle_message(at(now), sender, message);
    }

    // sec. 4: a validator takes part in Coda until it halts
    fn tell_codas(&mut self, now: u64, from: usize, messages: &[LaneMessage]) {
        if self.model.state.halted {
            return;
        }
        let sender = ValidatorIndex::new_unchecked(from);
        for LaneMessage { lane, message } in messages {
            self.codas[usize::from(*lane)].handle_message(at(now), sender, *message);
        }
    }

    // the outputs of one call, and what it should have done
    fn judge(&mut self, now: u64) -> Result<(), String> {
        while let Some(output) = self.ours.poll() {
            self.judge_output(output)?;
        }
        self.adopt()?;
        self.compare_codas()?;
        self.model.decode_pinned()?;
        self.compare()?;
        if self.next_wake(now).is_some() {
            return Ok(());
        }
        self.model.check_overdue()
    }

    fn judge_output(&mut self, output: PqSlotOutput<QuantumChorus>) -> Result<(), String> {
        let output = match output {
            PqSlotOutput::ScheduleAt(due, timer) => {
                self.wakes.push((due, Some(timer)));
                return Ok(());
            }
            PqSlotOutput::Persist(record) => {
                self.stored = record;
                return Ok(());
            }
            PqSlotOutput::Local(ChorusDACommand::Pin { j, pid, holders }) => {
                return self.model.pin(usize::from(j), root(pid), holders);
            }
            // retrieval is not the slot's
            PqSlotOutput::Local(ChorusDACommand::Halt { .. }) => return Ok(()),
            PqSlotOutput::Send(outbound) => {
                // the votes come before the adoption, and all else after it
                if let CadenceWireMsg::Finalized { metablock, .. } = &outbound.message {
                    self.adopt()?;
                    self.check_path(&values(metablock))?;
                    self.announced.push(metablock.clone());
                }
                match (model_message(&outbound.message), outbound.message) {
                    (Some(message), _) => Output::Broadcast(message),
                    (None, CadenceWireMsg::Coda { messages, .. }) => {
                        self.sent_by_coda.extend(messages);
                        return Ok(());
                    }
                    (None, message) => return Err(format!("not of a slot: {message:?}")),
                }
            }
            PqSlotOutput::SpeculativeCommit(x) => Output::Speculate(values(&x)),
            PqSlotOutput::Commit(x, path) => {
                let committed = Some((x.clone(), path));
                same("committed", &committed, &self.stored.finalized)?;
                Output::Finalize(values(&x))
            }
            PqSlotOutput::Halt => {
                self.adopt()?;
                Output::Halt
            }
        };
        self.model.perform(output)
    }

    // the path that ours names permits the value by itself
    fn check_path(&mut self, x: &MetaBlock) -> Result<(), String> {
        let state = &self.model.state;
        if state.finalized.is_some() {
            return Ok(());
        }
        let path = self.stored.finalized.as_ref().map(|(_, path)| *path);
        let (what, permitted) = match path {
            Some(CommitPath::Fast) => {
                let permitted = match state.rule_fast_path() {
                    Guard::On(y) => BTreeSet::from([y]),
                    Guard::Off | Guard::Needs(_) => BTreeSet::new(),
                };
                ("finalizes on the fast path", permitted)
            }
            Some(CommitPath::Coda) => {
                let decided = state.rule_fallback_output();
                ("finalizes from the fallback", decided.into_iter().collect())
            }
            _ => ("finalizes by the halting gadget", state.rule_echo()),
        };
        self.model.count(what);
        if permitted.contains(x) {
            return Ok(());
        }
        Err(format!("{what}: {x:?}, that path permits {permitted:?}"))
    }

    // Adopting is no output of ours: the record tells it.
    fn adopt(&mut self) -> Result<(), String> {
        if let Some(adopted) = &self.stored.adopted
            && self.model.state.adopted.is_none()
        {
            let input = Output::FallbackInput(values(adopted));
            self.model.perform(input)?;
            let now = at(self.model.state.now);
            for (coda, entry) in self.codas.iter_mut().zip(adopted.iter()) {
                coda.start(now, *entry);
            }
        }
        let decided = self.codas.iter().map(Coda::decided);
        let decided = decided.map(|choice| choice.map(fallback_value));
        if let Some(output) = decided.collect() {
            self.model.fallback_decides(output);
        }
        Ok(())
    }

    // P-coda-before-start: from the first message to the halt, in every lane
    fn compare_codas(&mut self) -> Result<(), String> {
        let mut expected = Vec::new();
        for (lane, coda) in self.codas.iter_mut().enumerate() {
            let lane = Lane::new_unchecked(lane as u8);
            expected.extend(iter::from_fn(|| coda.poll()).filter_map(|output| {
                let CodaOutput::Broadcast(message) = output else {
                    return None;
                };
                Some(LaneMessage { lane, message })
            }));
        }
        let mut sent = mem::take(&mut self.sent_by_coda);
        sent.sort_by_key(|message| message.lane);
        same("sent by Coda", &sent, &expected)?;
        if !expected.is_empty() {
            self.model.count(match self.model.state.finalized {
                Some(_) => "Coda sends after finalizing",
                None => "Coda sends before finalizing",
            });
        }
        let dues: BTreeSet<_> = self.codas.iter().filter_map(Coda::next_due).collect();
        if dues.len() > 1 && !self.model.state.halted {
            self.model.count("two lanes have different Coda due times");
        }
        let records = self.codas.iter().map(|coda| coda.persistent().clone());
        let records: Vec<_> = records.collect();
        let stored = self.stored.coda.as_ref();
        let stored = stored.map(|lanes| lanes.iter().cloned().collect());
        let stored = stored.unwrap_or_else(|| vec![Default::default(); records.len()]);
        same("stored by Coda", &stored, &records)
    }

    fn compare(&self) -> Result<(), String> {
        let (ours, state) = (&self.ours, &self.model.state);
        let record = &ours.record;
        same("stored", &self.stored, record)?;
        let adopted = record.adopted.as_ref().map(values);
        let finalized = record.finalized.as_ref().map(|(x, _)| values(x));
        same("vote", &record.vote.as_ref().map(values), &state.vote_sent)?;
        let path_vote = record.path_vote.as_ref().map(path_entries);
        same("path vote", &path_vote, &state.path_vote_sent)?;
        same("adopted", &adopted, &state.adopted)?;
        same("finalized", &finalized, &state.finalized)?;
        same("halted", &ours.is_halted(), &state.halted)?;
        if state.halted {
            return Ok(());
        }
        let is_speculated = state.speculated.is_some();
        same("speculated", &ours.speculated, &is_speculated)?;
        if let Some(due) = self.codas.iter().filter_map(Coda::next_due).min()
            && !self.wakes.contains(&(due, Some(ChorusTimer::Coda)))
        {
            let wakes = &self.wakes;
            return Err(format!("no wake for Coda: due {due:?}, only {wakes:?}"));
        }

        let mut verdicts = BTreeMap::new();
        for (lane, availability) in ours.availability.indexed_iter() {
            let index = usize::from(lane);
            let target = availability.vote_target().map(root);
            same("chunk", &target.as_ref(), &state.chunks.get(&index))?;
            let votes = state.votes.iter();
            let votes = votes.map(|(from, vote)| (*from, vote[index]));
            let counted = by_voter(ours.votes.lane(lane), value);
            same("votes", &counted, &votes.collect())?;
            let votes = state.path_votes.iter();
            let votes = votes.map(|(from, entries)| (*from, entries[&index]));
            let counted = by_voter(ours.path_votes.lane(lane), path_entry);
            same("path votes", &counted, &votes.collect())?;
            for pid in (0..VARIANTS).map(|variant| header(index, variant).pid()) {
                let verdict = availability.checked(Entry::Included(pid));
                verdicts.extend(verdict.map(|v| ((index, root(pid)), v.is_included())));
            }
        }
        same("verdicts", &verdicts, &state.reencoded)?;
        for metablock in &self.announced {
            let voters = ours.halting.voters_of(metablock);
            let voters: Vec<_> = voters.iter().map(ValidatorIndex::get).collect();
            let x = values(metablock);
            let announced = state.finalized_msgs.iter().filter(|(_, y)| **y == x);
            same("Finalized", &voters, &announced.map(|(v, _)| *v).collect())?;
        }
        Ok(())
    }
}

fn by_voter<V: Clone + PartialEq, T>(
    pool: &VotePool<V>,
    convert: impl Fn(&V) -> T,
) -> BTreeMap<usize, T> {
    let votes = pool.iter().flat_map(|(vote, voters)| {
        let voters = voters.iter();
        voters.map(|voter| (voter.get(), convert(vote)))
    });
    votes.collect()
}

fn same<T: PartialEq + Debug>(what: &str, ours: &T, reference: &T) -> Result<(), String> {
    if ours == reference {
        return Ok(());
    }
    Err(format!("{what}: {ours:?}, the reference {reference:?}"))
}

fn panic_message(panic: &(dyn Any + Send)) -> &str {
    let text = panic.downcast_ref::<String>().map(String::as_str);
    text.or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("without a text")
}

// SplitMix64
struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % bound as u64) as usize
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    fn pick<T: Clone>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())].clone()
    }
}

// the encodings of the last variant are invalid
fn is_valid(variant: u8) -> bool {
    variant + 1 < VARIANTS
}

// Random inputs that aim at quorums: groups of senders say much the same, in
// a random order and between other events. More than f may be faulty.
struct Generator<'a> {
    case: &'a Case,
    rng: Rng,
    now: u64,
    // what most validators name
    usual: Vec<Name>,
    planned: Vec<Input>,
    given: Vec<Input>,
}

impl<'a> Generator<'a> {
    fn new(case: &'a Case, mut rng: Rng) -> Self {
        let choices = [None, Some(0), Some(0), Some(0), Some(2)];
        let usual = (0..case.num_lanes).map(|_| rng.pick(&choices));
        Self {
            case,
            usual: usual.collect(),
            // now and then the slot opens late
            now: rng.pick(&[D - 150, D - 150, D - 20, D, D + 130, D + 250]),
            planned: Vec::new(),
            given: Vec::new(),
            rng,
        }
    }

    fn next(&mut self, lockstep: &Lockstep) -> Event {
        let input = self.input(lockstep);
        let at = self.now;
        Event { at, input }
    }

    fn input(&mut self, lockstep: &Lockstep) -> Input {
        let has_input = lockstep.stored.adopted.is_some();
        loop {
            if !self.planned.is_empty() && !self.rng.one_in(10) {
                let next = self.rng.below(self.planned.len());
                let input = self.planned.swap_remove(next);
                if !self.given.contains(&input) {
                    self.given.push(input.clone());
                }
                return input;
            }
            match self.rng.below(if self.now < D { 25 } else { 40 }) {
                0..4 => self.plan_reports(),
                4..9 => self.plan_votes(),
                9..11 => self.plan_path_votes(),
                11..18 => return self.wake(lockstep),
                // a late timer: something else comes first
                18 => self.now += self.rng.below(DELTA as usize) as u64,
                19 if self.rng.one_in(3) => {
                    let again = self.given.clone().into_iter();
                    let again = again.filter(|_| !self.rng.one_in(4));
                    self.planned.extend(again);
                    return Input::Crash;
                }
                20 => self.plan_noise(),
                21 if !self.given.is_empty() => {
                    let again = self.rng.pick(&self.given);
                    self.planned.push(again);
                }
                22 if self.rng.one_in(3) => self.plan_finalized(),
                25..33 => self.plan_path_votes(),
                33..39 if has_input || self.rng.one_in(5) => self.plan_fallback(),
                39 => self.plan_finalized(),
                _ => {}
            }
        }
    }

    // to the next instant that matters to ours or to the paper, or past it
    fn wake(&mut self, lockstep: &Lockstep) -> Input {
        let wakes = lockstep.wakes.iter();
        let wakes = wakes.map(|(due, _)| (due.as_nanos() / 1_000_000) as u64);
        let instants = wakes.chain([D, D + DELTA, D + 2 * DELTA]);
        let next = instants.filter(|instant| *instant > self.now).min();
        if lockstep.next_wake(self.now).is_none() {
            self.now = next.unwrap_or(self.now);
        }
        if self.rng.one_in(6) {
            self.now += self.rng.below(2 * DELTA as usize) as u64;
        }
        Input::Wake
    }

    fn some_name(&mut self) -> Name {
        self.rng.pick(&[None, Some(0), Some(1), Some(2)])
    }

    // one entry for each lane, mostly the usual ones
    fn names(&mut self) -> Vec<Name> {
        let oddity = self.rng.pick(&[2, 6, 12, 100]);
        let mut names = self.usual.clone();
        for name in &mut names {
            if self.rng.one_in(oddity) {
                *name = self.some_name();
            }
        }
        names
    }

    // the usual entries with ⊥ for an invalid encoding
    fn checked(&self) -> Vec<Name> {
        let usual = self.usual.iter();
        usual.map(|name| name.filter(|v| is_valid(*v))).collect()
    }

    // mostly of the other validators, more often many than few
    fn senders(&mut self) -> Vec<usize> {
        let n = self.case.stakes.len();
        let with_me = self.rng.one_in(8);
        let mut others: Vec<_> = (0..n).filter(|v| with_me || *v != self.case.me).collect();
        for i in (1..others.len()).rev() {
            others.swap(i, self.rng.below(i + 1));
        }
        let size = self.rng.below(n - 1).max(self.rng.below(n - 1)) + 1;
        others.truncate(size);
        others
    }

    fn plan_reports(&mut self) {
        let has_all = self.rng.one_in(2);
        for (lane, usual) in self.usual.clone().into_iter().enumerate() {
            let usual = usual.unwrap_or(1);
            let variant = self.rng.pick(&[usual, usual, usual, 1, 2]);
            let resolved = Report::Resolved(is_valid(variant));
            for report in [Report::Header, Report::OwnChunk, resolved] {
                if has_all || self.rng.one_in(2) {
                    self.planned.push(Input::Da(lane, variant, report));
                }
            }
        }
    }

    fn plan_votes(&mut self) {
        let mut names = self.names();
        for from in self.senders() {
            if self.rng.one_in(4) {
                names = self.names();
            }
            let vote = Say::Vote(names.clone());
            self.planned.push(Input::Hear(from, vote));
        }
    }

    fn plan_path_votes(&mut self) {
        let mut names = self.names();
        let slow = self.rng.pick(&[1, 2, 3, 8, 100]);
        for from in self.senders() {
            if self.rng.one_in(4) {
                names = self.names();
            }
            let entries = names.iter().map(|name| (!self.rng.one_in(slow), *name));
            let path_vote = Say::PathVote(entries.collect());
            self.planned.push(Input::Hear(from, path_vote));
        }
    }

    fn plan_finalized(&mut self) {
        let is_odd = self.rng.one_in(3);
        let x = if is_odd { self.names() } else { self.checked() };
        for from in self.senders() {
            let finalized = Say::Finalized(x.clone());
            self.planned.push(Input::Hear(from, finalized));
        }
    }

    // two steps of a view, which decide it if there are enough of them
    fn plan_fallback(&mut self) {
        let mut choices: Vec<_> = self.checked().into_iter().map(Choice::Value).collect();
        for choice in &mut choices {
            let odd = [Choice::Empty, Choice::Value(self.some_name())];
            if self.rng.one_in(3) {
                *choice = self.rng.pick(&odd);
            }
        }
        let mut choices: Vec<_> = choices.into_iter().map(Some).collect();
        // so that the timers of the lanes differ
        if choices.len() > 1 && self.rng.one_in(3) {
            let silent = self.rng.below(choices.len());
            choices[silent] = None;
        }
        let steps = self.rng.pick(&[
            [(Step::Vote1, 0), (Step::Vote2, 0)],
            [(Step::Vote1, 0), (Step::Vote2, 0)],
            [(Step::Candidate, 1), (Step::Safe, 1)],
            [(Step::Vote1, 1), (Step::Vote2, 1)],
        ]);
        for from in self.senders() {
            let messages = steps.map(|(step, view)| Say::Coda(step, view, choices.clone()));
            let messages = messages.into_iter().map(|said| Input::Hear(from, said));
            self.planned.extend(messages);
        }
    }

    // forged, from an outsider, and for too many or too few lanes
    fn plan_noise(&mut self) {
        let from = self.senders()[0];
        let mut names = self.names();
        let kind = self.rng.below(4);
        match kind {
            0 => names.push(Some(0)),
            1 => names.truncate(names.len() - 1),
            _ => {}
        }
        let path_vote = names.iter().map(|name| (true, *name)).collect();
        let mut said = vec![Say::PathVote(path_vote), Say::Vote(names.clone())];
        if kind != 2 {
            said.push(Say::Finalized(names));
        }
        let said = self.rng.pick(&said);
        self.planned.push(match kind {
            2 => Input::Forged(from, said),
            3 => Input::Hear(self.case.stakes.len(), said),
            _ => Input::Hear(from, said),
        });
    }
}

// One validator among some, and what happens to it.
struct Case {
    stakes: Vec<u64>,
    num_lanes: usize,
    me: usize,
    epoch: EpochHandle,
}

impl Case {
    fn of_seed(rng: &mut Rng) -> Self {
        let stakes = rng.pick(&STAKES).to_vec();
        let num_lanes = 1 + rng.below(NAMED_LANES - 1);
        Self {
            num_lanes,
            me: rng.below(stakes.len()),
            epoch: epoch_with_stakes(&stakes, num_lanes as u64),
            stakes,
        }
    }

    fn context(&self) -> ChorusContext {
        let config = ChorusConfig {
            delta: TimestampDelta::from_millis(DELTA),
            credential: NodeCredential::dummy(self.me as u64),
        };
        let context = QuantumChorus::context_at(&config, SLOT, &self.epoch);
        context.expect("in the epoch")
    }

    fn coda_config(&self) -> CodaConfig {
        let validators = self.epoch.validators_at(SLOT);
        CodaConfig {
            quorums: Quorums::new(validators.expect("in the epoch")),
            me: ValidatorIndex::new_unchecked(self.me),
            delta: TimestampDelta::from_millis(DELTA),
        }
    }

    fn replay(&self, events: &[Event]) -> Result<(), String> {
        let mut lockstep = Lockstep::new(self);
        events.iter().try_for_each(|event| lockstep.step(event))
    }

    // the events up to the mismatch, if there is one, and what it is
    fn explore(&self, rng: Rng) -> Result<Coverage, (Vec<Event>, String)> {
        let mut lockstep = Lockstep::new(self);
        let mut generator = Generator::new(self, rng);
        let mut events = Vec::new();
        let mut after_halt = 0;
        while events.len() < LENGTH && after_halt < 10 {
            events.push(generator.next(&lockstep));
            if let Err(mismatch) = lockstep.step(&events[events.len() - 1]) {
                return Err((events, mismatch));
            }
            after_halt += usize::from(lockstep.model.state.halted);
        }
        let mut coverage = lockstep.model.coverage;
        coverage.insert("events", events.len() as u64);
        Ok(coverage)
    }

    // Leaves out events for as long as a mismatch of the kind remains, which
    // is then at the last event.
    fn reduce(&self, mut events: Vec<Event>, first: &str) -> Vec<Event> {
        let remains = |mismatch: String| kind(&mismatch) == kind(first);
        let mut size = events.len().div_ceil(2);
        loop {
            let mut from = 0;
            let mut found = false;
            while from < events.len() {
                let mut fewer = events.clone();
                fewer.drain(from..events.len().min(from + size));
                if self.replay(&fewer).is_err_and(remains) {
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

    fn describe(&self, events: &[Event], first: &str) -> String {
        let reduced = self.replay(events).expect_err("the reduced mismatch");
        let lines = events.iter().map(|event| format!("\n  {event:?}"));
        let lines: String = lines.collect();
        let (me, stakes, num_lanes) = (self.me, &self.stakes, self.num_lanes);
        let case = format!("validator {me} of {stakes:?}, {num_lanes} lanes");
        format!("{case}\nfirst: {first}\nreduced: {reduced}{lines}")
    }
}

// what a mismatch is about, without its values
fn kind(mismatch: &str) -> Option<&str> {
    mismatch.split([':', '(', '{']).next()
}

const LENGTH: usize = 120;

const STAKES: [&[u64]; 8] = [
    &[1; 4],
    &[1; 4],
    &[1; 5],
    &[1; 7],
    &[1; 7],
    &[2, 5, 1, 1],
    &[3, 1, 1, 1, 1],
    &[4, 3, 3, 2, 2, 1, 1],
];

fn agree(seeds: Range<u64>) {
    let mut total = Coverage::new();
    for seed in seeds.clone() {
        let mut rng = Rng(seed);
        let case = Case::of_seed(&mut rng);
        let coverage = case.explore(rng).unwrap_or_else(|(events, first)| {
            let events = case.reduce(events, &first);
            panic!("seed {seed}, {}", case.describe(&events, &first));
        });
        let mut reached = coverage.keys();
        if !reached.any(|what| what.starts_with("tolerated")) {
            *total.entry("run that tolerates nothing").or_insert(0) += 1;
        }
        for (what, times) in coverage {
            *total.entry(what).or_insert(0) += times;
        }
    }
    eprintln!("seeds {seeds:?}: {total:#?}");

    // fewer seeds, as for one that failed, need not reach everything
    let rounds = (seeds.end - seeds.start) / DEFAULT_SEEDS;
    for (what, least) in REACHED {
        let (times, least) = (total.get(what).copied().unwrap_or(0), least * rounds);
        assert!(times >= least, "{what}: {times} times, not {least}");
    }
}

// CHORUS_DIFF_SEEDS=a..b, else the default
fn seeds(default: Range<u64>) -> Range<u64> {
    let number = |text: &str| -> u64 { text.trim().parse().expect("a seed is a number") };
    let Ok(range) = std::env::var("CHORUS_DIFF_SEEDS") else {
        return default;
    };
    let (from, to) = range.split_once("..").expect("CHORUS_DIFF_SEEDS=a..b");
    number(from)..number(to)
}

const DEFAULT_SEEDS: u64 = 5000;

// what so many seeds reach at least, about half of what they do
const REACHED: [(&str, u64); 31] = [
    ("early vote", 250),
    ("vote", 2200),
    ("early path vote", 550),
    ("fast entry for a root", 1500),
    ("fast entry for ⊥", 700),
    ("fallback entry for a root", 400),
    ("fallback entry for ⊥", 1400),
    ("speculation", 550),
    ("a speculation is reversed", 80),
    ("adopts a root", 1300),
    ("adopts ⊥", 550),
    ("adopts ⊥ after a fast entry for an invalid root", 300),
    ("Coda sends before finalizing", 2400),
    ("Coda sends after finalizing", 2100),
    ("a Coda that sent something restarts", 500),
    ("two lanes have different Coda due times", 550),
    ("the fallback decides EMPTY", 180),
    ("finalizes on the fast path", 300),
    ("finalizes from the fallback", 600),
    ("finalizes by the halting gadget", 1300),
    ("halt", 1000),
    ("halt before the path vote", 450),
    ("halt before the vote", 25),
    ("restart before the vote", 50),
    ("restart after the vote", 130),
    ("restart after the path vote", 180),
    ("restart after the adoption", 75),
    ("restart after finalizing", 190),
    ("restart after the halt", 55),
    ("run that tolerates nothing", 700),
    ("events", 200_000),
];

#[test]
fn chorus_refines_the_reference() {
    agree(0..DEFAULT_SEEDS);
}

#[test]
#[ignore = "the long run: 500000 seeds, or those of CHORUS_DIFF_SEEDS; --nocapture prints the counts"]
fn a_long_comparison() {
    agree(seeds(0..500_000));
}
