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

//! Reference model of Quantum Chorus, the slot consensus of Quantum Cadence.
//!
//! One validator, one slot, transcribed from Algorithm 1 of the paper
//! (`algorithms/quantum-chorus.tex`). The state is the set of things received plus
//! the once-only steps already taken; every guard is recomputed from it on each call.
//!
//! "L46 (tex:72)" in a comment means line 46 of the typeset Algorithm 1 and line 72
//! of the .tex file. "2f+1" is read as more than 2/3 of the stake, "f+1" as more than 1/3.
//!
//! The rules live here; [`oracle`] turns them into `allows`, `overdue` and `follow`.
//!
//! Interface to data availability, and where the paper has it:
//!
//! | here | tex line of Alg. 1 | classical Chorus (`alg_da.tex`) |
//! |---|---|---|
//! | [`DaCall::Disseminate`] | 53-58, "encode", "send" | `alg_proposer.tex`:43-48 |
//! | [`DaEvent::Chunk`] | 61, "receipt of a valid Chunk" | `onChunkValidated`, 85 |
//! | [`DaCall::Decode`] | 45, 80, 88, 94, "decode ... and re-encode" | `Decode`, 88 |
//! | [`DaEvent::Reencoded`] | 46, 81, 89, 94, "the recomputed root equals" | `status`, 89-92 |
//!
//! `recoverProposals` has no counterpart: in this paper retrieval lies outside the slot.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::Arc,
};

pub mod oracle;

pub type ValidatorId = usize;
/// Index of a proposer in [`Config::proposers`].
pub type Lane = usize;
pub type Stake = u128;
pub type Time = u64;

/// A Merkle root; opaque to the model.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Root(pub [u8; 32]);

impl fmt::Debug for Root {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:02x}{:02x}{:02x}{:02x}",
            self.0[0], self.0[1], self.0[2], self.0[3]
        )
    }
}

/// Value of an entry: positive (a root) or negative (⊥). L2 (tex:12)
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Value {
    Bot,
    Root(Root),
}

impl fmt::Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Bot => write!(f, "⊥"),
            Value::Root(root) => write!(f, "{root:?}"),
        }
    }
}

/// Second-round entry, ⟨fast, v⟩ or ⟨fallback, v⟩. L5 (tex:17)
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Entry {
    Fast(Value),
    Fallback(Value),
}

/// One value per proposer; the object that is finalized.
pub type MetaBlock = Vec<Value>;

/// Entry of an output of the fallback consensus; `Empty` is the paper's \ALLSAFE.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum FallbackValue {
    Empty,
    Value(Value),
}

/// A message with its signature already checked; the sender is given by the channel.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Message {
    /// `chunks` lists the (lane, root) pairs for which the message carries the
    /// sender's own symbol with a valid Merkle proof. L46 (tex:72)
    Vote {
        entries: BTreeMap<Lane, Value>,
        chunks: BTreeSet<(Lane, Root)>,
    },
    /// L58 (tex:86)
    PathVote { entries: BTreeMap<Lane, Entry> },
    /// L65, L73, L75, L77 (tex:95, 107, 111, 113)
    Finalized(MetaBlock),
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum DaEvent {
    /// A valid chunk assigned to this validator arrived from the lane's proposer:
    /// header signature and Merkle proof hold. L14 (tex:29), L37 (tex:61)
    Chunk { root: Root },
    /// Result of "decode the proposal and re-encode it": does the recomputed root
    /// equal `root`? L25-26, L52-53, L60, L64 (tex:45-46, 80-81, 88, 94)
    Reencoded { root: Root, matches: bool },
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Input {
    Clock(Time),
    /// The validator starts participating; `proposals` holds the root of its own
    /// proposal for each lane it proposes in. L30 (tex:52)
    Start {
        proposals: BTreeMap<Lane, Root>,
    },
    Message {
        from: ValidatorId,
        message: Message,
    },
    Da {
        lane: Lane,
        event: DaEvent,
    },
    /// The fallback consensus outputs. L71 (tex:105)
    FallbackOutput(Vec<FallbackValue>),
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum DaCall {
    /// Encode the own proposal and send every validator its chunk. L31-36 (tex:53-58)
    Disseminate { lane: Lane, root: Root },
    /// Decode from the chunks attached to the votes for `root`, and re-encode;
    /// answered by [`DaEvent::Reencoded`].
    Decode { lane: Lane, root: Root },
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Output {
    Da(DaCall),
    Broadcast(Message),
    /// L62 (tex:90)
    Speculate(MetaBlock),
    /// L70 (tex:102)
    FallbackInput(MetaBlock),
    /// L65, L73, L75, L77 (tex:95, 107, 111, 113)
    Finalize(MetaBlock),
    /// L77 (tex:113)
    Halt,
}

/// The parameters of one slot, common to all validators.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Config {
    pub stakes: Vec<Stake>,
    /// The validator that proposes in each lane.
    pub proposers: Vec<ValidatorId>,
    /// D
    pub deadline: Time,
    /// Δ
    pub delta: Time,
}

impl Config {
    pub fn lanes(&self) -> std::ops::Range<Lane> {
        0..self.proposers.len()
    }

    pub fn total(&self) -> Stake {
        self.stakes.iter().sum()
    }

    pub fn weight<'a>(&self, set: impl IntoIterator<Item = &'a ValidatorId>) -> Stake {
        let set: BTreeSet<_> = set.into_iter().collect();
        set.into_iter().map(|v| self.stakes[*v]).sum()
    }

    /// "2f + 1"
    pub fn is_quorum(&self, weight: Stake) -> bool {
        3 * weight > 2 * self.total()
    }

    /// "f + 1"
    pub fn has_correct(&self, weight: Stake) -> bool {
        3 * weight > self.total()
    }
}

/// Why an input left the state unchanged.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Ignored {
    /// A halted validator handles no more messages of the slot. (sec. 4, "On halting")
    Halted,
    /// Nothing that arrives before participation is kept. (sec. 4, "Conventions")
    NotParticipating,
    /// L37 (tex:61): a chunk counts only until time passes D.
    AfterDeadline,
    /// L17 (tex:32), L9 (tex:22), L37 (tex:61): only the first one counts.
    Duplicate,
    /// L15 (tex:30), or a wrong number of lanes.
    Malformed,
    /// The fallback consensus runs only from this validator's input on. L70 (tex:102)
    FallbackNotStarted,
}

/// A decode whose result a rule needs before it can fire; any one root suffices.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct NeededCheck {
    pub lane: Lane,
    pub any_of: BTreeSet<Root>,
}

/// State of a rule's guard. `On` carries every result the paper permits.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Guard<T> {
    Off,
    /// The condition holds, but the result of a decode is not known yet. The paper
    /// has no such state, since its local computation is instantaneous.
    Needs(Vec<NeededCheck>),
    On(T),
}

/// L3-11 (tex:15-24)
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct State {
    pub cfg: Arc<Config>,
    pub me: ValidatorId,
    pub now: Time,
    pub participating: bool,
    pub proposals: BTreeMap<Lane, Root>,

    // Received.
    /// L4 (tex:16)
    pub chunks: BTreeMap<Lane, Root>,
    /// Known results of the decode and re-encode check.
    pub reencoded: BTreeMap<(Lane, Root), bool>,
    /// L10 (tex:23)
    pub votes: BTreeMap<ValidatorId, Vec<Value>>,
    /// L11 (tex:24)
    pub path_votes: BTreeMap<ValidatorId, BTreeMap<Lane, Entry>>,
    /// L9 (tex:22)
    pub finalized_msgs: BTreeMap<ValidatorId, MetaBlock>,
    pub fallback_output: Option<Vec<FallbackValue>>,

    // Once-only steps already taken, with the result chosen. L7-8 (tex:20-21)
    pub disseminated: BTreeSet<Lane>,
    pub decodes_called: BTreeSet<(Lane, Root)>,
    pub vote_sent: Option<Vec<Value>>,
    /// L5 (tex:17)
    pub path_vote_sent: Option<Vec<Entry>>,
    pub speculated: Option<MetaBlock>,
    /// L6 (tex:18)
    pub adopted: Option<MetaBlock>,
    pub finalized: Option<MetaBlock>,
    pub finalized_sent: Option<MetaBlock>,
    pub halted: bool,
}

impl State {
    pub fn new(cfg: Arc<Config>, me: ValidatorId) -> Self {
        assert!(me < cfg.stakes.len());
        State {
            cfg,
            me,
            now: 0,
            participating: false,
            proposals: BTreeMap::new(),
            chunks: BTreeMap::new(),
            reencoded: BTreeMap::new(),
            votes: BTreeMap::new(),
            path_votes: BTreeMap::new(),
            finalized_msgs: BTreeMap::new(),
            fallback_output: None,
            disseminated: BTreeSet::new(),
            decodes_called: BTreeSet::new(),
            vote_sent: None,
            path_vote_sent: None,
            speculated: None,
            adopted: None,
            finalized: None,
            finalized_sent: None,
            halted: false,
        }
    }

    // ---------------------------------------------------------------- inputs

    pub fn receive(&mut self, input: Input) -> Result<(), Ignored> {
        if let Input::Clock(time) = input {
            self.now = self.now.max(time);
            return Ok(());
        }
        if self.halted {
            return Err(Ignored::Halted);
        }
        if let Input::Start { proposals } = input {
            if self.participating {
                return Err(Ignored::Duplicate);
            }
            self.participating = true;
            self.proposals = proposals;
            return Ok(());
        }
        if !self.participating {
            return Err(Ignored::NotParticipating);
        }
        match input {
            Input::Clock(_) | Input::Start { .. } => unreachable!(),
            Input::Da { lane, .. } if !self.cfg.lanes().contains(&lane) => Err(Ignored::Malformed),
            Input::Da {
                lane,
                event: DaEvent::Chunk { root },
            } => self.receive_chunk(lane, root),
            Input::Da {
                lane,
                event: DaEvent::Reencoded { root, matches },
            } => {
                if self.reencoded.contains_key(&(lane, root)) {
                    return Err(Ignored::Duplicate);
                }
                self.reencoded.insert((lane, root), matches);
                Ok(())
            }
            Input::Message { from, .. } if from >= self.cfg.stakes.len() => Err(Ignored::Malformed),
            Input::Message { from, message } => match message {
                Message::Vote { entries, chunks } => self.receive_vote(from, entries, chunks),
                Message::PathVote { entries } => self.receive_path_vote(from, entries),
                Message::Finalized(x) => self.receive_finalized(from, x),
            },
            Input::FallbackOutput(output) => self.receive_fallback_output(output),
        }
    }

    /// L37-38 (tex:61-62)
    fn receive_chunk(&mut self, lane: Lane, root: Root) -> Result<(), Ignored> {
        if self.chunks.contains_key(&lane) {
            return Err(Ignored::Duplicate);
        }
        if self.now > self.cfg.deadline {
            return Err(Ignored::AfterDeadline);
        }
        self.chunks.insert(lane, root);
        Ok(())
    }

    /// L15 (tex:30), L17 (tex:32). Entries for lanes that do not exist are dropped.
    fn receive_vote(
        &mut self,
        from: ValidatorId,
        entries: BTreeMap<Lane, Value>,
        chunks: BTreeSet<(Lane, Root)>,
    ) -> Result<(), Ignored> {
        let mut vector = Vec::new();
        for lane in self.cfg.lanes() {
            match entries.get(&lane) {
                None => return Err(Ignored::Malformed),
                Some(Value::Root(root)) if !chunks.contains(&(lane, *root)) => {
                    return Err(Ignored::Malformed);
                }
                Some(value) => vector.push(*value),
            }
        }
        if self.votes.contains_key(&from) {
            return Err(Ignored::Duplicate);
        }
        self.votes.insert(from, vector);
        Ok(())
    }

    /// L16-17 (tex:31-32). No line requires an entry for every proposer here.
    fn receive_path_vote(
        &mut self,
        from: ValidatorId,
        mut entries: BTreeMap<Lane, Entry>,
    ) -> Result<(), Ignored> {
        if self.path_votes.contains_key(&from) {
            return Err(Ignored::Duplicate);
        }
        entries.retain(|lane, _| self.cfg.lanes().contains(lane));
        self.path_votes.insert(from, entries);
        Ok(())
    }

    /// L9 (tex:22)
    fn receive_finalized(&mut self, from: ValidatorId, x: MetaBlock) -> Result<(), Ignored> {
        if x.len() != self.cfg.proposers.len() {
            return Err(Ignored::Malformed);
        }
        if self.finalized_msgs.contains_key(&from) {
            return Err(Ignored::Duplicate);
        }
        self.finalized_msgs.insert(from, x);
        Ok(())
    }

    fn receive_fallback_output(&mut self, output: Vec<FallbackValue>) -> Result<(), Ignored> {
        if output.len() != self.cfg.proposers.len() {
            return Err(Ignored::Malformed);
        }
        if self.adopted.is_none() {
            return Err(Ignored::FallbackNotStarted);
        }
        if self.fallback_output.is_some() {
            return Err(Ignored::Duplicate);
        }
        self.fallback_output = Some(output);
        Ok(())
    }

    // ------------------------------------------------------------- functions

    /// The values that votes name for `lane`.
    fn voted_values(&self, lane: Lane) -> BTreeSet<Value> {
        self.votes.values().map(|vote| vote[lane]).collect()
    }

    /// Validators whose vote holds the entry ⟨lane, value⟩.
    pub fn voters(&self, lane: Lane, value: Value) -> BTreeSet<ValidatorId> {
        let holds = |vote: &Vec<Value>| vote[lane] == value;
        self.votes
            .iter()
            .filter(|(_, vote)| holds(vote))
            .map(|(v, _)| *v)
            .collect()
    }

    /// 2f+1 entries for `lane` in the votes name the same value: that value.
    /// L47, L49, L50 (tex:75, 77, 78)
    pub fn quorum_value(&self, lane: Lane) -> Option<Value> {
        let is_quorum = |v: &Value| self.cfg.is_quorum(self.cfg.weight(&self.voters(lane, *v)));
        self.voted_values(lane).into_iter().find(is_quorum)
    }

    /// The votes hold f+1 entries ⟨lane, value⟩. L18, L51, L63 (tex:34, 79, 93)
    pub fn is_corroborated(&self, lane: Lane, value: Value) -> bool {
        self.cfg
            .has_correct(self.cfg.weight(&self.voters(lane, value)))
    }

    /// The accepted entries for `lane`. L18 (tex:34)
    pub fn accepted(&self, lane: Lane) -> BTreeMap<ValidatorId, Entry> {
        let mut accepted = BTreeMap::new();
        for (from, entries) in &self.path_votes {
            match entries.get(&lane) {
                Some(Entry::Fallback(v)) => {
                    accepted.insert(*from, Entry::Fallback(*v));
                }
                Some(Entry::Fast(v)) if self.is_corroborated(lane, *v) => {
                    accepted.insert(*from, Entry::Fast(*v));
                }
                _ => {}
            }
        }
        accepted
    }

    /// Every value `adopt(S)` can take over the clean sets S, after the preference for roots.
    /// L19-29 (tex:37-49), L68 (tex:100)
    pub fn adoptable(&self, lane: Lane) -> Guard<BTreeSet<Value>> {
        let accepted = self.accepted(lane);
        let senders = |entry: Entry| -> BTreeSet<ValidatorId> {
            accepted
                .iter()
                .filter(|(_, e)| **e == entry)
                .map(|(v, _)| *v)
                .collect()
        };
        let fallback: BTreeSet<ValidatorId> = accepted
            .iter()
            .filter(|(_, e)| matches!(e, Entry::Fallback(_)))
            .map(|(v, _)| *v)
            .collect();
        let named: BTreeSet<Value> = accepted
            .values()
            .map(|(Entry::Fast(v) | Entry::Fallback(v))| *v)
            .collect();

        let mut exists = false;
        let mut roots = BTreeSet::new();
        let mut unknown = BTreeSet::new();
        for value in named {
            // Clean sets whose fast entries all carry `value`. L22-27 (tex:43-47)
            let fast = senders(Entry::Fast(value));
            if !fast.is_empty() && self.cfg.is_quorum(self.cfg.weight(fast.union(&fallback))) {
                exists = true;
                if let Value::Root(root) = value {
                    match self.reencoded.get(&(lane, root)) {
                        Some(true) => {
                            roots.insert(value);
                        }
                        Some(false) => {}
                        None => {
                            unknown.insert(root);
                        }
                    }
                }
            }
            // Clean sets of fallback entries alone. L28 (tex:48)
            if self.cfg.is_quorum(self.cfg.weight(&fallback)) {
                exists = true;
                let carrying = senders(Entry::Fallback(value));
                if value != Value::Bot && self.cfg.has_correct(self.cfg.weight(&carrying)) {
                    roots.insert(value);
                }
            }
        }
        if !roots.is_empty() {
            Guard::On(roots)
        } else if !unknown.is_empty() {
            Guard::Needs(vec![NeededCheck {
                lane,
                any_of: unknown,
            }])
        } else if exists {
            Guard::On(BTreeSet::from([Value::Bot]))
        } else {
            Guard::Off
        }
    }

    /// Replace every root that does not re-encode to itself by ⊥.
    /// L60-61 (tex:88-89), L64 (tex:94)
    fn checked(&self, values: &[Value]) -> Guard<MetaBlock> {
        let mut block = Vec::new();
        let mut needed = Vec::new();
        for (lane, value) in values.iter().enumerate() {
            match value {
                Value::Bot => block.push(Value::Bot),
                Value::Root(root) => match self.reencoded.get(&(lane, *root)) {
                    Some(true) => block.push(*value),
                    Some(false) => block.push(Value::Bot),
                    None => needed.push(NeededCheck {
                        lane,
                        any_of: BTreeSet::from([*root]),
                    }),
                },
            }
        }
        if needed.is_empty() {
            Guard::On(block)
        } else {
            Guard::Needs(needed)
        }
    }

    fn active(&self) -> bool {
        self.participating && !self.halted
    }

    // ----------------------------------------------------------------- rules

    /// Step 1, dissemination upon starting. L30-36 (tex:52-58)
    pub fn rule_disseminate(&self) -> BTreeMap<Lane, Root> {
        if !self.active() {
            return BTreeMap::new();
        }
        let mut due = self.proposals.clone();
        due.retain(|lane, _| {
            self.cfg.proposers.get(*lane) == Some(&self.me) && !self.disseminated.contains(lane)
        });
        due
    }

    /// Step 2, the deadline vote. L39-46 (tex:65-72)
    pub fn rule_vote(&self) -> Option<Vec<Value>> {
        let all_chunks = self.cfg.lanes().all(|lane| self.chunks.contains_key(&lane));
        let enabled = self.now >= self.cfg.deadline || all_chunks;
        if !self.active() || self.vote_sent.is_some() || !enabled {
            return None;
        }
        let entry = |lane| {
            self.chunks
                .get(&lane)
                .map_or(Value::Bot, |root| Value::Root(*root))
        };
        Some(self.cfg.lanes().map(entry).collect())
    }

    /// Time has reached D+Δ and there are 2f+1 votes. First half of L47 (tex:75)
    pub fn path_vote_due_by_time(&self) -> bool {
        self.now >= self.cfg.deadline + self.cfg.delta
            && self.cfg.is_quorum(self.cfg.weight(self.votes.keys()))
    }

    /// Step 3, the path vote: the permitted entries of each lane. L47-58 (tex:75-86)
    pub fn rule_path_vote(&self) -> Guard<Vec<BTreeSet<Entry>>> {
        let unanimous = self
            .cfg
            .lanes()
            .all(|lane| self.quorum_value(lane).is_some());
        let enabled = self.path_vote_due_by_time() || unanimous;
        if !self.active() || self.path_vote_sent.is_some() || !enabled {
            return Guard::Off;
        }
        let mut entries = Vec::new();
        let mut needed = Vec::new();
        for lane in self.cfg.lanes() {
            match self.path_vote_entry(lane) {
                Guard::On(choices) => entries.push(choices),
                Guard::Needs(checks) => needed.extend(checks),
                Guard::Off => unreachable!(),
            }
        }
        if needed.is_empty() {
            Guard::On(entries)
        } else {
            Guard::Needs(needed)
        }
    }

    /// L49-55 (tex:77-83)
    fn path_vote_entry(&self, lane: Lane) -> Guard<BTreeSet<Entry>> {
        if let Some(value) = self.quorum_value(lane) {
            return Guard::On(BTreeSet::from([Entry::Fast(value)]));
        }
        let mut choices = BTreeSet::new();
        let mut unknown = BTreeSet::new();
        for value in self.voted_values(lane) {
            let Value::Root(root) = value else { continue };
            if !self.is_corroborated(lane, value) {
                continue;
            }
            // "for some Merkle root": any root with f+1 entries may be the one tried.
            match self.reencoded.get(&(lane, root)) {
                Some(true) => {
                    choices.insert(Entry::Fallback(value));
                }
                Some(false) => {
                    choices.insert(Entry::Fallback(Value::Bot));
                }
                None => {
                    unknown.insert(root);
                }
            }
        }
        if !choices.is_empty() {
            Guard::On(choices)
        } else if !unknown.is_empty() {
            Guard::Needs(vec![NeededCheck {
                lane,
                any_of: unknown,
            }])
        } else {
            Guard::On(BTreeSet::from([Entry::Fallback(Value::Bot)]))
        }
    }

    /// The end of the path-vote handler: speculative finalization. L59-62 (tex:87-90)
    pub fn rule_speculate(&self) -> Guard<MetaBlock> {
        let Some(entries) = &self.path_vote_sent else {
            return Guard::Off;
        };
        if !self.active() || self.finalized.is_some() || self.speculated.is_some() {
            return Guard::Off;
        }
        let mut values = Vec::new();
        for entry in entries {
            match entry {
                Entry::Fast(value) => values.push(*value),
                Entry::Fallback(_) => return Guard::Off,
            }
        }
        self.checked(&values)
    }

    /// The fast path. L63-65 (tex:93-95)
    pub fn rule_fast_path(&self) -> Guard<MetaBlock> {
        if !self.active() || self.finalized.is_some() {
            return Guard::Off;
        }
        let mut values = Vec::new();
        for lane in self.cfg.lanes() {
            let mut fast: BTreeMap<Value, BTreeSet<ValidatorId>> = BTreeMap::new();
            for (from, entries) in &self.path_votes {
                if let Some(Entry::Fast(v)) = entries.get(&lane) {
                    fast.entry(*v).or_default().insert(*from);
                }
            }
            let is_quorum = |set: &BTreeSet<_>| self.cfg.is_quorum(self.cfg.weight(set));
            let Some((value, _)) = fast.into_iter().find(|(_, senders)| is_quorum(senders)) else {
                return Guard::Off;
            };
            if value != Value::Bot && !self.is_corroborated(lane, value) {
                return Guard::Off;
            }
            values.push(value);
        }
        self.checked(&values)
    }

    /// Steps 4 and 5: the values that may be adopted in each lane. L66-70 (tex:98-102)
    pub fn rule_adopt(&self) -> Guard<Vec<BTreeSet<Value>>> {
        let time_reached = self.now >= self.cfg.deadline + 2 * self.cfg.delta;
        if !self.active() || self.adopted.is_some() || !time_reached {
            return Guard::Off;
        }
        let lanes: Vec<_> = self.cfg.lanes().map(|lane| self.adoptable(lane)).collect();
        if lanes.contains(&Guard::Off) {
            return Guard::Off;
        }
        let mut values = Vec::new();
        let mut needed = Vec::new();
        for lane in lanes {
            match lane {
                Guard::On(choices) => values.push(choices),
                Guard::Needs(checks) => needed.extend(checks),
                Guard::Off => unreachable!(),
            }
        }
        if needed.is_empty() {
            Guard::On(values)
        } else {
            Guard::Needs(needed)
        }
    }

    /// Step 6. L71-73 (tex:105-107)
    pub fn rule_fallback_output(&self) -> Option<MetaBlock> {
        if !self.active() || self.finalized.is_some() {
            return None;
        }
        let without_empty = |v: &FallbackValue| match v {
            FallbackValue::Empty => Value::Bot,
            FallbackValue::Value(value) => *value,
        };
        Some(
            self.fallback_output
                .as_ref()?
                .iter()
                .map(without_empty)
                .collect(),
        )
    }

    fn announcers(&self, x: &MetaBlock) -> Stake {
        let same = self.finalized_msgs.iter().filter(|(_, y)| *y == x);
        self.cfg.weight(same.map(|(from, _)| from))
    }

    /// Meta-blocks announced by f+1 validators. L74-75 (tex:110-111)
    pub fn rule_echo(&self) -> BTreeSet<MetaBlock> {
        if !self.active() || self.finalized.is_some() {
            return BTreeSet::new();
        }
        let candidates: BTreeSet<_> = self.finalized_msgs.values().cloned().collect();
        candidates
            .into_iter()
            .filter(|x| self.cfg.has_correct(self.announcers(x)))
            .collect()
    }

    /// A meta-block announced by 2f+1 validators. L76-77 (tex:112-113)
    pub fn rule_halt(&self) -> Option<MetaBlock> {
        if !self.active() {
            return None;
        }
        self.finalized_msgs
            .values()
            .find(|x| self.cfg.is_quorum(self.announcers(x)))
            .cloned()
    }

    /// Every meta-block that some finalization rule yields now.
    pub fn finalizable(&self) -> BTreeSet<MetaBlock> {
        let mut blocks = self.rule_echo();
        if let Guard::On(x) = self.rule_fast_path() {
            blocks.insert(x);
        }
        blocks.extend(self.rule_fallback_output());
        if self.finalized.is_none() {
            blocks.extend(self.rule_halt());
        }
        blocks
    }
}
