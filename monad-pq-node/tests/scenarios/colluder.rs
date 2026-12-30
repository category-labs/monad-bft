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

//! Byzantine validators that work together, for scenarios.
//!
//! A `Colluder` runs a correct node to follow the protocol, and replaces what
//! that node says. For each attacked slot the members of a `Plot` split the
//! correct validators into two sides and
//!
//! - as proposers, sign up to two envelopes, which may be invalid encodings,
//!   and give each to one side, to a few validators, in part, or not at all;
//! - send every receiver a vote, a path vote and a `Finalized` of their own,
//!   planned by side or as a mirror of what that receiver said;
//! - answer what they hear of Coda, of a lane or of a window, with messages
//!   for the view it names and the next one, by one `Mode` each, at once or
//!   just before the timer of the view;
//! - where every message takes the same time, let one side hear a vote, a path
//!   vote or an envelope at the very instant of D, D + Delta or D + 2 Delta;
//! - keep back chunks;
//! - cast chain votes for one hash to the first side and for another to the
//!   second, or for one cap and no more, and answer each Chain Sync request
//!   with a lie, late, or not at all; State Sync answers are lies.
//!
//! They share the plan, which is a function of the seed, and every envelope;
//! each reacts to what it receives itself. No state is shared, so a run is the
//! same on the parallel engine. The checks alone read `Plot::log` and
//! `Plot::mutants`.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use bytes::{BufMut, Bytes, BytesMut};
use monad_mcp_common::spec::{ProposalHeader as _, ValidatorData as _};
use monad_mcp_node::{common::NodeCredential, da};
use monad_pq_api::{
    Component, Entry, EpochHandle, Lane, Lanes, Metablock, NodeId, ProposalId, ProposalScope, Slot,
    SlotLifecycle, Timestamp, TimestampDelta, WirePriority,
    chain_sync::{ChainHash, ChainPrefix, ChainSyncConfig, ChainSyncMessage, ChainVote},
    da::Scheme,
    ledger::StateRoot,
    network::WireOutbound,
    state_sync::StateSyncMessage,
};
use monad_pq_cadence::{CadenceWireMsg, LaneMessage, PathEntry, WindowMessage};
use monad_pq_coda::{Choice, CodaMessage, DUMMY_VIEW, Step, View};
use monad_pq_net::wire::WireMessage;
use monad_pq_node::{Node, NodeOutput, NodeStores, config::Config, router::Observation};

use crate::{
    harness::{Factory, SimInbound, SimNode, SimOutput, Validator, da_scope},
    mutation::{decode, mutate},
    sweep::Draw,
};

pub type Pid = [u8; 32];

// What the plot may do; a reduced case turns the rest off.
#[derive(Clone, Copy, Debug)]
pub struct Arms {
    // of eight slots, those attacked
    pub slots_in_8: u64,
    pub equivocate: bool,
    pub withhold: bool,
    // needs a hollow scheme
    pub taint: bool,
    pub vote: bool,
    pub coda: bool,
    pub windows: bool,
    pub sync: bool,
    // messages at the instant of a deadline; needs `Plot::latency`
    pub edges: bool,
    pub mutate: bool,
    // In place of the drawn plans: so many get a second root and the votes for
    // it, but from the path votes on only one of them hears of it.
    pub second_root: Option<usize>,
}

impl Arms {
    pub const ALL: Self = Self {
        slots_in_8: 6,
        equivocate: true,
        withhold: true,
        taint: true,
        vote: true,
        coda: true,
        windows: true,
        sync: true,
        edges: true,
        mutate: false,
        second_root: None,
    };

    pub const NONE: Self = Self {
        slots_in_8: 8,
        equivocate: false,
        withhold: false,
        taint: false,
        vote: false,
        coda: false,
        windows: false,
        sync: false,
        edges: false,
        mutate: false,
        second_root: None,
    };
}

// an envelope that a member sent, for the checks
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Envelope {
    pub scope: ProposalScope,
    pub second: bool,
    pub valid: bool,
}

pub type EnvelopeLog = Arc<Mutex<BTreeMap<Pid, Envelope>>>;

// the broken messages that the members sent, for the checks
#[derive(Default, Debug)]
pub struct Mutants {
    pub sent: AtomicU64,
    pub decodable: AtomicU64,
}

#[derive(Clone)]
pub struct Plot {
    pub seed: u64,
    pub members: BTreeSet<NodeId>,
    // the correct validators
    pub others: Vec<NodeId>,
    pub epoch: EpochHandle,
    pub credentials: BTreeMap<NodeId, NodeCredential>,
    pub scheme: Scheme,
    pub delta: TimestampDelta,
    // of every link, if all are the same
    pub latency: Option<TimestampDelta>,
    // of the correct proposers, before the deadline
    pub lead: TimestampDelta,
    pub arms: Arms,
    pub log: EnvelopeLog,
    pub mutants: Arc<Mutants>,
}

// how the members answer what they hear of one step
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    // by side, planned; in Coda every step of a view at once
    Sides,
    // each sender hears its own words
    Mirror,
    // the second side hears what was said, the first one something else
    Tip,
    // a value drawn for every receiver
    Random,
    Silent,
}

fn mode(draw: &mut Draw) -> Mode {
    match draw.within(0..8) {
        0..3 => Mode::Sides,
        3..5 => Mode::Mirror,
        5 => Mode::Tip,
        6 => Mode::Random,
        _ => Mode::Silent,
    }
}

// who gets the chunks of the first envelope of a lane
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Spread {
    Everyone,
    // the second side gets the second envelope
    Halves,
    // the first side alone; the second one gets nothing
    Side,
    // everyone, of eight chunks this many
    Partly(u64),
    HeaderOnly,
    Nothing,
}

#[derive(Clone, Debug)]
struct SlotPlan {
    side_b: BTreeSet<NodeId>,
    votes: Mode,
    path_votes: Mode,
    finalized: Mode,
    // quarters of Delta after the deadline, or before it
    vote_at: i64,
    path_at: i64,
    finalized_at: i64,
    edge: Option<Edge>,
}

// How many Delta after the deadline the messages of a slot arrive, to the
// instant, at the first side and at the second.
#[derive(Clone, Copy, Debug)]
struct Edge {
    vote: [u64; 2],
    path: [u64; 2],
    finalized: [u64; 2],
    // of the second side; the first one has the envelopes in time
    envelope: u64,
}

#[derive(Clone, Copy, Debug)]
struct LanePlan {
    spread: Spread,
    len: usize,
    // of the first envelope and of the second
    valid: [bool; 2],
    // quarters of Delta before the deadline
    lead: i64,
    coda: Mode,
    // the answers wait for the timer of the view
    held: bool,
    // which path entry is claimed fast, by side
    fast: [bool; 2],
    // chunks of others are kept from everyone, not only from the second side
    stingy: bool,
}

fn mix(parts: [u64; 4]) -> Draw {
    let mut draw = Draw(0);
    for part in parts {
        draw.0 ^= part;
        draw.0 = draw.next();
    }
    draw
}

const SLOT_PLAN: u64 = 1;
const LANE_PLAN: u64 = 2;
const PAYLOAD: u64 = 3;
const GHOST: u64 = 4;
const WINDOW_PLAN: u64 = 5;
const EDGE_PLAN: u64 = 6;
const CHAIN_PLAN: u64 = 7;
const ANSWER_PLAN: u64 = 8;

// the slots over which the members keep to one way of voting for the chain
const CHAIN_STRETCH: u64 = 16;

// what the chain votes of a stretch of slots say
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ChainVotes {
    // the hash of the chain
    True,
    // the second side hears another hash
    Split,
    // everyone hears another hash of every second cap
    Wrong,
    // one vote, and then silence
    Once,
}

// how a member answers a validator that asks it for a part of the chain
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Answer {
    True,
    // the metablocks without the first one; a proposal is whole
    Headless,
    Late,
    Lie,
    Nothing,
}

impl Plot {
    pub fn attacks(&self, slot: Slot) -> bool {
        mix([self.seed, SLOT_PLAN, slot.0, 0]).within(0..8) < self.arms.slots_in_8
    }

    fn slot(&self, slot: Slot) -> SlotPlan {
        let mut draw = mix([self.seed, SLOT_PLAN, slot.0, 1]);
        let mut others = self.others.clone();
        for i in 1..others.len() {
            others.swap(i, draw.within(0..i as u64 + 1) as usize);
        }
        if let Some(size) = self.arms.second_root {
            return SlotPlan {
                side_b: others.into_iter().take(size).collect(),
                votes: Mode::Sides,
                path_votes: Mode::Sides,
                finalized: Mode::Silent,
                vote_at: 0,
                path_at: 0,
                finalized_at: 0,
                edge: None,
            };
        }
        let size = match draw.within(0..4) {
            0 => 1,
            1 => others.len() - 1,
            _ => others.len() / 2,
        };
        let planned = |mode| match mode {
            // a vote has no words to answer yet, and one step has no views
            Mode::Tip => Mode::Sides,
            mode => mode,
        };
        SlotPlan {
            side_b: others.into_iter().take(size.max(1)).collect(),
            votes: planned(mode(&mut draw)),
            path_votes: planned(mode(&mut draw)),
            finalized: planned(mode(&mut draw)),
            vote_at: draw.within(0..12) as i64 - 4,
            path_at: draw.within(0..16) as i64 - 4,
            finalized_at: draw.within(0..24) as i64,
            edge: self.edge(slot),
        }
    }

    // the validators that get the second root of a slot
    pub fn second_side(&self, slot: Slot) -> BTreeSet<NodeId> {
        self.slot(slot).side_b
    }

    // the plan from the path votes on
    fn ending(&self, slot: Slot) -> SlotPlan {
        let mut plan = self.slot(slot);
        if self.arms.second_root.is_some() {
            plan.side_b = plan.side_b.pop_first().into_iter().collect();
        }
        plan
    }

    fn edge(&self, slot: Slot) -> Option<Edge> {
        let mut draw = mix([self.seed, EDGE_PLAN, slot.0, 0]);
        if !self.arms.edges || self.latency.is_none() || !draw.one_in(3) {
            return None;
        }
        let mut by_side = |range: Range<u64>| [0, 1].map(|_| draw.within(range.clone()));
        Some(Edge {
            vote: by_side(0..3),
            path: by_side(1..3),
            finalized: by_side(1..4),
            envelope: by_side(0..3)[0],
        })
    }

    fn chain_votes(&self, cap: Slot) -> ChainVotes {
        let mut draw = mix([self.seed, CHAIN_PLAN, cap.0 / CHAIN_STRETCH, 0]);
        match draw.within(0..4) {
            0 => ChainVotes::True,
            1 => ChainVotes::Split,
            2 => ChainVotes::Wrong,
            _ => ChainVotes::Once,
        }
    }

    // a late answer comes just before Chain Sync asks another validator
    fn late_answer(&self) -> TimestampDelta {
        let timeout = ChainSyncConfig::new(self.delta).request_timeout;
        TimestampDelta::from_nanos(timeout.as_nanos() / 10 * 9)
    }

    // one way for each member and asker
    pub fn answer(&self, me: NodeId, asker: NodeId) -> Answer {
        let mut draw = mix([self.seed, ANSWER_PLAN, u64::from(me), u64::from(asker)]);
        match draw.within(0..6) {
            0 if draw.one_in(3) => Answer::True,
            0 => Answer::Headless,
            1 => Answer::Late,
            2 | 3 => Answer::Nothing,
            _ => Answer::Lie,
        }
    }

    // How long to hold back an answer to the first message of a view, so that
    // it arrives with the end of the view, or 1 ms before it.
    fn hold(&self, view: View, draw: &mut Draw) -> TimestampDelta {
        let latency = self.latency.unwrap_or(self.delta).as_nanos();
        let length = if view == DUMMY_VIEW { 2 } else { 5 } * self.delta.as_nanos();
        let early = draw.within(0..2) * 1_000_000;
        TimestampDelta::from_nanos(length.saturating_sub(2 * latency + early))
    }

    fn lane(&self, slot: Slot, lane: Lane) -> LanePlan {
        let mut draw = mix([self.seed, LANE_PLAN, slot.0, usize::from(lane) as u64]);
        let spread = match draw.within(0..10) {
            0..2 => Spread::Everyone,
            2..6 if self.arms.equivocate => Spread::Halves,
            6..8 if self.arms.withhold => Spread::Side,
            8 if self.arms.withhold => Spread::Partly(draw.within(3..8)),
            9 if self.arms.withhold && draw.one_in(2) => Spread::HeaderOnly,
            9 if self.arms.withhold => Spread::Nothing,
            _ => Spread::Everyone,
        };
        if self.arms.second_root.is_some() {
            return LanePlan {
                spread: Spread::Halves,
                len: 10 << 10,
                valid: [true; 2],
                lead: 8,
                coda: Mode::Sides,
                held: false,
                fast: [true; 2],
                stingy: false,
            };
        }
        let invalid = self.arms.taint && draw.one_in(3);
        LanePlan {
            spread,
            len: draw.within(10 << 10..40 << 10) as usize,
            valid: [!invalid, !(self.arms.taint && draw.one_in(3))],
            lead: draw.within(1..9) as i64,
            coda: mode(&mut draw),
            held: draw.one_in(4),
            fast: [!draw.one_in(4), !draw.one_in(4)],
            stingy: draw.one_in(2),
        }
    }

    // the first envelope (0) or the second (1) of a member's lane
    fn envelope(
        &self,
        scope: ProposalScope,
        proposer: NodeId,
        which: usize,
    ) -> da::FirstHopDissemination {
        let plan = self.lane(scope.slot, scope.lane);
        let lane = usize::from(scope.lane) as u64;
        let mut draw = mix([self.seed, PAYLOAD, scope.slot.0, lane << 1 | which as u64]);
        let mut payload = BytesMut::with_capacity(plan.len + 8);
        while payload.len() < plan.len {
            payload.put_u64(draw.next());
        }
        let validators = self.epoch.validators_at(scope.slot).expect("in range");
        let built = da::FirstHopDissemination::build(
            self.scheme,
            scope,
            &payload.freeze(),
            &self.credentials[&proposer],
            &validators,
        );
        let built = built.expect("the payload fits");
        if !plan.valid[which] {
            da::taint(built.header());
        }
        built
    }

    // a proposal that nobody has
    fn ghost(&self, scope: ProposalScope) -> ProposalId {
        let lane = usize::from(scope.lane) as u64;
        let mut draw = mix([self.seed, GHOST, scope.slot.0, lane]);
        let mut pid = [0u8; 32];
        for part in pid.chunks_mut(8) {
            part.copy_from_slice(&draw.next().to_le_bytes());
        }
        alloy_rlp::decode_exact(alloy_rlp::encode(pid)).expect("32 bytes")
    }

    // with the second side, and whether the answers are held back
    fn window(&self, first: Slot) -> (Mode, BTreeSet<NodeId>, bool) {
        let mut draw = mix([self.seed, WINDOW_PLAN, first.0, 0]);
        let mode = mode(&mut draw);
        (mode, self.slot(first).side_b, draw.one_in(4))
    }

    fn leader(&self, slot: Slot, view: View) -> Option<NodeId> {
        let validators = self.epoch.validators_at(slot).ok()?;
        let turn = view.checked_sub(1)? % validators.len() as u64;
        let index = validators.indices().nth(turn as usize)?;
        Some(*validators.node_id(index))
    }
}

// a message of a Coda instance as a member hears it
struct Heard<'a, V> {
    slot: Slot,
    side_b: &'a BTreeSet<NodeId>,
    from: NodeId,
    message: CodaMessage<V>,
    // the first message of the view, and of the step in the view
    first_of_view: bool,
    first_of_step: bool,
}

// What a member says after it heard `heard`: to whom, and what. `palette`
// holds the value for the first side, the one for the second, and others.
fn retorts<V: Copy + PartialEq>(
    plot: &Plot,
    me: NodeId,
    mode: Mode,
    draw: &mut Draw,
    heard: &Heard<'_, V>,
    palette: &[V],
) -> Vec<(NodeId, CodaMessage<V>)> {
    let mut retorts = Vec::new();
    let &Heard {
        slot,
        side_b,
        from,
        message: ref heard,
        first_of_view,
        first_of_step,
    } = heard;
    let view = heard.view;
    let by_side = |to: &NodeId| palette[usize::from(side_b.contains(to))];
    let mut say = |to: NodeId, step, view, value| {
        retorts.push((to, CodaMessage { step, view, value }));
    };
    // a member that leads lies to each side, whatever the mode
    if first_of_view && mode != Mode::Silent {
        for led in [view, view.saturating_add(1)] {
            if plot.leader(slot, led) == Some(me) {
                for to in &plot.others {
                    say(*to, Step::Proposal, led, by_side(to));
                }
            }
        }
    }
    match mode {
        Mode::Sides if first_of_view => {
            for to in &plot.others {
                let value = by_side(to);
                for step in [Step::Vote1, Step::Vote2, Step::Candidate, Step::Safe] {
                    say(*to, step, view, value);
                }
                for step in [Step::Candidate, Step::Safe, Step::Vote1] {
                    say(*to, step, view.saturating_add(1), value);
                }
            }
        }
        Mode::Mirror => say(from, heard.step, view, heard.value),
        Mode::Tip if first_of_step => {
            let other = palette.iter().find(|value| **value != heard.value);
            for to in &plot.others {
                if side_b.contains(to) {
                    say(*to, heard.step, view, heard.value);
                } else if let Some(other) = other {
                    say(*to, heard.step, view, *other);
                }
            }
        }
        Mode::Random if first_of_step => {
            for to in &plot.others {
                let value = palette[draw.within(0..palette.len() as u64) as usize];
                if !draw.one_in(4) {
                    say(*to, heard.step, view, value);
                }
            }
        }
        _ => {}
    }
    retorts
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Act {
    Disseminate(Slot, Lane, Side),
    Vote(Slot, Side),
    PathVote(Slot, Side),
    Finalized(Slot, Side),
}

// to whom
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Side {
    Both,
    First,
    Second,
}

impl Side {
    fn of(self, others: &[NodeId], side_b: &BTreeSet<NodeId>) -> Vec<NodeId> {
        let is_in = |to: &&NodeId| match self {
            Self::Both => true,
            Self::First => !side_b.contains(to),
            Self::Second => side_b.contains(to),
        };
        others.iter().filter(is_in).copied().collect()
    }
}

struct Colluder {
    me: NodeId,
    plot: Arc<Plot>,
    inner: Box<dyn Validator>,
    outbox: VecDeque<SimOutput>,
    now: Timestamp,
    // messages held back, by the time they leave
    later: BTreeMap<Timestamp, Vec<SimOutput>>,
    // the stretches of slots with the one chain vote sent
    voted: BTreeSet<u64>,
    agenda: BTreeSet<(Timestamp, Act)>,
    planned: BTreeSet<Slot>,
    // the proposals of the members' lanes, and those seen of the others
    pids: BTreeMap<(Slot, usize), [ProposalId; 2]>,
    seen: BTreeMap<(Slot, usize), ProposalId>,
    // a hollow message is gone with the last node that holds it
    held: Vec<da::FirstHopDissemination>,
    // what it reacted to: the slot, the lane or 255 for a window, the view,
    // and the step or 255 for the view itself
    heard: BTreeSet<(Slot, u8, View, u8)>,
    draw: Draw,
    // the last payload that came or went, to splice
    last: Bytes,
}

const NO_LANE: u8 = u8::MAX;
const NO_STEP: u8 = u8::MAX;

// a scope has no order
fn key(scope: ProposalScope) -> (Slot, usize) {
    (scope.slot, usize::from(scope.lane))
}

fn shifted(at: Timestamp, delta: TimestampDelta, quarters: i64) -> Timestamp {
    let quarter = delta.as_nanos() / 4;
    let by = TimestampDelta::from_nanos(quarter * quarters.unsigned_abs());
    if quarters < 0 {
        at.saturating_sub_delta(by)
    } else {
        at + by
    }
}

impl Colluder {
    fn send(&mut self, to: NodeId, message: WireMessage) {
        self.push(vec![to], message, WirePriority::High);
    }

    fn push(&mut self, to: Vec<NodeId>, message: WireMessage, qos: WirePriority) {
        if self.plot.arms.mutate {
            self.push_mutated(&to, &message, qos);
        }
        let outbound = WireOutbound { to, message, qos };
        self.outbox.push_back(NodeOutput::Transport(outbound));
    }

    fn push_after(&mut self, held: TimestampDelta, outbound: WireOutbound<WireMessage>) {
        let at = self.now + held;
        let output = NodeOutput::Transport(outbound);
        self.later.entry(at).or_default().push(output);
    }

    // one broken copy, ahead of the message itself: the first message counts
    fn push_mutated(&mut self, to: &[NodeId], message: &WireMessage, qos: WirePriority) {
        if self.draw.one_in(3) && !to.is_empty() {
            let to = to[self.draw.within(0..to.len() as u64) as usize];
            self.push_mutant(to, message, qos);
        }
        self.last = message.payload().clone();
    }

    fn push_mutant(&mut self, to: NodeId, message: &WireMessage, qos: WirePriority) {
        let bytes = mutate(message.payload(), &self.last, &mut self.draw);
        let mutant = WireMessage::from_parts(message.tag(), bytes.into());
        let mutants = &self.plot.mutants;
        if mutant != *message {
            mutants.sent.fetch_add(1, Ordering::Relaxed);
            if decode(mutant.clone()).is_some() {
                mutants.decodable.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.outbox.push_back(NodeOutput::Transport(WireOutbound {
            to: vec![to],
            message: mutant,
            qos,
        }));
    }

    fn say(&mut self, to: NodeId, message: CadenceWireMsg) {
        self.send(to, WireMessage::Cadence(alloy_rlp::encode(message).into()));
    }

    // now, or at the end of the view
    fn retort(&mut self, to: NodeId, message: CadenceWireMsg, held: Option<TimestampDelta>) {
        let Some(held) = held else {
            self.say(to, message);
            return;
        };
        let outbound = WireOutbound {
            to: vec![to],
            message: WireMessage::Cadence(alloy_rlp::encode(message).into()),
            qos: WirePriority::High,
        };
        self.push_after(held, outbound);
    }

    fn proposer(&self, slot: Slot, lane: Lane) -> Option<NodeId> {
        self.plot.epoch.proposers_at(slot).ok()?.proposer(lane)
    }

    fn num_lanes(&self, slot: Slot) -> usize {
        let proposers = self.plot.epoch.proposers_at(slot);
        proposers.expect("in range").num_lanes()
    }

    // The values the members name for a lane: the first side's, the second
    // side's, then more. A lane without a proposer has none but ⊥.
    fn palette(&self, slot: Slot, lane: Lane) -> Vec<Entry> {
        let scope = ProposalScope::new(slot, lane);
        let ghost = Entry::Included(self.plot.ghost(scope));
        if self.proposer(slot, lane).is_none() {
            return vec![Entry::Excluded; 2];
        }
        match self.pids.get(&key(scope)) {
            Some([a, b]) => {
                let halves = self.plot.lane(slot, lane).spread == Spread::Halves;
                let b = if halves {
                    Entry::Included(*b)
                } else {
                    Entry::Excluded
                };
                vec![Entry::Included(*a), b, Entry::Excluded, ghost]
            }
            None => {
                let seen = self.seen.get(&key(scope)).copied();
                vec![Entry::from(seen), Entry::Excluded, ghost]
            }
        }
    }

    fn metablock(&mut self, slot: Slot, mode: Mode, plan: &SlotPlan, to: NodeId) -> Metablock {
        let mut draw = Draw(self.draw.next());
        Lanes::new(self.num_lanes(slot), |lane| {
            let palette = self.palette(slot, lane);
            let choice = match mode {
                Mode::Random => draw.within(0..palette.len() as u64) as usize,
                _ => usize::from(plan.side_b.contains(&to)),
            };
            palette[choice]
        })
    }

    fn open(&mut self, slot: Slot, deadline: Timestamp) {
        if !self.plot.attacks(slot) || !self.planned.insert(slot) {
            return;
        }
        let plan = self.plot.slot(slot);
        let delta = self.plot.delta;
        let latency = self.plot.latency.unwrap_or(TimestampDelta::ZERO);
        let arriving =
            |deltas: u64| (deadline + delta * deltas as usize).saturating_sub_delta(latency);
        for lane in (0..self.num_lanes(slot)).map(|lane| Lane::new_unchecked(lane as u8)) {
            let Some(proposer) = self.proposer(slot, lane) else {
                continue;
            };
            if !self.plot.members.contains(&proposer) {
                continue;
            }
            let scope = ProposalScope::new(slot, lane);
            let pids =
                [0, 1].map(|which| self.plot.envelope(scope, proposer, which).header().pid());
            self.pids.insert(key(scope), pids);
            // as early as a correct proposer, or up to 2 Delta before the deadline
            let lead = self.plot.lane(slot, lane).lead;
            let at = if lead == 1 {
                deadline.saturating_sub_delta(self.plot.lead)
            } else {
                shifted(deadline, delta, -lead)
            };
            let Some(edge) = plan.edge else {
                self.agenda
                    .insert((at, Act::Disseminate(slot, lane, Side::Both)));
                continue;
            };
            self.agenda.extend([
                (at, Act::Disseminate(slot, lane, Side::First)),
                (
                    arriving(edge.envelope),
                    Act::Disseminate(slot, lane, Side::Second),
                ),
            ]);
        }
        if !self.plot.arms.vote {
            return;
        }
        if let Some(edge) = plan.edge {
            for (i, side) in [Side::First, Side::Second].into_iter().enumerate() {
                self.agenda.extend([
                    (arriving(edge.vote[i]), Act::Vote(slot, side)),
                    (arriving(edge.path[i]), Act::PathVote(slot, side)),
                    (arriving(edge.finalized[i]), Act::Finalized(slot, side)),
                ]);
            }
            return;
        }
        for (act, quarters) in [
            (Act::Vote(slot, Side::Both), plan.vote_at),
            (Act::PathVote(slot, Side::Both), 4 + plan.path_at),
            (Act::Finalized(slot, Side::Both), 4 + plan.finalized_at),
        ] {
            self.agenda
                .insert((shifted(deadline, delta, quarters), act));
        }
    }

    fn act(&mut self, act: Act) {
        match act {
            Act::Disseminate(slot, lane, side) => {
                self.disseminate(ProposalScope::new(slot, lane), side);
            }
            Act::Vote(slot, side) => {
                let plan = self.plot.slot(slot);
                if matches!(plan.votes, Mode::Mirror | Mode::Silent) {
                    return;
                }
                let key = self.plot.credentials[&self.me].vote_key.clone();
                for to in side.of(&self.plot.others, &plan.side_b) {
                    let entries = self.metablock(slot, plan.votes, &plan, to);
                    self.say(to, CadenceWireMsg::signed_vote(slot, entries, &key));
                }
            }
            Act::PathVote(slot, side) => {
                let plan = self.plot.ending(slot);
                if matches!(plan.path_votes, Mode::Mirror | Mode::Silent) {
                    return;
                }
                let key = self.plot.credentials[&self.me].vote_key.clone();
                for to in side.of(&self.plot.others, &plan.side_b) {
                    let side = usize::from(plan.side_b.contains(&to));
                    let entries = self.metablock(slot, plan.path_votes, &plan, to);
                    let entries = entries.map_indexed(|lane, entry| {
                        if self.plot.lane(slot, lane).fast[side] {
                            PathEntry::Fast(entry)
                        } else {
                            PathEntry::Fallback(entry)
                        }
                    });
                    self.say(to, CadenceWireMsg::signed_path_vote(slot, entries, &key));
                }
            }
            Act::Finalized(slot, side) => {
                let plan = self.plot.ending(slot);
                if matches!(plan.finalized, Mode::Mirror | Mode::Silent) {
                    return;
                }
                for to in side.of(&self.plot.others, &plan.side_b) {
                    let metablock = self.metablock(slot, plan.finalized, &plan, to);
                    self.say(to, CadenceWireMsg::Finalized { slot, metablock });
                }
            }
        }
    }

    // the envelopes of a member's lane, to one side: all of it from the
    // proposer, and from the other members the chunks each of them owns
    fn disseminate(&mut self, scope: ProposalScope, side: Side) {
        let plot = self.plot.clone();
        let (slot, lane) = (scope.slot, scope.lane);
        let proposer = self.proposer(slot, lane).expect("a member's lane");
        let plan = plot.lane(slot, lane);
        let side_b = plot.slot(slot).side_b;
        let own = proposer == self.me;
        let others = side.of(&plot.others, &side_b);
        for which in [0, 1] {
            let audience: Vec<NodeId> = match (plan.spread, which) {
                (Spread::Nothing, _) => continue,
                (Spread::Halves, _) => {
                    let of_side = |to: &&NodeId| side_b.contains(to) == (which == 1);
                    others.iter().filter(of_side).copied().collect()
                }
                (_, 1) => continue,
                (Spread::Side, _) => {
                    let first = |to: &&NodeId| !side_b.contains(to);
                    others.iter().filter(first).copied().collect()
                }
                _ => others.clone(),
            };
            let envelope = plot.envelope(scope, proposer, which);
            if own {
                let pid = *envelope.header().pid().as_bytes();
                let sent = Envelope {
                    scope,
                    second: which == 1,
                    valid: plan.valid[which],
                };
                plot.log.lock().expect("not poisoned").insert(pid, sent);
                // every correct validator may learn that the envelope exists
                let header_to = match plan.spread {
                    Spread::Side => others.clone(),
                    _ => audience.clone(),
                };
                let message = WireMessage::SignedHeader(envelope.signed_header_msg().write());
                self.push(header_to, message, WirePriority::High);
            }
            if plan.spread == Spread::HeaderOnly {
                self.held.push(envelope);
                continue;
            }
            // the proposer owns the chunks that are in no share
            let mut mine = envelope.whole();
            let shares = envelope.into_disseminations(&[]);
            if own {
                self.held.push(plot.envelope(scope, proposer, which));
                for (owner, share) in shares {
                    let theirs: BTreeSet<_> = share.chunks.iter().map(|(id, _)| *id).collect();
                    mine.chunks.retain(|(id, _)| !theirs.contains(id));
                    if audience.contains(&owner) {
                        self.send_chunks(plan.spread, vec![owner], &share);
                    }
                }
            } else {
                let share = shares.into_iter().find(|(owner, _)| *owner == self.me);
                let Some((_, share)) = share else {
                    continue;
                };
                mine = share;
            }
            self.send_chunks(plan.spread, audience, &mine);
        }
    }

    fn send_chunks(&mut self, spread: Spread, to: Vec<NodeId>, share: &da::Dissemination) {
        for frame in share.write() {
            let kept = match spread {
                Spread::Partly(of_eight) => self.draw.within(0..8) < of_eight,
                _ => true,
            };
            if kept {
                self.push(to.clone(), WireMessage::Chunk(frame), WirePriority::High);
            }
        }
    }

    fn hear(&mut self, from: NodeId, message: &WireMessage) {
        if self.plot.members.contains(&from) {
            return;
        }
        if let Some(scope) = da_scope(message) {
            self.note_header(scope, from, message);
            return;
        }
        let WireMessage::Cadence(bytes) = message else {
            return;
        };
        let Ok(message) = alloy_rlp::decode_exact::<CadenceWireMsg>(bytes) else {
            return;
        };
        match message {
            CadenceWireMsg::Window { slot, message } if self.plot.arms.windows => {
                self.hear_window(from, slot, message);
            }
            CadenceWireMsg::Vote { slot, entries, .. } if self.mirrors(slot, |plan| plan.votes) => {
                if self.heard.insert((slot, NO_LANE, u64::from(from), 0)) {
                    let key = self.plot.credentials[&self.me].vote_key.clone();
                    self.say(from, CadenceWireMsg::signed_vote(slot, entries, &key));
                }
            }
            CadenceWireMsg::PathVote { slot, entries, .. }
                if self.mirrors(slot, |plan| plan.path_votes) =>
            {
                if self.heard.insert((slot, NO_LANE, u64::from(from), 1)) {
                    let key = self.plot.credentials[&self.me].vote_key.clone();
                    self.say(from, CadenceWireMsg::signed_path_vote(slot, entries, &key));
                }
            }
            CadenceWireMsg::Finalized { slot, metablock }
                if self.mirrors(slot, |plan| plan.finalized) =>
            {
                if self.heard.insert((slot, NO_LANE, u64::from(from), 2)) {
                    self.say(from, CadenceWireMsg::Finalized { slot, metablock });
                }
            }
            CadenceWireMsg::Coda { slot, messages }
                if self.plot.arms.coda && self.plot.attacks(slot) =>
            {
                for LaneMessage { lane, message } in messages {
                    self.hear_coda(from, slot, lane, message);
                }
            }
            _ => {}
        }
    }

    fn mirrors(&self, slot: Slot, mode: impl Fn(&SlotPlan) -> Mode) -> bool {
        self.plot.arms.vote
            && self.plot.attacks(slot)
            && mode(&self.plot.slot(slot)) == Mode::Mirror
    }

    // whether the view, and the step in it, are new here
    fn is_first(&mut self, slot: Slot, lane: u8, view: View, step: Step) -> (bool, bool) {
        let step = step as u8;
        let of_view = self.heard.insert((slot, lane, view, NO_STEP));
        (of_view, self.heard.insert((slot, lane, view, step)))
    }

    fn hear_coda(
        &mut self,
        from: NodeId,
        slot: Slot,
        lane: Lane,
        heard: CodaMessage<Choice<Entry>>,
    ) {
        if self.proposer(slot, lane).is_none() {
            return;
        }
        let (first_of_view, first_of_step) =
            self.is_first(slot, usize::from(lane) as u8, heard.view, heard.step);
        let mut palette: Vec<Choice<Entry>> = self
            .palette(slot, lane)
            .into_iter()
            .map(Choice::Value)
            .collect();
        if heard.view != DUMMY_VIEW || heard.step == Step::Vote2 {
            palette.push(Choice::Empty);
        }
        let plot = self.plot.clone();
        let LanePlan { coda, held, .. } = plot.lane(slot, lane);
        let held = held.then(|| plot.hold(heard.view, &mut self.draw));
        let heard = Heard {
            slot,
            side_b: &plot.ending(slot).side_b,
            from,
            message: heard,
            first_of_view,
            first_of_step,
        };
        for (to, message) in retorts(&plot, self.me, coda, &mut self.draw, &heard, &palette) {
            let messages = vec![LaneMessage { lane, message }];
            self.retort(to, CadenceWireMsg::Coda { slot, messages }, held);
        }
    }

    fn hear_window(&mut self, from: NodeId, slot: Slot, message: WindowMessage) {
        let plot = self.plot.clone();
        let (mode, side_b, held) = plot.window(slot);
        let heard = match message {
            WindowMessage::Coda(heard) => heard,
            WindowMessage::Finalized(deadline) => {
                let first = self.heard.insert((slot, NO_LANE, u64::from(from), 3));
                if first && mode != Mode::Silent {
                    let later = deadline.checked_add_delta(TimestampDelta::from_millis(500));
                    let wrong = later.unwrap_or(deadline);
                    let to_side = side_b.contains(&from);
                    let deadline = if to_side { wrong } else { deadline };
                    let message = WindowMessage::Finalized(deadline);
                    self.say(from, CadenceWireMsg::Window { slot, message });
                }
                return;
            }
        };
        let (first_of_view, first_of_step) = self.is_first(slot, NO_LANE, heard.view, heard.step);
        let value = heard.value;
        let palette = [
            value,
            value
                .checked_add_delta(TimestampDelta::from_millis(500))
                .unwrap_or(value),
            value.saturating_sub_delta(TimestampDelta::from_millis(500)),
            Timestamp::from_nanos(0),
            Timestamp::from_nanos(u128::from(u64::MAX)),
        ];
        let held = held.then(|| plot.hold(heard.view, &mut self.draw));
        let heard = Heard {
            slot,
            side_b: &side_b,
            from,
            message: heard,
            first_of_view,
            first_of_step,
        };
        for (to, message) in retorts(&plot, self.me, mode, &mut self.draw, &heard, &palette) {
            let message = WindowMessage::Coda(message);
            self.retort(to, CadenceWireMsg::Window { slot, message }, held);
        }
    }

    // what the inner node sends goes out as it is, changed, or not at all
    fn filter(&mut self, outbound: WireOutbound<WireMessage>) {
        let WireOutbound {
            mut to,
            mut message,
            qos,
        } = outbound;
        let plot = self.plot.clone();
        if let Some(scope) = da_scope(&message)
            && plot.attacks(scope.slot)
        {
            let proposer = self.proposer(scope.slot, scope.lane);
            if proposer.is_some_and(|proposer| plot.members.contains(&proposer)) {
                return;
            }
            if plot.arms.withhold {
                if plot.lane(scope.slot, scope.lane).stingy {
                    return;
                }
                let side_b = plot.slot(scope.slot).side_b;
                to.retain(|to| !side_b.contains(to));
            }
        }
        match &message {
            WireMessage::Cadence(bytes) => match alloy_rlp::decode_exact::<CadenceWireMsg>(bytes) {
                Ok(CadenceWireMsg::Window { .. }) if plot.arms.windows => return,
                Ok(CadenceWireMsg::Coda { slot, .. }) if plot.arms.coda && plot.attacks(slot) => {
                    return;
                }
                Ok(
                    CadenceWireMsg::Vote { slot, .. }
                    | CadenceWireMsg::PathVote { slot, .. }
                    | CadenceWireMsg::Finalized { slot, .. },
                ) if plot.arms.vote && plot.attacks(slot) => return,
                _ => {}
            },
            WireMessage::ChainSync(bytes) if plot.arms.sync => {
                let said = alloy_rlp::decode_exact(bytes).expect("own");
                self.speak_of_the_chain(to, said, qos);
                return;
            }
            WireMessage::StateSync(bytes) if plot.arms.sync => {
                let mut said = alloy_rlp::decode_exact(bytes).expect("own");
                let wrong = StateRoot([0xEE; 32]);
                match &mut said {
                    StateSyncMessage::StateVote(vote) => vote.state_root = wrong,
                    StateSyncMessage::StateResp(response) => {
                        response.data.state.state_root = wrong;
                    }
                    StateSyncMessage::StateReq(_) => {}
                }
                message = WireMessage::StateSync(alloy_rlp::encode(said).into());
            }
            _ => {}
        }
        if !to.is_empty() {
            self.push(to, message, qos);
        }
    }

    // a Chain Sync message of the inner node, by receiver
    fn speak_of_the_chain(&mut self, to: Vec<NodeId>, said: ChainSyncMessage, qos: WirePriority) {
        let encode = |said| WireMessage::ChainSync(alloy_rlp::encode(said).into());
        match said {
            ChainSyncMessage::Vote(vote) => {
                let cap = vote.prefix.cap;
                let hash = ChainHash([0xEE; 32]);
                let wrong = ChainSyncMessage::Vote(ChainVote {
                    prefix: ChainPrefix { cap, hash },
                    ..vote
                });
                let side_b = self.plot.slot(cap).side_b;
                let (lied, told) = match self.plot.chain_votes(cap) {
                    ChainVotes::True => (vec![], to),
                    ChainVotes::Split => to.into_iter().partition(|to| side_b.contains(to)),
                    ChainVotes::Wrong if cap.0 % 2 == 0 => (to, vec![]),
                    ChainVotes::Wrong => (vec![], to),
                    ChainVotes::Once if self.voted.insert(cap.0 / CHAIN_STRETCH) => (vec![], to),
                    ChainVotes::Once => return,
                };
                for (to, vote) in [(lied, wrong), (told, ChainSyncMessage::Vote(vote))] {
                    if !to.is_empty() {
                        self.push(to, encode(vote), qos);
                    }
                }
            }
            ChainSyncMessage::ProposalResp { .. } | ChainSyncMessage::MetablockResp { .. } => {
                for asker in to {
                    let (to, said) = (vec![asker], said.clone());
                    match self.plot.answer(self.me, asker) {
                        Answer::True => self.push(to, encode(said), qos),
                        Answer::Headless => self.push(to, encode(headless(said)), qos),
                        Answer::Late => {
                            let message = encode(said);
                            let late = self.plot.late_answer();
                            self.push_after(late, WireOutbound { to, message, qos });
                        }
                        Answer::Lie => {
                            let lie = self.corrupt_chain(said);
                            self.push(to, encode(lie), qos);
                        }
                        Answer::Nothing => {}
                    }
                }
            }
            ChainSyncMessage::ProposalReq { .. } | ChainSyncMessage::MetablockReq { .. } => {
                self.push(to, encode(said), qos);
            }
        }
    }

    fn corrupt_chain(&mut self, mut said: ChainSyncMessage) -> ChainSyncMessage {
        match &mut said {
            ChainSyncMessage::ProposalResp { bytes, .. } => {
                *bytes = if self.draw.one_in(2) {
                    Bytes::new()
                } else {
                    Bytes::from_static(b"not the proposal")
                };
            }
            ChainSyncMessage::MetablockResp { prior, metablocks } => {
                let mut draw = Draw(self.draw.next());
                let slots = (prior.cap.0..).map(Slot);
                for (slot, metablock) in slots.zip(metablocks) {
                    let lanes = metablock.as_slice().len();
                    *metablock = Lanes::new(lanes, |lane| {
                        let palette = self.palette(slot, lane);
                        palette[draw.within(0..palette.len() as u64) as usize]
                    });
                }
            }
            _ => unreachable!("only an answer can lie"),
        }
        said
    }

    fn note_header(&mut self, scope: ProposalScope, from: NodeId, message: &WireMessage) {
        if self.proposer(scope.slot, scope.lane) != Some(from) {
            return;
        }
        let pid = match message {
            WireMessage::SignedHeader(frame) => da::SignedHeaderMsg::read(frame.clone())
                .map(|message| message.signed_header.header.pid()),
            WireMessage::Chunk(frame) => {
                da::Chunk::read(frame.clone()).map(|chunk| chunk.header.pid())
            }
            _ => return,
        };
        if let Ok(pid) = pid {
            self.seen.entry(key(scope)).or_insert(pid);
        }
    }

    fn drain(&mut self) {
        while let Some(output) = self.inner.poll() {
            match output {
                NodeOutput::Transport(outbound) => self.filter(outbound),
                NodeOutput::Observed(Observation::Lifecycle(SlotLifecycle::Opened {
                    slot,
                    deadline,
                })) => {
                    self.open(slot, deadline);
                    self.outbox.push_back(output);
                }
                output => self.outbox.push_back(output),
            }
        }
    }

    fn run_agenda(&mut self, now: Timestamp) {
        while let Some(held) = self.later.first_entry()
            && *held.key() <= now
        {
            self.outbox.extend(held.remove());
        }
        while let Some((at, act)) = self.agenda.first().copied()
            && at <= now
        {
            self.agenda.pop_first();
            self.act(act);
        }
    }
}

// the true answer without its first metablock, whose prior moves past it
fn headless(said: ChainSyncMessage) -> ChainSyncMessage {
    let ChainSyncMessage::MetablockResp {
        prior,
        mut metablocks,
    } = said
    else {
        return said;
    };
    if metablocks.is_empty() {
        return ChainSyncMessage::MetablockResp { prior, metablocks };
    }
    let first = metablocks.remove(0);
    let prior = prior.extend(&first);
    ChainSyncMessage::MetablockResp { prior, metablocks }
}

impl Component for Colluder {
    type Input = SimInbound;
    type Output = SimOutput;
    type PersistK = ();
    type PersistV = ();

    fn handle(&mut self, now: Timestamp, inbound: SimInbound) {
        self.now = now;
        self.hear(inbound.sender, &inbound.message);
        if self.plot.arms.mutate && self.draw.one_in(8) {
            // what others said, broken, under the own name
            let to = self.draw.within(0..self.plot.others.len() as u64) as usize;
            let to = self.plot.others[to];
            self.push_mutant(to, &inbound.message, WirePriority::High);
        }
        self.inner.handle(now, inbound);
        self.drain();
        self.run_agenda(now);
    }

    fn poll(&mut self) -> Option<SimOutput> {
        self.outbox.pop_front()
    }

    fn next_due(&self) -> Option<Timestamp> {
        let act = self.agenda.first().map(|(at, _)| *at);
        let held = self.later.keys().next().copied();
        let due = [self.inner.next_due(), act, held];
        due.into_iter().flatten().min()
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.now = now;
        if self.inner.next_due().is_some_and(|due| due <= now) {
            self.inner.handle_due(now);
        }
        self.drain();
        self.run_agenda(now);
    }

    fn recovered(&mut self, now: Timestamp) {
        self.now = now;
        self.inner.recovered(now);
        self.drain();
    }
}

impl Validator for Colluder {
    fn into_stores(self: Box<Self>) -> NodeStores {
        self.inner.into_stores()
    }
}

// member `id` of the plot
pub fn colluder(
    id: NodeId,
    config: impl Fn() -> Config + Send + 'static,
    plot: Arc<Plot>,
) -> SimNode {
    let factory: Factory = Box::new(move |stores| {
        let node: Node = Node::new(&config(), stores).expect("config builds");
        let node: Box<dyn Validator> = Box::new(Colluder {
            me: id,
            inner: Box::new(node),
            outbox: VecDeque::new(),
            now: Timestamp::GENESIS,
            later: BTreeMap::new(),
            voted: BTreeSet::new(),
            agenda: BTreeSet::new(),
            planned: BTreeSet::new(),
            pids: BTreeMap::new(),
            seen: BTreeMap::new(),
            held: Vec::new(),
            heard: BTreeSet::new(),
            draw: mix([plot.seed, u64::from(id), 0, 0]),
            last: Bytes::new(),
            plot: plot.clone(),
        });
        node
    });
    SimNode::new(id, factory)
}
