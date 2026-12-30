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

//! What a run promised, judged from what its correct validators did. The
//! checks return the violations and do not panic, so that a test can also
//! show that a run with too many faults has them.
//!
//! Every time limit is a sum of timers and message delays (`Timing`). A step
//! is judged from the latest step it waits for, so a late one is reported
//! once, and a slot falls back to the wide limit of Chain Sync only if a chain
//! certificate closed it first.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    sync::{Arc, Mutex},
    time::Duration,
};

use alloy_rlp::decode_exact;
use monad_mcp_common::spec::ValidatorData as _;
use monad_pq_api::{
    CommitPath, Entry, EpochHandle, Lane, Metablock, NodeId, ProposalScope, Slot, SlotLifecycle,
    Timestamp, TimestampDelta, ValidatorSet,
    chain_sync::{ChainSyncConfig, ChainSyncMessage},
    network::WireOutbound,
};
use monad_pq_coda::{DUMMY_VIEW, Quorums};
use monad_pq_net::wire::WireMessage;
use monad_pq_node::{NodeOutput, router::Observation};
use monad_sim_swarm::Swarm;

use crate::{
    colluder::{Envelope, Pid},
    harness::{SLOT_INTERVAL, SimNode, VoteKey, da_scope, time_of, timestamp_of, votes_of},
};

// when a validator did what, in sim time; the first time over its incarnations
#[derive(Clone, Default, Debug)]
pub struct Timeline {
    pub opened: BTreeMap<Slot, Timestamp>,
    // when a restart opened slots again
    pub reopened: BTreeSet<Timestamp>,
    pub committed: BTreeMap<Slot, Timestamp>,
    // halted
    pub halted: BTreeMap<Slot, Timestamp>,
    pub emitted: BTreeMap<Slot, Timestamp>,
    // its own signed header left
    pub proposed: BTreeMap<Slot, Timestamp>,
    // the caps of its chain certificates
    pub agreed: BTreeMap<Slot, Timestamp>,
    // the caps of its chain votes
    pub voted: BTreeMap<Slot, Timestamp>,
    // its inputs to the deadline agreements, by the first slot of the window
    pub inputs: BTreeMap<Slot, Timestamp>,
    // whom it asked for metablocks, and from which slot on: every request
    pub asked: Vec<Asked>,
    // every time it sent a chain vote, and a request for a proposal of a slot
    pub vote_sends: Vec<Timestamp>,
    pub requested: BTreeMap<Slot, Vec<Timestamp>>,
    // who sent it which metablocks, right or wrong
    pub served: Vec<(Timestamp, NodeId, Metablocks)>,
}

// A request of metablocks got no right answer, and no other request followed
// in time, though correct validators held its first slot.
pub const PULL_NOT_REPEATED: &str = "pull-not-repeated";

type Metablocks = BTreeMap<Slot, Metablock>;
type Asked = (Timestamp, NodeId, Slot);

impl Timeline {
    // the first request to each responder until it asks another one
    pub fn responders(&self) -> Vec<Asked> {
        let mut responders = self.asked.clone();
        responders.dedup_by_key(|(_, id, _)| *id);
        responders
    }

    // the first slot without a block at this time
    fn first_missing(&self, at: Timestamp) -> Slot {
        let has = |slot: &Slot| self.emitted.get(slot).is_some_and(|then| *then <= at);
        let missing = (0..).map(Slot).find(|slot| !has(slot));
        missing.expect("a run has an end")
    }

    // when a chain certificate closed the slot here
    fn closed(&self, slot: Slot) -> Option<Timestamp> {
        let above = self.agreed.range(Slot(slot.0 + 1)..);
        above.map(|(_, at)| *at).min()
    }

    // when the Conductor counts the slot as complete
    fn done(&self, slot: Slot) -> Option<Timestamp> {
        let halted = self.halted.get(&slot).copied();
        halted.into_iter().chain(self.closed(slot)).min()
    }

    // when it opened the first of these slots
    fn opened_any(&self, slots: Range<u64>) -> Option<Timestamp> {
        let opened = self.opened.range(Slot(slots.start)..Slot(slots.end));
        opened.map(|(_, at)| *at).min()
    }

    // when it first voted the cap or a later one, unless a restart has lowered
    // its vote since
    fn reached(&self, cap: Slot) -> Option<Timestamp> {
        let first = self.voted.range(cap..).map(|(_, at)| *at).min()?;
        let restarted = self.reopened.range(first..).next().is_some();
        (!restarted).then_some(first)
    }

    // the caps at which its log ended for a time, and when: the gate follows the log end
    fn rests(&self) -> BTreeMap<Slot, Timestamp> {
        let mut rests = BTreeMap::new();
        let mut reached = Timestamp::GENESIS;
        for slot in 0.. {
            let next = self.emitted.get(&Slot(slot)).copied();
            if slot > 0 && next.is_none_or(|next| next > reached) {
                rests.insert(Slot(slot), reached);
            }
            let Some(next) = next else {
                break;
            };
            reached = reached.max(next);
        }
        rests
    }
}

pub type Timelines = Arc<Mutex<BTreeMap<NodeId, Timeline>>>;

fn note_served(
    timelines: &mut BTreeMap<NodeId, Timeline>,
    now: Timestamp,
    from: NodeId,
    outbound: &WireOutbound<WireMessage>,
) {
    let WireMessage::ChainSync(bytes) = &outbound.message else {
        return;
    };
    // a colluder may send broken bytes
    let Ok(ChainSyncMessage::MetablockResp { prior, metablocks }) = decode_exact(bytes) else {
        return;
    };
    let slots = (prior.cap.0..).map(Slot);
    let metablocks: Metablocks = slots.zip(metablocks).collect();
    for to in &outbound.to {
        let line = timelines.entry(*to).or_default();
        line.served.push((now, from, metablocks.clone()));
    }
}

// a node of which only the metablocks it serves are recorded
pub fn serving(node: SimNode, id: NodeId, timelines: Timelines) -> SimNode {
    node.tap_outputs(move |now, _, output| {
        if let NodeOutput::Transport(outbound) = output {
            let mut timelines = timelines.lock().expect("not poisoned");
            note_served(&mut timelines, timestamp_of(now), id, outbound);
        }
    })
}

// a node whose timeline is recorded
pub fn timed(node: SimNode, id: NodeId, epoch: EpochHandle, timelines: Timelines) -> SimNode {
    node.tap_outputs(move |now, _, output| {
        let now = timestamp_of(now);
        let mut timelines = timelines.lock().expect("not poisoned");
        if let NodeOutput::Transport(outbound) = output {
            note_served(&mut timelines, now, id, outbound);
        }
        let timeline = timelines.entry(id).or_default();
        match output {
            NodeOutput::Observed(Observation::Lifecycle(event)) => match event {
                SlotLifecycle::Opened { slot, .. } => {
                    // only a new incarnation opens a slot again
                    if timeline.opened.get(slot).is_some_and(|at| *at < now) {
                        timeline.reopened.insert(now);
                    }
                    timeline.opened.entry(*slot).or_insert(now);
                }
                SlotLifecycle::Halted { slot } => {
                    timeline.halted.entry(*slot).or_insert(now);
                }
                SlotLifecycle::CapAgreed { cap } => {
                    timeline.agreed.entry(*cap).or_insert(now);
                }
                SlotLifecycle::ExecAgreed { .. } => {}
            },
            NodeOutput::Observed(Observation::Commit(slot, ..)) => {
                timeline.committed.entry(*slot).or_insert(now);
            }
            NodeOutput::Block(record) => {
                timeline.emitted.entry(record.entry.slot).or_insert(now);
            }
            NodeOutput::Transport(outbound) => {
                note_sent(timeline, now, id, &epoch, outbound);
            }
            _ => {}
        }
    })
}

fn note_sent(
    timeline: &mut Timeline,
    now: Timestamp,
    id: NodeId,
    epoch: &EpochHandle,
    outbound: &WireOutbound<WireMessage>,
) {
    if let WireMessage::ChainSync(bytes) = &outbound.message {
        match decode_exact(bytes).expect("an own message decodes") {
            ChainSyncMessage::Vote(vote) => {
                timeline.voted.entry(vote.prefix.cap).or_insert(now);
                timeline.vote_sends.push(now);
            }
            ChainSyncMessage::ProposalReq { scope, .. } => {
                timeline.requested.entry(scope.slot).or_default().push(now);
            }
            ChainSyncMessage::MetablockReq { slots } => {
                if let [responder] = outbound.to[..] {
                    timeline.asked.push((now, responder, slots.start));
                }
            }
            _ => {}
        }
        return;
    }
    for (key, _) in votes_of(&outbound.message) {
        if key.kind == "window-vote1" && key.view == DUMMY_VIEW {
            timeline.inputs.entry(key.slot).or_insert(now);
        }
    }
    let Some(ProposalScope { slot, lane }) = da_scope(&outbound.message) else {
        return;
    };
    let proposers = epoch.proposers_at(slot);
    if proposers.is_ok_and(|proposers| proposers.proposer(lane) == Some(id)) {
        timeline.proposed.entry(slot).or_insert(now);
    }
}

// a time in which the network is good and every correct validator is up
#[derive(Clone, Debug)]
pub struct GoodPeriod {
    pub start: Timestamp,
    pub end: Timestamp,
}

// What the time limits are made of. A timer counts in Delta and a message
// takes a hop, the longest link of the run.
#[derive(Clone, Debug)]
pub struct Timing {
    pub delta: TimestampDelta,
    pub hop: TimestampDelta,
    // Byzantine leaders in a row: from view 1 on, and from any view on
    pub first_run: u64,
    pub longest_run: u64,
    // the longest gap between two repeats of a message
    pub repeat: TimestampDelta,
    pub sync: ChainSyncConfig,
}

impl Timing {
    fn sum(&self, deltas: u64, hops: u64) -> TimestampDelta {
        let nanos = deltas * self.delta.as_nanos() + hops * self.hop.as_nanos();
        TimestampDelta::from_nanos(nanos)
    }

    // from the deadline of a slot without a faulty proposer: VOTE, PATH-VOTE
    fn fast(&self) -> TimestampDelta {
        self.sum(0, 2)
    }

    // Dummy view and SAFE; per faulty leader the timer, VOTE-1, CANDIDATE and
    // SAFE; PROPOSAL, VOTE-1 and VOTE-2; FINALIZED from one that halted early.
    fn coda(&self, faulty_leaders: u64) -> TimestampDelta {
        self.sum(2 + 5 * faulty_leaders, 1 + 3 * faulty_leaders + 3 + 1)
    }

    // from the deadline: a PATH-VOTE that waits for DA leaves at D + 2 Delta
    fn slot(&self) -> TimestampDelta {
        self.sum(2, 1) + self.coda(self.first_run)
    }

    fn repeat(&self) -> TimestampDelta {
        self.repeat
    }

    // Once every message arrives: VOTE, a round of DA pulls that waits for its
    // turn, and Coda with one more spoiled view, which began before.
    fn recovery(&self) -> TimestampDelta {
        self.sum(2, 3) + self.coda(self.longest_run + 1)
    }

    // the same for a block that a validator gets from Chain Sync once the others
    // committed: the slot is overdue, the votes of the others are known, and
    // the pull
    fn block(&self) -> TimestampDelta {
        self.recovery().max(self.sync.pull_after) + self.votes() + self.pull()
    }

    // The latest chain votes of the correct validators are known: an older vote
    // that overtook a newer one is replaced by the next refresh.
    fn votes(&self) -> TimestampDelta {
        self.sync.vote_refresh + self.sum(0, 2)
    }

    // the metablocks, and then the proposals, which a pulled slot has overdue
    fn pull(&self) -> TimestampDelta {
        self.ask() + self.proposals()
    }

    // a request of the proposals, once they are overdue and a holder is known
    fn proposals(&self) -> TimestampDelta {
        self.ask()
    }

    // a holder that does not answer within the timeout, and the answer of the next
    fn ask(&self) -> TimestampDelta {
        self.sync.request_timeout + self.sum(0, 2)
    }

    // from the last input to the opening of the window: FINALIZED halts
    fn opening(&self) -> TimestampDelta {
        self.coda(self.first_run) + self.sum(0, 1)
    }

    // how long a good period has to be for the widest limit
    pub fn settle(&self) -> TimestampDelta {
        self.repeat() + self.block() + self.opening()
    }
}

// what the checks need to know of a run
#[derive(Clone)]
pub struct Promise {
    pub correct: BTreeSet<NodeId>,
    pub epoch: EpochHandle,
    // slots per window, and those up to the sync boundary
    pub window: (u64, u64),
    pub good: Vec<GoodPeriod>,
    pub timing: Timing,
    // of a correct proposer, before the deadline
    pub lead: TimestampDelta,
    // of the planner: it proposes only this close to the certified cap
    pub cutoff: u64,
    // whether a message that takes Delta is in time for a timer of Delta; over
    // links of Delta that depends on the order at one instant (F-instant-order)
    pub at_the_last_instant: bool,
    // whether a node handles the messages of an instant before its timers
    pub messages_first: bool,
    pub envelopes: BTreeMap<Pid, Envelope>,
}

// how a slot of which all is known has to end
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Phase {
    Fast,
    Fallback,
    // its messages were lost
    Recovery,
    // f+1 correct validators committed it
    Follow,
}

#[derive(Clone, PartialEq, Debug)]
pub enum Violation {
    // two correct validators, or two outputs of one, differ
    Metablocks(Slot, NodeId, NodeId),
    Blocks(Slot, NodeId, NodeId),
    Deadlines(Slot, NodeId, NodeId),
    DoubleVote(NodeId, VoteKey),
    // the first deadline of the window is not among the correct inputs
    DeadlineOutOfRange(Slot, Timestamp),
    // a finalized entry and the data that its proposer gave do not fit
    WrongData(Slot, Lane, &'static str),
    // a certificate for the cap without 2f+1 validators that voted for it
    WeakCert(Slot, NodeId),
    // more slots than two windows less a sync boundary were open at this time
    TooManyOpen(NodeId, Timestamp, usize),
    // no certificate for the cap or a later one by this time, though f+1
    // correct validators voted for it
    LateCert(Slot, NodeId, Timestamp),
    // a Chain Sync message that was due again, or due to somebody else, by
    // this time
    NotRepeated(&'static str, NodeId, Timestamp),
    // Cadence did not commit the slot by this time, and nothing closed it
    LateCommit(Slot, NodeId, Timestamp, Phase),
    // no block by this time, though it had the metablocks and f+1 the block
    LateBlock(Slot, NodeId, Timestamp),
    // no block for the slot by this time
    NoBlock(Slot, NodeId, Timestamp),
    // the input for the window came after its boundary was complete, or names
    // a later deadline than that allows
    LateInput(Slot, NodeId, Timestamp),
    // the window was not open by this time after its last input
    LateWindow(Slot, NodeId, Timestamp),
    // the window was not open by this time after the one before it
    NoWindow(Slot, NodeId, Timestamp),
    // the proposal of a correct proposer in a timely slot
    Censored(Slot, Lane, NodeId),
    // the correct proposer of a timely slot sent nothing in time, and nothing
    // held it back
    Silent(Slot, Lane, NodeId),
}

impl Violation {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Metablocks(..) => "metablocks",
            Self::Blocks(..) => "blocks",
            Self::Deadlines(..) => "deadlines",
            Self::DoubleVote(..) => "double-vote",
            Self::DeadlineOutOfRange(..) => "deadline-range",
            Self::WrongData(..) => "wrong-data",
            Self::WeakCert(..) => "weak-cert",
            Self::TooManyOpen(..) => "too-many-open",
            Self::LateCommit(.., Phase::Fast) => "late-fast",
            Self::LateCommit(.., Phase::Fallback) => "late-fallback",
            Self::LateCommit(.., Phase::Recovery) => "late-recovery",
            Self::LateCommit(.., Phase::Follow) => "late-follower",
            Self::LateCert(..) => "late-cert",
            Self::NotRepeated(what, ..) => what,
            Self::LateBlock(..) => "late-block",
            Self::NoBlock(..) => "no-block",
            Self::LateInput(..) => "late-input",
            Self::LateWindow(..) => "late-window",
            Self::NoWindow(..) => "no-window",
            Self::Censored(..) => "censored",
            Self::Silent(..) => "silent",
        }
    }

    pub fn is_safety(&self) -> bool {
        matches!(
            self,
            Self::Metablocks(..)
                | Self::Blocks(..)
                | Self::Deadlines(..)
                | Self::DoubleVote(..)
                | Self::DeadlineOutOfRange(..)
                | Self::WrongData(..)
                | Self::WeakCert(..)
                | Self::TooManyOpen(..)
        )
    }
}

// what a run went through
#[derive(Clone, Copy, Default, Debug)]
pub struct Events {
    // (slot, validator) commits through the fallback
    pub fallback: u64,
    pub max_view: u64,
    // lanes of which correct validators hold chunks of two envelopes
    pub equivocated: u64,
    // finalized lanes with an invalid encoding
    pub invalid_included: u64,
    // lanes of a finalized slot of which correct validators hold chunks of an
    // invalid encoding, and those of them that no valid one filled
    pub invalid_held: u64,
    pub invalid_empty: u64,
    // finalized lanes of the colluders with a valid one
    pub colluder_included: u64,
    // good periods that began with half a second without a block, and ended
    // with every block there
    pub recoveries: u64,
    // the windows that opened later than one slot after the last one
    pub late_windows: u64,
    pub windows: u64,
    // windows whose correct inputs differ
    pub split_inputs: u64,
    // (slot, validator) commits judged by phase, and those not judged because
    // a certificate closed the slot first
    pub fast_judged: u64,
    pub fallback_judged: u64,
    pub recovery_judged: u64,
    pub follow_judged: u64,
    // (cap, validator) caps agreed, judged from the votes that reached them, and
    // those judged from the refresh of votes that reached them before
    pub certs_judged: u64,
    pub refreshes_judged: u64,
    // messages of Chain Sync judged by their repetition
    pub repeats_judged: u64,
    pub closed: u64,
    // slots of which no commit is judged: over links of Delta the timers of a
    // view depend on the order at one instant
    pub ties_skipped: u64,
    // slots of which no commit is judged, because some correct validator got
    // past them without opening them
    pub unopened: u64,
    // (window, validator) openings at which the open slots were counted
    pub open_judged: u64,
    // (slot, validator) emissions judged from the commit on
    pub blocks_judged: u64,
    // (window, validator) inputs and openings judged
    pub inputs_judged: u64,
    pub openings_judged: u64,
    // proposals of correct proposers that had to be included
    pub timely: u64,
    // the correct proposer of a timely slot sent nothing in time, because the
    // certified chain was the cutoff behind or more
    pub gated: u64,
    // proposals that left at D - Delta over links of Delta, not checked
    pub last_instant: u64,
    // slots that are not timely: begun before the good period, opened late
    // somewhere, not finished by the run, or without a block
    pub untimely_start: u64,
    pub untimely_opening: u64,
    pub untimely_end: u64,
    pub untimely_block: u64,
    pub ties: u64,
    pub slots: u64,
    // the latest a block came, and its limit
    pub slowest: Duration,
    pub bound: Duration,
}

impl Events {
    // how often a check applied, and how often not and why
    pub fn sums(&self) -> [(&'static str, u64); 23] {
        [
            ("slots", self.slots),
            ("windows", self.windows),
            ("fast", self.fast_judged),
            ("fallback", self.fallback_judged),
            ("recovery", self.recovery_judged),
            ("follow", self.follow_judged),
            ("certs", self.certs_judged),
            ("refreshes", self.refreshes_judged),
            ("repeats", self.repeats_judged),
            ("closed", self.closed),
            ("blocks", self.blocks_judged),
            ("inputs", self.inputs_judged),
            ("openings", self.openings_judged),
            ("timely", self.timely),
            ("gated", self.gated),
            ("last-instant", self.last_instant),
            ("untimely-start", self.untimely_start),
            ("untimely-opening", self.untimely_opening),
            ("untimely-end", self.untimely_end),
            ("untimely-block", self.untimely_block),
            ("ties-skipped", self.ties_skipped),
            ("unopened", self.unopened),
            ("open-slots", self.open_judged),
        ]
    }
}

pub struct Judge<'a> {
    pub swarm: &'a Swarm<SimNode>,
    pub promise: &'a Promise,
    pub timelines: &'a BTreeMap<NodeId, Timeline>,
}

struct Agreed<T> {
    values: BTreeMap<Slot, (NodeId, T)>,
}

impl<T: PartialEq + Clone> Agreed<T> {
    fn new() -> Self {
        Self {
            values: BTreeMap::new(),
        }
    }

    // the validator that said something else first
    fn add(&mut self, slot: Slot, id: NodeId, value: &T) -> Option<NodeId> {
        let (first, agreed) = self
            .values
            .entry(slot)
            .or_insert_with(|| (id, value.clone()));
        (agreed != value).then_some(*first)
    }
}

type Deadlines = BTreeMap<Slot, Timestamp>;

impl Judge<'_> {
    pub fn judge(&self) -> (Vec<Violation>, Events) {
        let mut events = Events {
            bound: self.promise.timing.block().as_duration(),
            ..Events::default()
        };
        let mut found = Vec::new();
        let deadlines = self.safety(&mut found, &mut events);
        self.certificates(&mut found);
        self.open_slots(&mut found, &mut events);
        self.windows(&deadlines, &mut found, &mut events);
        self.inputs(&deadlines, &mut found, &mut events);
        self.openings(&deadlines, &mut found, &mut events);
        self.commits(&deadlines, &mut found, &mut events);
        self.followers(&deadlines, &mut found, &mut events);
        self.votes_for_the_chain(&mut found, &mut events);
        self.repeats(&mut found, &mut events);
        self.blocks(&deadlines, &mut found, &mut events);
        self.inclusion(&deadlines, &mut found, &mut events);
        (found, events)
    }

    // F-cs-persist: a restarted validator pulls its whole log again, proposals
    // too, before it emits a new block that another correct one had in time.
    pub fn is_log_refetch(&self, violation: &Violation) -> bool {
        let (Violation::NoBlock(slot, id, due) | Violation::LateBlock(slot, id, due)) = violation
        else {
            return false;
        };
        let line = self.line(*id);
        let Some(boot) = line.reopened.range(..=*due).next_back() else {
            return false;
        };
        let before_boot = line.emitted.iter().filter(|(_, at)| *at < boot);
        let had = before_boot.map(|(slot, _)| *slot).max();
        let is_had = |slot: Slot| had.is_some_and(|had| slot <= had);
        let mut asked = line.asked.iter();
        let refetched = asked.any(|(at, _, from)| at >= boot && is_had(*from));
        let mut others = self.correct().filter(|other| other != id);
        let is_held = others.any(|other| {
            let came = self.line(other).emitted.get(slot);
            came.is_some_and(|at| at <= due)
        });
        (refetched || had.is_none()) && !is_had(*slot) && is_held
    }

    // F-cap-not-replayed: the caps certified since the proposer restarted leave
    // the slot behind the chaining gate.
    pub fn is_cap_restart(&self, violation: &Violation) -> bool {
        let Violation::Silent(slot, _, id) = violation else {
            return false;
        };
        let deadline = self
            .swarm
            .with_node(id, |node| node.deadlines().get(slot).copied());
        let Some(deadline) = deadline else {
            return false;
        };
        let line = self.line(*id);
        let starts = deadline.saturating_sub_delta(self.promise.timing.delta);
        let Some(boot) = line.reopened.range(..=starts).next_back() else {
            return false;
        };
        let agreed = line.agreed.iter();
        let since = agreed.filter(|(_, at)| (*boot..starts).contains(at));
        let cap = since.map(|(cap, _)| cap.0).max().unwrap_or(0);
        slot.0 >= cap + self.promise.cutoff
    }

    // F-cs-serial-pull: late by at most `request_timeout` for each request that
    // failed, but for the one in the limit.
    pub fn is_serial_pull(&self, violation: &Violation) -> bool {
        let (came, failed, due) = match violation {
            Violation::NoBlock(slot, id, due) | Violation::LateBlock(slot, id, due) => {
                let Some(came) = self.line(*id).emitted.get(slot).copied() else {
                    return false;
                };
                (came, self.failed_requests(*id, *slot, *due, came), due)
            }
            Violation::NoWindow(first, id, due) => {
                let slots = first.0..first.0 + self.promise.window.0;
                let Some(came) = self.line(*id).opened_any(slots) else {
                    return false;
                };
                let failed = self.correct().map(|id| {
                    let missing = self.line(id).first_missing(*due);
                    self.failed_requests(id, missing, *due, came)
                });
                (came, failed.max().unwrap_or(0), due)
            }
            _ => return false,
        };
        let timeout = self.promise.timing.sync.request_timeout;
        failed > 1 && came <= *due + timeout * (failed - 1)
    }

    // The requests for the slot or before it, from the start of the widest limit
    // on, that another request followed: metablock requests whose holder did
    // not serve the first slot, and rounds of proposal requests.
    fn failed_requests(&self, id: NodeId, slot: Slot, due: Timestamp, came: Timestamp) -> usize {
        let timing = &self.promise.timing;
        let line = self.line(id);
        let since = due.saturating_sub_delta(timing.repeat() + timing.block());
        let asked = line
            .asked
            .iter()
            .filter(|(at, _, from)| (since..came).contains(at) && *from <= slot);
        let asked: Vec<&Asked> = asked.collect();
        let ends = asked.iter().skip(1).map(|(at, ..)| *at);
        let turns = asked.iter().zip(ends.chain([came]));
        let silent = turns.filter(|((from, holder, wanted), to)| {
            let mut served = line.served.iter();
            !served.any(|(at, by, metablocks)| {
                let in_turn = by == holder && (*from..*to).contains(at);
                in_turn && self.is_right(*wanted, metablocks)
            })
        });
        let requested = line.requested.get(&slot).into_iter().flatten();
        let rounds: BTreeSet<&Timestamp> =
            requested.filter(|at| (since..came).contains(*at)).collect();
        silent.count() + rounds.len().saturating_sub(1)
    }

    // whether the answer has the slot, and only metablocks that were finalized
    fn is_right(&self, wanted: Slot, answer: &Metablocks) -> bool {
        answer.contains_key(&wanted) && self.is_true(answer)
    }

    fn is_true(&self, answer: &Metablocks) -> bool {
        let mut slots = answer.iter();
        slots.all(|(slot, given)| Some(given) == self.metablock(*slot).as_ref())
    }

    // as finalized in the block of the slot
    fn metablock(&self, slot: Slot) -> Option<Metablock> {
        self.correct().find_map(|id| {
            self.swarm.with_node(&id, |node| {
                let record = node.blocks().get(&slot);
                record.map(|record| record.entry.entries.clone())
            })
        })
    }

    fn correct(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.promise.correct.iter().copied()
    }

    fn line(&self, id: NodeId) -> &Timeline {
        static EMPTY: Timeline = Timeline {
            opened: BTreeMap::new(),
            reopened: BTreeSet::new(),
            committed: BTreeMap::new(),
            halted: BTreeMap::new(),
            emitted: BTreeMap::new(),
            proposed: BTreeMap::new(),
            agreed: BTreeMap::new(),
            voted: BTreeMap::new(),
            inputs: BTreeMap::new(),
            asked: Vec::new(),
            vote_sends: Vec::new(),
            requested: BTreeMap::new(),
            served: Vec::new(),
        };
        self.timelines.get(&id).unwrap_or(&EMPTY)
    }

    // when the last correct validator opened the slot, if all did
    fn opened_everywhere(&self, slot: Slot) -> Option<Timestamp> {
        let opened = self.correct().map(|id| self.line(id).opened.get(&slot));
        opened
            .collect::<Option<Vec<_>>>()?
            .into_iter()
            .max()
            .copied()
    }

    // a set of the validators, by their indices
    fn stake_of(&self, ids: impl Iterator<Item = NodeId>) -> (Quorums, ValidatorSet) {
        let validators = self.promise.epoch.validators_at(Slot(0)).expect("in range");
        let index = |id| validators.index_of(&id).expect("a validator");
        let set = ids.map(index).collect();
        (Quorums::new(validators), set)
    }

    fn safety(&self, found: &mut Vec<Violation>, events: &mut Events) -> Deadlines {
        let mut metablocks = Agreed::new();
        let mut blocks = Agreed::new();
        let mut deadlines = Agreed::new();
        let mut pids: BTreeMap<(Slot, usize), BTreeSet<Pid>> = BTreeMap::new();
        for id in self.correct() {
            self.swarm.with_node(&id, |node| {
                for (slot, (metablock, path)) in node.commits() {
                    if let Some(other) = metablocks.add(*slot, id, metablock) {
                        found.push(Violation::Metablocks(*slot, id, other));
                    }
                    events.fallback += u64::from(*path == CommitPath::Coda);
                }
                for (slot, record) in node.blocks() {
                    if let Some(other) = metablocks.add(*slot, id, &record.entry.entries) {
                        found.push(Violation::Metablocks(*slot, id, other));
                    }
                    if let Some(other) = blocks.add(*slot, id, &record.entry) {
                        found.push(Violation::Blocks(*slot, id, other));
                    }
                }
                for (slot, deadline) in node.deadlines() {
                    if let Some(other) = deadlines.add(*slot, id, deadline) {
                        found.push(Violation::Deadlines(*slot, id, other));
                    }
                }
                let twice = node.equivocations().into_iter();
                found.extend(twice.map(|key| Violation::DoubleVote(id, key)));
                for (scope, got) in node.chunk_pids() {
                    pids.entry(*scope).or_default().extend(got);
                }
                events.max_view = events.max_view.max(node.max_coda_view().unwrap_or(0));
                events.ties += node.ties();
            });
        }
        events.equivocated = pids.values().filter(|pids| pids.len() > 1).count() as u64;
        events.slots = blocks.values.len() as u64;
        for (slot, (_, entry)) in &blocks.values {
            let lanes = entry.entries.indexed_iter().zip(entry.proposals.iter());
            for ((lane, entry), data) in lanes {
                let held = pids.get(&(*slot, usize::from(lane))).into_iter().flatten();
                let mut envelopes = held.filter_map(|pid| self.promise.envelopes.get(pid));
                if envelopes.any(|envelope| !envelope.valid) {
                    events.invalid_held += 1;
                    events.invalid_empty += u64::from(data.is_none());
                }
                self.data(*slot, lane, *entry, data.is_some(), found, events);
            }
        }
        let deadlines = deadlines.values.into_iter();
        deadlines.map(|(slot, (_, at))| (slot, at)).collect()
    }

    // a valid envelope has its data in the block, an invalid one has none,
    // and nobody can include what no proposer signed
    fn data(
        &self,
        slot: Slot,
        lane: Lane,
        entry: Entry,
        has_data: bool,
        found: &mut Vec<Violation>,
        events: &mut Events,
    ) {
        let Entry::Included(pid) = entry else {
            if has_data {
                found.push(Violation::WrongData(slot, lane, "data of an empty lane"));
            }
            return;
        };
        let proposers = self.promise.epoch.proposers_at(slot).expect("in range");
        let proposer = proposers.proposer(lane);
        let of_correct = proposer.is_some_and(|id| self.promise.correct.contains(&id));
        let valid = match self.promise.envelopes.get(pid.as_bytes()) {
            Some(envelope) => {
                if envelope.scope != ProposalScope::new(slot, lane) {
                    found.push(Violation::WrongData(slot, lane, "of another lane"));
                }
                events.invalid_included += u64::from(!envelope.valid);
                events.colluder_included += u64::from(envelope.valid);
                envelope.valid
            }
            // a correct one, or a member in a slot that it does not attack
            None => {
                let proposed = proposer.and_then(|id| self.timelines.get(&id));
                if of_correct && !proposed.is_some_and(|line| line.proposed.contains_key(&slot)) {
                    found.push(Violation::WrongData(slot, lane, "never proposed"));
                }
                true
            }
        };
        if valid != has_data {
            let what = if valid { "no data" } else { "invalid data" };
            found.push(Violation::WrongData(slot, lane, what));
        }
    }

    // CapAgreed counts the latest votes of 2f+1 that reach its cap: with every
    // Byzantine one, the correct validators that voted the cap or a later one by
    // then have to be enough.
    fn certificates(&self, found: &mut Vec<Violation>) {
        let validators = self.promise.epoch.validators_at(Slot(0)).expect("in range");
        let ids = || validators.indices().map(|index| *validators.node_id(index));
        for id in self.correct() {
            for (cap, at) in &self.line(id).agreed {
                let may_vote = |id: &NodeId| {
                    let mut sent = self.line(*id).voted.range(cap..);
                    !self.promise.correct.contains(id) || sent.any(|(_, sent)| sent <= at)
                };
                let (quorums, voters) = self.stake_of(ids().filter(may_vote));
                if !quorums.is_strong(&voters) {
                    found.push(Violation::WeakCert(*cap, id));
                }
            }
        }
    }

    // A window opens once the one before is complete past its sync boundary p:
    // at most 2W - p slots are open.
    fn open_slots(&self, found: &mut Vec<Violation>, events: &mut Events) {
        let (slots, boundary) = self.promise.window;
        for id in self.correct() {
            let line = self.line(id);
            let done = |slot: &Slot| line.done(*slot);
            let spans = line.opened.iter().map(|(slot, at)| (*at, done(slot)));
            let spans: Vec<(Timestamp, Option<Timestamp>)> = spans.collect();
            let times: BTreeSet<Timestamp> = spans.iter().map(|(at, _)| *at).collect();
            for now in times {
                let is_open = |(from, to): &&(Timestamp, Option<Timestamp>)| {
                    *from <= now && to.is_none_or(|to| to > now)
                };
                let open = spans.iter().filter(is_open).count();
                events.open_judged += 1;
                if open as u64 > 2 * slots - boundary {
                    found.push(Violation::TooManyOpen(id, now, open));
                }
            }
        }
    }

    fn windows(&self, deadlines: &Deadlines, found: &mut Vec<Violation>, events: &mut Events) {
        let mut inputs: BTreeMap<Slot, Vec<Timestamp>> = BTreeMap::new();
        for id in self.correct() {
            let given = self.swarm.with_node(&id, |node| node.window_inputs());
            for (window, input) in given {
                inputs.entry(window).or_default().push(input);
            }
        }
        for (slot, deadline) in deadlines {
            if slot.0 == 0 || !slot.0.is_multiple_of(self.promise.window.0) {
                continue;
            }
            events.windows += 1;
            let given = inputs.get(slot).into_iter().flatten().copied();
            let range = given.clone().min().zip(given.max());
            if !range.is_some_and(|(from, to)| (from..=to).contains(deadline)) {
                found.push(Violation::DeadlineOutOfRange(*slot, *deadline));
            }
            events.split_inputs += u64::from(range.is_some_and(|(from, to)| from != to));
            let last = deadlines.get(&Slot(slot.0 - 1)).copied();
            let late = last.is_some_and(|last| *deadline > last + SLOT_INTERVAL);
            events.late_windows += u64::from(late);
        }
    }

    // The input leaves once the window before is complete up to its boundary;
    // with the range check, a steady window therefore leaves no gap.
    fn inputs(&self, deadlines: &Deadlines, found: &mut Vec<Violation>, events: &mut Events) {
        let (slots, boundary) = self.promise.window;
        for id in self.correct() {
            let line = self.line(id);
            let values = self.swarm.with_node(&id, |node| node.window_inputs());
            for (first, given) in &line.inputs {
                let before = first.0 - slots;
                // whether a validator that jumped past the window before knows
                // its deadline does not show
                let known = line.opened_any(before..first.0);
                let done = (0..before + boundary).map(|slot| line.done(Slot(slot)));
                let done = done.collect::<Option<Vec<Timestamp>>>();
                let (Some(known), Some(done)) = (known, done) else {
                    continue;
                };
                let boot = line.reopened.range(..=*given).next_back().copied();
                let ready = done.into_iter().chain(boot).fold(known, Timestamp::max);
                let natural = deadlines[&Slot(before)] + SLOT_INTERVAL * slots as usize;
                let latest = natural.max(ready + self.promise.timing.delta);
                events.inputs_judged += 1;
                if *given > ready || values[first] > latest {
                    found.push(Violation::LateInput(*first, id, ready));
                }
            }
        }
    }

    // when the validator opened the window, or left it behind
    fn reached(&self, id: NodeId, window: &Range<u64>) -> Option<Timestamp> {
        let line = self.line(id);
        let opened = line.opened_any(window.clone());
        let last = Slot(window.end - 1);
        opened.into_iter().chain(line.closed(last)).min()
    }

    fn openings(&self, deadlines: &Deadlines, found: &mut Vec<Violation>, events: &mut Events) {
        let (slots, boundary) = self.promise.window;
        let timing = &self.promise.timing;
        for first in (1..).map(|window| window * slots) {
            let (before, window) = (first - slots..first, first..first + slots);
            let Some(crossed) = deadlines.get(&Slot(before.start + boundary - 1)) else {
                break;
            };
            let mut late = |due: Timestamp, wide: bool| {
                for id in self.correct() {
                    if self.reached(id, &window).is_none_or(|at| at > due) {
                        found.push(if wide {
                            Violation::NoWindow(Slot(first), id, due)
                        } else {
                            Violation::LateWindow(Slot(first), id, due)
                        });
                    }
                }
            };
            if let Some((from, due)) = self.agreement_due(Slot(first), &before)
                && self.is_good(from, due)
            {
                events.openings_judged += self.promise.correct.len() as u64;
                late(due, false);
            }
            // the window before is judged on its own
            let opened = self.correct().map(|id| self.reached(id, &before));
            let Some(opened) = opened.collect::<Option<Vec<_>>>() else {
                continue;
            };
            let from = opened.into_iter().fold(*crossed, Timestamp::max);
            for good in &self.promise.good {
                let due = from.max(good.start) + timing.settle();
                if due <= good.end {
                    late(due, true);
                    break;
                }
            }
        }
    }

    // The first input for a window, and when it is open: the dummy view decides
    // equal inputs if the last VOTE-1 arrives before the first timer of 2 Delta.
    fn agreement_due(&self, first: Slot, before: &Range<u64>) -> Option<(Timestamp, Timestamp)> {
        let timing = &self.promise.timing;
        let mut values = BTreeSet::new();
        let mut given = BTreeSet::new();
        for id in self.correct() {
            self.line(id).opened_any(before.clone())?;
            given.insert(*self.line(id).inputs.get(&first)?);
            values.extend(
                self.swarm
                    .with_node(&id, |node| node.window_inputs().get(&first).copied()),
            );
        }
        let (first, last) = (*given.first()?, *given.last()?);
        let is_together = last + timing.hop < first + timing.sum(2, 0);
        let within = if values.len() == 1 && is_together {
            timing.sum(0, 3)
        } else if self.promise.at_the_last_instant || self.promise.messages_first {
            timing.opening()
        } else {
            return None;
        };
        Some((first, last + within))
    }

    fn is_good(&self, from: Timestamp, to: Timestamp) -> bool {
        let mut good = self.promise.good.iter();
        good.any(|good| good.start <= from && to <= good.end)
    }

    // Every proposer is correct, and what it sent arrives before the deadline
    // or, if it sent nothing in time, after it: all votes are equal.
    fn is_without_fault(&self, slot: Slot, deadline: Timestamp) -> bool {
        let proposers = self.promise.epoch.proposers_at(slot).expect("in range");
        let mut proposers = proposers.iter().filter_map(|(_, proposer)| proposer);
        proposers.all(|id| {
            let sent = self.line(id).proposed.get(&slot);
            let hop = self.promise.timing.hop;
            self.promise.correct.contains(&id)
                && sent.is_none_or(|at| *at + hop < deadline || *at >= deadline)
        })
    }

    // all of the slot is in the good period, and no proposer is faulty
    fn is_fast(&self, slot: Slot, deadline: Timestamp, good: &GoodPeriod) -> bool {
        let begins = self.begins(deadline);
        let opened = self.opened_everywhere(slot);
        good.start <= begins
            && opened.is_some_and(|at| at <= begins)
            && self.is_without_fault(slot, deadline)
    }

    // the first message of a slot: a member sends its proposal up to 2 Delta
    // before the deadline
    fn begins(&self, deadline: Timestamp) -> Timestamp {
        let lead = self.promise.lead.max(self.promise.timing.sum(2, 0));
        deadline.saturating_sub_delta(lead)
    }

    // Cadence alone: the commit of a slot that everybody opened, unless a
    // certificate closed it before.
    fn commits(&self, deadlines: &Deadlines, found: &mut Vec<Violation>, events: &mut Events) {
        let timing = &self.promise.timing;
        for (slot, deadline) in deadlines {
            let Some(opened) = self.opened_everywhere(*slot) else {
                events.unopened += 1;
                continue;
            };
            let begins = self.begins(*deadline);
            for good in &self.promise.good {
                let is_timely = good.start <= begins && opened <= begins;
                let (due, phase) = if is_timely && self.is_without_fault(*slot, *deadline) {
                    (*deadline + timing.fast(), Phase::Fast)
                } else if is_timely {
                    (*deadline + timing.slot(), Phase::Fallback)
                } else {
                    let arrives = good.start + timing.repeat();
                    let from = opened.max(*deadline).max(arrives);
                    (from + timing.recovery(), Phase::Recovery)
                };
                if due > good.end {
                    continue;
                }
                let ties = !self.promise.at_the_last_instant && !self.promise.messages_first;
                if phase != Phase::Fast && ties {
                    events.ties_skipped += 1;
                    break;
                }
                self.commits_by(*slot, due, phase, found, events);
                break;
            }
        }
    }

    fn commits_by(
        &self,
        slot: Slot,
        due: Timestamp,
        phase: Phase,
        found: &mut Vec<Violation>,
        events: &mut Events,
    ) {
        // after a loss the repeats end with the first certificate anywhere
        let first = self.correct().filter_map(|id| self.line(id).closed(slot));
        let first = first.min();
        for id in self.correct() {
            let line = self.line(id);
            let committed = line.committed.get(&slot);
            if committed.is_some_and(|at| *at <= due) {
                *match phase {
                    Phase::Fast => &mut events.fast_judged,
                    Phase::Fallback => &mut events.fallback_judged,
                    Phase::Recovery => &mut events.recovery_judged,
                    Phase::Follow => &mut events.follow_judged,
                } += 1;
                continue;
            }
            let closed = match phase {
                Phase::Recovery => first,
                _ => line.closed(slot),
            };
            if closed.is_some_and(|at| at <= due) {
                events.closed += 1;
            } else {
                found.push(Violation::LateCommit(slot, id, due, phase));
            }
        }
    }

    // FINALIZED from f+1 correct validators commits the slot wherever it is open,
    // at once or with the next repeat; a certificate ends the repeats.
    fn followers(&self, deadlines: &Deadlines, found: &mut Vec<Violation>, events: &mut Events) {
        for slot in deadlines.keys() {
            let committed = |line: &Timeline| line.committed.get(slot).copied();
            let Some(said) = self.weak_at(committed) else {
                continue;
            };
            let closed = self.correct().filter_map(|id| self.line(id).closed(*slot));
            let closed = closed.min();
            for id in self.correct() {
                let line = self.line(id);
                let Some(opened) = line.opened.get(slot) else {
                    continue;
                };
                for good in &self.promise.good {
                    // f+1 of them said it when none was lost or came too early
                    let from = good.start.max(*opened);
                    let arrives = self.weak_at(|line| committed(line).filter(|at| *at >= from));
                    let repeated = said.max(*opened).max(good.start) + self.promise.timing.repeat();
                    let due =
                        arrives.map_or(repeated, |at| at.min(repeated)) + self.promise.timing.hop;
                    if due > good.end {
                        continue;
                    }
                    if committed(line).is_some_and(|at| at <= due) {
                        events.follow_judged += 1;
                    } else if closed.is_none_or(|at| at > due) {
                        found.push(Violation::LateCommit(*slot, id, due, Phase::Follow));
                    }
                    break;
                }
            }
        }
    }

    // A validator sends its chain vote at each move and again at each refresh.
    // Once correct validators with more than two-thirds of the stake reached a
    // cap, every correct validator agrees on it or a later one.
    fn votes_for_the_chain(&self, found: &mut Vec<Violation>, events: &mut Events) {
        let timing = &self.promise.timing;
        let certified = |id, cap: Slot, by: Timestamp| {
            let mut caps = self.line(id).agreed.range(cap..);
            caps.any(|(_, at)| *at <= by)
        };
        let voted = self.correct().flat_map(|id| self.line(id).voted.keys());
        let caps: BTreeSet<Slot> = voted.copied().collect();
        // no CapAgreed names cap 0, where every log begins
        let caps = caps.range(Slot(1)..);
        for good in &self.promise.good {
            for cap in caps.clone() {
                let Some(reached) = self.strong_at(|line| line.reached(*cap)) else {
                    continue;
                };
                let due = reached.max(good.start) + timing.votes();
                let everywhere = self.correct().all(|id| certified(id, *cap, good.start));
                if everywhere || due > good.end {
                    continue;
                }
                // reached before: the refresh brings the votes again
                let judged = if reached < good.start {
                    &mut events.refreshes_judged
                } else {
                    &mut events.certs_judged
                };
                for id in self.correct() {
                    *judged += 1;
                    if !certified(id, *cap, due) {
                        found.push(Violation::LateCert(*cap, id, due));
                    }
                }
            }
        }
    }

    // What Chain Sync sends again: its chain vote, and a request of metablocks or
    // of a proposal that got no right answer while correct validators held the slot.
    fn repeats(&self, found: &mut Vec<Violation>, events: &mut Events) {
        let sync = &self.promise.timing.sync;
        // At the timeout the next holder is asked at once. Once every holder
        // failed, a new request goes out at the next progress, and the vote
        // refresh brings one.
        let again = sync.request_timeout + sync.vote_refresh;
        for id in self.correct() {
            let line = self.line(id);
            let mut check = |what, due: Timestamp, is_kept: bool| {
                events.repeats_judged += 1;
                if !is_kept {
                    found.push(Violation::NotRepeated(what, id, due));
                }
            };
            let end = self.promise.good.last().map(|good| good.end);
            let end = end.expect("a good period ends the run");
            // timers run whatever the network does, but not while it was down
            let is_up = self.swarm.with_node(&id, |node| node.incarnation()) == 0;
            if is_up {
                let ends = line.vote_sends.iter().skip(1).copied();
                for (sent, next) in line.vote_sends.iter().zip(ends.chain([end])) {
                    let due = *sent + sync.vote_refresh;
                    check("vote-not-repeated", due, next <= due);
                }
            }
            let has = |slot: Slot, by| line.emitted.get(&slot).is_some_and(|at| *at <= by);
            let requested = line.requested.iter().filter(|_| is_up);
            for (slot, sent) in requested {
                for at in sent {
                    let due = *at + again;
                    // the block waits for its own proposals only
                    let is_next = slot.0 == 0 || has(Slot(slot.0 - 1), *at);
                    if is_next && self.is_held(id, *slot, *at, due) {
                        let asked = sent.iter().any(|next| next > at && *next <= due);
                        check("request-not-repeated", due, asked || has(*slot, due));
                    }
                }
            }
            for (i, (at, holder, wanted)) in line.asked.iter().enumerate() {
                let due = *at + again;
                if !self.is_held(id, *wanted, *at, due) {
                    continue;
                }
                let mut served = line.served.iter();
                let is_served = served.any(|(then, by, answer)| {
                    by == holder && (*at..=due).contains(then) && self.is_right(*wanted, answer)
                });
                if is_served {
                    continue;
                }
                let next = line.asked[i + 1..].iter().any(|(next, ..)| *next <= due);
                let had = |times: &BTreeMap<Slot, Timestamp>| {
                    times.get(wanted).is_some_and(|then| *then <= due)
                };
                let is_kept = next || had(&line.committed) || had(&line.emitted);
                check(PULL_NOT_REPEATED, due, is_kept);
            }
        }
    }

    // Correct validators with more than a third of the stake, the asking one
    // aside, held the slot without a restart, and their votes were known at
    // `at`, in a good period that lasts until `due`.
    fn is_held(&self, asker: NodeId, slot: Slot, at: Timestamp, due: Timestamp) -> bool {
        let mut good = self.promise.good.iter();
        let Some(good) = good.find(|good| good.start <= at && due <= good.end) else {
            return false;
        };
        let votes = self.promise.timing.votes();
        let holders = self.correct().filter(|id| {
            let emitted = self.line(*id).emitted.get(&slot);
            let is_known = emitted.is_some_and(|then| (*then).max(good.start) + votes <= at);
            let is_up = self.swarm.with_node(id, |node| node.incarnation()) == 0;
            *id != asker && is_known && is_up
        });
        let (quorums, set) = self.stake_of(holders);
        quorums.is_weak(&set)
    }

    fn blocks(&self, deadlines: &Deadlines, found: &mut Vec<Violation>, events: &mut Events) {
        let mut slowest = TimestampDelta::ZERO;
        let before = found.len();
        for good in &self.promise.good {
            for id in self.correct() {
                self.late_blocks(id, good, deadlines, found, events);
                self.missing_blocks(id, good, deadlines, found, &mut slowest);
            }
            let in_time = found.len() == before;
            events.recoveries += u64::from(in_time && self.stalled_before(good.start));
        }
        events.slowest = slowest.as_duration();
    }

    // A block needs the metablocks up to its slot, the block before it, and the
    // proposals: from DA, or once they are overdue from a holder of the block.
    fn late_blocks(
        &self,
        id: NodeId,
        good: &GoodPeriod,
        deadlines: &Deadlines,
        found: &mut Vec<Violation>,
        events: &mut Events,
    ) {
        let timing = &self.promise.timing;
        let line = self.line(id);
        let mut from = good.start;
        for slot in (0..).map(Slot) {
            let emitted = line.emitted.get(&slot).copied();
            if let Some(committed) = line.committed.get(&slot) {
                let shared = self.weak_at(|line| line.emitted.get(&slot).copied());
                let Some(shared) = shared else {
                    break;
                };
                let due = match deadlines.get(&slot) {
                    // the chunks that all relay are there before the PATH-VOTEs
                    Some(deadline) if self.is_fast(slot, *deadline, good) => {
                        from.max(*deadline + timing.fast())
                    }
                    _ => {
                        let overdue = deadlines.get(&slot).map(|at| *at + timing.sync.pull_after);
                        let known = shared.max(good.start) + timing.votes();
                        let asked = from.max(*committed).max(known);
                        asked.max(overdue.unwrap_or(asked)) + timing.proposals()
                    }
                };
                if due > good.end {
                    break;
                }
                events.blocks_judged += 1;
                if emitted.is_none_or(|at| at > due) {
                    found.push(Violation::LateBlock(slot, id, due));
                }
            }
            let Some(emitted) = emitted else {
                break;
            };
            from = from.max(emitted);
        }
    }

    // when the correct validators for which this happened were f+1 by stake
    fn weak_at(&self, at: impl Fn(&Timeline) -> Option<Timestamp>) -> Option<Timestamp> {
        self.quorum_at(at, Quorums::is_weak)
    }

    // the same for 2f+1
    fn strong_at(&self, at: impl Fn(&Timeline) -> Option<Timestamp>) -> Option<Timestamp> {
        self.quorum_at(at, Quorums::is_strong)
    }

    fn quorum_at(
        &self,
        at: impl Fn(&Timeline) -> Option<Timestamp>,
        is_enough: fn(&Quorums, &ValidatorSet) -> bool,
    ) -> Option<Timestamp> {
        let when = |id| Some((at(self.line(id))?, id));
        let mut have: Vec<(Timestamp, NodeId)> = self.correct().filter_map(when).collect();
        have.sort();
        (1..=have.len()).find_map(|count| {
            let (quorums, set) = self.stake_of(have[..count].iter().map(|(_, id)| *id));
            is_enough(&quorums, &set).then(|| have[count - 1].0)
        })
    }

    // The block of every slot whose deadline is far enough back. One that came
    // with the block before it was held up by that one.
    fn missing_blocks(
        &self,
        id: NodeId,
        good: &GoodPeriod,
        deadlines: &Deadlines,
        found: &mut Vec<Violation>,
        slowest: &mut TimestampDelta,
    ) {
        let timing = &self.promise.timing;
        let line = self.line(id);
        let mut last = Some(Timestamp::GENESIS);
        for (slot, deadline) in deadlines {
            let opened = self
                .correct()
                .filter_map(|id| self.line(id).opened.get(slot));
            let from = opened
                .fold(*deadline, |from, at| from.max(*at))
                .max(good.start);
            let due = from + timing.repeat() + timing.block();
            if due > good.end {
                break;
            }
            let at = line.emitted.get(slot).copied();
            let waited = at.and_then(|at| at.duration_since(from));
            *slowest = (*slowest).max(waited.unwrap_or(TimestampDelta::ZERO));
            if at.is_none_or(|at| at > due) && at != last {
                found.push(Violation::NoBlock(*slot, id, due));
            }
            last = at;
        }
    }

    // no correct validator emitted a block in the last half second
    fn stalled_before(&self, at: Timestamp) -> bool {
        let quiet = at.saturating_sub_delta(TimestampDelta::from_millis(500))..at;
        let mut lines = self.timelines.values();
        at >= Timestamp::from_millis(1_000)
            && !lines.any(|line| line.emitted.values().any(|at| quiet.contains(at)))
    }

    // Whether the certified cap has to be close enough to the slot by this time:
    // the chains of all correct validators ended at one cap, with votes for it.
    fn is_gate_open(&self, slot: Slot, by: Timestamp, good: &GoodPeriod) -> bool {
        let rests: Vec<_> = self.correct().map(|id| self.line(id).rests()).collect();
        let lowest = (slot.0 + 1).saturating_sub(self.promise.cutoff);
        (lowest..=slot.0).map(Slot).any(|cap| {
            rests.iter().all(|rests| {
                let mut at = rests.get(&cap).into_iter();
                at.any(|at| good.start <= *at && *at + self.promise.timing.hop < by)
            })
        })
    }

    // A slot is timely if every correct validator opened it by D - Delta and its
    // proposals leave in the good period: a lost one is not sent again.
    fn inclusion(&self, deadlines: &Deadlines, found: &mut Vec<Violation>, events: &mut Events) {
        let timing = &self.promise.timing;
        let lead = self.promise.lead.max(timing.delta);
        for (slot, deadline) in deadlines {
            let start = deadline.saturating_sub_delta(lead);
            let starts = deadline.saturating_sub_delta(timing.delta);
            let mut good = self.promise.good.iter();
            let Some(good) = good.find(|good| good.start <= start && start < good.end) else {
                events.untimely_start += 1;
                continue;
            };
            if *deadline + timing.slot() > good.end {
                events.untimely_end += 1;
                continue;
            }
            if self.opened_everywhere(*slot).is_none_or(|at| at > start) {
                events.untimely_opening += 1;
                continue;
            }
            let entries = self.correct().find_map(|id| {
                self.swarm.with_node(&id, |node| {
                    let record = node.blocks().get(slot)?;
                    Some(record.entry.entries.clone())
                })
            });
            let Some(entries) = entries else {
                events.untimely_block += 1;
                continue;
            };
            let proposers = self.promise.epoch.proposers_at(*slot).expect("in range");
            for (lane, proposer) in proposers.iter() {
                let Some(proposer) = proposer.filter(|id| self.promise.correct.contains(id)) else {
                    continue;
                };
                let line = self.line(proposer);
                let sent = line.proposed.get(slot);
                if sent.is_none_or(|at| *at > starts) {
                    // F-cutoff-gate: the planner waits for the certified cap
                    let caps = line.agreed.iter().filter(|(_, at)| **at < starts);
                    let cap = caps.map(|(cap, _)| cap.0).max().unwrap_or(0);
                    let is_behind = slot.0 >= cap + self.promise.cutoff;
                    if is_behind && !self.is_gate_open(*slot, starts, good) {
                        events.gated += 1;
                    } else {
                        found.push(Violation::Silent(*slot, lane, proposer));
                    }
                    continue;
                }
                if sent == Some(&starts) && !self.promise.at_the_last_instant {
                    events.last_instant += 1;
                    continue;
                }
                events.timely += 1;
                if entries[lane].is_excluded() {
                    found.push(Violation::Censored(*slot, lane, proposer));
                }
            }
        }
    }
}

// a good period, from sim times; trouble begins at the instant `to`
pub fn good(from: Duration, to: Duration) -> GoodPeriod {
    let at = |at: Duration| Timestamp::from_nanos(at.as_nanos());
    debug_assert_eq!(time_of(at(from)).0, from.as_nanos() as i128);
    GoodPeriod {
        start: at(from),
        end: at(to).saturating_sub_delta(TimestampDelta::from_nanos(1)),
    }
}
