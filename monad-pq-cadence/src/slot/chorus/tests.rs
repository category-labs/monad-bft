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

//! One instance, driven by hand: this node is validator 0, and the tests
//! write the messages of the others.

use monad_mcp_common::{
    spec::ProposalHeader as _,
    stub::{KeyPair, NodeCredential, ValidatorData, verify_stats},
};
use monad_mcp_epoch::stub::election::{
    ProposerScheduleConfig, RotatingProposerSchedule, RoundRobinLeaderSchedule,
};
use monad_pq_api::{ProposalDAEvent, SignedProposalHeader, TimestampDelta};
use monad_pq_coda::{CodaMessage, CodaPersist, CountedVote, Step};
use monad_pq_test_util::{epoch_with, epoch_with_stakes};

use super::{
    super::test_util::{decoded, invalid, proposal_header},
    *,
};

const SLOT: Slot = Slot(3);
const D: u64 = 1000;
const DELTA: u64 = 50;
const OUT: Entry = Entry::Excluded;

fn at(millis: u64) -> Timestamp {
    Timestamp::from_millis(millis)
}

fn lanes<T>(values: Vec<T>) -> Lanes<T> {
    Lanes::from_vec(values).unwrap()
}

fn header(lane: u8, variant: u8) -> SignedProposalHeader {
    proposal_header(SLOT.get(), lane, variant)
}

fn root(lane: u8, variant: u8) -> Entry {
    Entry::Included(header(lane, variant).pid())
}

fn pid(lane: u8, variant: u8) -> ProposalId {
    header(lane, variant).pid()
}

fn holders(ids: &[usize]) -> ValidatorSet {
    let ids = ids.iter().copied();
    ids.map(ValidatorIndex::new_unchecked).collect()
}

struct Node {
    chorus: QuantumChorus,
    epoch: EpochHandle,
    sent: Vec<CadenceWireMsg>,
    da: Vec<ChorusDACommand>,
    commits: Vec<(Metablock, CommitPath)>,
    speculative: Vec<Metablock>,
    // the last record written
    stored: SlotPersist,
    halts: usize,
    wakes: Vec<(Timestamp, ChorusTimer)>,
    // the own messages handed to the validator's ranges
    ranged: Vec<RangeKind>,
}

impl Node {
    fn new(n: u64, num_lanes: u64) -> Self {
        Self::in_epoch(epoch_with(n, num_lanes), SlotPersist::default())
    }

    fn in_epoch(epoch: EpochHandle, stored: SlotPersist) -> Self {
        let chorus = QuantumChorus::recover(Self::context(&epoch), at(D), stored.clone());
        Self::of(chorus, epoch, stored)
    }

    fn context(epoch: &EpochHandle) -> ChorusContext {
        let config = ChorusConfig {
            delta: TimestampDelta::from_millis(DELTA),
            credential: NodeCredential::dummy(0),
        };
        QuantumChorus::context_at(&config, SLOT, epoch).unwrap()
    }

    // a slot the validator declined and has not opened
    fn declined(n: u64, num_lanes: u64, seed: DeclineSeed) -> Self {
        let epoch = epoch_with(n, num_lanes);
        let chorus = QuantumChorus::declined(Self::context(&epoch), at(D), seed);
        Self::of(chorus, epoch, SlotPersist::default())
    }

    // a slot of a restarted validator that the gate has not opened again
    fn recovered(stored: SlotPersist, in_ranges: InRanges, range_path: CommitPath) -> Self {
        let epoch = epoch_with(4, 2);
        let context = Self::context(&epoch);
        let record = stored.clone();
        let chorus = QuantumChorus::recovered(context, at(D), record, in_ranges, range_path);
        Self::of(chorus, epoch, stored)
    }

    fn of(chorus: QuantumChorus, epoch: EpochHandle, stored: SlotPersist) -> Self {
        Self {
            chorus,
            epoch,
            sent: Vec::new(),
            da: Vec::new(),
            commits: Vec::new(),
            speculative: Vec::new(),
            stored,
            halts: 0,
            wakes: Vec::new(),
            ranged: Vec::new(),
        }
    }

    fn restarted(&self, now: u64) -> Self {
        let mut node = Self::in_epoch(self.epoch.clone(), self.stored.clone());
        assert!(node.chorus.poll().is_none(), "silent before resume");
        node.chorus.resume(at(now));
        node.drain();
        node
    }

    fn drain(&mut self) {
        while let Some(output) = self.chorus.poll() {
            match output {
                PqSlotOutput::ScheduleAt(at, timer) => self.wakes.push((at, timer)),
                PqSlotOutput::Send(outbound) => {
                    assert_eq!(outbound.to, SlotRecipients::Broadcast);
                    let repeat = Some(RepeatUntil::CapAdvanced(SLOT));
                    assert_eq!(outbound.qos.repeat_until, repeat);
                    self.assert_stored(&outbound.message);
                    self.sent.push(outbound.message);
                }
                PqSlotOutput::Local(command) => self.da.push(command),
                PqSlotOutput::SpeculativeCommit(metablock) => self.speculative.push(metablock),
                PqSlotOutput::Commit(metablock, path) => {
                    assert_eq!(self.stored.finalized, Some((metablock.clone(), path)));
                    self.commits.push((metablock, path));
                }
                PqSlotOutput::Persist(record) => self.stored = record,
                PqSlotOutput::Ranged(kind) => {
                    self.assert_ranged(kind);
                    self.ranged.push(kind);
                }
                PqSlotOutput::Halt => {
                    assert!(self.stored.halted);
                    self.halts += 1;
                }
            }
        }
    }

    // what leaves is in the record already
    fn assert_stored(&self, message: &CadenceWireMsg) {
        let stored = &self.stored;
        let is_stored = match message {
            CadenceWireMsg::Vote { entries, .. } => stored.vote.as_ref() == Some(entries),
            CadenceWireMsg::PathVote { entries, .. } => stored.path_vote.as_ref() == Some(entries),
            CadenceWireMsg::Finalized { metablock, .. } => {
                matches!(&stored.finalized, Some((finalized, _)) if finalized == metablock)
            }
            CadenceWireMsg::Coda { messages, .. } => messages.iter().all(|sent| {
                let coda = stored.coda.as_ref().unwrap();
                coda[sent.lane].sent.contains(&sent.message)
            }),
            // the runtime's
            CadenceWireMsg::RangeVote { .. }
            | CadenceWireMsg::RangePathVote { .. }
            | CadenceWireMsg::RangeFinalized { .. } => false,
        };
        assert!(is_stored, "{message:?}");
    }

    // what goes into a range is in the record already, with every entry ⊥
    fn assert_ranged(&self, kind: RangeKind) {
        let stored = &self.stored;
        let is_stored = match kind {
            RangeKind::Vote => stored.vote.as_ref().is_some_and(is_empty),
            RangeKind::PathVote => stored.path_vote.as_ref().is_some_and(is_all_fast_empty),
            RangeKind::Finalized => {
                matches!(&stored.finalized, Some((finalized, _)) if is_empty(finalized))
            }
        };
        assert!(is_stored, "{kind:?}");
    }

    fn da(&mut self, now: u64, lane: u8, event: ProposalDAEvent) {
        let j = Lane::new_unchecked(lane);
        let event = ChorusDAEvent { j, event };
        self.chorus.handle_input(at(now), event);
        self.drain();
    }

    fn proposal(&mut self, now: u64, lane: u8, variant: u8) {
        let header = header(lane, variant);
        let pid = header.pid();
        self.da(now, lane, ProposalDAEvent::HeaderReceived(header));
        self.da(now, lane, ProposalDAEvent::ObligationFulfilled(pid));
    }

    fn deliver(&mut self, now: u64, from: u64, message: CadenceWireMsg) {
        let sender = NodeId::dummy(from);
        self.chorus.handle_message(at(now), sender, message);
        self.drain();
    }

    fn vote(&mut self, now: u64, from: u64, entries: &[Entry]) {
        let entries = lanes(entries.to_vec());
        let key = KeyPair::dummy(from);
        self.deliver(now, from, CadenceWireMsg::signed_vote(SLOT, entries, &key));
    }

    fn path(&mut self, now: u64, from: u64, entries: &[PathEntry]) {
        let entries = lanes(entries.to_vec());
        let key = KeyPair::dummy(from);
        let message = CadenceWireMsg::signed_path_vote(SLOT, entries, &key);
        self.deliver(now, from, message);
    }

    fn finalized(&mut self, now: u64, from: u64, entries: &[Entry]) {
        let metablock = lanes(entries.to_vec());
        let slot = SLOT;
        self.deliver(now, from, CadenceWireMsg::Finalized { slot, metablock });
    }

    fn coda(&mut self, now: u64, from: u64, lane: u8, step: Step, value: Choice<Entry>) {
        let message = CodaMessage {
            step,
            view: 0,
            value,
        };
        let lane = Lane::new_unchecked(lane);
        let messages = vec![LaneMessage { lane, message }];
        let slot = SLOT;
        self.deliver(now, from, CadenceWireMsg::Coda { slot, messages });
    }

    fn inject(&mut self, now: u64, casts: &[(usize, RangeKind)]) {
        let casts = casts.iter().map(|(from, kind)| (v(*from), *kind));
        self.chorus.inject(at(now), casts);
        self.drain();
    }

    fn participate(&mut self, now: u64) {
        self.chorus.participate(at(now));
        self.drain();
    }

    fn decline(&mut self, now: u64) {
        self.chorus.decline(at(now));
        self.drain();
    }

    fn resume(&mut self, now: u64) {
        self.chorus.resume(at(now));
        self.drain();
    }

    // the casts handed to the ranges since the last call
    fn take_ranged(&mut self) -> Vec<RangeKind> {
        mem::take(&mut self.ranged)
    }

    // any wake: the rules read the time only
    fn wake(&mut self, now: u64) {
        self.chorus.handle_deadline(at(now));
        self.drain();
    }

    fn own_vote(&self) -> Option<Vec<Entry>> {
        self.stored.vote.clone().map(|v| v.into_iter().collect())
    }

    fn own_path(&self) -> Option<Vec<PathEntry>> {
        let path_vote = self.stored.path_vote.clone();
        path_vote.map(|v| v.into_iter().collect())
    }

    fn adopted(&self) -> Option<Vec<Entry>> {
        self.stored.adopted.clone().map(|v| v.into_iter().collect())
    }

    fn count(&self, kind: fn(&CadenceWireMsg) -> bool) -> usize {
        self.sent.iter().filter(|message| kind(message)).count()
    }

    fn pins_of(&self, wanted: ProposalId) -> Vec<ValidatorSet> {
        let pins = self.da.iter().filter_map(|command| match command {
            ChorusDACommand::Pin { pid, holders, .. } if *pid == wanted => Some(*holders),
            _ => None,
        });
        pins.collect()
    }
}

fn is_vote(message: &CadenceWireMsg) -> bool {
    matches!(message, CadenceWireMsg::Vote { .. })
}

fn is_path_vote(message: &CadenceWireMsg) -> bool {
    matches!(message, CadenceWireMsg::PathVote { .. })
}

fn is_finalized(message: &CadenceWireMsg) -> bool {
    matches!(message, CadenceWireMsg::Finalized { .. })
}

const OUT_FAST: PathEntry = PathEntry::Fast(OUT);
const OUT_FALLBACK: PathEntry = PathEntry::Fallback(OUT);

#[test]
fn the_vote_is_cast_once_at_the_deadline_which_still_counts() {
    let mut node = Node::new(4, 3);
    node.proposal(D - 10, 0, 0);
    node.wake(D - 1);
    assert_eq!(node.own_vote(), None);
    // at exactly D the event is counted, and then the vote is due
    node.da(D, 1, ProposalDAEvent::HeaderReceived(header(1, 0)));
    assert_eq!(node.own_vote(), Some(vec![root(0, 0), OUT, OUT]));

    let mut node = Node::new(4, 2);
    node.da(D - 10, 0, ProposalDAEvent::HeaderReceived(header(0, 0)));
    node.da(D - 10, 1, ProposalDAEvent::HeaderReceived(header(1, 0)));
    // the deadline's own wake is late: an arrival after D does not count
    node.da(D + 1, 1, ProposalDAEvent::ObligationFulfilled(pid(1, 0)));
    assert_eq!(node.own_vote(), Some(vec![OUT, OUT]));
    node.proposal(D + 2, 0, 0);
    node.wake(D + 3);
    // cast after the deadline with every entry ⊥: in the range
    assert_eq!(node.ranged, [RangeKind::Vote]);
    assert_eq!(node.count(is_vote), 0);

    let mut node = Node::new(4, 2);
    let events = [
        (0, ProposalDAEvent::HeaderReceived(header(0, 0))),
        (1, ProposalDAEvent::HeaderReceived(header(1, 0))),
        (0, ProposalDAEvent::ObligationFulfilled(pid(0, 0))),
    ];
    for (lane, event) in events {
        node.da(D - 10, lane, event);
    }
    node.da(D, 1, ProposalDAEvent::ObligationFulfilled(pid(1, 0)));
    assert_eq!(node.own_vote(), Some(vec![root(0, 0), root(1, 0)]));
}

#[test]
fn a_node_votes_early_with_a_proposal_of_every_proposer() {
    let mut node = Node::new(4, 2);
    node.proposal(D - 20, 0, 0);
    assert_eq!(node.own_vote(), None);
    node.proposal(D - 10, 1, 0);
    assert_eq!(node.own_vote(), Some(vec![root(0, 0), root(1, 0)]));
    // the own roots are pinned at the vote, before anyone else named them
    assert_eq!(node.pins_of(pid(0, 0)), [ValidatorSet::new()]);
    assert_eq!(node.pins_of(pid(1, 0)), [ValidatorSet::new()]);
}

// a rotation of 10 slots: lane 1 is vacant until the second one
fn ramp_up_epoch() -> EpochHandle {
    let validators = ValidatorData::dummy(4);
    let config = ProposerScheduleConfig {
        concurrent_proposers: 2,
        observation_cutoff: 1,
        rotation_slack: 9,
        slots_per_epoch: 1000,
    };
    let leaders = RoundRobinLeaderSchedule::new(&config);
    let schedule = RotatingProposerSchedule::new(config, leaders, &validators);
    EpochHandle::new(validators, schedule.unwrap())
}

#[test]
fn a_lane_without_a_proposer_is_excluded_and_nobody_may_name_a_root_on_it() {
    let epoch = ramp_up_epoch();
    let proposers = epoch.proposers_at(SLOT).unwrap();
    assert!(proposers.proposer(Lane::new_unchecked(0)).is_some());
    assert!(proposers.proposer(Lane::new_unchecked(1)).is_none());

    let mut node = Node::in_epoch(epoch, SlotPersist::default());
    node.proposal(D - 10, 1, 0);
    assert_eq!(node.own_vote(), None);
    // the vacant lane does not hold the early vote back
    node.proposal(D - 10, 0, 0);
    assert_eq!(node.own_vote(), Some(vec![root(0, 0), OUT]));

    let bad = [root(0, 0), root(1, 0)];
    for from in 1..4 {
        node.vote(D, from, &bad);
        node.path(D, from, &bad.map(PathEntry::Fallback));
        node.finalized(D, from, &bad);
        let value = Choice::Value(root(1, 0));
        node.coda(D, from, 1, Step::Vote1, value);
        node.coda(D, from, 4, Step::Vote1, Choice::Value(OUT));
    }
    assert_eq!(node.chorus.votes.voters().len(), 1);
    assert!(node.chorus.path_votes.voters().is_empty());
    assert!(node.commits.is_empty());
    assert_eq!(node.count(|m| matches!(m, CadenceWireMsg::Coda { .. })), 0);
}

#[test]
fn a_path_vote_waits_for_the_round_or_for_matching_votes() {
    let own = [root(0, 0)];
    let mut node = Node::new(4, 1);
    node.proposal(D - 10, 0, 0);
    node.vote(D, 1, &own);
    node.vote(D, 2, &[OUT]);
    node.wake(D + DELTA - 1);
    assert_eq!(node.own_path(), None);
    // three votes, none matched by a quorum: due at D + Δ, once decoded
    node.da(D + DELTA - 1, 0, decoded(pid(0, 0)));
    assert_eq!(node.own_path(), None);
    node.wake(D + DELTA);
    assert_eq!(node.own_path(), Some(vec![PathEntry::Fallback(own[0])]));
    node.vote(D + DELTA, 3, &own);
    assert_eq!(node.count(is_path_vote), 1);

    // the same quorum of matching votes, before the deadline
    let mut node = Node::new(4, 1);
    node.proposal(D - 10, 0, 0);
    node.vote(D - 9, 1, &own);
    node.vote(D - 8, 2, &own);
    assert_eq!(node.own_path(), Some(vec![PathEntry::Fast(own[0])]));

    // at D + Δ without 2f+1 votes
    let mut node = Node::new(4, 1);
    node.vote(D, 1, &[OUT]);
    node.wake(D + 3 * DELTA);
    assert_eq!(node.own_path(), None);
    node.vote(D + 3 * DELTA, 2, &[OUT]);
    assert_eq!(node.own_path(), Some(vec![OUT_FAST]));
}

#[test]
fn an_unresolved_candidate_holds_the_path_vote_until_two_delta() {
    let votes = |node: &mut Node| {
        node.vote(D, 1, &[root(0, 0), OUT]);
        node.vote(D, 2, &[root(0, 0), OUT]);
    };
    let mut node = Node::new(4, 2);
    votes(&mut node);
    node.wake(D);
    node.wake(D + 2 * DELTA - 1);
    assert_eq!(node.own_path(), None);
    node.wake(D + 2 * DELTA);
    assert_eq!(node.own_path(), Some(vec![OUT_FALLBACK, OUT_FAST]));

    let mut node = Node::new(4, 2);
    votes(&mut node);
    node.wake(D + 2 * DELTA - 1);
    node.da(D + 2 * DELTA - 1, 0, decoded(pid(0, 0)));
    let decoded = PathEntry::Fallback(root(0, 0));
    assert_eq!(node.own_path(), Some(vec![decoded, OUT_FAST]));
}

// Votes, path votes and finalization of a root every validator voted for.
fn run_fast_path(node: &mut Node) {
    node.proposal(D - 10, 0, 0);
    for from in 1..3 {
        node.vote(D - 5, from, &[root(0, 0)]);
    }
    for from in 1..3 {
        node.path(D, from, &[PathEntry::Fast(root(0, 0))]);
    }
}

#[test]
fn speculation_and_the_fast_path_wait_for_da() {
    let mut node = Node::new(4, 1);
    run_fast_path(&mut node);
    assert!(node.speculative.is_empty() && node.commits.is_empty());
    node.da(D, 0, decoded(pid(0, 0)));
    let metablock = lanes(vec![root(0, 0)]);
    assert_eq!(node.speculative, std::slice::from_ref(&metablock));
    assert_eq!(node.commits, [(metablock, CommitPath::Fast)]);
    assert_eq!(node.count(is_finalized), 1);

    let mut node = Node::new(4, 1);
    run_fast_path(&mut node);
    node.da(D, 0, invalid(pid(0, 0)));
    assert_eq!(node.speculative, [lanes(vec![OUT])]);
    assert_eq!(node.commits, [(lanes(vec![OUT]), CommitPath::Fast)]);
}

#[test]
fn nothing_is_speculated_after_finalizing() {
    let mut node = Node::new(4, 1);
    run_fast_path(&mut node);
    node.finalized(D, 1, &[root(0, 0)]);
    node.finalized(D, 2, &[root(0, 0)]);
    let metablock = lanes(vec![root(0, 0)]);
    assert_eq!(node.commits, [(metablock, CommitPath::HaltingGadget)]);
    node.da(D, 0, decoded(pid(0, 0)));
    assert!(node.speculative.is_empty());
    assert_eq!(node.commits.len(), 1);
}

// D-chorus-020: the first clean set to form holds the fast ⊥ of validator 1;
// one that adopts the root completes before D + 2Δ.
#[test]
fn adoption_reads_everything_accepted_by_then() {
    let mut node = Node::new(5, 1);
    let named = PathEntry::Fallback(root(0, 0));
    node.vote(D, 1, &[OUT]);
    node.vote(D, 2, &[root(0, 0)]);
    node.vote(D, 3, &[root(0, 0)]);
    node.path(D + 60, 1, &[OUT_FAST]);
    node.path(D + 61, 2, &[named]);
    node.path(D + 62, 4, &[OUT_FALLBACK]);
    // the own path vote gives up on the root: with it, {0, 1, 2, 4} is clean
    node.wake(D + 2 * DELTA - 1);
    assert_eq!(node.adopted(), None);
    node.path(D + 2 * DELTA - 1, 3, &[named]);
    node.wake(D + 2 * DELTA);
    assert_eq!(node.own_path(), Some(vec![OUT_FALLBACK]));
    assert_eq!(node.adopted(), Some(vec![root(0, 0)]));
}

#[test]
fn the_adopted_entries_start_every_lane_in_the_same_message() {
    let mut node = Node::new(4, 2);
    for from in 1..4 {
        node.vote(D, from, &[OUT, OUT]);
        node.path(D + 60, from, &[OUT_FALLBACK, OUT_FALLBACK]);
    }
    node.wake(D + 2 * DELTA - 1);
    let coda = |m: &CadenceWireMsg| matches!(m, CadenceWireMsg::Coda { .. });
    assert_eq!(node.count(coda), 0);
    node.wake(D + 2 * DELTA);
    assert_eq!(node.adopted(), Some(vec![OUT, OUT]));
    assert_eq!(node.count(coda), 1);
    let Some(CadenceWireMsg::Coda { messages, .. }) = node.sent.last() else {
        panic!("the inputs are sent last");
    };
    let steps: Vec<_> = messages
        .iter()
        .map(|m| (usize::from(m.lane), m.message.step, m.message.view))
        .collect();
    assert_eq!(steps, [(0, Step::Vote1, 0), (1, Step::Vote1, 0)]);
}

// The votes and path votes of validators 1 and 2 for the empty metablock:
// with the own ones, the fast path and a clean set on every lane.
fn others_take_the_empty_fast_path(node: &mut Node, now: u64) {
    for from in 1..3 {
        node.vote(now, from, &[OUT, OUT]);
    }
    for from in 1..3 {
        node.path(now, from, &[OUT_FAST, OUT_FAST]);
    }
}

fn dummy_vote(node: &mut Node, now: u64, from: u64, lane: u8) {
    node.coda(now, from, lane, Step::Vote1, Choice::Value(OUT));
}

fn sent_in_lane(node: &Node, lane: usize, step: Step) -> usize {
    let Some(coda) = node.stored.coda.as_ref() else {
        return 0;
    };
    let sent = coda[Lane::new_unchecked(lane as u8)].sent.iter();
    sent.filter(|message| message.step == step).count()
}

// deviation(P-fallback-on-demand): the slot of a stall. Everything arrives
// past D + 2Δ, and one call casts the path vote, finalizes on the fast path
// and finds the clean sets.
#[test]
fn a_finalized_slot_starts_the_fallback_only_when_asked() {
    let late = D + 6 * DELTA;
    let mut node = Node::new(4, 2);
    node.wake(late);
    others_take_the_empty_fast_path(&mut node, late);
    assert_eq!(node.commits, [(empty(), CommitPath::Fast)]);
    for wake in [late, late + DELTA, late + 20 * DELTA] {
        node.wake(wake);
        node.chorus.handle_timer(at(wake), ChorusTimer::Adoption);
        node.drain();
    }
    assert_eq!(node.adopted(), None);
    assert!(node.stored.coda.is_none());
    assert_eq!(node.count(is_coda), 0);
    assert!(node.sent.is_empty(), "the empty outcome is in the ranges");

    // an own Coda message that the network loops back, a stranger's and one
    // for another slot ask for nothing
    let message = CodaMessage {
        step: Step::Vote1,
        view: 0,
        value: Choice::Value(OUT),
    };
    let lane = Lane::new_unchecked(0);
    let messages = vec![LaneMessage { lane, message }];
    let (slot, other) = (SLOT, Slot(SLOT.get() + 1));
    let asking = CadenceWireMsg::Coda {
        slot,
        messages: messages.clone(),
    };
    node.deliver(late, 0, asking.clone());
    node.deliver(late, 9, asking);
    let slot = other;
    node.deliver(late, 3, CadenceWireMsg::Coda { slot, messages });
    // nor does one that names a root on a lane out of range
    dummy_vote(&mut node, late, 3, 7);
    assert_eq!((node.adopted(), node.count(is_coda)), (None, 0));

    // validator 3 did not finalize and started the fallback
    let asked = late + 21 * DELTA;
    dummy_vote(&mut node, asked, 3, 0);
    assert_eq!(node.adopted(), Some(vec![OUT, OUT]));
    assert_eq!(node.count(is_coda), 1);
    let Some(CadenceWireMsg::Coda { messages, .. }) = node.sent.last() else {
        panic!("the inputs are sent last");
    };
    let steps: Vec<_> = messages
        .iter()
        .map(|m| (usize::from(m.lane), m.message.step, m.message.view))
        .collect();
    // The message that asked is counted: with the own vote it makes the
    // f + 1 behind the CANDIDATE of lane 0, and with one more the quorum
    // behind the second vote. Lane 1 has two votes then.
    let inputs = [(0, Step::Vote1, 0), (1, Step::Vote1, 0)];
    assert_eq!(steps, [inputs[0], (0, Step::Candidate, 1), inputs[1]]);
    dummy_vote(&mut node, asked, 1, 0);
    dummy_vote(&mut node, asked, 1, 1);
    assert_eq!(sent_in_lane(&node, 0, Step::Vote2), 1);
    assert_eq!(sent_in_lane(&node, 1, Step::Vote2), 0);
    assert_eq!(node.commits.len(), 1);
    assert!(!node.chorus.is_halted());
}

#[test]
fn a_slot_that_has_not_finalized_starts_the_fallback_unasked() {
    let mut node = Node::new(7, 2);
    for from in 1..5 {
        node.vote(D, from, &[OUT, OUT]);
        node.path(D + 60, from, &[OUT_FALLBACK, OUT_FALLBACK]);
    }
    node.wake(D + 2 * DELTA);
    assert!(node.commits.is_empty());
    assert_eq!(node.adopted(), Some(vec![OUT, OUT]));
    assert_eq!(node.count(is_coda), 1);
    // finalizing afterwards stops nothing: the fallback runs until the halt
    for from in 1..4 {
        node.finalized(D + 3 * DELTA, from, &[OUT, OUT]);
    }
    assert_eq!(node.commits, [(empty(), CommitPath::HaltingGadget)]);
    assert!(!node.chorus.is_halted());
    for from in 1..5 {
        dummy_vote(&mut node, D + 3 * DELTA, from, 0);
    }
    assert_eq!(sent_in_lane(&node, 0, Step::Vote2), 1);
}

// The request is remembered until the conditions of Steps 4 and 5 hold.
#[test]
fn a_request_before_the_adoption_is_due_starts_the_fallback_then() {
    let mut node = Node::new(4, 2);
    node.wake(D);
    others_take_the_empty_fast_path(&mut node, D + 5);
    assert_eq!(node.commits, [(empty(), CommitPath::Fast)]);
    dummy_vote(&mut node, D + 10, 3, 0);
    node.wake(D + 2 * DELTA - 1);
    assert_eq!((node.adopted(), node.count(is_coda)), (None, 0));
    node.wake(D + 2 * DELTA);
    assert_eq!(node.adopted(), Some(vec![OUT, OUT]));
    assert_eq!(node.count(is_coda), 1);

    // finalized through the halting gadget, without a clean set: asked, it
    // waits for one as before
    let mut node = Node::new(7, 2);
    node.wake(D);
    for from in 1..4 {
        node.finalized(D + 5, from, &[OUT, OUT]);
    }
    assert_eq!(node.commits, [(empty(), CommitPath::HaltingGadget)]);
    assert!(!node.chorus.is_halted());
    dummy_vote(&mut node, D + 3 * DELTA, 6, 0);
    assert_eq!((node.adopted(), node.count(is_coda)), (None, 0));
    for from in 1..5 {
        node.vote(D + 3 * DELTA, from, &[OUT, OUT]);
        node.path(D + 3 * DELTA, from, &[OUT_FAST, OUT_FAST]);
    }
    assert_eq!(node.adopted(), Some(vec![OUT, OUT]));
    assert_eq!(node.count(is_coda), 1);
}

// The request is not in the record: the repeat of the Coda message asks the
// restarted validator again, and the repeats of the votes bring its clean
// sets back.
#[test]
fn a_restarted_finalized_slot_sends_no_coda_message_and_can_still_be_asked() {
    let late = D + 6 * DELTA;
    let mut node = Node::new(4, 2);
    node.wake(late);
    others_take_the_empty_fast_path(&mut node, late);
    assert_eq!(node.commits, [(empty(), CommitPath::Fast)]);
    assert!(node.stored.adopted.is_none() && node.stored.coda.is_none());

    let mut node = node.restarted(late + DELTA);
    node.wake(late + 2 * DELTA);
    assert_eq!(node.commits, [(empty(), CommitPath::Fast)]);
    assert_eq!((node.adopted(), node.count(is_coda)), (None, 0));
    dummy_vote(&mut node, late + 2 * DELTA, 3, 0);
    assert_eq!(node.adopted(), None, "the votes were lost in the crash");
    others_take_the_empty_fast_path(&mut node, late + 3 * DELTA);
    assert_eq!(node.adopted(), Some(vec![OUT, OUT]));
    assert_eq!(node.count(is_coda), 1);

    // asked before the crash and not started: the next repeat asks again
    let mut node = Node::new(4, 2);
    node.wake(D);
    others_take_the_empty_fast_path(&mut node, D + 5);
    dummy_vote(&mut node, D + 10, 3, 0);
    let mut node = node.restarted(D + 3 * DELTA);
    others_take_the_empty_fast_path(&mut node, D + 3 * DELTA);
    assert_eq!((node.adopted(), node.count(is_coda)), (None, 0));
    dummy_vote(&mut node, D + 4 * DELTA, 3, 0);
    assert_eq!(node.adopted(), Some(vec![OUT, OUT]));
    assert_eq!(node.count(is_coda), 1);
}

// A declined slot drops the Coda messages; opened late it is asked by the
// next repeat of one.
#[test]
fn a_declined_slot_that_finalized_is_asked_after_its_opening() {
    let seed = DeclineSeed {
        path_vote: true,
        finalized: Some(CommitPath::Fast),
    };
    let mut node = Node::declined(4, 2, seed);
    for from in 1..3 {
        node.inject(
            D + 5,
            &[(from, RangeKind::Vote), (from, RangeKind::PathVote)],
        );
    }
    dummy_vote(&mut node, D + 3 * DELTA, 3, 0);
    let opened = D + 4 * DELTA;
    node.participate(opened);
    node.wake(opened);
    assert!(!node.chorus.is_halted());
    assert_eq!((node.adopted(), node.count(is_coda)), (None, 0));
    dummy_vote(&mut node, opened + DELTA, 3, 0);
    assert_eq!(node.adopted(), Some(vec![OUT, OUT]));
    assert_eq!(node.count(is_coda), 1);
    assert!(node.commits.is_empty(), "committed by the book already");
}

#[test]
fn the_fallback_finalizes_once_every_lane_decided_and_empty_excludes() {
    let mut node = Node::new(4, 2);
    let value = Choice::Value(root(0, 0));
    for from in 1..4 {
        node.coda(D, from, 0, Step::Vote2, value);
    }
    assert!(node.commits.is_empty());
    for from in 1..4 {
        node.coda(D, from, 1, Step::Vote2, Choice::Empty);
    }
    let metablock = lanes(vec![root(0, 0), OUT]);
    assert_eq!(node.commits, [(metablock.clone(), CommitPath::Coda)]);
    // finalized is not halted: the instance still votes and adopts
    assert!(!node.chorus.is_halted());
    for from in 1..4 {
        node.vote(D, from, &[root(0, 0), OUT]);
    }
    node.da(D, 0, decoded(pid(0, 0)));
    for from in 1..4 {
        let path = [PathEntry::Fast(root(0, 0)), OUT_FAST];
        node.path(D + 60, from, &path);
    }
    node.wake(D + 2 * DELTA);
    // the vote was cast at the deadline with every entry ⊥
    assert_eq!(node.ranged, [RangeKind::Vote]);
    assert_eq!(node.count(is_path_vote), 1);
    assert_eq!(node.adopted(), Some(metablock.into_iter().collect()));
    assert_eq!(node.commits.len(), 1);
}

#[test]
fn the_halting_gadget_finalizes_on_a_third_and_halts_on_two() {
    let mut node = Node::new(4, 2);
    let (a, other) = ([root(0, 0), OUT], [OUT, OUT]);
    node.finalized(D, 1, &a);
    // the second one of a sender does not count
    node.finalized(D, 1, &other);
    node.finalized(D, 2, &other);
    assert!(node.commits.is_empty());
    node.finalized(D, 3, &a);
    let expected = (lanes(a.to_vec()), CommitPath::HaltingGadget);
    assert_eq!(node.commits, std::slice::from_ref(&expected));
    // its own makes three
    assert_eq!(node.halts, 1);
    assert!(node.chorus.is_halted());
    // the root is unknown here, so DA is told to get it from anyone
    let everyone = holders(&[1, 2, 3]);
    assert_eq!(node.pins_of(pid(0, 0)).last(), Some(&everyone));
    let halts: Vec<_> = node
        .da
        .iter()
        .filter_map(|command| match command {
            ChorusDACommand::Halt { j, pid } => Some((usize::from(*j), *pid)),
            ChorusDACommand::Pin { .. } => None,
        })
        .collect();
    assert_eq!(halts, [(0, Some(pid(0, 0))), (1, None)]);
    // nothing after the halt
    let sent = node.sent.len();
    node.wake(D + 10 * DELTA);
    node.vote(D, 1, &a);
    assert_eq!((node.sent.len(), node.halts), (sent, 1));
}

#[test]
fn pins_follow_the_voters_until_the_root_is_resolved() {
    let mut node = Node::new(5, 1);
    let (a, b) = (root(0, 1), root(0, 2));
    // no pin before the own vote
    node.vote(D - 5, 2, &[b]);
    node.vote(D - 5, 3, &[b]);
    assert!(node.da.is_empty());
    node.proposal(D - 4, 0, 1);
    assert_eq!(node.pins_of(pid(0, 1)), [ValidatorSet::new()]);
    assert_eq!(node.pins_of(pid(0, 2)), [holders(&[2, 3])]);
    node.vote(D, 1, &[a]);
    assert_eq!(node.pins_of(pid(0, 1)).last(), Some(&holders(&[1])));
    // a repeat pins nothing
    node.vote(D, 1, &[a]);
    assert_eq!(node.da.len(), 3);
    node.da(D, 0, decoded(pid(0, 2)));
    node.vote(D, 4, &[b]);
    assert_eq!(node.da.len(), 3);
}

#[test]
fn path_voters_are_holders_before_anything_is_finalized() {
    let mut node = Node::new(7, 1);
    let (own, rival) = (root(0, 1), root(0, 2));
    node.proposal(D - 10, 0, 1);
    for from in 1..4 {
        node.vote(D, from, &[rival]);
    }
    assert_eq!(node.pins_of(pid(0, 1)), [ValidatorSet::new()]);
    assert_eq!(node.pins_of(pid(0, 2)), [holders(&[1, 2, 3])]);
    // 4 to 6 named neither root in a vote
    node.path(D, 4, &[PathEntry::Fallback(rival)]);
    node.path(D, 5, &[PathEntry::Fast(rival)]);
    node.path(D, 6, &[PathEntry::Fallback(own)]);
    assert_eq!(
        node.pins_of(pid(0, 2))[1..],
        [holders(&[1, 2, 3, 4]), holders(&[1, 2, 3, 4, 5])]
    );
    assert_eq!(node.pins_of(pid(0, 1))[1..], [holders(&[6])]);
    assert!(node.commits.is_empty());

    // a path vote for a root below f+1 votes pins nothing
    let mut node = Node::new(7, 1);
    node.wake(D);
    node.vote(D, 1, &[rival]);
    node.path(D, 4, &[PathEntry::Fallback(rival)]);
    assert!(node.da.is_empty());
}

#[test]
fn everyone_is_a_holder_from_two_delta_once_the_path_vote_is_out() {
    let rival = root(0, 2);
    let everyone = holders(&[1, 2, 3, 4, 5, 6]);
    let voted = |own: u8| {
        let mut node = Node::new(7, 1);
        node.proposal(D - 10, 0, own);
        for from in 1..4 {
            node.vote(D, from, &[rival]);
        }
        node
    };

    // the second round starts with a fifth vote, after D + 2Δ
    let mut node = voted(1);
    node.wake(D + 2 * DELTA);
    assert_eq!(node.own_path(), None);
    assert_eq!(node.pins_of(pid(0, 2)), [holders(&[1, 2, 3])]);
    node.vote(D + 2 * DELTA + 1, 4, &[OUT]);
    assert_eq!(node.own_path(), Some(vec![OUT_FALLBACK]));
    assert_eq!(node.pins_of(pid(0, 2))[1..], [everyone]);
    assert_eq!(node.pins_of(pid(0, 1)), [ValidatorSet::new(), everyone]);

    // the timer alone widens the pins, not a moment earlier
    let mut node = voted(2);
    node.vote(D, 4, &[rival]);
    assert_eq!(node.own_path(), Some(vec![PathEntry::Fast(rival)]));
    node.wake(D + 2 * DELTA - 1);
    let named = Some(holders(&[1, 2, 3, 4]));
    assert_eq!(node.pins_of(pid(0, 2)).last().copied(), named);
    let restarted = node.restarted(D + 2 * DELTA);
    node.wake(D + 2 * DELTA);
    assert_eq!(node.pins_of(pid(0, 2)).last(), Some(&everyone));
    // a restart asks everyone at once, before it hears of any vote
    assert_eq!(restarted.pins_of(pid(0, 2)), [everyone]);
}

// The own path vote is on another root already, but Fast(b) of another
// validator is acceptable only once b is resolved.
#[test]
fn a_rival_that_reaches_a_third_after_the_path_vote_is_pinned() {
    for verdict in [decoded(pid(0, 1)), invalid(pid(0, 1))] {
        let mut node = Node::new(7, 1);
        let (a, b) = (root(0, 1), root(0, 2));
        node.wake(D);
        node.da(D, 0, verdict);
        for (from, entry) in [(1, a), (2, a), (3, a), (4, b)] {
            node.vote(D + DELTA, from, &[entry]);
        }
        assert!(node.own_path().is_some());
        node.vote(D + DELTA, 5, &[b]);
        assert!(node.da.is_empty(), "a is resolved and b is below f+1");
        node.vote(D + DELTA, 6, &[b]);
        assert_eq!(node.pins_of(pid(0, 2)), [holders(&[4, 5, 6])]);
    }
}

// Finalized by the gadget, before D and short of a halt.
#[test]
fn the_finalized_root_is_pinned_before_the_commit_and_gains_holders() {
    let mut node = Node::new(7, 2);
    let named = [root(0, 0), OUT];
    for from in 1..3 {
        node.finalized(D - 90, from, &named);
    }
    let metablock = lanes(named.to_vec());
    let last = CadenceWireMsg::Finalized {
        slot: SLOT,
        metablock,
    };
    node.chorus
        .handle_message(at(D - 90), NodeId::dummy(3), last);
    let outputs: Vec<_> = std::iter::from_fn(|| node.chorus.poll()).collect();
    let position = |wanted: fn(&PqSlotOutput<QuantumChorus>) -> bool| {
        outputs.iter().position(wanted).expect("an output")
    };
    let pin = position(|o| matches!(o, PqSlotOutput::Local(ChorusDACommand::Pin { .. })));
    let commit = position(|o| matches!(o, PqSlotOutput::Commit(..)));
    assert!(pin < commit);
    assert!(!node.chorus.is_halted());

    // the holders grow with votes and path votes, though this node has not
    // voted, until DA resolved the root
    node.vote(D - 80, 4, &named);
    node.path(D - 80, 5, &[PathEntry::Fallback(root(0, 0)), OUT_FALLBACK]);
    assert_eq!(node.own_vote(), None);
    let pins = [holders(&[1, 2, 3, 4]), holders(&[1, 2, 3, 4, 5])];
    assert_eq!(node.pins_of(pid(0, 0)), pins);
    node.da(D - 70, 0, decoded(pid(0, 0)));
    node.vote(D - 70, 6, &named);
    assert_eq!(node.pins_of(pid(0, 0)), pins);
}

#[test]
fn a_restarted_finalized_slot_pins_again_as_holders_arrive() {
    let stored = SlotPersist {
        finalized: Some((lanes(vec![root(0, 0)]), CommitPath::HaltingGadget)),
        ..SlotPersist::default()
    };
    let mut node = Node::in_epoch(epoch_with(7, 1), stored).restarted(D - 90);
    assert_eq!(node.pins_of(pid(0, 0)), [ValidatorSet::new()]);
    node.finalized(D - 80, 1, &[root(0, 0)]);
    node.vote(D - 80, 2, &[root(0, 0)]);
    let pins = [ValidatorSet::new(), holders(&[1]), holders(&[1, 2])];
    assert_eq!(node.pins_of(pid(0, 0)), pins);
}

#[test]
fn a_da_event_for_a_lane_out_of_range_is_ignored() {
    let mut node = Node::new(4, 1);
    node.proposal(D - 10, 1, 0);
    node.da(D - 10, 1, decoded(pid(1, 0)));
    node.wake(D);
    assert_eq!(node.own_vote(), Some(vec![OUT]));
}

// The f+1 votes for the root exist only at some nodes: junk that a proposer
// got decoded before must not hide the root the quorum chose.
#[test]
fn decoded_junk_does_not_hide_the_root_of_the_quorum() {
    let mut node = Node::new(4, 1);
    for variant in 1..30 {
        node.proposal(D - 10, 0, variant);
        node.da(D - 10, 0, decoded(pid(0, variant)));
    }
    let chosen = root(0, 0);
    for from in 1..4 {
        node.vote(D + 5, from, &[chosen]);
        node.path(D + 5, from, &[PathEntry::Fast(chosen)]);
    }
    assert!(node.commits.is_empty());
    node.da(D + 5, 0, decoded(pid(0, 0)));
    assert_eq!(node.commits, [(lanes(vec![chosen]), CommitPath::Fast)]);
}

#[test]
fn a_repeated_forgery_is_verified_once_and_silences_nobody() {
    let mut node = Node::new(4, 1);
    let forged = |variant| {
        let entries = lanes(vec![root(0, variant)]);
        CadenceWireMsg::signed_vote(SLOT, entries, &KeyPair::dummy(3))
    };
    let verified = || verify_stats().single_verifies;
    let voters = |node: &Node| *node.chorus.votes.voters();

    let start = verified();
    for _ in 0..3 {
        node.deliver(D, 1, forged(0));
    }
    assert_eq!(verified() - start, 1);

    // a flood under the id of validator 2 takes nothing from the others
    let flood = 1..=2 * MAX_FORGERIES as u8;
    for variant in flood.clone() {
        node.deliver(D, 2, forged(variant));
    }
    let memory = |node: &Node, id| node.chorus.forgeries[&ValidatorIndex::new_unchecked(id)].len();
    assert_eq!((memory(&node, 1), memory(&node, 2)), (1, MAX_FORGERIES));
    let start = verified();
    node.deliver(D, 1, forged(0));
    node.deliver(D, 2, forged(*flood.end()));
    assert_eq!(verified() - start, 0);
    assert!(voters(&node).is_empty());

    // whoever forged them: the real votes count, and the same bytes too when
    // they come from their signer
    node.vote(D, 1, &[OUT]);
    node.vote(D, 2, &[OUT]);
    node.deliver(D, 3, forged(0));
    assert!(holders(&[1, 2, 3]).is_subset(&voters(&node)));

    // a second vote of a counted sender is not even checked
    let start = verified();
    node.deliver(D, 1, forged(1));
    assert_eq!(verified() - start, 0);
}

#[test]
fn strangers_own_echoes_and_malformed_vectors_are_dropped() {
    let mut node = Node::new(4, 2);
    // an outsider, this node itself, and a vector of the wrong length
    node.vote(D - 5, 9, &[OUT, OUT]);
    node.vote(D - 5, 0, &[OUT, OUT]);
    node.vote(D - 5, 1, &[OUT]);
    node.path(D - 5, 1, &[OUT_FAST; 3]);
    node.finalized(D - 5, 0, &[OUT, OUT]);
    for from in 1..4 {
        node.finalized(D - 5, from, &[OUT]);
    }
    // another slot
    let key = KeyPair::dummy(1);
    let other = CadenceWireMsg::signed_vote(Slot(4), lanes(vec![OUT, OUT]), &key);
    node.deliver(D - 5, 1, other);
    assert!(node.chorus.votes.voters().is_empty());
    assert!(node.chorus.path_votes.voters().is_empty());
    assert!(node.commits.is_empty());
    assert!(node.sent.is_empty());
    // the well-formed vectors of the same sender still count
    node.vote(D - 5, 1, &[OUT, OUT]);
    node.path(D - 5, 1, &[OUT_FAST; 2]);
    assert_eq!(node.chorus.votes.voters(), &holders(&[1]));
    assert_eq!(node.chorus.path_votes.voters(), &holders(&[1]));
}

#[test]
fn a_restart_repeats_every_message_and_makes_no_other() {
    let mut node = Node::new(4, 2);
    node.proposal(D - 10, 0, 0);
    node.wake(D);
    let voted = node.restarted(D + 1);
    assert_eq!(voted.sent, node.sent);
    assert_eq!(voted.pins_of(pid(0, 0)), [ValidatorSet::new()]);

    // DA and the peers say something else after the restart
    let mut node = voted;
    node.proposal(D + 1, 1, 0);
    for from in 1..4 {
        node.vote(D + 2, from, &[root(0, 0), OUT]);
    }
    let path = [PathEntry::Fast(root(0, 0)), OUT_FAST];
    assert_eq!(node.own_path(), Some(path.to_vec()));
    let mut again = node.restarted(D + 3);
    assert_eq!(again.count(is_vote), 1);
    assert_eq!(again.count(is_path_vote), 1);
    for from in 1..4 {
        again.vote(D + 60, from, &[OUT, OUT]);
        again.path(D + 60, from, &[OUT_FALLBACK, OUT_FALLBACK]);
    }
    again.wake(D + 2 * DELTA);
    assert_eq!(again.adopted(), Some(vec![OUT, OUT]));
    assert_eq!(again.own_path(), Some(path.to_vec()));
    assert_eq!(again.count(is_path_vote), 1);

    // inside the fallback, with other clean sets on offer
    let mut third = again.restarted(D + 3 * DELTA);
    third.da(D + 3 * DELTA, 0, decoded(pid(0, 0)));
    for from in 1..4 {
        third.vote(D + 3 * DELTA, from, &[root(0, 0), OUT]);
        third.path(D + 3 * DELTA, from, &path);
    }
    assert_eq!(third.adopted(), Some(vec![OUT, OUT]));
    let inputs = |node: &Node| -> Vec<_> {
        let coda = node.stored.coda.as_ref().unwrap().iter();
        coda.map(|lane| {
            let mut sent = lane.sent.iter();
            sent.find(|m| (m.step, m.view) == (Step::Vote1, 0)).cloned()
        })
        .collect()
    };
    assert_eq!(inputs(&third), inputs(&again));
}

#[test]
fn a_restart_schedules_the_steps_again_until_the_halt() {
    let steps = [
        (at(D + DELTA), ChorusTimer::PathVote),
        (at(D + 2 * DELTA), ChorusTimer::Adoption),
    ];
    let mut node = Node::new(4, 1);
    assert_eq!(node.restarted(D - 10).wakes, steps);
    node.proposal(D - 10, 0, 0);
    assert_eq!(node.restarted(D + 1).wakes, steps);
    for from in 1..4 {
        node.finalized(D, from, &[root(0, 0)]);
    }
    assert_eq!(node.halts, 1);
    assert_eq!(node.restarted(D + 1).wakes, []);
}

// No handler writes such a record: the counted votes entitle this node to a
// VOTE-2 that it has not sent. `drain` checks that the record goes first.
#[test]
fn what_the_fallback_sends_while_it_recovers_is_stored_first() {
    let input = Choice::Value(OUT);
    let vote1 = CodaMessage {
        step: Step::Vote1,
        view: 0,
        value: input,
    };
    let counted = [1, 2].map(|sender| CountedVote {
        view: 0,
        sender: ValidatorIndex::new_unchecked(sender),
        value: input,
    });
    let coda = CodaPersist {
        sent: vec![vote1],
        counted: counted.to_vec(),
        decided: None,
    };
    let finalized = Some((lanes(vec![OUT]), CommitPath::HaltingGadget));
    for (halted, finalized) in [(false, None), (true, finalized)] {
        let stored = SlotPersist {
            adopted: Some(lanes(vec![OUT])),
            coda: Some(lanes(vec![coda.clone()])),
            finalized,
            halted,
            ..SlotPersist::default()
        };
        let node = Node::in_epoch(epoch_with(4, 1), stored).restarted(D + 3 * DELTA);
        let sent = &node.stored.coda.as_ref().unwrap()[Lane::new_unchecked(0)].sent;
        assert!(sent.iter().any(|message| message.step == Step::Vote2));
    }
}

#[test]
fn a_restart_replays_the_commit_and_the_halt() {
    let mut node = Node::new(4, 1);
    run_fast_path(&mut node);
    node.da(D, 0, decoded(pid(0, 0)));
    let finalized = node.restarted(D + 1);
    assert_eq!(finalized.commits, node.commits);
    assert_eq!(finalized.halts, 0);
    assert_eq!(finalized.sent, node.sent);

    node.finalized(D, 1, &[root(0, 0)]);
    node.finalized(D, 2, &[root(0, 0)]);
    assert_eq!(node.halts, 1);
    // DA had resolved the root, so the halt asks nobody for it
    assert_eq!(node.pins_of(pid(0, 0)).last(), Some(&holders(&[1, 2])));
    let halted = node.restarted(D + 1);
    assert!(halted.chorus.is_halted());
    assert_eq!((halted.commits.len(), halted.halts), (1, 1));
    assert_eq!(halted.sent, node.sent);
    // the restarted DA may not hold it
    assert_eq!(halted.pins_of(pid(0, 0)).last(), Some(&holders(&[1, 2, 3])));
    assert!(matches!(
        halted.da.last(),
        Some(ChorusDACommand::Halt { .. })
    ));
}

#[test]
fn thresholds_weigh_stake() {
    // validator 1 alone is f+1, and with this node it is 2f+1
    let epoch = epoch_with_stakes(&[2, 5, 1, 1], 1);
    let mut node = Node::in_epoch(epoch, SlotPersist::default());
    node.proposal(D - 10, 0, 0);
    node.vote(D, 2, &[root(0, 0)]);
    node.vote(D, 3, &[root(0, 0)]);
    assert_eq!(node.own_path(), None);
    node.vote(D, 1, &[root(0, 0)]);
    assert_eq!(node.own_path(), Some(vec![PathEntry::Fast(root(0, 0))]));
    node.finalized(D, 2, &[OUT]);
    node.finalized(D, 3, &[OUT]);
    assert!(node.commits.is_empty());
    node.finalized(D, 1, &[root(0, 0)]);
    assert_eq!(node.commits.len(), 1);
    assert_eq!(node.halts, 1);
}

// ---- the declined mode and the range hand-off

fn v(index: usize) -> ValidatorIndex {
    ValidatorIndex::new_unchecked(index)
}

fn empty() -> Metablock {
    lanes(vec![OUT, OUT])
}

fn all_fast_empty() -> Lanes<PathEntry> {
    lanes(vec![OUT_FAST, OUT_FAST])
}

fn is_coda(message: &CadenceWireMsg) -> bool {
    matches!(message, CadenceWireMsg::Coda { .. })
}

fn num_voters(voters: &ValidatorSet) -> usize {
    voters.iter().count()
}

#[test]
fn a_declined_slot_takes_the_empty_outcome_steps() {
    let mut node = Node::declined(4, 2, DeclineSeed::default());
    assert!(!node.chorus.is_participating());
    assert_eq!(node.chorus.record.vote, Some(empty()), "the vote is cast");

    // a quorum of ⊥ on every lane: the all-fast-⊥ path vote, in the range
    node.inject(D + 5, &[(1, RangeKind::Vote)]);
    assert!(node.chorus.record.path_vote.is_none());
    node.inject(D + 5, &[(2, RangeKind::Vote)]);
    assert_eq!(node.take_ranged(), [RangeKind::PathVote]);
    assert_eq!(node.stored.path_vote, Some(all_fast_empty()));

    // a quorum of those: the empty metablock, on the fast path
    let path_votes = [(1, RangeKind::PathVote), (2, RangeKind::PathVote)];
    node.inject(D + 6, &path_votes);
    assert_eq!(node.take_ranged(), [RangeKind::Finalized]);
    assert_eq!(node.commits, [(empty(), CommitPath::Fast)]);
    assert_eq!(node.halts, 0);

    // the halting gadget
    let finalized = [(1, RangeKind::Finalized), (2, RangeKind::Finalized)];
    node.inject(D + 7, &finalized);
    assert_eq!(node.halts, 1);
    assert!(node.sent.is_empty() && node.ranged.is_empty());
    assert!(node.wakes.is_empty(), "no timer in a declined slot");
}

// n = 7, declined: f+1 = 3 Finalized with a root finalize it and pin it with
// their senders; a quorum of 5 halts, which ends the pull on the lane
// without a root and asks every validator for the root.
#[test]
fn a_declined_slot_pins_what_the_gadget_finalizes_and_halts_da() {
    let mut node = Node::declined(7, 2, DeclineSeed::default());
    let decided = [root(0, 0), OUT];
    // votes for the root are not taken: no candidate, no pin
    for from in 1..6 {
        node.vote(D + 5, from, &decided);
    }
    assert!(node.da.is_empty());
    for from in 1..4 {
        node.finalized(D + 6, from, &decided);
    }
    let finalized = (lanes(decided.to_vec()), CommitPath::HaltingGadget);
    assert_eq!(node.commits, [finalized]);
    assert_eq!(node.pins_of(pid(0, 0)), [holders(&[1, 2, 3])]);
    node.finalized(D + 7, 4, &decided);
    assert!(node.chorus.is_halted() && !node.chorus.is_participating());
    let everyone = holders(&[1, 2, 3, 4, 5, 6]);
    assert_eq!(node.pins_of(pid(0, 0)).last(), Some(&everyone));
    let halt = |lane: u8, pid| ChorusDACommand::Halt {
        j: Lane::new_unchecked(lane),
        pid,
    };
    assert!(node.da.contains(&halt(0, Some(pid(0, 0)))));
    assert!(node.da.contains(&halt(1, None)));
}

// n = 7: the all-⊥ vote of a range is a vote of the first round. With it
// the round is over, and the root that f+1 = 3 voted for and that never
// decodes is given up at D + 2Δ.
#[test]
fn the_vote_of_a_range_closes_the_first_round() {
    let mut node = Node::new(7, 1);
    node.wake(D);
    for from in 1..4 {
        node.vote(D + 10, from, &[root(0, 0)]);
    }
    assert_eq!(node.pins_of(pid(0, 0)), [holders(&[1, 2, 3])]);
    node.wake(D + 2 * DELTA);
    assert_eq!(node.own_path(), None, "four votes are no quorum");
    assert!(node.chorus.lacks(v(4), RangeKind::Vote));
    node.inject(D + 2 * DELTA + 1, &[(4, RangeKind::Vote)]);
    assert!(!node.chorus.lacks(v(4), RangeKind::Vote));
    assert_eq!(node.own_path(), Some(vec![OUT_FALLBACK]));
    assert_eq!(
        node.count(is_path_vote),
        1,
        "a fallback entry goes per slot"
    );
}

#[test]
fn a_declined_slot_drops_positive_votes_and_never_enters_the_fallback() {
    let mut node = Node::declined(4, 2, DeclineSeed::default());
    for from in 1..4 {
        node.vote(D + 5, from, &[root(0, 0), OUT]);
    }
    assert_eq!(num_voters(node.chorus.votes.voters()), 1, "the own vote");
    for from in 1..4 {
        node.path(D + 60, from, &[PathEntry::Fallback(root(0, 0)), OUT_FAST]);
    }
    assert_eq!(num_voters(node.chorus.path_votes.voters()), 0);
    for from in 1..4 {
        node.coda(D + 60, from, 0, Step::Vote2, Choice::Value(root(0, 0)));
        node.coda(D + 60, from, 1, Step::Vote2, Choice::Empty);
    }
    // the time-bound rules do not run
    for wake in [DELTA, 2 * DELTA, 8 * DELTA] {
        node.wake(D + wake);
    }
    let record = &node.chorus.record;
    assert!(record.path_vote.is_none() && record.adopted.is_none() && record.coda.is_none());
    assert!(node.sent.is_empty() && node.ranged.is_empty() && node.commits.is_empty());

    // a per-slot all-⊥ vote is taken, as one in a range
    node.vote(D + 110, 1, &[OUT, OUT]);
    node.vote(D + 110, 2, &[OUT, OUT]);
    assert_eq!(node.take_ranged(), [RangeKind::PathVote]);

    // the halting gadget, for any metablock: f+1 finalize it, and with the
    // own Finalized they are a quorum here
    let decided = [root(0, 0), OUT];
    node.finalized(D + 120, 1, &decided);
    assert!(node.commits.is_empty());
    node.finalized(D + 120, 2, &decided);
    let finalized = (lanes(decided.to_vec()), CommitPath::HaltingGadget);
    assert_eq!(node.commits, [finalized]);
    assert_eq!(node.count(is_finalized), 1);
    assert!(node.ranged.is_empty());
    assert_eq!(node.halts, 1);
}

#[test]
fn a_seeded_path_vote_and_finalization_are_never_cast_again() {
    let seed = DeclineSeed {
        path_vote: true,
        finalized: Some(CommitPath::Fast),
    };
    let mut node = Node::declined(4, 2, seed);
    for from in 1..4 {
        node.inject(
            D + 5,
            &[(from, RangeKind::Vote), (from, RangeKind::PathVote)],
        );
    }
    assert!(node.sent.is_empty() && node.ranged.is_empty());
    assert!(node.commits.is_empty(), "committed by the book already");
    let finalized = [(1, RangeKind::Finalized), (2, RangeKind::Finalized)];
    node.inject(D + 6, &finalized);
    assert_eq!(node.halts, 1);
    assert!(node.sent.is_empty() && node.ranged.is_empty() && node.commits.is_empty());
}

// a declined slot the gate opens late: its vote stays, and the time guards
// count from the deadline, so those that passed hold at once
#[test]
fn a_late_opener_finds_the_time_guards_passed() {
    let mut node = Node::declined(4, 2, DeclineSeed::default());
    node.inject(D + 5, &[(1, RangeKind::Vote)]);
    let late = D + 3 * DELTA;
    node.participate(late);
    assert!(node.chorus.is_participating());
    // the positive votes are taken from the opening
    for from in 2..4 {
        node.vote(late, from, &[root(0, 0), OUT]);
    }
    assert_eq!(node.own_vote(), Some(vec![OUT, OUT]), "no second vote");
    assert_eq!(node.count(is_vote), 0);
    // past D + 2Δ the root without data is not waited for
    assert_eq!(node.own_path(), Some(vec![OUT_FALLBACK, OUT_FAST]));
    assert_eq!(
        node.count(is_path_vote),
        1,
        "a fallback entry goes per slot"
    );
    assert!(node.ranged.is_empty());
}

#[test]
fn an_early_late_opener_waits_out_the_rest_of_the_guards() {
    let mut node = Node::declined(4, 2, DeclineSeed::default());
    node.inject(D + 5, &[(1, RangeKind::Vote)]);
    node.participate(D + 20);
    for from in 2..4 {
        node.vote(D + 20, from, &[root(0, 0), OUT]);
    }
    for wake in [DELTA, 2 * DELTA] {
        let is_scheduled = node.wakes.iter().any(|(time, _)| *time == at(D + wake));
        assert!(is_scheduled, "D + {wake} ms");
    }
    assert_eq!(node.own_path(), None, "before D + Δ");
    node.wake(D + DELTA);
    assert_eq!(node.own_path(), None, "the root may resolve");
    node.wake(D + 2 * DELTA);
    assert_eq!(node.own_path(), Some(vec![OUT_FALLBACK, OUT_FAST]));
}

#[test]
fn an_opened_slot_casts_its_empty_outcome_in_ranges() {
    let mut node = Node::new(4, 2);
    node.wake(D);
    assert_eq!(node.take_ranged(), [RangeKind::Vote]);
    assert_eq!(node.own_vote(), Some(vec![OUT, OUT]));
    for from in 1..3 {
        node.vote(D + 5, from, &[OUT, OUT]);
    }
    assert_eq!(node.take_ranged(), [RangeKind::PathVote]);
    for from in 1..3 {
        node.path(D + 6, from, &[OUT_FAST, OUT_FAST]);
    }
    assert_eq!(node.take_ranged(), [RangeKind::Finalized]);
    assert_eq!(node.commits, [(empty(), CommitPath::Fast)]);
    assert!(node.sent.is_empty(), "no per-slot message");
}

#[test]
fn a_vote_with_a_root_and_a_partial_path_vote_stay_per_slot() {
    let mut node = Node::new(4, 2);
    node.proposal(D - 10, 0, 0);
    node.wake(D);
    assert_eq!(node.own_vote(), Some(vec![root(0, 0), OUT]));
    assert_eq!(node.count(is_vote), 1);
    for from in 1..3 {
        node.vote(D + 5, from, &[root(0, 0), OUT]);
    }
    let expected = vec![PathEntry::Fast(root(0, 0)), OUT_FAST];
    assert_eq!(node.own_path(), Some(expected));
    assert_eq!(node.count(is_path_vote), 1);
    assert!(node.ranged.is_empty());
}

// a range is an encoding of per-slot messages: the first message of a sender
// counts, in either form
#[test]
fn a_range_vote_counts_as_the_per_slot_vote_and_the_first_is_kept() {
    let mut node = Node::new(4, 2);
    let positive = [root(0, 0), OUT];
    node.inject(1, &[(1, RangeKind::Vote)]);
    node.vote(1, 1, &positive);
    node.vote(1, 2, &positive);
    node.inject(1, &[(2, RangeKind::Vote), (2, RangeKind::Vote)]);
    let lane = node.chorus.votes.lane(Lane::new_unchecked(0));
    assert_eq!(lane.voters_of(&OUT), holders(&[1]));
    assert_eq!(lane.voters_of(&root(0, 0)), holders(&[2]));
    // the own message is never taken from a range, nor a stranger's
    node.inject(1, &[(0, RangeKind::Vote), (9, RangeKind::Vote)]);
    assert_eq!(num_voters(node.chorus.votes.voters()), 2);
    // with the own ⊥ and one more, the injected vote makes the quorum
    node.wake(D + 3);
    node.inject(D + 4, &[(3, RangeKind::Vote)]);
    assert_eq!(node.own_path(), Some(vec![OUT_FAST, OUT_FAST]));
}

#[test]
fn a_recovered_slot_does_not_send_per_slot_what_its_ranges_carry() {
    // the range of votes covers the slot and the record lacks the vote: the
    // vote was the all-⊥ one
    let in_ranges = InRanges {
        vote: true,
        ..InRanges::default()
    };
    let mut node = Node::recovered(SlotPersist::default(), in_ranges, CommitPath::Fast);
    assert_eq!(node.chorus.record.vote, Some(empty()));
    node.resume(D + 5);
    assert!(node.sent.is_empty() && node.ranged.is_empty());
    assert_eq!(node.stored.vote, Some(empty()), "the completed record");
    assert!(!node.chorus.is_participating());

    // a vote with a root is sent again per slot; the finalization the range
    // carries is committed again and not sent
    let record = SlotPersist {
        vote: Some(lanes(vec![root(0, 0), OUT])),
        path_vote: Some(all_fast_empty()),
        finalized: Some((empty(), CommitPath::Fast)),
        ..SlotPersist::default()
    };
    let in_ranges = InRanges {
        vote: false,
        path_vote: true,
        finalized: true,
    };
    let mut node = Node::recovered(record, in_ranges, CommitPath::HaltingGadget);
    node.resume(D + 5);
    assert_eq!(node.count(is_vote), 1);
    assert_eq!(node.sent.len(), 1);
    assert_eq!(node.commits, [(empty(), CommitPath::Fast)]);
    assert!(node.ranged.is_empty());
}

// A crash after the gate opened a slot late and the fallback started in it,
// before the conductor's value was written: the restarted gate may decline
// the slot. Its recovered instance takes no step of the fallback and sends
// none of its messages until the gate opens it again.
#[test]
fn a_recovered_slot_resumes_the_fallback_only_when_opened_again() {
    let mut node = Node::new(4, 2);
    node.wake(D);
    for from in 1..4 {
        node.path(D + 60, from, &[OUT_FALLBACK, OUT_FALLBACK]);
    }
    node.wake(D + 2 * DELTA);
    assert!(node.stored.coda.is_some(), "the fallback started");
    assert!(node.count(is_coda) > 0);

    let record = node.stored.clone();
    let mut node = Node::recovered(record, InRanges::default(), CommitPath::Fast);
    node.resume(D + 500);
    node.chorus.handle_timer(at(D + 2_000), ChorusTimer::Coda);
    node.drain();
    node.decline(D + 2_000);
    assert_eq!(node.count(is_coda), 0, "{:?}", node.sent);
    node.participate(D + 2_100);
    assert!(node.count(is_coda) > 0, "{:?}", node.sent);
}

// the gate declines a slot whose instance is not open: after a restart
#[test]
fn a_decline_casts_the_empty_vote_unless_the_slot_voted() {
    let recover = |record| Node::recovered(record, InRanges::default(), CommitPath::Fast);
    let mut node = recover(SlotPersist::default());
    node.resume(D + 5);
    node.decline(D + 5);
    assert_eq!(node.take_ranged(), [RangeKind::Vote]);
    assert_eq!(node.own_vote(), Some(vec![OUT, OUT]));
    node.decline(D + 6);
    assert!(node.ranged.is_empty());

    let voted = vec![root(0, 0), OUT];
    let mut node = recover(SlotPersist {
        vote: Some(lanes(voted.clone())),
        ..SlotPersist::default()
    });
    node.resume(D + 5);
    node.decline(D + 5);
    assert!(node.ranged.is_empty());
    assert_eq!(node.own_vote(), Some(voted));
}
