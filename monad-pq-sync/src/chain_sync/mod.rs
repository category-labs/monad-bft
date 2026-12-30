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

//! Chain Sync, the log of block entries. It joins each slot's metablock, from
//! Cadence or pulled, with the slot's included proposals, from DA or pulled,
//! and emits the slots in order as block entries. Its chain vote is its log
//! end. From the recent votes of the validators it derives the agreed head,
//! CapAgreed and the holders it pulls from, and it stores none of them.

mod asking;
mod log;
mod record;
#[cfg(test)]
mod tests;
mod votes;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    ops::Range,
};

use bytes::Bytes;
use monad_mcp_common::spec::ProposalHeader as _;
use monad_pq_api::{
    Component, Entry, EpochHandle, Inbound, Lane, Metablock, NodeId, Outbound, PersistCommand,
    ProposalId, ProposalScope, Qos, Recipients, SignedProposalHeader, Slot, SlotLifecycle,
    Timestamp,
    chain_sync::{
        ChainPrefix, ChainSyncConfig, ChainSyncInput, ChainSyncMessage, ChainSyncOutput, ChainVote,
    },
};
use monad_pq_da::{ProposalCheck, check_proposal};
use rand_chacha::ChaCha8Rng;

pub use self::record::LogRecord;
use self::{
    asking::Asking,
    log::{Log, ValidProposal},
    votes::ChainVotes,
};
use crate::{quorum::Electorate, refresher::Refresher};

// a final metablock at or above the log end
struct Pending {
    metablock: Metablock,
    // pulled from a peer: its proposals are overdue at once
    pulled: bool,
}

// the pull of the metablocks from `start` up to an agreed target, both kept
// until the pull ends
struct MetablockPull {
    start: Slot,
    target: ChainPrefix,
    asking: Asking,
}

pub struct ChainSync {
    config: ChainSyncConfig,
    me: NodeId,
    epoch: Option<EpochHandle>,
    log: Log,
    pending: BTreeMap<Slot, Pending>,
    // the valid proposals of slots at or above the log end, from DA and
    // peers; a lane may resolve several pids
    proposals: BTreeMap<(Slot, Lane), Vec<ValidProposal>>,
    // the deadlines of the slots Cadence opened, at or above the log end
    deadlines: BTreeMap<Slot, Timestamp>,
    // when opened slots become overdue
    overdue_at: BTreeSet<Timestamp>,
    votes: ChainVotes,
    // the cap of the last ExecAgreed
    exec_agreed: Slot,
    // the cap of the last CapAgreed emitted
    cap_announced: Slot,
    refresher: Refresher<ChainVote>,
    metablock_pull: Option<MetablockPull>,
    proposal_pulls: BTreeMap<(Slot, Lane), Asking>,
    // a stream of the node's generator, so a simulation replays
    rng: ChaCha8Rng,
    // the records of the store, until the log is rebuilt from them
    stored: Vec<(Slot, LogRecord)>,
    outbox: VecDeque<ChainSyncOutput>,
}

impl ChainSync {
    // start: genesis, a cert, or later a persisted point
    pub fn new(config: ChainSyncConfig, me: NodeId, start: ChainPrefix, rng: ChaCha8Rng) -> Self {
        let outbox = VecDeque::from([ChainSyncOutput::BlockFloor(start.cap)]);
        Self {
            votes: ChainVotes::new(config.recent_votes),
            refresher: Refresher::new(config.vote_refresh),
            rng,
            config,
            me,
            epoch: None,
            log: Log::new(start),
            pending: BTreeMap::new(),
            proposals: BTreeMap::new(),
            deadlines: BTreeMap::new(),
            overdue_at: BTreeSet::new(),
            exec_agreed: Slot::FIRST,
            cap_announced: Slot::FIRST,
            metablock_pull: None,
            proposal_pulls: BTreeMap::new(),
            stored: Vec::new(),
            outbox,
        }
    }

    // deviation(F-cs-epoch): every vote weighs with the stake at the log end
    fn electorate(&self) -> Option<Electorate> {
        Electorate::at(self.epoch.as_ref()?, self.log.end().cap, &self.me)
    }

    // the first slot without a metablock, after the log and the pending slots
    fn next(&self) -> Slot {
        let mut next = self.log.end().cap;
        while self.pending.contains_key(&next) {
            next = after(next);
        }
        next
    }

    // my prefix at `cap`, from the log or the pending slots up to `next`
    fn prefix_at(&self, cap: Slot) -> Option<ChainPrefix> {
        let end = self.log.end();
        if cap <= end.cap {
            return self.log.prefix_at(cap);
        }
        let mut prefix = end;
        for (slot, pending) in self.pending.range(end.cap..cap) {
            if *slot != prefix.cap {
                return None;
            }
            prefix = prefix.extend(&pending.metablock);
        }
        (prefix.cap == cap).then_some(prefix)
    }

    // Cadence never opened the slot, or pull_after passed since its deadline
    fn is_overdue(&self, slot: Slot, now: Timestamp) -> bool {
        let Some(deadline) = self.deadlines.get(&slot) else {
            return true;
        };
        now >= *deadline + self.config.pull_after
    }

    fn pending_pid(&self, slot: Slot, lane: Lane) -> Option<ProposalId> {
        let pending = self.pending.get(&slot)?;
        pending.metablock.get(lane)?.pid()
    }

    fn has_proposal(&self, slot: Slot, lane: Lane, pid: ProposalId) -> bool {
        let Some(known) = self.proposals.get(&(slot, lane)) else {
            return false;
        };
        known.iter().any(|proposal| proposal.pid() == pid)
    }

    // the pid that a pending slot still needs at `lane`
    fn wanted_pid(&self, slot: Slot, lane: Lane) -> Option<ProposalId> {
        let pid = self.pending_pid(slot, lane)?;
        let held = self.has_proposal(slot, lane, pid);
        (!held).then_some(pid)
    }

    fn on_lifecycle(&mut self, event: SlotLifecycle) {
        match event {
            SlotLifecycle::Opened { slot, deadline } => {
                if slot < self.log.end().cap {
                    return;
                }
                self.deadlines.insert(slot, deadline);
                self.overdue_at.insert(deadline + self.config.pull_after);
            }
            SlotLifecycle::ExecAgreed { cap } => self.exec_agreed = self.exec_agreed.max(cap),
            SlotLifecycle::Halted { .. } | SlotLifecycle::CapAgreed { .. } => {}
        }
    }

    fn on_commit(&mut self, slot: Slot, metablock: Metablock) {
        if slot >= self.log.end().cap {
            return self.add_pending(slot, metablock, false);
        }
        let differs = self
            .log
            .get(slot)
            .is_some_and(|entry| entry.metablock != metablock);
        if differs {
            tracing::error!(
                ?slot,
                "Cadence committed a metablock that the log does not hold"
            );
        }
    }

    fn add_pending(&mut self, slot: Slot, metablock: Metablock, pulled: bool) {
        if let Some(known) = self.pending.get(&slot) {
            if known.metablock != metablock {
                tracing::error!(?slot, "two different final metablocks for one slot");
            }
            return;
        }
        self.pending.insert(slot, Pending { metablock, pulled });
    }

    fn on_resolved(&mut self, scope: ProposalScope, header: SignedProposalHeader, bytes: Bytes) {
        if scope.slot < self.log.end().cap {
            return;
        }
        self.store_proposal(scope, ValidProposal { header, bytes });
    }

    fn store_proposal(&mut self, scope: ProposalScope, proposal: ValidProposal) {
        let key = (scope.slot, scope.lane);
        let pid = proposal.pid();
        let known = self.proposals.entry(key).or_default();
        if known.iter().any(|known| known.pid() == pid) {
            return;
        }
        known.push(proposal);
        if self.pending_pid(scope.slot, scope.lane) == Some(pid) {
            self.proposal_pulls.remove(&key);
        }
    }

    fn receive(&mut self, sender: NodeId, message: ChainSyncMessage) {
        match message {
            ChainSyncMessage::Vote(vote) => self.on_vote(sender, vote),
            ChainSyncMessage::MetablockReq { slots } => self.serve_metablocks(sender, slots),
            ChainSyncMessage::MetablockResp { prior, metablocks } => {
                self.on_metablocks(sender, prior, metablocks)
            }
            ChainSyncMessage::ProposalReq { scope, pid } => self.serve_proposal(sender, scope, pid),
            ChainSyncMessage::ProposalResp {
                scope,
                header,
                bytes,
            } => self.on_proposal(sender, scope, header, bytes),
        }
    }

    fn on_epoch(&mut self, epoch: EpochHandle) {
        self.epoch = Some(epoch);
        let Some(electorate) = self.electorate() else {
            return;
        };
        self.announce_cap(&electorate);
    }

    fn on_vote(&mut self, sender: NodeId, vote: ChainVote) {
        let Some(electorate) = self.electorate() else {
            return;
        };
        if electorate.index_of(&sender).is_none() {
            return;
        }
        let moved = self.votes.record(sender, vote);
        self.fail_unheld_requests();
        if moved {
            self.announce_cap(&electorate);
        }
    }

    // A request fails as soon as the asked validator's latest vote
    // does not hold what it was asked.
    fn fail_unheld_requests(&mut self) {
        if let Some(pull) = &mut self.metablock_pull {
            let slots = pull.start..pull.target.cap;
            pull.asking
                .fail_unless_holder(|node| self.votes.holds(node, &slots));
        }
        for ((slot, _), asking) in &mut self.proposal_pulls {
            let slots = *slot..after(*slot);
            asking.fail_unless_holder(|node| self.votes.holds(node, &slots));
        }
    }

    fn serve_metablocks(&mut self, sender: NodeId, slots: Range<Slot>) {
        // the sim skips the codec, which refuses a reversed range
        if slots.is_empty() {
            return;
        }
        let Some(prior) = self.log.prefix_at(slots.start) else {
            return;
        };
        let Some(metablocks) = self.log.metablocks(slots) else {
            return;
        };
        self.send_to(
            sender,
            ChainSyncMessage::MetablockResp { prior, metablocks },
        );
    }

    // From any sender: the prior is my prefix at its cap, and the metablocks
    // fold it to the target of the pull or to an agreed prefix.
    fn on_metablocks(&mut self, sender: NodeId, prior: ChainPrefix, metablocks: Vec<Metablock>) {
        if !self.accepts_metablocks(prior, &metablocks) {
            tracing::debug!(
                ?sender,
                ?prior,
                "a metablock response that fails its checks"
            );
            if let Some(pull) = &mut self.metablock_pull
                && pull.asking.is_open_to(&sender)
            {
                pull.asking.fail(sender);
            }
            return;
        }
        let next = self.next();
        let mut slot = prior.cap;
        for metablock in metablocks {
            if slot >= next {
                self.add_pending(slot, metablock, true);
            }
            slot = after(slot);
        }
    }

    fn accepts_metablocks(&self, prior: ChainPrefix, metablocks: &[Metablock]) -> bool {
        if self.prefix_at(prior.cap) != Some(prior) {
            return false;
        }
        let folded = metablocks
            .iter()
            .fold(prior, |prefix, metablock| prefix.extend(metablock));
        let target = self.metablock_pull.as_ref().map(|pull| pull.target);
        if target == Some(folded) {
            return true;
        }
        let Some(electorate) = self.electorate() else {
            return false;
        };
        self.votes.is_agreed(folded, &electorate)
    }

    fn serve_proposal(&mut self, sender: NodeId, scope: ProposalScope, pid: ProposalId) {
        let Some(entry) = self.log.get(scope.slot) else {
            return;
        };
        // the lane comes from the wire: checked access only
        let Some(Some(proposal)) = entry.proposals.get(scope.lane) else {
            return;
        };
        if proposal.pid() != pid {
            return;
        }
        let message = ChainSyncMessage::ProposalResp {
            scope,
            header: proposal.header.clone(),
            bytes: proposal.bytes.clone(),
        };
        self.send_to(sender, message);
    }

    // From any sender: a needed pid, its header, and bytes that re-encode to it
    fn on_proposal(
        &mut self,
        sender: NodeId,
        scope: ProposalScope,
        header: SignedProposalHeader,
        bytes: Bytes,
    ) {
        let key = (scope.slot, scope.lane);
        let Some(pid) = self.wanted_pid(scope.slot, scope.lane) else {
            return;
        };
        if !self.proves(scope, pid, &header, &bytes) {
            tracing::debug!(?sender, ?scope, "a proposal response that fails its checks");
            if let Some(pull) = self.proposal_pulls.get_mut(&key)
                && pull.is_open_to(&sender)
            {
                pull.fail(sender);
            }
            return;
        }
        self.store_proposal(scope, ValidProposal { header, bytes });
    }

    // hash(header) == pid, and the bytes re-encode under the header to it
    fn proves(
        &self,
        scope: ProposalScope,
        pid: ProposalId,
        header: &SignedProposalHeader,
        bytes: &Bytes,
    ) -> bool {
        if header.pid() != pid {
            return false;
        }
        let Some(epoch) = &self.epoch else {
            return false;
        };
        check_proposal(epoch, scope, header, bytes) == ProposalCheck::Matches
    }

    fn progress(&mut self, now: Timestamp) {
        self.emit_ready();
        self.trim();
        let Some(electorate) = self.electorate() else {
            return;
        };
        let pull_failed = self.pull_metablocks(now, &electorate);
        let request_failed = self.request_proposals(now);
        if pull_failed || request_failed {
            self.restart_if_unheld(now, &electorate);
        }
        self.vote_if_moved(now, &electorate);
        self.refresh_vote(now, &electorate);
    }

    fn emit_ready(&mut self) {
        let mut emitted = false;
        loop {
            let slot = self.log.end().cap;
            if !self.is_complete(slot) {
                break;
            }
            let Pending { metablock, .. } = self.pending.remove(&slot).expect("complete");
            let proposals = metablock.as_ref().map_indexed(|lane, entry| {
                let pid = entry.pid()?;
                Some(self.take_proposal(slot, lane, pid))
            });
            let entry = self.log.push(metablock, proposals);
            let block_entry = entry.block_entry();
            self.outbox
                .push_back(ChainSyncOutput::BlockEntry(block_entry));
            emitted = true;
        }
        if emitted {
            self.forget_below_log_end();
        }
    }

    // its metablock and every included proposal are here
    fn is_complete(&self, slot: Slot) -> bool {
        let Some(pending) = self.pending.get(&slot) else {
            return false;
        };
        let mut included = pending
            .metablock
            .indexed_iter()
            .filter_map(|(lane, entry)| {
                let pid = entry.pid()?;
                Some((lane, pid))
            });
        included.all(|(lane, pid)| self.has_proposal(slot, lane, pid))
    }

    fn take_proposal(&mut self, slot: Slot, lane: Lane, pid: ProposalId) -> ValidProposal {
        let known = self.proposals.remove(&(slot, lane)).unwrap_or_default();
        let mut matching = known.into_iter().filter(|proposal| proposal.pid() == pid);
        matching
            .next()
            .expect("a complete slot holds its proposals")
    }

    // the log or the floor holds what is below the log end
    fn forget_below_log_end(&mut self) {
        let end = self.log.end().cap;
        let first_lane = (end, Lane::new_unchecked(0));
        self.pending = self.pending.split_off(&end);
        self.proposals = self.proposals.split_off(&first_lane);
        self.proposal_pulls = self.proposal_pulls.split_off(&first_lane);
        self.deadlines = self.deadlines.split_off(&end);
    }

    // below min(log end - keep, exec agreed)
    fn trim(&mut self) {
        let keep = u64::try_from(self.config.keep).unwrap_or(u64::MAX);
        let kept_from = Slot(self.log.end().cap.get().saturating_sub(keep));
        let bound = kept_from.min(self.exec_agreed);
        if bound <= self.log.held_from() {
            return;
        }
        let floor = self
            .log
            .prefix_at(bound)
            .expect("between the floor and the log end");
        self.raise_floor(floor);
    }

    fn raise_floor(&mut self, floor: ChainPrefix) {
        self.log.raise_floor(floor);
        self.forget_below_log_end();
        self.outbox
            .push_back(ChainSyncOutput::BlockFloor(floor.cap));
    }

    fn announce_cap(&mut self, electorate: &Electorate) {
        let Some(cap) = self.votes.cap_agreed(electorate) else {
            return;
        };
        if cap <= self.cap_announced {
            return;
        }
        self.cap_announced = cap;
        let event = SlotLifecycle::CapAgreed { cap };
        self.outbox.push_back(ChainSyncOutput::Lifecycle(event));
    }

    // True if a fetch of the log end failed: its pull ended
    // with no holder left, or none could open.
    fn pull_metablocks(&mut self, now: Timestamp, electorate: &Electorate) -> bool {
        let next = self.next();
        let pull = self.metablock_pull.as_ref();
        if pull.is_some_and(|pull| next >= pull.target.cap) {
            self.metablock_pull = None;
        }
        let pull_due = self.metablock_pull.is_none() && self.is_overdue(next, now);
        if pull_due && !self.open_pull(next, electorate) {
            return next == self.log.end().cap;
        }
        self.ask_for_metablocks(now)
    }

    // false if no holder of `next` reaches an agreed prefix
    fn open_pull(&mut self, next: Slot, electorate: &Electorate) -> bool {
        let Some(target) = self.votes.target(next, electorate) else {
            return false;
        };
        self.metablock_pull = Some(MetablockPull {
            start: next,
            target,
            asking: Asking::default(),
        });
        true
    }

    // One holder at a time, the same range at each ask. True
    // if a pull from the log end ended with no holder left.
    fn ask_for_metablocks(&mut self, now: Timestamp) -> bool {
        let Some(pull) = &mut self.metablock_pull else {
            return false;
        };
        if pull.asking.is_open() {
            return false;
        }
        let reaching = self.votes.holders(pull.start..pull.target.cap);
        let Some(holder) = pull.asking.choose(&reaching, &mut self.rng) else {
            let start = pull.start;
            self.metablock_pull = None;
            return start == self.log.end().cap;
        };
        pull.asking.ask(holder, now);
        // deviation(F-cs-range): the whole range in one response, up to 512 KiB
        let slots = pull.start..pull.target.cap;
        self.send_to(holder, ChainSyncMessage::MetablockReq { slots });
        false
    }

    // the restart: a fetch of the log end failed
    fn restart_if_unheld(&mut self, now: Timestamp, electorate: &Electorate) {
        let end = self.log.end().cap;
        if !self.is_overdue(end, now) {
            return;
        }
        let Some(head) = self.votes.head(electorate) else {
            return;
        };
        if end >= head.cap || !self.is_unheld(end, electorate) {
            return;
        }
        self.restart(head);
    }

    // validators known not to hold `slot` have two-thirds of the stake
    fn is_unheld(&self, slot: Slot, electorate: &Electorate) -> bool {
        let non_holders = self.votes.non_holders(slot);
        electorate.is_at_least_two_thirds(&electorate.set_of(&non_holders))
    }

    fn restart(&mut self, head: ChainPrefix) {
        tracing::warn!(
            log_end = self.log.end().cap.get(),
            head = head.cap.get(),
            "chain sync: no holder of the log end is left to ask, and two-thirds of the stake do not hold it; restarting at the agreed head"
        );
        self.metablock_pull = None;
        self.raise_floor(head);
        self.emit_ready();
    }

    // Overdue proposals of pending slots, in slot order. True if a
    // request for the log end ended with no holder left.
    fn request_proposals(&mut self, now: Timestamp) -> bool {
        let end = self.log.end().cap;
        let mut end_failed = false;
        let open = self
            .proposal_pulls
            .values()
            .filter(|pull| pull.is_open())
            .count();
        let budget = self.config.max_proposal_requests.saturating_sub(open);
        for (scope, pid) in self.overdue_proposals(now, budget) {
            let key = (scope.slot, scope.lane);
            let holders = self.votes.holders(scope.slot..after(scope.slot));
            let pull = self.proposal_pulls.entry(key).or_default();
            let Some(holder) = pull.choose(&holders, &mut self.rng) else {
                self.proposal_pulls.remove(&key);
                end_failed |= scope.slot == end;
                continue;
            };
            pull.ask(holder, now);
            self.send_to(holder, ChainSyncMessage::ProposalReq { scope, pid });
        }
        end_failed
    }

    // Up to `budget` overdue proposals that none was asked for, of slots that
    // a holder serves. The log end's come without a holder, to end at once.
    fn overdue_proposals(&self, now: Timestamp, budget: usize) -> Vec<(ProposalScope, ProposalId)> {
        let mut overdue = Vec::new();
        if budget == 0 {
            return overdue;
        }
        let end = self.log.end().cap;
        for (slot, pending) in &self.pending {
            let is_overdue = pending.pulled || self.is_overdue(*slot, now);
            let unserved = *slot != end && self.votes.holders(*slot..after(*slot)).is_empty();
            if !is_overdue || unserved {
                continue;
            }
            for (lane, pid) in self.unasked_lanes(*slot, &pending.metablock) {
                overdue.push((ProposalScope::new(*slot, lane), pid));
                if overdue.len() == budget {
                    return overdue;
                }
            }
        }
        overdue
    }

    // the included lanes without their proposal and without an open request
    fn unasked_lanes(&self, slot: Slot, metablock: &Metablock) -> Vec<(Lane, ProposalId)> {
        let mut lanes = Vec::new();
        for (lane, entry) in metablock.indexed_iter() {
            let Entry::Included(pid) = entry else {
                continue;
            };
            let asked = self
                .proposal_pulls
                .get(&(slot, lane))
                .is_some_and(Asking::is_open);
            if asked || self.has_proposal(slot, lane, *pid) {
                continue;
            }
            lanes.push((lane, *pid));
        }
        lanes
    }

    fn vote_if_moved(&mut self, now: Timestamp, electorate: &Electorate) {
        let vote = ChainVote {
            prefix: self.log.end(),
            held_from: self.log.held_from(),
        };
        if self.refresher.position() == Some(&vote) {
            return;
        }
        self.send_vote(vote, electorate);
        self.refresher.sent(now, vote);
        if self.votes.record(self.me, vote) {
            self.announce_cap(electorate);
        }
    }

    fn refresh_vote(&mut self, now: Timestamp, electorate: &Electorate) {
        let Some(vote) = self.refresher.refresh(now) else {
            return;
        };
        self.send_vote(vote, electorate);
    }

    fn send_vote(&mut self, vote: ChainVote, electorate: &Electorate) {
        let to = Recipients::Validators(self.log.end().cap, electorate.others());
        self.outbox.push_back(ChainSyncOutput::Send(Outbound {
            to,
            message: ChainSyncMessage::Vote(vote),
            qos: Qos::default(),
        }));
    }

    fn send_to(&mut self, node: NodeId, message: ChainSyncMessage) {
        self.outbox.push_back(ChainSyncOutput::Send(Outbound {
            to: Recipients::Node(node),
            message,
            qos: Qos::default(),
        }));
    }
}

fn after(slot: Slot) -> Slot {
    slot.checked_next().expect("slot overflow")
}

impl Component for ChainSync {
    type Input = ChainSyncInput;
    type Output = ChainSyncOutput;
    type PersistK = Slot;
    type PersistV = LogRecord;

    fn handle(&mut self, now: Timestamp, input: ChainSyncInput) {
        match input {
            ChainSyncInput::Epoch(epoch) => self.on_epoch(epoch),
            ChainSyncInput::Lifecycle(event) => self.on_lifecycle(event),
            ChainSyncInput::Commit(slot, metablock) => self.on_commit(slot, metablock),
            ChainSyncInput::Resolved(scope, header, bytes) => {
                self.on_resolved(scope, header, bytes)
            }
            ChainSyncInput::Cert(cert) => self.votes.record_cert(cert.prefix),
            ChainSyncInput::Received(Inbound { sender, message }) => self.receive(sender, message),
        }
        self.progress(now);
    }

    fn poll(&mut self) -> Option<ChainSyncOutput> {
        self.outbox.pop_front()
    }

    fn poll_persists(&mut self) -> Vec<PersistCommand<Slot, LogRecord>> {
        self.log.take_persists()
    }

    fn recover(&mut self, slot: Slot, record: LogRecord) {
        self.stored.push((slot, record));
    }

    // The stored log replaces the start, and its entries go to the ledger
    // again, which ignores those it executed. The vote waits for the Epoch.
    fn recovered(&mut self, _now: Timestamp) {
        let stored = std::mem::take(&mut self.stored);
        let Some(log) = Log::recovered(stored) else {
            return;
        };
        self.log = log;
        self.outbox = VecDeque::from([ChainSyncOutput::BlockFloor(self.log.held_from())]);
        for entry in self.log.entries() {
            let block_entry = entry.block_entry();
            self.outbox
                .push_back(ChainSyncOutput::BlockEntry(block_entry));
        }
    }

    fn next_due(&self) -> Option<Timestamp> {
        let timeout = self.config.request_timeout;
        let metablocks = self.metablock_pull.as_ref();
        let metablocks = metablocks.and_then(|pull| pull.asking.due(timeout));
        let proposals = self
            .proposal_pulls
            .values()
            .filter_map(|pull| pull.due(timeout));
        let overdue = self.overdue_at.first().copied();
        let refresh = self.refresher.next_due();
        let dues = [metablocks, proposals.min(), overdue, refresh];
        dues.into_iter().flatten().min()
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.overdue_at.retain(|at| *at > now);
        let timeout = self.config.request_timeout;
        if let Some(pull) = &mut self.metablock_pull {
            pull.asking.expire(now, timeout);
        }
        for pull in self.proposal_pulls.values_mut() {
            pull.expire(now, timeout);
        }
        self.progress(now);
    }
}
