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

//! State Sync: votes on the executed state, forms state certificates gated
//! behind local execution, and fetches a whole state when execution lags.
//! Sync mode, its rounds, re-targeting and the hand-off to Chain Sync:
//! docs/pq-node-api/findings.md, F-cs-jump.

use std::collections::{BTreeMap, VecDeque};

use monad_pq_api::{
    Component, EpochHandle, Inbound, NodeId, Outbound, Qos, Recipients, Slot, SlotLifecycle,
    Timestamp, TimestampDelta,
    chain_sync::ChainHash,
    ledger::{ExecState, ExecStateData, StateRoot},
    state_sync::{
        StateCert, StateSyncInput, StateSyncMessage, StateSyncOutput, StateSyncRequest,
        StateSyncResponse, StateVote,
    },
};

use super::quorum::{Electorate, VoteTally, same_validators};

#[derive(Clone, Debug)]
pub struct StateSyncConfig {
    // enter sync mode when the agreed state is more than this many slots
    // past local execution
    pub live_to_statesync: u64,
    // a verified state within this many slots of the agreed one is applied
    // and Chain Sync pulls the rest; further behind, sync re-targets
    pub statesync_to_live: u64,
    pub request_retry: TimestampDelta,
    // the latest own vote is resent this long after the last send.
    // deviation(F-ss-repeat): no RepeatUntil ends at ExecAgreed
    pub vote_refresh: TimestampDelta,
    // votes kept below the latest certificate's slot
    pub vote_window: u64,
    pub max_votes_per_validator: usize,
    // own executed states kept, to gate certificates that form late
    pub own_history: usize,
}

impl Default for StateSyncConfig {
    fn default() -> Self {
        Self {
            live_to_statesync: 3_000,
            statesync_to_live: 2_000,
            request_retry: TimestampDelta::from_millis(500),
            vote_refresh: TimestampDelta::from_millis(1_000),
            vote_window: 64,
            max_votes_per_validator: 128,
            own_history: 256,
        }
    }
}

// what a state vote certifies besides its slot
type Voted = (StateRoot, ChainHash);

fn voted(vote: &StateVote) -> Voted {
    (vote.state_root, vote.chain_hash)
}

fn vote_of(slot: Slot, (state_root, chain_hash): Voted) -> StateVote {
    StateVote {
        slot,
        state_root,
        chain_hash,
    }
}

// one sync-mode round: fetch a state at least as recent as `target`
struct Round {
    target: StateVote,
    attempt: usize,
    next_due: Timestamp,
}

/// placeholder: whitelisting serves validators only, and a state is the
/// ExecState itself (see ExecStateData).
pub struct StateSync {
    config: StateSyncConfig,
    me: NodeId,
    epoch: Option<EpochHandle>,
    local: Option<ExecState>,
    own_roots: BTreeMap<Slot, Voted>,
    votes: VoteTally<Voted>,
    own_votes: BTreeMap<Slot, Voted>,
    latest_vote: Option<StateVote>,
    last_vote_at: Option<Timestamp>,
    latest_cert: Option<Slot>,
    // Some in sync mode
    round: Option<Round>,
    // rounds re-targeted since sync mode was entered
    retargets: u64,
    // per responding validator, its latest response not yet applied
    held: BTreeMap<NodeId, ExecStateData>,
    // slots covered by the last applied state (0: none)
    applied: u64,
    outbox: VecDeque<StateSyncOutput>,
}

impl StateSync {
    pub fn new(config: StateSyncConfig, me: NodeId) -> Self {
        let votes = VoteTally::new(config.max_votes_per_validator);
        Self {
            config,
            me,
            epoch: None,
            local: None,
            own_roots: BTreeMap::new(),
            votes,
            own_votes: BTreeMap::new(),
            latest_vote: None,
            last_vote_at: None,
            latest_cert: None,
            round: None,
            retargets: 0,
            held: BTreeMap::new(),
            applied: 0,
            outbox: VecDeque::new(),
        }
    }

    // in sync mode: fetching a state instead of executing to it
    pub fn is_syncing(&self) -> bool {
        self.round.is_some()
    }

    // the state the current round fetches at least
    pub fn target(&self) -> Option<StateVote> {
        self.round.as_ref().map(|round| round.target)
    }

    pub fn retargets(&self) -> u64 {
        self.retargets
    }

    // slots executed here, or covered by an applied state
    fn executed(&self) -> u64 {
        let local = self.local.map_or(0, |local| local.executed());
        local.max(self.applied)
    }

    fn local_slot(&self) -> Slot {
        self.local.map_or(Slot::FIRST, |local| local.slot)
    }

    fn electorate(&self, slot: Slot) -> Option<Electorate> {
        Electorate::at(self.epoch.as_ref()?, slot, &self.me)
    }

    // the highest state f+1 (small) or a quorum of the stake voted; weighed
    // with the validators of our own slot, F-tally-epoch
    fn highest(&self, quorum: bool) -> Option<StateVote> {
        let electorate = self.electorate(self.local_slot())?;
        self.votes
            .highest_matching(
                |voters| match quorum {
                    true => electorate.is_quorum(voters),
                    false => electorate.is_small(voters),
                },
                Slot::MAX_CAP,
            )
            .map(|(slot, value)| vote_of(slot, value))
    }

    fn on_executed(&mut self, now: Timestamp, state: ExecState) {
        if self.local.is_some_and(|local| state.slot <= local.slot) {
            return;
        }
        if self.local.is_none() && self.applied == 0 {
            // the first state since boot (a recovered one, or slot 0):
            // Chain Sync ignores it unless its own log is behind or frozen
            self.outbox.push_back(StateSyncOutput::Anchor {
                slot: state.slot,
                chain_hash: state.chain_hash,
                certified: false,
            });
        }
        self.local = Some(state);
        let vote = StateVote::from(state);
        self.own_roots.insert(state.slot, voted(&vote));
        while self.own_roots.len() > self.config.own_history.max(1) {
            self.own_roots.pop_first();
        }
        match self.own_votes.get(&vote.slot) {
            Some(own) if *own == voted(&vote) => {}
            Some(_) => tracing::error!(?vote, "our state differs from a vote we echoed"),
            None => self.cast(now, vote),
        }
        // a quorum that formed before we executed this far
        self.check_cert(vote);
    }

    fn cast(&mut self, now: Timestamp, vote: StateVote) {
        let Some(electorate) = self.electorate(vote.slot) else {
            return;
        };
        let Some(me) = electorate.me else {
            return;
        };
        self.own_votes.insert(vote.slot, voted(&vote));
        if self
            .latest_vote
            .is_none_or(|latest| latest.slot < vote.slot)
        {
            self.latest_vote = Some(vote);
        }
        self.last_vote_at = Some(now);
        self.send_vote(vote, &electorate);
        self.votes.insert(me, vote.slot, voted(&vote));
        self.check_cert(vote);
    }

    fn send_vote(&mut self, vote: StateVote, electorate: &Electorate) {
        self.outbox.push_back(StateSyncOutput::Send(Outbound {
            to: Recipients::Validators(vote.slot, electorate.everyone()),
            message: StateSyncMessage::StateVote(vote),
            qos: Qos::default(),
        }));
    }

    // page: "gated behind local exec": a quorum and our own equal state
    fn check_cert(&mut self, vote: StateVote) {
        let fresh = self.latest_cert.is_none_or(|latest| vote.slot > latest);
        if !fresh || self.own_roots.get(&vote.slot) != Some(&voted(&vote)) {
            return;
        }
        let Some(electorate) = self.electorate(vote.slot) else {
            return;
        };
        let signers = self.votes.voters(vote.slot, voted(&vote));
        if !electorate.is_quorum(&signers) {
            return;
        }
        self.latest_cert = Some(vote.slot);
        self.outbox
            .push_back(StateSyncOutput::StateCert(StateCert { vote, signers }));
        self.prune_votes(vote.slot);
    }

    // keeps the votes of `vote_window` slots below `slot`
    fn prune_votes(&mut self, slot: Slot) {
        let floor = slot
            .checked_sub(self.config.vote_window)
            .unwrap_or(Slot::FIRST);
        self.votes.prune_below(floor);
        self.own_votes = self.own_votes.split_off(&floor);
    }

    fn set_epoch(&mut self, epoch: EpochHandle) {
        let swapped = self
            .epoch
            .as_ref()
            .is_some_and(|old| !same_validators(old, &epoch));
        self.epoch = Some(epoch);
        if !swapped {
            return;
        }
        // the new table would re-weigh stored votes; ours count again
        self.votes.clear();
        for (slot, value) in self.own_votes.clone() {
            if let Some(me) = self.electorate(slot).and_then(|electorate| electorate.me) {
                self.votes.insert(me, slot, value);
            }
        }
    }

    fn receive(&mut self, now: Timestamp, sender: NodeId, message: StateSyncMessage) {
        match message {
            StateSyncMessage::StateVote(vote) => self.on_vote(now, sender, vote),
            StateSyncMessage::StateReq(request) => self.serve(sender, request),
            StateSyncMessage::StateResp(StateSyncResponse { data }) => {
                self.hold(sender, data);
                self.try_apply(now);
            }
        }
    }

    fn on_vote(&mut self, now: Timestamp, sender: NodeId, vote: StateVote) {
        let Some(electorate) = self.electorate(vote.slot) else {
            return;
        };
        let Some(voter) = electorate.index_of(&sender) else {
            return;
        };
        let Some(voters) = self.votes.insert(voter, vote.slot, voted(&vote)) else {
            return;
        };
        if electorate.is_small(&voters) && electorate.me.is_some() {
            self.echo(now, vote);
        }
        self.check_cert(vote);
        self.try_apply(now);
    }

    // page: "echo on f+1 votes", unless it contradicts our own state
    fn echo(&mut self, now: Timestamp, vote: StateVote) {
        if self.own_votes.contains_key(&vote.slot) {
            return;
        }
        if self.local.is_some_and(|local| vote.slot <= local.slot) {
            match self.own_roots.get(&vote.slot) {
                Some(own) if *own == voted(&vote) => {}
                Some(_) => {
                    tracing::error!(?vote, "f+1 state votes contradict our execution");
                    return;
                }
                None => return,
            }
        }
        self.cast(now, vote);
    }

    // placeholder whitelist: validators only
    fn serve(&mut self, sender: NodeId, request: StateSyncRequest) {
        let Some(local) = self.local.filter(|local| local.slot >= request.slot) else {
            return;
        };
        let Some(electorate) = self.electorate(local.slot) else {
            return;
        };
        if electorate.index_of(&sender).is_none() {
            return;
        }
        let response = StateSyncResponse {
            data: ExecStateData { state: local },
        };
        self.outbox.push_back(StateSyncOutput::Send(Outbound {
            to: Recipients::Node(sender),
            message: StateSyncMessage::StateResp(response),
            qos: Qos::default(),
        }));
    }

    // in sync mode, one response per validator, so a forged one cannot
    // crowd out others
    fn hold(&mut self, sender: NodeId, data: ExecStateData) {
        let ahead = data.state.executed() > self.executed();
        let is_validator = self
            .electorate(data.state.slot)
            .is_some_and(|electorate| electorate.index_of(&sender).is_some());
        if self.is_syncing() && ahead && is_validator {
            self.held.insert(sender, data);
        }
    }

    // the most advanced quorum-voted held state: handed off within
    // `statesync_to_live` of the agreed state, else the round re-targets
    fn try_apply(&mut self, now: Timestamp) {
        if !self.is_syncing() {
            return;
        }
        let base = self.executed();
        self.held.retain(|_, held| held.state.executed() > base);
        // our echo counts: we echo only f+1-backed values, which an honest node executed
        let verified = self
            .held
            .values()
            .filter(|held| {
                let vote = StateVote::from(held.state);
                self.electorate(vote.slot).is_some_and(|electorate| {
                    electorate.is_quorum(&self.votes.voters(vote.slot, voted(&vote)))
                })
            })
            .max_by_key(|held| held.state.slot)
            .cloned();
        let Some(data) = verified else {
            return;
        };
        let state = data.state;
        self.held.retain(|_, held| held.state.slot > state.slot);
        let agreed = self.highest(false).map_or(0, |agreed| agreed.executed());
        if agreed
            > state
                .executed()
                .saturating_add(self.config.statesync_to_live)
        {
            // too far behind to hand off: aim the next round at the newest
            // quorum state, now
            let target = self.highest(true).filter(|target| target.slot > state.slot);
            let target = target.unwrap_or(StateVote::from(state));
            tracing::info!(
                verified = state.slot.0,
                agreed,
                target = target.slot.0,
                "state sync: re-targeting"
            );
            self.retargets += 1;
            if let Some(round) = &mut self.round {
                round.target = target;
                round.next_due = now;
            }
            return;
        }
        tracing::warn!(
            slot = state.slot.0,
            executed = base,
            agreed,
            "state sync: applying a quorum-voted state and anchoring Chain Sync"
        );
        self.applied = state.executed();
        self.held.clear();
        self.round = None;
        self.outbox.push_back(StateSyncOutput::ApplyState(data));
        self.outbox.push_back(StateSyncOutput::Anchor {
            slot: state.slot,
            chain_hash: state.chain_hash,
            certified: true,
        });
    }

    fn check_lag(&mut self, now: Timestamp) {
        let base = self.executed();
        let agreed = self.highest(false);
        let lag = agreed.map_or(0, |agreed| agreed.executed().saturating_sub(base));
        match &self.round {
            None if lag > self.config.live_to_statesync => {
                let target = self.highest(true).or(agreed).expect("a lag has a vote");
                tracing::warn!(
                    executed = base,
                    agreed = ?agreed.map(|agreed| agreed.slot.0),
                    target = target.slot.0,
                    "state sync: execution lags, entering sync mode"
                );
                self.retargets = 0;
                self.round = Some(Round {
                    target,
                    attempt: 0,
                    next_due: now,
                });
            }
            None => return,
            Some(_) if lag <= self.config.statesync_to_live => {
                // execution caught up by itself (Chain Sync pulled enough)
                tracing::info!(executed = base, "state sync: back to live without a sync");
                self.round = None;
                self.held.clear();
                return;
            }
            Some(_) => {}
        }
        self.request(now);
    }

    fn request(&mut self, now: Timestamp) {
        let Some(round) = &mut self.round else {
            return;
        };
        if round.next_due > now {
            return;
        }
        round.next_due = now + self.config.request_retry;
        let (target, attempt) = (round.target, round.attempt);
        round.attempt += 1;

        let Some(electorate) = self.electorate(target.slot) else {
            return;
        };
        let mut voters = self.votes.voters_from(target.slot);
        if let Some(me) = electorate.me {
            voters.remove(me);
        }
        let voters: Vec<NodeId> = voters
            .iter()
            .filter_map(|voter| electorate.node(voter))
            .collect();
        if voters.is_empty() {
            return;
        }
        let responder = voters[attempt % voters.len()];
        self.outbox.push_back(StateSyncOutput::Send(Outbound {
            to: Recipients::Node(responder),
            message: StateSyncMessage::StateReq(StateSyncRequest { slot: target.slot }),
            qos: Qos::default(),
        }));
    }
}

impl Component for StateSync {
    type Input = StateSyncInput;
    type Output = StateSyncOutput;
    type PersistK = ();
    type PersistV = ();

    fn handle(&mut self, now: Timestamp, input: StateSyncInput) {
        match input {
            StateSyncInput::Epoch(epoch) => self.set_epoch(epoch),
            StateSyncInput::Lifecycle(event) => {
                // only ExecAgreed matters: it bounds the votes kept
                if let SlotLifecycle::ExecAgreed { cap } = event
                    && let Some(slot) = cap.checked_sub(1)
                {
                    self.prune_votes(slot);
                }
            }
            StateSyncInput::Executed(state) => self.on_executed(now, state),
            StateSyncInput::Received(Inbound { sender, message }) => {
                self.receive(now, sender, message)
            }
        }
        self.check_lag(now);
    }

    fn poll(&mut self) -> Option<StateSyncOutput> {
        self.outbox.pop_front()
    }

    fn next_due(&self) -> Option<Timestamp> {
        let request = self.round.as_ref().map(|round| round.next_due);
        let refresh = self
            .last_vote_at
            .filter(|_| self.latest_vote.is_some())
            .map(|at| at + self.config.vote_refresh);
        [request, refresh].into_iter().flatten().min()
    }

    fn handle_due(&mut self, now: Timestamp) {
        let refresh_due = self
            .last_vote_at
            .is_some_and(|at| at + self.config.vote_refresh <= now);
        if let Some(vote) = self.latest_vote.filter(|_| refresh_due) {
            if let Some(electorate) = self.electorate(vote.slot) {
                self.send_vote(vote, &electorate);
            }
            self.last_vote_at = Some(now);
        }
        self.check_lag(now);
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::ValidatorIndex;
    use monad_pq_test_util::{epoch_of, epoch_with_stakes};

    use super::*;

    fn root(byte: u8) -> StateRoot {
        StateRoot([byte; 32])
    }

    fn hash(byte: u8) -> ChainHash {
        ChainHash([byte; 32])
    }

    fn state(slot: u64, byte: u8) -> ExecState {
        ExecState {
            slot: Slot(slot),
            state_root: root(byte),
            chain_hash: hash(byte),
        }
    }

    fn vote_from(sync: &mut StateSync, from: u64, slot: u64, byte: u8) {
        let message = StateSyncMessage::StateVote(StateVote::from(state(slot, byte)));
        let inbound = Inbound {
            sender: NodeId::dummy(from),
            message,
        };
        sync.handle(Timestamp::GENESIS, StateSyncInput::Received(inbound));
    }

    fn respond(sync: &mut StateSync, from: u64, state: ExecState) {
        let data = ExecStateData { state };
        let inbound = Inbound {
            sender: NodeId::dummy(from),
            message: StateSyncMessage::StateResp(StateSyncResponse { data }),
        };
        sync.handle(Timestamp::GENESIS, StateSyncInput::Received(inbound));
    }

    fn node_with(me: u64, n: u64, config: StateSyncConfig) -> StateSync {
        let mut sync = StateSync::new(config, NodeId::dummy(me));
        sync.handle(Timestamp::GENESIS, StateSyncInput::Epoch(epoch_of(n)));
        sync
    }

    fn node(me: u64, n: u64) -> StateSync {
        node_with(me, n, StateSyncConfig::default())
    }

    // sync mode past 30 slots of lag, hand-off within 20
    fn small_node(me: u64, n: u64) -> StateSync {
        let config = StateSyncConfig {
            live_to_statesync: 30,
            statesync_to_live: 20,
            ..StateSyncConfig::default()
        };
        node_with(me, n, config)
    }

    fn drain(sync: &mut StateSync) -> Vec<StateSyncOutput> {
        std::iter::from_fn(|| sync.poll()).collect()
    }

    fn certs(outputs: &[StateSyncOutput]) -> Vec<StateCert> {
        outputs
            .iter()
            .filter_map(|output| match output {
                StateSyncOutput::StateCert(cert) => Some(cert.clone()),
                _ => None,
            })
            .collect()
    }

    fn sent_votes(outputs: &[StateSyncOutput]) -> Vec<StateVote> {
        outputs
            .iter()
            .filter_map(|output| match output {
                StateSyncOutput::Send(Outbound {
                    message: StateSyncMessage::StateVote(vote),
                    ..
                }) => Some(*vote),
                _ => None,
            })
            .collect()
    }

    fn requests(outputs: &[StateSyncOutput]) -> Vec<(NodeId, Slot)> {
        outputs
            .iter()
            .filter_map(|output| match output {
                StateSyncOutput::Send(Outbound {
                    to: Recipients::Node(to),
                    message: StateSyncMessage::StateReq(request),
                    ..
                }) => Some((*to, request.slot)),
                _ => None,
            })
            .collect()
    }

    // ApplyState and Anchor, in output order
    fn handoffs(outputs: &[StateSyncOutput]) -> Vec<(&'static str, Slot, ChainHash)> {
        outputs
            .iter()
            .filter_map(|output| match output {
                StateSyncOutput::ApplyState(data) => {
                    Some(("apply", data.state.slot, data.state.chain_hash))
                }
                StateSyncOutput::Anchor {
                    slot,
                    chain_hash,
                    certified,
                } => Some((
                    if *certified { "anchor" } else { "boot-anchor" },
                    *slot,
                    *chain_hash,
                )),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_state_cert_waits_for_local_execution_of_the_same_root() {
        for n in [4, 8] {
            // more than 2/3 of n equal stakes: 3 of 4, 6 of 8
            let quorum = 2 * n / 3 + 1;
            let mut sync = node(0, n);
            for from in 1..quorum {
                vote_from(&mut sync, from, 5, 7);
            }
            // f+1 votes: an echo, but no cert before local execution
            let outputs = drain(&mut sync);
            assert_eq!(sent_votes(&outputs), vec![StateVote::from(state(5, 7))]);
            assert!(certs(&outputs).is_empty());

            sync.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(5, 7)));
            let outputs = drain(&mut sync);
            // no second vote, the echo stands
            assert!(sent_votes(&outputs).is_empty());
            let certs = certs(&outputs);
            assert_eq!(certs.len(), 1, "n = {n}");
            assert_eq!(certs[0].vote.slot, Slot(5));
            assert_eq!(certs[0].signers.len() as u64, quorum);
        }
    }

    // a root alone does not match: the chain hash is voted too
    #[test]
    fn no_echo_and_no_cert_against_our_own_state() {
        let mut sync = node(0, 4);
        sync.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(5, 1)));
        drain(&mut sync);
        for from in 1..4 {
            let other_chain = StateVote {
                chain_hash: hash(8),
                ..StateVote::from(state(5, 1))
            };
            let inbound = Inbound {
                sender: NodeId::dummy(from),
                message: StateSyncMessage::StateVote(other_chain),
            };
            sync.handle(Timestamp::GENESIS, StateSyncInput::Received(inbound));
        }
        let outputs = drain(&mut sync);
        assert!(sent_votes(&outputs).is_empty());
        assert!(certs(&outputs).is_empty());
        assert_eq!(
            sync.votes
                .voters(Slot(5), (root(1), hash(8)))
                .iter()
                .collect::<Vec<_>>(),
            (1..4)
                .map(ValidatorIndex::new_unchecked)
                .collect::<Vec<_>>()
        );
    }

    // votes stored under 4 equal stakes would weigh 6 of 8 under stakes
    // 1, 5, 1, 1: a swapped table drops them, an equal one keeps them
    #[test]
    fn a_swapped_table_does_not_reweigh_stored_votes() {
        let voters = |sync: &StateSync| {
            let voters = sync.votes.voters(Slot(5), (root(7), hash(7)));
            voters.iter().map(|voter| voter.get()).collect::<Vec<_>>()
        };
        let mut sync = node(0, 4);
        sync.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(5, 7)));
        vote_from(&mut sync, 1, 5, 7);
        assert!(certs(&drain(&mut sync)).is_empty());
        // a rebuilt equal handle and a clone of the current one
        for same in [epoch_of(4), sync.epoch.clone().unwrap()] {
            sync.handle(Timestamp::GENESIS, StateSyncInput::Epoch(same));
        }
        assert_eq!(voters(&sync), vec![0, 1]);

        let heavy = epoch_with_stakes(&[1, 5, 1, 1], 2);
        sync.handle(Timestamp::GENESIS, StateSyncInput::Epoch(heavy));
        // our own vote counts again, validator 1's old one does not
        assert_eq!(voters(&sync), vec![0]);
        vote_from(&mut sync, 2, 5, 7);
        assert!(certs(&drain(&mut sync)).is_empty());
        vote_from(&mut sync, 1, 5, 7);
        let formed = certs(&drain(&mut sync));
        assert_eq!(formed.len(), 1);
        assert_eq!(formed[0].signers.len(), 3);
    }

    // the first Executed since boot (here a recovered state) anchors Chain
    // Sync; later ones do not
    #[test]
    fn the_first_executed_state_anchors_chain_sync() {
        let mut sync = node(0, 4);
        sync.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(7, 3)));
        assert_eq!(
            handoffs(&drain(&mut sync)),
            vec![("boot-anchor", Slot(7), hash(3))]
        );
        sync.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(8, 4)));
        assert!(handoffs(&drain(&mut sync)).is_empty());
    }

    // a fresh node has executed 0 slots: votes at slot 29 (30 executed) are
    // 30 slots ahead, not more
    #[test]
    fn a_fresh_node_enters_sync_mode_only_past_live_to_statesync() {
        let mut sync = small_node(0, 4);
        vote_from(&mut sync, 1, 29, 1);
        vote_from(&mut sync, 2, 29, 1);
        assert!(requests(&drain(&mut sync)).is_empty());
        assert!(!sync.is_syncing());

        vote_from(&mut sync, 1, 30, 2);
        vote_from(&mut sync, 2, 30, 2);
        let requests = requests(&drain(&mut sync));
        assert!(sync.is_syncing());
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].1, Slot(30));
        assert!([NodeId::dummy(1), NodeId::dummy(2)].contains(&requests[0].0));
    }

    // a lagging node fetches the state from a voter, applies it once a
    // quorum backs its exact (slot, root, chain hash), then anchors
    #[test]
    fn a_lagging_node_applies_a_quorum_backed_state() {
        let mut lagging = small_node(0, 4);
        let mut ahead = small_node(1, 4);
        ahead.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(40, 9)));
        drain(&mut ahead);

        lagging.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(2, 3)));
        drain(&mut lagging);
        vote_from(&mut lagging, 1, 40, 9);
        vote_from(&mut lagging, 2, 40, 9);
        let request = requests(&drain(&mut lagging))
            .pop()
            .expect("f+1 votes 38 slots ahead: a state request");
        assert_eq!(request.1, Slot(40));

        // served by the node ahead
        let inbound = Inbound {
            sender: NodeId::dummy(0),
            message: StateSyncMessage::StateReq(StateSyncRequest { slot: request.1 }),
        };
        ahead.handle(Timestamp::GENESIS, StateSyncInput::Received(inbound));
        let response = drain(&mut ahead)
            .into_iter()
            .find_map(|output| match output {
                StateSyncOutput::Send(Outbound { message, .. }) => Some(message),
                _ => None,
            })
            .expect("a response");

        // held: f+1 (with our echo, 3 = quorum) back it already
        let inbound = Inbound {
            sender: NodeId::dummy(1),
            message: response,
        };
        lagging.handle(Timestamp::GENESIS, StateSyncInput::Received(inbound));
        assert_eq!(
            handoffs(&drain(&mut lagging)),
            vec![("apply", Slot(40), hash(9)), ("anchor", Slot(40), hash(9))]
        );
        assert!(!lagging.is_syncing());

        // the ledger's Executed then gates the cert in
        lagging.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(40, 9)));
        let outputs = drain(&mut lagging);
        assert_eq!(certs(&outputs).len(), 1);
        assert!(handoffs(&outputs).is_empty());
    }

    // Refreshed votes for two states are f+1 for neither: State Sync relies on
    // Chain Sync to keep the chain moving until both execute a common state
    #[test]
    fn a_laggard_between_votes_for_two_states_syncs_at_their_next_common_one() {
        let mut ahead = [1, 2].map(|id| (id, small_node(id, 4)));
        for (id, sync) in &mut ahead {
            for slot in 40..=39 + *id {
                let executed = StateSyncInput::Executed(state(slot, slot as u8));
                sync.handle(Timestamp::GENESIS, executed);
            }
            drain(sync);
        }
        let mut lagging = small_node(0, 4);
        let mut now = Timestamp::GENESIS;
        for _ in 0..5 {
            now = now + StateSyncConfig::default().vote_refresh;
            for (id, sync) in &mut ahead {
                sync.handle_due(now);
                let sent = sent_votes(&drain(sync));
                assert_eq!(sent, [StateVote::from(state(39 + *id, 39 + *id as u8))]);
                vote_from(&mut lagging, *id, 39 + *id, 39 + *id as u8);
            }
        }
        assert!(!lagging.is_syncing());
        assert!(sent_votes(&drain(&mut lagging)).is_empty());

        // the chain moves: validator 1 executes slot 41 too
        vote_from(&mut lagging, 1, 41, 41);
        assert_eq!(requests(&drain(&mut lagging))[0].1, Slot(41));
        respond(&mut lagging, 2, state(41, 41));
        assert_eq!(
            handoffs(&drain(&mut lagging)),
            vec![
                ("apply", Slot(41), hash(41)),
                ("anchor", Slot(41), hash(41))
            ]
        );
    }

    #[test]
    fn a_response_without_a_quorum_is_held_until_votes_back_it() {
        let mut sync = small_node(0, 8);
        let applies = |outputs: &[StateSyncOutput]| {
            outputs
                .iter()
                .filter(|output| matches!(output, StateSyncOutput::ApplyState(_)))
                .count()
        };
        // n = 8: f+1 is 3 voters, a quorum 6
        vote_from(&mut sync, 1, 50, 4);
        vote_from(&mut sync, 2, 50, 4);
        // outside sync mode a response is not even held
        respond(&mut sync, 3, state(50, 4));
        assert!(sync.held.is_empty());
        vote_from(&mut sync, 3, 50, 4);
        assert!(sync.is_syncing());

        // a forged far-ahead state first, and one from a non-validator
        respond(&mut sync, 7, state(900, 1));
        respond(&mut sync, 99, state(50, 4));
        respond(&mut sync, 3, state(50, 4));
        assert_eq!(sync.held.len(), 2);
        assert_eq!(applies(&drain(&mut sync)), 0);
        // 3 votes and our echo: 4, then 5
        vote_from(&mut sync, 4, 50, 4);
        assert_eq!(applies(&drain(&mut sync)), 0);
        vote_from(&mut sync, 5, 50, 4);
        assert_eq!(applies(&drain(&mut sync)), 1);
    }

    // the verified state is 30 slots below the agreed one (more than 20):
    // the round aims at the newer quorum state instead of applying
    #[test]
    fn a_round_retargets_when_the_agreed_state_moved_past_the_window() {
        let mut sync = small_node(0, 4);
        vote_from(&mut sync, 1, 100, 1);
        vote_from(&mut sync, 2, 100, 1);
        assert_eq!(requests(&drain(&mut sync))[0].1, Slot(100));
        vote_from(&mut sync, 1, 130, 2);
        vote_from(&mut sync, 2, 130, 2);
        drain(&mut sync);

        respond(&mut sync, 1, state(100, 1));
        let outputs = drain(&mut sync);
        assert!(handoffs(&outputs).is_empty());
        assert_eq!(sync.retargets(), 1);
        assert_eq!(sync.target().map(|target| target.slot), Some(Slot(130)));
        assert!(sync.is_syncing());
        // the next request goes out at once, for the new target
        assert_eq!(requests(&outputs).last().map(|r| r.1), Some(Slot(130)));

        respond(&mut sync, 2, state(130, 2));
        assert_eq!(
            handoffs(&drain(&mut sync)),
            vec![
                ("apply", Slot(130), hash(2)),
                ("anchor", Slot(130), hash(2))
            ]
        );
        assert!(!sync.is_syncing());
    }

    // within 20 slots of the agreed state the verified one is handed off,
    // and Chain Sync pulls the slots after it
    #[test]
    fn a_verified_state_within_the_window_is_handed_off() {
        let mut sync = small_node(0, 4);
        vote_from(&mut sync, 1, 100, 1);
        vote_from(&mut sync, 2, 100, 1);
        vote_from(&mut sync, 1, 120, 2);
        vote_from(&mut sync, 2, 120, 2);
        drain(&mut sync);
        respond(&mut sync, 1, state(100, 1));
        assert_eq!(
            handoffs(&drain(&mut sync)),
            vec![
                ("apply", Slot(100), hash(1)),
                ("anchor", Slot(100), hash(1))
            ]
        );
        assert_eq!(sync.retargets(), 0);
        assert!(!sync.is_syncing());
    }

    #[test]
    fn execution_that_catches_up_leaves_sync_mode() {
        let mut sync = small_node(0, 4);
        vote_from(&mut sync, 1, 100, 1);
        vote_from(&mut sync, 2, 100, 1);
        assert!(sync.is_syncing());
        // 80 of 101 slots executed: 21 behind
        sync.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(79, 5)));
        assert!(sync.is_syncing());
        sync.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(80, 5)));
        assert!(!sync.is_syncing());
        // a late response is not applied
        respond(&mut sync, 1, state(100, 1));
        assert!(
            !handoffs(&drain(&mut sync))
                .iter()
                .any(|(kind, ..)| *kind == "apply")
        );
    }
}
