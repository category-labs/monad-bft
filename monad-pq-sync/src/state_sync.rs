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

use std::collections::{BTreeMap, VecDeque};

use monad_pq_api::{
    Component, EpochHandle, Inbound, NodeId, Outbound, Qos, Recipients, Slot, SlotLifecycle,
    Timestamp, TimestampDelta,
    ledger::{ExecState, ExecStateData, StateRoot},
    state_sync::{
        StateCert, StateSyncInput, StateSyncMessage, StateSyncOutput, StateSyncRequest,
        StateSyncResponse, StateVote,
    },
};

use super::quorum::{Electorate, VoteTally, same_validators};

#[derive(Clone, Debug)]
pub struct StateSyncConfig {
    // fetch a state when f+1 validators vote a cap this far past ours
    pub lag_threshold: u64,
    pub request_retry: TimestampDelta,
    // the latest own vote is resent this long after the last send.
    // deviation(F-ss-repeat): no RepeatUntil ends at ExecAgreed
    pub vote_refresh: TimestampDelta,
    // votes kept below the latest certificate's cap
    pub vote_window: u64,
    pub max_votes_per_validator: usize,
    // own executed (cap, root) kept, to gate certificates that form late
    pub own_history: usize,
}

impl Default for StateSyncConfig {
    fn default() -> Self {
        Self {
            lag_threshold: 16,
            request_retry: TimestampDelta::from_millis(500),
            vote_refresh: TimestampDelta::from_millis(1_000),
            vote_window: 64,
            max_votes_per_validator: 128,
            own_history: 256,
        }
    }
}

struct Request {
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
    own_roots: BTreeMap<Slot, StateRoot>,
    votes: VoteTally<StateRoot>,
    own_votes: BTreeMap<Slot, StateRoot>,
    latest_vote: Option<StateVote>,
    last_vote_at: Option<Timestamp>,
    latest_cert: Slot,
    request: Option<Request>,
    // per responding validator, its latest response not yet applied
    held: BTreeMap<NodeId, ExecStateData>,
    applied: Slot,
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
            latest_cert: Slot::FIRST,
            request: None,
            held: BTreeMap::new(),
            applied: Slot::FIRST,
            outbox: VecDeque::new(),
        }
    }

    fn local_cap(&self) -> Slot {
        self.local.map_or(Slot::FIRST, |local| local.cap)
    }

    fn electorate(&self, cap: Slot) -> Option<Electorate> {
        let slot = cap.checked_sub(1)?;
        Electorate::at(self.epoch.as_ref()?, slot, &self.me)
    }

    fn on_executed(&mut self, now: Timestamp, state: ExecState) {
        if state.cap <= self.local_cap() {
            return;
        }
        self.local = Some(state);
        self.own_roots.insert(state.cap, state.state_root);
        while self.own_roots.len() > self.config.own_history.max(1) {
            self.own_roots.pop_first();
        }
        let vote = StateVote {
            cap: state.cap,
            state_root: state.state_root,
        };
        match self.own_votes.get(&vote.cap) {
            Some(own) if *own == vote.state_root => {}
            Some(_) => tracing::error!(?vote, "our state differs from a vote we echoed"),
            None => self.cast(now, vote),
        }
        // a quorum that formed before we executed this far
        self.check_cert(vote);
    }

    fn cast(&mut self, now: Timestamp, vote: StateVote) {
        let Some(electorate) = self.electorate(vote.cap) else {
            return;
        };
        let Some(me) = electorate.me else {
            return;
        };
        self.own_votes.insert(vote.cap, vote.state_root);
        if self.latest_vote.is_none_or(|latest| latest.cap < vote.cap) {
            self.latest_vote = Some(vote);
        }
        self.last_vote_at = Some(now);
        self.send_vote(vote, &electorate);
        self.votes.insert(me, vote.cap, vote.state_root);
        self.check_cert(vote);
    }

    fn send_vote(&mut self, vote: StateVote, electorate: &Electorate) {
        let slot = vote.cap.checked_sub(1).expect("cap above zero");
        self.outbox.push_back(StateSyncOutput::Send(Outbound {
            to: Recipients::Validators(slot, electorate.everyone()),
            message: StateSyncMessage::StateVote(vote),
            qos: Qos::default(),
        }));
    }

    // page: "gated behind local exec": a quorum and our own equal root
    fn check_cert(&mut self, vote: StateVote) {
        if vote.cap <= self.latest_cert || self.own_roots.get(&vote.cap) != Some(&vote.state_root) {
            return;
        }
        let Some(electorate) = self.electorate(vote.cap) else {
            return;
        };
        let signers = self.votes.voters(vote.cap, vote.state_root);
        if !electorate.is_quorum(&signers) {
            return;
        }
        self.latest_cert = vote.cap;
        self.outbox
            .push_back(StateSyncOutput::StateCert(StateCert { vote, signers }));
        self.prune_votes(vote.cap);
    }

    fn prune_votes(&mut self, cap: Slot) {
        let floor = cap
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
        for (cap, state_root) in self.own_votes.clone() {
            if let Some(me) = self.electorate(cap).and_then(|electorate| electorate.me) {
                self.votes.insert(me, cap, state_root);
            }
        }
    }

    fn receive(&mut self, now: Timestamp, sender: NodeId, message: StateSyncMessage) {
        match message {
            StateSyncMessage::StateVote(vote) => self.on_vote(now, sender, vote),
            StateSyncMessage::StateReq(request) => self.serve(sender, request),
            StateSyncMessage::StateResp(StateSyncResponse { data }) => {
                self.hold(sender, data);
                self.try_apply();
            }
        }
    }

    fn on_vote(&mut self, now: Timestamp, sender: NodeId, vote: StateVote) {
        let Some(electorate) = self.electorate(vote.cap) else {
            return;
        };
        let Some(voter) = electorate.index_of(&sender) else {
            return;
        };
        let Some(voters) = self.votes.insert(voter, vote.cap, vote.state_root) else {
            return;
        };
        if electorate.is_small(&voters) && electorate.me.is_some() {
            self.echo(now, vote);
        }
        self.check_cert(vote);
        self.try_apply();
    }

    // page: "echo on f+1 votes", unless it contradicts our own root
    fn echo(&mut self, now: Timestamp, vote: StateVote) {
        if self.own_votes.contains_key(&vote.cap) {
            return;
        }
        if vote.cap <= self.local_cap() {
            match self.own_roots.get(&vote.cap) {
                Some(own) if *own == vote.state_root => {}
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
        let Some(local) = self.local.filter(|local| local.cap >= request.cap) else {
            return;
        };
        let Some(electorate) = self.electorate(local.cap) else {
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

    // one response per validator, so a forged one cannot crowd out others
    fn hold(&mut self, sender: NodeId, data: ExecStateData) {
        let ahead = data.state.cap > self.local_cap().max(self.applied);
        let is_validator = self
            .electorate(data.state.cap)
            .is_some_and(|electorate| electorate.index_of(&sender).is_some());
        if ahead && is_validator {
            self.held.insert(sender, data);
        }
    }

    // the most advanced held response whose exact (cap, root) a quorum voted
    fn try_apply(&mut self) {
        let base = self.local_cap().max(self.applied);
        self.held.retain(|_, held| held.state.cap > base);
        let backed = self
            .held
            .values()
            .filter(|held| {
                let state = held.state;
                self.electorate(state.cap).is_some_and(|electorate| {
                    let voters = self.votes.voters(state.cap, state.state_root);
                    electorate.is_quorum(&voters)
                })
            })
            .max_by_key(|held| held.state.cap)
            .cloned();
        let Some(data) = backed else {
            return;
        };
        self.applied = data.state.cap;
        self.held.retain(|_, held| held.state.cap > data.state.cap);
        self.request = None;
        self.outbox.push_back(StateSyncOutput::ApplyState(data));
    }

    fn check_lag(&mut self, now: Timestamp) {
        let electorate = self.electorate(self.local_cap().max(Slot(1)));
        let target = electorate.and_then(|electorate| {
            self.votes
                .highest_matching(|voters| electorate.is_small(voters), Slot::MAX_CAP)
                .map(|(cap, state_root)| StateVote { cap, state_root })
        });
        let base = self.local_cap().max(self.applied);
        let lagging =
            target.is_some_and(|target| target.cap.get() > base.get() + self.config.lag_threshold);
        let Some(target) = target.filter(|_| lagging) else {
            self.request = None;
            return;
        };
        let request = self.request.get_or_insert(Request {
            target,
            attempt: 0,
            next_due: now,
        });
        request.target = target;
        if request.next_due > now {
            return;
        }
        request.next_due = now + self.config.request_retry;
        let attempt = request.attempt;
        request.attempt += 1;

        let Some(electorate) = self.electorate(target.cap) else {
            return;
        };
        let mut voters = self.votes.voters_from(target.cap);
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
            message: StateSyncMessage::StateReq(StateSyncRequest { cap: target.cap }),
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
                if let SlotLifecycle::ExecAgreed { cap } = event {
                    self.prune_votes(cap);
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
        let request = self.request.as_ref().map(|request| request.next_due);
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
            if let Some(electorate) = self.electorate(vote.cap) {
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

    fn state(cap: u64, byte: u8) -> ExecState {
        ExecState {
            cap: Slot(cap),
            state_root: root(byte),
        }
    }

    fn vote_from(sync: &mut StateSync, from: u64, cap: u64, byte: u8) {
        let vote = StateVote {
            cap: Slot(cap),
            state_root: root(byte),
        };
        let message = StateSyncMessage::StateVote(vote);
        let inbound = Inbound {
            sender: NodeId::dummy(from),
            message,
        };
        sync.handle(Timestamp::GENESIS, StateSyncInput::Received(inbound));
    }

    fn node(me: u64, n: u64) -> StateSync {
        let mut sync = StateSync::new(StateSyncConfig::default(), NodeId::dummy(me));
        sync.handle(Timestamp::GENESIS, StateSyncInput::Epoch(epoch_of(n)));
        sync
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
            assert_eq!(
                sent_votes(&outputs),
                vec![StateVote {
                    cap: Slot(5),
                    state_root: root(7)
                }]
            );
            assert!(certs(&outputs).is_empty());

            sync.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(5, 7)));
            let outputs = drain(&mut sync);
            // no second vote, the echo stands
            assert!(sent_votes(&outputs).is_empty());
            let certs = certs(&outputs);
            assert_eq!(certs.len(), 1, "n = {n}");
            assert_eq!(certs[0].signers.len() as u64, quorum);
        }
    }

    #[test]
    fn no_echo_and_no_cert_against_our_own_root() {
        let mut sync = node(0, 4);
        sync.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(5, 1)));
        drain(&mut sync);
        for from in 1..4 {
            vote_from(&mut sync, from, 5, 7);
        }
        let outputs = drain(&mut sync);
        assert!(sent_votes(&outputs).is_empty());
        assert!(certs(&outputs).is_empty());
        assert_eq!(
            sync.votes
                .voters(Slot(5), root(7))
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
            let voters = sync.votes.voters(Slot(5), root(7));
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

    // a lagging node fetches the state from a voter and applies it once a
    // quorum backs its exact root
    #[test]
    fn a_lagging_node_applies_a_quorum_backed_state() {
        let mut lagging = node(0, 4);
        let mut ahead = node(1, 4);
        ahead.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(40, 9)));
        drain(&mut ahead);

        lagging.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(2, 3)));
        drain(&mut lagging);
        vote_from(&mut lagging, 1, 40, 9);
        vote_from(&mut lagging, 2, 40, 9);
        let outputs = drain(&mut lagging);
        let request = outputs
            .iter()
            .find_map(|output| match output {
                StateSyncOutput::Send(Outbound {
                    to: Recipients::Node(to),
                    message: StateSyncMessage::StateReq(request),
                    ..
                }) => Some((*to, *request)),
                _ => None,
            })
            .expect("f+1 votes 38 slots ahead: a state request");
        assert_eq!(request.1.cap, Slot(40));
        assert!([NodeId::dummy(1), NodeId::dummy(2)].contains(&request.0));

        // served by the node ahead
        let inbound = Inbound {
            sender: NodeId::dummy(0),
            message: StateSyncMessage::StateReq(request.1),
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
        let applied: Vec<ExecStateData> = drain(&mut lagging)
            .into_iter()
            .filter_map(|output| match output {
                StateSyncOutput::ApplyState(data) => Some(data),
                _ => None,
            })
            .collect();
        assert_eq!(
            applied,
            vec![ExecStateData {
                state: state(40, 9)
            }]
        );

        // the ledger's Executed then gates the cert in
        lagging.handle(Timestamp::GENESIS, StateSyncInput::Executed(state(40, 9)));
        assert_eq!(certs(&drain(&mut lagging)).len(), 1);
    }

    #[test]
    fn a_response_without_a_quorum_is_held_until_votes_back_it() {
        let mut sync = node(0, 8);
        let respond = |sync: &mut StateSync, from, state| {
            let data = ExecStateData { state };
            let inbound = Inbound {
                sender: NodeId::dummy(from),
                message: StateSyncMessage::StateResp(StateSyncResponse { data }),
            };
            sync.handle(Timestamp::GENESIS, StateSyncInput::Received(inbound));
        };
        // a forged far-ahead state first, and one from a non-validator
        respond(&mut sync, 7, state(900, 1));
        respond(&mut sync, 99, state(50, 4));
        respond(&mut sync, 3, state(50, 4));
        let applies = |outputs: &[StateSyncOutput]| {
            outputs
                .iter()
                .filter(|output| matches!(output, StateSyncOutput::ApplyState(_)))
                .count()
        };
        assert_eq!(applies(&drain(&mut sync)), 0);
        // n = 8: quorum 6 = 5 votes + our echo at f+1 = 3
        for from in 1..5 {
            vote_from(&mut sync, from, 50, 4);
        }
        assert_eq!(applies(&drain(&mut sync)), 0);
        vote_from(&mut sync, 5, 50, 4);
        assert_eq!(applies(&drain(&mut sync)), 1);
    }
}
