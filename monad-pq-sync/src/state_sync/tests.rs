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

use monad_pq_api::{TimestampDelta, ledger::StateRoot, state_sync::StateCert};
use monad_pq_test_util::epoch_of;
use rand::SeedableRng as _;

use super::*;

const T0: Timestamp = Timestamp::from_millis(1_000);
const DELTA: TimestampDelta = TimestampDelta::from_millis(100);

fn config() -> StateSyncConfig {
    StateSyncConfig::new(DELTA)
}

// node `me` of 4 equal validators
fn node(me: u64) -> StateSync {
    let mut sync = StateSync::new(config(), NodeId::dummy(me), ChaCha8Rng::seed_from_u64(me));
    sync.handle(T0, StateSyncInput::Epoch(epoch_of(4)));
    sync
}

// the state after `slot`, with a root that `byte` names
fn state(slot: u64, byte: u8) -> ExecState {
    ExecState {
        slot: Slot(slot),
        state_root: StateRoot([byte; 32]),
    }
}

fn executed(sync: &mut StateSync, state: ExecState) {
    sync.handle(T0, StateSyncInput::Executed(state));
}

fn floor_at(sync: &mut StateSync, floor: u64) {
    sync.handle(T0, StateSyncInput::BlockFloor(Slot(floor)));
}

fn receive(sync: &mut StateSync, from: u64, message: StateSyncMessage) {
    let inbound = Inbound {
        sender: NodeId::dummy(from),
        message,
    };
    sync.handle(T0, StateSyncInput::Received(inbound));
}

fn vote_from(sync: &mut StateSync, from: u64, state: ExecState) {
    receive(sync, from, StateSyncMessage::Vote(StateVote(state)));
}

// a response for `state` whose data is `data`
fn respond(sync: &mut StateSync, from: u64, state: ExecState, data: ExecState) {
    let data = ExecStateData { state: data };
    receive(sync, from, StateSyncMessage::StateResp { state, data });
}

fn drain(sync: &mut StateSync) -> Vec<StateSyncOutput> {
    std::iter::from_fn(|| sync.poll()).collect()
}

fn sent(outputs: &[StateSyncOutput]) -> Vec<(Recipients, StateSyncMessage)> {
    let mut sent = Vec::new();
    for output in outputs {
        if let StateSyncOutput::Send(Outbound { to, message, .. }) = output {
            sent.push((to.clone(), message.clone()));
        }
    }
    sent
}

fn votes_sent(outputs: &[StateSyncOutput]) -> Vec<ExecState> {
    let mut votes = Vec::new();
    for (_, message) in sent(outputs) {
        if let StateSyncMessage::Vote(StateVote(state)) = message {
            votes.push(state);
        }
    }
    votes
}

// (recipient, state) of each request
fn requests(outputs: &[StateSyncOutput]) -> Vec<(u64, ExecState)> {
    let mut requests = Vec::new();
    for (to, message) in sent(outputs) {
        let (Recipients::Node(to), StateSyncMessage::StateReq { state }) = (to, message) else {
            continue;
        };
        requests.push((u64::from(to), state));
    }
    requests
}

// (recipient, state, data) of each response
fn responses(outputs: &[StateSyncOutput]) -> Vec<(u64, ExecState, ExecState)> {
    let mut responses = Vec::new();
    for (to, message) in sent(outputs) {
        let (Recipients::Node(to), StateSyncMessage::StateResp { state, data }) = (to, message)
        else {
            continue;
        };
        responses.push((u64::from(to), state, data.state));
    }
    responses
}

fn applied(outputs: &[StateSyncOutput]) -> Vec<ExecState> {
    let mut applied = Vec::new();
    for output in outputs {
        if let StateSyncOutput::ApplyState(data) = output {
            applied.push(data.state);
        }
    }
    applied
}

fn exec_agreed(outputs: &[StateSyncOutput]) -> Vec<u64> {
    let mut caps = Vec::new();
    for output in outputs {
        if let StateSyncOutput::Lifecycle(SlotLifecycle::ExecAgreed { cap }) = output {
            caps.push(cap.get());
        }
    }
    caps
}

// the one request just sent, for `state`; its recipient
fn one_request(sync: &mut StateSync, state: ExecState) -> u64 {
    let requests = requests(&drain(sync));
    let [(asked, asked_for)] = requests[..] else {
        panic!("one request: {requests:?}");
    };
    assert_eq!(asked_for, state);
    asked
}

// node 0 has executed nothing and needs every slot below 45; validators 1
// and 2 voted the state after slot 50
fn behind() -> StateSync {
    let mut sync = node(0);
    floor_at(&mut sync, 45);
    vote_from(&mut sync, 1, state(50, 1));
    vote_from(&mut sync, 2, state(50, 1));
    sync
}

#[test]
fn the_executed_state_is_voted_to_the_other_validators_and_refreshed() {
    let mut sync = StateSync::new(config(), NodeId::dummy(0), ChaCha8Rng::seed_from_u64(0));
    // before the epoch no vote can be weighed or sent
    executed(&mut sync, state(3, 1));
    assert!(drain(&mut sync).is_empty());
    sync.handle(T0, StateSyncInput::Epoch(epoch_of(4)));
    let sent = sent(&drain(&mut sync));
    let [(Recipients::Validators(_, to), StateSyncMessage::Vote(vote))] = &sent[..] else {
        panic!("a vote to the validators: {sent:?}");
    };
    assert_eq!(*vote, StateVote(state(3, 1)));
    let to: Vec<usize> = to.iter().map(|index| index.get()).collect();
    assert_eq!(to, vec![1, 2, 3]);

    // the same state again is no new vote, the refresher sends it again
    executed(&mut sync, state(3, 1));
    assert!(votes_sent(&drain(&mut sync)).is_empty());
    let due = sync.next_due().expect("a refresh");
    assert_eq!(due, T0 + config().vote_refresh);
    sync.handle_due(due);
    assert_eq!(votes_sent(&drain(&mut sync)), vec![state(3, 1)]);
    executed(&mut sync, state(4, 1));
    assert_eq!(votes_sent(&drain(&mut sync)), vec![state(4, 1)]);
}

#[test]
fn the_agreed_state_is_the_highest_that_more_than_a_third_voted_exactly_or_a_cert() {
    let mut sync = node(0);
    let agreed = |sync: &StateSync| sync.agreed(&sync.electorate().expect("an epoch"));
    vote_from(&mut sync, 1, state(10, 1));
    vote_from(&mut sync, 1, state(11, 1));
    assert_eq!(agreed(&sync), None);
    // the same slot with another root is another state
    vote_from(&mut sync, 2, state(11, 2));
    assert_eq!(agreed(&sync), None);
    vote_from(&mut sync, 2, state(10, 1));
    assert_eq!(agreed(&sync), Some(state(10, 1)));
    vote_from(&mut sync, 3, state(11, 1));
    assert_eq!(agreed(&sync), Some(state(11, 1)));
    // a non-validator does not count
    vote_from(&mut sync, 7, state(11, 2));
    assert_eq!(agreed(&sync), Some(state(11, 1)));

    let cert = |slot| {
        StateSyncInput::Cert(StateCert {
            state: state(slot, 3),
        })
    };
    sync.handle(T0, cert(20));
    assert_eq!(agreed(&sync), Some(state(20, 3)));
    sync.handle(T0, cert(5));
    assert_eq!(agreed(&sync), Some(state(20, 3)));
}

// a state agreed by a cert alone is asked of a voter once one votes it
#[test]
fn a_cert_state_is_downloaded_from_a_voter_of_it() {
    let mut sync = node(0);
    floor_at(&mut sync, 15);
    let cert = StateCert {
        state: state(20, 3),
    };
    sync.handle(T0, StateSyncInput::Cert(cert));
    assert!(requests(&drain(&mut sync)).is_empty());
    vote_from(&mut sync, 2, state(20, 3));
    assert_eq!(one_request(&mut sync, state(20, 3)), 2);
}

// the latest votes 9, 7 and 5 (own) of 4 equal stakes: three reach slot 5
#[test]
fn exec_agreed_follows_the_slot_that_the_latest_votes_of_two_thirds_reach() {
    let mut sync = node(0);
    executed(&mut sync, state(5, 1));
    vote_from(&mut sync, 1, state(9, 1));
    assert!(exec_agreed(&drain(&mut sync)).is_empty());
    vote_from(&mut sync, 2, state(7, 1));
    assert_eq!(exec_agreed(&drain(&mut sync)), vec![6]);
    // roots are not compared
    vote_from(&mut sync, 3, state(8, 2));
    assert_eq!(exec_agreed(&drain(&mut sync)), vec![8]);
    // a lower vote that arrives late is not the latest, and takes nothing back
    vote_from(&mut sync, 3, state(2, 1));
    assert!(exec_agreed(&drain(&mut sync)).is_empty());
    vote_from(&mut sync, 7, state(20, 1));
    assert!(exec_agreed(&drain(&mut sync)).is_empty());
    // 9 (own), 9 and 8 reach slot 8
    executed(&mut sync, state(9, 1));
    assert_eq!(exec_agreed(&drain(&mut sync)), vec![9]);
    vote_from(&mut sync, 2, state(9, 1));
    assert_eq!(exec_agreed(&drain(&mut sync)), vec![10]);
}

// The floor and the executed state reach State Sync in either order at
// boot, before any vote: an executed cap of 30 covers the floor 30, one of
// 29 does not.
#[test]
fn a_state_is_needed_while_the_executed_cap_is_below_the_floor_in_either_order() {
    for (last_executed, needed) in [(29, false), (28, true)] {
        for floor_first in [true, false] {
            let mut sync = node(0);
            let floor = StateSyncInput::BlockFloor(Slot(30));
            let executed = StateSyncInput::Executed(state(last_executed, 9));
            let inputs = match floor_first {
                true => [floor, executed],
                false => [executed, floor],
            };
            for input in inputs {
                sync.handle(T0, input);
            }
            vote_from(&mut sync, 1, state(30, 1));
            vote_from(&mut sync, 2, state(30, 1));
            let requests = requests(&drain(&mut sync));
            let case = format!("executed {last_executed}, floor first {floor_first}");
            assert_eq!(requests.len(), usize::from(needed), "{case}");
            for (asked, asked_for) in requests {
                assert!([1, 2].contains(&asked), "{case}");
                assert_eq!(asked_for, state(30, 1), "{case}");
            }
        }
    }
}

// a state at slot s covers the slots below s + 1
#[test]
fn a_download_waits_for_an_agreed_state_that_covers_the_floor() {
    let mut sync = node(0);
    executed(&mut sync, state(3, 9));
    floor_at(&mut sync, 40);
    vote_from(&mut sync, 1, state(38, 1));
    vote_from(&mut sync, 2, state(38, 1));
    assert!(requests(&drain(&mut sync)).is_empty());
    // one voter is no agreement
    vote_from(&mut sync, 1, state(39, 1));
    assert!(requests(&drain(&mut sync)).is_empty());
    vote_from(&mut sync, 2, state(39, 1));
    let asked = one_request(&mut sync, state(39, 1));
    assert!([1, 2].contains(&asked));
}

// a timeout and a wrong answer each fail the voter asked; when every voter
// failed, the download ends and the next starts afresh
#[test]
fn a_failed_voter_is_skipped_until_every_voter_failed() {
    let mut sync = behind();
    vote_from(&mut sync, 3, state(50, 1));
    let first = one_request(&mut sync, state(50, 1));
    let timeout = config().request_timeout;
    assert_eq!(sync.next_due(), Some(T0 + timeout));
    sync.handle_due(T0 + timeout);
    let second = one_request(&mut sync, state(50, 1));
    assert_ne!(second, first);

    respond(&mut sync, second, state(50, 1), state(50, 2));
    let third = one_request(&mut sync, state(50, 1));
    assert!(![first, second].contains(&third));
    respond(&mut sync, third, state(50, 1), state(49, 1));
    assert!(drain(&mut sync).is_empty());

    // a refreshed vote moves nothing, but the next download starts
    vote_from(&mut sync, 1, state(50, 1));
    one_request(&mut sync, state(50, 1));
}

// no wait for the timeout
#[test]
fn a_voter_that_drops_the_state_from_its_recent_votes_fails_at_once() {
    let mut sync = behind();
    let first = one_request(&mut sync, state(50, 1));
    let depth = config().recent_votes as u64;
    for slot in 51..=50 + depth {
        vote_from(&mut sync, first, state(slot, 1));
    }
    let second = one_request(&mut sync, state(50, 1));
    assert_ne!(second, first);
}

#[test]
fn only_the_data_of_the_requested_state_is_applied() {
    let mut sync = behind();
    let asked = one_request(&mut sync, state(50, 1));
    let other = 3 - asked;
    // an answer for another state is dropped and fails no one
    respond(&mut sync, asked, state(51, 1), state(51, 1));
    assert!(drain(&mut sync).is_empty());
    // data that is not the state: the voter asked failed
    respond(&mut sync, asked, state(50, 1), state(50, 2));
    let outputs = drain(&mut sync);
    assert!(applied(&outputs).is_empty());
    assert_eq!(requests(&outputs), vec![(other, state(50, 1))]);
    // a wrong answer of a node not asked fails no one
    respond(&mut sync, 3, state(50, 1), state(50, 2));
    assert!(drain(&mut sync).is_empty());
    // a right answer of a node not asked is applied
    respond(&mut sync, 3, state(50, 1), state(50, 1));
    assert_eq!(applied(&drain(&mut sync)), vec![state(50, 1)]);
    // and only once
    respond(&mut sync, other, state(50, 1), state(50, 1));
    assert!(applied(&drain(&mut sync)).is_empty());
}

// The condition holds until the ledger reports the state, and still no
// second download starts. A higher floor then needs the next state.
#[test]
fn an_applied_state_holds_the_next_download_until_the_ledger_reports_it() {
    let mut sync = behind();
    executed(&mut sync, state(10, 9));
    let asked = one_request(&mut sync, state(50, 1));
    respond(&mut sync, asked, state(50, 1), state(50, 1));
    let outputs = drain(&mut sync);
    assert_eq!(applied(&outputs), vec![state(50, 1)]);
    assert!(requests(&outputs).is_empty());

    floor_at(&mut sync, 55);
    vote_from(&mut sync, 1, state(60, 1));
    vote_from(&mut sync, 2, state(60, 1));
    assert!(requests(&drain(&mut sync)).is_empty());
    executed(&mut sync, state(50, 1));
    one_request(&mut sync, state(60, 1));
}

// whether a download ends when the condition clears is open
#[test]
fn a_download_runs_on_when_the_condition_clears() {
    let mut sync = behind();
    let asked = one_request(&mut sync, state(50, 1));
    // the executed cap 47 covers the floor 45, not the state
    executed(&mut sync, state(46, 9));
    respond(&mut sync, asked, state(50, 1), state(50, 1));
    assert_eq!(applied(&drain(&mut sync)), vec![state(50, 1)]);
}

#[test]
fn a_download_ends_when_the_ledger_executed_its_state() {
    let mut sync = behind();
    let asked = one_request(&mut sync, state(50, 1));
    executed(&mut sync, state(50, 1));
    assert_eq!(sync.next_due(), Some(T0 + config().vote_refresh));
    respond(&mut sync, asked, state(50, 1), state(50, 1));
    assert!(applied(&drain(&mut sync)).is_empty());
}

#[test]
fn a_node_serves_the_states_of_its_recent_votes() {
    let mut sync = node(1);
    for slot in 0..3 {
        executed(&mut sync, state(slot, 1));
    }
    drain(&mut sync);
    let request = |state| StateSyncMessage::StateReq { state };
    receive(&mut sync, 0, request(state(1, 1)));
    let served = responses(&drain(&mut sync));
    assert_eq!(served, vec![(0, state(1, 1), state(1, 1))]);
    // another root, and a slot not executed
    receive(&mut sync, 0, request(state(1, 2)));
    receive(&mut sync, 0, request(state(5, 1)));
    assert!(responses(&drain(&mut sync)).is_empty());
    // the oldest leave the recent votes
    let depth = config().recent_votes as u64;
    for slot in 3..depth + 2 {
        executed(&mut sync, state(slot, 1));
    }
    receive(&mut sync, 0, request(state(1, 1)));
    assert!(responses(&drain(&mut sync)).is_empty());
    receive(&mut sync, 0, request(state(2, 1)));
    assert_eq!(responses(&drain(&mut sync)).len(), 1);
}

// Refreshed votes for two states are f+1 for neither: State Sync relies on
// Chain Sync to keep the chain moving until both execute a common state
#[test]
fn a_laggard_between_votes_for_two_states_syncs_at_their_next_common_one() {
    let mut ahead = [1, 2].map(|id| (id, node(id)));
    for (id, sync) in &mut ahead {
        for slot in 40..=39 + *id {
            executed(sync, state(slot, slot as u8));
        }
        drain(sync);
    }
    let mut lagging = node(0);
    executed(&mut lagging, state(2, 3));
    floor_at(&mut lagging, 38);
    drain(&mut lagging);
    let mut now = T0;
    for _ in 0..5 {
        now = now + config().vote_refresh;
        for (id, sync) in &mut ahead {
            sync.handle_due(now);
            let latest = state(39 + *id, 39 + *id as u8);
            assert_eq!(votes_sent(&drain(sync)), vec![latest]);
            vote_from(&mut lagging, *id, latest);
        }
    }
    assert!(requests(&drain(&mut lagging)).is_empty());

    // the chain moves: validator 1 executes slot 41 too
    vote_from(&mut lagging, 1, state(41, 41));
    let asked = one_request(&mut lagging, state(41, 41));
    respond(&mut lagging, asked, state(41, 41), state(41, 41));
    assert_eq!(applied(&drain(&mut lagging)), vec![state(41, 41)]);
}
