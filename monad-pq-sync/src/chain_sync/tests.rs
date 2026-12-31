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

use std::collections::BTreeMap;

use monad_pq_api::{
    Lanes, TimestampDelta,
    chain_sync::{BlockEntry, ChainCert, ChainHash},
    persist::PersistStore,
};
use monad_pq_test_util::{epoch_of, header};
use rand::SeedableRng as _;

use super::*;

const T0: Timestamp = Timestamp::from_millis(1_000);
const DELTA: TimestampDelta = TimestampDelta::from_millis(100);

fn config() -> ChainSyncConfig {
    ChainSyncConfig::new(DELTA)
}

fn rng_of(me: u64) -> ChaCha8Rng {
    ChaCha8Rng::seed_from_u64(me)
}

// node `me` of `n` equal validators
fn node_of(me: u64, n: u64, config: ChainSyncConfig) -> ChainSync {
    let mut sync = ChainSync::new(config, NodeId::dummy(me), ChainPrefix::GENESIS, rng_of(me));
    sync.handle(T0, ChainSyncInput::Epoch(epoch_of(n)));
    sync
}

fn node_with(me: u64, config: ChainSyncConfig) -> ChainSync {
    node_of(me, 4, config)
}

// node `me` of 4 equal validators
fn node(me: u64) -> ChainSync {
    node_with(me, config())
}

fn after_ms(millis: u64) -> Timestamp {
    T0 + TimestampDelta::from_millis(millis)
}

fn payload(slot: u64, lane: Lane) -> Bytes {
    Bytes::from(format!("{slot}/{lane:?}"))
}

fn scope(slot: u64, lane: u8) -> ProposalScope {
    ProposalScope::new(Slot(slot), Lane::new_unchecked(lane))
}

// the header of `payload(slot, lane)` by the lane's proposer
fn proposal_header(slot: u64, lane: Lane) -> SignedProposalHeader {
    let scope = ProposalScope::new(Slot(slot), lane);
    header(&epoch_of(4), scope, &payload(slot, lane))
}

// every third slot is empty; others include lane 0, slot 1 mod 3 both lanes
fn metablock(slot: u64) -> Metablock {
    let lane = |l: u8| Entry::Included(proposal_header(slot, Lane::new_unchecked(l)).pid());
    let entries = match slot % 3 {
        0 => vec![Entry::Excluded, Entry::Excluded],
        1 => vec![lane(0), lane(1)],
        _ => vec![lane(0), Entry::Excluded],
    };
    Lanes::from_vec(entries).unwrap()
}

fn prefix_to(cap: u64) -> ChainPrefix {
    let slots = 0..cap;
    slots.fold(ChainPrefix::GENESIS, |prefix, slot| {
        prefix.extend(&metablock(slot))
    })
}

fn chain_vote(cap: u64, held_from: u64) -> ChainVote {
    ChainVote {
        prefix: prefix_to(cap),
        held_from: Slot(held_from),
    }
}

fn commit(sync: &mut ChainSync, slot: u64) {
    sync.handle(T0, ChainSyncInput::Commit(Slot(slot), metablock(slot)));
}

fn resolve(sync: &mut ChainSync, slot: u64) {
    for (lane, entry) in metablock(slot).indexed_iter() {
        if entry.is_included() {
            let scope = ProposalScope::new(Slot(slot), lane);
            let header = proposal_header(slot, lane);
            let input = ChainSyncInput::Resolved(scope, header, payload(slot, lane));
            sync.handle(T0, input);
        }
    }
}

// a node whose log holds slots 0..cap
fn holder(me: u64, cap: u64) -> ChainSync {
    let mut sync = node(me);
    for slot in 0..cap {
        commit(&mut sync, slot);
        resolve(&mut sync, slot);
    }
    drain(&mut sync);
    sync
}

fn receive_at(sync: &mut ChainSync, now: Timestamp, from: u64, message: ChainSyncMessage) {
    let inbound = Inbound {
        sender: NodeId::dummy(from),
        message,
    };
    sync.handle(now, ChainSyncInput::Received(inbound));
}

fn receive(sync: &mut ChainSync, from: u64, message: ChainSyncMessage) {
    receive_at(sync, T0, from, message);
}

fn vote_from(sync: &mut ChainSync, from: u64, vote: ChainVote) {
    receive(sync, from, ChainSyncMessage::Vote(vote));
}

fn drain(sync: &mut ChainSync) -> Vec<ChainSyncOutput> {
    std::iter::from_fn(|| sync.poll()).collect()
}

fn entries(outputs: &[ChainSyncOutput]) -> Vec<BlockEntry> {
    let mut entries = Vec::new();
    for output in outputs {
        if let ChainSyncOutput::BlockEntry(entry) = output {
            entries.push(entry.clone());
        }
    }
    entries
}

fn slots(outputs: &[ChainSyncOutput]) -> Vec<u64> {
    entries(outputs)
        .iter()
        .map(|entry| entry.slot.get())
        .collect()
}

fn floors(outputs: &[ChainSyncOutput]) -> Vec<u64> {
    let mut floors = Vec::new();
    for output in outputs {
        if let ChainSyncOutput::BlockFloor(floor) = output {
            floors.push(floor.get());
        }
    }
    floors
}

fn caps_agreed(outputs: &[ChainSyncOutput]) -> Vec<u64> {
    let mut caps = Vec::new();
    for output in outputs {
        if let ChainSyncOutput::Lifecycle(SlotLifecycle::CapAgreed { cap }) = output {
            caps.push(cap.get());
        }
    }
    caps
}

// every message sent, with its recipients
fn sent(outputs: &[ChainSyncOutput]) -> Vec<(Recipients, ChainSyncMessage)> {
    let mut sent = Vec::new();
    for output in outputs {
        if let ChainSyncOutput::Send(Outbound { to, message, .. }) = output {
            sent.push((to.clone(), message.clone()));
        }
    }
    sent
}

fn votes_sent(outputs: &[ChainSyncOutput]) -> Vec<ChainVote> {
    let mut votes = Vec::new();
    for (_, message) in sent(outputs) {
        if let ChainSyncMessage::Vote(vote) = message {
            votes.push(vote);
        }
    }
    votes
}

// (recipient, range) of each metablock request
fn metablock_requests(outputs: &[ChainSyncOutput]) -> Vec<(u64, Range<u64>)> {
    let mut requests = Vec::new();
    for (to, message) in sent(outputs) {
        let (Recipients::Node(to), ChainSyncMessage::MetablockReq { slots }) = (to, message) else {
            continue;
        };
        requests.push((u64::from(to), slots.start.get()..slots.end.get()));
    }
    requests
}

// (recipient, scope) of each proposal request
fn proposal_requests(outputs: &[ChainSyncOutput]) -> Vec<(u64, ProposalScope)> {
    let mut requests = Vec::new();
    for (to, message) in sent(outputs) {
        let (Recipients::Node(to), ChainSyncMessage::ProposalReq { scope, .. }) = (to, message)
        else {
            continue;
        };
        requests.push((u64::from(to), scope));
    }
    requests
}

fn expected_entry(slot: u64) -> BlockEntry {
    let metablock = metablock(slot);
    let proposals = metablock
        .clone()
        .map_indexed(|lane, entry| entry.pid().map(|_| payload(slot, lane)));
    BlockEntry {
        slot: Slot(slot),
        entries: metablock,
        proposals,
        chain_hash: prefix_to(slot + 1).hash,
    }
}

fn metablock_response(prior: u64, end: u64) -> ChainSyncMessage {
    ChainSyncMessage::MetablockResp {
        prior: prefix_to(prior),
        metablocks: (prior..end).map(metablock).collect(),
    }
}

fn proposal_response(slot: u64, lane: u8) -> ChainSyncMessage {
    let lane = Lane::new_unchecked(lane);
    ChainSyncMessage::ProposalResp {
        scope: ProposalScope::new(Slot(slot), lane),
        header: proposal_header(slot, lane),
        bytes: payload(slot, lane),
    }
}

// node 0, at genesis, told by validators 1 and 2 that they hold 0..cap
fn behind(cap: u64) -> ChainSync {
    let mut sync = node(0);
    vote_from(&mut sync, 1, chain_vote(cap, 0));
    vote_from(&mut sync, 2, chain_vote(cap, 0));
    sync
}

#[test]
fn a_node_starts_with_a_floor_at_its_start() {
    let mut fresh = ChainSync::new(config(), NodeId::dummy(0), ChainPrefix::GENESIS, rng_of(0));
    assert_eq!(floors(&drain(&mut fresh)), vec![0]);
    let start = prefix_to(5);
    let mut late = ChainSync::new(config(), NodeId::dummy(0), start, rng_of(0));
    assert_eq!(floors(&drain(&mut late)), vec![5]);
    late.handle(T0, ChainSyncInput::Epoch(epoch_of(4)));
    assert_eq!(votes_sent(&drain(&mut late)), vec![chain_vote(5, 5)]);
}

#[test]
fn entries_are_emitted_in_slot_order_with_the_bytes_of_each_included_lane() {
    let mut sync = node(0);
    drain(&mut sync);
    // slot 2 committed and resolved first, slot 1 resolved before its commit
    commit(&mut sync, 2);
    resolve(&mut sync, 2);
    resolve(&mut sync, 1);
    assert!(entries(&drain(&mut sync)).is_empty());
    // slot 0 is empty: its metablock is enough
    commit(&mut sync, 0);
    assert_eq!(entries(&drain(&mut sync)), vec![expected_entry(0)]);
    commit(&mut sync, 1);
    let outputs = drain(&mut sync);
    assert_eq!(
        entries(&outputs),
        vec![expected_entry(1), expected_entry(2)]
    );
    // one vote per handled input: the log end moved to 3 here
    assert_eq!(votes_sent(&outputs), vec![chain_vote(3, 0)]);
    // a commit before DA resolved its lanes waits for them
    commit(&mut sync, 4);
    commit(&mut sync, 3);
    assert_eq!(slots(&drain(&mut sync)), vec![3]);
    resolve(&mut sync, 4);
    assert_eq!(entries(&drain(&mut sync)), vec![expected_entry(4)]);
    // a second commit of a slot changes nothing
    commit(&mut sync, 4);
    assert!(drain(&mut sync).is_empty());
}

// The log goes to the store. A restart recovers it through the binary's RLP,
// emits it again and votes its end once it has the Epoch.
#[test]
fn a_restart_recovers_the_stored_log_and_votes_its_end() {
    let mut sync = holder(0, 4);
    let mut store = PersistStore::default();
    for command in sync.poll_persists() {
        store.apply(command);
    }
    let mut restarted = ChainSync::new(config(), NodeId::dummy(0), ChainPrefix::GENESIS, rng_of(0));
    for (slot, record) in store.entries() {
        let bytes = alloy_rlp::encode(record);
        let record = alloy_rlp::decode_exact::<LogRecord>(&bytes).expect("a stored record");
        restarted.recover(*slot, record);
    }
    restarted.recovered(T0);
    let outputs = drain(&mut restarted);
    assert_eq!(floors(&outputs), vec![0]);
    let held = |slot: u64| sync.log.get(Slot(slot)).expect("held").block_entry();
    let stored: Vec<BlockEntry> = (0..4).map(held).collect();
    assert_eq!(entries(&outputs), stored);
    restarted.handle(T0, ChainSyncInput::Epoch(epoch_of(4)));
    assert_eq!(votes_sent(&drain(&mut restarted)), vec![chain_vote(4, 0)]);
}

// slot 1 includes both lanes: its stored proposals do not fit a metablock
// that excludes them
#[test]
fn a_stored_record_whose_proposals_do_not_fit_its_metablock_is_refused() {
    let mut sync = holder(0, 2);
    let commands = sync.poll_persists();
    let Some(PersistCommand::Persist(_, mut record)) = commands.into_iter().nth(1) else {
        panic!("the record of slot 1");
    };
    let entry = record.entry.as_mut().expect("an entry");
    entry.metablock = metablock(0);
    let bytes = alloy_rlp::encode(&record);
    assert!(alloy_rlp::decode_exact::<LogRecord>(&bytes).is_err());
}

#[test]
fn the_own_vote_goes_to_the_other_validators_and_is_refreshed() {
    let mut sync = node(0);
    let outputs = drain(&mut sync);
    let votes = sent(&outputs);
    assert_eq!(votes.len(), 1);
    let (Recipients::Validators(_, to), ChainSyncMessage::Vote(vote)) = &votes[0] else {
        panic!("a vote to the validators: {votes:?}");
    };
    assert_eq!(*vote, chain_vote(0, 0));
    let to: Vec<usize> = to.iter().map(|index| index.get()).collect();
    assert_eq!(to, vec![1, 2, 3]);

    let due = sync.next_due().expect("a refresh");
    assert_eq!(due, T0 + config().vote_refresh);
    sync.handle_due(due);
    assert_eq!(votes_sent(&drain(&mut sync)), vec![chain_vote(0, 0)]);
}

#[test]
fn the_agreed_head_and_cap_agreed_come_from_recent_votes() {
    let mut sync = node(0);
    // node 1 alone is a quarter of the stake: no agreed head
    vote_from(&mut sync, 1, chain_vote(6, 0));
    assert!(metablock_requests(&drain(&mut sync)).is_empty());
    // a vote at the same cap on another chain is not the same prefix
    let forked = ChainVote {
        prefix: ChainPrefix {
            cap: Slot(6),
            hash: ChainHash([9; 32]),
        },
        held_from: Slot(0),
    };
    vote_from(&mut sync, 2, forked);
    assert!(metablock_requests(&drain(&mut sync)).is_empty());
    // validators 1 and 2 voted prefix 6 among their recent votes
    vote_from(&mut sync, 2, chain_vote(6, 0));
    vote_from(&mut sync, 2, chain_vote(7, 0));
    let requests = metablock_requests(&drain(&mut sync));
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].1, 0..6);

    // latest caps 0 (own), 6 and 7: two thirds reach no cap past 0
    vote_from(&mut sync, 3, chain_vote(3, 0));
    assert_eq!(caps_agreed(&drain(&mut sync)), vec![3]);
    vote_from(&mut sync, 3, chain_vote(9, 0));
    assert_eq!(caps_agreed(&drain(&mut sync)), vec![6]);
    // a lower vote does not take the cap back
    vote_from(&mut sync, 3, chain_vote(1, 0));
    assert!(caps_agreed(&drain(&mut sync)).is_empty());
    // a non-validator does not count
    vote_from(&mut sync, 7, chain_vote(9, 0));
    assert!(caps_agreed(&drain(&mut sync)).is_empty());
}

#[test]
fn a_slot_is_pulled_only_once_it_is_overdue() {
    let mut sync = node(0);
    let deadline = after_ms(100);
    let opened = SlotLifecycle::Opened {
        slot: Slot(0),
        deadline,
    };
    sync.handle(T0, ChainSyncInput::Lifecycle(opened));
    vote_from(&mut sync, 1, chain_vote(3, 0));
    vote_from(&mut sync, 2, chain_vote(3, 0));
    assert!(metablock_requests(&drain(&mut sync)).is_empty());

    // 100 ms to the deadline, then pull_after
    sync.handle_due(after_ms(1_099));
    assert!(metablock_requests(&drain(&mut sync)).is_empty());
    sync.handle_due(after_ms(1_100));
    let requests = metablock_requests(&drain(&mut sync));
    assert_eq!(
        requests.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
        vec![0..3]
    );
}

#[test]
fn pulled_metablocks_and_proposals_become_block_entries() {
    let mut sync = behind(3);
    let requests = metablock_requests(&drain(&mut sync));
    let [(asked, _)] = requests[..] else {
        panic!("one request: {requests:?}");
    };
    receive(&mut sync, asked, metablock_response(0, 3));
    let outputs = drain(&mut sync);
    // slot 0 is empty; a pulled slot's proposals are overdue at once
    assert_eq!(slots(&outputs), vec![0]);
    let mut scopes: Vec<ProposalScope> = proposal_requests(&outputs)
        .into_iter()
        .map(|(_, scope)| scope)
        .collect();
    scopes.sort_by_key(|scope| (scope.slot, scope.lane));
    assert_eq!(scopes, vec![scope(1, 0), scope(1, 1), scope(2, 0)]);

    for (slot, lane) in [(1, 0), (1, 1), (2, 0)] {
        receive(&mut sync, 1, proposal_response(slot, lane));
    }
    let outputs = drain(&mut sync);
    assert_eq!(
        entries(&outputs),
        vec![expected_entry(1), expected_entry(2)]
    );
    assert_eq!(votes_sent(&outputs).last(), Some(&chain_vote(3, 0)));
}

// the asked holder failed: the next request goes to the other holder
fn next_holder(sync: &mut ChainSync, asked: u64) -> u64 {
    let requests = metablock_requests(&drain(sync));
    let [(next, ref range)] = requests[..] else {
        panic!("one new request: {requests:?}");
    };
    assert_eq!(*range, 0..4);
    assert_ne!(next, asked);
    next
}

fn asked_holder(sync: &mut ChainSync) -> u64 {
    let requests = metablock_requests(&drain(sync));
    let [(asked, _)] = requests[..] else {
        panic!("one request: {requests:?}");
    };
    asked
}

#[test]
fn a_metablock_response_with_a_wrong_prior_fails_its_sender() {
    let mut sync = behind(4);
    let asked = asked_holder(&mut sync);
    receive(&mut sync, asked, metablock_response(1, 4));
    next_holder(&mut sync, asked);
    assert!(sync.pending.is_empty());
}

#[test]
fn a_metablock_response_that_does_not_fold_to_the_head_fails_its_sender() {
    let mut sync = behind(4);
    let asked = asked_holder(&mut sync);
    let mut metablocks: Vec<Metablock> = (0..4).map(metablock).collect();
    metablocks.swap(1, 2);
    let forged = ChainSyncMessage::MetablockResp {
        prior: ChainPrefix::GENESIS,
        metablocks,
    };
    receive(&mut sync, asked, forged);
    next_holder(&mut sync, asked);
    // short of the head
    receive(&mut sync, asked, metablock_response(0, 3));
    assert!(sync.pending.is_empty());
}

#[test]
fn a_request_without_an_answer_fails_after_the_timeout() {
    let mut sync = behind(4);
    let asked = asked_holder(&mut sync);
    let timeout = T0 + config().request_timeout;
    sync.handle_due(timeout);
    let other = next_holder(&mut sync, asked);
    // every holder failed: the pull ends, and the next one starts afresh
    let second_timeout = timeout + config().request_timeout;
    sync.handle_due(second_timeout);
    assert!(metablock_requests(&drain(&mut sync)).is_empty());
    assert!(sync.metablock_pull.is_none());
    sync.handle_due(second_timeout);
    let requests = metablock_requests(&drain(&mut sync));
    assert_eq!(requests.len(), 1);
    assert!([asked, other].contains(&requests[0].0));
    // the late answer of the first holder still counts
    receive(&mut sync, asked, metablock_response(0, 4));
    assert_eq!(sync.pending.len(), 3);
}

// the asked holder trims slot 0: the request fails before its timeout
#[test]
fn a_metablock_request_fails_when_the_asked_validator_no_longer_holds_its_start() {
    let mut sync = behind(4);
    let asked = asked_holder(&mut sync);
    vote_from(&mut sync, asked, chain_vote(4, 1));
    next_holder(&mut sync, asked);
}

// the head moves to 6 between the first ask and the second
#[test]
fn a_late_answer_to_the_first_ask_of_a_pull_is_accepted_after_the_head_moved() {
    let mut sync = behind(4);
    let asked = asked_holder(&mut sync);
    vote_from(&mut sync, 1, chain_vote(6, 0));
    vote_from(&mut sync, 2, chain_vote(6, 0));
    assert!(metablock_requests(&drain(&mut sync)).is_empty());
    sync.handle_due(T0 + config().request_timeout);
    next_holder(&mut sync, asked);
    receive(&mut sync, asked, metablock_response(0, 4));
    assert_eq!(
        sync.pending.keys().copied().collect::<Vec<_>>(),
        vec![Slot(1), Slot(2), Slot(3)]
    );
    // next reached the head of the pull: a new pull goes to the agreed head
    let requests = metablock_requests(&drain(&mut sync));
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].1, 4..6);
}

#[test]
fn a_moving_next_does_not_send_a_second_request() {
    let mut sync = behind(6);
    let asked = asked_holder(&mut sync);
    // Cadence commits slots 0 and 1 while the pull is open
    commit(&mut sync, 0);
    commit(&mut sync, 1);
    let outputs = drain(&mut sync);
    assert_eq!(slots(&outputs), vec![0]);
    assert!(metablock_requests(&outputs).is_empty());
    // the answer starts below next: its slots below next are skipped
    receive(&mut sync, asked, metablock_response(0, 6));
    assert!(metablock_requests(&drain(&mut sync)).is_empty());
    assert!(sync.metablock_pull.is_none());
    assert_eq!(
        sync.pending.keys().copied().collect::<Vec<_>>(),
        (1..6).map(Slot).collect::<Vec<_>>()
    );
}

// node 0 holds the metablocks 0..3, and asked for proposal (2, lane 0)
fn asking_for_a_proposal() -> (ChainSync, u64) {
    let mut sync = behind(3);
    let asked = asked_holder(&mut sync);
    receive(&mut sync, asked, metablock_response(0, 3));
    for (slot, lane) in [(1, 0), (1, 1)] {
        receive(&mut sync, 1, proposal_response(slot, lane));
    }
    let outputs = drain(&mut sync);
    let requests = proposal_requests(&outputs);
    let Some((asked, _)) = requests.iter().find(|(_, s)| *s == scope(2, 0)) else {
        panic!("a request for (2, 0): {requests:?}");
    };
    (sync, *asked)
}

fn proposal_retries(sync: &mut ChainSync) -> Vec<u64> {
    let requests = proposal_requests(&drain(sync));
    requests.into_iter().map(|(to, _)| to).collect()
}

#[test]
fn a_proposal_response_with_another_header_fails_its_sender() {
    let (mut sync, asked) = asking_for_a_proposal();
    let ChainSyncMessage::ProposalResp { header, .. } = proposal_response(5, 0) else {
        unreachable!()
    };
    let forged = ChainSyncMessage::ProposalResp {
        scope: scope(2, 0),
        header,
        bytes: payload(5, Lane::new_unchecked(0)),
    };
    receive(&mut sync, asked, forged);
    let retries = proposal_retries(&mut sync);
    assert_eq!(retries.len(), 1);
    assert_ne!(retries[0], asked);
}

// the asked holder trims slot 2: the request fails before its timeout
#[test]
fn a_proposal_request_fails_when_the_asked_validator_no_longer_holds_its_slot() {
    let (mut sync, asked) = asking_for_a_proposal();
    vote_from(&mut sync, asked, chain_vote(3, 3));
    let retries = proposal_retries(&mut sync);
    assert_eq!(retries.len(), 1);
    assert_ne!(retries[0], asked);
}

#[test]
fn a_proposal_response_whose_bytes_do_not_re_encode_fails_its_sender() {
    let (mut sync, asked) = asking_for_a_proposal();
    let forged = ChainSyncMessage::ProposalResp {
        scope: scope(2, 0),
        header: proposal_header(2, Lane::new_unchecked(0)),
        bytes: Bytes::from_static(b"other bytes"),
    };
    receive(&mut sync, asked, forged);
    let retries = proposal_retries(&mut sync);
    assert_eq!(retries.len(), 1);
    assert_ne!(retries[0], asked);
    assert!(slots(&drain(&mut sync)).is_empty());
}

#[test]
fn an_unasked_response_counts_only_if_it_is_valid_and_needed() {
    let (mut sync, asked) = asking_for_a_proposal();
    let unasked = (1..3).find(|node| *node != asked).unwrap();
    // not needed: slot 1 is in the log already
    receive(&mut sync, unasked, proposal_response(1, 0));
    assert!(drain(&mut sync).is_empty());
    // invalid from a node not asked: dropped, no retry
    let forged = ChainSyncMessage::ProposalResp {
        scope: scope(2, 0),
        header: proposal_header(2, Lane::new_unchecked(0)),
        bytes: Bytes::from_static(b"other bytes"),
    };
    receive(&mut sync, unasked, forged);
    assert!(proposal_retries(&mut sync).is_empty());
    receive(&mut sync, unasked, proposal_response(2, 0));
    assert_eq!(slots(&drain(&mut sync)), vec![2]);
    // an unasked metablock response that folds to the agreed head
    vote_from(&mut sync, 1, chain_vote(5, 0));
    vote_from(&mut sync, 2, chain_vote(5, 0));
    drain(&mut sync);
    receive(&mut sync, 3, metablock_response(3, 5));
    assert_eq!(slots(&drain(&mut sync)), vec![3]);
    assert_eq!(
        sync.pending.keys().copied().collect::<Vec<_>>(),
        vec![Slot(4)]
    );
}

#[test]
fn a_log_end_without_a_holder_restarts_the_log_at_once() {
    // validators 1 and 2 hold from 10: with the node, three of four do not
    // hold slot 0, and no pull can open
    let mut sync = node(0);
    vote_from(&mut sync, 1, chain_vote(20, 10));
    assert_eq!(floors(&drain(&mut sync)), vec![0]);
    vote_from(&mut sync, 2, chain_vote(20, 10));
    let outputs = drain(&mut sync);
    assert!(metablock_requests(&outputs).is_empty());
    assert_eq!(floors(&outputs), vec![20]);
    assert_eq!(votes_sent(&outputs), vec![chain_vote(20, 20)]);
    // the log goes on from the head
    commit(&mut sync, 20);
    resolve(&mut sync, 20);
    assert_eq!(slots(&drain(&mut sync)), vec![20]);
    // a late commit below the floor is ignored
    commit(&mut sync, 3);
    assert!(drain(&mut sync).is_empty());
}

// a holder that claims slot 0 and never answers: validator 1, possibly faulty
#[test]
fn a_holder_that_does_not_answer_delays_the_restart_by_one_request_timeout() {
    let mut sync = node(0);
    vote_from(&mut sync, 1, chain_vote(20, 0));
    vote_from(&mut sync, 2, chain_vote(20, 10));
    vote_from(&mut sync, 3, chain_vote(20, 10));
    let outputs = drain(&mut sync);
    assert_eq!(floors(&outputs), vec![0]);
    assert_eq!(metablock_requests(&outputs), vec![(1, 0..20)]);
    let timeout = T0 + config().request_timeout;
    sync.handle_due(timeout.saturating_sub_delta(TimestampDelta::from_millis(1)));
    assert!(floors(&drain(&mut sync)).is_empty());
    sync.handle_due(timeout);
    let outputs = drain(&mut sync);
    assert!(metablock_requests(&outputs).is_empty());
    assert_eq!(floors(&outputs), vec![20]);
}

// The holders' votes for 15 arrive after their votes for 20.
#[test]
fn a_vote_that_arrives_after_a_higher_one_does_not_end_the_pull() {
    let mut sync = node(0);
    for from in [1, 2] {
        vote_from(&mut sync, from, chain_vote(20, 0));
    }
    let requests = metablock_requests(&drain(&mut sync));
    let [(asked, ref range)] = requests[..] else {
        panic!("one request: {requests:?}");
    };
    assert_eq!(*range, 0..20);
    for from in [1, 2] {
        vote_from(&mut sync, from, chain_vote(15, 0));
    }
    sync.handle_due(after_ms(1));
    let requests = metablock_requests(&drain(&mut sync));
    assert!(requests.is_empty(), "{requests:?}");
    assert!([1, 2].contains(&asked));
}

// held_from belongs to the latest vote, and at one prefix it only rises
#[test]
fn a_late_vote_does_not_lower_held_from() {
    let mut sync = node(0);
    vote_from(&mut sync, 1, chain_vote(20, 10));
    vote_from(&mut sync, 1, chain_vote(20, 0));
    vote_from(&mut sync, 1, chain_vote(15, 0));
    let slot_5 = Slot(5)..Slot(6);
    assert!(!sync.votes.holds(&NodeId::dummy(1), &slot_5));
    assert!(sync.votes.holds(&NodeId::dummy(1), &(Slot(10)..Slot(20))));
}

// A cert names the head 5, and validators 2 and 3 are behind: with the node,
// three of four do not hold slot 0, but validator 1 serves it.
#[test]
fn a_holder_of_the_log_end_that_answers_prevents_a_restart() {
    let mut sync = node(0);
    vote_from(&mut sync, 1, chain_vote(5, 0));
    let cert = ChainCert {
        prefix: prefix_to(5),
    };
    sync.handle(T0, ChainSyncInput::Cert(cert));
    vote_from(&mut sync, 2, chain_vote(0, 0));
    vote_from(&mut sync, 3, chain_vote(0, 0));
    let outputs = drain(&mut sync);
    assert_eq!(floors(&outputs), vec![0]);
    assert_eq!(metablock_requests(&outputs), vec![(1, 0..5)]);
    receive(&mut sync, 1, metablock_response(0, 5));
    let outputs = drain(&mut sync);
    assert!(floors(&outputs).is_empty());
    assert_eq!(slots(&outputs), vec![0]);
    assert_eq!(
        sync.pending.keys().copied().collect::<Vec<_>>(),
        (1..5).map(Slot).collect::<Vec<_>>()
    );
}

// node 0 of 7: a restart needs 5 known non-holders, the node itself among them
#[test]
fn a_node_that_heard_part_of_the_stake_does_not_restart() {
    let mut sync = node_of(0, 7, config());
    for from in 1..4 {
        vote_from(&mut sync, from, chain_vote(20, 10));
    }
    let outputs = drain(&mut sync);
    assert_eq!(floors(&outputs), vec![0]);
    assert!(metablock_requests(&outputs).is_empty());
    vote_from(&mut sync, 4, chain_vote(20, 10));
    assert_eq!(floors(&drain(&mut sync)), vec![20]);
}

// three of 7 hold slot 0 up to 15 only, three hold 10 up to the head 20
#[test]
fn holders_below_the_head_block_a_restart_and_are_pulled_from() {
    let mut sync = node_of(0, 7, config());
    for from in 1..4 {
        vote_from(&mut sync, from, chain_vote(15, 0));
    }
    for from in 4..7 {
        vote_from(&mut sync, from, chain_vote(20, 10));
    }
    let outputs = drain(&mut sync);
    assert_eq!(floors(&outputs), vec![0]);
    let requests = metablock_requests(&outputs);
    let [(to, ref range)] = requests[..] else {
        panic!("one request: {requests:?}");
    };
    assert!((1..4).contains(&to));
    assert_eq!(*range, 0..15);
}

// A cert names the head 21, and faulty validator 6 claims 21 from 21: five
// holders serve every slot up to 20, and none of them reaches the head.
#[test]
fn a_head_that_no_holder_of_the_log_end_reaches_does_not_restart_the_log() {
    let mut sync = node_of(0, 7, config());
    let deadline = after_ms(100);
    let opened = SlotLifecycle::Opened {
        slot: Slot(0),
        deadline,
    };
    sync.handle(T0, ChainSyncInput::Lifecycle(opened));
    let cert = ChainCert {
        prefix: prefix_to(21),
    };
    sync.handle(T0, ChainSyncInput::Cert(cert));
    vote_from(&mut sync, 6, chain_vote(21, 21));
    for from in 1..6 {
        vote_from(&mut sync, from, chain_vote(20, 0));
    }
    drain(&mut sync);
    sync.handle_due(deadline + config().pull_after);
    let outputs = drain(&mut sync);
    assert!(floors(&outputs).is_empty());
    let requests = metablock_requests(&outputs);
    let [(to, ref range)] = requests[..] else {
        panic!("one request: {requests:?}");
    };
    assert!((1..6).contains(&to));
    assert_eq!(*range, 0..20);
}

// Holders of slot 0 reach 12, 11 and 10, but only 11 is agreed below the
// head 20 of the others, who hold from 15.
#[test]
fn a_pull_targets_the_highest_agreed_prefix_that_a_holder_reaches() {
    let mut sync = node_of(0, 7, config());
    let deadline = after_ms(100);
    let opened = SlotLifecycle::Opened {
        slot: Slot(0),
        deadline,
    };
    sync.handle(T0, ChainSyncInput::Lifecycle(opened));
    for from in 4..7 {
        vote_from(&mut sync, from, chain_vote(10, 0));
        vote_from(&mut sync, from, chain_vote(11, 0));
        vote_from(&mut sync, from, chain_vote(20, 15));
    }
    vote_from(&mut sync, 1, chain_vote(12, 0));
    vote_from(&mut sync, 2, chain_vote(11, 0));
    vote_from(&mut sync, 3, chain_vote(10, 0));
    drain(&mut sync);
    sync.handle_due(deadline + config().pull_after);
    let outputs = drain(&mut sync);
    assert!(floors(&outputs).is_empty());
    let requests = metablock_requests(&outputs);
    let [(to, ref range)] = requests[..] else {
        panic!("one request: {requests:?}");
    };
    assert!([1, 2].contains(&to));
    assert_eq!(*range, 0..11);
}

// slot 1 is committed, its proposals never come, and the others hold from 2
#[test]
fn a_pending_log_end_that_no_validator_holds_restarts_the_log() {
    let mut sync = node(0);
    let deadline = after_ms(100);
    let opened = SlotLifecycle::Opened {
        slot: Slot(1),
        deadline,
    };
    sync.handle(T0, ChainSyncInput::Lifecycle(opened));
    for slot in 0..5 {
        commit(&mut sync, slot);
    }
    resolve(&mut sync, 2);
    resolve(&mut sync, 4);
    for from in 1..4 {
        vote_from(&mut sync, from, chain_vote(5, 2));
    }
    let outputs = drain(&mut sync);
    assert_eq!(slots(&outputs), vec![0]);
    assert_eq!(floors(&outputs), vec![0]);
    sync.handle_due(deadline + config().pull_after);
    let outputs = drain(&mut sync);
    assert!(proposal_requests(&outputs).is_empty());
    assert_eq!(floors(&outputs), vec![5]);
    assert!(sync.pending.is_empty());
}

#[test]
fn a_log_that_more_than_a_third_may_hold_is_pulled_from_one_holder() {
    let mut sync = node(0);
    vote_from(&mut sync, 1, chain_vote(20, 0));
    vote_from(&mut sync, 2, chain_vote(20, 10));
    // validator 2 does not hold slot 0, validator 3 has not voted
    let outputs = drain(&mut sync);
    assert_eq!(floors(&outputs), vec![0]);
    assert_eq!(metablock_requests(&outputs), vec![(1, 0..20)]);
    // a second holder: the open request stays the only one
    vote_from(&mut sync, 3, chain_vote(20, 0));
    let outputs = drain(&mut sync);
    assert!(floors(&outputs).is_empty());
    assert!(metablock_requests(&outputs).is_empty());
}

#[test]
fn a_holder_serves_only_what_its_log_holds() {
    let mut sync = holder(1, 6);
    let serves = |sync: &mut ChainSync, message| {
        receive(sync, 0, message);
        sent(&drain(sync))
            .into_iter()
            .map(|(_, message)| message)
            .collect::<Vec<_>>()
    };
    let request = |start: u64, end: u64| ChainSyncMessage::MetablockReq {
        slots: Slot(start)..Slot(end),
    };
    assert_eq!(
        serves(&mut sync, request(2, 5)),
        vec![metablock_response(2, 5)]
    );
    assert_eq!(
        serves(&mut sync, request(0, 6)),
        vec![metablock_response(0, 6)]
    );
    assert!(serves(&mut sync, request(2, 7)).is_empty());
    assert!(serves(&mut sync, request(4, 4)).is_empty());

    let proposal = |slot: u64, lane: u8| ChainSyncMessage::ProposalReq {
        scope: scope(slot, lane),
        pid: proposal_header(slot, Lane::new_unchecked(lane)).pid(),
    };
    assert_eq!(
        serves(&mut sync, proposal(4, 1)),
        vec![proposal_response(4, 1)]
    );
    // lane 1 of slot 5 is excluded, slot 6 is not in the log
    assert!(serves(&mut sync, proposal(5, 1)).is_empty());
    assert!(serves(&mut sync, proposal(6, 0)).is_empty());
    let wrong_pid = ChainSyncMessage::ProposalReq {
        scope: scope(4, 0),
        pid: proposal_header(4, Lane::new_unchecked(1)).pid(),
    };
    assert!(serves(&mut sync, wrong_pid).is_empty());

    // below the floor: nothing
    let exec_agreed = SlotLifecycle::ExecAgreed { cap: Slot(3) };
    let config = ChainSyncConfig {
        keep: 2,
        ..config()
    };
    let mut trimmed = node_with(1, config);
    for slot in 0..6 {
        commit(&mut trimmed, slot);
        resolve(&mut trimmed, slot);
    }
    trimmed.handle(T0, ChainSyncInput::Lifecycle(exec_agreed));
    drain(&mut trimmed);
    assert!(serves(&mut trimmed, request(2, 5)).is_empty());
    assert!(serves(&mut trimmed, proposal(2, 0)).is_empty());
    assert_eq!(
        serves(&mut trimmed, request(3, 5)),
        vec![metablock_response(3, 5)]
    );
}

#[test]
fn the_log_is_trimmed_below_keep_and_exec_agreed() {
    let config = ChainSyncConfig {
        keep: 4,
        ..config()
    };
    let mut sync = node_with(0, config);
    for slot in 0..10 {
        commit(&mut sync, slot);
        resolve(&mut sync, slot);
    }
    // no ExecAgreed yet: everything stays
    assert_eq!(floors(&drain(&mut sync)), vec![0]);
    let exec_agreed = |cap| ChainSyncInput::Lifecycle(SlotLifecycle::ExecAgreed { cap: Slot(cap) });
    sync.handle(T0, exec_agreed(3));
    let outputs = drain(&mut sync);
    assert_eq!(floors(&outputs), vec![3]);
    assert_eq!(votes_sent(&outputs), vec![chain_vote(10, 3)]);
    // log end 10 - keep 4 bounds it now
    sync.handle(T0, exec_agreed(9));
    assert_eq!(floors(&drain(&mut sync)), vec![6]);
    commit(&mut sync, 10);
    resolve(&mut sync, 10);
    assert_eq!(floors(&drain(&mut sync)), vec![7]);
}

#[test]
fn a_slot_proposal_from_a_peer_is_pulled_once_overdue() {
    let mut sync = node(0);
    let deadline = after_ms(100);
    for slot in 0..2 {
        let opened = SlotLifecycle::Opened {
            slot: Slot(slot),
            deadline,
        };
        sync.handle(T0, ChainSyncInput::Lifecycle(opened));
    }
    vote_from(&mut sync, 1, chain_vote(2, 0));
    vote_from(&mut sync, 2, chain_vote(2, 0));
    commit(&mut sync, 0);
    commit(&mut sync, 1);
    assert!(proposal_requests(&drain(&mut sync)).is_empty());
    sync.handle_due(deadline + config().pull_after);
    let requests = proposal_requests(&drain(&mut sync));
    let mut scopes: Vec<ProposalScope> = requests.iter().map(|(_, scope)| *scope).collect();
    scopes.sort_by_key(|scope| (scope.slot, scope.lane));
    assert_eq!(scopes, vec![scope(1, 0), scope(1, 1)]);
    // DA resolves it after all
    resolve(&mut sync, 1);
    assert_eq!(slots(&drain(&mut sync)), vec![1]);
}

// a mini network of chain syncs that delivers every message at once
struct Net {
    now: Timestamp,
    nodes: BTreeMap<u64, ChainSync>,
    outputs: BTreeMap<u64, Vec<ChainSyncOutput>>,
}

impl Net {
    fn settle(&mut self) {
        loop {
            let mut queue = Vec::new();
            for (id, sync) in &mut self.nodes {
                for output in std::iter::from_fn(|| sync.poll()) {
                    let ChainSyncOutput::Send(Outbound { to, message, .. }) = output else {
                        self.outputs.entry(*id).or_default().push(output);
                        continue;
                    };
                    for to in recipients(to) {
                        queue.push((*id, to, message.clone()));
                    }
                }
            }
            if queue.is_empty() {
                return;
            }
            for (from, to, message) in queue {
                if let Some(sync) = self.nodes.get_mut(&to) {
                    receive_at(sync, self.now, from, message);
                }
            }
        }
    }

    // run timers until `until`
    fn run(&mut self, until: Timestamp) {
        self.settle();
        loop {
            let dues = self.nodes.values().filter_map(ChainSync::next_due);
            let Some(due) = dues.min().filter(|due| *due <= until) else {
                return;
            };
            self.now = due;
            for sync in self.nodes.values_mut() {
                if sync.next_due().is_some_and(|at| at <= due) {
                    sync.handle_due(due);
                }
            }
            self.settle();
        }
    }
}

fn recipients(to: Recipients) -> Vec<u64> {
    match to {
        Recipients::Validators(_, set) => set.iter().map(|index| index.get() as u64).collect(),
        Recipients::Node(node) => vec![u64::from(node)],
        Recipients::Nodes(nodes) => nodes.into_iter().map(u64::from).collect(),
    }
}

// the holders' first votes are lost: their refreshes reach node 0
#[test]
fn a_node_that_missed_slots_catches_up_by_pulls() {
    let mut nodes: BTreeMap<u64, ChainSync> = (1..4).map(|id| (id, holder(id, 8))).collect();
    nodes.insert(0, node(0));
    let mut net = Net {
        now: T0,
        nodes,
        outputs: BTreeMap::new(),
    };
    net.run(after_ms(1_000));
    let caught_up = slots(&net.outputs[&0]);
    assert_eq!(caught_up, (0..8).collect::<Vec<_>>());
    assert_eq!(entries(&net.outputs[&0])[7], expected_entry(7));
    for id in 0..4 {
        assert_eq!(caps_agreed(&net.outputs[&id]).last(), Some(&8), "node {id}");
    }
}

fn net_of(nodes: impl IntoIterator<Item = (u64, ChainSync)>) -> Net {
    Net {
        now: T0,
        nodes: nodes.into_iter().collect(),
        outputs: BTreeMap::new(),
    }
}

// a holder of 0..cap that Cadence gave `late` after the slots above it
fn holder_with_late_slot(me: u64, cap: u64, late: u64) -> ChainSync {
    let mut sync = holder(me, late);
    for slot in (late + 1..cap).chain([late]) {
        commit(&mut sync, slot);
        resolve(&mut sync, slot);
    }
    drain(&mut sync);
    sync
}

// 0 and 1 got slot 39 after 40 and never voted cap 40, 2 starts at 40, 3 is silent
#[test]
fn validators_around_a_start_point_agree_past_it() {
    let mut started = ChainSync::new(config(), NodeId::dummy(2), prefix_to(40), rng_of(2));
    started.handle(T0, ChainSyncInput::Epoch(epoch_of(4)));
    drain(&mut started);
    let nodes = [
        (0, holder_with_late_slot(0, 41, 39)),
        (1, holder_with_late_slot(1, 42, 39)),
        (2, started),
    ];
    let mut net = net_of(nodes);
    net.run(after_ms(1_000));
    for id in 0..3 {
        assert_eq!(
            caps_agreed(&net.outputs[&id]).last(),
            Some(&40),
            "node {id}"
        );
    }
}

// at W = 100 and p = 60, validator 1 voted every slot that may be open above
// the cap of validator 2, one at a time; 3 is silent
fn votes_of_one_slot_each(recent_votes: usize) -> Vec<(u64, Range<u64>)> {
    const CAP: u64 = 6;
    const OPEN: u64 = 2 * 100 - 60;
    let config = ChainSyncConfig {
        recent_votes,
        ..config()
    };
    let mut lagging = node_with(0, config);
    for slot in 0..CAP - 1 {
        commit(&mut lagging, slot);
        resolve(&mut lagging, slot);
    }
    for cap in CAP..=CAP + OPEN {
        vote_from(&mut lagging, 1, chain_vote(cap, 0));
    }
    vote_from(&mut lagging, 2, chain_vote(CAP, 0));
    metablock_requests(&drain(&mut lagging))
}

#[test]
#[ignore = "F-cs-vote-limit: 32 recent votes of validator 1 hold none at the cap of validator 2, so nothing is agreed"]
fn a_vote_per_open_slot_does_not_evict_the_one_at_the_lower_cap() {
    let requests = votes_of_one_slot_each(config().recent_votes);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].1, 5..6);
}

#[test]
fn recent_votes_over_the_open_slots_keep_the_one_at_the_lower_cap() {
    let requests = votes_of_one_slot_each(2 * 100 - 60 + 2);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].1, 5..6);
}

// 1 and 2 hold 0..31 and 0..32, and 3 is silent since; the laggard hears only
// their refreshes, which share no prefix
#[test]
#[ignore = "F-cs-repeat: only the latest vote is refreshed, so a laggard sees validators at two caps and no agreed prefix"]
fn a_laggard_catches_up_with_validators_at_two_caps() {
    let nodes = [(0, holder(0, 20)), (1, holder(1, 31)), (2, holder(2, 32))];
    let mut net = net_of(nodes);
    net.run(after_ms(3_000));
    assert_eq!(slots(&net.outputs[&0]).last(), Some(&30));
    for id in 0..3 {
        assert_eq!(
            caps_agreed(&net.outputs[&id]).last(),
            Some(&31),
            "node {id}"
        );
    }
}

// two votes of seven agree on no prefix; a cert does, once the slot is overdue
#[test]
fn a_cert_above_the_log_end_is_pulled_once_the_slot_is_overdue() {
    let mut sync = node_of(0, 7, config());
    for slot in 0..5 {
        commit(&mut sync, slot);
        resolve(&mut sync, slot);
    }
    let deadline = after_ms(100);
    let opened = SlotLifecycle::Opened {
        slot: Slot(5),
        deadline,
    };
    sync.handle(T0, ChainSyncInput::Lifecycle(opened));
    for from in [1, 2] {
        vote_from(&mut sync, from, chain_vote(6, 0));
    }
    let overdue = deadline + config().pull_after;
    sync.handle_due(overdue);
    assert!(metablock_requests(&drain(&mut sync)).is_empty());

    let cert = ChainCert {
        prefix: prefix_to(6),
    };
    sync.handle(overdue, ChainSyncInput::Cert(cert));
    let requests = metablock_requests(&drain(&mut sync));
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].1, 5..6);
    // the own commit ends the pull
    commit(&mut sync, 5);
    sync.handle_due(overdue + config().request_timeout);
    assert!(metablock_requests(&drain(&mut sync)).is_empty());
    assert!(sync.metablock_pull.is_none());
}

// the asked holder leaves out slot 0 and sends that again and again
#[test]
fn a_holder_that_repeats_a_headless_answer_is_replaced_at_once() {
    let mut sync = behind(4);
    let asked = asked_holder(&mut sync);
    for _ in 0..3 {
        receive(&mut sync, asked, metablock_response(1, 4));
    }
    let other = next_holder(&mut sync, asked);
    receive(&mut sync, other, metablock_response(0, 4));
    // slot 0 is empty and became a block entry at once
    assert_eq!(sync.pending.len(), 3);
}

#[derive(Clone, Copy, Debug)]
enum Colluding {
    Hold,
    Withdraw,
    Silent,
}

const N: u64 = 11;
const HOLDER: u64 = 9;
const COLLUDERS: [u64; 3] = [0, 8, 10];

// Whom node `me` asks, in order. The colluders vote `turns[t]` at the start of
// turn t, one request_timeout long; the others do not hold slot 0.
fn asks_with_colluders(me: u64, turns: &[[Colluding; 3]]) -> Vec<u64> {
    let mut sync = node_of(me, N, config());
    let others = (0..N).filter(|id| ![me, HOLDER].contains(id) && !COLLUDERS.contains(id));
    let others: Vec<u64> = others.collect();
    let mut asked = Vec::new();
    for (turn, choices) in turns.iter().enumerate() {
        let start = T0 + config().request_timeout * turn;
        for (colluder, choice) in COLLUDERS.iter().zip(choices) {
            let held_from = match choice {
                Colluding::Hold => 0,
                Colluding::Withdraw => 10,
                Colluding::Silent => continue,
            };
            let vote = ChainSyncMessage::Vote(chain_vote(20, held_from));
            receive_at(&mut sync, start, *colluder, vote);
        }
        if turn == 0 {
            for from in &others {
                let vote = ChainSyncMessage::Vote(chain_vote(20, 10));
                receive_at(&mut sync, start, *from, vote);
            }
            let vote = ChainSyncMessage::Vote(chain_vote(20, 0));
            receive_at(&mut sync, start, HOLDER, vote);
        }
        sync.handle_due(start);
        let requests = metablock_requests(&drain(&mut sync));
        asked.extend(requests.into_iter().map(|(to, _)| to));
    }
    asked
}

// HOLDER alone has slot 0; before each turn the colluders choose how they vote,
// knowing whom we would ask. A pull asks each holder once.
#[test]
fn colluders_cannot_keep_the_only_holder_from_being_asked() {
    let kinds = [Colluding::Hold, Colluding::Withdraw, Colluding::Silent];
    let mut choices = Vec::new();
    for a in kinds {
        for b in kinds {
            for c in kinds {
                choices.push([a, b, c]);
            }
        }
    }
    for me in 1..=7 {
        let mut turns: Vec<[Colluding; 3]> = Vec::new();
        loop {
            let mut avoiding = choices.iter().filter_map(|choice| {
                let schedule = [&turns[..], &[*choice]].concat();
                let asked = asks_with_colluders(me, &schedule);
                (!asked.contains(&HOLDER)).then_some((schedule, asked))
            });
            let Some((schedule, asked)) = avoiding.next() else {
                break;
            };
            assert!(
                asked.len() <= COLLUDERS.len(),
                "node {me}: {asked:?} {schedule:?}"
            );
            turns = schedule;
        }
    }
}

// Every holder answers garbage or nothing: the pull ends and leaves no pending
// slot. The next pull asks a holder that failed before, and takes its answer.
#[test]
fn an_ended_pull_leaves_nothing_to_the_next() {
    let mut sync = node_of(2, 10, config());
    for from in [0, 1, 7, 8] {
        vote_from(&mut sync, from, chain_vote(20, 0));
    }
    let mut now = T0;
    let mut failed = Vec::new();
    loop {
        let requests = metablock_requests(&drain(&mut sync));
        let [(asked, _)] = requests[..] else {
            break;
        };
        failed.push(asked);
        if asked == 0 {
            receive_at(&mut sync, now, 0, metablock_response(1, 20));
            continue;
        }
        now = now + config().request_timeout;
        sync.handle_due(now);
    }
    failed.sort();
    assert_eq!(failed, vec![0, 1, 7, 8]);
    assert!(sync.metablock_pull.is_none());
    assert!(sync.pending.is_empty());

    sync.handle_due(sync.next_due().expect("a refresh"));
    let asked = asked_holder(&mut sync);
    receive(&mut sync, asked, metablock_response(0, 20));
    // slot 0 is empty and became a block entry at once
    assert_eq!(sync.pending.len(), 19);
}

// Holders 1 to 4 vote at once, 5 and 6 only from the third turn on; nobody
// answers. A pull asks each holder once, whenever it became one.
#[test]
fn a_voter_that_was_away_keeps_its_place() {
    let mut sync = node_of(0, 7, config());
    let mut asked = Vec::new();
    for turn in 0..6 {
        let start = T0 + config().request_timeout * turn;
        let voters = match turn {
            0 => &[1, 2, 3, 4][..],
            2 => &[5, 6][..],
            _ => &[][..],
        };
        for from in voters {
            let vote = ChainSyncMessage::Vote(chain_vote(20, 0));
            receive_at(&mut sync, start, *from, vote);
        }
        sync.handle_due(start);
        let requests = metablock_requests(&drain(&mut sync));
        asked.extend(requests.into_iter().map(|(to, _)| to));
    }
    assert!(asked[..2].iter().all(|id| *id < 5), "{asked:?}");
    let mut distinct = asked.clone();
    distinct.sort();
    assert_eq!(distinct, vec![1, 2, 3, 4, 5, 6], "{asked:?}");
}
