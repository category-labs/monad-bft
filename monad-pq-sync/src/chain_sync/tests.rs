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

use std::collections::{BTreeMap, BTreeSet};

use monad_mcp_common::stub::NodeId as McpNodeId;
use monad_pq_api::{ValidatorIndex, persist::PersistStore};
use monad_pq_test_util::{epoch_of, epoch_with_stakes, header, header_by, pid};

use super::{hash::metablock_hash, *};

const T0: Timestamp = Timestamp::from_millis(1_000);

fn config() -> ChainSyncConfig {
    ChainSyncConfig {
        lag_threshold: 2,
        metablock_batch: 3,
        ..ChainSyncConfig::default()
    }
}

fn node(me: u64, n: u64) -> ChainSync {
    let mut sync = ChainSync::new(config(), NodeId::dummy(me));
    sync.handle(T0, ChainSyncInput::Epoch(epoch_of(n)));
    sync
}

// the header of the proposal of `payload(slot, lane)`, by the lane's
// proposer among 4 validators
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

fn payload(slot: u64, lane: Lane) -> Bytes {
    Bytes::from(format!("{slot}/{lane:?}"))
}

fn scope(slot: u64, lane: u8) -> ProposalScope {
    ProposalScope::new(Slot(slot), Lane::new_unchecked(lane))
}

fn commit(sync: &mut ChainSync, slot: u64) {
    sync.handle(T0, ChainSyncInput::Commit(Slot(slot), metablock(slot)));
}

fn resolve(sync: &mut ChainSync, slot: u64) {
    for (lane, entry) in metablock(slot).indexed_iter() {
        if entry.is_included() {
            let scope = ProposalScope::new(Slot(slot), lane);
            let message = Some(payload(slot, lane));
            let header = proposal_header(slot, lane);
            sync.handle(T0, ChainSyncInput::Resolved(scope, header, message));
        }
    }
}

fn chain_to(cap: u64) -> ChainHash {
    (0..cap).fold(ChainHash::default(), |hash, slot| {
        chain_hash(hash, &metablock(slot))
    })
}

fn drain(sync: &mut ChainSync) -> Vec<ChainSyncOutput> {
    std::iter::from_fn(|| sync.poll()).collect()
}

fn entries(outputs: &[ChainSyncOutput]) -> Vec<BlockEntry> {
    outputs
        .iter()
        .filter_map(|output| match output {
            ChainSyncOutput::BlockEntry(entry) => Some(entry.clone()),
            _ => None,
        })
        .collect()
}

fn certs(outputs: &[ChainSyncOutput]) -> Vec<ChainCert> {
    outputs
        .iter()
        .filter_map(|output| match output {
            ChainSyncOutput::ChainCert(cert) => Some(cert.clone()),
            _ => None,
        })
        .collect()
}

fn votes(outputs: &[ChainSyncOutput]) -> Vec<ChainVote> {
    outputs
        .iter()
        .filter_map(|output| match output {
            ChainSyncOutput::Send(Outbound {
                message: ChainSyncMessage::ChainVote(vote),
                ..
            }) => Some(*vote),
            _ => None,
        })
        .collect()
}

fn vote(cap: u64) -> ChainVote {
    ChainVote {
        cap: Slot(cap),
        chain_hash: chain_to(cap),
    }
}

fn receive(sync: &mut ChainSync, from: u64, message: ChainSyncMessage) {
    let inbound = Inbound {
        sender: NodeId::dummy(from),
        message,
    };
    sync.handle(T0, ChainSyncInput::Received(inbound));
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
        chain_hash: chain_to(slot + 1),
    }
}

#[test]
fn the_metablock_hash_is_pinned() {
    // two included lanes with fixed pids (the fixture before real headers)
    let metablock = Lanes::from_vec(vec![Entry::Included(pid(3)), Entry::Included(pid(4))]);
    let hash = metablock_hash(&metablock.unwrap());
    let hex: String = hash.iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(
        hex,
        "3b51ddd67429b0d76f0b7c22872cfb5eaf62d4cdba72f1af0932cef98b74f414"
    );
}

#[test]
fn entries_are_emitted_in_slot_order_whatever_the_input_order() {
    let mut sync = node(0, 4);
    // slot 2 committed and resolved first, slot 1 resolved before commit
    commit(&mut sync, 2);
    resolve(&mut sync, 2);
    resolve(&mut sync, 1);
    assert!(entries(&drain(&mut sync)).is_empty());
    // slot 0 is empty: committed is enough
    commit(&mut sync, 0);
    assert_eq!(entries(&drain(&mut sync)), vec![expected_entry(0)]);
    assert_eq!(sync.metablock_tip(), Slot(1));
    commit(&mut sync, 1);
    assert_eq!(
        entries(&drain(&mut sync)),
        vec![expected_entry(1), expected_entry(2)]
    );
    // a slot waits for every included proposal; slot 3 is empty
    commit(&mut sync, 4);
    assert!(entries(&drain(&mut sync)).is_empty());
    commit(&mut sync, 3);
    assert_eq!(entries(&drain(&mut sync)), vec![expected_entry(3)]);
    assert_eq!(sync.metablock_tip(), Slot(5));
    assert_eq!(sync.emit_tip(), Slot(4));
    resolve(&mut sync, 4);
    assert_eq!(entries(&drain(&mut sync)), vec![expected_entry(4)]);
    // a second commit of a slot changes nothing
    commit(&mut sync, 4);
    assert!(drain(&mut sync).is_empty());
}

#[test]
fn a_vote_follows_the_metablock_tip() {
    let mut sync = node(0, 4);
    commit(&mut sync, 1);
    assert!(votes(&drain(&mut sync)).is_empty());
    // one cumulative vote for the new tip, before any proposal resolves
    commit(&mut sync, 0);
    let outputs = drain(&mut sync);
    assert_eq!(votes(&outputs), vec![vote(2)]);
    assert!(entries(&outputs).len() == 1);
    let Some(ChainSyncOutput::Send(send)) = outputs
        .iter()
        .find(|output| matches!(output, ChainSyncOutput::Send(_)))
    else {
        panic!("a vote");
    };
    assert_eq!(
        send.to,
        Recipients::Validators(Slot(1), monad_pq_api::ValidatorSet::full(4))
    );
    assert_eq!(
        send.qos.repeat_until,
        Some(RepeatUntil::CapAdvanced(Slot(1)))
    );
}

#[test]
fn a_chain_cert_forms_once_at_quorum() {
    for n in [4u64, 8] {
        let quorum = n - (n - 1) / 3;
        let mut sync = node(0, n);
        commit(&mut sync, 0);
        drain(&mut sync);
        // with our own vote, quorum - 1 others complete it
        for from in 1..quorum - 1 {
            receive(&mut sync, from, ChainSyncMessage::ChainVote(vote(1)));
        }
        assert!(certs(&drain(&mut sync)).is_empty(), "n = {n}");
        receive(&mut sync, quorum - 1, ChainSyncMessage::ChainVote(vote(1)));
        let certs_formed = certs(&drain(&mut sync));
        assert_eq!(certs_formed.len(), 1, "n = {n}");
        assert_eq!(certs_formed[0].vote, vote(1));
        assert_eq!(certs_formed[0].signers.len() as u64, quorum);
        // once per cap; non-validators and repeats do not count
        receive(&mut sync, quorum, ChainSyncMessage::ChainVote(vote(1)));
        receive(&mut sync, 99, ChainSyncMessage::ChainVote(vote(1)));
        assert!(certs(&drain(&mut sync)).is_empty());
    }
}

// stakes 1, 1, 1, 1, 4 (total 8): a quorum is more than 5, a small set more
// than 2, whatever the count
#[test]
fn certs_and_echoes_weigh_stake_not_count() {
    let stakes = [1, 1, 1, 1, 4];
    let node = |me| {
        let mut sync = ChainSync::new(config(), NodeId::dummy(me));
        let epoch = monad_pq_test_util::epoch_with_stakes(&stakes, 2);
        sync.handle(T0, ChainSyncInput::Epoch(epoch));
        sync
    };
    let mut sync = node(0);
    commit(&mut sync, 0);
    drain(&mut sync);
    // ours (1) and three more of stake 1: 4 of 5 validators, stake 4
    for from in 1..4 {
        receive(&mut sync, from, ChainSyncMessage::ChainVote(vote(1)));
    }
    assert!(certs(&drain(&mut sync)).is_empty());
    // and stake 4: a cert
    receive(&mut sync, 4, ChainSyncMessage::ChainVote(vote(1)));
    assert_eq!(certs(&drain(&mut sync)).len(), 1);

    // the heavy validator alone is a small set, echoed
    let mut sync = node(1);
    receive(&mut sync, 4, ChainSyncMessage::ChainVote(vote(5)));
    assert_eq!(votes(&drain(&mut sync)), vec![vote(5)]);
    // 3 of 5 validators with stake 6 form a cert (by count n - f = 4)
    let mut sync = node(4);
    commit(&mut sync, 0);
    drain(&mut sync);
    receive(&mut sync, 0, ChainSyncMessage::ChainVote(vote(1)));
    assert!(certs(&drain(&mut sync)).is_empty());
    receive(&mut sync, 1, ChainSyncMessage::ChainVote(vote(1)));
    let formed = certs(&drain(&mut sync));
    assert_eq!(formed.len(), 1);
    assert_eq!(formed[0].signers.len(), 3);
}

// votes stored under 4 equal stakes would weigh 6 of 8 under stakes 1, 5,
// 1, 1: a swapped table drops them, an equal one keeps them
#[test]
fn a_swapped_table_does_not_reweigh_stored_votes() {
    let voters = |sync: &ChainSync| {
        let voters = sync.votes.voters(Slot(1), chain_to(1));
        voters.iter().map(|voter| voter.get()).collect::<Vec<_>>()
    };
    let mut sync = node(0, 4);
    commit(&mut sync, 0);
    receive(&mut sync, 1, ChainSyncMessage::ChainVote(vote(1)));
    assert!(certs(&drain(&mut sync)).is_empty());
    // a rebuilt equal handle and a clone of the current one
    for same in [epoch_of(4), sync.epoch.clone().unwrap()] {
        sync.handle(T0, ChainSyncInput::Epoch(same));
    }
    assert_eq!(voters(&sync), vec![0, 1]);

    let heavy = epoch_with_stakes(&[1, 5, 1, 1], 2);
    sync.handle(T0, ChainSyncInput::Epoch(heavy));
    // our own vote counts again, validator 1's old one does not
    assert_eq!(voters(&sync), vec![0]);
    receive(&mut sync, 2, ChainSyncMessage::ChainVote(vote(1)));
    assert!(certs(&drain(&mut sync)).is_empty());
    receive(&mut sync, 1, ChainSyncMessage::ChainVote(vote(1)));
    let formed = certs(&drain(&mut sync));
    assert_eq!(formed.len(), 1);
    assert_eq!(formed[0].signers.len(), 3);
}

#[test]
fn f_plus_one_votes_are_echoed_unless_they_contradict_our_chain() {
    for n in [4u64, 8] {
        let small = (n - 1) / 3 + 1;
        let mut sync = node(0, n);
        // a cap above our tip: echoed at f+1, once
        for from in 1..small {
            receive(&mut sync, from, ChainSyncMessage::ChainVote(vote(5)));
        }
        assert!(votes(&drain(&mut sync)).is_empty(), "n = {n}");
        receive(&mut sync, small, ChainSyncMessage::ChainVote(vote(5)));
        assert_eq!(votes(&drain(&mut sync)), vec![vote(5)], "n = {n}");
        receive(&mut sync, small + 1, ChainSyncMessage::ChainVote(vote(5)));
        assert!(votes(&drain(&mut sync)).is_empty());

        // a cap within our chain, with another hash: never echoed
        commit(&mut sync, 0);
        commit(&mut sync, 1);
        drain(&mut sync);
        let forged = ChainVote {
            cap: Slot(1),
            chain_hash: ChainHash([1; 32]),
        };
        for from in 1..=small {
            receive(&mut sync, from, ChainSyncMessage::ChainVote(forged));
        }
        assert!(votes(&drain(&mut sync)).is_empty());
    }
}

// a byzantine-free in-memory network of chain syncs; validators without an
// instance are silent
struct Net {
    now: Timestamp,
    nodes: BTreeMap<u64, ChainSync>,
    outputs: BTreeMap<u64, Vec<ChainSyncOutput>>,
    // (kind, from, to) of every delivered message
    delivered: Vec<(&'static str, u64, u64)>,
}

fn kind(message: &ChainSyncMessage) -> &'static str {
    match message {
        ChainSyncMessage::ChainVote(_) => "vote",
        ChainSyncMessage::ProposalReq { .. } => "proposal-req",
        ChainSyncMessage::ProposalResp { .. } => "proposal-resp",
        ChainSyncMessage::MetablockReq { .. } => "metablock-req",
        ChainSyncMessage::MetablockResp { .. } => "metablock-resp",
    }
}

fn id_of(node: NodeId) -> u64 {
    (0..300)
        .find(|id| NodeId::dummy(*id) == node)
        .expect("a dummy node")
}

impl Net {
    fn new(nodes: impl IntoIterator<Item = (u64, ChainSync)>) -> Self {
        Self {
            now: T0,
            nodes: nodes.into_iter().collect(),
            outputs: BTreeMap::new(),
            delivered: Vec::new(),
        }
    }

    // deliver until no node has anything to send
    fn settle(&mut self) {
        loop {
            let mut queue = Vec::new();
            for (id, sync) in &mut self.nodes {
                for output in std::iter::from_fn(|| sync.poll()) {
                    match output {
                        ChainSyncOutput::Send(Outbound { to, message, .. }) => {
                            let recipients: Vec<u64> = match to {
                                Recipients::Validators(_, set) => {
                                    set.iter().map(|index| index.get() as u64).collect()
                                }
                                Recipients::Node(node) => vec![id_of(node)],
                                Recipients::Nodes(nodes) => nodes.into_iter().map(id_of).collect(),
                            };
                            for to in recipients {
                                queue.push((*id, to, message.clone()));
                            }
                        }
                        other => self.outputs.entry(*id).or_default().push(other),
                    }
                }
            }
            if queue.is_empty() {
                return;
            }
            for (from, to, message) in queue {
                if from == to {
                    continue;
                }
                let Some(sync) = self.nodes.get_mut(&to) else {
                    continue;
                };
                self.delivered.push((kind(&message), from, to));
                let inbound = Inbound {
                    sender: NodeId::dummy(from),
                    message,
                };
                sync.handle(self.now, ChainSyncInput::Received(inbound));
            }
        }
    }

    // run timers until `until`
    fn run(&mut self, until: Timestamp) {
        self.settle();
        while let Some(due) = self.nodes.values().filter_map(|sync| sync.next_due()).min() {
            if due > until {
                break;
            }
            self.now = self.now.max(due);
            for sync in self.nodes.values_mut() {
                if sync.next_due().is_some_and(|due| due <= self.now) {
                    sync.handle_due(self.now);
                }
            }
            self.settle();
        }
    }

    fn count(&self, kind: &str) -> usize {
        self.delivered.iter().filter(|(k, ..)| *k == kind).count()
    }

    fn take(&mut self, id: u64) -> Vec<ChainSyncOutput> {
        self.outputs.remove(&id).unwrap_or_default()
    }
}

fn up_to_date(me: u64, n: u64, slots: u64) -> ChainSync {
    let mut sync = node(me, n);
    for slot in 0..slots {
        commit(&mut sync, slot);
        resolve(&mut sync, slot);
    }
    sync
}

#[test]
fn a_lagging_node_pulls_metablocks_and_proposals_from_peers() {
    const SLOTS: u64 = 10;
    // validators 1 and 2 are up to date, 0 lags behind, 3 is silent
    let mut net = Net::new([
        (0, node(0, 4)),
        (1, up_to_date(1, 4, SLOTS)),
        (2, up_to_date(2, 4, SLOTS)),
    ]);
    net.run(T0 + TimestampDelta::from_millis(3_000));

    let outputs = net.take(0);
    let lagging = &net.nodes[&0];
    assert_eq!(lagging.metablock_tip(), Slot(SLOTS));
    assert_eq!(lagging.emit_tip(), Slot(SLOTS));
    let pulled = entries(&outputs);
    assert_eq!(pulled, (0..SLOTS).map(expected_entry).collect::<Vec<_>>());
    for slot in 0..SLOTS {
        assert_eq!(lagging.committed_via_chain_sync(Slot(slot)), Some(true));
    }
    // 10 slots in batches of at most 3, over the real exchange
    assert!(net.count("metablock-req") >= 4);
    assert!(net.count("metablock-resp") >= 4);
    // every included proposal is asked of, and answered by, both peers
    let included: usize = (0..SLOTS)
        .map(|slot| {
            metablock(slot)
                .iter()
                .filter_map(|entry| entry.pid())
                .count()
        })
        .sum();
    assert!(net.count("proposal-req") >= 2 * included);
    assert!(net.count("proposal-resp") >= 2 * included);
    // the laggard's echo completes the quorum of 3: everyone certifies
    let cert = certs(&outputs)
        .last()
        .cloned()
        .expect("a cert at the laggard");
    assert_eq!(cert.vote, vote(SLOTS));
    for id in [1, 2] {
        let last = certs(&net.take(id)).last().cloned().expect("a cert");
        assert_eq!(last.vote, vote(SLOTS));
    }
}

// peers stop repeating votes of certified caps: a laggard may see votes only
// at the head, so pulled batches wait in the buffer until the chain reaches it
#[test]
fn pulled_batches_wait_for_a_voted_cap() {
    let mut lagging = node(0, 4);
    let mut ahead = up_to_date(1, 4, 10);
    drain(&mut ahead);
    for from in [1, 2] {
        receive(&mut lagging, from, ChainSyncMessage::ChainVote(vote(10)));
    }
    // batches of 3, all in flight at once, answered one by one: nothing is
    // final before the chain meets cap 10
    let requests = metablock_requests(&mut lagging);
    let ranges: Vec<Range<Slot>> = requests.iter().map(|(_, slots)| slots.clone()).collect();
    assert_eq!(
        ranges,
        vec![
            Slot(0)..Slot(3),
            Slot(3)..Slot(6),
            Slot(6)..Slot(9),
            Slot(9)..Slot(10)
        ]
    );
    let mut tips = Vec::new();
    for (to, slots) in requests {
        receive(&mut ahead, 0, ChainSyncMessage::MetablockReq { slots });
        for output in drain(&mut ahead) {
            if let ChainSyncOutput::Send(Outbound { message, .. }) = output {
                receive(&mut lagging, to, message);
            }
        }
        tips.push(lagging.metablock_tip());
    }
    assert_eq!(tips, vec![Slot(0), Slot(0), Slot(0), Slot(10)]);
    assert_eq!(lagging.committed_via_chain_sync(Slot(9)), Some(true));
}

// the lagging node's MetablockReqs, with their addressee
fn metablock_requests(sync: &mut ChainSync) -> Vec<(u64, Range<Slot>)> {
    drain(sync)
        .into_iter()
        .filter_map(|output| match output {
            ChainSyncOutput::Send(Outbound {
                to: Recipients::Node(to),
                message: ChainSyncMessage::MetablockReq { slots },
                ..
            }) => Some((id_of(to), slots)),
            _ => None,
        })
        .collect()
}

// one round: `server` answers every request as if it were the addressee
fn serve_pulls(lagging: &mut ChainSync, server: &mut ChainSync) -> bool {
    let requests = metablock_requests(lagging);
    for (to, slots) in &requests {
        receive(
            server,
            0,
            ChainSyncMessage::MetablockReq {
                slots: slots.clone(),
            },
        );
        for output in drain(server) {
            if let ChainSyncOutput::Send(Outbound { message, .. }) = output {
                receive(lagging, *to, message);
            }
        }
    }
    !requests.is_empty()
}

#[test]
fn only_the_outstanding_responder_is_heard_within_its_range() {
    let mut lagging = node(0, 4);
    let mut ahead = up_to_date(1, 4, 10);
    drain(&mut ahead);
    for from in [1, 2] {
        for cap in 1..=10 {
            receive(&mut lagging, from, ChainSyncMessage::ChainVote(vote(cap)));
        }
    }
    // the pull started at the first cap past the lag threshold (3), with
    // the responder's span up to its own highest vote: 0..10 from node 1
    let requests = metablock_requests(&mut lagging);
    let asked = requests[0].0;
    assert_eq!(asked, 1);
    assert!(requests.iter().all(|(to, _)| *to == asked));
    let ranges: Vec<Range<Slot>> = requests.into_iter().map(|(_, slots)| slots).collect();
    assert_eq!(
        ranges,
        [0..3, 3..6, 6..9, 9..10].map(|slots| Slot(slots.start)..Slot(slots.end))
    );
    let other = if asked == 1 { 2 } else { 1 };
    let honest = |range: Range<u64>| ChainSyncMessage::MetablockResp {
        metablocks: range.map(|slot| (Slot(slot), metablock(slot))).collect(),
    };
    // valid data, but unsolicited (wrong sender), then outside every
    // open request (the target is cap 10)
    receive(&mut lagging, other, honest(0..3));
    assert_eq!(lagging.metablock_tip(), Slot(0));
    receive(&mut lagging, asked, honest(10..13));
    assert_eq!(lagging.metablock_tip(), Slot(0));
    assert!(lagging.pulled.is_empty());
    // the honest pull still completes on retries
    let later = T0 + TimestampDelta::from_millis(1_000);
    lagging.handle_due(later);
    while serve_pulls(&mut lagging, &mut ahead) {}
    assert_eq!(lagging.metablock_tip(), Slot(10));
}

// F-cs-reach: f+1 votes only past the reach (max_catch_up, and retention:
// what peers still serve) leave the node stranded: no pull, out_of_reach
#[test]
fn a_node_behind_by_more_than_retention_is_stranded() {
    let retention = config().retention.min(config().max_catch_up);
    let far = retention + 44;
    let mut lagging = node(0, 4);
    for from in [1, 2] {
        receive(&mut lagging, from, ChainSyncMessage::ChainVote(vote(far)));
    }
    assert!(metablock_requests(&mut lagging).is_empty());
    assert_eq!(lagging.out_of_reach(), Some(Slot(far)));

    // a voted cap within reach is pulled as usual
    receive(
        &mut lagging,
        1,
        ChainSyncMessage::ChainVote(vote(retention)),
    );
    receive(
        &mut lagging,
        2,
        ChainSyncMessage::ChainVote(vote(retention)),
    );
    let requests = metablock_requests(&mut lagging);
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].1, Slot(0)..Slot(3));
}

// F-cs-reach: Cadence commits are final, so they are kept past the reach
#[test]
fn cadence_commits_are_kept_past_the_reach() {
    let mut sync = ChainSync::new(
        ChainSyncConfig {
            retention: 4,
            ..config()
        },
        NodeId::dummy(0),
    );
    sync.handle(T0, ChainSyncInput::Epoch(epoch_of(4)));
    // slot 1's proposals never resolve, so the emit tip stays at 1
    for slot in 0..20 {
        commit(&mut sync, slot);
    }
    assert_eq!(sync.emit_tip(), Slot(1));
    assert_eq!(sync.metablock_tip(), Slot(20));
    assert_eq!(sync.accepted.len(), 20);
    assert_eq!(sync.committed_via_chain_sync(Slot(19)), Some(false));
    // the stalled slot resolves: everything emits, the log prunes to 4
    resolve(&mut sync, 1);
    for slot in 2..20 {
        resolve(&mut sync, slot);
    }
    assert_eq!(sync.emit_tip(), Slot(20));
    assert_eq!(sync.accepted.len(), 4);
}

// one span (tip to the voted cap) comes from one responder; a liar is
// caught once and the next voter serves the whole span again
#[test]
fn one_liar_among_the_voters_is_skipped_for_the_whole_span() {
    const CAP: u64 = 15;
    let mut lagging = node(0, 4);
    let mut honest = up_to_date(3, 4, CAP);
    drain(&mut honest);
    for from in [1, 2, 3] {
        receive(&mut lagging, from, ChainSyncMessage::ChainVote(vote(CAP)));
    }
    let mut asked = Vec::new();
    for _ in 0..20 {
        let requests = metablock_requests(&mut lagging);
        if requests.is_empty() {
            break;
        }
        for (to, slots) in requests {
            asked.push(to);
            receive(&mut honest, 0, ChainSyncMessage::MetablockReq { slots });
            for output in drain(&mut honest) {
                let ChainSyncOutput::Send(Outbound {
                    message: ChainSyncMessage::MetablockResp { mut metablocks },
                    ..
                }) = output
                else {
                    continue;
                };
                // node 1 lies about slot 13
                if to == 1 && metablocks.contains_key(&Slot(13)) {
                    metablocks.insert(Slot(13), metablock(12));
                }
                let message = ChainSyncMessage::MetablockResp { metablocks };
                receive(&mut lagging, to, message);
            }
        }
    }
    assert_eq!(lagging.metablock_tip(), Slot(CAP));
    // 5 batches of 3 from the liar, then 5 from one honest voter
    assert_eq!(asked.len(), 10);
    assert_eq!(asked[..5], [1; 5]);
    assert_ne!(asked[5], 1);
    assert!(asked[5..].iter().all(|to| *to == asked[5]));
}

// a responder trickling one valid slot just under responder_timeout keeps
// "progressing", but its tenure ends at the span deadline (5 batches x 1 s)
#[test]
fn a_trickling_responder_is_replaced_at_its_span_deadline() {
    const CAP: u64 = 15;
    let mut lagging = node(0, 4);
    let mut honest = up_to_date(3, 4, CAP);
    drain(&mut honest);
    for from in [1, 2, 3] {
        receive(&mut lagging, from, ChainSyncMessage::ChainVote(vote(CAP)));
    }
    let step = config().responder_timeout.as_millis() * 9 / 10;
    let mut now = T0;
    let mut asked = Vec::new();
    for _ in 0..40 {
        if lagging.metablock_tip() == Slot(CAP) {
            break;
        }
        let requests = metablock_requests(&mut lagging);
        // node 1 answers only the first slot of its first open request
        let trickle = requests.iter().any(|(to, _)| *to == 1);
        for (to, slots) in requests
            .into_iter()
            .take(if trickle { 1 } else { usize::MAX })
        {
            asked.push(to);
            receive(&mut honest, 0, ChainSyncMessage::MetablockReq { slots });
            for output in drain(&mut honest) {
                let ChainSyncOutput::Send(Outbound {
                    message: ChainSyncMessage::MetablockResp { mut metablocks },
                    ..
                }) = output
                else {
                    continue;
                };
                if to == 1 {
                    metablocks = metablocks.into_iter().take(1).collect();
                }
                // delivered at the current time: progress resets the timeout
                let inbound = Inbound {
                    sender: NodeId::dummy(to),
                    message: ChainSyncMessage::MetablockResp { metablocks },
                };
                lagging.handle(now, ChainSyncInput::Received(inbound));
            }
        }
        if trickle {
            now = now + TimestampDelta::from_millis(step);
            lagging.handle_due(now);
        }
    }
    assert_eq!(lagging.metablock_tip(), Slot(CAP));
    let first_honest = asked.iter().position(|to| *to != 1).expect("replaced");
    assert!(first_honest > 0, "the trickler served first");
    assert!(asked[first_honest..].iter().all(|to| *to != 1));
    // kept while it "progressed" every 0.9 s (each reset the progress
    // timeout) and replaced at the first wake past its 5 s span deadline
    // (selected at 1.0 s, answers until 5.5 s, replaced at 6.4 s; the 7th
    // ask is its last pipelined request); without the deadline it would
    // hold the role for all 40 steps
    assert_eq!(first_honest, 7, "{asked:?}");
}

// the head runs more than vote_window past the span's cap during a pull:
// the certs it forms would prune the votes the span validates against
#[test]
fn votes_at_the_span_cap_outlive_pruning_during_a_pull() {
    const SPAN: u64 = 100;
    const HEAD: u64 = 180;
    for force_prune in [false, true] {
        let mut lagging = node(0, 4);
        let mut ahead = up_to_date(1, 4, HEAD);
        drain(&mut ahead);
        for from in [1, 2] {
            receive(&mut lagging, from, ChainSyncMessage::ChainVote(vote(SPAN)));
        }
        let first = metablock_requests(&mut lagging);
        assert_eq!(first.len(), 4, "batches in flight");
        // the head advances; with the laggard's echo each cap certifies
        for cap in SPAN + 1..=HEAD {
            for from in [1, 2] {
                receive(&mut lagging, from, ChainSyncMessage::ChainVote(vote(cap)));
            }
        }
        // certs up to the head would prune below HEAD - vote_window > SPAN
        assert_eq!(lagging.latest_cert, Slot(HEAD));
        assert!(HEAD - config().vote_window > SPAN);
        // (1) the pull holds the floor at its span's cap and keeps the votes
        assert_eq!(lagging.votes.floor(), Slot(SPAN));
        let two = |voters: &ValidatorSet| voters.len() >= 2;
        assert!(lagging.votes.matching(Slot(SPAN), two).is_some());
        if force_prune {
            // (2) pruned anyway: the span moves to the current target
            lagging.votes.prune_below(Slot(HEAD - 10));
        }
        let mut now = T0;
        for (to, slots) in first {
            receive(&mut ahead, 0, ChainSyncMessage::MetablockReq { slots });
            for output in drain(&mut ahead) {
                if let ChainSyncOutput::Send(Outbound { message, .. }) = output {
                    receive(&mut lagging, to, message);
                }
            }
        }
        for _ in 0..200 {
            if lagging.metablock_tip() == Slot(HEAD) {
                break;
            }
            if !serve_pulls(&mut lagging, &mut ahead) {
                now = now + config().pull_retry;
                lagging.handle_due(now);
            }
        }
        assert_eq!(
            lagging.metablock_tip(),
            Slot(HEAD),
            "force_prune = {force_prune}"
        );
    }
}

// a reply slower than pull_retry still counts: the retry goes to the same
// responder and its earlier request stays open
#[test]
fn a_reply_after_a_retry_is_still_heard() {
    let mut lagging = node(0, 4);
    let mut ahead = up_to_date(1, 4, 6);
    drain(&mut ahead);
    for from in [1, 2] {
        receive(&mut lagging, from, ChainSyncMessage::ChainVote(vote(6)));
    }
    let first = metablock_requests(&mut lagging);
    assert_eq!(first.len(), 2);
    let to = first[0].0;
    // no answer within pull_retry: the same requests to the same responder
    lagging.handle_due(T0 + config().pull_retry);
    assert_eq!(metablock_requests(&mut lagging), first);

    // the answer to the first round arrives late, batch by batch
    let mut pulled = Vec::new();
    for (_, slots) in first {
        receive(&mut ahead, 0, ChainSyncMessage::MetablockReq { slots });
        for output in drain(&mut ahead) {
            if let ChainSyncOutput::Send(Outbound { message, .. }) = output {
                receive(&mut lagging, to, message);
            }
        }
        pulled.push(lagging.pulled.len());
    }
    // the second batch reaches the voted cap: all accepted
    assert_eq!(pulled, vec![3, 0]);
    assert_eq!(lagging.metablock_tip(), Slot(6));
}

#[test]
fn a_pulled_chain_that_misses_the_votes_is_dropped() {
    let mut sync = node(0, 4);
    for from in [1, 2] {
        for cap in 1..=6 {
            receive(&mut sync, from, ChainSyncMessage::ChainVote(vote(cap)));
        }
    }
    // the pull started at cap 3; the responder's span runs to its vote at 6
    let requests = metablock_requests(&mut sync);
    assert_eq!(requests.len(), 2);
    let (liar, slots) = requests[0].clone();
    assert_eq!(slots, Slot(0)..Slot(3));

    // right for slots 0 and 1, wrong for slot 2: the matching prefix stays
    let bogus = (0..3)
        .map(|slot| {
            let wrong = if slot == 2 { 3 } else { slot };
            (Slot(slot), metablock(wrong))
        })
        .collect();
    receive(
        &mut sync,
        liar,
        ChainSyncMessage::MetablockResp { metablocks: bogus },
    );
    assert_eq!(sync.metablock_tip(), Slot(2));
    assert!(sync.pulled.is_empty());

    // the next request skips the blamed responder, even on its turn
    let mut honest = up_to_date(3, 4, 6);
    drain(&mut honest);
    for round in 0..3 {
        sync.handle_due(T0 + TimestampDelta::from_millis(1_000 * (round + 1)));
        let requests = metablock_requests(&mut sync);
        assert!(requests.iter().all(|(to, _)| *to != liar));
        for (to, slots) in requests {
            receive(&mut honest, 0, ChainSyncMessage::MetablockReq { slots });
            for output in drain(&mut honest) {
                if let ChainSyncOutput::Send(Outbound { message, .. }) = output {
                    receive(&mut sync, to, message);
                }
            }
        }
    }
    assert_eq!(sync.metablock_tip(), Slot(6));
    assert_eq!(sync.committed_via_chain_sync(Slot(2)), Some(true));
}

#[test]
fn an_invalid_proposal_needs_f_plus_one_matching_responses() {
    for n in [4u64, 8] {
        let small = (n - 1) / 3 + 1;
        let mut sync = node(0, n);
        commit(&mut sync, 0);
        commit(&mut sync, 1);
        // lane 1 resolves, lane 0 never does
        let lane1 = scope(1, 1);
        let header1 = proposal_header(1, lane1.lane);
        sync.handle(
            T0,
            ChainSyncInput::Resolved(lane1, header1, Some(payload(1, lane1.lane))),
        );
        drain(&mut sync);

        let lane0 = scope(1, 0);
        let response = |bytes| ChainSyncMessage::ProposalResp {
            scope: lane0,
            header: proposal_header(1, lane0.lane),
            bytes,
        };
        // a dissenting responder, then f of the f+1 needed Nones, one twice
        receive(&mut sync, 1, response(Some(Bytes::from_static(b"forged"))));
        for from in 2..small + 1 {
            receive(&mut sync, from, response(None));
        }
        receive(&mut sync, 2, response(None));
        // the dissenter, failed, is not heard again
        receive(&mut sync, 1, response(None));
        assert!(entries(&drain(&mut sync)).is_empty(), "n = {n}");
        receive(&mut sync, small + 1, response(None));
        let emitted = entries(&drain(&mut sync));
        assert_eq!(emitted.len(), 1, "n = {n}");
        assert_eq!(emitted[0].slot, Slot(1));
        assert_eq!(emitted[0].proposals[Lane::new_unchecked(0)], None);
        assert_eq!(
            emitted[0].proposals[Lane::new_unchecked(1)],
            Some(payload(1, lane1.lane))
        );
    }
}

// slot 1 committed with lane 1 resolved: only lane 0 is missing
fn waiting_for_lane_zero(n: u64) -> ChainSync {
    let mut sync = node(0, n);
    commit(&mut sync, 0);
    commit(&mut sync, 1);
    let lane1 = Lane::new_unchecked(1);
    let header1 = proposal_header(1, lane1);
    let resolved = ChainSyncInput::Resolved(scope(1, 1), header1, Some(payload(1, lane1)));
    sync.handle(T0, resolved);
    drain(&mut sync);
    sync
}

fn lane_zero_response(header: SignedProposalHeader, bytes: Bytes) -> ChainSyncMessage {
    ChainSyncMessage::ProposalResp {
        scope: scope(1, 0),
        header,
        bytes: Some(bytes),
    }
}

#[test]
fn one_response_matching_its_header_resolves_a_proposal() {
    let mut sync = waiting_for_lane_zero(4);
    let lane0 = Lane::new_unchecked(0);
    let response = lane_zero_response(proposal_header(1, lane0), payload(1, lane0));
    receive(&mut sync, 2, response);
    let emitted = entries(&drain(&mut sync));
    assert_eq!(emitted, vec![expected_entry(1)]);
    // and the header is served with it, from the log
    let pid = proposal_header(1, lane0).pid();
    let request = ChainSyncMessage::ProposalReq {
        scope: scope(1, 0),
        pid,
    };
    receive(&mut sync, 3, request);
    let served: Vec<ChainSyncMessage> = drain(&mut sync)
        .into_iter()
        .filter_map(|output| match output {
            ChainSyncOutput::Send(Outbound { message, .. }) => Some(message),
            _ => None,
        })
        .collect();
    assert_eq!(
        served,
        vec![lane_zero_response(
            proposal_header(1, lane0),
            payload(1, lane0)
        )]
    );
}

#[test]
fn a_response_not_matching_its_header_is_dropped_and_another_heard() {
    let mut sync = waiting_for_lane_zero(4);
    let lane0 = Lane::new_unchecked(0);
    let honest = proposal_header(1, lane0);
    let bytes = payload(1, lane0);
    let epoch = epoch_of(4);
    let other_bytes = Bytes::from_static(b"other");
    // tampered bytes under the honest header
    receive(
        &mut sync,
        1,
        lane_zero_response(honest.clone(), other_bytes.clone()),
    );
    // a header of another root, of another lane, or by another signer
    let other_root = header(&epoch, scope(1, 0), &other_bytes);
    receive(
        &mut sync,
        1,
        lane_zero_response(other_root.clone(), other_bytes),
    );
    let other_lane = proposal_header(1, Lane::new_unchecked(1));
    receive(&mut sync, 2, lane_zero_response(other_lane, bytes.clone()));
    let stranger = header_by(McpNodeId::dummy(3), &epoch, scope(1, 0), &bytes);
    receive(&mut sync, 3, lane_zero_response(stranger, bytes.clone()));
    // the honest header under another header's signature: the same pid
    let forged = SignedProposalHeader {
        header: honest.header.clone(),
        sig: other_root.sig,
    };
    assert_eq!(forged.pid(), honest.pid());
    receive(&mut sync, 3, lane_zero_response(forged, bytes.clone()));
    assert!(entries(&drain(&mut sync)).is_empty());
    // a responder whose answer failed is not heard again for the lane
    for failed in [1, 3] {
        receive(
            &mut sync,
            failed,
            lane_zero_response(honest.clone(), bytes.clone()),
        );
    }
    assert!(entries(&drain(&mut sync)).is_empty());
    // the next responder's honest answer resolves it
    receive(&mut sync, 2, lane_zero_response(honest, bytes));
    assert_eq!(entries(&drain(&mut sync)), vec![expected_entry(1)]);
}

// a None answer counts only under the proposer's header: the pid excludes
// the signature, and that header is served with the None
#[test]
fn a_none_under_a_forged_header_does_not_count() {
    let mut sync = waiting_for_lane_zero(4);
    let honest = proposal_header(1, Lane::new_unchecked(0));
    let other = header(&epoch_of(4), scope(1, 0), &Bytes::from_static(b"other"));
    let forged = SignedProposalHeader {
        header: honest.header.clone(),
        sig: other.sig,
    };
    assert_eq!(forged.pid(), honest.pid());
    let none = |header| ChainSyncMessage::ProposalResp {
        scope: scope(1, 0),
        header,
        bytes: None,
    };
    // f+1 = 2 of 4: a forged None, then an authentic one
    receive(&mut sync, 1, none(forged));
    receive(&mut sync, 2, none(honest.clone()));
    // the forger is not heard again
    receive(&mut sync, 1, none(honest.clone()));
    assert!(entries(&drain(&mut sync)).is_empty());
    receive(&mut sync, 3, none(honest.clone()));
    let emitted = entries(&drain(&mut sync));
    assert_eq!(emitted.len(), 1);
    assert_eq!(emitted[0].proposals[Lane::new_unchecked(0)], None);
    // the header served with the None is the proposer's
    let request = ChainSyncMessage::ProposalReq {
        scope: scope(1, 0),
        pid: honest.pid(),
    };
    receive(&mut sync, 3, request);
    let served: Vec<ChainSyncMessage> = drain(&mut sync)
        .into_iter()
        .filter_map(|output| match output {
            ChainSyncOutput::Send(Outbound { message, .. }) => Some(message),
            _ => None,
        })
        .collect();
    assert_eq!(served, vec![none(honest)]);
}

// an epoch update between two None answers: answers counted under the old
// validator table are dropped, and a larger table does not panic
#[test]
fn an_epoch_update_restarts_the_count_of_invalid_answers() {
    let mut sync = waiting_for_lane_zero(4);
    let none = || ChainSyncMessage::ProposalResp {
        scope: scope(1, 0),
        header: proposal_header(1, Lane::new_unchecked(0)),
        bytes: None,
    };
    // f+1 = 2 of 4: one None, then 7 validators (f+1 = 3)
    receive(&mut sync, 1, none());
    sync.handle(T0, ChainSyncInput::Epoch(epoch_of(7)));
    receive(&mut sync, 6, none());
    receive(&mut sync, 5, none());
    assert!(entries(&drain(&mut sync)).is_empty());
    receive(&mut sync, 1, none());
    let emitted = entries(&drain(&mut sync));
    assert_eq!(emitted.len(), 1);
    assert_eq!(emitted[0].proposals[Lane::new_unchecked(0)], None);
}

#[test]
fn only_held_data_is_served() {
    let mut sync = up_to_date(0, 4, 3);
    drain(&mut sync);
    let pid0 = metablock(1)[Lane::new_unchecked(0)].pid().unwrap();
    // known: served; unknown pid or unknown slot: silence, never None
    receive(
        &mut sync,
        1,
        ChainSyncMessage::ProposalReq {
            scope: scope(1, 0),
            pid: pid0,
        },
    );
    receive(
        &mut sync,
        1,
        ChainSyncMessage::ProposalReq {
            scope: scope(1, 0),
            pid: pid(99),
        },
    );
    receive(
        &mut sync,
        1,
        ChainSyncMessage::ProposalReq {
            scope: scope(7, 0),
            pid: pid0,
        },
    );
    // a lane past the slot's lanes and a reversed range: silence, no panic
    receive(
        &mut sync,
        1,
        ChainSyncMessage::ProposalReq {
            scope: scope(1, 4),
            pid: pid0,
        },
    );
    #[allow(clippy::reversed_empty_ranges)]
    let reversed = Slot(9)..Slot(2);
    receive(
        &mut sync,
        1,
        ChainSyncMessage::MetablockReq { slots: reversed },
    );
    receive(
        &mut sync,
        1,
        ChainSyncMessage::ProposalResp {
            scope: scope(1, 4),
            header: proposal_header(1, Lane::new_unchecked(0)),
            bytes: None,
        },
    );
    receive(
        &mut sync,
        1,
        ChainSyncMessage::MetablockReq {
            slots: Slot(2)..Slot(9),
        },
    );
    receive(
        &mut sync,
        1,
        ChainSyncMessage::MetablockReq {
            slots: Slot(5)..Slot(9),
        },
    );
    let sent: Vec<ChainSyncMessage> = drain(&mut sync)
        .into_iter()
        .filter_map(|output| match output {
            ChainSyncOutput::Send(Outbound { message, .. }) => Some(message),
            _ => None,
        })
        .collect();
    assert_eq!(
        sent,
        vec![
            ChainSyncMessage::ProposalResp {
                scope: scope(1, 0),
                header: proposal_header(1, Lane::new_unchecked(0)),
                bytes: Some(payload(1, Lane::new_unchecked(0))),
            },
            ChainSyncMessage::MetablockResp {
                metablocks: BTreeMap::from([(Slot(2), metablock(2))]),
            },
        ]
    );
}

#[test]
fn the_log_resumes_after_a_restart() {
    let mut store = PersistStore::default();
    let mut sync = node(0, 4);
    let mut persist = |sync: &mut ChainSync| {
        for command in sync.poll_persists() {
            store.apply(command);
        }
    };
    for slot in 0..6 {
        commit(&mut sync, slot);
        resolve(&mut sync, slot);
        persist(&mut sync);
    }
    // slot 7 committed but slot 6 missing: kept unchained
    commit(&mut sync, 7);
    persist(&mut sync);
    let before = entries(&drain(&mut sync));
    assert_eq!(before.len(), 6);

    let mut restarted = ChainSync::new(config(), NodeId::dummy(0));
    for (slot, record) in store.entries() {
        restarted.recover(*slot, record.clone());
    }
    // inputs only after recovery, the epoch first
    restarted.recovered(T0);
    restarted.handle(T0, ChainSyncInput::Epoch(epoch_of(4)));
    let outputs = drain(&mut restarted);
    // the retained entries again, for a ledger that lost them, and the tip vote
    assert_eq!(entries(&outputs), before);
    assert_eq!(votes(&outputs), vec![vote(6)]);
    assert_eq!(restarted.metablock_tip(), Slot(6));
    assert_eq!(restarted.emit_tip(), Slot(6));

    for slot in [6, 7] {
        commit(&mut restarted, slot);
        resolve(&mut restarted, slot);
    }
    assert_eq!(
        entries(&drain(&mut restarted)),
        vec![expected_entry(6), expected_entry(7)]
    );
}

// a store whose first record has no chain hash cannot anchor R: the log
// stays frozen rather than chain and vote from the default hash
#[test]
fn an_unanchored_log_neither_chains_nor_votes() {
    let mut restarted = ChainSync::new(config(), NodeId::dummy(0));
    let record = LogRecord {
        metablock: metablock(5),
        via_sync: false,
        chain_hash: None,
        proposals: None,
    };
    restarted.recover(Slot(5), record);
    restarted.recovered(T0);
    restarted.handle(T0, ChainSyncInput::Epoch(epoch_of(4)));
    commit(&mut restarted, 6);
    let outputs = drain(&mut restarted);
    assert!(votes(&outputs).is_empty());
    assert!(entries(&outputs).is_empty());
    assert_eq!(restarted.metablock_tip(), Slot(5));

    // an anchor at slot 4 (R_4) gives the missing hash: 5 and 6 chain
    anchor(&mut restarted, 4);
    resolve(&mut restarted, 5);
    resolve(&mut restarted, 6);
    let outputs = drain(&mut restarted);
    assert_eq!(votes(&outputs).last(), Some(&vote(7)));
    assert_eq!(
        entries(&outputs),
        vec![expected_entry(5), expected_entry(6)]
    );
}

// State Sync applied the state through `slot`: R_slot is chain_to(slot + 1)
fn anchor(sync: &mut ChainSync, slot: u64) {
    let chain_hash = chain_to(slot + 1);
    sync.handle(
        T0,
        ChainSyncInput::Anchor {
            slot: Slot(slot),
            chain_hash,
            certified: true,
        },
    );
}

fn forgets(sync: &mut ChainSync) -> Vec<Slot> {
    sync.poll_persists()
        .into_iter()
        .filter_map(|command| match command {
            PersistCommand::Forget { below } => Some(below),
            PersistCommand::Persist(..) => None,
        })
        .collect()
}

// F-cs-jump: a node far behind is anchored at slot 49; both tips move to
// 50, Cadence's commits above stay, and the slots from 50 on are pulled
#[test]
fn an_anchor_resets_the_log_which_then_emits_from_the_slot_after_it() {
    let mut lagging = node(0, 4);
    for slot in 0..2 {
        commit(&mut lagging, slot);
        resolve(&mut lagging, slot);
    }
    for slot in [52, 53] {
        commit(&mut lagging, slot);
    }
    drain(&mut lagging);
    lagging.poll_persists();
    assert_eq!(lagging.emit_tip(), Slot(2));

    anchor(&mut lagging, 49);
    assert_eq!(lagging.metablock_tip(), Slot(50));
    assert_eq!(lagging.emit_tip(), Slot(50));
    assert_eq!(forgets(&mut lagging), vec![Slot(50)]);
    let kept: Vec<Slot> = lagging.accepted.keys().copied().collect();
    assert_eq!(kept, vec![Slot(52), Slot(53)]);
    assert!(entries(&drain(&mut lagging)).is_empty());

    let mut ahead = up_to_date(1, 4, 60);
    drain(&mut ahead);
    for from in [1, 2] {
        receive(&mut lagging, from, ChainSyncMessage::ChainVote(vote(60)));
    }
    let requests = metablock_requests(&mut lagging);
    assert!(!requests.is_empty());
    assert!(requests.iter().all(|(_, slots)| slots.start >= Slot(50)));
    // answer these, then every further round
    for (to, slots) in requests {
        receive(&mut ahead, 0, ChainSyncMessage::MetablockReq { slots });
        for output in drain(&mut ahead) {
            if let ChainSyncOutput::Send(Outbound { message, .. }) = output {
                receive(&mut lagging, to, message);
            }
        }
    }
    while serve_pulls(&mut lagging, &mut ahead) {}
    assert_eq!(lagging.metablock_tip(), Slot(60));
    assert_eq!(lagging.committed_via_chain_sync(Slot(52)), Some(false));
    assert_eq!(lagging.committed_via_chain_sync(Slot(51)), Some(true));
    for slot in 50..60 {
        resolve(&mut lagging, slot);
    }
    assert_eq!(
        entries(&drain(&mut lagging)),
        (50..60).map(expected_entry).collect::<Vec<_>>()
    );
    assert_eq!(lagging.emit_tip(), Slot(60));
}

// an anchor below the emit tip on our chain moves nothing; the entries after
// it go out again (a Ledger with an empty store dropped them), at the emit
// tip nothing happens
#[test]
fn a_stale_anchor_reemits_the_entries_after_it() {
    let mut sync = up_to_date(0, 4, 10);
    drain(&mut sync);
    sync.poll_persists();
    for (slot, again) in [(4, 5..10), (9, 10..10)] {
        anchor(&mut sync, slot);
        assert_eq!(sync.metablock_tip(), Slot(10));
        assert_eq!(sync.emit_tip(), Slot(10));
        assert!(sync.poll_persists().is_empty());
        let reemitted = entries(&drain(&mut sync));
        assert_eq!(reemitted, again.map(expected_entry).collect::<Vec<_>>());
    }
    assert_eq!(sync.accepted.len(), 10);
}

// below the retained log the anchor cannot be checked: the log restarts at
// it and pulls the slots it no longer holds
#[test]
fn a_stale_anchor_below_the_retained_log_restarts_there() {
    let mut sync = ChainSync::new(
        ChainSyncConfig {
            retention: 4,
            ..config()
        },
        NodeId::dummy(0),
    );
    sync.handle(T0, ChainSyncInput::Epoch(epoch_of(4)));
    for slot in 0..20 {
        commit(&mut sync, slot);
        resolve(&mut sync, slot);
    }
    drain(&mut sync);
    assert_eq!(sync.accepted.keys().next(), Some(&Slot(16)));
    anchor(&mut sync, 10);
    assert_eq!(
        (sync.metablock_tip(), sync.emit_tip()),
        (Slot(11), Slot(11))
    );
    // the kept log above waits for 11..16 to be pulled
    assert_eq!(sync.accepted.keys().next(), Some(&Slot(16)));
}

// metablocks chained to 20, the emit tip stuck at 1 (slot 1's proposals
// never come), everything else resolved
fn stuck_emission() -> ChainSync {
    let mut sync = node(0, 4);
    for slot in 0..20 {
        commit(&mut sync, slot);
        if slot != 1 {
            resolve(&mut sync, slot);
        }
    }
    drain(&mut sync);
    sync.poll_persists();
    assert_eq!((sync.emit_tip(), sync.metablock_tip()), (Slot(1), Slot(20)));
    sync
}

// an anchor on our chain between the emit tip and the metablock tip skips
// the stuck emission and keeps the chained log above it
#[test]
fn an_anchor_on_our_chain_fast_forwards_a_stuck_emission() {
    let mut sync = stuck_emission();
    anchor(&mut sync, 10);
    assert_eq!(
        entries(&drain(&mut sync)),
        (11..20).map(expected_entry).collect::<Vec<_>>()
    );
    assert_eq!(
        (sync.emit_tip(), sync.metablock_tip()),
        (Slot(20), Slot(20))
    );
    assert_eq!(forgets(&mut sync), vec![Slot(11)]);
    assert_eq!(sync.accepted.keys().next(), Some(&Slot(11)));
    assert_eq!(sync.committed_via_chain_sync(Slot(15)), Some(false));
    assert_eq!(sync.hashes[&Slot(19)], chain_to(20));
    // below the emit tip it is stale: 16..19 go out again, nothing moves
    anchor(&mut sync, 15);
    assert_eq!(
        entries(&drain(&mut sync)),
        (16..20).map(expected_entry).collect::<Vec<_>>()
    );
    assert!(sync.poll_persists().is_empty());
    assert_eq!(sync.emit_tip(), Slot(20));
}

// a quorum-certified R_10 that differs from ours: the log restarts from it
#[test]
fn an_anchor_off_our_chain_resets_the_log() {
    let mut sync = stuck_emission();
    let other = ChainHash([9; 32]);
    sync.handle(
        T0,
        ChainSyncInput::Anchor {
            slot: Slot(10),
            chain_hash: other,
            certified: true,
        },
    );
    // nothing of ours stands: no entry, the log and its store are emptied,
    // our votes from the anchor on are withdrawn
    assert!(entries(&drain(&mut sync)).is_empty());
    assert_eq!(
        (sync.metablock_tip(), sync.emit_tip()),
        (Slot(11), Slot(11))
    );
    assert!(sync.accepted.is_empty());
    assert_eq!(forgets(&mut sync), vec![Slot::MAX]);
    // only the new tip's vote, on the certified hash
    let own: Vec<_> = sync.own_votes.range(Slot(11)..).collect();
    assert_eq!(own, vec![(&Slot(11), &other)]);
    assert_eq!(sync.latest_vote.map(|vote| vote.chain_hash), Some(other));
    // and in our tally: the old votes from cap 11 are gone, the new one counts
    let me = ValidatorSet::from_iter([ValidatorIndex::new_unchecked(0)]);
    assert_eq!(sync.votes.voters(Slot(11), other), me);
    for cap in [11, 15, 20] {
        assert!(sync.votes.voters(Slot(cap), chain_to(cap)).is_empty());
    }
    // the certified chain is pulled anew from 11, R_10 = `other`
    commit(&mut sync, 11);
    assert_eq!(sync.hashes[&Slot(11)], chain_hash(other, &metablock(11)));
}

// a restart resumes at the first chained slot above an anchor; with none,
// the frozen log waits for the boot anchor
#[test]
fn the_log_resumes_after_an_anchor() {
    let restart = |store: &PersistStore<Slot, LogRecord>| {
        let mut restarted = ChainSync::new(config(), NodeId::dummy(0));
        for (slot, record) in store.entries() {
            restarted.recover(*slot, record.clone());
        }
        restarted.recovered(T0);
        restarted.handle(T0, ChainSyncInput::Epoch(epoch_of(4)));
        restarted
    };
    let persist = |sync: &mut ChainSync, store: &mut PersistStore<Slot, LogRecord>| {
        for command in sync.poll_persists() {
            store.apply(command);
        }
    };

    let mut store = PersistStore::default();
    let mut sync = up_to_date(0, 4, 3);
    drain(&mut sync);
    persist(&mut sync, &mut store);
    anchor(&mut sync, 49);
    for slot in 50..53 {
        commit(&mut sync, slot);
        resolve(&mut sync, slot);
    }
    persist(&mut sync, &mut store);
    let emitted = entries(&drain(&mut sync));
    assert_eq!(emitted, (50..53).map(expected_entry).collect::<Vec<_>>());
    assert_eq!(
        store.entries().next().map(|(slot, _)| *slot),
        Some(Slot(50))
    );

    let mut restarted = restart(&store);
    let outputs = drain(&mut restarted);
    assert_eq!(entries(&outputs), emitted);
    assert_eq!(votes(&outputs), vec![vote(53)]);
    assert_eq!(restarted.metablock_tip(), Slot(53));
    assert_eq!(restarted.emit_tip(), Slot(53));
    // the boot anchor of the Ledger state (slot 52) is stale here
    anchor(&mut restarted, 52);
    assert_eq!(restarted.emit_tip(), Slot(53));

    // a crash before slot 50 chains: only the unchained commit 52 is stored
    let mut store = PersistStore::default();
    let mut sync = up_to_date(0, 4, 3);
    persist(&mut sync, &mut store);
    anchor(&mut sync, 49);
    commit(&mut sync, 52);
    persist(&mut sync, &mut store);
    let stored: Vec<Slot> = store.entries().map(|(slot, _)| *slot).collect();
    assert_eq!(stored, vec![Slot(52)]);
    let mut restarted = restart(&store);
    assert!(drain(&mut restarted).is_empty());
    assert_eq!(restarted.metablock_tip(), Slot(52));
    anchor(&mut restarted, 49);
    for slot in 50..53 {
        commit(&mut restarted, slot);
        resolve(&mut restarted, slot);
    }
    assert_eq!(
        entries(&drain(&mut restarted)),
        (50..53).map(expected_entry).collect::<Vec<_>>()
    );
}

#[test]
fn retention_bounds_the_log_and_its_store() {
    let mut store = PersistStore::default();
    let mut sync = ChainSync::new(
        ChainSyncConfig {
            retention: 4,
            ..config()
        },
        NodeId::dummy(0),
    );
    sync.handle(T0, ChainSyncInput::Epoch(epoch_of(4)));
    for slot in 0..20 {
        commit(&mut sync, slot);
        resolve(&mut sync, slot);
        for command in sync.poll_persists() {
            store.apply(command);
        }
    }
    assert_eq!(store.len(), 4);
    assert_eq!(sync.emitted.len(), 4);
    let kept: BTreeSet<Slot> = store.entries().map(|(slot, _)| *slot).collect();
    assert_eq!(kept, (16..20).map(Slot).collect());
}

// F-cs-cumulative: the sends of a node's own chain votes, with their
// recipients and repeat
fn vote_sends(outputs: &[ChainSyncOutput]) -> Vec<(ChainVote, Recipients, Option<RepeatUntil>)> {
    outputs
        .iter()
        .filter_map(|output| match output {
            ChainSyncOutput::Send(Outbound {
                to,
                message: ChainSyncMessage::ChainVote(vote),
                qos,
            }) => Some((*vote, to.clone(), qos.repeat_until)),
            _ => None,
        })
        .collect()
}

// a run of slots chained between two polls costs one vote, whatever its
// length: the vote for the last cap attests the chain below it
#[test]
fn a_run_chained_between_two_polls_gets_one_vote() {
    for run in [3u64, 300, 3_000] {
        let mut sync = node(0, 4);
        for slot in 0..run {
            commit(&mut sync, slot);
        }
        let outputs = drain(&mut sync);
        let sent = vote_sends(&outputs);
        assert_eq!(sent.len(), 1, "run = {run}");
        assert_eq!(sent[0].0, vote(run));
        assert_eq!(sent[0].2, Some(RepeatUntil::CapAdvanced(Slot(run - 1))));
        // slot by slot, each poll finds a new tip: one vote per slot
        for slot in run..run + 3 {
            commit(&mut sync, slot);
            assert_eq!(votes(&drain(&mut sync)), vec![vote(slot + 1)]);
        }
        // nothing new, no vote
        commit(&mut sync, run);
        assert!(votes(&drain(&mut sync)).is_empty());
    }
}

// votes at different caps of our chain: each counts for every cap up to its
// own, so the cert forms at the highest cap a quorum reaches
#[test]
fn votes_at_different_caps_of_our_chain_form_a_cert() {
    let mut sync = node(0, 4);
    for slot in 0..10 {
        commit(&mut sync, slot);
    }
    assert_eq!(votes(&drain(&mut sync)), vec![vote(10)]);
    receive(&mut sync, 1, ChainSyncMessage::ChainVote(vote(8)));
    assert!(certs(&drain(&mut sync)).is_empty());
    // ours at 10, validator 1 at 8, validator 2 at 6: a quorum of 3 at cap 6
    receive(&mut sync, 2, ChainSyncMessage::ChainVote(vote(6)));
    let formed = certs(&drain(&mut sync));
    assert_eq!(formed.len(), 1);
    assert_eq!(formed[0].vote, vote(6));
    assert_eq!(formed[0].signers.len(), 3);
    // validator 3 at 9: the third highest is now 8
    receive(&mut sync, 3, ChainSyncMessage::ChainVote(vote(9)));
    let formed = certs(&drain(&mut sync));
    assert_eq!(formed.len(), 1);
    assert_eq!(formed[0].vote, vote(8));
    let signers: Vec<usize> = formed[0].signers.iter().map(|index| index.get()).collect();
    assert_eq!(signers, vec![0, 1, 3]);

    // a vote for another chain at a cap we hold counts for nothing
    let mut sync = node(0, 4);
    for slot in 0..10 {
        commit(&mut sync, slot);
    }
    drain(&mut sync);
    receive(&mut sync, 1, ChainSyncMessage::ChainVote(vote(8)));
    let forged = ChainVote {
        cap: Slot(9),
        chain_hash: ChainHash([7; 32]),
    };
    receive(&mut sync, 2, ChainSyncMessage::ChainVote(forged));
    assert!(certs(&drain(&mut sync)).is_empty());
    assert_eq!(sync.latest_cert, Slot::FIRST);
}

// a vote above our tip cannot be checked: it counts once our chain reaches
// its cap, and only if our chain hashes to it there
#[test]
fn votes_above_our_tip_count_once_our_chain_reaches_them() {
    let mut sync = node(0, 4);
    for slot in 0..4 {
        commit(&mut sync, slot);
    }
    drain(&mut sync);
    receive(&mut sync, 1, ChainSyncMessage::ChainVote(vote(7)));
    receive(&mut sync, 2, ChainSyncMessage::ChainVote(vote(9)));
    let forged = ChainVote {
        cap: Slot(8),
        chain_hash: ChainHash([7; 32]),
    };
    receive(&mut sync, 3, ChainSyncMessage::ChainVote(forged));
    assert!(certs(&drain(&mut sync)).is_empty());
    // our tip reaches 7: ours, validator 1's vote at 7; validator 2's is
    // still above, validator 3's will never match
    for slot in 4..7 {
        commit(&mut sync, slot);
    }
    assert!(certs(&drain(&mut sync)).is_empty());
    for slot in 7..9 {
        commit(&mut sync, slot);
    }
    let formed = certs(&drain(&mut sync));
    assert_eq!(formed.last().expect("a cert").vote, vote(7));
    assert_eq!(sync.latest_cert, Slot(7));
}

// F-cs-cumulative: validators whose runs ended at four different slots each
// send one vote, so no cap has two votes for itself. Those ahead certify at
// once, at the highest cap of their chain that a quorum reaches. Those
// behind cannot check the higher votes; they get the votes at their own cap
// as answers to the repeats of their vote.
#[test]
fn validators_with_different_tips_agree_on_a_cap() {
    let tips = [(0u64, 10u64), (1, 11), (2, 12), (3, 14)];
    let mut net = Net::new(tips.map(|(id, tip)| (id, up_to_date(id, 4, tip))));
    net.settle();
    let certs_of = |net: &Net| -> Vec<u64> {
        let certs = net.nodes.values().map(|sync| sync.latest_cert.get());
        certs.collect()
    };
    // a quorum of 3 reaches cap 11; each node certifies what it can check
    assert_eq!(certs_of(&net), vec![0, 0, 10, 11]);
    // one vote each: nothing was echoed or answered
    assert_eq!(net.count("vote"), 4 * 3);

    // the refresh repeats each latest vote; those past its cap answer
    net.run(T0 + TimestampDelta::from_millis(2_500));
    assert_eq!(certs_of(&net), vec![10, 11, 11, 11]);
    for (id, tip) in tips {
        let cert = certs(&net.take(id)).last().cloned().expect("a cert");
        assert_eq!(cert.vote, vote(tip.min(11)), "node {id}");
        assert!(cert.signers.len() >= 3);
    }
    // two refreshes of 4 votes to 3 peers each, and per refresh an answer
    // from every validator past the repeated cap: 3 + 2 + 1
    let later = net.count("vote") - 4 * 3;
    assert!(later <= 2 * (4 * 3 + 6), "{later} votes");
}

// F-cs-cumulative: the latest votes of the others name three different
// caps, so no cap has f+1 votes for itself. The laggard aims at the cap
// f+1 vote at or beyond and takes the chain a responder serves up to the
// responder's own vote: the votes on that chain accept it up to the cap
// f+1 of them reach.
#[test]
fn a_lagging_node_catches_up_to_votes_at_different_caps() {
    let mut net = Net::new([
        (0, node(0, 4)),
        (1, up_to_date(1, 4, 20)),
        (2, up_to_date(2, 4, 22)),
        (3, up_to_date(3, 4, 24)),
    ]);
    net.run(T0 + TimestampDelta::from_millis(6_000));
    let lagging = &net.nodes[&0];
    // f+1 = 2 of the three reach cap 22
    assert_eq!(lagging.metablock_tip(), Slot(22));
    assert_eq!(lagging.emit_tip(), Slot(22));
    assert_eq!(lagging.committed_via_chain_sync(Slot(21)), Some(true));
    assert!(lagging.pulled.is_empty());
    // with the laggard's vote a quorum of 3 reaches cap 22, also at the
    // validator behind it (the votes for that very cap and the echo)
    for sync in net.nodes.values() {
        assert_eq!(sync.latest_cert, Slot(22));
    }
    // the first responder's chain ended below the cap f+1 reach; the
    // next one's ran to its own vote at 24
    assert!(net.count("metablock-req") >= 8);
}

// a single validator's vote for a far cap, with whatever hash and however
// often, starts no pull, no echo, no answer and no cert
#[test]
fn one_vote_for_a_far_cap_moves_nothing() {
    let mut sync = node(0, 4);
    for slot in 0..5 {
        commit(&mut sync, slot);
    }
    drain(&mut sync);
    for far in [6u64, 1_000, 2_999, 1_000_000] {
        let forged = ChainVote {
            cap: Slot(far),
            chain_hash: ChainHash([9; 32]),
        };
        for _ in 0..3 {
            receive(&mut sync, 1, ChainSyncMessage::ChainVote(forged));
        }
    }
    assert!(drain(&mut sync).is_empty());
    assert_eq!(sync.metablock_tip(), Slot(5));
    assert_eq!(sync.latest_cert, Slot::FIRST);
    assert!(sync.pull.is_none());
    assert_eq!(sync.out_of_reach(), None);
    // In a pull that f+1 others start it may be asked first (it votes
    // beyond the target), and its span runs to its vote within `span_tail`
    // of the target, no further; it serves nothing and is replaced
    let mut honest = up_to_date(3, 4, 12);
    drain(&mut honest);
    for from in [2, 3] {
        receive(&mut sync, from, ChainSyncMessage::ChainVote(vote(12)));
    }
    let mut now = T0;
    let mut asked = BTreeSet::new();
    for _ in 0..20 {
        for (to, slots) in metablock_requests(&mut sync) {
            assert!(slots.end.get() <= 12 + config().span_tail);
            asked.insert(to);
            if to == 1 {
                continue;
            }
            receive(&mut honest, 0, ChainSyncMessage::MetablockReq { slots });
            for output in drain(&mut honest) {
                if let ChainSyncOutput::Send(Outbound { message, .. }) = output {
                    receive(&mut sync, to, message);
                }
            }
        }
        if sync.metablock_tip() == Slot(12) {
            break;
        }
        now = now + config().pull_retry;
        sync.handle_due(now);
    }
    assert_eq!(sync.metablock_tip(), Slot(12));
    assert!(asked.contains(&1), "{asked:?}");
    assert!(now <= T0 + config().responder_timeout + config().pull_retry);
}

// F-cs-cumulative: a repeated vote below our tip is answered with our vote
// at its cap, to the repeating validator alone
#[test]
fn a_repeated_vote_below_our_latest_is_answered() {
    let mut sync = node(0, 8);
    for slot in 0..10 {
        commit(&mut sync, slot);
    }
    drain(&mut sync);
    let repeat = |sync: &mut ChainSync, at: Timestamp, vote: ChainVote| {
        let inbound = Inbound {
            sender: NodeId::dummy(1),
            message: ChainSyncMessage::ChainVote(vote),
        };
        sync.handle(at, ChainSyncInput::Received(inbound));
        vote_sends(&drain(sync))
    };
    // a first vote asks for nothing
    assert!(repeat(&mut sync, T0, vote(7)).is_empty());
    // its repeat: our vote at cap 7, once, not repeated
    let answer = repeat(&mut sync, T0, vote(7));
    assert_eq!(
        answer,
        vec![(vote(7), Recipients::Node(NodeId::dummy(1)), None)]
    );
    // at most one answer per vote_refresh
    assert!(repeat(&mut sync, T0, vote(7)).is_empty());
    let later = T0 + config().vote_refresh;
    assert_eq!(repeat(&mut sync, later, vote(7)).len(), 1);
    // a vote at our own cap needs none: our latest vote is that
    let later = later + config().vote_refresh;
    assert!(repeat(&mut sync, later, vote(10)).is_empty());
    assert!(repeat(&mut sync, later, vote(10)).is_empty());
    // once the validator votes beyond the cap, its old vote is not answered
    assert!(repeat(&mut sync, later, vote(9)).is_empty());
    assert!(repeat(&mut sync, later, vote(7)).is_empty());
    // a vote for another chain is never answered
    let forged = ChainVote {
        cap: Slot(3),
        chain_hash: ChainHash([7; 32]),
    };
    let mut sync = node(0, 8);
    for slot in 0..10 {
        commit(&mut sync, slot);
    }
    drain(&mut sync);
    assert!(repeat(&mut sync, T0, forged).is_empty());
    assert!(repeat(&mut sync, T0, forged).is_empty());
}

// only the highest own vote repeats, so that it can replace the earlier
// ones in the repeater: a vote below it is sent once
#[test]
fn only_the_highest_own_vote_repeats() {
    let mut sync = node(0, 4);
    // an echo above the tip, then the tip below it
    for from in [1, 2] {
        receive(&mut sync, from, ChainSyncMessage::ChainVote(vote(5)));
    }
    let echo = vote_sends(&drain(&mut sync));
    assert_eq!(echo.len(), 1);
    assert_eq!(
        (echo[0].0, echo[0].2),
        (vote(5), Some(RepeatUntil::CapAdvanced(Slot(4))))
    );
    commit(&mut sync, 0);
    let tip = vote_sends(&drain(&mut sync));
    assert_eq!(tip.len(), 1);
    assert_eq!((tip[0].0, tip[0].2), (vote(1), None));
    // past the echoed cap the tip vote is the highest again
    for slot in 1..6 {
        commit(&mut sync, slot);
    }
    let tip = vote_sends(&drain(&mut sync));
    assert_eq!(tip.len(), 1);
    assert_eq!(
        (tip[0].0, tip[0].2),
        (vote(6), Some(RepeatUntil::CapAdvanced(Slot(5))))
    );
    use monad_pq_api::network::Superseding as _;
    let key = |vote| ChainSyncMessage::ChainVote(vote).repeat_key();
    assert!(key(vote(6)).is_some());
    assert_eq!(key(vote(6)), key(vote(5)));
    let request = ChainSyncMessage::MetablockReq {
        slots: Slot(0)..Slot(3),
    };
    assert_eq!(request.repeat_key(), None);
}

// a restart votes the recovered tip again with the hash it voted before,
// and never another hash at a cap it voted
#[test]
fn a_restart_votes_its_tip_again_with_the_same_hash() {
    let mut sync = node(0, 4);
    let mut store = PersistStore::<Slot, LogRecord>::default();
    let mut voted: BTreeMap<Slot, ChainHash> = BTreeMap::new();
    let mut record = |outputs: &[ChainSyncOutput]| {
        for vote in votes(outputs) {
            let earlier = voted.insert(vote.cap, vote.chain_hash);
            assert!(earlier.is_none_or(|earlier| earlier == vote.chain_hash));
        }
    };
    // a run in one step, then slot by slot
    for slot in 0..40 {
        commit(&mut sync, slot);
        resolve(&mut sync, slot);
    }
    for command in sync.poll_persists() {
        store.apply(command);
    }
    record(&drain(&mut sync));
    for slot in 40..43 {
        commit(&mut sync, slot);
        resolve(&mut sync, slot);
        for command in sync.poll_persists() {
            store.apply(command);
        }
        record(&drain(&mut sync));
    }

    let mut restarted = ChainSync::new(config(), NodeId::dummy(0));
    for (slot, record) in store.entries() {
        restarted.recover(*slot, record.clone());
    }
    restarted.recovered(T0);
    restarted.handle(T0, ChainSyncInput::Epoch(epoch_of(4)));
    let outputs = drain(&mut restarted);
    assert_eq!(votes(&outputs), vec![vote(43)]);
    record(&outputs);
    for slot in 43..60 {
        commit(&mut restarted, slot);
    }
    let outputs = drain(&mut restarted);
    assert_eq!(votes(&outputs), vec![vote(60)]);
    record(&outputs);
}
