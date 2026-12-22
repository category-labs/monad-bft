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

//! Messages under a forged sender. The transport takes the sender of a
//! frame from the frame and accepts it if it names a member
//! (deviation(F-sender-auth)), and `Finalized`, Coda and window messages and
//! chain votes carry no signature (deviation(F-cadence-unsigned)): whoever can
//! send frames to a validator can speak for any other in those messages.
//! `Swarm::inject` hands a message to a node past the network under a
//! claimed sender, as such an attacker would.
//!
//! The thresholds hold: a forger of at most f senders changes nothing, as f
//! Byzantine validators change nothing, and a forged vote or path vote fails
//! its signature whatever sender it claims. A forger of f+1 senders is
//! outside the fault model and breaks it: f+1 forged `Finalized` make a
//! validator finalize a metablock nobody decided, and f+1 forged chain votes
//! at every validator close the chain for good. The tests that state the
//! behaviour of an authenticated channel fail today and are ignored; next to
//! each, a test pins what happens instead.

use std::{collections::BTreeMap, time::Duration};

use monad_pq_api::{
    CommitPath, Entry, Lane, Lanes, Metablock, NodeId, Slot, Timestamp,
    chain_sync::{ChainHash, ChainSyncMessage, ChainVote},
};
use monad_pq_cadence::{CadenceWireMsg, LaneMessage, PathEntry, WindowMessage};
use monad_pq_coda::{Choice, CodaMessage, DUMMY_VIEW, Step};
use monad_pq_net::wire::WireMessage;
use monad_sim::{ClockDiff, Time};
use monad_sim_swarm::Swarm;

use crate::harness::{
    DropRule, SimMessage, SimNode, WindowOutcome, assert_blocks_agree, assert_commits_agree,
    assert_committed_on, assert_emitted_blocks_agree, assert_no_equivocation, assert_windows_agree,
    at_deadline, cadence_message, chain_sync_message, coda_statements, deadline_of_slot, drop_any,
    end_of, factory, node_config, reliable, start_swarm, summarize, validator, window_message,
    with_windows,
};

const SEED: u64 = 0x5900F;
const SLOTS: u64 = 60;
// the slot the forged Cadence messages speak of
const SLOT: Slot = Slot(20);
// They arrive this long before the slot's deadline: the slot is open (its
// window is), and nothing of it is on the wire yet (proposals are sealed
// 500 ms before the deadline, deviation(F-early-commit)).
const LEAD: Duration = Duration::from_millis(800);
// the forged chain votes name this cap, far past the run
const FORGED_CAP: Slot = Slot(100_000);

fn forge_time() -> Time {
    at_deadline(SLOT.0) - LEAD
}

fn cadence(message: CadenceWireMsg) -> SimMessage {
    cadence_message(message)
}

fn chain_vote(vote: ChainVote) -> SimMessage {
    chain_sync_message(ChainSyncMessage::ChainVote(vote))
}

// the metablock that excludes every lane: valid in shape, and never what a
// slot of this run decides
fn bottom(validators: u64) -> Metablock {
    let lanes = node_config(SEED, 0, validators).node.proposal.num_lanes;
    Lanes::new(lanes, |_| Entry::Excluded)
}

fn finalized_bottom(validators: u64) -> SimMessage {
    cadence(CadenceWireMsg::Finalized {
        slot: SLOT,
        metablock: bottom(validators),
    })
}

// the largest count below a third of the validators
fn f(validators: u64) -> u64 {
    (validators - 1) / 3
}

// `validators` correct validators on a 10 ms network; `forge` injects
fn run(validators: u64, forge: impl FnOnce(&mut Swarm<SimNode>)) -> Swarm<SimNode> {
    let nodes = (0..validators)
        .map(|id| validator(SEED, id, validators))
        .collect();
    let mut swarm = start_swarm(SEED, reliable(), nodes, None);
    forge(&mut swarm);
    swarm.run_until_time(end_of(SLOTS));
    swarm
}

// every validator commits every slot on the fast path, emits the same
// entries, and the slot the forgeries speak of includes proposals
fn assert_untouched(name: &str, swarm: &Swarm<SimNode>) {
    let summary = summarize(name, swarm);
    let blocks = assert_blocks_agree(swarm, Slot(SLOTS));
    assert_commits_agree(swarm);
    assert_no_equivocation(swarm);
    assert_committed_on(swarm, Slot(SLOTS), CommitPath::Fast);
    let included = blocks[&SLOT].entries.iter().filter(|e| e.is_included());
    assert!(included.count() > 0, "{SLOT:?} is empty\n{summary}");
    for id in swarm.node_ids() {
        let cap = swarm.with_node(&id, |node| node.agreed_cap());
        assert!(
            cap >= Slot(SLOTS / 2),
            "{id:?} agreed cap {cap:?}\n{summary}"
        );
        assert!(cap < FORGED_CAP, "{id:?} agreed cap {cap:?}\n{summary}");
    }
}

// to every validator: `message` as from each of the first `senders` other
// validators
fn forge_from_validators(
    swarm: &mut Swarm<SimNode>,
    validators: u64,
    senders: u64,
    at: Time,
    message: &SimMessage,
) {
    for to in 0..validators {
        let claimed = (0..validators)
            .filter(|id| *id != to)
            .take(senders as usize);
        for from in claimed {
            swarm.inject(at, &NodeId::dummy(to), NodeId::dummy(from), message.clone());
        }
    }
}

// The control of every test below: the forgeries reach an open slot in time.
// With f+1 senders the same injection takes effect (see the tests at the
// end), with f it does not.
#[test]
fn finalized_forged_from_f_senders_changes_nothing() {
    for validators in [4, 7] {
        let message = finalized_bottom(validators);
        let senders = f(validators);
        let swarm = run(validators, |swarm| {
            forge_from_validators(swarm, validators, senders, forge_time(), &message);
        });
        assert_untouched(&format!("spoofing finalized f {validators}"), &swarm);
    }
}

// a claimed sender outside the validator set has no seat, however many of
// them there are
#[test]
fn finalized_forged_from_non_validators_changes_nothing() {
    let validators = 4;
    let message = finalized_bottom(validators);
    let swarm = run(validators, |swarm| {
        for to in 0..validators {
            for stranger in validators..3 * validators {
                let (to, from) = (NodeId::dummy(to), NodeId::dummy(stranger));
                swarm.inject(forge_time(), &to, from, message.clone());
            }
        }
    });
    assert_untouched("spoofing finalized strangers", &swarm);
}

// Votes and path votes are signed: under any claimed sender, one signed
// with another key is dropped, and it does not take the seat of the claimed
// sender's own vote (deviation(F-dedup-first)). Here every validator gets,
// as from every other one, a vote of ⊥ for every lane and a path vote of
// fast ⊥, signed by a key outside the set: counted, either would exclude
// every lane of the slot.
#[test]
fn forged_votes_and_path_votes_fail_their_signature() {
    for validators in [4, 7] {
        let key = NodeId::dummy(validators + 7).keypair();
        let lanes = bottom(validators).size();
        let vote = cadence(CadenceWireMsg::signed_vote(SLOT, bottom(validators), &key));
        let fast_bottom = Lanes::new(lanes, |_| PathEntry::Fast(Entry::Excluded));
        let path_vote = cadence(CadenceWireMsg::signed_path_vote(SLOT, fast_bottom, &key));
        let swarm = run(validators, |swarm| {
            for message in [&vote, &path_vote] {
                let everyone = validators - 1;
                forge_from_validators(swarm, validators, everyone, forge_time(), message);
            }
        });
        assert_untouched(&format!("spoofing votes {validators}"), &swarm);
    }
}

// f forged chain votes for a cap far ahead, at every validator: below the
// f+1 that makes a validator echo a chain vote, so no cap moves
#[test]
fn chain_votes_forged_from_f_senders_change_nothing() {
    for validators in [4, 7] {
        let vote = chain_vote(ChainVote {
            cap: FORGED_CAP,
            chain_hash: ChainHash([0xF0; 32]),
        });
        let senders = f(validators);
        let swarm = run(validators, |swarm| {
            forge_from_validators(swarm, validators, senders, forge_time(), &vote);
        });
        assert_untouched(&format!("spoofing chain votes f {validators}"), &swarm);
    }
}

// Coda is signature-free too. A slot goes to Coda here as in coda.rs:
// validator 0's signed headers and chunks do not reach validators 2 and 3
// for slots 10..20. Throughout that window every validator gets, as from
// validator 1 and every 20 ms (so ahead of its real messages), for every
// slot that may be in Coda, every lane and the first two views: a VOTE-1
// (of ⊥ in the dummy view, of EMPTY after it), and an EMPTY VOTE-2,
// CANDIDATE and SAFE. One forged sender is one Byzantine validator (the
// first vote of a sender counts): Coda still decides, and everyone the same.
#[test]
fn coda_messages_forged_from_f_senders_keep_agreement() {
    let validators = 4;
    let (from, to) = (at_deadline(10), at_deadline(20));
    let starved = [NodeId::dummy(2), NodeId::dummy(3)];
    let withheld: DropRule = Box::new(move |link, message| {
        matches!(
            message.message,
            WireMessage::SignedHeader(_) | WireMessage::Chunk(_)
        ) && link.from == NodeId::dummy(0)
            && starved.contains(&link.to)
            && (from..to).contains(&link.now)
    });
    let nodes = (0..validators)
        .map(|id| validator(SEED, id, validators))
        .collect();
    let network = drop_any(reliable(), vec![withheld]);
    let mut swarm = start_swarm(SEED, network, nodes, None);

    let lanes = bottom(validators).size();
    // one message, for every lane
    let on_every_lane = |step, view, value| -> Vec<LaneMessage> {
        let message = CodaMessage { step, view, value };
        (0..lanes)
            .map(|lane| Lane::from_u8(lane as u8).expect("a lane"))
            .map(|lane| LaneMessage { lane, message })
            .collect()
    };
    let mut forged = Vec::new();
    for view in [DUMMY_VIEW, 1] {
        // an EMPTY vote is malformed in the dummy view, and would not count
        let first_vote = if view == DUMMY_VIEW {
            Choice::Value(Entry::Excluded)
        } else {
            Choice::Empty
        };
        forged.push(on_every_lane(Step::Vote1, view, first_vote));
        forged.push(on_every_lane(Step::Vote2, view, Choice::Empty));
        forged.push(on_every_lane(Step::Candidate, view + 1, Choice::Empty));
        forged.push(on_every_lane(Step::Safe, view + 1, Choice::Empty));
    }
    // Coda counts messages from the opening of the slot on, and validator 1
    // votes two deltas after the deadline: the forgeries come first
    let claimed = NodeId::dummy(1);
    let (slots, times) = (5..25, 40);
    for slot in slots.clone() {
        for step in 0..times {
            let at = at_deadline(slot) + Duration::from_millis(20 * step);
            for to in (0..validators)
                .map(NodeId::dummy)
                .filter(|to| *to != claimed)
            {
                for messages in &forged {
                    let messages = messages.clone();
                    let slot = Slot(slot);
                    let message = cadence(CadenceWireMsg::Coda { slot, messages });
                    swarm.inject(at, &to, claimed, message);
                }
            }
        }
    }
    let num_forged = slots.count() as u64 * times * forged.len() as u64;
    swarm.run_until_time(end_of(SLOTS));
    let summary = summarize("spoofing coda f", &swarm);

    assert_blocks_agree(&swarm, Slot(SLOTS));
    assert_commits_agree(&swarm);
    assert_no_equivocation(&swarm);
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            let coda = node.committed_on(CommitPath::Coda);
            assert!(!coda.is_empty(), "no Coda commit at {id:?}\n{summary}");
            // the forgeries were delivered, beside the real messages
            if id != claimed {
                assert!(node.delivered("coda") > num_forged, "{id:?}\n{summary}");
            }
        });
    }
}

// slots per window, and those up to the sync boundary
const WINDOW: (u64, u64) = (20, 16);

// wrong deadlines of the window from `first` on: the least and the largest
// there are, one before the natural deadline and one long after it
fn wrong_deadlines(first: u64) -> [Timestamp; 4] {
    [
        Timestamp::from_nanos(0),
        Timestamp::from_nanos(u128::MAX),
        deadline_of_slot(first - 1),
        deadline_of_slot(first + 100),
    ]
}

// which of the wrong deadlines the receivers are told
#[derive(Clone, Copy, Debug)]
enum Told {
    Different,
    Same(usize),
}

const TOLD: [Told; 5] = [
    Told::Different,
    Told::Same(0),
    Told::Same(1),
    Told::Same(2),
    Told::Same(3),
];

// The agreements on windows 1 and 2 with every step of Coda and `Finalized`
// forged as from validators 1..=f, the same f at every receiver, before and
// throughout them.
fn run_with_forged_windows(
    validators: u64,
    told: Told,
    offset_ms: impl Fn(u64) -> i128,
    rules: Vec<DropRule>,
) -> Swarm<SimNode> {
    let (slots, boundary) = WINDOW;
    let nodes = (0..validators)
        .map(|id| {
            let config = move || with_windows(node_config(SEED, id, validators), slots, boundary);
            SimNode::new(NodeId::dummy(id), factory(config))
                .with_clock_offset(ClockDiff(offset_ms(id) * 1_000_000))
        })
        .collect();
    let mut swarm = start_swarm(SEED, drop_any(reliable(), rules), nodes, None);

    let (from, until) = (at_deadline(boundary - 2), at_deadline(3 * slots));
    let throughout = (0..)
        .map(|step| from + Duration::from_millis(20 * step))
        .take_while(|at| *at < until);
    let times: Vec<Time> = [at_deadline(2)].into_iter().chain(throughout).collect();
    let claimed = 1..=f(validators);
    for to in 0..validators {
        let mut forged = Vec::new();
        for first in [slots, 2 * slots] {
            let deadline = wrong_deadlines(first)[match told {
                Told::Different => to as usize % 4,
                Told::Same(which) => which,
            }];
            let statements = coda_statements(deadline, deadline).into_iter();
            let coda = statements.map(WindowMessage::Coda);
            let all = coda.chain([WindowMessage::Finalized(deadline)]);
            forged.extend(all.map(|message| window_message(Slot(first), message)));
        }
        for at in &times {
            for from in claimed.clone().filter(|from| *from != to) {
                for message in &forged {
                    let (to, from) = (NodeId::dummy(to), NodeId::dummy(from));
                    swarm.inject(*at, &to, from, message.clone());
                }
            }
        }
    }
    // the slots a stall delayed still end in the run
    swarm.run_until_time(end_of(SLOTS) + Duration::from_secs(3));

    let name = format!("spoofing windows f {validators} {told:?}");
    let summary = summarize(&name, &swarm);
    let statements = coda_statements((), ()).len() as u64;
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for first in [slots, 2 * slots].map(Slot) {
                assert!(node.deadlines().contains_key(&first), "{id:?}\n{summary}");
            }
            if !claimed.clone().any(|from| NodeId::dummy(from) == id) {
                // one `Finalized` per window, time and claimed sender
                let forged = 2 * times.len() as u64 * f(validators);
                let (finalized, coda) = ("window-finalized", "window-coda");
                assert!(node.delivered(finalized) > forged, "{id:?}\n{summary}");
                let forged = forged * statements;
                assert!(node.delivered(coda) > forged, "{id:?}\n{summary}");
            }
        });
    }
    assert_blocks_agree(&swarm, Slot(SLOTS));
    assert_commits_agree(&swarm);
    assert_no_equivocation(&swarm);
    swarm
}

// the correct validators are those nobody forges
fn windows(swarm: &Swarm<SimNode>, validators: u64) -> BTreeMap<Slot, WindowOutcome> {
    let claimed: Vec<NodeId> = (1..=f(validators)).map(NodeId::dummy).collect();
    assert_windows_agree(swarm, WINDOW.0, |id| !claimed.contains(&id))
}

// Every correct validator votes for the natural deadline, so no other one
// may come out.
#[test]
fn window_messages_forged_from_f_senders_change_no_deadline() {
    for (validators, told) in [4, 7].into_iter().flat_map(|n| TOLD.map(|told| (n, told))) {
        let swarm = run_with_forged_windows(validators, told, |_| 0, Vec::new());
        assert_untouched(&format!("spoofing windows f {validators}"), &swarm);
        let windows = windows(&swarm, validators);
        for first in [WINDOW.0, 2 * WINDOW.0] {
            let outcome = &windows[&Slot(first)];
            assert_eq!(outcome.deadline, deadline_of_slot(first), "{outcome:?}");
        }
    }
}

// A partition holds the end of window 0 past the natural deadline of window
// 1, so each input is the validator's own clock plus delta, and they differ.
#[test]
fn window_messages_forged_from_f_senders_keep_the_deadline_in_range() {
    for (validators, told) in [4, 7].into_iter().flat_map(|n| TOLD.map(|told| (n, told))) {
        let half = NodeId::dummy(validators / 2);
        let (from, to) = (at_deadline(10), at_deadline(25));
        let split: DropRule = Box::new(move |link, _| {
            (link.from < half) != (link.to < half) && (from..to).contains(&link.now)
        });
        let offset_ms = |id| 20 * i128::from(id) - 60;
        let swarm = run_with_forged_windows(validators, told, offset_ms, vec![split]);
        let outcome = &windows(&swarm, validators)[&Slot(WINDOW.0)];
        let inputs = &outcome.inputs;
        assert!(inputs.start() < inputs.end(), "{outcome:?}");
        assert!(*inputs.start() > deadline_of_slot(WINDOW.0), "{outcome:?}");
    }
}

const TARGET: u64 = 3;

// `Finalized(⊥, .., ⊥)` of `SLOT` as from validators 0, 1 and 2, to
// validator 3 alone: f+1 = 3 senders at n = 7
fn forge_finalized_at_the_target() -> Swarm<SimNode> {
    let validators = 7;
    let message = finalized_bottom(validators);
    run(validators, |swarm| {
        for from in 0..f(validators) + 1 {
            let (to, from) = (NodeId::dummy(TARGET), NodeId::dummy(from));
            swarm.inject(forge_time(), &to, from, message.clone());
        }
    })
}

// What an authenticated channel gives: three messages nobody sent decide
// nothing. Today validator 3 finalizes the forged metablock through the
// halting gadget, 800 ms before the deadline, and the test fails with
// "NodeId(3) disagrees on Slot(20)" (the next test pins the details).
#[test]
#[ignore = "F-sender-auth, F-cadence-unsigned: Finalized is unsigned and the sender unauthenticated, so f+1 forged senders make a validator finalize their metablock"]
fn finalized_forged_from_f_plus_one_senders_changes_nothing() {
    let swarm = forge_finalized_at_the_target();
    assert_untouched("spoofing finalized f+1", &swarm);
}

// The same run, pinned as it is today. Validator 3 commits ⊥ for the slot
// on the halting gadget and emits an empty block; the six others commit the
// proposals on the fast path. Its own `Finalized(⊥)` is one sender at the
// others, below f+1, so it spreads no further. From that slot on its chain
// hash differs: it emits the same entries with other chain hashes, its
// chain votes match nobody's, and it never notices (nothing compares a
// chain against the certificates of the others while Cadence commits).
#[test]
fn finalized_forged_from_f_plus_one_senders_forks_the_target_today() {
    let swarm = forge_finalized_at_the_target();
    let summary = summarize("spoofing finalized f+1 today", &swarm);
    let target = NodeId::dummy(TARGET);
    let (forged, path) = swarm.with_node(&target, |node| node.commits()[&SLOT].clone());
    assert_eq!(forged, bottom(7), "{summary}");
    assert_eq!(path, CommitPath::HaltingGadget, "{summary}");
    let others: Vec<NodeId> = swarm
        .node_ids()
        .into_iter()
        .filter(|id| *id != target)
        .collect();
    for id in &others {
        let (metablock, path) = swarm.with_node(id, |node| node.commits()[&SLOT].clone());
        assert_ne!(metablock, forged, "{id:?}\n{summary}");
        assert_eq!(path, CommitPath::Fast, "{id:?}\n{summary}");
    }
    // the fork: equal entries before the slot, an empty block at it, and
    // another chain hash from it on
    let honest = swarm.with_node(&others[0], |node| node.blocks().clone());
    swarm.with_node(&target, |node| {
        for slot in (0..SLOTS).map(Slot) {
            let (own, other) = (&node.blocks()[&slot].entry, &honest[&slot].entry);
            if slot < SLOT {
                assert_eq!(own, other, "{slot:?}\n{summary}");
            } else {
                assert_ne!(own.chain_hash, other.chain_hash, "{slot:?}\n{summary}");
            }
            if slot > SLOT {
                assert_eq!(own.entries, other.entries, "{slot:?}\n{summary}");
            }
        }
        assert!(
            node.blocks()[&SLOT]
                .entry
                .entries
                .iter()
                .all(|e| !e.is_included())
        );
    });
}

// a chain vote for a cap far ahead with a hash of no chain, as from f+1
// validators, to every validator
fn forge_chain_votes_everywhere() -> Swarm<SimNode> {
    let validators = 4;
    let vote = chain_vote(ChainVote {
        cap: FORGED_CAP,
        chain_hash: ChainHash([0xF0; 32]),
    });
    run(validators, |swarm| {
        let senders = f(validators) + 1;
        forge_from_validators(swarm, validators, senders, forge_time(), &vote);
    })
}

// What an authenticated channel gives: the chain goes on. Today the test
// fails: no validator emits a block past the slots that were final at the
// forgery (the next test pins the details).
#[test]
#[ignore = "F-sender-auth, F-cs-echo-forged: chain votes are unsigned and echoed on f+1 without a chain behind them, so f+1 forged senders at every validator close the chain up to the forged cap"]
fn chain_votes_forged_from_f_plus_one_senders_change_nothing() {
    let swarm = forge_chain_votes_everywhere();
    assert_untouched("spoofing chain votes f+1", &swarm);
}

// The same run, pinned as it is today. Each validator sees f+1 matching
// votes for a cap above its tip and echoes them with a vote of its own, for
// a chain it does not have (deviation(F-cs-echo-above)). Those real votes
// are a quorum: every Chain Sync forms the certificate, every Cadence takes
// the cap as agreed and closes the slots below it. The slots that were not
// final yet would have to come from Chain Sync, which can pull no chain
// that hashes to the forged vote: the chain stops at every validator, for
// good, and safety holds.
#[test]
fn chain_votes_forged_from_f_plus_one_senders_stop_the_chain_today() {
    let swarm = forge_chain_votes_everywhere();
    let summary = summarize("spoofing chain votes f+1 today", &swarm);
    assert_emitted_blocks_agree(&swarm);
    assert_commits_agree(&swarm);
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            assert_eq!(node.agreed_cap(), FORGED_CAP, "{id:?}\n{summary}");
            // it echoed the forged vote itself
            assert!(node.sent("chain-vote") > 0, "{id:?}\n{summary}");
            let last = node.blocks().keys().next_back().copied();
            assert!(
                last < Some(Slot(SLOT.0 + 10)),
                "{id:?} at {last:?}\n{summary}"
            );
        });
    }
}
