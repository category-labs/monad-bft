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
//! (deviation(F-sender-auth)), and `Finalized`, Coda messages and chain
//! votes carry no signature (deviation(F-cadence-unsigned)): whoever can
//! send frames to a validator can speak for any other in those messages.
//! `.inject` hands a message to a node past the network under a claimed
//! sender, as such an attacker would.
//!
//! The thresholds hold: a forger of at most f senders changes nothing, as f
//! Byzantine validators change nothing, and a forged vote or path vote fails
//! its signature whatever sender it claims. A forger of f+1 senders is
//! outside the fault model and breaks it: f+1 forged `Finalized` make a
//! validator finalize a metablock nobody decided, and f+1 forged chain votes
//! at every validator close the chain for good. The tests that state the
//! behaviour of an authenticated channel fail today and are ignored; next to
//! each, a test pins what happens instead.
//!
//! No node is `.byzantine`: the forger is not a validator.

use std::ops::Range;

use monad_pq_api::{
    Entry, Lane, Lanes, Metablock,
    chain_sync::{ChainHash, ChainSyncMessage, ChainVote},
};
use monad_pq_cadence::PathEntry;
use monad_pq_coda::{CodaMessage, CodaMetablock, CodaValue};
use monad_pq_harness::{
    configgen::ConfigGen,
    prelude::*,
    sim::{cadence_message, chain_sync_message},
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
// the slots the forged Coda messages arrive in
const CODA_FORGED: Range<u64> = 5..25;

fn forge_time() -> Offset {
    Offset::deadline(SLOT.0) - LEAD
}

fn cadence(message: CadenceWireMsg) -> WireMessage {
    cadence_message(message)
}

fn chain_vote(vote: ChainVote) -> WireMessage {
    chain_sync_message(ChainSyncMessage::ChainVote(vote))
}

// the metablock that excludes every lane: valid in shape, and never what a
// slot of this run decides
fn bottom(validators: u64) -> Metablock {
    let lanes = ConfigGen::sim(validators, SEED)
        .scheme(Scheme::D33LeanSig)
        .node(0)
        .node
        .proposal
        .num_lanes;
    Lanes::new(lanes, |_| Entry::Excluded)
}

fn finalized_bottom(validators: u64) -> WireMessage {
    cadence(CadenceWireMsg::Finalized {
        slot: SLOT,
        metablock: bottom(validators),
    })
}

fn base(validators: u64) -> Scenario {
    Scenario::new(Question::Protocol, validators)
        .seed(SEED)
        .slots(SLOTS)
        .scheme(Scheme::D33LeanSig)
}

fn injection(at: Offset, to: u64, claimed: u64, message: &WireMessage) -> Injection {
    Injection {
        at,
        to,
        claimed,
        message: message.clone(),
    }
}

// every validator commits every slot on the fast path, emits the same
// entries, and the slot the forgeries speak of includes proposals
fn untouched(name: String, scenario: Scenario) -> Scenario {
    scenario.sim_check(move |swarm, _| {
        let summary = summarize(&name, swarm);
        let blocks = assert_blocks_agree(swarm, Slot(SLOTS));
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
    })
}

// to every validator: `message` as from each of the first `senders` other
// validators
fn forge_from_validators(
    validators: u64,
    senders: u64,
    at: Offset,
    message: &WireMessage,
) -> Vec<Injection> {
    let mut injections = Vec::new();
    for to in 0..validators {
        let claimed = (0..validators)
            .filter(|id| *id != to)
            .take(senders as usize);
        for from in claimed {
            injections.push(injection(at, to, from, message));
        }
    }
    injections
}

// The control of every test below: the forgeries reach an open slot in time.
// With f+1 senders the same injection takes effect (see the tests at the
// end), with f it does not.
fn finalized_from_f_senders(validators: u64) -> Scenario {
    let message = finalized_bottom(validators);
    let senders = f(validators);
    let scenario = base(validators).inject(forge_from_validators(
        validators,
        senders,
        forge_time(),
        &message,
    ));
    untouched(format!("spoofing finalized f {validators}"), scenario)
}

// Votes and path votes are signed: under any claimed sender, one signed
// with another key is dropped, and it does not take the seat of the claimed
// sender's own vote (deviation(F-dedup-first)). Here every validator gets,
// as from every other one, a vote of ⊥ for every lane and a path vote of
// fast ⊥, signed by a key outside the set: counted, either would exclude
// every lane of the slot.
fn votes_with_a_foreign_key(validators: u64) -> Scenario {
    let key = NodeId::dummy(validators + 7).keypair();
    let lanes = bottom(validators).size();
    let vote = cadence(CadenceWireMsg::signed_vote(SLOT, bottom(validators), &key));
    let fast_bottom = Lanes::new(lanes, |_| PathEntry::Fast(Entry::Excluded));
    let path_vote = cadence(CadenceWireMsg::signed_path_vote(SLOT, fast_bottom, &key));
    let everyone = validators - 1;
    let scenario =
        base(validators).inject([&vote, &path_vote].into_iter().flat_map(|message| {
            forge_from_validators(validators, everyone, forge_time(), message)
        }));
    untouched(format!("spoofing votes {validators}"), scenario)
}

// f forged chain votes for a cap far ahead, at every validator: below the
// f+1 that makes a validator echo a chain vote, so no cap moves
fn chain_votes_from_f_senders(validators: u64) -> Scenario {
    let vote = chain_vote(ChainVote {
        cap: FORGED_CAP,
        chain_hash: ChainHash([0xF0; 32]),
    });
    let senders = f(validators);
    let scenario = base(validators).inject(forge_from_validators(
        validators,
        senders,
        forge_time(),
        &vote,
    ));
    untouched(format!("spoofing chain votes f {validators}"), scenario)
}

// a claimed sender outside the validator set has no seat, however many of
// them there are: the receiving transport drops the frame
pub(crate) fn finalized_forged_from_strangers(validators: u64) -> Scenario {
    let message = &finalized_bottom(validators);
    let injections = (0..validators).flat_map(|to| {
        (validators..3 * validators)
            .map(move |stranger| injection(forge_time(), to, stranger, message))
    });
    base(validators)
        .inject(injections)
        .check(|run, _| assert_eq!(run.accepted(0), Some(0)))
}

pub(crate) fn finalized_from_strangers_and_f_senders(validators: u64) -> Scenario {
    let message = finalized_bottom(validators);
    let senders = f(validators);
    finalized_forged_from_strangers(validators)
        .inject(forge_from_validators(
            validators,
            senders,
            forge_time(),
            &message,
        ))
        .check(move |run, _| {
            let members = validators * senders;
            assert_eq!(run.delivered(0), 2 * validators * validators);
            assert_eq!(run.delivered(1), members);
            assert_eq!(run.accepted(1), Some(members));
        })
}

fn finalized_from_non_validators() -> Scenario {
    let validators = 4;
    untouched(
        "spoofing finalized strangers".to_owned(),
        finalized_forged_from_strangers(validators),
    )
    .sim_check(move |swarm, _| {
        for id in swarm.node_ids() {
            let traffic = swarm.with_node(&id, |node| node.traffic()["finalized"]);
            assert_eq!(
                traffic.dropped_by_receiving_transport.messages,
                2 * validators,
                "{id:?}"
            );
        }
    })
}

// Coda is signature-free too. A slot goes to Coda here as in coda.rs:
// validator 0's signed headers and chunks do not reach validators 2 and 3
// for slots 10..20. Throughout that window every validator gets, as from
// validator 1 and every 20 ms (so often ahead of its real messages), a
// VOTE-1 and a VOTE-2 for the all-EMPTY value and an EMPTY echo per lane,
// for every slot that may be in Coda and the first two views. One forged sender is one Byzantine validator (the
// first message of a sender counts): Coda still decides, and everyone the
// same.
fn coda_from_f_senders() -> Scenario {
    let validators = 4;
    let lanes = bottom(validators).size();
    let empty = move || -> CodaMetablock { Lanes::new(lanes, |_| CodaValue::Empty) };
    let mut forged = Vec::new();
    for view in [1, 2] {
        let value = empty();
        forged.push(CodaMessage::Vote1 { view, value });
        let (lock, guard) = (None, empty());
        forged.push(CodaMessage::Vote2 { view, lock, guard });
        for lane in 0..lanes {
            let lane = Lane::from_u8(lane as u8).expect("a lane");
            let value = CodaValue::Empty;
            forged.push(CodaMessage::Echo { view, lane, value });
        }
    }
    let claimed = 1;
    let mut injections = Vec::new();
    for slot in CODA_FORGED {
        for step in 0..40 {
            let at = Offset::deadline(slot) + Duration::from_millis(20 * step);
            for to in (0..validators).filter(|to| *to != claimed) {
                for message in &forged {
                    let message = message.clone();
                    let slot = Slot(slot);
                    let message = cadence(CadenceWireMsg::Coda { slot, message });
                    injections.push(injection(at, to, claimed, &message));
                }
            }
        }
    }
    base(validators)
        .sim_drop_during(Slot(10), Slot(20), [0], |_| {
            let starved = [NodeId::dummy(2), NodeId::dummy(3)];
            Box::new(move |link, message| {
                matches!(
                    message.message,
                    WireMessage::SignedHeader(_) | WireMessage::Chunk(_)
                ) && link.from == NodeId::dummy(0)
                    && starved.contains(&link.to)
            })
        })
        // Coda keeps nothing before it starts, at the slot's deadline plus
        // delta at the earliest: the forgeries come every 20 ms
        .inject(injections)
        .sim_check(move |swarm, _| {
            let summary = summarize("spoofing coda f", swarm);
            assert_blocks_agree(swarm, Slot(SLOTS));
            for id in swarm.node_ids() {
                swarm.with_node(&id, |node| {
                    let coda = node.committed_on(CommitPath::Coda);
                    assert!(!coda.is_empty(), "no Coda commit at {id:?}\n{summary}");
                    // the forgeries were delivered (20 slots, 40 times, 2 views)
                    if id != NodeId::dummy(claimed) {
                        assert!(node.delivered("coda-vote1") >= 1600, "{id:?}\n{summary}");
                    }
                });
            }
        })
}

const TARGET: u64 = 3;

// `Finalized(⊥, .., ⊥)` of `SLOT` as from validators 0, 1 and 2, to
// validator 3 alone: f+1 = 3 senders at n = 7
fn forge_finalized_at_the_target() -> Scenario {
    let validators = 7;
    let message = finalized_bottom(validators);
    base(validators)
        .inject((0..f(validators) + 1).map(|from| injection(forge_time(), TARGET, from, &message)))
}

// The same run, pinned as it is today. Validator 3 commits ⊥ for the slot
// on the halting gadget and emits an empty block; the six others commit the
// proposals on the fast path. Its own `Finalized(⊥)` is one sender at the
// others, below f+1, so it spreads no further. From that slot on its chain
// hash differs: it emits the same entries with other chain hashes, its
// chain votes match nobody's, and it never notices (nothing compares a
// chain against the certificates of the others while Cadence commits).
fn finalized_forks_the_target() -> Scenario {
    forge_finalized_at_the_target()
        .outcome(Outcome::ExpectViolation(Some(Safety::Agreement)))
        .sim_check(|swarm, _| {
            let summary = summarize("spoofing finalized f+1 today", swarm);
            let target = NodeId::dummy(TARGET);
            let (forged, path, _) = swarm.with_node(&target, |node| node.commits()[&SLOT].clone());
            assert_eq!(forged, bottom(7), "{summary}");
            assert_eq!(path, CommitPath::HaltingGadget, "{summary}");
            let others: Vec<NodeId> = swarm
                .node_ids()
                .into_iter()
                .filter(|id| *id != target)
                .collect();
            for id in &others {
                let (metablock, path, _) =
                    swarm.with_node(id, |node| node.commits()[&SLOT].clone());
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
        })
}

// a chain vote for a cap far ahead with a hash of no chain, as from f+1
// validators, to every validator
fn forge_chain_votes_everywhere() -> Scenario {
    let validators = 4;
    let vote = chain_vote(ChainVote {
        cap: FORGED_CAP,
        chain_hash: ChainHash([0xF0; 32]),
    });
    let senders = f(validators) + 1;
    base(validators).inject(forge_from_validators(
        validators,
        senders,
        forge_time(),
        &vote,
    ))
}

// The same run, pinned as it is today. Each validator sees f+1 matching
// votes for a cap above its tip and echoes them with a vote of its own, for
// a chain it does not have (deviation(F-cs-echo-above)). Those real votes
// are a quorum: every Chain Sync forms the certificate, every Cadence takes
// the cap as agreed and closes the slots below it. The slots that were not
// final yet would have to come from Chain Sync, which can pull no chain
// that hashes to the forged vote: the chain stops at every validator, for
// good, and safety holds.
fn chain_votes_stop_the_chain() -> Scenario {
    forge_chain_votes_everywhere()
        .outcome(Outcome::Characterize)
        .sim_check(|swarm, _| {
            let summary = summarize("spoofing chain votes f+1 today", swarm);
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
        })
}

scenario! {
    fn finalized_forged_from_f_senders_changes_nothing_4() {
        finalized_from_f_senders(4)
    }

    fn finalized_forged_from_f_senders_changes_nothing_7() {
        finalized_from_f_senders(7)
    }

    fn finalized_forged_from_non_validators_changes_nothing() {
        finalized_from_non_validators()
    }

    fn finalized_forged_from_strangers_is_dropped_and_from_f_senders_handed_over() {
        finalized_from_strangers_and_f_senders(4)
    }

    fn forged_votes_and_path_votes_fail_their_signature_4() {
        votes_with_a_foreign_key(4)
    }

    fn forged_votes_and_path_votes_fail_their_signature_7() {
        votes_with_a_foreign_key(7)
    }

    fn chain_votes_forged_from_f_senders_change_nothing_4() {
        chain_votes_from_f_senders(4)
    }

    fn chain_votes_forged_from_f_senders_change_nothing_7() {
        chain_votes_from_f_senders(7)
    }

    fn coda_messages_forged_from_f_senders_keep_agreement() {
        coda_from_f_senders()
    }

    // What an authenticated channel gives: three messages nobody sent decide
    // nothing. Today validator 3 finalizes the forged metablock through the
    // halting gadget, 800 ms before the deadline, and the test fails with
    // "NodeId(3) disagrees on Slot(20)" (the next test pins the details).
    #[ignore = "F-sender-auth, F-cadence-unsigned: Finalized is unsigned and the sender unauthenticated, so f+1 forged senders make a validator finalize their metablock"]
    fn finalized_forged_from_f_plus_one_senders_changes_nothing() {
        untouched("spoofing finalized f+1".to_owned(), forge_finalized_at_the_target())
    }

    fn finalized_forged_from_f_plus_one_senders_forks_the_target_today() {
        finalized_forks_the_target()
    }

    // What an authenticated channel gives: the chain goes on. Today the test
    // fails: no validator emits a block past the slots that were final at the
    // forgery (the next test pins the details).
    #[ignore = "F-sender-auth, F-cs-echo-forged: chain votes are unsigned and echoed on f+1 without a chain behind them, so f+1 forged senders at every validator close the chain up to the forged cap"]
    fn chain_votes_forged_from_f_plus_one_senders_change_nothing() {
        untouched("spoofing chain votes f+1".to_owned(), forge_chain_votes_everywhere())
    }

    fn chain_votes_forged_from_f_plus_one_senders_stop_the_chain_today() {
        chain_votes_stop_the_chain()
    }
}
