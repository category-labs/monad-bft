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

//! The declined and passive modes of an instance (design §4.2, §4.3; Lean
//! `QChorus.lean` guard table).

use std::sync::Arc;

use monad_mcp_cadence::stub::types::SignedProposalHeader;
use monad_mcp_epoch::stub::election::{Election, FixedProposerSchedule};

use super::{BotCast, DeclineSeed, Held, Participation, PqTimer, test_util::*};
use crate::{
    da::{PqDACommand, ProposalDAEvent},
    finalization::{PqEvent, PqPath},
    message::PqMessage,
    slot::evidence::Evidence,
    types::{Entry, NodeId, PathEntry, ProposalMap, TimestampDelta},
};

const N: u64 = 4;
const BOT: [Entry; 2] = [Entry::Bot, Entry::Bot];
const FAST_BOT: [PathEntry; 2] = [PathEntry::Fast(Entry::Bot), PathEntry::Fast(Entry::Bot)];

fn two_proposers() -> Arc<dyn Election + Send + Sync> {
    Arc::new(FixedProposerSchedule::new(vec![
        NodeId::dummy(0),
        NodeId::dummy(1),
    ]))
}

fn h(j: u64, byte: u8) -> SignedProposalHeader {
    header(SLOT, j, byte)
}

fn root(j: u64, byte: u8) -> Entry {
    Entry::Root(pid_of(&h(j, byte)))
}

fn slot() -> u64 {
    SLOT.get()
}

fn declined(seed_path: bool, finalized: Option<PqPath>) -> Harness {
    let seed = DeclineSeed {
        own_vote: Some(range_vote(0, slot() - 2, slot() + 1)),
        own_path_vote: seed_path.then(|| range_path_vote(0, slot(), slot() + 1)),
        finalized,
    };
    Harness::not_participating(0, N, two_proposers(), seed)
}

fn passive() -> Harness {
    let seed = DeclineSeed {
        own_vote: None,
        own_path_vote: None,
        finalized: None,
    };
    Harness::not_participating(0, N, two_proposers(), seed)
}

fn coda_sent(outs: &[Out]) -> bool {
    outs.iter()
        .any(|out| matches!(out, Out::Broadcast(PqMessage::Coda(_))))
}

fn finalized_sent(outs: &[Out]) -> Vec<ProposalMap<Entry>> {
    outs.iter()
        .filter_map(|out| match out {
            Out::Broadcast(PqMessage::Finalized(x)) => Some(x.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn a_declined_slot_takes_the_empty_outcome_steps() {
    let mut harness = declined(false, None);
    assert_eq!(harness.slot.participation(), Participation::Declined);
    assert!(harness.drain().is_empty(), "the seed sends nothing");
    // with our own range vote, two ⊥ votes make 2f+1 ⊥ everywhere
    let mut outs = harness.message(1, signed_vote(1, &BOT));
    outs.extend(harness.message(2, signed_vote(2, &BOT)));
    assert!(votes(&outs).is_empty(), "the vote is the decline");
    assert_eq!(
        path_votes(&outs)
            .iter()
            .map(|vote| vote.body.entries.clone())
            .collect::<Vec<_>>(),
        vec![ProposalMap::new(2, |j| FAST_BOT[j])]
    );
    // with our own path vote looped back, a range and a per-slot path vote
    // make 2f+1: finalize empty on the fast path
    harness.slot.inject_path_vote(
        NodeId::dummy(1),
        Held::Range(range_path_vote(1, slot(), slot() + 5)),
    );
    let outs = harness.drain();
    assert!(finals(&outs).is_empty());
    let outs = harness.message(2, signed_path_vote(2, &FAST_BOT));
    match finals(&outs)[..] {
        [
            PqEvent::Final {
                metablock,
                path: PqPath::Fast,
                path_votes,
                ..
            },
        ] => {
            assert_eq!(*metablock, metablock_of(&BOT));
            // the range path vote is not a per-slot proof
            assert!(path_votes.iter().all(|(id, _)| *id != NodeId::dummy(1)));
        }
        ref other => panic!("{other:?}"),
    }
    assert_eq!(finalized_sent(&outs), vec![metablock_of(&BOT)]);
    let mut outs = harness.message(1, PqMessage::Finalized(metablock_of(&BOT)));
    outs.extend(harness.message(2, PqMessage::Finalized(metablock_of(&BOT))));
    assert_eq!(halts(&outs).len(), 1);
    assert!(harness.slot.is_halted());
}

fn metablock_of(entries: &[Entry]) -> ProposalMap<Entry> {
    metablock(entries)
}

#[test]
fn a_declined_slot_drops_positive_votes_and_never_enters_coda() {
    let mut harness = declined(false, None);
    let r = root(0, 1);
    let mut outs = votes_from(&mut harness, &[1, 2, 3], &[r, Entry::Bot]);
    // a path vote with a fallback entry is not owed to a decliner either
    outs.extend(harness.message(
        1,
        signed_path_vote(1, &[PathEntry::Fallback(r), PathEntry::Fast(Entry::Bot)]),
    ));
    outs.extend(harness.timer(PqTimer::PathVoteGate));
    outs.extend(harness.timer(PqTimer::Adoption));
    assert!(path_votes(&outs).is_empty());
    assert!(da_commands(&outs).is_empty(), "no pull for a dropped vote");
    assert!(!coda_sent(&outs));
    assert!(!harness.slot.in_fallback());
    // the gadget finalizes and halts any meta-block
    let x = metablock(&[r, Entry::Bot]);
    let outs = harness.message(1, PqMessage::Finalized(x.clone()));
    assert!(finals(&outs).is_empty(), "f + 1 = 2 needed");
    let outs = harness.message(2, PqMessage::Finalized(x.clone()));
    assert!(matches!(
        finals(&outs)[..],
        [PqEvent::Final { metablock, path: PqPath::Gadget, .. }] if *metablock == x
    ));
    let pins: Vec<_> = da_commands(&outs)
        .into_iter()
        .filter(|command| matches!(command, PqDACommand::PinFinal { .. }))
        .collect();
    assert_eq!(pins.len(), 2, "the finalize side effects pin every index");
    assert_eq!(finalized_sent(&outs), vec![x.clone()]);
    // our own looped-back Finalized is the third: halt
    assert_eq!(halts(&outs).len(), 1);
    assert!(harness.message(3, PqMessage::Finalized(x)).is_empty());
}

fn votes_from(harness: &mut Harness, voters: &[u64], entries: &[Entry]) -> Vec<Out> {
    voters
        .iter()
        .flat_map(|voter| harness.message(*voter, signed_vote(*voter, entries)))
        .collect()
}

#[test]
fn a_seeded_path_vote_and_finalization_are_never_sent_again() {
    let mut harness = declined(true, Some(PqPath::Fast));
    let mut outs = votes_from(&mut harness, &[1, 2, 3], &BOT);
    for sender in 1..=3 {
        outs.extend(harness.message(sender, signed_path_vote(sender, &FAST_BOT)));
    }
    assert!(path_votes(&outs).is_empty());
    assert!(finals(&outs).is_empty());
    assert!(finalized_sent(&outs).is_empty());
    // the own Finalized counts toward the halt: two more make 2f+1
    let outs = harness.message(1, PqMessage::Finalized(metablock(&BOT)));
    assert!(halts(&outs).is_empty());
    let outs = harness.message(2, PqMessage::Finalized(metablock(&BOT)));
    assert_eq!(
        halts(&outs)
            .iter()
            .map(|halt| halt.path)
            .collect::<Vec<_>>(),
        vec![PqPath::Fast]
    );
}

#[test]
fn a_late_opener_finds_the_time_guards_passed() {
    let mut harness = declined(false, None);
    let r = root(0, 1);
    harness.slot.participate(DELTA * 3);
    let outs = harness.drain();
    assert!(
        outs.iter().all(|out| !matches!(out, Out::Timer(..))),
        "every guard passed: {outs:?}"
    );
    assert_eq!(harness.slot.participation(), Participation::Participating);
    // decoded already (the decode grace passed too); the retransmitted
    // positive votes now count, our own vote stays ⊥
    let mut outs = harness.da(0, ProposalDAEvent::HeaderSeen(h(0, 1)));
    outs.extend(harness.da(0, ProposalDAEvent::Decoded(pid_of(&h(0, 1)))));
    outs.extend(votes_from(&mut harness, &[1, 2], &[r, Entry::Bot]));
    assert!(votes(&outs).is_empty());
    let path = path_votes(&outs);
    assert_eq!(path.len(), 1);
    assert_eq!(
        path[0].body.entries,
        ProposalMap::new(2, |j| [PathEntry::Fallback(r), PathEntry::Fast(Entry::Bot)]
            [j])
    );
}

#[test]
fn an_early_late_opener_waits_out_the_rest_of_the_guards() {
    let mut harness = declined(false, None);
    let half = TimestampDelta::from_nanos(DELTA.as_nanos() / 2);
    harness.slot.participate(half);
    let outs = harness.drain();
    let timers: Vec<_> = outs
        .iter()
        .filter_map(|out| match out {
            Out::Timer(delta, timer) => Some((*delta, timer.clone())),
            _ => None,
        })
        .collect();
    let grace = config().decode_grace;
    assert_eq!(
        timers,
        vec![
            (half, PqTimer::PathVoteGate),
            (
                TimestampDelta::from_nanos((DELTA + grace).as_nanos() - half.as_nanos()),
                PqTimer::DecodeGrace
            ),
            (DELTA + half, PqTimer::Adoption),
        ],
        "no accountability for a slot that was not timely"
    );
}

#[test]
fn a_range_conflicting_with_a_per_slot_vote_is_evidence() {
    let mut harness = Harness::new(0, N, two_proposers());
    harness
        .slot
        .inject_vote(NodeId::dummy(3), Held::Range(range_vote(3, 0, 100)));
    // the same ⊥ in per-slot form is the same vote
    let outs = harness.message(3, signed_vote(3, &BOT));
    assert!(events(&outs).is_empty());
    let outs = harness.message(3, signed_vote(3, &[root(0, 1), Entry::Bot]));
    assert!(matches!(
        events(&outs)[..],
        [PqEvent::Evidence(Evidence::ConflictingRangeVote { signer, .. })] if *signer == NodeId::dummy(3)
    ));
    // and the other order, for path votes
    let fast = [PathEntry::Fast(root(0, 1)), PathEntry::Fast(Entry::Bot)];
    harness.message(2, signed_path_vote(2, &fast));
    harness
        .slot
        .inject_path_vote(NodeId::dummy(2), Held::Range(range_path_vote(2, 0, 100)));
    let outs = harness.drain();
    assert!(matches!(
        events(&outs)[..],
        [PqEvent::Evidence(Evidence::ConflictingRangePathVote { .. })]
    ));
}

#[test]
fn a_range_not_covering_the_slot_is_ignored() {
    let mut harness = Harness::new(0, N, two_proposers());
    harness.deadline();
    for sender in 1..=2 {
        harness.slot.inject_vote(
            NodeId::dummy(sender),
            Held::Range(range_vote(sender, 0, slot())),
        );
    }
    let outs = harness.drain();
    assert!(
        path_votes(&outs).is_empty(),
        "the ranges end below the slot"
    );
    // ranges covering it count as ⊥ votes of a participant's slot
    for sender in 1..=2 {
        harness.slot.inject_vote(
            NodeId::dummy(sender),
            Held::Range(range_vote(sender, slot(), slot() + 1)),
        );
    }
    let outs = harness.drain();
    assert_eq!(path_votes(&outs).len(), 1);
}

#[test]
fn a_passive_slot_only_runs_the_gadget() {
    let mut harness = passive();
    assert_eq!(harness.slot.participation(), Participation::Passive);
    let mut outs = votes_from(&mut harness, &[1, 2, 3], &BOT);
    for sender in 1..=3 {
        outs.extend(harness.message(sender, signed_path_vote(sender, &FAST_BOT)));
    }
    outs.extend(harness.deadline());
    assert!(votes(&outs).is_empty());
    assert!(path_votes(&outs).is_empty());
    assert!(
        finals(&outs).is_empty(),
        "no fast finalization while passive"
    );
    let mut outs = harness.message(1, PqMessage::Finalized(metablock(&BOT)));
    outs.extend(harness.message(2, PqMessage::Finalized(metablock(&BOT))));
    assert!(matches!(
        finals(&outs)[..],
        [PqEvent::Final {
            path: PqPath::Gadget,
            ..
        }]
    ));
    assert_eq!(finalized_sent(&outs).len(), 1);
    // with our own Finalized looped back: 2f+1
    assert_eq!(halts(&outs).len(), 1);
}

// ---- design §5: decline is control flow only. An opened slot's all-⊥
// messages, cast at or after the deadline, travel in the runtime's ranges
// like a declined slot's, and a peer's range counts like its per-slot form.

fn opened() -> Harness {
    Harness::with_ranges(0, N, two_proposers())
}

fn casts(outs: &[Out]) -> Vec<BotCast> {
    outs.iter()
        .filter_map(|out| match out {
            Out::Cast(cast) => Some(*cast),
            _ => None,
        })
        .collect()
}

fn broadcasts(outs: &[Out]) -> usize {
    outs.iter()
        .filter(|out| matches!(out, Out::Broadcast(_)))
        .count()
}

fn evidence(outs: &[Out]) -> Vec<&Evidence> {
    events(outs)
        .into_iter()
        .filter_map(|event| match event {
            PqEvent::Evidence(evidence) => Some(evidence),
            _ => None,
        })
        .collect()
}

#[test]
fn an_opened_slot_casts_its_empty_outcome_in_ranges() {
    let mut harness = opened();
    // no chunk by the deadline: the all-⊥ vote, in the own range only
    let outs = harness.deadline();
    assert_eq!(casts(&outs), vec![BotCast::Vote]);
    assert_eq!(broadcasts(&outs), 0, "{outs:?}");
    // the retransmission chain still runs (for DA's re-pulls) and repeats
    // nothing: the runtime retransmits the range
    assert!(
        outs.iter()
            .any(|out| matches!(out, Out::Timer(_, PqTimer::Retransmit(0))))
    );
    let outs = harness.timer(PqTimer::Retransmit(0));
    assert_eq!(broadcasts(&outs), 0, "{outs:?}");
    // with two ⊥ votes, 2f+1 ⊥ at every index: the all-fast-⊥ path vote,
    // in the range
    let mut outs = harness.message(1, signed_vote(1, &BOT));
    outs.extend(harness.message(2, signed_vote(2, &BOT)));
    assert_eq!(casts(&outs), vec![BotCast::PathVote]);
    assert_eq!(broadcasts(&outs), 0);
    // two path votes (a range and a per-slot one) and ours: empty, fast;
    // the own Finalized(empty) goes in the range and counts at once
    harness.slot.inject_path_vote(
        NodeId::dummy(1),
        Held::Range(range_path_vote(1, slot() - 3, slot() + 1)),
    );
    let mut outs = harness.drain();
    outs.extend(harness.message(2, signed_path_vote(2, &FAST_BOT)));
    assert_eq!(casts(&outs), vec![BotCast::Finalized]);
    assert_eq!(broadcasts(&outs), 0);
    assert!(matches!(
        finals(&outs)[..],
        [PqEvent::Final { metablock, path: PqPath::Fast, .. }] if *metablock == metablock_of(&BOT)
    ));
    let outs = harness.message(1, PqMessage::Finalized(metablock(&BOT)));
    assert!(halts(&outs).is_empty(), "ours and one: f + 1");
    let outs = harness.message(2, PqMessage::Finalized(metablock(&BOT)));
    assert_eq!(halts(&outs).len(), 1);
}

#[test]
fn a_vote_with_a_root_and_a_partial_path_vote_stay_per_slot() {
    let mut harness = opened();
    let r = root(0, 1);
    let mut outs = harness.chunk(0, &h(0, 1));
    outs.extend(harness.deadline());
    assert!(casts(&outs).is_empty());
    assert_eq!(votes(&outs).len(), 1, "a vote with a root");
    // f + 1 positive, one ⊥: the path vote has a fallback entry
    outs = votes_from(&mut harness, &[1], &[r, Entry::Bot]);
    outs.extend(votes_from(&mut harness, &[2], &BOT));
    outs.extend(harness.timer(PqTimer::PathVoteGate));
    outs.extend(harness.timer(PqTimer::DecodeGrace));
    assert!(casts(&outs).is_empty());
    assert_eq!(path_votes(&outs).len(), 1);
}

// a peer's range vote and its per-slot all-⊥ vote are one vote, in either
// order, and count exactly alike
#[test]
fn a_range_vote_counts_as_the_per_slot_all_bot_vote_in_either_order() {
    let s = slot();
    let one = NodeId::dummy(1);
    for range_first in [false, true] {
        let mut harness = opened();
        harness.deadline();
        let mut outs = Vec::new();
        for form in [range_first, !range_first] {
            match form {
                true => {
                    harness
                        .slot
                        .inject_vote(one, Held::Range(range_vote(1, s - 3, s + 2)));
                    outs.extend(harness.drain());
                }
                false => outs.extend(harness.message(1, signed_vote(1, &BOT))),
            }
        }
        assert!(evidence(&outs).is_empty(), "the same vote: {outs:?}");
        assert!(!harness.slot.wants_range_vote(&one));
        assert!(casts(&outs).is_empty(), "ours and 1's: two, not 2f+1");
        let outs = harness.message(2, signed_vote(2, &BOT));
        assert_eq!(
            casts(&outs),
            vec![BotCast::PathVote],
            "range first {range_first}"
        );
    }
    // whole runs with every peer in one form or the other: the same steps
    let run = |ranges: bool| {
        let mut harness = opened();
        let mut steps = vec![casts(&harness.deadline())];
        for sender in 1..=3u64 {
            let outs = match ranges {
                true => {
                    let id = NodeId::dummy(sender);
                    harness
                        .slot
                        .inject_vote(id, Held::Range(range_vote(sender, s, s + 1)));
                    harness.drain()
                }
                false => harness.message(sender, signed_vote(sender, &BOT)),
            };
            steps.push(casts(&outs));
        }
        for sender in 1..=3u64 {
            let outs = match ranges {
                true => {
                    let id = NodeId::dummy(sender);
                    let range = range_path_vote(sender, s, s + 1);
                    harness.slot.inject_path_vote(id, Held::Range(range));
                    harness.drain()
                }
                false => harness.message(sender, signed_path_vote(sender, &FAST_BOT)),
            };
            steps.push(casts(&outs));
            let finals: Vec<_> = finals(&outs)
                .into_iter()
                .map(|event| match event {
                    PqEvent::Final {
                        metablock, path, ..
                    } => (metablock.clone(), *path),
                    _ => unreachable!(),
                })
                .collect();
            steps.push(finals.iter().map(|_| BotCast::Finalized).collect());
            assert!(
                finals
                    .iter()
                    .all(|(x, path)| *x == metablock_of(&BOT) && *path == PqPath::Fast)
            );
        }
        steps
    };
    assert_eq!(run(false), run(true));
}

// one vote per sender and slot, the first taken, when a Byzantine sender
// sends both forms with different content
#[test]
fn a_byzantine_range_and_positive_vote_keep_the_first_and_convict() {
    let s = slot();
    let three = NodeId::dummy(3);
    let r = root(0, 1);
    let conflict = |outs: &[Out]| {
        matches!(
            evidence(outs)[..],
            [Evidence::ConflictingRangeVote { signer, .. }] if *signer == NodeId::dummy(3)
        )
    };
    // the positive vote first: it counts, the range is evidence only
    let mut harness = opened();
    harness.deadline();
    harness.message(1, signed_vote(1, &BOT));
    harness.message(3, signed_vote(3, &[r, Entry::Bot]));
    harness
        .slot
        .inject_vote(three, Held::Range(range_vote(3, s, s + 1)));
    let outs = harness.drain();
    assert!(conflict(&outs), "{outs:?}");
    assert!(casts(&outs).is_empty(), "index 0 has two ⊥ and a root");
    let outs = harness.timer(PqTimer::PathVoteGate);
    let path = path_votes(&outs);
    assert_eq!(path.len(), 1, "a per-slot path vote, not all-fast-⊥");
    assert_eq!(path[0].body.entries[0], PathEntry::Fallback(Entry::Bot));
    // the range first: it counts, the positive vote is evidence only
    let mut harness = opened();
    harness.deadline();
    harness.message(1, signed_vote(1, &BOT));
    harness
        .slot
        .inject_vote(three, Held::Range(range_vote(3, s - 1, s + 4)));
    let outs = harness.drain();
    assert_eq!(casts(&outs), vec![BotCast::PathVote]);
    let outs = harness.message(3, signed_vote(3, &[r, Entry::Bot]));
    assert!(conflict(&outs), "{outs:?}");
    assert!(casts(&outs).is_empty() && path_votes(&outs).is_empty());
}

// accountability reads the range form: an all-⊥ voter is a negative of
// partial dissemination and part of the vote dump
#[test]
fn accountability_counts_all_bot_votes_in_their_range_form() {
    let mut harness = opened();
    let r = root(0, 1);
    let mut outs = harness.da(0, ProposalDAEvent::HeaderSeen(h(0, 1)));
    outs.extend(harness.deadline());
    assert_eq!(casts(&outs), vec![BotCast::Vote]);
    harness.message(1, signed_vote(1, &[r, Entry::Bot]));
    harness
        .slot
        .inject_vote(NodeId::dummy(2), Held::Range(range_vote(2, 0, 100)));
    harness.drain();
    let outs = harness.timer(PqTimer::Accountability(0));
    let found = evidence(&outs);
    match found[..] {
        [
            Evidence::PartialDissemination {
                j: 0,
                negatives,
                negative_ranges,
                ..
            },
        ] => {
            assert!(negatives.is_empty());
            let senders: Vec<_> = negative_ranges.iter().map(|(id, _)| *id).collect();
            assert_eq!(senders, vec![NodeId::dummy(0), NodeId::dummy(2)]);
        }
        ref other => panic!("{other:?}"),
    }
    let outs = harness.timer(PqTimer::Accountability(1));
    let dump = evidence(&outs)
        .into_iter()
        .find_map(|evidence| match evidence {
            Evidence::VoteDump {
                votes, range_votes, ..
            } => Some((votes.len(), range_votes.len())),
            _ => None,
        });
    assert_eq!(dump, Some((1, 2)));
}
