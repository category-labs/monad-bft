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

//! Gadget and combination attacks at n = 4: ⊥ votes, steered Coda inputs and lone `Finalized`.

use std::{collections::BTreeSet, ops::Range};

use monad_mcp_common::stub::KeyPair;
use monad_pq_api::{Entry, Lane, Lanes, Metablock, ProposalId};
use monad_pq_cadence::PathEntry;
use monad_pq_coda::{CodaMessage, CodaValue};
use monad_pq_harness::prelude::*;

use crate::{
    da::{committed, pulls},
    rules::{
        Heard, bottom, epoch, fabricated, finalized, hear, heard_from, ids, injection, pid_of,
        sent_cadence, untouched,
    },
    spoofing::forge_from_validators,
};

const SEED: u64 = 0x6AD6;
const SLOTS: u64 = 60;
const SCHEME: Scheme = Scheme::D33LeanSig;
const WINDOW: Range<u64> = 20..30;
const SLOT: Slot = Slot(20);
const LEAD: Duration = Duration::from_millis(800);

fn base() -> Scenario {
    Scenario::new(Question::Protocol, 4)
        .seed(SEED)
        .slots(SLOTS)
        .scheme(SCHEME)
}

fn window() -> impl Iterator<Item = Slot> {
    WINDOW.map(Slot)
}

fn the_epoch() -> EpochHandle {
    epoch(4, SEED, SCHEME)
}

fn occupied_lanes(slot: Slot) -> Vec<Lane> {
    let occupancy = the_epoch()
        .proposers_at(slot)
        .expect("in the epoch")
        .occupancy();
    occupancy
        .indexed_iter()
        .filter(|(_, occupied)| **occupied)
        .map(|(lane, _)| lane)
        .collect()
}

fn others(node: u64) -> Vec<u64> {
    (0..4).filter(|id| *id != node).collect()
}

fn equivocated(seen: &Equivocations) -> Vec<(Slot, Lane, ProposalId, ProposalId)> {
    let seen = seen.lock().expect("not poisoned");
    seen.iter()
        .filter(|((slot, _), _)| WINDOW.contains(&slot.0))
        .filter_map(|((slot, lane), pids)| match pids {
            (Some(a), Some(b)) => {
                let lane = Lane::from_u8(*lane as u8).expect("a lane");
                Some((*slot, lane, pid_of(*a), pid_of(*b)))
            }
            _ => None,
        })
        .collect()
}

const LIAR: u64 = 3;
const SLOW: u64 = 2;

struct BottomVoter {
    inner: NodeRouter,
    key: KeyPair,
    peers: Vec<NodeId>,
}

impl<W> Router<W> for BottomVoter {
    fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
        if let Some(CadenceWireMsg::Vote { slot, entries, .. }) = outbound_cadence(&effect)
            && WINDOW.contains(&slot.0)
        {
            let bottom = entries.clone().map(|_| Entry::Excluded);
            let vote = CadenceWireMsg::signed_vote(*slot, bottom, &self.key);
            send_cadence(sink, self.peers.clone(), vote);
            return;
        }
        self.inner.route(now, effect, sink);
    }
}

fn fast_lanes(swarm: &Swarm<SimNode>) -> (usize, usize) {
    let (mut fast, mut total) = (0, 0);
    for slot in window() {
        for id in others(LIAR) {
            swarm.with_node(&NodeId::dummy(id), |node| {
                for lane in occupied_lanes(slot) {
                    let (entry, path, _) = committed(node, slot, lane);
                    total += 1;
                    fast += usize::from(path == CommitPath::Fast && entry.is_included());
                }
            });
        }
    }
    (fast, total)
}

fn bottom_votes(liar: bool, slow: bool) -> Scenario {
    let mut scenario = base();
    if liar {
        scenario = scenario.behavior(LIAR, |inner, config, _| BottomVoter {
            inner,
            key: config.node.cadence_key_pair.clone(),
            peers: ids(others(LIAR)),
        });
    }
    if slow {
        let window = Slot(WINDOW.start - 5)..Slot(WINDOW.end);
        scenario = scenario.late_votes(window, SLOW, Duration::from_secs(1));
    }
    let heard = Heard::default();
    hear(scenario, &others(LIAR), &heard).sim_check(move |_, _| {
        for slot in window() {
            for victim in others(LIAR) {
                let first = heard_from(&heard, victim, LIAR, "vote", slot);
                let bottom = match first.first() {
                    Some((_, CadenceWireMsg::Vote { entries, .. })) => {
                        entries.iter().all(|e| !e.is_included())
                    }
                    other => panic!("{victim} heard {other:?} from {LIAR} at {slot:?}"),
                };
                assert_eq!(bottom, liar, "{victim} at {slot:?}");
            }
        }
    })
}

fn fast_share(liar: bool, slow: bool, all_fast: bool) -> Scenario {
    bottom_votes(liar, slow).sim_check(move |swarm, _| {
        let summary = summarize("bottom votes", swarm);
        let (fast, total) = fast_lanes(swarm);
        assert!(total >= 3 * WINDOW.count(), "{total}");
        let expected = if all_fast { total } else { 0 };
        assert_eq!(fast, expected, "{fast} of {total} fast\n{summary}");
        assert_blocks_agree(swarm, Slot(SLOTS));
        for slot in window() {
            for id in others(LIAR) {
                swarm.with_node(&NodeId::dummy(id), |node| {
                    for lane in occupied_lanes(slot) {
                        let (entry, _, _) = committed(node, slot, lane);
                        assert!(entry.is_included(), "{id} {slot:?} {lane:?}\n{summary}");
                    }
                });
            }
        }
    })
}

const TIE_ATTACKER: u64 = 0;
const STEERED: u64 = 3;
const STEER_BY: Duration = Duration::from_millis(2);

fn coda_input(node: &SimNode, slot: Slot, lane: Lane) -> Option<CodaValue> {
    sent_cadence(node, "coda-vote1", slot)
        .into_iter()
        .find_map(|message| match message {
            CadenceWireMsg::Coda {
                message: CodaMessage::Vote1 { view: 1, value },
                ..
            } => Some(value[lane]),
            _ => None,
        })
}

fn path_entry(node: &SimNode, slot: Slot, lane: Lane) -> PathEntry {
    match sent_cadence(node, "path-vote", slot).pop() {
        Some(CadenceWireMsg::PathVote { entries, .. }) => entries[lane],
        other => panic!("{other:?}"),
    }
}

fn delayed_path_votes_to(node: &SimNode, to: u64, slot: Slot) -> usize {
    node.sends()
        .iter()
        .filter(|sent| sent.kind == "path-vote" && message_slot(&sent.message) == Some(slot))
        .flat_map(|sent| sent.to.iter().map(move |(id, at)| (sent.at, *id, *at)))
        .filter(|(sent_at, id, at)| {
            *id == NodeId::dummy(to) && at.0 - sent_at.0 >= STEER_BY.as_nanos() as i128
        })
        .count()
}

fn tie(steer: bool) -> Scenario {
    let seen = Equivocations::default();
    let read = seen.clone();
    let split = Equivocation::new(ids([2, 3]), |slot| WINDOW.contains(&slot.0), seen);
    let mut scenario = base().behavior(TIE_ATTACKER, move |inner, config, epoch| {
        split.wrap(inner, config, epoch)
    });
    if steer {
        scenario = scenario.delay(
            Slot(WINDOW.start - 5)..Slot(WINDOW.end + 2),
            [TIE_ATTACKER],
            [STEERED],
            ["path-vote"],
            STEER_BY,
        );
    }
    scenario.sim_check(move |swarm, _| {
        let summary = summarize("tie", swarm);
        let equivocated = equivocated(&read);
        assert_eq!(equivocated.len(), WINDOW.count(), "{equivocated:?}");
        let blocks = assert_blocks_agree(swarm, Slot(SLOTS));
        for (slot, lane, a, b) in equivocated {
            let [root_a, root_b] = [a, b].map(Entry::Included);
            let [input_a, input_b] = [a, b].map(|pid| CodaValue::Value(Some(pid)));
            let delayed = swarm.with_node(&NodeId::dummy(TIE_ATTACKER), |node| {
                delayed_path_votes_to(node, STEERED, slot)
            });
            assert_eq!(delayed > 0, steer, "{slot:?}");
            for (id, root) in [(1, root_a), (2, root_b), (3, root_b)] {
                swarm.with_node(&NodeId::dummy(id), |node| {
                    let entry = path_entry(node, slot, lane);
                    assert_eq!(entry, PathEntry::Fallback(root), "{id} {slot:?}\n{summary}");
                    let input = coda_input(node, slot, lane);
                    let expected = if steer && id == STEERED {
                        input_b
                    } else {
                        input_a
                    };
                    assert_eq!(input, Some(expected), "{id} {slot:?}\n{summary}");
                    let (_, path, _) = committed(node, slot, lane);
                    assert_eq!(path, CommitPath::Coda, "{id} {slot:?}");
                });
            }
            assert_eq!(blocks[&slot].entries[lane], root_a, "{slot:?}\n{summary}");
        }
    })
}

const TIPPER: u64 = 3;
const TIPPED: u64 = 0;

fn tip(senders: &[u64]) -> Scenario {
    let message = finalized(SLOT, bottom(&the_epoch(), SLOT));
    let at = Offset::deadline(SLOT.0) - LEAD;
    let injections = senders
        .iter()
        .map(|from| injection(at, TIPPED, *from, &message));
    let count = senders.len() as u64;
    let scenario = base()
        .byzantine(TIPPER)
        .inject(injections)
        .check(move |run, _| assert_eq!(run.delivered(0), count));
    let heard = Heard::default();
    let senders = senders.to_vec();
    hear(scenario, &[TIPPED], &heard).sim_check(move |_, _| {
        for &from in &senders {
            let first = heard_from(&heard, TIPPED, from, "finalized", SLOT);
            match first.first() {
                Some((_, CadenceWireMsg::Finalized { metablock, .. })) => {
                    assert!(metablock.iter().all(|e| !e.is_included()), "{from}");
                }
                other => panic!("{TIPPED} heard {other:?} from {from}"),
            }
        }
    })
}

fn tipped_commit(swarm: &Swarm<SimNode>) -> (Metablock, CommitPath) {
    swarm.with_node(&NodeId::dummy(TIPPED), |node| {
        let (metablock, path, _) = node.commits()[&SLOT].clone();
        (metablock, path)
    })
}

fn never_tips() -> Scenario {
    tip(&[TIPPER])
        .rule(Rule {
            name: "path votes reach the laggard late".to_owned(),
            window: Slot(SLOT.0 - 10)..Slot(SLOT.0 + 5),
            matcher: Match::any()
                .from(others(TIPPED))
                .to([TIPPED])
                .kinds(["path-vote"])
                .about(SLOT..Slot(SLOT.0 + 1)),
            action: Action::Delay(Duration::from_secs(1)),
        })
        .sim_check(|swarm, _| {
            let summary = summarize("never tips", swarm);
            let blocks = assert_blocks_agree(swarm, Slot(SLOTS));
            let (metablock, path) = tipped_commit(swarm);
            assert_eq!(path, CommitPath::HaltingGadget, "{summary}");
            assert_eq!(metablock, blocks[&SLOT].entries, "{summary}");
            assert!(metablock.iter().any(|e| e.is_included()), "{summary}");
        })
}

fn tipped_by_f_plus_one() -> Scenario {
    tip(&[TIPPER, 1])
}

fn tips() -> Scenario {
    tipped_by_f_plus_one()
        .outcome(Outcome::ExpectViolation(Some(Safety::Agreement)))
        .sim_check(|swarm, _| {
            let summary = summarize("tips", swarm);
            let (metablock, path) = tipped_commit(swarm);
            assert_eq!(path, CommitPath::HaltingGadget, "{summary}");
            assert_eq!(metablock, bottom(&the_epoch(), SLOT), "{summary}");
            for id in [1, 2] {
                let (honest, path, _) =
                    swarm.with_node(&NodeId::dummy(id), |node| node.commits()[&SLOT].clone());
                assert_eq!(path, CommitPath::Fast, "{id}\n{summary}");
                assert!(honest.iter().any(|e| e.is_included()), "{id}\n{summary}");
            }
        })
}

fn not_tipped() -> Scenario {
    tipped_by_f_plus_one().sim_check(|swarm, _| {
        let summary = summarize("not tipped", swarm);
        let blocks = assert_blocks_agree(swarm, Slot(SLOTS));
        let (metablock, _) = tipped_commit(swarm);
        assert_eq!(metablock, blocks[&SLOT].entries, "{summary}");
        assert!(metablock.iter().any(|e| e.is_included()), "{summary}");
    })
}

const UNDISPERSED_TARGET: u64 = 3;

fn undispersed() -> Metablock {
    let occupancy = the_epoch()
        .proposers_at(SLOT)
        .expect("in the epoch")
        .occupancy();
    occupancy.map(|occupied| {
        if occupied {
            Entry::Included(fabricated(0x31))
        } else {
            Entry::Excluded
        }
    })
}

fn undispersed_from_f_senders() -> Scenario {
    let message = finalized(SLOT, undispersed());
    let at = Offset::deadline(SLOT.0) - LEAD;
    let injections = forge_from_validators(4, f(4), at, &message);
    let count = injections.len() as u64;
    let scenario = base()
        .inject(injections)
        .check(move |run, _| assert_eq!(run.delivered(0), count));
    untouched("undispersed f".to_owned(), SLOTS, SLOT, scenario)
}

fn undispersed_at_the_target() -> Scenario {
    let message = finalized(SLOT, undispersed());
    let at = Offset::deadline(SLOT.0) - LEAD;
    let injections = (0..f(4) + 1).map(|from| injection(at, UNDISPERSED_TARGET, from, &message));
    base().inject(injections)
}

fn undispersed_stalls_the_target() -> Scenario {
    undispersed_at_the_target()
        .outcome(Outcome::ExpectViolation(Some(Safety::Agreement)))
        .sim_check(|swarm, _| {
            let summary = summarize("undispersed f+1 today", swarm);
            swarm.with_node(&NodeId::dummy(UNDISPERSED_TARGET), |node| {
                let (metablock, path, _) = node.commits()[&SLOT].clone();
                assert_eq!(metablock, undispersed(), "{summary}");
                assert_eq!(path, CommitPath::HaltingGadget, "{summary}");
                assert!(node.commits().contains_key(&Slot(SLOTS)), "{summary}");
                let last = node.blocks().keys().next_back().copied();
                assert_eq!(last, Some(Slot(SLOT.0 - 1)), "{summary}");
                assert!(pulls(node) > 0, "{summary}");
            });
            for id in others(UNDISPERSED_TARGET) {
                let last = swarm.with_node(&NodeId::dummy(id), |node| {
                    node.blocks().keys().next_back().copied()
                });
                assert!(last >= Some(Slot(SLOTS)), "{id} at {last:?}\n{summary}");
            }
        })
}

const SPLITTER: u64 = 0;
const HALF_A: [u64; 1] = [1];
const HALF_B: [u64; 2] = [2, 3];

struct TwoFaced {
    inner: Equivocator,
    key: KeyPair,
    epoch: EpochHandle,
    halves: [Vec<NodeId>; 2],
    seen: Equivocations,
}

fn with_lane<T: Copy>(entries: &Lanes<T>, lane: Lane, value: T) -> Lanes<T> {
    entries
        .clone()
        .map_indexed(|at, entry| if at == lane { value } else { entry })
}

impl TwoFaced {
    fn faces(&self, message: &CadenceWireMsg) -> Option<[CadenceWireMsg; 2]> {
        let slot = cadence_slot(message);
        let proposers = self.epoch.proposers_at(slot).ok()?;
        let lane = proposers.lane_of(&NodeId::dummy(SPLITTER))?;
        let pids = *self
            .seen
            .lock()
            .expect("not poisoned")
            .get(&(slot, usize::from(lane)))?;
        let (Some(a), Some(b)) = pids else {
            return None;
        };
        let face = |pid: [u8; 32]| {
            let root = Entry::Included(pid_of(pid));
            match message {
                CadenceWireMsg::Vote { entries, .. } => Some(CadenceWireMsg::signed_vote(
                    slot,
                    with_lane(entries, lane, root),
                    &self.key,
                )),
                CadenceWireMsg::PathVote { entries, .. } => Some(CadenceWireMsg::signed_path_vote(
                    slot,
                    with_lane(entries, lane, PathEntry::Fast(root)),
                    &self.key,
                )),
                CadenceWireMsg::Finalized { metablock, .. } => Some(CadenceWireMsg::Finalized {
                    slot,
                    metablock: with_lane(metablock, lane, root),
                }),
                _ => None,
            }
        };
        Some([face(a)?, face(b)?])
    }
}

impl<W> Router<W> for TwoFaced {
    fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
        if let Some(message) = outbound_cadence(&effect)
            && let Some(faces) = self.faces(message)
        {
            for (half, face) in self.halves.iter().zip(faces) {
                send_cadence(sink, half.clone(), face);
            }
            return;
        }
        self.inner.route(now, effect, sink);
    }
}

fn told(node: &SimNode, kind: &str, slot: Slot, half: &[u64]) -> Option<WireMessage> {
    let half: BTreeSet<NodeId> = ids(half.iter().copied()).into_iter().collect();
    let sent = node.sends().iter().find(|sent| {
        sent.kind == kind
            && message_slot(&sent.message) == Some(slot)
            && sent.dropped.is_empty()
            && sent.to.iter().map(|(id, _)| *id).collect::<BTreeSet<_>>() == half
    })?;
    Some(sent.message.clone())
}

fn single_attacker_split() -> Scenario {
    base()
        .behavior(SPLITTER, |inner, config, epoch| {
            let seen = Equivocations::default();
            let split =
                Equivocation::new(ids(HALF_B), |slot| WINDOW.contains(&slot.0), seen.clone());
            TwoFaced {
                inner: split.wrap(inner, config, epoch),
                key: config.node.cadence_key_pair.clone(),
                epoch: epoch.clone(),
                halves: [ids(HALF_A), ids(HALF_B)],
                seen,
            }
        })
        .sim_check(|swarm, _| {
            let summary = summarize("single attacker split", swarm);
            let blocks = assert_blocks_agree(swarm, Slot(SLOTS));
            let epoch = the_epoch();
            for slot in window() {
                let proposers = epoch.proposers_at(slot).expect("in the epoch");
                let lane = proposers
                    .lane_of(&NodeId::dummy(SPLITTER))
                    .expect("a proposer every slot");
                let faces = swarm.with_node(&NodeId::dummy(SPLITTER), |node| {
                    ["vote", "path-vote", "finalized"].map(|kind| {
                        [&HALF_A[..], &HALF_B[..]].map(|half| {
                            told(node, kind, slot, half).unwrap_or_else(|| {
                                panic!("{kind} to {half:?} at {slot:?}\n{summary}")
                            })
                        })
                    })
                });
                for [a, b] in &faces {
                    assert_ne!(a, b, "{slot:?}");
                }
                let finalized_b = match cadence_of(&faces[2][1]) {
                    Some(CadenceWireMsg::Finalized { metablock, .. }) => metablock[lane],
                    other => panic!("{other:?}"),
                };
                assert_eq!(blocks[&slot].entries[lane], finalized_b, "{slot:?}");
                for (half, path) in [
                    (&HALF_A[..], CommitPath::HaltingGadget),
                    (&HALF_B[..], CommitPath::Fast),
                ] {
                    for &id in half {
                        let (_, committed_on, _) = swarm
                            .with_node(&NodeId::dummy(id), |node| node.commits()[&slot].clone());
                        assert_eq!(committed_on, path, "{id} {slot:?}\n{summary}");
                    }
                }
            }
        })
}

scenario! {
    fn one_bottom_vote_per_lane_from_f_voters_keeps_every_lane_fast() {
        fast_share(true, false, true)
    }

    fn without_bottom_votes_every_lane_is_fast() {
        fast_share(false, false, true)
    }

    fn one_bottom_vote_per_lane_and_one_slow_voter_cost_every_lane_its_fast_path() {
        fast_share(true, true, false)
    }

    fn one_slow_voter_without_bottom_votes_keeps_every_lane_fast() {
        fast_share(false, true, true)
    }

    fn a_late_path_vote_from_an_equivocating_proposer_steers_one_coda_input() {
        tie(true)
    }

    fn without_a_late_path_vote_every_coda_input_is_the_same_root() {
        tie(false)
    }

    fn one_finalized_never_tips_a_laggard_s_halting_gadget() {
        never_tips()
    }

    #[ignore = "F-sender-auth, F-cadence-unsigned: Finalized is unsigned and the sender unauthenticated, so one Byzantine sender and one forged honest sender tip a validator's halting gadget"]
    fn finalized_from_a_byzantine_and_a_forged_sender_never_tips_a_halting_gadget() {
        not_tipped()
    }

    fn finalized_from_a_byzantine_and_a_forged_sender_tips_a_halting_gadget_today() {
        tips()
    }

    fn finalized_of_an_undispersed_metablock_from_f_senders_changes_nothing() {
        undispersed_from_f_senders()
    }

    #[ignore = "F-sender-auth, F-cadence-unsigned: Finalized is unsigned and the sender unauthenticated, so f+1 forged senders make a validator finalize a metablock whose data never existed"]
    fn finalized_of_an_undispersed_metablock_from_f_plus_one_senders_changes_nothing() {
        untouched(
            "undispersed f+1".to_owned(),
            SLOTS,
            SLOT,
            undispersed_at_the_target(),
        )
    }

    fn finalized_of_an_undispersed_metablock_from_f_plus_one_senders_stalls_the_target_today() {
        undispersed_stalls_the_target()
    }

    fn one_attacker_splitting_votes_path_votes_and_finalized_keeps_agreement() {
        single_attacker_split()
    }
}
