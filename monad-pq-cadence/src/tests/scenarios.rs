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

//! Scenarios of the fixed schedule: mixed slots, stalls and catch-up,
//! Byzantine ranges, bounded state, restarts and chain certs. The monitor
//! checks every call of every correct validator in each of them.

use monad_mcp_common::{SlotScoped, spec::ProposalHeader as _, stub::KeyPair};
use monad_pq_api::{CommitPath, Entry, Lanes, Slot, SlotLifecycle, Timestamp, TimestampDelta};

use super::{
    ALWAYS, CertPolicy, Ev, INTERVAL, LATENCY, Params, Root, Sim, Torn, at, deadline,
    empty_metablock, fallback_sent, header, ms, opened_at, per_slot_sent, ranges_sent, sent_votes,
    start_of,
};
use crate::{CadenceWireMsg, SlotRange, message::RangeKind};

fn positive(slot: u64, lanes: usize, signer: u64) -> CadenceWireMsg {
    let entries = Lanes::new(lanes, |lane| {
        Entry::Included(header(slot, usize::from(lane) as u8, 0).pid())
    });
    CadenceWireMsg::signed_vote(Slot(slot), entries, &KeyPair::dummy(signer))
}

fn range(kind: RangeKind, slots: std::ops::Range<u64>, signer: u64) -> CadenceWireMsg {
    let range = SlotRange::new(slots).unwrap();
    let key = KeyPair::dummy(signer);
    match kind {
        RangeKind::Vote => CadenceWireMsg::signed_range_vote(range, &key),
        RangeKind::PathVote => CadenceWireMsg::signed_range_path_vote(range, &key),
        RangeKind::Finalized => CadenceWireMsg::RangeFinalized { range },
    }
}

// chain certs every 100 ms, 10 ms after they form, to the nodes `to` admits
fn certs(to: impl Fn(u64, Timestamp) -> bool + 'static) -> CertPolicy {
    CertPolicy {
        period: INTERVAL,
        delay: Box::new(move |id, now| to(id, now).then_some(LATENCY)),
    }
}

// every slot below `end` is in the node's log: committed by Cadence or
// below its agreed cap, which Chain Sync covers
fn assert_log_reaches(sim: &Sim, id: u64, end: u64) {
    let log_end = sim.monitor(id).log_end();
    assert!(
        log_end >= end,
        "node {id}: log ends at {log_end}, not {end}"
    );
}

fn completed(sim: &Sim, id: u64, slot: u64) -> bool {
    let completed = SlotLifecycle::Completed { slot: Slot(slot) };
    sim.trace(id).lifecycle.iter().any(|(_, e)| *e == completed)
}

// A slot some validators decline while the others open it: lane 1 reaches
// only nodes 0 and 1, node 3 hears nothing until the slot's deadline and
// declines it, its gate shut by slots it cannot halt. Its all-⊥ vote
// counts at the others, who fall back to Coda and decide; node 3 never
// sends a Coda message for the slot and takes the outcome from the
// halting gadget.
#[test]
fn a_mixed_slot_falls_back_to_coda_without_the_validator_that_declined() {
    const X: u64 = 20;
    let mut sim = Sim::new(4, 2);
    let b = sim.b();
    assert!(X > b, "node 3 opens the first B slots and declines X");
    sim.plan(
        X,
        1,
        vec![Root {
            header: header(X, 1, 0),
            reach: vec![0, 1],
            valid: true,
        }],
    );
    sim.drop = Box::new(|_, to, _| to == 3);
    sim.start();
    sim.run_until(deadline(X) + ms(1));
    // the first B slots stay open at node 3: its gate stays shut
    sim.drop = Box::new(move |_, to, message| to == 3 && message.slot() < Slot(b));
    sim.run_until(deadline(X + 6));
    sim.drop = Box::new(|_, _, _| false);
    sim.run_until(deadline(X + 14));
    sim.check_invariants();

    let decided = sim.commit(0, X).expect("committed").2.clone();
    let lane = monad_pq_api::Lane::new_unchecked(1);
    assert_eq!(decided[lane], Entry::Included(header(X, 1, 0).pid()));
    let mut coda = 0;
    for id in 0..3 {
        let (_, _, metablock, path) = sim.commit(id, X).expect("committed");
        assert_eq!(*metablock, decided);
        assert_ne!(*path, CommitPath::Fast, "node {id}");
        coda += usize::from(*path == CommitPath::Coda);
        assert!(
            !fallback_sent(sim.trace(id), X).is_empty(),
            "node {id} ran Coda"
        );
        let own = ranges_sent(sim.trace(id), RangeKind::Vote, at(0), ALWAYS);
        assert!(own.is_empty(), "node {id} declined {own:?}");
    }
    assert!(coda >= 1);
    // node 3 declined X, never opened it on the gate, and sent no Coda
    let trace = sim.trace(3);
    let declined = ranges_sent(trace, RangeKind::Vote, at(0), ALWAYS);
    assert!(declined.iter().any(|(_, r)| r.contains(&X)));
    assert!(sim.monitor(3).coda_slots().iter().all(|s| *s < b));
    assert!(per_slot_sent(trace, X).is_empty());
    let (_, _, metablock, path) = sim.commit(3, X).expect("committed");
    assert_eq!(*metablock, decided);
    assert_eq!(*path, CommitPath::HaltingGadget);
    assert!(opened_at(trace, X)[0] > deadline(X), "materialized");
    for id in 0..4 {
        assert_log_reaches(&sim, id, X + 10);
    }
}

// A stall of the whole network longer than B; node 3 stays cut off a
// little longer, from Chain Sync too. At the heal (GST) the backlog is
// decided by the ranges, the others' chain certs move their agreed caps,
// node 3 catches up, and from GST plus a margin every slot opens at its
// start. The heal falls on the slot grid (a deadline) and off it.
#[test]
fn a_stall_longer_than_b_heals_and_a_late_minority_catches_up() {
    for off_grid in [0, 37] {
        let mut sim = Sim::build(Params::new(4, 2).b(3));
        let stall = deadline(4) + ms(50);
        let heal = deadline(40) + ms(off_grid);
        let late = heal + ms(450);
        sim.certs = Some(certs(move |id, now| id != 3 || now >= late));
        sim.start();
        sim.run_until(stall);
        sim.drop = Box::new(|_, _, _| true);
        sim.run_until(heal);
        sim.drop = Box::new(|from, to, _| from == 3 || to == 3);
        sim.run_until(late);
        sim.drop = Box::new(|_, _, _| false);
        let end = 70;
        sim.run_until(deadline(end));
        sim.check_invariants();
        for id in 0..4 {
            let trace = sim.trace(id);
            // every slot of the backlog is decided, empty
            for slot in 9..40 {
                let decided = sim.decided[&slot].clone();
                assert_eq!(decided, empty_metablock(2), "slot {slot}");
            }
            assert_log_reaches(&sim, id, end - 3);
            // from the heal plus a margin, every slot opens at its start
            let first = 52;
            for slot in first..end - 2 {
                assert_eq!(
                    opened_at(trace, slot),
                    vec![start_of(slot)],
                    "node {id} slot {slot} off grid {off_grid}"
                );
                let (_, _, metablock, path) = sim.commit(id, slot).expect("committed");
                assert_eq!(*metablock, sim.full_metablock(slot));
                assert_eq!(*path, CommitPath::Fast);
            }
        }
        // the others agreed on a cap past the backlog; node 3 jumped there
        // or halted the slots itself
        for id in 0..3 {
            assert!(sim.monitor(id).agreed() > 40, "node {id}");
        }
    }
}

// n = 7. Lane 0 of slot X reaches group A = {1, 2, 3} only, and DA never
// decodes it in group B = {0, 4, 5, 6}; links across the groups take 60 ms,
// and A's path votes 110 ms to B. A's path votes name the root. B's are ⊥,
// cast when B gives up on the root at D + 2Δ, and arrive first in B, so A
// adopts the root and B ⊥: the dummy view of the fallback cannot decide.
// View 1 is led by validator 0, whose fallback messages are lost; a later
// view decides. Validator 6 joins late, a few slots before X, and catches
// up on older slots through the halting gadget while X runs.
#[test]
fn a_coda_view_change_past_a_silent_leader_while_a_validator_catches_up() {
    const X: u64 = 10;
    let mut sim = Sim::new(7, 2);
    let root = header(X, 0, 0);
    sim.plan(
        X,
        0,
        vec![Root {
            header: root.clone(),
            reach: vec![1, 2, 3],
            valid: true,
        }],
    );
    for id in [0, 4, 5, 6] {
        sim.undecodable.push((id, root.pid()));
    }
    let group = |id: u64| (1..=3).contains(&id);
    let is_path_vote =
        |message: &CadenceWireMsg| matches!(message, CadenceWireMsg::PathVote { .. });
    sim.delay = Box::new(
        move |from, to, message, _| match message.slot() == Slot(X) {
            true if group(from) && !group(to) && is_path_vote(message) => ms(110),
            true if group(from) != group(to) => ms(60),
            true => ms(5),
            false => LATENCY,
        },
    );
    sim.drop =
        Box::new(|from, _, message| from == 0 && matches!(message, CadenceWireMsg::Coda { .. }));
    sim.absent(6);
    sim.schedule_at(deadline(5), Ev::Restart(6));
    sim.start();
    sim.run_until(deadline(X + 12));
    sim.check_invariants();

    let decided = sim.decided[&X].clone();
    for id in 0..7 {
        assert_eq!(
            sim.commit(id, X).expect("committed").2,
            decided,
            "node {id}"
        );
    }
    let views = |id: u64| -> Vec<u64> {
        let sent = fallback_sent(sim.trace(id), X);
        sent.into_iter().map(|message| message.view).collect()
    };
    let highest = (1..7).filter_map(|id| views(id).into_iter().max()).max();
    assert!(
        highest >= Some(2),
        "decided past the view of the silent leader"
    );
    // the late joiner caught up on what it missed
    for slot in 0..X + 8 {
        assert!(sim.commit(6, slot).is_some(), "node 6 slot {slot}");
    }
    for slot in (0..X + 8).filter(|slot| *slot != X) {
        assert_eq!(
            sim.commit(1, slot).unwrap().3,
            CommitPath::Fast,
            "slot {slot}"
        );
    }
}

// One Byzantine sender, two forms of its vote for one slot: a vote with
// roots and a range of all-⊥ votes. The receiver keeps the first, in
// either order. Lane 1's root reaches node 0 and the Byzantine node 3
// only: counted positive, node 3's vote leaves lane 1 without a quorum
// (Coda); counted ⊥, lane 1 is fast ⊥.
#[test]
fn a_byzantine_range_and_vote_for_one_slot_count_the_first_in_either_order() {
    const X: u64 = 5;
    for range_first in [false, true] {
        let mut sim = Sim::new(4, 2);
        sim.plan(
            X,
            1,
            vec![Root {
                header: header(X, 1, 0),
                reach: vec![0, 3],
                valid: true,
            }],
        );
        // node 3 is Byzantine: what it sends is only what is injected
        sim.drop = Box::new(|from, _, _| from == 3);
        let vote = positive(X, 2, 3);
        let ranged = range(RangeKind::Vote, X..X + 1, 3);
        let (first, second) = match range_first {
            true => (ranged, vote),
            false => (vote, ranged),
        };
        let early = deadline(X).saturating_sub_delta(ms(40));
        sim.inject_at(early, 3, &[0, 1, 2], first);
        sim.inject_at(early + ms(1), 3, &[0, 1, 2], second);
        sim.start();
        sim.run_until(deadline(X + 8));
        sim.check_invariants();
        for id in 0..3 {
            let (_, _, metablock, path) = sim.commit(id, X).expect("committed");
            let lane = metablock[monad_pq_api::Lane::new_unchecked(1)];
            match range_first {
                true => {
                    assert_eq!(*path, CommitPath::Fast, "node {id}");
                    assert_eq!(lane, Entry::Excluded);
                }
                false => assert_ne!(*path, CommitPath::Fast, "node {id}"),
            }
        }
    }
}

// The same for a slot the receiver declined, where the book holds the
// messages: a Byzantine Finalized of the proposals and a range of empty
// Finalized for the slot. Only node 0's Finalized of the proposals
// reaches node 2 otherwise, so the slot materializes at node 2 if, and
// only if, the Byzantine Finalized with roots counts.
#[test]
fn a_byzantine_range_and_finalized_for_a_declined_slot_count_the_first() {
    const X: u64 = 6;
    for range_first in [false, true] {
        let mut sim = Sim::build(Params::new(4, 2).b(2));
        // node 3 is Byzantine: it follows the protocol, but for the
        // injections; node 2 hears nothing of slots 0 and 1, and of X only
        // node 0's Finalized
        sim.byzantine(3, Box::new(|_, message| vec![(vec![0, 1, 2], message)]));
        sim.drop = Box::new(|from, to, message| {
            let finalized = matches!(message, CadenceWireMsg::Finalized { .. });
            (to == 2 && message.slot() < Slot(2))
                || (to == 2 && message.slot() == Slot(X) && !(from == 0 && finalized))
        });
        let full = sim.full_metablock(X);
        let finalized = CadenceWireMsg::Finalized {
            slot: Slot(X),
            metablock: full,
        };
        let ranged = range(RangeKind::Finalized, X..X + 1, 3);
        let (first, second) = match range_first {
            true => (ranged, finalized),
            false => (finalized, ranged),
        };
        let after = deadline(X) + ms(5);
        sim.inject_at(after, 3, &[2], first);
        sim.inject_at(after + ms(1), 3, &[2], second);
        sim.start();
        sim.run_until(deadline(X + 3));
        sim.check_invariants();
        assert!(sim.monitor(2).gate_opened().first() == Some(0));
        assert!(!sim.monitor(2).gate_opened().contains(X), "declined");
        // the Byzantine Finalized with roots materializes the slot only if
        // it counts
        let committed = sim.commit(2, X).is_some();
        assert_eq!(committed, !range_first, "range first: {range_first}");
        let materialized = !opened_at(sim.trace(2), X).is_empty();
        assert_eq!(materialized, !range_first, "range first: {range_first}");
    }
}

// A message with a root that arrives before its slot opens waits for the
// opening; a range of the same sender for the slot arriving after it
// does not replace it. And the reverse.
#[test]
fn a_byzantine_vote_kept_early_and_a_range_count_the_first() {
    const X: u64 = 5;
    for range_first in [false, true] {
        let mut sim = Sim::new(4, 2);
        sim.plan(
            X,
            1,
            vec![Root {
                header: header(X, 1, 0),
                reach: vec![0, 3],
                valid: true,
            }],
        );
        sim.drop = Box::new(|from, _, _| from == 3);
        let vote = positive(X, 2, 3);
        let ranged = range(RangeKind::Vote, X..X + 1, 3);
        let (first, second) = match range_first {
            true => (ranged, vote),
            false => (vote, ranged),
        };
        // within the clock skew before the start
        let early = start_of(X).saturating_sub_delta(ms(30));
        sim.inject_at(early, 3, &[0, 1, 2], first);
        sim.inject_at(early + ms(1), 3, &[0, 1, 2], second);
        sim.start();
        sim.run_until(deadline(X + 8));
        sim.check_invariants();
        for id in 0..3 {
            let (_, _, _, path) = sim.commit(id, X).expect("committed");
            assert_eq!(
                *path == CommitPath::Fast,
                range_first,
                "node {id}, range first: {range_first}"
            );
        }
    }
}

// The links among the correct validators fail for 3B slots; the Byzantine
// validator 3 stays connected, turns each of its ranges of votes into a
// vote with roots in every slot of the range, and sends a one-slot range
// beside its votes in slots 3 to 6. Every correct validator declines the
// backlog, runs Coda in no slot it only declined (a slot of the backlog
// the cap reaches first is opened late and participates), and the backlog
// is decided empty.
#[test]
fn byzantine_positive_votes_in_every_backlog_slot_leave_it_empty() {
    let mut sim = Sim::build(Params::new(4, 2).b(2));
    let b = sim.b();
    sim.byzantine(
        3,
        Box::new(|_, message| {
            let all = vec![0, 1, 2];
            match &message {
                CadenceWireMsg::RangeVote { range: r, .. } => r
                    .as_range()
                    .map(|slot| (all.clone(), positive(slot, 2, 3)))
                    .collect(),
                CadenceWireMsg::Vote { slot, .. } if (3..7).contains(&slot.get()) => {
                    let s = slot.get();
                    vec![
                        (all.clone(), message.clone()),
                        (all, range(RangeKind::Vote, s..s + 1, 3)),
                    ]
                }
                _ => vec![(all, message)],
            }
        }),
    );
    let stall = deadline(8);
    let heal = stall + INTERVAL * (3 * b as usize);
    sim.start();
    sim.run_until(stall);
    sim.drop = Box::new(|from, to, _| from < 3 && to < 3 && from != to);
    sim.run_until(heal);
    sim.drop = Box::new(|_, _, _| false);
    sim.run_until(heal + INTERVAL * 12);
    sim.check_invariants();
    let backlog = 8 + b + 1..(heal.as_nanos() / 1_000_000 / 100) as u64 - 2;
    for id in 0..3 {
        let probe = sim.probe(id);
        let declined = probe.declined.clip(backlog.clone());
        assert!(declined.len() >= 2 * b - 1, "node {id}: {declined:?}");
        // Coda runs only in slots the gate opened (B at a time, which the
        // monitor checks): never in one only declined
        let coda = sim.monitor(id).coda_slots();
        let opened = sim.monitor(id).gate_opened();
        for slot in declined.elements() {
            let only_declined = !opened.contains(slot);
            assert!(
                !(only_declined && coda.contains(&slot)),
                "node {id}: Coda in declined slot {slot}"
            );
            let (_, _, metablock, _) = sim.commit(id, slot).expect("committed");
            assert_eq!(*metablock, empty_metablock(2), "node {id} slot {slot}");
        }
        assert_log_reaches(&sim, id, backlog.end + 8);
    }
}

// Ranges that reach far beyond the horizon and floods of disjoint ranges
// and of Finalized with roots from one Byzantine sender: what a validator
// keeps of the sender stays within the per-sender bounds, and it keeps
// deciding.
#[test]
fn floods_of_ranges_and_finalized_stay_within_the_bounds() {
    let mut sim = Sim::build(Params::new(4, 2).b(4));
    sim.drop = Box::new(|from, _, _| from == 3);
    let now = deadline(10) + ms(30);
    let cur = 10;
    let mut flood = Vec::new();
    for kind in [RangeKind::Vote, RangeKind::PathVote, RangeKind::Finalized] {
        flood.push(range(kind, cur..cur + 1_000_000, 3));
        flood.push(range(kind, u64::MAX - 10..u64::MAX, 3));
        for k in 0..2_000 {
            let start = cur - 8 + 2 * k;
            flood.push(range(kind, start..start + 1, 3));
        }
    }
    // a range signed by another validator, again and again
    for _ in 0..100 {
        flood.push(range(RangeKind::Vote, 0..cur, 1));
    }
    for slot in cur..cur + 3_000 {
        let metablock = Lanes::new(2, |lane| {
            Entry::Included(header(slot, usize::from(lane) as u8, 7).pid())
        });
        flood.push(CadenceWireMsg::Finalized {
            slot: Slot(slot),
            metablock,
        });
    }
    for variant in 0..200u8 {
        let entries = Lanes::new(2, |_| Entry::Included(header(cur + 1, 0, variant).pid()));
        let vote = CadenceWireMsg::signed_vote(Slot(cur + 1), entries, &KeyPair::dummy(3));
        flood.push(vote);
    }
    for (i, message) in flood.into_iter().enumerate() {
        sim.inject_at(
            now + TimestampDelta::from_micros(i as u64),
            3,
            &[0],
            message,
        );
    }
    sim.start();
    sim.run_until(now + ms(80));
    let probe = sim.probe(0);
    // one sender: 8 runs per kind, the Finalized with roots inside the
    // book's window, the early buffer at 64
    assert!(probe.book_footprint <= 3 * 8 + 1_024, "{probe:?}");
    assert!(probe.early <= 64, "{probe:?}");
    assert!(probe.rejected <= 4_096, "{probe:?}");
    assert!(probe.instances as u64 <= sim.b() + 1, "{probe:?}");
    sim.run_until(deadline(cur + 20));
    sim.check_invariants();
    let probe = sim.probe(0);
    assert!(probe.book_footprint <= 3 * 8 + 1_024, "{probe:?}");
    for id in 0..3 {
        assert_log_reaches(&sim, id, cur + 15);
        for slot in 0..cur + 15 {
            assert_eq!(*sim.decided.get(&slot).unwrap(), sim.full_metablock(slot));
        }
    }
}

// A message with a root for a slot that starts within the clock skew
// waits for the opening, the first of a sender per slot and kind; nothing
// is sent for the slot before it opens, and the kept message is replayed
// at the opening.
#[test]
fn early_messages_wait_for_the_opening_bounded_and_unsent() {
    const X: u64 = 6;
    let mut sim = Sim::new(4, 2);
    sim.drop = Box::new(|from, _, _| from == 3);
    let early = start_of(X).saturating_sub_delta(ms(30));
    for variant in 0..100u8 {
        let entries = Lanes::new(2, |lane| {
            Entry::Included(header(X, usize::from(lane) as u8, variant).pid())
        });
        let vote = CadenceWireMsg::signed_vote(Slot(X), entries, &KeyPair::dummy(3));
        sim.inject_at(early, 3, &[0], vote);
    }
    sim.start();
    sim.run_until(early + ms(1));
    assert_eq!(sim.probe(0).early, 1);
    assert!(opened_at(sim.trace(0), X).is_empty());
    sim.run_until(start_of(X) + ms(1));
    assert_eq!(sim.probe(0).early, 0, "replayed at the opening");
    assert_eq!(opened_at(sim.trace(0), X), vec![start_of(X)]);
    sim.run_until(deadline(X + 4));
    sim.check_invariants();
    assert_eq!(sim.commit(0, X).unwrap().2, sim.full_metablock(X));
}

// Validator 3 never hears the first B slots, so its gate stays shut for
// good, while it hears everything else; the others move on with chain
// certs that do not reach it. What it keeps stays bounded: B open slots,
// the materialized slots of the book's window, one run of own votes, and
// the others' ranges within the per-sender bounds.
#[test]
fn a_validator_stuck_behind_keeps_bounded_state() {
    let mut params = Params::new(4, 2).b(2);
    params.book_window = Some(8);
    let mut sim = Sim::build(params);
    sim.certs = Some(certs(|id, _| id != 3));
    sim.drop = Box::new(|_, to, message| to == 3 && message.slot() < Slot(2));
    sim.start();
    let mut peak = 0;
    for end in [60, 120, 180, 240] {
        sim.run_until(deadline(end));
        let probe = sim.probe(3);
        assert!(probe.instances <= 2 + 8, "{end}: {probe:?}");
        assert!(
            probe.book_footprint <= 3 * 3 * 8 + 3 * 8,
            "{end}: {probe:?}"
        );
        assert_eq!(probe.early, 0, "{end}: {probe:?}");
        assert!(probe.timers <= 64, "{end}: {probe:?}");
        assert!(sim.nodes[3].live.len() <= 16, "{}", sim.nodes[3].live.len());
        peak = peak.max(probe.timers);
        let own = sim.persisted_own(3);
        assert_eq!(own.votes.runs(), 1, "{end}: one run of votes");
        assert!(sim.monitor(0).agreed() + 10 > end);
    }
    sim.check_invariants();
    assert!(peak > 0);
}

// R-2: one validator restarts inside a slot's voting window, and f
// validators are silent. Its votes are persisted, so the quorum forms
// again after the restart and the cap keeps moving.
#[test]
fn one_restart_beside_f_silent_validators_keeps_the_cap_moving() {
    for silent in [false, true] {
        let mut sim = Sim::new(4, 2);
        if silent {
            sim.drop = Box::new(|from, _, _| from == 3);
        }
        sim.schedule_at(at(1_055), Ev::Crash(2));
        sim.schedule_at(at(1_500), Ev::Restart(2));
        sim.start();
        sim.run_until(deadline(55));
        sim.check_invariants();
        for id in 0..3 {
            assert_log_reaches(&sim, id, 50);
        }
        assert_eq!(sim.monitor(2).incarnations, 2);
    }
}

// FS-1: f+1 validators restart at once. Their persisted votes and ranges
// keep them from voting twice, and the chain goes on after they return.
#[test]
fn f_plus_one_simultaneous_restarts_do_not_stall() {
    let mut sim = Sim::new(4, 2);
    for id in [1, 2] {
        sim.schedule_at(at(1_000), Ev::Crash(id));
        sim.schedule_at(at(1_500), Ev::Restart(id));
    }
    sim.start();
    sim.run_until(deadline(60));
    sim.check_invariants();
    for id in 0..4 {
        assert_log_reaches(&sim, id, 55);
    }
}

// A validator restarts while it holds slots the book halted and that the
// agreed cap has not passed: it replays their commits and completions,
// its gate starts past them, and it sends nothing per slot for them.
#[test]
fn a_restart_with_book_halted_slots_replays_them() {
    let super::Stalled {
        mut sim,
        declined,
        healed,
    } = super::full_stall(2, 20);
    sim.heal();
    sim.run_until(healed + INTERVAL * 2);
    // the cap reaches a few slots of the backlog before the ranges halt
    // them: those it opens late; the book halts the rest
    let own = sim.persisted_own(1);
    for slot in declined.clone() {
        assert!(
            completed(&sim, 1, slot),
            "slot {slot} halted before the crash"
        );
        let late = !opened_at(sim.trace(1), slot).is_empty();
        assert!(late || own.halted.contains(slot), "slot {slot}: {own:?}");
    }
    assert!(
        own.halted.len() + 4 >= declined.end - declined.start,
        "{own:?}"
    );
    let crash = sim.now + ms(1);
    sim.schedule_at(crash, Ev::Crash(1));
    sim.schedule_at(crash + ms(30), Ev::Restart(1));
    sim.run_until(crash + ms(31));
    let probe = sim.probe(1);
    assert!(probe.cap >= declined.end, "{probe:?}");
    let trace = sim.trace(1);
    let after: Vec<SlotLifecycle> = trace
        .lifecycle
        .iter()
        .filter(|(t, _)| *t > crash)
        .map(|(_, e)| *e)
        .collect();
    for slot in declined.clone() {
        assert!(after.contains(&SlotLifecycle::Completed { slot: Slot(slot) }));
        if own.halted.contains(slot) {
            assert!(per_slot_sent(trace, slot).is_empty(), "slot {slot}");
        }
    }
    sim.run_until(healed + INTERVAL * 12);
    sim.check_invariants();
    assert_log_reaches(&sim, 1, declined.end + 8);
}

// A validator restarts while it holds materialized slots, and while it
// holds slots it opened late after declining them: neither casts a vote
// with a root or runs Coda after the restart.
#[test]
fn a_restart_with_materialized_and_late_opened_slots_votes_no_root() {
    // materialized: node 3's gate stays shut by slots 0 and 1
    let mut sim = Sim::build(Params::new(4, 2).b(2));
    sim.drop = Box::new(|_, to, _| to == 3);
    sim.start();
    sim.run_until(deadline(6) + ms(50));
    sim.drop = Box::new(|_, to, message| to == 3 && message.slot() < Slot(2));
    sim.run_until(deadline(7) + ms(40));
    assert!(sim.commit(3, 4).is_some(), "materialized");
    sim.schedule(ms(1), Ev::Crash(3));
    sim.schedule(ms(40), Ev::Restart(3));
    sim.run_until(deadline(9));
    sim.drop = Box::new(|_, _, _| false);
    sim.run_until(deadline(18));
    sim.check_invariants();
    let trace = sim.trace(3);
    for slot in 2..7 {
        assert!(per_slot_sent(trace, slot).is_empty(), "slot {slot}");
        assert!(fallback_sent(trace, slot).is_empty(), "slot {slot}");
    }
    assert_log_reaches(&sim, 3, 15);

    // late opened: the heal lets the gate open the declined slots, and the
    // validator crashes while it holds them
    let mut sim = Sim::build(Params::new(4, 2).b(2));
    sim.drop = Box::new(|_, to, _| to == 3);
    sim.start();
    let heal = deadline(6) + ms(50);
    sim.run_until(heal);
    sim.drop = Box::new(|_, _, _| false);
    sim.run_until(heal + ms(12));
    sim.schedule(ms(1), Ev::Crash(3));
    sim.schedule(ms(30), Ev::Restart(3));
    sim.run_until(deadline(18));
    sim.check_invariants();
    let trace = sim.trace(3);
    for slot in 2..7 {
        let (votes, _) = sent_votes(trace, slot);
        assert!(votes.is_empty(), "slot {slot}: {votes:?}");
    }
    assert_log_reaches(&sim, 3, 15);
}

// A crash between the write of a slot record and that of the conductor's
// value, in the call where an opened slot casts its all-⊥ vote at the
// deadline into the range. What was written is consistent with what was
// sent (nothing), and the validator sends no second vote after it.
#[test]
fn a_crash_between_the_slot_record_and_the_conductor_write() {
    for torn in [Torn::AllButLast, Torn::Written, Torn::Unwritten] {
        const X: u64 = 5;
        let mut sim = Sim::new(4, 2);
        // no proposal of slot X reaches node 3: it votes ⊥ at the deadline
        for lane in 0..2 {
            sim.plan(
                X,
                lane,
                vec![Root {
                    header: header(X, lane, 0),
                    reach: vec![0, 1, 2],
                    valid: true,
                }],
            );
        }
        sim.schedule_at(
            deadline(X).saturating_sub_delta(ms(1)),
            Ev::TornCrash(3, torn),
        );
        sim.start();
        sim.run_until(deadline(X) + ms(1));
        assert!(sim.nodes[3].cadence.is_none(), "{torn:?}: crashed");
        sim.schedule(ms(20), Ev::Restart(3));
        sim.run_until(deadline(X + 10));
        sim.check_invariants();
        assert_log_reaches(&sim, 3, X + 8);
        let (votes, _) = sent_votes(sim.trace(3), X);
        let ranged = ranges_sent(sim.trace(3), RangeKind::Vote, at(0), ALWAYS);
        let ranged = ranged.iter().any(|(_, r)| r.contains(&X));
        assert!(votes.len() + usize::from(ranged) >= 1, "{torn:?}: voted");
    }
}

// A late joiner, and a minority cut off long enough that the others'
// agreed cap passed what it misses: the others' repeats of those slots
// ended, so it needs a chain cert to jump; it then follows, with no gap
// in its log.
#[test]
fn a_late_joiner_and_a_cut_off_minority_jump_with_a_chain_cert() {
    // the late joiner
    let mut sim = Sim::new(4, 2);
    let boot = deadline(40);
    sim.certs = Some(certs(move |id, now| id != 3 || now >= boot + ms(200)));
    sim.absent(3);
    sim.schedule_at(boot, Ev::Restart(3));
    sim.start();
    sim.run_until(deadline(60));
    sim.check_invariants();
    assert!(sim.monitor(3).agreed() >= 38);
    assert_log_reaches(&sim, 3, 55);
    // It opened B slots late and declined the rest of its past, in one
    // range; the chain cert's CapAgreed ends its repeats, and it sends no
    // range below the agreed cap after the jump.
    let trace = sim.trace(3);
    let caps: Vec<(Timestamp, u64)> = trace
        .lifecycle
        .iter()
        .filter_map(|(t, e)| match e {
            SlotLifecycle::CapAgreed { cap } => Some((*t, cap.get())),
            _ => None,
        })
        .collect();
    let (jumped, _) = caps[0];
    assert!(!ranges_sent(trace, RangeKind::Vote, boot, jumped).is_empty());
    for kind in [RangeKind::Vote, RangeKind::PathVote, RangeKind::Finalized] {
        for (t, range) in ranges_sent(trace, kind, jumped, ALWAYS) {
            let agreed = caps
                .iter()
                .filter(|(at, _)| *at <= t)
                .map(|(_, c)| *c)
                .max();
            assert!(range.end > agreed.unwrap(), "{kind:?} {range:?} at {t:?}");
        }
    }
    let agreed = sim.monitor(3).agreed();
    let live = &sim.nodes[3].live;
    assert!(live.iter().all(|(slot, _, _)| slot.get() >= agreed));
    assert!(
        live.iter().all(|(_, _, m)| m.range().is_none()),
        "no range repeats"
    );

    // the cut-off minority
    let mut sim = Sim::new(4, 2);
    let heal = deadline(40) + ms(20);
    sim.certs = Some(certs(move |id, now| id != 3 || now >= heal + ms(300)));
    sim.drop = Box::new(|_, to, _| to == 3);
    sim.start();
    sim.run_until(deadline(5));
    sim.drop = Box::new(|from, to, _| from == 3 || to == 3);
    sim.run_until(heal);
    sim.drop = Box::new(|_, _, _| false);
    sim.run_until(deadline(60));
    sim.check_invariants();
    assert!(sim.monitor(3).agreed() >= 38);
    assert_log_reaches(&sim, 3, 55);
    for id in 0..4 {
        for slot in 45..55 {
            assert_eq!(sim.commit(id, slot).unwrap().3, CommitPath::Fast);
        }
    }
}

// An election that knows no proposers for some slots: the epoch handle
// answers SlotOutOfBound for them.
struct Holes {
    inner: monad_mcp_epoch::stub::election::FixedProposerSchedule,
    holes: Vec<u64>,
}

impl monad_mcp_epoch::stub::election::Election for Holes {
    fn num_lanes(&self) -> usize {
        self.inner.num_lanes()
    }

    fn proposers_at(
        &self,
        slot: Slot,
    ) -> Result<
        monad_mcp_epoch::stub::election::ProposerSet,
        monad_mcp_epoch::stub::election::ScheduleError,
    > {
        if self.holes.contains(&slot.get()) {
            return Err(monad_mcp_epoch::stub::election::ScheduleError::InvalidConfig("a hole"));
        }
        self.inner.proposers_at(slot)
    }
}

// A slot the epoch handle does not know is neither opened nor declined nor
// counted, and no message is counted for it; the gate stops there, since a
// slot skipped would leave a gap in the log. A handle that knows the slot
// resumes the gate: the slot opens late, the slots behind it follow, and
// every validator catches up.
#[test]
fn a_slot_out_of_bound_is_neither_opened_nor_declined() {
    const HOLE: u64 = 12;
    let proposers: Vec<_> = (0..2).map(monad_pq_api::NodeId::dummy).collect();
    let election = Holes {
        inner: monad_mcp_epoch::stub::election::FixedProposerSchedule::new(proposers.clone()),
        holes: vec![HOLE],
    };
    let mut params = Params::new(4, 2).b(2);
    params.epoch = Some(monad_pq_api::EpochHandle::new(
        monad_mcp_common::stub::ValidatorData::dummy(4),
        election,
    ));
    let mut sim = Sim::build(params);
    sim.start();
    let resume = deadline(HOLE + 6);
    sim.run_until(resume);
    for id in 0..4 {
        let trace = sim.trace(id);
        assert!(opened_at(trace, HOLE).is_empty(), "node {id}");
        let ranged = ranges_sent(trace, RangeKind::Vote, at(0), ALWAYS);
        assert!(ranged.iter().all(|(_, r)| r.end <= HOLE), "node {id}");
        let probe = sim.probe(id);
        assert_eq!((probe.next_open, probe.limit), (HOLE, HOLE), "node {id}");
        assert!(probe.declined.last().is_none_or(|s| s < HOLE), "{probe:?}");
        assert!(probe.opened_unhalted <= 1, "{probe:?}");
        assert_eq!(
            probe.book_footprint, 0,
            "nothing kept for {HOLE} on: {probe:?}"
        );
        assert!(sim.commit(id, HOLE - 1).is_some(), "node {id}");
        assert!(trace.commits.iter().all(|c| c.1 < Slot(HOLE)), "node {id}");
        assert!(per_slot_sent(trace, HOLE).is_empty(), "node {id}");
    }
    // a handle that knows every slot, at slightly different times
    let full = monad_pq_api::EpochHandle::new(
        monad_mcp_common::stub::ValidatorData::dummy(4),
        monad_mcp_epoch::stub::election::FixedProposerSchedule::new(proposers),
    );
    for id in 0..4 {
        let epoch = full.clone();
        sim.schedule_at(resume + ms(7 * id), Ev::Epoch { to: id, epoch });
    }
    sim.run_until(deadline(HOLE + 30));
    sim.check_invariants();
    for id in 0..4 {
        assert!(sim.commit(id, HOLE).is_some(), "node {id}");
        assert_log_reaches(&sim, id, HOLE + 25);
        let opened = opened_at(sim.trace(id), HOLE);
        assert!(
            opened.len() == 1 && opened[0] >= resume,
            "node {id}: {opened:?}"
        );
        // back in step
        let slot = HOLE + 26;
        assert_eq!(opened_at(sim.trace(id), slot), vec![start_of(slot)]);
    }
}

// R-9: the halt that lets slot 2 open arrives exactly at D_2. The message
// is handled before the gate steps, and the gate opens before it
// declines: slot 2 is opened, never declined.
#[test]
fn a_halt_arriving_at_the_deadline_opens_the_slot_rather_than_declining_it() {
    let mut sim = Sim::build(Params::new(4, 2).b(2));
    // node 3 hears nothing of slot 0, but for the two Finalized below
    sim.drop = Box::new(|_, to, message| to == 3 && message.slot() == Slot(0));
    let finalized = CadenceWireMsg::Finalized {
        slot: Slot(0),
        metablock: sim.full_metablock(0),
    };
    sim.inject_at(
        deadline(2).saturating_sub_delta(ms(1)),
        0,
        &[3],
        finalized.clone(),
    );
    sim.inject_at(deadline(2), 1, &[3], finalized);
    sim.start();
    sim.run_until(deadline(2));
    let probe = sim.probe(3);
    assert!(completed(&sim, 3, 0));
    assert!(probe.next_open > 2, "{probe:?}");
    assert!(!probe.declined.contains(2), "{probe:?}");
    assert_eq!(opened_at(sim.trace(3), 2), vec![deadline(2)]);
    sim.run_until(deadline(10));
    sim.check_invariants();
    assert!(!sim.probe(3).declined.contains(2));
    assert_log_reaches(&sim, 3, 8);
}

// Restarts in a full stall: each validator sends its ranges again, whole,
// and after the heal casts its all-fast-⊥ path votes in ranges; the
// monitor checks that no slot of a range is ever left unrepeated.
#[test]
fn restarts_in_a_stall_resend_the_ranges_whole() {
    let mut sim = Sim::build(Params::new(4, 2).b(2));
    sim.start();
    sim.run_until(deadline(4));
    sim.drop = Box::new(|_, _, _| true);
    for (id, t) in [(0, 9), (1, 13), (2, 17)] {
        sim.schedule_at(deadline(t) + ms(3), Ev::Crash(id));
        sim.schedule_at(deadline(t + 1) + ms(7), Ev::Restart(id));
    }
    sim.run_until(deadline(24) + ms(50));
    sim.drop = Box::new(|_, _, _| false);
    sim.run_until(deadline(40));
    sim.check_invariants();
    for id in 0..4 {
        assert_log_reaches(&sim, id, 36);
        let own = sim.persisted_own(id);
        assert!(own.path_votes.covers(7..24), "node {id}: {own:?}");
    }
}
