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

//! A full stall on the fixed schedule. The validators are split in halves,
//! neither with a quorum, for K slots. The gate keeps opening slots until B
//! of them wait for their halt, then each validator declines every later
//! slot at its deadline: it casts the all-⊥ vote, which goes out in its
//! range of votes, and takes no other step but those of the empty outcome
//! and of the halting gadget. Once the split heals, the ranges finalize the
//! declined backlog empty in the decline book, every slot commits (the
//! all-⊥ metablock where every validator declined), the agreed cap passes
//! the backlog, and the gate opens slots on time again.
//!
//! The heal comes on the slot grid (at a deadline) and 50 ms off it.

use std::{collections::BTreeSet, time::Duration};

use monad_pq_api::{CommitPath, Entry, NodeId, Slot};
use monad_pq_cadence::Schedule;
use monad_sim::Time;
use monad_sim_swarm::{Parallel, Swarm};

use crate::harness::{
    SimNode, assert_blocks_agree, assert_commits_agree, assert_no_equivocation,
    assert_parallel_matches, at_deadline, crash_at, end_of, node_config, reliable, restart_at,
    run_digest, start_swarm, summarize, timestamp_of, validator,
};

const SEED: u64 = 0x57A1;
const VALIDATORS: u64 = 4;
const STALL_FROM: u64 = 20;
// slots after the heal, for the backlog to finish and the clock to resume
const AFTER: u64 = 100;

// the gate width and the schedule of the scenarios' validators
fn gate() -> (u64, Schedule) {
    let cadence = node_config(SEED, 0, VALIDATORS)
        .cadence()
        .expect("a valid config");
    (cadence.concurrency.get(), cadence.schedule)
}

fn halves() -> Vec<Vec<NodeId>> {
    vec![
        vec![NodeId::dummy(0), NodeId::dummy(1)],
        vec![NodeId::dummy(2), NodeId::dummy(3)],
    ]
}

fn heal_time(stalled: u64, offset: Duration) -> Time {
    at_deadline(STALL_FROM + stalled) + offset
}

fn run(
    stalled: u64,
    offset: Duration,
    parallel: Option<Parallel<NodeId>>,
    nodes: Vec<SimNode>,
    events: impl FnOnce(&mut Swarm<SimNode>),
) -> Swarm<SimNode> {
    let window = at_deadline(STALL_FROM)..heal_time(stalled, offset);
    let network = reliable().partition(window, halves());
    let mut swarm = start_swarm(SEED, network, nodes, parallel);
    events(&mut swarm);
    swarm.run_until_time(end_of(STALL_FROM + stalled + AFTER));
    swarm
}

fn validators() -> Vec<SimNode> {
    (0..VALIDATORS)
        .map(|id| validator(SEED, id, VALIDATORS))
        .collect()
}

// the slots of `range` that no validator opened before their deadline
fn declined_everywhere(swarm: &Swarm<SimNode>, range: std::ops::Range<u64>) -> BTreeSet<Slot> {
    let mut on_time = BTreeSet::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            on_time.extend(node.slot_log().opened_on_time.iter().copied());
        });
    }
    range
        .map(Slot)
        .filter(|slot| !on_time.contains(slot))
        .collect()
}

fn assert_full_stall_heals(name: &str, swarm: &Swarm<SimNode>, stalled: u64, offset: Duration) {
    let summary = summarize(name, swarm);
    let (width, schedule) = gate();
    let horizon = Slot(STALL_FROM + stalled + AFTER);
    // every slot emitted at every validator, the same, and nobody
    // equivocated: no own vote with a root in a slot its range covers
    let blocks = assert_blocks_agree(swarm, horizon);
    assert_commits_agree(swarm);
    assert_no_equivocation(swarm);

    // where every validator declined, the slot is empty
    let declined = declined_everywhere(swarm, STALL_FROM..STALL_FROM + stalled);
    assert!(
        declined.len() as u64 >= stalled.saturating_sub(2 * width),
        "{name}: only {} slots declined everywhere\n{summary}",
        declined.len()
    );
    for slot in &declined {
        let entry = &blocks[slot];
        assert!(
            entry.entries.iter().all(|entry| *entry == Entry::Excluded),
            "{name}: declined {slot:?} is not empty"
        );
    }

    // the gate never had more than B slots open at once
    for id in swarm.node_ids() {
        let max_open = swarm.with_node(&id, |node| node.slot_log().max_open);
        assert!(
            max_open as u64 <= width,
            "{name}: {id:?} had {max_open} slots open, B = {width}"
        );
    }

    // the first slot after the heal that every validator opened on time
    // finalizes on the fast path everywhere; the backlog of declined slots
    // finalizes within the lead, so it is one of the first that start after
    // the heal
    let heal = timestamp_of(heal_time(stalled, offset));
    let after_heal = (0..)
        .find(|slot| schedule.start(*slot) >= heal)
        .expect("a later slot");
    let first = (after_heal..horizon.0)
        .map(Slot)
        .find(|slot| {
            swarm
                .node_ids()
                .iter()
                .all(|id| swarm.with_node(id, |node| node.slot_log().opened_on_time.contains(slot)))
        })
        .unwrap_or_else(|| panic!("{name}: no slot opened on time after the heal\n{summary}"));
    assert!(
        first.0 < after_heal + 10,
        "{name}: the first slot opened on time is {first:?}, the heal at slot {after_heal}\n{summary}"
    );
    for id in swarm.node_ids() {
        let path = swarm.with_node(&id, |node| {
            node.commits().get(&first).map(|(_, path)| *path)
        });
        assert_eq!(
            path,
            Some(CommitPath::Fast),
            "{name}: {id:?} at {first:?}\n{summary}"
        );
    }
}

const STALLED: u64 = 300;

#[test]
fn a_full_stall_heals_on_the_slot_grid() {
    assert_parallel_matches(|parallel| {
        let offset = Duration::ZERO;
        let swarm = run(STALLED, offset, parallel, validators(), |_| {});
        assert_full_stall_heals("stall on the grid", &swarm, STALLED, offset);
        run_digest(&swarm)
    });
}

#[test]
fn a_full_stall_heals_off_the_slot_grid() {
    let offset = Duration::from_millis(50);
    let swarm = run(STALLED, offset, None, validators(), |_| {});
    assert_full_stall_heals("stall off the grid", &swarm, STALLED, offset);
}

// F-cs-cumulative, F-ss-cumulative: the backlog of a stall commits and
// executes in runs, and a run costs one chain vote and one state vote. A
// stall longer by 1000 slots (100 s) adds the refreshes of the latest votes
// over that time and the answers to them, not a vote per slot.
#[test]
fn a_longer_stall_adds_no_vote_per_slot() {
    const LONGER: u64 = 1_000;
    let sent = |stalled: u64| {
        let swarm = run(stalled, Duration::ZERO, None, validators(), |_| {});
        assert_full_stall_heals("stall", &swarm, stalled, Duration::ZERO);
        let most = |kind: &str| {
            let ids = swarm.node_ids();
            let sent = ids
                .iter()
                .map(|id| swarm.with_node(id, |node| node.sent(kind)));
            sent.max().expect("validators")
        };
        (most("chain-vote"), most("state-vote"))
    };
    let (short, long) = (sent(STALLED), sent(STALLED + LONGER));
    let others = VALIDATORS - 1;
    // per second of stall: one refresh to the others, and an answer to each
    // of their refreshes
    let seconds = LONGER / 10;
    let allowed = seconds * 2 * others + 20 * others;
    assert!(allowed < LONGER * others / 4);
    for (kind, short, long) in [("chain", short.0, long.0), ("state", short.1, long.1)] {
        assert!(
            long <= short + allowed,
            "{kind} votes: {short} after {STALLED} slots, {long} after {LONGER} more"
        );
    }
}

// A validator that declined slots in a stall crashes and restarts while
// the stall goes on. Its own ranges and the book's decisions are
// persisted, so the new incarnation sends no vote with a root in a slot it
// declined (assert_no_equivocation counts that as equivocation), and the
// chain resumes after the heal with every slot emitted everywhere.
#[test]
fn a_restart_during_a_stall_votes_no_root_in_a_declined_slot() {
    const STALLED: u64 = 150;
    const CRASH: u64 = STALL_FROM + 100;
    const BOOT: u64 = STALL_FROM + 120;
    let (width, _) = gate();
    // the crash comes after the gate ran out of seats and the node declined
    assert!(STALL_FROM + width < CRASH, "B = {width}");
    let crashed = NodeId::dummy(0);
    let offset = Duration::ZERO;
    let swarm = run(STALLED, offset, None, validators(), |swarm| {
        crash_at(swarm, crashed, at_deadline(CRASH));
        restart_at(swarm, crashed, at_deadline(BOOT));
    });
    let summary = summarize("stall restart", &swarm);
    swarm.with_node(&crashed, |node| {
        assert_eq!(node.incarnation(), 1);
        let declined = node.range_slots("vote");
        let before = (STALL_FROM + width..CRASH).map(Slot);
        let before: Vec<Slot> = before.filter(|slot| declined.contains(slot)).collect();
        assert!(!before.is_empty(), "no decline before the crash\n{summary}");
    });
    assert_blocks_agree(&swarm, Slot(STALL_FROM + STALLED + AFTER));
    assert_commits_agree(&swarm);
    assert_no_equivocation(&swarm);
}
