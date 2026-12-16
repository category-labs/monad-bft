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

//! Catch-up of a validator that is behind. A validator boots 130 slots
//! late, past the slots its peers still repeat: their agreed cap passed
//! those slots long ago, so no Cadence message of theirs reaches it again.
//! It declines the slots whose deadlines passed before it booted, finalizes
//! none of them itself, and takes the peers' chain cert as its cap: Chain
//! Sync pulls the metablocks (and proposals) below the cap and emits the
//! same BlockEntries, committed by Chain Sync. Above the cap the gate opens
//! slots on time again and Cadence commits them.
//!
//! The second half cuts f validators off while the others finalize K
//! non-empty slots. The majority's chain certs close each slot right after
//! it finalizes, so at the heal no repeat carries a slot of the cut: the
//! cut-off validators take the majority's cap and Chain Sync pulls the
//! whole cut, payloads included, from the peers' retained proposals (4000
//! slots by default; past them State Sync takes over). No slot is skipped
//! and no payload is lost, whatever K up to the retention.

use monad_pq_api::{CommitPath, NodeId, Slot};
use monad_sim_swarm::Parallel;

use crate::harness::{
    assert_blocks_agree, assert_commits_agree, assert_no_equivocation, assert_parallel_matches,
    at_deadline, end_of, reliable, restart_at, run_digest, start_swarm, summarize, validator,
};

const SEED: u64 = 0xCA7C;
const BOOT: u64 = 130;
const SLOTS: u64 = 170;

fn run(validators: u64, parallel: Option<Parallel<NodeId>>) -> u64 {
    let late = NodeId::dummy(validators - 1);
    let nodes = (0..validators)
        .map(|id| {
            let node = validator(SEED, id, validators);
            if NodeId::dummy(id) == late {
                node.start_down()
            } else {
                node
            }
        })
        .collect();
    let mut swarm = start_swarm(SEED, reliable(), nodes, parallel);
    restart_at(&mut swarm, late, at_deadline(BOOT));
    swarm.run_until_time(end_of(SLOTS));
    let summary = summarize(&format!("catchup {validators}"), &swarm);

    assert_blocks_agree(&swarm, Slot(SLOTS));
    assert_no_equivocation(&swarm);
    swarm.with_node(&late, |node| {
        // it voted ⊥ in every slot whose deadline had passed at its boot,
        // in its range of votes, and opens the later slots on time
        let declined = node.range_slots("vote");
        assert!((0..BOOT).map(Slot).all(|slot| declined.contains(&slot)));
        let on_time = &node.slot_log().opened_on_time;
        assert!(
            (BOOT + 2..SLOTS)
                .map(Slot)
                .all(|slot| on_time.contains(&slot))
        );
        // the slots before the boot came from Chain Sync, not from Cadence:
        // it declined them at boot and no peer repeats them any more
        let pulled = node.blocks_on(CommitPath::ChainSync);
        assert!(
            (0..BOOT - 10).map(Slot).all(|slot| pulled.contains(&slot)),
            "pulled {pulled:?}\n{summary}"
        );
        assert!(node.commits().range(..Slot(BOOT - 10)).next().is_none());
        // and Cadence commits again once it is caught up
        assert!(
            node.commits().range(Slot(BOOT + 10)..).count() >= 10,
            "{summary}"
        );
        // the mechanism: metablocks and proposals were requested and served
        for kind in ["metablock-req", "proposal-req"] {
            assert!(node.sent(kind) > 0, "no {kind} sent\n{summary}");
        }
        for kind in ["metablock-resp", "proposal-resp"] {
            assert!(node.delivered(kind) > 0, "no {kind} delivered\n{summary}");
        }
    });
    run_digest(&swarm)
}

#[test]
fn a_late_validator_catches_up_by_chain_sync() {
    assert_parallel_matches(|parallel| run(4, parallel));
}

#[test]
fn eight_validators_late_one() {
    assert_parallel_matches(|parallel| run(8, parallel));
}

const CUT_FROM: u64 = 20;
// slots after the heal, for the backlog to be caught up
const CUT_AFTER: u64 = 100;

// 8 validators; 6 and 7 (f) are cut off from the others for `cut` slots
// from CUT_FROM. Every slot is emitted everywhere, the same, with every
// payload of every included lane; the cut-off pair has the majority's
// non-empty slots of the cut.
fn cut_off(cut: u64) {
    const VALIDATORS: u64 = 8;
    let seed = 0xFEED;
    let window = at_deadline(CUT_FROM)..at_deadline(CUT_FROM + cut);
    let majority: Vec<NodeId> = (0..6).map(NodeId::dummy).collect();
    let minority: Vec<NodeId> = (6..8).map(NodeId::dummy).collect();
    let network = reliable().partition(window, [majority, minority.clone()]);
    let nodes = (0..VALIDATORS)
        .map(|id| validator(seed, id, VALIDATORS))
        .collect();
    let mut swarm = start_swarm(seed, network, nodes, None);
    let horizon = CUT_FROM + cut + CUT_AFTER;
    swarm.run_until_time(end_of(horizon));
    let summary = summarize(&format!("cut off {cut}"), &swarm);

    let blocks = assert_blocks_agree(&swarm, Slot(horizon));
    assert_commits_agree(&swarm);
    assert_no_equivocation(&swarm);
    // every included lane has its payload (the entries agree, payloads
    // included, so this holds at every validator)
    for (slot, entry) in &blocks {
        for (lane, included) in entry.entries.iter().enumerate() {
            if included.is_included() {
                assert!(
                    entry.proposals.as_slice()[lane].is_some(),
                    "{slot:?} lane {lane} has no payload\n{summary}"
                );
            }
        }
    }
    // the majority went on: most slots of the cut are not empty
    let cut_slots = (CUT_FROM..CUT_FROM + cut).map(Slot);
    let full = cut_slots
        .filter(|slot| blocks[slot].entries.iter().any(|entry| entry.is_included()))
        .count() as u64;
    assert!(4 * full >= 3 * cut, "{full} of {cut} non-empty\n{summary}");
    for id in minority {
        swarm.with_node(&id, |node| {
            // the cut was filled by Chain Sync: the majority's chain certs
            // closed its slots as they finalized, so no repeat of theirs
            // carried one after the heal (F-repeat-minority)
            let range = Slot(CUT_FROM + 10)..Slot(CUT_FROM + cut);
            let pulled = node.blocks().range(range);
            let pulled = pulled.filter(|(_, record)| record.path == CommitPath::ChainSync);
            assert_eq!(pulled.count() as u64, cut - 10, "{id:?}\n{summary}");
            let by_cadence = node.commits().range(Slot(CUT_FROM + cut + 10)..).count() as u64;
            assert!(
                by_cadence >= CUT_AFTER / 2,
                "{id:?}: {by_cadence}\n{summary}"
            );
        });
    }
}

#[test]
fn a_minority_cut_off_for_50_slots_misses_no_payload() {
    cut_off(50);
}

#[test]
fn a_minority_cut_off_for_300_slots_misses_no_payload() {
    cut_off(300);
}

#[test]
#[ignore = "a cut-off of 2000 slots: about 12 s in release, minutes in debug"]
fn a_minority_cut_off_for_2000_slots_misses_no_payload() {
    cut_off(2000);
}
