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

//! The walking skeleton: every validator correct, a reliable network. Every
//! slot commits on the fast path everywhere, every node emits the same
//! BlockEntries, chain certificates form, and the parallel engine gives the
//! sequential run.

use monad_pq_api::{CommitPath, NodeId, Slot};
use monad_pq_harness::sim::{
    SimNode, assert_blocks_agree, assert_committed_on, end_of, parallel_from_env, reliable,
    run_digest, start_swarm, validator,
};
use monad_sim_swarm::Parallel;

const SEED: u64 = 0xFA57;
const SLOTS: u64 = 48;

fn run(validators: u64, parallel: Option<Parallel<NodeId>>) -> u64 {
    let nodes: Vec<SimNode> = (0..validators)
        .map(|id| validator(SEED, id, validators))
        .collect();
    let mut swarm = start_swarm(SEED, reliable(), nodes, parallel);
    swarm.run_until_time(end_of(SLOTS));

    let horizon = Slot(SLOTS);
    assert_committed_on(&swarm, horizon, CommitPath::Fast);
    let blocks = assert_blocks_agree(&swarm, horizon);
    // proposals made it into the chain, not only empty metablocks
    let included: usize = blocks
        .values()
        .map(|entry| {
            entry
                .entries
                .iter()
                .filter(|lane| lane.is_included())
                .count()
        })
        .sum();
    assert!(included as u64 >= SLOTS, "only {included} lanes included");
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            assert_eq!(node.incarnation(), 0);
            // chain certificates form and Cadence agrees on the cap
            let cap = node.agreed_cap();
            assert!(cap >= Slot(SLOTS / 2), "node {id:?} agreed cap {cap:?}");
            // and state certificates, from execution through State Sync
            let exec = node.exec_cap();
            assert!(exec >= Slot(SLOTS / 2), "node {id:?} exec cap {exec:?}");
            for (slot, record) in node.blocks() {
                // every lane with a proposer is included, every other one not
                let assigned = record.proposers.iter().map(Option::is_some);
                let included = record.entry.entries.iter().map(|entry| entry.is_included());
                assert!(assigned.eq(included), "node {id:?} at {slot:?}");
                // every included proposal resolved to its bytes
                for (entry, bytes) in record
                    .entry
                    .entries
                    .iter()
                    .zip(record.entry.proposals.iter())
                {
                    let included = entry.is_included();
                    assert_eq!(included, bytes.is_some(), "node {id:?} at {slot:?}");
                }
            }
        });
    }
    run_digest(&swarm)
}

#[test]
fn four_validators_commit_every_slot_on_the_fast_path() {
    run(4, parallel_from_env());
}

#[test]
fn eight_validators_commit_every_slot_on_the_fast_path() {
    run(8, parallel_from_env());
}

#[test]
fn the_parallel_engine_gives_the_sequential_run() {
    let sequential = run(4, None);
    assert_eq!(sequential, run(4, None), "a run repeats");
    for threads in [1, 4] {
        let parallel = Parallel::default().threads(threads);
        assert_eq!(run(4, Some(parallel)), sequential, "{threads} threads");
    }
}
