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

//! Random message loss: every node keeps committing and agrees, and the
//! repeater's retransmissions carry the slots through.

use std::ops::Range;

use monad_pq_api::{CommitPath, NodeId, Slot};
use monad_sim_swarm::Parallel;

use crate::harness::{
    SimMessage, assert_blocks_agree, assert_commits_agree, assert_no_equivocation,
    assert_parallel_matches, cadence_of, consensus_slot, end_of, reliable, run_digest, start_swarm,
    summarize, validator,
};

const SEED: u64 = 0x1055;
const SLOTS: u64 = 60;
// Random loss alone rarely stalls a slot past the repeat interval (2 delta),
// so the first copy of every Cadence message of these slots is lost too.
const FIRST_COPIES_LOST: Range<u64> = 20..22;

fn first_copy_lost(message: &SimMessage) -> bool {
    let Some(cadence) = cadence_of(&message.message) else {
        return false;
    };
    !message.resend
        && consensus_slot(&cadence).is_some_and(|slot| FIRST_COPIES_LOST.contains(&slot.0))
}

fn run(validators: u64, loss: f64, parallel: Option<Parallel<NodeId>>) -> u64 {
    let nodes = (0..validators)
        .map(|id| validator(SEED, id, validators))
        .collect();
    let network = reliable()
        .loss(loss)
        .drop_if(|_, message| first_copy_lost(message));
    let mut swarm = start_swarm(SEED, network, nodes, parallel);
    swarm.run_until_time(end_of(SLOTS));
    let summary = summarize(&format!("loss {validators} {loss}"), &swarm);

    assert_blocks_agree(&swarm, Slot(SLOTS));
    assert_no_equivocation(&swarm);
    let resent: u64 = swarm
        .node_ids()
        .iter()
        .map(|id| swarm.with_node(id, |node| node.resent()))
        .sum();
    assert!(resent > 0, "no retransmission\n{summary}");
    // and a repeat carried a slot: somewhere the first copy of a Cadence
    // message to arrive was a resend, before that node committed its slot
    let carried: usize = swarm
        .node_ids()
        .iter()
        .map(|id| swarm.with_node(id, |node| node.carried().len()))
        .sum();
    assert!(carried > 0, "no repeat carried a slot\n{summary}");
    assert_commits_agree(&swarm);
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            // Cadence itself committed (most) slots, on any path
            let committed = node.commits().range(..Slot(SLOTS)).count() as u64;
            assert!(committed >= SLOTS * 9 / 10, "{id:?}\n{summary}");
        });
    }
    // the slots whose first copies were all lost: repeats carried a quorum
    // to commit them in Cadence (a node left out catches up as at any slot)
    for slot in FIRST_COPIES_LOST.map(Slot) {
        let carried = swarm
            .node_ids()
            .iter()
            .filter(|id| {
                swarm.with_node(id, |node| {
                    let path = node.commits().get(&slot).map(|(_, path)| *path);
                    node.carried().contains(&slot)
                        && path.is_some_and(|path| path != CommitPath::ChainSync)
                })
            })
            .count() as u64;
        assert!(
            3 * carried > 2 * validators,
            "{slot:?} {carried}\n{summary}"
        );
    }
    run_digest(&swarm)
}

#[test]
fn five_percent_loss() {
    assert_parallel_matches(|parallel| run(4, 0.05, parallel));
}

#[test]
fn ten_percent_loss() {
    assert_parallel_matches(|parallel| run(4, 0.10, parallel));
}

#[test]
fn eight_validators_at_ten_percent_loss() {
    assert_parallel_matches(|parallel| run(8, 0.10, parallel));
}
