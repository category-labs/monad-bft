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

//! A partition window. Split in halves, no side has a quorum: nothing
//! commits during the split, and everything resumes, in agreement, once it
//! heals. With a minority cut off, the majority carries on and the
//! minority catches up after the heal.

use std::time::Duration;

use monad_pq_api::{CommitPath, NodeId, Slot};
use monad_pq_harness::sim::{
    SimNode, assert_blocks_agree, assert_commits_agree, assert_no_equivocation,
    assert_parallel_matches, at_deadline, end_of, reliable, run_digest, start_swarm, summarize,
    timestamp_of, validator,
};
use monad_sim::Time;
use monad_sim_swarm::{Parallel, Swarm};

const SEED: u64 = 0x5717;
const SLOTS: u64 = 80;
const SPLIT: (u64, u64) = (15, 35);

fn run(
    validators: u64,
    groups: Vec<Vec<u64>>,
    parallel: Option<Parallel<NodeId>>,
) -> Swarm<SimNode> {
    let window = at_deadline(SPLIT.0)..at_deadline(SPLIT.1);
    let groups: Vec<Vec<NodeId>> = groups
        .into_iter()
        .map(|group| group.into_iter().map(NodeId::dummy).collect())
        .collect();
    let network = reliable().partition(window, groups);
    let nodes = (0..validators)
        .map(|id| validator(SEED, id, validators))
        .collect();
    let mut swarm = start_swarm(SEED, network, nodes, parallel);
    swarm.run_until_time(end_of(SLOTS));
    swarm
}

// the blocks a node finalized itself (by its clock) inside a time range
fn finalized_within(swarm: &Swarm<SimNode>, id: NodeId, from: Time, to: Time) -> usize {
    let (from, to) = (timestamp_of(from), timestamp_of(to));
    swarm.with_node(&id, |node| {
        node.blocks()
            .values()
            .filter(|record| (from..to).contains(&record.finalized_at))
            .count()
    })
}

// a margin for the slots already decided when the split starts
const SETTLE: Duration = Duration::from_millis(500);

#[test]
fn halves_without_a_quorum_stall_and_resume() {
    assert_parallel_matches(|parallel| {
        let swarm = run(4, vec![vec![0, 1], vec![2, 3]], parallel);
        let summary = summarize("partition halves", &swarm);
        assert_blocks_agree(&swarm, Slot(SLOTS));
        assert_no_equivocation(&swarm);
        assert_commits_agree(&swarm);
        let (start, end) = (at_deadline(SPLIT.0), at_deadline(SPLIT.1));
        for id in swarm.node_ids() {
            let during = finalized_within(&swarm, id, start + SETTLE, end);
            assert_eq!(during, 0, "{id:?} finalized during the split\n{summary}");
            let after = finalized_within(&swarm, id, end, end_of(SLOTS));
            assert!(after > 0, "{id:?} did not resume\n{summary}");
        }
        run_digest(&swarm)
    });
}

#[test]
fn an_isolated_minority_catches_up() {
    assert_parallel_matches(|parallel| {
        let swarm = run(4, vec![vec![3], vec![0, 1, 2]], parallel);
        let summary = summarize("partition minority", &swarm);
        assert_blocks_agree(&swarm, Slot(SLOTS));
        assert_no_equivocation(&swarm);
        assert_commits_agree(&swarm);
        let (start, end) = (at_deadline(SPLIT.0), at_deadline(SPLIT.1));
        let cut = NodeId::dummy(3);
        assert_eq!(
            finalized_within(&swarm, cut, start + SETTLE, end),
            0,
            "{summary}"
        );
        // the majority closed the split's slots with chain certs, so no repeat
        // reaches the minority after the heal: it fills the gap by Chain Sync,
        // deviation(F-repeat-minority)
        let pulled = swarm.with_node(&cut, |node| node.blocks_on(CommitPath::ChainSync));
        assert!(!pulled.is_empty(), "{summary}");
        for id in (0..3).map(NodeId::dummy) {
            let during = finalized_within(&swarm, id, start + SETTLE, end);
            assert!(during >= 10, "{id:?} stalled in the majority\n{summary}");
        }
        run_digest(&swarm)
    });
}

#[test]
fn eight_validators_split_in_halves() {
    assert_parallel_matches(|parallel| {
        let swarm = run(8, vec![vec![0, 1, 2, 3], vec![4, 5, 6, 7]], parallel);
        let summary = summarize("partition halves 8", &swarm);
        assert_blocks_agree(&swarm, Slot(SLOTS));
        assert_no_equivocation(&swarm);
        assert_commits_agree(&swarm);
        let (start, end) = (at_deadline(SPLIT.0), at_deadline(SPLIT.1));
        for id in swarm.node_ids() {
            let during = finalized_within(&swarm, id, start + SETTLE, end);
            assert_eq!(during, 0, "{id:?} finalized during the split\n{summary}");
            let after = finalized_within(&swarm, id, end, end_of(SLOTS));
            assert!(after > 0, "{id:?} did not resume\n{summary}");
        }
        run_digest(&swarm)
    });
}
