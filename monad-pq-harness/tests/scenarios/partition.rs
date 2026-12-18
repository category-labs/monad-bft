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

use monad_pq_harness::{prelude::*, sim::timestamp_of};

const SEED: u64 = 0x5717;
const SLOTS: u64 = 80;
const SPLIT: (u64, u64) = (15, 35);

fn split(validators: u64, groups: Vec<Vec<u64>>, cut: Vec<u64>) -> Scenario {
    Scenario::new(Question::Protocol, validators)
        .seed(SEED)
        .slots(SLOTS)
        .scheme(Scheme::D33LeanSig)
        .sim_drop_during(Slot(SPLIT.0), Slot(SPLIT.1), cut, move |_| {
            let groups: Vec<Vec<NodeId>> = groups
                .iter()
                .map(|group| group.iter().copied().map(NodeId::dummy).collect())
                .collect();
            Box::new(move |link, _| {
                groups
                    .iter()
                    .any(|group| group.contains(&link.from) != group.contains(&link.to))
            })
        })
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

fn stall_and_resume(name: &'static str, scenario: Scenario) -> Scenario {
    scenario.sim_check(move |swarm, _| {
        let summary = summarize(name, swarm);
        assert_blocks_agree(swarm, Slot(SLOTS));
        let (start, end) = (at_deadline(SPLIT.0), at_deadline(SPLIT.1));
        for id in swarm.node_ids() {
            let during = finalized_within(swarm, id, start + SETTLE, end);
            assert_eq!(during, 0, "{id:?} finalized during the split\n{summary}");
            let after = finalized_within(swarm, id, end, end_of(SLOTS));
            assert!(after > 0, "{id:?} did not resume\n{summary}");
        }
    })
}

scenario! {
    fn halves_without_a_quorum_stall_and_resume() {
        stall_and_resume(
            "partition halves",
            split(4, vec![vec![0, 1], vec![2, 3]], vec![0, 1, 2, 3]),
        )
    }

    fn an_isolated_minority_catches_up() {
        split(4, vec![vec![3], vec![0, 1, 2]], vec![3]).sim_check(|swarm, _| {
            let summary = summarize("partition minority", swarm);
            assert_blocks_agree(swarm, Slot(SLOTS));
            let (start, end) = (at_deadline(SPLIT.0), at_deadline(SPLIT.1));
            let cut = NodeId::dummy(3);
            assert_eq!(
                finalized_within(swarm, cut, start + SETTLE, end),
                0,
                "{summary}"
            );
            // the majority closed the split's slots with chain certs, so no repeat
            // reaches the minority after the heal: it fills the gap by Chain Sync,
            // deviation(F-repeat-minority)
            let pulled = swarm.with_node(&cut, |node| node.blocks_on(CommitPath::ChainSync));
            assert!(!pulled.is_empty(), "{summary}");
            for id in (0..3).map(NodeId::dummy) {
                let during = finalized_within(swarm, id, start + SETTLE, end);
                assert!(during >= 10, "{id:?} stalled in the majority\n{summary}");
            }
        })
    }

    fn eight_validators_split_in_halves() {
        stall_and_resume(
            "partition halves 8",
            split(
                8,
                vec![vec![0, 1, 2, 3], vec![4, 5, 6, 7]],
                (0..8).collect(),
            ),
        )
    }
}
