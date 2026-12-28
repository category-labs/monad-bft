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
//! minority catches up after the heal. The four-validator cases also run
//! in-process and on UDP.

use monad_pq_harness::prelude::*;

const SEED: u64 = 0x5717;
pub(crate) const SLOTS: u64 = 80;
pub(crate) const SPLIT: (u64, u64) = (15, 35);

pub(crate) fn split(validators: u64) -> Scenario {
    Scenario::new(Question::Protocol, validators)
        .seed(SEED)
        .slots(SLOTS)
        .scheme(Scheme::D33LeanSig)
}

pub(crate) fn commits_within(run: &RunView<'_>, node: u64, from: Offset, to: Offset) -> usize {
    run.commits(node)
        .filter(|(_, at)| (from..to).contains(at))
        .count()
}

// a margin for the slots already decided when the split starts
const SETTLE: Duration = Duration::from_millis(500);

pub(crate) fn split_offsets() -> (Offset, Offset) {
    (
        Offset::deadline(SPLIT.0) + SETTLE,
        Offset::deadline(SPLIT.1),
    )
}

pub(crate) fn nothing_commits_in_the_window(run: &RunView<'_>) {
    let (settled, healed) = split_offsets();
    for node in 0..run.nodes() {
        assert_eq!(commits_within(run, node, settled, healed), 0, "node {node}");
        let after = commits_within(run, node, healed, Offset::end_of(SLOTS));
        assert!(after > 0, "node {node} did not resume");
    }
}

fn halves<G: IntoIterator<Item = u64>>(
    validators: u64,
    groups: impl IntoIterator<Item = G>,
) -> Scenario {
    split(validators)
        .partition(Slot(SPLIT.0)..Slot(SPLIT.1), groups)
        .check(|run, _| nothing_commits_in_the_window(run))
}

fn minority() -> Scenario {
    split(4)
        .isolate(Slot(SPLIT.0)..Slot(SPLIT.1), 3)
        .check(|run, _| {
            let (settled, healed) = split_offsets();
            assert_eq!(commits_within(run, 3, settled, healed), 0);
            let filled = run
                .commits(3)
                .filter(|(slot, at)| (SPLIT.0..SPLIT.1).contains(&slot.0) && *at >= healed)
                .count();
            assert!(filled >= 10, "node 3 filled {filled} of the split's slots");
            for node in 0..3 {
                let during = commits_within(run, node, settled, healed);
                assert!(
                    during >= 10,
                    "node {node} stalled in the majority: {during}"
                );
            }
        })
}

fn agreed(name: &'static str, scenario: Scenario) -> Scenario {
    scenario.sim_check(move |swarm, _| {
        summarize(name, swarm);
        assert_blocks_agree(swarm, Slot(SLOTS));
    })
}

scenario! {
    fn halves_without_a_quorum_stall_and_resume() {
        agreed("partition halves", halves(4, [[0, 1], [2, 3]]))
    }

    fn an_isolated_minority_catches_up() {
        agreed("partition minority", minority()).sim_check(|swarm, _| {
            // the majority closed the split's slots with chain certs, so no repeat
            // reaches the minority after the heal: it fills the gap by Chain Sync,
            // deviation(F-repeat-minority)
            let pulled = swarm.with_node(&NodeId::dummy(3), |node| {
                node.blocks_on(CommitPath::ChainSync)
            });
            assert!(!pulled.is_empty(), "{}", summarize("partition minority", swarm));
        })
    }

    fn eight_validators_split_in_halves() {
        agreed("partition halves 8", halves(8, [[0, 1, 2, 3], [4, 5, 6, 7]]))
    }

    fn halves_without_a_quorum_stall_and_resume_in_process() {
        halves(4, [[0, 1], [2, 3]]).pin(Backend::InProcess)
    }

    fn an_isolated_minority_catches_up_in_process() {
        minority().pin(Backend::InProcess)
    }

    fn halves_without_a_quorum_stall_and_resume_on_udp() {
        halves(4, [[0, 1], [2, 3]]).pin(Backend::Udp)
    }

    fn an_isolated_minority_catches_up_on_udp() {
        minority().pin(Backend::Udp)
    }
}
