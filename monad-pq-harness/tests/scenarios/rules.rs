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

//! Typed wire rules on the sim: late votes, a vacuity control and the in-process refusal.

use monad_pq_harness::prelude::*;

const SEED: u64 = 0x5717;
const WINDOW: std::ops::Range<Slot> = Slot(20)..Slot(40);

fn base() -> Scenario {
    Scenario::new(Question::Protocol, 4)
        .seed(SEED)
        .slots(60)
        .scheme(Scheme::D33LeanSig)
}

fn lag_ms(slot: Slot, at: Offset) -> i128 {
    (at.as_nanos() - Offset::deadline(slot.0).as_nanos()) / 1_000_000
}

scenario! {
    fn late_votes_from_two_nodes_delay_commits_by_the_delay() {
        const BY: Duration = Duration::from_millis(200);
        base()
            .late_votes(WINDOW, 2, BY)
            .late_votes(WINDOW, 3, BY)
            .check(|run, _| {
                let by = i128::try_from(BY.as_millis()).expect("in range");
                for node in 0..run.nodes() {
                    let lags: Vec<(Slot, i128)> = run
                        .commits(node)
                        .map(|(slot, at)| (slot, lag_ms(slot, at)))
                        .collect();
                    let before = lags.iter().find(|(slot, _)| *slot == Slot(10));
                    let (_, on_time) = *before.expect("slot 10 committed");
                    let late = lags.iter().filter(|(_, lag)| *lag == on_time + by).count();
                    assert!(late >= 15, "node {node}: {lags:?}");
                    let after: Vec<i128> = lags
                        .iter()
                        .filter(|(slot, _)| (50..60).contains(&slot.0))
                        .map(|(_, lag)| *lag)
                        .collect();
                    assert_eq!(after, [on_time; 10], "node {node}");
                }
            })
    }

    #[should_panic(
        expected = "vacuous: .drop_kind(Slot(20)..Slot(40), [1], [0, 2, 3], {\"tx\"}) dropped nothing"
    )]
    fn a_drop_kind_that_never_flows_is_vacuous() {
        base().drop_kind(WINDOW, [1], [0, 2, 3], ["tx"])
    }

    #[should_panic(expected = "wire rules land on this backend in a later step")]
    fn a_partition_is_refused_in_process() {
        base()
            .partition(WINDOW, [[0, 1], [2, 3]])
            .pin(Backend::InProcess)
    }
}
