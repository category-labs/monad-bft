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

//! Clock offsets: every node runs its runtime, DA script and alarms on a
//! local clock `sim time + clock offset`.

mod common;

use std::collections::BTreeMap;

use common::{Outcome, Params, Scenario};
use monad_pq_chorus::PqPath;
use monad_sim::ClockDiff;

fn ms(params: &Params, slot: u64) -> u64 {
    params.deadline(slot).as_nanos() as u64 / 1_000_000
}

// per node, its clock offset in ms
fn run(n: u64, offsets_ms: &[(u64, i64)]) -> Outcome {
    let mut params = Params::new(n, 4);
    params.slots = 40;
    let mut scenario = Scenario::new(params.clone());
    scenario.clock_offsets = offsets_ms
        .iter()
        .map(|&(node, ms)| (node, ClockDiff(i128::from(ms) * 1_000_000)))
        .collect::<BTreeMap<_, _>>();
    scenario.run_until_ms(ms(&params, 38))
}

/// Every node finalizes every slot whose deadline is two slots before the
/// end of the run.
fn assert_all_finalized(outcome: &Outcome, n: u64) {
    for node in 0..n {
        let finalized = outcome.finalized_slots(node);
        assert!(
            (0..36).all(|slot| finalized.contains(&slot)),
            "node {node}: {finalized:?}"
        );
    }
}

// offsets within ±Δ/2 (Δ = 50 ms): every slot is finalized everywhere, on
// the fast path, except at a node exactly Δ/2 behind: on the fixed-schedule
// runtime it finalizes through the Gadget in the n = 7 case (the others'
// Finalized arrive before its own fast decision; the baseline showed the
// same for a single node at −25 ms, docs/pq-issues.md B.2), still without
// a gap
#[test]
fn offsets_within_half_delta_keep_every_slot() {
    let cases: [(u64, &[(u64, i64)]); 3] = [
        (4, &[(0, 25), (1, -25), (2, 10), (3, -15)]),
        (4, &[(0, 25), (1, 25), (2, -25), (3, -25)]),
        (7, &[(0, 25), (1, -25), (2, 12), (4, 20), (5, -20)]),
    ];
    for (n, skews) in cases {
        let outcome = run(n, skews);
        outcome.assert_safety();
        assert_all_finalized(&outcome, n);
        for node in 0..n {
            for slot in 0..36 {
                let (_, _, path) = outcome.final_of(node, slot).unwrap();
                let half_delta_behind = skews.contains(&(node, -25));
                assert!(
                    path == PqPath::Fast || (half_delta_behind && path == PqPath::Gadget),
                    "{skews:?}: node {node}, slot {slot}: {path:?}"
                );
            }
        }
    }
}

// one node 40 ms (< Δ) behind or ahead keeps up: it finalizes every slot
// itself. Observed: the fast path throughout; a single node exactly Δ/2 =
// 25 ms behind instead finalizes every slot through the Gadget (the
// others' Finalized messages arrive before its own fast decision), still
// without a gap.
#[test]
fn node_off_by_less_than_delta_keeps_up() {
    for skew in [-40, -25, 40] {
        let outcome = run(4, &[(3, skew)]);
        outcome.assert_safety();
        assert_all_finalized(&outcome, 4);
    }
}
