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

//! Clock skew: how far the validators' clocks may be apart. A validator
//! reads the simulation's time plus its offset; deadlines are a function of
//! the slot, so a clock that is ahead votes early and one that is behind
//! proposes late. 10 ms links, delta 150 ms, proposals sealed 500 ms before
//! the deadline (the lead).
//!
//! Safety never depends on the clocks: every run asserts agreement and no
//! equivocation. What the clocks cost:
//!
//! - all within delta of true time (any two at most 2 delta apart): nothing.
//!   Every slot commits on the fast path and includes every proposal. This
//!   is the bound to keep; `wan.rs` runs inside it (normal offsets of 4 ms).
//! - any two up to 400 ms apart: still nothing past the first slots, as
//!   observed. The limit is the lead less the two hops of a proposal (its
//!   header, and the chunks the others relay), 480 ms here: a proposal
//!   sealed by the latest clock must be decodable at the earliest one
//!   before its deadline.
//! - at most f validators off by any amount: their own lanes are excluded
//!   (the others vote before their proposals arrive, or their votes come
//!   before the others' proposals), every other lane is included, and every
//!   slot stays on the fast path.
//! - more than f apart by more than the lead: the fast path is lost. Slots
//!   finalize through Coda, at the pace of the quorum's clocks, and stay
//!   live, but include next to no proposal.

use monad_pq_api::{CommitPath, NodeId, Slot};
use monad_pq_harness::sim::{
    SimNode, assert_blocks_agree, assert_commits_agree, assert_no_equivocation,
    assert_parallel_matches, end_of, reliable, run_digest, start_swarm, summarize, validator,
};
use monad_sim::ClockDiff;
use monad_sim_swarm::{Parallel, Swarm};

const SEED: u64 = 0x5CE3;
const SLOTS: u64 = 80;
// every validator emits the slots below it, however slow the clocks
const HORIZON: Slot = Slot(60);
// CadenceConfig::default().delta
const DELTA_MS: i64 = 150;

fn run(offsets_ms: &[i64], parallel: Option<Parallel<NodeId>>) -> Swarm<SimNode> {
    let validators = offsets_ms.len() as u64;
    let nodes = (0..validators)
        .map(|id| {
            let offset = ClockDiff(i128::from(offsets_ms[id as usize]) * 1_000_000);
            validator(SEED, id, validators).with_clock_offset(offset)
        })
        .collect();
    let mut swarm = start_swarm(SEED, reliable(), nodes, parallel);
    swarm.run_until_time(end_of(SLOTS));
    swarm
}

// agreement, no equivocation, and every validator emitted through HORIZON
fn assert_safe_and_live(swarm: &Swarm<SimNode>) {
    assert_blocks_agree(swarm, HORIZON);
    assert_commits_agree(swarm);
    assert_no_equivocation(swarm);
}

// the commits in `from..HORIZON`, over all validators: (fast, other)
fn paths(swarm: &Swarm<SimNode>, from: Slot) -> (usize, usize) {
    let (mut fast, mut other) = (0, 0);
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for (_, (_, path, _)) in node.commits().range(from..HORIZON) {
                match path {
                    CommitPath::Fast => fast += 1,
                    _ => other += 1,
                }
            }
        });
    }
    (fast, other)
}

// the lanes of the proposers `of` selects in the blocks `from..HORIZON`:
// (included, assigned)
fn lanes(swarm: &Swarm<SimNode>, from: Slot, of: impl Fn(u64) -> bool) -> (usize, usize) {
    swarm.with_node(&NodeId::dummy(0), |node| {
        let (mut included, mut assigned) = (0, 0);
        for (_, record) in node.blocks().range(from..HORIZON) {
            let entries = record.entry.entries.iter();
            for (proposer, entry) in record.proposers.iter().zip(entries) {
                if proposer.is_some_and(|proposer| of(u64::from(proposer))) {
                    assigned += 1;
                    included += usize::from(entry.is_included());
                }
            }
        }
        (included, assigned)
    })
}

// every slot from `from` on the fast path at every validator, every
// proposal included
fn assert_fast_and_full(name: &str, swarm: &Swarm<SimNode>, from: Slot) {
    let summary = summarize(name, swarm);
    assert_safe_and_live(swarm);
    let (fast, other) = paths(swarm, from);
    assert!(
        fast > 0 && other == 0,
        "{name}: {other} off the fast path\n{summary}"
    );
    let (included, assigned) = lanes(swarm, from, |_| true);
    assert!(
        assigned > 0 && included == assigned,
        "{name}: {included} of {assigned}"
    );
}

// validators 0, 2, .. are `ms` ahead, the others as much behind
fn alternating(validators: u64, ms: i64) -> Vec<i64> {
    (0..validators)
        .map(|id| if id % 2 == 0 { ms } else { -ms })
        .collect()
}

// evenly from `ms` behind to `ms` ahead
fn staircase(validators: u64, ms: i64) -> Vec<i64> {
    let steps = validators as i64 - 1;
    (0..validators as i64)
        .map(|id| 2 * ms * id / steps - ms)
        .collect()
}

// the first `count` validators are off by `ms`
fn some_off(validators: u64, count: u64, ms: i64) -> Vec<i64> {
    (0..validators)
        .map(|id| if id < count { ms } else { 0 })
        .collect()
}

fn f(validators: u64) -> u64 {
    (validators - 1) / 3
}

#[test]
fn clocks_within_delta_keep_every_slot_fast_and_full() {
    for validators in [4, 7] {
        let cases = [
            ("alternating", alternating(validators, DELTA_MS)),
            ("staircase", staircase(validators, DELTA_MS)),
            ("one ahead", some_off(validators, 1, DELTA_MS)),
            (
                "f + 1 behind",
                some_off(validators, f(validators) + 1, -DELTA_MS),
            ),
        ];
        for (name, offsets) in cases {
            let swarm = run(&offsets, None);
            let name = format!("skew delta {validators} {name}");
            assert_fast_and_full(&name, &swarm, Slot::FIRST);
        }
    }
}

#[test]
fn skewed_clocks_run_the_same_on_the_parallel_engine() {
    assert_parallel_matches(|parallel| {
        let swarm = run(&alternating(4, DELTA_MS), parallel);
        assert_fast_and_full("skew parallel", &swarm, Slot::FIRST);
        run_digest(&swarm)
    });
}

// clocks that start apart cost a few of the first slots, whose deadlines
// are at hand for some validators and not for others
const SETTLED: Slot = Slot(10);

// The limit, as observed: with half the clocks 400 ms from the other half
// (under the lead of 500 ms less two hops of 10 ms) nothing is lost once the
// run has settled; 600 ms apart, the slots leave the fast path and the
// proposals are lost.
#[test]
fn the_fast_path_ends_where_the_proposal_lead_does() {
    for validators in [4, 7] {
        let swarm = run(&alternating(validators, 200), None);
        assert_fast_and_full(&format!("skew lead {validators}"), &swarm, SETTLED);

        let swarm = run(&alternating(validators, 300), None);
        let summary = summarize(&format!("skew past the lead {validators}"), &swarm);
        assert_safe_and_live(&swarm);
        let (fast, other) = paths(&swarm, SETTLED);
        assert!(other > fast, "fast {fast} other {other}\n{summary}");
        let (included, assigned) = lanes(&swarm, SETTLED, |_| true);
        assert!(
            10 * included < assigned,
            "{included} of {assigned}\n{summary}"
        );
    }
}

// f validators whose clocks are seconds off are f faulty proposers and no
// more: the fast path stays, the others' proposals are all included, and
// the validators that are off follow the chain
#[test]
fn f_clocks_off_by_seconds_cost_their_own_lanes_only() {
    for validators in [4, 7] {
        let off = f(validators);
        for ms in [-5_000, -1_000, 1_000, 5_000] {
            let swarm = run(&some_off(validators, off, ms), None);
            let summary = summarize(&format!("skew f off {validators} {ms}"), &swarm);
            assert_safe_and_live(&swarm);
            let (fast, other) = paths(&swarm, Slot::FIRST);
            assert!(
                fast > 0 && other == 0,
                "{other} off the fast path\n{summary}"
            );
            let (included, assigned) = lanes(&swarm, Slot::FIRST, |id| id >= off);
            assert!(
                assigned > 0 && included == assigned,
                "{included} of {assigned}"
            );
            let (included, assigned) = lanes(&swarm, SETTLED, |id| id < off);
            assert!(assigned > 0 && included == 0, "{included} of {assigned}");
        }
    }
}

// more than f clocks apart by more than the lead: no fast path and next to
// no proposal, but agreement holds and the chain goes on through Coda
#[test]
fn clocks_apart_by_more_than_the_lead_stay_safe_and_live() {
    for validators in [4, 7] {
        let cases = [
            ("alternating", alternating(validators, 1_000)),
            ("staircase", staircase(validators, 1_000)),
            (
                "f + 1 ahead",
                some_off(validators, f(validators) + 1, 1_000),
            ),
        ];
        for (name, offsets) in cases {
            let swarm = run(&offsets, None);
            let summary = summarize(&format!("skew apart {validators} {name}"), &swarm);
            assert_safe_and_live(&swarm);
            let coda: usize = swarm
                .node_ids()
                .iter()
                .map(|id| swarm.with_node(id, |node| node.committed_on(CommitPath::Coda).len()))
                .sum();
            assert!(coda > 0, "{name}: no slot on Coda\n{summary}");
        }
    }
}
