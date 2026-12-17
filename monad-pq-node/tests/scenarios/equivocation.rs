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

//! An equivocating proposer (`monad_pq_harness::sim::equivocator`):
//! validator 0 signs two headers for each of its proposals in a window of
//! slots. Signed header and chunks A go to one half of the validators, B to
//! the other. Every correct validator must commit the same entry for that
//! lane, one of A, B or none.

use std::{collections::BTreeMap, ops::Range, time::Duration};

use monad_pq_api::{CommitPath, NodeId, Slot};
use monad_pq_harness::{
    configgen::ConfigGen,
    sim::{
        LATENCY, SimMessage, SimNode, assert_blocks_agree, assert_commits_agree,
        assert_no_equivocation, assert_parallel_matches, end_of,
        equivocator::{Equivocations, equivocator},
        run_digest, start_swarm, summarize, validator,
    },
};
use monad_sim_swarm::{Network, Parallel, Swarm};
use rapidhash::v3::rapidhash_v3;

const SEED: u64 = 0xE901;
const SLOTS: u64 = 60;
const WINDOW: Range<Slot> = Slot(10)..Slot(30);

// validator 0 equivocates in the window: half A (gets envelope A) is the
// first half of the others, half B the rest
fn byzantine(validators: u64, seen: Equivocations) -> SimNode {
    let ids: Vec<NodeId> = (1..validators).map(NodeId::dummy).collect();
    let half_b = ids[ids.len() / 2..].to_vec();
    let config = ConfigGen::sim(validators, SEED);
    equivocator(
        NodeId::dummy(0),
        move || config.node(0),
        half_b,
        |slot| WINDOW.contains(&slot),
        seen,
    )
}

// LATENCY plus up to 1 ms hashed from link and send time: under constant latency the sim's
// FIFO tie-break by sender fills every first clean set with node 0's side, so A always won
fn jittered() -> Network<NodeId, SimMessage> {
    Network::with_link_latency(|link, _| {
        // a hash stable across Rust releases, unlike DefaultHasher
        let key = format!("{:?} {:?} {:?}", link.from, link.to, link.now);
        LATENCY + Duration::from_micros(rapidhash_v3(key.as_bytes()) % 1000)
    })
    .min_latency(LATENCY)
}

fn run(validators: u64, parallel: Option<Parallel<NodeId>>) -> u64 {
    let seen = Equivocations::default();
    let mut nodes = vec![byzantine(validators, seen.clone())];
    nodes.extend((1..validators).map(|id| validator(SEED, id, validators)));
    let mut swarm: Swarm<SimNode> = start_swarm(SEED, jittered(), nodes, parallel);
    swarm.run_until_time(end_of(SLOTS));
    let summary = summarize(&format!("equivocation {validators}"), &swarm);

    let blocks = assert_blocks_agree(&swarm, Slot(SLOTS));
    assert_commits_agree(&swarm);
    // the correct validators never equivocate (validator 0 is the Byzantine one)
    assert_no_equivocation(&swarm);

    // the mechanism fired: two different signed pids per equivocated lane
    let seen = seen.lock().expect("not poisoned").clone();
    let both: Vec<_> = seen
        .iter()
        .filter_map(|(scope, pids)| match pids {
            (Some(a), Some(b)) => Some((*scope, *a, *b)),
            _ => None,
        })
        .collect();
    assert!(both.len() >= 3, "equivocated {seen:?}\n{summary}");
    let (mut a_won, mut b_won, mut none_won) = (0, 0, 0);
    for (scope, a, b) in &both {
        assert_ne!(a, b, "{scope:?}");
        let (slot, lane) = *scope;
        let entry = &blocks[&slot];
        let committed = entry.entries.as_slice()[lane]
            .pid()
            .map(|pid| *pid.as_bytes());
        match committed {
            Some(pid) if pid == *a => a_won += 1,
            Some(pid) if pid == *b => b_won += 1,
            None => none_won += 1,
            Some(other) => panic!("{scope:?} committed a third pid {other:?}"),
        }
    }
    // both envelopes reached their halves and both won some lanes (the run is
    // deterministic; the jitter decides which side fills each first clean set)
    assert!(a_won > 0 && b_won > 0, "A {a_won} B {b_won}\n{summary}");
    let others: Vec<NodeId> = (1..validators).map(NodeId::dummy).collect();
    let (half_a, half_b) = others.split_at(others.len() / 2);
    for (half, label) in [(half_a, "A"), (half_b, "B")] {
        for id in half {
            swarm.with_node(id, |node| {
                for (scope, a, b) in &both {
                    let own = if label == "A" { a } else { b };
                    let got = node.chunk_pids().get(scope);
                    assert!(
                        got.is_some_and(|pids| pids.contains(own)),
                        "{id:?} of half {label} got no chunk of its envelope at {scope:?}"
                    );
                }
            });
        }
    }
    // how the equivocated slots finalized, the same everywhere
    let mut paths: BTreeMap<String, usize> = BTreeMap::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for ((slot, _), _, _) in &both {
                if let Some((_, path)) = node.commits().get(slot) {
                    *paths.entry(format!("{path:?}")).or_default() += 1;
                }
            }
        });
    }
    if std::env::var_os("PQ_SIM_VERBOSE").is_some() {
        eprintln!(
            "equivocated {} lanes: A {a_won} B {b_won} none {none_won}; paths {paths:?}",
            both.len()
        );
    }
    // outside the window (and its few in-flight slots) the chain is fast
    let margin = Slot(WINDOW.start.0 - 5)..Slot(WINDOW.end.0 + 5);
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for (slot, (_, path)) in node.commits() {
                if !margin.contains(slot) {
                    assert_eq!(*path, CommitPath::Fast, "{id:?} {slot:?}\n{summary}");
                }
            }
        });
    }
    run_digest(&swarm)
}

#[test]
fn an_equivocating_proposer_gets_one_entry_everywhere() {
    assert_parallel_matches(|parallel| run(4, parallel));
}

#[test]
fn eight_validators_with_an_equivocating_proposer() {
    assert_parallel_matches(|parallel| run(8, parallel));
}
