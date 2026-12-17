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

//! Coda, the fallback of Quantum Chorus. A proposer's signed header and
//! chunks reach only some validators by the deadline (the network drops them
//! to the others for a window of slots): the proposer and one more at n = 4 (f+1
//! holders), the proposer and three more at n = 8 (2f holders). Its lane
//! is then positive at fewer than n - f, too few for the fast path, and the
//! slot goes to Coda. Dropping every view-1 VOTE-1
//! on top keeps view 1 from locking, so Coda changes view and the view-2
//! leader's PREPARE decides.
//!
//! deviation(F-coda-view-hidden): Cadence reports a Coda commit by its path
//! only, not by the deciding view; the view is read from the wire (the
//! messages each validator sent).

use monad_pq_api::{CommitPath, NodeId, Slot};
use monad_pq_coda::CodaMessage;
use monad_pq_harness::sim::{
    DropRule, SimNode, assert_blocks_agree, assert_no_equivocation, assert_parallel_matches,
    at_deadline, coda_of, drop_any, end_of, reliable, run_digest, start_swarm, summarize,
    validator,
};
use monad_pq_net::wire::WireMessage;
use monad_sim_swarm::{Parallel, Swarm};

const SEED: u64 = 0xC0DA;
const SLOTS: u64 = 60;
// the slots whose deadlines bound the window of withheld chunks
const WINDOW: (u64, u64) = (10, 20);

struct Run {
    validators: u64,
    // validators that never get the proposer's signed header or chunks in the window
    withheld: u64,
    // drop every view-1 VOTE-1, so view 1 cannot lock or decide
    mute_view_one: bool,
}

impl Run {
    fn swarm(&self, parallel: Option<Parallel<NodeId>>) -> Swarm<SimNode> {
        let proposer = NodeId::dummy(0);
        let starved: Vec<NodeId> = (self.validators - self.withheld..self.validators)
            .map(NodeId::dummy)
            .collect();
        let (start, end) = (at_deadline(WINDOW.0), at_deadline(WINDOW.1));
        let mut rules: Vec<DropRule> = vec![Box::new(move |link, message| {
            matches!(
                message.message,
                WireMessage::SignedHeader(_) | WireMessage::Chunk(_)
            ) && link.from == proposer
                && starved.contains(&link.to)
                && (start..end).contains(&link.now)
        })];
        if self.mute_view_one {
            rules.push(Box::new(|_, message| {
                matches!(
                    coda_of(&message.message),
                    Some((_, CodaMessage::Vote1 { view: 1, .. }))
                )
            }));
        }
        let network = drop_any(reliable(), rules);
        let nodes = (0..self.validators)
            .map(|id| validator(SEED, id, self.validators))
            .collect();
        let mut swarm = start_swarm(SEED, network, nodes, parallel);
        swarm.run_until_time(end_of(SLOTS));
        swarm
    }

    fn check(&self, parallel: Option<Parallel<NodeId>>) -> u64 {
        let swarm = self.swarm(parallel);
        let name = format!(
            "coda {} {} {}",
            self.validators, self.withheld, self.mute_view_one
        );
        let summary = summarize(&name, &swarm);
        assert_blocks_agree(&swarm, Slot(SLOTS));
        assert_no_equivocation(&swarm);
        for id in swarm.node_ids() {
            swarm.with_node(&id, |node| {
                // the mechanism fired: Coda decided slots in the window
                let coda = node.committed_on(CommitPath::Coda);
                assert!(!coda.is_empty(), "no Coda commit at {id:?}\n{summary}");
                let window = Slot(WINDOW.0.saturating_sub(5))..Slot(WINDOW.1 + 5);
                assert!(
                    coda.iter().all(|slot| window.contains(slot)),
                    "Coda outside the window at {id:?}: {coda:?}"
                );
                let view = node.max_coda_view();
                if self.mute_view_one {
                    assert!(view >= Some(2), "{id:?} stayed in view {view:?}\n{summary}");
                } else {
                    assert_eq!(view, Some(1), "{id:?}\n{summary}");
                }
            });
        }
        if self.mute_view_one {
            // the view-2 leader (table index 0, P-coda-leader) prepared, and
            // only it: view 1 is leaderless
            let preparers: Vec<NodeId> = swarm
                .node_ids()
                .into_iter()
                .filter(|id| {
                    swarm.with_node(id, |node| {
                        node.own_votes()
                            .keys()
                            .any(|(_, kind, _)| *kind == "coda-prepare")
                    })
                })
                .collect();
            assert_eq!(preparers.len(), 1, "preparers {preparers:?}\n{summary}");
            let view_two = swarm.with_node(&preparers[0], |node| {
                node.own_votes()
                    .keys()
                    .any(|(_, kind, view)| *kind == "coda-prepare" && *view == 2)
            });
            assert!(view_two, "no view-2 PREPARE\n{summary}");
        }
        run_digest(&swarm)
    }
}

#[test]
fn a_lane_held_by_f_plus_one_commits_on_coda() {
    let run = Run {
        validators: 4,
        withheld: 2,
        mute_view_one: false,
    };
    assert_parallel_matches(|parallel| run.check(parallel));
}

#[test]
fn coda_changes_view_when_view_one_cannot_lock() {
    let run = Run {
        validators: 4,
        withheld: 2,
        mute_view_one: true,
    };
    assert_parallel_matches(|parallel| run.check(parallel));
}

#[test]
fn eight_validators_commit_a_2f_lane_on_coda() {
    let run = Run {
        validators: 8,
        withheld: 4,
        mute_view_one: false,
    };
    assert_parallel_matches(|parallel| run.check(parallel));
}

#[test]
fn eight_validators_change_view() {
    let run = Run {
        validators: 8,
        withheld: 4,
        mute_view_one: true,
    };
    assert_parallel_matches(|parallel| run.check(parallel));
}
