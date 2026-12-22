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
//! slot goes to Coda. Losing every VOTE-2 of the dummy view (view 0, which
//! has no leader) on top keeps it from deciding, so Coda changes view and
//! the PROPOSAL of the view-1 leader decides.
//!
//! deviation(F-coda-view-hidden): Cadence reports a Coda commit by its path
//! only, not by the deciding view; the view is read from the wire (the
//! messages each validator sent).

use std::collections::BTreeSet;

use monad_mcp_common::spec::ValidatorData as _;
use monad_pq_api::{CommitPath, NodeId, Slot};
use monad_pq_coda::{DUMMY_VIEW, View};
use monad_pq_net::wire::WireMessage;
use monad_sim_swarm::{Parallel, Swarm};

use crate::harness::{
    DropRule, SimNode, assert_blocks_agree, assert_no_equivocation, assert_parallel_matches,
    at_deadline, drop_any, end_of, is_dummy_second_vote, node_config, reliable, run_digest,
    start_swarm, summarize, validator,
};

const SEED: u64 = 0xC0DA;
const SLOTS: u64 = 60;
// the slots whose deadlines bound the window of withheld chunks
const WINDOW: (u64, u64) = (10, 20);

struct Run {
    validators: u64,
    // validators that never get the proposer's signed header or chunks in the window
    withheld: u64,
    // Lose every VOTE-2 of the dummy view, so it cannot decide. Without its
    // VOTE-1 there is no CANDIDATE either, and no view would follow.
    undecided_dummy: bool,
}

impl Run {
    fn swarm(&self, parallel: Option<Parallel<NodeId>>) -> Swarm<SimNode> {
        let proposer = NodeId::dummy(0);
        let starved: Vec<NodeId> = (self.validators - self.withheld..self.validators)
            .map(NodeId::dummy)
            .collect();
        let (start, end) = (at_deadline(WINDOW.0), at_deadline(WINDOW.1));
        let withheld: DropRule = Box::new(move |link, message| {
            matches!(
                message.message,
                WireMessage::SignedHeader(_) | WireMessage::Chunk(_)
            ) && link.from == proposer
                && starved.contains(&link.to)
                && (start..end).contains(&link.now)
        });
        let network = drop_any(reliable(), vec![withheld]);
        let nodes = (0..self.validators)
            .map(|id| {
                let node = validator(SEED, id, self.validators);
                if self.undecided_dummy {
                    node.lose_coda(is_dummy_second_vote)
                } else {
                    node
                }
            })
            .collect();
        let mut swarm = start_swarm(SEED, network, nodes, parallel);
        swarm.run_until_time(end_of(SLOTS));
        swarm
    }

    fn check(&self, parallel: Option<Parallel<NodeId>>) -> u64 {
        let swarm = self.swarm(parallel);
        let name = format!(
            "coda {} {} {}",
            self.validators, self.withheld, self.undecided_dummy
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
                // no VOTE-2 of a later view anywhere: this one decided
                let deciding = if self.undecided_dummy { 1 } else { DUMMY_VIEW };
                assert_eq!(node.max_coda_view(), Some(deciding), "{id:?}\n{summary}");
            });
        }
        // Only the leader of a view proposes (P-coda-leader), and the dummy
        // view has none. The next leader may propose while a view decides.
        let proposals = self.proposals(&swarm);
        for (id, view) in &proposals {
            assert_eq!(self.leader(*view), Some(*id), "view {view}\n{summary}");
        }
        if self.undecided_dummy {
            let first = self.leader(1).expect("view 1 has a leader");
            assert!(proposals.contains(&(first, 1)), "{proposals:?}\n{summary}");
        }
        run_digest(&swarm)
    }

    // who sent a PROPOSAL, and in which view
    fn proposals(&self, swarm: &Swarm<SimNode>) -> BTreeSet<(NodeId, View)> {
        let mut proposals = BTreeSet::new();
        for id in swarm.node_ids() {
            swarm.with_node(&id, |node| {
                let keys = node.own_votes().keys();
                let proposed = keys.filter(|key| key.kind == "coda-proposal");
                proposals.extend(proposed.map(|key| (id, key.view)));
            });
        }
        proposals
    }

    // round robin over the validator table from view 1 on; the table is not
    // in the order of the ids
    fn leader(&self, view: View) -> Option<NodeId> {
        let turn = view.checked_sub(1)? % self.validators;
        let config = node_config(SEED, 0, self.validators);
        let epoch = config.node.epoch_manager().expect("epoch").genesis();
        let table = epoch.validators_at(Slot::FIRST).expect("in the epoch");
        let mut ids = (0..self.validators).map(NodeId::dummy);
        ids.find(|id| {
            let index = table.index_of(id).expect("a validator");
            index.get() as u64 == turn
        })
    }
}

#[test]
fn a_lane_held_by_f_plus_one_commits_on_coda() {
    let run = Run {
        validators: 4,
        withheld: 2,
        undecided_dummy: false,
    };
    assert_parallel_matches(|parallel| run.check(parallel));
}

#[test]
fn coda_changes_view_when_the_dummy_view_cannot_decide() {
    let run = Run {
        validators: 4,
        withheld: 2,
        undecided_dummy: true,
    };
    assert_parallel_matches(|parallel| run.check(parallel));
}

#[test]
fn eight_validators_commit_a_2f_lane_on_coda() {
    let run = Run {
        validators: 8,
        withheld: 4,
        undecided_dummy: false,
    };
    assert_parallel_matches(|parallel| run.check(parallel));
}

#[test]
fn eight_validators_change_view() {
    let run = Run {
        validators: 8,
        withheld: 4,
        undecided_dummy: true,
    };
    assert_parallel_matches(|parallel| run.check(parallel));
}
