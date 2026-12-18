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

use monad_pq_coda::CodaMessage;
use monad_pq_harness::prelude::*;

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
    fn scenario(self) -> Scenario {
        let Run {
            validators,
            withheld,
            mute_view_one,
        } = self;
        let scenario = Scenario::new(Question::Protocol, validators)
            .seed(SEED)
            .slots(SLOTS)
            .scheme(Scheme::D33LeanSig)
            .sim_drop_during(Slot(WINDOW.0), Slot(WINDOW.1), [0], move |_| {
                let proposer = NodeId::dummy(0);
                let starved: Vec<NodeId> = (validators - withheld..validators)
                    .map(NodeId::dummy)
                    .collect();
                Box::new(move |link, message| {
                    matches!(
                        message.message,
                        WireMessage::SignedHeader(_) | WireMessage::Chunk(_)
                    ) && link.from == proposer
                        && starved.contains(&link.to)
                })
            });
        let scenario = if mute_view_one {
            scenario.sim_drop(0..validators, |_| {
                Box::new(|_, message| {
                    matches!(
                        coda_of(&message.message),
                        Some((_, CodaMessage::Vote1 { view: 1, .. }))
                    )
                })
            })
        } else {
            scenario
        };
        scenario.sim_check(move |swarm, _| check(swarm, validators, withheld, mute_view_one))
    }
}

fn check(swarm: &Swarm<SimNode>, validators: u64, withheld: u64, mute_view_one: bool) {
    let name = format!("coda {validators} {withheld} {mute_view_one}");
    let summary = summarize(&name, swarm);
    assert_blocks_agree(swarm, Slot(SLOTS));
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
            if mute_view_one {
                assert!(view >= Some(2), "{id:?} stayed in view {view:?}\n{summary}");
            } else {
                assert_eq!(view, Some(1), "{id:?}\n{summary}");
            }
        });
    }
    if mute_view_one {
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
}

scenario! {
    fn a_lane_held_by_f_plus_one_commits_on_coda() {
        Run {
            validators: 4,
            withheld: 2,
            mute_view_one: false,
        }
        .scenario()
    }

    fn coda_changes_view_when_view_one_cannot_lock() {
        Run {
            validators: 4,
            withheld: 2,
            mute_view_one: true,
        }
        .scenario()
    }

    fn eight_validators_commit_a_2f_lane_on_coda() {
        Run {
            validators: 8,
            withheld: 4,
            mute_view_one: false,
        }
        .scenario()
    }

    fn eight_validators_change_view() {
        Run {
            validators: 8,
            withheld: 4,
            mute_view_one: true,
        }
        .scenario()
    }
}
