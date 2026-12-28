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

//! Partitions, one-way cuts, silenced votes and a slow node, each with its control.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use monad_pq_harness::prelude::*;

use crate::{
    partition::{
        SLOTS, SPLIT, commits_within, nothing_commits_in_the_window, split, split_offsets,
    },
    rules::{lag_ms, median_lag_ms},
};

const WINDOW: Range<Slot> = Slot(SPLIT.0)..Slot(SPLIT.1);
const QUIET: u64 = 3;
const VOTES: [&str; 4] = ["vote", "path-vote", "coda-vote1", "coda-vote2"];
const STARVED: Range<u64> = 18..22;
const CUT_AT: u64 = 26;
const PAIRINGS: [[[u64; 2]; 2]; 3] = [[[0, 1], [2, 3]], [[0, 2], [1, 3]], [[0, 3], [1, 2]]];
const SLOW: u64 = 3;
const SLOWER_BY: Duration = Duration::from_millis(90);
const BEFORE: Range<u64> = 5..15;
const INSIDE: Range<u64> = 22..36;
const AFTER: Range<u64> = SPLIT.1 + 10..SLOTS;

fn fast_through_the_window(run: &RunView<'_>, node: u64) {
    let (settled, healed) = split_offsets();
    let decided: BTreeSet<Slot> = run
        .commits(node)
        .filter(|(_, at)| (settled..healed).contains(at))
        .map(|(slot, _)| slot)
        .collect();
    assert!(decided.len() >= 10, "node {node} decided {decided:?}");
    let slow: Vec<(Slot, CommitPath)> = run
        .commit_paths(node)
        .filter(|(slot, path)| decided.contains(slot) && *path != CommitPath::Fast)
        .collect();
    assert!(slow.is_empty(), "node {node}: {slow:?}");
}

fn own_sent_between(
    swarm: &Swarm<SimNode>,
    id: NodeId,
    kinds: impl Fn(&str) -> bool,
    (from, to): (Offset, Offset),
) -> usize {
    swarm.with_node(&id, |node| {
        node.own_votes()
            .iter()
            .filter(|((_, kind, _), _)| kinds(kind))
            .flat_map(|(_, sent)| sent.values().flat_map(|incarnations| incarnations.values()))
            .filter(|at| (from..to).contains(*at))
            .count()
    })
}

fn no_quorate_third() -> Scenario {
    split(7)
        .partition(WINDOW, [vec![0, 1], vec![2, 3], vec![4, 5, 6]])
        .check(|run, _| {
            assert!(run.acted(0, WireAction::Drop) > 0);
            nothing_commits_in_the_window(run);
        })
        .sim_check(|swarm, _| {
            assert_blocks_agree(swarm, Slot(SLOTS));
            for id in swarm.node_ids() {
                let coda =
                    own_sent_between(swarm, id, |kind| kind.starts_with("coda"), split_offsets());
                assert_eq!(coda, 0, "{id:?}");
            }
        })
}

fn quorate_side() -> Scenario {
    split(7)
        .partition(WINDOW, [vec![0, 1, 2, 3, 4], vec![5, 6]])
        .check(|run, _| {
            assert!(run.acted(0, WireAction::Drop) > 0);
            let (settled, healed) = split_offsets();
            for node in 0..run.nodes() {
                let during = commits_within(run, node, settled, healed);
                match node {
                    0..5 => assert!(during >= 10, "node {node} stalled: {during}"),
                    _ => assert_eq!(during, 0, "node {node}"),
                }
            }
        })
        .sim_check(|swarm, _| {
            assert_blocks_agree(swarm, Slot(SLOTS));
        })
}

fn one_way_cut() -> Scenario {
    let heard = Arc::new(AtomicU64::new(0));
    let counter = Arc::clone(&heard);
    split(4)
        .rule(Rule {
            name: "nodes 1, 2, 3 hear no one".to_owned(),
            window: WINDOW,
            matcher: Match::any().to([1, 2, 3]),
            action: Action::Drop,
        })
        .sim_observe(0, move |now, effect| {
            let at = Offset::from_nanos(now.as_nanos() as i128);
            let (settled, healed) = split_offsets();
            if let Some((sender, CadenceWireMsg::Vote { .. })) = inbound_cadence(effect)
                && sender != NodeId::dummy(0)
                && (settled..healed).contains(&at)
            {
                counter.fetch_or(1 << u64::from(sender), Ordering::Relaxed);
            }
        })
        .check(|run, _| {
            assert!(run.acted(0, WireAction::Drop) > 0);
            nothing_commits_in_the_window(run);
        })
        .sim_check(move |swarm, _| {
            assert_eq!(heard.load(Ordering::Relaxed), 0b1110);
            assert_blocks_agree(swarm, Slot(SLOTS));
            let finalized = own_sent_between(
                swarm,
                NodeId::dummy(0),
                |kind| kind == "finalized",
                split_offsets(),
            );
            assert_eq!(finalized, 0);
        })
}

fn starve_lane_zero(scenario: Scenario) -> Scenario {
    scenario.sim_drop_during(Slot(STARVED.start), Slot(STARVED.end), [0], |_| {
        Box::new(|link, message| {
            matches!(
                message.message,
                WireMessage::SignedHeader(_) | WireMessage::Chunk(_)
            ) && link.from == NodeId::dummy(0)
                && [NodeId::dummy(2), NodeId::dummy(3)].contains(&link.to)
        })
    })
}

fn coda_at_the_heal(swarm: &Swarm<SimNode>, id: NodeId) -> BTreeMap<Slot, u64> {
    let healed = Offset::deadline(SPLIT.1);
    swarm.with_node(&id, |node| {
        let committed_after: BTreeSet<Slot> = node
            .commits()
            .iter()
            .filter(|(_, (_, path, at))| *path == CommitPath::Coda && *at >= healed)
            .map(|(slot, _)| *slot)
            .collect();
        let mut views = BTreeMap::new();
        for ((slot, kind, view), sent) in node.own_votes() {
            let before = sent
                .values()
                .flat_map(|incarnations| incarnations.values())
                .any(|at| *at < healed);
            if kind.starts_with("coda") && committed_after.contains(slot) {
                let entry = views.entry(*slot).or_insert((false, 0));
                entry.0 |= before;
                entry.1 = entry.1.max(*view);
            }
        }
        views
            .into_iter()
            .filter(|(_, (before, _))| *before)
            .map(|(slot, (_, view))| (slot, view))
            .collect()
    })
}

fn cut_mid_coda() -> Scenario {
    starve_lane_zero(split(4))
        .partition(Slot(CUT_AT)..WINDOW.end, [[0, 1], [2, 3]])
        .check(|run, _| assert!(run.acted(0, WireAction::Drop) > 0))
        .sim_check(|swarm, _| {
            assert_blocks_agree(swarm, Slot(SLOTS));
            for id in swarm.node_ids() {
                let open = coda_at_the_heal(swarm, id);
                println!("{id:?}: Coda open at the heal, by the highest view it sent: {open:?}");
                assert!(!open.is_empty(), "{id:?}");
                assert!(open.values().all(|view| *view >= 2), "{id:?}: {open:?}");
            }
        })
}

fn repeats_between(swarm: &Swarm<SimNode>, id: NodeId, from: Time, to: Time) -> usize {
    swarm.with_node(&id, |node| {
        let mut seen = BTreeSet::new();
        node.sends()
            .iter()
            .filter(|sent| matches!(sent.message, WireMessage::Cadence(_)))
            .filter(|sent| {
                !seen.insert(sent.message.payload().clone()) && (from..to).contains(&sent.at)
            })
            .count()
    })
}

fn reached_between(swarm: &Swarm<SimNode>, id: NodeId, from: Time, to: Time) -> BTreeSet<NodeId> {
    swarm.with_node(&id, |node| {
        node.sends()
            .iter()
            .filter(|sent| (from..to).contains(&sent.at))
            .flat_map(|sent| sent.to.iter().map(|(to, _)| *to))
            .collect()
    })
}

fn churn() -> Scenario {
    let rotating = (SPLIT.0..SPLIT.1).fold(split(4), |scenario, slot| {
        let pairing = PAIRINGS[(slot % 3) as usize];
        scenario.partition(Slot(slot)..Slot(slot + 1), pairing)
    });
    rotating
        .check(|run, _| {
            for op in 0..(SPLIT.1 - SPLIT.0) as usize {
                assert!(run.acted(op, WireAction::Drop) > 0, "op {op}");
            }
            nothing_commits_in_the_window(run);
        })
        .sim_check(|swarm, _| {
            assert_blocks_agree(swarm, Slot(SLOTS));
            let (from, to) = (at_deadline(SPLIT.0), at_deadline(SPLIT.1));
            for id in swarm.node_ids() {
                assert!(repeats_between(swarm, id, from, to) > 0, "{id:?}");
                let others: BTreeSet<NodeId> = swarm
                    .node_ids()
                    .into_iter()
                    .filter(|other| *other != id)
                    .collect();
                assert_eq!(reached_between(swarm, id, from, to), others, "{id:?}");
                let view = swarm.with_node(&id, |node| node.max_coda_view());
                println!("{id:?}: highest Coda view {view:?}");
            }
        })
}

fn quiet_votes() -> Scenario {
    split(4)
        .drop_kind(WINDOW, [QUIET], [0, 1, 2], VOTES)
        .check(|run, _| {
            assert!(run.acted(0, WireAction::Drop) > 0);
            for node in 0..run.nodes() {
                fast_through_the_window(run, node);
            }
        })
        .sim_check(|swarm, _| {
            assert_blocks_agree(swarm, Slot(SLOTS));
            let (from, to) = (at_deadline(SPLIT.0), at_deadline(SPLIT.1));
            swarm.with_node(&NodeId::dummy(QUIET), |node| {
                let silenced: Vec<&Sent> = node
                    .sends()
                    .iter()
                    .filter(|sent| VOTES.contains(&sent.kind) && (from..to).contains(&sent.at))
                    .collect();
                assert!(!silenced.is_empty());
                assert!(silenced.iter().all(|sent| sent.to.is_empty()));
                let recipients: usize = silenced.iter().map(|sent| sent.dropped.len()).sum();
                assert_eq!(recipients, silenced.len() * 3);
                assert_eq!(node.acted_by_rule(), [recipients as u64]);
            });
        })
}

fn added_lag_ms(run: &RunView<'_>, node: u64, slots: Range<u64>) -> i128 {
    median_lag_ms(run, node, slots) - median_lag_ms(run, node, BEFORE)
}

fn all_fast(run: &RunView<'_>, node: u64, slots: Range<u64>) -> bool {
    let mix = PathMix::of(
        run.commit_paths(node)
            .filter(|(slot, _)| slots.contains(&slot.0))
            .map(|(_, path)| path),
    );
    mix.fast == mix.total() && mix.fast as usize == slots.count()
}

fn slowed_slots(run: &RunView<'_>, node: u64, by: i128) -> usize {
    let usual = median_lag_ms(run, node, BEFORE);
    run.commits(node)
        .filter(|(slot, at)| INSIDE.contains(&slot.0) && lag_ms(*slot, *at) - usual >= by)
        .count()
}

fn slow_node() -> Scenario {
    let link = LinkFault {
        delay: SLOWER_BY,
        ..LinkFault::default()
    };
    split(4)
        .link(WINDOW, [SLOW], [0, 1, 2], link)
        .link(WINDOW, [0, 1, 2], [SLOW], link)
        .check(|run, _| {
            assert!(run.acted(0, WireAction::Delay) > 0);
            assert!(run.acted(1, WireAction::Delay) > 0);
            let delay = i128::try_from(SLOWER_BY.as_millis()).expect("in range");
            let inside = INSIDE.count();
            assert_eq!(slowed_slots(run, SLOW, delay * 3 / 4), inside);
            for node in 0..run.nodes() {
                assert!(all_fast(run, node, INSIDE), "node {node}");
                assert!(all_fast(run, node, AFTER), "node {node}");
                let after = added_lag_ms(run, node, AFTER);
                assert!(after < delay / 4, "node {node}: {after} ms after");
            }
            for node in (0..run.nodes()).filter(|node| *node != SLOW) {
                let waited = slowed_slots(run, node, delay * 3 / 4);
                assert!((1..inside).contains(&waited), "node {node} waited {waited}");
            }
        })
}

fn ordinary_links() -> Scenario {
    split(4).check(|run, _| {
        for node in 0..run.nodes() {
            fast_through_the_window(run, node);
            assert!(all_fast(run, node, INSIDE), "node {node}");
            let added = added_lag_ms(run, node, INSIDE);
            assert!(added.abs() < 10, "node {node}: {added} ms added");
        }
    })
}

scenario! {
    fn a_split_in_thirds_with_no_quorate_side_commits_nothing_until_the_heal() {
        no_quorate_third()
    }

    fn a_split_with_a_quorate_side_keeps_that_side_committing() {
        quorate_side()
    }

    fn a_node_that_hears_everyone_while_the_rest_hear_no_one_finalizes_nothing_until_the_heal() {
        one_way_cut()
    }

    fn a_partition_opening_mid_coda_leaves_coda_open_at_the_heal_and_decides_in_a_later_view() {
        cut_mid_coda()
    }

    fn a_partition_rotating_every_slot_reaches_every_link_yet_commits_nothing_until_it_stops() {
        churn()
    }

    fn one_validators_votes_dropped_leaves_every_slot_on_the_fast_path() {
        quiet_votes()
    }

    fn a_node_ten_times_slower_on_every_link_makes_the_others_wait_on_it_and_rejoins_at_its_usual_lag() {
        slow_node()
    }

    fn every_node_on_ordinary_links_commits_the_window_fast_at_its_usual_lag() {
        ordinary_links()
    }
}
