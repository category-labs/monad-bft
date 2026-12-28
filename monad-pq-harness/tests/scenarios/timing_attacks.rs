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

//! Timing attacks on the slot timers and the links, each with its control.

use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{Arc, Mutex},
};

use monad_pq_harness::{
    prelude::*,
    sim::{LATENCY, time_at},
};

use crate::rules::{all_fast, lag_ms, median_lag_ms, path_mix};

const SEED: u64 = 0x7141;
const SLOTS: u64 = 60;
const WINDOW: Range<Slot> = Slot(20)..Slot(40);
const INSIDE: Range<u64> = 26..40;
const SUSTAINED: Range<Slot> = Slot(20)..Slot(48);
const BEFORE: Range<u64> = 5..15;
const AFTER: Range<u64> = 50..SLOTS;
const ALL: [u64; 4] = [0, 1, 2, 3];
const ONE_MS: Duration = Duration::from_millis(1);
const JUST: Duration = Duration::from_millis(5);
const HEADER: &str = "da-signed-header";
const LATE_HEADER: Duration = Duration::from_millis(700);
const EVERY_CADENCE_KIND: [&str; 7] = [
    "vote",
    "path-vote",
    "finalized",
    "coda-prepare",
    "coda-vote1",
    "coda-vote2",
    "coda-echo",
];
const DECIDING_VOTER: u64 = 3;
const DEADLINE_VOTERS: [u64; 3] = [0, 2, 3];
const LATE_SENDER: u64 = 3;
const LATE_SLOT: Slot = Slot(30);
const LATE_SLOT_BY: Duration = Duration::from_millis(1_000);
const SLOW_SENDER: u64 = 1;
const SLOW_RECEIVER: u64 = 0;
const ONE_WAY_DELAY: Duration = Duration::from_millis(200);
const PHASE_DELAY: Duration = Duration::from_millis(500);

type Heard = Arc<Mutex<BTreeMap<Slot, Offset>>>;

fn base() -> Scenario {
    Scenario::new(Question::Protocol, 4)
        .seed(SEED)
        .slots(SLOTS)
        .scheme(Scheme::D33LeanSig)
}

fn delta() -> Duration {
    TimingPreset::Sim.delta()
}

fn every_slot_fast(run: &RunView<'_>, slots: Range<u64>) {
    for node in 0..run.nodes() {
        let mix = path_mix(run, node, slots.clone());
        assert!(all_fast(run, node, slots.clone()), "node {node}: {mix:?}");
    }
}

fn is_vote(message: &CadenceWireMsg) -> bool {
    matches!(message, CadenceWireMsg::Vote { .. })
}

fn is_any(_: &CadenceWireMsg) -> bool {
    true
}

fn first_heard(
    scenario: Scenario,
    receiver: u64,
    sender: u64,
    which: fn(&CadenceWireMsg) -> bool,
) -> (Scenario, Heard) {
    let heard = Heard::default();
    let record = Arc::clone(&heard);
    let scenario = scenario.sim_observe(receiver, move |now, effect| {
        if let Some((from, message)) = inbound_cadence(effect)
            && from == NodeId::dummy(sender)
            && which(message)
        {
            let at = Offset::from_nanos(now.as_nanos() as i128);
            let mut heard = record.lock().expect("not poisoned");
            heard.entry(cadence_slot(message)).or_insert(at);
        }
    });
    (scenario, heard)
}

fn heard_in(heard: &Heard, slots: Range<u64>) -> BTreeMap<Slot, Offset> {
    let heard = heard.lock().expect("not poisoned");
    heard
        .range(Slot(slots.start)..Slot(slots.end))
        .map(|(slot, at)| (*slot, *at))
        .collect()
}

fn just_before_the_timer() -> Range<Duration> {
    delta() - JUST..delta()
}

fn just_after_the_timer() -> Range<Duration> {
    delta() + Duration::from_nanos(1)..delta() + JUST
}

fn votes_heard_within(heard: &Heard, after_deadline: Range<Duration>) {
    let heard = heard_in(heard, INSIDE);
    assert_eq!(heard.len(), INSIDE.count(), "{heard:?}");
    for (slot, at) in heard {
        let deadline = Offset::deadline(slot.0);
        let within = deadline + after_deadline.start..deadline + after_deadline.end;
        assert!(within.contains(&at), "{slot:?} heard at {at:?}");
    }
}

// proposer 1's header reaches the others after the deadline, so they vote at it, not early
fn votes_at_the_deadline() -> Scenario {
    base().delay(WINDOW, [1], [0, 2, 3], [HEADER], LATE_HEADER)
}

fn deciding_vote_landing(after_deadline: Duration) -> (Scenario, Heard) {
    let scenario = votes_at_the_deadline()
        .late_votes(WINDOW, DECIDING_VOTER, after_deadline - LATENCY)
        .check(|run, _| {
            assert!(run.acted(0, WireAction::Delay) > 0);
            assert!(run.acted(1, WireAction::Delay) > 0);
        });
    first_heard(scenario, 0, DECIDING_VOTER, is_vote)
}

fn every_deadline_vote_landing(after_deadline: Duration) -> (Scenario, Heard) {
    let scenario = votes_at_the_deadline()
        .delay(
            WINDOW,
            DEADLINE_VOTERS,
            ALL,
            ["vote"],
            after_deadline - LATENCY,
        )
        .check(|run, _| {
            assert!(run.acted(0, WireAction::Delay) > 0);
            assert!(run.acted(1, WireAction::Delay) > 0);
        });
    first_heard(scenario, 0, 2, is_vote)
}

fn kept_fast_waiting(
    scenario: Scenario,
    heard: Heard,
    after_deadline: Range<Duration>,
) -> Scenario {
    let waited = after_deadline.start.as_millis() as i128;
    scenario
        .check(move |run, _| {
            every_slot_fast(run, INSIDE);
            for node in 0..run.nodes() {
                let lag = median_lag_ms(run, node, INSIDE);
                assert!(lag >= waited, "node {node}: {lag} ms");
            }
        })
        .sim_check(move |_, _| votes_heard_within(&heard, after_deadline))
}

fn sent_to_coda(scenario: Scenario, heard: Heard, after_deadline: Range<Duration>) -> Scenario {
    scenario
        .outcome(Outcome::Characterize)
        .check(|run, _| {
            for node in 0..run.nodes() {
                let mix = path_mix(run, node, INSIDE);
                assert_eq!(mix.coda as usize, INSIDE.count(), "node {node}: {mix:?}");
            }
        })
        .sim_check(move |_, _| votes_heard_within(&heard, after_deadline))
}

fn deciding_vote_before_the_timer() -> Scenario {
    let (scenario, heard) = deciding_vote_landing(delta() - ONE_MS);
    kept_fast_waiting(scenario, heard, just_before_the_timer())
}

fn deciding_vote_after_the_timer() -> Scenario {
    let (scenario, heard) = deciding_vote_landing(delta() + ONE_MS);
    sent_to_coda(scenario, heard, just_after_the_timer())
}

fn every_deadline_vote_before_the_timer() -> Scenario {
    let (scenario, heard) = every_deadline_vote_landing(delta() - ONE_MS);
    kept_fast_waiting(scenario, heard, just_before_the_timer())
}

fn every_deadline_vote_after_the_timer() -> Scenario {
    let (scenario, heard) = every_deadline_vote_landing(delta() + ONE_MS);
    sent_to_coda(scenario, heard, just_after_the_timer())
}

fn jittered(jitter: Duration) -> Scenario {
    let link = LinkFault {
        delay: Duration::from_millis(20),
        jitter,
        ..LinkFault::default()
    };
    base().link(WINDOW, ALL, ALL, link)
}

fn jittered_links() -> Scenario {
    jittered(Duration::from_millis(300))
        .outcome(Outcome::Characterize)
        .check(|run, _| {
            assert!(run.overtakes(0) > 0);
            for node in 0..run.nodes() {
                let mix = path_mix(run, node, INSIDE);
                let off = mix.total() - mix.fast;
                println!("node {node}: {mix:?}");
                assert!(off >= 3 && mix.fast >= 3, "node {node}: {mix:?}");
            }
        })
}

fn unjittered_links() -> Scenario {
    jittered(Duration::ZERO).check(|run, _| {
        assert!(run.acted(0, WireAction::Delay) > 0);
        assert_eq!(run.overtakes(0), 0);
        every_slot_fast(run, INSIDE);
    })
}

fn late_slot() -> Scenario {
    let matcher = Match::any()
        .from([LATE_SENDER])
        .to([0, 1, 2])
        .kinds(EVERY_CADENCE_KIND)
        .about(LATE_SLOT..Slot(LATE_SLOT.0 + 1));
    let scenario = base().rule(Rule {
        name: format!(
            "node {LATE_SENDER}'s messages about {LATE_SLOT:?} land after the next slot commits"
        ),
        window: Slot(LATE_SLOT.0 - 5)..Slot(LATE_SLOT.0 + 5),
        matcher,
        action: Action::Delay(LATE_SLOT_BY),
    });
    let (scenario, heard) = first_heard(scenario, 0, LATE_SENDER, is_any);
    scenario
        .check(|run, _| {
            assert!(run.acted(0, WireAction::Delay) > 0);
            for node in 0..run.nodes() {
                let paths: Vec<_> = run
                    .commit_paths(node)
                    .filter(|(slot, _)| *slot == LATE_SLOT)
                    .collect();
                assert_eq!(paths, [(LATE_SLOT, CommitPath::Fast)], "node {node}");
            }
        })
        .sim_check(move |swarm, _| {
            let first = heard_in(&heard, LATE_SLOT.0..LATE_SLOT.0 + 1)[&LATE_SLOT];
            let next = Slot(LATE_SLOT.0 + 1);
            swarm.with_node(&NodeId::dummy(0), |node| {
                let committed = node.commit_time(next).expect("the next slot committed");
                assert!(time_at(first) > committed, "{first:?}");
            });
            for id in swarm.node_ids() {
                let coda = swarm.with_node(&id, |node| {
                    node.own_votes()
                        .keys()
                        .any(|(slot, kind, _)| *slot == LATE_SLOT && kind.starts_with("coda"))
                });
                assert!(!coda, "{id:?} started Coda on {LATE_SLOT:?}");
            }
        })
}

fn latency(window: Range<Slot>, delay: Duration) -> Scenario {
    base().link_latency(window.start, window.end, delay)
}

fn latency_above_delta() -> Scenario {
    latency(WINDOW, Duration::from_millis(200)).check(|run, _| {
        for node in 0..run.nodes() {
            let before = median_lag_ms(run, node, BEFORE);
            let inside = median_lag_ms(run, node, INSIDE);
            assert!(
                inside - before >= 200,
                "node {node}: {before} then {inside} ms"
            );
            let mix = path_mix(run, node, INSIDE);
            println!("node {node}: {mix:?}");
            assert!(mix.coda >= 3, "node {node}: {mix:?}");
            let after = median_lag_ms(run, node, AFTER);
            assert_eq!(after, before, "node {node}");
        }
        every_slot_fast(run, AFTER);
    })
}

fn no_added_latency() -> Scenario {
    base().check(|run, _| {
        every_slot_fast(run, INSIDE);
        for node in 0..run.nodes() {
            let before = median_lag_ms(run, node, BEFORE);
            assert_eq!(median_lag_ms(run, node, INSIDE), before, "node {node}");
        }
    })
}

fn coda_slots(swarm: &Swarm<SimNode>, id: NodeId) -> Vec<Slot> {
    let mut slots: Vec<Slot> = swarm.with_node(&id, |node| {
        node.own_votes()
            .keys()
            .filter(|(slot, kind, _)| kind.starts_with("coda") && SUSTAINED.contains(slot))
            .map(|(slot, ..)| *slot)
            .collect()
    });
    slots.dedup();
    slots
}

fn latency_near_delta() -> Scenario {
    latency(SUSTAINED, delta() + Duration::from_millis(10))
        .outcome(Outcome::Characterize)
        .check(|run, _| {
            for node in 0..run.nodes() {
                let mix = path_mix(run, node, INSIDE.start..SUSTAINED.end.0);
                println!("node {node}: {mix:?}");
                assert!(
                    mix.coda >= 1 && mix.fast >= 2 * mix.coda,
                    "node {node}: {mix:?}"
                );
            }
        })
        .sim_check(|swarm, _| {
            for id in swarm.node_ids() {
                let started = coda_slots(swarm, id);
                let view = swarm.with_node(&id, |node| node.max_coda_view());
                println!("{id:?}: Coda started on {started:?}, highest view {view:?}");
                assert!(started.len() >= 10, "{id:?}: {started:?}");
                assert_eq!(view, Some(1), "{id:?}");
            }
        })
}

fn latency_well_under_delta() -> Scenario {
    latency(SUSTAINED, Duration::from_millis(100))
        .check(|run, _| every_slot_fast(run, INSIDE.start..SUSTAINED.end.0))
        .sim_check(|swarm, _| {
            for id in swarm.node_ids() {
                assert_eq!(coda_slots(swarm, id), [], "{id:?}");
            }
        })
}

fn vote_sent_ms(swarm: &Swarm<SimNode>, node: u64, slot: Slot) -> i128 {
    swarm.with_node(&NodeId::dummy(node), |node| {
        let sent = node
            .own_votes()
            .iter()
            .find_map(|((voted, kind, _), sent)| {
                (*voted == slot && *kind == "vote")
                    .then(|| sent.values().flat_map(|by| by.values()).min())
            });
        lag_ms(slot, *sent.flatten().expect("voted"))
    })
}

fn slow_one_way_link() -> Scenario {
    let link = LinkFault {
        delay: ONE_WAY_DELAY,
        ..LinkFault::default()
    };
    let scenario = base().link(WINDOW, [SLOW_SENDER], [SLOW_RECEIVER], link);
    let (scenario, heard) = first_heard(scenario, SLOW_RECEIVER, SLOW_SENDER, is_vote);
    scenario
        .check(|run, _| {
            assert!(run.acted(0, WireAction::Delay) > 0);
            every_slot_fast(run, INSIDE);
        })
        .sim_check(move |swarm, _| {
            let heard = heard_in(&heard, INSIDE);
            assert_eq!(heard.len(), INSIDE.count(), "{heard:?}");
            let delay = ONE_WAY_DELAY.as_millis() as i128;
            swarm.with_node(&NodeId::dummy(SLOW_RECEIVER), |node| {
                for (slot, at) in &heard {
                    let committed = node.commit_time(*slot).expect("committed");
                    let after = time_at(*at).abs_diff(committed).as_millis() as i128;
                    assert!(time_at(*at) > committed, "{slot:?}");
                    assert!(after >= delay * 3 / 4, "{slot:?}: {after} ms after");
                }
            });
            for slot in INSIDE.map(Slot) {
                let usual = vote_sent_ms(swarm, 2, slot);
                let receiver = vote_sent_ms(swarm, SLOW_RECEIVER, slot);
                let later = receiver - usual;
                assert!(
                    later > 0 && later < delay,
                    "{slot:?}: {receiver} vs {usual} ms"
                );
                assert_eq!(vote_sent_ms(swarm, SLOW_SENDER, slot), usual, "{slot:?}");
            }
        })
}

fn phase_locked(from_ms: u64) -> Scenario {
    let interval = at_deadline(1).0 - at_deadline(0).0;
    let genesis = at_deadline(0).0;
    let width = interval / 2;
    let from = i128::from(from_ms) * 1_000_000;
    base()
        .sim_delay_during(WINDOW.start, WINDOW.end, ALL, move |_| {
            Box::new(move |now, _, _| {
                let phase = (now.0 - genesis - from).rem_euclid(interval);
                (phase < width).then_some(PHASE_DELAY)
            })
        })
        .sim_check(|swarm, _| {
            let delayed = swarm.with_node(&NodeId::dummy(0), |node| {
                node.sends()
                    .iter()
                    .filter(|sent| {
                        sent.to
                            .iter()
                            .any(|(_, at)| at.abs_diff(sent.at) >= PHASE_DELAY)
                    })
                    .count()
            });
            assert!(delayed > 0);
        })
}

fn locked_to_the_deadline() -> Scenario {
    phase_locked(75)
        .outcome(Outcome::Characterize)
        .check(|run, _| {
            for node in 0..run.nodes() {
                let mix = path_mix(run, node, INSIDE);
                println!("node {node}: {mix:?}");
                assert!(mix.coda >= 3, "node {node}: {mix:?}");
            }
        })
}

fn half_a_slot_out_of_phase() -> Scenario {
    phase_locked(25).check(|run, _| every_slot_fast(run, INSIDE))
}

scenario! {
    fn a_deciding_vote_landing_just_before_the_path_vote_timer_keeps_the_fast_path() {
        deciding_vote_before_the_timer()
    }

    fn a_deciding_vote_landing_just_after_the_path_vote_timer_sends_every_slot_to_coda() {
        deciding_vote_after_the_timer()
    }

    fn every_deadline_vote_landing_just_before_the_path_vote_timer_keeps_the_fast_path() {
        every_deadline_vote_before_the_timer()
    }

    fn every_deadline_vote_landing_just_after_the_path_vote_timer_sends_every_slot_to_coda() {
        every_deadline_vote_after_the_timer()
    }

    fn jittered_links_reorder_messages_and_send_some_slots_off_the_fast_path() {
        jittered_links()
    }

    fn links_of_the_same_delay_without_jitter_keep_every_slot_fast() {
        unjittered_links()
    }

    fn messages_about_a_slot_landing_after_the_next_slot_commits_do_not_reopen_it() {
        late_slot()
    }

    fn latency_above_delta_sends_slots_to_coda_and_every_slot_is_fast_again_once_it_lifts() {
        latency_above_delta()
    }

    fn without_added_latency_every_slot_of_the_window_is_fast_at_the_usual_lag() {
        no_added_latency()
    }

    fn latency_just_over_delta_starts_coda_on_many_slots_and_never_leaves_its_first_view() {
        latency_near_delta()
    }

    fn latency_well_under_delta_starts_coda_on_no_slot() {
        latency_well_under_delta()
    }

    fn a_slow_one_way_link_lands_its_votes_after_the_receiver_commits_and_costs_no_fast_slot() {
        slow_one_way_link()
    }

    fn a_delay_locked_to_the_deadline_phase_sends_slots_to_coda() {
        locked_to_the_deadline()
    }

    fn the_same_delay_half_a_slot_out_of_phase_keeps_every_slot_fast() {
        half_a_slot_out_of_phase()
    }
}
