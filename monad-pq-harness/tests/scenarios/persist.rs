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

use std::ops::Range;

use monad_pq_harness::prelude::*;

const VOTED: Slot = Slot(30);
const CRASH: Slot = Slot(31);
const RESTART: Slot = Slot(34);
const HELD: Range<Slot> = Slot(24)..Slot(37);
const BOOT_MARGIN: Duration = Duration::from_millis(300);
const UDP_BOOT_MARGIN: Duration = Duration::from_millis(50);
const REBOOTED: Trigger = Trigger::Booted {
    node: 2,
    incarnation: 1,
};

fn hold(cap: Offset) -> Hold {
    Hold {
        until: REBOOTED,
        after: TimingPreset::Sim.delta() * 2,
        cap,
    }
}

fn wide() -> Match {
    Match::any().from([2, 3]).to([0, 1, 2, 3]).kinds(["vote"])
}

fn narrowed() -> Match {
    wide().about(VOTED..RESTART)
}

fn restart_cap() -> Offset {
    Offset::deadline(RESTART.0) + TimingPreset::Sim.delta() * 2 + BOOT_MARGIN
}

pub(crate) fn restart_after_voting_unheld(persist: Persist, outcome: Outcome) -> Scenario {
    Scenario::new(Question::Protocol, 4)
        .seed(0x39)
        .slots(80)
        .scheme(Scheme::D33LeanSig)
        .outcome(outcome)
        .crash(CRASH, 2, Loses::Memory)
        .restart(RESTART, 2, persist)
}

fn restart_after_voting_capped(
    matcher: Match,
    persist: Persist,
    outcome: Outcome,
    cap: Offset,
) -> Scenario {
    restart_after_voting_unheld(persist, outcome).hold_until(HELD, matcher, hold(cap))
}

fn restart_after_voting(persist: Persist, outcome: Outcome) -> Scenario {
    restart_after_voting_capped(wide(), persist, outcome, restart_cap())
}

fn restart_after_voting_held(matcher: Match, persist: Persist, outcome: Outcome) -> Scenario {
    restart_after_voting_capped(matcher, persist, outcome, restart_cap()).expect_open_revote(2)
}

fn restart_after_voting_held_on_udp(
    matcher: Match,
    persist: Persist,
    outcome: Outcome,
) -> Scenario {
    restart_after_voting_capped(matcher, persist, outcome, restart_cap() + UDP_BOOT_MARGIN)
        .expect_open_revote(2)
        .allow_emulated(OpKind::Hold)
        .pin(Backend::Udp)
}

fn revoted() -> Outcome {
    Outcome::ExpectViolation(Some(Safety::LostPersistRevote))
}

fn final_before_the_open_slots(scenario: Scenario) -> Scenario {
    let before = Slot(VOTED.0 - 1);
    scenario.sim_probe(RESTART, move |swarm, _| {
        for id in [0, 1] {
            let committed = swarm.with_node(&NodeId::dummy(id), |node| {
                node.commits().contains_key(&before)
            });
            assert!(
                committed,
                "{before:?} is not final at node {id} before the restart"
            );
        }
    })
}

fn open_at_restart(scenario: Scenario) -> Scenario {
    scenario.sim_probe(RESTART, |swarm, _| {
        for id in [0, 1] {
            let open = swarm.with_node(&NodeId::dummy(id), |node| {
                !node.commits().contains_key(&VOTED)
            });
            assert!(open, "{VOTED:?} is final at node {id} before the restart");
        }
    })
}

fn revoted_at(swarm: &Swarm<SimNode>, slot: Slot) -> bool {
    swarm.with_node(&NodeId::dummy(2), |node| {
        node.equivocations().iter().any(|(at, ..)| *at == slot)
    })
}

scenario! {
    fn restart_after_voting_persist_lost_after_the_node_voted() {
        open_at_restart(restart_after_voting(Persist::Lost, Outcome::Characterize))
    }

    fn restart_after_voting_negative_control_persist_kept_never_revotes() {
        restart_after_voting_held(wide(), Persist::Kept, Outcome::Assert)
            .expect_restart_hazard(2)
            .sim_check(|swarm, needs| {
                let last = swarm.with_node(&NodeId::dummy(2), |node| {
                    node.blocks().keys().next_back().copied()
                });
                assert!(last >= Some(Slot(needs.slots() - 1)), "node 2 at {last:?}");
            })
    }

    fn restart_after_voting_positive_control_persist_lost_revotes_the_open_slot() {
        open_at_restart(restart_after_voting_held(wide(), Persist::Lost, revoted()))
            .sim_check(|swarm, _| assert!(revoted_at(swarm, VOTED)))
    }

    fn restart_after_voting_negative_control_persist_kept_on_file_stores_never_revotes() {
        restart_after_voting_held(wide(), Persist::Kept, Outcome::Assert)
            .expect_restart_hazard(2)
            .storage(Storage::File)
    }

    fn restart_after_voting_positive_control_persist_lost_on_file_stores_revotes_the_open_slot() {
        open_at_restart(restart_after_voting_held(wide(), Persist::Lost, revoted()))
            .storage(Storage::File)
            .sim_check(|swarm, _| assert!(revoted_at(swarm, VOTED)))
    }

    fn restart_after_voting_held_persist_kept_never_revotes_in_process() {
        restart_after_voting_held(wide(), Persist::Kept, Outcome::Assert)
            .expect_restart_hazard(2)
            .pin(Backend::InProcess)
    }

    fn restart_after_voting_held_persist_lost_revotes_the_open_slot_in_process() {
        restart_after_voting_held(wide(), Persist::Lost, revoted()).pin(Backend::InProcess)
    }

    fn restart_after_voting_held_persist_kept_never_revotes_on_udp() {
        restart_after_voting_held_on_udp(wide(), Persist::Kept, Outcome::Assert).expect_restart_hazard(2)
    }

    fn restart_after_voting_held_persist_lost_revotes_the_open_slot_on_udp() {
        restart_after_voting_held_on_udp(wide(), Persist::Lost, revoted())
    }

    fn restart_after_voting_narrowed_persist_kept_never_revotes() {
        final_before_the_open_slots(restart_after_voting_held(narrowed(), Persist::Kept, Outcome::Assert))
            .expect_restart_hazard(2)
    }

    fn restart_after_voting_narrowed_persist_lost_revotes_the_open_slot() {
        let held = restart_after_voting_held(narrowed(), Persist::Lost, revoted());
        final_before_the_open_slots(open_at_restart(held))
            .sim_check(|swarm, _| assert!(revoted_at(swarm, VOTED)))
    }

    fn restart_after_voting_narrowed_persist_kept_never_revotes_in_process() {
        restart_after_voting_held(narrowed(), Persist::Kept, Outcome::Assert)
            .expect_restart_hazard(2)
            .pin(Backend::InProcess)
    }

    fn restart_after_voting_narrowed_persist_lost_revotes_the_open_slot_in_process() {
        restart_after_voting_held(narrowed(), Persist::Lost, revoted()).pin(Backend::InProcess)
    }

    fn restart_after_voting_narrowed_persist_kept_never_revotes_on_udp() {
        restart_after_voting_held_on_udp(narrowed(), Persist::Kept, Outcome::Assert).expect_restart_hazard(2)
    }

    fn restart_after_voting_narrowed_persist_lost_revotes_the_open_slot_on_udp() {
        restart_after_voting_held_on_udp(narrowed(), Persist::Lost, revoted())
    }

    #[should_panic(expected = "is not before its cap")]
    fn a_hold_capped_before_its_trigger_fires_is_refused() {
        let cap = Offset::deadline(RESTART.0 - 1);
        restart_after_voting_unheld(Persist::Kept, Outcome::Assert).hold_until(HELD, wide(), hold(cap))
    }

    #[should_panic(expected = "released nothing by its trigger: 6 held, 6 matched after it fired")]
    fn a_hold_that_only_matches_after_its_trigger_fired_is_vacuous() {
        let late = RESTART..Slot(37);
        restart_after_voting_unheld(Persist::Kept, Outcome::Assert).hold_until(late, wide(), hold(restart_cap()))
    }

    fn restart_after_voting_torn_cadence_log_drops_the_torn_tail_and_keeps_safety() {
        restart_after_voting(
            Persist::Torn {
                logs: vec![PersistLog::Cadence],
            },
            Outcome::Assert,
        )
        .expect_restart_hazard(2)
        .storage(Storage::File)
    }

    fn restart_after_voting_unheld_persist_kept_recovers_on_the_sim() {
        restart_after_voting_unheld(Persist::Kept, Outcome::Assert).pin(Backend::Sim)
    }

    fn restart_after_voting_unheld_persist_lost_is_characterized_on_the_sim() {
        restart_after_voting_unheld(Persist::Lost, Outcome::Characterize).pin(Backend::Sim)
    }

    fn restart_after_voting_unheld_torn_cadence_log_drops_the_torn_tail_on_the_sim() {
        restart_after_voting_unheld(
            Persist::Torn {
                logs: vec![PersistLog::Cadence],
            },
            Outcome::Assert,
        )
        .storage(Storage::File)
        .pin(Backend::Sim)
    }

    fn restart_after_voting_unheld_ledger_lost_recovers_on_the_sim() {
        restart_after_voting_unheld(Persist::LedgerLost, Outcome::Assert).pin(Backend::Sim)
    }

    #[should_panic(expected = "refused")]
    fn restart_after_voting_torn_cadence_log_is_refused_on_sim_memory_stores() {
        restart_after_voting(
            Persist::Torn {
                logs: vec![PersistLog::Cadence],
            },
            Outcome::Characterize,
        )
        .pin(Backend::Sim)
    }
}
