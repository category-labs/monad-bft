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

use monad_pq_harness::prelude::*;

const VOTED: Slot = Slot(30);
const CRASH: Slot = Slot(31);
const RESTART: Slot = Slot(34);
const HELD: (Slot, Slot) = (Slot(24), Slot(37));

fn hold_votes(config: &Config) -> DelayRule {
    let until = at_deadline(RESTART.0) + config.node.cadence.delta.as_duration() * 2;
    Box::new(move |now, message, _| {
        let held = matches!(
            cadence_of(message),
            Some(CadenceWireMsg::Vote { slot, .. }) if slot >= VOTED
        );
        (held && now < until).then(|| until.abs_diff(now))
    })
}

pub(crate) fn iii9_unheld(persist: Persist, outcome: Outcome) -> Scenario {
    Scenario::new(Question::Protocol, 4)
        .seed(0x39)
        .slots(80)
        .scheme(Scheme::D33LeanSig)
        .outcome(outcome)
        .crash(CRASH, 2, Loses::Memory)
        .restart(RESTART, 2, persist)
}

fn iii9(persist: Persist, outcome: Outcome) -> Scenario {
    iii9_unheld(persist, outcome).sim_delay_during(HELD.0, HELD.1, [2, 3], hold_votes)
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
    fn iii9_persist_lost_after_the_node_voted() {
        open_at_restart(iii9(Persist::Lost, Outcome::Characterize))
    }

    fn iii9_negative_control_persist_kept_never_revotes() {
        iii9(Persist::Kept, Outcome::Assert)
            .expect_restart_hazard(2)
            .sim_check(|swarm, needs| {
                let last = swarm.with_node(&NodeId::dummy(2), |node| {
                    node.blocks().keys().next_back().copied()
                });
                assert!(last >= Some(Slot(needs.slots() - 1)), "node 2 at {last:?}");
            })
    }

    fn iii9_positive_control_persist_lost_revotes_the_open_slot() {
        open_at_restart(iii9(
            Persist::Lost,
            Outcome::ExpectViolation(Some(Safety::LostPersistRevote)),
        ))
        .sim_check(|swarm, _| assert!(revoted_at(swarm, VOTED)))
    }

    fn iii9_negative_control_persist_kept_on_file_stores_never_revotes() {
        iii9(Persist::Kept, Outcome::Assert)
            .expect_restart_hazard(2)
            .storage(Storage::File)
    }

    fn iii9_positive_control_persist_lost_on_file_stores_revotes_the_open_slot() {
        open_at_restart(iii9(
            Persist::Lost,
            Outcome::ExpectViolation(Some(Safety::LostPersistRevote)),
        ))
        .storage(Storage::File)
        .sim_check(|swarm, _| assert!(revoted_at(swarm, VOTED)))
    }

    fn iii9_torn_cadence_log_drops_the_torn_tail_and_keeps_safety() {
        iii9(
            Persist::Torn {
                logs: vec![PersistLog::Cadence],
            },
            Outcome::Assert,
        )
        .expect_restart_hazard(2)
        .storage(Storage::File)
    }

    fn iii9_unheld_persist_kept_restart_recovers_on_the_sim() {
        iii9_unheld(Persist::Kept, Outcome::Assert).pin(Backend::Sim)
    }

    fn iii9_unheld_persist_lost_restart_is_characterized_on_the_sim() {
        iii9_unheld(Persist::Lost, Outcome::Characterize).pin(Backend::Sim)
    }

    fn iii9_unheld_torn_cadence_log_drops_the_torn_tail_on_the_sim() {
        iii9_unheld(
            Persist::Torn {
                logs: vec![PersistLog::Cadence],
            },
            Outcome::Assert,
        )
        .storage(Storage::File)
        .pin(Backend::Sim)
    }

    fn iii9_unheld_ledger_lost_restart_recovers_on_the_sim() {
        iii9_unheld(Persist::LedgerLost, Outcome::Assert).pin(Backend::Sim)
    }

    #[should_panic(expected = "refused")]
    fn iii9_torn_cadence_log_is_refused_on_memory_stores() {
        iii9(
            Persist::Torn {
                logs: vec![PersistLog::Cadence],
            },
            Outcome::Characterize,
        )
    }
}
