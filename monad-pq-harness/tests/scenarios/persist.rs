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

fn hold_votes(spec: NodeSpec) -> SimNode {
    let delta = spec.config_for(0).node.cadence.delta.as_duration();
    let until = at_deadline(RESTART.0) + delta * 2;
    spec.validator().delay_sends(move |now, message, _| {
        let held = matches!(
            cadence_of(message),
            Some(CadenceWireMsg::Vote { slot, .. }) if slot >= VOTED
        );
        (held && now < until).then(|| until.abs_diff(now))
    })
}

fn iii9(persist: Persist, outcome: Outcome) -> Scenario {
    Scenario::new(Question::Protocol, 4)
        .seed(0x39)
        .slots(80)
        .scheme(Scheme::D33LeanSig)
        .outcome(outcome)
        .sim_node(2, hold_votes)
        .sim_node(3, hold_votes)
        .crash(CRASH, 2, Loses::Memory)
        .restart(RESTART, 2, persist)
}

fn open_at_restart(scenario: Scenario) -> Scenario {
    scenario.sim_at(RESTART, |swarm, _| {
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
            .sim_check(|swarm, needs| {
                let last = swarm.with_node(&NodeId::dummy(2), |node| {
                    node.blocks().keys().next_back().copied()
                });
                assert!(last >= Some(Slot(needs.slots - 1)), "node 2 at {last:?}");
            })
    }

    fn iii9_positive_control_persist_lost_revotes_the_open_slot() {
        open_at_restart(iii9(
            Persist::Lost,
            Outcome::ExpectViolation(Some(Safety::LostPersistRevote)),
        ))
        .sim_check(|swarm, _| assert!(revoted_at(swarm, VOTED)))
    }

    #[should_panic(expected = "refused")]
    fn iii9_torn_cadence_log_is_refused_on_the_sim() {
        iii9(
            Persist::Torn {
                logs: vec![PersistLog::Cadence],
            },
            Outcome::Characterize,
        )
    }
}
