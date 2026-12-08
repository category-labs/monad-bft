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

//! Fault scenarios (§14.3): loss, partitions, equivocating proposers and
//! voters, and halting through the Repeater's Finalized messages alone.

mod common;

use std::{ops::Range, sync::Arc};

use common::{LanePlan, Params, Scenario, lane_header, lane_pid};
use monad_mcp_cadence::stub::{CadenceMessage, Outbound, Recipients};
use monad_mcp_cadence_sim::SimMessage;
use monad_mcp_common::{Slot, stub::NodeId};
use monad_pq_chorus::{
    Evidence, PqMessage, PqPath, PqSlotMessage,
    message::VoteBody,
    sig::{Signed, StubPq},
    types::Entry,
};

fn ms(params: &Params, slot: u64) -> u64 {
    params.deadline(slot).as_nanos() as u64 / 1_000_000
}

#[test]
fn lossy_network_keeps_agreement_and_progress() {
    for (n, loss, seed) in [(4, 0.1, 3), (7, 0.1, 4)] {
        let mut params = Params::new(n, 4);
        params.slots = 32;
        let mut scenario = Scenario::new(params.clone());
        scenario.loss = loss;
        scenario.seed = seed;
        let outcome = scenario.run_until_ms(ms(&params, 32));
        outcome.assert_safety();
        for node in 0..n {
            let finalized = outcome.finalized_slots(node);
            assert!(
                (0..28).all(|slot| finalized.contains(&slot)),
                "n = {n}, node {node}: {finalized:?}"
            );
        }
    }
}

// a run is a function of its seed: the parallel engine reproduces the
// sequential one, losses and the Coda path included
#[test]
fn parallel_engine_reproduces_the_sequential_run() {
    let mut params = Params::new(4, 4);
    params.slots = 16;
    let run = |threads| {
        let mut scenario = Scenario::new(params.clone());
        scenario.loss = 0.1;
        scenario.seed = 5;
        scenario.plan = equivocating_plan(&params, 3);
        scenario.threads = threads;
        let outcome = scenario.run_until_ms(ms(&params, 16));
        outcome.assert_safety();
        let logs: Vec<String> = (0..4)
            .map(|node| format!("{:?}", *outcome.log(node)))
            .collect();
        logs
    };
    let sequential = run(None);
    assert!(sequential.iter().any(|log| log.contains("Coda")));
    assert_eq!(run(Some(1)), sequential);
    assert_eq!(run(Some(4)), sequential);
}

// f = 1 of 4 cut off for a second: the other three keep the fast path;
// after the heal the laggard catches up through the Finalized its Status
// beacon is served, without a gap in its log
#[test]
fn partitioned_minority_catches_up_after_heal() {
    let mut params = Params::new(4, 4);
    params.slots = 40;
    let mut scenario = Scenario::new(params.clone());
    scenario.partitions = vec![(250..1250, vec![3])];
    let outcome = scenario.run_until_ms(ms(&params, 38));
    outcome.assert_safety();
    for node in 0..3 {
        let finalized = outcome.finalized_slots(node);
        assert!((0..36).all(|slot| finalized.contains(&slot)), "node {node}");
        for slot in 0..36 {
            assert_eq!(outcome.final_of(node, slot).unwrap().2, PqPath::Fast);
        }
        assert!(
            outcome.log(node).served > 0,
            "node {node} served the laggard"
        );
    }
    assert!(
        outcome.log_len(3) >= 36,
        "the laggard's log: {}",
        outcome.log_len(3)
    );
    // slots whose votes all fell into the partition: learned through the
    // served Finalized messages
    for slot in 3..11 {
        assert_eq!(
            outcome.final_of(3, slot).unwrap().2,
            PqPath::Gadget,
            "slot {slot}"
        );
    }
    // FS-4: the first Status after the heal is served at once and in full:
    // every slot due before the heal is finalized at the laggard within a
    // status interval and two hops of it
    let cfg = params.schedule_config();
    let by = 1_250 + cfg.status_interval.as_nanos() / 1_000_000 + 4 * params.latency;
    for slot in (0..12).filter(|slot| ms(&params, *slot) < 1_250) {
        let at = outcome.final_of(3, slot).unwrap().0;
        let at = at.as_nanos() as u64 / 1_000_000;
        assert!(at <= by, "slot {slot} at {at} ms, after {by} ms");
    }
}

// FS-11: no validator lags in steady state, so nobody sends Status
#[test]
fn no_status_in_steady_state() {
    let mut params = Params::new(4, 4);
    params.slots = 30;
    let outcome = Scenario::new(params.clone()).run_until_ms(ms(&params, 30));
    outcome.assert_safety();
    for node in 0..4 {
        let log = outcome.log(node);
        assert!(log.cap() >= 28, "node {node} at {}", log.cap());
        let status = log
            .sent
            .iter()
            .filter(|(_, sent)| matches!(sent, common::Sent::Status(_)))
            .count();
        assert_eq!(status, 0, "node {node}");
    }
}

// lane 0's proposer signs root A for validators 0 and 1 and root B for 2
// and 3: each root has f+1 positive votes, each validator pulls the rival
fn equivocating_plan(params: &Params, slot: u64) -> common::Plan {
    let (lead, h) = (params.lead as i64, params.latency as i64);
    let timely = params.timely();
    Arc::new(move |node, s, j| {
        if s != Slot(slot) || j != 0 {
            return timely(node, s, j);
        }
        let variant = u8::from(u64::from(node) >= 2);
        vec![LanePlan {
            header: lane_header(s, j, variant),
            fulfilled_at: Some(-lead + h),
            decoded_at: Some(-lead + 2 * h),
            valid: true,
        }]
    })
}

fn assert_equivocation_handled(outcome: &common::Outcome, slot: u64, nodes: &[u64]) {
    let roots = [0, 1].map(|variant| Entry::Root(lane_pid(Slot(slot), 0, variant)));
    for node in nodes {
        let (_, metablock, _) = outcome.final_of(*node, slot).expect("finalized");
        assert!(
            metablock[0] == Entry::Bot || roots.contains(&metablock[0]),
            "node {node}"
        );
        let log = outcome.log(*node);
        assert!(
            log.evidence.iter().any(|(s, evidence)| *s == Slot(slot)
                && matches!(evidence, Evidence::EquivocatingHeaders { j: 0, .. })),
            "node {node} holds both headers"
        );
        assert_eq!(log.halts[&Slot(slot)].len(), 1);
    }
}

#[test]
fn equivocating_proposer_leaves_evidence_and_agreement() {
    let params = Params::new(4, 4);
    let mut scenario = Scenario::new(params.clone());
    scenario.plan = equivocating_plan(&params, 3);
    let outcome = scenario.run_until_ms(ms(&params, 15));
    outcome.assert_safety();
    assert_equivocation_handled(&outcome, 3, &[0, 1, 2, 3]);
    for node in 0..4 {
        assert_eq!(outcome.final_of(node, 3).unwrap().2, PqPath::Coda);
    }
}

// B1 (§4.3): the equivocation above, with validator 3 cut off over
// [D, D + Δ]: it learns the rival root only through PullRoot
#[test]
fn equivocation_with_a_partitioned_validator_still_inputs_coda() {
    const SLOT: u64 = 3;
    let params = Params::new(4, 4);
    let deadline = ms(&params, SLOT);
    let delta = params.config.delta.as_millis();
    let mut scenario = Scenario::new(params.clone());
    scenario.plan = equivocating_plan(&params, SLOT);
    scenario.partitions = vec![(deadline..deadline + delta, vec![3])];
    let outcome = scenario.run_until_ms(ms(&params, 15));
    outcome.assert_safety();
    assert_equivocation_handled(&outcome, SLOT, &[0, 1, 2, 3]);
    for node in 0..4 {
        assert!(outcome.finalized_slots(node).contains(&14));
    }
}

// validator 3 sends validator 0 two different signed votes, everyone else
// its real one
#[test]
fn equivocating_voter_is_convicted_by_its_receiver() {
    let params = Params::new(4, 4);
    let mut scenario = Scenario::new(params.clone());
    scenario.faulty.insert(
        3,
        Arc::new(|me, _now, outbound| match outbound {
            Outbound {
                to: Recipients::Validators(..),
                message:
                    CadenceMessage::Slot(PqSlotMessage {
                        slot,
                        message: PqMessage::Vote(vote),
                    }),
                ..
            } => {
                let mut entries = vote.body.entries.clone();
                entries[1] = Entry::Bot;
                let signer = StubPq::default().signer(me);
                let rival = Signed::sign(slot, me, VoteBody { entries }, &signer);
                let unicast = |to, message| Outbound {
                    to: Recipients::Node(NodeId::dummy(to)),
                    message: CadenceMessage::Slot(PqSlotMessage { slot, message }),
                    qos: Default::default(),
                };
                let mut sends: Vec<_> = (0..4)
                    .map(|to| unicast(to, PqMessage::Vote(vote.clone())))
                    .collect();
                sends.push(unicast(0, PqMessage::Vote(rival)));
                sends
            }
            other => vec![other],
        }),
    );
    let outcome = scenario.run_until_ms(ms(&params, 10));
    outcome.assert_safety();
    let convicted = |node: u64| {
        outcome.log(node).evidence.iter().any(|(_, evidence)| {
            matches!(evidence, Evidence::ConflictingVotes { signer, .. } if *signer == NodeId::dummy(3))
        })
    };
    assert!(convicted(0));
    assert!(!convicted(1) && !convicted(2));
    for node in 0..3 {
        assert!((0..9).all(|slot| outcome.final_of(node, slot).is_some()));
    }
}

// lane `j`'s proposer over `slots` hands only `holder` its own chunks and
// never decodes anywhere correct; the faulty validators claim the data
fn withholding_plan(
    params: &Params,
    j: usize,
    slots: Range<u64>,
    faulty: Vec<u64>,
    holder: Option<u64>,
) -> common::Plan {
    let (lead, h) = (params.lead as i64, params.latency as i64);
    let timely = params.timely();
    Arc::new(move |node, s, lane| {
        if lane != j || !slots.contains(&s.get()) {
            return timely(node, s, lane);
        }
        let node = u64::from(node);
        let (fulfilled_at, decoded_at) = if faulty.contains(&node) {
            (Some(-lead + h), Some(-lead + 2 * h))
        } else if holder == Some(node) {
            (Some(-lead + h), None)
        } else {
            return Vec::new();
        };
        vec![LanePlan {
            header: lane_header(s, j, 0),
            fulfilled_at,
            decoded_at,
            valid: true,
        }]
    })
}

// votes carry no chunks (§7): f faulty validators vote for a withheld root,
// with or without one correct holder of its own chunks. Correct nodes agree
// on every slot, exclude the root and keep going, on either engine.
#[test]
fn positive_votes_for_a_withheld_root_do_not_stall_the_slot() {
    const WITHHELD: Range<u64> = 3..7;
    const LAST: u64 = 18;
    for (n, faulty, holder) in [
        (4, vec![3], Some(0)),
        (4, vec![3], None),
        (7, vec![3, 6], Some(0)),
        (7, vec![3, 6], None),
    ] {
        let mut params = Params::new(n, 4);
        params.slots = LAST + 2;
        let correct: Vec<u64> = (0..n).filter(|node| !faulty.contains(node)).collect();
        let run = |threads| {
            let mut scenario = Scenario::new(params.clone());
            scenario.plan = withholding_plan(&params, 3, WITHHELD, faulty.clone(), holder);
            scenario.withheld = WITHHELD.map(|slot| lane_pid(Slot(slot), 3, 0)).collect();
            scenario.threads = threads;
            scenario.run_until_ms(ms(&params, LAST + 2))
        };
        let outcome = run(None);
        let case = format!("n = {n}, faulty {faulty:?}, holder {holder:?}");
        outcome.assert_safety();
        for node in &correct {
            let finalized = outcome.finalized_slots(*node);
            assert!(
                (0..=LAST).all(|slot| finalized.contains(&slot)),
                "{case}, node {node}: {finalized:?}"
            );
        }
        let grace = (params.config.delta + params.config.decode_grace).as_millis() as i64;
        for slot in WITHHELD {
            for node in &correct {
                let (at, metablock, path) = outcome.final_of(*node, slot).unwrap();
                assert_eq!(metablock[3], Entry::Bot, "{case}, node {node}, slot {slot}");
                // f + 1 positive votes: the root is pulled and the grace waited out
                if holder.is_some() {
                    assert_ne!(path, PqPath::Fast, "{case}, node {node}, slot {slot}");
                    assert!(outcome.rel(slot, at) >= grace, "{case}, node {node}");
                }
            }
        }
        for slot in WITHHELD.end..=LAST {
            for node in &correct {
                let (_, metablock, _) = outcome.final_of(*node, slot).unwrap();
                let included = metablock.as_ref().into_iter().all(|e| *e != Entry::Bot);
                assert!(included, "{case}, node {node}, slot {slot}");
            }
        }

        let logs = |outcome: &common::Outcome| -> Vec<String> {
            (0..n)
                .map(|node| format!("{:?}", *outcome.log(node)))
                .collect()
        };
        assert_eq!(logs(&run(Some(4))), logs(&outcome), "{case}");
    }
}

// validator 3 hears nothing of the slots but Finalized messages: the
// halting gadget alone finalizes and halts it, once per slot
#[test]
fn finalized_messages_alone_finalize_and_halt() {
    let params = Params::new(4, 4);
    let mut scenario = Scenario::new(params.clone());
    scenario.drop_if = Some(Arc::new(|link, message| {
        u64::from(link.to) == 3
            && matches!(
                message,
                SimMessage::Cadence(CadenceMessage::Slot(slot_message))
                    if !matches!(slot_message.message, PqMessage::Finalized(_))
            )
    }));
    let outcome = scenario.run_until_ms(ms(&params, 20));
    outcome.assert_safety();
    for slot in 0..18 {
        let (_, _, path) = outcome.final_of(3, slot).expect("finalized");
        assert_eq!(path, PqPath::Gadget, "slot {slot}");
        assert_eq!(outcome.log(3).halts[&Slot(slot)].len(), 1);
        for node in 0..3 {
            assert_eq!(outcome.final_of(node, slot).unwrap().2, PqPath::Fast);
        }
    }
}
