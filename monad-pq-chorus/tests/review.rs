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

//! Reproducers of the review findings (`docs/pq-fixed-schedule-review.md`).
//! A test that demonstrates a defect is `#[ignore]`d with the finding's id;
//! run them with `cargo test -p monad-pq-chorus --test review -- --ignored`.

mod common;

use std::{collections::BTreeMap, sync::Arc};

use common::{Params, Restart, Scenario, Sent};
use monad_mcp_cadence::stub::CadenceMessage;
use monad_mcp_common::{Slot, Timestamp, stub::NodeId};
use monad_pq_chorus::{
    PqMessage, PqSlotMessage,
    schedule::{ScheduleMessage, SlotRange},
    types::{Entry, ProposalMap},
};
use monad_sim::ClockDiff;

fn ms_of(at: Timestamp) -> u64 {
    (at.as_nanos() / 1_000_000) as u64
}

// R-2 (FS-1 sharpened): FS-1 pins f + 1 *simultaneous* restarts. The
// count that matters is f + 1 validators that cannot vote in a slot, and
// Byzantine validators count. With f validators silent (n = 4: node 3), a
// single restart of a correct validator (node 2) that crashes inside a
// slot's voting window, before it voted, stalls the cap for good: the slot
// has votes from nodes 0 and 1 only, and node 2 is passive in it after the
// boot. Without the silent node the same restart is harmless.
#[test]
#[ignore = "R-2: one restart plus f silent validators stalls the cap for good (FS-1 sharpened)"]
fn one_restart_with_f_silent_validators_keeps_the_cap_moving() {
    let mut params = Params::new(4, 4);
    params.slots = 60;
    let run = |silent: bool| {
        let mut scenario = Scenario::new(params.clone());
        if silent {
            scenario.silent.insert(3);
        }
        // start(10) = 1 050 ms; the early vote of slot 10 is at ~1 060 ms
        scenario.restarts.insert(
            2,
            Restart {
                crash_ms: 1_055,
                boot_ms: 1_500,
            },
        );
        let outcome = scenario.run_until_ms(params.deadline_ms(55));
        outcome.assert_safety();
        (0..3).map(|node| outcome.log_len(node)).collect::<Vec<_>>()
    };
    // control: every correct node runs, the restart costs nothing lasting
    assert!(run(false).iter().all(|len| *len >= 50), "{:?}", run(false));
    let lens = run(true);
    assert!(lens.iter().all(|len| *len >= 50), "logs stop at {lens:?}");
}

// R-1: `Finalized` and `RangeFinalized` are unsigned, and the fixed
// schedule makes them the only way a validator that did not take part
// learns an outcome. Whoever can put a frame on the wire under three
// validator ids (n = 4) -- an on-path attacker, or an off-path one that
// forges UDP source addresses, which the transport's source-address check
// does not stop -- makes a correct validator finalize and halt whatever it
// wants: one `RangeFinalized` per id halts every slot up to the horizon
// empty, opened ones included, and three per-slot `Finalized` finalize an
// arbitrary non-empty meta-block in a slot the validator declined.
#[test]
#[ignore = "R-1: unauthenticated Finalized/RangeFinalized decide slots (transport assumption, range amplification)"]
fn forged_finalized_does_not_decide_slots() {
    use monad_mcp_cadence::stub::{Inbound, Runtime as _};
    use monad_pq_chorus::schedule::{ScheduleOutput, Start};

    let params = Params::new(4, 4);
    let me = NodeId::dummy(0);
    let mut rt = common::runtime(
        params.schedule_config(),
        params.config.clone(),
        me,
        4,
        common::fixed_schedule(4),
        Start::Genesis,
        Timestamp::from_millis(0),
    );
    // run alone (no peers, no DA) until slot 12 is open: slots 0.. are
    // opened, then the cap stalls and later ones are declined
    let until = Timestamp::from_millis(params.deadline_ms(12) - 20);
    while let Some(due) = rt.next_due().filter(|due| *due <= until) {
        rt.handle_due(due);
        while rt.poll_msg().is_some() {}
        while rt.poll_output().is_some() {}
    }
    assert!(rt.gate().cap() == 0, "nothing halts alone");
    // the forger: one RangeFinalized per id, and a non-empty Finalized
    let horizon = 13;
    let forged_slot = horizon - 1;
    let x = ProposalMap::new(4, |j| {
        Entry::Root(common::lane_pid(Slot(forged_slot), j, 9))
    });
    for sender in 1..4 {
        let range = SlotRange::from_range(0..forged_slot).unwrap();
        rt.receive(
            until,
            Inbound {
                sender: NodeId::dummy(sender),
                message: CadenceMessage::Conductor(ScheduleMessage::RangeFinalized(range)),
            },
        );
        rt.receive(
            until,
            Inbound {
                sender: NodeId::dummy(sender),
                message: CadenceMessage::Slot(PqSlotMessage {
                    slot: Slot(forged_slot),
                    message: PqMessage::Finalized(x.clone()),
                }),
            },
        );
    }
    let mut appended = Vec::new();
    while let Some(output) = rt.poll_output() {
        if let ScheduleOutput::Appended {
            slot, metablock, ..
        } = output
        {
            appended.push((slot.get(), metablock));
        }
    }
    eprintln!(
        "appended {} slots from 6 forged frames; last {:?}",
        appended.len(),
        appended.last()
    );
    assert!(
        appended.is_empty(),
        "forged frames decided {} slots",
        appended.len()
    );
}

// R-4: a correct validator whose clock is behind by less than the
// configured tolerance (45 ms, `clock_skew` = Δ = 50 ms) misses every slot:
// it drops the others' positive votes, path votes and Finalized for a slot
// it has not opened yet (a "future" slot, beyond its horizon), and the
// senders halt and stop retransmitting before it opens. It learns every
// outcome only from Status serving, one to two Status intervals late, in
// steady state and forever; its own votes never count. Fixed: messages
// for slots starting within the skew are kept (book) or wait for the open
// (`keep_early`): 0 Status, 15 ms behind node 0.
#[test]
fn a_validator_slightly_behind_keeps_up_without_status() {
    const SKEW: i64 = -45;
    let mut params = Params::new(4, 4);
    params.slots = 60;
    let mut scenario = Scenario::new(params.clone());
    scenario
        .clock_offsets
        .insert(3, ClockDiff(i128::from(SKEW) * 1_000_000));
    let outcome = scenario.run_until_ms(params.deadline_ms(50));
    outcome.assert_safety();
    let true_ms = |node: u64, at: Timestamp| {
        let skew = if node == 3 { SKEW } else { 0 };
        ms_of(at) as i64 - skew
    };
    let statuses = outcome
        .log(3)
        .sent
        .iter()
        .filter(|(_, s)| matches!(s, Sent::Status(_)))
        .count();
    let mut late = BTreeMap::new();
    for slot in 20..40 {
        let at0 = true_ms(0, outcome.log(0).appended[&Slot(slot)].1);
        let at3 = true_ms(3, outcome.log(3).appended[&Slot(slot)].1);
        late.insert(slot, at3 - at0);
    }
    eprintln!("node 3: {statuses} Status, append delay vs node 0 (ms): {late:?}");
    assert_eq!(statuses, 0, "node 3 asked for Status {statuses} times");
    assert!(late.values().all(|d| *d <= 50), "{late:?}");
}

// R-6: a validator whose cap is stuck for good (here: further behind than
// the peers' retention, FS-3; also FS-1, FS-2, R-2) keeps finalizing the
// later slots through the gadget from the peers' Finalized, and keeps every
// one of them in `pending` (and the node's collector in `done`) because the
// log cannot append past the cap: memory grows with every slot, forever.
// Fixed: the book decides nothing beyond cap + W, the tally is kept for
// [cap, cap + W) only: (100, 10, 0), (150, 10, 0), (200, 10, 0).
#[test]
fn a_stuck_validator_keeps_bounded_state() {
    const B: u64 = 6;
    let mut params = Params::new(4, 4);
    params.concurrency = Some(B);
    params.slots = 210;
    params.tweak = Some(Arc::new(|cfg| {
        cfg.serve_window = 2 * cfg.concurrency.get();
        cfg.finalized_retention = cfg.serve_window;
    }));
    let cut = 1_000..1_000 + 4 * B * params.slot_interval;
    let mut held = Vec::new();
    for end in [100, 150, 200] {
        let outcome = Scenario {
            partitions: vec![(cut.clone(), vec![3])],
            ..Scenario::new(params.clone())
        }
        .run_until_ms(params.deadline_ms(end));
        outcome.assert_safety();
        let log = outcome.log(3);
        let next = log.appended.keys().last().map_or(0, |s| s.get() + 1);
        let beyond = log.finals.range(Slot(next)..).count();
        held.push((end, next, beyond));
    }
    eprintln!("(end slot, node 3 log end, finalized slots held beyond it): {held:?}");
    assert!(
        held.iter().all(|(_, _, beyond)| *beyond as u64 <= 4 * B),
        "{held:?}"
    );
}

// R-4 follow-up: finalized_repeats 0 or 1, measured under clock offsets
// (within and just beyond the skew tolerance of 50 ms) and loss. Prints,
// per case: Status sent, Finalized (per-slot and range) sent per slot, and
// the append delay of the slowest node behind the fastest in true time
// (mean / max over slots 20..140). Run with --ignored --nocapture.
#[test]
#[ignore = "measurement: finalized_repeats under clock offsets"]
fn measure_finalized_repeats_under_skew() {
    // (name, n, clock offsets, loss)
    type Case = (&'static str, u64, Vec<(u64, i64)>, f64);
    let cases: Vec<Case> = vec![
        ("none n4", 4, vec![], 0.0),
        ("n4 node3 -45", 4, vec![(3, -45)], 0.0),
        ("n4 node3 -49", 4, vec![(3, -49)], 0.0),
        (
            "n4 +-25",
            4,
            vec![(0, 25), (1, -25), (2, 10), (3, -20)],
            0.0,
        ),
        ("n7 two -45", 7, vec![(5, -45), (6, -45)], 0.0),
        ("n4 node3 -80 (beyond)", 4, vec![(3, -80)], 0.0),
        ("n4 node3 -45 loss10", 4, vec![(3, -45)], 0.1),
        (
            "n4 +-25 loss10",
            4,
            vec![(0, 25), (1, -25), (2, 10), (3, -20)],
            0.1,
        ),
    ];
    for (name, n, skews, loss) in cases {
        for repeats in [0u32, 1] {
            let mut params = Params::new(n, 4);
            params.slots = 160;
            params.tweak = Some(Arc::new(move |cfg| cfg.finalized_repeats = repeats));
            let mut scenario = Scenario::new(params.clone());
            scenario.clock_offsets = skews
                .iter()
                .map(|&(node, ms)| (node, ClockDiff(i128::from(ms) * 1_000_000)))
                .collect();
            scenario.loss = loss;
            let skew_of: BTreeMap<u64, i64> = skews.iter().copied().collect();
            let outcome = scenario.run_until_ms(params.deadline_ms(150));
            outcome.assert_safety();
            let true_ms = |node: u64, at: Timestamp| {
                ms_of(at) as i64 - skew_of.get(&node).copied().unwrap_or(0)
            };
            let (mut statuses, mut finalized, mut sends) = (0, 0, 0);
            let mut delays = Vec::new();
            for slot in 20..140 {
                let ats: Vec<i64> = (0..n)
                    .map(|node| true_ms(node, outcome.log(node).appended[&Slot(slot)].1))
                    .collect();
                delays.push(ats.iter().max().unwrap() - ats.iter().min().unwrap());
            }
            for node in 0..n {
                for (_, sent) in &outcome.log(node).sent {
                    sends += 1;
                    match sent {
                        Sent::Status(_) => statuses += 1,
                        Sent::Finalized(_) | Sent::RangeFinalized(_) => finalized += 1,
                        _ => {}
                    }
                }
            }
            let mean = delays.iter().sum::<i64>() as f64 / delays.len() as f64;
            eprintln!(
                "| {name} | {repeats} | {statuses} | {:.2} | {:.1} | {:.1} / {} |",
                finalized as f64 / 150.0,
                sends as f64 / 150.0,
                mean,
                delays.iter().max().unwrap()
            );
        }
    }
}
