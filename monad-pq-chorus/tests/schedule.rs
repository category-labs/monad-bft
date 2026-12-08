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

//! Swarm scenarios of the fixed schedule (design §9): stalls longer than
//! `B` slots, a minority far behind, mixed declined and opened slots,
//! Byzantine votes against the book, and a restart with passive slots. The
//! invariant monitor runs on every correct node of every scenario.

mod common;

use std::{collections::BTreeMap, ops::Range, sync::Arc};

use common::{LanePlan, Params, Restart, Scenario, Sent, lane_header, lane_pid, monitor::Monitor};
use monad_mcp_cadence::stub::{CadenceMessage, Outbound, Recipients};
use monad_mcp_common::{Slot, Timestamp, stub::NodeId};
use monad_pq_chorus::{
    Evidence, PqMessage, PqPath, PqSlotMessage,
    message::VoteBody,
    schedule::{Gate, RangeVote, ScheduleMessage, SlotRange},
    sig::{Signed, StubPq},
    types::{Entry, ProposalMap},
};

fn ms_of(at: Timestamp) -> u64 {
    (at.as_nanos() / 1_000_000) as u64
}

// every link but a node's own is down over `window` (ms)
fn full_stall(window: Range<u64>) -> common::DropFn {
    Arc::new(move |link, _| window.contains(&((link.now.0 / 1_000_000) as u64)))
}

fn count(sent: impl Iterator<Item = Sent>) -> BTreeMap<&'static str, usize> {
    let mut kinds = BTreeMap::new();
    for sent in sent {
        let kind = match sent {
            Sent::Vote(_) => "vote",
            Sent::PathVote(_) => "path-vote",
            Sent::Finalized(_) => "finalized",
            Sent::Coda(_) => "coda",
            Sent::RangeVote(_) => "range-vote",
            Sent::RangePathVote(_) => "range-path-vote",
            Sent::RangeFinalized(_) => "range-finalized",
            Sent::Status(_) => "status",
        };
        *kinds.entry(kind).or_insert(0) += 1;
    }
    kinds
}

// (1) every validator cut off from every other for 6B slots: each opens B
// slots and declines the rest at their deadlines. At the heal the merged
// own ranges, one message per kind, finalize the whole backlog empty at
// once; the opened slots resume, and the schedule is punctual again.
#[test]
fn full_stall_of_many_b_heals_with_constant_messages() {
    const B: u64 = 6;
    let mut params = Params::new(4, 4);
    params.concurrency = Some(B);
    params.slots = 100;
    let stall = 1_000..1_000 + 6 * B * params.slot_interval;
    let heal = stall.end;
    let mut scenario = Scenario::new(params.clone());
    scenario.drop_if = Some(full_stall(stall.clone()));
    let end = params.deadline_ms(90);
    let outcome = scenario.run_until_ms(end);
    outcome.assert_safety();

    for node in 0..4 {
        let log = outcome.log(node);
        // the backlog: declined at its deadlines, never opened, empty
        let backlog: Vec<u64> = log.declined.keys().map(|s| s.get()).collect();
        assert!(backlog.len() as u64 >= 4 * B, "node {node}: {backlog:?}");
        for slot in &backlog {
            assert!(
                !log.opened.contains_key(&Slot(*slot)),
                "node {node}: {slot} opened"
            );
            let (at, metablock, path) = &log.finals[&Slot(*slot)][0];
            assert!(metablock.as_ref().into_iter().all(|e| *e == Entry::Bot));
            assert_eq!(*path, PqPath::Fast, "node {node}, slot {slot}");
            assert!(
                ms_of(*at) < heal + 100,
                "node {node}: slot {slot} at {at:?}"
            );
        }
        // the heal costs O(1) range messages per kind, not O(backlog)
        let after = count(log.sent_between(heal..end).cloned());
        for kind in ["range-vote", "range-path-vote", "range-finalized"] {
            let sent = after.get(kind).copied().unwrap_or(0);
            assert!(
                (1..=3).contains(&sent),
                "node {node}: {kind} × {sent}: {after:?}"
            );
        }
        // one signature per declined slot during the stall, none per
        // retransmission
        let distinct: std::collections::BTreeSet<(u64, u64)> = log
            .sent
            .iter()
            .filter_map(|(_, s)| match s {
                Sent::RangeVote(r) => Some((r.start, r.end)),
                _ => None,
            })
            .collect();
        assert!(distinct.len() <= backlog.len() + 1, "node {node}");
        assert!(log.max_instances as u64 <= B);
        drop(log);
        // the log is gapless through the heal, and punctual after it
        assert!(
            outcome.log_len(node) >= 88,
            "node {node}: {}",
            outcome.log_len(node)
        );
        let log = outcome.log(node);
        let back = params.deadline(stall.end.div_ceil(params.slot_interval) + 20);
        for (slot, (at, _, path)) in log.finals.iter().map(|(s, f)| (s, f[0].clone())) {
            if params.deadline(slot.get()) >= back && slot.get() < 88 {
                assert_eq!(path, PqPath::Fast, "node {node}, slot {slot:?}");
                assert!(
                    outcome.rel(slot.get(), at) < 0,
                    "node {node}, slot {slot:?}"
                );
                let opened = log.opened[slot];
                assert_eq!(opened, params.start(slot.get()));
            }
        }
    }
    for slot in 0..10 {
        outcome.assert_all_included(slot);
    }
}

// (2) validator 3 cut off for 10B slots that the others fill with
// proposals: it declines all but B of them. Back, its Status beacon is
// served Finalized, W slots at a time, so it materializes the non-empty
// outcomes it never opened and catches up without a gap.
#[test]
fn a_minority_back_after_many_nonempty_slots_catches_up_through_status() {
    const B: u64 = 6;
    let mut params = Params::new(4, 4);
    params.concurrency = Some(B);
    params.slots = 110;
    let cut = 1_000..1_000 + 10 * B * params.slot_interval;
    let mut scenario = Scenario::new(params.clone());
    scenario.partitions = vec![(cut.clone(), vec![3])];
    let end = params.deadline_ms(100);
    let outcome = scenario.run_until_ms(end);
    outcome.assert_safety();

    for node in 0..3 {
        for slot in 0..98 {
            let (_, metablock, path) = outcome.final_of(node, slot).unwrap();
            assert_eq!(path, PqPath::Fast, "node {node}, slot {slot}");
            assert!(metablock.as_ref().into_iter().all(|e| *e != Entry::Bot));
        }
    }
    let served: u64 = (0..3).map(|node| outcome.log(node).served).sum();
    assert!(served > 0);
    let log = outcome.log(3);
    assert!(
        log.declined.len() as u64 >= 8 * B,
        "declined {}",
        log.declined.len()
    );
    assert!(
        log.materialized.len() as u64 >= 8 * B,
        "materialized {}",
        log.materialized.len()
    );
    drop(log);
    assert!(
        outcome.log_len(3) >= 98,
        "the laggard's log: {}",
        outcome.log_len(3)
    );
    let log = outcome.log(3);
    // caught up within a second of the heal
    let behind = params.deadline(cut.end / params.slot_interval);
    let caught_up = log.appended[&Slot(cut.end / params.slot_interval - 2)].1;
    assert!(
        ms_of(caught_up) <= ms_of(behind) + 1_000,
        "caught up at {caught_up:?}"
    );
    for slot in cut.start / params.slot_interval + B..cut.end / params.slot_interval - 2 {
        let (_, _, path) = &log.finals[&Slot(slot)][0];
        assert_eq!(*path, PqPath::Gadget, "slot {slot}");
    }
}

// lane `SPLIT_LANE` of `slot` reaches only validators 0 and 1 by the
// deadline; the others decode it after the deadline
fn split_plan(params: &Params, split: u64, lane: usize) -> common::Plan {
    let (lead, h) = (params.lead as i64, params.latency as i64);
    let timely = params.timely();
    Arc::new(move |node, slot, j| {
        if slot != Slot(split) || j != lane {
            return timely(node, slot, j);
        }
        let holder = u64::from(node) < 2;
        vec![LanePlan {
            header: lane_header(slot, j, 0),
            fulfilled_at: holder.then_some(-lead + h),
            decoded_at: Some(if holder { -lead + 2 * h } else { h }),
            valid: true,
        }]
    })
}

// (3) validator 3 hears nothing for a while but is heard: it declines the
// slots past its B, and its all-⊥ range votes count in the slots the
// others opened. One of them has a lane only half the validators hold by
// the deadline: two positive votes, the declined ⊥ and a ⊥ make it a Coda
// slot, decided by the three participating validators.
#[test]
fn mixed_declined_and_opened_slots_with_a_coda_slot() {
    const B: u64 = 6;
    const SPLIT: u64 = 16;
    const LANE: usize = 3;
    let mut params = Params::new(4, 4);
    params.concurrency = Some(B);
    params.slots = 50;
    params.pull_delay = 100;
    let deaf = 500..2_500;
    let mut scenario = Scenario::new(params.clone());
    scenario.plan = split_plan(&params, SPLIT, LANE);
    let window = deaf;
    scenario.drop_if = Some(Arc::new(move |link, _| {
        u64::from(link.to) == 3 && window.contains(&((link.now.0 / 1_000_000) as u64))
    }));
    let outcome = scenario.run_until_ms(params.deadline_ms(45));
    outcome.assert_safety();

    let log3 = outcome.log(3);
    assert!(
        log3.declined.contains_key(&Slot(SPLIT)),
        "3 declined the split slot"
    );
    let declined3: Vec<u64> = log3.declined.keys().map(|s| s.get()).collect();
    drop(log3);
    for node in 0..3 {
        let log = outcome.log(node);
        assert!(log.declined.is_empty(), "node {node}");
        assert!(log.opened.contains_key(&Slot(SPLIT)));
        drop(log);
        let (_, metablock, path) = outcome.final_of(node, SPLIT).unwrap();
        assert_eq!(path, PqPath::Coda, "node {node}");
        let (_, theirs, _) = outcome.final_of(3, SPLIT).unwrap();
        assert_eq!(metablock, theirs);
        // the declined ⊥ is a fourth vote: the other slots stay fast
        for slot in declined3.iter().copied().filter(|s| *s != SPLIT && *s < 40) {
            assert_eq!(
                outcome.final_of(node, slot).unwrap().2,
                PqPath::Fast,
                "slot {slot}"
            );
        }
    }
    assert!(outcome.log_len(3) >= 43);
}

// a positive vote of `signer` for every lane of `slot`
fn positive_vote(slot: u64, k: usize, signer: NodeId) -> Signed<VoteBody> {
    let entries = ProposalMap::new(k, |j| Entry::Root(lane_pid(Slot(slot), j, 0)));
    let key = StubPq::default().signer(signer);
    Signed::sign(Slot(slot), signer, VoteBody { entries }, &key)
}

fn broadcast(message: PqSlotMessage) -> Outbound<common::Wire> {
    Outbound {
        to: Recipients::Nodes((0..4).map(NodeId::dummy).collect()),
        message: CadenceMessage::Slot(message),
        qos: Default::default(),
    }
}

// (4) the correct validators stall among themselves for 3B slots while
// Byzantine validator 3 reaches all of them. Instead of its declines it
// sends a positive vote in every backlog slot; in a few opened slots it
// sends an all-⊥ range vote beside its positive per-slot vote. The backlog
// still finalizes empty without Coda, at most B slots run Coda, and the
// range conflicts are convicted.
#[test]
fn byzantine_positive_backlog_votes_and_range_conflicts() {
    const B: u64 = 6;
    const CONFLICTS: Range<u64> = 3..6;
    let mut params = Params::new(4, 4);
    params.concurrency = Some(B);
    params.slots = 60;
    let k = params.k;
    let stall = 1_000..1_000 + 3 * B * params.slot_interval;
    let mut scenario = Scenario::new(params.clone());
    let window = stall;
    scenario.drop_if = Some(Arc::new(move |link, _| {
        let (from, to) = (u64::from(link.from), u64::from(link.to));
        from < 3 && to < 3 && window.contains(&((link.now.0 / 1_000_000) as u64))
    }));
    scenario.faulty.insert(
        3,
        Arc::new(move |me, _now, outbound| match &outbound.message {
            CadenceMessage::Conductor(ScheduleMessage::RangeVote(range)) => range
                .range
                .as_range()
                .map(|slot| {
                    let vote = positive_vote(slot, k, me);
                    broadcast(PqSlotMessage {
                        slot: Slot(slot),
                        message: PqMessage::Vote(vote),
                    })
                })
                .collect(),
            CadenceMessage::Slot(PqSlotMessage {
                slot,
                message: PqMessage::Vote(_),
            }) if CONFLICTS.contains(&slot.get()) => {
                let s = slot.get();
                let key = StubPq::default().signer(me);
                let range = RangeVote::sign(SlotRange::from_range(s..s + 1).unwrap(), me, &key);
                vec![
                    outbound.clone(),
                    Outbound {
                        to: outbound.to.clone(),
                        message: CadenceMessage::Conductor(ScheduleMessage::RangeVote(range)),
                        qos: Default::default(),
                    },
                ]
            }
            _ => vec![outbound],
        }),
    );
    let outcome = scenario.run_until_ms(params.deadline_ms(55));
    outcome.assert_safety();

    for node in 0..3 {
        let log = outcome.log(node);
        let backlog: Vec<u64> = log.declined.keys().map(|s| s.get()).collect();
        assert!(
            backlog.len() as u64 >= 2 * B - 1,
            "node {node}: {backlog:?}"
        );
        let coda = log.coda_slots();
        assert!(coda.len() as u64 <= B, "node {node}: Coda in {coda:?}");
        for slot in &backlog {
            assert!(
                !coda.contains(slot),
                "node {node}: Coda in backlog slot {slot}"
            );
            let (_, metablock, _) = &log.finals[&Slot(*slot)][0];
            assert!(metablock.as_ref().into_iter().all(|e| *e == Entry::Bot));
        }
        for slot in CONFLICTS {
            assert!(
                log.evidence.iter().any(|(s, evidence)| *s == Slot(slot)
                    && matches!(evidence, Evidence::ConflictingRangeVote { signer, .. }
                        if *signer == NodeId::dummy(3))),
                "node {node}: no range conflict in slot {slot}"
            );
        }
        drop(log);
        assert!(
            outcome.log_len(node) >= 53,
            "node {node}: {}",
            outcome.log_len(node)
        );
    }
}

// (5) validator 2 crashes and boots again from its ledger's cap: the slots
// that may have started before its boot (plus the skew) are passive, and it
// sends nothing in them but Finalized; they reach its log through the
// gadget, and it participates punctually from the first active slot on.
#[test]
fn a_restart_runs_passive_slots_then_participates() {
    let mut params = Params::new(4, 4);
    params.slots = 50;
    let mut scenario = Scenario::new(params.clone());
    let restart = Restart {
        crash_ms: 1_075,
        boot_ms: 1_500,
    };
    scenario.restarts.insert(2, restart);
    let outcome = scenario.run_until_ms(params.deadline_ms(45));
    outcome.assert_safety();

    let log = outcome.log(2);
    assert_eq!(log.incarnations, 2);
    let first_active = log
        .opened
        .iter()
        .filter(|(_, at)| ms_of(**at) >= restart.boot_ms)
        .map(|(s, _)| s.get())
        .min()
        .unwrap();
    let ledger_cap = log
        .caps
        .iter()
        .filter(|(at, _)| ms_of(*at) < restart.crash_ms)
        .map(|(_, cap)| *cap)
        .max()
        .unwrap();
    // start(first_active) > boot + skew
    let skew = params.config.delta;
    assert!(params.start(first_active) > Timestamp::from_millis(restart.boot_ms) + skew);
    assert!(params.start(first_active - 1) <= Timestamp::from_millis(restart.boot_ms) + skew);
    assert!(
        first_active > ledger_cap + 2,
        "passive {ledger_cap}..{first_active}"
    );
    // the first incarnation opened and voted in a slot the second keeps
    // passive: the monitor saw no conflict across incarnations
    let passive = ledger_cap..first_active;
    assert!(
        log.sent
            .iter()
            .any(|(at, sent)| ms_of(*at) < restart.crash_ms
                && matches!(sent, Sent::Vote(s) if passive.contains(s)))
    );
    for slot in ledger_cap..first_active {
        let (_, _, path) = &log.finals[&Slot(slot)][0];
        assert_eq!(*path, PqPath::Gadget, "passive slot {slot}");
        // nothing but Finalized in passive slots after the boot
        let sends: Vec<_> = log
            .sent
            .iter()
            .filter(|(at, _)| ms_of(*at) >= restart.boot_ms)
            .filter(|(_, sent)| match sent {
                Sent::Vote(s) | Sent::PathVote(s) | Sent::Coda(s) => *s == slot,
                Sent::RangeVote(r) | Sent::RangePathVote(r) => r.contains(&slot),
                _ => false,
            })
            .collect();
        assert!(sends.is_empty(), "slot {slot}: {sends:?}");
    }
    for slot in first_active..43 {
        let (at, _, path) = &log.finals[&Slot(slot)][0];
        assert_eq!(*path, PqPath::Fast, "slot {slot}");
        assert_eq!(log.opened[&Slot(slot)], params.start(slot));
        assert!(outcome.rel(slot, *at) < 0);
    }
    drop(log);
    assert!(outcome.log_len(2) >= 43);
    for node in [0, 1, 3] {
        for slot in 0..43 {
            assert_eq!(outcome.final_of(node, slot).unwrap().2, PqPath::Fast);
        }
    }
}

// the monitor flags what it is there to flag
#[test]
fn the_monitor_catches_violations() {
    let params = Params::new(4, 4);
    let cfg = params.schedule_config();
    let mut gate = Gate::new(cfg.schedule, cfg.concurrency, 0, 0);
    let now = params.deadline(3);
    gate.step(now);
    let me = NodeId::dummy(0);
    let mut monitor = Monitor::default();
    let vote = |slot: u64| {
        CadenceMessage::Slot(PqSlotMessage {
            slot: Slot(slot),
            message: PqMessage::Vote(positive_vote(slot, 4, me)),
        })
    };
    // within B: opened
    monitor.send(now, &gate, &cfg, &vote(2));
    assert!(monitor.violations.is_empty(), "{:?}", monitor.violations);
    // a slot beyond the start: future
    monitor.send(now, &gate, &cfg, &vote(40));
    assert_eq!(monitor.violations.len(), 2, "{:?}", monitor.violations);
    // an all-⊥ range over a slot it voted positively in, never declined
    let key = StubPq::default().signer(me);
    let range = RangeVote::sign(SlotRange::from_range(1..3).unwrap(), me, &key);
    monitor.send(
        now,
        &gate,
        &cfg,
        &CadenceMessage::Conductor(ScheduleMessage::RangeVote(range)),
    );
    assert_eq!(monitor.violations.len(), 4, "{:?}", monitor.violations);
    monitor.after(now + cfg.clock_skew * 100, &gate, &cfg);
    assert_eq!(monitor.violations.len(), 5, "{:?}", monitor.violations);
}

// F-schedule-2 (docs/pq-fixed-schedule-findings.md): f + 1 validators
// restarting together leave their passive slots to the other n - f - 1,
// which are no quorum. Safety holds; the cap stalls for good until a
// restart persists what it voted. Pinned so that a fix flips it.
#[test]
fn simultaneous_restart_of_f_plus_one_stalls_without_persistence() {
    let mut params = Params::new(4, 4);
    params.slots = 60;
    let mut scenario = Scenario::new(params.clone());
    for node in [1, 2] {
        let restart = Restart {
            crash_ms: 1_000,
            boot_ms: 1_500,
        };
        scenario.restarts.insert(node, restart);
    }
    let outcome = scenario.run_until_ms(params.deadline_ms(55));
    outcome.assert_safety();
    for node in 0..4 {
        assert_eq!(outcome.log_len(node), 10, "node {node}");
    }
}

// R-4: a message for a slot that starts within the clock skew waits for the
// open, bounded per sender, and is replayed into the instance; a slot that
// cannot open (passive after a boot) keeps nothing, and a node keeping
// messages sends nothing for them
#[test]
fn early_messages_wait_for_the_open_bounded_and_unsent() {
    use monad_mcp_cadence::stub::{Inbound, Runtime as _};
    use monad_pq_chorus::schedule::{FixedScheduleRuntime, Start};

    let params = Params::new(4, 4);
    let skew = params.schedule_config().clock_skew;
    let drive = |rt: &mut FixedScheduleRuntime, until: Timestamp| {
        while let Some(due) = rt.next_due().filter(|due| *due <= until) {
            rt.handle_due(due);
            while rt.poll_msg().is_some() {}
            while rt.poll_output().is_some() {}
        }
    };
    let feed = |rt: &mut FixedScheduleRuntime, now: Timestamp, slot: u64, copies: usize| {
        for _ in 0..copies {
            let vote = positive_vote(slot, 4, NodeId::dummy(1));
            rt.receive(
                now,
                Inbound {
                    sender: NodeId::dummy(1),
                    message: CadenceMessage::Slot(PqSlotMessage {
                        slot: Slot(slot),
                        message: PqMessage::Vote(vote),
                    }),
                },
            );
        }
    };

    // genesis: slot 5 starts in less than the skew
    let mut rt = common::runtime(
        params.schedule_config(),
        params.config.clone(),
        NodeId::dummy(0),
        4,
        common::fixed_schedule(4),
        Start::Genesis,
        Timestamp::from_millis(0),
    );
    let now = params
        .start(5)
        .saturating_sub_delta(skew)
        .checked_add_delta(monad_mcp_common::TimestampDelta::from_millis(10))
        .unwrap();
    drive(&mut rt, now);
    assert!(rt.instance(Slot(5)).is_none());
    feed(&mut rt, now, 5, 100);
    assert_eq!(rt.early_messages(), 64, "bounded per sender");
    assert!(rt.poll_msg().is_none(), "keeping sends nothing");
    // beyond the skew: not kept
    feed(&mut rt, now, 7, 1);
    assert_eq!(rt.early_messages(), 64);
    drive(&mut rt, params.start(5));
    assert!(rt.instance(Slot(5)).is_some());
    assert_eq!(rt.early_messages(), 0, "replayed at the open");

    // a restart: the slots up to boot + skew are passive and keep nothing
    let boot = params.start(5);
    let mut rt = common::runtime(
        params.schedule_config(),
        params.config,
        NodeId::dummy(0),
        4,
        common::fixed_schedule(4),
        Start::Restart { cap: Slot(0), boot },
        boot,
    );
    while rt.poll_msg().is_some() {}
    let passive = rt.gate().first_active() - 1;
    feed(&mut rt, boot, passive, 3);
    assert_eq!(rt.early_messages(), 0);
    assert!(
        std::iter::from_fn(|| rt.poll_msg()).all(
            |out| !matches!(out.message, CadenceMessage::Slot(ref m) if m.slot.get() == passive)
        ),
        "a passive slot sends nothing"
    );
}

// FS-17 / pq-cadence.md D27: with the retransmission backoff, the B slots
// open through a long stall retransmit less, and the heal still recovers:
// the first message that gets through is progress and re-arms every chain
// of the runtime
#[test]
fn a_stall_with_retransmit_backoff_heals_and_sends_less() {
    const B: u64 = 6;
    let per_slot_sends = |backoff_limit_ms: u64| {
        let mut params = Params::new(4, 4);
        params.concurrency = Some(B);
        params.slots = 120;
        params.config.retransmit_backoff_limit =
            monad_mcp_common::TimestampDelta::from_millis(backoff_limit_ms);
        let stall = 1_000..1_000 + 10 * B * params.slot_interval;
        let mut scenario = Scenario::new(params.clone());
        scenario.drop_if = Some(full_stall(stall.clone()));
        let end = params.deadline_ms(110);
        let outcome = scenario.run_until_ms(end);
        outcome.assert_safety();
        let mut sends = 0;
        for node in 0..4 {
            assert!(
                outcome.log_len(node) >= 105,
                "node {node}: {} with backoff limit {backoff_limit_ms} ms",
                outcome.log_len(node)
            );
            sends += outcome
                .log(node)
                .sent_between(stall.clone())
                .filter(|s| matches!(s, Sent::Vote(_) | Sent::PathVote(_) | Sent::Coda(_)))
                .count();
        }
        sends
    };
    // a limit equal to the retransmit interval (Δ): no backoff
    let off = per_slot_sends(50);
    let default = per_slot_sends(100);
    let on = per_slot_sends(1_000);
    eprintln!("per-slot sends during the stall: off {off}, 2Δ {default}, 1 s {on}");
    assert!(default < off, "off {off}, 2Δ {default}");
    assert!(on * 3 < off, "off {off}, on {on}");
}

// design §5 / FS-17: during a stall the B opened slots hold all-⊥ votes,
// which travel in the own range like the declines; only the few slots that
// still carry proposals send per slot. The traffic of a stall is then O(1)
// in B: the same per-slot sends and range messages for B = 6 and B = 24.
#[test]
fn stall_traffic_does_not_grow_with_b() {
    const PROPOSING: u64 = 5;
    let sends = |b: u64| {
        let mut params = Params::new(4, 4);
        params.concurrency = Some(b);
        params.slots = 150;
        let stall = 1_000..1_000 + 100 * params.slot_interval;
        // as the node's planner: proposals stop a few slots into the stall
        let timely = params.timely();
        let first = stall.start / params.slot_interval;
        let silent = first + PROPOSING..stall.end / params.slot_interval;
        let plan_silent = silent.clone();
        let mut scenario = Scenario::new(params.clone());
        scenario.plan = Arc::new(
            move |node, slot, j| match plan_silent.contains(&slot.get()) {
                true => Vec::new(),
                false => timely(node, slot, j),
            },
        );
        scenario.drop_if = Some(full_stall(stall.clone()));
        let end = params.deadline_ms(140);
        let outcome = scenario.run_until_ms(end);
        outcome.assert_safety();
        // the last 4 s of the stall: every opened slot is open and voted
        let window = stall.end - 4_000..stall.end;
        let mut total = BTreeMap::new();
        for node in 0..4 {
            assert!(outcome.log_len(node) >= 130, "node {node}");
            let log = outcome.log(node);
            for (slot, _) in log.opened.iter().filter(|(s, _)| silent.contains(&s.get())) {
                let (_, metablock, _) = &log.finals[slot][0];
                assert!(metablock.as_ref().into_iter().all(|e| *e == Entry::Bot));
            }
            for (kind, n) in count(log.sent_between(window.clone()).cloned()) {
                *total.entry(kind).or_insert(0) += n;
            }
        }
        total
    };
    let small = sends(6);
    let large = sends(24);
    eprintln!("stall sends, 4 nodes, 4 s: B = 6 {small:?}; B = 24 {large:?}");
    let per_slot = |kinds: &BTreeMap<&str, usize>| {
        ["vote", "path-vote", "finalized", "coda"]
            .iter()
            .map(|kind| kinds.get(kind).copied().unwrap_or(0))
            .sum::<usize>()
    };
    // per slot: only the PROPOSING slots that carry proposals, whatever B
    assert_eq!(per_slot(&small), per_slot(&large));
    // ranges: a vote run grown per deadline, retransmitted per Δ, Status
    for kind in ["range-vote", "range-path-vote", "range-finalized", "status"] {
        assert_eq!(small.get(kind), large.get(kind), "{kind}");
    }
    // per node and Δ (50 ms; 80 periods in 4 s): one range vote, a Status
    // every 2Δ, nothing else per range
    let periods = 80 * 4;
    assert!(large.get("range-vote").copied().unwrap_or(0) <= periods);
    assert_eq!(large.get("range-path-vote"), None);
}
