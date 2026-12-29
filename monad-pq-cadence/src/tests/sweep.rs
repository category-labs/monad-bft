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

//! A randomized adversarial sweep. Each seed draws a network of 4, 7 or 10
//! validators, some with unequal stakes, a concurrency bound B down to the
//! least the configuration admits, an asynchronous period before GST with
//! random delays, loss, partitions and cut links, Byzantine validators up
//! to f by stake, crashes (some of them torn between two writes) and
//! restarts, clock offsets within the configured skew, proposers that reach
//! only some validators or send invalid roots, and chain certs at random
//! times once they are valid. The monitor checks every call of every correct
//! validator; after GST every slot with its deadline a margin before the end
//! is in the log of every correct validator, and, when B is at least the
//! default and at most f validators are Byzantine, every slot that starts a
//! margin after GST opens at its start.
//!
//! In a run without Byzantine validators the speculation lemma is checked
//! too: no validator speculates on a metablock other than the decided one.
//!
//! One open issue is left out of the liveness and punctuality checks, by its
//! cause and not by its effect: DA persists nothing, so a root whose signed
//! header only validators held that crashed afterwards is never decoded, and
//! a slot that needs it never ends (deviation(F-da-replay)). A run counts as
//! such only if all of this holds. Every correct validator's log ends at the
//! same slot. A crash took the signed header of a root of that slot, and no
//! validator holds it or is about to. Over another run's time after GST no
//! log moves. With what the crashes took of those roots given back to the
//! validators that lost it, and nothing else, every log passes the mark of a
//! live run within that time again. Such a run is counted and printed, its
//! safety is checked to its end as any other's, and
//! `the_da_replay_runs_are_live` holds the seeds found so far to the full
//! check.
//!
//! `fast_adversarial_sweep` runs a few dozen seeds, and
//! `fast_adversarial_sweep_with_rival_roots` as many with proposers that
//! send two rival roots on a lane. The long form, `adversarial_sweep`, runs
//! the seeds `SWEEP_SEEDS=a..b` (default 0..200), or the single seed
//! `SWEEP_SEED=s` with its case printed and the deliveries recorded.
//! `SWEEP_RIVAL_ROOTS=1` adds the rival roots to it, `SWEEP_STRIP=byzantine,restarts,network,proposals,offsets,stakes`
//! removes parts of each case to shrink a failure, and `SWEEP_DUMP=node:slot`
//! prints what a validator saw and did of a slot.

use std::{
    cell::RefCell,
    panic::{AssertUnwindSafe, catch_unwind},
    rc::Rc,
};

use monad_mcp_common::{SlotScoped as _, spec::ProposalHeader as _, stub::KeyPair};
use monad_pq_api::{Entry, Lane, Lanes, Metablock, Slot, SlotLifecycle, Timestamp, TimestampDelta};
use monad_pq_coda::{Choice, CodaMessage, Step};

use super::{
    CertPolicy, DELTA, Ev, GENESIS, INTERVAL, Params, Rewrite, Rng, Root, Sim, Torn, at, deadline,
    header, start_of,
};
use crate::{CadenceConfig, CadenceWireMsg, LaneMessage, PathEntry, SlotRange};

// SWEEP_RIVAL_ROOTS=1: proposers also send two rival roots on a lane
fn rival_roots() -> bool {
    RIVAL_ROOTS.with(|on| on.get()) || std::env::var("SWEEP_RIVAL_ROOTS").is_ok_and(|v| v == "1")
}

thread_local! {
    static RIVAL_ROOTS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    // every stall is an anomaly, whatever its cause
    static STRICT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

// the least B the configuration admits: B·τ ≥ lead + Δ
const MIN_B: u64 = 2;

#[derive(Clone, Copy, Debug)]
enum Mode {
    // its own messages to a random subset, and noise
    Noisy,
    // noise only
    NoiseOnly,
    // its own message to a random half, a conflicting one to the rest
    Equivocator,
    // its own message and a conflicting one to the same validators, in
    // either order: which counts is the first
    TwoFaced,
}

#[derive(Debug)]
struct Restart {
    id: u64,
    // 0: absent from the start
    crash_ms: u64,
    boot_ms: u64,
    torn: Option<Torn>,
}

#[derive(Debug)]
struct Case {
    seed: u64,
    n: u64,
    lanes: u8,
    stakes: Option<Vec<u64>>,
    // None: the default
    b: Option<u64>,
    gst_ms: u64,
    end_ms: u64,
    // candidates in order; taken while the correct stake stays a quorum
    byzantine: Vec<(u64, Mode)>,
    restarts: Vec<Restart>,
    // [from, to) ms, one side
    partitions: Vec<(u64, u64, Vec<u64>)>,
    // [from, to) ms, the link a → b
    cuts: Vec<(u64, u64, u64, u64)>,
    loss_permille: u64,
    max_delay_ms: u64,
    offsets_ms: Vec<i64>,
    cert_period_ms: u64,
    cert_delay_ms: u64,
    // before GST, the chance a node gets a cert when it forms
    cert_permille: u64,
    // (slot, lane, roots: (variant, reach, valid))
    proposals: Vec<(u64, u8, Vec<(u8, Vec<u64>, bool)>)>,
}

impl Case {
    fn of(seed: u64) -> Self {
        let mut rng = Rng::new(seed);
        let n = rng.pick(&[4, 7, 10]);
        let f = (n - 1) / 3;
        let lanes = rng.range(1, 4) as u8;
        let stakes = rng
            .chance(400)
            .then(|| (0..n).map(|_| rng.range(1, 11)).collect());
        let default_b = default_b(n, &stakes);
        let b = match rng.range(0, 5) {
            0 => Some(MIN_B),
            1 => Some(rng.range(MIN_B, 5)),
            2 => Some(rng.range(MIN_B, default_b + 1)),
            3 => Some(default_b + rng.range(0, 6)),
            _ => None,
        };
        let gst_ms = rng.range(1_200, 5_000);
        let mut ids: Vec<u64> = (0..n).collect();
        for i in (1..ids.len()).rev() {
            let j = rng.range(0, i as u64 + 1) as usize;
            ids.swap(i, j);
        }
        let byzantine_count = rng.range(0, f + 2) as usize;
        let modes = [
            Mode::Noisy,
            Mode::NoiseOnly,
            Mode::Equivocator,
            Mode::TwoFaced,
        ];
        let byzantine: Vec<(u64, Mode)> = ids[..byzantine_count.min(ids.len())]
            .iter()
            .map(|id| (*id, rng.pick(&modes)))
            .collect();
        let mut restarts = Vec::new();
        for id in &ids[byzantine_count.min(ids.len())..] {
            if !rng.chance(250) {
                continue;
            }
            let crash_ms = if rng.chance(150) {
                0
            } else {
                rng.range(300, gst_ms.saturating_sub(200).max(301))
            };
            let boot_ms = (crash_ms + rng.range(20, 800)).min(gst_ms - 1);
            let torn = match rng.range(0, 6) {
                0 => Some(Torn::Unwritten),
                1 => Some(Torn::Written),
                2 | 3 => Some(Torn::AllButLast),
                _ => None,
            };
            let torn = torn.filter(|_| crash_ms > 0);
            restarts.push(Restart {
                id: *id,
                crash_ms,
                boot_ms,
                torn,
            });
        }
        let partitions = (0..rng.range(0, 4))
            .map(|_| {
                let from = rng.range(0, gst_ms);
                let to = (from + rng.range(50, 4_000)).min(gst_ms);
                let size = rng.range(1, n);
                let side = ids
                    .iter()
                    .copied()
                    .filter(|_| rng.chance(500))
                    .take(size as usize);
                (from, to, side.collect())
            })
            .collect();
        let cuts = (0..rng.range(0, 5))
            .map(|_| {
                let from = rng.range(0, gst_ms);
                let to = (from + rng.range(50, 2_000)).min(gst_ms);
                (from, to, rng.range(0, n), rng.range(0, n))
            })
            .collect();
        let loss_permille = rng.pick(&[0, 0, 100, 300, 600]);
        let max_delay_ms = rng.pick(&[20, 60, 150, 400]);
        let skew = DELTA.as_nanos() as i64 / 1_000_000;
        let offsets_ms = (0..n)
            .map(|_| {
                if rng.chance(500) {
                    rng.range(0, skew as u64 + 1) as i64 - skew / 2
                } else {
                    0
                }
            })
            .collect();
        let cert_period_ms = rng.range(100, 1_000);
        let cert_delay_ms = rng.range(1, 300);
        let cert_permille = rng.pick(&[0, 200, 600, 1_000]);
        let b_eff = b.unwrap_or(default_b);
        let end_ms = gst_ms + Self::margin_ms(default_b.max(b_eff), cert_period_ms) + 2_500;
        let last_slot = (end_ms - 200) / 100;
        let mut proposals = Vec::new();
        for _ in 0..rng.range(0, 6) {
            let slot = rng.range(1, last_slot);
            let lane = rng.range(0, u64::from(lanes)) as u8;
            let mut roots = Vec::new();
            // two rival roots of an equivocating proposer: on demand, so
            // that a seed draws the same case without them
            let variants = if rival_roots() { rng.range(1, 3) } else { 1 };
            for variant in 0..variants as u8 {
                let reach = ids.iter().copied().filter(|_| rng.chance(600)).collect();
                roots.push((variant, reach, rng.chance(800)));
            }
            proposals.push((slot, lane, roots));
        }
        Self {
            seed,
            n,
            lanes,
            stakes,
            b,
            gst_ms,
            end_ms,
            byzantine,
            restarts,
            partitions,
            cuts,
            loss_permille,
            max_delay_ms,
            offsets_ms,
            cert_period_ms,
            cert_delay_ms,
            cert_permille,
            proposals,
        }
    }

    // after GST: what the backlog takes to clear, with a chain cert
    fn margin_ms(b: u64, cert_period_ms: u64) -> u64 {
        2 * b * 100 + cert_period_ms + 300 + 1_000
    }
}

#[derive(Default, Debug)]
struct Verdict {
    safety: Vec<String>,
    liveness: Vec<String>,
    punctuality: Vec<String>,
    // the run met F-da-replay: the slot and its lost roots
    da_replay: Option<String>,
    // what the run exercised
    stats: Stats,
}

#[derive(Default, Debug, Clone, Copy)]
struct Stats {
    byzantine: u64,
    restarts: u64,
    // the slots checked to open at their start, over the correct validators
    punctual: u64,
    // the slots in the logs of the correct validators at the end
    logged: u64,
    // the slots some correct validator declined
    declined: u64,
}

impl Stats {
    fn add(&mut self, other: Stats) {
        self.byzantine += other.byzantine;
        self.restarts += other.restarts;
        self.punctual += other.punctual;
        self.logged += other.logged;
        self.declined += other.declined;
    }
}

impl Verdict {
    fn clean(&self) -> bool {
        self.safety.is_empty() && self.liveness.is_empty() && self.punctuality.is_empty()
    }
}

fn shuffled_subset(rng: &mut Rng, n: u64, me: u64, permille: u64) -> Vec<u64> {
    (0..n)
        .filter(|to| *to != me && rng.chance(permille))
        .collect()
}

fn random_entry(rng: &mut Rng, slot: u64, lane: u8) -> Entry {
    match rng.range(0, 3) {
        0 => Entry::Excluded,
        1 => Entry::Included(header(slot, lane, 0).pid()),
        _ => Entry::Included(header(slot, lane, 9).pid()),
    }
}

fn random_metablock(rng: &mut Rng, slot: u64, lanes: u8) -> Metablock {
    Lanes::new(usize::from(lanes), |lane| {
        random_entry(rng, slot, usize::from(lane) as u8)
    })
}

fn random_coda_value(rng: &mut Rng, slot: u64, lane: u8) -> Choice<Entry> {
    match random_entry(rng, slot, lane) {
        _ if rng.chance(200) => Choice::Empty,
        entry => Choice::Value(entry),
    }
}

const STEPS: [Step; 5] = [
    Step::Proposal,
    Step::Vote1,
    Step::Vote2,
    Step::Candidate,
    Step::Safe,
];

// one step of a made-up fallback, on some of the lanes
fn random_coda(rng: &mut Rng, slot: u64, lanes: u8) -> CadenceWireMsg {
    let view = rng.range(0, 6);
    let step = rng.pick(&STEPS);
    let mut messages = Vec::new();
    for lane in 0..lanes {
        if rng.chance(700) {
            let value = random_coda_value(rng, slot, lane);
            let message = CodaMessage { step, view, value };
            let lane = Lane::new_unchecked(lane);
            messages.push(LaneMessage { lane, message });
        }
    }
    CadenceWireMsg::Coda {
        slot: Slot(slot),
        messages,
    }
}

fn random_range(rng: &mut Rng, cur: u64, b: u64) -> SlotRange {
    let start = if rng.chance(100) {
        // far beyond the horizon
        match rng.range(0, 3) {
            0 => cur + rng.range(1_000, 1_000_000),
            1 => u64::MAX - rng.range(2, 100),
            _ => cur + rng.range(3, 60),
        }
    } else {
        rng.range(cur.saturating_sub(3 * b + 12), cur + 2)
    };
    let len = match rng.range(0, 3) {
        0 => 1,
        1 => rng.range(1, 7),
        _ => rng.range(1, 41),
    };
    SlotRange::new(start..start.saturating_add(len).max(start + 1)).unwrap()
}

// One message a Byzantine validator makes up, around its current slot
// `cur` or the slot `near` of a message of its own.
fn noise(rng: &mut Rng, me: u64, cur: u64, near: u64, b: u64, lanes: u8) -> Vec<CadenceWireMsg> {
    let slot = if rng.chance(600) {
        near
    } else {
        rng.range(cur.saturating_sub(3 * b + 10), cur + 3)
    };
    let key = KeyPair::dummy(me);
    let vote = |rng: &mut Rng| {
        let entries = if rng.chance(300) {
            Lanes::new(usize::from(lanes), |_| Entry::Excluded)
        } else {
            random_metablock(rng, slot, lanes)
        };
        CadenceWireMsg::signed_vote(Slot(slot), entries, &key)
    };
    match rng.range(0, 10) {
        0 => vec![vote(rng)],
        1 => {
            let entries = Lanes::new(usize::from(lanes), |lane| {
                let entry = random_entry(rng, slot, usize::from(lane) as u8);
                if rng.chance(500) {
                    PathEntry::Fast(entry)
                } else {
                    PathEntry::Fallback(entry)
                }
            });
            vec![CadenceWireMsg::signed_path_vote(Slot(slot), entries, &key)]
        }
        2 => vec![CadenceWireMsg::Finalized {
            slot: Slot(slot),
            metablock: random_metablock(rng, slot, lanes),
        }],
        3 => vec![random_coda(rng, slot, lanes)],
        4 => vec![CadenceWireMsg::signed_range_vote(
            random_range(rng, cur, b),
            &key,
        )],
        5 => vec![CadenceWireMsg::signed_range_path_vote(
            random_range(rng, cur, b),
            &key,
        )],
        6 => vec![CadenceWireMsg::RangeFinalized {
            range: random_range(rng, cur, b),
        }],
        7 => {
            // garbage: signed with another validator's key
            let other = KeyPair::dummy(me + 1 + rng.range(0, 3));
            if rng.chance(500) {
                let range = random_range(rng, cur, b);
                vec![CadenceWireMsg::signed_range_vote(range, &other)]
            } else {
                let entries = random_metablock(rng, slot, lanes);
                vec![CadenceWireMsg::signed_vote(Slot(slot), entries, &other)]
            }
        }
        _ => {
            // a range over a slot and a vote with roots in it, in either order
            let start = slot.saturating_sub(rng.range(0, 4));
            let range = SlotRange::new(start..slot + 1 + rng.range(0, 3)).unwrap();
            let entries = Lanes::new(usize::from(lanes), |lane| {
                Entry::Included(header(slot, usize::from(lane) as u8, 0).pid())
            });
            let mut pair = vec![
                CadenceWireMsg::signed_range_vote(range, &key),
                CadenceWireMsg::signed_vote(Slot(slot), entries, &key),
            ];
            if rng.chance(300) {
                pair.push(CadenceWireMsg::RangeFinalized { range });
                pair.push(CadenceWireMsg::Finalized {
                    slot: Slot(slot),
                    metablock: random_metablock(rng, slot, lanes),
                });
            }
            if rng.chance(500) {
                pair.reverse();
            }
            pair
        }
    }
}

// a message of the same kind and slot that conflicts with the original
fn conflicting(rng: &mut Rng, me: u64, message: &CadenceWireMsg, lanes: u8) -> CadenceWireMsg {
    let key = KeyPair::dummy(me);
    // a range conflicts in any of its slots
    let slot = match message.range() {
        Some((_, range)) => rng.range(range.first().get(), range.last().get() + 1),
        None => message.slot().get(),
    };
    let foreign = Lanes::new(usize::from(lanes), |lane| {
        Entry::Included(header(slot, usize::from(lane) as u8, 9).pid())
    });
    match message {
        CadenceWireMsg::Vote { .. } | CadenceWireMsg::RangeVote { .. } => {
            CadenceWireMsg::signed_vote(Slot(slot), foreign, &key)
        }
        CadenceWireMsg::PathVote { .. } | CadenceWireMsg::RangePathVote { .. } => {
            let entries = Lanes::new(usize::from(lanes), |lane| {
                PathEntry::Fallback(Entry::Included(
                    header(slot, usize::from(lane) as u8, 9).pid(),
                ))
            });
            CadenceWireMsg::signed_path_vote(Slot(slot), entries, &key)
        }
        CadenceWireMsg::Finalized { .. } | CadenceWireMsg::RangeFinalized { .. } => {
            CadenceWireMsg::Finalized {
                slot: Slot(slot),
                metablock: if rng.chance(500) {
                    foreign
                } else {
                    Lanes::new(usize::from(lanes), |_| Entry::Excluded)
                },
            }
        }
        // the same steps, with other values
        CadenceWireMsg::Coda { messages, .. } => {
            let mut forged = Vec::new();
            for LaneMessage { lane, message } in messages {
                let value = random_coda_value(rng, slot, usize::from(*lane) as u8);
                let message = CodaMessage { value, ..*message };
                forged.push(LaneMessage {
                    lane: *lane,
                    message,
                });
            }
            CadenceWireMsg::Coda {
                slot: Slot(slot),
                messages: forged,
            }
        }
    }
}

fn current_slot(now: Timestamp) -> u64 {
    now.as_nanos().saturating_sub(GENESIS.as_nanos()) as u64 / INTERVAL.as_nanos()
}

fn rewrite(rng: Rc<RefCell<Rng>>, mode: Mode, me: u64, n: u64, b: u64, lanes: u8) -> Rewrite {
    Box::new(move |now, message| {
        let rng = &mut *rng.borrow_mut();
        let cur = current_slot(now);
        let mut out = Vec::new();
        match mode {
            Mode::Noisy => {
                out.push((shuffled_subset(rng, n, me, 700), message.clone()));
            }
            Mode::NoiseOnly => {}
            Mode::Equivocator => {
                let half = shuffled_subset(rng, n, me, 500);
                let rest = (0..n)
                    .filter(|to| *to != me && !half.contains(to))
                    .collect();
                out.push((half, message.clone()));
                out.push((rest, conflicting(rng, me, &message, lanes)));
            }
            Mode::TwoFaced => {
                let to = shuffled_subset(rng, n, me, 800);
                let mut pair = vec![
                    (to.clone(), message.clone()),
                    (to, conflicting(rng, me, &message, lanes)),
                ];
                if rng.chance(500) {
                    pair.reverse();
                }
                out.extend(pair);
            }
        }
        for _ in 0..rng.range(0, 3) {
            let to = shuffled_subset(rng, n, me, 600);
            for made_up in noise(rng, me, cur, message.slot().get().min(cur + 2), b, lanes) {
                out.push((to.clone(), made_up));
            }
        }
        out
    })
}

fn run(case: &Case) -> Verdict {
    let mut verdict = Verdict::default();
    let outcome = catch_unwind(AssertUnwindSafe(|| run_case(case, &mut verdict)));
    if let Err(panic) = outcome {
        let what = panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_default();
        verdict.safety.push(format!("panic: {what}"));
    }
    verdict
}

// B of the configuration for the stakes of a case, equal if none
fn default_b(n: u64, stakes: &Option<Vec<u64>>) -> u64 {
    let stakes = stakes.clone().unwrap_or_else(|| vec![1; n as usize]);
    CadenceConfig::default_concurrency(&super::schedule(), DELTA, &stakes).get()
}

fn run_case(case: &Case, verdict: &mut Verdict) {
    let mut params = Params::new(case.n, case.lanes);
    params.concurrency = case.b;
    params.stakes = case.stakes.clone();
    let mut sim = Sim::build(params);
    sim.strict = false;
    sim.record = std::env::var("SWEEP_SEED").is_ok();
    let b = sim.b();
    let default_b = default_b(case.n, &case.stakes);
    let rng = Rc::new(RefCell::new(Rng::new(case.seed ^ 0xA5A5)));
    let gst = at(case.gst_ms);

    // Byzantine validators, while the correct stake stays a quorum
    let mut byzantine = Vec::new();
    for (id, mode) in &case.byzantine {
        let mut faulty: Vec<u64> = byzantine.clone();
        faulty.push(*id);
        let correct: Vec<u64> = (0..case.n).filter(|id| !faulty.contains(id)).collect();
        if !sim.is_quorum(&correct) {
            continue;
        }
        byzantine.push(*id);
        verdict.stats.byzantine += 1;
        sim.byzantine(*id, rewrite(rng.clone(), *mode, *id, case.n, b, case.lanes));
    }
    for (id, offset) in case.offsets_ms.iter().enumerate() {
        sim.set_offset(id as u64, *offset);
    }
    for restart in &case.restarts {
        if restart.crash_ms == 0 {
            sim.absent(restart.id);
        } else if let Some(torn) = restart.torn {
            sim.schedule_at(at(restart.crash_ms), Ev::TornCrash(restart.id, torn));
        } else {
            sim.schedule_at(at(restart.crash_ms), Ev::Crash(restart.id));
        }
        sim.schedule_at(at(restart.boot_ms), Ev::Reboot(restart.id));
    }
    for (slot, lane, roots) in &case.proposals {
        let roots = roots
            .iter()
            .map(|(variant, reach, valid)| Root {
                header: header(*slot, *lane, *variant),
                reach: reach.clone(),
                valid: *valid,
            })
            .collect();
        sim.plan(*slot, *lane, roots);
    }
    {
        let rng = rng.clone();
        let max_delay = case.max_delay_ms;
        sim.delay = Box::new(move |_, _, _, now| {
            let rng = &mut *rng.borrow_mut();
            let millis = if now < gst {
                rng.range(1, max_delay + 1)
            } else {
                rng.range(1, 41)
            };
            TimestampDelta::from_millis(millis)
        });
    }
    {
        let rng = rng.clone();
        let permille = case.cert_permille;
        let delay = case.cert_delay_ms;
        sim.certs = Some(CertPolicy {
            period: TimestampDelta::from_millis(case.cert_period_ms),
            delay: Box::new(move |_, now| {
                let rng = &mut *rng.borrow_mut();
                (now >= gst || rng.chance(permille))
                    .then(|| TimestampDelta::from_millis(rng.range(1, delay + 1)))
            }),
        });
    }

    // the asynchronous period in segments between the network's changes
    let mut breaks: Vec<u64> = vec![case.gst_ms];
    for (from, to, _) in &case.partitions {
        breaks.extend([*from, *to]);
    }
    for (from, to, ..) in &case.cuts {
        breaks.extend([*from, *to]);
    }
    breaks.retain(|t| *t <= case.gst_ms);
    breaks.sort_unstable();
    breaks.dedup();
    sim.start();
    let mut now_ms = 0;
    for next in breaks {
        let sides: Vec<Vec<u64>> = case
            .partitions
            .iter()
            .filter(|(from, to, _)| (*from..*to).contains(&now_ms))
            .map(|(_, _, side)| side.clone())
            .collect();
        let cuts: Vec<(u64, u64)> = case
            .cuts
            .iter()
            .filter(|(from, to, ..)| (*from..*to).contains(&now_ms))
            .map(|(_, _, a, b)| (*a, *b))
            .collect();
        let loss = case.loss_permille;
        let rng = rng.clone();
        sim.drop = Box::new(move |from, to, _| {
            let split = sides
                .iter()
                .any(|side| side.contains(&from) != side.contains(&to));
            split || cuts.contains(&(from, to)) || rng.borrow_mut().chance(loss)
        });
        sim.run_until(at(next));
        now_ms = next;
    }
    sim.drop = Box::new(|_, _, _| false);
    sim.run_until(at(case.end_ms));

    // SWEEP_DUMP=node:slot prints what the node saw and did of the slot
    if let Ok(target) = std::env::var("SWEEP_DUMP")
        && let Some((id, slot)) = target.split_once(':')
    {
        dump(&sim, id.parse().unwrap(), slot.parse().unwrap());
    }
    verdict.stats.restarts = case.restarts.len() as u64;
    for id in (0..case.n).filter(|id| sim.is_correct(*id)) {
        verdict.stats.logged += sim.monitor(id).log_end();
        verdict.stats.declined += sim.nodes[id as usize]
            .cadence
            .as_ref()
            .and_then(crate::Cadence::probe)
            .map_or(0, |probe| probe.declined.len());
    }
    // liveness: every slot with its deadline a margin before the end
    let live_margin = 100 * default_b.max(b) + 1_000;
    let last = (case.end_ms - live_margin).saturating_sub(200) / 100;
    for id in (0..case.n).filter(|id| sim.is_correct(*id)) {
        let log_end = sim.monitor(id).log_end();
        if log_end <= last {
            verdict.liveness.push(format!(
                "node {id}: log ends at {log_end}, slot {last} has its deadline {} ms before the end",
                live_margin
            ));
            if std::env::var("SWEEP_SEED").is_ok() {
                dump(&sim, id, log_end);
            }
        }
    }

    // punctuality: with B at least the default, every slot that starts a
    // margin after GST opens at its start
    let byzantine_count = byzantine.len() as u64;
    if b >= default_b && byzantine_count <= (case.n - 1) / 3 {
        let from = case.gst_ms + Case::margin_ms(b, case.cert_period_ms);
        for id in (0..case.n).filter(|id| sim.is_correct(*id)) {
            let trace = sim.trace(id);
            let mut slot = (from + 100).saturating_sub(200) / 100 + 1;
            while deadline(slot) + TimestampDelta::from_millis(100) < at(case.end_ms) {
                let expected = sim.global(id, start_of(slot));
                let opened = trace.lifecycle.iter().find(|(_, event)| {
                    matches!(event, SlotLifecycle::Opened { slot: s, .. } if *s == Slot(slot))
                });
                match opened {
                    Some((time, _)) if *time == expected => {}
                    other => {
                        verdict.punctuality.push(format!(
                            "node {id}: slot {slot} opened at {:?}, not at its start {expected:?}",
                            other.map(|(time, _)| *time)
                        ));
                        break;
                    }
                }
                verdict.stats.punctual += 1;
                slot += 1;
            }
        }
    }

    // deviation(F-da-replay): a stall by its cause; the header of the module
    // has the conditions
    if !verdict.liveness.is_empty()
        && !STRICT.with(|on| on.get())
        && let Some(known) = da_replay(&mut sim, case, live_margin)
    {
        if std::env::var("SWEEP_SEED").is_ok() {
            eprintln!("{known}: {:#?}", (&verdict.liveness, &verdict.punctuality));
        }
        verdict.liveness.clear();
        verdict.punctuality.clear();
        verdict.da_replay = Some(known);
    }

    // safety, to the end of what ran
    verdict.safety.extend(sim.violations.iter().cloned());
    if let Err(panic) = catch_unwind(AssertUnwindSafe(|| sim.check_invariants())) {
        let what = panic.downcast_ref::<String>().cloned().unwrap_or_default();
        verdict.safety.push(what);
    }
}

// Whether the stall of a run is F-da-replay and nothing else; then the slot
// and the roots. The run goes on for twice its time after GST: once as it
// is, where no log may move, and once with the lost roots given back, where
// every log must pass the mark of a live run.
fn da_replay(sim: &mut Sim, case: &Case, live_margin: u64) -> Option<String> {
    let correct: Vec<u64> = (0..case.n).filter(|id| sim.is_correct(*id)).collect();
    let ends = |sim: &Sim| -> Vec<u64> {
        let ends = correct.iter().map(|id| sim.monitor(*id).log_end());
        ends.collect()
    };
    let stuck = ends(sim);
    let slot = stuck[0];
    let roots = sim.roots_lost_for_good(Slot(slot));
    if roots.is_empty() || stuck.iter().any(|end| *end != slot) {
        return None;
    }
    let span = case.end_ms - case.gst_ms;
    sim.run_until(at(case.end_ms + span));
    if ends(sim) != stuck || sim.roots_lost_for_good(Slot(slot)) != roots {
        return None;
    }
    sim.restore_da(&roots);
    let end_ms = case.end_ms + 2 * span;
    sim.run_until(at(end_ms));
    let last = (end_ms - live_margin).saturating_sub(200) / 100;
    let is_live = ends(sim).iter().all(|end| *end > last);
    let pids: Vec<_> = roots.iter().map(|root| (root.lane, root.pid)).collect();
    is_live.then(|| format!("F-da-replay: slot {slot}, the roots {pids:?}"))
}

// what a node saw and did of one slot, for a seed run alone
fn dump(sim: &Sim, id: u64, slot: u64) {
    let trace = sim.trace(id);
    eprintln!("node {id}, slot {slot}:");
    for (time, event) in &trace.lifecycle {
        let of_slot = match event {
            SlotLifecycle::Opened { slot: s, .. } | SlotLifecycle::Completed { slot: s } => {
                s.get() == slot
            }
            SlotLifecycle::CapAgreed { .. } => true,
            _ => false,
        };
        if of_slot {
            eprintln!("  {time:?} {event:?}");
        }
    }
    for (time, message) in &trace.sent {
        if message.slot().get() == slot {
            eprintln!("  {time:?} sent {message:?}");
        }
    }
    for (time, from, message) in &trace.received {
        let covers = match message.range() {
            Some((_, range)) => range.as_range().contains(&slot),
            None => message.slot().get() == slot,
        };
        if covers {
            eprintln!("  {time:?} from {from} {message:?}");
        }
    }
    for (s, command) in &trace.da {
        if s.get() == slot {
            eprintln!("  da {command:?}");
        }
    }
    if let Some(cadence) = sim.nodes[id as usize].cadence.as_ref() {
        eprintln!("  {:?}", cadence.probe());
    }
}

fn sweep(seeds: std::ops::Range<u64>, verbose: bool) -> (u64, Vec<(u64, Verdict)>) {
    let mut runs = 0;
    let mut stats = Stats::default();
    let mut anomalies = Vec::new();
    let mut known = Vec::new();
    for seed in seeds {
        let mut case = Case::of(seed);
        // to shrink a failing case: SWEEP_STRIP=byzantine,restarts,network,proposals,offsets,stakes
        let strip = std::env::var("SWEEP_STRIP").unwrap_or_default();
        for part in strip.split(',') {
            match part {
                "byzantine" => case.byzantine.clear(),
                "restarts" => case.restarts.clear(),
                "network" => {
                    case.partitions.clear();
                    case.cuts.clear();
                    case.loss_permille = 0;
                }
                "proposals" => case.proposals.clear(),
                "offsets" => case.offsets_ms.iter_mut().for_each(|o| *o = 0),
                "stakes" => case.stakes = None,
                _ => {}
            }
        }
        if verbose {
            eprintln!("{case:#?}");
        }
        let verdict = run(&case);
        runs += 1;
        stats.add(verdict.stats);
        if let Some(met) = &verdict.da_replay {
            eprintln!("SWEEP seed {seed} met {met}");
            known.push(seed);
        }
        if !verdict.clean() {
            eprintln!(
                "SWEEP seed {seed} n {} B {:?} gst {}: {verdict:#?}",
                case.n, case.b, case.gst_ms
            );
            anomalies.push((seed, verdict));
        }
    }
    eprintln!("SWEEP exercised {stats:?}");
    eprintln!("SWEEP {} met F-da-replay {known:?}", known.len());
    (runs, anomalies)
}

#[test]
fn fast_adversarial_sweep() {
    let (runs, anomalies) = sweep(0..24, false);
    assert!(
        anomalies.is_empty(),
        "{} of {runs} seeds: {anomalies:#?}",
        anomalies.len()
    );
}

#[test]
#[ignore = "the long form of the adversarial sweep; SWEEP_SEEDS=a..b or SWEEP_SEED=s"]
fn adversarial_sweep() {
    let (seeds, verbose) = match std::env::var("SWEEP_SEED") {
        Ok(seed) => {
            let seed: u64 = seed.parse().expect("SWEEP_SEED=s");
            (seed..seed + 1, true)
        }
        Err(_) => {
            let seeds = std::env::var("SWEEP_SEEDS").unwrap_or_else(|_| "0..200".to_owned());
            let (a, b) = seeds.split_once("..").expect("SWEEP_SEEDS=a..b");
            (a.parse().unwrap()..b.parse().unwrap(), false)
        }
    };
    let (runs, anomalies) = sweep(seeds, verbose);
    eprintln!("SWEEP runs={runs} anomalies={}", anomalies.len());
    assert!(
        anomalies.is_empty(),
        "anomalies at seeds {:?}",
        anomalies.iter().map(|(seed, _)| seed).collect::<Vec<_>>()
    );
}

// Seeds in which a crash takes the only signed headers of a root that a slot
// needs. A seed means something for one version of `Case::of` and of the
// rules only: a change there voids the list.
const DA_REPLAY_SEEDS: [u64; 1] = [1190];

#[test]
#[ignore = "F-da-replay: DA persists nothing, so a root whose signed header only restarted validators held is never decoded and its slot never ends"]
fn the_da_replay_runs_are_live() {
    STRICT.with(|on| on.set(true));
    let mut failed = Vec::new();
    for seed in DA_REPLAY_SEEDS {
        let (_, anomalies) = sweep(seed..seed + 1, false);
        failed.extend(anomalies.into_iter().map(|(seed, _)| seed));
    }
    assert!(failed.is_empty(), "anomalies at seeds {failed:?}");
}

// Rival roots of an equivocating proposer, each reaching more than f
// validators: every root with f+1 votes is pinned, so a validator that
// voted for one decodes the other, which the rest path-vote fast, and
// accepts their entries. With one DA pin per lane the slot stalled (seeds
// 13, 34 and 39 among these).
#[test]
fn fast_adversarial_sweep_with_rival_roots() {
    RIVAL_ROOTS.with(|on| on.set(true));
    let (runs, anomalies) = sweep(0..48, false);
    assert!(
        anomalies.is_empty(),
        "{} of {runs} seeds: {anomalies:#?}",
        anomalies.len()
    );
}
