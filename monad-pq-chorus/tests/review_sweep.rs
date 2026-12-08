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

//! The review's randomized adversarial sweep (`docs/pq-fixed-schedule-review.md`):
//! per seed, n ∈ {4, 7, 10}, a small B, up to f Byzantine validators that
//! send arbitrary well-formed messages under their own keys (per-slot votes,
//! path votes, Finalized, Coda, ranges, Status; equivocating by recipient),
//! random partitions, asymmetric link cuts and loss before a GST, and random
//! restarts of correct validators before the GST. Every correct node runs
//! under the invariant monitor; agreement is checked across nodes and
//! incarnations. Liveness (every slot with `D_s ≤ end − Λ` in every correct
//! log) is checked when at most f validators are Byzantine or restarted.
//!
//! `cargo test -p monad-pq-chorus --test review_sweep -- --ignored --nocapture`
//! with `SWEEP_SEEDS=a..b` (default `0..20`); `SWEEP_SEED=s` reruns one seed
//! verbosely; `SWEEP_ODD_N=1` adds n ∈ {5, 6, 8, 9}.

mod common;

use std::{
    collections::BTreeMap,
    ops::Range,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use common::{Params, Restart, Scenario, Wire};
use monad_mcp_cadence::stub::{CadenceMessage, Outbound, Recipients};
use monad_mcp_common::{Slot, Timestamp, stub::NodeId};
use monad_pq_chorus::{
    PqMessage, PqSlotMessage,
    message::{CodaMessage, PathVoteBody, VoteBody},
    schedule::{RangePathVote, RangeVote, ScheduleMessage, SlotRange},
    sig::{Signed, StubPq},
    types::{CodaValue, Entry, PathEntry, ProposalMap},
};
use monad_sim::ClockDiff;
use rand::{Rng, SeedableRng, seq::SliceRandom};
use rand_chacha::ChaChaRng;

#[derive(Clone, Debug)]
struct Case {
    seed: u64,
    n: u64,
    k: usize,
    b: u64,
    byzantine: BTreeMap<u64, Mode>,
    restarts: BTreeMap<u64, (u64, u64)>,
    gst: u64,
    partitions: Vec<(Range<u64>, Vec<u64>)>,
    // (window, from, to): a directed link down
    cuts: Vec<(Range<u64>, u64, u64)>,
    loss_permille: u64,
    // per-node clock offsets (ms), pairwise within the configured skew
    clock_offsets_ms: BTreeMap<u64, i64>,
    end: u64,
}

#[derive(Clone, Copy, Debug)]
enum Mode {
    // forwards its correct runtime's messages to a random subset, plus noise
    Noisy,
    // sends nothing but noise
    NoiseOnly,
    // its correct messages to some, mutated versions to the others
    Equivocator,
}

fn splitmix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

impl Case {
    fn of(seed: u64) -> Self {
        let mut rng = ChaChaRng::seed_from_u64(seed);
        // SWEEP_ODD_N: also n ≠ 3f + 1
        let sizes: &[u64] = match std::env::var("SWEEP_ODD_N").is_ok() {
            true => &[4, 5, 6, 7, 8, 9, 10],
            false => &[4, 7, 10],
        };
        let n = *sizes.choose(&mut rng).unwrap();
        let f = (n - 1) / 3;
        let k = n.min(4) as usize;
        let b = rng.gen_range(1..=4);
        let gst: u64 = rng.gen_range(1_200..6_000);
        let mut nodes: Vec<u64> = (0..n).collect();
        nodes.shuffle(&mut rng);
        let nb = rng.gen_range(0..=f) as usize;
        let byzantine: BTreeMap<u64, Mode> = nodes[..nb]
            .iter()
            .map(|node| {
                let mode = match rng.gen_range(0..3) {
                    0 => Mode::Noisy,
                    1 => Mode::NoiseOnly,
                    _ => Mode::Equivocator,
                };
                (*node, mode)
            })
            .collect();
        // mostly within f together with the Byzantine; sometimes beyond
        // (safety only)
        let budget = match rng.gen_bool(0.8) {
            true => f as usize - nb,
            false => f as usize,
        };
        let nr = rng.gen_range(0..=budget);
        let mut restarts = BTreeMap::new();
        for node in &nodes[nb..nb + nr] {
            let crash = rng.gen_range(300..gst.saturating_sub(200).max(301));
            let boot = crash + rng.gen_range(20..800);
            restarts.insert(*node, (crash, boot.min(gst)));
        }
        let mut partitions = Vec::new();
        for _ in 0..rng.gen_range(0..=3) {
            let start = rng.gen_range(0..gst);
            let end = (start + rng.gen_range(50..4_000)).min(gst);
            let size = rng.gen_range(1..n);
            let mut side = nodes.clone();
            side.shuffle(&mut rng);
            side.truncate(size as usize);
            partitions.push((start..end, side));
        }
        let mut cuts = Vec::new();
        for _ in 0..rng.gen_range(0..=4) {
            let start = rng.gen_range(0..gst);
            let end = (start + rng.gen_range(50..2_000)).min(gst);
            let from = rng.gen_range(0..n);
            let to = rng.gen_range(0..n);
            cuts.push((start..end, from, to));
        }
        let loss_permille = *[0u64, 0, 100, 300, 600].choose(&mut rng).unwrap();
        let mut clock_offsets_ms = BTreeMap::new();
        if rng.gen_bool(0.5) {
            for node in 0..n {
                clock_offsets_ms.insert(node, rng.gen_range(-25..=25));
            }
        }
        let lambda = (9 * f + 23) * 50;
        let end = gst + lambda + 2_500;
        Self {
            seed,
            n,
            k,
            b,
            byzantine,
            restarts,
            gst,
            partitions,
            cuts,
            loss_permille,
            clock_offsets_ms,
            end,
        }
    }

    fn f(&self) -> u64 {
        (self.n - 1) / 3
    }

    fn live(&self) -> bool {
        (self.byzantine.len() + self.restarts.len()) as u64 <= self.f()
    }
}

struct Noise {
    me: NodeId,
    n: u64,
    k: usize,
    b: u64,
    mode: Mode,
    rng: Mutex<ChaChaRng>,
    params: Params,
}

impl Noise {
    fn slot_now(&self, now: Timestamp) -> u64 {
        let ms = (now.as_nanos() / 1_000_000) as u64;
        ms.saturating_sub(100) / self.params.slot_interval
    }

    fn entry(&self, rng: &mut ChaChaRng, slot: u64, j: usize) -> Entry {
        match rng.gen_range(0..10) {
            0..=4 => Entry::Bot,
            5..=8 => Entry::Root(common::lane_pid(Slot(slot), j, 0)),
            _ => Entry::Root(common::lane_pid(Slot(slot), j, 1)),
        }
    }

    fn metablock(&self, rng: &mut ChaChaRng, slot: u64) -> ProposalMap<Entry> {
        let all_bot = rng.gen_bool(0.3);
        let entries: Vec<Entry> = (0..self.k)
            .map(|j| match all_bot {
                true => Entry::Bot,
                false => self.entry(rng, slot, j),
            })
            .collect();
        ProposalMap::new(self.k, |j| entries[j])
    }

    fn coda_value(&self, rng: &mut ChaChaRng, slot: u64, j: usize) -> CodaValue<Entry> {
        match rng.gen_range(0..4) {
            0 => CodaValue::Empty,
            _ => CodaValue::Value(self.entry(rng, slot, j)),
        }
    }

    fn coda_metablock(&self, rng: &mut ChaChaRng, slot: u64) -> ProposalMap<CodaValue<Entry>> {
        let values: Vec<CodaValue<Entry>> =
            (0..self.k).map(|j| self.coda_value(rng, slot, j)).collect();
        ProposalMap::new(self.k, |j| values[j])
    }

    fn recipients(&self, rng: &mut ChaChaRng) -> Recipients {
        let nodes: Vec<NodeId> = (0..self.n)
            .filter(|_| rng.gen_bool(0.6))
            .map(NodeId::dummy)
            .collect();
        Recipients::Nodes(nodes)
    }

    fn range(&self, rng: &mut ChaChaRng, cur: u64) -> SlotRange {
        let low = cur.saturating_sub(3 * self.b + 12);
        let from = rng.gen_range(low..=cur + 1);
        let len = match rng.gen_range(0..3) {
            0 => 1,
            1 => rng.gen_range(1..6),
            _ => rng.gen_range(1..40),
        };
        SlotRange::from_range(from..from + len).unwrap()
    }

    fn random(&self, rng: &mut ChaChaRng, now: Timestamp, near: Option<u64>) -> Outbound<Wire> {
        let cur = self.slot_now(now);
        let slot = match near {
            Some(slot) if rng.gen_bool(0.6) => slot,
            _ => {
                let low = cur.saturating_sub(3 * self.b + 10);
                rng.gen_range(low..=cur + 2)
            }
        };
        let key = StubPq::default().signer(self.me);
        let slot_message = |message| {
            CadenceMessage::Slot(PqSlotMessage {
                slot: Slot(slot),
                message,
            })
        };
        let message = match rng.gen_range(0..16) {
            0..=2 => {
                let entries = self.metablock(rng, slot);
                let vote = Signed::sign(Slot(slot), self.me, VoteBody { entries }, &key);
                slot_message(PqMessage::Vote(vote))
            }
            3..=5 => {
                let fast = rng.gen_bool(0.6);
                let values: Vec<PathEntry> = (0..self.k)
                    .map(|j| {
                        let value = match rng.gen_bool(0.5) {
                            true => Entry::Bot,
                            false => self.entry(rng, slot, j),
                        };
                        match fast || rng.gen_bool(0.3) {
                            true => PathEntry::Fast(value),
                            false => PathEntry::Fallback(value),
                        }
                    })
                    .collect();
                let entries = ProposalMap::new(self.k, |j| values[j]);
                let path_vote = Signed::sign(Slot(slot), self.me, PathVoteBody { entries }, &key);
                slot_message(PqMessage::PathVote(path_vote))
            }
            6..=7 => slot_message(PqMessage::Finalized(self.metablock(rng, slot))),
            8..=9 => {
                let view = rng.gen_range(1..5);
                let coda = match rng.gen_range(0..4) {
                    0 => CodaMessage::Prepare {
                        view,
                        x: self.coda_metablock(rng, slot),
                    },
                    1 => CodaMessage::Vote1 {
                        view,
                        x: self.coda_metablock(rng, slot),
                    },
                    2 => CodaMessage::Vote2 {
                        view,
                        lock: rng.gen_bool(0.5).then(|| self.coda_metablock(rng, slot)),
                        guard: self.coda_metablock(rng, slot),
                    },
                    _ => {
                        let j = rng.gen_range(0..self.k);
                        CodaMessage::Echo {
                            view,
                            j: j as u16,
                            v: self.coda_value(rng, slot, j),
                        }
                    }
                };
                slot_message(PqMessage::Coda(coda))
            }
            10..=11 => {
                let range = self.range(rng, cur);
                CadenceMessage::Conductor(ScheduleMessage::RangeVote(RangeVote::sign(
                    range, self.me, &key,
                )))
            }
            12 => {
                let range = self.range(rng, cur);
                CadenceMessage::Conductor(ScheduleMessage::RangePathVote(RangePathVote::sign(
                    range, self.me, &key,
                )))
            }
            13..=14 => {
                CadenceMessage::Conductor(ScheduleMessage::RangeFinalized(self.range(rng, cur)))
            }
            _ => CadenceMessage::Conductor(ScheduleMessage::Status {
                cap: Slot(rng.gen_range(0..=cur + 3)),
            }),
        };
        Outbound {
            to: self.recipients(rng),
            message,
            qos: Default::default(),
        }
    }

    fn rewrite(&self, now: Timestamp, outbound: Outbound<Wire>) -> Vec<Outbound<Wire>> {
        let mut rng = self.rng.lock().unwrap();
        let near = match &outbound.message {
            CadenceMessage::Slot(message) => Some(message.slot.get()),
            _ => None,
        };
        let mut out = Vec::new();
        match self.mode {
            Mode::Noisy => {
                if rng.gen_bool(0.7) {
                    out.push(Outbound {
                        to: self.recipients(&mut rng),
                        ..outbound
                    });
                }
            }
            Mode::NoiseOnly => {}
            Mode::Equivocator => {
                let mut some = Vec::new();
                let mut others = Vec::new();
                for node in (0..self.n).map(NodeId::dummy) {
                    match rng.gen_bool(0.5) {
                        true => some.push(node),
                        false => others.push(node),
                    };
                }
                let mutated = self.random(&mut rng, now, near);
                out.push(Outbound {
                    to: Recipients::Nodes(some),
                    ..outbound
                });
                out.push(Outbound {
                    to: Recipients::Nodes(others),
                    ..mutated
                });
            }
        }
        for _ in 0..rng.gen_range(0..=2) {
            out.push(self.random(&mut rng, now, near));
        }
        out
    }
}

struct Verdict {
    safety: Option<String>,
    liveness: Option<String>,
}

fn run(case: &Case) -> Verdict {
    let mut params = Params::new(case.n, case.k);
    params.concurrency = Some(case.b);
    params.slots = case.end / params.slot_interval + 5;
    let mut scenario = Scenario::new(params.clone());
    scenario.seed = case.seed;
    scenario.threads = None;
    scenario.partitions = case.partitions.clone();
    scenario.clock_offsets = case
        .clock_offsets_ms
        .iter()
        .map(|(&node, &ms)| (node, ClockDiff(i128::from(ms) * 1_000_000)))
        .collect();
    for (node, mode) in &case.byzantine {
        let noise = Arc::new(Noise {
            me: NodeId::dummy(*node),
            n: case.n,
            k: case.k,
            b: case.b,
            mode: *mode,
            rng: Mutex::new(ChaChaRng::seed_from_u64(case.seed ^ ((node + 1) * 7919))),
            params: params.clone(),
        });
        scenario.faulty.insert(
            *node,
            Arc::new(move |_me, now, outbound| noise.rewrite(now, outbound)),
        );
    }
    for (node, (crash, boot)) in &case.restarts {
        scenario.restarts.insert(
            *node,
            Restart {
                crash_ms: *crash,
                boot_ms: *boot,
            },
        );
    }
    let gst = case.gst;
    let cuts = case.cuts.clone();
    let loss = case.loss_permille;
    let seed = case.seed;
    let counter = Arc::new(AtomicU64::new(0));
    scenario.drop_if = Some(Arc::new(move |link, _| {
        let now = (link.now.0 / 1_000_000) as u64;
        if now >= gst {
            return false;
        }
        let (from, to) = (u64::from(link.from), u64::from(link.to));
        if cuts
            .iter()
            .any(|(window, f, t)| window.contains(&now) && *f == from && *t == to)
        {
            return true;
        }
        let draw = splitmix(seed ^ counter.fetch_add(1, Ordering::Relaxed)) % 1_000;
        draw < loss
    }));
    let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let outcome = scenario.run_until_ms(case.end);
        if std::env::var("SWEEP_SEED").is_ok() {
            for node in outcome.logs.keys() {
                let log = outcome.log(*node);
                eprintln!(
                    "node {node}: log {} cap {} declined {} materialized {} evidence {} sent {} coda-slots {} viol {:?}",
                    log.appended.len(),
                    log.cap(),
                    log.declined.len(),
                    log.materialized.len(),
                    log.evidence.len(),
                    log.sent.len(),
                    log.coda_slots().len(),
                    &log.monitor.violations[..log.monitor.violations.len().min(3)]
                );
            }
        }
        let safety = std::panic::catch_unwind(AssertUnwindSafe(|| outcome.assert_safety()))
            .err()
            .map(|e| panic_text(&e));
        let liveness = match case.live() {
            false => None,
            true => {
                let lambda = (9 * case.f() + 23) * 50;
                let need = params
                    .schedule_config()
                    .schedule
                    .first_deadline_after(Timestamp::from_millis(case.end - lambda));
                let short: Vec<(u64, u64)> = outcome
                    .correct()
                    .map(|node| (node, outcome.log_len(node)))
                    .filter(|(_, len)| *len < need)
                    .collect();
                (!short.is_empty()).then(|| format!("need {need}, logs {short:?}"))
            }
        };
        (safety, liveness)
    }));
    match result {
        Ok((safety, liveness)) => Verdict { safety, liveness },
        Err(e) => Verdict {
            safety: Some(format!("panic in run: {}", panic_text(&e))),
            liveness: None,
        },
    }
}

fn panic_text(e: &Box<dyn std::any::Any + Send>) -> String {
    let text = e
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_else(|| "?".into());
    text.chars().take(1_500).collect()
}

fn seeds() -> Range<u64> {
    if let Ok(one) = std::env::var("SWEEP_SEED") {
        let s: u64 = one.parse().unwrap();
        return s..s + 1;
    }
    let spec = std::env::var("SWEEP_SEEDS").unwrap_or_else(|_| "0..20".into());
    let (a, b) = spec.split_once("..").expect("a..b");
    a.parse().unwrap()..b.parse().unwrap()
}

#[test]
#[ignore = "the review's adversarial sweep; long"]
fn adversarial_sweep() {
    let verbose = std::env::var("SWEEP_SEED").is_ok();
    let mut bad = 0;
    let mut runs = 0;
    for seed in seeds() {
        let case = Case::of(seed);
        if verbose {
            eprintln!("{case:#?}");
        }
        let verdict = run(&case);
        runs += 1;
        if let Some(text) = &verdict.safety {
            bad += 1;
            eprintln!(
                "SAFETY seed={seed} n={} b={} byz={:?} restarts={:?} gst={}: {text}",
                case.n, case.b, case.byzantine, case.restarts, case.gst
            );
        }
        if let Some(text) = &verdict.liveness {
            bad += 1;
            eprintln!(
                "LIVENESS seed={seed} n={} b={} byz={:?} restarts={:?} gst={} loss={}: {text}",
                case.n, case.b, case.byzantine, case.restarts, case.gst, case.loss_permille
            );
        }
    }
    eprintln!("SWEEP runs={runs} anomalies={bad}");
}

// three seeds by default (as the baseline sweep's smoke test, which this
// sweep replaces): no safety or liveness anomaly
#[test]
fn adversarial_sweep_smoke() {
    for seed in 0..3 {
        let case = Case::of(seed);
        let verdict = run(&case);
        assert!(
            verdict.safety.is_none(),
            "seed {seed}: {:?}",
            verdict.safety
        );
        assert!(
            verdict.liveness.is_none(),
            "seed {seed}: {:?}",
            verdict.liveness
        );
    }
}
