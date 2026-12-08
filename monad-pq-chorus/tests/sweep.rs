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

//! A randomized adversarial sweep of the slot swarm. Per seed: n ∈ {4, 7,
//! 10}, k = min(n, 4) lanes, up to f Byzantine validators that send
//! arbitrary well-formed messages signed with their own keys (votes and
//! path votes with ⊥, own and foreign roots, Finalized, Coda messages, for
//! slots around the current one) in one of three modes; random partitions,
//! directed link cuts and loss before a GST in [1.2 s, 6 s]; clock offsets
//! within ±Δ/2 in half the seeds. Safety (agreement, one Final and halt
//! per slot, halt matching the Final) is checked over the correct nodes.
//! Liveness is reported, not asserted: every slot with deadline at most
//! `end − LIVENESS_BOUND_MS` finalized at every correct node; a missing
//! slot below the node's cap was skipped by a cap jump (known baseline
//! behaviour), one at or above it means the node's finalization stopped.
//! Each anomalous seed prints one line: GAPS (only jump-skipped slots),
//! STUCK (some correct node stopped) or HALTED (every correct node did).
//!
//! `cargo test --release -p monad-pq-chorus --test sweep -- --ignored
//! --nocapture` with `SWEEP_SEEDS=a..b` (default `0..20`); `SWEEP_SEED=s`
//! reruns one seed verbosely; `SWEEP_CAP_ADVANCE=1` lets the Byzantine
//! validators also send `CapAdvance` with random caps (some modestly, some
//! far ahead; bounded so a jump's window loop ends);
//! `SWEEP_ASSERT_LIVENESS=1` fails on stuck nodes.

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

use common::{Outcome, Params, Scenario, Wire};
use monad_mcp_cadence::stub::{
    CadenceMessage, Outbound, Recipients,
    conductor::{CapAdvance, ConductorMessage},
};
use monad_mcp_common::{Slot, Timestamp, stub::NodeId};
use monad_pq_chorus::{
    PqMessage, PqSlotMessage,
    message::{CodaMessage, PathVoteBody, VoteBody},
    sig::{Signed, StubPq},
    types::{CodaValue, Entry, PathEntry, ProposalMap},
};
use monad_sim::ClockDiff;
use rand::{Rng, SeedableRng, seq::SliceRandom};
use rand_chacha::ChaChaRng;

/// A slot counts for liveness when its deadline is at least this long
/// before the end of the run.
const LIVENESS_BOUND_MS: u64 = 1_500;
/// The run ends this long after the GST.
const AFTER_GST_MS: u64 = 3_000;

#[derive(Clone, Debug)]
struct Case {
    seed: u64,
    n: u64,
    k: usize,
    byzantine: BTreeMap<u64, Mode>,
    gst: u64,
    partitions: Vec<(Range<u64>, Vec<u64>)>,
    // (window, from, to): a directed link down
    cuts: Vec<(Range<u64>, u64, u64)>,
    loss_permille: u64,
    clock_offsets: BTreeMap<u64, ClockDiff>,
    cap_advance: bool,
    end: u64,
}

#[derive(Clone, Copy, Debug)]
enum Mode {
    // forwards its correct runtime's messages to a random subset, plus noise
    Noisy,
    // sends nothing but noise
    NoiseOnly,
    // its correct messages to half, mutated versions to the other half
    Equivocator,
}

fn splitmix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

impl Case {
    fn of(seed: u64, cap_advance: bool) -> Self {
        let mut rng = ChaChaRng::seed_from_u64(seed);
        let n = *[4u64, 7, 10].choose(&mut rng).unwrap();
        let f = (n - 1) / 3;
        let k = n.min(4) as usize;
        let gst: u64 = rng.gen_range(1_200..=6_000);
        let mut nodes: Vec<u64> = (0..n).collect();
        nodes.shuffle(&mut rng);
        let nb = rng.gen_range(0..=f) as usize;
        let byzantine = nodes[..nb]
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
        let mut partitions = Vec::new();
        for _ in 0..rng.gen_range(0..=3) {
            let start = rng.gen_range(0..gst);
            let end = (start + rng.gen_range(50..4_000)).min(gst);
            let mut side = nodes.clone();
            side.shuffle(&mut rng);
            side.truncate(rng.gen_range(1..n) as usize);
            partitions.push((start..end, side));
        }
        let mut cuts = Vec::new();
        for _ in 0..rng.gen_range(0..=4) {
            let start = rng.gen_range(0..gst);
            let end = (start + rng.gen_range(50..2_000)).min(gst);
            cuts.push((start..end, rng.gen_range(0..n), rng.gen_range(0..n)));
        }
        let loss_permille = *[0u64, 100, 300, 600].choose(&mut rng).unwrap();
        let mut clock_offsets = BTreeMap::new();
        if rng.gen_bool(0.5) {
            for node in 0..n {
                let ms: i64 = rng.gen_range(-25..=25);
                clock_offsets.insert(node, ClockDiff(i128::from(ms) * 1_000_000));
            }
        }
        Self {
            seed,
            n,
            k,
            byzantine,
            gst,
            partitions,
            cuts,
            loss_permille,
            clock_offsets,
            cap_advance,
            end: gst + AFTER_GST_MS,
        }
    }
}

struct Noise {
    me: NodeId,
    n: u64,
    k: usize,
    mode: Mode,
    cap_advance: bool,
    rng: Mutex<ChaChaRng>,
    params: Params,
}

impl Noise {
    // the slot whose deadline is next at local time `now`
    fn slot_now(&self, now: Timestamp) -> u64 {
        let ms = (now.as_nanos() / 1_000_000) as u64;
        ms.saturating_sub(100) / self.params.slot_interval
    }

    fn entry(&self, rng: &mut ChaChaRng, slot: u64, j: usize) -> Entry {
        match rng.gen_range(0..10) {
            0..=4 => Entry::Bot,
            5..=8 => Entry::Root(common::lane_pid(Slot(slot), j, 0)),
            // a foreign root: no proposer signed it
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
        let nodes = (0..self.n)
            .filter(|_| rng.gen_bool(0.6))
            .map(NodeId::dummy)
            .collect();
        Recipients::Nodes(nodes)
    }

    // a cap modestly ahead (around the lag threshold) or far ahead, bounded
    // so the jump's window-opening loop stays short
    fn cap(&self, rng: &mut ChaChaRng, cur: u64) -> u64 {
        let lag = self.params.lag_threshold;
        match rng.gen_range(0..4) {
            0..=2 => cur + rng.gen_range(1..=3 * lag),
            _ => cur + rng.gen_range(100..=2_000),
        }
    }

    fn random(&self, rng: &mut ChaChaRng, now: Timestamp, near: Option<u64>) -> Outbound<Wire> {
        let cur = self.slot_now(now);
        let slot = match near {
            Some(slot) if rng.gen_bool(0.6) => slot,
            _ => rng.gen_range(cur.saturating_sub(10)..=cur + 2),
        };
        let key = StubPq::default().signer(self.me);
        let slot_message = |message| {
            CadenceMessage::Slot(PqSlotMessage {
                slot: Slot(slot),
                message,
            })
        };
        let kinds = match self.cap_advance {
            true => 12,
            false => 10,
        };
        let message = match rng.gen_range(0..kinds) {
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
            _ => CadenceMessage::Conductor(ConductorMessage::CapAdvance(CapAdvance {
                cap: Slot(self.cap(rng, cur)),
            })),
        };
        Outbound {
            to: self.recipients(rng),
            message,
            qos: Default::default(),
        }
    }

    fn mangle(&self, now: Timestamp, outbound: Outbound<Wire>) -> Vec<Outbound<Wire>> {
        let mut rng = self.rng.lock().unwrap();
        let near = match &outbound.message {
            CadenceMessage::Slot(message) => Some(message.slot.get()),
            CadenceMessage::Conductor(_) => None,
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
                let (some, others): (Vec<NodeId>, Vec<NodeId>) = (0..self.n)
                    .map(NodeId::dummy)
                    .partition(|_| rng.gen_bool(0.5));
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

/// What one correct node missed of the slots that count for liveness.
#[derive(Debug)]
struct Miss {
    node: u64,
    cap: u64,
    // closed by a cap jump without a local Final
    skipped: Vec<u64>,
    // never closed: the node's finalization stopped at its cap
    stuck: Vec<u64>,
}

#[derive(Default)]
struct Verdict {
    safety: Option<String>,
    misses: Vec<Miss>,
    // correct nodes that took a cap jump past an unfinalized slot
    jumped: Vec<u64>,
}

impl Verdict {
    fn stuck(&self) -> bool {
        self.misses.iter().any(|miss| !miss.stuck.is_empty())
    }

    // stuck nodes, out of the correct ones
    fn stuck_nodes(&self) -> usize {
        self.misses
            .iter()
            .filter(|miss| !miss.stuck.is_empty())
            .count()
    }

    fn gaps(&self) -> bool {
        self.misses.iter().any(|miss| !miss.skipped.is_empty())
    }
}

fn scenario(case: &Case) -> Scenario {
    let mut params = Params::new(case.n, case.k);
    params.slots = case.end / params.slot_interval + 5;
    let mut scenario = Scenario::new(params.clone());
    scenario.seed = case.seed;
    scenario.threads = None;
    scenario.partitions = case.partitions.clone();
    scenario.clock_offsets = case.clock_offsets.clone();
    for (node, mode) in &case.byzantine {
        let noise = Arc::new(Noise {
            me: NodeId::dummy(*node),
            n: case.n,
            k: case.k,
            mode: *mode,
            cap_advance: case.cap_advance,
            rng: Mutex::new(ChaChaRng::seed_from_u64(case.seed ^ ((node + 1) * 7919))),
            params: params.clone(),
        });
        scenario.byzantine.insert(
            *node,
            Arc::new(move |_me, now, outbound| noise.mangle(now, outbound)),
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
        splitmix(seed ^ counter.fetch_add(1, Ordering::Relaxed)) % 1_000 < loss
    }));
    scenario
}

fn judge(case: &Case, outcome: &Outcome) -> Verdict {
    let safety = std::panic::catch_unwind(AssertUnwindSafe(|| outcome.assert_safety()))
        .err()
        .map(|e| panic_text(&e));
    // the slots whose deadline is at most end − bound
    let need = (0..)
        .take_while(|slot| {
            outcome.ms(outcome.params.deadline(*slot)) as u64 + LIVENESS_BOUND_MS <= case.end
        })
        .count() as u64;
    let mut misses = Vec::new();
    let mut jumped = Vec::new();
    for node in outcome.correct() {
        let log = outcome.log(node);
        if !log.jumps().is_empty() {
            jumped.push(node);
        }
        let cap = log.cap();
        let (skipped, stuck): (Vec<u64>, Vec<u64>) = (0..need)
            .filter(|slot| !log.finals.contains_key(&Slot(*slot)))
            .partition(|slot| *slot < cap);
        if !skipped.is_empty() || !stuck.is_empty() {
            misses.push(Miss {
                node,
                cap,
                skipped,
                stuck,
            });
        }
    }
    Verdict {
        safety,
        misses,
        jumped,
    }
}

fn run(case: &Case) -> Verdict {
    let verbose = std::env::var("SWEEP_SEED").is_ok();
    let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let outcome = scenario(case).run_until_ms(case.end);
        if verbose {
            for node in outcome.logs.keys() {
                let log = outcome.log(*node);
                let byzantine = outcome.byzantine.contains(node);
                eprintln!(
                    "node {node}{}: finals {} cap {} jumps {:?} evidence {}",
                    if byzantine { " (byzantine)" } else { "" },
                    log.finals.len(),
                    log.cap(),
                    log.jumps()
                        .iter()
                        .map(|(at, from, to)| (outcome.ms(*at), *from, *to))
                        .collect::<Vec<_>>(),
                    log.evidence.len(),
                );
                // around the cap: f = finalized and halted, F = finalized
                // only, . = neither
                let cap = log.cap();
                let around: String = (cap.saturating_sub(5)..cap + 15)
                    .map(|slot| {
                        let slot = Slot(slot);
                        match (
                            log.finals.contains_key(&slot),
                            log.halts.contains_key(&slot),
                        ) {
                            (true, true) => 'f',
                            (true, false) => 'F',
                            (false, _) => '.',
                        }
                    })
                    .collect();
                let caps: Vec<(i64, u64)> = log
                    .caps
                    .iter()
                    .rev()
                    .take(8)
                    .map(|(at, cap)| (outcome.ms(*at), cap.get()))
                    .collect();
                eprintln!(
                    "    slots {}.. {around}; last caps {caps:?}",
                    cap.saturating_sub(5)
                );
            }
        }
        judge(case, &outcome)
    }));
    result.unwrap_or_else(|e| Verdict {
        safety: Some(format!("panic in run: {}", panic_text(&e))),
        ..Verdict::default()
    })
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
    let (a, b) = spec.split_once("..").expect("SWEEP_SEEDS=a..b");
    a.parse().unwrap()..b.parse().unwrap()
}

fn compact(slots: &[u64]) -> String {
    match slots {
        [] => "-".into(),
        [one] => format!("{one}"),
        [first, .., last] => format!("{first}..={last} ({})", slots.len()),
    }
}

/// Runs the seeds; panics on a safety violation (and, with
/// `assert_liveness`, on a stuck node).
fn sweep(seeds: Range<u64>, cap_advance: bool, assert_liveness: bool) {
    let verbose = std::env::var("SWEEP_SEED").is_ok();
    let (mut runs, mut unsafe_runs, mut live, mut gaps, mut stuck) = (0, 0, 0, 0, 0);
    let (mut jumped_runs, mut halted_runs) = (0, 0);
    for seed in seeds {
        let case = Case::of(seed, cap_advance);
        if verbose {
            eprintln!("{case:#?}");
        }
        let verdict = run(&case);
        runs += 1;
        let head = format!(
            "seed={seed} n={} byz={:?} gst={} loss={} clock_offsets={} parts={} cuts={}",
            case.n,
            case.byzantine,
            case.gst,
            case.loss_permille,
            !case.clock_offsets.is_empty(),
            case.partitions.len(),
            case.cuts.len(),
        );
        if let Some(text) = &verdict.safety {
            unsafe_runs += 1;
            eprintln!("SAFETY {head}: {text}");
        }
        if !verdict.jumped.is_empty() {
            jumped_runs += 1;
        }
        let correct = (case.n as usize) - case.byzantine.len();
        if verdict.stuck_nodes() == correct {
            halted_runs += 1;
        }
        match (verdict.stuck(), verdict.gaps()) {
            (true, _) => stuck += 1,
            (false, true) => gaps += 1,
            (false, false) => live += 1,
        }
        if verdict.stuck() || verdict.gaps() {
            let kind = match (verdict.stuck_nodes(), verdict.stuck()) {
                (stuck, _) if stuck == correct => "HALTED",
                (_, true) => "STUCK",
                (_, false) => "GAPS",
            };
            let misses: Vec<String> = verdict
                .misses
                .iter()
                .map(|miss| {
                    format!(
                        "node {} cap {} skipped {} stuck {}",
                        miss.node,
                        miss.cap,
                        compact(&miss.skipped),
                        compact(&miss.stuck)
                    )
                })
                .collect();
            eprintln!("{kind} {head}: {}", misses.join("; "));
        }
    }
    eprintln!(
        "SWEEP cap_advance={cap_advance} runs={runs} unsafe={unsafe_runs} live={live} \
         gaps={gaps} stuck={stuck} (all correct nodes: {halted_runs}) jumped={jumped_runs}"
    );
    assert_eq!(unsafe_runs, 0, "safety violations");
    if assert_liveness {
        assert_eq!(stuck, 0, "stuck nodes");
    }
}

#[test]
#[ignore = "the adversarial sweep; long, run explicitly with --release"]
fn adversarial_sweep() {
    let cap_advance = std::env::var("SWEEP_CAP_ADVANCE").is_ok_and(|v| v == "1");
    let assert_liveness = std::env::var("SWEEP_ASSERT_LIVENESS").is_ok_and(|v| v == "1");
    sweep(seeds(), cap_advance, assert_liveness);
}

#[test]
fn adversarial_sweep_smoke() {
    sweep(0..3, false, false);
}
