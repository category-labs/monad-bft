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

//! The scenarios S1, S3..S9 (README.md), all on the network EVAL_NETWORK
//! selects (the global WAN by default). Each test runs its scenario once
//! per seed and asserts agreement only; everything else is measured.

use monad_mcp_common::{Timestamp, TimestampDelta};
use monad_pq_node::config::SignatureKind;

use crate::{
    params::Params,
    run::{Scenario, run_all},
};

// a fault starts at this slot's deadline, after the start-up
const FAULT_FROM: u64 = 50;

fn each_seed(params: &Params, build: impl Fn(u64) -> Vec<Scenario>) -> Vec<Scenario> {
    params.seeds.iter().flat_map(|&seed| build(seed)).collect()
}

#[test]
fn s1_steady() {
    let params = Params::from_env();
    let scenarios = each_seed(&params, |seed| {
        vec![Scenario::new("S1-steady", "", &params, seed)]
    });
    run_all(scenarios, &params);
}

#[test]
fn s3_loss() {
    let params = Params::from_env();
    let scenarios = each_seed(&params, |seed| {
        params
            .losses
            .iter()
            .map(|&percent| {
                // loss1, loss10, loss0.1
                let variant = format!("loss{percent}");
                let mut scenario = Scenario::new("S3-loss", variant, &params, seed);
                scenario.loss = percent / 100.0;
                scenario
            })
            .collect()
    });
    run_all(scenarios, &params);
}

// a heal or boot at `slot`'s deadline, EVAL_HEAL_OFFSET_MS later (off the
// slot grid); the variant names a non-zero offset
fn heal_time(scenario: &Scenario, params: &Params, slot: u64) -> Timestamp {
    scenario
        .deadline(slot)
        .checked_add_delta(TimestampDelta::from_millis(params.heal_offset_ms))
        .expect("in range")
}

fn offset_variant(params: &Params, variant: String) -> String {
    match params.heal_offset_ms {
        0 => variant,
        ms => format!("{variant}+{ms}ms"),
    }
}

// for `k` slots the validators are split in two halves, neither with a
// quorum (Scenario::halves: by geography unless EVAL_SPLIT=index)
fn stall(params: &Params, seed: u64, k: u64) -> Scenario {
    let variant = offset_variant(params, format!("K{k}"));
    split(Scenario::new("S4-stall", variant, params, seed), params, k)
}

fn split(mut scenario: Scenario, params: &Params, k: u64) -> Scenario {
    let n = scenario.n;
    let (from, to) = (
        scenario.deadline(FAULT_FROM),
        heal_time(&scenario, params, FAULT_FROM + k),
    );
    let halves = scenario.halves();
    assert!(
        halves
            .iter()
            .all(|half| half.len() as u64 <= 2 * scenario.f())
            || n < 4
    );
    scenario.partitions = vec![(from..to, halves.to_vec())];
    scenario.heal_at = Some(to);
    scenario.slots = FAULT_FROM + k + params.post_slots;
    scenario
}

// f validators are cut off for `k` slots (Scenario::remote: the most
// remote regions first unless EVAL_SPLIT=index), or with EVAL_CUTOFF the
// largest operator's keys or whole regions
fn minority(params: &Params, seed: u64, k: u64) -> Scenario {
    let variant = offset_variant(params, format!("K{k}{}", params.cutoff.suffix()));
    let mut scenario = Scenario::new("S5-minority", variant, params, seed);
    let (n, f) = (scenario.n, scenario.f());
    let (from, to) = (
        scenario.deadline(FAULT_FROM),
        heal_time(&scenario, params, FAULT_FROM + k),
    );
    let cut = scenario.cut(f);
    let rest = (0..n).filter(|id| !cut.contains(id)).collect();
    scenario.partitions = vec![(from..to, vec![rest, cut])];
    scenario.heal_at = Some(to);
    scenario.slots = FAULT_FROM + k + params.post_slots;
    scenario
}

#[test]
fn s4_stall() {
    let params = Params::from_env();
    let scenarios = each_seed(&params, |seed| {
        params
            .stall_k
            .iter()
            .map(|&k| stall(&params, seed, k))
            .collect()
    });
    run_all(scenarios, &params);
}

#[test]
#[ignore = "heavy: K = 2000 (EVAL_HEAVY_STALL_K)"]
fn s4_stall_heavy() {
    let params = Params::from_env();
    let scenarios = each_seed(&params, |seed| {
        params
            .heavy_stall_k
            .iter()
            .map(|&k| stall(&params, seed, k))
            .collect()
    });
    run_all(scenarios, &params);
}

#[test]
fn s5_minority() {
    let params = Params::from_env();
    let scenarios = each_seed(&params, |seed| {
        params
            .stall_k
            .iter()
            .map(|&k| minority(&params, seed, k))
            .collect()
    });
    run_all(scenarios, &params);
}

#[test]
#[ignore = "heavy: K = 2000 (EVAL_HEAVY_STALL_K)"]
fn s5_minority_heavy() {
    let params = Params::from_env();
    let scenarios = each_seed(&params, |seed| {
        params
            .heavy_stall_k
            .iter()
            .map(|&k| minority(&params, seed, k))
            .collect()
    });
    run_all(scenarios, &params);
}

#[test]
fn s6_silent_and_mute() {
    let params = Params::from_env();
    let scenarios = each_seed(&params, |seed| {
        let base = Scenario::new("S6-silent", "", &params, seed);
        let (n, f) = (base.n, base.f());

        // f validators spread evenly over the indices: the proposer
        // schedule's first rotations hold low indices, so `0..f` would
        // silence every lane of the measured slots at n = 190.
        // EVAL_S6_FAULTY=low picks `0..f` instead
        let spread: Vec<u64> = match std::env::var("EVAL_S6_FAULTY").as_deref() {
            Ok("low") => (0..f).collect(),
            Ok("spread") | Ok("") | Err(_) => (0..f).map(|i| i * n / f.max(1)).collect(),
            Ok(other) => panic!("EVAL_S6_FAULTY={other}: spread or low"),
        };

        // f proposers never disseminate: their lanes finalize ⊥
        let mut silent = Scenario::new("S6-silent", "proposers", &params, seed);
        silent.silent_proposers = spread.clone();

        // f validators send nothing at all
        let mut mute = Scenario::new("S6-silent", "mute", &params, seed);
        mute.mute = spread;

        // validator 0 talks to f others only (group A, f + 1 with it),
        // and its proposals reach no one else before adoption: votes on
        // its lanes split, A adopts its root (f + 1 fallback entries), the
        // rest ⊥ (f entries), view 1 cannot lock and the view changes. The
        // last f - 1 validators are mute and lead some of the later views
        let mut coda = Scenario::new("S6-silent", "coda-mute-leader", &params, seed);
        coda.selective = vec![(0, (0..=f).collect())];
        coda.mute = (n - (f - 1)..n).collect();
        vec![silent, mute, coda]
    });
    run_all(scenarios, &params);
}

#[test]
fn s7_equivocation() {
    let params = Params::from_env();
    let scenarios = each_seed(&params, |seed| {
        let mut scenario = Scenario::new("S7-equivocation", "", &params, seed);
        let n = scenario.n;
        // node 0 equivocates in every 3rd of its lane slots from slot 20:
        // r1 to the lower half, r2 to the upper half
        scenario.equivocator = Some((0, 20, 3, (n / 2..n).collect()));
        vec![scenario]
    });
    run_all(scenarios, &params);
}

#[test]
fn s8_restart_and_late_join() {
    let params = Params::from_env();
    let scenarios = each_seed(&params, |seed| {
        let variant = offset_variant(&params, "restart".into());
        let mut restart = Scenario::new("S8-rejoin", variant, &params, seed);
        let last = restart.n - 1;
        // down for 30 slots, then a fresh boot under the boot guard
        let (crash, boot) = (restart.deadline(100), heal_time(&restart, &params, 130));
        restart.restarts = vec![(last, crash, boot)];
        restart.heal_at = Some(boot);
        restart.slots = 130 + params.post_slots;

        // boots for the first time at slot 100
        let variant = offset_variant(&params, "late-join".into());
        let mut late = Scenario::new("S8-rejoin", variant, &params, seed);
        let boot = heal_time(&late, &params, 100);
        late.late = vec![(last, boot)];
        late.heal_at = Some(boot);
        late.slots = 100 + params.post_slots;
        vec![restart, late]
    });
    run_all(scenarios, &params);
}

fn scale(params: &Params, ns: &[u64], sigs: &[SignatureKind]) -> Vec<Scenario> {
    each_seed(params, |seed| {
        let mut scenarios = Vec::new();
        for &sig in sigs {
            for &n in ns {
                let mut scenario = Scenario::new("S9-scale", "", params, seed);
                scenario.n = n;
                scenario.sig = sig;
                scenario.slots = 200;
                scenarios.push(scenario);
            }
        }
        scenarios
    })
}

#[test]
fn s9_scale() {
    let params = Params::from_env();
    let mut scenarios = scale(&params, &params.scale_n, &[SignatureKind::Stub]);
    let small: Vec<u64> = params.scale_n.iter().copied().filter(|&n| n <= 8).collect();
    scenarios.extend(scale(&params, &small, &[SignatureKind::MlDsa44]));
    run_all(scenarios, &params);
}

#[test]
#[ignore = "heavy: n = 32 (EVAL_HEAVY_SCALE_N) and ML-DSA beyond 8 nodes"]
fn s9_scale_heavy() {
    let params = Params::from_env();
    let mut scenarios = scale(
        &params,
        &params.heavy_scale_n,
        &[SignatureKind::Stub, SignatureKind::MlDsa44],
    );
    let large: Vec<u64> = params.scale_n.iter().copied().filter(|&n| n > 8).collect();
    scenarios.extend(scale(&params, &large, &[SignatureKind::MlDsa44]));
    run_all(scenarios, &params);
}
