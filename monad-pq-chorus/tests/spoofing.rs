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

//! Unauthenticated messages under a forged sender. `Finalized` is
//! unsigned ("the authenticated channel names the sender") and so are the
//! fixed schedule's `RangeFinalized` and `Status` (R-1 in
//! docs/pq-fixed-schedule-findings.md); over UDP an off-path attacker can
//! forge the source address, which the transport's source-address check
//! accepts. Each test injects forged messages straight into one correct
//! node and asserts what an authenticated channel would guarantee, so each
//! FAILS today.

mod common;

use common::{Injection, Params, Scenario, Wire, lane_pid};
use monad_mcp_cadence::stub::CadenceMessage;
use monad_mcp_common::Slot;
use monad_pq_chorus::{
    PqMessage, PqSlotMessage,
    schedule::{ScheduleMessage, SlotRange},
    types::{Entry, Metablock, ProposalMap},
};

const TARGET: u64 = 3;
const SLOT: u64 = 5;

fn ms(params: &Params, slot: u64) -> u64 {
    params.deadline(slot).as_nanos() as u64 / 1_000_000
}

fn finalized(slot: u64, x: Metablock) -> Wire {
    CadenceMessage::Slot(PqSlotMessage {
        slot: Slot(slot),
        message: PqMessage::Finalized(x),
    })
}

/// `Finalized(x)` for `SLOT` to `TARGET`, claimed from each of `from`,
/// 70 ms before the deadline: the slot is open, nothing is decided yet.
fn forge_finalized(params: &Params, from: &[u64], x: Metablock) -> Vec<Injection> {
    from.iter()
        .map(|claimed_from| Injection {
            at_ms: ms(params, SLOT) - 70,
            to: TARGET,
            claimed_from: *claimed_from,
            message: finalized(SLOT, x.clone()),
        })
        .collect()
}

fn run(params: &Params, inject: Vec<Injection>) -> common::Outcome {
    let mut scenario = Scenario::new(params.clone());
    scenario.inject = inject;
    scenario.run_until_ms(ms(params, 20))
}

/// (a) A forged strong quorum of `Finalized`. n = 4, f = 1, strong =
/// ⌈(n+f+1)/2⌉ = 3: `Finalized(⊥, ⊥, ⊥, ⊥)` for slot 5 claimed from
/// validators 0, 1 and 2 reaches validator 3 before it decides. On the
/// baseline it finalizes and halts the forged metablock through the
/// Gadget at 530 ms, while 0..2 finalize every proposer on the fast path:
/// `nodes 0 and 3 disagree on slot Slot(5)` (left: the four roots, right:
/// four `Bot`).
#[test]
#[ignore = "no authenticated channel: forged strong Finalized makes a correct node halt a metablock no one decided"]
fn forged_strong_finalized_breaks_agreement() {
    let params = Params::new(4, 4);
    let bot = ProposalMap::new(4, |_| Entry::Bot);
    let outcome = run(&params, forge_finalized(&params, &[0, 1, 2], bot));
    outcome.assert_safety();
}

/// (b) A forged weak quorum of `Finalized` with made-up roots (no
/// proposer signed them, no DA ever saw them). n = 7, f = 2: f + 1 = 3
/// claims, from validators 0, 1 and 2, short of the strong quorum 5 even
/// with validator 3's own echo. Validator 3 finalizes them (`ln:qv:echo`)
/// at 530 ms, Gadget path, and never halts slot 5: the forged claims hold
/// the tally seats of 0, 1 and 2, so the honest `Finalized(x)` of 4, 5 and
/// 6 fall short of the strong quorum. On the baseline: `nodes 0 and 3
/// disagree on slot Slot(5)` (right: four `Root`s of variant 9).
#[test]
#[ignore = "no authenticated channel: forged weak Finalized with made-up roots makes a correct node finalize them"]
fn forged_weak_finalized_with_made_up_roots_breaks_agreement() {
    let params = Params::new(7, 4);
    let made_up = ProposalMap::new(4, |j| Entry::Root(lane_pid(Slot(SLOT), j, 9)));
    let outcome = run(&params, forge_finalized(&params, &[0, 1, 2], made_up));
    outcome.assert_safety();
}

/// (c) A forged strong quorum of `RangeFinalized` (the fixed schedule's
/// unsigned "every slot of the range finalized empty"). n = 4: `[5, 8)`
/// claimed from validators 0, 1 and 2 reaches validator 3 before slot 5's
/// deadline. The baseline runtime had no range message; its analogue was
/// one forged `CapAdvance` that made the node skip `lag_threshold` slots.
#[test]
#[ignore = "no authenticated channel: forged strong RangeFinalized makes a correct node halt slots empty that no one decided"]
fn forged_strong_range_finalized_breaks_agreement() {
    let params = Params::new(4, 4);
    let range = SlotRange::new(Slot(SLOT), Slot(SLOT + 3)).expect("non-empty");
    let inject = [0, 1, 2]
        .into_iter()
        .map(|claimed_from| Injection {
            at_ms: ms(&params, SLOT) - 70,
            to: TARGET,
            claimed_from,
            message: CadenceMessage::Conductor(ScheduleMessage::RangeFinalized(range)),
        })
        .collect();
    let outcome = run(&params, inject);
    outcome.assert_safety();
}

/// The control: the same run without injections finalizes slots 0..16 at
/// every node and keeps agreement.
#[test]
fn without_forgery_every_node_finalizes_every_slot() {
    let params = Params::new(4, 4);
    let outcome = run(&params, Vec::new());
    outcome.assert_safety();
    for node in 0..4 {
        let finalized = outcome.finalized_slots(node);
        assert!((0..17).all(|slot| finalized.contains(&slot)), "node {node}");
    }
}
