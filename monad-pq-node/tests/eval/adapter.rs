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

//! Everything the suite needs to know about the node under test: how its
//! lifecycle events and commit paths read, its knobs, its faulty variants'
//! building block (the router), and what a signature costs on the wire. It
//! is the file to adapt when the node changes; every metric is computed
//! from the ledger records, these events and the network meters.

use monad_pq_api::{CommitPath, Slot, SlotLifecycle, Timestamp, da::Scheme};
use monad_pq_node::{config::Config, router::Observation};

use crate::harness::{ml_dsa_44_surcharge, scheme_from_env};

pub const RUNTIME: &str = "pq-components";

// a slot's life at one node, as far as the node tells it
#[derive(Clone, Copy, Debug)]
pub enum Life {
    // an instance exists for the slot, which runs against `deadline`: the
    // gate opened it (on time, or late after declining it), or it was
    // materialized in the decline book for a non-empty outcome
    Opened { slot: Slot, deadline: Timestamp },
    // the slot halted; without an `Opened` before, it halted in the decline
    // book, never opened
    Completed { slot: Slot },
    // every slot below `cap` is closed, completed here or not (CapAgreed,
    // from a chain cert)
    Closed { cap: Slot },
}

// ExecAgreed closes nothing in Cadence: the harness keeps its highest cap
pub fn life_of(observation: &Observation) -> Option<Life> {
    let Observation::Lifecycle(event) = observation else {
        return None;
    };
    match *event {
        SlotLifecycle::Opened { slot, deadline } => Some(Life::Opened { slot, deadline }),
        SlotLifecycle::Completed { slot } => Some(Life::Completed { slot }),
        SlotLifecycle::CapAgreed { cap } => Some(Life::Closed { cap }),
        SlotLifecycle::ExecAgreed { .. } => None,
    }
}

pub const PATHS: [CommitPath; 4] = [
    CommitPath::Fast,
    CommitPath::Coda,
    CommitPath::HaltingGadget,
    CommitPath::ChainSync,
];

pub fn path_name(path: CommitPath) -> &'static str {
    match path {
        CommitPath::Fast => "fast",
        CommitPath::Coda => "coda",
        CommitPath::HaltingGadget => "gadget",
        CommitPath::ChainSync => "chain-sync",
    }
}

// What a vote signature costs on the wire. The node signs with the stub
// scheme whatever this says: nothing here is signed or verified with ML-DSA.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SigModel {
    // the stub signature as encoded
    Stub,
    // every signed message is charged an ML-DSA-44 signature
    MlDsa44Sized,
}

impl SigModel {
    pub fn name(self) -> &'static str {
        match self {
            SigModel::Stub => "stub",
            SigModel::MlDsa44Sized => "ml-dsa-44-sized",
        }
    }

    // the bytes a message of `kind` (harness `wire_kind`) costs beyond its
    // encoding: Vote and PathVote and their ranges carry the node's only
    // signatures; Finalized, RangeFinalized and Coda messages are
    // authenticated by the transport
    pub fn surcharge(self, kind: &str) -> usize {
        match self {
            SigModel::MlDsa44Sized => ml_dsa_44_surcharge(kind),
            SigModel::Stub => 0,
        }
    }
}

// the DA scheme of the suite: PQ_SIM_SCHEME as in the scenario harness, and
// without it the node's default
pub fn scheme() -> Scheme {
    scheme_from_env("PQ_SIM_SCHEME")
}

// knobs a scenario does not set, from the environment; unset, the node's
// defaults: EVAL_B ([pq].concurrency, the gate width), EVAL_LEAD_MS
// ([pq].lead_ms, how long before its deadline a slot opens) and
// EVAL_SKEW_BOUND_MS ([pq].clock_skew_ms, the configured clock skew; the
// clocks themselves are EVAL_SKEW_MS). An unparsable value panics.
pub fn tune(config: &mut Config) {
    let knob = |name: &str| -> Option<u64> {
        let value = std::env::var(name).ok()?;
        let parsed = value.trim().parse();
        Some(parsed.unwrap_or_else(|_| panic!("{name}={value}: a number")))
    };
    if let Some(width) = knob("EVAL_B") {
        assert!(width > 0, "EVAL_B > 0");
        config.pq.concurrency = Some(width);
    }
    if let Some(ms) = knob("EVAL_LEAD_MS") {
        config.pq.lead_ms = Some(ms);
    }
    if let Some(ms) = knob("EVAL_SKEW_BOUND_MS") {
        config.pq.clock_skew_ms = Some(ms);
    }
}
