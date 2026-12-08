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

//! Everything the suite needs to know about the multi-slot runtime of the
//! node under test. It is the only file to adapt when the runtime changes
//! (the fixed-schedule `FixedScheduleRuntime` here); every metric is
//! computed from the ledger, these lifecycle events and the network tap.

use monad_mcp_common::{Slot, Timestamp};
use monad_pq_chorus::{PqMessage, PqSlotMessage, schedule::Lifecycle};
use monad_pq_node::{
    PqNode, cadence::CadenceMessage, component::PqCadenceOutput, config::PqNodeConfig,
    router::PqEffect,
};

pub const RUNTIME: &str = "fixed-schedule";

// a slot instance's life at one node, as far as the runtime tells it
#[derive(Clone, Copy, Debug)]
pub enum Life {
    // an instance exists for the slot, which runs against `deadline`
    Opened {
        slot: Slot,
        deadline: Option<Timestamp>,
    },
    // the instance entered its fallback (Coda)
    Fallback {
        slot: Slot,
    },
    // the instance halted
    Completed {
        slot: Slot,
    },
    // every slot below `cap` is closed, completed here or not
    Closed {
        cap: Slot,
    },
}

// Materialized instances (DA only, never opened) and declined slots are not
// open instances; a declined slot completes when the book halts it
pub fn life_of(effect: &PqEffect) -> Option<Life> {
    let PqEffect::Cadence(output) = effect else {
        return None;
    };
    match output {
        PqCadenceOutput::Lifecycle(Lifecycle::Opened { slot, deadline }) => Some(Life::Opened {
            slot: *slot,
            deadline: Some(*deadline),
        }),
        PqCadenceOutput::Lifecycle(Lifecycle::CapAdvance { cap }) => {
            Some(Life::Closed { cap: *cap })
        }
        PqCadenceOutput::Halted(_, slot, _) => Some(Life::Completed { slot: *slot }),
        // an instance speaks Coda once it adopted its input
        PqCadenceOutput::Outbound(outbound) => match &outbound.message {
            CadenceMessage::Slot(PqSlotMessage {
                slot,
                message: PqMessage::Coda(_),
            }) => Some(Life::Fallback { slot: *slot }),
            _ => None,
        },
        _ => None,
    }
}

fn knob<T: std::str::FromStr>(name: &str) -> Option<T> {
    let value = std::env::var(name).ok().filter(|value| !value.is_empty())?;
    let parsed = value.trim().parse();
    Some(parsed.unwrap_or_else(|_| panic!("{name}={value} does not parse")))
}

// runtime knobs a scenario does not set ([quantum.schedule], absent: the
// node's defaults): EVAL_B, the concurrency bound; EVAL_SERVE_WINDOW (W);
// EVAL_FINALIZED_RETENTION; EVAL_STATUS_LAG_MS, or EVAL_STATUS_ALWAYS=1; EVAL_SERVE_DELAY_MS;
// EVAL_FINALIZED_REPEATS; EVAL_BACKOFF_LIMIT_MS ([quantum]
// retransmit_backoff_limit; equal to Δ: no backoff)
pub fn tune(config: &mut PqNodeConfig) {
    let schedule = &mut config.quantum.schedule;
    if let Some(b) = knob::<u64>("EVAL_B") {
        assert!(b > 0, "EVAL_B > 0");
        schedule.concurrency = Some(b);
    }
    if let Some(w) = knob("EVAL_SERVE_WINDOW") {
        schedule.serve_window = Some(w);
    }
    if let Some(retention) = knob("EVAL_FINALIZED_RETENTION") {
        schedule.finalized_retention = Some(retention);
    }
    if let Some(lag) = knob("EVAL_STATUS_LAG_MS") {
        schedule.status_lag = Some(lag);
    }
    if knob::<u8>("EVAL_STATUS_ALWAYS").is_some_and(|on| on > 0) {
        schedule.status_always = true;
    }
    if let Some(delay) = knob("EVAL_SERVE_DELAY_MS") {
        schedule.serve_delay = Some(delay);
    }
    if let Some(repeats) = knob("EVAL_FINALIZED_REPEATS") {
        schedule.finalized_repeats = Some(repeats);
    }
    // the retransmission backoff (pq-cadence.md D27; absent: 2Δ)
    if let Some(limit) = knob("EVAL_BACKOFF_LIMIT_MS") {
        config.quantum.retransmit_backoff_limit = Some(limit);
    }
}

// A node that boots at `boot` after a crash, on the same genesis, with the
// contiguous prefix of its ledger below `cap`: the slots that may have
// started before the boot are passive (no vote is persisted)
pub fn restarted_node(config: &PqNodeConfig, boot: Timestamp, cap: Slot) -> PqNode {
    PqNode::restarted(config, cap, boot).expect("config builds")
}

// a node that boots for the first time at `boot`, later than the others: it
// cannot know whether it voted before, so it starts as a restart with an
// empty ledger
pub fn late_node(config: &PqNodeConfig, boot: Timestamp) -> PqNode {
    PqNode::restarted(config, Slot(0), boot).expect("config builds")
}
