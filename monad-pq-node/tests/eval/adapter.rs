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
//! (classic `CadenceRuntime` + `CadenceConductor<NopAcs>` here); every
//! metric is computed from the ledger, these lifecycle events and the
//! network tap.

use monad_mcp_common::{Slot, Timestamp, TimestampDelta};
use monad_pq_node::{
    PqNode, cadence::SlotLifecycle, component::PqCadenceOutput, config::PqNodeConfig,
    router::PqEffect,
};

pub const RUNTIME: &str = "classic-cadence-nop-acs";

// a slot instance's life at one node, as far as the runtime tells it
#[derive(Clone, Copy, Debug)]
pub enum Life {
    // an instance exists for the slot, which runs against `deadline`
    Opened {
        slot: Slot,
        deadline: Option<Timestamp>,
    },
    // the instance entered its fallback (Coda); not reported here
    #[allow(dead_code)]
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

pub fn life_of(effect: &PqEffect) -> Option<Life> {
    let PqEffect::Cadence(PqCadenceOutput::Lifecycle(event)) = effect else {
        return None;
    };
    Some(match *event {
        SlotLifecycle::Opened { slot, deadline } => Life::Opened {
            slot,
            deadline: Some(deadline),
        },
        SlotLifecycle::Completed { slot } => Life::Completed { slot },
        SlotLifecycle::CapAdvance { cap } => Life::Closed { cap },
    })
}

// runtime knobs a scenario does not set; the defaults of the config here
pub fn tune(_config: &mut PqNodeConfig) {}

// A node that boots at `boot` after a crash, on the same genesis: it must
// not vote where it may have voted before the crash. Here, as in
// `run_node` (lib.rs boot_guard_span): early votes reach two windows
// ahead, plus the proposal lead and 2Δ of skew and transit. The ledger cap
// is not needed here.
pub fn restarted_node(config: &PqNodeConfig, boot: Timestamp, _cap: Slot) -> PqNode {
    let mut node = PqNode::new(config).expect("config builds");
    let cadence = &config.base.cadence;
    let lookahead = cadence
        .slot_interval
        .checked_mul(2 * cadence.slots_per_window.get())
        .expect("in range");
    let span: TimestampDelta =
        lookahead + config.base.proposal.propose_before_deadline + cadence.delta + cadence.delta;
    node.set_boot_guard(boot.checked_add_delta(span).expect("in range"));
    node
}

// a node that boots for the first time at `boot`, later than the others
pub fn late_node(config: &PqNodeConfig, _boot: Timestamp) -> PqNode {
    PqNode::new(config).expect("config builds")
}
