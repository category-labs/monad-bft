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

//! Whole-validator scenario harnesses for the monad-pq node.

mod admission;
mod behavior;
mod child;
pub mod configgen;
mod cross;
mod files;
mod fragment_attack;
#[cfg(test)]
mod guide;
mod host;
mod inprocess;
mod known;
mod mover;
mod mux;
mod needs;
pub mod observe;
pub mod offset;
pub mod oracle;
pub mod preset;
mod recorder;
mod rules;
pub mod run_record;
pub mod runner;
pub mod scenario;
pub mod select;
mod settle;
pub mod sim;
mod tap;
mod telemetry;
mod text;
mod udp;
mod workload;

use std::sync::{Mutex, MutexGuard, PoisonError};

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub mod prelude {
    pub use std::time::Duration;

    pub use monad_pq_api::{CommitPath, EpochHandle, NodeId, Slot, Timestamp, da::Scheme};
    pub use monad_pq_cadence::CadenceWireMsg;
    pub use monad_pq_net::wire::WireMessage;
    pub use monad_pq_node::{
        config::Config,
        router::{Effect, NodeRouter, Routed, Router, Sink},
    };
    pub use monad_sim::{ClockDiff, Time};
    pub use monad_sim_swarm::{Network, Swarm};

    pub use crate::{
        configgen::{ConfigGen, SyncProfile},
        offset::Offset,
        oracle::Safety,
        preset,
        rules::{Action, FrameMatch, Hold, Match, Rule, Trigger},
        run_record::{PathMix, RunView},
        scenario,
        scenario::{
            FragmentAttack, GeoNet, GeoTable, Injection, LinkFault, Loses, Needs, OpKind, Outcome,
            Persist, PersistLog, Question, Scenario, Source, Storage, Stores, Target, TimingPreset,
            Txs, VoteSize, WireAction, f,
        },
        select::Backend,
        sim::{
            ConfigSource, DelayRule, DropRule, Factory, Mute, NodeSpec, Sent, SentVote, SimMessage,
            SimNode, Validator, VoteKey, assert_blocks_agree, assert_blocks_agree_from,
            assert_commits_agree, assert_committed_on, assert_emitted_blocks_agree,
            assert_no_equivocation, at_deadline, cadence_message, cadence_of, cadence_slot,
            chain_sync_message, coda_of, da_scope, drop_any, end_of,
            equivocator::{Equivocation, Equivocations, Equivocator, equivocator},
            factory, inbound_cadence, lane_slots, message_slot, mute, outbound_cadence,
            relayed_chunks, reliable, send_cadence, silent_proposers, sim_wire_size, summarize,
            wire_kind, wrapped_factory,
        },
    };
}
