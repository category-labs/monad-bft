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

//! The component interface of the Quantum Cadence validator, after the
//! "PQ Node Components & API" page (docs/pq-node-api/notion-snapshot.md).
//! Every component is a sans-IO state machine behind [`Component`], with the
//! Input/Output enums of the page. Where this crate departs from the page,
//! the item says so with a `deviation(Fn)` tag that indexes
//! docs/pq-node-api/findings.md.

pub mod cadence;
pub mod chain_sync;
pub mod codec;
pub mod da;
pub mod discovery;
pub mod epoch;
pub mod ledger;
pub mod lifecycle;
pub mod network;
pub mod persist;
pub mod proposing;
pub mod state_sync;
pub mod translation;
pub mod transport;

pub use monad_mcp_cadence::stub::{
    slot::chorus::{ChorusDACommand, ChorusDAEvent, ProposalDAEvent},
    types::{ProposalId, SignedProposalHeader},
};
pub use monad_mcp_common::{
    Inbound, Lane, Lanes, Proposal, ProposalScope, Recipients, Slot, Timestamp, TimestampDelta,
    ValidatorIndex, ValidatorSet, WirePriority, stub::NodeId,
};
pub use monad_mcp_epoch::stub::EpochHandle;
pub use monad_mcp_ledger::Tx;

pub use self::{
    lifecycle::{SlotLifecycle, SlotStage},
    network::Qos,
    persist::PersistCommand,
};

// A message on its way out, under the PQ delivery contract unless Q says otherwise.
pub type Outbound<M, R = Recipients, Q = Qos> = monad_mcp_common::Outbound<M, R, Q>;

// A metablock: one entry per proposer lane. Coda's EMPTY never leaves
// Cadence: it is mapped to Excluded before a commit (Alg. 1, line
// fallbackdecide).
pub type Metablock = Lanes<Entry>;

// A lane of a metablock: the proposal id of the included proposal, or
// excluded. Its RLP (in codec) is the pid's 32-byte string or the empty string.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Entry {
    Included(ProposalId),
    Excluded,
}

impl Entry {
    pub fn pid(self) -> Option<ProposalId> {
        match self {
            Self::Included(pid) => Some(pid),
            Self::Excluded => None,
        }
    }

    pub fn is_included(self) -> bool {
        matches!(self, Self::Included(_))
    }

    pub fn is_excluded(self) -> bool {
        self == Self::Excluded
    }
}

impl From<Option<ProposalId>> for Entry {
    fn from(pid: Option<ProposalId>) -> Self {
        pid.map_or(Self::Excluded, Self::Included)
    }
}

// How a slot's metablock was committed. deviation(F-path): the page uses
// `Path` in Cadence and mcp `FinalizationPath` (Fast | Fallback) in Proposing.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum CommitPath {
    Fast,
    Coda,
    HaltingGadget,
    // committed from a chain certificate and pulled metablocks (Chain Sync),
    // without the slot's own consensus. deviation(F-path-sync)
    ChainSync,
}

// A sans-IO component: a deterministic state machine with one timer and a
// persistence channel. A driver must write every command of
// `poll_persists` durably before it releases any output polled after the
// same `handle`/`handle_due` call (the page's "blocked until fsync").
pub trait Component {
    type Input;
    type Output;
    type PersistK: Ord + Clone;
    type PersistV: Clone;

    fn handle(&mut self, now: Timestamp, input: Self::Input);
    fn poll(&mut self) -> Option<Self::Output>;

    // a component without timers keeps the defaults
    fn next_due(&self) -> Option<Timestamp> {
        None
    }

    fn handle_due(&mut self, _now: Timestamp) {}

    // a component without persistent state keeps the defaults
    fn poll_persists(&mut self) -> Vec<PersistCommand<Self::PersistK, Self::PersistV>> {
        Vec::new()
    }

    // called on startup, once per stored key in key order, before any input
    fn recover(&mut self, _key: Self::PersistK, _value: Self::PersistV) {}

    // deviation(F-recover-done): called once after the last `recover`, so a
    // component can re-initiate broadcasts and re-arm timers from what it
    // recovered. The page has no end-of-recovery signal.
    fn recovered(&mut self, _now: Timestamp) {}
}
