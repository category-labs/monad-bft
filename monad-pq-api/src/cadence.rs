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

use crate::{
    ChorusDACommand, ChorusDAEvent, CommitPath, EpochHandle, Inbound, Metablock, NodeId, Outbound,
    Slot, SlotLifecycle, chain_sync::ChainCert, state_sync::StateCert,
};

// C is the Cadence wire message (Quantum Chorus + Coda + conductor), which
// monad-pq-cadence defines; this crate cannot name it without a cycle.
pub enum CadenceInput<C> {
    Epoch(EpochHandle),
    Message(Inbound<C, NodeId>),
    DAEvent(Slot, ChorusDAEvent),
    // chain cert formed: halt every slot strictly below its cap
    ChainCert(ChainCert),
    // state cert formed: emit ExecAgreed
    StateCert(StateCert),
}

pub enum CadenceOutput<C> {
    Message(Outbound<C>),
    Lifecycle(SlotLifecycle),
    DACommand(Slot, ChorusDACommand),
    // every path-vote entry fast (Alg. 1, line speculate)
    SpeculativeCommit(Slot, Metablock),
    // the slot's final metablock, before its Completed; replayed with the same
    // value after recovery, so consumers must be idempotent (F-recover-replay)
    Commit(Slot, Metablock, CommitPath),
}
