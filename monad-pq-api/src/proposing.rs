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

use bytes::Bytes;

use crate::{
    CommitPath, Lanes, NodeId, Outbound, ProposalScope, Slot, SlotLifecycle, Timestamp, Tx,
    ledger::ExecState, transport::LinkLatency,
};

pub enum ProposingInput {
    Lifecycle(SlotLifecycle),
    Tx { at: Timestamp, from: NodeId, tx: Tx },
    // deviation(F-finalized-edge): CadenceOutput has no Finalized; the
    // router derives this from Commit (included lanes) and its CommitPath
    Finalized(Slot, Lanes<bool>, CommitPath),
    // for adaptive lead time; unused by the fixed-lead planner
    LinkLatency(LinkLatency),
    // the latest executed state, for the proposing ticket (placeholder)
    ProposingTicket(ExecState),
}

// Option 1 of the page: Proposing hands bytes to DA, which owns encoding and
// first-hop dissemination (DAInput::Propose).
pub enum ProposingOutput {
    Propose(ProposalScope, Bytes),
    // deviation(F-prop-forward): a tx this node cannot propose soon goes to an
    // upcoming lane holder (page RPC note); the page's ProposingOutput has no send
    Forward(Outbound<Tx>),
}
