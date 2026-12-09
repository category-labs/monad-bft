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

use alloy_rlp::{RlpDecodable, RlpEncodable};

use crate::{
    EpochHandle, Inbound, NodeId, Outbound, Slot, SlotLifecycle, ValidatorSet,
    ledger::{ExecState, ExecStateData, StateRoot},
};

pub enum StateSyncInput {
    // for counting by stake
    Epoch(EpochHandle),
    // for lagging detection
    Lifecycle(SlotLifecycle),
    Executed(ExecState),
    // deviation(F-statesync-sender): the page's Received(StateSyncMessage)
    // has no sender, so a StateReq could not be answered
    Received(Inbound<StateSyncMessage, NodeId>),
}

pub enum StateSyncOutput {
    // deviation(F-statesync-sender): the page's Send(StateSyncMessage) has
    // no recipients
    Send(Outbound<StateSyncMessage>),
    // to Cadence, which emits ExecAgreed; gated behind local execution
    StateCert(StateCert),
    // to Ledger
    ApplyState(ExecStateData),
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum StateSyncMessage {
    // echoed on f+1
    StateVote(StateVote),
    StateReq(StateSyncRequest),
    StateResp(StateSyncResponse),
}

// deviation(F-statevote): the page's StateVote(Slot, ExecSlot, StateRoot)
// does not say what the first slot is. Here: "every slot strictly below cap
// is executed at the sender and the state after them is state_root".
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, RlpEncodable, RlpDecodable)]
pub struct StateVote {
    pub cap: Slot,
    pub state_root: StateRoot,
}

// a local count of matching state votes of more than 2/3 of the stake; see ChainCert
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct StateCert {
    pub vote: StateVote,
    pub signers: ValidatorSet,
}

// a state at least as recent as `cap`
#[derive(Clone, Copy, PartialEq, Eq, Debug, RlpEncodable, RlpDecodable)]
pub struct StateSyncRequest {
    pub cap: Slot,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct StateSyncResponse {
    pub data: ExecStateData,
}
