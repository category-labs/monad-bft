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
    chain_sync::ChainHash,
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
    // to Chain Sync, after ApplyState and for the first Executed since boot.
    // deviation(F-cs-jump)
    Anchor {
        slot: Slot,
        chain_hash: ChainHash,
        // after ApplyState; false: the first Executed since boot
        certified: bool,
    },
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum StateSyncMessage {
    // echoed on f+1
    StateVote(StateVote),
    StateReq(StateSyncRequest),
    StateResp(StateSyncResponse),
}

// deviation(F-statevote): the sender's ExecState; a quorum certifies (slot,
// root, R_slot), so a synced node can anchor Chain Sync at it.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, RlpEncodable, RlpDecodable)]
pub struct StateVote {
    pub slot: Slot,
    pub state_root: StateRoot,
    pub chain_hash: ChainHash,
}

impl StateVote {
    // the slots executed, slot + 1, as ExecState::executed
    pub fn executed(&self) -> u64 {
        self.slot.get().saturating_add(1)
    }
}

impl From<ExecState> for StateVote {
    fn from(state: ExecState) -> Self {
        let ExecState {
            slot,
            state_root,
            chain_hash,
        } = state;
        Self {
            slot,
            state_root,
            chain_hash,
        }
    }
}

// a local count of matching state votes of more than 2/3 of the stake; see
// ChainCert. Cadence's ExecAgreed cap is vote.slot + 1.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct StateCert {
    pub vote: StateVote,
    pub signers: ValidatorSet,
}

// a state executed through `slot` or later
#[derive(Clone, Copy, PartialEq, Eq, Debug, RlpEncodable, RlpDecodable)]
pub struct StateSyncRequest {
    pub slot: Slot,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct StateSyncResponse {
    pub data: ExecStateData,
}
