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
    EpochHandle, Inbound, NodeId, Outbound, Slot, SlotLifecycle, TimestampDelta,
    ledger::{ExecState, ExecStateData},
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct StateVote(pub ExecState);

// stub until QUASI: accepted as checked
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct StateCert {
    pub state: ExecState,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum StateSyncMessage {
    Vote(StateVote),
    StateReq {
        state: ExecState,
    },
    StateResp {
        state: ExecState,
        data: ExecStateData,
    },
}

pub enum StateSyncInput {
    // for counting by stake
    Epoch(EpochHandle),
    // from the ledger
    Executed(ExecState),
    // from Chain Sync: a state is needed while the executed cap is below it
    BlockFloor(Slot),
    Cert(StateCert),
    // deviation(F-statesync-sender): the page's Received(StateSyncMessage)
    // has no sender, so a StateReq could not be answered
    Received(Inbound<StateSyncMessage, NodeId>),
}

pub enum StateSyncOutput {
    // deviation(F-statesync-sender): the page's Send(StateSyncMessage) has
    // no recipients
    Send(Outbound<StateSyncMessage>),
    // ExecAgreed
    Lifecycle(SlotLifecycle),
    // to the ledger
    ApplyState(ExecStateData),
}

#[derive(Clone, Debug)]
pub struct StateSyncConfig {
    pub vote_refresh: TimestampDelta,
    // recent votes kept for each validator
    pub recent_votes: usize,
    pub request_timeout: TimestampDelta,
}

impl StateSyncConfig {
    // delta: the assumed maximum message delay. deviation(F-ss-defaults):
    // only the refresh interval is a fixed value, the rest are guesses
    pub fn new(delta: TimestampDelta) -> Self {
        let deltas = |count: u64| delta.checked_mul(count).expect("in range");
        Self {
            vote_refresh: deltas(2),
            recent_votes: 32,
            request_timeout: deltas(10),
        }
    }
}
