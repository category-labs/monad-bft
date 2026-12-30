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
    EpochHandle, Inbound, NodeId, Outbound, SlotLifecycle, SlotStage, WirePriority,
    chain_sync::ChainSyncMessage,
    da::{Dissemination, Pull, SignedHeaderMsg},
    state_sync::StateSyncMessage,
};

// The delivery contract of a message.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Qos {
    pub priority: WirePriority,
    // None: the message is sent once
    pub repeat_until: Option<SlotStage>,
}

impl Qos {
    pub fn with_priority(self, priority: WirePriority) -> Self {
        Self { priority, ..self }
    }

    pub fn repeat_until(self, stage: SlotStage) -> Self {
        let repeat_until = Some(stage);
        Self {
            repeat_until,
            ..self
        }
    }
}

// what the transport takes: the node ids of the recipients, without this node
pub type WireOutbound<W> = Outbound<W, Vec<NodeId>, WirePriority>;
pub type WireInbound<W> = Inbound<W, NodeId>;

// M is the app message, W its form on the wire.
pub enum NetworkInput<M, W> {
    Send(Outbound<M>),
    FromWire(WireInbound<W>),
    Lifecycle(SlotLifecycle),
    Epoch(EpochHandle),
}

pub enum NetworkOutput<M, W> {
    ToWire(WireOutbound<W>),
    // deviation(F-received-type): the page has Inbound<W, NodeId>; the
    // network deserializes, so components receive M
    Received(Inbound<M, NodeId>),
}

// C is the Cadence wire message. deviation(F-da-v2): the DA messages are
// mcp-da's v2 signed header, chunks (one 1440-byte packet each) and pull.
#[derive(Clone, PartialEq, Debug)]
pub enum AppMessage<C> {
    Cadence(C),
    SignedHeader(SignedHeaderMsg),
    Chunk(Dissemination),
    Pull(Pull),
    ChainSync(ChainSyncMessage),
    StateSync(StateSyncMessage),
}
