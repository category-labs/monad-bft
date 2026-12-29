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
    EpochHandle, Inbound, NodeId, Outbound, Slot, SlotLifecycle, WirePriority,
    chain_sync::ChainSyncMessage,
    da::{Dissemination, Pull, SignedHeaderMsg},
    state_sync::StateSyncMessage,
};

// deviation(F-repeat-supersede): what the Network asks of the Cadence
// message beyond its slot. A message with a key replaces, in the repeater,
// the earlier messages of this node to the same recipients that it covers:
// the one with the same key, in any slot, and every one of the same kind
// whose key starts later and that is filed at or below this message's slot.
// For a message that covers the slots from its key's `from` to the slot it
// is filed under, the second clause names the messages of the kind that lie
// inside it. The later message must say everything a replaced one did.
// Cadence keys its range messages, whose runs only grow, at the end, at the
// start or by merging; a per-slot message has no key and replaces nothing.
// Chain Sync keys its chain votes, each of which covers the chain from the
// first slot on (F-cs-cumulative).
// The page's qos has no way to end or replace a repeat.
pub trait Superseding {
    fn repeat_key(&self) -> Option<RepeatKey>;
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct RepeatKey {
    // the kind of message, as its component numbers them
    pub kind: u8,
    // the first slot of the run the message covers
    pub from: Slot,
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
