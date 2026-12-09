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

use std::{collections::BTreeMap, net::SocketAddr, time::Duration};

use crate::{
    EpochHandle, NodeId,
    network::{WireInbound, WireOutbound},
};

// node id -> address; placeholder for "socket addr/ports/transport proto
// capabilities"
pub type PeerTable = BTreeMap<NodeId, SocketAddr>;

pub type LinkLatency = BTreeMap<NodeId, Duration>;

// the transport is effectful (a socket); this is the interface of its driver
pub enum TransportInput<W> {
    ToWire(WireOutbound<W>),
    // valset for whitelisting
    Epoch(EpochHandle),
    Peers(PeerTable),
}

pub enum TransportOutput<W> {
    FromWire(WireInbound<W>),
    LinkLatency(LinkLatency),
}
