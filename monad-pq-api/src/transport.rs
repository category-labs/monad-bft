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

// What a node says about where it is.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct NameRecord {
    pub address: SocketAddr,
    // later: capabilities, role
}

// The nodes that the transport keeps a session with.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub struct PeerTable {
    records: BTreeMap<NodeId, NameRecord>,
}

impl PeerTable {
    pub fn get(&self, node: &NodeId) -> Option<&NameRecord> {
        self.records.get(node)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&NodeId, &NameRecord)> {
        self.records.iter()
    }
}

impl FromIterator<(NodeId, NameRecord)> for PeerTable {
    fn from_iter<T: IntoIterator<Item = (NodeId, NameRecord)>>(records: T) -> Self {
        let records = records.into_iter().collect();
        Self { records }
    }
}

pub type LinkLatency = BTreeMap<NodeId, Duration>;

// the transport is effectful (a socket); this is the interface of its driver
pub enum TransportInput<W> {
    ToWire(WireOutbound<W>),
    // the validators, for a policy by node id. The peer table is the allow
    // list, so the first transport does not read it.
    Epoch(EpochHandle),
    // replaces the table: static from the config until discovery is real
    Peers(PeerTable),
}

pub enum TransportOutput<W> {
    FromWire(WireInbound<W>),
    LinkLatency(LinkLatency),
}
