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

//! The Peer Discovery of the Quantum Cadence validator, behind
//! `monad_pq_api::Component`.

use monad_pq_api::{
    Component, Timestamp,
    discovery::{DiscoveryInput, DiscoveryOutput},
    transport::PeerTable,
};

/// placeholder: a static peer table from the node's config. It is
/// announced once, on the first poll; no discovery messages exist.
pub struct PeerDiscovery {
    table: Option<PeerTable>,
}

impl PeerDiscovery {
    pub fn new(table: PeerTable) -> Self {
        Self { table: Some(table) }
    }
}

impl Component for PeerDiscovery {
    type Input = DiscoveryInput;
    type Output = DiscoveryOutput;
    type PersistK = ();
    type PersistV = ();

    fn handle(&mut self, _now: Timestamp, input: DiscoveryInput) {
        match input {
            DiscoveryInput::Message(inbound) => match inbound.message {},
            DiscoveryInput::Epoch(_) => {}
        }
    }

    fn poll(&mut self) -> Option<DiscoveryOutput> {
        self.table.take().map(DiscoveryOutput::Peers)
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::{NodeId, transport::NameRecord};

    use super::*;

    #[test]
    fn the_static_table_is_announced_once() {
        let record = NameRecord {
            address: "127.0.0.1:9001".parse().unwrap(),
        };
        let table = PeerTable::from_iter([(NodeId::dummy(1), record)]);
        let mut discovery = PeerDiscovery::new(table.clone());
        let Some(DiscoveryOutput::Peers(announced)) = discovery.poll() else {
            panic!("announced at start");
        };
        assert_eq!(announced, table);
        assert!(discovery.poll().is_none());
    }
}
