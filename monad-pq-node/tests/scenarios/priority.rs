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

//! §7 priority classes over 100 Mbit/s uplinks with large proposals:
//! nodes finalize, identically in parallel, and the classes change the run.

use std::time::Duration;

use monad_mcp_common::{Slot, WirePriority};
use monad_mcp_node::network::WireAppMessage;
use monad_pq_node::{PqNode, common::NodeId};
use monad_sim_swarm::{Network, Parallel, Swarm};

use crate::harness::{
    SimMessage, SimNode, assert_consistent_progress, node_config, run_digest, run_through,
    start_swarm,
};

const VALIDATORS: u64 = 8;
const SLOTS: u64 = 40;
const SEED: u64 = 0x9E1;
const UPLINK_BPS: u64 = 100_000_000;

// a frame's cost on the wire: sender id, kind and payload, plus IPv4 and UDP
fn wire_size(message: &SimMessage) -> usize {
    let payload = match &message.message {
        WireAppMessage::Cadence(bytes)
        | WireAppMessage::Chunk(bytes)
        | WireAppMessage::ChunkRequest(bytes)
        | WireAppMessage::Tx(bytes) => bytes.len(),
    };
    9 + payload + 20 + 8
}

fn run(priority: bool, parallel: Option<Parallel<NodeId>>) -> Swarm<SimNode> {
    let mut network = Network::reliable(Duration::from_millis(10)).egress(UPLINK_BPS, wire_size);
    if priority {
        network = network.priority(|message: &SimMessage| message.priority as u8, 1);
    }
    let nodes = (0..VALIDATORS)
        .map(|id| {
            let node_id = NodeId::dummy(id);
            let mut config = node_config(SEED, id, VALIDATORS);
            config.base.proposal.max_payload_bytes = Some(64 << 10);
            let node = PqNode::new(&config).expect("config builds");
            (node_id, SimNode::new(node_id, node))
        })
        .collect();
    let mut swarm = start_swarm(SEED, network, nodes, parallel);
    run_through(&mut swarm, SLOTS);
    swarm
}

#[test]
fn consensus_priority_finalizes_the_same_in_parallel() {
    let sequential = run(true, None);
    let all: Vec<NodeId> = (0..VALIDATORS).map(NodeId::dummy).collect();
    assert_consistent_progress(&sequential, &all, Slot(SLOTS - 10));
    for id in &all {
        let high = sequential.with_node(id, |node| node.cadence_sent(WirePriority::High));
        assert!(high > 0, "{id:?} sent no high-priority cadence");
    }
    let digest = run_digest(&sequential);

    let parallel = run(true, Some(Parallel::default().threads(4)));
    assert_eq!(run_digest(&parallel), digest, "one domain per node");

    // the classes change when messages leave, so the run differs
    assert_ne!(run_digest(&run(false, None)), digest);
}
