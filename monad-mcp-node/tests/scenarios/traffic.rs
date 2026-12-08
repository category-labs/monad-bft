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

//! The per-kind traffic meters of the scenario harness.

use std::{collections::BTreeMap, time::Duration};

use monad_mcp_common::Slot;
use monad_mcp_node::{Node, common::NodeId, da::ProposalScheme};
use monad_sim_swarm::{Network, Swarm};

use crate::harness::{
    CHUNK_KIND, SimNode, Traffic, assert_consistent_progress, deadline_of_slot, node_config,
    start_swarm, time_of,
};

const VALIDATORS: u64 = 4;
const SEED: u64 = 0x7AFF;
// every node crashes at this slot's deadline; until then validator 3 is
// down for slots 10-12
const STOP: u64 = 20;

fn crash_at(swarm: &mut Swarm<SimNode>, id: u64, slot: u64) {
    let handle = swarm.handle(&NodeId::dummy(id)).expect("a node");
    let at = time_of(deadline_of_slot(slot));
    swarm
        .sim()
        .schedule(handle, at, "crash", |node: &mut SimNode, _| node.crash());
}

fn run(scheme: ProposalScheme) -> Swarm<SimNode> {
    let node = |id| {
        let mut config = node_config(SEED, id, VALIDATORS);
        config.proposal.max_payload_bytes = Some(16 << 10);
        config.proposal.encoding_scheme = scheme;
        Node::new(&config).expect("config builds")
    };
    let nodes = (0..VALIDATORS)
        .map(|id| (NodeId::dummy(id), SimNode::new(NodeId::dummy(id), node(id))))
        .collect();
    let network = Network::reliable(Duration::from_millis(10));
    let mut swarm = start_swarm(SEED, network, nodes, None);
    crash_at(&mut swarm, 3, 10);
    let handle = swarm.handle(&NodeId::dummy(3)).expect("a node");
    let fresh = node(3);
    swarm.sim().schedule(
        handle,
        time_of(deadline_of_slot(13)),
        "restart",
        move |node: &mut SimNode, ctx| node.restart(fresh, ctx),
    );
    for id in 0..VALIDATORS {
        crash_at(&mut swarm, id, STOP);
    }
    // whatever is in flight at the stop arrives, at down nodes
    swarm.run_until_time(time_of(deadline_of_slot(STOP + 1)));
    swarm
}

// per kind, summed over the nodes: (sent, delivered, discarded)
fn totals(swarm: &Swarm<SimNode>) -> BTreeMap<&'static str, (Traffic, Traffic, Traffic)> {
    let mut totals: BTreeMap<&'static str, (Traffic, Traffic, Traffic)> = BTreeMap::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for (kind, traffic) in node.traffic() {
                let total = totals.entry(kind).or_default();
                total.0 = total.0.plus(traffic.sent);
                total.1 = total.1.plus(traffic.delivered);
                total.2 = total.2.plus(traffic.discarded);
            }
        });
    }
    totals
}

// Every message sent is delivered or, at a down node, discarded, kind by
// kind; every cadence message decodes to a known kind; the chunk meter is
// the delivered chunks; only the node that was down discards before the
// stop.
#[test]
fn every_message_sent_is_delivered_or_discarded_by_kind() {
    let swarm = run(ProposalScheme::D33);
    assert_consistent_progress(&swarm, Slot(STOP - 5));
    let totals = totals(&swarm);
    for kind in ["batch-vote", CHUNK_KIND, "fast-block", "cap-advance"] {
        assert!(totals.contains_key(kind), "no {kind} in {totals:?}");
    }
    assert!(!totals.contains_key("cadence-unknown"), "{totals:?}");
    assert!(!totals.contains_key("slot-unknown"), "{totals:?}");
    for (kind, (sent, delivered, discarded)) in &totals {
        assert_eq!(*sent, delivered.plus(*discarded), "{kind}");
        assert!(sent.messages > 0, "{kind}");
        assert_eq!(sent.wire, sent.charged, "{kind}: d33 charges what it sends");
    }

    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            let chunks = node.traffic()[CHUNK_KIND].delivered;
            assert_eq!(node.chunk_bytes(), chunks);
            assert!(chunks.messages > 0);
        });
    }
    // validator 3 was down for three slots: it lost chunks and votes then
    let lost = swarm.with_node(&NodeId::dummy(3), |node| node.discarded());
    let others = swarm.with_node(&NodeId::dummy(0), |node| node.discarded());
    assert!(lost > others, "{lost} vs {others}");
}

// a hollow chunk is charged as its d33 chunk, and costs fewer wire bytes
#[test]
fn hollow_chunks_are_charged_as_full_chunks() {
    let swarm = run(ProposalScheme::D33Hollow);
    let (sent, _, _) = totals(&swarm)[CHUNK_KIND];
    assert!(sent.wire < sent.charged, "{sent:?}");
}
