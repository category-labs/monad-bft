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

//! The harness meters (network tap, signature counters) and its
//! crash/restart, which the evaluation suite (tests/eval) builds on.

use std::{collections::BTreeMap, time::Duration};

use monad_mcp_common::{Slot, Timestamp, TimestampDelta};
use monad_pq_chorus::{
    PqPath,
    sig::meter::{self, SigOp},
};
use monad_pq_node::{PqNode, common::NodeId, config::SignatureKind};
use monad_sim_swarm::Network;

use crate::harness::{
    DELTA, FRAGMENT_KIND, KindTraffic, SLOT_INTERVAL, SimNode, Traffic, UNKNOWN_CADENCE_KIND,
    assert_agreement, assert_consistent_progress, deadline_of_slot, node_config, parallel_from_env,
    run_through, start_swarm, time_of,
};

fn total(swarm: &monad_sim_swarm::Swarm<SimNode>) -> BTreeMap<&'static str, KindTraffic> {
    let mut sum: BTreeMap<&'static str, KindTraffic> = BTreeMap::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for (kind, traffic) in node.traffic() {
                let entry = sum.entry(kind).or_default();
                entry.sent = entry.sent.plus(traffic.sent);
                entry.delivered = entry.delivered.plus(traffic.delivered);
                entry.discarded = entry.discarded.plus(traffic.discarded);
            }
        });
    }
    sum
}

// ML-DSA votes travel in fragments: the tap names each fragment by its
// whole message, and every signature is counted under its domain
#[test]
fn the_tap_names_every_message_and_the_meter_counts_signatures() {
    const VALIDATORS: u64 = 8;
    const SLOTS: u64 = 30;
    const SEED: u64 = 0x3E7E;

    let before = meter::snapshot();
    let network = Network::reliable(Duration::from_millis(10)).loss(0.05);
    let nodes = (0..VALIDATORS)
        .map(|id| {
            let mut config = node_config(SEED, id, VALIDATORS);
            config.quantum.signature = SignatureKind::MlDsa44;
            let node = PqNode::new(&config).expect("config builds");
            (NodeId::dummy(id), SimNode::new(NodeId::dummy(id), node))
        })
        .collect();
    let mut swarm = start_swarm(SEED, network, nodes, parallel_from_env());
    run_through(&mut swarm, SLOTS);
    let signatures = meter::since(&before, &meter::snapshot());

    let all: Vec<NodeId> = (0..VALIDATORS).map(NodeId::dummy).collect();
    assert_consistent_progress(&swarm, &all, Slot(SLOTS - 5));
    for id in &all {
        swarm.with_node(id, |node| {
            for record in node.finalized().values() {
                assert_eq!(record.at_view.is_some(), record.path == PqPath::Coda);
            }
        });
    }

    let traffic = total(&swarm);
    for kind in ["vote", "path-vote", "finalized", "da-chunk"] {
        assert!(
            traffic.contains_key(kind),
            "no {kind} in {:?}",
            traffic.keys()
        );
    }
    for kind in [UNKNOWN_CADENCE_KIND, FRAGMENT_KIND] {
        assert!(!traffic.contains_key(kind), "{kind}: {:?}", traffic[kind]);
    }
    let all_kinds = traffic
        .values()
        .fold(Traffic::default(), |sum, t| sum.plus(t.sent));
    let delivered = traffic
        .values()
        .fold(Traffic::default(), |sum, t| sum.plus(t.delivered));
    assert!(
        delivered.messages < all_kinds.messages,
        "5% loss lost nothing"
    );
    // a fragment is a message on the wire: ML-DSA votes exceed one frame
    assert!(traffic["vote"].sent.bytes > traffic["vote"].sent.messages * 1_000);

    // counters are process-wide and other tests may run beside this one
    if meter::ENABLED {
        let count = |domain: &str, op| {
            signatures
                .iter()
                .filter(|c| c.scheme == meter::ML_DSA_44 && c.domain == domain && c.op == op)
                .map(|c| c.count)
                .sum::<u64>()
        };
        assert!(count("vote", SigOp::Sign) >= VALIDATORS * (SLOTS - 5));
        assert!(count("vote", SigOp::Verify) >= count("vote", SigOp::Sign));
        assert!(count("path-vote", SigOp::Sign) >= VALIDATORS * (SLOTS - 5));
    }
}

// a node crashes for a second and boots fresh under its boot guard: what
// was sent to it meanwhile is discarded, it rejoins, and nobody diverges
#[test]
fn a_crashed_node_restarts_and_rejoins() {
    const VALIDATORS: u64 = 4;
    const SLOTS: u64 = 120;
    const SEED: u64 = 0x2E57;
    const CRASHED: u64 = 3;

    let crash_at = Timestamp::from_millis(2_000);
    let boot_at = Timestamp::from_millis(3_000);
    let network = Network::reliable(Duration::from_millis(10));
    let nodes = (0..VALIDATORS)
        .map(|id| {
            let node = PqNode::new(&node_config(SEED, id, VALIDATORS)).expect("config builds");
            (NodeId::dummy(id), SimNode::new(NodeId::dummy(id), node))
        })
        .collect();
    let mut swarm = start_swarm(SEED, network, nodes, parallel_from_env());
    let crashed = NodeId::dummy(CRASHED);
    let handle = swarm.handle(&crashed).unwrap();
    swarm
        .sim()
        .schedule(handle, time_of(crash_at), "crash", |node, _| node.crash());
    swarm
        .sim()
        .schedule(handle, time_of(boot_at), "restart", move |node, ctx| {
            let mut fresh =
                PqNode::new(&node_config(SEED ^ 1, CRASHED, VALIDATORS)).expect("config builds");
            // past every slot a pre-crash vote can be in: two windows ahead
            let guard = SLOT_INTERVAL.checked_mul(200).unwrap() + DELTA + DELTA + DELTA;
            fresh.set_boot_guard(boot_at.checked_add_delta(guard).unwrap());
            node.restart(fresh, ctx);
        });
    run_through(&mut swarm, SLOTS);

    assert_agreement(&swarm);
    swarm.with_node(&crashed, |node| {
        assert_eq!(node.incarnation(), 1);
        assert!(!node.is_down());
        let discarded = node
            .traffic()
            .values()
            .fold(Traffic::default(), |sum, t| sum.plus(t.discarded));
        assert!(discarded.messages > 0);
        let late = deadline_of_slot(SLOTS - 10);
        let rejoined = node.finalized().iter().any(|(_, record)| {
            record.at > boot_at && record.at <= late + TimestampDelta::from_millis(1_000)
        });
        assert!(rejoined, "the restarted node finalized nothing");
    });
}
