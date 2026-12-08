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

//! A node restarted without persisted votes is passive in the slots that
//! may have started before its boot (design §7): it holds no lane there, so
//! client txs handed to it go to a live holder.

use std::{collections::BTreeMap, time::Duration};

use bytes::Bytes;
use monad_mcp_common::{Slot, Timestamp, TimestampDelta};
use monad_mcp_ledger::Tx;
use monad_mcp_node::{config::SourceKind, election::Election as _};
use monad_pq_chorus::{Evidence, schedule::Start};
use monad_pq_node::{PqNode, common::NodeId};
use monad_sim_swarm::Network;

use crate::harness::{
    DELTA, LEAD, SimNode, assert_consistent_progress, deadline_of_slot, node_config,
    parallel_from_env, run_through, start_swarm, time_of,
};

const VALIDATORS: u64 = 8;
const SLOTS: u64 = 160;
const SEED: u64 = 0xB007_6A2D;
const GUARDED: u64 = 0;
// the first slot that starts after the boot plus the clock skew
const FIRST_ACTING: u64 = 80;
// lanes ramp up until slot 37: before, a lone holder has no one to forward to
const FIRST_SEND: u64 = 40;

fn tx(nonce: u64) -> Tx {
    Tx {
        sender: [0x42; 20],
        nonce,
        payload: Bytes::from(format!("guarded {nonce}")),
        sent_at_ns: 0,
        rpc_received_at_ns: 0,
        mempool_admitted_at_ns: 0,
    }
}

// 8 validators; node 0 runs from genesis as a restart whose boot lies
// ahead, so it is passive through slot 79. Client txs handed to
// it while it would otherwise hold the horizon each commit within a second,
// it signs no conflicting vote, and every node finalizes every slot
#[test]
fn txs_sent_to_a_guarded_node_commit_through_a_live_holder() {
    let configs: Vec<_> = (0..VALIDATORS)
        .map(|id| {
            let mut config = node_config(SEED, id, VALIDATORS);
            config.base.proposal.source = SourceKind::Mempool;
            config
        })
        .collect();
    let proposers = configs[0].base.proposer_schedule().unwrap();
    let holds = |slot: u64| {
        let lane = proposers.lane_at(Slot(slot), &NodeId::dummy(GUARDED));
        lane.unwrap().is_some()
    };

    let sends: Vec<(Timestamp, u64)> = (FIRST_SEND..FIRST_ACTING - 2)
        .filter(|slot| holds(*slot) && holds(slot + 1))
        .enumerate()
        .map(|(nonce, slot)| {
            let phase = TimestampDelta::from_millis(1 + (nonce as u64 * 37) % 99).as_nanos();
            let before = TimestampDelta::from_nanos(LEAD.as_nanos() + DELTA.as_nanos() + phase);
            (
                deadline_of_slot(slot).saturating_sub_delta(before),
                nonce as u64,
            )
        })
        .collect();
    assert!(sends.len() >= 3, "only {} sends", sends.len());

    let network = Network::reliable(Duration::from_millis(10));
    let nodes = configs
        .iter()
        .enumerate()
        .map(|(id, config)| {
            let node_id = NodeId::dummy(id as u64);
            let node = if id as u64 == GUARDED {
                // start(79) = D_79 − lead; the skew is Δ
                let boot = deadline_of_slot(FIRST_ACTING - 1)
                    .saturating_sub_delta(LEAD + DELTA)
                    .checked_add_delta(TimestampDelta::from_millis(1))
                    .unwrap();
                let start = Start::Restart { cap: Slot(0), boot };
                PqNode::starting(config, start, Timestamp::GENESIS)
            } else {
                PqNode::new(config)
            }
            .expect("config builds");
            (node_id, SimNode::new(node_id, node))
        })
        .collect();
    let mut swarm = start_swarm(SEED, network, nodes, parallel_from_env());
    let guarded = NodeId::dummy(GUARDED);
    for (at, nonce) in &sends {
        let handle = swarm.handle(&guarded).unwrap();
        let tx = tx(*nonce);
        swarm
            .sim()
            .schedule(handle, time_of(*at), "client tx", move |node, ctx| {
                node.submit(&tx, ctx)
            });
    }
    run_through(&mut swarm, SLOTS);

    let all: Vec<NodeId> = (0..VALIDATORS).map(NodeId::dummy).collect();
    assert_consistent_progress(&swarm, &all, Slot(SLOTS - 10));

    // nonce -> the latest time any node finalized its first commit. The
    // passive node learns a non-empty slot from its peers' Finalized and
    // retrieves its lanes through DA only then: later, by about 4Δ
    let views: Vec<_> = all
        .iter()
        .map(|id| swarm.with_node(id, |node| node.finalized().clone()))
        .collect();
    let mut committed = BTreeMap::<u64, Timestamp>::new();
    for (slot, record) in &views[0] {
        let at = views
            .iter()
            .filter_map(|view| view.get(slot).map(|record| record.at))
            .max()
            .unwrap();
        for tx in &record.txs {
            committed.entry(tx.nonce).or_insert(at);
        }
    }
    for (sent, nonce) in &sends {
        let at = committed
            .get(nonce)
            .unwrap_or_else(|| panic!("tx {nonce} never committed"));
        let latency = at.duration_since(*sent).unwrap();
        assert!(
            latency < TimestampDelta::from_millis(1_000),
            "tx {nonce} took {latency:?}"
        );
    }
    let forwarded = swarm.with_node(&guarded, |node| node.forwarded_sent());
    assert!(forwarded >= sends.len() as u64, "{forwarded}");

    for id in &all {
        let evidence = swarm.with_node(id, |node| node.evidence().to_vec());
        for (slot, found) in evidence {
            let signer = match &found {
                Evidence::ConflictingVotes { signer, .. }
                | Evidence::ConflictingPathVotes { signer, .. } => Some(*signer),
                _ => None,
            };
            assert_ne!(
                signer,
                Some(guarded),
                "{id:?} holds a conflict of the guarded node at {slot:?}"
            );
        }
    }
}
