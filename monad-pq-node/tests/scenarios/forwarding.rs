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

use std::{collections::BTreeMap, time::Duration};

use bytes::Bytes;
use monad_mcp_common::{Slot, Timestamp, TimestampDelta};
use monad_mcp_ledger::Tx;
use monad_mcp_node::{config::SourceKind, election::Election as _};
use monad_pq_node::{
    PqNode,
    common::NodeId,
    config::PqNodeConfig,
    forward::{TxIngress, TxRoute},
};
use monad_sim_swarm::Network;

use crate::harness::{
    DELTA, LEAD, SLOT_INTERVAL, SimNode, assert_consistent_progress, deadline_of_slot, node_config,
    parallel_from_env, run_through, start_swarm, time_of,
};

const VALIDATORS: u64 = 8;
const SLOTS: u64 = 260;
const SEED: u64 = 0x00F0_4A0D;
const SECOND: TimestampDelta = TimestampDelta::from_millis(1_000);

fn tx(nonce: u64) -> Tx {
    Tx {
        sender: [0x46; 20],
        nonce,
        payload: Bytes::from(format!("forwarded {nonce}")),
        sent_at_ns: 0,
        rpc_received_at_ns: 0,
        mempool_admitted_at_ns: 0,
    }
}

// whom a client hands its tx to
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    // no lane for the next 10 slots
    Idle,
    // its lane ended within the last 3 slots, and none for the next 10
    RotatedOut,
    // seals the first slot a send can reach, but not the next
    LastSlot,
}

#[derive(Debug)]
struct Send {
    at: Timestamp,
    // the first slot whose seal the send can reach
    slot: u64,
    to: u64,
    nonce: u64,
    kind: Kind,
}

// 8 validators, K = 5, 8-slot rotations: client txs go straight to a
// validator that is not, no longer, or only one more slot a proposer. Each
// commits within a second, after at most one forwarding hop; a re-send to
// another validator after the commit is dropped. Duplicates across lanes
// remain possible as in mcp; here every lane commits, so none is requeued
// and each tx commits once
#[test]
fn txs_sent_to_a_non_proposer_commit_within_a_second_after_one_hop() {
    let configs: Vec<_> = (0..VALIDATORS)
        .map(|id| {
            let mut config = node_config(SEED, id, VALIDATORS);
            config.base.proposal.source = SourceKind::Mempool;
            config
        })
        .collect();
    let proposers = configs[0].base.proposer_schedule().unwrap();
    let holds = |node: u64, slot: u64| {
        let lane = proposers.lane_at(Slot(slot), &NodeId::dummy(node));
        lane.unwrap().is_some()
    };
    let idle = |node: u64, slot: u64| (slot..slot + 10).all(|s| !holds(node, s));
    let pick = |kind: Kind, slot: u64| {
        (0..VALIDATORS).find(|n| match kind {
            Kind::Idle => idle(*n, slot),
            Kind::RotatedOut => idle(*n, slot) && (slot - 3..slot).any(|s| holds(*n, s)),
            Kind::LastSlot => holds(*n, slot) && !holds(*n, slot + 1),
        })
    };

    let mut sends = Vec::new();
    for (i, slot) in (20..SLOTS - 50).step_by(3).enumerate() {
        let nonce = i as u64;
        let kind = [Kind::Idle, Kind::RotatedOut, Kind::LastSlot][i % 3];
        let (kind, to) = match pick(kind, slot) {
            Some(to) => (kind, to),
            None => (
                Kind::Idle,
                pick(Kind::Idle, slot).expect("3 of 8 hold no lane"),
            ),
        };
        // the first seal this send can reach is the slot's, at any phase
        let phase = TimestampDelta::from_millis(1 + (nonce * 37) % 99).as_nanos();
        let before = TimestampDelta::from_nanos(LEAD.as_nanos() + DELTA.as_nanos() + phase);
        let at = deadline_of_slot(slot).saturating_sub_delta(before);
        sends.push(Send {
            at,
            slot,
            to,
            nonce,
            kind,
        });
    }
    for kind in [Kind::Idle, Kind::RotatedOut, Kind::LastSlot] {
        assert!(
            sends.iter().any(|send| send.kind == kind),
            "no {kind:?} send"
        );
    }
    // every 5th tx again, 3 s later, to whoever is idle then
    let resends: Vec<Send> = sends
        .iter()
        .filter(|send| send.nonce % 5 == 0)
        .map(|send| {
            let slot = send.slot + 30;
            Send {
                at: send
                    .at
                    .checked_add_delta(SECOND.checked_mul(3).unwrap())
                    .unwrap(),
                slot,
                to: pick(Kind::Idle, slot).expect("3 of 8 hold no lane"),
                nonce: send.nonce,
                kind: Kind::Idle,
            }
        })
        .collect();

    let network = Network::reliable(Duration::from_millis(10));
    let nodes = configs
        .iter()
        .enumerate()
        .map(|(id, config)| {
            let node_id = NodeId::dummy(id as u64);
            let node = PqNode::new(config).expect("config builds");
            (node_id, SimNode::new(node_id, node))
        })
        .collect();
    let mut swarm = start_swarm(SEED, network, nodes, parallel_from_env());
    for send in sends.iter().chain(&resends) {
        let handle = swarm.handle(&NodeId::dummy(send.to)).unwrap();
        let tx = tx(send.nonce);
        swarm
            .sim()
            .schedule(handle, time_of(send.at), "client tx", move |node, ctx| {
                node.submit(&tx, ctx)
            });
    }
    run_through(&mut swarm, SLOTS);

    let all: Vec<NodeId> = (0..VALIDATORS).map(NodeId::dummy).collect();
    assert_consistent_progress(&swarm, &all, Slot(SLOTS - 10));

    // nonce -> (slot, the latest time any node finalized it), per commit
    let mut committed = BTreeMap::<u64, Vec<(Slot, Timestamp)>>::new();
    let views: Vec<_> = all
        .iter()
        .map(|id| swarm.with_node(id, |node| node.finalized().clone()))
        .collect();
    for (slot, record) in &views[0] {
        let at = views
            .iter()
            .filter_map(|view| view.get(slot).map(|record| record.at))
            .max()
            .unwrap();
        for tx in &record.txs {
            committed.entry(tx.nonce).or_default().push((*slot, at));
        }
    }
    for send in &sends {
        let commits = &committed.get(&send.nonce).map(Vec::as_slice).unwrap_or(&[]);
        let [(slot, at)] = commits else {
            panic!("{send:?} committed {} times: {commits:?}", commits.len());
        };
        let latency = at.duration_since(send.at).unwrap();
        assert!(latency < SECOND, "{send:?} took {latency:?} to {slot:?}");
    }
    assert_eq!(committed.len(), sends.len());

    // one hop per tx at most, and none for a re-send of a committed tx: the
    // re-sends land after the commit and within committed_retention_slots
    let forwarded: u64 = all
        .iter()
        .map(|id| swarm.with_node(id, |node| node.forwarded_sent()))
        .sum();
    let idle_sends = sends.iter().filter(|send| send.kind != Kind::LastSlot);
    assert!(forwarded >= idle_sends.count() as u64, "{forwarded}");
    assert!(forwarded <= sends.len() as u64, "{forwarded}");
}

// how a node that has seen no finalized lane routes `tx` sent at `at`
fn pristine_route(config: &PqNodeConfig, at: Timestamp, tx: &Tx) -> TxRoute {
    let epoch = config.base.epoch_manager().unwrap().genesis();
    let mut ingress = TxIngress::new(config.base.node_id, config.forward_config());
    ingress.on_slot_open(Slot(0), deadline_of_slot(0));
    ingress.client(&epoch, at, tx)
}

// 8 validators; one is cut off for good while it holds a lane. Later client
// txs go to validators that will not seal the horizon, whose pick by tx hash
// alone would be the cut-off node while it holds the horizon. Its missed
// lanes, finalized, mark it silent: each tx goes to a live holder and commits
// within a second, and a re-send after the commit is not forwarded again
#[test]
fn txs_whose_pick_is_a_cut_off_holder_go_to_a_live_one() {
    const SLOTS: u64 = 200;

    let configs: Vec<_> = (0..VALIDATORS)
        .map(|id| {
            let mut config = node_config(SEED, id, VALIDATORS);
            config.base.proposal.source = SourceKind::Mempool;
            config
        })
        .collect();
    let proposers = configs[0].base.proposer_schedule().unwrap();
    let holds = |node: u64, slot: u64| {
        let lane = proposers.lane_at(Slot(slot), &NodeId::dummy(node));
        lane.unwrap().is_some()
    };
    let horizon = |node: u64, slot: u64| holds(node, slot) && holds(node, slot + 1);
    // the cut lands while `cut_off` holds a lane for 4 more slots
    let (cut, cut_off) = (20..SLOTS)
        .find_map(|slot| {
            let node = (0..VALIDATORS).find(|n| (slot - 1..slot + 4).all(|s| holds(*n, s)))?;
            Some((slot, node))
        })
        .expect("a node holds 5 slots in a row");
    let live: Vec<NodeId> = (0..VALIDATORS)
        .filter(|n| *n != cut_off)
        .map(NodeId::dummy)
        .collect();

    let mut sends = Vec::new();
    let mut nonce = 0;
    // from a few slots after the cut, so its missed lane finalized everywhere
    let slots = (cut + 8..SLOTS - 50).filter(|s| horizon(cut_off, *s));
    for (i, slot) in slots.step_by(2).enumerate() {
        let phase = TimestampDelta::from_millis(1 + (i as u64 * 37) % 99).as_nanos();
        let before = TimestampDelta::from_nanos(LEAD.as_nanos() + DELTA.as_nanos() + phase);
        let at = deadline_of_slot(slot).saturating_sub_delta(before);
        let mut senders = (0..VALIDATORS).filter(|n| *n != cut_off && !holds(*n, slot));
        let picked = senders.find_map(|to| {
            (nonce..nonce + 200).find_map(|candidate| {
                let route = pristine_route(&configs[to as usize], at, &tx(candidate));
                (route == TxRoute::Forward(NodeId::dummy(cut_off))).then_some((to, candidate))
            })
        });
        let Some((to, picked)) = picked else {
            continue;
        };
        nonce = picked + 1;
        sends.push(Send {
            at,
            slot,
            to,
            nonce: picked,
            kind: Kind::Idle,
        });
    }
    assert!(sends.len() >= 10, "only {} sends", sends.len());
    // each again 3 s later, after its commit, to a live node without a lane
    let resends: Vec<Send> = sends
        .iter()
        .map(|send| {
            let slot = send.slot + 30;
            let to = (0..VALIDATORS)
                .find(|n| *n != cut_off && !holds(*n, slot) && !holds(*n, slot + 1))
                .expect("3 of 8 hold no lane");
            Send {
                at: send
                    .at
                    .checked_add_delta(SECOND.checked_mul(3).unwrap())
                    .unwrap(),
                slot,
                to,
                nonce: send.nonce,
                kind: Kind::Idle,
            }
        })
        .collect();

    let cut_at = deadline_of_slot(cut).saturating_sub_delta(SLOT_INTERVAL);
    let end = deadline_of_slot(SLOTS * 2);
    let network = Network::reliable(Duration::from_millis(10))
        .partition(time_of(cut_at)..time_of(end), [[NodeId::dummy(cut_off)]]);
    let nodes = configs
        .iter()
        .enumerate()
        .map(|(id, config)| {
            let node_id = NodeId::dummy(id as u64);
            let node = PqNode::new(config).expect("config builds");
            (node_id, SimNode::new(node_id, node))
        })
        .collect();
    let mut swarm = start_swarm(SEED, network, nodes, parallel_from_env());
    for send in sends.iter().chain(&resends) {
        let handle = swarm.handle(&NodeId::dummy(send.to)).unwrap();
        let tx = tx(send.nonce);
        swarm
            .sim()
            .schedule(handle, time_of(send.at), "client tx", move |node, ctx| {
                node.submit(&tx, ctx)
            });
    }
    run_through(&mut swarm, SLOTS);
    assert_consistent_progress(&swarm, &live, Slot(SLOTS - 10));

    // nonce -> the time every live node finalized its first commit
    let views: Vec<_> = live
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
    for send in &sends {
        let at = committed.get(&send.nonce);
        let at = at.unwrap_or_else(|| panic!("{send:?} never committed"));
        let latency = at.duration_since(send.at).unwrap();
        assert!(latency < SECOND, "{send:?} took {latency:?}");
    }

    // one hop per send; a re-send of a committed tx is dropped on arrival
    let forwarded: u64 = live
        .iter()
        .map(|id| swarm.with_node(id, |node| node.forwarded_sent()))
        .sum();
    assert!(forwarded <= sends.len() as u64, "{forwarded} forwards");
    assert!(forwarded >= sends.len() as u64, "{forwarded} forwards");
}
