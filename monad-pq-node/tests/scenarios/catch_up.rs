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

//! Validators cut off for many slots catch up slot by slot: no slot is
//! skipped, so every ledger is gapless.

use std::time::Duration;

use monad_mcp_common::{Slot, Timestamp};
use monad_mcp_node::config::SourceKind;
use monad_pq_node::{PqNode, common::NodeId};
use monad_sim_swarm::Network;

use crate::harness::{
    SimNode, assert_consistent_progress, node_config, parallel_from_env, run_through, start_swarm,
    time_of,
};

// 2 of 8 validators cut off for 4 s (40 slots): the 6 others keep the
// quorum; once healed, the pair learns the backlog from the Finalized
// served on its Status and appends it in order. Every node holds every
// slot below the horizon (the collector releases in slot order, see its
// unit tests), and nobody diverges
#[test]
fn a_partition_heals_by_catching_up_without_gaps() {
    const VALIDATORS: u64 = 8;
    const SLOTS: u64 = 120;
    const HORIZON: Slot = Slot(SLOTS - 10);
    const SEED: u64 = 0xC0FFEE;

    let cut = time_of(Timestamp::from_millis(2_000))..time_of(Timestamp::from_millis(6_000));
    let all: Vec<NodeId> = (0..VALIDATORS).map(NodeId::dummy).collect();
    let (rest, isolated) = all.split_at(6);
    let network = Network::reliable(Duration::from_millis(10))
        .partition(cut, [rest.to_vec(), isolated.to_vec()]);
    let nodes = all
        .iter()
        .map(|&id| {
            let mut config = node_config(SEED, u64::from(id), VALIDATORS);
            config.base.proposal.source = SourceKind::Mempool;
            let node = PqNode::new(&config).expect("config builds");
            (id, SimNode::new(id, node))
        })
        .collect();
    let mut swarm = start_swarm(SEED, network, nodes, parallel_from_env());
    run_through(&mut swarm, SLOTS);

    assert_consistent_progress(&swarm, &all, HORIZON);
    for id in &all {
        let finalized = swarm.with_node(id, |node| node.finalized().clone());
        let missing: Vec<u64> = (0..HORIZON.0)
            .filter(|&slot| !finalized.contains_key(&Slot(slot)))
            .collect();
        assert!(missing.is_empty(), "{id:?} misses {missing:?}");
    }
}

// FS-23: 2 of 8 cut off for 15 s (150 slots, three times the old DA
// retention of 50): the pair learns the backlog's metablocks from the
// served Finalized and then pulls every committed payload from peers,
// which keep them as long as they keep the Finalized. No slot goes to the
// ledger header-only
#[test]
fn a_long_backlog_is_caught_up_with_every_payload() {
    const VALIDATORS: u64 = 8;
    const SLOTS: u64 = 250;
    const HORIZON: Slot = Slot(SLOTS - 10);
    const SEED: u64 = 0xFEED;

    let cut = time_of(Timestamp::from_millis(2_000))..time_of(Timestamp::from_millis(17_000));
    let all: Vec<NodeId> = (0..VALIDATORS).map(NodeId::dummy).collect();
    let (rest, isolated) = all.split_at(6);
    let network = Network::reliable(Duration::from_millis(10))
        .partition(cut, [rest.to_vec(), isolated.to_vec()]);
    let nodes = all
        .iter()
        .map(|&id| {
            let config = node_config(SEED, u64::from(id), VALIDATORS);
            let node = PqNode::new(&config).expect("config builds");
            (id, SimNode::new(id, node))
        })
        .collect();
    let mut swarm = start_swarm(SEED, network, nodes, parallel_from_env());
    run_through(&mut swarm, SLOTS);

    assert_consistent_progress(&swarm, &all, HORIZON);
    for id in &all {
        let finalized = swarm.with_node(id, |node| node.finalized().clone());
        let headers_only: Vec<u64> = (0..HORIZON.0)
            .filter(|&slot| finalized.get(&Slot(slot)).is_none_or(|f| f.unresolved > 0))
            .collect();
        assert!(
            headers_only.is_empty(),
            "{id:?} lacks payloads of {headers_only:?}"
        );
    }
    let committed = swarm.with_node(&isolated[0], |node| {
        (20..170)
            .filter(|&slot| {
                node.finalized()[&Slot(slot)]
                    .pattern
                    .as_ref()
                    .into_indexed_iter()
                    .any(|(_, pid)| pid.is_some())
            })
            .count()
    });
    assert!(committed > 100, "the backlog carries payloads: {committed}");
}
