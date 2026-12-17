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

//! Chain Sync catch-up: a validator boots after more slots than a Cadence
//! window (100) and fewer than the peers' Chain Sync retention (4000). Its
//! peers closed those slots long ago, so it cannot finalize them itself:
//! it pulls their metablocks (and proposals) from the peers and emits the
//! same BlockEntries, committed by Chain Sync.

use monad_pq_api::{CommitPath, NodeId, Slot};
use monad_pq_harness::sim::{
    assert_blocks_agree, assert_no_equivocation, assert_parallel_matches, at_deadline, end_of,
    reliable, restart_at, run_digest, start_swarm, summarize, validator,
};
use monad_sim_swarm::Parallel;

const SEED: u64 = 0xCA7C;
const BOOT: u64 = 130;
const SLOTS: u64 = 170;

fn run(validators: u64, parallel: Option<Parallel<NodeId>>) -> u64 {
    let late = NodeId::dummy(validators - 1);
    let nodes = (0..validators)
        .map(|id| {
            let node = validator(SEED, id, validators);
            if NodeId::dummy(id) == late {
                node.start_down()
            } else {
                node
            }
        })
        .collect();
    let mut swarm = start_swarm(SEED, reliable(), nodes, parallel);
    restart_at(&mut swarm, late, at_deadline(BOOT));
    swarm.run_until_time(end_of(SLOTS));
    let summary = summarize(&format!("catchup {validators}"), &swarm);

    assert_blocks_agree(&swarm, Slot(SLOTS));
    assert_no_equivocation(&swarm);
    swarm.with_node(&late, |node| {
        // the slots before the boot came from Chain Sync, not from Cadence
        let pulled = node.blocks_on(CommitPath::ChainSync);
        assert!(
            (0..BOOT - 10).map(Slot).all(|slot| pulled.contains(&slot)),
            "pulled {pulled:?}\n{summary}"
        );
        assert!(node.commits().range(..Slot(BOOT - 10)).next().is_none());
        // and Cadence commits again once it is caught up
        assert!(
            node.commits().range(Slot(BOOT + 10)..).count() >= 10,
            "{summary}"
        );
        // the mechanism: metablocks and proposals were requested and served
        for kind in ["metablock-req", "proposal-req"] {
            assert!(node.sent(kind) > 0, "no {kind} sent\n{summary}");
        }
        for kind in ["metablock-resp", "proposal-resp"] {
            assert!(node.delivered(kind) > 0, "no {kind} delivered\n{summary}");
        }
    });
    run_digest(&swarm)
}

#[test]
fn a_late_validator_catches_up_by_chain_sync() {
    assert_parallel_matches(|parallel| run(4, parallel));
}

#[test]
fn eight_validators_late_one() {
    assert_parallel_matches(|parallel| run(8, parallel));
}
