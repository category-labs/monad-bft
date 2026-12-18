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

use monad_pq_harness::{prelude::*, sim::restart_at};

const SEED: u64 = 0xCA7C;
const BOOT: u64 = 130;
const SLOTS: u64 = 170;

fn late_start(validators: u64) -> Scenario {
    let late = validators - 1;
    Scenario::new(Question::Protocol, validators)
        .seed(SEED)
        .slots(SLOTS)
        .scheme(Scheme::D33LeanSig)
        .sim_node(late, |spec| spec.validator().start_down())
        .sim_at(Slot(BOOT), move |swarm, _| {
            restart_at(swarm, NodeId::dummy(late), at_deadline(BOOT))
        })
        .sim_check(move |swarm, _| {
            let summary = summarize(&format!("catchup {validators}"), swarm);
            assert_blocks_agree(swarm, Slot(SLOTS));
            swarm.with_node(&NodeId::dummy(late), |node| {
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
        })
}

scenario! {
    fn a_late_validator_catches_up_by_chain_sync() {
        late_start(4)
    }

    fn eight_validators_late_one() {
        late_start(8)
    }
}
