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

//! Client transactions on mempool proposers: every injected tx commits
//! exactly once on every node.

use std::collections::BTreeMap;

use monad_pq_harness::prelude::*;

const SEED: u64 = 0x7C5;
const SLOTS: u64 = 64;
const TXS: u64 = 40;

scenario! {
    fn every_client_tx_commits_once_on_every_node() {
        Scenario::new(Question::Protocol, 4)
            .seed(SEED)
            .slots(SLOTS)
            .scheme(Scheme::D33LeanSig)
            .source(Source::Mempool)
            .txs(0..4, Offset::deadline(16)..Offset::deadline(40), TXS)
            .sim_check(|swarm, needs| {
                let injected = needs.injected_txs();
                assert_eq!(injected.len() as u64, TXS);
                for id in swarm.node_ids() {
                    let mut seen = BTreeMap::new();
                    for (_, hash) in swarm.with_node(&id, SimNode::committed_txs) {
                        *seen.entry(hash).or_insert(0) += 1;
                    }
                    for hash in &injected {
                        assert_eq!(seen.get(hash), Some(&1), "node {id:?}");
                    }
                }
            })
    }
}
