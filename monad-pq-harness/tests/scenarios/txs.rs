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
//! exactly once on every node, whether sent round-robin, to a seeded draw or
//! where the rpc would send it. Two controls: txs sent only to an isolated
//! node miss the commit window once judged, and a tx sent to two lane
//! holders commits twice. The controls also run in-process and on UDP.

use std::collections::BTreeMap;

use monad_pq_harness::prelude::*;

const SEED: u64 = 0x7C5;
const SLOTS: u64 = 64;
const TXS: u64 = 40;

fn every_tx_commits_once_on_every_node(run: &RunView<'_>, needs: &Needs) {
    let injected = needs.injected_txs();
    for node in 0..run.nodes() {
        let mut seen = BTreeMap::new();
        for (_, hash) in run.committed_txs(node) {
            *seen.entry(hash).or_insert(0) += 1;
        }
        for hash in &injected {
            assert_eq!(seen.get(hash), Some(&1), "node {node}");
        }
    }
}

fn mempools(nodes: u64, slots: u64) -> Scenario {
    Scenario::new(Question::Protocol, nodes)
        .seed(SEED)
        .slots(slots)
        .scheme(Scheme::D33LeanSig)
        .source(Source::Mempool)
}

pub(crate) fn client_txs() -> Scenario {
    let window = Offset::deadline(16)..Offset::deadline(40);
    mempools(4, SLOTS)
        .workload(Txs::new(Target::nodes(0..4), window, TXS))
        .max_duplicate_commits(0)
        .check(|run, needs| {
            assert_eq!(needs.injected_txs().len() as u64, TXS);
            every_tx_commits_once_on_every_node(run, needs);
        })
}

fn rpc_like_and_random() -> Scenario {
    let window = Offset::deadline(16)..Offset::deadline(40);
    mempools(4, SLOTS)
        .workload(
            Txs::at_rate(Target::RpcLike, window.clone(), 20)
                .senders(4)
                .size(200),
        )
        .workload(Txs::new(Target::Random, window, 24))
        .max_duplicate_commits(0)
        .check(every_tx_commits_once_on_every_node)
}

fn forwarded_twice() -> Scenario {
    let duplicate = Rule {
        name: "every forwarded tx twice".to_owned(),
        window: Slot(16)..Slot(44),
        matcher: Match::any().kinds(["tx"]),
        action: Action::Duplicate {
            per_million: 1_000_000,
        },
    };
    client_txs().rule(duplicate).check(|run, _| {
        let copies: u64 = (0..run.nodes()).map(|node| run.copies(node)).sum();
        assert!(
            run.acted(0, WireAction::Duplicate) > 0 && copies > 0,
            "{copies}"
        );
    })
}

const ISOLATED: u64 = 0;
const ISOLATION: (u64, u64) = (40, 75);

// node 0 holds a lane through slot 63, node 1 from slot 45: neither forwards here
fn isolated_target(outcome: Outcome) -> Scenario {
    let scenario = mempools(4, 100)
        .isolate(Slot(ISOLATION.0)..Slot(ISOLATION.1), ISOLATED)
        .workload(Txs::new(
            Target::nodes([ISOLATED]),
            Offset::deadline(44)..Offset::deadline(52),
            8,
        ))
        .workload(Txs::new(
            Target::nodes([1]),
            Offset::deadline(46)..Offset::deadline(56),
            10,
        ))
        .outcome(outcome)
        .check(|run, needs| {
            let first_commit = |hash: &[u8; 32]| {
                let ledgers = (0..run.nodes()).flat_map(|node| run.committed_txs(node));
                let commits = ledgers.filter(|(_, committed)| committed == hash);
                commits.map(|(slot, _)| slot.0).min()
            };
            for hash in needs.txs_of(0) {
                let first = first_commit(&hash);
                assert!(first.is_none_or(|slot| slot >= ISOLATION.1), "{first:?}");
            }
            for hash in needs.txs_of(1) {
                let first = first_commit(&hash);
                assert!(first.is_some_and(|slot| slot < ISOLATION.1), "{first:?}");
            }
        });
    match outcome {
        Outcome::ExpectViolation(_) => scenario.judge_scoped_txs(),
        Outcome::Assert | Outcome::Characterize => scenario,
    }
}

// nodes 2 and 3 both hold a lane from slot 29 to 47, so each admits its copy
fn resent_to_two_lane_holders() -> Scenario {
    mempools(4, SLOTS)
        .workload(
            Txs::new(
                Target::nodes([2, 3]),
                Offset::deadline(32)..Offset::deadline(37),
                6,
            )
            .resend(Duration::ZERO, 1),
        )
        .max_duplicate_commits(0)
        .outcome(Outcome::ExpectViolation(Some(Safety::TxDuplicates)))
}

scenario! {
    fn every_client_tx_commits_once_on_every_node() {
        client_txs()
    }

    fn rpc_like_and_random_txs_commit_once_on_every_node() {
        rpc_like_and_random()
    }

    fn txs_to_an_isolated_node_are_scoped_out_and_the_rest_judged() {
        isolated_target(Outcome::Assert)
    }

    fn txs_to_an_isolated_node_miss_the_commit_window_when_judged() {
        isolated_target(Outcome::ExpectViolation(Some(Safety::TxCommitted)))
    }

    fn every_forwarded_tx_delivered_twice_still_commits_once() {
        forwarded_twice()
    }

    fn every_forwarded_tx_delivered_twice_still_commits_once_in_process() {
        forwarded_twice().pin(Backend::InProcess)
    }

    fn every_forwarded_tx_delivered_twice_still_commits_once_on_udp() {
        forwarded_twice().pin(Backend::Udp)
    }

    fn a_tx_sent_to_two_lane_holders_commits_twice() {
        resent_to_two_lane_holders()
    }

    fn rpc_like_and_random_txs_commit_once_on_every_node_in_process() {
        rpc_like_and_random().pin(Backend::InProcess)
    }

    fn txs_to_an_isolated_node_miss_the_commit_window_when_judged_in_process() {
        isolated_target(Outcome::ExpectViolation(Some(Safety::TxCommitted))).pin(Backend::InProcess)
    }

    fn a_tx_sent_to_two_lane_holders_commits_twice_in_process() {
        resent_to_two_lane_holders().pin(Backend::InProcess)
    }

    fn txs_to_an_isolated_node_miss_the_commit_window_when_judged_on_udp() {
        isolated_target(Outcome::ExpectViolation(Some(Safety::TxCommitted))).pin(Backend::Udp)
    }

    fn a_tx_sent_to_two_lane_holders_commits_twice_on_udp() {
        resent_to_two_lane_holders().pin(Backend::Udp)
    }
}
