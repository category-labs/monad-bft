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

use std::collections::BTreeMap;

use monad_pq_api::{CommitPath, Entry, Metablock, NodeId, Slot, Timestamp, chain_sync::BlockEntry};
use monad_sim_swarm::{Parallel, Swarm};
use rapidhash::v3::{DEFAULT_RAPID_SECRETS, RapidStreamHasherV3};

use super::SimNode;

// a digest of the run: per node, the emitted BlockEntries and every
// delivered message with its time, hashed over explicit bytes
fn path_code(path: CommitPath) -> u8 {
    match path {
        CommitPath::Fast => 0,
        CommitPath::Coda => 1,
        CommitPath::HaltingGadget => 2,
        CommitPath::ChainSync => 3,
    }
}

pub fn run_digest(swarm: &Swarm<SimNode>) -> u64 {
    let mut hasher = RapidStreamHasherV3::new(&DEFAULT_RAPID_SECRETS);
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            hasher.write(&u64::from(id).to_le_bytes());
            for (slot, record) in &node.blocks {
                hasher.write(&slot.0.to_le_bytes());
                hasher.write(&record.entry.chain_hash.0);
                for entry in record.entry.entries.iter() {
                    match entry {
                        Entry::Included(pid) => {
                            hasher.write(&[1]);
                            hasher.write(pid.as_bytes());
                        }
                        Entry::Excluded => hasher.write(&[0]),
                    }
                }
                // the ledger dir's metadata of the block
                hasher.write(&[path_code(record.path)]);
                hasher.write(&record.deadline.as_nanos().to_le_bytes());
                hasher.write(&record.finalized_at.as_nanos().to_le_bytes());
                let fast = record.fast_block_at.map_or(0, Timestamp::as_nanos);
                hasher.write(&fast.to_le_bytes());
                for proposer in &record.proposers {
                    let proposer = proposer.map_or(u64::MAX, u64::from);
                    hasher.write(&proposer.to_le_bytes());
                }
            }
            for (slot, (_, path, _)) in &node.commits {
                hasher.write(&slot.0.to_le_bytes());
                hasher.write(&[path_code(*path)]);
            }
            hasher.write(&node.agreed_cap.0.to_le_bytes());
            hasher.write(&node.exec_cap.0.to_le_bytes());
            if let Some(state) = node.executed {
                hasher.write(&state.slot.0.to_le_bytes());
                hasher.write(&state.state_root.0);
            }
            hasher.write(&node.unroutable.to_le_bytes());
            hasher.write(&node.delivery_hasher.finish().to_le_bytes());
        });
    }
    hasher.finish()
}

// every node emitted every slot below `horizon`, all with the same entry
pub fn assert_blocks_agree(swarm: &Swarm<SimNode>, horizon: Slot) -> BTreeMap<Slot, BlockEntry> {
    assert_blocks_agree_from(swarm, horizon, |_| Slot::FIRST)
}

// every node emitted every slot from `first(node)` below `horizon`, all
// with the same entry (a state-synced node has none below its anchor)
pub fn assert_blocks_agree_from(
    swarm: &Swarm<SimNode>,
    horizon: Slot,
    first: impl Fn(NodeId) -> Slot,
) -> BTreeMap<Slot, BlockEntry> {
    let mut seen: BTreeMap<Slot, BlockEntry> = BTreeMap::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            // every send resolved to recipients (none silently dropped)
            assert_eq!(node.unroutable, 0, "node {id:?} dropped unroutable sends");
            for slot in (first(id).0..horizon.0).map(Slot) {
                let record = node
                    .blocks
                    .get(&slot)
                    .unwrap_or_else(|| panic!("node {id:?} has no block for {slot:?}"));
                let first = seen.entry(slot).or_insert_with(|| record.entry.clone());
                assert_eq!(first, &record.entry, "node {id:?} disagrees on {slot:?}");
            }
        });
    }
    seen
}

// every slot that more than one node emitted has the same entry at all of
// them; no node has to have emitted any (agreement without progress)
pub fn assert_emitted_blocks_agree(swarm: &Swarm<SimNode>) {
    let mut seen: BTreeMap<Slot, (NodeId, BlockEntry)> = BTreeMap::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for (slot, record) in &node.blocks {
                let (first, agreed) = seen.entry(*slot).or_insert((id, record.entry.clone()));
                assert_eq!(
                    agreed, &record.entry,
                    "{id:?} and {first:?} emitted {slot:?}"
                );
            }
        });
    }
}

// every node committed every slot below `horizon` through Cadence on `path`
pub fn assert_committed_on(swarm: &Swarm<SimNode>, horizon: Slot, path: CommitPath) {
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for slot in (0..horizon.0).map(Slot) {
                let committed = node.commits.get(&slot).map(|(_, path, _)| *path);
                assert_eq!(committed, Some(path), "node {id:?} at {slot:?}");
            }
        });
    }
}

// every slot that more than one node committed through Cadence has the same
// metablock at all of them
pub fn assert_commits_agree(swarm: &Swarm<SimNode>) {
    let mut seen: BTreeMap<Slot, (NodeId, Metablock)> = BTreeMap::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for (slot, (metablock, ..)) in &node.commits {
                let (first, agreed) = seen.entry(*slot).or_insert((id, metablock.clone()));
                assert_eq!(agreed, metablock, "{id:?} and {first:?} committed {slot:?}");
            }
        });
    }
}

// no node sent two different votes under one key, over all incarnations
pub fn assert_no_equivocation(swarm: &Swarm<SimNode>) {
    for id in swarm.node_ids() {
        let equivocations = swarm.with_node(&id, |node| node.equivocations());
        assert!(
            equivocations.is_empty(),
            "node {id:?} equivocated on {equivocations:?}"
        );
    }
}

// a scenario's run is the same sequential and on 1 and 4 threads
pub fn assert_parallel_matches(run: impl Fn(Option<Parallel<NodeId>>) -> u64) -> u64 {
    let sequential = run(None);
    for threads in [1, 4] {
        let parallel = Parallel::default().threads(threads);
        assert_eq!(run(Some(parallel)), sequential, "{threads} threads");
    }
    sequential
}

// prints `describe` when PQ_SIM_VERBOSE is set, and returns it
pub fn summarize(name: &str, swarm: &Swarm<SimNode>) -> String {
    let summary = describe(swarm);
    if std::env::var_os("PQ_SIM_VERBOSE").is_some() {
        eprintln!("== {name}\n{summary}");
    }
    summary
}

// a summary line of each node, for failing scenarios
pub fn describe(swarm: &Swarm<SimNode>) -> String {
    let mut lines = Vec::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            let paths: Vec<String> = [
                CommitPath::Fast,
                CommitPath::Coda,
                CommitPath::HaltingGadget,
                CommitPath::ChainSync,
            ]
            .into_iter()
            .map(|path| format!("{path:?}={}", node.committed_on(path).len()))
            .collect();
            lines.push(format!(
                "{id:?}: commits {} ({}) blocks {} last {:?} cap {:?} coda-view {:?} resent {} \
                 incarnation {}",
                node.commits.len(),
                paths.join(" "),
                node.blocks.len(),
                node.blocks.keys().next_back(),
                node.agreed_cap,
                node.max_coda_view(),
                node.resent,
                node.incarnation,
            ));
        });
    }
    lines.join("\n")
}
