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

//! The mcp ledger dir, unchanged, so monad-mcp-explorer and monad-mcp-rpc
//! read a PQ validator's blocks as they read an mcp node's.
//!
//! deviation(F-ledger-meta): a block of the dir needs the slot's deadline,
//! finalization time, path and the proposer of each lane; BlockEntry and
//! ExecutionBlock carry none of them. `LedgerMeta` is a side table the node
//! fills from Cadence's events: Opened (deadline), SpeculativeCommit (fast
//! block time), Commit (time on the node clock, path), and the EpochHandle
//! (proposers). A slot committed by Chain Sync has no Commit: its path is
//! `CommitPath::ChainSync` and its time the emission time; a slot this node
//! never opened takes the deadline the conductor's formula gives.

use std::collections::BTreeMap;

use bytes::Bytes;
use monad_mcp_ledger::{CommittedLane, NewBlock, NewLane};
use monad_pq_api::{
    CommitPath, EpochHandle, NodeId, Slot, SlotLifecycle, Timestamp, chain_sync::BlockEntry,
};
use monad_pq_cadence::conductor::ConductorConfig;
use monad_pq_proposing::finalization_path;

use super::router::Observation;

// A BlockEntry with what the ledger dir needs beside it.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct LedgerRecord {
    pub entry: BlockEntry,
    pub deadline: Timestamp,
    // Cadence's Commit here, or the emission for a Chain Sync slot
    pub finalized_at: Timestamp,
    pub path: CommitPath,
    // Cadence's speculative commit, on the fast path
    pub fast_block_at: Option<Timestamp>,
    pub proposers: Vec<Option<NodeId>>,
}

const MAX_PENDING_SLOTS: usize = 4096;

#[derive(Default)]
struct SlotMeta {
    deadline: Option<Timestamp>,
    speculated_at: Option<Timestamp>,
    committed: Option<(Timestamp, CommitPath)>,
}

pub struct LedgerMeta {
    conductor: ConductorConfig,
    epoch_handle: EpochHandle,
    slots: BTreeMap<Slot, SlotMeta>,
    // every slot below is recorded; later events for them are stale
    next: Slot,
}

impl LedgerMeta {
    pub fn new(conductor: ConductorConfig, epoch_handle: EpochHandle) -> Self {
        Self {
            conductor,
            epoch_handle,
            slots: BTreeMap::new(),
            next: Slot::FIRST,
        }
    }

    pub fn set_epoch(&mut self, epoch_handle: EpochHandle) {
        self.epoch_handle = epoch_handle;
    }

    pub fn observe(&mut self, now: Timestamp, observation: &Observation) {
        let (slot, update): (Slot, &dyn Fn(&mut SlotMeta)) = match observation {
            Observation::Lifecycle(SlotLifecycle::Opened { slot, deadline }) => {
                (*slot, &|meta| meta.deadline = Some(*deadline))
            }
            Observation::SpeculativeCommit(slot, _) => {
                (*slot, &|meta| meta.speculated_at = Some(now))
            }
            Observation::Commit(slot, _, path) => {
                // a recovered node replays its Commits: the first one counts
                (*slot, &|meta| {
                    meta.committed.get_or_insert((now, *path));
                })
            }
            Observation::Lifecycle(_) | Observation::BlockEntry(_) | Observation::Executed(_) => {
                return;
            }
        };
        if slot < self.next {
            return;
        }
        update(self.slots.entry(slot).or_default());
        // a stalled emission must not grow the table: the newest slot (the
        // last to be recorded) then falls back to the Chain Sync defaults
        if self.slots.len() > MAX_PENDING_SLOTS {
            self.slots.pop_last();
        }
    }

    // A slot below the last recorded one comes again after a restart of
    // Chain Sync; it is recorded again from what is left (the dir keeps the
    // first copy).
    pub fn record(&mut self, now: Timestamp, entry: BlockEntry) -> LedgerRecord {
        let slot = entry.slot;
        let meta = self.slots.remove(&slot).unwrap_or_default();
        if slot >= self.next {
            self.next = slot.checked_next().expect("in range");
            self.slots = self.slots.split_off(&self.next);
        }
        let (finalized_at, path) = meta.committed.unwrap_or((now, CommitPath::ChainSync));
        let proposers = match self.epoch_handle.proposers_at(slot) {
            Ok(set) => entry
                .entries
                .indices()
                .map(|lane| set.proposer(lane))
                .collect(),
            Err(_) => {
                tracing::warn!(slot = slot.0, "no proposers for the ledger");
                vec![None; entry.entries.as_slice().len()]
            }
        };
        LedgerRecord {
            deadline: meta
                .deadline
                .unwrap_or_else(|| self.conductor.deadline_of(slot)),
            finalized_at,
            path,
            fast_block_at: meta.speculated_at.filter(|_| path == CommitPath::Fast),
            proposers,
            entry,
        }
    }
}

// lane payloads are the proposal bytes (the mcp batch format of the mcp
// proposing sources); the proof is the RLP of the metablock, opaque there
pub fn new_block(record: &LedgerRecord) -> NewBlock {
    let BlockEntry {
        slot,
        entries,
        proposals,
        ..
    } = &record.entry;
    let lanes = entries
        .iter()
        .zip(proposals.iter())
        .zip(&record.proposers)
        .map(|((entry, payload), proposer)| NewLane {
            proposer: proposer.map(u64::from),
            committed: entry
                .pid()
                .zip(payload.clone())
                .map(|(pid, payload)| CommittedLane {
                    pid: *pid.as_bytes(),
                    payload,
                }),
        })
        .collect();
    let proof = alloy_rlp::encode(entries);
    NewBlock {
        slot: slot.0,
        deadline_ns: Some(record.deadline.as_nanos()),
        finalized_at_ns: record.finalized_at.as_nanos(),
        // deviation(F-path): the dir knows Fast | Fallback only
        path: finalization_path(record.path),
        fast_block_at_ns: record.fast_block_at.map(Timestamp::as_nanos),
        lane_decoded_at_ns: Vec::new(),
        lanes,
        proof: Bytes::from(proof),
    }
}

pub fn log_record(record: &LedgerRecord) {
    let shape: String = record
        .entry
        .entries
        .iter()
        .map(|entry| if entry.is_included() { '+' } else { '-' })
        .collect();
    tracing::info!(
        slot = record.entry.slot.0,
        block = %shape,
        at = record.finalized_at.as_nanos(),
        path = ?record.path,
        "finalized"
    );
}

#[cfg(test)]
mod tests {
    use monad_mcp_ledger::{FinalizationPath, LedgerReader, LedgerWriter};
    use monad_mcp_node::config::NodeConfig;
    use monad_pq_api::{Entry, Lanes, TimestampDelta, chain_sync::ChainHash};

    use super::*;
    use crate::config::Config;

    fn meta() -> LedgerMeta {
        let node = NodeConfig::single_node(0, Timestamp::from_millis(1_000), "unused");
        let config = Config::new(node);
        let epoch_handle = config.node.epoch_manager().unwrap().genesis();
        LedgerMeta::new(config.conductor().unwrap(), epoch_handle)
    }

    fn entry(slot: u64) -> BlockEntry {
        BlockEntry {
            slot: Slot(slot),
            entries: Lanes::from_vec(vec![Entry::Excluded]).unwrap(),
            proposals: Lanes::from_vec(vec![None]).unwrap(),
            chain_hash: ChainHash([slot as u8; 32]),
        }
    }

    #[test]
    fn a_commit_gives_the_path_and_time_and_chain_sync_fills_the_rest() {
        let mut meta = meta();
        let at = |ms| Timestamp::from_millis(ms);
        let deadline = at(1_100);
        let opened = SlotLifecycle::Opened {
            slot: Slot(1),
            deadline,
        };
        meta.observe(at(500), &Observation::Lifecycle(opened));
        let metablock = entry(1).entries;
        meta.observe(
            at(1_150),
            &Observation::SpeculativeCommit(Slot(1), metablock.clone()),
        );
        let commit = Observation::Commit(Slot(1), metablock, CommitPath::Fast);
        meta.observe(at(1_200), &commit);
        // a replay after recovery does not move the time
        meta.observe(at(9_000), &commit);

        let record = meta.record(at(1_300), entry(1));
        assert_eq!(record.deadline, deadline);
        assert_eq!(record.finalized_at, at(1_200));
        assert_eq!(record.path, CommitPath::Fast);
        assert_eq!(record.fast_block_at, Some(at(1_150)));
        assert_eq!(record.proposers.len(), 1);

        // a slot pulled by Chain Sync: no Opened, no Commit
        let record = meta.record(at(2_000), entry(2));
        assert_eq!(record.path, CommitPath::ChainSync);
        assert_eq!(record.finalized_at, at(2_000));
        let interval = TimestampDelta::from_millis(100);
        assert_eq!(
            record.deadline,
            at(1_000).checked_add_deltas(interval, 2).unwrap()
        );
        // stale events below the recorded slots are dropped
        meta.observe(at(2_100), &Observation::Lifecycle(opened));
        assert!(meta.slots.is_empty());

        // a stalled emission keeps the table bounded, the next slots to record kept
        let last = 3 + MAX_PENDING_SLOTS as u64 * 2;
        for slot in 3..=last {
            let opened = SlotLifecycle::Opened {
                slot: Slot(slot),
                deadline,
            };
            meta.observe(at(2_200), &Observation::Lifecycle(opened));
        }
        assert_eq!(meta.slots.len(), MAX_PENDING_SLOTS);
        let kept = |slot: u64| meta.slots.contains_key(&Slot(slot));
        assert!(kept(3) && kept(2 + MAX_PENDING_SLOTS as u64));
        assert!(!kept(last));
    }

    #[test]
    fn a_record_writes_a_block_the_mcp_reader_reads() {
        let dir = tempfile::tempdir().unwrap();
        let writer = LedgerWriter::open(dir.path()).unwrap();
        let mut meta = meta();
        for slot in 0..3 {
            let record = meta.record(Timestamp::from_millis(2_000 + slot), entry(slot));
            let block = new_block(&record);
            assert_eq!(block.path, FinalizationPath::Fallback);
            writer.write(&block).unwrap();
        }
        assert_eq!(LedgerReader::new(dir.path()).scan().unwrap(), vec![0, 1, 2]);
    }
}
