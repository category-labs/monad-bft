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

use std::{collections::BTreeMap, fmt, ops::Range, time::Duration};

use monad_pq_api::{CommitPath, Entry, Metablock, Slot, Timestamp, chain_sync::BlockEntry};
use monad_pq_coda::View;
use serde::Serialize;

use crate::configgen::{GENESIS_DEADLINE, SLOT_INTERVAL};

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PathMix {
    pub fast: u64,
    pub coda: u64,
    pub gadget: u64,
    pub chain_sync: u64,
    pub coda_rate: f64,
    pub gadget_rate: f64,
    pub chain_sync_rate: f64,
}

impl PathMix {
    pub fn of(paths: impl IntoIterator<Item = CommitPath>) -> Self {
        let (mut fast, mut coda, mut gadget, mut chain_sync) = (0, 0, 0, 0);
        for path in paths {
            match path {
                CommitPath::Fast => fast += 1,
                CommitPath::Coda => coda += 1,
                CommitPath::HaltingGadget => gadget += 1,
                CommitPath::ChainSync => chain_sync += 1,
            }
        }
        let total = (fast + coda + gadget + chain_sync).max(1) as f64;
        Self {
            fast,
            coda,
            gadget,
            chain_sync,
            coda_rate: coda as f64 / total,
            gadget_rate: gadget as f64 / total,
            chain_sync_rate: chain_sync as f64 / total,
        }
    }

    pub fn total(&self) -> u64 {
        self.fast + self.coda + self.gadget + self.chain_sync
    }
}

impl fmt::Display for PathMix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Fast {} Coda {} HaltingGadget {} ChainSync {} (coda_rate {:.3}, gadget_rate {:.3}, \
             chain_sync_rate {:.3})",
            self.fast,
            self.coda,
            self.gadget,
            self.chain_sync,
            self.coda_rate,
            self.gadget_rate,
            self.chain_sync_rate
        )
    }
}

pub(crate) fn all_excluded(metablock: &Metablock) -> bool {
    metablock.iter().all(|entry| *entry == Entry::Excluded)
}

pub fn deadline_of_slot(slot: u64) -> Timestamp {
    GENESIS_DEADLINE
        .checked_add_deltas(SLOT_INTERVAL, slot)
        .expect("in range")
}

pub(crate) fn deadline(slot: u64) -> Duration {
    let deadline = deadline_of_slot(slot).as_nanos();
    Duration::from_nanos(u64::try_from(deadline).expect("a deadline fits"))
}

#[derive(Debug)]
pub(crate) struct Equivocated {
    pub slot: Slot,
    pub kind: &'static str,
    pub view: View,
    pub sent: usize,
    pub within_persist: bool,
}

#[derive(Debug, Default)]
pub(crate) struct RunRecord {
    pub blocks: BTreeMap<Slot, BlockEntry>,
    pub commits: BTreeMap<Slot, Metablock>,
    pub decided: Vec<(Duration, CommitPath)>,
    pub anchors: Vec<(u32, Slot)>,
    pub own_vote_keys: u64,
    pub equivocations: Vec<Equivocated>,
    pub crashes: u32,
    pub restarts: u32,
}

impl RunRecord {
    pub(crate) fn path_mix(&self) -> PathMix {
        PathMix::of(self.decided.iter().map(|(_, path)| *path))
    }

    pub(crate) fn path_mix_between(&self, window: Range<Duration>) -> PathMix {
        let decided = self.decided.iter();
        PathMix::of(
            decided
                .filter(|(at, _)| window.contains(at))
                .map(|(_, path)| *path),
        )
    }
}

#[derive(Debug)]
pub(crate) struct RunRecords {
    pub nodes: Vec<RunRecord>,
    pub wire_counts: Vec<u64>,
    pub injected: Vec<u64>,
}

impl RunRecords {
    pub(crate) fn node(&self, node: u64) -> &RunRecord {
        &self.nodes[usize::try_from(node).expect("a node index")]
    }
}
