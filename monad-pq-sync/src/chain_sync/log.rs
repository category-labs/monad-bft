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

use std::{collections::VecDeque, ops::Range};

use bytes::Bytes;
use monad_mcp_common::spec::ProposalHeader as _;
use monad_pq_api::{
    Lanes, Metablock, PersistCommand, ProposalId, SignedProposalHeader, Slot,
    chain_sync::{BlockEntry, ChainPrefix},
};

use super::record::{LogRecord, StoredEntry};

// A proposal whose bytes re-encode to its header's pid, with the header that
// a peer needs to check it.
#[derive(Clone, Debug)]
pub(super) struct ValidProposal {
    pub(super) header: SignedProposalHeader,
    pub(super) bytes: Bytes,
}

impl ValidProposal {
    pub(super) fn pid(&self) -> ProposalId {
        self.header.pid()
    }
}

pub(super) struct LogEntry {
    pub(super) metablock: Metablock,
    // Some for exactly the included lanes
    pub(super) proposals: Lanes<Option<ValidProposal>>,
    // the prefix through this slot: its hash is R_slot
    pub(super) prefix: ChainPrefix,
}

impl LogEntry {
    pub(super) fn block_entry(&self) -> BlockEntry {
        let bytes = |proposal: &Option<ValidProposal>| {
            let proposal = proposal.as_ref()?;
            Some(proposal.bytes.clone())
        };
        BlockEntry {
            slot: self.slot(),
            entries: self.metablock.clone(),
            proposals: self.proposals.as_ref().map(bytes),
            chain_hash: self.prefix.hash,
        }
    }

    fn slot(&self) -> Slot {
        self.prefix
            .cap
            .checked_sub(1)
            .expect("an entry is below its cap")
    }
}

// The block entries this node holds and serves, in slot order from the
// floor (held_from) up to the log end. Invariant: entry i is slot floor + i.
pub(super) struct Log {
    // the prefix at the floor
    floor: ChainPrefix,
    entries: VecDeque<LogEntry>,
    // what the store must do to hold the same log
    persists: Vec<PersistCommand<Slot, LogRecord>>,
}

impl Log {
    pub(super) fn new(start: ChainPrefix) -> Self {
        Self {
            floor: start,
            entries: VecDeque::new(),
            persists: Vec::new(),
        }
    }

    // The stored log, from its lowest record while each record chains on
    // the one below it.
    pub(super) fn recovered(records: Vec<(Slot, LogRecord)>) -> Option<Self> {
        let mut records = records.into_iter().peekable();
        let (cap, first) = records.peek()?;
        let floor = ChainPrefix {
            cap: *cap,
            hash: first.prior,
        };
        let mut log = Self::new(floor);
        for (slot, record) in records {
            let end = log.end();
            let chains = slot == end.cap && record.prior == end.hash;
            let Some(entry) = record.entry.filter(|_| chains) else {
                break;
            };
            log.append(entry.metablock, entry.proposals);
        }
        Some(log)
    }

    pub(super) fn take_persists(&mut self) -> Vec<PersistCommand<Slot, LogRecord>> {
        std::mem::take(&mut self.persists)
    }

    pub(super) fn entries(&self) -> impl Iterator<Item = &LogEntry> {
        self.entries.iter()
    }

    pub(super) fn held_from(&self) -> Slot {
        self.floor.cap
    }

    pub(super) fn end(&self) -> ChainPrefix {
        self.entries.back().map_or(self.floor, |entry| entry.prefix)
    }

    // my prefix at `cap`, for a cap from the floor to the log end
    pub(super) fn prefix_at(&self, cap: Slot) -> Option<ChainPrefix> {
        let above = cap.slots_since(self.held_from())?;
        let Some(last) = above.checked_sub(1) else {
            return Some(self.floor);
        };
        let entry = self.entries.get(usize::try_from(last).ok()?)?;
        Some(entry.prefix)
    }

    pub(super) fn get(&self, slot: Slot) -> Option<&LogEntry> {
        let index = slot.slots_since(self.held_from())?;
        self.entries.get(usize::try_from(index).ok()?)
    }

    // the metablocks of `slots`, if the log holds them all
    pub(super) fn metablocks(&self, slots: Range<Slot>) -> Option<Vec<Metablock>> {
        let start = slots.start.slots_since(self.held_from())?;
        let count = slots.end.slots_since(slots.start)?;
        let end = start.checked_add(count)?;
        if end > self.entries.len() as u64 {
            return None;
        }
        let range = usize::try_from(start).ok()?..usize::try_from(end).ok()?;
        let metablocks = self
            .entries
            .range(range)
            .map(|entry| entry.metablock.clone());
        Some(metablocks.collect())
    }

    pub(super) fn push(
        &mut self,
        metablock: Metablock,
        proposals: Lanes<Option<ValidProposal>>,
    ) -> &LogEntry {
        let prior = self.end();
        let entry = StoredEntry {
            metablock: metablock.clone(),
            proposals: proposals.clone(),
        };
        let record = LogRecord {
            prior: prior.hash,
            entry: Some(entry),
        };
        self.persists
            .push(PersistCommand::Persist(prior.cap, record));
        self.append(metablock, proposals)
    }

    fn append(
        &mut self,
        metablock: Metablock,
        proposals: Lanes<Option<ValidProposal>>,
    ) -> &LogEntry {
        let prefix = self.end().extend(&metablock);
        self.entries.push_back(LogEntry {
            metablock,
            proposals,
            prefix,
        });
        self.entries.back().expect("just pushed")
    }

    // A restart is a floor past the log end: the log is then empty at it,
    // and the store keeps the floor alone.
    pub(super) fn raise_floor(&mut self, floor: ChainPrefix) {
        let dropped = floor.cap.slots_since(self.held_from()).unwrap_or(0);
        let dropped = usize::try_from(dropped).unwrap_or(usize::MAX);
        self.entries.drain(..dropped.min(self.entries.len()));
        self.floor = floor;
        self.persists
            .push(PersistCommand::Forget { below: floor.cap });
        if self.entries.is_empty() {
            let record = LogRecord {
                prior: floor.hash,
                entry: None,
            };
            self.persists
                .push(PersistCommand::Persist(floor.cap, record));
        }
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::{Entry, Lanes, chain_sync::ChainHash, persist::PersistStore};

    use super::*;

    fn metablock() -> Metablock {
        Lanes::from_vec(vec![Entry::Excluded]).unwrap()
    }

    fn log_of(slots: u64) -> Log {
        let mut log = Log::new(ChainPrefix::GENESIS);
        for _ in 0..slots {
            let proposals = Lanes::from_vec(vec![None]).unwrap();
            log.push(metablock(), proposals);
        }
        log
    }

    #[test]
    fn the_log_knows_its_prefix_at_each_cap_it_holds() {
        let mut log = log_of(5);
        let prefix_at = |cap| (0..cap).fold(ChainPrefix::GENESIS, |p, _| p.extend(&metablock()));
        assert_eq!(log.end(), prefix_at(5));
        assert_eq!(log.prefix_at(Slot(0)), Some(ChainPrefix::GENESIS));
        assert_eq!(log.prefix_at(Slot(3)), Some(prefix_at(3)));
        assert_eq!(log.prefix_at(Slot(6)), None);
        assert_eq!(
            log.get(Slot(4)).map(LogEntry::block_entry).map(|e| e.slot),
            Some(Slot(4))
        );
        assert_eq!(log.metablocks(Slot(1)..Slot(5)).map(|m| m.len()), Some(4));
        assert_eq!(log.metablocks(Slot(1)..Slot(6)), None);

        log.raise_floor(prefix_at(2));
        assert_eq!(log.held_from(), Slot(2));
        assert_eq!(log.prefix_at(Slot(1)), None);
        assert_eq!(log.prefix_at(Slot(2)), Some(prefix_at(2)));
        assert_eq!(log.metablocks(Slot(1)..Slot(3)), None);
        assert_eq!(log.end(), prefix_at(5));

        // past the log end: empty at the new floor
        log.raise_floor(prefix_at(9));
        assert_eq!((log.held_from(), log.end()), (Slot(9), prefix_at(9)));
        assert!(log.get(Slot(4)).is_none());
    }

    // the store as the commands leave it
    fn stored(log: &mut Log, store: &mut PersistStore<Slot, LogRecord>) -> Vec<(Slot, LogRecord)> {
        for command in log.take_persists() {
            store.apply(command);
        }
        let records = store
            .entries()
            .map(|(slot, record)| (*slot, record.clone()));
        records.collect()
    }

    #[test]
    fn the_store_holds_the_log_and_a_restart_leaves_the_floor_alone() {
        let mut store = PersistStore::default();
        let mut log = log_of(5);
        log.raise_floor(log.prefix_at(Slot(2)).unwrap());
        let recovered = Log::recovered(stored(&mut log, &mut store)).unwrap();
        assert_eq!(
            (recovered.held_from(), recovered.end()),
            (Slot(2), log.end())
        );
        let slots: Vec<Slot> = recovered.entries().map(LogEntry::slot).collect();
        assert_eq!(slots, [Slot(2), Slot(3), Slot(4)]);

        let head = log.end().extend(&metablock()).extend(&metablock());
        log.raise_floor(head);
        let records = stored(&mut log, &mut store);
        assert_eq!(records.len(), 1);
        let recovered = Log::recovered(records).unwrap();
        assert_eq!((recovered.held_from(), recovered.end()), (Slot(7), head));
        assert!(Log::recovered(Vec::new()).is_none());
    }

    #[test]
    fn the_recovered_log_ends_at_a_record_that_does_not_chain() {
        let mut store = PersistStore::default();
        let mut log = log_of(4);
        let mut records = stored(&mut log, &mut store);
        records[2].1.prior = ChainHash([7; 32]);
        let recovered = Log::recovered(records).unwrap();
        assert_eq!(recovered.end(), log.prefix_at(Slot(2)).unwrap());
    }
}
