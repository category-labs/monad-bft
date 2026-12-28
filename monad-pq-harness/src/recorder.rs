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

use std::collections::{BTreeMap, BTreeSet};

use alloy_rlp::Decodable as _;
use monad_mcp_ledger::{Hash, Tx, decode_sealed_batch};
use monad_pq_api::{CommitPath, Metablock, NodeId, Slot, chain_sync::BlockEntry};
use monad_pq_cadence::CadenceWireMsg;
use monad_pq_coda::{CodaMessage, View};
use monad_pq_net::wire::WireMessage;

use crate::{
    files::{self, Tear},
    offset::Offset,
    run_record::{Equivocated, NodeFailure, OwnVote, RunRecord, TornLog, TornTail},
    scenario::PersistLog,
};

// A vote a validator may send once: (slot, kind, Coda view or 0). Sending
// two different ones under one key is equivocation.
pub type VoteKey = (Slot, &'static str, View);

// the Cadence message of a wire message, if it is one
pub fn cadence_of(message: &WireMessage) -> Option<CadenceWireMsg> {
    match message {
        WireMessage::Cadence(bytes) => CadenceWireMsg::decode(&mut &bytes[..]).ok(),
        _ => None,
    }
}

pub(crate) fn vote_key(message: &WireMessage) -> Option<VoteKey> {
    cadence_vote_key(cadence_of(message)?)
}

pub(crate) fn cadence_vote_key(message: CadenceWireMsg) -> Option<VoteKey> {
    let key = match message {
        CadenceWireMsg::Vote { slot, .. } => (slot, "vote", 0),
        CadenceWireMsg::PathVote { slot, .. } => (slot, "path-vote", 0),
        CadenceWireMsg::Finalized { slot, .. } => (slot, "finalized", 0),
        CadenceWireMsg::Coda { slot, message } => match message {
            CodaMessage::Prepare { view, .. } => (slot, "coda-prepare", view),
            CodaMessage::Vote1 { view, .. } => (slot, "coda-vote1", view),
            CodaMessage::Vote2 { view, .. } => (slot, "coda-vote2", view),
            // a validator may echo several values per lane and view
            CodaMessage::Echo { .. } => return None,
        },
    };
    Some(key)
}

pub(crate) fn era_of(lost_persist_at: &[u32], incarnation: u32) -> u32 {
    let lost = lost_persist_at.iter();
    lost.filter(|from| **from <= incarnation).count() as u32
}

#[derive(Default)]
pub struct Recorder {
    commits: BTreeMap<Slot, (Metablock, CommitPath, Offset)>,
    blocks: BTreeMap<Slot, (BlockEntry, CommitPath)>,
    block_times: BTreeMap<Slot, Offset>,
    reemitted: u64,
    anchors: Vec<(u32, Slot)>,
    // every distinct own vote sent, with the incarnations it was sent in
    own_votes: BTreeMap<VoteKey, BTreeMap<Vec<u8>, BTreeMap<u32, Offset>>>,
    boots: BTreeMap<u32, Offset>,
    lost_persist_at: Vec<u32>,
    torn_tails: Vec<TornTail>,
    tears: Vec<TornLog>,
    crashes: u32,
    restarts: u32,
    failures: Vec<NodeFailure>,
    forwards: BTreeMap<Hash, BTreeSet<u64>>,
}

impl Recorder {
    pub(crate) fn sent(&mut self, message: &WireMessage, to: &[NodeId]) {
        if let WireMessage::Tx(bytes) = message
            && let Ok(tx) = Tx::decode_exact(bytes)
        {
            let recipients = self.forwards.entry(tx.hash()).or_default();
            recipients.extend(to.iter().map(|node| u64::from(*node)));
        }
    }

    pub fn block(&mut self, entry: BlockEntry, path: CommitPath, at: Offset) -> bool {
        let slot = entry.slot;
        if let Some((previous, _)) = self.blocks.get(&slot) {
            // Chain Sync re-emits its retained entries on recovery
            if *previous == entry {
                self.reemitted += 1;
            } else {
                self.failures.push(NodeFailure::ReemittedDifferently(slot));
            }
            return false;
        }
        if let Some((&last, _)) = self.blocks.last_key_value()
            && last > slot
        {
            self.failures
                .push(NodeFailure::OutOfOrder { slot, after: last });
            return false;
        }
        self.blocks.insert(slot, (entry, path));
        self.block_times.insert(slot, at);
        true
    }

    pub fn commit(&mut self, slot: Slot, metablock: Metablock, path: CommitPath, at: Offset) {
        if let Some((previous, ..)) = self.commits.get(&slot) {
            if *previous != metablock {
                self.failures
                    .push(NodeFailure::CommittedTwiceDifferently(slot));
            }
            return;
        }
        self.commits.insert(slot, (metablock, path, at));
    }

    pub fn anchor(&mut self, incarnation: u32, slot: Slot) {
        self.anchors.push((incarnation, slot));
    }

    pub fn vote_sent(&mut self, key: VoteKey, incarnation: u32, bytes: &[u8], at: Offset) {
        let sent = self.own_votes.entry(key).or_default();
        let incarnations = sent.entry(bytes.to_vec()).or_default();
        incarnations.entry(incarnation).or_insert(at);
    }

    pub fn booted(&mut self, incarnation: u32, at: Offset) {
        self.boots.entry(incarnation).or_insert(at);
    }

    pub(crate) fn up(&self) -> bool {
        self.boots.contains_key(&self.restarts)
    }

    pub(crate) fn lost_persist_at(&self) -> &[u32] {
        &self.lost_persist_at
    }

    pub(crate) fn failed(&mut self, failure: NodeFailure) {
        self.failures.push(failure);
    }

    pub fn crashed(&mut self) {
        self.crashes += 1;
    }

    pub fn restarted(&mut self) {
        self.restarts += 1;
    }

    pub fn persist_lost(&mut self, from_incarnation: u32) {
        self.lost_persist_at.push(from_incarnation);
    }

    pub(crate) fn torn_tail(&mut self, incarnation: u32, log: PersistLog, dropped: u64) {
        self.torn_tails.push(TornTail {
            incarnation,
            log,
            dropped,
        });
    }

    pub(crate) fn torn_file(&mut self, incarnation: u32, file: &str, dropped: u64) {
        match files::log_named(file) {
            Some(log) => self.torn_tail(incarnation, log, dropped),
            None => self.failed(NodeFailure::Host(format!(
                "a torn tail of {file}, which is no persist log the harness knows"
            ))),
        }
    }

    pub(crate) fn tore(&mut self, incarnation: u32, log: PersistLog, tear: Tear) {
        self.tears.push(TornLog {
            incarnation,
            log,
            tear,
        });
    }

    pub fn commits(&self) -> &BTreeMap<Slot, (Metablock, CommitPath, Offset)> {
        &self.commits
    }

    pub fn blocks(&self) -> &BTreeMap<Slot, (BlockEntry, CommitPath)> {
        &self.blocks
    }

    pub fn block_time(&self, slot: Slot) -> Option<Offset> {
        self.block_times.get(&slot).copied()
    }

    pub fn committed_txs(&self) -> Vec<(Slot, Hash)> {
        let mut txs = Vec::new();
        for (slot, (entry, _)) in &self.blocks {
            for bytes in entry.proposals.iter().flatten() {
                if let Ok((_, batch)) = decode_sealed_batch(bytes) {
                    txs.extend(batch.iter().map(|tx| (*slot, tx.hash())));
                }
            }
        }
        txs
    }

    pub fn reemitted(&self) -> u64 {
        self.reemitted
    }

    pub fn anchors(&self) -> &[(u32, Slot)] {
        &self.anchors
    }

    pub fn own_votes(&self) -> &BTreeMap<VoteKey, BTreeMap<Vec<u8>, BTreeMap<u32, Offset>>> {
        &self.own_votes
    }

    pub fn persist_era(&self) -> u32 {
        self.lost_persist_at.len() as u32
    }

    fn era_of(&self, incarnation: u32) -> u32 {
        era_of(&self.lost_persist_at, incarnation)
    }

    pub fn equivocations(&self) -> Vec<VoteKey> {
        self.own_votes
            .iter()
            .filter(|(_, sent)| sent.len() > 1)
            .map(|(key, _)| *key)
            .collect()
    }

    fn equivocations_within_persist(&self) -> Vec<VoteKey> {
        self.own_votes
            .iter()
            .filter(|(_, sent)| {
                let mut eras = BTreeSet::new();
                sent.values()
                    .flat_map(|incarnations| self.eras_of(incarnations.keys()))
                    .any(|era| !eras.insert(era))
            })
            .map(|(key, _)| *key)
            .collect()
    }

    pub fn eras_of<'a>(&self, incarnations: impl IntoIterator<Item = &'a u32>) -> BTreeSet<u32> {
        let eras = incarnations.into_iter();
        eras.map(|incarnation| self.era_of(*incarnation)).collect()
    }

    pub fn decided(&self) -> Vec<(Slot, Offset, CommitPath)> {
        let mut decided: Vec<(Slot, Offset, CommitPath)> = self
            .commits
            .iter()
            .map(|(slot, (_, path, at))| (*slot, *at, *path))
            .collect();
        decided.extend(
            self.blocks
                .iter()
                .filter(|(slot, (_, path))| {
                    *path == CommitPath::ChainSync && !self.commits.contains_key(slot)
                })
                .map(|(slot, _)| (*slot, self.block_times[slot], CommitPath::ChainSync)),
        );
        decided.sort_by_key(|(slot, ..)| *slot);
        decided
    }

    pub(crate) fn run_record(&self) -> RunRecord {
        let within: BTreeSet<VoteKey> = self.equivocations_within_persist().into_iter().collect();
        let equivocations = self.equivocations().into_iter().map(|key| {
            let (slot, kind, view) = key;
            Equivocated {
                slot,
                kind,
                view,
                sent: self.own_votes[&key].len(),
                within_persist: within.contains(&key),
            }
        });
        let mut own_votes = Vec::new();
        for (key, sent) in &self.own_votes {
            for (value, incarnations) in sent.values().enumerate() {
                own_votes.extend(incarnations.iter().map(|(incarnation, at)| OwnVote {
                    key: *key,
                    value,
                    incarnation: *incarnation,
                    at: *at,
                }));
            }
        }
        RunRecord {
            blocks: self
                .blocks
                .iter()
                .map(|(slot, (entry, _))| (*slot, entry.clone()))
                .collect(),
            commits: self
                .commits
                .iter()
                .map(|(slot, (metablock, ..))| (*slot, metablock.clone()))
                .collect(),
            decided: self.decided(),
            anchors: self.anchors.clone(),
            own_votes,
            boots: self.boots.clone(),
            lost_persist_at: self.lost_persist_at.clone(),
            equivocations: equivocations.collect(),
            txs: self.committed_txs(),
            forwards: self.forwards.clone(),
            torn_tails: self.torn_tails.clone(),
            tears: self.tears.clone(),
            crashes: self.crashes,
            restarts: self.restarts,
            failures: self.failures.clone(),
            hub: None,
            copies: 0,
            unseen_votes: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::{Entry, Lanes, chain_sync::ChainHash};

    use super::*;

    const VOTE: VoteKey = (Slot(3), "vote", 0);

    fn recorder() -> Recorder {
        Recorder::default()
    }

    fn excluded() -> Metablock {
        Lanes::new(4, |_| Entry::Excluded)
    }

    fn entry(slot: u64) -> BlockEntry {
        BlockEntry {
            slot: Slot(slot),
            entries: excluded(),
            proposals: Lanes::new(4, |_| None),
            chain_hash: ChainHash([0; 32]),
        }
    }

    fn other(slot: u64) -> BlockEntry {
        let mut entry = entry(slot);
        entry.chain_hash.0[0] ^= 1;
        entry
    }

    #[test]
    fn two_votes_in_one_era_equivocate_within_persist() {
        let mut recorder = recorder();
        recorder.vote_sent(VOTE, 0, b"a", Offset::ZERO);
        recorder.vote_sent(VOTE, 1, b"a", Offset::ZERO);
        recorder.vote_sent(VOTE, 1, b"b", Offset::ZERO);
        let incarnations = recorder.own_votes()[&VOTE][&b"a"[..]].keys();
        assert_eq!(incarnations.copied().collect::<Vec<_>>(), [0, 1]);
        let record = recorder.run_record();
        assert_eq!(record.own_vote_keys(), 1);
        let [equivocated] = &record.equivocations[..] else {
            panic!("{:?}", record.equivocations);
        };
        assert_eq!((equivocated.slot, equivocated.kind), (VOTE.0, VOTE.1));
        assert_eq!(equivocated.sent, 2);
        assert!(equivocated.within_persist);
    }

    #[test]
    fn a_revote_after_a_lost_persist_is_exempt_unless_an_era_repeats() {
        let mut recorder = recorder();
        recorder.vote_sent(VOTE, 0, b"a", Offset::ZERO);
        recorder.persist_lost(1);
        recorder.vote_sent(VOTE, 1, b"b", Offset::ZERO);
        assert_eq!(recorder.persist_era(), 1);
        let record = recorder.run_record();
        let [equivocated] = &record.equivocations[..] else {
            panic!("{:?}", record.equivocations);
        };
        assert!(!equivocated.within_persist);

        recorder.vote_sent(VOTE, 1, b"a", Offset::ZERO);
        let record = recorder.run_record();
        assert!(record.equivocations[0].within_persist);
    }

    #[test]
    fn a_vote_reported_after_the_persist_was_lost_keeps_its_era() {
        let mut recorder = recorder();
        recorder.vote_sent(VOTE, 0, b"a", Offset::ZERO);
        recorder.persist_lost(1);
        recorder.vote_sent(VOTE, 1, b"b", Offset::ZERO);
        recorder.vote_sent(VOTE, 0, b"c", Offset::ZERO);
        let record = recorder.run_record();
        assert_eq!(record.equivocations[0].sent, 3);
        assert!(record.equivocations[0].within_persist);
    }

    #[test]
    fn a_chain_sync_block_without_a_commit_is_decided_at_its_block_time() {
        let mut recorder = recorder();
        let committed_at = Offset::from_millis(5);
        recorder.commit(Slot(1), excluded(), CommitPath::Fast, committed_at);
        recorder.block(entry(1), CommitPath::Fast, Offset::from_millis(6));
        recorder.block(entry(2), CommitPath::ChainSync, Offset::from_millis(9));
        let record = recorder.run_record();
        assert_eq!(
            record.decided,
            [
                (Slot(1), committed_at, CommitPath::Fast),
                (Slot(2), Offset::from_millis(9), CommitPath::ChainSync)
            ]
        );
        assert_eq!(record.commits.len(), 1);
        assert_eq!(record.blocks.len(), 2);
    }

    #[test]
    fn a_chain_sync_block_on_a_committed_slot_is_decided_by_its_commit() {
        let mut recorder = recorder();
        let committed_at = Offset::from_millis(5);
        recorder.commit(Slot(1), excluded(), CommitPath::Coda, committed_at);
        recorder.block(entry(1), CommitPath::ChainSync, Offset::from_millis(6));
        assert_eq!(
            recorder.run_record().decided,
            [(Slot(1), committed_at, CommitPath::Coda)]
        );
    }

    #[test]
    fn the_first_commit_of_a_slot_wins() {
        let mut recorder = recorder();
        let committed_at = Offset::from_millis(5);
        recorder.commit(Slot(1), excluded(), CommitPath::Fast, committed_at);
        recorder.commit(
            Slot(1),
            excluded(),
            CommitPath::Coda,
            Offset::from_millis(8),
        );
        assert_eq!(
            recorder.commits()[&Slot(1)],
            (excluded(), CommitPath::Fast, committed_at)
        );
    }

    #[test]
    fn an_identical_re_emission_is_counted_and_keeps_the_first_time() {
        let mut recorder = recorder();
        recorder.block(entry(1), CommitPath::Fast, Offset::from_millis(6));
        recorder.block(entry(1), CommitPath::Fast, Offset::from_millis(9));
        assert_eq!(recorder.reemitted(), 1);
        assert_eq!(recorder.blocks().len(), 1);
        assert_eq!(recorder.block_time(Slot(1)), Some(Offset::from_millis(6)));
        assert!(recorder.run_record().failures.is_empty());
    }

    #[test]
    fn a_different_re_emission_is_a_failure_and_keeps_the_first_block() {
        let mut recorder = recorder();
        assert!(recorder.block(entry(1), CommitPath::Fast, Offset::from_millis(6)));
        assert!(!recorder.block(other(1), CommitPath::Fast, Offset::from_millis(9)));
        assert_eq!(recorder.reemitted(), 0);
        assert_eq!(recorder.blocks()[&Slot(1)].0, entry(1));
        assert_eq!(
            recorder.run_record().failures,
            [NodeFailure::ReemittedDifferently(Slot(1))]
        );
    }

    #[test]
    fn an_out_of_order_block_is_a_failure_and_is_not_recorded() {
        let mut recorder = recorder();
        recorder.block(entry(5), CommitPath::Fast, Offset::from_millis(6));
        assert!(!recorder.block(entry(3), CommitPath::Fast, Offset::from_millis(9)));
        assert_eq!(recorder.blocks().len(), 1);
        assert_eq!(recorder.block_time(Slot(3)), None);
        assert_eq!(
            recorder.run_record().failures,
            [NodeFailure::OutOfOrder {
                slot: Slot(3),
                after: Slot(5)
            }]
        );
    }

    #[test]
    fn a_second_different_commit_is_a_failure_and_the_first_stays() {
        let mut recorder = recorder();
        let committed_at = Offset::from_millis(5);
        recorder.commit(Slot(1), excluded(), CommitPath::Fast, committed_at);
        let different = excluded().map(crate::behavior::other);
        recorder.commit(Slot(1), different, CommitPath::Coda, Offset::from_millis(8));
        assert_eq!(
            recorder.commits()[&Slot(1)],
            (excluded(), CommitPath::Fast, committed_at)
        );
        assert_eq!(
            recorder.run_record().failures,
            [NodeFailure::CommittedTwiceDifferently(Slot(1))]
        );
    }

    #[test]
    fn anchors_keep_the_incarnation_that_took_them() {
        let mut recorder = recorder();
        recorder.anchor(0, Slot(4));
        recorder.crashed();
        recorder.restarted();
        recorder.anchor(1, Slot(9));
        let record = recorder.run_record();
        assert_eq!(record.anchors, [(0, Slot(4)), (1, Slot(9))]);
        assert_eq!((record.crashes, record.restarts), (1, 1));
    }
}
