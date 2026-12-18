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

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    ops::Range,
};

use alloy_rlp::Decodable as _;
use monad_pq_api::{CommitPath, Entry, Metablock, NodeId, Slot, ledger::ExecState};
use monad_pq_cadence::CadenceWireMsg;
use monad_pq_coda::View;
use monad_pq_net::wire::WireMessage;
use monad_pq_node::ledger_sink::LedgerRecord;
use monad_sim::Time;
use serde::Serialize;

use super::{SimNode, VoteKey, message_slot};

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Traffic {
    pub messages: u64,
    pub bytes: u64,
}

impl Traffic {
    pub(super) fn add(&mut self, message: &WireMessage) {
        self.messages += 1;
        self.bytes += message.payload().len() as u64;
    }
}

#[derive(Clone, Copy, Default, Debug)]
pub struct KindTraffic {
    pub sent: Traffic,
    // received from the network and handed to the node
    pub delivered: Traffic,
    // received while the node was down
    pub discarded: Traffic,
}

// `to`: handed to the network; `.sim_network` drop rules and link loss act after
#[derive(Clone, Debug)]
pub struct Sent {
    pub at: Time,
    pub kind: &'static str,
    pub message: WireMessage,
    pub to: Vec<(NodeId, Time)>,
}

impl Sent {
    fn first_on_wire(&self) -> Option<Time> {
        self.to.iter().map(|(_, at)| *at).min()
    }
}

#[derive(Clone, Debug)]
pub struct SentVote {
    pub key: VoteKey,
    pub message: CadenceWireMsg,
    pub eras: BTreeSet<u32>,
}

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

impl SimNode {
    pub fn is_down(&self) -> bool {
        self.down
    }

    pub fn incarnation(&self) -> u32 {
        self.incarnation
    }

    pub fn commits(&self) -> &BTreeMap<Slot, (Metablock, CommitPath, Time)> {
        &self.commits
    }

    pub fn speculated(&self) -> &BTreeMap<Slot, Metablock> {
        &self.speculated
    }

    pub fn blocks(&self) -> &BTreeMap<Slot, LedgerRecord> {
        &self.blocks
    }

    // the BlockEntries emitted again, identical, after a restart
    pub fn reemitted(&self) -> u64 {
        self.reemitted
    }

    // the Ledger's state at the last crash, and the first state the last
    // boot reported (the recovered one, before any block is re-executed)
    pub fn executed_at_crash(&self) -> Option<ExecState> {
        self.executed_at_crash
    }

    pub fn executed_at_boot(&self) -> Option<ExecState> {
        self.executed_at_boot
    }

    // the last block it had emitted when it last crashed
    pub fn last_block_at_crash(&self) -> Option<Slot> {
        self.last_block_at_crash
    }

    pub fn last_block_at_boot_state(&self) -> Option<Slot> {
        self.last_block_at_boot_state
    }

    // the Ledger's latest Executed
    pub fn executed(&self) -> Option<ExecState> {
        self.executed
    }

    pub fn anchors(&self) -> &[(u32, Slot)] {
        &self.anchored
    }

    pub(crate) fn scheduled_crashes(&self) -> u32 {
        self.scheduled_crashes
    }

    pub(crate) fn scheduled_restarts(&self) -> u32 {
        self.scheduled_restarts
    }

    // sends dropped because their recipients did not resolve
    pub fn unroutable(&self) -> u64 {
        self.unroutable
    }

    // the highest CapAgreed (from a chain cert) this node saw
    pub fn agreed_cap(&self) -> Slot {
        self.agreed_cap
    }

    // the highest ExecAgreed (from a state cert) this node saw
    pub fn exec_cap(&self) -> Slot {
        self.exec_cap
    }

    pub fn traffic(&self) -> &BTreeMap<&'static str, KindTraffic> {
        &self.traffic
    }

    pub fn discarded(&self) -> u64 {
        self.traffic.values().map(|t| t.discarded.messages).sum()
    }

    // every key under which this node sent two different votes, over all
    // its incarnations
    pub fn equivocations(&self) -> Vec<VoteKey> {
        self.own_votes
            .iter()
            .filter(|(_, sent)| sent.len() > 1)
            .map(|(key, _)| *key)
            .collect()
    }

    pub fn equivocations_within_persist(&self) -> Vec<VoteKey> {
        self.own_votes
            .iter()
            .filter(|(_, sent)| {
                let mut eras = BTreeSet::new();
                sent.values().flatten().any(|era| !eras.insert(*era))
            })
            .map(|(key, _)| *key)
            .collect()
    }

    pub fn own_votes(&self) -> &BTreeMap<VoteKey, BTreeMap<Vec<u8>, BTreeSet<u32>>> {
        &self.own_votes
    }

    // the highest Coda view this node sent a message of, if any
    pub fn max_coda_view(&self) -> Option<View> {
        self.own_votes
            .keys()
            .filter(|(_, kind, _)| kind.starts_with("coda"))
            .map(|(_, _, view)| *view)
            .max()
    }

    // Cadence messages sent again to a recipient that got them before
    pub fn resent(&self) -> u64 {
        self.resent
    }

    // the slots Cadence committed here on `path`
    pub fn committed_on(&self, path: CommitPath) -> Vec<Slot> {
        self.commits
            .iter()
            .filter(|(_, (_, on, _))| *on == path)
            .map(|(slot, _)| *slot)
            .collect()
    }

    // the slots whose block the ledger records with `path`
    pub fn blocks_on(&self, path: CommitPath) -> Vec<Slot> {
        self.blocks
            .iter()
            .filter(|(_, record)| record.path == path)
            .map(|(slot, _)| *slot)
            .collect()
    }

    pub fn commit_time(&self, slot: Slot) -> Option<Time> {
        self.commits.get(&slot).map(|(.., at)| *at)
    }

    pub fn block_time(&self, slot: Slot) -> Option<Time> {
        self.block_times.get(&slot).copied()
    }

    pub fn decided(&self) -> Vec<(Slot, Time, CommitPath)> {
        let mut decided: Vec<(Slot, Time, CommitPath)> = self
            .commits
            .iter()
            .map(|(slot, (_, path, at))| (*slot, *at, *path))
            .collect();
        decided.extend(
            self.blocks
                .iter()
                .filter(|(slot, record)| {
                    record.path == CommitPath::ChainSync && !self.commits.contains_key(slot)
                })
                .map(|(slot, _)| (*slot, self.block_times[slot], CommitPath::ChainSync)),
        );
        decided.sort_by_key(|(slot, ..)| *slot);
        decided
    }

    pub fn last_committed_by(&self, time: Time) -> Option<Slot> {
        self.decided()
            .into_iter()
            .filter(|(_, at, _)| *at <= time)
            .map(|(slot, ..)| slot)
            .max()
    }

    pub fn path_mix(&self) -> PathMix {
        PathMix::of(self.decided().into_iter().map(|(.., path)| path))
    }

    pub fn path_mix_between(&self, window: Range<Time>) -> PathMix {
        let decided = self.decided().into_iter();
        PathMix::of(
            decided
                .filter(|(_, at, _)| window.contains(at))
                .map(|(.., path)| path),
        )
    }

    // empty unless `log_sends` (a scenario's nodes always log)
    pub fn sends(&self) -> &[Sent] {
        self.sends.as_deref().unwrap_or_default()
    }

    pub fn first_sent_at(&self, kind: &str, slot: Slot) -> Option<Time> {
        self.sends()
            .iter()
            .filter(|sent| sent.kind == kind && message_slot(&sent.message) == Some(slot))
            .filter_map(Sent::first_on_wire)
            .min()
    }

    pub fn empty_blocks(&self) -> u64 {
        let empty = |record: &&LedgerRecord| all_excluded(&record.entry.entries);
        self.blocks.values().filter(empty).count() as u64
    }

    pub fn excluded_in_blocks(&self) -> u64 {
        let blocks = self.blocks.values();
        blocks.map(|record| excluded(&record.entry.entries)).sum()
    }

    pub fn excluded_in_votes(&self) -> u64 {
        self.sent_votes()
            .iter()
            .map(|vote| match &vote.message {
                CadenceWireMsg::Vote { entries, .. } => excluded(entries),
                _ => 0,
            })
            .sum()
    }

    pub fn sent_votes(&self) -> Vec<SentVote> {
        let mut votes = Vec::new();
        for (key, sent) in &self.own_votes {
            for (bytes, eras) in sent {
                let message = CadenceWireMsg::decode(&mut &bytes[..]).expect("a sent vote decodes");
                votes.push(SentVote {
                    key: *key,
                    message,
                    eras: eras.clone(),
                });
            }
        }
        votes
    }

    pub fn persist_era(&self) -> u32 {
        self.persist_era
    }

    pub fn sent(&self, kind: &str) -> u64 {
        self.traffic.get(kind).map_or(0, |t| t.sent.messages)
    }

    pub fn delivered(&self, kind: &str) -> u64 {
        self.traffic.get(kind).map_or(0, |t| t.delivered.messages)
    }

    // slots a repeat carried to this node (see `carried`)
    pub fn carried(&self) -> &BTreeSet<Slot> {
        &self.carried
    }

    // the pids whose envelope chunks reached this node, per (slot, lane)
    pub fn chunk_pids(&self) -> &BTreeMap<(Slot, usize), BTreeSet<[u8; 32]>> {
        &self.chunk_pids
    }
}

fn excluded(metablock: &Metablock) -> u64 {
    let excluded = metablock.iter().filter(|entry| **entry == Entry::Excluded);
    excluded.count() as u64
}

pub(crate) fn all_excluded(metablock: &Metablock) -> bool {
    metablock.iter().all(|entry| *entry == Entry::Excluded)
}
