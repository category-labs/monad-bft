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

use std::{collections::BTreeMap, ops::Range};

use monad_pq_api::{
    NodeId, Slot,
    chain_sync::{ChainHash, ChainPrefix, ChainVote},
};

use super::after;
use crate::{quorum::Electorate, recent_votes::RecentVotes};

// What the validators said of their logs: their recent prefixes, the latest
// held_from of each, and the highest certified prefix. An agreed prefix is
// one that more than a third of the stake voted exactly, or the cert's.
pub(super) struct ChainVotes {
    prefixes: RecentVotes<ChainPrefix>,
    held_from: BTreeMap<NodeId, Slot>,
    cert: Option<ChainPrefix>,
}

impl ChainVotes {
    pub(super) fn new(depth: usize) -> Self {
        Self {
            prefixes: RecentVotes::new(depth),
            held_from: BTreeMap::new(),
            cert: None,
        }
    }

    // True if the latest prefix of `from` changed. held_from belongs to the
    // latest vote: a new prefix replaces it, and at the same prefix it only rises.
    pub(super) fn record(&mut self, from: NodeId, vote: ChainVote) -> bool {
        let moved = self.prefixes.record(from, vote.prefix);
        if self.prefixes.latest(&from) != Some(vote.prefix) {
            return moved;
        }
        let held_from = self.held_from.entry(from).or_insert(vote.held_from);
        if moved {
            *held_from = vote.held_from;
        } else {
            *held_from = (*held_from).max(vote.held_from);
        }
        moved
    }

    pub(super) fn record_cert(&mut self, prefix: ChainPrefix) {
        self.cert = self.cert.max(Some(prefix));
    }

    pub(super) fn head(&self, electorate: &Electorate) -> Option<ChainPrefix> {
        let voted = self.prefixes.agreed(electorate);
        voted.max(self.cert)
    }

    pub(super) fn is_agreed(&self, prefix: ChainPrefix, electorate: &Electorate) -> bool {
        self.cert == Some(prefix) || self.prefixes.is_agreed(&prefix, electorate)
    }

    // the highest agreed prefix above `slot` that a holder of
    // `slot` reaches with its latest vote
    pub(super) fn target(&self, slot: Slot, electorate: &Electorate) -> Option<ChainPrefix> {
        let reach = self.reach(slot)?;
        let points = first_at(after(slot))..=last_at(reach);
        let voted = self.prefixes.highest_agreed_in(points, electorate);
        let cert = self
            .cert
            .filter(|cert| slot < cert.cap && cert.cap <= reach);
        voted.max(cert)
    }

    // hashes are not checked: more than a third of the stake is then correct
    pub(super) fn cap_agreed(&self, electorate: &Electorate) -> Option<Slot> {
        let reached = self.prefixes.reached_by_two_thirds(electorate)?;
        Some(reached.cap)
    }

    // whether the latest vote of `node` holds every slot of `slots`
    pub(super) fn holds(&self, node: &NodeId, slots: &Range<Slot>) -> bool {
        let (Some(held_from), Some(prefix)) =
            (self.held_from.get(node), self.prefixes.latest(node))
        else {
            return false;
        };
        let held_from = *held_from;
        vote_holds(&ChainVote { prefix, held_from }, slots)
    }

    // the validators whose latest vote holds every slot of `slots`
    pub(super) fn holders(&self, slots: Range<Slot>) -> Vec<NodeId> {
        let mut holders = Vec::new();
        for (node, vote) in self.latest_votes() {
            if vote_holds(&vote, &slots) {
                holders.push(node);
            }
        }
        holders
    }

    // the validators whose latest vote shows that they do not hold `slot`
    pub(super) fn non_holders(&self, slot: Slot) -> Vec<NodeId> {
        let slots = slot..after(slot);
        let mut non_holders = Vec::new();
        for (node, vote) in self.latest_votes() {
            if !vote_holds(&vote, &slots) {
                non_holders.push(node);
            }
        }
        non_holders
    }

    // the highest cap that the latest vote of a holder of `slot` reaches
    fn reach(&self, slot: Slot) -> Option<Slot> {
        let slots = slot..after(slot);
        let mut reach = None;
        for (_, vote) in self.latest_votes() {
            if vote_holds(&vote, &slots) {
                reach = reach.max(Some(vote.prefix.cap));
            }
        }
        reach
    }

    fn latest_votes(&self) -> impl Iterator<Item = (NodeId, ChainVote)> + '_ {
        self.held_from.iter().filter_map(|(node, held_from)| {
            let prefix = self.prefixes.latest(node)?;
            let held_from = *held_from;
            Some((*node, ChainVote { prefix, held_from }))
        })
    }
}

fn vote_holds(vote: &ChainVote, slots: &Range<Slot>) -> bool {
    vote.held_from <= slots.start && slots.end <= vote.prefix.cap
}

// The first and the last prefix with a cap in the order of prefixes, as the
// bounds of a range of caps.
fn first_at(cap: Slot) -> ChainPrefix {
    ChainPrefix {
        cap,
        hash: ChainHash([u8::MIN; 32]),
    }
}

fn last_at(cap: Slot) -> ChainPrefix {
    ChainPrefix {
        cap,
        hash: ChainHash([u8::MAX; 32]),
    }
}
