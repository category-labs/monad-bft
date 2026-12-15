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

use std::collections::HashMap;

use monad_mcp_common::spec::{Stake as _, ValidatorData as _};

use super::super::{
    egress::ChunkEgress,
    message::{ChunksSubset, Pull},
    pending_chunk_store::PendingChunkStore,
    runtime::DAContext,
    types::{NodeId, ProposalHeader, ProposalId, ProposalScope, Timestamp, TimestampDelta},
};

// A lost frame is the usual cause of a missing signed header, so a few
// senders for each interval are enough.
const HEADER_PULL_FANOUT: usize = 3;

// The chunks that wait in a lane that keeps no proposal. The chunks of a
// pinned proposal wait with its pin.
pub(crate) struct UnverifiedChunkStores {
    stores: Vec<PendingChunkStore>,
    // A sender adds only to the first proposal that it sent, which bounds
    // the stores.
    bound: HashMap<NodeId, ProposalId>,
    next_header_pull: Timestamp,
}

impl Default for UnverifiedChunkStores {
    fn default() -> Self {
        Self {
            stores: Vec::new(),
            bound: HashMap::new(),
            next_header_pull: Timestamp::GENESIS,
        }
    }
}

impl UnverifiedChunkStores {
    // The store that the sender may add chunks of the header to.
    // None: the sender is no validator, its proposal is another one, or no
    // tree fits the header's message among the validators
    pub(crate) fn entry(
        &mut self,
        header: &ProposalHeader,
        sender: &NodeId,
        proposer: &NodeId,
        context: &DAContext,
    ) -> Option<&mut PendingChunkStore> {
        context.validator_data.index_of(sender)?;
        let found = self.position(header);
        let bound = self.bound.get(sender);
        if let (Some(bound), Some(position)) = (bound, found) {
            let same = self.stores[position].layout.pid() == *bound;
            return same.then_some(&mut self.stores[position]);
        }
        if bound.is_some() {
            return None;
        }

        let position = match found {
            Some(position) => position,
            None => {
                let store = PendingChunkStore::new(header.clone(), proposer, context)?;
                self.stores.push(store);
                self.stores.len() - 1
            }
        };
        let store = &mut self.stores[position];
        self.bound.insert(*sender, store.layout.pid());
        Some(store)
    }

    fn position(&self, header: &ProposalHeader) -> Option<usize> {
        let is_of_header = |store: &PendingChunkStore| store.layout.header() == header;
        self.stores.iter().position(is_of_header)
    }

    pub(crate) fn get(&self, header: &ProposalHeader) -> Option<&PendingChunkStore> {
        let position = self.position(header)?;
        Some(&self.stores[position])
    }

    // The chunks of the proposal that wait, or a store with none.
    // None: no tree fits the header's message among the validators
    pub(crate) fn take(
        &mut self,
        header: ProposalHeader,
        proposer: &NodeId,
        context: &DAContext,
    ) -> Option<PendingChunkStore> {
        match self.position(&header) {
            Some(position) => Some(self.stores.swap_remove(position)),
            None => PendingChunkStore::new(header, proposer, context),
        }
    }

    // the chunks that wait for the proposal, for its pin
    pub(crate) fn take_store(&mut self, pid: &ProposalId) -> Option<PendingChunkStore> {
        let is_of_proposal = |store: &PendingChunkStore| store.layout.pid() == *pid;
        let position = self.stores.iter().position(is_of_proposal)?;
        Some(self.stores.swap_remove(position))
    }

    // A proposal whose chunks come from more than 1/3 of the stake has a
    // signed header, and its senders hold it: ask some of them when due.
    pub(crate) fn pull_headers(
        &mut self,
        scope: ProposalScope,
        now: Timestamp,
        interval: TimestampDelta,
        context: &DAContext,
        egress: &mut ChunkEgress,
    ) {
        if now < self.next_header_pull {
            return;
        }
        let validators = &context.validator_data;
        let third = validators.total_stake().honest_threshold();
        for store in &mut self.stores {
            if store.senders_stake(validators) <= third {
                continue;
            }
            self.next_header_pull = now + interval;
            let pull = Pull {
                scope,
                pid: store.layout.pid(),
                signed_header: true,
                mine: ChunksSubset::None,
                yours: ChunksSubset::None,
            };
            for source in store.next_header_sources(HEADER_PULL_FANOUT) {
                egress.enqueue_pull(source, pull.clone());
            }
        }
    }
}
