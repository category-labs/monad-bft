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

use super::{
    assignment::{ChunkId, NodeIndex, Upstream},
    chunk::{ChunkData, InvalidChunk, PartiallyVerifiedChunk, WireChunkId},
    layout::ProposalLayout,
    runtime::DAContext,
    scheme::MerkleFrontier,
    types::{NodeId, ProposalHeader},
};

// The chunks of one proposal that has no admitted signed header: each
// came from its upstream and is folded to its partial root.
pub(crate) struct PendingChunkStore {
    pub(crate) layout: ProposalLayout,
    // None when this node is outside the assignment (e.g. a full node)
    pub(crate) self_index: Option<NodeIndex>,
    pub(crate) chunks: BTreeMap<ChunkId, PartiallyVerifiedChunk>,
}

impl PendingChunkStore {
    // None: no tree fits the header's message among the validators
    pub(crate) fn new(
        header: ProposalHeader,
        proposer: &NodeId,
        context: &DAContext,
    ) -> Option<Self> {
        let layout = ProposalLayout::new(header, proposer, &context.validator_data)?;
        let self_index = layout.assignment().index_of(&context.self_id);
        Some(Self {
            layout,
            self_index,
            chunks: BTreeMap::new(),
        })
    }

    // whether the frontier is the layer that the header's scheme carries
    // under its root
    pub(crate) fn admits(&self, frontier: &MerkleFrontier) -> bool {
        let num_nodes = self.layout.num_frontier_nodes();
        frontier.nodes().len() == num_nodes && frontier.root() == self.layout.header().root
    }

    // Keeps a new chunk that its upstream sent. Without a frontier only
    // the sender limits what a chunk id can hold, so one id has one sender.
    pub(crate) fn ingest(
        &mut self,
        wire_chunk_id: WireChunkId,
        data: ChunkData,
        sender: &NodeId,
    ) -> Result<(), InvalidChunk> {
        let assignment = self.layout.assignment();
        let Some(routing) = assignment.resolve_chunk_id(wire_chunk_id) else {
            return Err(InvalidChunk::InvalidChunkId);
        };
        let chunk_id = routing.chunk_id();
        let upstream = self
            .self_index
            .and_then(|receiver| routing.upstream(receiver));
        let upstream = match upstream {
            Some(Upstream::Author) => assignment.author(),
            Some(Upstream::Owner(owner)) => owner,
            None => return Err(InvalidChunk::UnexpectedSender),
        };
        if sender != assignment.node(upstream) {
            return Err(InvalidChunk::UnexpectedSender);
        }
        if self.chunks.contains_key(&chunk_id) {
            return Ok(());
        }

        let chunk = self.layout.check(chunk_id, data)?;
        self.chunks.insert(chunk_id, chunk);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::test_util::{author, context, proposal_chunks},
        *,
    };

    fn store(context: &DAContext, header: ProposalHeader) -> PendingChunkStore {
        PendingChunkStore::new(header, &author(), context).expect("the fixture's message fits")
    }

    #[test]
    fn a_chunk_is_kept_only_from_its_upstream() {
        let context = context();
        let (msg, chunks) = proposal_chunks(&context, 1);
        let mut store = store(&context, msg.signed_header.header);
        let mut ingest = |wire: usize, sender: u64| {
            let chunk = chunks[wire].clone();
            store.ingest(chunk.chunk_id, chunk.data, &NodeId::dummy(sender))
        };
        let unexpected = Err(InvalidChunk::UnexpectedSender);

        // chunk 2 is ours: only the author is its upstream
        assert_eq!(ingest(2, 3), unexpected);
        assert_eq!(ingest(2, 0), Ok(()));
        // chunk 1 is validator 3's: only validator 3 relays it
        assert_eq!(ingest(1, 0), unexpected);
        assert_eq!(ingest(1, 2), unexpected);
        assert_eq!(ingest(1, 3), Ok(()));
        // a repeat changes nothing
        assert_eq!(ingest(1, 3), Ok(()));

        let kept: Vec<_> = store.chunks.keys().map(|id| id.to_wire()).collect();
        assert_eq!(kept, [1, 2]);
    }

    #[test]
    fn a_chunk_of_other_sizes_or_ids_is_dropped() {
        let context = context();
        let (msg, chunks) = proposal_chunks(&context, 1);
        let mut store = store(&context, msg.signed_header.header);

        let mut short = chunks[2].data.clone();
        short.symbol = short.symbol.slice(2..);
        let ingested = store.ingest(2, short, &author());
        assert_eq!(ingested, Err(InvalidChunk::BadSymbolLen));

        let beyond = chunks.len() as WireChunkId;
        let ingested = store.ingest(beyond, chunks[2].data.clone(), &author());
        assert_eq!(ingested, Err(InvalidChunk::InvalidChunkId));
        assert!(store.chunks.is_empty());
    }

    #[test]
    fn a_message_that_fits_no_tree_has_no_store() {
        let context = context();
        let (msg, _) = proposal_chunks(&context, 1);
        let mut header = msg.signed_header.header;
        header.msg_len = u32::MAX;
        assert!(PendingChunkStore::new(header, &author(), &context).is_none());
    }
}
