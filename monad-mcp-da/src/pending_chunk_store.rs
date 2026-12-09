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

use monad_mcp_common::{ValidatorSet, spec::ValidatorData as _};

use super::{
    assignment::{ChunkId, NodeIndex, Upstream},
    chunk::{ChunkData, InvalidChunk, PartiallyVerifiedChunk, WireChunkId},
    instance_rc::Missing,
    layout::ProposalLayout,
    runtime::DAContext,
    types::{NodeId, ProposalHeader, Stake, ValidatorData},
};

// The chunks of one proposal that has no admitted signed header: each
// came from its upstream and is folded to its partial root.
pub(crate) struct PendingChunkStore {
    pub(crate) layout: ProposalLayout,
    // None when this node is outside the assignment (e.g. a full node)
    pub(crate) self_index: Option<NodeIndex>,
    pub(crate) chunks: BTreeMap<ChunkId, PartiallyVerifiedChunk>,
    // the nodes that added a chunk, in the order of their first one
    senders: Vec<NodeIndex>,
    // how many senders were asked for the signed header
    header_asks: usize,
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
            senders: Vec::new(),
            header_asks: 0,
        })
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
        let Some(upstream) = self.upstream(chunk_id) else {
            return Err(InvalidChunk::UnexpectedSender);
        };
        if sender != assignment.node(upstream) {
            return Err(InvalidChunk::UnexpectedSender);
        }
        if self.chunks.contains_key(&chunk_id) {
            return Ok(());
        }

        let chunk = self.layout.check(chunk_id, data)?;
        self.chunks.insert(chunk_id, chunk);
        if !self.senders.contains(&upstream) {
            self.senders.push(upstream);
        }
        Ok(())
    }

    // The one node that this store accepts the chunk from: the proposer
    // for a chunk that this node owns, else the owner.
    // None: the chunk is not relayed to this node
    fn upstream(&self, chunk_id: ChunkId) -> Option<NodeIndex> {
        let assignment = self.layout.assignment();
        let routing = assignment.routing(chunk_id);
        match routing.upstream(self.self_index?)? {
            Upstream::Author => Some(assignment.author()),
            Upstream::Owner(owner) => Some(owner),
        }
    }

    pub(crate) fn num_senders(&self) -> usize {
        self.senders.len()
    }

    pub(crate) fn has_sender(&self, node: &NodeId) -> bool {
        let assignment = self.layout.assignment();
        let mut senders = self.senders.iter();
        senders.any(|sender| assignment.node(*sender) == node)
    }

    pub(crate) fn senders_stake(&self, validators: &ValidatorData) -> Stake {
        let mut senders = ValidatorSet::new();
        for sender in &self.senders {
            let node = self.layout.assignment().node(*sender);
            senders.extend(validators.index_of(node));
        }
        validators.sum_stake(&senders)
    }

    // Up to `count` senders to ask for the signed header. Each call
    // continues with the senders after those of the last call.
    pub(crate) fn next_header_sources(&mut self, count: usize) -> Vec<NodeId> {
        let count = count.min(self.senders.len());
        let mut sources = Vec::with_capacity(count);
        for _ in 0..count {
            let sender = self.senders[self.header_asks % self.senders.len()];
            self.header_asks += 1;
            sources.push(*self.layout.assignment().node(sender));
        }
        sources
    }

    // the signed header, and each chunk that did not arrive and that this
    // store accepts
    pub(crate) fn missing(&self) -> Missing {
        let is_held = |chunk_id: &ChunkId| self.chunks.contains_key(chunk_id);
        let skip = |chunk_id: ChunkId| is_held(&chunk_id) || self.upstream(chunk_id).is_none();
        let (mine, theirs) = self.layout.missing(self.self_index, skip);
        Missing {
            signed_header: true,
            mine,
            theirs,
        }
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
    fn the_senders_are_asked_for_the_signed_header_in_turn() {
        let context = context();
        let (msg, chunks) = proposal_chunks(&context, 1);
        let mut store = store(&context, msg.signed_header.header);
        assert!(store.next_header_sources(3).is_empty());

        // the author, node 3 and node 2 each send a chunk, in this order
        for (wire, sender) in [(2, 0), (1, 3), (6, 0), (3, 2)] {
            let chunk = chunks[wire].clone();
            let sender = NodeId::dummy(sender);
            store.ingest(chunk.chunk_id, chunk.data, &sender).unwrap();
        }
        assert_eq!(store.num_senders(), 3);
        for node in [0, 2, 3] {
            assert!(store.has_sender(&NodeId::dummy(node)));
        }
        assert!(!store.has_sender(&NodeId::dummy(1)));

        let sources = |store: &mut PendingChunkStore, count| store.next_header_sources(count);
        assert_eq!(sources(&mut store, 2), [0, 3].map(NodeId::dummy));
        assert_eq!(sources(&mut store, 2), [2, 0].map(NodeId::dummy));
        // no sender twice in one call
        assert_eq!(sources(&mut store, 5), [3, 2, 0].map(NodeId::dummy));
    }

    #[test]
    fn what_is_missing_names_only_chunks_that_the_store_accepts() {
        use super::super::message::ChunksSubset;

        let context = context();
        let (msg, chunks) = proposal_chunks(&context, 1);
        let mut store = store(&context, msg.signed_header.header);
        let ids = |ids: &[WireChunkId]| ChunksSubset::Narrowed(ids.iter().copied().collect());
        let accepted = |store: &mut PendingChunkStore, wire: usize, sender: u64| {
            let chunk = chunks[wire].clone();
            let sender = NodeId::dummy(sender);
            store.ingest(chunk.chunk_id, chunk.data, &sender).is_ok()
        };

        // The rounding chunks 8, 9 and 11 of the other owners are not relayed
        // to us. Our own rounding chunk 10 comes from the proposer.
        let missing = store.missing();
        assert!(missing.signed_header);
        assert_eq!(missing.mine, ids(&[2, 6, 10]));
        let theirs = vec![
            (NodeId::dummy(0), ids(&[0, 4])),
            (NodeId::dummy(3), ids(&[1, 5])),
            (NodeId::dummy(2), ids(&[3, 7])),
        ];
        assert_eq!(missing.theirs, theirs);
        for (wire, owner) in [(8, 0), (9, 3), (11, 2)] {
            assert!(!accepted(&mut store, wire, owner));
        }

        // an owner whose chunks all arrived is not listed
        assert!(accepted(&mut store, 1, 3));
        assert!(accepted(&mut store, 5, 3));
        assert!(accepted(&mut store, 10, 0));
        let missing = store.missing();
        assert_eq!(missing.mine, ids(&[2, 6]));
        let owners: Vec<NodeId> = missing.theirs.iter().map(|(node, _)| *node).collect();
        assert_eq!(owners, [0, 2].map(NodeId::dummy));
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
