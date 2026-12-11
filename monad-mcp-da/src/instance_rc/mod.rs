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

mod obligation_tracker;
mod relay_tracker;
mod serving_tracker;

use obligation_tracker::ObligationTracker;
use relay_tracker::RelayTracker;
use serving_tracker::ServingTracker;

use super::{
    assignment::{ChunkId, NodeIndex},
    chunk::{ChunkData, InvalidChunk, VerifiedChunk, WireChunkId},
    egress::ChunkEgress,
    layout::ProposalLayout,
    message::{ChunksSubset, Pull},
    pending_chunk_store::PendingChunkStore,
    scheme::{MerkleFrontier, ProposalChunks, Resolved},
    send_order::shuffle_sends,
    types::{
        NodeId, ProposalHeader, ProposalId, ProposalSignatureBytes, SignedProposalHeader,
        Timestamp, TimestampDelta,
    },
    wire::SignedHeaderMsg,
};

// What a node lacks of one proposal.
pub(crate) struct Missing {
    pub(crate) signed_header: bool,
    // of the chunks that this node owns
    pub(crate) mine: ChunksSubset,
    // by owner, each owner once, in assignment (or validator) order
    pub(crate) theirs: Vec<(NodeId, ChunksSubset)>,
}

// a proposal with its signed header: its chunks, their decoding, and the
// relay of our owned chunks
pub(crate) struct RaptorcastInstance {
    layout: ProposalLayout,
    sig: ProposalSignatureBytes,
    frontier: MerkleFrontier,
    // None when this node is outside the assignment (e.g. a full node)
    self_index: Option<NodeIndex>,
    // every node of the assignment, in the order we send to them
    send_order: Vec<NodeIndex>,

    chunks: Box<dyn ProposalChunks>,
    obligation: ObligationTracker,
    serving: ServingTracker,
    relay: RelayTracker,
}

impl RaptorcastInstance {
    // Takes the chunks that waited for the signed header. The caller must
    // ensure the signed header message is valid (`validate_signed_header_msg`).
    pub(crate) fn new(
        pending: PendingChunkStore,
        sig: ProposalSignatureBytes,
        frontier: MerkleFrontier,
        self_id: &NodeId,
        serve_window: TimestampDelta,
        egress: &mut ChunkEgress,
    ) -> Self {
        let PendingChunkStore {
            layout,
            self_index,
            chunks: waiting,
            ..
        } = pending;

        let pid = layout.pid();
        let assignment = layout.assignment();
        let chunks = layout.decoder();
        let mut send_order: Vec<NodeIndex> = assignment.nodes().map(|(index, _)| index).collect();
        shuffle_sends(&mut send_order, &pid, self_id);
        let obligation = ObligationTracker::new(assignment, self_index);
        let serving = ServingTracker::new(assignment, self_index, serve_window);
        let relay = RelayTracker::new(assignment, self_index);

        let mut instance = Self {
            layout,
            sig,
            frontier,
            self_index,
            send_order,
            chunks,
            obligation,
            serving,
            relay,
        };
        for (chunk_id, chunk) in waiting {
            let Some(chunk) = instance.frontier.verify(chunk) else {
                tracing::debug!(
                    ?pid,
                    ?chunk_id,
                    "dropping a chunk the frontier does not hold"
                );
                continue;
            };
            instance.admit(chunk_id, chunk, egress);
        }
        instance
    }

    pub(crate) fn signed_header_msg(&self) -> SignedHeaderMsg {
        let signed_header = SignedProposalHeader {
            header: self.layout.header().clone(),
            sig: self.sig.clone(),
        };
        SignedHeaderMsg {
            signed_header,
            frontier: self.frontier.clone(),
        }
    }

    fn accept(&self, chunk_id: WireChunkId, sender: &NodeId) -> Result<ChunkId, InvalidChunk> {
        let assignment = self.layout.assignment();
        let Some(routing) = assignment.resolve_chunk_id(chunk_id) else {
            return Err(InvalidChunk::InvalidChunkId);
        };
        let owner = routing.owner_index();
        let from_author = sender == assignment.node(assignment.author());
        let from_owner = sender == assignment.node(owner);
        let to_owner = self.self_index == Some(owner);
        if !(from_author || from_owner || to_owner) {
            return Err(InvalidChunk::UnexpectedSender);
        }
        Ok(routing.chunk_id())
    }

    pub(crate) fn ingest(
        &mut self,
        wire_chunk_id: WireChunkId,
        data: ChunkData,
        sender: &NodeId,
        egress: &mut ChunkEgress,
    ) -> Result<(), InvalidChunk> {
        let chunk_id = self.accept(wire_chunk_id, sender)?;
        // nothing is new once resolved
        if self.chunks.is_resolved() || self.chunks.contains(chunk_id) {
            return Ok(());
        }

        let chunk = self.layout.check(chunk_id, data)?;
        let chunk = self.frontier.verify(chunk).ok_or(InvalidChunk::BadProof)?;
        self.admit(chunk_id, chunk, egress);
        Ok(())
    }

    // storing, obligation tracking and relaying of a chunk under the frontier
    fn admit(&mut self, chunk_id: ChunkId, chunk: VerifiedChunk, egress: &mut ChunkEgress) {
        let is_new = self.chunks.insert(chunk_id, chunk);
        if !is_new {
            return;
        }
        let Some(self_index) = self.self_index else {
            return;
        };
        let routing = self.layout.assignment().routing(chunk_id);
        self.obligation.mark(&routing, self_index);

        if self.relay.take(chunk_id) {
            self.relay_chunk(chunk_id, egress);
        }
    }

    pub(crate) fn header(&self) -> &ProposalHeader {
        self.layout.header()
    }

    pub(crate) fn pid(&self) -> ProposalId {
        self.layout.pid()
    }

    // once, when all the chunks that this node owns are held
    pub(crate) fn take_obligation_fulfilled(&mut self) -> bool {
        self.obligation.take_fulfilled()
    }

    pub(crate) fn try_resolve(&mut self, egress: &mut ChunkEgress) -> Option<Resolved> {
        let resolved = self.chunks.try_resolve(&self.layout.header().root)?;

        if resolved.is_ok() {
            self.obligation.complete();
            for chunk_id in self.relay.take_all() {
                self.relay_chunk(chunk_id, egress);
            }
        }
        Some(resolved)
    }

    // None once resolved, or outside the assignment, whose owners serve only its nodes
    pub(crate) fn missing(&self) -> Option<Missing> {
        let resolved = self.chunks.is_resolved();
        if resolved || self.self_index.is_none() {
            return None;
        }
        let held = |chunk_id| self.chunks.contains(chunk_id);
        let (mine, theirs) = self.layout.missing(self.self_index, held);
        Some(Missing {
            signed_header: false,
            mine,
            theirs,
        })
    }

    // Sends the requester what it asks for and this node holds, within the
    // requester's share of the serve window.
    pub(crate) fn serve(
        &mut self,
        pull: &Pull,
        requester: &NodeId,
        now: Timestamp,
        egress: &mut ChunkEgress,
    ) {
        let Some(requester_index) = self.layout.assignment().index_of(requester) else {
            // not a validator: the assignment lists them all
            return;
        };
        // a header counts as one chunk
        if pull.signed_header && self.serving.grant(requester_index, 1, now) == 1 {
            egress.enqueue_header(vec![*requester], self.signed_header_msg());
        }

        let mut held = self.requested_chunks(pull, requester_index);
        held.retain(|chunk_id| self.chunks.contains(*chunk_id));
        let granted = self.serving.grant(requester_index, held.len(), now);
        held.truncate(granted);
        for chunk_id in held {
            self.enqueue(chunk_id, vec![*requester], egress);
        }
    }

    // only our own chunks are relayed, so the routing's owner is us
    fn relay_chunk(&self, chunk_id: ChunkId, egress: &mut ChunkEgress) {
        let routing = self.layout.assignment().routing(chunk_id);
        let to = routing.relay_targets(&self.send_order);
        self.enqueue(chunk_id, to, egress);
    }

    // the caller must ensure the chunk is held
    fn enqueue(&self, chunk_id: ChunkId, to: Vec<NodeId>, egress: &mut ChunkEgress) {
        let data = self
            .chunks
            .chunk_data(chunk_id)
            .expect("caller ensures the chunk is held");
        egress.enqueue(to, self.layout.header(), chunk_id.to_wire(), data);
    }

    // the chunks that a pull names: the requester's, then ours. Out-of-range
    // ids are dropped.
    fn requested_chunks(&self, pull: &Pull, requester: NodeIndex) -> Vec<ChunkId> {
        let owned = |owner| {
            let routings = self.layout.assignment().owned_chunks(owner);
            routings.map(|routing| routing.chunk_id())
        };
        let mut chunk_ids: Vec<ChunkId> = pull.mine.restrict(owned(requester)).collect();
        // outside the assignment we own nothing
        if let Some(self_index) = self.self_index {
            chunk_ids.extend(pull.yours.restrict(owned(self_index)));
        }
        chunk_ids
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{
        super::{
            message::DAMessage,
            runtime::DAContext,
            scheme::InvalidEncoding,
            test_util::{
                MESSAGE_LEN, NOW, SLOT, author, context, context_for, inconsistent_proposal_chunks,
                proposal_chunks, timing,
            },
            types::{Lane, ProposalScope},
            wire::Chunk,
        },
        *,
    };

    fn pending(msg: &SignedHeaderMsg, context: &DAContext) -> PendingChunkStore {
        let header = msg.signed_header.header.clone();
        PendingChunkStore::new(header, &author(), context).expect("the fixture's message fits")
    }

    fn admitted(
        pending: PendingChunkStore,
        msg: &SignedHeaderMsg,
        context: &DAContext,
        egress: &mut ChunkEgress,
    ) -> RaptorcastInstance {
        let sig = msg.signed_header.sig.clone();
        let frontier = msg.frontier.clone();
        let serve_window = timing().serve_window;
        RaptorcastInstance::new(
            pending,
            sig,
            frontier,
            &context.self_id,
            serve_window,
            egress,
        )
    }

    fn instance(msg: &SignedHeaderMsg, context: &DAContext) -> RaptorcastInstance {
        admitted(pending(msg, context), msg, context, &mut ChunkEgress::new())
    }

    // one chunk from the author, handled as the proposer does
    fn ingest(
        instance: &mut RaptorcastInstance,
        chunk: &Chunk,
        egress: &mut ChunkEgress,
    ) -> Result<Option<Resolved>, InvalidChunk> {
        instance.ingest(chunk.chunk_id, chunk.data.clone(), &author(), egress)?;
        let decoded = instance.try_resolve(egress);
        Ok(decoded)
    }

    fn message() -> Bytes {
        Bytes::from(vec![1u8; MESSAGE_LEN])
    }

    // the wire ids of the chunks `node` owns
    fn owned(instance: &RaptorcastInstance, node: NodeId) -> Vec<usize> {
        let assignment = instance.layout.assignment();
        let index = assignment.index_of(&node).expect("in the assignment");
        let mut owned = Vec::new();
        for routing in assignment.owned_chunks(index) {
            owned.push(usize::from(routing.chunk_id().to_wire()));
        }
        owned
    }

    // the signed header messages and the sorted wire ids of the chunks
    // among the drained messages
    fn drained(egress: &mut ChunkEgress) -> (Vec<SignedHeaderMsg>, Vec<WireChunkId>) {
        let (mut headers, mut ids) = (Vec::new(), Vec::new());
        for outbound in egress.drain() {
            match outbound.message {
                DAMessage::SignedHeader(header) => headers.push(header),
                DAMessage::Dissemination(dissemination) => {
                    ids.extend(dissemination.chunks.iter().map(|(id, _)| *id));
                }
                DAMessage::Pull(_) => panic!("an instance pulls nothing"),
            }
        }
        ids.sort();
        (headers, ids)
    }

    fn sent(egress: &mut ChunkEgress) -> Vec<WireChunkId> {
        drained(egress).1
    }

    fn pull(pid: ProposalId, signed_header: bool, mine: ChunksSubset, yours: ChunksSubset) -> Pull {
        Pull {
            scope: ProposalScope::new(SLOT, Lane::new_unchecked(0)),
            pid,
            signed_header,
            mine,
            yours,
        }
    }

    #[test]
    fn a_peer_may_send_only_its_own_chunks_or_ours() {
        let context = context();
        let (header, chunks) = proposal_chunks(&context, 1);
        let instance = instance(&header, &context);
        let from = |sender: u64, chunk: &Chunk| {
            let sender = NodeId::dummy(sender);
            instance.accept(chunk.chunk_id, &sender)
        };

        // we are 1 and own 2, 6 and 10; node 2 owns 3, 7 and 11; node 3
        // owns 1, 5 and 9
        assert_eq!(from(2, &chunks[1]), Err(InvalidChunk::UnexpectedSender));
        assert!(from(2, &chunks[3]).is_ok());
        assert!(from(3, &chunks[2]).is_ok());

        // the proposer may send any chunk
        assert!(from(0, &chunks[1]).is_ok());
    }

    #[test]
    fn malformed_chunks_are_rejected() {
        let context = context();
        let (header, chunks) = proposal_chunks(&context, 1);
        let mut instance = instance(&header, &context);
        let mut egress = ChunkEgress::new();
        let data = chunks[0].data.clone();

        let out_of_range = instance.ingest(99, data.clone(), &author(), &mut egress);
        assert_eq!(out_of_range, Err(InvalidChunk::InvalidChunkId));

        let mut symbol = data.symbol.to_vec();
        symbol[0] ^= 1;
        let tampered = ChunkData {
            symbol: Bytes::from(symbol),
            proof: data.proof.clone(),
        };
        let tampered = instance.ingest(0, tampered, &author(), &mut egress);
        assert_eq!(tampered, Err(InvalidChunk::BadProof));

        // a good chunk under the wrong id fails its proof
        let misplaced = instance.ingest(1, data, &author(), &mut egress);
        assert_eq!(misplaced, Err(InvalidChunk::BadProof));
    }

    #[test]
    fn the_chunks_that_waited_are_taken_with_the_signed_header() {
        let context = context();
        let (header, chunks) = proposal_chunks(&context, 1);
        let (_, others) = proposal_chunks(&context, 2);
        let mut pending = pending(&header, &context);
        // our chunk 2 from the author, and node 3's chunk 1 with the symbol
        // of another proposal
        let ours = chunks[2].data.clone();
        pending
            .ingest(2, ours, &author())
            .expect("from its upstream");
        let forged = others[1].data.clone();
        let from_owner = pending.ingest(1, forged, &NodeId::dummy(3));
        from_owner.expect("unverifiable without the frontier");

        let mut egress = ChunkEgress::new();
        let mut instance = admitted(pending, &header, &context, &mut egress);
        // ours is relayed, the forged one is dropped
        assert_eq!(sent(&mut egress), [2]);
        assert_eq!(instance.try_resolve(&mut egress), None);

        // the true chunk 1 is still new, and completes the two source chunks
        let decoded = ingest(&mut instance, &chunks[1], &mut egress);
        assert_eq!(decoded, Ok(Some(Ok(message()))));
    }

    #[test]
    fn a_repeated_chunk_counts_and_forwards_once() {
        let context = context();
        let (header, chunks) = proposal_chunks(&context, 1);
        let mut instance = instance(&header, &context);
        let mut egress = ChunkEgress::new();

        // chunk 2 is ours: forwarded on arrival, not on the repeat
        assert_eq!(ingest(&mut instance, &chunks[2], &mut egress), Ok(None));
        assert_eq!(sent(&mut egress), [2]);
        assert_eq!(ingest(&mut instance, &chunks[2], &mut egress), Ok(None));
        assert!(sent(&mut egress).is_empty());

        // the repeat did not count towards decoding: the next distinct
        // chunk is the second of two source chunks
        let decoded = ingest(&mut instance, &chunks[1], &mut egress);
        assert_eq!(decoded, Ok(Some(Ok(message()))));
    }

    #[test]
    fn inconsistent_chunks_resolve_invalid() {
        let context = context();
        let (header, chunks) = inconsistent_proposal_chunks(&context);
        let mut instance = instance(&header, &context);
        let mut egress = ChunkEgress::new();

        // chunk 2 is ours
        assert_eq!(ingest(&mut instance, &chunks[2], &mut egress), Ok(None));
        let decoded = ingest(&mut instance, &chunks[0], &mut egress);
        assert_eq!(decoded, Ok(Some(Err(InvalidEncoding))));

        assert!(instance.missing().is_none());
        // later chunks are ignored
        assert_eq!(ingest(&mut instance, &chunks[4], &mut egress), Ok(None));

        // our chunk 2 went out on arrival; nothing is derivable from an
        // invalid proposal
        assert_eq!(sent(&mut egress), [2]);
    }

    #[test]
    fn our_obligation_from_the_author_completes_with_our_last_chunk() {
        // among five validators we own two chunks, no more than decoding
        // needs, so both arrive before the proposal decodes
        let context = context_for(NodeId::dummy(1), 5);
        let (header, chunks) = proposal_chunks(&context, 1);
        let mut instance = instance(&header, &context);
        let mut egress = ChunkEgress::new();
        let [first, last] = owned(&instance, NodeId::dummy(1))[..] else {
            panic!("we own two chunks");
        };

        assert!(!instance.take_obligation_fulfilled());

        ingest(&mut instance, &chunks[first], &mut egress).expect("valid");
        assert!(!instance.take_obligation_fulfilled());
        ingest(&mut instance, &chunks[last], &mut egress).expect("valid");
        assert!(instance.take_obligation_fulfilled());
        // reported once
        assert!(!instance.take_obligation_fulfilled());

        // another node's chunk settles nothing
        let other = owned(&instance, NodeId::dummy(2))[0];
        ingest(&mut instance, &chunks[other], &mut egress).expect("valid");
        assert!(!instance.take_obligation_fulfilled());
    }

    #[test]
    fn outside_the_assignment_decodes_without_owning_anything() {
        // validator 9 is not in the validator set
        let context = context_for(NodeId::dummy(9), 4);
        let (header, chunks) = proposal_chunks(&context, 1);
        let mut instance = instance(&header, &context);
        let mut egress = ChunkEgress::new();

        // owners serve only nodes in the assignment, so nothing is pulled
        assert!(instance.missing().is_none());

        let mut decoded = None;
        for chunk in &chunks[..2] {
            decoded = ingest(&mut instance, chunk, &mut egress).expect("valid");
        }
        assert_eq!(decoded, Some(Ok(message())));
        // nothing owned, nothing forwarded
        assert!(sent(&mut egress).is_empty());

        // nothing of ours to serve, but once decoded theirs is derivable
        let requester = NodeId::dummy(3);
        let (none, all) = (ChunksSubset::None, ChunksSubset::All);
        let yours = pull(header.pid(), false, none.clone(), all.clone());
        instance.serve(&yours, &requester, NOW, &mut egress);
        assert!(sent(&mut egress).is_empty());
        let mine = pull(header.pid(), false, all, none);
        instance.serve(&mine, &requester, NOW, &mut egress);
        assert_eq!(sent(&mut egress), [1, 5, 9]);
    }

    #[test]
    fn a_pull_gets_the_named_parts_that_are_held() {
        let context = context();
        let (header, chunks) = proposal_chunks(&context, 1);
        let mut instance = instance(&header, &context);
        let mut egress = ChunkEgress::new();
        let (none, all) = (ChunksSubset::None, ChunksSubset::All);
        let ids = |ids: &[WireChunkId]| ChunksSubset::Narrowed(ids.iter().copied().collect());

        // we hold our chunk 2. A second chunk would decode the proposal.
        ingest(&mut instance, &chunks[2], &mut egress).expect("valid");
        assert_eq!(sent(&mut egress), [2]);

        // validator 9 is not in the validator set
        let whole = pull(header.pid(), true, all.clone(), all);
        instance.serve(&whole, &NodeId::dummy(9), NOW, &mut egress);
        assert!(egress.drain().is_empty());

        // validator 3 gets the header and our chunk 2. Its own are not held.
        instance.serve(&whole, &NodeId::dummy(3), NOW, &mut egress);
        let (headers, sent) = drained(&mut egress);
        assert_eq!(headers, [header.clone()]);
        assert_eq!(sent, [2]);

        // the header alone
        let header_only = pull(header.pid(), true, none.clone(), none);
        instance.serve(&header_only, &NodeId::dummy(2), NOW, &mut egress);
        let (headers, sent) = drained(&mut egress);
        assert_eq!((headers.len(), sent.len()), (1, 0));

        // named ids: those of the owner that the pull names, when held
        let named = pull(header.pid(), false, ids(&[2, 4]), ids(&[2, 5, 6]));
        instance.serve(&named, &NodeId::dummy(0), NOW, &mut egress);
        let (headers, sent) = drained(&mut egress);
        assert!(headers.is_empty());
        assert_eq!(sent, [2]);

        // once decoded every chunk is derivable: the requester's, then ours
        ingest(&mut instance, &chunks[1], &mut egress).expect("valid");
        egress.drain();
        let named = pull(header.pid(), false, ids(&[4, 5]), ids(&[2, 5, 6]));
        instance.serve(&named, &NodeId::dummy(0), NOW, &mut egress);
        assert_eq!(drained(&mut egress).1, [2, 4, 6]);
    }

    #[test]
    fn what_is_missing_names_our_chunks_and_each_other_owner() {
        let context = context();
        let (header, chunks) = proposal_chunks(&context, 1);
        let mut instance = instance(&header, &context);
        let mut egress = ChunkEgress::new();
        let ids = |ids: &[WireChunkId]| ChunksSubset::Narrowed(ids.iter().copied().collect());

        // our chunk 2 is held
        ingest(&mut instance, &chunks[2], &mut egress).expect("valid");
        let missing = instance.missing().expect("not resolved");
        assert!(!missing.signed_header);
        assert_eq!(missing.mine, ids(&[6, 10]));
        let theirs = vec![
            (NodeId::dummy(0), ids(&[0, 4, 8])),
            (NodeId::dummy(3), ids(&[1, 5, 9])),
            (NodeId::dummy(2), ids(&[3, 7, 11])),
        ];
        assert_eq!(missing.theirs, theirs);

        // once resolved nothing is missing
        ingest(&mut instance, &chunks[1], &mut egress).expect("valid");
        assert!(instance.missing().is_none());
    }

    #[test]
    fn decoding_needs_the_source_count() {
        let context = context();
        let (header, chunks) = proposal_chunks(&context, 1);
        let mut instance = instance(&header, &context);
        let mut egress = ChunkEgress::new();

        // two source chunks: one received is not enough, any two decode
        assert_eq!(ingest(&mut instance, &chunks[1], &mut egress), Ok(None));
        let decoded = ingest(&mut instance, &chunks[3], &mut egress);
        assert_eq!(decoded, Ok(Some(Ok(message()))));
    }

    #[test]
    fn the_author_is_owed_nothing_by_itself() {
        let context = context_for(author(), 4);
        let (header, _) = proposal_chunks(&context, 1);
        let mut instance = instance(&header, &context);

        assert!(instance.take_obligation_fulfilled());
    }
}
