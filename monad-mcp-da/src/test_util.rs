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

// Shared test fixtures. By default: four equal-stake validators,
// validator 0 authoring proposals at index 0, the local node being
// validator 1.

use std::sync::Arc;

use bytes::Bytes;

use super::{
    assignment::{ChunkAssignment, PacketLossResistance},
    egress::ChunkEgress,
    epoch::election::{Election as _, FixedProposerSchedule},
    first_hop::FirstHopDissemination,
    instance_rc::RaptorcastInstance,
    layout::ProposalLayout,
    message::Dissemination,
    pending_chunk_store::PendingChunkStore,
    runtime::{DAConfig, DAContext, Timing},
    scheme::{self, ChunkingDimension, Encoded, Resolved, d33::D33Encoded},
    types::{
        EpochHandle, Lane, MerkleHash, MerkleRoot, NodeId, ProposalHeader, ProposalKeyPair,
        ProposalScope, ProposerSet, Scheme, SignedProposalHeader, Slot, Stake, Timestamp,
        TimestampDelta, ValidatorData,
    },
    wire::{Chunk, SignedHeaderMsg},
};

pub(crate) const SLOT: Slot = Slot(1);
pub(crate) const NOW: Timestamp = Timestamp::GENESIS;

// Delta of 100 ms: pulls from 100 ms after the deadline, every 200 ms
pub(crate) fn da_config() -> DAConfig {
    DAConfig {
        completed_slot_retention: 1,
        delta: TimestampDelta::from_millis(100),
    }
}

pub(crate) fn timing() -> Timing {
    da_config().timing()
}
// two source chunks, and a length whose seed deals the default fixture in
// the order that `proposal_chunks_from` states
pub(crate) const MESSAGE_LEN: usize = 1488;
pub(crate) const PACKET_LOSS_RESISTANCE: PacketLossResistance = PacketLossResistance::new(11, 10);

pub(crate) fn author() -> NodeId {
    NodeId::dummy(0)
}

pub(crate) fn validator_data(n: u64) -> ValidatorData {
    staked_validator_data(&vec![1; n as usize])
}

// validator i holds stakes[i]
pub(crate) fn staked_validator_data(stakes: &[u64]) -> ValidatorData {
    use monad_mcp_common::spec::KeyPair as _;

    let mut valset = Vec::new();
    let mut mapping = Vec::new();
    for (id, stake) in stakes.iter().enumerate() {
        let node = NodeId::dummy(id as u64);
        valset.push((node, Stake::from(*stake)));
        mapping.push((node, node.keypair().pubkey()));
    }
    ValidatorData::new(valset.into_iter().collect(), mapping.into_iter().collect())
}

// the node's view of a slot with `num_validators` equal-stake validators
pub(crate) fn context_for(self_id: NodeId, num_validators: u64) -> DAContext {
    DAContext {
        self_id,
        validator_data: Arc::new(validator_data(num_validators)),
    }
}

pub(crate) fn context() -> DAContext {
    context_for(NodeId::dummy(1), 4)
}

// the listed nodes propose at their position
pub(crate) fn proposer_set(proposers: Vec<NodeId>) -> ProposerSet {
    let election = FixedProposerSchedule::new(proposers);
    election.proposers_at(SLOT).expect("a fixed schedule")
}

// an epoch of `num_validators` equal-stake validators, where the listed
// nodes propose at their position in every slot
pub(crate) fn epoch_handle(num_validators: u64, proposers: Vec<NodeId>) -> EpochHandle {
    let election = FixedProposerSchedule::new(proposers);
    EpochHandle::new(validator_data(num_validators), election)
}

// a d33 header of a MESSAGE_LEN message, with no encoding under its root
pub(crate) fn header_at(slot: Slot, lane: Lane) -> ProposalHeader {
    ProposalHeader {
        scheme: Scheme::D33,
        scope: ProposalScope::new(slot, lane),
        msg_len: MESSAGE_LEN as u32,
        root: MerkleRoot(MerkleHash([0; 32])),
    }
}

// the dimension of a MESSAGE_LEN message among the validators
pub(crate) fn dimension(context: &DAContext) -> ChunkingDimension {
    use monad_mcp_common::spec::ValidatorData as _;

    let num_validators = context.validator_data.len();
    scheme::dimension(MESSAGE_LEN as u32, num_validators).expect("fits a depth")
}

// the default fixture's assignment: of the author's proposal at lane 0
pub(crate) fn assignment(context: &DAContext) -> ChunkAssignment {
    let seed = header_at(SLOT, Lane::new_unchecked(0)).seed();
    scheme::assignment(
        &seed,
        &dimension(context),
        &author(),
        &context.validator_data,
    )
}

// the header as validator `author_id` signs it
pub(crate) fn signed_header(header: ProposalHeader, author_id: u64) -> SignedProposalHeader {
    use monad_mcp_cadence::spec::ProposalHeader as _;
    use monad_mcp_common::spec::ProposalKeyPair as _;

    let key_pair = ProposalKeyPair::dummy(NodeId::dummy(author_id));
    let sig = key_pair.sign(header.pid().as_bytes());
    SignedProposalHeader { header, sig }
}

// the signed header message and every chunk of a first hop, in wire id
// order
fn chunks_of(first_hop: &FirstHopDissemination) -> (SignedHeaderMsg, Vec<Chunk>) {
    let Dissemination { header, chunks } = first_hop.whole();
    let mut all = Vec::with_capacity(chunks.len());
    for (chunk_id, data) in chunks {
        all.push(Chunk {
            header: header.clone(),
            chunk_id,
            data,
        });
    }
    (first_hop.signed_header_msg(), all)
}

// the first hop of a MESSAGE_LEN message that validator `author_id`
// proposes among the validators of `context`
pub(crate) fn first_hop_under(
    context: &DAContext,
    scheme: Scheme,
    scope: ProposalScope,
    author_id: u64,
    payload: u8,
) -> FirstHopDissemination {
    let message = Bytes::from(vec![payload; MESSAGE_LEN]);
    let proposer = NodeId::dummy(author_id);
    let key = ProposalKeyPair::dummy(proposer);
    let validators = &context.validator_data;
    let first_hop =
        FirstHopDissemination::build(scheme, scope, &message, &key, &proposer, validators);
    first_hop.expect("the fixture's message fits")
}

// the default fixture's first hop: of the author's proposal at lane 0
pub(crate) fn first_hop(context: &DAContext, payload: u8) -> FirstHopDissemination {
    let scope = ProposalScope::new(SLOT, Lane::new_unchecked(0));
    first_hop_under(context, Scheme::D33, scope, 0, payload)
}

// encode a distinct proposal per payload byte, authored by validator
// `author_id` for `slot`. Under the default fixture: 2 source chunks at
// 3.3x redundancy are 9 shares over the 4 validators, the author
// included, so each owns 2 whole chunks and 1 partial chunk, 12 in all.
// Dealt round-robin in the shuffled order 0, 3, 1, 2: ids 0, 4 and 8 by
// the author, 1, 5 and 9 by validator 3, 2, 6 and 10 by validator 1, 3, 7
// and 11 by validator 2.
pub(crate) fn proposal_chunks_from(
    context: &DAContext,
    author_id: u64,
    slot: Slot,
    payload: u8,
) -> (SignedHeaderMsg, Vec<Chunk>) {
    let scope = ProposalScope::new(slot, Lane::new_unchecked(0));
    proposal_chunks_under(context, Scheme::D33, scope, author_id, payload)
}

// the proposal of a MESSAGE_LEN message under a given scheme and scope
pub(crate) fn proposal_chunks_under(
    context: &DAContext,
    scheme: Scheme,
    scope: ProposalScope,
    author_id: u64,
    payload: u8,
) -> (SignedHeaderMsg, Vec<Chunk>) {
    chunks_of(&first_hop_under(context, scheme, scope, author_id, payload))
}

pub(crate) fn proposal_chunks(context: &DAContext, payload: u8) -> (SignedHeaderMsg, Vec<Chunk>) {
    proposal_chunks_from(context, 0, SLOT, payload)
}

// the default fixture's proposal with the chunk data taken out
#[cfg(feature = "enable_hollow")]
pub(crate) fn hollow_proposal_chunks(
    context: &DAContext,
    payload: u8,
) -> (SignedHeaderMsg, Vec<Chunk>) {
    let scope = ProposalScope::new(SLOT, Lane::new_unchecked(0));
    proposal_chunks_under(context, Scheme::D33Hollow, scope, 0, payload)
}

// a proposal whose chunks all verify under its root but do not decode
// to a message that re-encodes to it: the first half of the symbols
// carry one payload, the second half another
pub(crate) fn inconsistent_proposal_chunks(context: &DAContext) -> (SignedHeaderMsg, Vec<Chunk>) {
    let dimension = dimension(context);
    let assignment = assignment(context);
    let num_chunks = assignment.num_chunks();
    let mut header = header_at(SLOT, Lane::new_unchecked(0));

    let mut symbols = Vec::with_capacity(num_chunks);
    for i in 0..num_chunks {
        let payload = if i < num_chunks / 2 { 1 } else { 2 };
        symbols.push(Bytes::from(vec![payload; dimension.symbol_len()]));
    }
    let encoded = D33Encoded::from_symbols(symbols, &header.seed(), &dimension);
    header.root = encoded.root();

    let layout = ProposalLayout::new(header, &author(), &context.validator_data);
    let layout = layout.expect("the fixture's message fits");
    let key = ProposalKeyPair::dummy(author());
    let first_hop = FirstHopDissemination::new(layout, Box::new(encoded), &key);
    chunks_of(&first_hop)
}

// the chunks, which share a header, as one dissemination
pub(crate) fn group(chunks: &[Chunk]) -> Dissemination {
    let header = chunks.first().expect("nonempty chunks").header.clone();
    let mut grouped = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        assert_eq!(chunk.header, header, "chunks share a header");
        grouped.push((chunk.chunk_id, chunk.data.clone()));
    }
    Dissemination {
        header,
        chunks: grouped,
    }
}

// what a node of `context` resolves when it gets the signed header message
// and then every chunk of the proposal from its proposer
pub(crate) fn resolve_from_author(
    context: &DAContext,
    first_hop: &FirstHopDissemination,
) -> Vec<Resolved> {
    let SignedHeaderMsg {
        signed_header,
        frontier,
    } = first_hop.signed_header_msg();
    let author = context.self_id;
    let pending = PendingChunkStore::new(signed_header.header, &author, context);
    let pending = pending.expect("the fixture's message fits");
    let mut egress = ChunkEgress::new();
    let serve_window = timing().serve_window;
    let mut instance = RaptorcastInstance::new(
        pending,
        signed_header.sig,
        frontier,
        &context.self_id,
        serve_window,
        &mut egress,
    );

    let mut resolved = Vec::new();
    for (wire_chunk_id, data) in first_hop.whole().chunks {
        let ingested = instance.ingest(wire_chunk_id, data, &author, &mut egress);
        ingested.expect("a chunk of the proposal");
        resolved.extend(instance.try_resolve(&mut egress));
    }
    resolved
}
