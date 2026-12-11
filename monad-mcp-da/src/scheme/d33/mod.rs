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

use monad_mcp_common::spec::ValidatorData as _;
use rand_chacha::ChaCha20Rng;

use super::{
    super::{
        assignment::{ChunkAssignment, ChunkId, PacketLossResistance, StakePartition},
        chunk::{ChunkData, InvalidChunk, PartiallyVerifiedChunk},
        types::{NodeId, Seed, ValidatorData},
        wire::v2,
    },
    PartialRoot,
};

mod chunks;

pub(crate) use self::chunks::{D33Decoder, D33Encoded};

// over the loss-scaled source count, for 3.3x in total
const REDUNDANCY: f32 = 3.0;

const PACKET_LOSS_RESISTANCE: PacketLossResistance = PacketLossResistance::new(11, 10);

pub const MAX_MESSAGE_LEN: usize = 1024 * 1024;

// the smallest message targets ceil(1 * 1.1) = 2 chunks, scaled to
// 6, plus one rounding chunk for the only validator: 7 leaves
const MIN_DEPTH: u8 = 4;
// the depth the largest message among MAX_VALIDATORS validators needs
const MAX_DEPTH: u8 = 13;

// D33 encoding scheme:
// - 3.3x redundancy: 3x over the source count scaled for 10% packet loss
// - every validator, the author included, owns its stake share
// - stake partition with round up chunks
// - round up chunks are relayed to a stake-proportional subset in second-hop
// - valset shuffled by the seed of the header
// - assigned round-robin
// - symbols are Reed-Solomon coded

// The sizes that a header fixes for its chunks among the validators.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct ChunkingDimension {
    // the tree has `depth` layers, so 2^(depth - 1) leaves
    depth: u8,
    // the layer that the signed header message carries: at most depth - 1
    frontier_layer: u8,
    num_source_chunks: usize,
}

impl ChunkingDimension {
    // The least depth that fits. None: no depth fits the message among
    // the validators.
    pub(crate) fn of(msg_len: u32, num_validators: usize, max_frontier_layer: u8) -> Option<Self> {
        let msg_len = bounded_len(msg_len)?;
        for depth in MIN_DEPTH..=MAX_DEPTH {
            let dimension = Self::at(msg_len, depth, max_frontier_layer);
            if dimension.fits(num_validators) {
                return Some(dimension);
            }
        }
        None
    }

    fn at(msg_len: usize, depth: u8, max_frontier_layer: u8) -> Self {
        let frontier_layer = max_frontier_layer.min(depth - 1);
        let symbol_len = symbol_len(depth - 1 - frontier_layer);
        Self {
            depth,
            frontier_layer,
            num_source_chunks: msg_len.div_ceil(symbol_len),
        }
    }

    // whether the chunks fit the leaves
    fn fits(&self, num_validators: usize) -> bool {
        // one rounding chunk per validator
        let scaled_target = scale(target(self.num_source_chunks));
        scaled_target + num_validators <= 1usize << (self.depth - 1)
    }

    pub(crate) fn depth(&self) -> u8 {
        self.depth
    }

    pub(crate) fn frontier_layer(&self) -> u8 {
        self.frontier_layer
    }

    pub(crate) fn num_source_chunks(&self) -> usize {
        self.num_source_chunks
    }

    // the hashes in the proof of each chunk
    pub(crate) fn proof_count(&self) -> usize {
        usize::from(self.depth - 1 - self.frontier_layer)
    }

    // the nodes in the frontier of the signed header message
    pub(crate) fn num_frontier_nodes(&self) -> usize {
        1 << self.frontier_layer
    }

    pub(crate) fn symbol_len(&self) -> usize {
        symbol_len(self.depth - 1 - self.frontier_layer)
    }
}

const fn symbol_len(proof_count: u8) -> usize {
    v2::BODY_LEN - v2::HASH_LEN * proof_count as usize
}

fn bounded_len(msg_len: u32) -> Option<usize> {
    let msg_len = msg_len as usize;
    if msg_len == 0 || msg_len > MAX_MESSAGE_LEN {
        return None;
    }
    Some(msg_len)
}

// the chunks a decoder needs once packet loss trims each obligation
const fn target(num_source_chunks: usize) -> usize {
    PACKET_LOSS_RESISTANCE.scale(num_source_chunks)
}

fn scale(target: usize) -> usize {
    (target as f32 * REDUNDANCY).ceil() as usize
}

// Note: can be expensive to calculate. Avoid recomputing when possible.
pub(crate) fn assignment(
    seed: &Seed,
    dimension: &ChunkingDimension,
    proposer: &NodeId,
    validator_data: &ValidatorData,
) -> ChunkAssignment {
    use rand::{SeedableRng as _, seq::SliceRandom as _};

    let mut weights = Vec::with_capacity(validator_data.len());
    for validator in validator_data.indices() {
        let node_id = validator_data.node_id(validator);
        weights.push((*node_id, *validator_data.stake(validator)));
    }
    weights.shuffle(&mut ChaCha20Rng::from_seed(*seed.as_bytes()));

    let partition = StakePartition::new(weights);
    let target = target(dimension.num_source_chunks);
    partition.assign_spm(proposer, target, REDUNDANCY, PACKET_LOSS_RESISTANCE)
}

// folds a chunk of the right sizes to its partial root
pub(crate) fn check(
    chunk_id: ChunkId,
    data: ChunkData,
    seed: &Seed,
    dimension: &ChunkingDimension,
) -> Result<PartiallyVerifiedChunk, InvalidChunk> {
    // decode relies on equal symbol lengths
    if data.symbol.len() != dimension.symbol_len() {
        return Err(InvalidChunk::BadSymbolLen);
    }
    if data.proof.len() != dimension.proof_count() {
        return Err(InvalidChunk::BadProof);
    }
    let leaf_idx = chunk_id.to_wire();
    let leaf = chunks::leaf_hash(seed, leaf_idx, &data.symbol);
    let partial_root = PartialRoot::fold(leaf, leaf_idx, &data.proof);
    Ok(PartiallyVerifiedChunk {
        data,
        leaf,
        partial_root,
    })
}

const _: () = {
    assert!(MAX_MESSAGE_LEN < 1 << (8 * v2::MSG_LEN_LEN));
    assert!(MAX_DEPTH <= super::merkle::Tree::MAX_DEPTH);
    // the leaves address as u16 chunk ids and as Reed-Solomon shards
    assert!(1usize << (MAX_DEPTH - 1) <= 1 << 14);
    assert!(symbol_len(0) == 1374);
    assert!(symbol_len(MAX_DEPTH - 1) == 990);
    // Reed-Solomon shards are even
    let mut proof_count = 0;
    while proof_count < MAX_DEPTH {
        assert!(symbol_len(proof_count).is_multiple_of(2));
        proof_count += 1;
    }
};

#[cfg(test)]
mod tests {
    use monad_mcp_common::MAX_VALIDATORS;

    use super::{
        super::super::{
            test_util::{MESSAGE_LEN, SLOT, author, context, header_at, staked_validator_data},
            types::{Lane, Slot},
        },
        *,
    };
    use crate::{spec::DAProposalSignature as _, stub::types::SecpProposalSignature};

    const FRONTIER_LAYER: u8 = SecpProposalSignature::FRONTIER_LAYER;

    fn dimension_for(msg_len: usize, num_validators: usize) -> Option<ChunkingDimension> {
        ChunkingDimension::of(msg_len as u32, num_validators, FRONTIER_LAYER)
    }

    fn dimension() -> ChunkingDimension {
        dimension_for(MESSAGE_LEN, 4).expect("fits")
    }

    fn seed() -> Seed {
        header_at(SLOT, Lane::new_unchecked(0)).seed()
    }

    #[test]
    fn the_least_depth_that_fits_is_picked() {
        // 2 source chunks target 3, scaled to 9, plus one rounding
        // chunk per validator: 13 for 4 (16 leaves, depth 5), 21 for 12
        // (32 leaves, depth 6)
        assert_eq!(dimension().depth(), 5);
        assert_eq!(dimension().num_source_chunks(), 2);
        assert_eq!(dimension_for(MESSAGE_LEN, 12).expect("fits").depth(), 6);

        assert!(dimension_for(0, 4).is_none());
        assert!(dimension_for(MAX_MESSAGE_LEN + 1, 4).is_none());
        // a message in range that no depth can carry
        assert!(dimension_for(MAX_MESSAGE_LEN, 20_000).is_none());
    }

    #[test]
    fn the_max_depth_is_the_one_the_largest_proposal_needs() {
        let deepest = dimension_for(MAX_MESSAGE_LEN, MAX_VALIDATORS);
        assert_eq!(deepest.expect("fits").depth(), MAX_DEPTH);
    }

    #[test]
    fn the_frontier_is_the_leaf_layer_of_a_low_tree() {
        // 16 leaves: the frontier is all of them, and a chunk has no proof
        let low = dimension();
        assert_eq!(low.frontier_layer(), 4);
        assert_eq!(low.num_frontier_nodes(), 16);
        assert_eq!(low.proof_count(), 0);
        assert_eq!(low.symbol_len(), 1374);

        let deepest = dimension_for(MAX_MESSAGE_LEN, MAX_VALIDATORS).expect("fits");
        assert_eq!(deepest.frontier_layer(), FRONTIER_LAYER);
        assert_eq!(deepest.num_frontier_nodes(), 32);
        assert_eq!(deepest.proof_count(), 7);
        assert_eq!(deepest.symbol_len(), 1374 - 7 * 32);
    }

    #[test]
    fn every_validator_is_in_the_table_however_small_its_stake() {
        let validator_data = staked_validator_data(&[1000, 1000, 1000, 1000, 1]);
        let dimension = dimension_for(MESSAGE_LEN, 5).expect("fits");
        let assignment = assignment(&seed(), &dimension, &author(), &validator_data);

        assert_eq!(assignment.num_nodes(), validator_data.len());
        for index in validator_data.indices() {
            let node = validator_data.node_id(index);
            assert!(assignment.index_of(node).is_some());
        }
    }

    #[test]
    fn every_validator_owns_its_share_including_the_author() {
        let context = context();
        let assignment = assignment(&seed(), &dimension(), &author(), &context.validator_data);

        // target 3 scaled to 9 over 4 equal validators: 2 each, plus
        // a rounding chunk each
        assert_eq!(assignment.num_chunks(), 12);
        assert_eq!(assignment.num_nodes(), 4);
        for id in 0..4 {
            let index = assignment
                .index_of(&NodeId::dummy(id))
                .expect("in the table");
            assert_eq!(assignment.owned_chunks(index).count(), 3);
        }
    }

    #[test]
    fn the_assignment_is_seeded_by_the_header() {
        let context = context();
        let validator_data = &context.validator_data;
        let dimension = dimension();
        let owners = |seed: &Seed| -> Vec<NodeId> {
            let assignment = assignment(seed, &dimension, &author(), validator_data);
            assignment
                .chunk_ids()
                .map(|id| *assignment.node(assignment.routing(id).owner_index()))
                .collect()
        };

        let same = owners(&seed());
        assert_eq!(same, owners(&seed()));

        let other_seeds = [
            header_at(Slot(2), Lane::new_unchecked(0)).seed(),
            header_at(Slot(4), Lane::new_unchecked(0)).seed(),
            header_at(SLOT, Lane::new_unchecked(1)).seed(),
        ];
        let mut distinct = vec![same];
        for seed in &other_seeds {
            let order = owners(seed);
            assert!(!distinct.contains(&order), "{order:?}");
            distinct.push(order);
        }
    }
}
