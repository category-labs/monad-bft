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

//! The chunks of a d33 proposal: Reed-Solomon symbols, each a leaf of
//! one merkle tree.

use std::collections::BTreeMap;

use bytes::Bytes;
use monad_crypto::hasher::{Hasher as _, HasherType};

use super::{
    super::{
        super::{
            assignment::ChunkId,
            chunk::{ChunkData, VerifiedChunk, WireChunkId},
            types::{MerkleHash, MerkleRoot, Seed},
        },
        Decoder, Encoded, MerkleFrontier,
        merkle::Tree,
        reed_solomon::ReedSolomon,
    },
    ChunkingDimension,
};

const CHUNK_TAG: &[u8] = b"\x1Emonad/raptorcast/chunk/1";

// every symbol of a message under its tree, so any chunk is derivable
pub(crate) struct D33Encoded {
    // in chunk id order
    symbols: Vec<Bytes>,
    tree: Tree,
    frontier_layer: u8,
}

impl D33Encoded {
    // The caller must pass the dimension of the message's length.
    pub(crate) fn encode(
        message: &Bytes,
        seed: &Seed,
        dimension: &ChunkingDimension,
        num_chunks: usize,
    ) -> Self {
        let code = reed_solomon(dimension, message.len(), num_chunks);
        let symbols = code.encode(message);
        assert!(symbols.len() == num_chunks);
        Self::from_symbols(symbols, seed, dimension)
    }

    pub(crate) fn from_symbols(
        symbols: Vec<Bytes>,
        seed: &Seed,
        dimension: &ChunkingDimension,
    ) -> Self {
        let mut leaves = Vec::with_capacity(symbols.len());
        for (leaf_idx, symbol) in symbols.iter().enumerate() {
            let leaf = leaf_hash(seed, leaf_idx as WireChunkId, symbol);
            leaves.push(leaf);
        }
        Self::from_leaves(symbols, leaves, dimension)
    }

    fn from_leaves(
        symbols: Vec<Bytes>,
        leaves: Vec<MerkleHash>,
        dimension: &ChunkingDimension,
    ) -> Self {
        let tree = Tree::from_leaves(dimension.depth(), leaves);
        Self {
            symbols,
            tree,
            frontier_layer: dimension.frontier_layer(),
        }
    }
}

impl Encoded for D33Encoded {
    fn root(&self) -> MerkleRoot {
        self.tree.root()
    }

    fn frontier(&self) -> MerkleFrontier {
        self.tree.frontier(self.frontier_layer)
    }

    fn chunk_data(&self, chunk_id: ChunkId) -> ChunkData {
        ChunkData {
            symbol: self.symbols[usize::from(chunk_id)].clone(),
            proof: self.tree.proof(chunk_id.to_wire(), self.frontier_layer),
        }
    }
}

// the chunks received of a d33 proposal. they decode once they are any
// num_source_chunks of the proposal.
pub(crate) struct D33Decoder {
    seed: Seed,
    dimension: ChunkingDimension,
    code: ReedSolomon,
    received: BTreeMap<ChunkId, VerifiedChunk>,
}

impl D33Decoder {
    pub(crate) fn new(
        seed: Seed,
        dimension: ChunkingDimension,
        msg_len: usize,
        num_chunks: usize,
    ) -> Self {
        let code = reed_solomon(&dimension, msg_len, num_chunks);
        Self {
            seed,
            dimension,
            code,
            received: BTreeMap::new(),
        }
    }

    fn leaf_of(&self, leaf_idx: WireChunkId, symbol: &Bytes) -> MerkleHash {
        let chunk_id = ChunkId::try_new(leaf_idx, self.code.num_chunks());
        let received = chunk_id.and_then(|chunk_id| self.received.get(&chunk_id));
        match received {
            Some(chunk) if chunk.data.symbol == symbol => chunk.leaf,
            _ => leaf_hash(&self.seed, leaf_idx, symbol),
        }
    }
}

impl Decoder for D33Decoder {
    type Encoded = D33Encoded;

    fn contains(&self, chunk_id: ChunkId) -> bool {
        self.received.contains_key(&chunk_id)
    }

    fn chunk_data(&self, chunk_id: ChunkId) -> Option<ChunkData> {
        let received = self.received.get(&chunk_id)?;
        Some(received.data.clone())
    }

    fn insert(&mut self, chunk_id: ChunkId, chunk: VerifiedChunk) {
        self.received.insert(chunk_id, chunk);
    }

    fn try_decode(&mut self) -> Option<(Bytes, D33Encoded)> {
        if self.received.len() < self.code.num_source_chunks() {
            return None;
        }
        let symbols = self
            .received
            .iter()
            .map(|(chunk_id, received)| (*chunk_id, &received.data.symbol));
        // assuming MDS code: decoding at K symbols is infallible.
        let message = self.code.decode(symbols);

        // re-encoding
        let symbols = self.code.encode(&message);
        assert!(symbols.len() <= WireChunkId::MAX as usize);
        let mut leaves = Vec::with_capacity(symbols.len());
        for (leaf_idx, symbol) in symbols.iter().enumerate() {
            let leaf = self.leaf_of(leaf_idx as WireChunkId, symbol);
            leaves.push(leaf);
        }

        let encoded = D33Encoded::from_leaves(symbols, leaves, &self.dimension);
        Some((message, encoded))
    }
}

fn reed_solomon(dimension: &ChunkingDimension, msg_len: usize, num_chunks: usize) -> ReedSolomon {
    let num_source_chunks = dimension.num_source_chunks();
    ReedSolomon::new(
        num_chunks,
        num_source_chunks,
        dimension.symbol_len(),
        msg_len,
    )
}

// the seed makes the root pin the scheme, the scope and the message length
pub(super) fn leaf_hash(seed: &Seed, chunk_id: WireChunkId, symbol: &[u8]) -> MerkleHash {
    let mut hasher = HasherType::new();
    hasher.update(CHUNK_TAG);
    hasher.update(seed.as_bytes());
    hasher.update(chunk_id.to_le_bytes());
    hasher.update(symbol);
    MerkleHash(hasher.hash().0)
}

#[cfg(test)]
mod tests {
    use super::{
        super::{
            super::{
                super::{
                    chunk::InvalidChunk,
                    test_util::{MESSAGE_LEN, SLOT, header_at},
                    types::Lane,
                },
                Chunks, ProposalChunks as _,
            },
            check,
        },
        *,
    };
    use crate::{spec::DAProposalSignature as _, stub::types::SecpProposalSignature};

    const FRONTIER_LAYER: u8 = SecpProposalSignature::FRONTIER_LAYER;

    // the default fixture's dimension: 2 source chunks
    fn dimension() -> ChunkingDimension {
        ChunkingDimension::of(MESSAGE_LEN as u32, 4, FRONTIER_LAYER).expect("fits")
    }

    fn seed() -> Seed {
        header_at(SLOT, Lane::new_unchecked(0)).seed()
    }

    fn message() -> Bytes {
        Bytes::from(vec![7u8; MESSAGE_LEN])
    }

    fn encoded() -> D33Encoded {
        D33Encoded::encode(&message(), &seed(), &dimension(), 9)
    }

    fn decoder() -> D33Decoder {
        D33Decoder::new(seed(), dimension(), MESSAGE_LEN, 9)
    }

    // the chunk as an instance takes it: checked, then held by the frontier
    fn verified(encoded: &D33Encoded, chunk_id: ChunkId) -> VerifiedChunk {
        let data = encoded.chunk_data(chunk_id);
        let checked = check(chunk_id, data, &seed(), &dimension()).expect("of the right sizes");
        let verified = encoded.frontier().verify(checked);
        verified.expect("under the frontier")
    }

    #[test]
    fn an_encoding_derives_every_chunk_with_its_proof() {
        let encoded = encoded();
        assert_eq!(encoded.frontier().root(), encoded.root());
        for wire in 0..9 {
            let chunk_id = ChunkId::unchecked(wire);
            let data = encoded.chunk_data(chunk_id);
            assert_eq!(data.symbol.len(), dimension().symbol_len());
            assert_eq!(data.proof.len(), dimension().proof_count());
            verified(&encoded, chunk_id);
        }
    }

    #[test]
    fn a_chunk_binds_to_the_seed_and_its_id() {
        let encoded = encoded();
        let frontier = encoded.frontier();
        let zero = ChunkId::unchecked(0);
        let data = encoded.chunk_data(zero);

        let other_seed = header_at(SLOT, Lane::new_unchecked(1)).seed();
        let under_other_seed = check(zero, data.clone(), &other_seed, &dimension());
        assert!(frontier.verify(under_other_seed.expect("sizes")).is_none());

        let as_other_id = check(ChunkId::unchecked(1), data, &seed(), &dimension());
        assert!(frontier.verify(as_other_id.expect("sizes")).is_none());
    }

    #[test]
    fn a_chunk_of_other_sizes_is_rejected() {
        let encoded = encoded();
        let zero = ChunkId::unchecked(0);

        let mut short = encoded.chunk_data(zero);
        short.symbol = short.symbol.slice(2..);
        let checked = check(zero, short, &seed(), &dimension());
        assert_eq!(checked, Err(InvalidChunk::BadSymbolLen));

        let mut long_proof = encoded.chunk_data(zero);
        long_proof.proof = vec![MerkleHash([0; 32])].into_boxed_slice();
        let checked = check(zero, long_proof, &seed(), &dimension());
        assert_eq!(checked, Err(InvalidChunk::BadProof));
    }

    #[test]
    fn leaf_of_equals_leaf_hash_for_any_received_chunks() {
        let encoded = encoded();
        // the even chunks received with their symbols, the odd ones with
        // another symbol, whose leaf must not be taken
        let other = Bytes::from(vec![0u8; encoded.symbols[0].len()]);
        let mut decoder = decoder();
        for wire in 0..9 {
            let chunk_id = ChunkId::unchecked(wire);
            let mut data = encoded.chunk_data(chunk_id);
            if !wire.is_multiple_of(2) {
                data.symbol = other.clone();
            }
            let leaf = leaf_hash(&seed(), wire, &data.symbol);
            decoder.insert(chunk_id, VerifiedChunk { data, leaf });
        }

        for (leaf_idx, symbol) in encoded.symbols.iter().enumerate() {
            let leaf_idx = leaf_idx as WireChunkId;
            let leaf = decoder.leaf_of(leaf_idx, symbol);
            assert_eq!(leaf, leaf_hash(&seed(), leaf_idx, symbol));
        }
    }

    #[test]
    fn received_chunks_are_held_until_decoded_then_every_chunk_is() {
        let encoded = encoded();
        let root = encoded.root();
        let chunk = |wire| {
            let chunk_id = ChunkId::unchecked(wire);
            (chunk_id, verified(&encoded, chunk_id))
        };
        let mut chunks = Chunks::Decoding(decoder());

        let (eight, data) = chunk(8);
        assert!(chunks.insert(eight, data.clone()));
        assert!(!chunks.insert(eight, data));
        assert!(chunks.contains(eight));
        let (zero, zero_data) = chunk(0);
        assert!(!chunks.contains(zero));
        assert_eq!(chunks.chunk_data(zero), None);
        assert_eq!(chunks.try_resolve(&root), None);

        let (five, data) = chunk(5);
        assert!(chunks.insert(five, data));
        assert_eq!(chunks.try_resolve(&root), Some(Ok(message())));
        assert_eq!(chunks.try_resolve(&root), None);
        assert!(chunks.is_resolved());

        // every chunk is derivable, and nothing is new
        assert!(chunks.contains(zero));
        assert!(!chunks.insert(zero, zero_data));
    }
}
