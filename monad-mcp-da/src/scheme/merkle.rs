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

use std::sync::Arc;

use monad_crypto::hasher::{Hasher as _, HasherType};

use super::super::{
    chunk::{PartiallyVerifiedChunk, VerifiedChunk},
    types::{MerkleHash, MerkleRoot},
};

// the hash of a leaf that no chunk has
const ABSENT: MerkleHash = MerkleHash([0; 32]);

fn node_hash(left: &MerkleHash, right: &MerkleHash) -> MerkleHash {
    let mut hasher = HasherType::new();
    hasher.update(left.0);
    hasher.update(right.0);
    MerkleHash(hasher.hash().0)
}

// A full binary tree of 32-byte hashes. A tree of depth d has d layers:
// layer 0 is the root and layer d - 1 holds the 2^(d-1) leaves.
pub(crate) struct Tree {
    // every layer in one vector, the root first
    nodes: Vec<MerkleHash>,
    depth: u8,
}

impl Tree {
    pub(crate) const MAX_DEPTH: u8 = 16;

    // The caller must ensure the depth is in 1..=MAX_DEPTH and the leaves fit it.
    pub(crate) fn from_leaves(depth: u8, leaves: impl IntoIterator<Item = MerkleHash>) -> Self {
        assert!((1..=Self::MAX_DEPTH).contains(&depth));
        let leaf_layer = depth - 1;
        let first_leaf = layer_start(leaf_layer);
        let mut nodes = vec![ABSENT; layer_start(depth)];
        let mut num_leaves = 0;
        for (slot, leaf) in nodes[first_leaf..].iter_mut().zip(leaves) {
            *slot = leaf;
            num_leaves += 1;
        }
        assert!(num_leaves <= 1usize << leaf_layer);

        for parent in (0..first_leaf).rev() {
            nodes[parent] = node_hash(&nodes[2 * parent + 1], &nodes[2 * parent + 2]);
        }
        Self { nodes, depth }
    }

    pub(crate) fn root(&self) -> MerkleRoot {
        MerkleRoot(self.nodes[0])
    }

    // The caller must ensure the layer exists.
    pub(crate) fn frontier(&self, layer: u8) -> MerkleFrontier {
        assert!(layer < self.depth);
        let nodes = &self.nodes[layer_start(layer)..layer_start(layer + 1)];
        MerkleFrontier(nodes.into())
    }

    // The siblings from the leaf up to the layer, the lowest first. The
    // caller must ensure the leaf and the layer exist.
    pub(crate) fn proof(&self, leaf_idx: u16, layer: u8) -> Box<[MerkleHash]> {
        assert!(layer < self.depth);
        let leaf_layer = self.depth - 1;
        let mut node = layer_start(leaf_layer) + usize::from(leaf_idx);
        let mut siblings = Vec::with_capacity(usize::from(leaf_layer - layer));
        for _ in layer..leaf_layer {
            let sibling = if node % 2 == 1 { node + 1 } else { node - 1 };
            siblings.push(self.nodes[sibling]);
            node = (node - 1) / 2;
        }
        siblings.into_boxed_slice()
    }
}

// the index of the first node of a layer
const fn layer_start(layer: u8) -> usize {
    (1usize << layer) - 1
}

// The node of a frontier that a chunk's proof leads to.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct PartialRoot {
    index: u16,
    node: MerkleHash,
}

impl PartialRoot {
    pub(crate) fn new(index: u16, node: MerkleHash) -> Self {
        Self { index, node }
    }

    pub(crate) fn fold(leaf: MerkleHash, leaf_idx: u16, proof: &[MerkleHash]) -> Self {
        let mut node = leaf;
        let mut index = leaf_idx;
        for sibling in proof {
            node = match index % 2 {
                0 => node_hash(&node, sibling),
                _ => node_hash(sibling, &node),
            };
            index /= 2;
        }
        Self { index, node }
    }
}

// One whole layer of a proposal's tree, which its signed header message
// carries. Cheap to clone.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct MerkleFrontier(Arc<[MerkleHash]>);

impl MerkleFrontier {
    // None unless the nodes are one layer: a power of two of them
    pub fn new(nodes: Vec<MerkleHash>) -> Option<Self> {
        if !nodes.len().is_power_of_two() {
            return None;
        }
        Some(Self(nodes.into()))
    }

    pub fn nodes(&self) -> &[MerkleHash] {
        &self.0
    }

    pub fn root(&self) -> MerkleRoot {
        let mut layer = self.0.to_vec();
        while layer.len() > 1 {
            let mut parents = Vec::with_capacity(layer.len() / 2);
            for pair in layer.chunks_exact(2) {
                parents.push(node_hash(&pair[0], &pair[1]));
            }
            layer = parents;
        }
        MerkleRoot(layer[0])
    }

    // None unless the chunk's partial root is a node of this frontier
    pub(crate) fn verify(&self, chunk: PartiallyVerifiedChunk) -> Option<VerifiedChunk> {
        let PartialRoot { index, node } = chunk.partial_root;
        if self.0.get(usize::from(index)) != Some(&node) {
            return None;
        }
        Some(VerifiedChunk {
            data: chunk.data,
            leaf: chunk.leaf,
        })
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{super::super::chunk::ChunkData, *};

    fn leaf(byte: u8) -> MerkleHash {
        MerkleHash([byte; 32])
    }

    fn folded(tree: &Tree, leaf_idx: u16, leaf: MerkleHash, layer: u8) -> PartiallyVerifiedChunk {
        let proof = tree.proof(leaf_idx, layer);
        let partial_root = PartialRoot::fold(leaf, leaf_idx, &proof);
        let data = ChunkData {
            symbol: Bytes::new(),
            proof,
        };
        PartiallyVerifiedChunk {
            data,
            leaf,
            partial_root,
        }
    }

    #[test]
    fn a_proof_leads_its_leaf_to_one_node_of_every_layer() {
        let leaves = [leaf(1), leaf(2), leaf(3), leaf(4), leaf(5)];
        let tree = Tree::from_leaves(4, leaves);

        for layer in 0..4u8 {
            let frontier = tree.frontier(layer);
            assert_eq!(frontier.nodes().len(), 1 << layer);
            assert_eq!(frontier.root(), tree.root());

            for (idx, leaf) in leaves.iter().enumerate() {
                let idx = idx as u16;
                let chunk = folded(&tree, idx, *leaf, layer);
                assert_eq!(chunk.data.proof.len(), usize::from(3 - layer));
                assert!(frontier.verify(chunk).is_some());

                let other_leaf = folded(&tree, idx, self::leaf(9), layer);
                assert!(frontier.verify(other_leaf).is_none());
                let mut other_index = folded(&tree, idx, *leaf, layer);
                other_index.partial_root.index ^= 1;
                assert!(frontier.verify(other_index).is_none());
            }
        }
    }

    #[test]
    fn a_frontier_of_another_layer_holds_no_chunk() {
        let tree = Tree::from_leaves(4, [leaf(1), leaf(2), leaf(3)]);
        let chunk = folded(&tree, 2, leaf(3), 2);
        assert!(tree.frontier(1).verify(chunk).is_none());
    }

    #[test]
    fn an_absent_leaf_is_zero() {
        let padded = Tree::from_leaves(3, [leaf(1), leaf(2), ABSENT, ABSENT]);
        let short = Tree::from_leaves(3, [leaf(1), leaf(2)]);
        assert_eq!(padded.root(), short.root());
        assert_ne!(short.root(), Tree::from_leaves(3, [leaf(1)]).root());
    }

    #[test]
    fn a_frontier_is_one_layer() {
        assert!(MerkleFrontier::new(vec![]).is_none());
        assert!(MerkleFrontier::new(vec![leaf(1); 3]).is_none());
        let single = MerkleFrontier::new(vec![leaf(1)]).expect("one node");
        assert_eq!(single.root(), MerkleRoot(leaf(1)));
    }
}
