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
    collections::{BTreeSet, HashMap},
    sync::{
        Arc, LazyLock, Mutex, MutexGuard, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

use bytes::Bytes;

use super::{
    super::{
        assignment::ChunkId,
        chunk::{ChunkData, InvalidChunk, PartiallyVerifiedChunk, VerifiedChunk},
        types::{MerkleHash, MerkleRoot, ProposalHeader},
    },
    Decoder, Encoded, MerkleFrontier, PartialRoot,
};

// D33 with the chunk data taken out, for tests: the same dimension,
// assignment and decode rule. The root is a digest of the message, the
// frontier is the root alone, and a decoder takes the message from thin air.

// the encoding a proposer signs: `message` under the root it declares
pub(crate) fn encode(message: &Bytes) -> Published {
    Published(SharedMessage::publish(message.clone()))
}

// Makes the published hollow proposal of the header an invalid encoding:
// its chunks bind to the root that its proposer signed, and they decode to
// a message that encodes to another root. For a Byzantine proposer in
// simulations. The caller must taint before a node decodes the proposal.
pub fn taint(header: &ProposalHeader) {
    if let Some(shared) = SharedMessage::lookup(&header.root) {
        shared.tainted.store(true, Ordering::Relaxed);
    }
}

// folds a chunk to the root that its stand-in proof names
pub(crate) fn check(
    chunk_id: ChunkId,
    data: ChunkData,
) -> Result<PartiallyVerifiedChunk, InvalidChunk> {
    if !data.symbol.is_empty() {
        return Err(InvalidChunk::BadSymbolLen);
    }
    let [proof] = *data.proof else {
        return Err(InvalidChunk::BadProof);
    };
    let MerkleRoot(node) = stand_in_proof(chunk_id, &MerkleRoot(proof));
    Ok(PartiallyVerifiedChunk {
        data,
        leaf: NO_LEAF,
        partial_root: PartialRoot::new(0, node),
    })
}

// a hollow chunk has no symbol to hash
const NO_LEAF: MerkleHash = MerkleHash([0; 32]);

// the chunk ids received under a hollow root. any num_source_chunks of
// them decode, which is exact for an MDS code such as Reed-Solomon.
pub(crate) struct HollowDecoder {
    root: MerkleRoot,
    num_source_chunks: usize,
    received: BTreeSet<ChunkId>,
    // None when no node holds the message, as under a forged root
    shared: Option<HollowEncoded>,
}

impl HollowDecoder {
    pub(crate) fn new(root: MerkleRoot, num_source_chunks: usize, num_chunks: usize) -> Self {
        assert!(0 < num_source_chunks && num_source_chunks <= num_chunks);
        Self {
            root,
            num_source_chunks,
            received: BTreeSet::new(),
            shared: SharedMessage::lookup(&root),
        }
    }
}

impl Decoder for HollowDecoder {
    type Encoded = HollowEncoded;

    fn contains(&self, chunk_id: ChunkId) -> bool {
        self.received.contains(&chunk_id)
    }

    fn chunk_data(&self, chunk_id: ChunkId) -> Option<ChunkData> {
        if !self.contains(chunk_id) {
            return None;
        }
        let data = hollow_chunk(chunk_id, &self.root);
        Some(data)
    }

    fn insert(&mut self, chunk_id: ChunkId, _chunk: VerifiedChunk) {
        self.received.insert(chunk_id);
    }

    fn try_decode(&mut self) -> Option<(Bytes, HollowEncoded)> {
        if self.received.len() < self.num_source_chunks {
            return None;
        }
        let shared = self.shared.clone()?;
        let message = shared.message.clone();
        Some((message, shared))
    }
}

// a decoded message is the encoding of itself, under the root it
// encodes to
pub(crate) type HollowEncoded = Arc<SharedMessage>;

impl Encoded for HollowEncoded {
    fn root(&self) -> MerkleRoot {
        self.actual()
    }

    fn frontier(&self) -> MerkleFrontier {
        frontier_of(&self.declared)
    }

    fn chunk_data(&self, chunk_id: ChunkId) -> ChunkData {
        hollow_chunk(chunk_id, &self.declared)
    }
}

// a published message as its proposer presents it: under the root it
// declares, whether or not the message encodes to it
pub(crate) struct Published(Arc<SharedMessage>);

impl Encoded for Published {
    fn root(&self) -> MerkleRoot {
        self.0.declared
    }

    fn frontier(&self) -> MerkleFrontier {
        frontier_of(&self.0.declared)
    }

    fn chunk_data(&self, chunk_id: ChunkId) -> ChunkData {
        hollow_chunk(chunk_id, &self.0.declared)
    }
}

fn frontier_of(root: &MerkleRoot) -> MerkleFrontier {
    MerkleFrontier::new(vec![root.0]).expect("one node is a layer")
}

// what a chunk under root carries: no symbol, and a one-element proof
fn hollow_chunk(chunk_id: ChunkId, root: &MerkleRoot) -> ChunkData {
    let MerkleRoot(proof) = stand_in_proof(chunk_id, root);
    ChunkData {
        symbol: Bytes::new(),
        proof: Box::new([proof]),
    }
}

// the root with the chunk id folded into its last bytes. it binds the
// chunk to both without a hash, and folding the id in again gives the root.
fn stand_in_proof(chunk_id: ChunkId, root: &MerkleRoot) -> MerkleRoot {
    let MerkleRoot(mut proof) = *root;
    let id = chunk_id.to_wire().to_le_bytes();
    let tail = proof.0.len() - id.len();
    for (byte, id_byte) in proof.0[tail..].iter_mut().zip(id) {
        *byte ^= id_byte;
    }
    MerkleRoot(proof)
}

// the messages of the hollow proposals that some node holds, by the root
// their proposer declared
static THIN_AIR: LazyLock<Mutex<HashMap<MerkleRoot, Weak<SharedMessage>>>> =
    LazyLock::new(Default::default);

fn thin_air() -> MutexGuard<'static, HashMap<MerkleRoot, Weak<SharedMessage>>> {
    THIN_AIR.lock().expect("no thread panics holding thin air")
}

// a proposal's message, shared by every node that holds its hollow
// chunks. it leaves thin air with its last holder.
pub(crate) struct SharedMessage {
    // the root the proposer signed, which is the key in thin air
    declared: MerkleRoot,
    message: Bytes,
    // the message does not encode to the declared root
    tainted: AtomicBool,
}

impl SharedMessage {
    // a declared root determines its message, so a live one is reused
    fn publish(message: Bytes) -> Arc<Self> {
        let declared = root_of(&message);
        let mut thin_air = thin_air();
        if let Some(shared) = thin_air.get(&declared).and_then(Weak::upgrade) {
            assert!(shared.message == message, "two messages share a root");
            return shared;
        }
        let shared = Arc::new(Self {
            declared,
            message,
            tainted: AtomicBool::new(false),
        });
        thin_air.insert(declared, Arc::downgrade(&shared));
        shared
    }

    fn lookup(root: &MerkleRoot) -> Option<Arc<Self>> {
        thin_air().get(root).and_then(Weak::upgrade)
    }

    // the root the message encodes to
    fn actual(&self) -> MerkleRoot {
        let MerkleRoot(mut actual) = self.declared;
        if self.tainted.load(Ordering::Relaxed) {
            actual.0[0] ^= 1;
        }
        MerkleRoot(actual)
    }
}

// the root a message encodes to under a hollow scheme: its digest
fn root_of(message: &[u8]) -> MerkleRoot {
    let digest = monad_mcp_common::stub::noncrypto_digest(message).to_le_bytes();
    let mut root = MerkleHash([0; 32]);
    root.0[..digest.len()].copy_from_slice(&digest);
    MerkleRoot(root)
}

impl Drop for SharedMessage {
    fn drop(&mut self) {
        let mut thin_air = thin_air();
        let in_use = thin_air
            .get(&self.declared)
            .is_some_and(|entry| entry.strong_count() > 0);
        if !in_use {
            thin_air.remove(&self.declared);
        }
    }
}

#[cfg(test)]
mod tests {
    use rand::{SeedableRng as _, seq::SliceRandom as _};
    use rand_chacha::ChaCha20Rng;

    use super::{
        super::{
            super::{
                test_util::{MESSAGE_LEN, SLOT, header_at},
                types::{Lane, Seed},
            },
            ChunkingDimension, Chunks, ProposalChunks as _,
            d33::{self, D33Decoder, D33Encoded},
        },
        *,
    };
    use crate::{spec::DAProposalSignature as _, stub::types::SecpProposalSignature};

    const FRONTIER_LAYER: u8 = SecpProposalSignature::FRONTIER_LAYER;

    type HollowChunks = Chunks<HollowDecoder>;
    type RealChunks = Chunks<D33Decoder>;

    fn dimension_for(msg_len: usize) -> ChunkingDimension {
        ChunkingDimension::of(msg_len as u32, 4, FRONTIER_LAYER).expect("fits")
    }

    fn seed() -> Seed {
        header_at(SLOT, Lane::new_unchecked(0)).seed()
    }

    fn chunk_ids(num_chunks: usize) -> impl Iterator<Item = ChunkId> {
        (0..num_chunks as u16).map(ChunkId::unchecked)
    }

    // a real receiver of one proposal, and what verifies its chunks
    struct Real {
        dimension: ChunkingDimension,
        frontier: MerkleFrontier,
        root: MerkleRoot,
        chunks: RealChunks,
    }

    impl Real {
        fn new(dimension: ChunkingDimension, encoded: &D33Encoded, msg_len: usize) -> Self {
            let num_chunks = 3 * dimension.num_source_chunks();
            let decoder = D33Decoder::new(seed(), dimension, msg_len, num_chunks);
            Self {
                dimension,
                frontier: encoded.frontier(),
                root: encoded.root(),
                chunks: Chunks::Decoding(decoder),
            }
        }

        // as an instance takes a chunk: true when it is new
        fn ingest(&mut self, chunk_id: ChunkId, data: ChunkData) -> Result<bool, InvalidChunk> {
            let checked = d33::check(chunk_id, data, &seed(), &self.dimension)?;
            let verified = self.frontier.verify(checked);
            let verified = verified.ok_or(InvalidChunk::BadProof)?;
            Ok(self.chunks.insert(chunk_id, verified))
        }
    }

    // a hollow receiver of the proposal under `root`
    struct Hollowed {
        root: MerkleRoot,
        chunks: HollowChunks,
    }

    impl Hollowed {
        fn new(root: MerkleRoot, dimension: &ChunkingDimension) -> Self {
            let num_source_chunks = dimension.num_source_chunks();
            let decoder = HollowDecoder::new(root, num_source_chunks, 3 * num_source_chunks);
            Self {
                root,
                chunks: Chunks::Decoding(decoder),
            }
        }

        fn ingest(&mut self, chunk_id: ChunkId, data: ChunkData) -> Result<bool, InvalidChunk> {
            let checked = check(chunk_id, data)?;
            let verified = frontier_of(&self.root).verify(checked);
            let verified = verified.ok_or(InvalidChunk::BadProof)?;
            Ok(self.chunks.insert(chunk_id, verified))
        }
    }

    // `hollow` holds what `real` holds, without the data
    fn assert_hollow_of(hollow: &Hollowed, real: &RealChunks, num_chunks: usize) {
        assert_eq!(hollow.chunks.is_resolved(), real.is_resolved());
        for chunk_id in chunk_ids(num_chunks) {
            assert_eq!(hollow.chunks.contains(chunk_id), real.contains(chunk_id));
            let real_data = real.chunk_data(chunk_id);
            let hollowed = real_data.map(|_| hollow_chunk(chunk_id, &hollow.root));
            assert_eq!(hollow.chunks.chunk_data(chunk_id), hollowed);
        }
    }

    // delivers every chunk of `encoded` twice, in an order drawn from
    // `order`, to a real receiver and to a hollow one under `hollow_root`.
    // returns the two after they resolved alike.
    fn receive_alike(
        dimension: ChunkingDimension,
        encoded: &D33Encoded,
        msg_len: usize,
        hollow_root: MerkleRoot,
        order: u64,
    ) -> (Real, Hollowed) {
        let num_chunks = 3 * dimension.num_source_chunks();
        let mut receiving = Real::new(dimension, encoded, msg_len);
        let mut hollow_receiving = Hollowed::new(hollow_root, &dimension);

        let mut arrivals: Vec<_> = chunk_ids(num_chunks).chain(chunk_ids(num_chunks)).collect();
        arrivals.shuffle(&mut ChaCha20Rng::seed_from_u64(order));

        for chunk_id in arrivals {
            let data = encoded.chunk_data(chunk_id);
            let ingested = receiving.ingest(chunk_id, data);
            let hollow_data = hollow_chunk(chunk_id, &hollow_root);
            assert_eq!(hollow_receiving.ingest(chunk_id, hollow_data), ingested);

            let resolved = receiving.chunks.try_resolve(&receiving.root);
            let hollow_resolved = hollow_receiving.chunks.try_resolve(&hollow_root);
            assert_eq!(hollow_resolved, resolved);
            assert_hollow_of(&hollow_receiving, &receiving.chunks, num_chunks);
        }
        assert!(hollow_receiving.chunks.is_resolved());
        (receiving, hollow_receiving)
    }

    #[test]
    fn removing_the_data_commutes_with_every_operation() {
        for (msg_len, payload) in [(MESSAGE_LEN, 7u8), (5000, 8u8)] {
            let dimension = dimension_for(msg_len);
            let num_chunks = 3 * dimension.num_source_chunks();
            let message = Bytes::from(vec![payload; msg_len]);

            let real = D33Encoded::encode(&message, &seed(), &dimension, num_chunks);
            let published = encode(&message);
            let hollow_root = published.root();
            assert_eq!(published.frontier().root(), hollow_root);

            for order in 0..32 {
                let (_, hollow_received) =
                    receive_alike(dimension, &real, msg_len, hollow_root, order);
                assert!(matches!(hollow_received.chunks, Chunks::Encoded(_)));
            }

            let real = Chunks::Encoded(real);
            let mut resolved = Hollowed::new(hollow_root, &dimension);
            resolved.chunks = Chunks::Encoded(published.0.clone());
            assert_hollow_of(&resolved, &real, num_chunks);
        }
    }

    #[test]
    fn a_chunk_that_does_not_bind_to_its_id_and_root_is_a_bad_proof() {
        let dimension = dimension_for(MESSAGE_LEN);
        let num_chunks = 3 * dimension.num_source_chunks();
        let message = |payload| Bytes::from(vec![payload; MESSAGE_LEN]);
        let encode = |payload| {
            let message = message(payload);
            D33Encoded::encode(&message, &seed(), &dimension, num_chunks)
        };
        let real = encode(0x43);
        let other = encode(0x44);
        let (root, other_root) = (root_of(&message(0x43)), root_of(&message(0x44)));
        let (first, second) = (ChunkId::unchecked(0), ChunkId::unchecked(1));

        let mut receiving = Real::new(dimension, &real, MESSAGE_LEN);
        let mut hollow_receiving = Hollowed::new(root, &dimension);
        let bad_proof = Err(InvalidChunk::BadProof);

        // a chunk delivered under another id
        let relabelled = real.chunk_data(second);
        assert_eq!(receiving.ingest(first, relabelled), bad_proof);
        let relabelled = hollow_chunk(second, &root);
        assert_eq!(hollow_receiving.ingest(first, relabelled), bad_proof);

        // a chunk of another proposal
        let foreign = other.chunk_data(first);
        assert_eq!(receiving.ingest(first, foreign), bad_proof);
        let foreign = hollow_chunk(first, &other_root);
        assert_eq!(hollow_receiving.ingest(first, foreign), bad_proof);

        // an altered chunk: the real one has no proof at this depth
        let mut altered = real.chunk_data(first);
        let mut symbol = altered.symbol.to_vec();
        symbol[0] ^= 1;
        altered.symbol = Bytes::from(symbol);
        assert_eq!(receiving.ingest(first, altered), bad_proof);
        let mut altered = hollow_chunk(first, &root);
        altered.proof[0].0[0] ^= 1;
        assert_eq!(hollow_receiving.ingest(first, altered), bad_proof);

        // a rejected chunk leaves the chunk new
        assert_hollow_of(&hollow_receiving, &receiving.chunks, num_chunks);
        let honest = real.chunk_data(first);
        assert_eq!(receiving.ingest(first, honest), Ok(true));
        let honest = hollow_chunk(first, &root);
        assert_eq!(hollow_receiving.ingest(first, honest), Ok(true));
    }

    #[test]
    fn a_tainted_message_is_an_invalid_encoding() {
        let dimension = dimension_for(MESSAGE_LEN);
        let num_chunks = 3 * dimension.num_source_chunks();

        // real chunks that verify under their root and are no codeword
        let mut symbols = Vec::with_capacity(num_chunks);
        for i in 0..num_chunks {
            let payload = if i < num_chunks / 2 { 1 } else { 2 };
            symbols.push(Bytes::from(vec![payload; dimension.symbol_len()]));
        }
        let real = D33Encoded::from_symbols(symbols, &seed(), &dimension);

        // payloads no other test publishes, so no other test holds the roots
        let honest = encode(&Bytes::from(vec![0x45; MESSAGE_LEN]));
        let message = Bytes::from(vec![0x42; MESSAGE_LEN]);
        let published = encode(&message);
        let declared = published.root();
        assert_eq!(declared, root_of(&message));
        let header = ProposalHeader {
            root: declared,
            ..header_at(SLOT, Lane::new_unchecked(0))
        };
        taint(&header);
        // the proposer still declares the same root
        assert_eq!(published.root(), declared);

        for order in 0..32 {
            let (_, mut hollow_received) =
                receive_alike(dimension, &real, MESSAGE_LEN, declared, order);
            assert!(matches!(hollow_received.chunks, Chunks::Invalid(_)));
            assert_eq!(hollow_received.chunks.try_resolve(&declared), None);
        }

        // it leaves thin air under the root it was declared with
        drop(published);
        assert!(!thin_air().contains_key(&declared));
        assert!(thin_air().contains_key(&honest.root()));
    }

    #[test]
    fn a_message_stays_in_thin_air_while_any_node_holds_its_chunks() {
        let dimension = dimension_for(MESSAGE_LEN);
        let num_chunks = 9;
        // a payload no other test publishes, so no other test holds the root
        let message = Bytes::from(vec![0x41; MESSAGE_LEN]);
        let deliver_all = |hollowed: &mut Hollowed| {
            for chunk_id in chunk_ids(num_chunks) {
                let data = hollow_chunk(chunk_id, &hollowed.root);
                hollowed.ingest(chunk_id, data).expect("bound to the root");
            }
            hollowed.chunks.try_resolve(&hollowed.root)
        };

        let published = encode(&message);
        let root = published.root();
        let mut early = Hollowed::new(root, &dimension);
        drop(published);
        assert_eq!(deliver_all(&mut early), Some(Ok(message.clone())));

        // a decoded node still holds the message for a later one
        let mut late = Hollowed::new(root, &dimension);
        drop(early);
        assert_eq!(deliver_all(&mut late), Some(Ok(message)));

        drop(late);
        assert!(!thin_air().contains_key(&root));
        let mut orphan = Hollowed::new(root, &dimension);
        assert_eq!(deliver_all(&mut orphan), None);
    }
}
