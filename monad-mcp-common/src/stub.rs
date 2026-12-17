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

pub use self::{credential::*, metering::*, proposal::*, validator::*, vote::*};

/// A fast, non-cryptographic 64-bit digest for the stub env: rapidhash v3,
/// whose output is fixed by its reference algorithm, so it is the same on
/// every platform and across crate versions (pinned by a test). It stands in
/// for the hash behind a signature and a proposal id. The stub provides no
/// security (keys derive from public u64s), so neither collision nor preimage
/// resistance is needed here; a production pid or signature needs a
/// cryptographic hash.
pub fn noncrypto_digest(data: &[u8]) -> u64 {
    rapidhash::v3::rapidhash_v3(data)
}

#[cfg(test)]
#[test]
fn the_noncrypto_digest_is_pinned() {
    assert_eq!(noncrypto_digest(b""), PINNED_EMPTY_DIGEST);
}

#[cfg(test)]
const PINNED_EMPTY_DIGEST: u64 = 232177599295442350;

// What verifying the stub's vote signatures would cost with BLS. The stub is
// not cryptographic, so its checks are free; these counters model the
// pairings a real node would compute, to compare encodings by cost.
mod metering {
    use std::cell::Cell;

    /// Verification work counted on this thread since the last reset.
    #[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
    pub struct VerifyStats {
        /// one signature against one key: 2 pairings
        pub single_verifies: u64,
        /// one aggregate over `k` distinct messages: `k + 1` pairings
        pub aggregate_verifies: u64,
        pub pairings: u64,
        /// the most distinct messages one aggregate covered
        pub max_distinct_messages: u64,
        /// public keys added up for aggregates: cheap, counted apart
        pub aggregated_keys: u64,
    }

    thread_local! {
        static STATS: Cell<VerifyStats> = const {
            Cell::new(VerifyStats {
                single_verifies: 0,
                aggregate_verifies: 0,
                pairings: 0,
                max_distinct_messages: 0,
                aggregated_keys: 0,
            })
        };
    }

    pub fn verify_stats() -> VerifyStats {
        STATS.get()
    }

    pub fn reset_verify_stats() {
        STATS.set(VerifyStats::default());
    }

    fn update(f: impl FnOnce(&mut VerifyStats)) {
        let mut stats = STATS.get();
        f(&mut stats);
        STATS.set(stats);
    }

    /// One signature checked against one key: e(σ, g) = e(H(m), pk).
    pub fn meter_single_verify() {
        update(|stats| {
            stats.single_verifies += 1;
            stats.pairings += 2;
        });
    }

    /// One aggregate checked: a pairing per distinct message plus one for
    /// the signature, after adding up the keys of each message's signers.
    pub fn meter_aggregate_verify(distinct_messages: usize, keys: usize) {
        let distinct_messages = distinct_messages as u64;
        update(|stats| {
            stats.aggregate_verifies += 1;
            stats.pairings += distinct_messages + 1;
            stats.max_distinct_messages = stats.max_distinct_messages.max(distinct_messages);
            stats.aggregated_keys += keys as u64;
        });
    }

    #[cfg(test)]
    mod tests {
        use bytes::Bytes;

        use super::*;
        use crate::spec::{KeyPair as _, Signature as _};

        #[test]
        fn verifies_are_metered_as_bls_pairings() {
            reset_verify_stats();
            let key = super::super::KeyPair::dummy(1);
            let data = Bytes::from_static(b"data");
            let sig = key.sign(&data);
            assert!(sig.verify(&data, &key.pubkey()));
            assert!(!sig.verify(b"other", &key.pubkey()));
            meter_aggregate_verify(3, 7);
            meter_aggregate_verify(1, 2);

            let stats = verify_stats();
            assert_eq!(stats.single_verifies, 2);
            assert_eq!(stats.aggregate_verifies, 2);
            assert_eq!(stats.pairings, 2 * 2 + 4 + 2);
            assert_eq!(stats.max_distinct_messages, 3);
            assert_eq!(stats.aggregated_keys, 9);

            reset_verify_stats();
            assert_eq!(verify_stats(), VerifyStats::default());
        }
    }
}

mod validator {
    use std::collections::HashMap;

    use alloy_rlp::{RlpDecodableWrapper, RlpEncodableWrapper};
    // Into implemented for testing purpose only.
    use derive_more::Into;

    use super::{
        proposal::{LeanSigProposalPubKey, SecpProposalPubKey},
        vote::{KeyPair, PubKey},
    };
    use crate::{
        MAX_VALIDATORS, OrderKey, ValidatorIndex, ValidatorSet, ValidatorVec,
        spec::{self, Stake as _},
    };

    #[derive(
        Clone,
        Copy,
        PartialEq,
        Eq,
        PartialOrd,
        Ord,
        Hash,
        Debug,
        Into,
        RlpEncodableWrapper,
        RlpDecodableWrapper,
    )]
    pub struct NodeId(u64);

    impl spec::validator::NodeId for NodeId {}

    impl NodeId {
        pub fn dummy(id: u64) -> Self {
            NodeId(id)
        }

        // allows quickly deriving the KeyPair from a NodeId for
        // testing purpose.
        pub fn keypair(&self) -> KeyPair {
            KeyPair::dummy(self.0)
        }
    }

    #[derive(
        Clone,
        Copy,
        PartialEq,
        Eq,
        PartialOrd,
        Ord,
        Default,
        derive_more::Add,
        derive_more::Sum,
        derive_more::From,
    )]
    pub struct Stake(u64);

    impl spec::validator::Stake for Stake {
        const ZERO: Self = Self(0);

        // 2f
        fn supermajority_threshold(&self) -> Self {
            Self(self.0 / 3 * 2 + 2 * (self.0 % 3) / 3)
        }

        // f
        fn honest_threshold(&self) -> Self {
            Self(self.0 / 3)
        }

        fn obligation(&self, total: &Self, shares: usize) -> (usize, Self) {
            let prod = self.0 as u128 * shares as u128;
            let total = total.0 as u128;
            ((prod / total) as usize, Self((prod % total) as u64))
        }

        fn amount(&self) -> u64 {
            self.0
        }
    }

    // invariant: indices, nodes, stakes and the keys cover the same
    // validators, in index order. The valset is non-empty and at most
    // MAX_VALIDATORS large, all stakes are nonzero, and total_stake is their
    // sum.
    pub struct ValidatorData {
        indices: HashMap<NodeId, ValidatorIndex>,
        nodes: ValidatorVec<NodeId>,
        stakes: ValidatorVec<Stake>,
        vote_keys: ValidatorVec<PubKey>,
        // todo: configured keys. The stub derives both from the node id.
        secp_proposal_keys: ValidatorVec<SecpProposalPubKey>,
        leansig_proposal_keys: ValidatorVec<LeanSigProposalPubKey>,
        total_stake: Stake,
    }

    impl ValidatorData {
        // dummy validators 0..n of stake 1, where validator i has index i
        pub fn dummy(n: u64) -> Self {
            use crate::spec::KeyPair as _;

            let nodes = (0..n).map(NodeId::dummy);
            let valset = nodes.clone().map(|node| (node, Stake::from(1))).collect();
            let mapping = nodes.map(|node| (node, node.keypair().pubkey())).collect();
            Self::new(valset, mapping)
        }

        // the index of dummy validator `id` in a table of dummy validators
        pub fn dummy_index(id: u64) -> ValidatorIndex {
            ValidatorIndex::new_unchecked(id as usize)
        }

        // indexed in NodeId order, so that a test knows the index of a node
        pub fn new(valset: HashMap<NodeId, Stake>, mapping: HashMap<NodeId, PubKey>) -> Self {
            Self::in_order(sorted_nodes(&valset), valset, mapping)
        }

        // indexed in the order of one epoch: NodeId order, shuffled by the
        // seed of the epoch, so that no validator is first in every epoch
        pub fn with_seed(
            valset: HashMap<NodeId, Stake>,
            mapping: HashMap<NodeId, PubKey>,
            seed: u64,
        ) -> Self {
            let mut order = sorted_nodes(&valset);
            OrderKey::new(b"monad-mcp-cadence validator order")
                .with(&seed)
                .shuffle(&mut order);
            Self::in_order(order, valset, mapping)
        }

        fn in_order(
            order: Vec<NodeId>,
            valset: HashMap<NodeId, Stake>,
            mapping: HashMap<NodeId, PubKey>,
        ) -> Self {
            assert_eq!(valset.len(), mapping.len());
            assert!(!valset.is_empty());
            assert!(valset.len() <= MAX_VALIDATORS);
            assert!(valset.keys().all(|node_id| mapping.contains_key(node_id)));
            assert!(valset.values().all(|stake| *stake > Stake::ZERO));

            let nodes = ValidatorVec::from_vec(order).expect("at most MAX_VALIDATORS validators");
            let indices = nodes
                .indexed_iter()
                .map(|(index, node_id)| (*node_id, index))
                .collect();
            let stakes = nodes.as_ref().map(|node_id| valset[node_id]);
            let vote_keys = nodes.as_ref().map(|node_id| mapping[node_id]);
            let secp_key = |node_id: &NodeId| SecpProposalPubKey::dummy(*node_id);
            let leansig_key = |node_id: &NodeId| LeanSigProposalPubKey::dummy(*node_id);
            let secp_proposal_keys = nodes.as_ref().map(secp_key);
            let leansig_proposal_keys = nodes.as_ref().map(leansig_key);
            let total_stake = stakes.iter().copied().sum();

            Self {
                indices,
                nodes,
                stakes,
                vote_keys,
                secp_proposal_keys,
                leansig_proposal_keys,
                total_stake,
            }
        }

        // a wire index as one of this validator set's, if it is one
        pub fn checked_index(&self, index: usize) -> Option<ValidatorIndex> {
            ValidatorIndex::new(index, self.nodes.size())
        }
    }

    impl spec::validator::ValidatorData for ValidatorData {
        type NodeId = NodeId;
        type PubKey = PubKey;
        type SecpProposalPubKey = SecpProposalPubKey;
        type LeanSigProposalPubKey = LeanSigProposalPubKey;
        type Stake = Stake;

        fn len(&self) -> usize {
            self.nodes.size()
        }

        fn index_of(&self, node_id: &NodeId) -> Option<ValidatorIndex> {
            self.indices.get(node_id).copied()
        }

        fn node_id(&self, index: ValidatorIndex) -> &NodeId {
            &self.nodes[index]
        }

        fn vote_key(&self, index: ValidatorIndex) -> &PubKey {
            &self.vote_keys[index]
        }

        fn secp_proposal_key(&self, index: ValidatorIndex) -> &SecpProposalPubKey {
            &self.secp_proposal_keys[index]
        }

        fn leansig_proposal_key(&self, index: ValidatorIndex) -> &LeanSigProposalPubKey {
            &self.leansig_proposal_keys[index]
        }

        fn stake(&self, index: ValidatorIndex) -> &Stake {
            &self.stakes[index]
        }

        fn sum_stake(&self, validators: &ValidatorSet) -> Stake {
            validators.iter().map(|index| self.stakes[index]).sum()
        }

        fn total_stake(&self) -> Stake {
            self.total_stake
        }
    }

    fn sorted_nodes(valset: &HashMap<NodeId, Stake>) -> Vec<NodeId> {
        let mut nodes: Vec<NodeId> = valset.keys().copied().collect();
        nodes.sort();
        nodes
    }

    #[cfg(test)]
    mod tests {
        use proptest::prelude::*;

        use super::*;

        proptest! {
            #[test]
            fn stake_exact_and_not_overflowing(n in any::<u64>()) {
                let expected = (n as u128 * 2 / 3) as u64;
                prop_assert!(Stake(n).supermajority_threshold() == Stake(expected));

                let expected = n / 3;
                prop_assert!(Stake(n).honest_threshold() == Stake(expected));
            }
        }
    }
}

mod vote {
    use alloy_rlp::{Decodable, RlpDecodableWrapper, RlpEncodable, RlpEncodableWrapper};
    use bytes::Bytes;
    // Into implemented on these types for testing purpose only.
    use derive_more::Into;

    use crate::spec::{self, vote::Signature as _};

    #[derive(Clone, PartialEq, Eq, Hash, Debug, Into)]
    pub struct KeyPair(u64);

    #[derive(
        Clone, Copy, PartialEq, Eq, Hash, Debug, Into, RlpEncodableWrapper, RlpDecodableWrapper,
    )]
    pub struct PubKey(u64);

    #[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable)]
    pub struct Signature {
        by: PubKey,
        digest: u64,
        malformed: bool,
    }

    impl Decodable for Signature {
        fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
            let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
            let signature = Self {
                by: PubKey::decode(&mut payload)?,
                digest: u64::decode(&mut payload)?,
                malformed: bool::decode(&mut payload)?,
            };
            if !payload.is_empty() {
                return Err(alloy_rlp::Error::UnexpectedLength);
            }
            if !signature.is_well_formed() {
                return Err(alloy_rlp::Error::Custom("malformed signature"));
            }
            Ok(signature)
        }
    }

    impl Signature {
        pub fn make_invalid(&mut self) {
            // Simulate an invalid signature
            self.by = PubKey(self.by.0.wrapping_add(10000));
        }

        pub fn make_malformed(&mut self) {
            // Simulate a bad point, e.g. outside the BLS subgroup
            self.malformed = true;
        }

        /// `verify` against `noncrypto_digest(data)`, computed by the caller,
        /// so a collection over one message hashes it once, not per signer.
        pub fn verify_digest(&self, digest: u64, pubkey: &PubKey) -> bool {
            super::meter_single_verify();
            self.is_well_formed() && self.by == *pubkey && self.digest == digest
        }

        /// `noncrypto_digest` of the signed data, the same for every signer
        /// of it, so a collection keeps it once.
        pub fn digest(&self) -> u64 {
            self.digest
        }

        /// What this signature adds to an aggregate: its signer's share
        /// of the data it signed (see `PubKey::share`).
        pub fn share(&self) -> u64 {
            self.by.share(self.digest)
        }
    }

    impl PubKey {
        /// The share of a signature by this key over data with digest
        /// `digest`. A collection keeps the wrapping sum of its signers'
        /// shares, so it binds the signers as an aggregate signature
        /// does: naming a signer who did not sign, or leaving one out,
        /// changes the sum. A stub, like the signatures: anyone can
        /// compute a share.
        pub fn share(&self, digest: u64) -> u64 {
            let mut bytes = [0; 16];
            bytes[..8].copy_from_slice(&self.0.to_le_bytes());
            bytes[8..].copy_from_slice(&digest.to_le_bytes());
            super::noncrypto_digest(&bytes)
        }
    }

    impl spec::vote::PubKey for PubKey {}

    impl KeyPair {
        pub fn dummy(id: u64) -> Self {
            KeyPair(id)
        }
    }

    impl spec::vote::KeyPair for KeyPair {
        type PubKey = PubKey;
        type Signature = Signature;

        fn pubkey(&self) -> Self::PubKey {
            PubKey(self.0)
        }

        fn sign(&self, data: &Bytes) -> Self::Signature {
            Signature {
                by: self.pubkey(),
                digest: super::noncrypto_digest(data),
                malformed: false,
            }
        }
    }

    impl spec::vote::Signature for Signature {
        type PubKey = PubKey;

        fn is_well_formed(&self) -> bool {
            !self.malformed
        }

        fn verify(&self, data: &[u8], pubkey: &Self::PubKey) -> bool {
            self.verify_digest(super::noncrypto_digest(data), pubkey)
        }
    }
}

mod proposal {
    use std::{fmt, marker::PhantomData};

    use alloy_rlp::{
        Decodable, Encodable, RlpDecodable, RlpDecodableWrapper, RlpEncodable, RlpEncodableWrapper,
    };
    use bytes::Bytes;

    use super::validator::NodeId;
    use crate::{Lane, ProposalScope, Slot, spec};

    const SEED_TAG: &[u8] = b"\x1Emonad/raptorcast/seed/1";
    const PROPOSAL_TAG: &[u8] = b"\x1Emonad/raptorcast/proposal/1";

    // the bytes of a message length on the wire
    const MSG_LEN_LEN: usize = 3;

    #[derive(Clone, Copy, PartialEq, Eq, Hash, RlpEncodableWrapper, RlpDecodableWrapper)]
    pub struct MerkleHash(pub [u8; 32]);

    impl fmt::Debug for MerkleHash {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            for byte in self.0 {
                write!(f, "{byte:02x}")?;
            }
            Ok(())
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, RlpEncodableWrapper, RlpDecodableWrapper)]
    pub struct MerkleRoot(pub MerkleHash);

    impl fmt::Debug for MerkleRoot {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "root:{:?}", self.0)
        }
    }

    impl spec::MerkleRoot for MerkleRoot {}

    #[derive(Clone, Copy, PartialEq, Eq, Hash, RlpEncodableWrapper, RlpDecodableWrapper)]
    pub struct ProposalId([u8; 32]);

    impl ProposalId {
        pub fn as_bytes(&self) -> &[u8; 32] {
            &self.0
        }
    }

    impl spec::ProposalId for ProposalId {}

    impl fmt::Debug for ProposalId {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "pid:")?;
            for byte in &self.0[..8] {
                write!(f, "{byte:02x}")?;
            }
            Ok(())
        }
    }

    // How DA encodes a proposal, assigns its chunks and signs its header.
    // Opaque to consensus.
    #[repr(u8)]
    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub enum Scheme {
        D33Secp = 0x00,
        D33LeanSig = 0x01,
        // d33 without chunk data on the wire, for simulations
        #[cfg(feature = "enable_hollow")]
        D33HollowSecp = 0x08,
        #[cfg(feature = "enable_hollow")]
        D33HollowLeanSig = 0x09,
    }

    impl Scheme {
        pub fn from_u8(byte: u8) -> Option<Self> {
            match byte {
                0x00 => Some(Self::D33Secp),
                0x01 => Some(Self::D33LeanSig),
                #[cfg(feature = "enable_hollow")]
                0x08 => Some(Self::D33HollowSecp),
                #[cfg(feature = "enable_hollow")]
                0x09 => Some(Self::D33HollowLeanSig),
                _ => None,
            }
        }
    }

    impl Encodable for Scheme {
        fn encode(&self, out: &mut dyn bytes::BufMut) {
            (*self as u8).encode(out);
        }

        fn length(&self) -> usize {
            (*self as u8).length()
        }
    }

    impl Decodable for Scheme {
        fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
            let byte = u8::decode(buf)?;
            Self::from_u8(byte).ok_or(alloy_rlp::Error::Custom("unknown scheme"))
        }
    }

    // What fixes the encoding of a proposal and the assignment of its chunks.
    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub struct Seed([u8; 32]);

    impl Seed {
        pub fn new(scheme: Scheme, scope: ProposalScope, msg_len: u32) -> Self {
            let lane = usize::from(scope.lane) as u8;
            let mut hasher = blake3::Hasher::new();
            hasher.update(SEED_TAG);
            hasher.update(&[scheme as u8]);
            hasher.update(&scope.slot.get().to_le_bytes());
            hasher.update(&[lane]);
            hasher.update(&msg_len.to_le_bytes()[..MSG_LEN_LEN]);
            Self(hasher.finalize().into())
        }

        pub fn as_bytes(&self) -> &[u8; 32] {
            &self.0
        }
    }

    #[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable)]
    pub struct ProposalHeader {
        pub scheme: Scheme,
        pub scope: ProposalScope,
        // below 2^24, and not zero
        pub msg_len: u32,
        pub root: MerkleRoot,
    }

    impl ProposalHeader {
        pub fn seed(&self) -> Seed {
            Seed::new(self.scheme, self.scope, self.msg_len)
        }

        pub fn is_well_formed(&self) -> bool {
            self.msg_len != 0 && self.msg_len < 1 << (8 * MSG_LEN_LEN)
        }

        // a header at lane 0 that only its root tells apart
        pub fn dummy(slot: Slot, root: MerkleRoot) -> Self {
            let lane = Lane::new_unchecked(0);
            Self::dummy_at(ProposalScope::new(slot, lane), root)
        }

        pub fn dummy_at(scope: ProposalScope, root: MerkleRoot) -> Self {
            Self::dummy_with_len(scope, 1, root)
        }

        // a header that only its scope, its length and its root tell apart
        pub fn dummy_with_len(scope: ProposalScope, msg_len: u32, root: MerkleRoot) -> Self {
            Self {
                scheme: Scheme::D33Secp,
                scope,
                msg_len,
                root,
            }
        }
    }

    impl Decodable for ProposalHeader {
        fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
            let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
            let header = Self {
                scheme: Scheme::decode(&mut payload)?,
                scope: ProposalScope::decode(&mut payload)?,
                msg_len: u32::decode(&mut payload)?,
                root: MerkleRoot::decode(&mut payload)?,
            };
            if !payload.is_empty() {
                return Err(alloy_rlp::Error::UnexpectedLength);
            }
            if !header.is_well_formed() {
                return Err(alloy_rlp::Error::Custom("message length out of range"));
            }
            Ok(header)
        }
    }

    // The signature field of a signed header: the bytes of a signature that
    // only the header's scheme reads. Cheap to clone.
    #[derive(Clone, PartialEq, Eq, Hash, RlpEncodableWrapper, RlpDecodableWrapper)]
    pub struct ProposalSignatureBytes(Bytes);

    impl ProposalSignatureBytes {
        pub fn new(bytes: Bytes) -> Self {
            Self(bytes)
        }

        pub fn as_bytes(&self) -> &[u8] {
            &self.0
        }
    }

    impl fmt::Debug for ProposalSignatureBytes {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "sig:{} bytes", self.0.len())
        }
    }

    #[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable, RlpDecodable)]
    pub struct SignedProposalHeader {
        pub header: ProposalHeader,

        // DA-owned fields. defined here rather than in DA because we
        // don't want chorus to depend on DA.
        // todo: we may extract a monad-mcp-da-types crate and depend
        // on it from monad-mcp-cadence and monad-mcp-da.
        pub sig: ProposalSignatureBytes,
    }

    impl spec::ProposalHeader for ProposalHeader {
        type Root = MerkleRoot;
        type Pid = ProposalId;

        fn scope(&self) -> ProposalScope {
            self.scope
        }

        fn root(&self) -> &MerkleRoot {
            &self.root
        }

        fn pid(&self) -> ProposalId {
            let mut hasher = blake3::Hasher::new();
            hasher.update(PROPOSAL_TAG);
            hasher.update(self.seed().as_bytes());
            hasher.update(&self.root.0.0);
            ProposalId(hasher.finalize().into())
        }
    }

    impl spec::ProposalHeader for SignedProposalHeader {
        type Root = MerkleRoot;
        type Pid = ProposalId;

        fn scope(&self) -> ProposalScope {
            self.header.scope
        }

        fn root(&self) -> &MerkleRoot {
            &self.header.root
        }

        fn pid(&self) -> ProposalId {
            spec::ProposalHeader::pid(&self.header)
        }
    }

    impl spec::SignedProposalHeader for SignedProposalHeader {
        type Sig = ProposalSignatureBytes;

        fn sig(&self) -> &ProposalSignatureBytes {
            &self.sig
        }
    }

    // the family of the secp proposal keys
    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub enum Secp {}

    // the family of the leanSig proposal keys
    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub enum LeanSig {}

    pub type SecpProposalKeyPair = ProposalKeyPairOf<Secp>;
    pub type SecpProposalPubKey = ProposalPubKeyOf<Secp>;
    pub type SecpProposalSignature = ProposalSignatureOf<Secp>;

    pub type LeanSigProposalKeyPair = ProposalKeyPairOf<LeanSig>;
    pub type LeanSigProposalPubKey = ProposalPubKeyOf<LeanSig>;
    pub type LeanSigProposalSignature = ProposalSignatureOf<LeanSig>;

    // One stub for both families. The types keep the families apart.
    #[derive(Clone)]
    pub struct ProposalKeyPairOf<Family>(NodeId, PhantomData<Family>);

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub struct ProposalPubKeyOf<Family>(NodeId, PhantomData<Family>);

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub struct ProposalSignatureOf<Family> {
        checksum: u64,
        family: PhantomData<Family>,
    }

    impl<Family> ProposalKeyPairOf<Family> {
        pub fn dummy(node_id: NodeId) -> Self {
            Self(node_id, PhantomData)
        }
    }

    impl<Family> ProposalPubKeyOf<Family> {
        pub fn dummy(node_id: NodeId) -> Self {
            Self(node_id, PhantomData)
        }
    }

    impl<Family> ProposalSignatureOf<Family> {
        pub fn from_checksum(checksum: u64) -> Self {
            Self {
                checksum,
                family: PhantomData,
            }
        }

        pub fn checksum(&self) -> u64 {
            self.checksum
        }
    }

    // what the key of signer gives for data
    fn checksum(signer: NodeId, data: &[u8]) -> u64 {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&u64::from(signer).to_le_bytes());
        bytes[8..].copy_from_slice(&super::noncrypto_digest(data).to_le_bytes());
        super::noncrypto_digest(&bytes)
    }

    impl<Family: Copy + Eq> spec::ProposalKeyPair for ProposalKeyPairOf<Family> {
        type Signature = ProposalSignatureOf<Family>;

        fn sign(&self, data: &[u8]) -> ProposalSignatureOf<Family> {
            ProposalSignatureOf::from_checksum(checksum(self.0, data))
        }
    }

    impl<Family: Copy + Eq> spec::ProposalSignature for ProposalSignatureOf<Family> {
        type PubKey = ProposalPubKeyOf<Family>;

        fn verify(&self, data: &[u8], signer: &ProposalPubKeyOf<Family>) -> bool {
            self.checksum == checksum(signer.0, data)
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::spec::{ProposalKeyPair as _, ProposalSignature as _};

        #[test]
        fn a_signature_verifies_only_for_its_signer_and_its_data() {
            let signer = NodeId::dummy(3);
            let sig = SecpProposalKeyPair::dummy(signer).sign(b"data");

            assert!(sig.verify(b"data", &SecpProposalPubKey::dummy(signer)));
            assert!(!sig.verify(b"other", &SecpProposalPubKey::dummy(signer)));
            assert!(!sig.verify(b"data", &SecpProposalPubKey::dummy(NodeId::dummy(4))));
        }

        fn header(root: u8, lane: u8) -> ProposalHeader {
            let scope = ProposalScope::new(Slot(1), Lane::new_unchecked(lane));
            ProposalHeader::dummy_at(scope, MerkleRoot(MerkleHash([root; 32])))
        }

        #[test]
        fn an_id_covers_the_header_and_its_scheme() {
            let pid = |header: &ProposalHeader| spec::ProposalHeader::pid(header);
            let header = header(1, 0);
            assert_eq!(pid(&header), pid(&self::header(1, 0)));
            assert_ne!(pid(&header), pid(&self::header(1, 1)));
            assert_ne!(pid(&header), pid(&self::header(2, 0)));
            let longer = ProposalHeader {
                msg_len: 2,
                ..header
            };
            assert_ne!(pid(&header), pid(&longer));
            assert_eq!(header.seed(), self::header(2, 0).seed());
            assert_ne!(header.seed(), longer.seed());

            let leansig = ProposalHeader {
                scheme: Scheme::D33LeanSig,
                ..header
            };
            assert_ne!(pid(&header), pid(&leansig));
        }

        #[test]
        fn a_scheme_is_one_of_the_listed_bytes() {
            for byte in 0..=u8::MAX {
                let Some(scheme) = Scheme::from_u8(byte) else {
                    continue;
                };
                assert_eq!(scheme as u8, byte);
            }
            assert_eq!(Scheme::D33Secp as u8, 0x00);
            assert_eq!(Scheme::D33LeanSig as u8, 0x01);
            assert_eq!(Scheme::from_u8(0x02), None);
        }
    }
}

mod credential {
    use std::sync::Arc;

    use super::{
        proposal::{LeanSigProposalKeyPair, SecpProposalKeyPair},
        validator::NodeId,
        vote::KeyPair,
    };

    // The secret that a node proves its id with to a peer. A stub: the id
    // stands for the secret.
    #[derive(Clone)]
    pub struct TransportKeyPair(NodeId);

    impl TransportKeyPair {
        pub fn dummy(node_id: NodeId) -> Self {
            Self(node_id)
        }

        pub fn node_id(&self) -> NodeId {
            self.0
        }
    }

    // What this node proves itself with: its id and its secret keys.
    #[derive(Clone)]
    pub struct NodeCredential {
        pub node_id: NodeId,
        pub transport_key: Arc<TransportKeyPair>,
        pub vote_key: Arc<KeyPair>,
        pub secp_proposal_key: Arc<SecpProposalKeyPair>,
        pub leansig_proposal_key: Arc<LeanSigProposalKeyPair>,
    }

    impl NodeCredential {
        // the credential that the dummy validator `id` holds
        pub fn dummy(id: u64) -> Self {
            let node_id = NodeId::dummy(id);
            Self {
                node_id,
                transport_key: Arc::new(TransportKeyPair::dummy(node_id)),
                vote_key: Arc::new(KeyPair::dummy(id)),
                secp_proposal_key: Arc::new(SecpProposalKeyPair::dummy(node_id)),
                leansig_proposal_key: Arc::new(LeanSigProposalKeyPair::dummy(node_id)),
            }
        }
    }
}
