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

pub(crate) use monad_mcp_common::stub::{
    KeyPair, NodeCredential, NodeId, PubKey, Signature, Stake, ValidatorData,
};
pub(crate) use monad_mcp_epoch::stub as epoch;

pub use self::{proposal::*, vote::*};

mod proposal {
    use std::fmt;

    use alloy_rlp::{
        Decodable, Encodable, RlpDecodable, RlpDecodableWrapper, RlpEncodable, RlpEncodableWrapper,
    };
    use monad_mcp_common::ProposalScope;
    pub use monad_mcp_common::stub::ProposalSignature;

    use crate::spec;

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

    impl fmt::Debug for ProposalId {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "pid:{}", hex::encode(&self.0[..8]))
        }
    }
    impl spec::ProposalId for ProposalId {}

    // How DA encodes a proposal and assigns its chunks. Opaque to consensus.
    #[repr(u8)]
    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub enum Scheme {
        D33 = 0x01,
        // d33 without chunk data on the wire, for simulations
        #[cfg(feature = "enable_hollow")]
        D33Hollow = 0xf1,
    }

    impl Scheme {
        pub fn from_u8(byte: u8) -> Option<Self> {
            match byte {
                0x01 => Some(Self::D33),
                #[cfg(feature = "enable_hollow")]
                0xf1 => Some(Self::D33Hollow),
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
    }

    #[cfg(test)]
    impl ProposalHeader {
        // a header at lane 0 that only its root tells apart
        pub fn dummy(slot: monad_mcp_common::Slot, root: MerkleRoot) -> Self {
            let lane = monad_mcp_common::Lane::new_unchecked(0);
            Self::dummy_at(ProposalScope::new(slot, lane), root)
        }

        pub fn dummy_at(scope: ProposalScope, root: MerkleRoot) -> Self {
            Self {
                scheme: Scheme::D33,
                scope,
                msg_len: 1,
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

    #[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable, RlpDecodable)]
    pub struct SignedProposalHeader {
        pub header: ProposalHeader,

        // DA-owned fields. defined here rather than in DA because we
        // don't want chorus to depend on DA.
        // todo: we may extract a monad-mcp-da-types crate and depend
        // on it from monad-mcp-cadence and monad-mcp-da.
        pub sig: ProposalSignature,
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
            self.header.pid()
        }
    }

    impl spec::SignedProposalHeader for SignedProposalHeader {
        type Sig = ProposalSignature;

        fn sig(&self) -> &ProposalSignature {
            &self.sig
        }
    }
}

mod vote {
    use alloy_rlp::{Decodable, Encodable};
    use monad_mcp_common::{
        MAX_VALIDATORS, ValidatorIndex, ValidatorSet,
        spec::{Signature as _, ValidatorData as _},
        stub::{meter_aggregate_verify, noncrypto_digest},
    };

    use super::{Signature, Stake, ValidatorData};
    use crate::spec::{self, SignatureCollection as _};

    // the shape of a BLS collection: a signer bitmap, and the one digest
    // every signer signed in place of the aggregate. Wire indices: checked
    // against the validator set by signers and verify.
    // a signer bitmap, the digest of the signed data, and the wrapping sum
    // of the signers' shares (PubKey::share), which binds the bitmap to the
    // signatures as an aggregate signature does
    #[derive(Clone, PartialEq, Eq, Hash, Debug)]
    pub struct SignatureCollection {
        signers: ValidatorSet,
        digest: u64,
        shares: u64,
    }

    const BITMAP_LEN: usize = MAX_VALIDATORS.div_ceil(8);

    impl SignatureCollection {
        // little-endian bits, ending with the last signer's byte
        fn bitmap<'a>(&self, buf: &'a mut [u8; BITMAP_LEN]) -> &'a [u8] {
            let mut len = 0;
            for index in self.signers.iter() {
                let index = index.get();
                buf[index / 8] |= 1 << (index % 8);
                len = index / 8 + 1;
            }
            &buf[..len]
        }

        // the aggregate check, unmetered
        fn check(&self, digest: u64, validator_data: &ValidatorData) -> Option<ValidatorSet> {
            if self.digest != digest {
                return None; // Invalid signature
            }
            let signers = self.signers(validator_data)?;
            // the signers named must be the ones whose signatures were
            // aggregated, under their own keys
            let mut shares = 0u64;
            for index in signers.iter() {
                shares = shares.wrapping_add(validator_data.vote_key(index).share(digest));
            }
            (shares == self.shares).then_some(signers)
        }

        // one message signed by every signer
        fn meter(&self) {
            meter_aggregate_verify(1, self.signers.len());
        }
    }

    // the rlp list [bitmap, digest]
    impl Encodable for SignatureCollection {
        fn encode(&self, out: &mut dyn bytes::BufMut) {
            let mut buf = [0; BITMAP_LEN];
            let bitmap = self.bitmap(&mut buf);
            let fields: [&dyn Encodable; 3] = [&bitmap, &self.digest, &self.shares];
            alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
        }

        fn length(&self) -> usize {
            let mut buf = [0; BITMAP_LEN];
            let bitmap = self.bitmap(&mut buf);
            let fields: [&dyn Encodable; 3] = [&bitmap, &self.digest, &self.shares];
            alloy_rlp::list_length::<_, dyn Encodable>(&fields)
        }
    }

    impl Decodable for SignatureCollection {
        fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
            let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
            let bitmap = alloy_rlp::Header::decode_bytes(&mut payload, false)?;
            let digest = u64::decode(&mut payload)?;
            let shares = u64::decode(&mut payload)?;
            if !payload.is_empty() {
                return Err(alloy_rlp::Error::UnexpectedLength);
            }
            let signers = signers_of(bitmap)?;
            Ok(Self {
                signers,
                digest,
                shares,
            })
        }
    }

    // a bitmap has one encoding: non-empty, with no trailing zero byte
    fn signers_of(bitmap: &[u8]) -> alloy_rlp::Result<ValidatorSet> {
        let Some(last) = bitmap.last() else {
            return Err(alloy_rlp::Error::Custom("no signatures"));
        };
        if *last == 0 {
            return Err(alloy_rlp::Error::Custom(
                "signer bitmap ends in a zero byte",
            ));
        }
        // the last byte is not zero, so it holds the highest signer
        let highest = (bitmap.len() - 1) * 8 + last.ilog2() as usize;
        if highest >= MAX_VALIDATORS {
            return Err(alloy_rlp::Error::Custom("signature index out of range"));
        }
        let mut signers = ValidatorSet::new();
        for (byte_index, byte) in bitmap.iter().enumerate() {
            let mut bits = *byte;
            while bits != 0 {
                let index = byte_index * 8 + bits.trailing_zeros() as usize;
                signers.insert(ValidatorIndex::new_unchecked(index));
                bits &= bits - 1;
            }
        }
        Ok(signers)
    }

    impl spec::vote::SignatureCollection for SignatureCollection {
        type Signature = Signature;
        type ValidatorData = ValidatorData;

        // the caller passes verified signatures over one message
        fn aggregate<'a>(
            sigs: impl IntoIterator<Item = (ValidatorIndex, &'a Signature)>,
            _validator_data: &ValidatorData,
        ) -> Self {
            let mut signers = ValidatorSet::new();
            let mut digest = None;
            let mut shares = 0u64;
            for (index, sig) in sigs {
                debug_assert!(sig.is_well_formed());
                debug_assert!(digest.is_none_or(|digest| digest == sig.digest()));
                digest = Some(sig.digest());
                signers.insert(index);
                shares = shares.wrapping_add(sig.share());
            }
            let digest = digest.expect("a collection aggregates at least one signature");
            SignatureCollection {
                signers,
                digest,
                shares,
            }
        }

        fn signers(&self, validator_data: &ValidatorData) -> Option<ValidatorSet> {
            // indices are dense, so the highest signer decides for all
            let highest = self.signers.last()?;
            validator_data.checked_index(highest.get())?;
            Some(self.signers)
        }

        fn verify(&self, data: &[u8], validator_data: &ValidatorData) -> Option<ValidatorSet> {
            self.meter();
            self.check(noncrypto_digest(data), validator_data)
        }
    }

    pub struct VoteAggregation<'a> {
        validator_data: &'a ValidatorData,
    }

    impl<'a> spec::vote::VoteAggregation<'a, Stake> for VoteAggregation<'a> {
        type SignatureCollection = SignatureCollection;

        fn from_validator_data(validator_data: &'a ValidatorData) -> Self {
            Self { validator_data }
        }

        fn try_aggregate<'v>(
            &mut self,
            data: &[u8],
            votes: impl IntoIterator<Item = (ValidatorIndex, &'v Signature)>,
            target_stake: Stake,
        ) -> Option<SignatureCollection> {
            // caller guarantee: every vote comes from a distinct known
            // validator and carries a well-formed signature.
            let digest = noncrypto_digest(data);
            let mut voters = ValidatorSet::new();
            let mut valid = Vec::new();
            for (index, sig) in votes {
                assert!(index.get() < self.validator_data.len());
                assert!(voters.insert(index), "one vote per validator");
                assert!(sig.is_well_formed());

                // just naively exclude any bad signatures. we should use
                // an aggregation tree for bls to iteratively exclude bad
                // signatures.
                if sig.verify_digest(digest, self.validator_data.vote_key(index)) {
                    valid.push((index, sig));
                }
            }

            let signers: ValidatorSet = valid.iter().map(|(index, _)| *index).collect();
            if self.validator_data.sum_stake(&signers) <= target_stake {
                // not enough votes to reach the target stake
                return None;
            }

            let sigcol = SignatureCollection::aggregate(valid, self.validator_data);

            debug_assert!(sigcol.signers(self.validator_data) == Some(signers));
            debug_assert!(sigcol.check(digest, self.validator_data) == Some(signers));

            Some(sigcol)
        }
    }

    #[cfg(test)]
    mod tests {
        use std::collections::HashMap;

        use bytes::Bytes;
        use monad_mcp_common::spec::KeyPair as _;

        use super::*;
        use crate::{
            env::stub::{NodeId, PubKey},
            spec::vote::VoteAggregation as _,
        };

        // 7 nodes of stake 1 each against threshold 5: excluding one bad
        // sig leaves 6 > 5, excluding two leaves 5 == 5 which must fail.
        #[test]
        fn try_aggregate_excludes_bad_sigs() {
            let nodes: Vec<NodeId> = (0..7).map(NodeId::dummy).collect();
            let valset: HashMap<NodeId, Stake> =
                nodes.iter().map(|node| (*node, Stake::from(1))).collect();
            let mapping: HashMap<NodeId, PubKey> = nodes
                .iter()
                .map(|node| (*node, node.keypair().pubkey()))
                .collect();
            let validator_data = ValidatorData::new(valset, mapping);

            let data = Bytes::from_static(b"vote data");
            let mut sigs: Vec<Signature> = nodes
                .iter()
                .map(|node| node.keypair().sign(&data))
                .collect();

            let threshold = Stake::from(5);
            let mut vote_agg = VoteAggregation::from_validator_data(&validator_data);

            let index = |node: &NodeId| validator_data.index_of(node).unwrap();

            sigs[0].make_invalid();
            let votes = nodes.iter().map(index).zip(&sigs);
            let sigcol = vote_agg
                .try_aggregate(&data, votes, threshold)
                .expect("6 valid votes exceed threshold 5");
            let voters = sigcol
                .signers(&validator_data)
                .expect("signers should be valid");
            assert_eq!(voters, nodes[1..].iter().map(index).collect());

            sigs[1].make_invalid();
            let votes = nodes.iter().map(index).zip(&sigs);
            assert!(vote_agg.try_aggregate(&data, votes, threshold).is_none());
        }

        // a collection verifies only for the signers whose signatures it
        // aggregates, as an aggregate signature does
        #[test]
        fn a_collection_binds_its_signers() {
            let nodes: Vec<NodeId> = (0..10).map(NodeId::dummy).collect();
            let valset: HashMap<NodeId, Stake> =
                nodes.iter().map(|node| (*node, Stake::from(1))).collect();
            let mapping: HashMap<NodeId, PubKey> = nodes
                .iter()
                .map(|node| (*node, node.keypair().pubkey()))
                .collect();
            let validator_data = ValidatorData::new(valset, mapping);

            let data = Bytes::from_static(b"vote data");
            let sigs: Vec<Signature> = nodes
                .iter()
                .map(|node| node.keypair().sign(&data))
                .collect();
            let index = |i: usize| validator_data.index_of(&nodes[i]).unwrap();
            let set =
                |signers: &[usize]| signers.iter().map(|&i| index(i)).collect::<ValidatorSet>();
            let collection_of = |signers: &[(usize, &Signature)]| {
                let sigs = signers.iter().map(|&(i, sig)| (index(i), sig));
                SignatureCollection::aggregate(sigs, &validator_data)
            };

            let honest = collection_of(&[(1, &sigs[1]), (2, &sigs[2]), (3, &sigs[3])]);
            assert_eq!(honest.verify(&data, &validator_data), Some(set(&[1, 2, 3])));

            // the bitmap names a validator that did not sign, or leaves out
            // one that did
            for signers in [set(&[1, 2, 3, 4]), set(&[1, 2])] {
                let forged = SignatureCollection {
                    signers,
                    ..honest.clone()
                };
                assert_eq!(forged.signers(&validator_data), Some(signers));
                assert_eq!(forged.verify(&data, &validator_data), None);
            }

            // a signature filed under another validator's index
            let misfiled = collection_of(&[(1, &sigs[1]), (4, &sigs[2])]);
            assert_eq!(misfiled.verify(&data, &validator_data), None);

            // an invalid signature aggregated directly
            let mut invalid = sigs[3].clone();
            invalid.make_invalid();
            let with_invalid = collection_of(&[(1, &sigs[1]), (3, &invalid)]);
            assert_eq!(with_invalid.verify(&data, &validator_data), None);
        }

        #[test]
        fn verifies_are_metered() {
            use monad_mcp_common::stub::{reset_verify_stats, verify_stats};

            let validator_data = ValidatorData::dummy(10);
            let index = ValidatorIndex::new_unchecked;
            let data = Bytes::from_static(b"vote data");
            let sigs: Vec<Signature> = (0..7)
                .map(|i| super::super::KeyPair::dummy(i).sign(&data))
                .collect();

            // aggregation checks each vote alone: 2 pairings each
            reset_verify_stats();
            let votes = sigs.iter().enumerate().map(|(i, sig)| (index(i), sig));
            let mut vote_agg = VoteAggregation::from_validator_data(&validator_data);
            let sigcol = vote_agg
                .try_aggregate(&data, votes, Stake::from(6))
                .unwrap();
            let stats = verify_stats();
            assert_eq!((stats.single_verifies, stats.pairings), (7, 14));
            assert_eq!(stats.aggregate_verifies, 0);

            // a collection over one message: its pairing and the signature's
            reset_verify_stats();
            assert!(sigcol.verify(&data, &validator_data).is_some());
            let stats = verify_stats();
            assert_eq!((stats.aggregate_verifies, stats.pairings), (1, 2));
            assert_eq!(stats.max_distinct_messages, 1);
            assert_eq!(stats.aggregated_keys, 7);
            assert_eq!(stats.single_verifies, 0);
        }
    }
}

const _: () = crate::spec::assert_env::<
    NodeId,
    Stake,
    PubKey,
    KeyPair,
    Signature,
    ValidatorData,
    SignatureCollection,
    VoteAggregation<'_>,
    MerkleRoot,
    ProposalId,
    ProposalHeader,
    SignedProposalHeader,
>();

#[cfg(test)]
mod rlp_tests {
    use alloy_rlp::Encodable;
    use monad_mcp_common::{MAX_VALIDATORS, ValidatorIndex, ValidatorSet, spec::KeyPair as _};

    use super::*;
    use crate::spec::vote::SignatureCollection as _;

    // validators 0 to 9 of stake 1
    fn validator_data() -> ValidatorData {
        ValidatorData::dummy(10)
    }

    fn encoded(bitmap: &[u8], digest: u64, shares: u64) -> Vec<u8> {
        let fields: [&dyn Encodable; 3] = [&bitmap, &digest, &shares];
        let mut out = Vec::new();
        alloy_rlp::encode_list::<_, dyn Encodable>(&fields, &mut out);
        out
    }

    fn index(index: usize) -> ValidatorIndex {
        ValidatorIndex::new_unchecked(index)
    }

    // validator i's signature over data
    fn signed(i: usize, data: &bytes::Bytes) -> Signature {
        KeyPair::dummy(i as u64).sign(data)
    }

    #[test]
    fn signer_bitmaps_have_one_encoding() {
        let data = bytes::Bytes::from_static(b"test");
        let (one, nine) = (signed(1, &data), signed(9, &data));
        let validator_data = validator_data();
        let signers = [(index(1), &one), (index(9), &nine)];
        let collection = SignatureCollection::aggregate(signers, &validator_data);
        let set = ValidatorSet::from_iter([index(1), index(9)]);
        assert_eq!(collection.verify(&data, &validator_data), Some(set));
        assert_eq!(collection.verify(b"other", &validator_data), None);
        let outside = [(index(10), &one)];
        let outside = SignatureCollection::aggregate(outside, &validator_data);
        assert_eq!(outside.signers(&validator_data), None);

        let shares = one.share().wrapping_add(nine.share());
        let bytes = alloy_rlp::encode(&collection);
        assert_eq!(bytes, encoded(&[0b10, 0b10], one.digest(), shares));
        assert_eq!(collection.length(), bytes.len());
        assert_eq!(alloy_rlp::decode_exact(&bytes), Ok(collection));

        let decode = |bitmap: &[u8]| {
            alloy_rlp::decode_exact::<SignatureCollection>(encoded(bitmap, one.digest(), shares))
        };
        assert!(decode(&[]).is_err());
        assert!(decode(&[0b10, 0]).is_err());
        assert!(decode(&[1; MAX_VALIDATORS.div_ceil(8) + 1]).is_err());
        assert!(decode(&[1; MAX_VALIDATORS.div_ceil(8)]).is_ok());
        // the first index that is no validator's
        let mut beyond = [1; MAX_VALIDATORS.div_ceil(8)];
        beyond[MAX_VALIDATORS / 8] = 1 << (MAX_VALIDATORS % 8);
        assert!(decode(&beyond).is_err());

        let mut malformed = one;
        malformed.make_malformed();
        assert!(alloy_rlp::decode_exact::<Signature>(alloy_rlp::encode(&malformed)).is_err());
    }
}

#[cfg(test)]
mod proposal_id_tests {
    use monad_mcp_common::{
        Lane, ProposalScope, Slot, spec::ProposalKeyPair as _, stub::ProposalKeyPair,
    };

    use super::*;
    use crate::spec::ProposalHeader as _;

    fn header(root: u8, lane: u8) -> ProposalHeader {
        let scope = ProposalScope::new(Slot(1), Lane::new_unchecked(lane));
        ProposalHeader::dummy_at(scope, MerkleRoot(MerkleHash([root; 32])))
    }

    #[test]
    fn an_id_covers_the_header_but_not_the_signature() {
        let header = header(1, 0);
        assert_eq!(header.pid(), self::header(1, 0).pid());
        assert_ne!(header.pid(), self::header(1, 1).pid());
        assert_ne!(header.pid(), self::header(2, 0).pid());
        let longer = ProposalHeader {
            msg_len: 2,
            ..header
        };
        assert_ne!(header.pid(), longer.pid());
        assert_eq!(header.seed(), self::header(2, 0).seed());
        assert_ne!(header.seed(), longer.seed());

        let key = ProposalKeyPair::dummy(NodeId::dummy(0));
        let signed = |data: u8| SignedProposalHeader {
            header: header.clone(),
            sig: key.sign(&[data]),
        };
        assert_eq!(signed(0).pid(), header.pid());
        assert_eq!(signed(0).pid(), signed(1).pid());
    }
}
