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
    use std::{fmt, ops::Range};

    use alloy_rlp::{
        Decodable, Encodable, RlpDecodable, RlpDecodableWrapper, RlpEncodable, RlpEncodableWrapper,
    };
    pub use monad_mcp_common::stub::ProposalSignature;
    use monad_mcp_common::{Lane, ProposalScope, Slot};

    use crate::spec;

    #[derive(Clone, Copy, PartialEq, Eq, Hash, RlpEncodableWrapper, RlpDecodableWrapper)]
    pub struct MerkleHash(pub [u8; 20]);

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

    // stub proposal id layout: root(20)+[0u8;4]+H(header)
    const PID_ROOT: Range<usize> = 0..20;
    const PID_DIGEST: Range<usize> = 24..32;

    impl ProposalId {
        pub fn as_bytes(&self) -> &[u8; 32] {
            &self.0
        }
    }

    impl fmt::Debug for ProposalId {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            let root = hex::encode(&self.0[PID_ROOT]);
            let digest = hex::encode(&self.0[PID_DIGEST]);
            write!(f, "pid:{root}...{digest}")
        }
    }
    impl spec::ProposalId for ProposalId {}

    // the encoding scheme descriptor used by DA. opaque to consensus.
    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub enum EncodingScheme {
        D33(D33),
        // d33 without chunk data on the wire, for simulations
        #[cfg(feature = "enable_hollow")]
        D33Hollow(D33),
        #[cfg(test)]
        Trivial(ProposalScope),
    }

    #[cfg(test)]
    impl EncodingScheme {
        pub fn dummy(slot: Slot) -> Self {
            Self::Trivial(ProposalScope::new(slot, Lane::new_unchecked(0)))
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, RlpEncodable, RlpDecodable)]
    pub struct D33 {
        pub slot: Slot,
        // the lane the author claims for the slot
        pub lane: Lane,
        // the merkle tree depth
        pub depth: u8,
        pub msg_len: u32,
        pub unix_ts: u64,
    }

    impl EncodingScheme {
        pub fn slot(&self) -> Slot {
            match self {
                Self::D33(d33) => d33.slot,
                #[cfg(feature = "enable_hollow")]
                Self::D33Hollow(d33) => d33.slot,
                #[cfg(test)]
                Self::Trivial(scope) => scope.slot,
            }
        }

        pub fn lane(&self) -> Lane {
            match self {
                Self::D33(d33) => d33.lane,
                #[cfg(feature = "enable_hollow")]
                Self::D33Hollow(d33) => d33.lane,
                #[cfg(test)]
                Self::Trivial(scope) => scope.lane,
            }
        }
    }

    impl From<D33> for EncodingScheme {
        fn from(value: D33) -> Self {
            Self::D33(value)
        }
    }

    impl Encodable for EncodingScheme {
        fn encode(&self, out: &mut dyn bytes::BufMut) {
            match self {
                Self::D33(f0) => {
                    let fields: [&dyn Encodable; 2] = [&1u8, f0];
                    alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
                }
                #[cfg(feature = "enable_hollow")]
                Self::D33Hollow(f0) => {
                    let fields: [&dyn Encodable; 2] = [&2u8, f0];
                    alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
                }
                #[cfg(test)]
                Self::Trivial(f0) => {
                    let fields: [&dyn Encodable; 2] = [&255u8, f0];
                    alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
                }
            }
        }

        fn length(&self) -> usize {
            match self {
                Self::D33(f0) => {
                    let fields: [&dyn Encodable; 2] = [&1u8, f0];
                    alloy_rlp::list_length::<_, dyn Encodable>(&fields)
                }
                #[cfg(feature = "enable_hollow")]
                Self::D33Hollow(f0) => {
                    let fields: [&dyn Encodable; 2] = [&2u8, f0];
                    alloy_rlp::list_length::<_, dyn Encodable>(&fields)
                }
                #[cfg(test)]
                Self::Trivial(f0) => {
                    let fields: [&dyn Encodable; 2] = [&255u8, f0];
                    alloy_rlp::list_length::<_, dyn Encodable>(&fields)
                }
            }
        }
    }

    impl Decodable for EncodingScheme {
        fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
            let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
            let result = match <u8 as Decodable>::decode(&mut payload)? {
                1 => Self::D33(<D33 as Decodable>::decode(&mut payload)?),
                #[cfg(feature = "enable_hollow")]
                2 => Self::D33Hollow(<D33 as Decodable>::decode(&mut payload)?),
                #[cfg(test)]
                255 => Self::Trivial(<ProposalScope as Decodable>::decode(&mut payload)?),
                _ => return Err(alloy_rlp::Error::Custom("unknown EncodingScheme tag")),
            };
            if !payload.is_empty() {
                return Err(alloy_rlp::Error::UnexpectedLength);
            }
            Ok(result)
        }
    }

    #[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable, RlpDecodable)]
    pub struct ProposalHeader {
        pub root: MerkleRoot,
        pub scheme: EncodingScheme,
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
            ProposalScope::new(self.scheme.slot(), self.scheme.lane())
        }

        fn root(&self) -> &MerkleRoot {
            &self.root
        }

        // a non-cryptographic stand-in over the rlp encoding; see
        // noncrypto_digest
        fn pid(&self) -> ProposalId {
            let digest = monad_mcp_common::stub::noncrypto_digest(&alloy_rlp::encode(self));
            let mut pid = [0; 32];
            pid[PID_ROOT].copy_from_slice(&self.root.0.0);
            pid[PID_DIGEST].copy_from_slice(&digest.to_le_bytes());
            ProposalId(pid)
        }
    }

    impl spec::ProposalHeader for SignedProposalHeader {
        type Root = MerkleRoot;
        type Pid = ProposalId;

        fn scope(&self) -> ProposalScope {
            self.header.scope()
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
    use std::collections::BTreeMap;

    use alloy_rlp::{Decodable, Encodable};
    use monad_mcp_common::{
        MAX_VALIDATORS, Slot, ValidatorIndex, ValidatorSet,
        spec::{Signature as _, ValidatorData as _},
        stub::{meter_aggregate_verify, noncrypto_digest},
    };

    use super::{PubKey, Signature, Stake, ValidatorData};
    use crate::spec::{self, RangeDomain, SignatureCollection as _, SlotRange};

    // the shape of a BLS collection: a signer bitmap per message signed,
    // the digest of the certificate's own data, and the wrapping sum of
    // every signer's share (PubKey::share) over what it signed, which binds
    // the bitmaps to the signatures as one aggregate signature does. Wire
    // indices: checked against the validator set by signers and verify.
    //
    // invariant: the signer sets are pairwise disjoint and not all empty;
    // the ranges are distinct, in order, each with signers; digest is 0
    // when no signer signed the own data.
    #[derive(Clone, PartialEq, Eq, Hash, Debug)]
    pub struct SignatureCollection {
        signers: ValidatorSet,
        digest: u64,
        ranges: Vec<(SlotRange, ValidatorSet)>,
        shares: u64,
    }

    const BITMAP_LEN: usize = MAX_VALIDATORS.div_ceil(8);

    // little-endian bits, ending with the last signer's byte
    fn bitmap<'a>(signers: &ValidatorSet, buf: &'a mut [u8; BITMAP_LEN]) -> &'a [u8] {
        let mut len = 0;
        for index in signers.iter() {
            let index = index.get();
            buf[index / 8] |= 1 << (index % 8);
            len = index / 8 + 1;
        }
        &buf[..len]
    }

    // one range group on the wire: [range, bitmap]
    struct Group<'a>(&'a SlotRange, &'a ValidatorSet);

    impl Encodable for Group<'_> {
        fn encode(&self, out: &mut dyn bytes::BufMut) {
            let mut buf = [0; BITMAP_LEN];
            let bitmap = bitmap(self.1, &mut buf);
            let fields: [&dyn Encodable; 2] = [self.0, &bitmap];
            alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
        }

        fn length(&self) -> usize {
            let mut buf = [0; BITMAP_LEN];
            let bitmap = bitmap(self.1, &mut buf);
            let fields: [&dyn Encodable; 2] = [self.0, &bitmap];
            alloy_rlp::list_length::<_, dyn Encodable>(&fields)
        }
    }

    impl SignatureCollection {
        fn groups(&self) -> Vec<Group<'_>> {
            let groups = self.ranges.iter();
            groups
                .map(|(range, signers)| Group(range, signers))
                .collect()
        }

        // the distinct messages signed: the own data, if anyone signed it,
        // and each range
        fn distinct_messages(&self) -> usize {
            usize::from(!self.signers.is_empty()) + self.ranges.len()
        }

        // every signer, of whatever message
        fn all_signers(&self) -> ValidatorSet {
            let mut all = self.signers;
            for (_, signers) in &self.ranges {
                all.union_with(signers);
            }
            all
        }

        // the aggregate check, unmetered: the own data's digest (None when
        // the collection must not cover any), and the domain ranges are
        // signed under
        fn check(
            &self,
            own_digest: Option<u64>,
            range_domain: Option<RangeDomain>,
            validator_data: &ValidatorData,
        ) -> Option<ValidatorSet> {
            let signers = self.signers(validator_data)?;
            let add_shares = |shares: u64, signers: &ValidatorSet, digest: u64| {
                let mut shares = shares;
                for index in signers.iter() {
                    let key: &PubKey = validator_data.vote_key(index);
                    shares = shares.wrapping_add(key.share(digest));
                }
                shares
            };

            let mut shares = 0u64;
            if !self.signers.is_empty() {
                let digest = own_digest?;
                if self.digest != digest {
                    return None; // Invalid signature
                }
                shares = add_shares(shares, &self.signers, digest);
            }
            if !self.ranges.is_empty() {
                let domain = range_domain?;
                for (range, signers) in &self.ranges {
                    let digest = noncrypto_digest(&domain.signing_bytes(*range));
                    shares = add_shares(shares, signers, digest);
                }
            }
            // the signers named must be the ones whose signatures were
            // aggregated, under their own keys
            (shares == self.shares).then_some(signers)
        }

        fn meter(&self) {
            meter_aggregate_verify(self.distinct_messages(), self.all_signers().len());
        }
    }

    // the rlp list [bitmap, digest, shares], followed by the list of range
    // groups if there are any
    impl Encodable for SignatureCollection {
        fn encode(&self, out: &mut dyn bytes::BufMut) {
            let mut buf = [0; BITMAP_LEN];
            let bitmap = bitmap(&self.signers, &mut buf);
            let groups = self.groups();
            let fields: [&dyn Encodable; 4] = [&bitmap, &self.digest, &self.shares, &groups];
            let fields = match groups.is_empty() {
                true => &fields[..3],
                false => &fields[..],
            };
            alloy_rlp::encode_list::<_, dyn Encodable>(fields, out);
        }

        fn length(&self) -> usize {
            let mut buf = [0; BITMAP_LEN];
            let bitmap = bitmap(&self.signers, &mut buf);
            let groups = self.groups();
            let fields: [&dyn Encodable; 4] = [&bitmap, &self.digest, &self.shares, &groups];
            let fields = match groups.is_empty() {
                true => &fields[..3],
                false => &fields[..],
            };
            alloy_rlp::list_length::<_, dyn Encodable>(fields)
        }
    }

    impl Decodable for SignatureCollection {
        fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
            let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
            let bitmap = alloy_rlp::Header::decode_bytes(&mut payload, false)?;
            let digest = u64::decode(&mut payload)?;
            let shares = u64::decode(&mut payload)?;
            let mut ranges: Vec<(SlotRange, ValidatorSet)> = Vec::new();
            if !payload.is_empty() {
                let mut groups = alloy_rlp::Header::decode_bytes(&mut payload, true)?;
                if groups.is_empty() {
                    return Err(alloy_rlp::Error::Custom("an empty list of range groups"));
                }
                while !groups.is_empty() {
                    let mut group = alloy_rlp::Header::decode_bytes(&mut groups, true)?;
                    let range = SlotRange::decode(&mut group)?;
                    let bitmap = alloy_rlp::Header::decode_bytes(&mut group, false)?;
                    if !group.is_empty() {
                        return Err(alloy_rlp::Error::UnexpectedLength);
                    }
                    if ranges.last().is_some_and(|(last, _)| *last >= range) {
                        return Err(alloy_rlp::Error::Custom("range groups out of order"));
                    }
                    ranges.push((range, signers_of(bitmap)?));
                }
            }
            if !payload.is_empty() {
                return Err(alloy_rlp::Error::UnexpectedLength);
            }

            // the own data may go unsigned only in a collection of ranges
            let signers = match (bitmap.is_empty(), ranges.is_empty()) {
                (true, false) if digest == 0 => ValidatorSet::new(),
                (true, false) => return Err(alloy_rlp::Error::Custom("a digest of nothing")),
                _ => signers_of(bitmap)?,
            };
            let mut seen = signers;
            for (_, group) in &ranges {
                if !seen.is_disjoint(group) {
                    return Err(alloy_rlp::Error::Custom("a signer in two groups"));
                }
                seen.union_with(group);
            }
            Ok(Self {
                signers,
                digest,
                ranges,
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
            validator_data: &ValidatorData,
        ) -> Self {
            let sigs = sigs.into_iter().map(|(index, sig)| (index, sig, None));
            Self::aggregate_mixed(sigs, validator_data)
        }

        // the caller passes verified signatures, over the own data or a
        // range each
        fn aggregate_mixed<'a>(
            sigs: impl IntoIterator<Item = (ValidatorIndex, &'a Signature, Option<SlotRange>)>,
            _validator_data: &ValidatorData,
        ) -> Self {
            let mut signers = ValidatorSet::new();
            let mut digest = None;
            // each range with its signers and digest
            let mut ranges: BTreeMap<SlotRange, (ValidatorSet, u64)> = BTreeMap::new();
            let mut all = ValidatorSet::new();
            let mut shares = 0u64;
            for (index, sig, range) in sigs {
                debug_assert!(sig.is_well_formed());
                let fresh = all.insert(index);
                debug_assert!(fresh, "one signature per signer");
                match range {
                    None => {
                        debug_assert!(digest.is_none_or(|digest| digest == sig.digest()));
                        digest = Some(sig.digest());
                        signers.insert(index);
                    }
                    Some(range) => {
                        let (group, group_digest) = ranges
                            .entry(range)
                            .or_insert((ValidatorSet::new(), sig.digest()));
                        debug_assert!(*group_digest == sig.digest());
                        group.insert(index);
                    }
                }
                shares = shares.wrapping_add(sig.share());
            }
            assert!(
                digest.is_some() || !ranges.is_empty(),
                "a collection aggregates at least one signature"
            );
            SignatureCollection {
                signers,
                digest: digest.unwrap_or(0),
                ranges: ranges
                    .into_iter()
                    .map(|(range, (signers, _))| (range, signers))
                    .collect(),
                shares,
            }
        }

        fn signers(&self, validator_data: &ValidatorData) -> Option<ValidatorSet> {
            // indices are dense, so the highest signer decides for all
            let signers = self.all_signers();
            let highest = signers.last()?;
            validator_data.checked_index(highest.get())?;
            Some(signers)
        }

        fn verify(&self, data: &[u8], validator_data: &ValidatorData) -> Option<ValidatorSet> {
            if !self.ranges.is_empty() {
                return None;
            }
            self.meter();
            self.check(Some(noncrypto_digest(data)), None, validator_data)
        }

        fn range_groups(&self) -> Vec<(SlotRange, ValidatorSet)> {
            self.ranges.clone()
        }

        fn verify_mixed(
            &self,
            own_data: &[u8],
            range_domain: Option<RangeDomain>,
            slot: Slot,
            validator_data: &ValidatorData,
        ) -> Option<ValidatorSet> {
            // D8: a range counts toward a certificate of the slots it holds
            if !self.ranges.iter().all(|(range, _)| range.contains(slot)) {
                return None;
            }
            if !self.ranges.is_empty() && range_domain.is_none() {
                return None;
            }
            self.meter();
            let own_digest = noncrypto_digest(own_data);
            self.check(Some(own_digest), range_domain, validator_data)
        }

        fn verify_ranges(
            &self,
            range_domain: RangeDomain,
            validator_data: &ValidatorData,
        ) -> Option<Vec<(SlotRange, ValidatorSet)>> {
            if !self.signers.is_empty() {
                return None;
            }
            self.meter();
            self.check(None, Some(range_domain), validator_data)?;
            Some(self.ranges.clone())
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
            let votes = votes.into_iter().map(|(index, sig)| (index, sig, None));
            self.try_aggregate_mixed(data, None, Slot::FIRST, votes, target_stake)
        }

        fn try_aggregate_mixed<'v>(
            &mut self,
            own_data: &[u8],
            range_domain: Option<RangeDomain>,
            slot: Slot,
            votes: impl IntoIterator<Item = (ValidatorIndex, &'v Signature, Option<SlotRange>)>,
            target_stake: Stake,
        ) -> Option<SignatureCollection> {
            // caller guarantee: every vote comes from a distinct known
            // validator and carries a well-formed signature.
            let own_digest = noncrypto_digest(own_data);
            // the digest of each range seen, hashed once
            let mut range_digests: Vec<(SlotRange, u64)> = Vec::new();
            let mut voters = ValidatorSet::new();
            let mut valid = Vec::new();
            for (index, sig, range) in votes {
                assert!(index.get() < self.validator_data.len());
                assert!(voters.insert(index), "one vote per validator");
                assert!(sig.is_well_formed());

                let digest = match (range, range_domain) {
                    (None, _) => own_digest,
                    (Some(range), Some(domain)) if range.contains(slot) => {
                        match range_digests.iter().find(|(seen, _)| *seen == range) {
                            Some((_, digest)) => *digest,
                            None => {
                                let digest = noncrypto_digest(&domain.signing_bytes(range));
                                range_digests.push((range, digest));
                                digest
                            }
                        }
                    }
                    // a range this vote cannot be signed by
                    (Some(_), _) => continue,
                };

                // just naively exclude any bad signatures. we should use
                // an aggregation tree for bls to iteratively exclude bad
                // signatures.
                if sig.verify_digest(digest, self.validator_data.vote_key(index)) {
                    valid.push((index, sig, range));
                }
            }

            let signers: ValidatorSet = valid.iter().map(|(index, ..)| *index).collect();
            if self.validator_data.sum_stake(&signers) <= target_stake {
                // not enough votes to reach the target stake
                return None;
            }

            let sigcol = SignatureCollection::aggregate_mixed(valid, self.validator_data);

            debug_assert!(sigcol.signers(self.validator_data) == Some(signers));
            debug_assert!(
                sigcol.check(Some(own_digest), range_domain, self.validator_data) == Some(signers)
            );

            Some(sigcol)
        }
    }

    #[cfg(test)]
    mod mixed_tests {
        use alloy_rlp::Encodable;
        use bytes::Bytes;
        use monad_mcp_common::{
            Slot, ValidatorIndex, ValidatorSet,
            spec::KeyPair as _,
            stub::{reset_verify_stats, verify_stats},
        };

        use super::{super::KeyPair, *};
        use crate::spec::{
            RangeDomain, SlotRange,
            vote::{SignatureCollection as _, VoteAggregation as _, covers_with_quorum},
        };

        // validators 0 to 9 of stake 1: a strong quorum is 7
        fn validator_data() -> ValidatorData {
            ValidatorData::dummy(10)
        }

        fn index(index: usize) -> ValidatorIndex {
            ValidatorIndex::new_unchecked(index)
        }

        fn set(signers: &[usize]) -> ValidatorSet {
            signers.iter().map(|&i| index(i)).collect()
        }

        fn range(start: u64, end: u64) -> SlotRange {
            SlotRange::new(Slot(start), Slot(end)).unwrap()
        }

        fn roundtrip(collection: &SignatureCollection) {
            let bytes = alloy_rlp::encode(collection);
            assert_eq!(collection.length(), bytes.len());
            assert_eq!(alloy_rlp::decode_exact(&bytes).as_ref(), Ok(collection));
        }

        const OWN: &[u8] = b"own data";

        fn own(i: usize) -> Signature {
            KeyPair::dummy(i as u64).sign(&Bytes::from_static(OWN))
        }

        fn ranged(i: usize, domain: RangeDomain, range: SlotRange) -> Signature {
            KeyPair::dummy(i as u64).sign(&domain.signing_bytes(range))
        }

        // 0..3 sign the own data, 3..5 the range [2, 6), 5..7 the range [4, 9)
        fn mixed() -> SignatureCollection {
            let own: Vec<_> = (0..3).map(|i| (index(i), own(i), None)).collect();
            let first: Vec<_> = (3..5)
                .map(|i| {
                    (
                        index(i),
                        ranged(i, RangeDomain::Vote, range(2, 6)),
                        Some(range(2, 6)),
                    )
                })
                .collect();
            let second: Vec<_> = (5..7)
                .map(|i| {
                    (
                        index(i),
                        ranged(i, RangeDomain::Vote, range(4, 9)),
                        Some(range(4, 9)),
                    )
                })
                .collect();
            // out of order on purpose: the collection orders its ranges
            let sigs = second.iter().chain(&own).chain(&first);
            SignatureCollection::aggregate_mixed(
                sigs.map(|(index, sig, range)| (*index, sig, *range)),
                &validator_data(),
            )
        }

        #[test]
        fn a_mixed_collection_round_trips() {
            let collection = mixed();
            assert_eq!(
                collection.range_groups(),
                vec![(range(2, 6), set(&[3, 4])), (range(4, 9), set(&[5, 6]))]
            );
            let bytes = alloy_rlp::encode(&collection);
            assert_eq!(collection.length(), bytes.len());
            assert_eq!(alloy_rlp::decode_exact(&bytes), Ok(collection.clone()));
            roundtrip(&collection);

            // ranges only
            let sigs: Vec<_> = (0..2)
                .map(|i| (index(i), ranged(i, RangeDomain::Commit, range(1, 3))))
                .collect();
            let only = SignatureCollection::aggregate_mixed(
                sigs.iter()
                    .map(|(index, sig)| (*index, sig, Some(range(1, 3)))),
                &validator_data(),
            );
            roundtrip(&only);
        }

        #[test]
        fn a_mixed_collection_verifies_at_slots_every_range_holds() {
            let collection = mixed();
            let validator_data = validator_data();
            let all = set(&[0, 1, 2, 3, 4, 5, 6]);
            let verify =
                |domain, slot| collection.verify_mixed(OWN, domain, Slot(slot), &validator_data);

            assert_eq!(verify(Some(RangeDomain::Vote), 4), Some(all));
            assert_eq!(verify(Some(RangeDomain::Vote), 5), Some(all));
            // a range does not hold the slot
            assert_eq!(verify(Some(RangeDomain::Vote), 3), None);
            assert_eq!(verify(Some(RangeDomain::Vote), 6), None);
            // the wrong domain, or none allowed
            assert_eq!(verify(Some(RangeDomain::Commit), 4), None);
            assert_eq!(verify(None, 4), None);
            // other own data
            assert_eq!(
                collection.verify_mixed(
                    b"other",
                    Some(RangeDomain::Vote),
                    Slot(4),
                    &validator_data
                ),
                None
            );
            // the per-slot form takes no ranges
            assert_eq!(collection.verify(OWN, &validator_data), None);
            // nor does the multi-slot form take own data
            assert_eq!(
                collection.verify_ranges(RangeDomain::Vote, &validator_data),
                None
            );
        }

        #[test]
        fn a_tampered_signer_set_does_not_verify() {
            let collection = mixed();
            let validator_data = validator_data();
            let verify = |collection: &SignatureCollection| {
                collection.verify_mixed(OWN, Some(RangeDomain::Vote), Slot(4), &validator_data)
            };

            // a range signer claimed as a signer of the own data
            let mut moved = collection.clone();
            moved.signers.insert(index(3));
            moved.ranges[0].1.remove(index(3));
            assert_eq!(verify(&moved), None);

            // a signer added to a group, or one left out
            let mut added = collection.clone();
            added.ranges[1].1.insert(index(7));
            assert_eq!(verify(&added), None);
            let mut dropped = collection.clone();
            dropped.ranges[1].1.remove(index(6));
            assert_eq!(verify(&dropped), None);

            // a group moved to another range that also holds the slot
            let mut shifted = collection;
            shifted.ranges[1].0 = range(4, 10);
            assert_eq!(verify(&shifted), None);
        }

        // the wire form of a collection with groups
        fn encoded(
            bitmap: &[u8],
            digest: u64,
            shares: u64,
            groups: &[(SlotRange, &[u8])],
        ) -> Vec<u8> {
            struct Group<'a>(SlotRange, &'a [u8]);
            impl Encodable for Group<'_> {
                fn encode(&self, out: &mut dyn bytes::BufMut) {
                    let fields: [&dyn Encodable; 2] = [&self.0, &self.1];
                    alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
                }
            }
            let groups: Vec<_> = groups.iter().map(|(r, b)| Group(*r, b)).collect();
            let fields: [&dyn Encodable; 4] = [&bitmap, &digest, &shares, &groups];
            let mut out = Vec::new();
            alloy_rlp::encode_list::<_, dyn Encodable>(&fields, &mut out);
            out
        }

        #[test]
        fn a_mixed_collection_has_one_encoding() {
            let decode = |bytes: Vec<u8>| alloy_rlp::decode_exact::<SignatureCollection>(bytes);
            let (a, b) = (range(1, 3), range(2, 4));

            assert!(decode(encoded(&[0b1], 7, 0, &[(a, &[0b10]), (b, &[0b100])])).is_ok());
            assert!(decode(encoded(&[], 0, 0, &[(a, &[0b10])])).is_ok());
            // signer sets overlap, with the own data's or each other's
            assert!(decode(encoded(&[0b10], 7, 0, &[(a, &[0b10])])).is_err());
            assert!(decode(encoded(&[], 0, 0, &[(a, &[0b10]), (b, &[0b110])])).is_err());
            // ranges unsorted or repeated
            assert!(decode(encoded(&[], 0, 0, &[(b, &[0b10]), (a, &[0b100])])).is_err());
            assert!(decode(encoded(&[], 0, 0, &[(a, &[0b10]), (a, &[0b100])])).is_err());
            // a group without signers, or no groups listed
            assert!(decode(encoded(&[], 0, 0, &[(a, &[])])).is_err());
            assert!(decode(encoded(&[0b1], 7, 0, &[])).is_err());
            // nobody signed the own data, yet it has a digest
            assert!(decode(encoded(&[], 7, 0, &[(a, &[0b10])])).is_err());
        }

        #[test]
        fn aggregation_excludes_ranges_that_cannot_sign() {
            let validator_data = validator_data();
            let slot = Slot(5);
            let mut votes: Vec<(ValidatorIndex, Signature, Option<SlotRange>)> = Vec::new();
            // 0..4 per slot, 4..7 by a range holding the slot
            votes.extend((0..4).map(|i| (index(i), own(i), None)));
            let r = range(3, 8);
            votes.extend((4..7).map(|i| (index(i), ranged(i, RangeDomain::Vote, r), Some(r))));
            // 7 by a range that misses the slot, 8 under the wrong domain, 9
            // with a bad signature
            votes.push((
                index(7),
                ranged(7, RangeDomain::Vote, range(6, 8)),
                Some(range(6, 8)),
            ));
            votes.push((index(8), ranged(8, RangeDomain::Commit, r), Some(r)));
            let mut bad = ranged(9, RangeDomain::Vote, r);
            bad.make_invalid();
            votes.push((index(9), bad, Some(r)));

            let mut vote_agg = VoteAggregation::from_validator_data(&validator_data);
            let tagged = || {
                votes
                    .iter()
                    .map(|(index, sig, range)| (*index, sig, *range))
            };
            let target = Stake::from(6);
            let sigcol = vote_agg
                .try_aggregate_mixed(OWN, Some(RangeDomain::Vote), slot, tagged(), target)
                .expect("seven valid votes exceed six");
            let valid = set(&[0, 1, 2, 3, 4, 5, 6]);
            assert_eq!(
                sigcol.verify_mixed(OWN, Some(RangeDomain::Vote), slot, &validator_data),
                Some(valid)
            );
            // with no range domain only the four per-slot votes count
            assert!(
                vote_agg
                    .try_aggregate_mixed(OWN, None, slot, tagged(), Stake::from(3))
                    .is_some_and(
                        |sigcol| sigcol.signers(&validator_data) == Some(set(&[0, 1, 2, 3]))
                    )
            );
        }

        #[test]
        fn coverage_needs_a_strong_quorum_at_every_slot() {
            let validator_data = validator_data();
            let target = range(10, 20);
            // 0..7 over [10, 20) in two pieces, with a hole at 15 for 6
            let mut groups = vec![
                (range(5, 20), set(&[0, 1, 2, 3, 4, 5])),
                (range(10, 15), set(&[6])),
            ];
            assert!(!covers_with_quorum(&groups, target, &validator_data));
            groups.push((range(16, 30), set(&[6])));
            assert!(!covers_with_quorum(&groups, target, &validator_data));
            // the hole filled; overlapping ranges of one signer count once
            groups.push((range(14, 17), set(&[6])));
            assert!(covers_with_quorum(&groups, target, &validator_data));
            assert!(covers_with_quorum(&groups, range(12, 13), &validator_data));
            // past the end of what is covered
            assert!(!covers_with_quorum(&groups, range(15, 21), &validator_data));
            // a hole at the start
            assert!(!covers_with_quorum(&groups, range(4, 6), &validator_data));
            assert!(!covers_with_quorum(&[], target, &validator_data));
            // a signer twice in one slot is no extra stake
            let doubled = vec![
                (range(0, 10), set(&[0, 1, 2, 3, 4, 5])),
                (range(0, 10), set(&[5])),
            ];
            assert!(!covers_with_quorum(&doubled, range(0, 10), &validator_data));
        }

        #[test]
        fn verifies_are_metered() {
            let validator_data = validator_data();
            let collection = mixed();

            reset_verify_stats();
            assert!(
                collection
                    .verify_mixed(OWN, Some(RangeDomain::Vote), Slot(4), &validator_data)
                    .is_some()
            );
            let stats = verify_stats();
            // three distinct messages: the own data and two ranges
            assert_eq!((stats.aggregate_verifies, stats.pairings), (1, 4));
            assert_eq!(stats.max_distinct_messages, 3);
            assert_eq!(stats.aggregated_keys, 7);
            assert_eq!(stats.single_verifies, 0);

            // aggregation checks each vote alone: 2 pairings each
            reset_verify_stats();
            let sigs: Vec<_> = (0..7).map(own).collect();
            let votes = sigs.iter().enumerate().map(|(i, sig)| (index(i), sig));
            let mut vote_agg = VoteAggregation::from_validator_data(&validator_data);
            let sigcol = vote_agg.try_aggregate(OWN, votes, Stake::from(6)).unwrap();
            let stats = verify_stats();
            assert_eq!((stats.single_verifies, stats.pairings), (7, 14));
            assert_eq!(stats.aggregate_verifies, 0);

            // a per-slot collection: one message
            reset_verify_stats();
            assert!(sigcol.verify(OWN, &validator_data).is_some());
            assert_eq!(verify_stats().pairings, 2);
            // rejected before any pairing
            reset_verify_stats();
            assert!(
                collection
                    .verify_mixed(OWN, None, Slot(4), &validator_data)
                    .is_none()
            );
            assert_eq!(verify_stats().pairings, 0);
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
        ProposalHeader {
            root: MerkleRoot(MerkleHash([root; 20])),
            scheme: EncodingScheme::Trivial(ProposalScope::new(Slot(1), Lane::new_unchecked(lane))),
        }
    }

    #[test]
    fn an_id_covers_the_scheme_and_the_root_but_not_the_signature() {
        let header = header(1, 0);
        assert_eq!(header.pid(), self::header(1, 0).pid());
        assert_ne!(header.pid(), self::header(1, 1).pid());
        assert_ne!(header.pid(), self::header(2, 0).pid());

        let key = ProposalKeyPair::dummy(NodeId::dummy(0));
        let signed = |data: u8| SignedProposalHeader {
            header: header.clone(),
            sig: key.sign(&[data]),
        };
        assert_eq!(signed(0).pid(), header.pid());
        assert_eq!(signed(0).pid(), signed(1).pid());
    }
}
