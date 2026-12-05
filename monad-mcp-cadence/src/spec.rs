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

use monad_mcp_common::spec as common_spec;
pub use proposal::{MerkleRoot, ProposalHeader, ProposalId, SignedProposalHeader};
pub use vote::{RangeDomain, SignatureCollection, SlotRange};

pub mod vote {
    use alloy_rlp::{Decodable, EMPTY_LIST_CODE, Encodable};
    use bytes::{BufMut, Bytes};
    use monad_mcp_common::{Slot, ValidatorIndex, ValidatorSet, spec as common_spec};

    // A namespace mixed into the bytes a signature covers, so a signature
    // over one message kind can never be read as another.
    pub trait SigningDomain {
        // first byte must be the length of the following message
        // the length of the following message must be < 128
        // last byte must be \n
        const PREFIX: &'static [u8];
    }

    pub const fn assert_signing_prefix<SD: SigningDomain>() {
        let prefix_len = SD::PREFIX[0];
        // "For a single byte whose value is in the [0, 127] range, that byte
        // is its own RLP encoding."
        assert!(prefix_len < 128);
        assert!(prefix_len as usize == SD::PREFIX.len() - 1);
        assert!(SD::PREFIX[SD::PREFIX.len() - 1] == b'\n');
    }

    // The bytes a vote signature covers: the domain prefix followed by the RLP
    // list [scope, vote].
    pub fn signing_bytes<SD: SigningDomain>(scope: &dyn Encodable, vote: &dyn Encodable) -> Bytes {
        signing_bytes_of::<SD>(&[scope, vote])
    }

    // The domain prefix followed by the RLP list of `items`. The prefix is
    // concatenated, not a list element.
    pub fn signing_bytes_of<SD: SigningDomain>(items: &[&dyn Encodable]) -> Bytes {
        let mut out = Vec::with_capacity(
            SD::PREFIX.len() + alloy_rlp::list_length::<_, dyn Encodable>(items),
        );
        out.extend_from_slice(SD::PREFIX);
        alloy_rlp::encode_list::<_, dyn Encodable>(items, &mut out);
        Bytes::from(out)
    }

    // Stands in for an absent optional item, since alloy has no Encodable
    // for Option.
    pub struct RlpNone;

    impl Encodable for RlpNone {
        fn encode(&self, out: &mut dyn BufMut) {
            out.put_u8(EMPTY_LIST_CODE);
        }

        fn length(&self) -> usize {
            1
        }
    }

    // A half-open run of slots [start, end), never empty. A range signature
    // stands for the per-slot votes of every slot it contains. It never
    // crosses an epoch boundary; the caller checks that against its epoch.
    #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
    pub struct SlotRange {
        start: Slot,
        end: Slot,
    }

    impl SlotRange {
        // None if empty
        pub fn new(start: Slot, end: Slot) -> Option<Self> {
            (start < end).then_some(Self { start, end })
        }

        pub fn start(&self) -> Slot {
            self.start
        }

        // exclusive
        pub fn end(&self) -> Slot {
            self.end
        }

        pub fn contains(&self, slot: Slot) -> bool {
            self.start <= slot && slot < self.end
        }

        pub fn contains_range(&self, other: &SlotRange) -> bool {
            self.start <= other.start && other.end <= self.end
        }
    }

    // the rlp list [start, end]
    impl Encodable for SlotRange {
        fn encode(&self, out: &mut dyn BufMut) {
            let fields: [&dyn Encodable; 2] = [&self.start, &self.end];
            alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
        }

        fn length(&self) -> usize {
            let fields: [&dyn Encodable; 2] = [&self.start, &self.end];
            alloy_rlp::list_length::<_, dyn Encodable>(&fields)
        }
    }

    impl Decodable for SlotRange {
        fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
            let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
            let start = Slot::decode(&mut payload)?;
            let end = Slot::decode(&mut payload)?;
            if !payload.is_empty() {
                return Err(alloy_rlp::Error::UnexpectedLength);
            }
            Self::new(start, end).ok_or(alloy_rlp::Error::Custom("empty slot range"))
        }
    }

    // ⟨range-vote, a, b⟩: ⊥ on every lane of every slot of [a, b)
    pub struct RangeVoteDomain;
    const _: () = assert_signing_prefix::<RangeVoteDomain>();

    impl SigningDomain for RangeVoteDomain {
        const PREFIX: &'static [u8] = b"\x1Bmonad/cadence/range-vote/1\n";
    }

    // ⟨range-commit, a, b⟩: the empty fast commit vote of every slot of [a, b)
    pub struct RangeCommitDomain;
    const _: () = assert_signing_prefix::<RangeCommitDomain>();

    impl SigningDomain for RangeCommitDomain {
        const PREFIX: &'static [u8] = b"\x1Dmonad/cadence/range-commit/1\n";
    }

    pub fn range_signing_bytes<SD: SigningDomain>(range: SlotRange) -> Bytes {
        signing_bytes_of::<SD>(&[&range.start, &range.end])
    }

    // The two range domains as a value, for what a collection may hold.
    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub enum RangeDomain {
        Vote,
        Commit,
    }

    impl RangeDomain {
        pub fn signing_bytes(self, range: SlotRange) -> Bytes {
            match self {
                Self::Vote => range_signing_bytes::<RangeVoteDomain>(range),
                Self::Commit => range_signing_bytes::<RangeCommitDomain>(range),
            }
        }
    }

    // Whether every slot of `target` is covered by signers of more than
    // the supermajority threshold, where a group covers the slots of its
    // range. A validator in several groups counts once per slot. Coverage
    // changes only at endpoints, so the work is per group, not per slot.
    pub fn covers_with_quorum<VD: common_spec::ValidatorData>(
        groups: &[(SlotRange, ValidatorSet)],
        target: SlotRange,
        validator_data: &VD,
    ) -> bool {
        use common_spec::Stake as _;

        let threshold = validator_data.total_stake().supermajority_threshold();
        // (where, starts, signers), clamped to the target
        let mut events: Vec<(Slot, bool, &ValidatorSet)> = Vec::new();
        for (range, signers) in groups {
            if range.end <= target.start || target.end <= range.start {
                continue;
            }
            events.push((range.start.max(target.start), true, signers));
            if range.end < target.end {
                events.push((range.end, false, signers));
            }
        }
        events.sort_unstable_by_key(|(at, starts, _)| (*at, *starts));

        // how many groups containing the current slot list each validator
        let mut counts = vec![0u32; validator_data.len()];
        let mut covering = ValidatorSet::new();
        let mut events = events.into_iter().peekable();
        let mut at = target.start;
        loop {
            while let Some((_, starts, signers)) = events.next_if(|(slot, ..)| *slot <= at) {
                for index in signers.iter() {
                    let Some(count) = counts.get_mut(index.get()) else {
                        return false;
                    };
                    match starts {
                        true => {
                            *count += 1;
                            covering.insert(index);
                        }
                        false => {
                            *count -= 1;
                            if *count == 0 {
                                covering.remove(index);
                            }
                        }
                    }
                }
            }
            // [at, next) has these signers
            if validator_data.sum_stake(&covering) <= threshold {
                return false;
            }
            match events.peek() {
                Some((next, ..)) => at = *next,
                None => return true,
            }
        }
    }

    type SigColSignature<SC> = <SC as SignatureCollection>::Signature;
    type SigColPubKey<SC> =
        <<SC as SignatureCollection>::Signature as common_spec::Signature>::PubKey;
    type SigColValidatorData<SC> = <SC as SignatureCollection>::ValidatorData;

    // A collection of signatures on a common message.
    //
    // Contains the information of the set of signers, assuming the
    // proper context of a validator set.
    pub trait SignatureCollection: Clone + Eq {
        type Signature: common_spec::Signature;

        // The validator context for this signature collection. It may
        // carry implementation-dependent data for optimized
        // performance.
        type ValidatorData: common_spec::ValidatorData<PubKey = SigColPubKey<Self>>;

        // The caller must ensure the indices come from the validator
        // data and are distinct, and all signatures are well-formed (see
        // Signature::is_well_formed).
        fn aggregate<'a>(
            sigs: impl IntoIterator<Item = (ValidatorIndex, &'a Self::Signature)>,
            validator_data: &Self::ValidatorData,
        ) -> Self
        where
            Self::Signature: 'a;

        // Returns the complete set of signers who contributed to this
        // signature collection. Depending on the implementation, it
        // may be possible to return signers even if the sigcol is
        // invalid.
        //
        // Returns None in case where signature collection is
        // malformed or inconsistent with the validator data.
        fn signers(&self, validator_data: &Self::ValidatorData) -> Option<ValidatorSet>;

        // invariant:
        //
        // aggregate(sigs).verify(data) == Some(_) iff all sigs are valid.
        //
        // A collection with range groups never verifies here.
        fn verify(&self, data: &[u8], validator_data: &Self::ValidatorData)
        -> Option<ValidatorSet>;

        // The mixed form: each signer signed either the certificate's own
        // data (None) or a slot range under the range domain of the vote.
        // Same caller guarantees as aggregate, and signatures over the
        // same range are by distinct signers of nothing else.
        fn aggregate_mixed<'a>(
            sigs: impl IntoIterator<Item = (ValidatorIndex, &'a Self::Signature, Option<SlotRange>)>,
            validator_data: &Self::ValidatorData,
        ) -> Self
        where
            Self::Signature: 'a;

        // The ranges signed, each with its signers, in canonical order.
        // Empty for a collection over its own data only.
        fn range_groups(&self) -> Vec<(SlotRange, ValidatorSet)>;

        // Verifies a collection that may hold range groups, as a per-slot
        // certificate of `slot`: every range must contain `slot` (D8) and
        // be signed under `range_domain`. With no range domain allowed, a
        // collection with range groups is rejected. Returns all signers.
        //
        // invariant: aggregate_mixed(sigs).verify_mixed(data, d, slot) ==
        // Some(_) iff all sigs are valid and every range contains slot.
        fn verify_mixed(
            &self,
            own_data: &[u8],
            range_domain: Option<RangeDomain>,
            slot: Slot,
            validator_data: &Self::ValidatorData,
        ) -> Option<ValidatorSet>;

        // Verifies a collection of range groups only, as a certificate of
        // many slots; the caller checks coverage (covers_with_quorum).
        fn verify_ranges(
            &self,
            range_domain: RangeDomain,
            validator_data: &Self::ValidatorData,
        ) -> Option<Vec<(SlotRange, ValidatorSet)>>;
    }

    pub trait VoteAggregation<'a, Stake>
    where
        Stake: common_spec::Stake,
        SigColValidatorData<Self::SignatureCollection>: common_spec::ValidatorData<Stake = Stake>,
    {
        type SignatureCollection: SignatureCollection;

        fn from_validator_data(
            validator_data: &'a SigColValidatorData<Self::SignatureCollection>,
        ) -> Self;

        // The caller must guarantee that:
        //
        // - all votes' indices come from the validator data and are
        //   distinct
        // - all signatures are well-formed
        // - summing all voter's stake does not overflow
        //
        // Returns None if no aggregation of valid combination of
        // votes reaches target_stake.
        //
        // Invariant:
        //
        // let mut vote_agg = Self::from_validator_data(validator_data);
        // if let Some(sigcol) = vote_agg.try_aggregate(data, votes, threshold) {
        //     // signers must be extractable regarding to the same validator data
        //     let signers = sigcol.signers(validator_data).unwrap();
        //
        //     // returned `sigcol` must be valid and consistent with its `signers`
        //     assert!(Some(signers) == sigcol.verify(data, validator_data));
        //
        //     // `signers` all cast one of `votes`
        //     assert!(signers.is_subset(&votes.map(|(index, _)| index).collect()));
        //
        //     // the selected `signers` have combined stake strictly greater than `threshold`
        //     assert!(validator_data.sum_stake(&signers) > threshold);
        // }
        fn try_aggregate<'v>(
            &mut self,
            data: &[u8],
            votes: impl IntoIterator<
                Item = (
                    ValidatorIndex,
                    &'v SigColSignature<Self::SignatureCollection>,
                ),
            >,
            target_stake: Stake,
        ) -> Option<Self::SignatureCollection>
        where
            SigColSignature<Self::SignatureCollection>: 'v;

        // As try_aggregate, for votes that each signed either `own_data`
        // (None) or a slot range under `range_domain`. A range vote is
        // excluded, as a bad signature is, when no range domain is given
        // or its range does not contain `slot`.
        //
        // Invariant: as try_aggregate, with
        // sigcol.verify_mixed(own_data, range_domain, slot, validator_data)
        // in place of sigcol.verify(data, validator_data).
        fn try_aggregate_mixed<'v>(
            &mut self,
            own_data: &[u8],
            range_domain: Option<RangeDomain>,
            slot: Slot,
            votes: impl IntoIterator<
                Item = (
                    ValidatorIndex,
                    &'v SigColSignature<Self::SignatureCollection>,
                    Option<SlotRange>,
                ),
            >,
            target_stake: Stake,
        ) -> Option<Self::SignatureCollection>
        where
            SigColSignature<Self::SignatureCollection>: 'v;
    }
}

pub mod proposal {
    use monad_mcp_common::{Lane, ProposalScope, Slot};

    // A commitment to a proposal's payload.
    pub trait MerkleRoot: Copy + Eq + std::hash::Hash + std::fmt::Debug {}

    // What consensus votes on: a commitment to the whole header, so one pid is one proposal.
    pub trait ProposalId: Copy + Eq + std::hash::Hash + std::fmt::Debug {}

    pub trait ProposalHeader: Clone + Eq + std::hash::Hash + std::fmt::Debug {
        type Root: MerkleRoot;
        type Pid: ProposalId;

        fn scope(&self) -> ProposalScope;
        fn root(&self) -> &Self::Root;
        fn pid(&self) -> Self::Pid;

        fn slot(&self) -> Slot {
            self.scope().slot
        }

        fn lane(&self) -> Lane {
            self.scope().lane
        }
    }

    // A header with the proposer's signature over it.
    pub trait SignedProposalHeader: ProposalHeader {
        type Sig;

        fn sig(&self) -> &Self::Sig;
    }
}

// Statically checks a full env against the spec
pub const fn assert_env<
    'a,
    NodeId,
    Stake,
    PubKey,
    KeyPair,
    Signature,
    ValidatorData,
    SignatureCollection,
    VoteAggregation,
    MerkleRoot,
    ProposalId,
    ProposalHeader,
    SignedProposalHeader,
>()
where
    NodeId: common_spec::NodeId,
    Stake: common_spec::Stake,
    PubKey: common_spec::PubKey,
    KeyPair: common_spec::KeyPair<PubKey = PubKey, Signature = Signature>,
    Signature: common_spec::Signature<PubKey = PubKey>,
    ValidatorData: common_spec::ValidatorData<NodeId = NodeId, PubKey = PubKey, Stake = Stake>,
    SignatureCollection:
        vote::SignatureCollection<Signature = Signature, ValidatorData = ValidatorData>,
    VoteAggregation: vote::VoteAggregation<'a, Stake, SignatureCollection = SignatureCollection>,
    MerkleRoot: proposal::MerkleRoot,
    ProposalId: proposal::ProposalId,
    ProposalHeader: proposal::ProposalHeader<Root = MerkleRoot, Pid = ProposalId>,
    SignedProposalHeader: proposal::SignedProposalHeader,
{
}
