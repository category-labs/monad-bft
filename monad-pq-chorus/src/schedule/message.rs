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

//! The messages of the fixed schedule outside the per-slot routing
//! (design §5):
//!
//! ```text
//! RangeVote      [1, [from, to], sig]   all-⊥ Vote for every slot in [from, to)
//! RangePathVote  [2, [from, to], sig]   all-fast-⊥ PathVote for every slot in [from, to)
//! RangeFinalized [3, [from, to]]        Finalized(empty) for every slot in [from, to)
//! Status         [4, cap]               retransmission hint, not trusted for safety
//! ```
//!
//! A range signature covers `PREFIX ‖ rlp([from, to, signer])` under a
//! domain of its own, so it is never a per-slot signature and a range of one
//! kind never passes for the other. `RangeFinalized` is unsigned like the
//! per-slot `Finalized` (authenticated channels, `pq-cadence.md` §6.1).

use std::{marker::PhantomData, ops::Range};

use alloy_rlp::{Decodable, Encodable, Header, encode_list, list_length};
use bytes::{BufMut, Bytes};
use monad_mcp_cadence::{
    spec::vote::{SigningDomain, assert_signing_prefix, signing_bytes_of},
    stub::CadenceMessage,
};

use crate::{
    message::PqSlotMessage,
    sig::{PqSignature, PqSigner, PqVerifier},
    types::{NodeId, Slot},
};

/// A non-empty half-open run of slots `[from, to)`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct SlotRange {
    from: Slot,
    to: Slot,
}

impl SlotRange {
    /// None for an empty range.
    pub fn new(from: Slot, to: Slot) -> Option<Self> {
        (from < to).then_some(Self { from, to })
    }

    pub fn from_range(range: Range<u64>) -> Option<Self> {
        let to = Slot::from_u64(range.end)?;
        Self::new(Slot(range.start), to)
    }

    pub fn from(&self) -> Slot {
        self.from
    }

    pub fn to(&self) -> Slot {
        self.to
    }

    pub fn as_range(&self) -> Range<u64> {
        self.from.get()..self.to.get()
    }

    pub fn contains(&self, slot: Slot) -> bool {
        self.from <= slot && slot < self.to
    }

    pub fn len(&self) -> u64 {
        self.to.get() - self.from.get()
    }

    pub fn is_empty(&self) -> bool {
        false
    }
}

impl Encodable for SlotRange {
    fn encode(&self, out: &mut dyn BufMut) {
        let fields: [&dyn Encodable; 2] = [&self.from, &self.to];
        encode_list::<_, dyn Encodable>(&fields, out);
    }

    fn length(&self) -> usize {
        let fields: [&dyn Encodable; 2] = [&self.from, &self.to];
        list_length::<_, dyn Encodable>(&fields)
    }
}

impl Decodable for SlotRange {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let from = Slot::decode(&mut payload)?;
        // `to` is exclusive: it may be one past the last meaningful slot
        let to = Slot(u64::decode(&mut payload)?);
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Self::new(from, to).ok_or(alloy_rlp::Error::Custom("empty slot range"))
    }
}

/// The kind of a signed range: its domain.
pub trait RangeKind: Clone + PartialEq + Eq + std::fmt::Debug {
    type Domain: SigningDomain;
}

pub struct RangeVoteDomain;
const _: () = assert_signing_prefix::<RangeVoteDomain>();

impl SigningDomain for RangeVoteDomain {
    const PREFIX: &'static [u8] = b"\x1emonad/pq-cadence/range-vote/1\n";
}

pub struct RangePathVoteDomain;
const _: () = assert_signing_prefix::<RangePathVoteDomain>();

impl SigningDomain for RangePathVoteDomain {
    const PREFIX: &'static [u8] = b"\x23monad/pq-cadence/range-path-vote/1\n";
}

/// The all-⊥ votes of a range.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct VoteKind;

/// The all-fast-⊥ path votes of a range.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct PathVoteKind;

impl RangeKind for VoteKind {
    type Domain = RangeVoteDomain;
}

impl RangeKind for PathVoteKind {
    type Domain = RangePathVoteDomain;
}

/// A range under its signer's signature.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct SignedRange<K> {
    pub range: SlotRange,
    pub sig: PqSignature,
    kind: PhantomData<K>,
}

pub type RangeVote = SignedRange<VoteKind>;
pub type RangePathVote = SignedRange<PathVoteKind>;

impl<K: RangeKind> SignedRange<K> {
    pub fn signing_bytes(range: SlotRange, signer: NodeId) -> Bytes {
        signing_bytes_of::<K::Domain>(&[&range.from, &range.to, &signer])
    }

    pub fn sign(range: SlotRange, signer: NodeId, key: &dyn PqSigner) -> Self {
        let sig = key.sign(&Self::signing_bytes(range, signer));
        Self::from_parts(range, sig)
    }

    pub fn from_parts(range: SlotRange, sig: PqSignature) -> Self {
        Self {
            range,
            sig,
            kind: PhantomData,
        }
    }

    pub fn verify(&self, signer: NodeId, verifier: &dyn PqVerifier) -> bool {
        self.sig.0.len() <= verifier.max_sig_len()
            && verifier.verify(signer, &Self::signing_bytes(self.range, signer), &self.sig)
    }
}

impl<K> Encodable for SignedRange<K> {
    fn encode(&self, out: &mut dyn BufMut) {
        let fields: [&dyn Encodable; 2] = [&self.range, &self.sig];
        encode_list::<_, dyn Encodable>(&fields, out);
    }

    fn length(&self) -> usize {
        let fields: [&dyn Encodable; 2] = [&self.range, &self.sig];
        list_length::<_, dyn Encodable>(&fields)
    }
}

impl<K> Decodable for SignedRange<K> {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let range = SlotRange::decode(&mut payload)?;
        let sig = PqSignature::decode(&mut payload)?;
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(Self {
            range,
            sig,
            kind: PhantomData,
        })
    }
}

/// A message of the schedule layer.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum ScheduleMessage {
    RangeVote(RangeVote),
    RangePathVote(RangePathVote),
    RangeFinalized(SlotRange),
    /// The sender has halted every slot below `cap`.
    Status {
        cap: Slot,
    },
}

/// What the fixed-schedule runtime sends and receives: per-slot messages
/// under tag 1, schedule messages under tag 2, the framing of the classic
/// runtime.
pub type FixedScheduleWire = CadenceMessage<PqSlotMessage, ScheduleMessage>;

const RANGE_VOTE_TAG: u8 = 1;
const RANGE_PATH_VOTE_TAG: u8 = 2;
const RANGE_FINALIZED_TAG: u8 = 3;
const STATUS_TAG: u8 = 4;

impl ScheduleMessage {
    fn with_fields<R>(&self, f: impl FnOnce(&[&dyn Encodable]) -> R) -> R {
        match self {
            Self::RangeVote(range) => f(&[&RANGE_VOTE_TAG, range]),
            Self::RangePathVote(range) => f(&[&RANGE_PATH_VOTE_TAG, range]),
            Self::RangeFinalized(range) => f(&[&RANGE_FINALIZED_TAG, range]),
            Self::Status { cap } => f(&[&STATUS_TAG, cap]),
        }
    }
}

impl Encodable for ScheduleMessage {
    fn encode(&self, out: &mut dyn BufMut) {
        self.with_fields(|fields| encode_list::<_, dyn Encodable>(fields, out))
    }

    fn length(&self) -> usize {
        self.with_fields(|fields| list_length::<_, dyn Encodable>(fields))
    }
}

impl Decodable for ScheduleMessage {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let result = match u8::decode(&mut payload)? {
            RANGE_VOTE_TAG => Self::RangeVote(Decodable::decode(&mut payload)?),
            RANGE_PATH_VOTE_TAG => Self::RangePathVote(Decodable::decode(&mut payload)?),
            RANGE_FINALIZED_TAG => Self::RangeFinalized(Decodable::decode(&mut payload)?),
            STATUS_TAG => Self::Status {
                cap: Slot(u64::decode(&mut payload)?),
            },
            _ => return Err(alloy_rlp::Error::Custom("unknown ScheduleMessage tag")),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        message::{PqMessage, VoteBody},
        sig::{MlDsa44Signer, MlDsa44Verifier, PathVoteDomain, Signed, StubPq, VoteDomain},
        types::{Entry, ProposalMap},
    };

    fn range(from: u64, to: u64) -> SlotRange {
        SlotRange::new(Slot(from), Slot(to)).unwrap()
    }

    // the signature meter names the ranges' signatures by their own domains
    #[test]
    fn metered_under_their_own_domains() {
        let me = NodeId::dummy(1);
        let vote = RangeVote::signing_bytes(range(3, 9), me);
        let path_vote = RangePathVote::signing_bytes(range(3, 9), me);
        assert_eq!(crate::sig::meter::domain_of(&vote), "range-vote");
        assert_eq!(crate::sig::meter::domain_of(&path_vote), "range-path-vote");
    }

    fn roundtrip<T: Encodable + Decodable + PartialEq + std::fmt::Debug>(value: &T) {
        let bytes = alloy_rlp::encode(value);
        assert_eq!(bytes.len(), value.length());
        assert_eq!(&alloy_rlp::decode_exact::<T>(&bytes).unwrap(), value);
    }

    #[test]
    fn empty_ranges_do_not_exist() {
        assert!(SlotRange::new(Slot(3), Slot(3)).is_none());
        assert!(SlotRange::new(Slot(4), Slot(3)).is_none());
        let bytes = alloy_rlp::encode(vec![3u64, 3u64]);
        assert!(alloy_rlp::decode_exact::<SlotRange>(&bytes).is_err());
        assert_eq!(range(3, 5).len(), 2);
        assert!(range(3, 5).contains(Slot(4)) && !range(3, 5).contains(Slot(5)));
    }

    #[test]
    fn every_message_roundtrips() {
        let me = NodeId::dummy(2);
        let key = StubPq::default().signer(me);
        let messages = [
            ScheduleMessage::RangeVote(RangeVote::sign(range(0, 1), me, &key)),
            ScheduleMessage::RangePathVote(RangePathVote::sign(range(7, 900), me, &key)),
            ScheduleMessage::RangeFinalized(range(5, u64::MAX)),
            ScheduleMessage::Status { cap: Slot(12) },
        ];
        for message in &messages {
            roundtrip(message);
            roundtrip(&FixedScheduleWire::Conductor(message.clone()));
        }
        assert!(alloy_rlp::decode_exact::<ScheduleMessage>(&[0xc2, 9, 0x80][..]).is_err());
    }

    #[test]
    fn range_signatures_bind_kind_range_and_signer() {
        let scheme = StubPq::default();
        let me = NodeId::dummy(1);
        let vote = RangeVote::sign(range(3, 9), me, &scheme.signer(me));
        assert!(vote.verify(me, &scheme));
        assert!(!vote.verify(NodeId::dummy(2), &scheme));
        let mut other = vote.clone();
        other.range = range(3, 10);
        assert!(!other.verify(me, &scheme));
        // the same signature does not pass as a path vote range
        let path = RangePathVote::from_parts(vote.range, vote.sig);
        assert!(!path.verify(me, &scheme));
    }

    #[test]
    fn range_domains_differ_from_the_per_slot_domains() {
        let prefixes = [
            RangeVoteDomain::PREFIX,
            RangePathVoteDomain::PREFIX,
            VoteDomain::PREFIX,
            PathVoteDomain::PREFIX,
        ];
        for (i, a) in prefixes.iter().enumerate() {
            for b in &prefixes[i + 1..] {
                assert_ne!(a, b);
            }
        }
        // a one-slot range is not the per-slot all-⊥ vote's signing input
        let me = NodeId::dummy(1);
        let per_slot = Signed::signing_bytes(
            Slot(3),
            me,
            &VoteBody {
                entries: ProposalMap::new(1, |_| Entry::Bot),
            },
        );
        assert_ne!(RangeVote::signing_bytes(range(3, 4), me), per_slot);
        let _ = PqMessage::Finalized(ProposalMap::new(1, |_| Entry::Bot));
    }

    #[test]
    fn ml_dsa_signs_and_verifies_ranges() {
        let ids: Vec<NodeId> = (0..2).map(NodeId::dummy).collect();
        let verifier = MlDsa44Verifier::dev(ids.iter().copied());
        let signer = MlDsa44Signer::dev(ids[0]);
        let vote = RangeVote::sign(range(10, 20), ids[0], &signer);
        assert!(vote.verify(ids[0], &verifier));
        assert!(!vote.verify(ids[1], &verifier));
        let path = RangePathVote::sign(range(10, 20), ids[0], &signer);
        assert!(path.verify(ids[0], &verifier));
        assert!(!RangePathVote::from_parts(vote.range, vote.sig).verify(ids[0], &verifier));
    }
}
