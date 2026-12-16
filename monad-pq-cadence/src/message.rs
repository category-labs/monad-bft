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

//! The Cadence wire message: Quantum Chorus (Alg. 1) and its fallback, per slot,
//! and the range forms of the messages of the empty outcome.
//! deviation(F-no-conductor-msg): the conductor sends nothing of its own.
//! The schedule is fixed, so no deadline is agreed, and the cap comes from
//! Chain Sync. A range message is an encoding of per-slot messages of
//! Alg. 1, one for every slot it covers, and decides nothing by itself.
//! deviation(F-range-scope): `SlotScoped::slot` of a range is its last
//! slot, under which Network files and repeats it; the trait asks the slots
//! of a message to agree.

use std::ops::Range;

use alloy_rlp::{Decodable, Encodable, Header};
use bytes::{BufMut, Bytes};
use monad_mcp_cadence::spec::vote::{SigningDomain, assert_signing_prefix, signing_bytes_of};
use monad_mcp_common::{
    Lane, SlotScoped,
    spec::vote::{KeyPair as _, Signature as _},
    stub::{KeyPair, PubKey, Signature},
};
use monad_pq_api::{Entry, Lanes, Metablock, Slot, network::RepeatKey};
use monad_pq_coda::{Choice, CodaMessage};

// A second-round entry (paper Step 3): a fast entry claims a 2f+1 quorum of
// matching deadline entries; a fallback entry is everything else. Excluded
// is ⊥.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum PathEntry {
    Fast(Entry),
    Fallback(Entry),
}

impl PathEntry {
    pub fn value(&self) -> Entry {
        match self {
            Self::Fast(value) | Self::Fallback(value) => *value,
        }
    }

    pub fn is_fast(&self) -> bool {
        matches!(self, Self::Fast(_))
    }
}

// The fallback decides an entry, or EMPTY, which finalizes as ⊥.
pub type SlotCodaMessage = CodaMessage<Choice<Entry>>;

// a message of the Coda instance of one lane
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct LaneMessage {
    pub lane: Lane,
    pub message: SlotCodaMessage,
}

// A run of consecutive slots `[from, to)`, never empty.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct SlotRange {
    from: u64,
    to: u64,
}

impl SlotRange {
    pub fn new(range: Range<u64>) -> Option<Self> {
        (range.start < range.end).then_some(Self {
            from: range.start,
            to: range.end,
        })
    }

    pub fn as_range(&self) -> Range<u64> {
        self.from..self.to
    }

    pub fn first(&self) -> Slot {
        Slot(self.from)
    }

    pub fn last(&self) -> Slot {
        Slot(self.to - 1)
    }
}

// The kinds of message that travel as ranges.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum RangeKind {
    Vote,
    PathVote,
    Finalized,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum CadenceWireMsg {
    // deadline vote (Step 2); one signature over the whole vector, no chunks
    Vote {
        slot: Slot,
        entries: Metablock,
        sig: Signature,
    },
    // path vote (Step 3); one signature over the whole vector
    PathVote {
        slot: Slot,
        entries: Lanes<PathEntry>,
        sig: Signature,
    },
    // halting gadget; the sender is authenticated by the transport
    Finalized {
        slot: Slot,
        metablock: Metablock,
    },
    // what one step of the sender produced, over all lanes
    Coda {
        slot: Slot,
        messages: Vec<LaneMessage>,
    },
    // the deadline vote with every entry ⊥, for every slot of the range
    RangeVote {
        range: SlotRange,
        sig: Signature,
    },
    // the path vote with every entry fast ⊥, for every slot of the range
    RangePathVote {
        range: SlotRange,
        sig: Signature,
    },
    // Finalized of the empty metablock, for every slot of the range;
    // unsigned as the per-slot form
    RangeFinalized {
        range: SlotRange,
    },
}

impl SlotScoped for CadenceWireMsg {
    fn slot(&self) -> Slot {
        match self {
            Self::Vote { slot, .. }
            | Self::PathVote { slot, .. }
            | Self::Finalized { slot, .. }
            | Self::Coda { slot, .. } => *slot,
            Self::RangeVote { range, .. }
            | Self::RangePathVote { range, .. }
            | Self::RangeFinalized { range } => range.last(),
        }
    }
}

impl CadenceWireMsg {
    pub fn range(&self) -> Option<(RangeKind, SlotRange)> {
        match self {
            Self::RangeVote { range, .. } => Some((RangeKind::Vote, *range)),
            Self::RangePathVote { range, .. } => Some((RangeKind::PathVote, *range)),
            Self::RangeFinalized { range } => Some((RangeKind::Finalized, *range)),
            _ => None,
        }
    }
}

// A range of a sender that starts where an earlier one of the same kind
// did contains it (own runs only grow), so the later one replaces the
// earlier in the repeater. A range is filed under its last slot
// (F-range-scope), so the repeater also sees that it contains an earlier
// range of the kind that starts later and ends no later, which a run that
// grew at its start or a merge of two runs leaves behind.
impl monad_pq_api::network::Superseding for CadenceWireMsg {
    fn repeat_key(&self) -> Option<RepeatKey> {
        let (kind, range) = self.range()?;
        Some(RepeatKey {
            kind: kind as u8,
            from: range.first(),
        })
    }
}

struct VoteDomain;

impl SigningDomain for VoteDomain {
    const PREFIX: &'static [u8] = b"\x0dpq-chorus-v1\n";
}

struct PathVoteDomain;

impl SigningDomain for PathVoteDomain {
    const PREFIX: &'static [u8] = b"\x0dpq-chorus-p1\n";
}

// the range forms sign under domains of their own: a range of one slot
// does not verify as that slot's vote, nor the reverse
struct RangeVoteDomain;

impl SigningDomain for RangeVoteDomain {
    const PREFIX: &'static [u8] = b"\x0epq-chorus-rv1\n";
}

struct RangePathVoteDomain;

impl SigningDomain for RangePathVoteDomain {
    const PREFIX: &'static [u8] = b"\x0epq-chorus-rp1\n";
}

const _: () = assert_signing_prefix::<VoteDomain>();
const _: () = assert_signing_prefix::<PathVoteDomain>();
const _: () = assert_signing_prefix::<RangeVoteDomain>();
const _: () = assert_signing_prefix::<RangePathVoteDomain>();

fn range_signing_bytes<D: SigningDomain>(range: &SlotRange) -> Bytes {
    signing_bytes_of::<D>(&[&range.from, &range.to])
}

fn vote_signing_bytes(slot: Slot, entries: &Metablock) -> Bytes {
    signing_bytes_of::<VoteDomain>(&[&slot, entries])
}

fn path_vote_signing_bytes(slot: Slot, entries: &Lanes<PathEntry>) -> Bytes {
    signing_bytes_of::<PathVoteDomain>(&[&slot, entries])
}

impl CadenceWireMsg {
    pub fn signed_vote(slot: Slot, entries: Metablock, key: &KeyPair) -> Self {
        let sig = key.sign(&vote_signing_bytes(slot, &entries));
        Self::Vote { slot, entries, sig }
    }

    pub fn signed_path_vote(slot: Slot, entries: Lanes<PathEntry>, key: &KeyPair) -> Self {
        let sig = key.sign(&path_vote_signing_bytes(slot, &entries));
        Self::PathVote { slot, entries, sig }
    }

    pub fn signed_range_vote(range: SlotRange, key: &KeyPair) -> Self {
        let sig = key.sign(&range_signing_bytes::<RangeVoteDomain>(&range));
        Self::RangeVote { range, sig }
    }

    pub fn signed_range_path_vote(range: SlotRange, key: &KeyPair) -> Self {
        let sig = key.sign(&range_signing_bytes::<RangePathVoteDomain>(&range));
        Self::RangePathVote { range, sig }
    }

    // Finalized and Coda carry no signature; the transport authenticates them
    pub fn signature_valid(&self, key: &PubKey) -> bool {
        match self {
            Self::Vote { slot, entries, sig } => {
                sig.verify(&vote_signing_bytes(*slot, entries), key)
            }
            Self::PathVote { slot, entries, sig } => {
                sig.verify(&path_vote_signing_bytes(*slot, entries), key)
            }
            Self::RangeVote { range, sig } => {
                sig.verify(&range_signing_bytes::<RangeVoteDomain>(range), key)
            }
            Self::RangePathVote { range, sig } => {
                sig.verify(&range_signing_bytes::<RangePathVoteDomain>(range), key)
            }
            Self::Finalized { .. } | Self::Coda { .. } | Self::RangeFinalized { .. } => true,
        }
    }
}

pub(crate) fn encode_fields(fields: &[&dyn Encodable], out: &mut dyn BufMut) {
    alloy_rlp::encode_list::<_, dyn Encodable>(fields, out);
}

pub(crate) fn fields_length(fields: &[&dyn Encodable]) -> usize {
    alloy_rlp::list_length::<_, dyn Encodable>(fields)
}

const PATH_FAST: u8 = 0;
const PATH_FALLBACK: u8 = 1;

impl Encodable for PathEntry {
    fn encode(&self, out: &mut dyn BufMut) {
        let (tag, value) = self.parts();
        encode_fields(&[&tag, &value], out);
    }

    fn length(&self) -> usize {
        let (tag, value) = self.parts();
        fields_length(&[&tag, &value])
    }
}

impl PathEntry {
    fn parts(&self) -> (u8, Entry) {
        match self {
            Self::Fast(value) => (PATH_FAST, *value),
            Self::Fallback(value) => (PATH_FALLBACK, *value),
        }
    }
}

impl Decodable for PathEntry {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let tag = u8::decode(&mut payload)?;
        let value = Entry::decode(&mut payload)?;
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        match tag {
            PATH_FAST => Ok(Self::Fast(value)),
            PATH_FALLBACK => Ok(Self::Fallback(value)),
            _ => Err(alloy_rlp::Error::Custom("unknown path entry tag")),
        }
    }
}

impl Encodable for LaneMessage {
    fn encode(&self, out: &mut dyn BufMut) {
        encode_fields(&[&self.lane, &self.message], out);
    }

    fn length(&self) -> usize {
        fields_length(&[&self.lane, &self.message])
    }
}

impl Decodable for LaneMessage {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let message = Self {
            lane: Lane::decode(&mut payload)?,
            message: CodaMessage::decode(&mut payload)?,
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(message)
    }
}

const TAG_VOTE: u8 = 1;
const TAG_PATH_VOTE: u8 = 2;
const TAG_FINALIZED: u8 = 3;
const TAG_CODA: u8 = 4;
// a range encodes as [tag, from, to, ..], `to` exclusive
const TAG_RANGE_VOTE: u8 = 5;
const TAG_RANGE_PATH_VOTE: u8 = 6;
const TAG_RANGE_FINALIZED: u8 = 7;

impl CadenceWireMsg {
    fn with_fields<R>(&self, f: impl FnOnce(&[&dyn Encodable]) -> R) -> R {
        match self {
            Self::Vote { slot, entries, sig } => f(&[&TAG_VOTE, slot, entries, sig]),
            Self::PathVote { slot, entries, sig } => f(&[&TAG_PATH_VOTE, slot, entries, sig]),
            Self::Finalized { slot, metablock } => f(&[&TAG_FINALIZED, slot, metablock]),
            Self::Coda { slot, messages } => f(&[&TAG_CODA, slot, messages]),
            Self::RangeVote { range, sig } => f(&[&TAG_RANGE_VOTE, &range.from, &range.to, sig]),
            Self::RangePathVote { range, sig } => {
                f(&[&TAG_RANGE_PATH_VOTE, &range.from, &range.to, sig])
            }
            Self::RangeFinalized { range } => f(&[&TAG_RANGE_FINALIZED, &range.from, &range.to]),
        }
    }
}

impl Encodable for CadenceWireMsg {
    fn encode(&self, out: &mut dyn BufMut) {
        self.with_fields(|fields| encode_fields(fields, out));
    }

    fn length(&self) -> usize {
        self.with_fields(|fields| fields_length(fields))
    }
}

impl Decodable for CadenceWireMsg {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let tag = u8::decode(&mut payload)?;
        let slot = Slot::decode(&mut payload)?;
        let range = |payload: &mut &[u8]| {
            let to = u64::decode(payload)?;
            SlotRange::new(slot.get()..to).ok_or(alloy_rlp::Error::Custom("empty slot range"))
        };
        let message = match tag {
            TAG_VOTE => Self::Vote {
                slot,
                entries: Metablock::decode(&mut payload)?,
                sig: Signature::decode(&mut payload)?,
            },
            TAG_PATH_VOTE => Self::PathVote {
                slot,
                entries: Lanes::decode(&mut payload)?,
                sig: Signature::decode(&mut payload)?,
            },
            TAG_FINALIZED => Self::Finalized {
                slot,
                metablock: Metablock::decode(&mut payload)?,
            },
            TAG_CODA => Self::Coda {
                slot,
                messages: Vec::decode(&mut payload)?,
            },
            TAG_RANGE_VOTE => Self::RangeVote {
                range: range(&mut payload)?,
                sig: Signature::decode(&mut payload)?,
            },
            TAG_RANGE_PATH_VOTE => Self::RangePathVote {
                range: range(&mut payload)?,
                sig: Signature::decode(&mut payload)?,
            },
            TAG_RANGE_FINALIZED => Self::RangeFinalized {
                range: range(&mut payload)?,
            },
            _ => return Err(alloy_rlp::Error::Custom("unknown cadence message tag")),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(message)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use monad_pq_coda::Step;
    use monad_pq_test_util::pid;

    use super::*;

    pub(crate) fn assert_roundtrip<T>(value: &T) -> usize
    where
        T: Encodable + Decodable + std::fmt::Debug + PartialEq,
    {
        let encoded = alloy_rlp::encode(value);
        assert_eq!(value.length(), encoded.len());
        let decoded: T = alloy_rlp::decode_exact(&encoded).unwrap();
        assert_eq!(&decoded, value);
        for end in 0..encoded.len() {
            assert!(
                alloy_rlp::decode_exact::<T>(&encoded[..end]).is_err(),
                "accepted truncated input at {end}"
            );
        }
        let mut trailing = encoded.clone();
        trailing.push(0x42);
        assert!(alloy_rlp::decode_exact::<T>(&trailing).is_err());
        encoded.len()
    }

    fn lanes<T>(values: Vec<T>) -> Lanes<T> {
        Lanes::from_vec(values).unwrap()
    }

    pub(crate) fn included(byte: u8) -> Entry {
        Entry::Included(pid(byte))
    }

    // the widest metablock Lanes allows (MAX_PROPOSER_SET_SIZE)
    fn full_entries() -> Metablock {
        lanes((0..5).map(included).collect())
    }

    fn concrete_messages() -> Vec<CadenceWireMsg> {
        let key = KeyPair::dummy(3);
        let slot = Slot(17);
        let mixed = lanes(vec![included(1), Entry::Excluded, included(2)]);
        let path = lanes(vec![
            PathEntry::Fast(included(1)),
            PathEntry::Fast(Entry::Excluded),
            PathEntry::Fallback(included(2)),
            PathEntry::Fallback(Entry::Excluded),
            PathEntry::Fast(included(9)),
        ]);
        // every lane starts its instance in the same step
        let mut coda: Vec<LaneMessage> = full_entries()
            .indexed_iter()
            .map(|(lane, entry)| LaneMessage {
                lane,
                message: CodaMessage {
                    step: Step::Vote1,
                    view: 3,
                    value: Choice::Value(*entry),
                },
            })
            .collect();
        coda[1].message.value = Choice::Empty;
        coda[2].message.value = Choice::Value(Entry::Excluded);
        vec![
            CadenceWireMsg::signed_vote(slot, mixed.clone(), &key),
            CadenceWireMsg::signed_vote(slot, full_entries(), &key),
            CadenceWireMsg::signed_path_vote(slot, path, &key),
            CadenceWireMsg::Finalized {
                slot,
                metablock: full_entries(),
            },
            CadenceWireMsg::Finalized {
                slot,
                metablock: mixed,
            },
            CadenceWireMsg::Coda {
                slot,
                messages: coda,
            },
            CadenceWireMsg::signed_range_vote(range(17..18), &key),
            CadenceWireMsg::signed_range_vote(range(0..u64::MAX), &key),
            CadenceWireMsg::signed_range_path_vote(range(3..40_000), &key),
            CadenceWireMsg::RangeFinalized { range: range(5..9) },
        ]
    }

    #[test]
    fn messages_round_trip_and_fit_a_datagram() {
        for message in concrete_messages() {
            let len = assert_roundtrip(&message);
            assert!(len < 1400, "{message:?} encodes to {len} bytes");
        }
    }

    #[test]
    fn path_entries_round_trip() {
        for entry in [
            PathEntry::Fast(Entry::Excluded),
            PathEntry::Fast(included(7)),
            PathEntry::Fallback(Entry::Excluded),
            PathEntry::Fallback(included(8)),
        ] {
            assert_roundtrip(&entry);
        }
    }

    #[test]
    fn a_signature_binds_slot_kind_and_entries() {
        let key = KeyPair::dummy(1);
        let pubkey = key.pubkey();
        let entries = lanes(vec![included(1), Entry::Excluded]);
        let vote = CadenceWireMsg::signed_vote(Slot(1), entries.clone(), &key);
        assert!(vote.signature_valid(&pubkey));
        assert!(!vote.signature_valid(&KeyPair::dummy(2).pubkey()));

        let CadenceWireMsg::Vote { sig, .. } = vote else {
            unreachable!()
        };
        let other_slot = CadenceWireMsg::Vote {
            slot: Slot(2),
            entries,
            sig: sig.clone(),
        };
        assert!(!other_slot.signature_valid(&pubkey));
        let other_entries = CadenceWireMsg::Vote {
            slot: Slot(1),
            entries: lanes(vec![Entry::Excluded; 2]),
            sig: sig.clone(),
        };
        assert!(!other_entries.signature_valid(&pubkey));
        // a vote signature does not verify as a path vote
        let as_path = CadenceWireMsg::PathVote {
            slot: Slot(1),
            entries: lanes(vec![
                PathEntry::Fast(included(1)),
                PathEntry::Fast(Entry::Excluded),
            ]),
            sig,
        };
        assert!(!as_path.signature_valid(&pubkey));
    }

    fn range(slots: Range<u64>) -> SlotRange {
        SlotRange::new(slots).unwrap()
    }

    #[test]
    fn an_empty_range_neither_exists_nor_decodes() {
        assert!(SlotRange::new(4..4).is_none());
        let reversed = Range { start: 5, end: 4 };
        assert!(SlotRange::new(reversed).is_none());
        let finalized = CadenceWireMsg::RangeFinalized { range: range(4..5) };
        assert_eq!(finalized.slot(), Slot(4));
        let mut tampered = alloy_rlp::encode(&finalized);
        // [list header, tag, from, to]
        assert_eq!(tampered[3], 5);
        tampered[3] = 4;
        assert!(alloy_rlp::decode_exact::<CadenceWireMsg>(&tampered).is_err());
    }

    #[test]
    fn a_range_signature_binds_kind_and_range() {
        let key = KeyPair::dummy(1);
        let pubkey = key.pubkey();
        let vote = CadenceWireMsg::signed_range_vote(range(3..9), &key);
        assert!(vote.signature_valid(&pubkey));
        assert!(!vote.signature_valid(&KeyPair::dummy(2).pubkey()));
        let CadenceWireMsg::RangeVote { sig, .. } = vote else {
            unreachable!()
        };
        for other in [3..10, 2..9, 4..9] {
            let other = CadenceWireMsg::RangeVote {
                range: range(other),
                sig: sig.clone(),
            };
            assert!(!other.signature_valid(&pubkey));
        }
        let as_path = CadenceWireMsg::RangePathVote {
            range: range(3..9),
            sig,
        };
        assert!(!as_path.signature_valid(&pubkey));

        // a range of one slot is not that slot's all-⊥ vote, nor the reverse
        let one = CadenceWireMsg::signed_range_vote(range(3..4), &key);
        let CadenceWireMsg::RangeVote { sig: range_sig, .. } = one else {
            unreachable!()
        };
        let empty = lanes(vec![Entry::Excluded; 2]);
        let as_slot = CadenceWireMsg::Vote {
            slot: Slot(3),
            entries: empty.clone(),
            sig: range_sig,
        };
        assert!(!as_slot.signature_valid(&pubkey));
        let CadenceWireMsg::Vote { sig: slot_sig, .. } =
            CadenceWireMsg::signed_vote(Slot(3), empty, &key)
        else {
            unreachable!()
        };
        let as_range = CadenceWireMsg::RangeVote {
            range: range(3..4),
            sig: slot_sig,
        };
        assert!(!as_range.signature_valid(&pubkey));
    }

    #[test]
    fn a_range_is_filed_under_its_last_slot_and_keyed_by_its_start() {
        use monad_pq_api::network::Superseding as _;
        let key = KeyPair::dummy(1);
        let short = CadenceWireMsg::signed_range_vote(range(3..9), &key);
        let grown = CadenceWireMsg::signed_range_vote(range(3..12), &key);
        assert_eq!((short.slot(), grown.slot()), (Slot(8), Slot(11)));
        assert_eq!(short.repeat_key(), grown.repeat_key());
        assert!(short.repeat_key().is_some());
        let path = CadenceWireMsg::signed_range_path_vote(range(3..9), &key);
        assert_ne!(short.repeat_key(), path.repeat_key());
        let slot = CadenceWireMsg::Finalized {
            slot: Slot(3),
            metablock: lanes(vec![Entry::Excluded]),
        };
        assert_eq!(slot.repeat_key(), None);
    }

    #[test]
    fn an_unknown_tag_does_not_decode() {
        let mut tampered = alloy_rlp::encode(CadenceWireMsg::Finalized {
            slot: Slot(1),
            metablock: lanes(vec![Entry::Excluded]),
        });
        // [list header, tag, ...]
        tampered[1] = 9;
        assert!(alloy_rlp::decode_exact::<CadenceWireMsg>(&tampered).is_err());
    }
}
