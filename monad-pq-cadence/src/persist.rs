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

//! What Cadence writes to its store. deviation(F-persist-key): the page's
//! default key is `Slot`; the conductor's agreed cap needs a key of its own
//! that `Forget { below: Slot(cap) }` never drops, so it sorts last. The same
//! value holds what the validator sent without a slot record: its ranges of
//! messages with every entry ⊥ and what it decided in declined slots. A
//! restarted validator must neither vote again in a slot it declined nor
//! send a range that lacks a slot it sent before; the two are written as one
//! value, so they never disagree.
//! deviation(P-persist-received): received messages are not persisted (Alg. 1
//! persists them); peers' repeats, alive until CapAgreed, deliver them again.

use alloy_rlp::{Decodable, EMPTY_LIST_CODE, Encodable, Header};
use bytes::BufMut;
use monad_pq_api::{CommitPath, Entry, Lanes, Metablock, Slot};
use monad_pq_coda::{Choice, CodaPersist};

use super::{
    book::OwnRanges,
    interval::IntervalSet,
    message::{PathEntry, encode_fields, fields_length},
};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum PersistKey {
    Slot(Slot),
    Conductor,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum PersistValue {
    Slot(SlotPersist),
    Conductor(ConductorPersist),
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ConductorPersist {
    pub agreed_cap: Slot,
    pub own: OwnRanges,
}

impl Default for ConductorPersist {
    fn default() -> Self {
        Self {
            agreed_cap: Slot::FIRST,
            own: OwnRanges::default(),
        }
    }
}

// the runs of a set, as the flat list of their bounds
struct Runs<'a>(&'a IntervalSet);

impl Runs<'_> {
    fn bounds(&self) -> Vec<u64> {
        self.0.iter().flat_map(|run| [run.start, run.end]).collect()
    }
}

impl Encodable for Runs<'_> {
    fn encode(&self, out: &mut dyn BufMut) {
        self.bounds().encode(out)
    }

    fn length(&self) -> usize {
        self.bounds().length()
    }
}

// rejects what `Runs` does not write: an empty, overlapping, touching or
// unordered run
fn decode_runs(buf: &mut &[u8]) -> alloy_rlp::Result<IntervalSet> {
    let bounds = Vec::<u64>::decode(buf)?;
    let mut set = IntervalSet::new();
    let mut floor = None;
    for run in bounds.chunks(2) {
        let &[start, end] = run else {
            return Err(alloy_rlp::Error::Custom("odd run bounds"));
        };
        if start >= end || floor.is_some_and(|floor| start <= floor) {
            return Err(alloy_rlp::Error::Custom("runs out of order"));
        }
        floor = Some(end);
        set.insert(start..end);
    }
    Ok(set)
}

impl ConductorPersist {
    fn with_fields<R>(&self, f: impl FnOnce(&[&dyn Encodable]) -> R) -> R {
        let own = &self.own;
        f(&[
            &KEY_CONDUCTOR,
            &self.agreed_cap,
            &Runs(&own.votes),
            &Runs(&own.path_votes),
            &Runs(&own.finalized),
            &Runs(&own.fast),
            &Runs(&own.halted),
        ])
    }

    fn decode_fields(payload: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let agreed_cap = Slot::decode(payload)?;
        // The form of a store written before the own ranges existed: the
        // agreed cap alone. Its own sets are empty, which is safe: such a
        // store holds a slot record for every own message (nothing was
        // sent in a range), so a restart casts no second message in a slot
        // it voted in, and the slots without a record sent nothing.
        if payload.is_empty() {
            return Ok(Self {
                agreed_cap,
                own: OwnRanges::default(),
            });
        }
        Ok(Self {
            agreed_cap,
            own: OwnRanges {
                votes: decode_runs(payload)?,
                path_votes: decode_runs(payload)?,
                finalized: decode_runs(payload)?,
                fast: decode_runs(payload)?,
                halted: decode_runs(payload)?,
            },
        })
    }
}

// One slot's record, rewritten whole on every change, so a handler's effects
// are persisted atomically. Holds the exact messages this validator sent.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct SlotPersist {
    pub vote: Option<Metablock>,
    pub path_vote: Option<Lanes<PathEntry>>,
    // the metablock input to Coda (Step 5)
    pub adopted: Option<Metablock>,
    // finalized (and Finalized broadcast) with this metablock and path
    pub finalized: Option<(Metablock, CommitPath)>,
    pub halted: bool,
    // one instance per lane
    pub coda: Option<Lanes<CodaPersist<Choice<Entry>>>>,
}

fn encode_opt(value: Option<&dyn Encodable>, out: &mut dyn BufMut) {
    match value {
        Some(value) => value.encode(out),
        None => out.put_u8(EMPTY_LIST_CODE),
    }
}

fn opt_length(value: Option<&dyn Encodable>) -> usize {
    value.map_or(1, |value| value.length())
}

// None is the empty list, which no persisted value encodes to
fn decode_opt<T: Decodable>(buf: &mut &[u8]) -> alloy_rlp::Result<Option<T>> {
    if buf.first() == Some(&EMPTY_LIST_CODE) {
        *buf = &buf[1..];
        return Ok(None);
    }
    T::decode(buf).map(Some)
}

struct Opt<'a>(Option<&'a dyn Encodable>);

impl Encodable for Opt<'_> {
    fn encode(&self, out: &mut dyn BufMut) {
        encode_opt(self.0, out)
    }

    fn length(&self) -> usize {
        opt_length(self.0)
    }
}

fn path_code(path: CommitPath) -> u8 {
    match path {
        CommitPath::Fast => 0,
        CommitPath::Coda => 1,
        CommitPath::HaltingGadget => 2,
        CommitPath::ChainSync => 3,
    }
}

fn path_from_code(code: u8) -> alloy_rlp::Result<CommitPath> {
    match code {
        0 => Ok(CommitPath::Fast),
        1 => Ok(CommitPath::Coda),
        2 => Ok(CommitPath::HaltingGadget),
        3 => Ok(CommitPath::ChainSync),
        _ => Err(alloy_rlp::Error::Custom("unknown commit path")),
    }
}

struct Finalized(Metablock, u8);

impl Encodable for Finalized {
    fn encode(&self, out: &mut dyn BufMut) {
        encode_fields(&[&self.0, &self.1], out);
    }

    fn length(&self) -> usize {
        fields_length(&[&self.0, &self.1])
    }
}

impl Decodable for Finalized {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let finalized = Self(Lanes::decode(&mut payload)?, u8::decode(&mut payload)?);
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(finalized)
    }
}

impl SlotPersist {
    fn with_fields<R>(&self, f: impl FnOnce(&[&dyn Encodable]) -> R) -> R {
        let finalized = self
            .finalized
            .as_ref()
            .map(|(metablock, path)| Finalized(metablock.clone(), path_code(*path)));
        f(&[
            &Opt(self.vote.as_ref().map(|v| v as &dyn Encodable)),
            &Opt(self.path_vote.as_ref().map(|v| v as &dyn Encodable)),
            &Opt(self.adopted.as_ref().map(|v| v as &dyn Encodable)),
            &Opt(finalized.as_ref().map(|v| v as &dyn Encodable)),
            &self.halted,
            &Opt(self.coda.as_ref().map(|v| v as &dyn Encodable)),
        ])
    }
}

impl Encodable for SlotPersist {
    fn encode(&self, out: &mut dyn BufMut) {
        self.with_fields(|fields| encode_fields(fields, out));
    }

    fn length(&self) -> usize {
        self.with_fields(|fields| fields_length(fields))
    }
}

impl Decodable for SlotPersist {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let vote = decode_opt(&mut payload)?;
        let path_vote = decode_opt(&mut payload)?;
        let adopted = decode_opt(&mut payload)?;
        let finalized = match decode_opt::<Finalized>(&mut payload)? {
            Some(Finalized(metablock, code)) => Some((metablock, path_from_code(code)?)),
            None => None,
        };
        let halted = bool::decode(&mut payload)?;
        let coda = decode_opt(&mut payload)?;
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(Self {
            vote,
            path_vote,
            adopted,
            finalized,
            halted,
            coda,
        })
    }
}

const KEY_SLOT: u8 = 0;
const KEY_CONDUCTOR: u8 = 1;

impl Encodable for PersistKey {
    fn encode(&self, out: &mut dyn BufMut) {
        match self {
            Self::Slot(slot) => encode_fields(&[&KEY_SLOT, slot], out),
            Self::Conductor => encode_fields(&[&KEY_CONDUCTOR], out),
        }
    }

    fn length(&self) -> usize {
        match self {
            Self::Slot(slot) => fields_length(&[&KEY_SLOT, slot]),
            Self::Conductor => fields_length(&[&KEY_CONDUCTOR]),
        }
    }
}

impl Decodable for PersistKey {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let key = match u8::decode(&mut payload)? {
            KEY_SLOT => Self::Slot(Slot::decode(&mut payload)?),
            KEY_CONDUCTOR => Self::Conductor,
            _ => return Err(alloy_rlp::Error::Custom("unknown persist key")),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(key)
    }
}

impl Encodable for PersistValue {
    fn encode(&self, out: &mut dyn BufMut) {
        match self {
            Self::Slot(record) => encode_fields(&[&KEY_SLOT, record], out),
            Self::Conductor(conductor) => {
                conductor.with_fields(|fields| encode_fields(fields, out))
            }
        }
    }

    fn length(&self) -> usize {
        match self {
            Self::Slot(record) => fields_length(&[&KEY_SLOT, record]),
            Self::Conductor(conductor) => conductor.with_fields(|fields| fields_length(fields)),
        }
    }
}

impl Decodable for PersistValue {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let value = match u8::decode(&mut payload)? {
            KEY_SLOT => Self::Slot(SlotPersist::decode(&mut payload)?),
            KEY_CONDUCTOR => Self::Conductor(ConductorPersist::decode_fields(&mut payload)?),
            _ => return Err(alloy_rlp::Error::Custom("unknown persist value")),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::ValidatorIndex;
    use monad_pq_coda::{CodaMessage, CountedVote, Step};

    use super::*;
    use crate::message::tests::{assert_roundtrip, included};

    fn lanes<T>(values: Vec<T>) -> Lanes<T> {
        Lanes::from_vec(values).unwrap()
    }

    #[test]
    fn keys_order_the_conductor_after_every_slot() {
        assert!(PersistKey::Slot(Slot::MAX) < PersistKey::Conductor);
        assert_roundtrip(&PersistKey::Slot(Slot(7)));
        assert_roundtrip(&PersistKey::Conductor);
    }

    #[test]
    fn records_round_trip() {
        let metablock = lanes(vec![included(1), Entry::Excluded, included(3)]);
        let coda = metablock.clone().map(|entry| CodaPersist {
            sent: vec![
                CodaMessage {
                    step: Step::Vote1,
                    view: 0,
                    value: Choice::Value(entry),
                },
                CodaMessage {
                    step: Step::Candidate,
                    view: 1,
                    value: Choice::Empty,
                },
            ],
            counted: vec![CountedVote {
                view: 0,
                sender: ValidatorIndex::new_unchecked(2),
                value: Choice::Value(entry),
            }],
            decided: entry.is_excluded().then_some(Choice::Empty),
        });
        let full = SlotPersist {
            vote: Some(metablock.clone()),
            path_vote: Some(lanes(vec![
                PathEntry::Fast(included(1)),
                PathEntry::Fallback(Entry::Excluded),
                PathEntry::Fallback(included(3)),
            ])),
            adopted: Some(metablock.clone()),
            finalized: Some((metablock, CommitPath::HaltingGadget)),
            halted: true,
            coda: Some(coda),
        };
        for record in [SlotPersist::default(), full] {
            assert_roundtrip(&record);
            assert_roundtrip(&PersistValue::Slot(record));
        }
        assert_roundtrip(&PersistValue::Conductor(ConductorPersist {
            agreed_cap: Slot(42),
            own: OwnRanges::default(),
        }));
    }

    fn set(runs: &[std::ops::Range<u64>]) -> IntervalSet {
        runs.iter().cloned().collect()
    }

    #[test]
    fn the_own_ranges_round_trip() {
        let own = OwnRanges {
            votes: set(&[0..3, 5..9, 20..u64::MAX]),
            path_votes: set(&[0..3, 6..9]),
            finalized: set(&[0..2, 7..8]),
            fast: IntervalSet::from_range(0..1),
            halted: IntervalSet::from_range(0..2),
        };
        assert_roundtrip(&PersistValue::Conductor(ConductorPersist {
            agreed_cap: Slot(3),
            own,
        }));
    }

    // The conductor's value as it was written before the own ranges: the
    // agreed cap alone, read with empty own sets.
    #[test]
    fn the_value_of_the_agreed_cap_alone_decodes() {
        let mut out = Vec::new();
        encode_fields(&[&KEY_CONDUCTOR, &Slot(42)], &mut out);
        let value = PersistValue::decode(&mut out.as_slice()).expect("decodes");
        let expected = ConductorPersist {
            agreed_cap: Slot(42),
            own: OwnRanges::default(),
        };
        assert_eq!(value, PersistValue::Conductor(expected));
        // a value cut inside the own sets does not decode
        let mut out = Vec::new();
        let empty: Vec<u64> = Vec::new();
        encode_fields(&[&KEY_CONDUCTOR, &Slot(42), &empty], &mut out);
        assert!(PersistValue::decode(&mut out.as_slice()).is_err());
    }

    #[test]
    fn runs_that_are_not_a_set_do_not_decode() {
        let value = |bounds: Vec<u64>| {
            let empty: Vec<u64> = Vec::new();
            let mut out = Vec::new();
            encode_fields(
                &[
                    &KEY_CONDUCTOR,
                    &Slot(0),
                    &bounds,
                    &empty,
                    &empty,
                    &empty,
                    &empty,
                ],
                &mut out,
            );
            PersistValue::decode(&mut out.as_slice())
        };
        assert!(value(vec![1, 4, 6, 9]).is_ok());
        for bad in [
            vec![1],
            vec![4, 4],
            vec![5, 4],
            vec![1, 4, 4, 6],
            vec![6, 9, 1, 4],
        ] {
            assert!(value(bad).is_err());
        }
    }
}
