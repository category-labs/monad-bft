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

//! The messages of Coda and its persisted record. Every message is a step, a
//! view and a value; the caller authenticates the sender.

use alloy_rlp::{Decodable, Encodable, Header};
use bytes::BufMut;
use monad_mcp_common::MAX_VALIDATORS;
use monad_pq_api::ValidatorIndex;

// 0 is the dummy view, which has no leader and no timer
pub type View = u64;

pub const DUMMY_VIEW: View = 0;

// A value of V, or EMPTY, which no validator inputs.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Choice<T> {
    Value(T),
    Empty,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Step {
    Proposal,
    Vote1,
    Vote2,
    // both name the view they prepare
    Candidate,
    Safe,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct CodaMessage<V> {
    pub step: Step,
    pub view: View,
    pub value: V,
}

// The first VOTE-1 this node counted of another validator in a view.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct CountedVote<V> {
    pub view: View,
    pub sender: ValidatorIndex,
    pub value: V,
}

// What survives a crash. The sending rules read only the own messages, so a
// restart keeps every restriction; peers repeat what this node received.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct CodaPersist<V> {
    // every message this validator broadcast, in order
    pub sent: Vec<CodaMessage<V>>,
    // The votes behind each CANDIDATE. A faulty validator that could change
    // them at a restart would make this node name ever more values.
    pub counted: Vec<CountedVote<V>>,
    pub decided: Option<V>,
}

impl<V> Default for CodaPersist<V> {
    fn default() -> Self {
        Self {
            sent: Vec::new(),
            counted: Vec::new(),
            decided: None,
        }
    }
}

fn finish(payload: &[u8]) -> alloy_rlp::Result<()> {
    if payload.is_empty() {
        Ok(())
    } else {
        Err(alloy_rlp::Error::UnexpectedLength)
    }
}

impl Step {
    fn tag(self) -> u8 {
        match self {
            Self::Proposal => 1,
            Self::Vote1 => 2,
            Self::Vote2 => 3,
            Self::Candidate => 4,
            Self::Safe => 5,
        }
    }

    fn from_tag(tag: u8) -> alloy_rlp::Result<Self> {
        match tag {
            1 => Ok(Self::Proposal),
            2 => Ok(Self::Vote1),
            3 => Ok(Self::Vote2),
            4 => Ok(Self::Candidate),
            5 => Ok(Self::Safe),
            _ => Err(alloy_rlp::Error::Custom("unknown coda step")),
        }
    }
}

// a list of zero or one value
fn encode_option<T: Encodable>(value: Option<&T>, out: &mut dyn BufMut) {
    let values: &[&T] = value.as_slice();
    alloy_rlp::encode_list::<&T, T>(values, out);
}

fn option_length<T: Encodable>(value: Option<&T>) -> usize {
    alloy_rlp::list_length::<&T, T>(value.as_slice())
}

fn decode_option<T: Decodable>(buf: &mut &[u8]) -> alloy_rlp::Result<Option<T>> {
    let mut payload = Header::decode_bytes(buf, true)?;
    if payload.is_empty() {
        return Ok(None);
    }
    let value = T::decode(&mut payload)?;
    finish(payload)?;
    Ok(Some(value))
}

impl<T> Choice<T> {
    fn as_option(&self) -> Option<&T> {
        match self {
            Self::Value(value) => Some(value),
            Self::Empty => None,
        }
    }
}

impl<T: Encodable> Encodable for Choice<T> {
    fn encode(&self, out: &mut dyn BufMut) {
        encode_option(self.as_option(), out);
    }

    fn length(&self) -> usize {
        option_length(self.as_option())
    }
}

impl<T: Decodable> Decodable for Choice<T> {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        Ok(decode_option(buf)?.map_or(Self::Empty, Self::Value))
    }
}

impl<V: Encodable> Encodable for CodaMessage<V> {
    fn encode(&self, out: &mut dyn BufMut) {
        let fields: [&dyn Encodable; 3] = [&self.step.tag(), &self.view, &self.value];
        alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
    }

    fn length(&self) -> usize {
        let fields: [&dyn Encodable; 3] = [&self.step.tag(), &self.view, &self.value];
        alloy_rlp::list_length::<_, dyn Encodable>(&fields)
    }
}

impl<V: Decodable> Decodable for CodaMessage<V> {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let message = Self {
            step: Step::from_tag(u8::decode(&mut payload)?)?,
            view: View::decode(&mut payload)?,
            value: V::decode(&mut payload)?,
        };
        finish(payload)?;
        Ok(message)
    }
}

impl<V: Encodable> Encodable for CountedVote<V> {
    fn encode(&self, out: &mut dyn BufMut) {
        let sender = self.sender.get();
        let fields: [&dyn Encodable; 3] = [&self.view, &sender, &self.value];
        alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
    }

    fn length(&self) -> usize {
        let sender = self.sender.get();
        let fields: [&dyn Encodable; 3] = [&self.view, &sender, &self.value];
        alloy_rlp::list_length::<_, dyn Encodable>(&fields)
    }
}

impl<V: Decodable> Decodable for CountedVote<V> {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let view = View::decode(&mut payload)?;
        let sender = ValidatorIndex::new(usize::decode(&mut payload)?, MAX_VALIDATORS)
            .ok_or(alloy_rlp::Error::Custom("validator index out of range"))?;
        let value = V::decode(&mut payload)?;
        finish(payload)?;
        Ok(Self {
            view,
            sender,
            value,
        })
    }
}

struct Decided<'a, V>(Option<&'a V>);

impl<V: Encodable> Encodable for Decided<'_, V> {
    fn encode(&self, out: &mut dyn BufMut) {
        encode_option(self.0, out);
    }

    fn length(&self) -> usize {
        option_length(self.0)
    }
}

impl<V: Encodable> Encodable for CodaPersist<V> {
    fn encode(&self, out: &mut dyn BufMut) {
        let decided = Decided(self.decided.as_ref());
        let fields: [&dyn Encodable; 3] = [&self.sent, &self.counted, &decided];
        alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
    }

    fn length(&self) -> usize {
        let decided = Decided(self.decided.as_ref());
        let fields: [&dyn Encodable; 3] = [&self.sent, &self.counted, &decided];
        alloy_rlp::list_length::<_, dyn Encodable>(&fields)
    }
}

impl<V: Decodable> Decodable for CodaPersist<V> {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let persist = Self {
            sent: Vec::decode(&mut payload)?,
            counted: Vec::decode(&mut payload)?,
            decided: decode_option(&mut payload)?,
        };
        finish(payload)?;
        Ok(persist)
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::{Entry, Timestamp};
    use monad_pq_test_util::pid;

    use super::*;
    use crate::{quorum::tests::index, rule::CodaValue};

    const STEPS: [Step; 5] = [
        Step::Proposal,
        Step::Vote1,
        Step::Vote2,
        Step::Candidate,
        Step::Safe,
    ];

    fn choices() -> [Choice<Entry>; 3] {
        [
            Choice::Value(Entry::Included(pid(7))),
            Choice::Value(Entry::Excluded),
            Choice::Empty,
        ]
    }

    fn times() -> [Timestamp; 3] {
        [0, 1_700_000_000_000_000_000, u128::MAX].map(Timestamp::from_nanos)
    }

    fn messages<V: CodaValue>(values: &[V]) -> Vec<CodaMessage<V>> {
        let mut messages = Vec::new();
        for step in STEPS {
            for view in [DUMMY_VIEW, 1, View::MAX] {
                messages.extend(values.iter().cloned().map(|value| CodaMessage {
                    step,
                    view,
                    value,
                }));
            }
        }
        messages
    }

    // the round trip, and no other length decodes
    fn check_codec<T: CodaValue>(item: &T) {
        let bytes = alloy_rlp::encode(item);
        assert_eq!(bytes.len(), item.length());
        assert_eq!(alloy_rlp::decode_exact::<T>(&bytes).as_ref(), Ok(item));
        for end in 0..bytes.len() {
            assert!(alloy_rlp::decode_exact::<T>(&bytes[..end]).is_err());
        }
        let trailing = [bytes.as_slice(), &[0x01]].concat();
        assert!(alloy_rlp::decode_exact::<T>(&trailing).is_err());
    }

    fn list(fields: &[&dyn Encodable]) -> Vec<u8> {
        let mut out = Vec::new();
        alloy_rlp::encode_list::<_, dyn Encodable>(fields, &mut out);
        out
    }

    #[test]
    fn messages_round_trip() {
        messages(&choices()).iter().for_each(check_codec);
        messages(&times()).iter().for_each(check_codec);
    }

    fn counted<V: CodaValue>(values: &[V]) -> Vec<CountedVote<V>> {
        let mut votes = Vec::new();
        for view in [DUMMY_VIEW, 1, View::MAX] {
            for sender in [0, 1, MAX_VALIDATORS - 1] {
                votes.extend(values.iter().cloned().map(|value| CountedVote {
                    view,
                    sender: index(sender),
                    value,
                }));
            }
        }
        votes
    }

    fn check_records<V: CodaValue>(values: &[V]) {
        for decided in values.iter().cloned().map(Some).chain([None]) {
            check_codec(&CodaPersist {
                sent: messages(values),
                counted: counted(values),
                decided,
            });
        }
        check_codec(&CodaPersist {
            counted: counted(values),
            ..CodaPersist::default()
        });
        check_codec(&CodaPersist::<V>::default());
    }

    #[test]
    fn records_round_trip() {
        check_records(&choices());
        check_records(&times());
        counted(&choices()).iter().for_each(check_codec);
        counted(&times()).iter().for_each(check_codec);
    }

    #[test]
    fn a_counted_vote_of_no_possible_validator_is_rejected() {
        let value = Timestamp::from_nanos(9);
        let decode = |sender: usize| {
            let bytes = list(&[&1u64, &sender, &value]);
            alloy_rlp::decode_exact::<CountedVote<Timestamp>>(&bytes)
        };
        assert!(decode(MAX_VALIDATORS - 1).is_ok());
        for sender in [MAX_VALIDATORS, 1 << 16, usize::MAX] {
            assert!(decode(sender).is_err());
        }
    }

    #[test]
    fn an_excluded_lane_is_not_empty_on_the_wire() {
        let excluded = alloy_rlp::encode(Choice::Value(Entry::Excluded));
        let empty = alloy_rlp::encode(Choice::<Entry>::Empty);
        assert_eq!(excluded, [0xc1, 0x80]);
        assert_eq!(empty, [0xc0]);
    }

    #[test]
    fn a_choice_has_at_most_one_value() {
        let two = list(&[&Entry::Excluded, &Entry::Excluded]);
        assert!(alloy_rlp::decode_exact::<Choice<Entry>>(&two).is_err());
    }

    #[test]
    fn an_unknown_step_is_rejected() {
        let value = Timestamp::from_nanos(9);
        let decode = |tag: u8| {
            let bytes = list(&[&tag, &1u64, &value]);
            alloy_rlp::decode_exact::<CodaMessage<Timestamp>>(&bytes)
        };
        assert_eq!(decode(5).map(|message| message.step), Ok(Step::Safe));
        for tag in [0, 6, u8::MAX] {
            assert!(decode(tag).is_err());
        }
    }

    #[test]
    fn a_message_with_a_fourth_field_is_rejected() {
        let value = Timestamp::from_nanos(9);
        let bytes = list(&[&1u8, &1u64, &value, &value]);
        assert!(alloy_rlp::decode_exact::<CodaMessage<Timestamp>>(&bytes).is_err());
    }
}
