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

//! Coda's values, messages and persistent memory, with their RLP codecs.

use std::cmp::Ordering;

use alloy_rlp::{Decodable, EMPTY_LIST_CODE, EMPTY_STRING_CODE, Encodable, Header};
use bytes::BufMut;
use monad_pq_api::{Lane, Lanes, ProposalId, Timestamp};

pub type View = u64;

// one entry of a metablock: a root (pid) or ⊥ as input by validators, or
// Coda's EMPTY, which is not ⊥
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum CodaValue {
    Value(Option<ProposalId>),
    Empty,
}

pub type CodaMetablock = Lanes<CodaValue>;

// deviation(F-coda-pid-ord): ProposalId has no Ord, so the order is by bytes
impl Ord for CodaValue {
    fn cmp(&self, other: &Self) -> Ordering {
        let key = |value: &Self| match value {
            CodaValue::Value(None) => (0, None),
            CodaValue::Value(Some(pid)) => (1, Some(*pid.as_bytes())),
            CodaValue::Empty => (2, None),
        };
        key(self).cmp(&key(other))
    }
}

impl PartialOrd for CodaValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

// Value(Some) is a 32-byte string, Value(None) the empty string, Empty the
// empty list
impl Encodable for CodaValue {
    fn encode(&self, out: &mut dyn BufMut) {
        match self {
            CodaValue::Value(Some(pid)) => pid.encode(out),
            CodaValue::Value(None) => out.put_u8(EMPTY_STRING_CODE),
            CodaValue::Empty => out.put_u8(EMPTY_LIST_CODE),
        }
    }

    fn length(&self) -> usize {
        match self {
            CodaValue::Value(Some(pid)) => pid.length(),
            CodaValue::Value(None) | CodaValue::Empty => 1,
        }
    }
}

impl Decodable for CodaValue {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        match buf.first() {
            Some(&EMPTY_STRING_CODE) => {
                *buf = &buf[1..];
                Ok(CodaValue::Value(None))
            }
            Some(&EMPTY_LIST_CODE) => {
                *buf = &buf[1..];
                Ok(CodaValue::Empty)
            }
            _ => Ok(CodaValue::Value(Some(ProposalId::decode(buf)?))),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum CodaMessage {
    Prepare {
        view: View,
        value: CodaMetablock,
    },
    Vote1 {
        view: View,
        value: CodaMetablock,
    },
    Vote2 {
        view: View,
        lock: Option<CodaMetablock>,
        guard: CodaMetablock,
    },
    Echo {
        view: View,
        lane: Lane,
        value: CodaValue,
    },
}

const TAG_PREPARE: u8 = 1;
const TAG_VOTE1: u8 = 2;
const TAG_VOTE2: u8 = 3;
const TAG_ECHO: u8 = 4;

impl CodaMessage {
    pub fn view(&self) -> View {
        match self {
            CodaMessage::Prepare { view, .. }
            | CodaMessage::Vote1 { view, .. }
            | CodaMessage::Vote2 { view, .. }
            | CodaMessage::Echo { view, .. } => *view,
        }
    }
}

impl Encodable for CodaMessage {
    fn encode(&self, out: &mut dyn BufMut) {
        match self {
            CodaMessage::Prepare { view, value } => {
                encode_fields(&[&TAG_PREPARE, view, value], out)
            }
            CodaMessage::Vote1 { view, value } => encode_fields(&[&TAG_VOTE1, view, value], out),
            CodaMessage::Vote2 { view, lock, guard } => {
                encode_fields(&[&TAG_VOTE2, view, &Opt::of(lock), guard], out)
            }
            CodaMessage::Echo { view, lane, value } => {
                encode_fields(&[&TAG_ECHO, view, lane, value], out)
            }
        }
    }
}

impl Decodable for CodaMessage {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let tag = u8::decode(&mut payload)?;
        let view = View::decode(&mut payload)?;
        let message = match tag {
            TAG_PREPARE => CodaMessage::Prepare {
                view,
                value: Decodable::decode(&mut payload)?,
            },
            TAG_VOTE1 => CodaMessage::Vote1 {
                view,
                value: Decodable::decode(&mut payload)?,
            },
            TAG_VOTE2 => CodaMessage::Vote2 {
                view,
                lock: decode_opt(&mut payload)?,
                guard: Decodable::decode(&mut payload)?,
            },
            TAG_ECHO => CodaMessage::Echo {
                view,
                lane: Decodable::decode(&mut payload)?,
                value: Decodable::decode(&mut payload)?,
            },
            _ => return Err(alloy_rlp::Error::Custom("unknown coda message")),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(message)
    }
}

// an Option as a list of zero or one item
struct Opt<'a, T>(Option<&'a T>);

impl<'a, T> Opt<'a, T> {
    fn of(value: &'a Option<T>) -> Self {
        Self(value.as_ref())
    }
}

impl<T: Encodable> Encodable for Opt<'_, T> {
    fn encode(&self, out: &mut dyn BufMut) {
        Header {
            list: true,
            payload_length: self.0.map_or(0, |v| v.length()),
        }
        .encode(out);
        if let Some(value) = self.0 {
            value.encode(out);
        }
    }

    fn length(&self) -> usize {
        let payload_length = self.0.map_or(0, |v| v.length());
        payload_length + alloy_rlp::length_of_length(payload_length)
    }
}

fn decode_opt<T: Decodable>(buf: &mut &[u8]) -> alloy_rlp::Result<Option<T>> {
    let mut payload = Header::decode_bytes(buf, true)?;
    if payload.is_empty() {
        return Ok(None);
    }
    let value = T::decode(&mut payload)?;
    if !payload.is_empty() {
        return Err(alloy_rlp::Error::UnexpectedLength);
    }
    Ok(Some(value))
}

fn encode_fields(fields: &[&dyn Encodable], out: &mut dyn BufMut) {
    Header {
        list: true,
        payload_length: fields.iter().map(|f| f.length()).sum(),
    }
    .encode(out);
    for field in fields {
        field.encode(out);
    }
}

// The paper's persistent memory (Alg. 2): current view, its entry time,
// whether decided, and per current and previous view the guard, the lock
// and the own VOTE-1/VOTE-2/ECHO messages. Received messages are not kept.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct CodaPersist {
    pub view: View,
    pub entered_at: Timestamp,
    // deviation(P-coda-decided-value): the paper keeps a flag; the value is
    // kept so `decision()` survives a crash
    pub decided: Option<CodaMetablock>,
    // at most two, previous view first
    pub views: Vec<CodaViewPersist>,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct CodaViewPersist {
    pub view: View,
    pub guard: Option<CodaMetablock>,
    pub lock: Option<CodaMetablock>,
    pub vote1: Option<CodaMetablock>,
    // (lock, guard) of the VOTE-2 sent
    pub vote2: Option<(Option<CodaMetablock>, CodaMetablock)>,
    // (lane, value) echoed, in send order
    pub echoes: Vec<(Lane, CodaValue)>,
}

impl Encodable for CodaViewPersist {
    fn encode(&self, out: &mut dyn BufMut) {
        let vote2 = self
            .vote2
            .as_ref()
            .map(|(lock, guard)| Vote2Entry(lock.clone(), guard.clone()));
        let echoes: Vec<EchoEntry> = self.echoes.iter().map(|&(l, v)| EchoEntry(l, v)).collect();
        encode_fields(
            &[
                &self.view,
                &Opt::of(&self.guard),
                &Opt::of(&self.lock),
                &Opt::of(&self.vote1),
                &Opt::of(&vote2),
                &echoes,
            ],
            out,
        );
    }
}

struct Vote2Entry(Option<CodaMetablock>, CodaMetablock);

impl Encodable for Vote2Entry {
    fn encode(&self, out: &mut dyn BufMut) {
        encode_fields(&[&Opt::of(&self.0), &self.1], out);
    }
}

impl Decodable for Vote2Entry {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let entry = Self(decode_opt(&mut payload)?, Decodable::decode(&mut payload)?);
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(entry)
    }
}

impl Decodable for CodaViewPersist {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let view = View::decode(&mut payload)?;
        let guard = decode_opt(&mut payload)?;
        let lock = decode_opt(&mut payload)?;
        let vote1 = decode_opt(&mut payload)?;
        let vote2 = decode_opt::<Vote2Entry>(&mut payload)?;
        let echoes = Vec::<EchoEntry>::decode(&mut payload)?;
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(Self {
            view,
            guard,
            lock,
            vote1,
            vote2: vote2.map(|v| (v.0, v.1)),
            echoes: echoes.into_iter().map(|e| (e.0, e.1)).collect(),
        })
    }
}

struct EchoEntry(Lane, CodaValue);

impl Encodable for EchoEntry {
    fn encode(&self, out: &mut dyn BufMut) {
        encode_fields(&[&self.0, &self.1], out);
    }
}

impl Decodable for EchoEntry {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let entry = Self(
            Lane::decode(&mut payload)?,
            CodaValue::decode(&mut payload)?,
        );
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(entry)
    }
}

impl Encodable for CodaPersist {
    fn encode(&self, out: &mut dyn BufMut) {
        encode_fields(
            &[
                &self.view,
                &self.entered_at,
                &Opt::of(&self.decided),
                &self.views,
            ],
            out,
        );
    }
}

impl Decodable for CodaPersist {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let persist = Self {
            view: View::decode(&mut payload)?,
            entered_at: Timestamp::decode(&mut payload)?,
            decided: decode_opt(&mut payload)?,
            views: Vec::decode(&mut payload)?,
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        if !persist.is_valid() {
            return Err(alloy_rlp::Error::Custom("invalid coda persist"));
        }
        Ok(persist)
    }
}

impl CodaPersist {
    // not started: nothing kept; started: views ascending within
    // {view - 1, view}, the current one entered with a guard
    pub fn is_valid(&self) -> bool {
        if self.view == 0 {
            return self.views.is_empty() && self.decided.is_none();
        }
        let in_range = |v: View| v + 1 >= self.view && v <= self.view;
        self.views.len() <= 2
            && self.views.iter().all(|state| in_range(state.view))
            && self.views.windows(2).all(|w| w[0].view < w[1].view)
            && self
                .views
                .last()
                .is_some_and(|state| state.view == self.view && state.guard.is_some())
    }
}
