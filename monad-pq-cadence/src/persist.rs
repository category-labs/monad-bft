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
//! default key is `Slot`; the conductor's agreed cap and the window
//! agreements need keys of their own that `Forget { below: Slot(cap) }` never
//! drops, so they sort last.
//! deviation(P-persist-received): received messages are not persisted (Alg. 1
//! persists them); peers repeat their votes and Coda until they halt, and
//! their Finalized, which halts this node too, until CapAgreed.

use alloy_rlp::{Decodable, EMPTY_LIST_CODE, Encodable, Header};
use bytes::BufMut;
use monad_pq_api::{CommitPath, Entry, Lanes, Metablock, Slot, Timestamp};
use monad_pq_coda::{Choice, CodaPersist};

use super::message::{PathEntry, encode_fields, fields_length};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum PersistKey {
    Slot(Slot),
    Conductor,
    Windows,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum PersistValue {
    Slot(SlotPersist),
    Conductor(ConductorPersist),
    Windows(WindowsPersist),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ConductorPersist {
    pub agreed_cap: Slot,
}

// The deadline agreement of one window.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct WindowPersist {
    pub window: u64,
    pub coda: CodaPersist<Timestamp>,
    // finalized (and Finalized broadcast) with this first deadline
    pub deadline: Option<Timestamp>,
    pub halted: bool,
}

// The windows that a peer can still need, in order; the record is rewritten
// whole, and a window leaves it once its messages stop repeating.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct WindowsPersist {
    pub windows: Vec<WindowPersist>,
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

impl WindowPersist {
    fn with_fields<R>(&self, f: impl FnOnce(&[&dyn Encodable]) -> R) -> R {
        let deadline = Opt(self.deadline.as_ref().map(|v| v as &dyn Encodable));
        f(&[&self.window, &self.coda, &deadline, &self.halted])
    }
}

impl Encodable for WindowPersist {
    fn encode(&self, out: &mut dyn BufMut) {
        self.with_fields(|fields| encode_fields(fields, out));
    }

    fn length(&self) -> usize {
        self.with_fields(|fields| fields_length(fields))
    }
}

impl Decodable for WindowPersist {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let record = Self {
            window: u64::decode(&mut payload)?,
            coda: CodaPersist::decode(&mut payload)?,
            deadline: decode_opt(&mut payload)?,
            halted: bool::decode(&mut payload)?,
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(record)
    }
}

const KEY_SLOT: u8 = 0;
const KEY_CONDUCTOR: u8 = 1;
const KEY_WINDOWS: u8 = 2;

impl Encodable for PersistKey {
    fn encode(&self, out: &mut dyn BufMut) {
        match self {
            Self::Slot(slot) => encode_fields(&[&KEY_SLOT, slot], out),
            Self::Conductor => encode_fields(&[&KEY_CONDUCTOR], out),
            Self::Windows => encode_fields(&[&KEY_WINDOWS], out),
        }
    }

    fn length(&self) -> usize {
        match self {
            Self::Slot(slot) => fields_length(&[&KEY_SLOT, slot]),
            Self::Conductor => fields_length(&[&KEY_CONDUCTOR]),
            Self::Windows => fields_length(&[&KEY_WINDOWS]),
        }
    }
}

impl Decodable for PersistKey {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let key = match u8::decode(&mut payload)? {
            KEY_SLOT => Self::Slot(Slot::decode(&mut payload)?),
            KEY_CONDUCTOR => Self::Conductor,
            KEY_WINDOWS => Self::Windows,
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
            Self::Conductor(ConductorPersist { agreed_cap }) => {
                encode_fields(&[&KEY_CONDUCTOR, agreed_cap], out)
            }
            Self::Windows(WindowsPersist { windows }) => {
                encode_fields(&[&KEY_WINDOWS, windows], out)
            }
        }
    }

    fn length(&self) -> usize {
        match self {
            Self::Slot(record) => fields_length(&[&KEY_SLOT, record]),
            Self::Conductor(ConductorPersist { agreed_cap }) => {
                fields_length(&[&KEY_CONDUCTOR, agreed_cap])
            }
            Self::Windows(WindowsPersist { windows }) => fields_length(&[&KEY_WINDOWS, windows]),
        }
    }
}

impl Decodable for PersistValue {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let value = match u8::decode(&mut payload)? {
            KEY_SLOT => Self::Slot(SlotPersist::decode(&mut payload)?),
            KEY_CONDUCTOR => Self::Conductor(ConductorPersist {
                agreed_cap: Slot::decode(&mut payload)?,
            }),
            KEY_WINDOWS => Self::Windows(WindowsPersist {
                windows: Vec::decode(&mut payload)?,
            }),
            _ => return Err(alloy_rlp::Error::Custom("unknown persist value")),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(value)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use monad_pq_api::ValidatorIndex;
    use monad_pq_coda::{CodaMessage, CountedVote, Step, View};
    use monad_pq_test_util::keeps_own_view;

    use super::*;
    use crate::message::tests::{assert_roundtrip, included};

    fn lanes<T>(values: Vec<T>) -> Lanes<T> {
        Lanes::from_vec(values).unwrap()
    }

    // the view a message is discarded with; Coda does not export its own
    fn source_view<V>(message: &CodaMessage<V>) -> View {
        let is_candidate = message.step == Step::Candidate;
        message.view - u64::from(is_candidate)
    }

    fn keeps<V>(record: &CodaPersist<V>, view: View) -> bool {
        keeps_own_view(record.view, record.sent.iter().map(source_view), view)
    }

    // Whether what a call sent is in the record, or its view was discarded by
    // that very call. `before` is the record stored when the call began.
    pub(crate) fn is_accounted_for<V: PartialEq>(
        before: Option<&CodaPersist<V>>,
        after: &CodaPersist<V>,
        message: &CodaMessage<V>,
    ) -> bool {
        let view = source_view(message);
        let was_kept = before.is_none_or(|before| keeps(before, view));
        after.sent.contains(message) || was_kept && !keeps(after, view)
    }

    #[test]
    fn keys_order_the_conductor_after_every_slot() {
        assert!(PersistKey::Slot(Slot::MAX) < PersistKey::Conductor);
        assert!(PersistKey::Slot(Slot::MAX) < PersistKey::Windows);
        assert_roundtrip(&PersistKey::Slot(Slot(7)));
        assert_roundtrip(&PersistKey::Conductor);
        assert_roundtrip(&PersistKey::Windows);
    }

    #[test]
    fn records_round_trip() {
        let metablock = lanes(vec![included(1), Entry::Excluded, included(3)]);
        let coda = metablock.clone().map(|entry| CodaPersist {
            started: true,
            view: 1,
            timer_start: Some(Timestamp::from_millis(5)),
            expired: true,
            entry_value: Some(Choice::Value(entry)),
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
        }));

        let deadline = Timestamp::from_millis(1234);
        let agreed = WindowPersist {
            window: 3,
            coda: CodaPersist {
                sent: vec![CodaMessage {
                    step: Step::Vote2,
                    view: 0,
                    value: deadline,
                }],
                decided: Some(deadline),
                ..CodaPersist::default()
            },
            deadline: Some(deadline),
            halted: true,
        };
        let windows = vec![agreed, WindowPersist::default()];
        assert_roundtrip(&PersistValue::Windows(WindowsPersist { windows }));
        assert_roundtrip(&PersistValue::Windows(WindowsPersist::default()));
    }
}
