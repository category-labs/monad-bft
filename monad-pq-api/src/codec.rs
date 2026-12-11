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

//! RLP of the Chain Sync and State Sync wire messages. A message is a list
//! `[tag, fields..]`, like `CadenceMessage` in monad-mcp-cadence. Decoding is
//! strict: trailing bytes, unknown tags and out-of-order map keys are errors.
//! `ChainCert` and `StateCert` are in no message (F-cert-local: they are
//! local counts), so they have no codec.

use std::{collections::BTreeMap, ops::Range};

use alloy_rlp::{Decodable, EMPTY_STRING_CODE, Encodable, Error, Header, Result};
use bytes::{BufMut, Bytes};

use crate::{
    Entry, Metablock, ProposalId, ProposalScope, SignedProposalHeader, Slot,
    chain_sync::{ChainSyncMessage, ChainVote},
    ledger::ExecStateData,
    state_sync::{StateSyncMessage, StateSyncRequest, StateSyncResponse, StateVote},
};

// a metablock is a `Lanes<Entry>` list: an included lane is its 32-byte
// proposal id, an excluded one the empty string
impl Encodable for Entry {
    fn encode(&self, out: &mut dyn BufMut) {
        match self {
            Self::Included(pid) => pid.encode(out),
            Self::Excluded => out.put_u8(EMPTY_STRING_CODE),
        }
    }

    fn length(&self) -> usize {
        match self {
            Self::Included(pid) => pid.length(),
            Self::Excluded => 1,
        }
    }
}

impl Decodable for Entry {
    fn decode(buf: &mut &[u8]) -> Result<Self> {
        if buf.first() == Some(&EMPTY_STRING_CODE) {
            *buf = &buf[1..];
            return Ok(Self::Excluded);
        }
        ProposalId::decode(buf).map(Self::Included)
    }
}

// the list of the fields as one item; `fields` is the concatenation of the
// encodings of each field
fn encode_list_of(fields: &[u8], out: &mut dyn BufMut) {
    let header = Header {
        list: true,
        payload_length: fields.len(),
    };
    header.encode(out);
    out.put_slice(fields);
}

fn list_length_of(fields: &[u8]) -> usize {
    let header = Header {
        list: true,
        payload_length: fields.len(),
    };
    header.length() + fields.len()
}

fn put(fields: &mut Vec<u8>, field: &dyn Encodable) {
    field.encode(fields);
}

fn decode_tagged<T>(buf: &mut &[u8], read: impl FnOnce(u8, &mut &[u8]) -> Result<T>) -> Result<T> {
    let mut payload = Header::decode_bytes(buf, true)?;
    let tag = u8::decode(&mut payload)?;
    let message = read(tag, &mut payload)?;
    if !payload.is_empty() {
        return Err(Error::UnexpectedLength);
    }
    Ok(message)
}

const CHAIN_VOTE: u8 = 1;
const PROPOSAL_REQ: u8 = 2;
const PROPOSAL_RESP: u8 = 3;
const METABLOCK_REQ: u8 = 4;
const METABLOCK_RESP: u8 = 5;

impl ChainSyncMessage {
    fn fields(&self) -> Vec<u8> {
        let mut fields = Vec::new();
        match self {
            Self::ChainVote(vote) => {
                put(&mut fields, &CHAIN_VOTE);
                put(&mut fields, vote);
            }
            Self::ProposalReq { scope, pid } => {
                put(&mut fields, &PROPOSAL_REQ);
                put(&mut fields, scope);
                put(&mut fields, pid);
            }
            Self::ProposalResp {
                scope,
                header,
                bytes,
            } => {
                put(&mut fields, &PROPOSAL_RESP);
                put(&mut fields, scope);
                put(&mut fields, header);
                // None and Some(empty) differ: an option is a list of 0 or 1
                let option: Vec<&Bytes> = bytes.iter().collect();
                put(&mut fields, &option);
            }
            Self::MetablockReq { slots } => {
                put(&mut fields, &METABLOCK_REQ);
                put(&mut fields, &slots.start);
                put(&mut fields, &slots.end);
            }
            Self::MetablockResp { metablocks } => {
                put(&mut fields, &METABLOCK_RESP);
                let mut entries = Vec::new();
                for (slot, metablock) in metablocks {
                    let mut entry = Vec::new();
                    put(&mut entry, slot);
                    put(&mut entry, metablock);
                    encode_list_of(&entry, &mut entries);
                }
                encode_list_of(&entries, &mut fields);
            }
        }
        fields
    }
}

impl Encodable for ChainSyncMessage {
    fn encode(&self, out: &mut dyn BufMut) {
        encode_list_of(&self.fields(), out);
    }

    fn length(&self) -> usize {
        list_length_of(&self.fields())
    }
}

impl Decodable for ChainSyncMessage {
    fn decode(buf: &mut &[u8]) -> Result<Self> {
        decode_tagged(buf, |tag, payload| {
            let message = match tag {
                CHAIN_VOTE => Self::ChainVote(ChainVote::decode(payload)?),
                PROPOSAL_REQ => Self::ProposalReq {
                    scope: ProposalScope::decode(payload)?,
                    pid: ProposalId::decode(payload)?,
                },
                PROPOSAL_RESP => {
                    let scope = ProposalScope::decode(payload)?;
                    let header = SignedProposalHeader::decode(payload)?;
                    let mut option = Vec::<Bytes>::decode(payload)?;
                    if option.len() > 1 {
                        return Err(Error::Custom("option with several items"));
                    }
                    Self::ProposalResp {
                        scope,
                        header,
                        bytes: option.pop(),
                    }
                }
                METABLOCK_REQ => {
                    let start = Slot::decode(payload)?;
                    let end = Slot::decode(payload)?;
                    if start > end {
                        return Err(Error::Custom("reversed slot range"));
                    }
                    Self::MetablockReq {
                        slots: Range { start, end },
                    }
                }
                METABLOCK_RESP => {
                    let mut entries = Header::decode_bytes(payload, true)?;
                    let mut metablocks = BTreeMap::new();
                    let mut last: Option<Slot> = None;
                    while !entries.is_empty() {
                        let mut entry = Header::decode_bytes(&mut entries, true)?;
                        let slot = Slot::decode(&mut entry)?;
                        let metablock = Metablock::decode(&mut entry)?;
                        if !entry.is_empty() {
                            return Err(Error::UnexpectedLength);
                        }
                        if last.is_some_and(|last| slot <= last) {
                            return Err(Error::Custom("slots not increasing"));
                        }
                        last = Some(slot);
                        metablocks.insert(slot, metablock);
                    }
                    Self::MetablockResp { metablocks }
                }
                _ => return Err(Error::Custom("unknown ChainSyncMessage tag")),
            };
            Ok(message)
        })
    }
}

const STATE_VOTE: u8 = 1;
const STATE_REQ: u8 = 2;
const STATE_RESP: u8 = 3;

impl StateSyncMessage {
    fn fields(&self) -> Vec<u8> {
        let mut fields = Vec::new();
        match self {
            Self::StateVote(vote) => {
                put(&mut fields, &STATE_VOTE);
                put(&mut fields, vote);
            }
            Self::StateReq(request) => {
                put(&mut fields, &STATE_REQ);
                put(&mut fields, request);
            }
            Self::StateResp(response) => {
                put(&mut fields, &STATE_RESP);
                put(&mut fields, response);
            }
        }
        fields
    }
}

impl Encodable for StateSyncMessage {
    fn encode(&self, out: &mut dyn BufMut) {
        encode_list_of(&self.fields(), out);
    }

    fn length(&self) -> usize {
        list_length_of(&self.fields())
    }
}

impl Decodable for StateSyncMessage {
    fn decode(buf: &mut &[u8]) -> Result<Self> {
        decode_tagged(buf, |tag, payload| {
            let message = match tag {
                STATE_VOTE => Self::StateVote(StateVote::decode(payload)?),
                STATE_REQ => Self::StateReq(StateSyncRequest::decode(payload)?),
                STATE_RESP => Self::StateResp(StateSyncResponse::decode(payload)?),
                _ => return Err(Error::Custom("unknown StateSyncMessage tag")),
            };
            Ok(message)
        })
    }
}

// a list of the one field, as a derive would give
impl Encodable for StateSyncResponse {
    fn encode(&self, out: &mut dyn BufMut) {
        let mut fields = Vec::new();
        put(&mut fields, &self.data);
        encode_list_of(&fields, out);
    }

    fn length(&self) -> usize {
        self.data.length()
            + Header {
                list: true,
                payload_length: self.data.length(),
            }
            .length()
    }
}

impl Decodable for StateSyncResponse {
    fn decode(buf: &mut &[u8]) -> Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let data = ExecStateData::decode(&mut payload)?;
        if !payload.is_empty() {
            return Err(Error::UnexpectedLength);
        }
        Ok(Self { data })
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use monad_mcp_common::MAX_PROPOSER_SET_SIZE;
    use monad_pq_test_util::{epoch_of, pid};

    use super::*;
    use crate::{
        Lane, Lanes,
        chain_sync::ChainHash,
        ledger::{ExecState, StateRoot},
    };

    fn metablock(slot_seed: u8, lanes: usize, excluded: &[usize]) -> Metablock {
        let entries = (0..lanes)
            .map(|lane| match excluded.contains(&lane) {
                true => Entry::Excluded,
                false => Entry::Included(pid(slot_seed.wrapping_add(lane as u8))),
            })
            .collect();
        Lanes::from_vec(entries).expect("within the lane bound")
    }

    fn scope() -> ProposalScope {
        ProposalScope::new(Slot(9), Lane::new_unchecked(1))
    }

    fn header() -> SignedProposalHeader {
        monad_pq_test_util::header(&epoch_of(4), scope(), &Bytes::from_static(b"proposal"))
    }

    fn state() -> ExecState {
        ExecState {
            slot: Slot(11),
            state_root: StateRoot([4; 32]),
            chain_hash: ChainHash([5; 32]),
        }
    }

    // roundtrip, and the strict decode of a trailing byte
    fn roundtrip<T: Encodable + Decodable + PartialEq + Debug>(value: &T) {
        let bytes = alloy_rlp::encode(value);
        assert_eq!(bytes.len(), value.length());
        let decoded = alloy_rlp::decode_exact::<T>(&bytes).expect("decodes");
        assert_eq!(&decoded, value);

        let mut longer = bytes;
        longer.push(0);
        assert!(alloy_rlp::decode_exact::<T>(&longer).is_err());
    }

    fn chain_messages() -> Vec<ChainSyncMessage> {
        let vote = ChainVote {
            cap: Slot(40),
            chain_hash: ChainHash([7; 32]),
        };
        let metablocks = BTreeMap::from([
            (Slot(3), metablock(1, 5, &[])),
            (Slot(4), metablock(9, 5, &[1, 3])),
            (Slot(7), metablock(0, 1, &[0])),
        ]);
        vec![
            ChainSyncMessage::ChainVote(vote),
            ChainSyncMessage::ProposalReq {
                scope: scope(),
                pid: pid(3),
            },
            ChainSyncMessage::ProposalResp {
                scope: scope(),
                header: header(),
                bytes: Some(Bytes::from_static(b"proposal")),
            },
            ChainSyncMessage::ProposalResp {
                scope: scope(),
                header: header(),
                bytes: Some(Bytes::new()),
            },
            ChainSyncMessage::ProposalResp {
                scope: scope(),
                header: header(),
                bytes: None,
            },
            ChainSyncMessage::MetablockReq {
                slots: Slot(5)..Slot(13),
            },
            ChainSyncMessage::MetablockReq {
                slots: Slot(5)..Slot(5),
            },
            ChainSyncMessage::MetablockResp { metablocks },
            ChainSyncMessage::MetablockResp {
                metablocks: BTreeMap::new(),
            },
        ]
    }

    #[test]
    fn chain_sync_messages_roundtrip() {
        for message in chain_messages() {
            roundtrip(&message);
        }
    }

    #[test]
    fn a_missing_proposal_differs_from_an_empty_one() {
        let none = ChainSyncMessage::ProposalResp {
            scope: scope(),
            header: header(),
            bytes: None,
        };
        let empty = ChainSyncMessage::ProposalResp {
            scope: scope(),
            header: header(),
            bytes: Some(Bytes::new()),
        };
        assert_ne!(alloy_rlp::encode(&none), alloy_rlp::encode(&empty));
    }

    // the header a response carries: the signature dominates (2464 B under
    // leanSig), so a response spans kind-7 fragments (F-pq-datagram)
    #[test]
    fn a_proposal_response_carries_only_the_signed_header() {
        let header = header();
        let sig_len = header.sig.as_bytes().len();
        let header_len = alloy_rlp::encode(&header).len();
        assert!(header_len < sig_len + 128, "{header_len}");
        let none = ChainSyncMessage::ProposalResp {
            scope: scope(),
            header,
            bytes: None,
        };
        assert!(alloy_rlp::encode(&none).len() < header_len + 32);
    }

    #[test]
    fn state_sync_messages_roundtrip() {
        let response = StateSyncResponse {
            data: ExecStateData { state: state() },
        };
        roundtrip(&response);
        let messages = [
            StateSyncMessage::StateVote(state_vote()),
            StateSyncMessage::StateReq(StateSyncRequest { slot: Slot(11) }),
            StateSyncMessage::StateResp(response),
        ];
        for message in messages {
            roundtrip(&message);
        }
    }

    // the inclusive slot, root and R_slot, in that order; slot 0 is a state
    // (slot 0 executed), not "nothing executed"
    #[test]
    fn exec_state_and_state_vote_carry_the_inclusive_slot_and_chain_hash() {
        for slot in [0, 11, u32::MAX as u64] {
            let state = ExecState {
                slot: Slot(slot),
                ..state()
            };
            roundtrip(&state);
            let vote = StateVote::from(state);
            assert_eq!(
                (vote.slot, vote.state_root, vote.chain_hash),
                (state.slot, state.state_root, state.chain_hash)
            );
            roundtrip(&vote);
            assert_eq!(alloy_rlp::encode(vote), alloy_rlp::encode(state));
            assert_eq!(state.executed(), slot + 1);
        }
        let bytes = alloy_rlp::encode(state());
        let mut fields = Vec::new();
        put(&mut fields, &Slot(11));
        put(&mut fields, &StateRoot([4; 32]));
        put(&mut fields, &ChainHash([5; 32]));
        let mut expected = Vec::new();
        encode_list_of(&fields, &mut expected);
        assert_eq!(bytes, expected);
    }

    #[test]
    fn a_metablock_marks_excluded_lanes_with_the_empty_string() {
        let metablock = metablock(1, 3, &[1]);
        let bytes = alloy_rlp::encode(&metablock);
        assert_eq!(bytes.len(), metablock.length());
        // long list header (67 bytes), pid (33), empty string, pid (33)
        assert_eq!(bytes[..2], [0xf8, 67]);
        assert_eq!(bytes[2 + 33], EMPTY_STRING_CODE);
        let decoded = alloy_rlp::decode_exact::<Metablock>(&bytes).expect("decodes");
        assert_eq!(decoded, metablock);

        // no lanes and too many lanes
        assert!(alloy_rlp::decode_exact::<Metablock>([0xc0]).is_err());
        let mut six = vec![0xc0 + 6];
        six.extend([EMPTY_STRING_CODE; 6]);
        assert!(alloy_rlp::decode_exact::<Metablock>(&six).is_err());
    }

    #[test]
    fn malformed_messages_are_rejected() {
        let tag = |tag: u8| {
            let mut fields = Vec::new();
            put(&mut fields, &tag);
            let mut out = Vec::new();
            encode_list_of(&fields, &mut out);
            out
        };
        assert!(alloy_rlp::decode_exact::<ChainSyncMessage>(&tag(0)).is_err());
        assert!(alloy_rlp::decode_exact::<ChainSyncMessage>(&tag(6)).is_err());
        assert!(alloy_rlp::decode_exact::<StateSyncMessage>(&tag(4)).is_err());

        // a reversed range
        let mut fields = Vec::new();
        put(&mut fields, &METABLOCK_REQ);
        put(&mut fields, &Slot(9));
        put(&mut fields, &Slot(3));
        let mut reversed = Vec::new();
        encode_list_of(&fields, &mut reversed);
        assert!(alloy_rlp::decode_exact::<ChainSyncMessage>(&reversed).is_err());

        // slots not increasing in a response
        let entry = |slot: u64| {
            let mut fields = Vec::new();
            put(&mut fields, &Slot(slot));
            put(&mut fields, &metablock(1, 1, &[]));
            let mut out = Vec::new();
            encode_list_of(&fields, &mut out);
            out
        };
        for slots in [[5, 5], [6, 5]] {
            let entries = [entry(slots[0]), entry(slots[1])].concat();
            let mut fields = Vec::new();
            put(&mut fields, &METABLOCK_RESP);
            encode_list_of(&entries, &mut fields);
            let mut out = Vec::new();
            encode_list_of(&fields, &mut out);
            assert!(alloy_rlp::decode_exact::<ChainSyncMessage>(&out).is_err());
        }

        // an option with two items
        let mut fields = Vec::new();
        put(&mut fields, &PROPOSAL_RESP);
        put(&mut fields, &scope());
        put(&mut fields, &header());
        put(&mut fields, &vec![Bytes::new(), Bytes::new()]);
        let mut two = Vec::new();
        encode_list_of(&fields, &mut two);
        assert!(alloy_rlp::decode_exact::<ChainSyncMessage>(&two).is_err());
    }

    #[test]
    fn a_short_pid_and_a_non_canonical_tag_are_rejected() {
        let list = |fields: &[u8]| {
            let mut out = Vec::new();
            encode_list_of(fields, &mut out);
            out
        };
        // a 31-byte pid in a ProposalReq, and in a metablock
        let mut short = vec![0x80 + 31];
        short.extend([1; 31]);
        let mut fields = Vec::new();
        put(&mut fields, &PROPOSAL_REQ);
        put(&mut fields, &scope());
        fields.extend(&short);
        assert!(alloy_rlp::decode_exact::<ChainSyncMessage>(&list(&fields)).is_err());
        let mut metablock = vec![0xc0 + 32];
        metablock.extend(&short);
        assert!(alloy_rlp::decode_exact::<Metablock>(&metablock).is_err());

        // the tag 1 as a one-byte string, 0x81 0x01, instead of 0x01
        let mut fields = vec![0x81, 0x01];
        put(&mut fields, &state_vote());
        assert!(alloy_rlp::decode_exact::<StateSyncMessage>(&list(&fields)).is_err());
        let mut fields = Vec::new();
        put(&mut fields, &STATE_VOTE);
        put(&mut fields, &state_vote());
        assert!(alloy_rlp::decode_exact::<StateSyncMessage>(&list(&fields)).is_ok());
    }

    fn state_vote() -> StateVote {
        StateVote::from(state())
    }

    // a metablock response must fit one 1472-byte frame (the Transport has no
    // fragmentation), less its 9-byte header; 1400 leaves room for a sender
    // that grows the frame
    #[test]
    fn a_metablock_response_of_eight_full_slots_fits_one_datagram() {
        // the contract caps a metablock at MAX_PROPOSER_SET_SIZE lanes
        let lanes = MAX_PROPOSER_SET_SIZE;
        let response = |first: u64| ChainSyncMessage::MetablockResp {
            metablocks: (0..8)
                .map(|i| (Slot(first + i), metablock(i as u8, lanes, &[])))
                .collect(),
        };
        // slot numbers up to 2^32 take at most 5 bytes
        let size = |first: u64| alloy_rlp::encode(response(first)).len();
        assert!(size(0) < 1400, "{}", size(0));
        assert!(
            size(u32::MAX as u64 - 8) < 1400,
            "{}",
            size(u32::MAX as u64 - 8)
        );
        // with 9-byte slot numbers, 8 slots cannot fit: 8 * (9 + 167) > 1400
        assert!(size(u64::MAX / 2) > 1400);
        roundtrip(&response(u32::MAX as u64 - 8));
    }
}
