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
//! strict: trailing bytes and unknown tags are errors. `ChainCert` and
//! `StateCert` are in no message, so they have no codec.

use std::ops::Range;

use alloy_rlp::{Decodable, EMPTY_STRING_CODE, Encodable, Error, Header, Result};
use bytes::{BufMut, Bytes};

use crate::{
    Entry, Metablock, ProposalId, ProposalScope, SignedProposalHeader, Slot,
    chain_sync::{ChainPrefix, ChainSyncMessage, ChainVote},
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

const VOTE: u8 = 1;
const PROPOSAL_REQ: u8 = 2;
const PROPOSAL_RESP: u8 = 3;
const METABLOCK_REQ: u8 = 4;
const METABLOCK_RESP: u8 = 5;

impl ChainSyncMessage {
    fn fields(&self) -> Vec<u8> {
        let mut fields = Vec::new();
        match self {
            Self::Vote(vote) => {
                put(&mut fields, &VOTE);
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
                put(&mut fields, bytes);
            }
            Self::MetablockReq { slots } => {
                put(&mut fields, &METABLOCK_REQ);
                put(&mut fields, &slots.start);
                put(&mut fields, &slots.end);
            }
            Self::MetablockResp { prior, metablocks } => {
                put(&mut fields, &METABLOCK_RESP);
                put(&mut fields, prior);
                put(&mut fields, metablocks);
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
                VOTE => Self::Vote(ChainVote::decode(payload)?),
                PROPOSAL_REQ => Self::ProposalReq {
                    scope: ProposalScope::decode(payload)?,
                    pid: ProposalId::decode(payload)?,
                },
                PROPOSAL_RESP => Self::ProposalResp {
                    scope: ProposalScope::decode(payload)?,
                    header: SignedProposalHeader::decode(payload)?,
                    bytes: Bytes::decode(payload)?,
                },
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
                METABLOCK_RESP => Self::MetablockResp {
                    prior: ChainPrefix::decode(payload)?,
                    metablocks: Vec::<Metablock>::decode(payload)?,
                },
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

    fn prefix(cap: u64, byte: u8) -> ChainPrefix {
        ChainPrefix {
            cap: Slot(cap),
            hash: ChainHash([byte; 32]),
        }
    }

    fn chain_messages() -> Vec<ChainSyncMessage> {
        let vote = ChainVote {
            prefix: prefix(40, 7),
            held_from: Slot(12),
        };
        let metablocks = vec![
            metablock(1, 5, &[]),
            metablock(9, 5, &[1, 3]),
            metablock(0, 1, &[0]),
        ];
        vec![
            ChainSyncMessage::Vote(vote),
            ChainSyncMessage::Vote(ChainVote {
                prefix: ChainPrefix::GENESIS,
                held_from: Slot(0),
            }),
            ChainSyncMessage::ProposalReq {
                scope: scope(),
                pid: pid(3),
            },
            ChainSyncMessage::ProposalResp {
                scope: scope(),
                header: header(),
                bytes: Bytes::from_static(b"proposal"),
            },
            ChainSyncMessage::ProposalResp {
                scope: scope(),
                header: header(),
                bytes: Bytes::new(),
            },
            ChainSyncMessage::MetablockReq {
                slots: Slot(5)..Slot(13),
            },
            ChainSyncMessage::MetablockReq {
                slots: Slot(5)..Slot(5),
            },
            ChainSyncMessage::MetablockResp {
                prior: prefix(3, 2),
                metablocks,
            },
            ChainSyncMessage::MetablockResp {
                prior: ChainPrefix::GENESIS,
                metablocks: Vec::new(),
            },
        ]
    }

    #[test]
    fn chain_sync_messages_roundtrip() {
        for message in chain_messages() {
            roundtrip(&message);
        }
    }

    // the cap is compared first, then the hash
    #[test]
    fn a_chain_prefix_orders_by_its_cap_first() {
        assert!(prefix(4, 9) < prefix(5, 0));
        assert!(prefix(5, 0) < prefix(5, 1));
        assert_eq!(ChainPrefix::GENESIS, prefix(0, 0));
    }

    // R_s = H(R_{s-1} || H(entries_s)) over the metablock's wire RLP
    #[test]
    fn a_prefix_extends_by_the_hash_of_the_metablock() {
        let metablock = metablock(1, 3, &[1]);
        let extended = ChainPrefix::GENESIS.extend(&metablock);
        let entries = monad_mcp_ledger::keccak256(&alloy_rlp::encode(&metablock));
        let hash = monad_mcp_ledger::keccak256(&[[0; 32], entries].concat());
        assert_eq!(
            extended,
            ChainPrefix {
                cap: Slot(1),
                hash: ChainHash(hash),
            }
        );
        assert_ne!(extended.extend(&metablock).hash, extended.hash);
    }

    #[test]
    fn the_metablock_hash_is_pinned() {
        let metablock = Lanes::from_vec(vec![Entry::Included(pid(3)), Entry::Included(pid(4))]);
        let hash = monad_mcp_ledger::keccak256(&alloy_rlp::encode(metablock.unwrap()));
        let hex: String = hash.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            hex,
            "3b51ddd67429b0d76f0b7c22872cfb5eaf62d4cdba72f1af0932cef98b74f414"
        );
    }

    // the header a response carries: the signature dominates (2464 B under
    // leanSig), so a response spans kind-7 fragments (F-pq-datagram)
    #[test]
    fn a_proposal_response_carries_only_the_signed_header() {
        let header = header();
        let sig_len = header.sig.as_bytes().len();
        let header_len = alloy_rlp::encode(&header).len();
        assert!(header_len < sig_len + 128, "{header_len}");
        let empty = ChainSyncMessage::ProposalResp {
            scope: scope(),
            header,
            bytes: Bytes::new(),
        };
        assert!(alloy_rlp::encode(&empty).len() < header_len + 32);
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

        // a response without its prior
        let mut fields = Vec::new();
        put(&mut fields, &METABLOCK_RESP);
        put(&mut fields, &vec![metablock(1, 1, &[])]);
        let mut out = Vec::new();
        encode_list_of(&fields, &mut out);
        assert!(alloy_rlp::decode_exact::<ChainSyncMessage>(&out).is_err());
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

    // a metablock response is one message of the transport, which fragments
    // up to 512 KiB (F-cs-range): 3000 full slots fit
    #[test]
    fn a_metablock_response_of_3000_full_slots_fits_one_message() {
        let lanes = MAX_PROPOSER_SET_SIZE;
        let response = |slots: usize| ChainSyncMessage::MetablockResp {
            prior: prefix(u32::MAX as u64, 1),
            metablocks: (0..slots).map(|i| metablock(i as u8, lanes, &[])).collect(),
        };
        let size = |slots: usize| alloy_rlp::encode(response(slots)).len();
        // a full metablock: 5 pids and its list header
        assert_eq!(size(3) - size(2), 5 * 33 + 2);
        assert!(size(3_000) < 512 * 1024, "{}", size(3_000));
        assert!(size(3_200) > 512 * 1024, "{}", size(3_200));
        roundtrip(&response(3));
    }
}
