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

//! RLP of `LogRecord`, Chain Sync's persisted value (the key is a Slot):
//! the derive's `[metablock, via_sync, chain_hash?, proposals?]`, where a
//! trailing None is left out and a None before a Some is the empty string.
//! An `Emitted` lane is the empty list when excluded, else `[header, body]`
//! with the bytes as body, or the empty list for None, so None and
//! Some(empty bytes) differ.

use alloy_rlp::{
    BufMut, Decodable, EMPTY_LIST_CODE, Encodable, Error, Header, Result, RlpDecodable,
};
use bytes::Bytes;
use monad_mcp_cadence::spec::ProposalHeader as _;
use monad_pq_api::{Entry, Lanes, Metablock, SignedProposalHeader, chain_sync::ChainHash};

use super::{Emitted, LogRecord};

// an included lane's bytes, or the empty list for None
struct Body<'a>(&'a Option<Bytes>);

impl Encodable for Body<'_> {
    fn encode(&self, out: &mut dyn BufMut) {
        match self.0 {
            Some(bytes) => bytes.encode(out),
            None => out.put_u8(EMPTY_LIST_CODE),
        }
    }

    fn length(&self) -> usize {
        self.0.as_ref().map_or(1, Encodable::length)
    }
}

impl Encodable for Emitted {
    fn encode(&self, out: &mut dyn BufMut) {
        match self {
            Self::Excluded => out.put_u8(EMPTY_LIST_CODE),
            Self::Included { header, bytes } => {
                let fields: [&dyn Encodable; 2] = [header, &Body(bytes)];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out)
            }
        }
    }

    fn length(&self) -> usize {
        match self {
            Self::Excluded => 1,
            Self::Included { header, bytes } => {
                let fields: [&dyn Encodable; 2] = [header, &Body(bytes)];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
        }
    }
}

impl Decodable for Emitted {
    fn decode(buf: &mut &[u8]) -> Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        if payload.is_empty() {
            return Ok(Self::Excluded);
        }
        let header = SignedProposalHeader::decode(&mut payload)?;
        let bytes = if payload.first() == Some(&EMPTY_LIST_CODE) {
            payload = &payload[1..];
            None
        } else {
            Some(Bytes::decode(&mut payload)?)
        };
        if !payload.is_empty() {
            return Err(Error::UnexpectedLength);
        }
        Ok(Self::Included { header, bytes })
    }
}

// LogRecord's fields as the derive decodes them, before the lane checks
#[derive(RlpDecodable)]
#[rlp(trailing)]
struct Fields {
    metablock: Metablock,
    via_sync: bool,
    chain_hash: Option<ChainHash>,
    proposals: Option<Lanes<Emitted>>,
}

impl Decodable for LogRecord {
    fn decode(buf: &mut &[u8]) -> Result<Self> {
        let input = *buf;
        let Fields {
            metablock,
            via_sync,
            chain_hash,
            proposals,
        } = Fields::decode(buf)?;
        let input = &input[..input.len() - buf.len()];
        if let Some(proposals) = &proposals {
            if proposals.size() != metablock.size() {
                return Err(Error::Custom("proposals and metablock lanes differ"));
            }
            // a proposal exactly on each included lane, under its pid's header
            let mismatch = metablock
                .iter()
                .zip(proposals.iter())
                .any(|(entry, proposal)| match (entry, proposal) {
                    (Entry::Excluded, Emitted::Excluded) => false,
                    (Entry::Included(pid), Emitted::Included { header, .. }) => {
                        header.pid() != *pid
                    }
                    _ => true,
                });
            if mismatch {
                return Err(Error::Custom("proposals do not match the metablock"));
            }
        }
        let record = Self {
            metablock,
            via_sync,
            chain_hash,
            proposals,
        };
        // the derive also reads a trailing 0x80 as None: one encoding per value
        if alloy_rlp::encode(&record) != input {
            return Err(Error::Custom("non-canonical log record"));
        }
        Ok(record)
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::{
        Component, Entry, Lane, NodeId, ProposalScope, Slot, Timestamp, chain_sync::ChainSyncInput,
        persist::PersistCommand,
    };
    use monad_pq_test_util::{epoch_of, epoch_with, header};

    use super::*;
    use crate::chain_sync::{ChainSync, ChainSyncConfig};

    // the proposer's header on lane `lane` of slot 5 (of three lanes)
    fn lane_header(lane: u8) -> SignedProposalHeader {
        let scope = ProposalScope::new(Slot(5), Lane::new_unchecked(lane));
        header(&epoch_with(4, 3), scope, &Bytes::from(vec![b'a' + lane]))
    }

    // included, excluded, included
    fn metablock() -> Metablock {
        let entries = vec![
            Entry::Included(lane_header(0).pid()),
            Entry::Excluded,
            Entry::Included(lane_header(2).pid()),
        ];
        Lanes::from_vec(entries).unwrap()
    }

    fn included(lane: u8, bytes: Option<&'static [u8]>) -> Emitted {
        Emitted::Included {
            header: lane_header(lane),
            bytes: bytes.map(Bytes::from_static),
        }
    }

    fn lanes(proposals: Vec<Emitted>) -> Lanes<Emitted> {
        Lanes::from_vec(proposals).unwrap()
    }

    fn emitted(first: Option<&'static [u8]>, third: Option<&'static [u8]>) -> Lanes<Emitted> {
        lanes(vec![
            included(0, first),
            Emitted::Excluded,
            included(2, third),
        ])
    }

    fn record(proposals: Option<Lanes<Emitted>>) -> LogRecord {
        LogRecord {
            metablock: metablock(),
            via_sync: true,
            chain_hash: Some(ChainHash([7; 32])),
            proposals,
        }
    }

    fn round_trip(record: &LogRecord) -> LogRecord {
        let bytes = alloy_rlp::encode(record);
        assert_eq!(bytes.len(), record.length());
        alloy_rlp::decode_exact(&bytes).expect("decodes")
    }

    #[test]
    fn log_records_round_trip() {
        // included and valid but empty: not the same as None
        let emitted_slot = record(Some(emitted(Some(b"proposal"), Some(b""))));
        let invalid = record(Some(emitted(None, Some(b"c"))));
        let unchained = LogRecord {
            via_sync: false,
            chain_hash: None,
            ..record(None)
        };
        // a None before a Some
        let gap = LogRecord {
            chain_hash: None,
            ..emitted_slot.clone()
        };
        let empty_slot = LogRecord {
            metablock: Lanes::from_vec(vec![Entry::Excluded; 2]).unwrap(),
            via_sync: false,
            chain_hash: Some(ChainHash::default()),
            proposals: Some(lanes(vec![Emitted::Excluded; 2])),
        };
        let all = [
            emitted_slot,
            invalid,
            unchained,
            gap,
            record(None),
            empty_slot,
        ];
        for record in all {
            assert_eq!(round_trip(&record), record);
        }
    }

    #[test]
    fn malformed_log_records_are_rejected() {
        let mut bad = record(None);
        // fewer proposal lanes than metablock lanes
        bad.proposals = Some(lanes(vec![Emitted::Excluded]));
        let bytes = alloy_rlp::encode(&bad);
        assert!(alloy_rlp::decode_exact::<LogRecord>(&bytes).is_err());

        let mut trailing = alloy_rlp::encode(record(None));
        trailing.push(0x80);
        assert!(alloy_rlp::decode_exact::<LogRecord>(&trailing).is_err());
    }

    // a record laid out field by field, to forge what `encode` never writes
    fn raw(fields: &[&dyn Encodable]) -> Vec<u8> {
        let mut out = Vec::new();
        alloy_rlp::encode_list::<_, dyn Encodable>(fields, &mut out);
        out
    }

    fn rejects(bytes: &[u8]) -> bool {
        alloy_rlp::decode_exact::<LogRecord>(bytes).is_err()
    }

    #[test]
    fn every_malformed_field_is_rejected() {
        let hash = ChainHash([7; 32]);
        let valid_lanes = || emitted(Some(b"a"), Some(b"c"));
        // the raw layout itself is the canonical one
        let valid = raw(&[&metablock(), &true, &hash, &valid_lanes()]);
        let decoded = alloy_rlp::decode_exact::<LogRecord>(&valid).expect("valid");
        assert_eq!(alloy_rlp::encode(&decoded), valid);

        // a field past the proposals
        assert!(rejects(&raw(&[
            &metablock(),
            &true,
            &hash,
            &valid_lanes(),
            &hash
        ])));
        // a None as an explicit trailing 0x80 (the empty string), not left out
        let placeholder = Bytes::new();
        assert!(rejects(&raw(&[&metablock(), &true, &hash, &placeholder])));
        assert!(rejects(&raw(&[&metablock(), &true, &placeholder])));
        assert!(rejects(&raw(&[
            &metablock(),
            &true,
            &placeholder,
            &placeholder
        ])));
        // a None before a Some is 0x80: canonical
        let gap = raw(&[&metablock(), &true, &placeholder, &valid_lanes()]);
        let decoded = alloy_rlp::decode_exact::<LogRecord>(&gap).expect("a gap");
        assert_eq!(decoded.chain_hash, None);
        // a lane as a list of a bytes item, not the empty list or [header, body]
        let listed = raw(&[&metablock(), &true, &hash, &vec![vec![Bytes::new()]; 3]]);
        assert!(rejects(&listed));
        // an included lane with an item past its body
        let header = lane_header(0);
        let long: [&dyn Encodable; 3] = [&header, &Bytes::from_static(b"a"), &hash];
        let mut payload = Vec::new();
        alloy_rlp::encode_list::<_, dyn Encodable>(&long, &mut payload);
        payload.extend(alloy_rlp::encode(Emitted::Excluded));
        payload.extend(alloy_rlp::encode(included(2, Some(b"c"))));
        let mut lanes_raw = Vec::new();
        Header {
            list: true,
            payload_length: payload.len(),
        }
        .encode(&mut lanes_raw);
        lanes_raw.extend(payload);
        assert!(alloy_rlp::decode_exact::<Lanes<Emitted>>(&lanes_raw).is_err());
        // a bool byte 0x02
        assert!(rejects(&raw(&[&metablock(), &2u8, &hash, &valid_lanes()])));
        // more proposal lanes than metablock lanes
        let more = lanes(vec![
            included(0, Some(b"a")),
            Emitted::Excluded,
            included(2, Some(b"c")),
            Emitted::Excluded,
        ]);
        assert!(rejects(&raw(&[&metablock(), &true, &hash, &more])));
        // a proposal for an excluded lane
        let excluded = lanes(vec![
            included(0, Some(b"a")),
            included(1, Some(b"b")),
            included(2, Some(b"c")),
        ]);
        assert!(rejects(&raw(&[&metablock(), &true, &hash, &excluded])));
        // no proposal for an included lane
        let missing = lanes(vec![
            included(0, Some(b"a")),
            Emitted::Excluded,
            Emitted::Excluded,
        ]);
        assert!(rejects(&raw(&[&metablock(), &true, &hash, &missing])));
        // the header of another pid on an included lane
        let swapped = lanes(vec![
            included(2, Some(b"a")),
            Emitted::Excluded,
            included(2, Some(b"c")),
        ]);
        assert!(rejects(&raw(&[&metablock(), &true, &hash, &swapped])));
    }

    // what a node persists decodes back to what it recovers from
    #[test]
    fn persisted_commands_round_trip() {
        let mut sync = ChainSync::new(ChainSyncConfig::default(), NodeId::dummy(0));
        let now = Timestamp::GENESIS;
        sync.handle(now, ChainSyncInput::Epoch(epoch_of(4)));
        let scope = ProposalScope::new(Slot(0), Lane::new_unchecked(0));
        let message = Bytes::from_static(b"p");
        let header = header(&epoch_of(4), scope, &message);
        let metablock = Lanes::from_vec(vec![Entry::Included(header.pid()), Entry::Excluded]);
        sync.handle(now, ChainSyncInput::Commit(Slot(0), metablock.unwrap()));
        sync.handle(now, ChainSyncInput::Resolved(scope, header, Some(message)));
        let records: Vec<LogRecord> = sync
            .poll_persists()
            .into_iter()
            .filter_map(|command| match command {
                PersistCommand::Persist(slot, record) => {
                    let key = alloy_rlp::encode(slot);
                    assert_eq!(alloy_rlp::decode_exact::<Slot>(&key).unwrap(), slot);
                    Some(record)
                }
                PersistCommand::Forget { .. } => None,
            })
            .collect();
        assert!(!records.is_empty());
        assert!(records.iter().any(|record| record.proposals.is_some()));
        for record in records {
            assert_eq!(round_trip(&record), record);
        }
    }
}
