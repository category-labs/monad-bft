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

//! RLP of `LogRecord`, Chain Sync's stored value under a slot: `[prior]` for
//! a floor without an entry, `[prior, metablock, lanes]` for an entry, where
//! an included lane is `[header, bytes]` and an excluded one the empty list.

use alloy_rlp::{BufMut, Decodable, EMPTY_LIST_CODE, Encodable, Error, Header, Result};
use bytes::Bytes;
use monad_pq_api::{Lanes, Metablock, SignedProposalHeader, chain_sync::ChainHash};

use super::log::ValidProposal;

// What Chain Sync stores under slot s: the hash of its prefix at s, and the
// metablock and proposals of s once its log holds them.
#[derive(Clone, Debug)]
pub struct LogRecord {
    pub(super) prior: ChainHash,
    pub(super) entry: Option<StoredEntry>,
}

#[derive(Clone, Debug)]
pub(super) struct StoredEntry {
    pub(super) metablock: Metablock,
    // Some for exactly the included lanes
    pub(super) proposals: Lanes<Option<ValidProposal>>,
}

impl LogRecord {
    fn payload_length(&self) -> usize {
        let mut length = self.prior.length();
        if let Some(entry) = &self.entry {
            let lanes = entry.proposals.as_ref().map(StoredLane);
            length += entry.metablock.length() + lanes.length();
        }
        length
    }
}

impl Encodable for LogRecord {
    fn encode(&self, out: &mut dyn BufMut) {
        let header = Header {
            list: true,
            payload_length: self.payload_length(),
        };
        header.encode(out);
        self.prior.encode(out);
        if let Some(entry) = &self.entry {
            entry.metablock.encode(out);
            entry.proposals.as_ref().map(StoredLane).encode(out);
        }
    }

    fn length(&self) -> usize {
        let payload_length = self.payload_length();
        let header = Header {
            list: true,
            payload_length,
        };
        header.length() + payload_length
    }
}

impl Decodable for LogRecord {
    fn decode(buf: &mut &[u8]) -> Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        let prior = ChainHash::decode(&mut payload)?;
        if payload.is_empty() {
            return Ok(Self { prior, entry: None });
        }
        let metablock = Metablock::decode(&mut payload)?;
        let lanes = Lanes::<DecodedLane>::decode(&mut payload)?;
        if !payload.is_empty() {
            return Err(Error::UnexpectedLength);
        }
        let proposals = lanes.map(|lane| lane.0);
        if !fits(&metablock, &proposals) {
            return Err(Error::Custom("stored proposals do not fit the metablock"));
        }
        let entry = StoredEntry {
            metablock,
            proposals,
        };
        Ok(Self {
            prior,
            entry: Some(entry),
        })
    }
}

// a proposal for exactly each included lane, under the lane's pid
fn fits(metablock: &Metablock, proposals: &Lanes<Option<ValidProposal>>) -> bool {
    if metablock.as_slice().len() != proposals.as_slice().len() {
        return false;
    }
    let mut lanes = metablock.iter().zip(proposals.iter());
    lanes.all(|(entry, proposal)| match (entry.pid(), proposal) {
        (Some(pid), Some(proposal)) => proposal.pid() == pid,
        (None, None) => true,
        _ => false,
    })
}

struct StoredLane<'a>(&'a Option<ValidProposal>);

impl StoredLane<'_> {
    fn payload_length(proposal: &ValidProposal) -> usize {
        proposal.header.length() + proposal.bytes.length()
    }
}

impl Encodable for StoredLane<'_> {
    fn encode(&self, out: &mut dyn BufMut) {
        let Some(proposal) = self.0 else {
            out.put_u8(EMPTY_LIST_CODE);
            return;
        };
        let header = Header {
            list: true,
            payload_length: Self::payload_length(proposal),
        };
        header.encode(out);
        proposal.header.encode(out);
        proposal.bytes.encode(out);
    }

    fn length(&self) -> usize {
        let Some(proposal) = self.0 else {
            return 1;
        };
        let payload_length = Self::payload_length(proposal);
        let header = Header {
            list: true,
            payload_length,
        };
        header.length() + payload_length
    }
}

struct DecodedLane(Option<ValidProposal>);

impl Decodable for DecodedLane {
    fn decode(buf: &mut &[u8]) -> Result<Self> {
        let mut payload = Header::decode_bytes(buf, true)?;
        if payload.is_empty() {
            return Ok(Self(None));
        }
        let header = SignedProposalHeader::decode(&mut payload)?;
        let bytes = Bytes::decode(&mut payload)?;
        if !payload.is_empty() {
            return Err(Error::UnexpectedLength);
        }
        Ok(Self(Some(ValidProposal { header, bytes })))
    }
}
