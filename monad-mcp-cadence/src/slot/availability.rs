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

use std::collections::{HashMap, HashSet};

use monad_mcp_common::spec::ProposalHeader as _;

use super::{
    chorus::{InvalidEncoding, ProposalDAEvent},
    types::{EquivCert, ProposalId, SignedProposalHeader},
};

// (slot, j)-scoped proposal availability state, built from DA events.
#[derive(Clone, Default)]
pub(crate) struct ProposalAvailability {
    // seen signed headers
    headers: HashMap<ProposalId, SignedProposalHeader>,

    // proposals for which all our own chunks have been received from
    // the author.
    author_fulfilled: Vec<ProposalId>,

    // proposals that have been successfully decoded.
    decoded: HashSet<ProposalId>,

    // proposals whose decoding or re-encoding failed.
    invalid: HashSet<ProposalId>,
}

impl ProposalAvailability {
    // the equivocation certificate a newly seen header forms, if any
    pub fn ingest(&mut self, event: ProposalDAEvent) -> Option<EquivCert> {
        match event {
            ProposalDAEvent::HeaderReceived(header) => return self.record_header(header),
            ProposalDAEvent::ObligationFulfilled(pid) => self.fulfill(pid),
            ProposalDAEvent::Resolved(pid, Ok(_)) => {
                self.decoded.insert(pid);
                // a decoded proposal gives every chunk, our own included
                self.fulfill(pid);
            }
            ProposalDAEvent::Resolved(pid, Err(InvalidEncoding)) => {
                self.invalid.insert(pid);
            }
        }
        None
    }

    fn fulfill(&mut self, pid: ProposalId) {
        if !self.author_fulfilled.contains(&pid) {
            self.author_fulfilled.push(pid);
        }
    }

    // invariant: every recorded header is authenticated, so any two
    // with distinct roots form an equivocation certificate. The
    // certificate is formed once, by the second distinct pid.
    //
    // todo: turn signed into & or Cow
    pub fn record_header(&mut self, signed: SignedProposalHeader) -> Option<EquivCert> {
        let pid = signed.pid();
        if self.headers.contains_key(&pid) {
            return None;
        }
        let rival = match self.headers.len() {
            1 => self.headers.values().next().cloned(),
            _ => None,
        };
        self.headers.insert(pid, signed.clone());
        Some(EquivCert(rival?, signed))
    }

    // The proposal to vote positively on at D_s: the first one
    // whose author obligation was fulfilled.
    pub fn fetch_proposal(&self) -> Option<&SignedProposalHeader> {
        let pid = self.author_fulfilled.first()?;
        self.headers.get(pid)
    }

    pub fn is_decoded(&self, pid: &ProposalId) -> bool {
        self.decoded.contains(pid)
    }

    pub fn decoded_header(&self, pid: &ProposalId) -> Option<&SignedProposalHeader> {
        if !self.is_decoded(pid) {
            return None;
        }
        self.headers.get(pid)
    }

    pub fn is_resolved(&self, pid: &ProposalId) -> bool {
        self.decoded.contains(pid) || self.invalid.contains(pid)
    }

    pub fn header_for(&self, pid: &ProposalId) -> Option<&SignedProposalHeader> {
        self.headers.get(pid)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{super::super::test_utils::valid_header, *};
    use crate::env::stub::{MerkleHash, MerkleRoot, ProposalHeader};

    fn root(byte: u8) -> MerkleRoot {
        MerkleRoot(MerkleHash([byte; 32]))
    }

    fn pid(byte: u8) -> ProposalId {
        header(byte).pid()
    }

    fn header(byte: u8) -> SignedProposalHeader {
        valid_header(ProposalHeader::dummy(
            crate::stub::types::Slot(1),
            root(byte),
        ))
    }

    #[test]
    fn fetch_proposal_returns_first_fulfilled_root() {
        let mut avail = ProposalAvailability::default();

        assert!(avail.fetch_proposal().is_none());
        avail.ingest(ProposalDAEvent::HeaderReceived(header(1)));
        // header alone is not enough to vote positively
        assert!(avail.fetch_proposal().is_none());

        avail.ingest(ProposalDAEvent::ObligationFulfilled(pid(1)));
        assert_eq!(avail.fetch_proposal(), Some(&header(1)));

        // a later fulfillment does not displace the vote target
        avail.ingest(ProposalDAEvent::HeaderReceived(header(2)));
        avail.ingest(ProposalDAEvent::ObligationFulfilled(pid(2)));
        assert_eq!(avail.fetch_proposal(), Some(&header(1)));
    }

    #[test]
    fn conflicting_headers_form_equivocation_cert() {
        let mut avail = ProposalAvailability::default();

        assert!(
            avail
                .ingest(ProposalDAEvent::HeaderReceived(header(1)))
                .is_none()
        );
        // repeated root is not a conflict
        assert!(avail.record_header(header(1)).is_none());

        let cert = avail.record_header(header(2));
        let EquivCert(a, b) = cert.expect("distinct roots conflict");
        assert!(a.pid() != b.pid());

        // a third root adds no evidence
        assert!(avail.record_header(header(3)).is_none());

        // both headers remain queryable
        assert_eq!(avail.header_for(&pid(1)), Some(&header(1)));
        assert_eq!(avail.header_for(&pid(2)), Some(&header(2)));
    }

    #[test]
    fn decoded_implies_positive_vote_target() {
        let mut avail = ProposalAvailability::default();

        avail.ingest(ProposalDAEvent::HeaderReceived(header(1)));
        avail.ingest(ProposalDAEvent::Resolved(pid(1), Ok(Bytes::new())));

        assert_eq!(avail.fetch_proposal(), Some(&header(1)));
    }

    #[test]
    fn resolved_by_decode_or_failure() {
        let mut avail = ProposalAvailability::default();

        assert!(!avail.is_resolved(&pid(1)));
        avail.ingest(ProposalDAEvent::Resolved(pid(1), Ok(Bytes::new())));
        avail.ingest(ProposalDAEvent::Resolved(pid(2), Err(InvalidEncoding)));

        assert!(avail.is_resolved(&pid(1)));
        assert!(avail.is_resolved(&pid(2)));
        assert!(!avail.is_decoded(&pid(2)));
        assert!(!avail.is_resolved(&pid(3)));
    }

    #[test]
    fn decoded_is_root_scoped() {
        let mut avail = ProposalAvailability::default();

        assert!(!avail.is_decoded(&pid(1)));
        avail.ingest(ProposalDAEvent::Resolved(pid(1), Ok(Bytes::new())));

        assert!(avail.is_decoded(&pid(1)));
        assert!(!avail.is_decoded(&pid(2)));
    }
}
