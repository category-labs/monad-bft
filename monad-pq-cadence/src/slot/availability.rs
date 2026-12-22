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

//! What DA reported about the proposals of one lane: the one to vote for, and
//! which roots decode. deviation(P-no-chunks): votes carry no chunks, so each
//! decode-and-re-encode step of Alg. 1 reads DA's verdict here.

use monad_mcp_common::spec::ProposalHeader as _;
use monad_pq_api::{Entry, ProposalDAEvent, ProposalId};

// deviation(F-da-cap): the headers and the own chunks that can still make a
// vote target; only an equivocating proposer has more than one of each
const MAX_TRACKED: usize = 8;

#[derive(Default)]
pub(super) struct Availability {
    // those that arrived no later than the deadline
    headers: Vec<ProposalId>,
    own_chunks: Vec<ProposalId>,
    target: Option<ProposalId>,
    // with whether the proposal encodes to its root. DA reports each once
    // and a later vote may name any of them, so none is dropped.
    resolved: Vec<(ProposalId, bool)>,
}

impl Availability {
    pub fn ingest(&mut self, event: ProposalDAEvent, in_time: bool) {
        match event {
            ProposalDAEvent::HeaderReceived(header) if in_time => {
                track(&mut self.headers, header.pid());
            }
            ProposalDAEvent::ObligationFulfilled(pid) if in_time => {
                track(&mut self.own_chunks, pid);
            }
            ProposalDAEvent::HeaderReceived(_) | ProposalDAEvent::ObligationFulfilled(_) => {}
            ProposalDAEvent::Resolved(pid, message) => {
                // the own chunks follow from the decoded message
                if in_time && message.is_ok() {
                    track(&mut self.own_chunks, pid);
                }
                if !self.is_resolved(&pid) {
                    self.resolved.push((pid, message.is_ok()));
                }
            }
        }
        // set by the event that completes a proposal, so it stays the first
        if self.target.is_none() {
            let mut complete = self.own_chunks.iter();
            self.target = complete.find(|pid| self.headers.contains(pid)).copied();
        }
    }

    // the first proposal whose signed header and own chunks were in time
    pub fn vote_target(&self) -> Option<ProposalId> {
        self.target
    }

    pub fn is_resolved(&self, pid: &ProposalId) -> bool {
        self.resolved.iter().any(|(resolved, _)| resolved == pid)
    }

    // What the entry stands for once its encoding is checked: an invalid
    // encoding is ⊥. None while DA has not resolved the root.
    pub fn checked(&self, entry: Entry) -> Option<Entry> {
        let Entry::Included(pid) = entry else {
            return Some(Entry::Excluded);
        };
        let mut resolved = self.resolved.iter();
        let (_, is_valid) = resolved.find(|(resolved, _)| *resolved == pid)?;
        Some(if *is_valid { entry } else { Entry::Excluded })
    }
}

fn track(pids: &mut Vec<ProposalId>, pid: ProposalId) {
    if pids.len() < MAX_TRACKED && !pids.contains(&pid) {
        pids.push(pid);
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::test_util::{decoded, invalid, proposal_header},
        *,
    };

    fn header(variant: u8) -> (ProposalId, ProposalDAEvent) {
        let header = proposal_header(0, 0, variant);
        (header.pid(), ProposalDAEvent::HeaderReceived(header))
    }

    #[test]
    fn a_vote_target_needs_its_header_and_its_chunks_in_time() {
        let (pid, header) = header(0);
        let chunks = ProposalDAEvent::ObligationFulfilled(pid);
        for events in [
            [(header.clone(), true), (chunks.clone(), false)],
            [(chunks.clone(), true), (header.clone(), false)],
            [(header.clone(), true), (invalid(pid), true)],
            [(header.clone(), true), (decoded(pid), false)],
        ] {
            let mut lane = Availability::default();
            for (event, in_time) in events {
                lane.ingest(event, in_time);
            }
            assert_eq!(lane.vote_target(), None);
        }
        for events in [
            [chunks.clone(), header.clone()],
            [header.clone(), chunks],
            [header, decoded(pid)],
        ] {
            let mut lane = Availability::default();
            for event in events {
                assert_eq!(lane.vote_target(), None);
                lane.ingest(event, true);
            }
            assert_eq!(lane.vote_target(), Some(pid));
        }
    }

    #[test]
    fn the_first_complete_proposal_stays_the_target() {
        let ((a, header_a), (b, header_b)) = (header(1), header(2));
        let mut lane = Availability::default();
        lane.ingest(ProposalDAEvent::ObligationFulfilled(a), true);
        lane.ingest(ProposalDAEvent::ObligationFulfilled(b), true);
        lane.ingest(header_b, true);
        lane.ingest(header_a, true);
        assert_eq!(lane.vote_target(), Some(b));
    }

    #[test]
    fn a_check_reads_the_first_verdict_however_late() {
        let ((valid, _), (bad, _), (unknown, _)) = (header(1), header(2), header(3));
        let mut lane = Availability::default();
        lane.ingest(decoded(valid), false);
        lane.ingest(invalid(bad), false);
        lane.ingest(invalid(valid), false);
        let checked = |pid| lane.checked(Entry::Included(pid));
        assert_eq!(checked(valid), Some(Entry::Included(valid)));
        assert_eq!(checked(bad), Some(Entry::Excluded));
        assert_eq!(checked(unknown), None);
        assert_eq!(lane.checked(Entry::Excluded), Some(Entry::Excluded));
    }

    #[test]
    fn a_flood_of_proposals_is_bounded_but_every_verdict_is_kept() {
        let mut lane = Availability::default();
        let pids: Vec<ProposalId> = (0..20).map(|variant| header(variant).0).collect();
        for (variant, pid) in (0..).zip(&pids) {
            lane.ingest(header(variant).1, true);
            lane.ingest(decoded(*pid), true);
        }
        assert_eq!(lane.headers.len(), MAX_TRACKED);
        assert_eq!(lane.own_chunks.len(), MAX_TRACKED);
        assert!(pids.iter().all(|pid| lane.is_resolved(pid)));
    }
}
