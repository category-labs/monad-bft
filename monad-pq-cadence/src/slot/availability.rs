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

//! One lane's proposal availability, built from DA events. Duplicated from
//! monad_mcp_cadence::slot::availability, without the equivocation
//! certificate (Quantum Chorus has none) and with the deadline cut-off of
//! Alg. 1's chunk rule.

use monad_mcp_common::spec::ProposalHeader as _;
use monad_pq_api::{ProposalDAEvent, ProposalId, SignedProposalHeader};

#[derive(Clone)]
pub(crate) struct Availability {
    // deviation(F-da-cap): at most `cap` headers and vote targets; DA's
    // resolutions are never dropped, since a later vote may name any of
    // them and DA reports each once (they grow only with what DA decoded)
    cap: usize,
    // with whether the header arrived no later than the deadline
    headers: Vec<(SignedProposalHeader, bool)>,
    // pids whose own assigned chunks arrived no later than the deadline,
    // in arrival order
    fulfilled: Vec<ProposalId>,
    decoded: Vec<ProposalId>,
    failed: Vec<ProposalId>,
}

impl Availability {
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            headers: Vec::new(),
            fulfilled: Vec::new(),
            decoded: Vec::new(),
            failed: Vec::new(),
        }
    }

    // `in_time`: the event arrived no later than the slot's deadline
    pub fn ingest(&mut self, event: ProposalDAEvent, in_time: bool) {
        let cap = self.cap;
        match event {
            ProposalDAEvent::HeaderReceived(header) => {
                let pid = header.pid();
                let len = self.headers.len();
                match self.headers.iter_mut().find(|(seen, _)| seen.pid() == pid) {
                    Some((_, seen_in_time)) => *seen_in_time |= in_time,
                    None if len < cap => self.headers.push((header, in_time)),
                    None => {}
                }
            }
            ProposalDAEvent::ObligationFulfilled(pid) => {
                if in_time {
                    push_unique(&mut self.fulfilled, pid, cap);
                }
            }
            ProposalDAEvent::Resolved(pid, Ok(_)) => {
                // decoding implies our own chunks are held
                if in_time {
                    push_unique(&mut self.fulfilled, pid, cap);
                }
                push_unique(&mut self.decoded, pid, usize::MAX);
            }
            ProposalDAEvent::Resolved(pid, Err(_)) => {
                push_unique(&mut self.failed, pid, usize::MAX);
            }
        }
    }

    // the positive deadline entry: the first pid whose header and own chunks
    // both arrived by the deadline, whatever order DA reported them in
    pub fn vote_target(&self) -> Option<ProposalId> {
        self.fulfilled
            .iter()
            .find(|pid| {
                self.headers
                    .iter()
                    .any(|(header, in_time)| *in_time && header.pid() == **pid)
            })
            .copied()
    }

    // the first root DA reported, which an unpinned DA lane keeps
    pub fn admitted(&self) -> Option<ProposalId> {
        self.headers.first().map(|(header, _)| header.pid())
    }

    #[cfg(test)]
    pub fn header_for(&self, pid: &ProposalId) -> Option<&SignedProposalHeader> {
        self.headers
            .iter()
            .map(|(header, _)| header)
            .find(|header| header.pid() == *pid)
    }

    // Some(true): decoded and re-encodes to the root; Some(false): it does
    // not (the root counts as ⊥); None: DA has not resolved it
    pub fn resolution(&self, pid: &ProposalId) -> Option<bool> {
        if self.decoded.contains(pid) {
            return Some(true);
        }
        if self.failed.contains(pid) {
            return Some(false);
        }
        None
    }
}

fn push_unique(pids: &mut Vec<ProposalId>, pid: ProposalId, cap: usize) {
    if pids.len() < cap && !pids.contains(&pid) {
        pids.push(pid);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::slot::chorus::tests::{decoded, proposal_header};

    #[test]
    fn a_header_after_the_deadline_makes_no_vote_target() {
        let header = proposal_header(0, 0, 0);
        let pid = header.pid();
        let mut late = Availability::new(5);
        late.ingest(ProposalDAEvent::ObligationFulfilled(pid), true);
        late.ingest(ProposalDAEvent::HeaderReceived(header.clone()), false);
        assert_eq!(late.vote_target(), None);
        assert!(late.header_for(&pid).is_some());

        let mut reordered = Availability::new(5);
        reordered.ingest(ProposalDAEvent::ObligationFulfilled(pid), true);
        reordered.ingest(ProposalDAEvent::HeaderReceived(header), true);
        assert_eq!(reordered.vote_target(), Some(pid));
    }

    #[test]
    fn the_lists_are_capped() {
        let mut availability = Availability::new(2);
        for variant in 0..4 {
            let header = proposal_header(0, 0, variant);
            availability.ingest(ProposalDAEvent::HeaderReceived(header.clone()), true);
            availability.ingest(decoded(header.pid()), true);
        }
        assert_eq!(availability.headers.len(), 2);
        assert_eq!(availability.fulfilled.len(), 2);
        // every resolution is kept: a later vote may name any of them
        assert_eq!(availability.decoded.len(), 4);
        let last = proposal_header(0, 0, 3).pid();
        assert_eq!(availability.resolution(&last), Some(true));
    }
}
