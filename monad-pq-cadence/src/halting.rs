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

//! The halting gadget (paper, "On halting"), shared by a slot and by the
//! deadline agreement of a window: every validator broadcasts what it
//! finalized, once. f+1 matching values finalize, 2f+1 halt.

use monad_pq_api::{ValidatorIndex, ValidatorSet};
use monad_pq_coda::{Quorums, VotePool};

#[derive(Clone, Debug)]
pub struct HaltingGadget<V> {
    finalized: VotePool<V>,
}

impl<V> Default for HaltingGadget<V> {
    fn default() -> Self {
        Self {
            finalized: VotePool::default(),
        }
    }
}

impl<V: Clone + PartialEq> HaltingGadget<V> {
    // the first value of a validator counts, the own one included
    pub fn record(&mut self, voter: ValidatorIndex, value: V) -> bool {
        self.finalized.add(voter, value)
    }

    // a correct validator finalized this value
    pub fn finalizable(&self, quorums: &Quorums) -> Option<V> {
        let agreement = self.finalized.weak(quorums).next();
        agreement.map(|agreement| agreement.into_verdict())
    }

    // f+1 correct validators repeat the value, so every correct one gets it
    pub fn may_halt(&self, quorums: &Quorums) -> bool {
        self.finalized.strong(quorums).is_some()
    }

    pub fn voters_of(&self, value: &V) -> ValidatorSet {
        self.finalized.voters_of(value)
    }
}
