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

//! Coda, the fallback Byzantine agreement of Quantum Cadence (paper Alg. 2),
//! as a sans-IO state machine. Signature-free: the caller authenticates the
//! sender of every message. Interpretations of the paper are tagged
//! `P-coda-*` and indexed in docs/pq-node-api/findings.md.

mod coda;
mod message;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use monad_mcp_common::{
    spec::{Stake as _, ValidatorData as _},
    stub::{Stake, ValidatorData},
};
use monad_pq_api::{TimestampDelta, ValidatorIndex};

pub use self::{
    coda::Coda,
    message::{CodaMessage, CodaMetablock, CodaPersist, CodaValue, CodaViewPersist, View},
};

#[derive(Clone)]
pub struct CodaConfig {
    // the slot's validators; thresholds weigh their stake as mcp-cadence's QCs
    pub validators: Arc<ValidatorData>,
    pub me: ValidatorIndex,
    pub num_lanes: usize,
    // 5Δ
    pub view_timeout: TimestampDelta,
}

impl CodaConfig {
    pub fn num_validators(&self) -> usize {
        self.validators.len()
    }

    // the index is below num_validators
    pub fn stake(&self, sender: ValidatorIndex) -> Stake {
        *self.validators.stake(sender)
    }

    // the stake of these senders; each index is below num_validators
    pub fn stake_of<'a>(&self, senders: impl IntoIterator<Item = &'a ValidatorIndex>) -> Stake {
        senders
            .into_iter()
            .map(|sender| *self.validators.stake(*sender))
            .sum()
    }

    // floor(2/3 of the stake): the paper's 2f+1 is more than this
    pub fn quorum_threshold(&self) -> Stake {
        self.validators.total_stake().supermajority_threshold()
    }

    // floor(1/3 of the stake), the paper's f: f+1 is more than this
    pub fn honest_threshold(&self) -> Stake {
        self.validators.total_stake().honest_threshold()
    }

    pub fn is_quorum(&self, stake: Stake) -> bool {
        stake > self.quorum_threshold()
    }

    pub fn is_small(&self, stake: Stake) -> bool {
        stake > self.honest_threshold()
    }

    // round-robin leader of a view >= 2, view 2 led by validator 0; view 1
    // has none. P-coda-leader
    pub fn leader(&self, view: View) -> Option<ValidatorIndex> {
        if view < 2 {
            return None;
        }
        let index = ((view - 2) % self.num_validators() as u64) as usize;
        Some(ValidatorIndex::new_unchecked(index))
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum CodaOutput {
    // to all validators incl. self (self-delivery comes back via handle_message)
    Broadcast(CodaMessage),
    // stop retransmitting own messages of views < below_view
    Abandon { below_view: View },
    // at most once
    Decide(CodaMetablock),
    // persistent() changed; the caller must persist before releasing later outputs
    PersistChanged,
}
