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

//! What one slot instance knows from the start: this validator, and the
//! validators and the proposers of the slot.

use std::sync::Arc;

use monad_mcp_common::{
    spec::ValidatorData as _,
    stub::{KeyPair, NodeCredential, PubKey, ValidatorData},
};
use monad_mcp_epoch::stub::{EpochHandle, SlotOutOfBound, election::ProposerSet};
use monad_pq_api::{
    Entry, Lane, Lanes, NodeId, Slot, TimestampDelta, ValidatorIndex, ValidatorSet,
};
use monad_pq_coda::{CodaConfig, Quorums};

#[derive(Clone)]
pub struct ChorusConfig {
    // capital Delta of the paper
    pub delta: TimestampDelta,
    pub credential: NodeCredential,
}

pub struct ChorusContext {
    pub(super) slot: Slot,
    pub(super) delta: TimestampDelta,
    pub(super) me: ValidatorIndex,
    pub(super) key: Arc<KeyPair>,
    // "2f+1" and "f+1" of the paper, by stake
    pub(super) quorums: Quorums,
    validators: Arc<ValidatorData>,
    proposers: ProposerSet,
}

impl ChorusContext {
    pub(super) fn at(
        config: &ChorusConfig,
        slot: Slot,
        epoch_handle: &EpochHandle,
    ) -> Result<Self, SlotOutOfBound> {
        let validators = epoch_handle.validators_at(slot)?;
        let proposers = epoch_handle.proposers_at(slot)?;
        let me = validators
            .index_of(&config.credential.node_id)
            .expect("this node is a validator of the slot");
        Ok(Self {
            slot,
            delta: config.delta,
            me,
            key: config.credential.vote_key.clone(),
            quorums: Quorums::new(validators.clone()),
            validators,
            proposers,
        })
    }

    pub(super) fn validator(&self, node: &NodeId) -> Option<ValidatorIndex> {
        self.validators.index_of(node)
    }

    pub(super) fn vote_key(&self, validator: ValidatorIndex) -> &PubKey {
        self.validators.vote_key(validator)
    }

    // the validators of the set that this node can pull from
    pub(super) fn others(&self, mut validators: ValidatorSet) -> ValidatorSet {
        validators.remove(self.me);
        validators
    }

    pub(super) fn all_others(&self) -> ValidatorSet {
        self.others(ValidatorSet::full(self.validators.len()))
    }

    pub(super) fn num_lanes(&self) -> usize {
        self.proposers.num_lanes()
    }

    pub(super) fn has_proposer(&self, lane: Lane) -> bool {
        self.proposers.proposer(lane).is_some()
    }

    // whether a message may name the entry on the lane; false out of range
    pub(super) fn may_name(&self, lane: Lane, entry: Entry) -> bool {
        usize::from(lane) < self.num_lanes() && (entry.is_excluded() || self.has_proposer(lane))
    }

    // one entry for each lane, and a root only where there is a proposer
    pub(super) fn is_well_formed<T>(
        &self,
        entries: &Lanes<T>,
        named: impl Fn(&T) -> Entry,
    ) -> bool {
        let mut lanes = entries.indexed_iter();
        entries.size() == self.num_lanes()
            && lanes.all(|(lane, entry)| self.may_name(lane, named(entry)))
    }

    pub(super) fn coda_config(&self) -> CodaConfig {
        CodaConfig {
            quorums: self.quorums.clone(),
            me: self.me,
            delta: self.delta,
        }
    }
}
