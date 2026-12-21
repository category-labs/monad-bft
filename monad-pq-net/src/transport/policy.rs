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

use std::sync::{Arc, RwLock};

use monad_leanudp::{FragmentPolicy, IdentityScore};
use monad_mcp_common::spec::ValidatorData as _;
use monad_pq_api::{EpochHandle, NodeId};

// What the transport decides by the node id of a sender. A clone shares the
// state: the transport writes, and the scorer inside the decoder reads.
#[derive(Clone, Default)]
pub struct TransportPolicy(Arc<RwLock<AdjacentEpochs>>);

impl TransportPolicy {
    pub fn advance_epoch(&self, sealed: EpochHandle) {
        let mut epochs = self.0.write().expect("no holder of the lock panics");
        epochs.advance(sealed);
    }
}

// A peer that is no validator cannot fill the pool that the validators use.
impl IdentityScore for TransportPolicy {
    type Identity = NodeId;

    fn score(&self, node: &NodeId) -> FragmentPolicy {
        let epochs = self.0.read().expect("no holder of the lock panics");
        if epochs.has_validator(node) {
            FragmentPolicy::Prioritized
        } else {
            FragmentPolicy::Regular
        }
    }
}

// the last two epochs that the transport was told
#[derive(Default)]
struct AdjacentEpochs {
    newer: Option<EpochHandle>,
    older: Option<EpochHandle>,
}

impl AdjacentEpochs {
    // The epoch before `sealed` stays: its messages are still in flight.
    fn advance(&mut self, sealed: EpochHandle) {
        self.older = self.newer.replace(sealed);
    }

    fn has_validator(&self, node: &NodeId) -> bool {
        let handles = [&self.newer, &self.older];
        let mut known = handles.into_iter().flatten();
        known.any(|epoch| is_validator(node, epoch))
    }
}

// deviation(F-membership): the handle has no query without a slot, so this
// reads the validators of its first slot.
fn is_validator(node: &NodeId, epoch: &EpochHandle) -> bool {
    let Ok(validators) = epoch.validators_at(epoch.slots().start) else {
        return false;
    };
    validators.index_of(node).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{epoch, node};

    #[test]
    fn a_validator_of_the_last_two_epochs_is_prioritized() {
        let policy = TransportPolicy::default();
        let scorer = policy.clone();
        let score = |id: u64| scorer.score(&node(id));
        assert_eq!(score(0), FragmentPolicy::Regular);

        // validators 0, 1, 2
        policy.advance_epoch(epoch(3));
        assert_eq!(score(2), FragmentPolicy::Prioritized);
        assert_eq!(score(3), FragmentPolicy::Regular);

        // validator 2 left, and its epoch is the older of the two
        policy.advance_epoch(epoch(2));
        assert_eq!(score(2), FragmentPolicy::Prioritized);

        policy.advance_epoch(epoch(2));
        assert_eq!(score(2), FragmentPolicy::Regular);
        assert_eq!(score(1), FragmentPolicy::Prioritized);
    }
}
