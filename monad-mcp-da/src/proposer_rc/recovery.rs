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

use monad_mcp_common::{ValidatorSet, spec::ValidatorData as _};

use super::super::{
    instance_rc::Missing,
    message::{ChunksSubset, Pull},
    runtime::DAContext,
    send_order::shuffle_sends,
    types::{NodeId, ProposalId, ProposalScope, Timestamp, TimestampDelta, ValidatorData},
};

// The pulls for what the pinned proposal still lacks: the signed header and
// our chunks from its holders, the chunks of each other owner from that owner.
pub(crate) struct Recovery {
    scope: ProposalScope,
    pid: ProposalId,
    self_id: NodeId,
    // The nodes that hold the signed header and can serve what we lack: the
    // proposer, and the validators that consensus names.
    holders: ValidatorSet,
    // the holders that no pull went to yet
    new_holders: ValidatorSet,
    // nothing is pulled before this time
    first_pull: Timestamp,
    timer: RetryTimer,
}

impl Recovery {
    pub(crate) fn new(
        scope: ProposalScope,
        pid: ProposalId,
        self_id: NodeId,
        holders: ValidatorSet,
        first_pull: Timestamp,
        interval: TimestampDelta,
    ) -> Self {
        Self {
            scope,
            pid,
            self_id,
            holders,
            new_holders: ValidatorSet::new(),
            first_pull,
            timer: RetryTimer::new(first_pull, interval),
        }
    }

    pub(crate) fn pid(&self) -> ProposalId {
        self.pid
    }

    pub(crate) fn has_holder(&self, node: &NodeId, validators: &ValidatorData) -> bool {
        let index = validators.index_of(node);
        index.is_some_and(|index| self.holders.contains(index))
    }

    // A new holder is a new source: the next call of `pull` asks it, and
    // does not wait for the round of the others.
    pub(crate) fn add_holders(&mut self, holders: &ValidatorSet) {
        for holder in holders {
            if self.holders.insert(holder) {
                self.new_holders.insert(holder);
            }
        }
    }

    // One pull for each node that can serve a missing part: for every such
    // node when a round is due, else for the new holders alone.
    // `validators` is the epoch's that the holders were drawn from.
    pub(crate) fn pull(
        &mut self,
        missing: Missing,
        now: Timestamp,
        validators: &ValidatorData,
    ) -> Vec<(NodeId, Pull)> {
        if now < self.first_pull {
            return vec![];
        }
        let round_is_due = self.timer.try_fire(now);
        // a round goes to every holder, the new ones included
        let new_holders = std::mem::take(&mut self.new_holders);
        if !round_is_due && new_holders.is_empty() {
            return vec![];
        }
        let Missing {
            signed_header,
            mine,
            theirs,
        } = missing;

        // in index order, which the shuffle below starts from
        let mut pulls = Vec::new();
        for holder in &self.holders {
            let is_asked = round_is_due || new_holders.contains(holder);
            let holder = *validators.node_id(holder);
            if is_asked && holder != self.self_id {
                let pull = self.ask(signed_header, mine.clone(), ChunksSubset::None);
                pulls.push((holder, pull));
            }
        }
        for (owner, yours) in theirs {
            match pulls.iter_mut().find(|(node, _)| *node == owner) {
                Some((_, pull)) => pull.yours = yours,
                None if round_is_due => {
                    pulls.push((owner, self.ask(false, ChunksSubset::None, yours)));
                }
                None => {}
            }
        }

        for (_, pull) in &mut pulls {
            fit_one_frame(pull);
        }
        pulls.retain(|(_, pull)| pull.is_well_formed());
        shuffle_sends(&mut pulls, &self.pid, &self.self_id);
        pulls
    }

    fn ask(&self, signed_header: bool, mine: ChunksSubset, yours: ChunksSubset) -> Pull {
        Pull {
            scope: self.scope,
            pid: self.pid,
            signed_header,
            mine,
            yours,
        }
    }
}

// The chunks of the receiver first: an owner always has them, and it has
// ours only after it decoded. The next pull asks for the ids that are left
// out.
fn fit_one_frame(pull: &mut Pull) {
    let yours = std::mem::replace(&mut pull.yours, ChunksSubset::None);
    pull.yours = yours.truncated(Pull::MAX_CHUNK_IDS);
    let left = Pull::MAX_CHUNK_IDS - pull.yours.num_ids();
    let mine = std::mem::replace(&mut pull.mine, ChunksSubset::None);
    pull.mine = mine.truncated(left);
}

// a request is repeated only once its round trip has run out
pub(crate) struct RetryTimer {
    due: Timestamp,
    interval: TimestampDelta,
}

impl RetryTimer {
    pub(crate) fn new(due: Timestamp, interval: TimestampDelta) -> Self {
        Self { due, interval }
    }

    pub(crate) fn try_fire(&mut self, now: Timestamp) -> bool {
        if now < self.due {
            return false;
        }
        self.due = now + self.interval;
        true
    }
}

// Before the first chunk the assignment is unknown, so every validator may
// own chunks that we lack.
pub(crate) fn everything_missing(context: &DAContext) -> Missing {
    let validators = &context.validator_data;
    let mut theirs = Vec::new();
    for index in validators.indices() {
        let node = validators.node_id(index);
        if *node != context.self_id {
            theirs.push((*node, ChunksSubset::All));
        }
    }
    Missing {
        signed_header: true,
        mine: ChunksSubset::All,
        theirs,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{
        super::super::{
            chunk::WireChunkId,
            test_util::{NOW, SLOT, context, proposal_chunks, timing},
            types::Lane,
        },
        *,
    };

    // a recovery whose holders are the proposer and these validators
    fn recovery(holders: &[u64]) -> Recovery {
        let context = context();
        let (header, _) = proposal_chunks(&context, 1);
        let mut indices = ValidatorSet::new();
        for id in holders.iter().chain(&[0]) {
            let node = NodeId::dummy(*id);
            indices.extend(context.validator_data.index_of(&node));
        }
        Recovery::new(
            ProposalScope::new(SLOT, Lane::new_unchecked(0)),
            header.pid(),
            context.self_id,
            indices,
            NOW + timing().pull_delay,
            timing().pull_interval,
        )
    }

    fn ids(ids: impl IntoIterator<Item = WireChunkId>) -> ChunksSubset {
        ChunksSubset::Narrowed(BTreeSet::from_iter(ids))
    }

    // the missing parts of the test: the header, our chunk 2, validator 3's chunk 5
    fn missing() -> Missing {
        Missing {
            signed_header: true,
            mine: ids([2]),
            theirs: vec![(NodeId::dummy(3), ids([5]))],
        }
    }

    fn sorted(mut pulls: Vec<(NodeId, Pull)>) -> Vec<(NodeId, bool, ChunksSubset, ChunksSubset)> {
        pulls.sort_by_key(|(node, _)| *node);
        let mut sorted = Vec::new();
        for (node, pull) in pulls {
            sorted.push((node, pull.signed_header, pull.mine, pull.yours));
        }
        sorted
    }

    #[test]
    fn a_holder_is_asked_for_the_header_and_our_chunks_and_an_owner_for_its_own() {
        let validators = context().validator_data;
        let first = NOW + timing().pull_delay;
        let none = ChunksSubset::None;

        // validator 3 is a holder and an owner, validator 2 only a holder
        let mut recovery = recovery(&[2, 3]);
        let pulls = sorted(recovery.pull(missing(), first, &validators));
        let expected = vec![
            (NodeId::dummy(0), true, ids([2]), none.clone()),
            (NodeId::dummy(2), true, ids([2]), none.clone()),
            (NodeId::dummy(3), true, ids([2]), ids([5])),
        ];
        assert_eq!(pulls, expected);

        // the proposer alone serves the header and our chunks
        let mut recovery = self::recovery(&[]);
        let pulls = sorted(recovery.pull(missing(), first, &validators));
        let expected = vec![
            (NodeId::dummy(0), true, ids([2]), none.clone()),
            (NodeId::dummy(3), false, none, ids([5])),
        ];
        assert_eq!(pulls, expected);
    }

    #[test]
    fn pulls_start_at_the_first_pull_time_and_repeat_at_the_interval() {
        let validators = context().validator_data;
        let first = NOW + timing().pull_delay;
        let mut recovery = recovery(&[2]);

        assert!(recovery.pull(missing(), NOW, &validators).is_empty());
        assert!(!recovery.pull(missing(), first, &validators).is_empty());
        // half the interval later
        let early = first + timing().pull_delay;
        assert!(recovery.pull(missing(), early, &validators).is_empty());
        let again = first + timing().pull_interval;
        assert!(!recovery.pull(missing(), again, &validators).is_empty());
    }

    #[test]
    fn a_new_holder_is_asked_at_once_and_alone() {
        let validators = context().validator_data;
        let first = NOW + timing().pull_delay;
        let holder = |id| {
            let index = validators.index_of(&NodeId::dummy(id));
            ValidatorSet::from_iter(index)
        };
        let none = ChunksSubset::None;

        // before the first pull time a new holder waits for the first round
        let mut recovery = recovery(&[2]);
        recovery.add_holders(&holder(3));
        assert!(recovery.pull(missing(), NOW, &validators).is_empty());
        assert_eq!(recovery.pull(missing(), first, &validators).len(), 3);

        // a known holder does not make a pull due
        let soon = first + TimestampDelta::from_millis(1);
        recovery.add_holders(&holder(3));
        assert!(recovery.pull(missing(), soon, &validators).is_empty());

        // between two rounds only the new holder is asked. Validator 3 is
        // also an owner, validator 2 is not.
        let mut recovery = self::recovery(&[]);
        assert_eq!(recovery.pull(missing(), first, &validators).len(), 2);
        recovery.add_holders(&holder(3));
        let pulls = sorted(recovery.pull(missing(), soon, &validators));
        assert_eq!(pulls, vec![(NodeId::dummy(3), true, ids([2]), ids([5]))]);
        recovery.add_holders(&holder(2));
        let pulls = sorted(recovery.pull(missing(), soon, &validators));
        assert_eq!(pulls, vec![(NodeId::dummy(2), true, ids([2]), none)]);
        assert!(recovery.pull(missing(), soon, &validators).is_empty());
    }

    #[test]
    fn a_pull_names_the_ids_that_fit_one_frame_and_the_receivers_own_first() {
        let validators = context().validator_data;
        let first = NOW + timing().pull_delay;
        let max = Pull::MAX_CHUNK_IDS as WireChunkId;
        // more of our own chunks are missing than one frame holds
        let missing = Missing {
            signed_header: false,
            mine: ids(0..max + 50),
            theirs: vec![(NodeId::dummy(0), ids(1000..1010))],
        };

        let mut recovery = recovery(&[]);
        let pulls = recovery.pull(missing, first, &validators);
        let [(_, pull)] = &pulls[..] else {
            panic!("one pull, to the proposer");
        };
        assert!(pull.is_well_formed());
        assert_eq!(pull.yours, ids(1000..1010));
        assert_eq!(pull.mine, ids(0..max - 10));
    }

    #[test]
    fn before_the_first_chunk_everything_is_missing_from_every_validator() {
        let context = context();
        let missing = everything_missing(&context);
        assert!(missing.signed_header);
        assert_eq!(missing.mine, ChunksSubset::All);
        let owners: Vec<NodeId> = missing.theirs.iter().map(|(node, _)| *node).collect();
        assert_eq!(owners, [0, 2, 3].map(NodeId::dummy));
    }
}
