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

// A round asks only a few holders for the signed header and our chunks:
// every holder that decoded answers with the same ones.
const WHOLE_PULL_FANOUT: usize = 3;

// The pulls for what a pinned proposal still lacks. Only its holders are
// asked: each for its own chunks, and some for the signed header and ours.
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
    // how many holders the rounds asked for the signed header and our chunks
    whole_asks: usize,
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
            new_holders: holders,
            holders,
            first_pull,
            timer: RetryTimer::new(first_pull, interval),
            whole_asks: 0,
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

    // One pull for each holder that can serve a missing part. A new holder
    // is asked for all of it at once. A round asks every holder for its own
    // chunks, and the next few holders for the signed header and ours.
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
        let mut asked_whole = std::mem::take(&mut self.new_holders);
        if !round_is_due && asked_whole.is_empty() {
            return vec![];
        }
        if round_is_due {
            asked_whole.union_with(&self.next_whole_asks(validators));
        }
        let Missing {
            signed_header,
            mine,
            theirs,
        } = missing;

        // in index order, which the shuffle below starts from
        let mut pulls = Vec::new();
        for holder in &asked_whole {
            let holder = *validators.node_id(holder);
            if holder != self.self_id {
                let pull = self.ask(signed_header, mine.clone(), ChunksSubset::None);
                pulls.push((holder, pull));
            }
        }
        for (owner, yours) in theirs {
            match pulls.iter_mut().find(|(node, _)| *node == owner) {
                Some((_, pull)) => pull.yours = yours,
                None if round_is_due && self.has_holder(&owner, validators) => {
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

    // The next holders of a round, in this node's send order, which goes
    // around.
    fn next_whole_asks(&mut self, validators: &ValidatorData) -> ValidatorSet {
        let mut order = Vec::new();
        for holder in &self.holders {
            if *validators.node_id(holder) != self.self_id {
                order.push(holder);
            }
        }
        shuffle_sends(&mut order, &self.pid, &self.self_id);

        let mut asked = ValidatorSet::new();
        for _ in 0..WHOLE_PULL_FANOUT.min(order.len()) {
            asked.insert(order[self.whole_asks % order.len()]);
            self.whole_asks += 1;
        }
        asked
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
            test_util::{NOW, SLOT, context, context_for, proposal_chunks, timing},
            types::Lane,
        },
        *,
    };

    // a recovery whose holders are the proposer and these validators
    fn recovery(holders: &[u64]) -> Recovery {
        recovery_of(&context().validator_data, holders)
    }

    fn recovery_of(validators: &ValidatorData, holders: &[u64]) -> Recovery {
        let context = context();
        let (header, _) = proposal_chunks(&context, 1);
        let mut indices = ValidatorSet::new();
        for id in holders.iter().chain(&[0]) {
            let node = NodeId::dummy(*id);
            indices.extend(validators.index_of(&node));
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
    fn only_a_holder_is_asked_for_the_header_our_chunks_and_its_own() {
        let validators = context().validator_data;
        let first = NOW + timing().pull_delay;
        let none = ChunksSubset::None;

        // validator 3 is a holder that owns a missing chunk
        let mut recovery = recovery(&[2, 3]);
        let pulls = sorted(recovery.pull(missing(), first, &validators));
        let expected = vec![
            (NodeId::dummy(0), true, ids([2]), none.clone()),
            (NodeId::dummy(2), true, ids([2]), none.clone()),
            (NodeId::dummy(3), true, ids([2]), ids([5])),
        ];
        assert_eq!(pulls, expected);

        // validator 3 is no holder: nobody is asked for its chunk
        let mut recovery = self::recovery(&[]);
        let pulls = sorted(recovery.pull(missing(), first, &validators));
        assert_eq!(pulls, vec![(NodeId::dummy(0), true, ids([2]), none)]);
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

        // between two rounds only the new holder is asked. Validator 3
        // owns a missing chunk, validator 2 does not.
        let mut recovery = self::recovery(&[]);
        assert_eq!(recovery.pull(missing(), first, &validators).len(), 1);
        recovery.add_holders(&holder(3));
        let pulls = sorted(recovery.pull(missing(), soon, &validators));
        assert_eq!(pulls, vec![(NodeId::dummy(3), true, ids([2]), ids([5]))]);
        recovery.add_holders(&holder(2));
        let pulls = sorted(recovery.pull(missing(), soon, &validators));
        assert_eq!(pulls, vec![(NodeId::dummy(2), true, ids([2]), none)]);
        assert!(recovery.pull(missing(), soon, &validators).is_empty());
    }

    #[test]
    fn a_round_asks_each_holder_for_its_own_chunks_and_three_for_the_rest() {
        let context = context_for(NodeId::dummy(1), 8);
        let validators = context.validator_data;
        let first = NOW + timing().pull_delay;
        let others = [0, 2, 3, 4, 5, 6, 7];
        let mut recovery = recovery_of(&validators, &others);
        // each holder owns one missing chunk
        let owned = |id: u64| (NodeId::dummy(id), ids([id as WireChunkId]));
        let missing = || Missing {
            signed_header: true,
            mine: ids([1]),
            theirs: others.map(owned).to_vec(),
        };
        // the holders that a round asks for the signed header and our chunk
        let mut asked_whole = |now| {
            let pulls = recovery.pull(missing(), now, &validators);
            assert_eq!(pulls.len(), others.len());
            let mut whole = Vec::new();
            for (node, pull) in pulls {
                assert_ne!(pull.yours, ChunksSubset::None);
                assert_eq!(pull.signed_header, pull.mine != ChunksSubset::None);
                if pull.signed_header {
                    whole.push(node);
                }
            }
            whole
        };

        // the first pull asks every holder for everything
        assert_eq!(asked_whole(first).len(), others.len());

        // the later rounds go around the holders, three at a time
        let interval = timing().pull_interval;
        let second = asked_whole(first + interval);
        let third = asked_whole(first + interval * 2);
        assert_eq!((second.len(), third.len()), (3, 3));
        assert!(second.iter().all(|node| !third.contains(node)));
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
