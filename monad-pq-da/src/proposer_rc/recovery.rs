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

use monad_mcp_common::ValidatorSet;

use super::super::{
    chunk::{ChunkRequest, ChunkRequestType, ChunksSubset},
    instance_rc::MissingChunks,
    send_order::shuffle_sends,
    types::{NodeId, ProposalId, Timestamp, TimestampDelta, ValidatorData},
};

// the pulls for the chunks a proposal still misses: ours from the
// decoded holders, everyone else's from their owners
pub(crate) struct Recovery {
    pid: ProposalId,
    self_id: NodeId,
    // nodes that can derive our chunks: the author, and the validators hinted
    // to have decoded the proposal
    author: NodeId,
    hinted_holders: ValidatorSet,
    // positive voters named by PullRoot, who hold their owned chunks
    voters: ValidatorSet,
    // voters added since the last pull, asked once without the full retry
    fresh: ValidatorSet,
    owners: AskedOwners,
    // widened from a vouched root: the non-voters are asked once at first_pull,
    // without waiting out the voters' retry
    widened: bool,
    first_pull: Timestamp,
    my_chunks_timer: RetryTimer,
    your_chunks_timer: RetryTimer,
}

// the owners asked for their chunks
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum AskedOwners {
    // the pinned proposal: every owner
    All,
    // a vouched rival: only its positive voters
    Voters,
}

impl Recovery {
    pub(crate) fn new(
        pid: ProposalId,
        author: NodeId,
        self_id: NodeId,
        first_pull: Timestamp,
        interval: TimestampDelta,
    ) -> Self {
        Self {
            pid,
            self_id,
            author,
            hinted_holders: ValidatorSet::new(),
            voters: ValidatorSet::new(),
            fresh: ValidatorSet::new(),
            owners: AskedOwners::All,
            widened: false,
            first_pull,
            my_chunks_timer: RetryTimer::new(first_pull, interval),
            your_chunks_timer: RetryTimer::new(first_pull, interval),
        }
    }

    // a root named by PullRoot, pulled from its voters at once
    pub(crate) fn vouched(
        pid: ProposalId,
        author: NodeId,
        self_id: NodeId,
        voters: &ValidatorSet,
        now: Timestamp,
        interval: TimestampDelta,
    ) -> Self {
        let mut recovery = Self::new(pid, author, self_id, now, interval);
        recovery.owners = AskedOwners::Voters;
        recovery.voters = *voters;
        recovery
    }

    pub(crate) fn pid(&self) -> ProposalId {
        self.pid
    }

    pub(crate) fn add_decoded_holders(&mut self, holders: &ValidatorSet, now: Timestamp) {
        self.hinted_holders.union_with(holders);
        self.my_chunks_timer.set_due(now);
    }

    // only new voters are asked at once: the old ones' replies may be in flight
    pub(crate) fn vouch(&mut self, voters: &ValidatorSet) {
        for voter in voters {
            if self.voters.insert(voter) {
                self.fresh.insert(voter);
            }
        }
    }

    // the vouched root became the pinned one: ask every owner
    pub(crate) fn widen(&mut self, first_pull: Timestamp) {
        if self.owners == AskedOwners::Voters {
            self.owners = AskedOwners::All;
            self.widened = true;
            self.first_pull = first_pull;
        }
    }

    // `validator_data` is the epoch's that the hints were drawn from
    pub(crate) fn pull(
        &mut self,
        mut missing: MissingChunks,
        now: Timestamp,
        validator_data: &ValidatorData,
    ) -> Vec<(NodeId, ChunkRequest)> {
        let mut requests = Vec::new();
        let mine = missing
            .iter()
            .position(|(owner, _)| *owner == self.self_id)
            .map(|i| missing.remove(i).1);
        if let Some(mine) = mine
            && self.my_chunks_timer.try_fire(now)
        {
            requests.extend(self.ask_decoded_holders(mine, validator_data));
        }
        let fresh = std::mem::take(&mut self.fresh);
        if self.owners == AskedOwners::Voters {
            missing.retain(|(owner, _)| is_in(&self.voters, owner, validator_data));
        }
        if missing.is_empty() {
            return requests;
        }
        if self.your_chunks_timer.try_fire(now) {
            self.widened = false;
            requests.extend(self.ask_owners(missing));
        } else if self.widened && now >= self.first_pull {
            self.widened = false;
            missing.retain(|(owner, _)| {
                !is_in(&self.voters, owner, validator_data) || is_in(&fresh, owner, validator_data)
            });
            requests.extend(self.ask_owners(missing));
        } else if self.owners == AskedOwners::Voters && !fresh.is_empty() {
            missing.retain(|(owner, _)| is_in(&fresh, owner, validator_data));
            requests.extend(self.ask_owners(missing));
        }
        requests
    }

    fn ask_decoded_holders(
        &self,
        mine: ChunksSubset,
        validator_data: &ValidatorData,
    ) -> Vec<(NodeId, ChunkRequest)> {
        use monad_mcp_common::spec::ValidatorData as _;

        let pid = self.pid;
        let kind = ChunkRequestType::MyChunks;
        // in index order, which the shuffle below starts from
        let mut holders = self.hinted_holders;
        if let Some(author) = validator_data.index_of(&self.author) {
            holders.insert(author);
        }
        let mut requests = Vec::new();
        for holder in &holders {
            let subset = mine.clone();
            let holder = *validator_data.node_id(holder);
            requests.push((holder, ChunkRequest { pid, kind, subset }));
        }

        shuffle_sends(&mut requests, &self.pid, &self.self_id);
        requests
    }

    fn ask_owners(&self, theirs: MissingChunks) -> Vec<(NodeId, ChunkRequest)> {
        let pid = self.pid;
        let kind = ChunkRequestType::YourChunks;
        let mut requests = Vec::new();
        for (owner, subset) in theirs {
            requests.push((owner, ChunkRequest { pid, kind, subset }));
        }
        shuffle_sends(&mut requests, &self.pid, &self.self_id);
        requests
    }
}

// a request is repeated only once its round trip has run out
struct RetryTimer {
    due: Timestamp,
    interval: TimestampDelta,
}

impl RetryTimer {
    fn new(due: Timestamp, interval: TimestampDelta) -> Self {
        Self { due, interval }
    }

    fn try_fire(&mut self, now: Timestamp) -> bool {
        if now < self.due {
            return false;
        }
        self.due = now + self.interval;
        true
    }

    fn set_due(&mut self, time: Timestamp) {
        self.due = time;
    }
}

fn is_in(set: &ValidatorSet, owner: &NodeId, validator_data: &ValidatorData) -> bool {
    use monad_mcp_common::spec::ValidatorData as _;

    let owner = validator_data.index_of(owner);
    owner.is_some_and(|owner| set.contains(owner))
}

// before the header the assignment is unknown, so any validator may own chunks we lack
pub(crate) fn everything_missing<'a>(
    validators: impl Iterator<Item = &'a NodeId>,
) -> MissingChunks {
    validators.map(|node| (*node, ChunksSubset::All)).collect()
}
