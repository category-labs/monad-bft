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

use alloy_rlp::{RlpDecodable, RlpEncodable};

use super::{
    super::{
        super::{super::message::Outbound, types::TimestampDelta},
        IdOf, MVBAOutput, MvbaEntries, ValidateInput, Votable,
    },
    TimerEvent,
};

/// How often outstanding block requests are re-broadcast: one full
/// request/response round trip
const BLOCK_RETRANSMIT_DELTAS: u64 = 2;

#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable, RlpDecodable)]
pub(crate) struct BlockRequestMsg<E: MvbaEntries> {
    pub id: IdOf<E>,
    pub entries: E,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable, RlpDecodable)]
pub struct BlockResponseMsg<V: Votable> {
    pub id: IdOf<V::Entries>,
    pub block: V,
}

/// The blocks this instance holds, and the ones it is waiting for
pub(crate) struct BlockStore<V: Votable> {
    id: IdOf<V::Entries>,
    /// How long an unanswered request waits before it is re-sent
    retransmit_timeout: TimestampDelta,
    /// Blocks held, keyed by the entries that identify them
    known: HashMap<V::Entries, V>,
    /// `Accepted_i`: entries this validator sent a Prepare on. A certificate
    /// over them can surface in any later view, so their blocks outlive `gc`
    accepted: HashSet<V::Entries>,
    /// Entries requested with no valid response back yet. Each carries its own
    /// [`super::TimerEvent::BlockRetransmit`], keyed by the very entries it
    /// asks for, so no arming state is tracked here: a fire that finds its
    /// entries gone is one whose timer is already dead
    pending: HashSet<V::Entries>,
}

impl<V: ValidateInput + Votable> BlockStore<V> {
    pub(crate) fn new(id: IdOf<V::Entries>, delta: TimestampDelta) -> Self {
        Self {
            id,
            retransmit_timeout: delta
                .checked_mul(BLOCK_RETRANSMIT_DELTAS)
                .expect("block retransmit timeout overflows the timestamp range"),
            known: HashMap::new(),
            accepted: HashSet::new(),
            pending: HashSet::new(),
        }
    }

    pub(crate) fn remember(&mut self, block: V) {
        let entries = block.entries();
        self.pending.remove(&entries);
        self.known.insert(entries, block);
    }

    /// [`BlockStore::remember`] for a block this validator is about to send a
    /// Prepare on: held until the instance is dropped
    pub(crate) fn accept(&mut self, block: V) {
        self.accepted.insert(block.entries());
        self.remember(block);
    }

    pub(crate) fn get(&self, entries: &V::Entries) -> Option<&V> {
        self.known.get(entries)
    }

    /// Ask for the block behind `entries`: the request, and the timer that
    /// keeps re-sending it. Empty when the block is held or a request is
    /// already outstanding
    pub(crate) fn want<M>(
        &mut self,
        entries: &V::Entries,
    ) -> impl Iterator<Item = MVBAOutput<M, TimerEvent<V>>>
    where
        M: From<BlockRequestMsg<V::Entries>>,
    {
        let fresh = !self.known.contains_key(entries) && self.pending.insert(entries.clone());
        fresh.then(|| self.fetch(entries)).into_iter().flatten()
    }

    /// One block's retransmit timer fired. Re-sends that request and re-arms,
    /// or lets the timer die when the block arrived or the want was dropped
    pub(crate) fn on_retransmit_timer<M>(
        &self,
        entries: &V::Entries,
    ) -> impl Iterator<Item = MVBAOutput<M, TimerEvent<V>>>
    where
        M: From<BlockRequestMsg<V::Entries>>,
    {
        self.pending
            .contains(entries)
            .then(|| self.fetch(entries))
            .into_iter()
            .flatten()
    }

    /// A request for `entries` and the timer that re-drives it. One arming is
    /// live per pending entry: re-arming replaces, since the event is the key
    fn fetch<M>(&self, entries: &V::Entries) -> [MVBAOutput<M, TimerEvent<V>>; 2]
    where
        M: From<BlockRequestMsg<V::Entries>>,
    {
        let request = BlockRequestMsg {
            id: self.id,
            entries: entries.clone(),
        };
        [
            MVBAOutput::Send(Outbound::broadcast(request.into())),
            MVBAOutput::ScheduleTimer {
                duration: self.retransmit_timeout,
                timer_event: TimerEvent::BlockRetransmit(entries.clone()),
            },
        ]
    }

    pub(crate) fn handle_request(
        &self,
        request: &BlockRequestMsg<V::Entries>,
    ) -> Option<BlockResponseMsg<V>> {
        if request.id != self.id {
            return None;
        }

        Some(BlockResponseMsg {
            id: self.id,
            block: self.get(&request.entries)?.clone(),
        })
    }

    pub(crate) fn handle_response(
        &mut self,
        response: BlockResponseMsg<V>,
        context: &V::Context,
    ) -> bool {
        if response.id != self.id {
            return false;
        }

        let entries = response.block.entries();
        if !self.pending.contains(&entries) {
            return false;
        }

        if !response.block.validate(context) {
            return false;
        }

        self.pending.remove(&entries);
        self.known.insert(entries, response.block);
        true
    }

    /// Drop everything unreachable from `keep` and never accepted. A want that
    /// is still live is re-registered on the next pass through the state machine
    pub(crate) fn gc(&mut self, keep: &HashSet<V::Entries>) {
        let accepted = &self.accepted;
        self.known
            .retain(|entries, _| keep.contains(entries) || accepted.contains(entries));
        self.pending.retain(|entries| keep.contains(entries));
    }
}
