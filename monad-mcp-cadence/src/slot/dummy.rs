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

use std::{
    collections::{HashSet, VecDeque},
    sync::Arc,
};

use alloy_rlp::{RlpDecodable, RlpEncodable};

use super::{
    Outbound, SlotConsensus, SlotOutput,
    types::{
        EpochHandle, IsVote, KeyPair, NodeId, RepeatUntil, Slot, SlotOutOfBound, SlotScoped,
        TimestampDelta, VoteMsg,
    },
};
use crate::spec::vote::{SigningDomain, assert_signing_prefix};

/// A dummy one-slot, proposal-less algorithm for testing
///
/// 1. On deadline, cast a vote, whether participating or declining.
/// 2. On each received vote, finalize the slot once quorum is met.
pub struct DummySlotConsensus {
    slot: Slot, // only used as FinalizationData
    outputs: VecDeque<SlotOutput<DummySlotConsensus>>,
    config: DummySlotConsensusConfig,
    // it knows no validator set, so it counts distinct senders of a
    // well-formed vote for its slot
    voters: HashSet<NodeId>,
    voted: bool,
}

#[derive(Clone)]
pub struct DummySlotConsensusConfig {
    pub quorum: usize,
    pub key: Arc<KeyPair>,
}

pub struct DummySlotContext {
    slot: Slot,
    config: DummySlotConsensusConfig,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable, RlpDecodable)]
pub struct DummyVote;

pub struct DummyVoteDomain;
const _: () = assert_signing_prefix::<DummyVoteDomain>();

impl SigningDomain for DummyVoteDomain {
    const PREFIX: &'static [u8] = b"\x1Bmonad/cadence/dummy-vote/1\n";
}

impl IsVote for DummyVote {
    type Scope = Slot;
    type SigningDomain = DummyVoteDomain;
}

impl SlotScoped for VoteMsg<DummyVote> {
    fn slot(&self) -> Slot {
        self.scope
    }
}

impl SlotConsensus for DummySlotConsensus {
    type Config = DummySlotConsensusConfig;
    type Context = DummySlotContext;

    type Message = VoteMsg<DummyVote>;
    type Timer = ();
    type OptimisticCommitData = ();
    type FinalizationData = ();
    type LocalIn = ();
    type LocalOut = ();

    // it reads no epoch: its context is the config and the slot
    fn context_at(
        config: &Self::Config,
        slot: Slot,
        _epoch_handle: &EpochHandle,
    ) -> Result<DummySlotContext, SlotOutOfBound> {
        let config = config.clone();
        Ok(DummySlotContext { slot, config })
    }

    fn new(context: DummySlotContext) -> Self {
        let DummySlotContext { slot, config } = context;
        Self {
            slot,
            config,
            voters: HashSet::new(),
            voted: false,
            outputs: VecDeque::new(),
        }
    }

    fn participate(&mut self, _late_by: TimestampDelta) {}

    fn handle_deadline(&mut self) {
        if std::mem::replace(&mut self.voted, true) {
            return;
        }
        let vote = VoteMsg::new_signed(self.slot, DummyVote, &self.config.key);
        let outbound = Outbound::broadcast(vote);
        let outbound = outbound.repeat_until(RepeatUntil::Commit(self.slot));
        self.outputs.push_back(SlotOutput::Send(outbound));
    }

    fn handle_timer(&mut self, _timer: Self::Timer) {
        // no timers in this dummy implementation
    }

    fn handle_message(&mut self, sender: NodeId, vote: VoteMsg<DummyVote>) {
        use monad_mcp_common::spec::Signature as _;

        assert!(vote.scope == self.slot);
        if !vote.signature.is_well_formed() || !self.voters.insert(sender) {
            return;
        }
        if self.voters.len() == self.config.quorum {
            self.outputs.push_back(SlotOutput::Finalize(()));
        }
    }

    fn poll(&mut self) -> Option<SlotOutput<Self>> {
        self.outputs.pop_front()
    }
}
