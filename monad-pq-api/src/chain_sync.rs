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

use std::ops::Range;

use alloy_rlp::{RlpDecodable, RlpEncodable};
use bytes::Bytes;
use monad_mcp_ledger::keccak256;

use crate::{
    EpochHandle, Inbound, Lanes, Metablock, NodeId, Outbound, ProposalId, ProposalScope,
    SignedProposalHeader, Slot, SlotLifecycle, TimestampDelta,
};

// R_s := H(R_{s-1} || H(entries_s)), R_{-1} = [0; 32]
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, RlpEncodable, RlpDecodable,
)]
pub struct ChainHash(pub [u8; 32]);

// the agreed chain below cap; hash = R_{cap-1}
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, RlpEncodable, RlpDecodable)]
pub struct ChainPrefix {
    pub cap: Slot,
    pub hash: ChainHash,
}

impl ChainPrefix {
    pub const GENESIS: ChainPrefix = ChainPrefix {
        cap: Slot::FIRST,
        hash: ChainHash([0; 32]),
    };

    // H(entries_s) is over the metablock's wire RLP (codec)
    pub fn extend(&self, metablock: &Metablock) -> ChainPrefix {
        let entries = keccak256(&alloy_rlp::encode(metablock));
        let hash = ChainHash(keccak256(&[self.hash.0, entries].concat()));
        let cap = self.cap.checked_next().expect("slot overflow");
        ChainPrefix { cap, hash }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, RlpEncodable, RlpDecodable)]
pub struct ChainVote {
    // counted: my log ends here
    pub prefix: ChainPrefix,
    // information only, not hashed: I serve block entries from here up to prefix.cap
    pub held_from: Slot,
}

// stub until QUASI: accepted as checked
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ChainCert {
    pub prefix: ChainPrefix,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct BlockEntry {
    pub slot: Slot,
    pub entries: Metablock,
    // Some for exactly the included lanes
    pub proposals: Lanes<Option<Bytes>>,
    // R_slot
    pub chain_hash: ChainHash,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ChainSyncMessage {
    Vote(ChainVote),
    MetablockReq {
        slots: Range<Slot>,
    },
    // prior: the sender's prefix at slots.start
    MetablockResp {
        prior: ChainPrefix,
        metablocks: Vec<Metablock>,
    },
    ProposalReq {
        scope: ProposalScope,
        pid: ProposalId,
    },
    ProposalResp {
        scope: ProposalScope,
        header: SignedProposalHeader,
        bytes: Bytes,
    },
}

pub enum ChainSyncInput {
    Epoch(EpochHandle),
    // Opened gives the deadlines that make a slot overdue, ExecAgreed bounds the trim
    Lifecycle(SlotLifecycle),
    // from Cadence, in outcome form
    Commit(Slot, Metablock),
    // from DA: valid proposals only
    Resolved(ProposalScope, SignedProposalHeader, Bytes),
    Cert(ChainCert),
    Received(Inbound<ChainSyncMessage, NodeId>),
}

pub enum ChainSyncOutput {
    Send(Outbound<ChainSyncMessage>),
    // CapAgreed
    Lifecycle(SlotLifecycle),
    // to State Sync: no log entry below this slot is held or will be fetched;
    // at boot, at each restart and at each trim
    BlockFloor(Slot),
    // to the ledger, in slot order without gaps above the floor
    BlockEntry(BlockEntry),
}

#[derive(Clone, Debug)]
pub struct ChainSyncConfig {
    // block entries kept for serving, unless ExecAgreed is lower
    pub keep: usize,
    pub vote_refresh: TimestampDelta,
    // recent votes kept for each validator
    pub recent_votes: usize,
    // a slot is overdue this long after its deadline
    pub pull_after: TimestampDelta,
    pub request_timeout: TimestampDelta,
    pub max_proposal_requests: usize,
}

impl ChainSyncConfig {
    // delta: the assumed maximum message delay. deviation(F-cs-defaults):
    // only keep and the refresh interval are fixed values, the rest are guesses
    pub fn new(delta: TimestampDelta) -> Self {
        let deltas = |count: u64| delta.checked_mul(count).expect("in range");
        Self {
            keep: 4_000,
            vote_refresh: deltas(2),
            recent_votes: 32,
            pull_after: deltas(10),
            request_timeout: deltas(10),
            max_proposal_requests: 16,
        }
    }
}
