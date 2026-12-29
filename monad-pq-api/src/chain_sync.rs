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

use std::{collections::BTreeMap, ops::Range};

use alloy_rlp::{RlpDecodable, RlpEncodable};
use bytes::Bytes;

use crate::{
    EpochHandle, Inbound, Lanes, Metablock, NodeId, Outbound, ProposalId, ProposalScope,
    SignedProposalHeader, Slot, SlotLifecycle, ValidatorSet,
    network::{RepeatKey, Superseding},
};

// R_s := H(R_{s-1} || H(entries_s)), R_{-1} = [0; 32]
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, RlpEncodable, RlpDecodable,
)]
pub struct ChainHash(pub [u8; 32]);

pub enum ChainSyncInput {
    // for counting by stake
    Epoch(EpochHandle),
    // decide when the data are overdue to initiate pulling
    Lifecycle(SlotLifecycle),
    // the pieces: the metablock from Cadence, the proposals from DA
    Commit(Slot, Metablock),
    // DA's resolution, with the header Chain Sync serves along with it
    Resolved(ProposalScope, SignedProposalHeader, Option<Bytes>),
    Received(Inbound<ChainSyncMessage, NodeId>),
    // from State Sync: state through `slot` applied, R_slot = chain_hash; the
    // log restarts at slot + 1 unless already past it. deviation(F-cs-jump)
    Anchor {
        slot: Slot,
        chain_hash: ChainHash,
        // a quorum voted it (ApplyState), not the Ledger's own recovered state
        certified: bool,
    },
}

pub enum ChainSyncOutput {
    Send(Outbound<ChainSyncMessage>),
    // to Cadence, on matching chain votes of more than 2/3 of the stake (F-quorum)
    ChainCert(ChainCert),
    // to Translation, in slot order without gaps
    BlockEntry(BlockEntry),
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct BlockEntry {
    pub slot: Slot,
    pub entries: Metablock,
    // None for an excluded lane, and for an included proposal that does not
    // re-encode to its root (the page's "None proposal")
    pub proposals: Lanes<Option<Bytes>>,
    pub chain_hash: ChainHash,
}

// "Every slot strictly below cap is finalized at the sender, and the chain
// up to cap - 1 hashes to chain_hash." The paper's FinalizedUpTo (§6).
// Cumulative: the hash fixes the chain below every lower cap too, so the
// vote is its sender's vote for each of them (F-cs-cumulative).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, RlpEncodable, RlpDecodable)]
pub struct ChainVote {
    pub cap: Slot,
    pub chain_hash: ChainHash,
}

// deviation(F-cert-local): a post-quantum "strong QC" is a local count of
// matching votes of more than 2/3 of the stake. It names its signers but carries no signatures, so it
// is not transferable: a receiver must count the votes itself.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ChainCert {
    pub vote: ChainVote,
    pub signers: ValidatorSet,
}

// deviation(F-cs-cumulative): the repeat kind of a chain vote. Cadence
// numbers the kinds of its range messages from 0.
pub const CHAIN_VOTE_REPEAT_KIND: u8 = 0x80;

// A chain vote covers the chain from the first slot to its cap, so a later
// vote of the sender replaces the earlier one in the repeater. The sender
// asks for repeats only of a vote above every earlier one of its own.
impl Superseding for ChainSyncMessage {
    fn repeat_key(&self) -> Option<RepeatKey> {
        matches!(self, Self::ChainVote(_)).then_some(RepeatKey {
            kind: CHAIN_VOTE_REPEAT_KIND,
            from: Slot::FIRST,
        })
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ChainSyncMessage {
    // echoed on f+1
    ChainVote(ChainVote),
    // a proposal of a finalized entry that DA has not resolved for too long
    ProposalReq {
        scope: ProposalScope,
        pid: ProposalId,
    },
    // the proposer's header (of the requested pid) and the bytes; None: the
    // proposal is invalid (does not re-encode to its root)
    ProposalResp {
        scope: ProposalScope,
        header: SignedProposalHeader,
        bytes: Option<Bytes>,
    },
    // a chain vote above the local tip
    MetablockReq {
        slots: Range<Slot>,
    },
    MetablockResp {
        metablocks: BTreeMap<Slot, Metablock>,
    },
}
