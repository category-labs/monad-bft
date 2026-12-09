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

use alloy_rlp::{RlpDecodable, RlpEncodable};
use bytes::Bytes;
use monad_mcp_common::{
    SlotLifecycle as McpLifecycle,
    stub::{NodeCredential, ValidatorData},
};
use monad_mcp_da::stub::{DAConfig, DAOutput, DARuntime, ProposalScheme};
use monad_mcp_epoch::stub::election::FixedProposerSchedule;
use monad_pq_api::{
    EpochHandle, Lane, NodeId, Proposal, Slot, Timestamp, TimestampDelta, Tx, da::ProposalEnvelope,
};

// a tiny Cadence wire message
#[derive(Clone, PartialEq, Eq, Debug, RlpEncodable, RlpDecodable)]
pub struct Dummy {
    pub value: u64,
}

pub fn node(id: u64) -> NodeId {
    NodeId::dummy(id)
}

// dummy validators 0..n, where validator i has index i
pub fn epoch(n: u64) -> EpochHandle {
    let election = FixedProposerSchedule::new(vec![node(0)]);
    EpochHandle::new(ValidatorData::dummy(n), election)
}

pub fn tx(nonce: u64) -> Tx {
    Tx {
        sender: [5; 20],
        nonce,
        payload: Bytes::from_static(b"network"),
        sent_at_ns: 0,
        rpc_received_at_ns: 0,
        mempool_admitted_at_ns: 0,
    }
}

// a proposal of `len` bytes of validator 0 in slot 1: the envelope of all the
// chunks of its first hop
pub fn envelope(len: usize) -> ProposalEnvelope {
    let config = DAConfig {
        completed_slot_retention: 2,
        delta: TimestampDelta::from_millis(100),
    };
    let credential = NodeCredential::dummy(0);
    let mut runtime = DARuntime::new(config, &credential, epoch(4));
    let slot = Slot(1);
    let opened = McpLifecycle::Opened {
        slot,
        deadline: Timestamp::from_millis(1_000),
    };
    runtime.handle_slot_lifecycle(opened);
    let proposal = Proposal {
        slot,
        lane: Lane::new_unchecked(0),
        payload: Bytes::from(vec![7; len]),
    };
    runtime.propose(
        ProposalScheme::D33,
        proposal,
        None,
        Timestamp::from_millis(0),
    );
    let mut envelopes = Vec::new();
    while let Some(output) = runtime.poll() {
        if let DAOutput::Send(dissemination) = output {
            envelopes.push(dissemination.message);
        }
    }
    // every chunk of the first hop in one envelope
    let chunks = envelopes.iter().flat_map(ProposalEnvelope::chunks);
    ProposalEnvelope::group(chunks)
        .next()
        .expect("a dissemination")
}
