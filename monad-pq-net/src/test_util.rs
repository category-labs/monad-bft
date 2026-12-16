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
use monad_mcp_common::{SlotScoped, stub::ValidatorData};
use monad_mcp_da::stub::FirstHopDissemination;
use monad_mcp_epoch::stub::election::FixedProposerSchedule;
use monad_pq_api::{
    EpochHandle, Lane, NodeId, ProposalScope, Slot, Tx,
    da::{Dissemination, Scheme, SignedHeaderMsg},
};
use monad_pq_test_util::credential;

// a tiny Cadence wire message
#[derive(Clone, PartialEq, Eq, Debug, RlpEncodable, RlpDecodable)]
pub struct Dummy {
    pub value: u64,
}

// its value doubles as its slot
impl SlotScoped for Dummy {
    fn slot(&self) -> Slot {
        Slot(self.value)
    }
}

// a value from 100 on is a run that starts at slot value / 100
impl monad_pq_api::network::Superseding for Dummy {
    fn repeat_key(&self) -> Option<monad_pq_api::network::RepeatKey> {
        (self.value >= 100).then_some(monad_pq_api::network::RepeatKey {
            kind: 0,
            from: Slot(self.value / 100),
        })
    }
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

// the first hop of validator 0's proposal of `len` bytes in slot 1, lane 0
fn first_hop(scheme: Scheme, len: usize) -> FirstHopDissemination {
    let scope = ProposalScope::new(Slot(1), Lane::new_unchecked(0));
    let validators = epoch(4).validators_at(scope.slot).expect("in the epoch");
    let payload = Bytes::from(vec![7; len]);
    FirstHopDissemination::build(scheme, scope, &payload, &credential(node(0)), &validators)
        .expect("fits d33")
}

// every chunk of that proposal under its unsigned header
pub fn dissemination(len: usize) -> Dissemination {
    first_hop(Scheme::D33LeanSig, len).whole()
}

// the proposer's signed header of that proposal
pub fn signed_header(scheme: Scheme) -> SignedHeaderMsg {
    first_hop(scheme, 3000).signed_header_msg()
}
