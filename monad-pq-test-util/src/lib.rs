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

//! Test helpers shared by the tests of the monad-pq crates (dev-only).
//! It depends on the mcp crates only, so monad-pq-api's tests can use it.

use std::{collections::BTreeSet, sync::Arc};

use bytes::Bytes;
use monad_mcp_cadence::stub::types::{ProposalId, SignedProposalHeader};
use monad_mcp_common::{
    ProposalScope,
    stub::{
        KeyPair, LeanSigProposalKeyPair, NodeCredential, NodeId, Scheme, SecpProposalKeyPair,
        Stake, TransportKeyPair, ValidatorData,
    },
};
use monad_mcp_da::stub::FirstHopDissemination;
use monad_mcp_epoch::stub::{EpochHandle, election::FixedProposerSchedule};

// the scheme of every header built here, the PQ node's default
pub const SCHEME: Scheme = Scheme::D33LeanSig;

pub fn pid(byte: u8) -> ProposalId {
    alloy_rlp::decode_exact(alloy_rlp::encode([byte; 32])).expect("32 bytes")
}

pub fn epoch_with(n: u64, proposers: u64) -> EpochHandle {
    let proposers = (0..proposers.min(n)).map(NodeId::dummy).collect();
    EpochHandle::new(
        ValidatorData::dummy(n),
        FixedProposerSchedule::new(proposers),
    )
}

// dummy validator i with stake stakes[i]; the first `proposers` propose
pub fn epoch_with_stakes(stakes: &[u64], proposers: u64) -> EpochHandle {
    use monad_mcp_common::spec::KeyPair as _;

    let nodes = (0..stakes.len() as u64).map(NodeId::dummy);
    let valset = nodes
        .clone()
        .zip(stakes)
        .map(|(node, stake)| (node, Stake::from(*stake)))
        .collect();
    let mapping = nodes.map(|node| (node, node.keypair().pubkey())).collect();
    let proposers = (0..proposers.min(stakes.len() as u64))
        .map(NodeId::dummy)
        .collect();
    EpochHandle::new(
        ValidatorData::new(valset, mapping),
        FixedProposerSchedule::new(proposers),
    )
}

// n dummy validators (validator i is node i), two lanes
pub fn epoch_of(n: u64) -> EpochHandle {
    epoch_with(n, 2)
}

pub fn single_proposer_epoch(n: u64) -> EpochHandle {
    epoch_with(n, 1)
}

// L42, L43 of Coda: whether an instance in view `current` keeps its own
// messages of source view `view`, by the source views of those it recorded
pub fn keeps_own_view(current: u64, recorded: impl Iterator<Item = u64>, view: u64) -> bool {
    let future: BTreeSet<_> = recorded.filter(|recorded| *recorded > current).collect();
    let lowest = future.iter().nth_back(1);
    view == current || view > current && lowest.is_none_or(|lowest| view >= *lowest)
}

// the stub credential of `node`: its proposal keys derive from the node id
pub fn credential(node: NodeId) -> NodeCredential {
    NodeCredential {
        node_id: node,
        transport_key: Arc::new(TransportKeyPair::dummy(node)),
        // unused by proposals
        vote_key: Arc::new(KeyPair::dummy(0)),
        secp_proposal_key: Arc::new(SecpProposalKeyPair::dummy(node)),
        leansig_proposal_key: Arc::new(LeanSigProposalKeyPair::dummy(node)),
    }
}

// the d33 header `author` signs over `payload` at `scope`, as its DA builds it
pub fn header_by(
    author: NodeId,
    epoch: &EpochHandle,
    scope: ProposalScope,
    payload: &Bytes,
) -> SignedProposalHeader {
    let validators = epoch.validators_at(scope.slot).expect("in the epoch");
    FirstHopDissemination::build(SCHEME, scope, payload, &credential(author), &validators)
        .expect("fits d33")
        .signed_header_msg()
        .signed_header
}

// the header of the lane's proposer
pub fn header(epoch: &EpochHandle, scope: ProposalScope, payload: &Bytes) -> SignedProposalHeader {
    let proposers = epoch.proposers_at(scope.slot).expect("in the epoch");
    let author = proposers.proposer(scope.lane).expect("a proposer");
    header_by(author, epoch, scope, payload)
}
