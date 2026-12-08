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

//! An equivocating proposer, as in tests/scenarios/equivocation.rs: in a
//! target slot it builds two roots, r1 (the honest payload) and r2 (its
//! last byte flipped), and sends r1's chunks to one group of validators
//! and r2's to the other.

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use monad_mcp_common::{Inbound, Outbound, Proposal, Recipients, Slot, Timestamp};
use monad_mcp_node::{component::ProposingOutput, network::NetworkInput};
use monad_pq_node::{
    common::NodeId,
    component::PqDAInput,
    da::{self, AuthoredProposal, Dissemination, ProposalScheme},
    router::{PqEffect, PqNodeRouter, PqRouted},
    wire::PqAppMessage,
};

use crate::harness::node_config;

// every `every`-th slot in [from, to) where `who` holds a lane
pub fn lane_slots(seed: u64, who: u64, n: u64, from: u64, to: u64, every: usize) -> Vec<Slot> {
    let handle = node_config(seed, who, n)
        .base
        .epoch_manager()
        .unwrap()
        .genesis();
    let me = NodeId::dummy(who);
    (from..to)
        .map(Slot)
        .filter(|slot| {
            let set = handle.proposers_at(*slot).unwrap();
            set.iter().any(|(_, proposer)| proposer == Some(me))
        })
        .step_by(every.max(1))
        .collect()
}

fn unix_seconds(now: Timestamp) -> u64 {
    (now.as_nanos() / 1_000_000_000) as u64
}

fn chunks_to(dissemination: Dissemination, keep: impl Fn(&NodeId) -> bool) -> Option<PqRouted> {
    let Outbound {
        mut to,
        message,
        qos,
    } = dissemination;
    to.retain(|node| keep(node));
    if to.is_empty() {
        return None;
    }
    let outbound = Outbound {
        to: Recipients::Nodes(to),
        message: PqAppMessage::Chunk(message),
        qos,
    };
    Some(PqRouted::Network(NetworkInput::Send(outbound)))
}

pub type Equivocated = Arc<Mutex<BTreeSet<Slot>>>;

// the router hook of an equivocator `me`: r2 goes to `gets_r2`, r1 to the
// rest; the slots it equivocated in are added to `done`
pub fn equivocate(
    me: NodeId,
    targets: BTreeSet<Slot>,
    gets_r2: BTreeSet<NodeId>,
    da: da::DAContext,
    done: Equivocated,
) -> impl FnMut(&mut PqNodeRouter, Timestamp, &PqEffect) -> Option<Vec<PqRouted>> + Send {
    move |_, now, effect| {
        let PqEffect::Proposing(ProposingOutput { proposal, .. }) = effect else {
            return None;
        };
        if !targets.contains(&proposal.slot) {
            return None;
        }
        let mut rival = proposal.payload.to_vec();
        *rival.last_mut().expect("a batch is never empty") ^= 0xff;
        let rival = Proposal {
            payload: Bytes::from(rival),
            ..proposal.clone()
        };
        let build = |proposal: &Proposal<Bytes>| {
            AuthoredProposal::build(ProposalScheme::D33, &da, proposal, unix_seconds(now))
                .expect("the payload fits d33")
        };
        let (mut r1, r2) = (build(proposal), build(&rival));
        done.lock().unwrap().insert(proposal.slot);

        let mut routed = Vec::new();
        let own = |message| {
            let inbound = Inbound {
                sender: me,
                message,
            };
            PqRouted::DA(PqDAInput::Envelope(inbound))
        };
        if let Some(envelope) = r1.split_off(&me) {
            routed.push(own(envelope));
        }
        routed.push(own(r1.envelope()));
        for dissemination in r1.into_disseminations() {
            routed.extend(chunks_to(dissemination, |to| !gets_r2.contains(to)));
        }
        for dissemination in r2.into_disseminations() {
            routed.extend(chunks_to(dissemination, |to| gets_r2.contains(to)));
        }
        Some(routed)
    }
}
