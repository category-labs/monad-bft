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

use std::collections::BTreeMap;

use bytes::Bytes;
use monad_mcp_common::spec::ProposalKeyPair as _;

use super::{
    layout::ProposalLayout,
    message::Dissemination,
    scheme::{Encoded, MerkleFrontier},
    types::{
        NodeId, ProposalHeader, ProposalKeyPair, ProposalScope, ProposalSignature, Scheme,
        SignedProposalHeader, ValidatorData,
    },
    wire::SignedHeaderMsg,
};

// A proposal that its proposer encoded and signed: the signed header
// message for every validator, and each chunk for the validator that owns it.
pub struct FirstHopDissemination {
    layout: ProposalLayout,
    sig: ProposalSignature,
    frontier: MerkleFrontier,
    encoded: Box<dyn Encoded + Send>,
}

impl FirstHopDissemination {
    // None: no tree fits the message among the validators
    pub fn build(
        scheme: Scheme,
        scope: ProposalScope,
        message: &Bytes,
        key: &ProposalKeyPair,
        proposer: &NodeId,
        validators: &ValidatorData,
    ) -> Option<Self> {
        let (layout, encoded) =
            ProposalLayout::encode(message, scheme, scope, proposer, validators)?;
        Some(Self::new(layout, encoded, key))
    }

    // signs the header over the encoding
    pub(crate) fn new(
        layout: ProposalLayout,
        encoded: Box<dyn Encoded + Send>,
        key: &ProposalKeyPair,
    ) -> Self {
        let sig = key.sign(layout.pid().as_bytes());
        let frontier = encoded.frontier();
        Self {
            layout,
            sig,
            frontier,
            encoded,
        }
    }

    pub fn header(&self) -> &ProposalHeader {
        self.layout.header()
    }

    pub fn signed_header_msg(&self) -> SignedHeaderMsg {
        let signed_header = SignedProposalHeader {
            header: self.header().clone(),
            sig: self.sig,
        };
        SignedHeaderMsg {
            signed_header,
            frontier: self.frontier.clone(),
        }
    }

    // Every validator but the proposer gets the signed header message, also
    // one that owns no chunk.
    pub fn signed_header_recipients(&self) -> Vec<NodeId> {
        let assignment = self.layout.assignment();
        let proposer = assignment.author();
        let others = assignment.nodes().filter(|(index, _)| *index != proposer);
        others.map(|(_, node)| *node).collect()
    }

    // every chunk, for the DA of the proposer
    pub fn whole(&self) -> Dissemination {
        let assignment = self.layout.assignment();
        let mut chunks = Vec::with_capacity(assignment.num_chunks());
        for chunk_id in assignment.chunk_ids() {
            let data = self.encoded.chunk_data(chunk_id);
            chunks.push((chunk_id.to_wire(), data));
        }
        Dissemination {
            header: self.header().clone(),
            chunks,
        }
    }

    // The first hop: for each other validator that owns chunks, its chunks
    // in id order. The validators of `order` come first, in that order
    // (docs/0005 §5.5), then the others in assignment order. An id in
    // `order` that gets no chunks is ignored, and a repeated id keeps its
    // first place.
    pub fn into_disseminations(self, order: &[NodeId]) -> Vec<(NodeId, Dissemination)> {
        let assignment = self.layout.assignment();
        let proposer = assignment.author();
        let mut by_owner = assignment.by_node(|_| Vec::new());
        for chunk_id in assignment.chunk_ids() {
            let owner = assignment.routing(chunk_id).owner_index();
            // the DA of the proposer relays the chunks that the proposer owns
            if owner != proposer {
                let data = self.encoded.chunk_data(chunk_id);
                by_owner[owner].push((chunk_id.to_wire(), data));
            }
        }

        let mut disseminations = Vec::new();
        for ((_, node), chunks) in assignment.nodes().zip(by_owner) {
            if !chunks.is_empty() {
                let header = self.header().clone();
                disseminations.push((*node, Dissemination { header, chunks }));
            }
        }

        let mut rank = BTreeMap::new();
        for (place, node) in order.iter().enumerate() {
            rank.entry(*node).or_insert(place);
        }
        // stable: the validators not listed keep the assignment order
        disseminations.sort_by_key(|(node, _)| rank.get(node).copied().unwrap_or(usize::MAX));
        disseminations
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::{
            runtime::DAContext,
            test_util::{
                MESSAGE_LEN, SLOT, author, context_for, first_hop, first_hop_under, group,
                proposal_chunks, resolve_from_author,
            },
            types::Lane,
        },
        *,
    };

    // the author's view of the default fixture
    fn authoring() -> DAContext {
        context_for(author(), 4)
    }

    fn scope() -> ProposalScope {
        ProposalScope::new(SLOT, Lane::new_unchecked(0))
    }

    #[test]
    fn a_first_hop_is_the_signed_header_message_and_every_chunk() {
        let context = authoring();
        let (header, chunks) = proposal_chunks(&context, 1);

        let first_hop = first_hop(&context, 1);
        assert_eq!(first_hop.header(), &header.signed_header.header);
        assert_eq!(first_hop.signed_header_msg(), header);
        assert_eq!(first_hop.whole(), group(&chunks));

        let key = ProposalKeyPair::dummy(author());
        let validators = &context.validator_data;
        let build = |message: Vec<u8>| {
            let message = Bytes::from(message);
            FirstHopDissemination::build(
                Scheme::D33,
                scope(),
                &message,
                &key,
                &author(),
                validators,
            )
        };
        assert!(build(vec![1; MESSAGE_LEN]).is_some());
        assert!(build(vec![]).is_none());
    }

    #[test]
    fn every_other_validator_gets_the_signed_header_message() {
        let first_hop = first_hop(&authoring(), 1);
        let mut to = first_hop.signed_header_recipients();
        to.sort();
        assert_eq!(to, [1, 2, 3].map(NodeId::dummy));
    }

    #[test]
    fn each_other_owner_gets_its_chunks_as_one_dissemination() {
        let context = authoring();
        let (_, chunks) = proposal_chunks(&context, 1);
        let first_hop = first_hop(&context, 1);

        // the fixture's chunks that a node owns. The chunks are in wire id order.
        let assignment = first_hop.layout.assignment();
        let owned = |node: &NodeId| {
            let index = assignment.index_of(node).expect("in the assignment");
            let mut owned = Vec::new();
            for routing in assignment.owned_chunks(index) {
                let id = routing.chunk_id().to_wire();
                owned.push(chunks[usize::from(id)].clone());
            }
            group(&owned)
        };
        let mut expected = Vec::new();
        for (_, node) in assignment.nodes() {
            if *node != author() {
                expected.push((*node, owned(node)));
            }
        }
        // the author owns chunks too, and its own DA relays them
        assert!(!owned(&author()).chunks.is_empty());

        let disseminations = first_hop.into_disseminations(&[]);
        assert_eq!(disseminations.len(), 3);
        assert_eq!(disseminations, expected);
    }

    #[test]
    fn a_send_order_puts_its_validators_first() {
        let context = authoring();
        let default = first_hop(&context, 1).into_disseminations(&[]);

        // validator 3 twice, an id outside the validator set, the author
        let order = [3, 99, 1, 3, 0].map(NodeId::dummy);
        let ordered = first_hop(&context, 1).into_disseminations(&order);

        // validator 3's share, then 1's, then the rest in default order
        let share = |node: NodeId| default.iter().filter(move |(to, _)| *to == node);
        let listed = [NodeId::dummy(3), NodeId::dummy(1)];
        let mut expected: Vec<_> = listed.into_iter().flat_map(share).cloned().collect();
        let rest = default.iter().filter(|(to, _)| !listed.contains(to));
        expected.extend(rest.cloned());
        assert_eq!(ordered, expected);
        assert!(default.iter().any(|(to, _)| !listed.contains(to)));

        // deterministic
        let again = first_hop(&context, 1).into_disseminations(&order);
        assert_eq!(again, ordered);
    }

    // the author is the first holder of a hollow message, until an
    // instance holds it
    #[cfg(feature = "enable_hollow")]
    #[test]
    fn a_hollow_first_hop_keeps_its_message_decodable() {
        let context = authoring();
        // a payload no other test publishes
        let first_hop = first_hop_under(&context, Scheme::D33Hollow, scope(), 0, 0x51);

        let resolved = resolve_from_author(&context, &first_hop);
        assert_eq!(resolved, [Ok(Bytes::from(vec![0x51u8; MESSAGE_LEN]))]);
    }

    // a Byzantine author's tainted hollow proposal: every chunk is valid
    // under the declared root, and the proposal resolves invalid
    #[cfg(feature = "enable_hollow")]
    #[test]
    fn a_tainted_hollow_proposal_resolves_invalid() {
        use super::super::scheme::{InvalidEncoding, hollow};

        let context = authoring();
        // a payload no other test publishes
        let first_hop = first_hop_under(&context, Scheme::D33Hollow, scope(), 0, 0x52);
        hollow::taint(first_hop.header());

        let resolved = resolve_from_author(&context, &first_hop);
        assert_eq!(resolved, [Err(InvalidEncoding)]);
    }
}
