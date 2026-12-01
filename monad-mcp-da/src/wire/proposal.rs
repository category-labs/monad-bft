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

use super::{
    super::{
        assignment::ChunkId,
        chunk::ProposalEnvelope,
        egress::{Dissemination, HeaderDissemination},
        layout::ProposalLayout,
        runtime::DAContext,
        scheme::{Encoded, MerkleFrontier},
        types::{
            NodeId, Proposal, ProposalKeyPair, ProposalScope, ProposalSignature, Scheme,
            SignedProposalHeader, WirePriority,
        },
    },
    SignedHeaderMsg,
};

// a proposal this node authored: the signed header over its encoding,
// and the chunks still on their way to the nodes that own them
pub struct AuthoredProposal {
    layout: ProposalLayout,
    sig: ProposalSignature,
    frontier: MerkleFrontier,
    encoded: Box<dyn Encoded + Send>,
    // the chunks not split off yet
    remaining: Vec<ChunkId>,
}

impl AuthoredProposal {
    // None unless a tree fits the message among the validators
    pub fn build(scheme: Scheme, context: &DAContext, proposal: &Proposal) -> Option<Self> {
        let author = &context.self_id;
        let validators = &context.validator_data;
        let scope = ProposalScope::new(proposal.slot, proposal.lane);
        let message = &proposal.payload;
        let (layout, encoded) = ProposalLayout::encode(message, scheme, scope, author, validators)?;
        Some(Self::new(layout, encoded, &context.key_pair))
    }

    // signs the header over the encoding
    pub(crate) fn new(
        layout: ProposalLayout,
        encoded: Box<dyn Encoded + Send>,
        key_pair: &ProposalKeyPair,
    ) -> Self {
        use monad_mcp_common::spec::ProposalKeyPair as _;

        let sig = key_pair.sign(layout.pid().as_bytes());
        let frontier = encoded.frontier();
        let remaining = layout.assignment().chunk_ids().collect();

        Self {
            layout,
            sig,
            frontier,
            encoded,
            remaining,
        }
    }

    pub fn signed_header_msg(&self) -> SignedHeaderMsg {
        let signed_header = SignedProposalHeader {
            header: self.layout.header().clone(),
            sig: self.sig,
        };
        SignedHeaderMsg {
            signed_header,
            frontier: self.frontier.clone(),
        }
    }

    // the signed header message to every validator but the author
    pub fn header_dissemination(&self) -> HeaderDissemination {
        let assignment = self.layout.assignment();
        let author = assignment.author();
        let mut recipients = Vec::with_capacity(assignment.num_nodes());
        for (index, node) in assignment.nodes() {
            if index != author {
                recipients.push(*node);
            }
        }
        let dissemination = HeaderDissemination::multicast(recipients, self.signed_header_msg());
        dissemination.with_priority(WirePriority::High)
    }

    // every chunk not split off
    pub fn envelope(&self) -> ProposalEnvelope {
        let mut envelope = ProposalEnvelope::new(self.layout.header().clone(), BTreeMap::new());
        for chunk_id in &self.remaining {
            let data = self.encoded.chunk_data(*chunk_id);
            envelope.insert(chunk_id.to_wire(), data);
        }
        envelope
    }

    // take the chunks owned by a particular node
    pub fn split_off(&mut self, node: &NodeId) -> Option<ProposalEnvelope> {
        let assignment = self.layout.assignment();
        let index = assignment.index_of(node)?;
        let owned_by_node =
            |chunk_id: &mut ChunkId| assignment.routing(*chunk_id).owner_index() == index;

        let mut envelope = ProposalEnvelope::new(self.layout.header().clone(), BTreeMap::new());
        for chunk_id in self.remaining.extract_if(.., owned_by_node) {
            let data = self.encoded.chunk_data(chunk_id);
            envelope.insert(chunk_id.to_wire(), data);
        }
        Some(envelope)
    }

    // the first hop: each chunk to its owner
    pub fn into_disseminations(self) -> Vec<Dissemination> {
        let header = self.layout.header();
        let assignment = self.layout.assignment();
        let mut disseminations = Vec::with_capacity(self.remaining.len());
        for chunk_id in self.remaining {
            let routing = assignment.routing(chunk_id);
            let recipient = assignment.node(routing.owner_index());

            let data = self.encoded.chunk_data(chunk_id);
            let chunks = BTreeMap::from([(chunk_id.to_wire(), data)]);
            let envelope = ProposalEnvelope::new(header.clone(), chunks);
            let dissemination = Dissemination::multicast(vec![*recipient], envelope);
            disseminations.push(dissemination.with_priority(WirePriority::High));
        }
        disseminations
    }

    // the first hop validator by validator, in `order` (docs/0005 §5.5), so
    // each validator's share leaves the uplink as one block:
    // - the listed validators first, in `order`: each one's chunks, back
    //   to back in chunk-id order;
    // - the validators not listed after, in `into_disseminations`'s order;
    // - ids that are not first-hop recipients (unknown, the author) are
    //   ignored, and a repeated id keeps its first place.
    // The messages are those of `into_disseminations`, only reordered, and
    // the result is a function of the proposal and `order` alone.
    pub fn into_disseminations_in(self, order: &[NodeId]) -> Vec<Dissemination> {
        let mut rank = BTreeMap::new();
        for (place, node) in order.iter().enumerate() {
            rank.entry(*node).or_insert(place);
        }
        let mut disseminations = self.into_disseminations();
        // stable: chunk-id order within a share, and among the unlisted
        disseminations.sort_by_key(|dissemination| {
            let to = dissemination.to.first();
            to.and_then(|node| rank.get(node))
                .copied()
                .unwrap_or(usize::MAX)
        });
        disseminations
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use bytes::Bytes;

    use super::{
        super::{
            super::{
                test_util::{
                    MESSAGE_LEN, SLOT, author, context_for, group, proposal_chunks,
                    resolve_from_author,
                },
                types::Lane,
            },
            write_envelope,
        },
        *,
    };

    // the author's view of the default fixture
    fn authoring_handle() -> DAContext {
        context_for(author(), 4)
    }

    // the first hop as the runtime puts it on the wire
    fn packets(proposal: AuthoredProposal) -> Vec<(NodeId, Bytes)> {
        let mut packets = Vec::new();
        for dissemination in proposal.into_disseminations() {
            for node in dissemination.to {
                for packet in write_envelope(&dissemination.message) {
                    packets.push((node, packet));
                }
            }
        }
        packets
    }

    fn by_recipient(packets: Vec<(NodeId, Bytes)>) -> HashMap<NodeId, Vec<Bytes>> {
        let mut by_recipient: HashMap<NodeId, Vec<Bytes>> = HashMap::new();
        for (node, packet) in packets {
            by_recipient.entry(node).or_default().push(packet);
        }
        by_recipient
    }

    fn proposal_of(payload: Vec<u8>) -> Proposal {
        Proposal {
            slot: SLOT,
            lane: Lane::new_unchecked(0),
            payload: payload.into(),
        }
    }

    fn build_d33(context: &DAContext, proposal: &Proposal) -> Option<AuthoredProposal> {
        AuthoredProposal::build(Scheme::D33, context, proposal)
    }

    #[test]
    fn the_author_sends_each_chunk_to_its_owner_as_that_chunks_packet() {
        let context = authoring_handle();
        let (header, chunks) = proposal_chunks(&context, 1);
        let message = vec![1u8; MESSAGE_LEN];

        let proposal = build_d33(&context, &proposal_of(message));
        let proposal = proposal.expect("the fixture's message fits");
        assert_eq!(proposal.signed_header_msg(), header);
        let empty = proposal_of(vec![]);
        assert!(build_d33(&context, &empty).is_none());

        assert_eq!(proposal.envelope(), group(&chunks));
        let mut owners = Vec::new();
        for chunk in &chunks {
            let routing = proposal
                .layout
                .assignment()
                .resolve_chunk_id(chunk.chunk_id);
            let owner = routing.expect("in the assignment").owner_index();
            owners.push(*proposal.layout.assignment().node(owner));
        }

        let packets = packets(proposal);
        // one per chunk: every validator, the author included, owns chunks
        assert_eq!(packets.len(), chunks.len());
        for (((recipient, packet), chunk), owner) in packets.iter().zip(&chunks).zip(&owners) {
            assert_eq!(recipient, owner);
            assert_eq!(*packet, chunk.write());
        }
    }

    #[test]
    fn every_other_validator_gets_the_signed_header_message() {
        let context = authoring_handle();
        let (header, _) = proposal_chunks(&context, 1);
        let proposal = build_d33(&context, &proposal_of(vec![1u8; MESSAGE_LEN]));
        let proposal = proposal.expect("the fixture's message fits");

        let dissemination = proposal.header_dissemination();
        assert_eq!(dissemination.message, header);
        assert_eq!(dissemination.qos.priority, WirePriority::High);
        let mut to = dissemination.to;
        to.sort();
        assert_eq!(to, [1, 2, 3].map(NodeId::dummy));
    }

    // the first hop as (recipient, envelope), in send order
    fn sends(disseminations: Vec<Dissemination>) -> Vec<(NodeId, ProposalEnvelope)> {
        let mut sends = Vec::new();
        for dissemination in disseminations {
            assert_eq!(dissemination.qos.priority, WirePriority::High);
            for node in dissemination.to {
                sends.push((node, dissemination.message.clone()));
            }
        }
        sends
    }

    #[test]
    fn a_send_order_sends_each_share_as_a_block() {
        let context = authoring_handle();
        let message = vec![1u8; MESSAGE_LEN];
        let proposal = || {
            let proposal = build_d33(&context, &proposal_of(message.clone()));
            proposal.expect("the fixture's message fits")
        };
        let default = sends(proposal().into_disseminations());

        // validator 3 twice, an id outside the validator set
        let unknown = NodeId::dummy(99);
        let order = [
            NodeId::dummy(3),
            unknown,
            NodeId::dummy(1),
            NodeId::dummy(3),
        ];
        let ordered = sends(proposal().into_disseminations_in(&order));

        // validator 3's share, then 1's, then the rest in default order
        let share = |node: NodeId| default.iter().filter(move |(to, _)| *to == node);
        let listed = [NodeId::dummy(3), NodeId::dummy(1)];
        let mut expected: Vec<_> = listed.into_iter().flat_map(share).cloned().collect();
        let rest = default.iter().filter(|(to, _)| !listed.contains(to));
        expected.extend(rest.cloned());
        assert_eq!(ordered, expected);
        assert!(listed.iter().all(|node| share(*node).count() > 0));
        assert!(default.iter().any(|(to, _)| !listed.contains(to)));

        // deterministic, and an empty order is the default order
        assert_eq!(sends(proposal().into_disseminations_in(&order)), ordered);
        assert_eq!(sends(proposal().into_disseminations_in(&[])), default);
    }

    #[test]
    fn splitting_off_a_node_takes_its_envelope_out_of_the_first_hop() {
        let context = authoring_handle();
        let (_, chunks) = proposal_chunks(&context, 1);
        let message = vec![1u8; MESSAGE_LEN];
        let proposal = build_d33(&context, &proposal_of(message));
        let mut proposal = proposal.expect("the fixture's message fits");

        // the fixture's chunks a node owns; the chunks are in wire id order
        let assignment = proposal.layout.assignment();
        let owned = |node: NodeId| {
            let index = assignment.index_of(&node).expect("in the assignment");
            let mut owned = Vec::new();
            for routing in assignment.owned_chunks(index) {
                let id = routing.chunk_id().to_wire();
                owned.push(chunks[usize::from(id)].clone());
            }
            owned
        };
        let nodes = [
            NodeId::dummy(1),
            author(),
            NodeId::dummy(2),
            NodeId::dummy(3),
        ];
        let [ones, authors, twos, threes] = nodes.map(owned);

        let split = proposal
            .split_off(&NodeId::dummy(1))
            .expect("in the assignment");
        assert_eq!(split, group(&ones));
        // the author owns chunks too, and splits them off like any owner
        let split = proposal.split_off(&author()).expect("in the assignment");
        assert_eq!(split, group(&authors));
        assert_eq!(proposal.split_off(&NodeId::dummy(9)), None);

        let packets = by_recipient(packets(proposal));
        assert!(!packets.contains_key(&NodeId::dummy(1)));
        assert!(!packets.contains_key(&author()));
        assert_eq!(packets[&NodeId::dummy(2)].len(), twos.len());
        assert_eq!(packets[&NodeId::dummy(3)].len(), threes.len());
    }

    // the author is the first holder of a hollow message, until an
    // instance holds it
    #[cfg(feature = "enable_hollow")]
    #[test]
    fn an_authored_hollow_proposal_keeps_its_message_decodable() {
        let context = authoring_handle();
        // a payload no other test publishes
        let message = vec![0x51u8; MESSAGE_LEN];
        let proposal = proposal_of(message.clone());
        let proposal = AuthoredProposal::build(Scheme::D33Hollow, &context, &proposal);
        let proposal = proposal.expect("the fixture's message fits");

        let resolved = resolve_from_author(&context, &proposal);
        assert_eq!(resolved, [Ok(Bytes::from(message))]);
    }

    // a Byzantine author's tainted hollow proposal: every chunk is valid
    // under the declared root, and the proposal resolves invalid
    #[cfg(feature = "enable_hollow")]
    #[test]
    fn a_tainted_hollow_proposal_resolves_invalid() {
        use super::super::super::scheme::{InvalidEncoding, hollow};

        let context = authoring_handle();
        // a payload no other test publishes
        let proposal = proposal_of(vec![0x52u8; MESSAGE_LEN]);
        hollow::taint(&proposal.payload);
        let proposal = AuthoredProposal::build(Scheme::D33Hollow, &context, &proposal);
        let proposal = proposal.expect("the fixture's message fits");

        let resolved = resolve_from_author(&context, &proposal);
        assert_eq!(resolved, [Err(InvalidEncoding)]);
    }
}
