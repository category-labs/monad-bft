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

// The wire format is monad-mcp-da's, byte for byte, in both directions.

use std::collections::BTreeSet;

use bytes::Bytes;
use monad_mcp_cadence::spec::ProposalHeader as _;
use monad_mcp_da::stub as upstream;

use super::{
    super::{
        chunk::{ChunkRequest, ChunkRequestType, ChunksSubset},
        runtime::{ChunkPull, DAContext, ProposalScheme},
        test_util::{MESSAGE_LEN, SLOT, author, context_for},
        types::{Lane, NodeId, Proposal},
    },
    proposal::AuthoredProposal,
    read_envelope, write_envelope,
};

fn upstream_context(context: &DAContext) -> upstream::DAContext {
    upstream::DAContext {
        self_id: context.self_id,
        key_pair: context.key_pair.clone(),
        validator_data: context.validator_data.clone(),
    }
}

fn proposal(byte: u8) -> Proposal {
    Proposal {
        slot: SLOT,
        lane: Lane::new_unchecked(0),
        payload: Bytes::from(vec![byte; MESSAGE_LEN]),
    }
}

// every message of the first hop, in order: its recipients and packets
fn packets(disseminations: Vec<upstream::Dissemination>) -> Vec<(Vec<NodeId>, Vec<Bytes>)> {
    let mut packets = Vec::new();
    for dissemination in disseminations {
        let written = upstream::write_envelope(&dissemination.message);
        packets.push((dissemination.to, written));
    }
    packets
}

#[test]
fn proposal_packets_are_byte_identical_to_upstream() {
    let context = context_for(author(), 4);
    let upstream_context = upstream_context(&context);
    let proposal = proposal(7);

    let schemes = [
        (ProposalScheme::D33, upstream::ProposalScheme::D33),
        (
            ProposalScheme::D33Hollow,
            upstream::ProposalScheme::D33Hollow,
        ),
    ];
    for (ours, theirs) in schemes {
        let ours = AuthoredProposal::build(ours, &context, &proposal, 0).expect("fits");
        let theirs = upstream::AuthoredProposal::build(theirs, &upstream_context, &proposal, 0);
        let theirs = packets(theirs.expect("fits").into_disseminations());
        let mut ours_packets = Vec::new();
        for dissemination in ours.into_disseminations() {
            let written = write_envelope(&dissemination.message);
            ours_packets.push((dissemination.to, written));
        }
        assert_eq!(ours_packets, theirs);

        // upstream packets read here and written back unchanged, and the reverse
        for packet in theirs.into_iter().flat_map(|(_, packets)| packets) {
            let envelope = read_envelope(packet.clone()).expect("well-formed");
            let rewritten = write_envelope(&envelope);
            assert_eq!(rewritten, vec![packet.clone()]);

            let theirs = upstream::read_envelope(packet).expect("well-formed");
            assert_eq!(upstream::write_envelope(&theirs), rewritten);
        }
    }
}

#[test]
fn chunk_requests_are_byte_identical_to_upstream() {
    let context = context_for(author(), 4);
    let built = AuthoredProposal::build(ProposalScheme::D33, &context, &proposal(1), 0);
    let pid = built.expect("the message fits").header().pid();

    let subsets = [
        ChunksSubset::All,
        ChunksSubset::HeaderOnly,
        ChunksSubset::Narrowed(BTreeSet::from([0, 4, 300])),
    ];
    for subset in subsets {
        for kind in [ChunkRequestType::MyChunks, ChunkRequestType::YourChunks] {
            let ours = ChunkPull {
                slot: SLOT,
                lane: Lane::new_unchecked(2),
                request: ChunkRequest {
                    pid,
                    kind,
                    subset: subset.clone(),
                },
            };
            let bytes = Bytes::from(alloy_rlp::encode(&ours));
            let theirs: upstream::ChunkPull = alloy_rlp::decode_exact(&bytes).expect("valid");
            let rewritten = Bytes::from(alloy_rlp::encode(&theirs));
            assert_eq!(rewritten, bytes);
            assert_eq!(alloy_rlp::decode_exact::<ChunkPull>(&rewritten), Ok(ours));
        }
    }
}
