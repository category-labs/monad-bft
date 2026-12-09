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

use super::{
    chunk::{ChunkData, WireChunkId},
    message::{DAMessage, Dissemination, Pull},
    types::{NodeId, Outbound, ProposalHeader, WirePriority},
    wire::SignedHeaderMsg,
};

// recipients in send order, which decides delivery times
pub type DAOutbound = Outbound<DAMessage, Vec<NodeId>>;

// what a slot sends, in the order it was made
pub(crate) struct ChunkEgress {
    // todo: bound the buffer
    outbound: Vec<DAOutbound>,
}

impl ChunkEgress {
    pub(crate) fn new() -> Self {
        Self {
            outbound: Vec::new(),
        }
    }

    // Consecutive chunks of one proposal to the same recipients share a
    // dissemination.
    pub(crate) fn enqueue(
        &mut self,
        recipients: Vec<NodeId>,
        header: &ProposalHeader,
        chunk_id: WireChunkId,
        data: ChunkData,
    ) {
        if recipients.is_empty() {
            return;
        }
        if let Some(last) = self.outbound.last_mut()
            && last.to == recipients
            && let DAMessage::Dissemination(dissemination) = &mut last.message
            && dissemination.header == *header
        {
            dissemination.chunks.push((chunk_id, data));
            return;
        }

        let dissemination = Dissemination {
            header: header.clone(),
            chunks: vec![(chunk_id, data)],
        };
        let message = DAMessage::Dissemination(dissemination);
        self.outbound
            .push(DAOutbound::multicast(recipients, message));
    }

    pub(crate) fn enqueue_header(&mut self, recipients: Vec<NodeId>, message: SignedHeaderMsg) {
        if recipients.is_empty() {
            return;
        }
        let message = DAMessage::SignedHeader(message);
        self.outbound
            .push(DAOutbound::multicast(recipients, message));
    }

    pub(crate) fn enqueue_pull(&mut self, to: NodeId, pull: Pull) {
        let outbound = DAOutbound::multicast(vec![to], DAMessage::Pull(pull));
        self.outbound
            .push(outbound.with_priority(WirePriority::High));
    }

    pub(crate) fn drain(&mut self) -> Vec<DAOutbound> {
        std::mem::take(&mut self.outbound)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::{
            test_util::{context, proposal_chunks},
            wire::Chunk,
        },
        *,
    };

    fn to(ids: impl IntoIterator<Item = u64>) -> Vec<NodeId> {
        ids.into_iter().map(NodeId::dummy).collect()
    }

    fn enqueue(egress: &mut ChunkEgress, chunk: &Chunk, recipients: Vec<NodeId>) {
        egress.enqueue(
            recipients,
            &chunk.header,
            chunk.chunk_id,
            chunk.data.clone(),
        );
    }

    fn num_chunks(outbound: &DAOutbound) -> usize {
        let DAMessage::Dissemination(dissemination) = &outbound.message else {
            panic!("chunks");
        };
        dissemination.chunks.len()
    }

    #[test]
    fn consecutive_chunks_to_the_same_recipients_share_a_dissemination() {
        let (_, chunks) = proposal_chunks(&context(), 1);
        let mut egress = ChunkEgress::new();

        enqueue(&mut egress, &chunks[0], to([2, 3]));
        enqueue(&mut egress, &chunks[1], to([2, 3]));

        let messages = egress.drain();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].to, to([2, 3]));
        assert_eq!(num_chunks(&messages[0]), 2);
        assert!(egress.drain().is_empty());
    }

    #[test]
    fn a_new_message_starts_on_other_recipients_or_another_header() {
        let context = context();
        let (header, a) = proposal_chunks(&context, 1);
        let (_, b) = proposal_chunks(&context, 2);
        let mut egress = ChunkEgress::new();

        enqueue(&mut egress, &a[0], to([2, 3]));
        enqueue(&mut egress, &a[1], to([3]));
        enqueue(&mut egress, &b[0], to([3]));
        // a repeat of an earlier key is not merged backwards
        enqueue(&mut egress, &a[2], to([3]));
        // a signed header message between two chunks keeps its place
        egress.enqueue_header(to([3]), header);
        enqueue(&mut egress, &a[3], to([3]));

        let messages = egress.drain();
        assert_eq!(messages.len(), 6);
        for dissemination in messages.iter().filter(|outbound| outbound.to == to([3])) {
            let is_header = matches!(dissemination.message, DAMessage::SignedHeader(_));
            assert!(is_header || num_chunks(dissemination) == 1);
        }
    }
}
