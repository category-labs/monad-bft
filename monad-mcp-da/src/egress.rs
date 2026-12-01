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
    chunk::{ChunkData, ProposalEnvelope, WireChunkId},
    types::{NodeId, Outbound, ProposalHeader},
    wire::SignedHeaderMsg,
};

// recipients in send order, which decides delivery times
pub type Dissemination = Outbound<ProposalEnvelope, Vec<NodeId>>;
pub type HeaderDissemination = Outbound<SignedHeaderMsg, Vec<NodeId>>;

pub(crate) struct ChunkEgress {
    released: bool,
    headers: Vec<HeaderDissemination>,
    pending: Vec<Dissemination>,
}

impl ChunkEgress {
    pub(crate) fn new() -> Self {
        Self {
            // todo: flip to true to rebroadcast immediately as in
            // ChunkSync proposal.
            released: false,
            headers: Vec::new(),
            pending: Vec::new(),
        }
    }

    // todo: bound the pending buffer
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
        if let Some(last) = self.pending.last_mut()
            && last.to == recipients
            && last.message.header() == header
        {
            // merge with existing envelop
            last.message.insert(chunk_id, data);
            return;
        }

        let chunks = BTreeMap::from([(chunk_id, data)]);
        let envelope = ProposalEnvelope::new(header.clone(), chunks);
        let dissemination = Dissemination::multicast(recipients, envelope);
        self.pending.push(dissemination);
    }

    pub(crate) fn enqueue_header(&mut self, recipients: Vec<NodeId>, message: SignedHeaderMsg) {
        if recipients.is_empty() {
            return;
        }
        let dissemination = HeaderDissemination::multicast(recipients, message);
        self.headers.push(dissemination);
    }

    pub(crate) fn release(&mut self) {
        self.released = true;
    }

    pub(crate) fn drain(&mut self) -> Vec<Dissemination> {
        if !self.released {
            return vec![];
        }
        std::mem::take(&mut self.pending)
    }

    pub(crate) fn drain_headers(&mut self) -> Vec<HeaderDissemination> {
        if !self.released {
            return vec![];
        }
        std::mem::take(&mut self.headers)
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

    fn released() -> ChunkEgress {
        let mut egress = ChunkEgress::new();
        egress.release();
        egress
    }

    fn enqueue(egress: &mut ChunkEgress, chunk: &Chunk, recipients: Vec<NodeId>) {
        egress.enqueue(
            recipients,
            &chunk.header,
            chunk.chunk_id,
            chunk.data.clone(),
        );
    }

    #[test]
    fn consecutive_chunks_to_the_same_recipients_share_an_envelope() {
        let (_, chunks) = proposal_chunks(&context(), 1);
        let mut egress = released();

        enqueue(&mut egress, &chunks[0], to([2, 3]));
        enqueue(&mut egress, &chunks[1], to([2, 3]));

        let messages = egress.drain();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].to, to([2, 3]));
        assert_eq!(messages[0].message.chunk_data().len(), 2);
        assert!(egress.drain().is_empty());
    }

    #[test]
    fn a_new_message_starts_on_other_recipients_or_another_header() {
        let context = context();
        let (_, a) = proposal_chunks(&context, 1);
        let (_, b) = proposal_chunks(&context, 2);
        let mut egress = released();

        enqueue(&mut egress, &a[0], to([2, 3]));
        enqueue(&mut egress, &a[1], to([3]));
        enqueue(&mut egress, &b[0], to([3]));
        // a repeat of an earlier key is not merged backwards
        enqueue(&mut egress, &a[2], to([3]));

        let messages = egress.drain();
        assert_eq!(messages.len(), 4);
        for dissemination in &messages {
            assert_eq!(dissemination.message.chunk_data().len(), 1);
        }
    }

    #[test]
    fn nothing_drains_before_release() {
        let (header, chunks) = proposal_chunks(&context(), 1);
        let mut egress = ChunkEgress::new();

        enqueue(&mut egress, &chunks[0], to([2, 3]));
        egress.enqueue_header(to([3]), header);
        assert!(egress.drain().is_empty());
        assert!(egress.drain_headers().is_empty());

        egress.release();
        assert_eq!(egress.drain().len(), 1);
        assert_eq!(egress.drain_headers().len(), 1);
    }
}
