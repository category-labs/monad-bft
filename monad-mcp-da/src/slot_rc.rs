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
    egress::{ChunkEgress, DAOutbound},
    message::DAMessage,
    proposer_rc::ProposerRaptorcast,
    runtime::{DAContext, Timing},
    types::{
        ChorusDACommand, ChorusDAEvent, Lane, Lanes, NodeId, ProposalScope, ProposerSet, Slot,
        Timestamp,
    },
};

// The raptorcast of one slot: one lane for each proposer.
pub struct SlotRaptorcast {
    context: DAContext,

    // None if the lane has no proposer
    raptorcasts: Lanes<Option<ProposerRaptorcast>>,

    egress: ChunkEgress,

    // events pending delivery since the last drain
    out_events: Vec<ChorusDAEvent>,
}

impl SlotRaptorcast {
    pub(crate) fn new(
        context: DAContext,
        slot: Slot,
        deadline: Timestamp,
        proposer_set: &ProposerSet,
        timing: Timing,
    ) -> Self {
        // K is the proposer set's, so DA and consensus index proposals alike
        let raptorcasts = Lanes::new(proposer_set.num_lanes(), |j| {
            let proposer = proposer_set.proposer(j)?;
            let scope = ProposalScope::new(slot, j);
            Some(ProposerRaptorcast::new(scope, proposer, deadline, timing))
        });

        Self {
            context,
            raptorcasts,
            egress: ChunkEgress::new(),
            out_events: Vec::new(),
        }
    }

    pub fn drain_events(&mut self) -> Vec<ChorusDAEvent> {
        std::mem::take(&mut self.out_events)
    }

    pub fn drain_messages(&mut self) -> Vec<DAOutbound> {
        self.egress.drain()
    }

    // The caller must pass a message of this slot.
    pub(crate) fn ingest(&mut self, message: DAMessage, sender: &NodeId, now: Timestamp) {
        let j = message.scope().lane;
        let Some(raptorcast) = lane_mut(&mut self.raptorcasts, j) else {
            tracing::debug!(?j, "dropping a message for a lane with no proposer");
            return;
        };
        let (context, egress) = (&self.context, &mut self.egress);
        match message {
            DAMessage::SignedHeader(message) => {
                raptorcast.ingest_signed_header(message, sender, context, egress);
            }
            DAMessage::Dissemination(dissemination) => {
                raptorcast.ingest(dissemination, sender, now, context, egress);
            }
            DAMessage::Pull(pull) => raptorcast.serve(&pull, sender, now, egress),
        }
        self.collect_events(j);
    }

    fn collect_events(&mut self, j: Lane) {
        let Some(raptorcast) = lane_mut(&mut self.raptorcasts, j) else {
            return;
        };
        for event in raptorcast.take_events() {
            self.out_events.push(ChorusDAEvent { j, event });
        }
    }

    pub(crate) fn handle_command(&mut self, command: ChorusDACommand, now: Timestamp) {
        match command {
            ChorusDACommand::Pin { j, pid, holders } => {
                let Some(raptorcast) = lane_mut(&mut self.raptorcasts, j) else {
                    return;
                };
                raptorcast.pin(pid, holders, &self.context);
                // a pin can make a pull due
                raptorcast.pull(now, &self.context, &mut self.egress);
            }
            ChorusDACommand::Halt { j, pid } => {
                let Some(raptorcast) = lane_mut(&mut self.raptorcasts, j) else {
                    return;
                };
                raptorcast.halt(pid);
            }
        }
    }

    // every lane's pulls due by now
    pub(crate) fn tick(&mut self, now: Timestamp) {
        for raptorcast in self.raptorcasts.iter_mut().flatten() {
            raptorcast.pull(now, &self.context, &mut self.egress);
        }
    }
}

// None if the lane is out of range or has no proposer
fn lane_mut(
    raptorcasts: &mut Lanes<Option<ProposerRaptorcast>>,
    j: Lane,
) -> Option<&mut ProposerRaptorcast> {
    raptorcasts.get_mut(j).and_then(Option::as_mut)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use bytes::Bytes;
    use monad_mcp_common::ValidatorSet;

    use super::{
        super::{
            chunk::WireChunkId,
            message::{ChunksSubset, Dissemination, Pull},
            test_util::{
                MESSAGE_LEN, NOW, SLOT, author, context, context_for, group, proposal_chunks,
                proposal_chunks_under, proposer_set, timing,
            },
            types::{ProposalDAEvent, ProposalId, Scheme},
            wire::SignedHeaderMsg,
        },
        *,
    };

    fn slot_raptorcast() -> (DAContext, SlotRaptorcast) {
        let context = context();
        let proposer_set = proposer_set(vec![author()]);
        let raptorcast = SlotRaptorcast::new(context.clone(), SLOT, NOW, &proposer_set, timing());
        (context, raptorcast)
    }

    fn nodes(ids: impl IntoIterator<Item = u64>) -> BTreeSet<NodeId> {
        ids.into_iter().map(NodeId::dummy).collect()
    }

    // recipients go out in a shuffled order; the tests check who, not when
    fn set(to: &[NodeId]) -> BTreeSet<NodeId> {
        to.iter().copied().collect()
    }

    // the wire ids of the chunks in the messages, sorted
    fn chunk_ids<'a>(messages: impl IntoIterator<Item = &'a DAOutbound>) -> Vec<WireChunkId> {
        let mut ids = Vec::new();
        for outbound in messages {
            if let DAMessage::Dissemination(dissemination) = &outbound.message {
                ids.extend(dissemination.chunks.iter().map(|(id, _)| *id));
            }
        }
        ids.sort();
        ids
    }

    // the signed header message from the proposer
    fn admit(raptorcast: &mut SlotRaptorcast, header: &SignedHeaderMsg) {
        let message = DAMessage::SignedHeader(header.clone());
        raptorcast.ingest(message, &author(), NOW);
    }

    // chunks from the proposer, returning the messages they caused
    fn ingest(raptorcast: &mut SlotRaptorcast, dissemination: Dissemination) -> Vec<DAOutbound> {
        let message = DAMessage::Dissemination(dissemination);
        raptorcast.ingest(message, &author(), NOW);
        raptorcast.drain_messages()
    }

    fn pull(pid: ProposalId, signed_header: bool, mine: ChunksSubset, yours: ChunksSubset) -> Pull {
        Pull {
            scope: ProposalScope::new(SLOT, Lane::new_unchecked(0)),
            pid,
            signed_header,
            mine,
            yours,
        }
    }

    // node 3 asks for our chunk 2, returning the messages it caused
    fn your_chunks(
        raptorcast: &mut SlotRaptorcast,
        pid: ProposalId,
        now: Timestamp,
    ) -> Vec<DAOutbound> {
        let yours = ChunksSubset::Narrowed(BTreeSet::from([2]));
        let pull = pull(pid, false, ChunksSubset::None, yours);
        raptorcast.ingest(DAMessage::Pull(pull), &NodeId::dummy(3), now);
        raptorcast.drain_messages()
    }

    #[test]
    fn a_requester_is_cut_off_at_its_quota() {
        let (context, mut raptorcast) = slot_raptorcast();
        let (header, chunks) = proposal_chunks(&context, 1);
        admit(&mut raptorcast, &header);
        ingest(&mut raptorcast, group(&chunks[2..3]));

        // node 3's 3 chunks, our 3 and the header: 7 per window
        let pid = header.pid();
        for _ in 0..7 {
            let served = your_chunks(&mut raptorcast, pid, NOW);
            assert_eq!(chunk_ids(&served), [2]);
            assert_eq!(set(&served[0].to), nodes([3]));
        }
        assert!(your_chunks(&mut raptorcast, pid, NOW).is_empty());

        let a_window_later = NOW + timing().serve_window;
        let served = your_chunks(&mut raptorcast, pid, a_window_later);
        assert_eq!(chunk_ids(&served), [2]);
    }

    #[test]
    fn own_chunks_are_relayed_once_on_arrival() {
        let (context, mut raptorcast) = slot_raptorcast();
        let (header, chunks) = proposal_chunks(&context, 1);
        admit(&mut raptorcast, &header);

        // our chunk 6 is relayed on arrival, before the deadline. A repeat
        // is not.
        let messages = ingest(&mut raptorcast, group(&chunks[6..7]));
        assert_eq!(chunk_ids(&messages), [6]);
        assert_eq!(set(&messages[0].to), nodes([2, 3]));
        assert!(ingest(&mut raptorcast, group(&chunks[6..7])).is_empty());

        // a chunk we do not own is not ours to relay. A second chunk
        // would decode the proposal here, so this one goes to a fresh slot
        let (_, mut fresh) = slot_raptorcast();
        admit(&mut fresh, &header);
        assert!(ingest(&mut fresh, group(&chunks[1..2])).is_empty());
    }

    #[test]
    fn own_chunks_of_one_dissemination_leave_in_one_message() {
        let (context, mut raptorcast) = slot_raptorcast();
        let (header, chunks) = proposal_chunks(&context, 1);
        admit(&mut raptorcast, &header);

        // chunks 2 and 6 are ours, 1 is not
        let mixed = group(&[chunks[1].clone(), chunks[2].clone(), chunks[6].clone()]);
        let messages = ingest(&mut raptorcast, mixed);
        assert_eq!(messages.len(), 1);
        assert_eq!(chunk_ids(&messages), [2, 6]);
    }

    #[test]
    fn decoding_relays_the_derivable_own_chunks() {
        let (context, mut raptorcast) = slot_raptorcast();
        let (header, chunks) = proposal_chunks(&context, 1);
        admit(&mut raptorcast, &header);

        // chunks 1 and 3 belong to others; the second one decodes
        assert!(ingest(&mut raptorcast, group(&chunks[1..2])).is_empty());
        let messages = ingest(&mut raptorcast, group(&chunks[3..4]));

        let message = Bytes::from(vec![1u8; MESSAGE_LEN]);
        let decoded = ChorusDAEvent {
            j: Lane::new_unchecked(0),
            event: ProposalDAEvent::Resolved(header.pid(), Ok(message)),
        };
        // the decode rebuilt our own chunks, which fulfils the obligation
        let fulfilled = ChorusDAEvent {
            j: Lane::new_unchecked(0),
            event: ProposalDAEvent::ObligationFulfilled(header.pid()),
        };
        let events = raptorcast.drain_events();
        assert_eq!(events[events.len() - 2..], [fulfilled, decoded]);
        // our chunks 2 and 6 never arrived, but re-encoding derives them;
        // our partial chunk 10 covers no node but us
        assert_eq!(chunk_ids(&messages), [2, 6]);
    }

    #[test]
    fn a_message_of_a_lane_without_a_proposer_is_dropped() {
        let (context, mut raptorcast) = slot_raptorcast();
        let scope = ProposalScope::new(SLOT, Lane::new_unchecked(1));
        let (header, chunks) = proposal_chunks_under(&context, Scheme::D33Secp, scope, 0, 1);

        admit(&mut raptorcast, &header);
        assert!(ingest(&mut raptorcast, group(&chunks[2..3])).is_empty());
        assert!(raptorcast.drain_events().is_empty());
    }

    #[test]
    fn a_second_proposers_events_carry_its_lane() {
        let proposers = vec![author(), NodeId::dummy(2)];
        let context = context_for(NodeId::dummy(1), 4);
        let proposer_set = proposer_set(proposers);
        let mut raptorcast =
            SlotRaptorcast::new(context.clone(), SLOT, NOW, &proposer_set, timing());
        let scope = ProposalScope::new(SLOT, Lane::new_unchecked(1));
        let (header, _) = proposal_chunks_under(&context, Scheme::D33Secp, scope, 2, 1);

        // the signed header of a lane comes from the proposer of that lane
        admit(&mut raptorcast, &header);
        assert!(raptorcast.drain_events().is_empty());
        let message = DAMessage::SignedHeader(header.clone());
        raptorcast.ingest(message, &NodeId::dummy(2), NOW);
        let received = ChorusDAEvent {
            j: Lane::new_unchecked(1),
            event: ProposalDAEvent::HeaderReceived(header.signed_header.clone()),
        };
        assert_eq!(raptorcast.drain_events(), vec![received]);
    }

    #[test]
    fn a_pin_pulls_at_once_when_a_pull_is_due() {
        let (context, mut raptorcast) = slot_raptorcast();
        let (header, _) = proposal_chunks(&context, 1);
        let pin = |holders: ValidatorSet| ChorusDACommand::Pin {
            j: Lane::new_unchecked(0),
            pid: header.pid(),
            holders,
        };
        let is_pull = |outbound: &DAOutbound| matches!(outbound.message, DAMessage::Pull(_));

        // before D_s + Delta the pin waits for the tick
        raptorcast.handle_command(pin(ValidatorSet::new()), NOW);
        assert!(raptorcast.drain_messages().is_empty());
        let first_pull = NOW + timing().pull_delay;
        // the proposer is the one holder
        raptorcast.tick(first_pull);
        let pulls = raptorcast.drain_messages();
        assert_eq!(pulls.len(), 1);
        assert!(pulls.iter().all(is_pull));

        // a new holder is asked with the command, and it alone
        use monad_mcp_common::spec::ValidatorData as _;
        let holder = context.validator_data.index_of(&NodeId::dummy(3));
        raptorcast.handle_command(pin(ValidatorSet::from_iter(holder)), first_pull);
        let pulls = raptorcast.drain_messages();
        assert_eq!(pulls.len(), 1);
        assert_eq!(pulls[0].to, [NodeId::dummy(3)]);
    }

    // deliver messages to their recipients among `nodes`, dropping
    // those `lost` names
    fn deliver(
        nodes: &mut [(DAContext, SlotRaptorcast)],
        messages: Vec<(NodeId, DAOutbound)>,
        lost: &BTreeSet<NodeId>,
        now: Timestamp,
    ) {
        for (sender, outbound) in messages {
            for to in &outbound.to {
                if lost.contains(to) {
                    continue;
                }
                let Some((_, node)) = nodes.iter_mut().find(|(handle, _)| handle.self_id == *to)
                else {
                    continue;
                };
                node.ingest(outbound.message.clone(), &sender, now);
            }
        }
    }

    // each message with the node that sent it
    fn drain_all(nodes: &mut [(DAContext, SlotRaptorcast)]) -> Vec<(NodeId, DAOutbound)> {
        let mut messages = Vec::new();
        for (handle, node) in nodes {
            for message in node.drain_messages() {
                messages.push((handle.self_id, message));
            }
        }
        messages
    }

    // the messages decoded since the last call
    fn decoded(node: &mut SlotRaptorcast) -> Vec<Bytes> {
        let mut messages = Vec::new();
        for event in node.drain_events() {
            if let ProposalDAEvent::Resolved(_, Ok(message)) = event.event {
                messages.push(message);
            }
        }
        messages
    }

    #[test]
    fn chunks_reach_everyone_through_the_second_hop_and_pulls() {
        use monad_mcp_common::spec::ValidatorData as _;

        // validators 0, 1, 2 and 3 own three chunks each of validator 0's
        // proposal
        let mut nodes = Vec::new();
        for id in 1..=3 {
            let context = context_for(NodeId::dummy(id), 4);
            let proposer_set = proposer_set(vec![author()]);
            let node = SlotRaptorcast::new(context.clone(), SLOT, NOW, &proposer_set, timing());
            nodes.push((context, node));
        }
        let (header, chunks) = proposal_chunks(&nodes[0].0, 1);
        let message = Bytes::from(vec![1u8; MESSAGE_LEN]);

        // the author's first hop reaches 1 and 2; 3 is cut off entirely
        let cut_off = BTreeSet::from([NodeId::dummy(3)]);
        admit(&mut nodes[0].1, &header);
        admit(&mut nodes[1].1, &header);
        let ones = group(&[chunks[2].clone(), chunks[6].clone(), chunks[10].clone()]);
        let ones = DAMessage::Dissemination(ones);
        nodes[0].1.ingest(ones, &author(), NOW);
        let twos = group(&[chunks[3].clone(), chunks[7].clone(), chunks[11].clone()]);
        let twos = DAMessage::Dissemination(twos);
        nodes[1].1.ingest(twos, &author(), NOW);

        let second_hop = drain_all(&mut nodes);
        deliver(&mut nodes, second_hop, &cut_off, NOW);
        assert_eq!(decoded(&mut nodes[0].1), vec![message.clone()]);
        assert_eq!(decoded(&mut nodes[1].1), vec![message.clone()]);
        assert!(decoded(&mut nodes[2].1).is_empty());

        // consensus pins the proposal on 3 with holder 1: 3 asks 1 and the
        // proposer for the signed header, its own chunks and theirs
        let holder = nodes[2].0.validator_data.index_of(&NodeId::dummy(1));
        let pin = ChorusDACommand::Pin {
            j: Lane::new_unchecked(0),
            pid: header.pid(),
            holders: ValidatorSet::from_iter(holder),
        };
        let first_pull = NOW + timing().pull_delay;
        nodes[2].1.handle_command(pin, first_pull);
        let pulls = drain_all(&mut nodes);
        assert_eq!(pulls.len(), 2);
        deliver(&mut nodes, pulls, &BTreeSet::new(), first_pull);

        // 1 decoded: it answers with the signed header message and one
        // dissemination, which carries the chunks of 3 and its own
        let replies = drain_all(&mut nodes);
        assert_eq!(replies.len(), 2);
        let disseminations = replies.iter().map(|(_, outbound)| outbound);
        assert_eq!(chunk_ids(disseminations), [1, 2, 5, 6, 9, 10]);
        deliver(&mut nodes, replies, &BTreeSet::new(), first_pull);
        assert_eq!(decoded(&mut nodes[2].1), vec![message]);
    }
}
