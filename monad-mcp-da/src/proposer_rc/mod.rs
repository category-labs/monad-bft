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

mod recovery;
mod unverified;

use monad_mcp_common::{
    ValidatorSet,
    spec::{ProposalHeader as _, ValidatorData as _},
};
use recovery::{Recovery, everything_missing};
use unverified::UnverifiedChunkStores;

use super::{
    egress::ChunkEgress,
    header::validate_signed_header_msg,
    instance_rc::{Missing, RaptorcastInstance},
    message::{Dissemination, Pull},
    pending_chunk_store::PendingChunkStore,
    runtime::{DAContext, Timing},
    types::{
        NodeId, ProposalDAEvent, ProposalHeader, ProposalId, ProposalScope, SignedProposalHeader,
        Timestamp,
    },
    wire::SignedHeaderMsg,
};

// Two signed headers prove equivocation, so a third one without a pin
// adds nothing.
const KEPT_WITHOUT_PIN: usize = 2;

// The raptorcast of one lane of one slot. The lane keeps each proposal
// whose signed header it admits, and serves it. A pin names a proposal that
// consensus needs decoded, and the lane pulls what that proposal lacks.
pub struct ProposerRaptorcast {
    scope: ProposalScope,
    proposer: NodeId,
    timing: Timing,
    // D_s + Delta: nothing is pulled for a pin before this time
    first_pull: Timestamp,

    unverified: UnverifiedChunkStores,
    // The proposals with a signed header: the first two that arrive, and
    // each pinned one. Consensus got the signed header of each.
    kept: Vec<RaptorcastInstance>,
    pins: Vec<Pin>,
    // An honest node sends only a signed header message that it verified,
    // so the sender of an invalid one is not heard again.
    faulty_header_senders: ValidatorSet,
    events: Vec<ProposalDAEvent>,
}

// a proposal that consensus needs decoded
struct Pin {
    recovery: Recovery,
    // the chunks of the proposal that wait for its signed header
    waiting: Option<PendingChunkStore>,
}

impl Pin {
    // None once the proposal resolved
    fn missing(&self, kept: &[RaptorcastInstance], context: &DAContext) -> Option<Missing> {
        let pid = self.recovery.pid();
        if let Some(instance) = kept.iter().find(|instance| instance.pid() == pid) {
            return instance.missing();
        }
        match &self.waiting {
            Some(store) => Some(store.missing()),
            None => Some(everything_missing(context)),
        }
    }
}

impl ProposerRaptorcast {
    pub(crate) fn new(
        scope: ProposalScope,
        proposer: NodeId,
        deadline: Timestamp,
        timing: Timing,
    ) -> Self {
        Self {
            scope,
            proposer,
            timing,
            first_pull: deadline + timing.pull_delay,
            unverified: UnverifiedChunkStores::default(),
            kept: Vec::new(),
            pins: Vec::new(),
            faulty_header_senders: ValidatorSet::new(),
            events: Vec::new(),
        }
    }

    pub(crate) fn take_events(&mut self) -> Vec<ProposalDAEvent> {
        std::mem::take(&mut self.events)
    }

    fn kept_position(&self, header: &ProposalHeader) -> Option<usize> {
        let is_of_header = |instance: &RaptorcastInstance| instance.header() == header;
        self.kept.iter().position(is_of_header)
    }

    fn pin_position(&self, pid: &ProposalId) -> Option<usize> {
        self.pins.iter().position(|pin| pin.recovery.pid() == *pid)
    }

    // The chunks of a kept proposal go to its instance. The others wait
    // for their signed header.
    pub(crate) fn ingest(
        &mut self,
        dissemination: Dissemination,
        sender: &NodeId,
        now: Timestamp,
        context: &DAContext,
        egress: &mut ChunkEgress,
    ) {
        let Dissemination { header, chunks } = dissemination;
        if let Some(position) = self.kept_position(&header) {
            let instance = &mut self.kept[position];
            for (chunk_id, data) in chunks {
                if let Err(err) = instance.ingest(chunk_id, data, sender, egress) {
                    tracing::debug!(chunk_id, ?err, "dropping invalid chunk");
                }
            }
            self.collect_progress(position, egress);
            return;
        }

        let Some(store) = self.waiting_store(&header, sender, context) else {
            return;
        };
        let known_senders = store.num_senders();
        for (chunk_id, data) in chunks {
            if let Err(err) = store.ingest(chunk_id, data, sender) {
                tracing::debug!(chunk_id, ?err, "dropping invalid chunk");
            }
        }
        // a new sender can bring the stake of the senders above 1/3
        if store.num_senders() > known_senders {
            self.pull(now, context, egress);
        }
    }

    // Where a chunk without a signed header waits: with the pin of its
    // proposal, or with the unverified chunks of a lane that keeps no
    // proposal.
    fn waiting_store(
        &mut self,
        header: &ProposalHeader,
        sender: &NodeId,
        context: &DAContext,
    ) -> Option<&mut PendingChunkStore> {
        let waits_with = |pin: &Pin| {
            let store = pin.waiting.as_ref();
            store.is_some_and(|store| store.layout.header() == header)
        };
        if let Some(position) = self.pins.iter().position(waits_with) {
            return self.pins[position].waiting.as_mut();
        }
        if let Some(position) = self.pin_without_chunks(header) {
            let store = PendingChunkStore::new(header.clone(), &self.proposer, context);
            let pin = &mut self.pins[position];
            pin.waiting = store;
            return pin.waiting.as_mut();
        }
        if !self.kept.is_empty() {
            return None;
        }
        let proposer = &self.proposer;
        self.unverified.entry(header, sender, proposer, context)
    }

    // The pin of the header's proposal, when no chunk of it waits yet. The
    // caller must ensure that the proposal is not kept.
    fn pin_without_chunks(&self, header: &ProposalHeader) -> Option<usize> {
        let has_no_chunks = |pin: &Pin| pin.waiting.is_none();
        if !self.pins.iter().any(has_no_chunks) {
            return None;
        }
        let pid = header.pid();
        let mut pins = self.pins.iter();
        pins.position(|pin| has_no_chunks(pin) && pin.recovery.pid() == pid)
    }

    // Keeps the proposal of a valid signed header message: one of the
    // first two, or a pinned one. Consensus gets each signed header once.
    pub(crate) fn ingest_signed_header(
        &mut self,
        message: SignedHeaderMsg,
        sender: &NodeId,
        context: &DAContext,
        egress: &mut ChunkEgress,
    ) {
        let header = &message.signed_header.header;
        if self.kept_position(header).is_some() {
            return;
        }
        let pin = self.pin_position(&header.pid());
        let is_admissible = pin.is_some() || self.kept.len() < KEPT_WITHOUT_PIN;
        if !is_admissible || !self.may_send_header(sender, header, pin, context) {
            return;
        }
        if !validate_signed_header_msg(&message, &context.validator_data, &self.proposer) {
            let pid = header.pid();
            tracing::debug!(?pid, ?sender, "dropping an invalid signed header message");
            let sender = context.validator_data.index_of(sender);
            self.faulty_header_senders.extend(sender);
            return;
        }

        let SignedHeaderMsg {
            signed_header,
            frontier,
        } = message;
        let reported = signed_header.clone();
        let SignedProposalHeader { header, sig } = signed_header;
        let Some(waiting) = self.take_waiting(header, pin, context) else {
            return;
        };
        self.events.push(ProposalDAEvent::HeaderReceived(reported));
        let (self_id, window) = (&context.self_id, self.timing.serve_window);
        let instance = RaptorcastInstance::new(waiting, sig, frontier, self_id, window, egress);
        self.kept.push(instance);
        // the unverified chunks of the other proposals go
        self.unverified = UnverifiedChunkStores::default();
        self.collect_progress(self.kept.len() - 1, egress);
    }

    // A signed header is not relayed. It comes from its proposer, from a
    // holder that its pin names, or from a node whose chunks of the
    // proposal wait.
    fn may_send_header(
        &self,
        sender: &NodeId,
        header: &ProposalHeader,
        pin: Option<usize>,
        context: &DAContext,
    ) -> bool {
        let validators = &context.validator_data;
        let is_faulty = |index| self.faulty_header_senders.contains(index);
        if validators.index_of(sender).is_some_and(is_faulty) {
            return false;
        }
        if *sender == self.proposer {
            return true;
        }
        let sent_chunks = |store: &PendingChunkStore| store.has_sender(sender);
        let Some(pin) = pin else {
            return self.unverified.get(header).is_some_and(sent_chunks);
        };
        let pin = &self.pins[pin];
        let is_holder = pin.recovery.has_holder(sender, validators);
        let has_waiting_chunks = pin.waiting.as_ref().is_some_and(sent_chunks);
        is_holder || has_waiting_chunks
    }

    // The chunks that waited for the signed header, or a store with none.
    // None: no tree fits the header's message among the validators
    fn take_waiting(
        &mut self,
        header: ProposalHeader,
        pin: Option<usize>,
        context: &DAContext,
    ) -> Option<PendingChunkStore> {
        let waiting = pin.and_then(|pin| self.pins[pin].waiting.take());
        if waiting.is_some() {
            return waiting;
        }
        self.unverified.take(header, &self.proposer, context)
    }

    fn collect_progress(&mut self, kept: usize, egress: &mut ChunkEgress) {
        let instance = &mut self.kept[kept];
        let pid = instance.pid();
        // a decode also fulfils the obligation, so it comes first
        let resolved = instance.try_resolve(egress);
        if instance.take_obligation_fulfilled() {
            self.events.push(ProposalDAEvent::ObligationFulfilled(pid));
        }
        if let Some(resolved) = resolved {
            if resolved.is_err() {
                tracing::debug!(?pid, "proposal does not encode back to its root");
            }
            self.events.push(ProposalDAEvent::Resolved(pid, resolved));
        }
    }

    // A proposal that consensus needs decoded, and nodes that hold it. A
    // pin of a pinned proposal adds holders. No pin drops a proposal.
    pub(crate) fn pin(&mut self, pid: ProposalId, mut holders: ValidatorSet, context: &DAContext) {
        holders.extend(context.validator_data.index_of(&self.proposer));
        if let Some(position) = self.pin_position(&pid) {
            self.pins[position].recovery.add_holders(&holders);
            return;
        }

        let recovery = Recovery::new(
            self.scope,
            pid,
            context.self_id,
            holders,
            self.first_pull,
            self.timing.pull_interval,
        );
        let waiting = self.unverified.take_store(&pid);
        self.pins.push(Pin { recovery, waiting });
    }

    // Consensus halted the slot: from now on only this proposal is pulled,
    // or none. The proposals of the other pins stay kept and served.
    pub(crate) fn halt(&mut self, pid: Option<ProposalId>) {
        self.pins.retain(|pin| Some(pin.recovery.pid()) == pid);
    }

    // the pulls that are due by now
    pub(crate) fn pull(&mut self, now: Timestamp, context: &DAContext, egress: &mut ChunkEgress) {
        if self.kept.is_empty() {
            let interval = self.timing.pull_interval;
            self.unverified
                .pull_headers(self.scope, now, interval, context, egress);
        }
        for pin in &mut self.pins {
            let Some(missing) = pin.missing(&self.kept, context) else {
                continue;
            };
            for (to, pull) in pin.recovery.pull(missing, now, &context.validator_data) {
                egress.enqueue_pull(to, pull);
            }
        }
    }

    // Each kept proposal is served: this node holds its signed header.
    pub(crate) fn serve(
        &mut self,
        pull: &Pull,
        requester: &NodeId,
        now: Timestamp,
        egress: &mut ChunkEgress,
    ) {
        let mut kept = self.kept.iter_mut();
        let Some(instance) = kept.find(|instance| instance.pid() == pull.pid) else {
            return;
        };
        instance.serve(pull, requester, now, egress);
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{
        super::{
            chunk::WireChunkId,
            message::{ChunksSubset, DAMessage},
            scheme::{InvalidEncoding, MerkleFrontier},
            test_util::{
                MESSAGE_LEN, NOW, SLOT, author, context, group, inconsistent_proposal_chunks,
                proposal_chunks, proposal_chunks_from, timing,
            },
            types::{Lane, MerkleHash, TimestampDelta},
            wire::Chunk,
        },
        *,
    };

    // the validators of the epoch with these dummy ids
    fn validators<const N: usize>(context: &DAContext, ids: [u64; N]) -> ValidatorSet {
        let index = |id| {
            let node = NodeId::dummy(id);
            context.validator_data.index_of(&node).expect("a validator")
        };
        ids.into_iter().map(index).collect()
    }

    // the lane of the author, with its deadline now
    fn lane() -> ProposerRaptorcast {
        let scope = ProposalScope::new(SLOT, Lane::new_unchecked(0));
        ProposerRaptorcast::new(scope, author(), NOW, timing())
    }

    fn after(millis: u64) -> Timestamp {
        NOW + TimestampDelta::from_millis(millis)
    }

    fn message(payload: u8) -> Bytes {
        Bytes::from(vec![payload; MESSAGE_LEN])
    }

    fn ids(ids: impl IntoIterator<Item = WireChunkId>) -> ChunksSubset {
        ChunksSubset::Narrowed(ids.into_iter().collect())
    }

    // what a test does to a lane, with the messages that leave
    struct Node {
        lane: ProposerRaptorcast,
        context: DAContext,
        egress: ChunkEgress,
    }

    impl Node {
        fn new() -> Self {
            Self {
                lane: lane(),
                context: context(),
                egress: ChunkEgress::new(),
            }
        }

        fn header(&mut self, header: &SignedHeaderMsg, sender: u64) {
            let sender = NodeId::dummy(sender);
            let (context, egress) = (&self.context, &mut self.egress);
            self.lane
                .ingest_signed_header(header.clone(), &sender, context, egress);
        }

        fn chunks(&mut self, chunks: &[Chunk], sender: u64) {
            let sender = NodeId::dummy(sender);
            let (context, egress) = (&self.context, &mut self.egress);
            let chunks = group(chunks);
            self.lane.ingest(chunks, &sender, NOW, context, egress);
        }

        fn pin<const N: usize>(&mut self, pid: ProposalId, holders: [u64; N]) {
            let holders = validators(&self.context, holders);
            self.lane.pin(pid, holders, &self.context);
        }

        fn halt(&mut self, pid: Option<ProposalId>) {
            self.lane.halt(pid);
        }

        fn serve(&mut self, pull: &Pull, requester: u64) {
            let requester = NodeId::dummy(requester);
            self.lane.serve(pull, &requester, NOW, &mut self.egress);
        }

        fn events(&mut self) -> Vec<ProposalDAEvent> {
            self.lane.take_events()
        }

        // the sorted wire ids of the chunks that left
        fn sent(&mut self) -> Vec<WireChunkId> {
            let mut ids = Vec::new();
            for outbound in self.egress.drain() {
                if let DAMessage::Dissemination(dissemination) = outbound.message {
                    ids.extend(dissemination.chunks.iter().map(|(id, _)| *id));
                }
            }
            ids.sort();
            ids
        }

        // the pulls that are due, by recipient
        fn pulls(&mut self, now: Timestamp) -> Vec<(u64, Pull)> {
            self.lane.pull(now, &self.context, &mut self.egress);
            let mut pulls = Vec::new();
            for outbound in self.egress.drain() {
                // the relays of earlier chunks are in the buffer too
                let DAMessage::Pull(pull) = outbound.message else {
                    continue;
                };
                let [to] = outbound.to[..] else {
                    panic!("a pull has one recipient");
                };
                let id = (0..4).find(|id| NodeId::dummy(*id) == to);
                pulls.push((id.expect("a validator"), pull));
            }
            pulls.sort_by_key(|(to, _)| *to);
            pulls
        }
    }

    fn parts(pull: &Pull) -> (bool, ChunksSubset, ChunksSubset) {
        (pull.signed_header, pull.mine.clone(), pull.yours.clone())
    }

    #[test]
    fn the_first_signed_header_is_reported_and_its_proposal_admitted() {
        let mut node = Node::new();
        let (header, chunks) = proposal_chunks(&node.context, 1);

        node.header(&header, 0);
        let received = ProposalDAEvent::HeaderReceived(header.signed_header.clone());
        assert_eq!(node.events(), vec![received]);
        // a repeat is no news
        node.header(&header, 0);
        assert!(node.events().is_empty());

        // any two chunks decode
        node.chunks(&chunks[..2], 0);
        let resolved = ProposalDAEvent::Resolved(header.pid(), Ok(message(1)));
        assert!(node.events().contains(&resolved));
    }

    #[test]
    fn chunks_wait_for_the_signed_header() {
        let mut node = Node::new();
        let (header, chunks) = proposal_chunks(&node.context, 1);

        // our chunk 2 from the author, and node 3's chunk 1 from node 3
        node.chunks(&chunks[2..3], 0);
        node.chunks(&chunks[1..2], 3);
        assert!(node.events().is_empty());
        assert!(node.sent().is_empty());

        // the header takes both: ours is relayed at once, and the two decode
        node.header(&header, 0);
        let events = node.events();
        let received = ProposalDAEvent::HeaderReceived(header.signed_header.clone());
        assert_eq!(events[0], received);
        let resolved = ProposalDAEvent::Resolved(header.pid(), Ok(message(1)));
        assert!(events.contains(&resolved));
        // decoding derives our chunk 6, which is relayed too. Our partial
        // chunk 10 covers no node but us.
        assert_eq!(node.sent(), [2, 6]);
    }

    #[test]
    fn a_waiting_chunk_comes_only_from_its_upstream() {
        let mut node = Node::new();
        let (header, chunks) = proposal_chunks(&node.context, 1);

        // our chunk 2 from node 3, and node 3's chunk 1 from node 2
        node.chunks(&chunks[2..3], 3);
        node.chunks(&chunks[1..2], 2);
        node.header(&header, 0);
        assert!(node.sent().is_empty());
        let resolved = |event: &ProposalDAEvent| matches!(event, ProposalDAEvent::Resolved(..));
        assert!(!node.events().iter().any(resolved));
    }

    #[test]
    fn an_invalid_signed_header_message_is_dropped_and_the_chunks_still_wait() {
        let context = context();
        let (header, chunks) = proposal_chunks(&context, 1);
        // the frontier of another proposal, a layer with other nodes, and a
        // header that the proposer did not sign
        let (other, _) = proposal_chunks(&context, 2);
        let forged = MerkleFrontier::new(vec![MerkleHash([7; 32]); 16]);
        let with = |frontier: MerkleFrontier| SignedHeaderMsg {
            signed_header: header.signed_header.clone(),
            frontier,
        };
        let (unsigned, _) = proposal_chunks_from(&context, 2, SLOT, 3);
        let invalid = [
            with(other.frontier),
            with(forged.expect("a layer")),
            unsigned,
        ];

        for invalid in invalid {
            let mut node = Node::new();
            node.chunks(&chunks[2..3], 0);
            node.chunks(&chunks[1..2], 3);
            node.header(&invalid, 0);
            assert!(node.events().is_empty());

            // node 3 relayed a chunk of the proposal, so it may send the header
            node.header(&header, 3);
            let resolved = ProposalDAEvent::Resolved(header.pid(), Ok(message(1)));
            assert!(node.events().contains(&resolved));
        }
    }

    #[test]
    fn the_sender_of_an_invalid_signed_header_message_is_not_heard_again() {
        let mut node = Node::new();
        let (header, chunks) = proposal_chunks(&node.context, 1);
        let (other, _) = proposal_chunks(&node.context, 2);
        let invalid = SignedHeaderMsg {
            signed_header: header.signed_header.clone(),
            frontier: other.frontier,
        };
        node.chunks(&chunks[1..2], 3);

        node.header(&invalid, 3);
        node.header(&header, 3);
        assert!(node.events().is_empty());

        // the proposer is still heard
        node.header(&header, 0);
        let received = ProposalDAEvent::HeaderReceived(header.signed_header.clone());
        assert_eq!(node.events(), vec![received]);
    }

    #[test]
    fn a_signed_header_comes_from_the_proposer_a_sender_of_its_chunks_or_a_holder() {
        let context = context();
        let (header, chunks) = proposal_chunks(&context, 1);
        let received = ProposalDAEvent::HeaderReceived(header.signed_header.clone());

        // node 2 sent no chunk of the proposal
        let mut node = Node::new();
        node.header(&header, 2);
        assert!(node.events().is_empty());
        // node 3 relayed its chunk 1
        node.chunks(&chunks[1..2], 3);
        node.header(&header, 2);
        assert!(node.events().is_empty());
        node.header(&header, 3);
        assert_eq!(node.events(), vec![received.clone()]);

        // the pin names node 2 as a holder
        let mut node = Node::new();
        node.pin(header.pid(), [2]);
        node.header(&header, 3);
        assert!(node.events().is_empty());
        node.header(&header, 2);
        assert_eq!(node.events(), vec![received]);
    }

    #[test]
    fn without_a_pin_a_sender_adds_waiting_chunks_to_one_proposal() {
        let mut node = Node::new();
        let (header_a, a) = proposal_chunks(&node.context, 1);
        let (header_b, b) = proposal_chunks(&node.context, 2);

        // node 3 relays its chunk 1 of both proposals, and the author sends
        // our chunk 2 of the second one
        node.chunks(&a[1..2], 3);
        node.chunks(&b[1..2], 3);
        node.chunks(&b[2..3], 0);

        // the second proposal holds only the author's chunk
        node.header(&header_b, 0);
        assert_eq!(node.sent(), [2]);
        let resolved = |event: &ProposalDAEvent| matches!(event, ProposalDAEvent::Resolved(..));
        assert!(!node.events().iter().any(resolved));

        // the store of the first proposal went away with the admission
        node.header(&header_a, 0);
        let received = ProposalDAEvent::HeaderReceived(header_a.signed_header.clone());
        assert_eq!(node.events(), vec![received]);
    }

    #[test]
    fn a_sender_outside_the_validators_adds_no_waiting_chunk() {
        let mut node = Node::new();
        let (header, chunks) = proposal_chunks(&node.context, 1);

        node.chunks(&chunks[2..3], 9);
        node.header(&header, 9);
        assert!(node.events().is_empty());
        let waiting = node.lane.unverified.get(&header.signed_header.header);
        assert!(waiting.is_none());
    }

    #[test]
    fn the_first_two_signed_headers_are_kept_and_a_third_is_not() {
        let mut node = Node::new();
        let (header_a, a) = proposal_chunks(&node.context, 1);
        let (header_b, b) = proposal_chunks(&node.context, 2);
        node.header(&header_a, 0);
        node.events();

        // evidence of equivocation for consensus
        node.header(&header_b, 0);
        let received = ProposalDAEvent::HeaderReceived(header_b.signed_header.clone());
        assert_eq!(node.events(), vec![received]);
        node.header(&header_b, 0);
        assert!(node.events().is_empty());

        // a third signed header adds nothing to the evidence, and its
        // chunks are dropped
        let (header_c, c) = proposal_chunks(&node.context, 3);
        node.header(&header_c, 0);
        node.chunks(&c[..4], 0);
        assert!(node.events().is_empty());
        assert!(node.sent().is_empty());
        assert_eq!(node.lane.kept.len(), 2);

        // each kept proposal decodes, and our chunks of it are relayed
        node.chunks(&b[..2], 0);
        let resolved = ProposalDAEvent::Resolved(header_b.pid(), Ok(message(2)));
        assert!(node.events().contains(&resolved));
        assert_eq!(node.sent(), [2, 6]);
        node.chunks(&a[..2], 0);
        let resolved = ProposalDAEvent::Resolved(header_a.pid(), Ok(message(1)));
        assert!(node.events().contains(&resolved));
        assert_eq!(node.sent(), [2, 6]);
    }

    #[test]
    fn an_invalid_encoding_resolves_with_its_error() {
        let mut node = Node::new();
        let (header, chunks) = inconsistent_proposal_chunks(&node.context);

        node.header(&header, 0);
        node.chunks(&[chunks[0].clone(), chunks[2].clone()], 0);
        let invalid = ProposalDAEvent::Resolved(header.pid(), Err(InvalidEncoding));
        assert!(node.events().contains(&invalid));
    }

    #[test]
    fn each_kept_proposal_is_served() {
        let mut node = Node::new();
        let (header_a, a) = proposal_chunks(&node.context, 1);
        let (header_b, b) = proposal_chunks(&node.context, 2);
        let whole = |pid| Pull {
            scope: ProposalScope::new(SLOT, Lane::new_unchecked(0)),
            pid,
            signed_header: true,
            mine: ChunksSubset::All,
            yours: ChunksSubset::All,
        };

        // chunks that wait are not served: this node has no signed header
        node.chunks(&a[2..3], 0);
        node.serve(&whole(header_a.pid()), 3);
        assert!(node.egress.drain().is_empty());

        // we hold our chunk 2 and node 3's chunk 5
        node.header(&header_a, 0);
        node.chunks(&a[5..6], 3);
        node.sent();
        node.serve(&whole(header_a.pid()), 3);
        let served = node.egress.drain();
        let header_served = DAMessage::SignedHeader(header_a.clone());
        assert_eq!(served[0].message, header_served);
        assert_eq!(served[0].to, [NodeId::dummy(3)]);
        assert_eq!(served.len(), 2);

        // the second proposal is kept beside the first one
        node.header(&header_b, 0);
        node.chunks(&b[2..3], 0);
        node.sent();
        node.serve(&whole(header_b.pid()), 3);
        let served = node.egress.drain();
        let header_served = DAMessage::SignedHeader(header_b.clone());
        assert_eq!(served[0].message, header_served);
        assert_eq!(served.len(), 2);
    }

    #[test]
    fn a_pin_of_another_proposal_keeps_the_first_one() {
        let mut node = Node::new();
        let (header_a, a) = proposal_chunks(&node.context, 1);
        let (header_b, b) = proposal_chunks(&node.context, 2);
        node.header(&header_a, 0);
        node.chunks(&a[2..3], 0);
        node.events();
        node.sent();

        // the first proposal still takes chunks, and decodes
        node.pin(header_b.pid(), [3]);
        node.chunks(&a[1..2], 3);
        let resolved = ProposalDAEvent::Resolved(header_a.pid(), Ok(message(1)));
        assert!(node.events().contains(&resolved));

        // a holder brings the pinned proposal
        node.header(&header_b, 3);
        node.chunks(&b[..2], 0);
        let events = node.events();
        let received = ProposalDAEvent::HeaderReceived(header_b.signed_header.clone());
        assert_eq!(events[0], received);
        let resolved = ProposalDAEvent::Resolved(header_b.pid(), Ok(message(2)));
        assert!(events.contains(&resolved));
    }

    #[test]
    fn a_pin_of_the_admitted_proposal_keeps_it() {
        let mut node = Node::new();
        let (header, chunks) = proposal_chunks(&node.context, 1);
        node.header(&header, 0);
        node.chunks(&chunks[2..3], 0);
        node.events();

        node.pin(header.pid(), []);
        node.chunks(&chunks[1..2], 3);
        let resolved = ProposalDAEvent::Resolved(header.pid(), Ok(message(1)));
        assert!(node.events().contains(&resolved));
    }

    #[test]
    fn with_a_pin_a_sender_of_another_proposal_adds_chunks_of_the_pinned_one() {
        let mut node = Node::new();
        let (header_a, a) = proposal_chunks(&node.context, 1);
        let (header_b, b) = proposal_chunks(&node.context, 2);

        // node 3 and the author are senders of the first proposal
        node.chunks(&a[1..2], 3);
        node.chunks(&a[2..3], 0);
        node.pin(header_b.pid(), []);

        // the chunks of the pinned proposal wait with its pin, whatever
        // their senders sent before
        node.chunks(&b[1..2], 3);
        node.chunks(&b[2..3], 0);
        node.header(&header_b, 0);
        let resolved = ProposalDAEvent::Resolved(header_b.pid(), Ok(message(2)));
        assert!(node.events().contains(&resolved));

        // the unverified chunks of the first proposal went with that signed
        // header
        node.header(&header_a, 0);
        let received = ProposalDAEvent::HeaderReceived(header_a.signed_header.clone());
        assert_eq!(node.events(), vec![received]);
    }

    #[test]
    fn each_pin_is_pulled_until_the_halt() {
        let mut node = Node::new();
        let (header_a, a) = proposal_chunks(&node.context, 1);
        let (header_b, _) = proposal_chunks(&node.context, 2);
        let (pid_a, pid_b) = (header_a.pid(), header_b.pid());
        let pulled = |pulls: Vec<(u64, Pull)>| -> Vec<ProposalId> {
            pulls.into_iter().map(|(_, pull)| pull.pid).collect()
        };

        node.pin(pid_a, []);
        node.pin(pid_b, []);
        let pids = pulled(node.pulls(after(100)));
        assert!(pids.contains(&pid_a) && pids.contains(&pid_b));

        // the first proposal arrives, one chunk short of a decode
        node.header(&header_a, 0);
        node.chunks(&a[2..3], 0);
        node.events();

        // after the halt only the finalized proposal is pulled
        node.halt(Some(pid_b));
        assert_eq!(pulled(node.pulls(after(300))), [pid_b]);
        // the other proposal is kept: it takes chunks and decodes
        node.chunks(&a[1..2], 3);
        let resolved = ProposalDAEvent::Resolved(pid_a, Ok(message(1)));
        assert!(node.events().contains(&resolved));

        // a lane that is finalized empty pulls nothing
        node.halt(None);
        assert!(node.pulls(after(500)).is_empty());
    }

    #[test]
    fn a_pinned_lane_pulls_what_it_lacks_until_the_proposal_resolves() {
        let mut node = Node::new();
        let (header, chunks) = proposal_chunks(&node.context, 1);
        let all = ChunksSubset::All;
        node.pin(header.pid(), [2]);

        // nothing is pulled before D_s + Delta
        assert!(node.pulls(after(99)).is_empty());

        // nothing is held: the proposer and the holder are asked for the
        // header, our chunks and their own. Node 3 is no holder.
        let pulls = node.pulls(after(100));
        let pulled: Vec<_> = pulls.iter().map(|(to, pull)| (*to, parts(pull))).collect();
        let whole = (true, all.clone(), all);
        assert_eq!(pulled, vec![(0, whole.clone()), (2, whole)]);
        assert!(pulls.iter().all(|(_, pull)| pull.pid == header.pid()));
        // the round trip of a pull has to run out before the next one
        assert!(node.pulls(after(299)).is_empty());

        // A chunk gives the assignment: the pulls name ids. The rounding
        // chunks 8 and 11 of the holders are not relayed to us, so a lane
        // with no signed header does not accept them.
        node.chunks(&chunks[2..3], 0);
        let pulls = node.pulls(after(300));
        let pulled: Vec<_> = pulls.iter().map(|(to, pull)| (*to, parts(pull))).collect();
        let expected = vec![
            (0, (true, ids([6, 10]), ids([0, 4]))),
            (2, (true, ids([6, 10]), ids([3, 7]))),
        ];
        assert_eq!(pulled, expected);

        // with the signed header no pull asks for it
        node.header(&header, 2);
        let pulls = node.pulls(after(500));
        assert!(pulls.iter().all(|(_, pull)| !pull.signed_header));
        assert_eq!(pulls.len(), 2);

        // a resolved proposal lacks nothing
        node.chunks(&chunks[1..2], 3);
        assert!(node.pulls(after(700)).is_empty());
    }

    #[test]
    fn a_pin_of_the_pinned_proposal_adds_holders_and_a_pull_to_them() {
        let mut node = Node::new();
        let (header, _) = proposal_chunks(&node.context, 1);
        node.pin(header.pid(), []);
        let asked_for_header = |pulls: &[(u64, Pull)]| {
            let asked = pulls.iter().filter(|(_, pull)| pull.signed_header);
            asked.map(|(to, _)| *to).collect::<Vec<_>>()
        };
        assert_eq!(asked_for_header(&node.pulls(after(100))), [0]);

        // the new holder is asked at once, and it alone
        node.pin(header.pid(), [3]);
        assert_eq!(asked_for_header(&node.pulls(after(150))), [3]);
        // a known holder does not make a pull due
        node.pin(header.pid(), [3]);
        assert!(node.pulls(after(200)).is_empty());
    }

    #[test]
    fn chunks_from_more_than_a_third_of_the_stake_pull_the_signed_header() {
        let mut node = Node::new();
        let (header, chunks) = proposal_chunks(&node.context, 1);
        let header_only = (true, ChunksSubset::None, ChunksSubset::None);
        let asked = |pulls: Vec<(u64, Pull)>| {
            let mut asked = Vec::new();
            for (to, pull) in pulls {
                assert_eq!(pull.pid, header.pid());
                assert_eq!(parts(&pull), header_only);
                asked.push(to);
            }
            asked
        };

        // the author is one of four equal validators
        node.chunks(&chunks[2..3], 0);
        assert!(node.pulls(NOW).is_empty());

        // With node 3 the senders hold half of the stake. They are asked
        // when the chunk arrives, and again after the interval.
        node.chunks(&chunks[1..2], 3);
        assert_eq!(asked(node.pulls(NOW)), [0, 3]);
        assert!(node.pulls(after(199)).is_empty());
        assert_eq!(asked(node.pulls(after(200))), [0, 3]);

        // with the signed header and no pin nothing is pulled
        node.header(&header, 3);
        assert!(node.pulls(after(400)).is_empty());
    }
}
