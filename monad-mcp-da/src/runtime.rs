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

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

use monad_mcp_cadence::spec::ProposalHeader as _;

use super::{
    chunk::{ChunkRequest, ProposalEnvelope},
    egress::{Dissemination, HeaderDissemination},
    header::InvalidProposalHeader,
    scheme::Resolved,
    slot_rc::SlotRaptorcast,
    types::{
        ChorusDACommand, ChorusDAEvent, EpochHandle, Lane, NodeCredential, NodeId, Outbound,
        Proposal, ProposalId, ProposalKeyPair, ProposalScope, Qos, Scheme, Slot, SlotLifecycle,
        SlotOutOfBound, Timestamp, TimestampDelta, ValidatorData, WirePriority,
    },
    wire::{SignedHeaderMsg, proposal::AuthoredProposal},
};

// What this node needs to take part in the DA of one slot: its id, its
// proposal key and the validators of the slot.
#[derive(Clone)]
pub struct DAContext {
    pub self_id: NodeId,
    pub key_pair: Arc<ProposalKeyPair>,
    pub validator_data: Arc<ValidatorData>,
}

#[derive(Clone, Copy)]
pub struct DAConfig {
    // keep completed slots for additional time (measured in slots),
    // still ingesting chunks and serving peer chunk recovery requests.
    pub completed_slot_retention: u64,
    // capital Delta from the paper
    pub delta: TimestampDelta,
}

impl DAConfig {
    pub(crate) fn timing(&self) -> Timing {
        Timing {
            pull_delay: self.delta,
            pull_interval: self.delta * 2,
            serve_window: self.delta,
        }
    }
}

// when a proposer's pulls happen, and how often its requests are served
#[derive(Clone, Copy)]
pub(crate) struct Timing {
    // from the slot deadline, when owners release their relays
    pub(crate) pull_delay: TimestampDelta,
    pub(crate) pull_interval: TimestampDelta,
    // shorter than pull_interval, so jittered honest requests still fit
    pub(crate) serve_window: TimestampDelta,
}

pub struct DARuntime {
    config: DAConfig,
    credential: NodeCredential,
    epoch_handle: EpochHandle,
    raptorcast_map: BTreeMap<Slot, SlotRaptorcast>,

    // the next pass over every slot's pulls
    next_tick: Timestamp,

    outbox: VecDeque<DAOutput>,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ChunkPull {
    pub slot: Slot,
    pub lane: Lane,
    pub request: ChunkRequest,
}

impl DARuntime {
    pub fn new(config: DAConfig, credential: &NodeCredential, epoch_handle: EpochHandle) -> Self {
        Self {
            config,
            credential: credential.clone(),
            epoch_handle,
            raptorcast_map: Default::default(),
            next_tick: Timestamp::GENESIS,
            outbox: Default::default(),
        }
    }

    pub fn ingest(
        &mut self,
        sender: &NodeId,
        envelope: ProposalEnvelope,
    ) -> Result<(), InvalidProposalHeader> {
        let slot = envelope.header().slot();
        let Some(slot_raptorcast) = self.raptorcast_map.get_mut(&slot) else {
            return Err(InvalidProposalHeader::SlotOutOfRange);
        };

        slot_raptorcast.ingest(sender, envelope)?;
        self.collect(slot);
        Ok(())
    }

    pub fn ingest_signed_header(
        &mut self,
        message: SignedHeaderMsg,
    ) -> Result<(), InvalidProposalHeader> {
        let slot = message.signed_header.slot();
        let Some(slot_raptorcast) = self.raptorcast_map.get_mut(&slot) else {
            return Err(InvalidProposalHeader::SlotOutOfRange);
        };

        slot_raptorcast.ingest_signed_header(message)?;
        self.collect(slot);
        Ok(())
    }

    // our proposal. The signed header message goes to every validator.
    // With a send order, the first hop of the chunks goes out validator by
    // validator in that order (`AuthoredProposal::into_disseminations_in`);
    // without, in chunk-id order
    pub fn propose(&mut self, scheme: Scheme, proposal: Proposal, send_order: Option<&[NodeId]>) {
        let Ok(context) = self.context_at(proposal.slot) else {
            tracing::warn!(slot = ?proposal.slot, "no validators for the slot of our proposal");
            return;
        };
        let authored = AuthoredProposal::build(scheme, &context, &proposal);
        let Some(mut authored) = authored else {
            tracing::warn!("proposal does not fit the scheme");
            return;
        };

        // our own instance takes the chunks only under the signed header
        if let Err(reason) = self.ingest_signed_header(authored.signed_header_msg()) {
            tracing::error!(?reason, "rejected our own signed header");
        }
        let header_dissemination = authored.header_dissemination();
        self.outbox
            .push_back(DAOutput::SendHeader(header_dissemination));

        let self_id = self.credential.node_id;
        if let Some(own_envelope) = authored.split_off(&self_id) {
            self.ingest_own(own_envelope);
        }

        // optimization: ingest all chunks for early decode, so peers
        // don't have to relay back to author.
        self.ingest_own(authored.envelope());

        let disseminations = match send_order {
            Some(order) => authored.into_disseminations_in(order),
            None => authored.into_disseminations(),
        };
        for dissemination in disseminations {
            self.outbox.push_back(DAOutput::Send(dissemination));
        }
    }

    fn ingest_own(&mut self, envelope: ProposalEnvelope) {
        let self_id = self.credential.node_id;
        if let Err(reason) = self.ingest(&self_id, envelope) {
            tracing::error!(?reason, "rejected our own proposal envelope");
        }
    }

    // move the slot's pending outputs to the outbox
    fn collect(&mut self, slot: Slot) {
        let Some(slot_raptorcast) = self.raptorcast_map.get_mut(&slot) else {
            return;
        };

        let mut outputs = Vec::new();
        for (to, message) in slot_raptorcast.drain_requests() {
            let qos = Qos {
                priority: WirePriority::High,
                repeat_until: None,
            };
            outputs.push(DAOutput::Pull(Outbound { to, message, qos }));
        }
        for (lane, pid, message) in slot_raptorcast.drain_resolved() {
            let scope = ProposalScope::new(slot, lane);
            outputs.push(DAOutput::Resolved {
                scope,
                pid,
                message,
            });
        }
        for event in slot_raptorcast.drain_events() {
            outputs.push(DAOutput::Consensus(slot, event));
        }
        for message in slot_raptorcast.drain_headers() {
            outputs.push(DAOutput::SendHeader(message));
        }
        for message in slot_raptorcast.drain_messages() {
            outputs.push(DAOutput::Send(message));
        }
        self.outbox.extend(outputs);
    }

    // the first event of a slot. Consensus opens each slot once
    fn open_slot(&mut self, slot: Slot, deadline: Timestamp) {
        if self.raptorcast_map.contains_key(&slot) {
            tracing::warn!(?slot, "ignoring a second opening of a slot");
            return;
        }
        // Consensus opens a slot only where its epoch is known.
        let context = self
            .context_at(slot)
            .expect("no validators for an open slot");
        let proposer_set = self
            .epoch_handle
            .proposers_at(slot)
            .expect("no proposer set for an open slot");
        let timing = self.config.timing();
        let slot_raptorcast = SlotRaptorcast::new(context, slot, deadline, &proposer_set, timing);
        self.raptorcast_map.insert(slot, slot_raptorcast);
    }

    fn context_at(&self, slot: Slot) -> Result<DAContext, SlotOutOfBound> {
        let validator_data = self.epoch_handle.validators_at(slot)?;
        Ok(DAContext {
            self_id: self.credential.node_id,
            key_pair: self.credential.proposal_key.clone(),
            validator_data,
        })
    }

    pub fn handle_chunk_request(&mut self, req: ChunkPull, from: &NodeId, now: Timestamp) {
        let ChunkPull {
            slot,
            lane,
            request,
        } = req;

        let Some(slot_raptorcast) = self.raptorcast_map.get_mut(&slot) else {
            tracing::debug!(?slot, "dropping a chunk request for a slot not open");
            return;
        };

        slot_raptorcast.handle_chunk_request(request, lane, from, now);
        self.collect(slot);
    }

    pub fn handle_slot_lifecycle(&mut self, event: SlotLifecycle) {
        match event {
            SlotLifecycle::Opened { slot, deadline } => self.open_slot(slot, deadline),
            SlotLifecycle::Completed { .. } => {}
            SlotLifecycle::CapAdvance { cap } => self.close_slots(cap),
        }
    }

    pub fn handle_command(&mut self, command: ChorusDACommand, slot: Slot, now: Timestamp) {
        let Some(slot_raptorcast) = self.raptorcast_map.get_mut(&slot) else {
            tracing::warn!(?slot, ?command, "dropping a command for a slot not open");
            return;
        };
        slot_raptorcast.handle_command(command, now);
        self.collect(slot);
    }

    pub fn next_tick(&self) -> Timestamp {
        self.next_tick
    }

    // passes come Delta apart and act on whatever is due
    pub fn handle_tick(&mut self, now: Timestamp) {
        let slots: Vec<Slot> = self.raptorcast_map.keys().copied().collect();
        for slot in slots {
            let Some(slot_raptorcast) = self.raptorcast_map.get_mut(&slot) else {
                continue;
            };
            slot_raptorcast.tick(now);
            self.collect(slot);
        }
        self.next_tick = now + self.config.delta;
    }

    pub fn poll(&mut self) -> Option<DAOutput> {
        self.outbox.pop_front()
    }

    // drop the slots closed by the cap, once past retention
    fn close_slots(&mut self, cap: Slot) {
        let kept_slot_cap = cap
            .checked_sub(self.config.completed_slot_retention)
            .unwrap_or(Slot::MIN);
        // todo: gc after execution certificate, or can affect fast path liveness
        self.raptorcast_map.retain(|&slot, _| slot >= kept_slot_cap);
    }
}

pub enum DAOutput {
    // notification for the consensus layer's slot instance
    Consensus(Slot, ChorusDAEvent),

    // the message of the proposal (slot, lane, pid), or why it has none,
    // for the layer that recovers proposals
    Resolved {
        scope: ProposalScope,
        pid: ProposalId,
        message: Resolved,
    },

    // deliver a proposal's signed header message to peers
    SendHeader(HeaderDissemination),

    // deliver a proposal's chunks to peers
    Send(Dissemination),

    // request chunks from a peer
    Pull(Outbound<ChunkPull, NodeId>),
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{
        super::{
            chunk::ChunkRequestType,
            test_util::{
                MESSAGE_LEN, NOW, SLOT, author, context, da_config, epoch_handle, group,
                proposal_chunks, proposal_chunks_from,
            },
            types::{NodeCredential, ProposalDAEvent, Timestamp},
        },
        *,
    };

    // the runtime of validator 1 among 4, where validator 0 proposes
    fn runtime(retention: u64) -> DARuntime {
        runtime_of(1, retention)
    }

    fn runtime_of(validator: u64, retention: u64) -> DARuntime {
        let config = DAConfig {
            completed_slot_retention: retention,
            ..da_config()
        };
        let epoch_handle = epoch_handle(4, vec![author()]);
        DARuntime::new(config, &NodeCredential::dummy(validator), epoch_handle)
    }

    fn open(runtime: &mut DARuntime, slots: impl IntoIterator<Item = u64>) {
        for slot in slots {
            let opened = SlotLifecycle::Opened {
                slot: Slot(slot),
                deadline: Timestamp::GENESIS,
            };
            runtime.handle_slot_lifecycle(opened);
        }
    }

    fn outputs(runtime: &mut DARuntime) -> Vec<DAOutput> {
        let mut outputs = Vec::new();
        while let Some(output) = runtime.poll() {
            outputs.push(output);
        }
        outputs
    }

    #[test]
    fn ingestion_is_bounded_by_the_opened_slots() {
        let mut runtime = runtime(1);
        let context = context();
        let (_, chunks) = proposal_chunks(&context, 1);

        let closed = runtime.ingest(&author(), group(&chunks[..1]));
        assert_eq!(closed, Err(InvalidProposalHeader::SlotOutOfRange));

        open(&mut runtime, [0, 1]);
        assert_eq!(runtime.ingest(&author(), group(&chunks[..1])), Ok(()));

        let (_, later) = proposal_chunks_from(&context, 0, Slot(5), 1);
        let beyond = runtime.ingest(&author(), group(&later[..1]));
        assert_eq!(beyond, Err(InvalidProposalHeader::SlotOutOfRange));
    }

    #[test]
    fn slots_below_the_cap_are_kept_for_the_retention_then_dropped() {
        let mut runtime = runtime(1);
        let context = context();
        open(&mut runtime, [0, 1, 2]);
        let (_, slot0) = proposal_chunks_from(&context, 0, Slot(0), 1);
        let (_, slot1) = proposal_chunks_from(&context, 0, Slot(1), 1);
        assert_eq!(runtime.ingest(&author(), group(&slot0[..1])), Ok(()));
        assert_eq!(runtime.ingest(&author(), group(&slot1[..1])), Ok(()));

        // cap 1 closes slot 0, kept for one slot of retention
        runtime.handle_slot_lifecycle(SlotLifecycle::CapAdvance { cap: Slot(1) });
        assert_eq!(runtime.ingest(&author(), group(&slot0[1..2])), Ok(()));

        // cap 2: slot 0 leaves the retention window, slot 1 stays
        runtime.handle_slot_lifecycle(SlotLifecycle::CapAdvance { cap: Slot(2) });
        let retired = runtime.ingest(&author(), group(&slot0[2..3]));
        assert_eq!(retired, Err(InvalidProposalHeader::SlotOutOfRange));
        assert_eq!(runtime.ingest(&author(), group(&slot1[1..2])), Ok(()));
    }

    #[test]
    fn a_decode_reaches_execution_then_consensus_then_the_wire() {
        let mut runtime = runtime(1);
        let context = context();
        open(&mut runtime, [0, 1]);
        runtime.handle_command(ChorusDACommand::ReleaseChunks, SLOT, NOW);
        let (header, chunks) = proposal_chunks(&context, 1);
        runtime
            .ingest_signed_header(header.clone())
            .expect("signed by the proposer");
        runtime
            .ingest(&author(), group(&chunks[..3]))
            .expect("valid");

        let mut decoded_at = None;
        let mut consensus_decoded_at = None;
        let mut disseminated_at = Vec::new();
        for (i, output) in outputs(&mut runtime).iter().enumerate() {
            match output {
                DAOutput::Resolved {
                    scope,
                    pid,
                    message,
                } => {
                    assert_eq!(
                        (scope.slot, scope.lane, *pid),
                        (SLOT, Lane::new_unchecked(0), header.pid())
                    );
                    assert_eq!(message, &Ok(Bytes::from(vec![1u8; MESSAGE_LEN])));
                    decoded_at = Some(i);
                }
                DAOutput::Consensus(slot, event) => {
                    assert_eq!(*slot, SLOT);
                    if event.event == ProposalDAEvent::Decoded(header.pid()) {
                        consensus_decoded_at = Some(i);
                    }
                }
                DAOutput::Send(dissemination) => {
                    // we did not propose, so nothing is prioritized
                    assert_eq!(dissemination.qos, Qos::default());
                    // our chunk 2 on arrival and 6 once derivable, one message
                    let ids: Vec<_> = dissemination.message.chunk_data().keys().copied().collect();
                    assert_eq!(ids, [2, 6]);
                    disseminated_at.push(i);
                }
                DAOutput::SendHeader(_) => panic!("no peer asked for the header"),
                DAOutput::Pull(_) => panic!("nothing to recover"),
            }
        }

        let decoded_at = decoded_at.expect("the message is delivered");
        let consensus_decoded_at = consensus_decoded_at.expect("consensus learns of it");
        assert!(consensus_decoded_at > decoded_at);
        assert_eq!(disseminated_at.len(), 1);
        assert!(disseminated_at[0] > decoded_at);
    }

    #[test]
    fn our_proposal_leaves_as_a_signed_header_message_and_then_its_chunks() {
        let mut runtime = runtime_of(0, 1);
        let context = context();
        open(&mut runtime, [0, 1]);
        runtime.handle_command(ChorusDACommand::ReleaseChunks, SLOT, NOW);
        let (header, chunks) = proposal_chunks(&context, 1);
        let proposal = Proposal {
            slot: SLOT,
            lane: Lane::new_unchecked(0),
            payload: Bytes::from(vec![1u8; MESSAGE_LEN]),
        };
        runtime.propose(Scheme::D33, proposal, None);

        let mut header_at = None;
        let mut resolved = Vec::new();
        let mut events = Vec::new();
        let mut first_hop = Vec::new();
        for (i, output) in outputs(&mut runtime).into_iter().enumerate() {
            match output {
                DAOutput::SendHeader(dissemination) => {
                    assert_eq!(dissemination.message, header);
                    assert_eq!(dissemination.qos.priority, WirePriority::High);
                    let mut to = dissemination.to;
                    to.sort();
                    assert_eq!(to, [1, 2, 3].map(NodeId::dummy));
                    assert!(header_at.replace(i).is_none());
                }
                DAOutput::Send(dissemination) => {
                    assert!(header_at.is_some_and(|header_at| header_at < i));
                    first_hop.extend(dissemination.message.chunk_data().keys().copied());
                }
                DAOutput::Resolved { message, .. } => resolved.push(message),
                DAOutput::Consensus(_, event) => events.push(event.event),
                DAOutput::Pull(_) => panic!("nothing to recover"),
            }
        }

        // our own instance takes the proposal like one from a peer
        assert_eq!(resolved, [Ok(Bytes::from(vec![1u8; MESSAGE_LEN]))]);
        let seen = ProposalDAEvent::HeaderSeen(header.signed_header.clone());
        assert_eq!(events.first(), Some(&seen));
        assert!(events.contains(&ProposalDAEvent::Decoded(header.pid())));

        // the others' chunks leave on the first hop, ours by relay. Our
        // partial chunk 8 covers no node but us.
        first_hop.sort();
        let mut sent: Vec<_> = chunks.iter().map(|chunk| chunk.chunk_id).collect();
        sent.retain(|chunk_id| *chunk_id != 8);
        assert_eq!(first_hop, sent);
    }

    #[test]
    fn chunk_requests_for_unknown_slots_are_ignored() {
        let mut runtime = runtime(1);
        let context = context();
        open(&mut runtime, [0, 1]);
        let (header, _) = proposal_chunks(&context, 1);

        let unknown_slot = ChunkPull {
            slot: Slot(7),
            lane: Lane::new_unchecked(0),
            request: ChunkRequest::all(header.pid(), ChunkRequestType::YourChunks),
        };
        runtime.handle_chunk_request(unknown_slot, &NodeId::dummy(2), NOW);
        assert!(outputs(&mut runtime).is_empty());
    }

    #[test]
    fn pulls_leave_as_recovery_requests_once_due() {
        let mut runtime = runtime(1);
        let context = context();
        let (header, chunks) = proposal_chunks(&context, 1);
        let at = |millis| NOW + TimestampDelta::from_millis(millis);
        for slot in [0, 1] {
            let opened = SlotLifecycle::Opened {
                slot: Slot(slot),
                deadline: at(100),
            };
            runtime.handle_slot_lifecycle(opened);
        }

        // the tick is due from the start, then every Delta
        assert_eq!(runtime.next_tick(), NOW);
        runtime
            .ingest_signed_header(header.clone())
            .expect("signed by the proposer");
        runtime
            .ingest(&author(), group(&chunks[..1]))
            .expect("valid");
        outputs(&mut runtime);

        // within the grace period nothing is asked
        runtime.handle_tick(at(100));
        assert_eq!(runtime.next_tick(), at(200));
        assert!(outputs(&mut runtime).is_empty());

        // then the author for ours and for its own, and every other owner
        // for theirs
        runtime.handle_tick(at(200));
        let mut peers = Vec::new();
        for output in outputs(&mut runtime) {
            let DAOutput::Pull(outbound) = output else {
                continue;
            };
            let request = outbound.message;
            assert_eq!((request.slot, request.lane), (SLOT, Lane::new_unchecked(0)));
            assert_eq!(request.request.pid, header.pid());
            peers.push(outbound.to);
        }
        peers.sort();
        assert_eq!(
            peers,
            [
                NodeId::dummy(0),
                NodeId::dummy(0),
                NodeId::dummy(2),
                NodeId::dummy(3)
            ]
        );
    }
}
