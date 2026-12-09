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

use super::{
    egress::DAOutbound,
    message::DAMessage,
    slot_rc::SlotRaptorcast,
    types::{
        ChorusDACommand, ChorusDAEvent, EpochHandle, NodeId, Slot, SlotLifecycle, SlotOutOfBound,
        Timestamp, TimestampDelta, ValidatorData,
    },
};

// What this node needs to take part in the DA of one slot: its id and the
// validators of the slot.
#[derive(Clone)]
pub struct DAContext {
    pub self_id: NodeId,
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
    // from the slot deadline to the first pull for a pin
    pub(crate) pull_delay: TimestampDelta,
    pub(crate) pull_interval: TimestampDelta,
    // shorter than pull_interval, so jittered honest requests still fit
    pub(crate) serve_window: TimestampDelta,
}

pub struct DARuntime {
    config: DAConfig,
    self_id: NodeId,
    epoch_handle: EpochHandle,
    raptorcast_map: BTreeMap<Slot, SlotRaptorcast>,

    // the next pass over every slot's pulls
    next_tick: Timestamp,

    outbox: VecDeque<DAOutput>,
}

impl DARuntime {
    pub fn new(config: DAConfig, self_id: NodeId, epoch_handle: EpochHandle) -> Self {
        Self {
            config,
            self_id,
            epoch_handle,
            raptorcast_map: Default::default(),
            next_tick: Timestamp::GENESIS,
            outbox: Default::default(),
        }
    }

    // A message of a peer, or of this node as a proposer.
    pub fn ingest(&mut self, message: DAMessage, sender: &NodeId, now: Timestamp) {
        let slot = message.scope().slot;
        let Some(slot_raptorcast) = self.raptorcast_map.get_mut(&slot) else {
            tracing::debug!(?slot, ?sender, "dropping a message for a slot not open");
            return;
        };

        slot_raptorcast.ingest(message, sender, now);
        self.collect(slot);
    }

    // move the slot's pending outputs to the outbox
    fn collect(&mut self, slot: Slot) {
        let Some(slot_raptorcast) = self.raptorcast_map.get_mut(&slot) else {
            return;
        };

        for event in slot_raptorcast.drain_events() {
            self.outbox.push_back(DAOutput::Event(slot, event));
        }
        for outbound in slot_raptorcast.drain_messages() {
            self.outbox.push_back(DAOutput::Send(outbound));
        }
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
            self_id: self.self_id,
            validator_data,
        })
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
    // a message for peers
    Send(DAOutbound),

    // a report to the slot instance of consensus
    Event(Slot, ChorusDAEvent),
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use monad_mcp_common::{Qos, ValidatorSet, WirePriority};

    use super::{
        super::{
            test_util::{
                MESSAGE_LEN, NOW, SLOT, author, context, context_for, da_config, epoch_handle,
                first_hop, group, proposal_chunks, proposal_chunks_from,
            },
            types::{Lane, ProposalDAEvent, ProposalScope, Timestamp},
            wire::SignedHeaderMsg,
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
        DARuntime::new(config, NodeId::dummy(validator), epoch_handle)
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

    // whether the signed header message of the proposer causes any output
    fn takes(runtime: &mut DARuntime, header: SignedHeaderMsg) -> bool {
        runtime.ingest(DAMessage::SignedHeader(header), &author(), NOW);
        !outputs(runtime).is_empty()
    }

    #[test]
    fn ingestion_is_bounded_by_the_opened_slots() {
        let mut runtime = runtime(1);
        let context = context();
        let (header, _) = proposal_chunks(&context, 1);
        let (later, _) = proposal_chunks_from(&context, 0, Slot(5), 1);

        assert!(!takes(&mut runtime, header.clone()));
        open(&mut runtime, [0, 1]);
        assert!(takes(&mut runtime, header));
        assert!(!takes(&mut runtime, later));
    }

    #[test]
    fn slots_below_the_cap_are_kept_for_the_retention_then_dropped() {
        let mut runtime = runtime(1);
        let context = context();
        open(&mut runtime, [0, 1, 2]);
        // each signed header of a slot is news once
        let slot0 = |payload| proposal_chunks_from(&context, 0, Slot(0), payload).0;
        let slot1 = |payload| proposal_chunks_from(&context, 0, Slot(1), payload).0;
        assert!(takes(&mut runtime, slot0(1)));
        assert!(takes(&mut runtime, slot1(1)));

        // cap 1 closes slot 0, kept for one slot of retention
        runtime.handle_slot_lifecycle(SlotLifecycle::CapAdvance { cap: Slot(1) });
        assert!(takes(&mut runtime, slot0(2)));

        // cap 2: slot 0 leaves the retention window, slot 1 stays
        runtime.handle_slot_lifecycle(SlotLifecycle::CapAdvance { cap: Slot(2) });
        assert!(!takes(&mut runtime, slot0(3)));
        assert!(takes(&mut runtime, slot1(2)));
    }

    #[test]
    fn a_decode_reaches_consensus_and_then_the_wire() {
        let mut runtime = runtime(1);
        let context = context();
        open(&mut runtime, [0, 1]);
        let (header, chunks) = proposal_chunks(&context, 1);
        runtime.ingest(DAMessage::SignedHeader(header.clone()), &author(), NOW);
        let chunks = DAMessage::Dissemination(group(&chunks[..3]));
        runtime.ingest(chunks, &author(), NOW);

        let mut events = Vec::new();
        let mut relayed_at = Vec::new();
        let outputs = outputs(&mut runtime);
        for (i, output) in outputs.iter().enumerate() {
            match output {
                DAOutput::Event(slot, event) => {
                    assert_eq!((*slot, event.j), (SLOT, Lane::new_unchecked(0)));
                    events.push((i, event.event.clone()));
                }
                DAOutput::Send(outbound) => {
                    // we did not propose, so nothing is prioritized
                    assert_eq!(outbound.qos, Qos::default());
                    let DAMessage::Dissemination(dissemination) = &outbound.message else {
                        panic!("no peer asked for anything but chunks");
                    };
                    // our chunk 2 on arrival and 6 once derivable, one message
                    let ids: Vec<_> = dissemination.chunks.iter().map(|(id, _)| *id).collect();
                    assert_eq!(ids, [2, 6]);
                    relayed_at.push(i);
                }
            }
        }

        let received = ProposalDAEvent::HeaderReceived(header.signed_header.clone());
        assert_eq!(events[0], (0, received));
        let message = Bytes::from(vec![1u8; MESSAGE_LEN]);
        let resolved = ProposalDAEvent::Resolved(header.pid(), Ok(message));
        let resolved_at = events.iter().find(|(_, event)| *event == resolved);
        let (resolved_at, _) = resolved_at.expect("consensus learns of it");
        assert_eq!(relayed_at.len(), 1);
        assert!(relayed_at[0] > *resolved_at);
    }

    #[test]
    fn the_proposer_takes_its_first_hop_like_a_proposal_of_a_peer() {
        let mut runtime = runtime_of(0, 1);
        let context = context_for(author(), 4);
        open(&mut runtime, [0, 1]);
        let first_hop = first_hop(&context, 1);
        let header = first_hop.signed_header_msg();

        // the router gives both to DA with this node as the sender
        runtime.ingest(DAMessage::SignedHeader(header.clone()), &author(), NOW);
        let whole = DAMessage::Dissemination(first_hop.whole());
        runtime.ingest(whole, &author(), NOW);

        let mut events = Vec::new();
        let mut relayed = Vec::new();
        for output in outputs(&mut runtime) {
            match output {
                DAOutput::Event(_, event) => events.push(event.event),
                DAOutput::Send(outbound) => {
                    let DAMessage::Dissemination(dissemination) = outbound.message else {
                        panic!("the proposer relays chunks only");
                    };
                    relayed.extend(dissemination.chunks.into_iter().map(|(id, _)| id));
                }
            }
        }

        let received = ProposalDAEvent::HeaderReceived(header.signed_header.clone());
        assert_eq!(events.first(), Some(&received));
        let message = Bytes::from(vec![1u8; MESSAGE_LEN]);
        let resolved = ProposalDAEvent::Resolved(header.pid(), Ok(message));
        assert!(events.contains(&resolved));
        // it relays the chunks that it owns. Its partial chunk 8 covers no
        // node but itself.
        relayed.sort();
        assert_eq!(relayed, [0, 4]);
    }

    #[test]
    fn a_message_of_a_slot_that_is_not_open_is_dropped() {
        let mut runtime = runtime(1);
        let context = context();
        open(&mut runtime, [0, 1]);
        let (_, chunks) = proposal_chunks_from(&context, 0, Slot(7), 1);

        let chunks = DAMessage::Dissemination(group(&chunks[..1]));
        runtime.ingest(chunks, &NodeId::dummy(2), NOW);
        assert!(outputs(&mut runtime).is_empty());
    }

    #[test]
    fn the_pulls_of_a_pin_leave_once_due() {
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
        runtime.ingest(DAMessage::SignedHeader(header.clone()), &author(), NOW);
        let chunks = DAMessage::Dissemination(group(&chunks[..1]));
        runtime.ingest(chunks, &author(), NOW);
        outputs(&mut runtime);

        // with the signed header and no pin nothing is pulled
        runtime.handle_tick(at(200));
        assert!(outputs(&mut runtime).is_empty());

        // a pin before D_s + Delta waits
        let pin = ChorusDACommand::Pin {
            j: Lane::new_unchecked(0),
            pid: header.pid(),
            holders: ValidatorSet::new(),
        };
        runtime.handle_command(pin, SLOT, at(100));
        runtime.handle_tick(at(100));
        assert_eq!(runtime.next_tick(), at(200));
        assert!(outputs(&mut runtime).is_empty());

        // then the proposer for ours and for its own, and every other owner
        // for theirs
        runtime.handle_tick(at(200));
        let mut peers = Vec::new();
        for output in outputs(&mut runtime) {
            let DAOutput::Send(outbound) = output else {
                panic!("only pulls are due");
            };
            let DAMessage::Pull(pull) = outbound.message else {
                panic!("only pulls are due");
            };
            assert_eq!(pull.scope, ProposalScope::new(SLOT, Lane::new_unchecked(0)));
            assert_eq!(pull.pid, header.pid());
            assert_eq!(outbound.qos.priority, WirePriority::High);
            peers.extend(outbound.to);
        }
        peers.sort();
        assert_eq!(peers, [0, 2, 3].map(NodeId::dummy));
    }
}
