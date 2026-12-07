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

use std::collections::VecDeque;

use tracing::{debug, trace};

use super::{
    conductor::{Conductor, ConductorOutput},
    message::{CadenceMessage, CadenceWireMsg, Inbound, Outbound},
    slot::{SlotConsensus, SlotOutput},
    slot_manager::SlotManager,
    timers::Timers,
    types::{EpochHandle, NodeId, Slot, SlotLifecycle, SlotScoped, Timestamp, TimestampDelta},
};

// A Runtime is a process that exchanges messages with peers, takes local
// inputs and produces local outputs, and owns its timers.
pub trait Runtime {
    type Message;
    type LocalIn;
    type LocalOut;

    fn receive(&mut self, now: Timestamp, inbound: Inbound<Self::Message>);
    fn poll_msg(&mut self) -> Option<Outbound<Self::Message>>;

    fn handle_input(&mut self, now: Timestamp, input: Self::LocalIn);
    fn poll_output(&mut self) -> Option<Self::LocalOut>;

    fn handle_due(&mut self, now: Timestamp);
    fn next_due(&self) -> Option<Timestamp>;
}

// A canonical runtime implementation for cadence.
pub struct CadenceRuntime<S, C>
where
    S: SlotConsensus,
    C: Conductor,
{
    clock: Timestamp,
    slot_manager: SlotManager<S>,
    conductor: C,
    // gives the recipients of a slot instance their table
    epoch_handle: EpochHandle,
    timers: Timers<PendingWake<S::Timer, C::Alarm>>,
    outbox: VecDeque<Outbound<CadenceWireMsg<S, C>>>,
    outputs: VecDeque<CadenceOutput<S>>,
}

// Invariant: a slot's Finalized precedes its Lifecycle(Completed).
//
// A slot that finalizes while declined has Lifecycle(Declined), Finalized
// and Completed but no Opened, before or after: the gate passes over a
// completed slot without opening it, as the participate, complete and
// abandon of §2.5 in one step that sends nothing. A consumer must not take
// Opened as a prerequisite of Finalized.
pub enum CadenceOutput<S: SlotConsensus> {
    Lifecycle(SlotLifecycle),
    Local(Slot, S::LocalOut),
    // todo: attach FastCommitVote/FastBlock as data
    CommitOptimistic(Slot),
    Finalized(Slot, S::FinalizationData),
}

enum PendingWake<Timer, Alarm> {
    Deadline(Slot),
    SlotTimer(Slot, Timer),
    Alarm(Alarm),
}

impl<S, C> CadenceRuntime<S, C>
where
    S: SlotConsensus,
    C: Conductor,
{
    pub fn new(slot_manager: SlotManager<S>, conductor: C, epoch_handle: EpochHandle) -> Self {
        let mut runtime = Self {
            clock: Timestamp::GENESIS,
            slot_manager,
            conductor,
            epoch_handle,
            timers: Timers::default(),
            outbox: VecDeque::new(),
            outputs: VecDeque::new(),
        };
        runtime.step();
        runtime
    }

    // in actual runtime this can be controlled by the system clock.
    pub fn advance_clock(&mut self, now: Timestamp) {
        assert!(now >= self.clock);
        self.clock = now;
    }

    fn handle_wake(&mut self, wake: PendingWake<S::Timer, C::Alarm>) {
        match wake {
            PendingWake::Alarm(alarm) => {
                self.conductor.handle_alarm(self.clock, alarm);
            }
            PendingWake::Deadline(slot)
                if let Some(instance) = self.slot_manager.slot_instance(slot) =>
            {
                instance.handle_deadline();
            }
            PendingWake::SlotTimer(slot, timer)
                if let Some(instance) = self.slot_manager.slot_instance(slot) =>
            {
                instance.handle_timer(timer);
            }
            PendingWake::Deadline(slot) | PendingWake::SlotTimer(slot, _) => {
                debug!(?slot, "wake for a slot without instance");
            }
        }
    }

    fn handle_message(&mut self, sender: NodeId, message: CadenceWireMsg<S, C>) {
        let now = self.clock;
        match message {
            CadenceMessage::Conductor(message) => {
                self.conductor.handle_message(now, sender, message);
            }
            CadenceMessage::Slot(message)
                if let Some(instance) = self.slot_manager.slot_instance(message.slot()) =>
            {
                instance.handle_message(sender, message);
            }
            CadenceMessage::Slot(message) => {
                let slot = message.slot();
                trace!(?slot, ?sender, "message for a slot without instance");
            }
        }
    }

    fn step(&mut self) {
        while self.step_once() {}
    }

    // returns true if any progress was made
    fn step_once(&mut self) -> bool {
        // todo: use a fair poll order to avoid starvation
        if let Some((slot, out)) = self.slot_manager.poll_any() {
            self.handle_slot_output(slot, out);
            return true;
        }

        if let Some(out) = self.conductor.poll() {
            self.handle_conductor_output(out);
            return true;
        }

        false
    }

    fn handle_slot_output(&mut self, slot: Slot, out: SlotOutput<S>) {
        let now = self.clock;
        match out {
            SlotOutput::ScheduleTimer(delta, timer) => {
                self.timers
                    .schedule(now + delta, PendingWake::SlotTimer(slot, timer));
            }
            SlotOutput::Send(outbound) => {
                use monad_mcp_common::spec::ValidatorData as _;

                let Outbound { to, message, qos } = outbound;
                debug_assert_eq!(message.slot(), slot);
                let Ok(validators) = self.epoch_handle.validators_at(slot) else {
                    return;
                };
                let to = to.at(slot, validators.len());
                let message = CadenceMessage::Slot(message);
                self.outbox.push_back(Outbound { to, message, qos });
            }
            SlotOutput::Local(command) => {
                self.outputs.push_back(CadenceOutput::Local(slot, command));
            }
            SlotOutput::CommitOptimistic(_) => {
                self.outputs
                    .push_back(CadenceOutput::CommitOptimistic(slot));
            }
            SlotOutput::Finalize(data) => {
                self.outputs.push_back(CadenceOutput::Finalized(slot, data));
                self.conductor.handle_slot_finalization(now, slot);
                self.complete(slot);
            }
            SlotOutput::Fault { reason } => {
                tracing::warn!(?slot, reason = %reason, "slot faulted");
                self.complete(slot);
            }
        }
    }

    fn complete(&mut self, slot: Slot) {
        let completed = SlotLifecycle::Completed { slot };
        self.outputs.push_back(CadenceOutput::Lifecycle(completed));
        self.slot_manager.close(slot);
    }

    fn handle_conductor_output(&mut self, out: ConductorOutput<C>) {
        match out {
            ConductorOutput::Send(outbound) => {
                let outbound = outbound.map(CadenceMessage::Conductor);
                self.outbox.push_back(outbound);
            }
            ConductorOutput::ScheduleAlarm(at, alarm) => {
                self.timers.schedule(at, PendingWake::Alarm(alarm));
            }
            ConductorOutput::CloseSlots { cap } => {
                self.slot_manager.advance_cap(cap);
                let advance = SlotLifecycle::CapAdvance { cap };
                self.outputs.push_back(CadenceOutput::Lifecycle(advance));
            }
            ConductorOutput::OpenSlot { slot, deadline } => {
                let Some(instance) = self.slot_manager.get_or_create(slot) else {
                    return;
                };
                let late_by = self.clock.duration_since(deadline);
                let late_by = late_by.unwrap_or(TimestampDelta::ZERO);
                instance.participate(late_by);
                // a deadline already passed fires at once
                self.timers.schedule(deadline, PendingWake::Deadline(slot));
                let opened = SlotLifecycle::Opened { slot, deadline };
                self.outputs.push_back(CadenceOutput::Lifecycle(opened));
            }
            ConductorOutput::DeclineSlot { slot, deadline } => {
                let Some(instance) = self.slot_manager.get_or_create(slot) else {
                    return;
                };
                instance.handle_deadline();
                // the slot's chunks are kept from here on (§2.3)
                let declined = SlotLifecycle::Declined { slot, deadline };
                self.outputs.push_back(CadenceOutput::Lifecycle(declined));
            }
        }
    }
}

impl<S, C> Runtime for CadenceRuntime<S, C>
where
    S: SlotConsensus,
    C: Conductor,
{
    type Message = CadenceWireMsg<S, C>;
    type LocalIn = (Slot, S::LocalIn);
    type LocalOut = CadenceOutput<S>;

    fn receive(&mut self, now: Timestamp, inbound: Inbound<CadenceWireMsg<S, C>>) {
        let Inbound { sender, message } = inbound;
        self.advance_clock(now);
        self.handle_message(sender, message);
        self.step();
    }

    fn poll_msg(&mut self) -> Option<Outbound<CadenceWireMsg<S, C>>> {
        self.outbox.pop_front()
    }

    fn handle_input(&mut self, now: Timestamp, (slot, event): (Slot, S::LocalIn)) {
        self.advance_clock(now);
        // kept for a slot without an instance yet: a chunk that arrives
        // before the slot opens is recorded when it opens
        self.slot_manager.handle_input(slot, event);
        self.step();
    }

    fn poll_output(&mut self) -> Option<CadenceOutput<S>> {
        self.outputs.pop_front()
    }

    // wakes are handled one at a time, each to quiescence
    fn handle_due(&mut self, now: Timestamp) {
        self.advance_clock(now);
        while let Some(wake) = self.timers.pop_due(now) {
            self.handle_wake(wake);
            self.step();
        }
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.timers.next_due()
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::{
        super::{
            conductor::{GateConductor, GateConfig},
            slot::chorus::{
                Chorus, ChorusConfig, ChorusDAEvent, ChorusMessage, Entry, ProposalDAEvent,
            },
            test_utils::{accept_dummy_signature, dummy_signature, epoch_handle},
            types::{Lane, NodeCredential, SignedProposalHeader, TimestampDelta},
        },
        *,
    };
    use crate::{
        env::stub::{EncodingScheme, MerkleHash, MerkleRoot, ProposalHeader},
        spec::ProposalHeader as _,
    };

    // validator 1 among 4; validator 0 proposes at the only lane. Slot s has
    // its deadline at (s + 1) · 100 ms and opens 50 ms before it, at most
    // two slots past the completed prefix.
    fn runtime() -> CadenceRuntime<Chorus, GateConductor> {
        let epoch_handle = epoch_handle(4, 1);
        let config = GateConfig::new(
            Timestamp::from_millis(100),
            TimestampDelta::from_millis(100),
            TimestampDelta::from_millis(50),
            NonZeroU64::new(2).unwrap(),
            NonZeroU64::new(10).unwrap(),
        )
        .unwrap();
        let conductor = GateConductor::genesis(config, epoch_handle.clone());
        let chorus = ChorusConfig {
            delta: TimestampDelta::from_millis(100),
            credential: NodeCredential::dummy(1),
            header_auth: accept_dummy_signature(),
        };
        let slot_manager = SlotManager::new(chorus, epoch_handle.clone());
        CadenceRuntime::new(slot_manager, conductor, epoch_handle)
    }

    fn header(slot: Slot) -> SignedProposalHeader {
        SignedProposalHeader {
            header: ProposalHeader {
                root: MerkleRoot(MerkleHash([1; 20])),
                scheme: EncodingScheme::dummy(slot),
            },
            sig: dummy_signature(NodeId::dummy(0)),
        }
    }

    fn make_available(runtime: &mut CadenceRuntime<Chorus, GateConductor>, at: u64, slot: Slot) {
        let header = header(slot);
        let pid = header.pid();
        let j = Lane::new_unchecked(0);
        let now = Timestamp::from_millis(at);
        for event in [
            ProposalDAEvent::HeaderSeen(header),
            ProposalDAEvent::Decoded(pid),
        ] {
            runtime.handle_input(now, (slot, ChorusDAEvent { j, event }));
        }
    }

    // the entries of the batch votes sent, per slot
    fn batch_votes(runtime: &mut CadenceRuntime<Chorus, GateConductor>) -> Vec<(Slot, Vec<Entry>)> {
        let mut votes = Vec::new();
        while let Some(outbound) = runtime.poll_msg() {
            if let CadenceMessage::Slot(ChorusMessage::BatchVote(vote)) = outbound.message {
                let entries = vote.entries().map(|(_, entry)| entry.clone()).collect();
                votes.push((vote.slot(), entries));
            }
        }
        votes
    }

    fn opened(runtime: &mut CadenceRuntime<Chorus, GateConductor>) -> Vec<Slot> {
        let (opened, _) = opened_and_declined(runtime);
        opened
    }

    fn opened_and_declined(
        runtime: &mut CadenceRuntime<Chorus, GateConductor>,
    ) -> (Vec<Slot>, Vec<Slot>) {
        let (mut opened, mut declined) = (Vec::new(), Vec::new());
        while let Some(output) = runtime.poll_output() {
            match output {
                CadenceOutput::Lifecycle(SlotLifecycle::Opened { slot, .. }) => opened.push(slot),
                CadenceOutput::Lifecycle(SlotLifecycle::Declined { slot, .. }) => {
                    declined.push(slot)
                }
                _ => {}
            }
        }
        (opened, declined)
    }

    #[test]
    fn availability_before_the_slot_opens_is_kept_for_the_vote() {
        let mut runtime = runtime();

        // slot 0 opens at 50 ms; its proposal is available before
        make_available(&mut runtime, 10, Slot(0));
        assert!(opened(&mut runtime).is_empty());

        runtime.handle_due(Timestamp::from_millis(50));
        assert_eq!(opened(&mut runtime), [Slot(0)]);

        runtime.handle_due(Timestamp::from_millis(100));
        let positive = Entry::Positive(header(Slot(0)).pid());
        assert_eq!(batch_votes(&mut runtime), [(Slot(0), vec![positive])]);
    }

    #[test]
    fn an_unopened_slot_is_declined_at_its_deadline() {
        let mut runtime = runtime();

        // slots 0 and 1 open; slot 2 waits for slot 0, which never completes
        make_available(&mut runtime, 10, Slot(2));
        runtime.handle_due(Timestamp::from_millis(300));
        let (opened, declined) = opened_and_declined(&mut runtime);
        assert_eq!(opened, [Slot(0), Slot(1)]);
        // the decline is a lifecycle event, for the chunks to be kept
        assert_eq!(declined, [Slot(2)]);

        // slot 2 votes negative, although its proposal is available
        let votes = batch_votes(&mut runtime);
        let negative = vec![Entry::Negative];
        assert_eq!(
            votes,
            [
                (Slot(0), negative.clone()),
                (Slot(1), negative.clone()),
                (Slot(2), negative)
            ]
        );
    }
}
