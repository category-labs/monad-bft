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

//! Duplicated from monad_mcp_cadence::runtime: slot instances under the
//! conductor, with their timers. Commit and completion are separate here:
//! a slot completes when it halts, and only a chain cert closes slots.

use std::collections::{BTreeMap, VecDeque};

use monad_mcp_common::{SlotScoped, spec::ValidatorData as _};
use monad_pq_api::{CommitPath, Metablock, NodeId, Outbound, Slot, SlotLifecycle, Timestamp};
use tracing::trace;

use super::{
    conductor::{Conductor, ConductorOutput},
    slot::{PqSlotConsensus, PqSlotOutput},
    slot_manager::SlotManager,
    timers::Timers,
};

pub enum RuntimeOutput<S: PqSlotConsensus> {
    Message(Outbound<S::Message>),
    Lifecycle(SlotLifecycle),
    Local(Slot, S::LocalOut),
    SpeculativeCommit(Slot, Metablock),
    Commit(Slot, Metablock, CommitPath),
    PersistSlot(Slot, S::Persist),
    PersistAgreedCap(Slot),
    ForgetBelow(Slot),
}

enum Wake<T> {
    Deadline(Slot),
    Slot(Slot, T),
}

pub struct Runtime<S: PqSlotConsensus> {
    slot_manager: SlotManager<S>,
    conductor: Conductor,
    timers: Timers<Wake<S::Timer>>,
    outputs: VecDeque<RuntimeOutput<S>>,
    exec_cap: Slot,
}

impl<S: PqSlotConsensus> Runtime<S> {
    pub fn new(slot_manager: SlotManager<S>, conductor: Conductor) -> Self {
        let mut runtime = Self {
            slot_manager,
            conductor,
            timers: Timers::default(),
            outputs: VecDeque::new(),
            exec_cap: Slot::FIRST,
        };
        runtime.step();
        runtime
    }

    // Rebuilds the slots of the persisted records under a recovered
    // conductor: the windows it reopens, and the halted slots it does not,
    // whose broadcasts still repeat until CapAgreed.
    pub fn recover(
        slot_manager: SlotManager<S>,
        mut conductor: Conductor,
        mut records: BTreeMap<Slot, S::Persist>,
        now: Timestamp,
    ) -> Self {
        // slot -> (deadline, whether its deadline wake is armed)
        let mut slots: BTreeMap<Slot, (Timestamp, bool)> = BTreeMap::new();
        while let Some(output) = conductor.poll() {
            match output {
                ConductorOutput::OpenSlots(opened) => {
                    slots.extend(
                        opened
                            .into_iter()
                            .map(|(slot, deadline)| (slot, (deadline, true))),
                    );
                }
                ConductorOutput::CloseSlots { .. } => unreachable!("recovery agrees on no cap"),
            }
        }
        for slot in records.keys() {
            slots
                .entry(*slot)
                .or_insert((conductor.deadline_of(*slot), false));
        }
        let mut runtime = Self {
            slot_manager,
            conductor,
            timers: Timers::default(),
            outputs: VecDeque::new(),
            exec_cap: Slot::FIRST,
        };
        let mut resumed = Vec::new();
        for (slot, (deadline, arm)) in slots {
            let record = records.remove(&slot);
            let recovered = record.is_some();
            if !runtime.slot_manager.open(slot, deadline, record) {
                continue;
            }
            runtime.push(RuntimeOutput::Lifecycle(SlotLifecycle::Opened {
                slot,
                deadline,
            }));
            if arm {
                runtime.timers.schedule(deadline, Wake::Deadline(slot));
            }
            if recovered {
                resumed.push(slot);
            }
        }
        for slot in resumed {
            if let Some(instance) = runtime.slot_manager.slot_instance(slot) {
                instance.resume(now);
            }
        }
        runtime.step();
        runtime
    }

    pub fn slot_manager_mut(&mut self) -> &mut SlotManager<S> {
        &mut self.slot_manager
    }

    pub fn receive(&mut self, now: Timestamp, sender: NodeId, message: S::Message) {
        let slot = message.slot();
        match self.slot_manager.slot_instance(slot) {
            Some(instance) => instance.handle_message(now, sender, message),
            None => trace!(?slot, ?sender, "message for a slot without instance"),
        }
        self.step();
    }

    pub fn handle_input(&mut self, now: Timestamp, slot: Slot, input: S::LocalIn) {
        if let Some(instance) = self.slot_manager.slot_instance(slot) {
            instance.handle_input(now, input);
        }
        self.step();
    }

    // every slot strictly below cap is finalized at 2f+1 validators
    pub fn handle_chain_cert(&mut self, cap: Slot) {
        if self.conductor.handle_chain_cert(cap) {
            self.push(RuntimeOutput::PersistAgreedCap(cap));
        }
        self.step();
    }

    // deviation(F-statecert): a pure pass-through to ExecAgreed
    pub fn handle_state_cert(&mut self, cap: Slot) {
        if cap > self.exec_cap {
            self.exec_cap = cap;
            self.push(RuntimeOutput::Lifecycle(SlotLifecycle::ExecAgreed { cap }));
        }
    }

    pub fn handle_due(&mut self, now: Timestamp) {
        while let Some(wake) = self.timers.pop_due(now) {
            let (slot, timer) = match wake {
                Wake::Deadline(slot) => (slot, None),
                Wake::Slot(slot, timer) => (slot, Some(timer)),
            };
            if let Some(instance) = self.slot_manager.slot_instance(slot) {
                match timer {
                    None => instance.handle_deadline(now),
                    Some(timer) => instance.handle_timer(now, timer),
                }
            }
            self.step();
        }
    }

    pub fn next_due(&self) -> Option<Timestamp> {
        self.timers.next_due()
    }

    pub fn poll(&mut self) -> Option<RuntimeOutput<S>> {
        self.outputs.pop_front()
    }

    fn push(&mut self, output: RuntimeOutput<S>) {
        self.outputs.push_back(output);
    }

    fn step(&mut self) {
        loop {
            if let Some((slot, output)) = self.slot_manager.poll_any() {
                self.handle_slot_output(slot, output);
                continue;
            }
            if let Some(output) = self.conductor.poll() {
                self.handle_conductor_output(output);
                continue;
            }
            break;
        }
        self.slot_manager.drop_closed();
    }

    fn handle_slot_output(&mut self, slot: Slot, output: PqSlotOutput<S>) {
        match output {
            PqSlotOutput::ScheduleAt(at, timer) => {
                self.timers.schedule(at, Wake::Slot(slot, timer));
            }
            // deviation(F-epoch-recipients): sized by the current epoch handle
            PqSlotOutput::Send(Outbound { to, message, qos }) => {
                let Ok(validators) = self.slot_manager.epoch_handle().validators_at(slot) else {
                    return;
                };
                let to = to.at(slot, validators.len());
                self.push(RuntimeOutput::Message(Outbound { to, message, qos }));
            }
            PqSlotOutput::Local(command) => self.push(RuntimeOutput::Local(slot, command)),
            PqSlotOutput::SpeculativeCommit(metablock) => {
                self.push(RuntimeOutput::SpeculativeCommit(slot, metablock));
            }
            PqSlotOutput::Commit(metablock, path) => {
                self.push(RuntimeOutput::Commit(slot, metablock, path));
            }
            PqSlotOutput::Persist(record) => self.push(RuntimeOutput::PersistSlot(slot, record)),
            // deviation(F-lifecycle-origin): completion is the halt
            PqSlotOutput::Halt => {
                self.slot_manager.close(slot);
                self.push(RuntimeOutput::Lifecycle(SlotLifecycle::Completed { slot }));
                self.conductor.handle_slot_completed(slot);
            }
        }
    }

    fn handle_conductor_output(&mut self, output: ConductorOutput) {
        match output {
            ConductorOutput::OpenSlots(slots) => {
                for (slot, deadline) in slots {
                    if !self.slot_manager.open(slot, deadline, None) {
                        continue;
                    }
                    self.timers.schedule(deadline, Wake::Deadline(slot));
                    self.push(RuntimeOutput::Lifecycle(SlotLifecycle::Opened {
                        slot,
                        deadline,
                    }));
                }
            }
            ConductorOutput::CloseSlots { cap } => {
                self.slot_manager.advance_cap(cap);
                self.timers.retain(|wake| match wake {
                    Wake::Deadline(slot) | Wake::Slot(slot, _) => *slot >= cap,
                });
                self.push(RuntimeOutput::Lifecycle(SlotLifecycle::CapAgreed { cap }));
                self.push(RuntimeOutput::ForgetBelow(cap));
            }
        }
    }
}
