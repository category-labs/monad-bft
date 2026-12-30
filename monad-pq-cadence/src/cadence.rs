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

//! The Cadence component: Quantum Chorus slots under the PQ conductor,
//! behind monad_pq_api::Component.

use std::{
    collections::{BTreeMap, VecDeque},
    mem,
};

use monad_mcp_common::stub::NodeCredential;
use monad_pq_api::{
    Component, EpochHandle, PersistCommand, Slot, SlotLifecycle, Timestamp, TimestampDelta,
    cadence::{CadenceInput, CadenceOutput},
};
use tracing::warn;

use super::{
    conductor::{Conductor, ConductorConfig, ConductorContext, ConductorProgress},
    message::CadenceWireMsg,
    persist::{ConductorPersist, PersistKey, PersistValue, SlotPersist, WindowsPersist},
    runtime::{Runtime, RuntimeOutput},
    slot::chorus::{ChorusConfig, QuantumChorus},
    slot_manager::SlotManager,
};

// deviation(F-cadence-config): no lane count; each slot's ProposerSet in
// the EpochHandle fixes it, as in mcp ChorusContext
#[derive(Clone)]
pub struct CadenceConfig {
    pub credential: NodeCredential,
    // capital Delta of the paper
    pub delta: TimestampDelta,
    pub conductor: ConductorConfig,
}

type Output = CadenceOutput<CadenceWireMsg>;
type Command = PersistCommand<PersistKey, PersistValue>;

pub struct Cadence {
    config: CadenceConfig,
    epoch_handle: EpochHandle,
    // None until recovered() or the first input
    runtime: Option<Runtime<QuantumChorus>>,

    recovered_records: BTreeMap<Slot, SlotPersist>,
    recovered_cap: Slot,
    recovered_windows: WindowsPersist,

    // deviation(F-persist-gate): the outputs of a call are held back until
    // its persist commands are drained by poll_persists
    persists: Vec<Command>,
    staged: VecDeque<Output>,
    released: VecDeque<Output>,
}

impl Cadence {
    pub fn new(config: CadenceConfig, epoch_handle: EpochHandle) -> Self {
        Self {
            config,
            epoch_handle,
            runtime: None,
            recovered_records: BTreeMap::new(),
            recovered_cap: Slot::FIRST,
            recovered_windows: WindowsPersist::default(),
            persists: Vec::new(),
            staged: VecDeque::new(),
            released: VecDeque::new(),
        }
    }

    fn slot_manager(&self) -> SlotManager<QuantumChorus> {
        let config = ChorusConfig {
            delta: self.config.delta,
            credential: self.config.credential.clone(),
        };
        SlotManager::new(config, self.epoch_handle.clone())
    }

    // deviation(F-start): the genesis window opens at recovered(), or at the
    // first input if the driver never calls it
    fn runtime(&mut self, now: Timestamp) -> &mut Runtime<QuantumChorus> {
        if self.runtime.is_none() {
            let runtime = self.start(now);
            self.runtime = Some(runtime);
        }
        self.runtime.as_mut().expect("started")
    }

    fn start(&mut self, now: Timestamp) -> Runtime<QuantumChorus> {
        let agreed_cap = self.recovered_cap;
        let mut records = mem::take(&mut self.recovered_records);
        // a record below the agreed cap is one Forget did not reach
        records.retain(|slot, _| *slot >= agreed_cap);
        let mut slot_manager = self.slot_manager();
        slot_manager.advance_cap(agreed_cap);
        let halted = records.iter().filter(|(_, record)| record.halted);
        let progress = ConductorProgress {
            agreed_cap,
            halted: halted.map(|(slot, _)| *slot).collect(),
            windows: mem::take(&mut self.recovered_windows),
        };
        let context = ConductorContext {
            node_id: self.config.credential.node_id,
            delta: self.config.delta,
            epoch_handle: self.epoch_handle.clone(),
        };
        let config = self.config.conductor.clone();
        let conductor = Conductor::recover(config, context, progress, now);
        Runtime::start(slot_manager, conductor, records, now)
    }

    fn collect(&mut self) {
        let Some(runtime) = self.runtime.as_mut() else {
            return;
        };
        while let Some(output) = runtime.poll() {
            let output = match output {
                RuntimeOutput::Message(outbound) => Output::Message(outbound),
                RuntimeOutput::Lifecycle(event) => Output::Lifecycle(event),
                RuntimeOutput::Local(slot, command) => Output::DACommand(slot, command),
                RuntimeOutput::SpeculativeCommit(slot, metablock) => {
                    Output::SpeculativeCommit(slot, metablock)
                }
                RuntimeOutput::Commit(slot, metablock, path) => {
                    Output::Commit(slot, metablock, path)
                }
                RuntimeOutput::PersistSlot(slot, record) => {
                    let command =
                        Command::Persist(PersistKey::Slot(slot), PersistValue::Slot(record));
                    self.persists.push(command);
                    continue;
                }
                RuntimeOutput::PersistAgreedCap(agreed_cap) => {
                    let value = PersistValue::Conductor(ConductorPersist { agreed_cap });
                    self.persists
                        .push(Command::Persist(PersistKey::Conductor, value));
                    continue;
                }
                RuntimeOutput::PersistWindows(windows) => {
                    let value = PersistValue::Windows(windows);
                    self.persists
                        .push(Command::Persist(PersistKey::Windows, value));
                    continue;
                }
                RuntimeOutput::ForgetBelow(cap) => {
                    let below = PersistKey::Slot(cap);
                    self.persists.push(Command::Forget { below });
                    continue;
                }
            };
            self.staged.push_back(output);
        }
        if self.persists.is_empty() {
            self.released.append(&mut self.staged);
        }
    }
}

impl Component for Cadence {
    type Input = CadenceInput<CadenceWireMsg>;
    type Output = Output;
    type PersistK = PersistKey;
    type PersistV = PersistValue;

    fn handle(&mut self, now: Timestamp, input: Self::Input) {
        match input {
            CadenceInput::Epoch(epoch_handle) => {
                // not a start: the handle may precede recovery
                self.epoch_handle = epoch_handle.clone();
                if let Some(runtime) = self.runtime.as_mut() {
                    runtime.set_epoch(epoch_handle);
                }
            }
            CadenceInput::Message(inbound) => {
                self.runtime(now)
                    .receive(now, inbound.sender, inbound.message);
            }
            CadenceInput::DAEvent(slot, event) => self.runtime(now).handle_input(now, slot, event),
            CadenceInput::Lifecycle(SlotLifecycle::CapAgreed { cap }) => {
                self.runtime(now).handle_cap_agreed(now, cap);
            }
            // its own events, routed back to every reader
            CadenceInput::Lifecycle(_) => {}
            CadenceInput::StateCert(cert) => {
                // the vote's slot is the last executed one: the cap is the next
                let cap = cert.vote.slot.checked_next().unwrap_or(Slot::MAX_CAP);
                self.runtime(now).handle_state_cert(cap)
            }
        }
        self.collect();
    }

    fn poll(&mut self) -> Option<Output> {
        self.released.pop_front()
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.runtime.as_ref()?.next_due()
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.runtime(now).handle_due(now);
        self.collect();
    }

    fn poll_persists(&mut self) -> Vec<Command> {
        self.released.append(&mut self.staged);
        mem::take(&mut self.persists)
    }

    fn recover(&mut self, key: PersistKey, value: PersistValue) {
        assert!(self.runtime.is_none(), "recover after start");
        match (key, value) {
            (PersistKey::Slot(slot), PersistValue::Slot(record)) => {
                self.recovered_records.insert(slot, record);
            }
            (PersistKey::Conductor, PersistValue::Conductor(ConductorPersist { agreed_cap })) => {
                self.recovered_cap = agreed_cap;
            }
            (PersistKey::Windows, PersistValue::Windows(windows)) => {
                self.recovered_windows = windows;
            }
            (key, _) => warn!(?key, "persisted value does not match its key"),
        }
    }

    fn recovered(&mut self, now: Timestamp) {
        self.runtime(now);
        self.collect();
    }
}
