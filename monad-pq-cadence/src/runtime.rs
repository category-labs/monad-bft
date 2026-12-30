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

//! Slot instances under the conductor, with their timers. Commit and
//! completion are separate here: a slot completes when it halts, and only a
//! chain cert closes slots.

use std::collections::{BTreeMap, VecDeque};

use monad_mcp_common::{SlotScoped as _, spec::ValidatorData as _};
use monad_pq_api::{
    CommitPath, EpochHandle, Metablock, NodeId, Outbound, Slot, SlotLifecycle, Timestamp,
};
use tracing::{trace, warn};

use super::{
    conductor::{Conductor, ConductorOutput},
    message::CadenceWireMsg,
    persist::WindowsPersist,
    slot::{PqSlotConsensus, PqSlotOutput},
    slot_manager::SlotManager,
    timers::Timers,
};

pub enum RuntimeOutput<S: PqSlotConsensus> {
    Message(Outbound<CadenceWireMsg>),
    Lifecycle(SlotLifecycle),
    Local(Slot, S::LocalOut),
    SpeculativeCommit(Slot, Metablock),
    Commit(Slot, Metablock, CommitPath),
    PersistSlot(Slot, S::Persist),
    PersistAgreedCap(Slot),
    PersistWindows(WindowsPersist),
    ForgetBelow(Slot),
}

enum Wake<T> {
    Deadline(Slot),
    Slot(Slot, T),
}

pub struct Runtime<S: PqSlotConsensus> {
    slot_manager: SlotManager<S>,
    conductor: Conductor,
    // recovered records that wait for their window: a slot that opened
    // without its record could vote twice
    unopened: BTreeMap<Slot, S::Persist>,
    timers: Timers<Wake<S::Timer>>,
    outputs: VecDeque<RuntimeOutput<S>>,
    exec_cap: Slot,
}

impl<S: PqSlotConsensus<Message = CadenceWireMsg>> Runtime<S> {
    // Rebuilds the slots of the persisted records under a conductor that was
    // recovered from the same store: the slots it opens, and the halted ones
    // it does not, whose Finalized still repeats until CapAgreed. Without
    // records this is a start from genesis.
    pub fn start(
        slot_manager: SlotManager<S>,
        conductor: Conductor,
        records: BTreeMap<Slot, S::Persist>,
        now: Timestamp,
    ) -> Self {
        let mut runtime = Self {
            slot_manager,
            conductor,
            unopened: records,
            timers: Timers::default(),
            outputs: VecDeque::new(),
            exec_cap: Slot::FIRST,
        };
        // over all windows at once, so that the slots open in their order
        let mut slots = BTreeMap::new();
        let mut others = Vec::new();
        while let Some(output) = runtime.conductor.poll() {
            match output {
                ConductorOutput::OpenSlots(opened) => slots.extend(opened),
                output => others.push(output),
            }
        }
        runtime.open_slots(now, slots);
        for slot in runtime.unopened.keys() {
            // a slot opens only after its window's halt was written
            warn!(?slot, "a persisted slot of a window that is not open");
        }
        for output in others {
            runtime.handle_conductor_output(now, output);
        }
        runtime.step(now);
        runtime
    }

    // todo: once epochs change, `open_slots` must keep a waiting record whose
    // slot is out of bound
    pub fn set_epoch(&mut self, epoch_handle: EpochHandle) {
        self.conductor.set_epoch(epoch_handle.clone());
        self.slot_manager.set_epoch(epoch_handle);
    }

    pub fn receive(&mut self, now: Timestamp, sender: NodeId, message: CadenceWireMsg) {
        match message {
            CadenceWireMsg::Window { slot, message } => {
                self.conductor.handle_message(now, sender, slot, message);
            }
            message => {
                let slot = message.slot();
                match self.slot_manager.slot_instance(slot) {
                    Some(instance) => instance.handle_message(now, sender, message),
                    None => trace!(?slot, ?sender, "message for a slot without instance"),
                }
            }
        }
        self.step(now);
    }

    pub fn handle_input(&mut self, now: Timestamp, slot: Slot, input: S::LocalIn) {
        if let Some(instance) = self.slot_manager.slot_instance(slot) {
            instance.handle_input(now, input);
        }
        self.step(now);
    }

    // every slot strictly below cap was finalized by some correct validator
    pub fn handle_chain_cert(&mut self, now: Timestamp, cap: Slot) {
        if self.conductor.handle_chain_cert(now, cap) {
            // before PersistWindows: the windows it drops are below this cap
            self.push(RuntimeOutput::PersistAgreedCap(cap));
        }
        self.step(now);
    }

    // deviation(F-statecert): a pure pass-through to ExecAgreed
    pub fn handle_state_cert(&mut self, cap: Slot) {
        if cap > self.exec_cap {
            self.exec_cap = cap;
            self.push(RuntimeOutput::Lifecycle(SlotLifecycle::ExecAgreed { cap }));
        }
    }

    pub fn handle_due(&mut self, now: Timestamp) {
        self.conductor.handle_due(now);
        self.step(now);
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
            self.step(now);
        }
    }

    pub fn next_due(&self) -> Option<Timestamp> {
        let slots = self.timers.next_due();
        slots.into_iter().chain(self.conductor.next_due()).min()
    }

    pub fn poll(&mut self) -> Option<RuntimeOutput<S>> {
        self.outputs.pop_front()
    }

    fn push(&mut self, output: RuntimeOutput<S>) {
        self.outputs.push_back(output);
    }

    fn step(&mut self, now: Timestamp) {
        loop {
            if let Some((slot, output)) = self.slot_manager.poll_any() {
                self.handle_slot_output(now, slot, output);
                continue;
            }
            if let Some(output) = self.conductor.poll() {
                self.handle_conductor_output(now, output);
                continue;
            }
            // a window whose slots are all complete opens without OpenSlots
            let waiting = self.unopened.len();
            if waiting > 0 {
                self.open_slots(now, BTreeMap::new());
            }
            if self.unopened.len() == waiting {
                break;
            }
        }
        self.slot_manager.drop_closed();
    }

    // Opens the slots, and with them the complete ones of open windows that
    // have a record, whose broadcasts and commit are replayed.
    fn open_slots(&mut self, now: Timestamp, mut slots: BTreeMap<Slot, Timestamp>) {
        for slot in self.unopened.keys() {
            if self.conductor.is_completed(*slot)
                && self.conductor.has_opened(*slot)
                && let Some(deadline) = self.conductor.deadline_of(*slot)
            {
                slots.insert(*slot, deadline);
            }
        }
        let mut resumed = Vec::new();
        for (slot, deadline) in slots {
            let record = self.unopened.remove(&slot);
            let is_recovered = record.is_some();
            if !self.slot_manager.open(slot, deadline, record) {
                continue;
            }
            if !self.conductor.is_completed(slot) {
                self.timers.schedule(deadline, Wake::Deadline(slot));
            }
            self.push(RuntimeOutput::Lifecycle(SlotLifecycle::Opened {
                slot,
                deadline,
            }));
            if is_recovered {
                resumed.push(slot);
            }
        }
        for slot in resumed {
            if let Some(instance) = self.slot_manager.slot_instance(slot) {
                instance.resume(now);
            }
        }
    }

    fn handle_slot_output(&mut self, now: Timestamp, slot: Slot, output: PqSlotOutput<S>) {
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
                self.push(RuntimeOutput::Lifecycle(SlotLifecycle::Halted { slot }));
                self.conductor.handle_slot_completed(now, slot);
            }
        }
    }

    fn handle_conductor_output(&mut self, now: Timestamp, output: ConductorOutput) {
        match output {
            ConductorOutput::OpenSlots(slots) => self.open_slots(now, slots),
            ConductorOutput::CloseSlots { cap } => {
                let halted = self.slot_manager.advance_cap(cap);
                self.unopened = self.unopened.split_off(&cap);
                self.timers.retain(|wake| match wake {
                    Wake::Deadline(slot) | Wake::Slot(slot, _) => *slot >= cap,
                });
                self.push(RuntimeOutput::Lifecycle(SlotLifecycle::CapAgreed { cap }));
                // every opened slot halts once, so a reader can pair them
                for slot in halted {
                    self.push(RuntimeOutput::Lifecycle(SlotLifecycle::Halted { slot }));
                }
                self.push(RuntimeOutput::ForgetBelow(cap));
            }
            ConductorOutput::Send(outbound) => self.push(RuntimeOutput::Message(outbound)),
            ConductorOutput::PersistWindows(record) => {
                self.push(RuntimeOutput::PersistWindows(record));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, iter, num::NonZeroU64};

    use monad_mcp_epoch::stub::SlotOutOfBound;
    use monad_pq_api::{Entry, Lanes, TimestampDelta};
    use monad_pq_coda::{CodaMessage, Step};
    use monad_pq_test_util::epoch_of;

    use super::*;
    use crate::{
        conductor::{ConductorConfig, ConductorContext, ConductorProgress},
        message::WindowMessage,
        persist::WindowPersist,
    };

    const DELTA: TimestampDelta = TimestampDelta::from_millis(50);

    fn at(millis: u64) -> Timestamp {
        Timestamp::from_millis(millis)
    }

    #[derive(Clone, PartialEq, Debug)]
    struct StubRecord {
        deadline: Timestamp,
        halted: bool,
    }

    fn finalized(slot: Slot) -> CadenceWireMsg {
        CadenceWireMsg::Finalized {
            slot,
            metablock: metablock(),
        }
    }

    fn metablock() -> Metablock {
        Lanes::from_vec(vec![Entry::from(None)]).unwrap()
    }

    // Writes a record once it is new, and commits and halts at its deadline;
    // reports the sender of every message.
    struct StubSlot {
        slot: Slot,
        record: StubRecord,
        outputs: VecDeque<PqSlotOutput<Self>>,
    }

    impl StubSlot {
        fn finish(&mut self) {
            let message = Outbound::broadcast(finalized(self.slot));
            self.outputs.push_back(PqSlotOutput::Send(message));
            let commit = PqSlotOutput::Commit(metablock(), CommitPath::Fast);
            self.outputs.push_back(commit);
            self.outputs.push_back(PqSlotOutput::Halt);
        }
    }

    impl PqSlotConsensus for StubSlot {
        type Config = ();
        type Context = Slot;
        type Message = CadenceWireMsg;
        type Timer = ();
        type LocalIn = ();
        type LocalOut = NodeId;
        type Persist = StubRecord;

        fn context_at(
            _config: &(),
            slot: Slot,
            epoch_handle: &EpochHandle,
        ) -> Result<Slot, SlotOutOfBound> {
            epoch_handle.validators_at(slot).map(|_| slot)
        }

        fn new(slot: Slot, deadline: Timestamp) -> Self {
            let halted = false;
            let record = StubRecord { deadline, halted };
            Self {
                slot,
                record: record.clone(),
                outputs: VecDeque::from([PqSlotOutput::Persist(record)]),
            }
        }

        fn recover(slot: Slot, deadline: Timestamp, record: StubRecord) -> Self {
            assert_eq!(deadline, record.deadline, "the deadline changed");
            Self {
                slot,
                record,
                outputs: VecDeque::new(),
            }
        }

        fn resume(&mut self, _now: Timestamp) {
            if self.record.halted {
                self.finish();
            }
        }

        fn is_halted(&self) -> bool {
            self.record.halted
        }

        fn handle_deadline(&mut self, _now: Timestamp) {
            self.record.halted = true;
            let record = self.record.clone();
            self.outputs.push_back(PqSlotOutput::Persist(record));
            self.finish();
        }

        fn handle_message(&mut self, _now: Timestamp, sender: NodeId, _message: CadenceWireMsg) {
            self.outputs.push_back(PqSlotOutput::Local(sender));
        }

        fn handle_timer(&mut self, _now: Timestamp, _timer: ()) {}

        fn handle_input(&mut self, _now: Timestamp, _input: ()) {}

        fn poll(&mut self) -> Option<PqSlotOutput<Self>> {
            self.outputs.pop_front()
        }
    }

    #[derive(Default)]
    struct Store {
        cap: Option<Slot>,
        slots: BTreeMap<Slot, StubRecord>,
        windows: WindowsPersist,
    }

    // windows of 4 slots, 100 ms apart, from 200 ms on; the sync boundary is 2
    fn start(n: u64, store: &Store, now: Timestamp) -> Runtime<StubSlot> {
        let nz = |value| NonZeroU64::new(value).unwrap();
        let interval = TimestampDelta::from_millis(100);
        let config = ConductorConfig::new(nz(4), nz(2), interval, at(200)).unwrap();
        let context = ConductorContext {
            node_id: NodeId::dummy(0),
            delta: DELTA,
            epoch_handle: epoch_of(n),
        };
        let agreed_cap = store.cap.unwrap_or(Slot::FIRST);
        let halted = store.slots.iter().filter(|(_, record)| record.halted);
        let progress = ConductorProgress {
            agreed_cap,
            halted: halted.map(|(slot, _)| *slot).collect(),
            windows: store.windows.clone(),
        };
        let mut slot_manager = SlotManager::new((), epoch_of(n));
        slot_manager.advance_cap(agreed_cap);
        let conductor = Conductor::recover(config, context, progress, now);
        Runtime::start(slot_manager, conductor, store.slots.clone(), now)
    }

    fn drain(runtime: &mut Runtime<StubSlot>, store: &mut Store) -> Vec<RuntimeOutput<StubSlot>> {
        let outputs: Vec<_> = iter::from_fn(|| runtime.poll()).collect();
        for output in &outputs {
            match output {
                RuntimeOutput::PersistSlot(slot, record) => {
                    let window = slot.get() / 4;
                    let mut written = store.windows.windows.iter();
                    let is_open = written.any(|record| record.window == window && record.halted);
                    assert!(window == 0 || is_open, "a slot before its window's halt");
                    store.slots.insert(*slot, record.clone());
                }
                RuntimeOutput::PersistAgreedCap(cap) => store.cap = Some(*cap),
                RuntimeOutput::PersistWindows(windows) => store.windows = windows.clone(),
                RuntimeOutput::ForgetBelow(cap) => store.slots = store.slots.split_off(cap),
                _ => (),
            }
        }
        outputs
    }

    fn opened(outputs: &[RuntimeOutput<StubSlot>]) -> Vec<(u64, Timestamp)> {
        let opened = outputs.iter().filter_map(|output| match output {
            RuntimeOutput::Lifecycle(SlotLifecycle::Opened { slot, deadline }) => {
                Some((slot.get(), *deadline))
            }
            _ => None,
        });
        opened.collect()
    }

    fn window_message(slot: u64, message: WindowMessage) -> CadenceWireMsg {
        let slot = Slot(slot);
        CadenceWireMsg::Window { slot, message }
    }

    #[test]
    fn a_late_window_keeps_its_deadline_across_a_restart() {
        let mut store = Store::default();
        let mut runtime = start(1, &store, at(0));
        let outputs = drain(&mut runtime, &mut store);
        assert_eq!(opened(&outputs)[0], (0, at(200)));
        assert_eq!(opened(&outputs).len(), 4);

        // slots 0 to 3 complete at 900 only: window 1 starts at 950, not 600
        runtime.handle_due(at(900));
        let outputs = drain(&mut runtime, &mut store);
        let window_1 = vec![(4, at(950)), (5, at(1_050)), (6, at(1_150)), (7, at(1_250))];
        assert_eq!(opened(&outputs), window_1);
        assert_eq!(runtime.next_due(), Some(at(950)));

        // slot 4 halts, and its record is replayed with the agreed deadline
        runtime.handle_due(at(950));
        drain(&mut runtime, &mut store);
        let mut recovered = start(1, &store, at(1_000));
        let outputs = drain(&mut recovered, &mut store);
        let replayed: BTreeSet<(u64, Timestamp)> = opened(&outputs).into_iter().collect();
        assert!(replayed.is_superset(&window_1.into_iter().collect()));
        assert!(outputs.iter().any(|output| {
            let message = window_message(4, WindowMessage::Finalized(at(950)));
            matches!(output, RuntimeOutput::Message(outbound) if outbound.message == message)
        }));
        // the halted slot 4 is not armed again
        assert_eq!(recovered.next_due(), Some(at(1_050)));
    }

    // records of window 1, first deadline 700, whose agreement was lost
    fn store_without_windows(halted: &[(u64, bool)]) -> Store {
        let record = |(slot, halted): &(u64, bool)| {
            let deadline = at(700 + 100 * (slot - 4));
            (
                Slot(*slot),
                StubRecord {
                    deadline,
                    halted: *halted,
                },
            )
        };
        Store {
            slots: halted.iter().map(record).collect(),
            ..Store::default()
        }
    }

    // window 1 may open: the cert passes the sync boundary of window 0
    fn learn_window_1(
        runtime: &mut Runtime<StubSlot>,
        store: &mut Store,
    ) -> Vec<RuntimeOutput<StubSlot>> {
        runtime.handle_chain_cert(at(5), Slot(2));
        drain(runtime, store);
        for from in [1, 2] {
            let message = WindowMessage::Finalized(at(700));
            runtime.receive(at(10), NodeId::dummy(from), window_message(4, message));
        }
        drain(runtime, store)
    }

    fn committed(outputs: &[RuntimeOutput<StubSlot>]) -> Vec<u64> {
        let slots = outputs.iter().filter_map(|output| match output {
            RuntimeOutput::Commit(slot, ..) => Some(slot.get()),
            _ => None,
        });
        slots.collect()
    }

    fn broadcast(outputs: &[RuntimeOutput<StubSlot>]) -> Vec<u64> {
        let slots = outputs.iter().filter_map(|output| match output {
            RuntimeOutput::Message(outbound) => match &outbound.message {
                CadenceWireMsg::Finalized { slot, .. } => Some(slot.get()),
                _ => None,
            },
            _ => None,
        });
        slots.collect()
    }

    fn persisted(outputs: &[RuntimeOutput<StubSlot>]) -> Vec<u64> {
        let slots = outputs.iter().filter_map(|output| match output {
            RuntimeOutput::PersistSlot(slot, _) => Some(slot.get()),
            _ => None,
        });
        slots.collect()
    }

    #[test]
    fn a_record_waits_for_its_window_and_the_slot_resumes_from_it() {
        let mut store = store_without_windows(&[(4, false), (5, true)]);
        let mut runtime = start(4, &store, at(0));
        let outputs = drain(&mut runtime, &mut store);
        assert_eq!(opened(&outputs).len(), 4);
        assert!(committed(&outputs).is_empty());

        let outputs = learn_window_1(&mut runtime, &mut store);
        let window_1 = vec![(4, at(700)), (5, at(800)), (6, at(900)), (7, at(1_000))];
        assert_eq!(opened(&outputs), window_1);
        // 4 and 5 are not new, and the halted one replays its end
        assert_eq!(persisted(&outputs), vec![6, 7]);
        assert_eq!(committed(&outputs), vec![5]);
        assert_eq!(broadcast(&outputs), vec![5]);
        assert!(runtime.unopened.is_empty());

        // 4 is armed, 5 is not
        runtime.handle_due(at(850));
        let outputs = drain(&mut runtime, &mut store);
        assert_eq!(committed(&outputs), vec![2, 3, 4]);
    }

    #[test]
    fn a_record_waits_until_its_halted_window_may_open() {
        let mut store = store_without_windows(&[(4, false), (5, true)]);
        store.windows.windows.push(WindowPersist {
            window: 1,
            deadline: Some(at(700)),
            halted: true,
            ..WindowPersist::default()
        });
        let mut runtime = start(4, &store, at(0));
        let outputs = drain(&mut runtime, &mut store);
        assert_eq!(opened(&outputs).len(), 4);
        // slot 0 completes, which is not enough
        runtime.handle_due(at(200));
        let outputs = drain(&mut runtime, &mut store);
        assert_eq!(committed(&outputs), vec![0]);
        let waiting: Vec<_> = runtime.unopened.keys().copied().collect();
        assert_eq!(waiting, vec![Slot(4), Slot(5)]);

        runtime.handle_due(at(300));
        let outputs = drain(&mut runtime, &mut store);
        let window_1 = vec![(4, at(700)), (5, at(800)), (6, at(900)), (7, at(1_000))];
        assert_eq!(opened(&outputs), window_1);
        assert_eq!(persisted(&outputs), vec![1, 6, 7]);
        assert_eq!(committed(&outputs), vec![1, 5]);
        assert!(runtime.unopened.is_empty());
    }

    #[test]
    fn the_records_of_a_complete_window_are_replayed_too() {
        let halted: Vec<_> = (4..8).map(|slot| (slot, true)).collect();
        let mut store = store_without_windows(&halted);
        let mut runtime = start(4, &store, at(0));
        assert!(committed(&drain(&mut runtime, &mut store)).is_empty());
        let outputs = learn_window_1(&mut runtime, &mut store);
        assert_eq!(committed(&outputs), vec![4, 5, 6, 7]);
        assert_eq!(broadcast(&outputs), vec![4, 5, 6, 7]);
    }

    // with 7 validators f+1 = 3 Finalized and the own one are no quorum
    #[test]
    fn a_finalized_window_that_is_not_halted_replays_nothing() {
        let mut store = store_without_windows(&[(4, true)]);
        let mut runtime = start(7, &store, at(0));
        // past the sync boundary of window 0
        runtime.handle_chain_cert(at(5), Slot(2));
        drain(&mut runtime, &mut store);
        let finalized = |from| {
            let message = window_message(4, WindowMessage::Finalized(at(700)));
            (at(10), NodeId::dummy(from), message)
        };
        for from in [1, 2, 3] {
            let (now, sender, message) = finalized(from);
            runtime.receive(now, sender, message);
        }
        let outputs = drain(&mut runtime, &mut store);
        assert_eq!(store.windows.windows[0].deadline, Some(at(700)));
        assert!(opened(&outputs).is_empty());
        assert!(committed(&outputs).is_empty());

        let (now, sender, message) = finalized(4);
        runtime.receive(now, sender, message);
        let outputs = drain(&mut runtime, &mut store);
        assert_eq!(committed(&outputs), vec![4]);
    }

    #[test]
    fn a_waiting_record_below_a_later_cap_is_dropped() {
        let mut store = store_without_windows(&[(4, false), (5, true), (6, true)]);
        let mut runtime = start(4, &store, at(0));
        drain(&mut runtime, &mut store);
        runtime.handle_chain_cert(at(5), Slot(6));
        drain(&mut runtime, &mut store);
        let waiting: Vec<_> = runtime.unopened.keys().copied().collect();
        assert_eq!(waiting, vec![Slot(6)]);

        let outputs = learn_window_1(&mut runtime, &mut store);
        assert_eq!(opened(&outputs), vec![(6, at(900)), (7, at(1_000))]);
        assert_eq!(committed(&outputs), vec![6]);
    }

    #[test]
    fn a_chain_cert_is_written_before_the_windows_it_drops() {
        let mut store = Store::default();
        let mut runtime = start(1, &store, at(0));
        for due in [900, 1_300, 2_000] {
            runtime.handle_due(at(due));
        }
        drain(&mut runtime, &mut store);
        assert!(
            store
                .windows
                .windows
                .iter()
                .any(|record| record.window == 1)
        );

        runtime.handle_chain_cert(at(2_000), Slot(12));
        let outputs = drain(&mut runtime, &mut store);
        let position = |wanted: fn(&RuntimeOutput<StubSlot>) -> bool| {
            outputs.iter().position(wanted).expect("written")
        };
        let cap = position(|output| matches!(output, RuntimeOutput::PersistAgreedCap(_)));
        let windows = position(|output| matches!(output, RuntimeOutput::PersistWindows(_)));
        assert!(cap < windows);
        assert!(store.windows.windows.iter().all(|record| record.window > 1));
    }

    fn halts_and_caps(outputs: &[RuntimeOutput<StubSlot>]) -> Vec<SlotLifecycle> {
        let events = outputs.iter().filter_map(|output| match output {
            RuntimeOutput::Lifecycle(SlotLifecycle::Opened { .. }) => None,
            RuntimeOutput::Lifecycle(event) => Some(*event),
            _ => None,
        });
        events.collect()
    }

    #[test]
    fn a_cap_halts_the_open_slots_below_it_that_had_not_halted() {
        let mut store = Store::default();
        let mut runtime = start(1, &store, at(0));
        drain(&mut runtime, &mut store);
        runtime.handle_due(at(200));
        let outputs = drain(&mut runtime, &mut store);
        let halted = |slot| SlotLifecycle::Halted { slot: Slot(slot) };
        assert_eq!(halts_and_caps(&outputs), vec![halted(0)]);

        // after the cap, as a reader that pairs Opened and Halted needs it
        runtime.handle_chain_cert(at(250), Slot(3));
        let outputs = drain(&mut runtime, &mut store);
        let cap = SlotLifecycle::CapAgreed { cap: Slot(3) };
        assert_eq!(halts_and_caps(&outputs), vec![cap, halted(1), halted(2)]);
    }

    #[test]
    fn window_messages_go_to_the_conductor_and_the_others_to_their_slot() {
        let mut store = Store::default();
        let mut runtime = start(4, &store, at(0));
        drain(&mut runtime, &mut store);

        runtime.receive(at(1), NodeId::dummy(1), finalized(Slot(0)));
        let outputs = drain(&mut runtime, &mut store);
        assert!(matches!(outputs[..], [RuntimeOutput::Local(Slot(0), _)]));

        // past the sync boundary of window 0
        runtime.handle_chain_cert(at(1), Slot(2));
        drain(&mut runtime, &mut store);
        for from in [1, 2] {
            let message = WindowMessage::Finalized(at(700));
            runtime.receive(at(1), NodeId::dummy(from), window_message(4, message));
        }
        let outputs = drain(&mut runtime, &mut store);
        assert_eq!(opened(&outputs)[0], (4, at(700)));
        assert_eq!(store.windows.windows[0].deadline, Some(at(700)));
    }

    #[test]
    fn the_timer_of_an_agreement_reaches_the_driver() {
        let mut store = Store::default();
        let mut runtime = start(4, &store, at(0));
        drain(&mut runtime, &mut store);
        assert_eq!(runtime.next_due(), Some(at(200)));

        // a quorum of SAFE enters view 2 of window 1, led by validator 1
        for from in [2, 3] {
            let (step, view, value) = (Step::Safe, 2, at(700));
            let message = WindowMessage::Coda(CodaMessage { step, view, value });
            runtime.receive(at(1), NodeId::dummy(from), window_message(4, message));
        }
        let due = runtime.next_due().unwrap();
        assert!(due < at(200));
        drain(&mut runtime, &mut store);
        runtime.handle_due(due);
        let voted = drain(&mut runtime, &mut store).iter().any(|output| {
            matches!(output, RuntimeOutput::Message(outbound)
                if matches!(&outbound.message, CadenceWireMsg::Window {
                    message: WindowMessage::Coda(message), ..
                } if message.step == Step::Vote1 && message.view == 2))
        });
        assert!(voted);
        assert_eq!(runtime.next_due(), Some(at(200)));
    }
}
