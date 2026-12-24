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

//! The conductor of Quantum Cadence. Slots are grouped into windows, counted
//! from 0; the validators agree on the first deadline of every window after
//! the first (`window`). A validator gives its input to the agreement on window
//! v once it knows the deadline of window v - 1 and completed that window past
//! its sync boundary. It opens v once the agreement halted and window v - 1 is
//! wholly complete, or itself open here and complete past that boundary.
//! deviation(F-conductor-cap): no CapAdvance message. The mcp conductor
//! trusts one peer's unsigned CapAdvance >= lag_threshold as a certificate;
//! here the only jump is `handle_chain_cert`, from a ChainCert of Chain Sync.
//! Completion is halting (paper §6), and it never closes a slot.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    mem,
    num::NonZeroU64,
    sync::Arc,
};

use monad_mcp_common::{spec::ValidatorData as _, stub::ValidatorData};
use monad_mcp_epoch::stub::{EpochHandle, SlotOutOfBound};
use monad_pq_api::{
    NodeId, Outbound, Qos, Recipients, RepeatUntil, Slot, Timestamp, TimestampDelta, ValidatorSet,
};
use monad_pq_coda::{CodaConfig, Quorums};
use tracing::{info, trace, warn};

use super::{
    message::{CadenceWireMsg, WindowMessage},
    persist::WindowsPersist,
    window::{WindowAgreement, WindowOutput},
};

// past the representable range a deadline is clamped: it is never reached
const NEVER: Timestamp = Timestamp::from_nanos(u128::MAX);

// Windows past the one of the completed cap whose messages are accepted.
const WINDOWS_AHEAD: u64 = 2;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConductorConfig {
    slots_per_window: NonZeroU64,
    sync_boundary_slots: NonZeroU64,
    slot_interval: TimestampDelta,
    genesis_deadline: Timestamp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidConductorConfig;

impl ConductorConfig {
    pub fn new(
        slots_per_window: NonZeroU64,
        sync_boundary_slots: NonZeroU64,
        slot_interval: TimestampDelta,
        genesis_deadline: Timestamp,
    ) -> Result<Self, InvalidConductorConfig> {
        if sync_boundary_slots >= slots_per_window {
            return Err(InvalidConductorConfig);
        }
        Ok(Self {
            slots_per_window,
            sync_boundary_slots,
            slot_interval,
            genesis_deadline,
        })
    }

    // saturates at MAX_CAP, a slot of no epoch
    fn first_slot(&self, window: u64) -> Slot {
        Slot(window.saturating_mul(self.slots_per_window.get()))
    }

    fn last_slot(&self, window: u64) -> Slot {
        let end = self.first_slot(window.saturating_add(1));
        end.checked_sub(1).expect("a window has a slot")
    }

    fn window_of(&self, slot: Slot) -> u64 {
        slot.get() / self.slots_per_window.get()
    }

    // None if the slot is not the first one of a window
    fn window_from(&self, slot: Slot) -> Option<u64> {
        let is_first = slot.get().is_multiple_of(self.slots_per_window.get());
        is_first.then(|| self.window_of(slot))
    }

    fn sync_boundary_slot(&self, window: u64) -> Slot {
        let first = self.first_slot(window).get();
        Slot(first.saturating_add(self.sync_boundary_slots.get() - 1))
    }

    fn after(&self, deadline: Timestamp, slots: u64) -> Timestamp {
        let later = deadline.checked_add_deltas(self.slot_interval, slots);
        later.unwrap_or(NEVER)
    }

    // The natural deadline of a slot, as if no window was ever delayed. The
    // real one follows from the agreed first deadline of the slot's window:
    // see `Conductor::deadline_of`.
    pub fn deadline_of(&self, slot: Slot) -> Timestamp {
        self.after(self.genesis_deadline, slot.get())
    }
}

// What the agreements need to know of this node and of the validators.
#[derive(Clone)]
pub struct ConductorContext {
    pub node_id: NodeId,
    // capital Delta of the paper
    pub delta: TimestampDelta,
    pub epoch_handle: EpochHandle,
}

impl ConductorContext {
    fn agreement_at(
        &self,
        first_slot: Slot,
    ) -> Result<(Arc<ValidatorData>, CodaConfig), SlotOutOfBound> {
        let validators = self.epoch_handle.validators_at(first_slot)?;
        // todo: a full node, which takes part in no agreement
        let me = validators
            .index_of(&self.node_id)
            .expect("this node is not a validator of the window");
        let config = CodaConfig {
            quorums: Quorums::new(validators.clone()),
            me,
            delta: self.delta,
        };
        Ok((validators, config))
    }
}

// The persisted progress. At genesis: cap 0, no slot, no window.
#[derive(Clone)]
pub struct ConductorProgress {
    pub agreed_cap: Slot,
    // the slots at or above the agreed cap that halted
    pub halted: BTreeSet<Slot>,
    pub windows: WindowsPersist,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConductorOutput {
    // the slots of one window that are not complete, with their deadlines
    OpenSlots(BTreeMap<Slot, Timestamp>),
    // every slot strictly below cap: consensus stops (CapAgreed)
    CloseSlots { cap: Slot },
    Send(Outbound<CadenceWireMsg>),
    // written before the other outputs of the same call are released
    PersistWindows(WindowsPersist),
}

// Invariant: every slot strictly below `cap` is complete, and `completed`
// holds exactly the slots at or above `cap` completed out of order.
#[derive(Debug)]
struct CompletionTracker {
    cap: Slot,
    completed: BTreeSet<Slot>,
}

impl CompletionTracker {
    fn advance_on_completion(&mut self, slot: Slot) {
        if slot >= self.cap && self.completed.insert(slot) {
            self.try_advance_cap();
        }
    }

    fn jump_to(&mut self, cap: Slot) {
        if cap <= self.cap {
            return;
        }
        self.cap = cap;
        self.completed = self.completed.split_off(&cap);
        self.try_advance_cap();
    }

    fn try_advance_cap(&mut self) {
        while self.completed.remove(&self.cap) {
            self.cap = self.cap.checked_next().expect("slot overflow");
        }
    }
}

struct Window {
    // the table the instance was built with; it outlives an epoch change
    validators: Arc<ValidatorData>,
    agreement: WindowAgreement,
    // by this process: a restart opens the window again
    is_open: bool,
}

pub struct Conductor {
    config: ConductorConfig,
    context: ConductorContext,
    completion: CompletionTracker,
    // the highest ChainCert cap seen; slots below it are closed
    agreed_cap: Slot,
    // the agreements of windows 1.. that a peer or this node may still need;
    // window 0 is always open
    windows: BTreeMap<u64, Window>,
    windows_changed: bool,
    outputs: VecDeque<ConductorOutput>,
}

impl Conductor {
    // Opens window 0 and every halted window that `may_open`, without the slots
    // that are complete.
    pub fn recover(
        config: ConductorConfig,
        context: ConductorContext,
        progress: ConductorProgress,
        now: Timestamp,
    ) -> Self {
        let mut completion = CompletionTracker {
            cap: progress.agreed_cap,
            completed: BTreeSet::new(),
        };
        for slot in progress.halted {
            completion.advance_on_completion(slot);
        }
        let mut conductor = Self {
            config,
            context,
            completion,
            agreed_cap: progress.agreed_cap,
            windows: BTreeMap::new(),
            windows_changed: false,
            outputs: VecDeque::new(),
        };
        for record in progress.windows.windows {
            let window = record.window;
            if window < conductor.lowest_window() {
                continue;
            }
            let first = conductor.config.first_slot(window);
            let Ok((validators, coda)) = conductor.context.agreement_at(first) else {
                warn!(window, "a persisted window out of bound");
                continue;
            };
            let agreement = WindowAgreement::recover(coda, record, now);
            let recovered = Window {
                validators,
                agreement,
                is_open: false,
            };
            conductor.windows.insert(window, recovered);
        }
        conductor.open_window(0);
        conductor.advance(now);
        conductor
    }

    // todo: once epochs change, advance here, keep a persisted window that is
    // out of bound in the store, and do not panic outside the validator set
    pub fn set_epoch(&mut self, epoch_handle: EpochHandle) {
        self.context.epoch_handle = epoch_handle;
    }

    // None while the first deadline of the slot's window is not known
    pub fn deadline_of(&self, slot: Slot) -> Option<Timestamp> {
        let window = self.config.window_of(slot);
        let offset = slot.slots_since(self.config.first_slot(window))?;
        let first_deadline = self.first_deadline(window)?;
        Some(self.config.after(first_deadline, offset))
    }

    pub fn is_completed(&self, slot: Slot) -> bool {
        slot < self.completion.cap || self.completion.completed.contains(&slot)
    }

    // whether the window of the slot is open
    pub fn has_opened(&self, slot: Slot) -> bool {
        self.is_open(self.config.window_of(slot))
    }

    pub fn handle_slot_completed(&mut self, now: Timestamp, slot: Slot) {
        if slot < self.completion.cap {
            return;
        }
        if !self.has_opened(slot) {
            warn!(?slot, "completion of a slot that is not open");
            return;
        }
        self.completion.advance_on_completion(slot);
        self.advance(now);
    }

    // A chain certificate: every slot below cap was finalized by some correct
    // validator. Returns whether the agreed cap advanced.
    pub fn handle_chain_cert(&mut self, now: Timestamp, cap: Slot) -> bool {
        if cap <= self.agreed_cap {
            return false;
        }
        self.agreed_cap = cap;
        self.outputs.push_back(ConductorOutput::CloseSlots { cap });
        if cap > self.completion.cap {
            info!(local_cap = ?self.completion.cap, ?cap, "jumped the completion cap on a chain cert");
            self.completion.jump_to(cap);
        }
        let live = self.windows.split_off(&self.lowest_window());
        let dropped = mem::replace(&mut self.windows, live);
        self.windows_changed |= !dropped.is_empty();
        self.advance(now);
        true
    }

    // slot: the first slot of the window the message is about
    pub fn handle_message(
        &mut self,
        now: Timestamp,
        sender: NodeId,
        slot: Slot,
        message: WindowMessage,
    ) {
        let accepted = self.config.window_from(slot);
        let Some(window) = accepted.filter(|window| self.accepts(*window)) else {
            trace!(?slot, ?sender, "message for no live window");
            return;
        };
        let validators = match self.windows.get(&window) {
            Some(window) => window.validators.clone(),
            None => match self.context.epoch_handle.validators_at(slot) {
                Ok(validators) => validators,
                Err(SlotOutOfBound) => return,
            },
        };
        let Some(sender) = validators.index_of(&sender) else {
            trace!(?slot, ?sender, "window message of no validator");
            return;
        };
        if let Some(agreement) = self.agreement(window) {
            agreement.handle_message(now, sender, message);
            self.advance(now);
        }
    }

    pub fn next_due(&self) -> Option<Timestamp> {
        let windows = self.windows.values();
        windows
            .filter_map(|window| window.agreement.next_due())
            .min()
    }

    pub fn handle_due(&mut self, now: Timestamp) {
        for window in self.windows.values_mut() {
            if window.agreement.next_due().is_some_and(|due| due <= now) {
                window.agreement.handle_due(now);
            }
        }
        self.advance(now);
    }

    pub fn poll(&mut self) -> Option<ConductorOutput> {
        if self.windows_changed {
            self.windows_changed = false;
            return Some(ConductorOutput::PersistWindows(self.record()));
        }
        self.outputs.pop_front()
    }

    fn record(&self) -> WindowsPersist {
        let windows = self.windows.iter();
        WindowsPersist {
            windows: windows
                .map(|(window, live)| live.agreement.record(*window))
                .collect(),
        }
    }

    // Finalizing a slot of window v needs f+1 correct validators that opened v:
    // they know D_v and repeat it until the cap is past v + 1, whose input needs it.
    fn lowest_window(&self) -> u64 {
        let agreed = self.config.window_of(self.agreed_cap);
        agreed.saturating_sub(1).max(1)
    }

    fn accepts(&self, window: u64) -> bool {
        let completed = self.config.window_of(self.completion.cap);
        let highest = completed.saturating_add(WINDOWS_AHEAD);
        (self.lowest_window()..=highest).contains(&window)
    }

    fn is_open(&self, window: u64) -> bool {
        let live = self.windows.get(&window);
        window == 0 || live.is_some_and(|live| live.is_open)
    }

    // Bounds the open slots, as in the paper: the window before is wholly
    // complete, or itself open here and complete past its sync boundary.
    fn may_open(&self, window: u64) -> bool {
        let Some(previous) = window.checked_sub(1) else {
            return true;
        };
        let cap = self.completion.cap;
        cap > self.config.last_slot(previous)
            || self.is_open(previous) && cap > self.config.sync_boundary_slot(previous)
    }

    // ascending: a window that opens can let the next one open
    fn open_halted(&mut self) {
        let windows: Vec<u64> = self.windows.keys().copied().collect();
        for window in windows {
            let may_open = self.may_open(window);
            let live = self.windows.get_mut(&window).expect("a live window");
            if may_open && !live.is_open && live.agreement.is_halted() {
                live.is_open = true;
                self.open_window(window);
            }
        }
    }

    fn first_deadline(&self, window: u64) -> Option<Timestamp> {
        if window == 0 {
            return Some(self.config.genesis_deadline);
        }
        self.windows.get(&window)?.agreement.deadline()
    }

    // created on its first use; None out of the bound of the epoch
    fn agreement(&mut self, window: u64) -> Option<&mut WindowAgreement> {
        if !self.windows.contains_key(&window) {
            let first = self.config.first_slot(window);
            let (validators, config) = self.context.agreement_at(first).ok()?;
            let agreement = WindowAgreement::new(config);
            let created = Window {
                validators,
                agreement,
                is_open: false,
            };
            self.windows.insert(window, created);
        }
        let live = self.windows.get_mut(&window)?;
        Some(&mut live.agreement)
    }

    fn advance(&mut self, now: Timestamp) {
        self.drain_agreements();
        // a window wholly below the agreed cap was decided
        let undecided = self.config.window_of(self.agreed_cap).max(1);
        let completed = self.config.window_of(self.completion.cap);
        // ascending: an input that decides at once is the next one's base
        for window in undecided..=completed.saturating_add(1) {
            let Some(input) = self.input_for(window, now) else {
                continue;
            };
            if let Some(agreement) = self.agreement(window)
                && !agreement.has_input()
            {
                agreement.start(now, input);
                self.drain_agreements();
            }
        }
    }

    // max(now + Delta, D_{v-1} + W * tau), or None before this node may give it
    fn input_for(&self, window: u64, now: Timestamp) -> Option<Timestamp> {
        let previous = window.checked_sub(1)?;
        if self.completion.cap <= self.config.sync_boundary_slot(previous) {
            return None;
        }
        let first_deadline = self.first_deadline(previous)?;
        let natural = self
            .config
            .after(first_deadline, self.config.slots_per_window.get());
        let earliest = now.checked_add_delta(self.context.delta).unwrap_or(NEVER);
        Some(natural.max(earliest))
    }

    fn drain_agreements(&mut self) {
        for (window, live) in &mut self.windows {
            while let Some(output) = live.agreement.poll() {
                match output {
                    WindowOutput::PersistChanged => self.windows_changed = true,
                    WindowOutput::Broadcast(message) => {
                        let slot = self.config.first_slot(*window);
                        let everyone = ValidatorSet::full(live.validators.len());
                        let last_reader = self.config.last_slot(window.saturating_add(1));
                        let outbound = Outbound {
                            to: Recipients::Validators(slot, everyone),
                            message: CadenceWireMsg::Window { slot, message },
                            qos: Qos::default(),
                        };
                        let outbound = outbound.repeat_until(RepeatUntil::CapAdvanced(last_reader));
                        self.outputs.push_back(ConductorOutput::Send(outbound));
                    }
                }
            }
        }
        self.open_halted();
    }

    // once per window and process
    fn open_window(&mut self, window: u64) {
        let Some(first_deadline) = self.first_deadline(window) else {
            return;
        };
        let first = self.config.first_slot(window);
        let end = self.config.first_slot(window.saturating_add(1));
        let from = first.max(self.completion.cap);
        let slots: BTreeMap<Slot, Timestamp> = (from.get()..end.get())
            .map(Slot)
            .filter(|slot| !self.completion.completed.contains(slot))
            .map(|slot| {
                let offset = slot.get() - first.get();
                (slot, self.config.after(first_deadline, offset))
            })
            .collect();
        if !slots.is_empty() {
            self.outputs.push_back(ConductorOutput::OpenSlots(slots));
        }
    }
}

#[cfg(test)]
mod long_runs;

#[cfg(test)]
mod tests {
    use std::{cell::Cell, iter};

    use monad_pq_api::ValidatorIndex;
    use monad_pq_coda::{CodaMessage, CodaPersist, DUMMY_VIEW, Step, View};
    use monad_pq_test_util::epoch_of;

    use super::*;
    use crate::persist::{WindowPersist, tests::is_accounted_for};

    const W: u64 = 4;
    const INTERVAL: TimestampDelta = TimestampDelta::from_millis(100);
    const DELTA: TimestampDelta = TimestampDelta::from_millis(50);
    const GENESIS: Timestamp = Timestamp::from_millis(200);
    // of the simulated network and of the stub slot consensus
    const LATENCY: TimestampDelta = TimestampDelta::from_millis(10);
    const SLOT_TIME: TimestampDelta = TimestampDelta::from_millis(30);
    const REPEAT: TimestampDelta = TimestampDelta::from_millis(60);
    const DOWN: TimestampDelta = TimestampDelta::from_millis(35);

    fn at(millis: u64) -> Timestamp {
        Timestamp::from_millis(millis)
    }

    fn config() -> ConductorConfig {
        let nz = |value| NonZeroU64::new(value).unwrap();
        ConductorConfig::new(nz(W), nz(2), INTERVAL, GENESIS).unwrap()
    }

    fn natural(window: u64) -> Timestamp {
        config().deadline_of(Slot(window * W))
    }

    fn genesis() -> ConductorProgress {
        ConductorProgress {
            agreed_cap: Slot::FIRST,
            halted: BTreeSet::new(),
            windows: WindowsPersist::default(),
        }
    }

    fn conductor(n: u64, id: u64, progress: ConductorProgress, now: Timestamp) -> Conductor {
        let context = ConductorContext {
            node_id: NodeId::dummy(id),
            delta: DELTA,
            epoch_handle: epoch_of(n),
        };
        Conductor::recover(config(), context, progress, now)
    }

    fn drain(conductor: &mut Conductor) -> Vec<ConductorOutput> {
        iter::from_fn(|| conductor.poll()).collect()
    }

    fn opened(outputs: &[ConductorOutput]) -> Vec<u64> {
        let slots = outputs.iter().filter_map(|output| match output {
            ConductorOutput::OpenSlots(slots) => Some(slots.keys().map(|slot| slot.get())),
            _ => None,
        });
        slots.flatten().collect()
    }

    fn coda(step: Step, view: View, value: Timestamp) -> WindowMessage {
        WindowMessage::Coda(CodaMessage { step, view, value })
    }

    #[derive(Clone)]
    enum Ev {
        Deliver {
            to: u64,
            from: u64,
            slot: Slot,
            message: WindowMessage,
        },
        // the stub slot consensus halts, in this incarnation of the node
        Complete {
            node: u64,
            incarnation: u64,
            slot: Slot,
        },
        // again if the node is down or crashes on it
        Cert {
            node: u64,
            cap: u64,
        },
        Restart(u64),
        Repeat,
    }

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum CrashAt {
        BeforePersist,
        // the cap and the slot record are written, PersistWindows is not
        BetweenPersists,
        AfterPersist,
    }

    struct Node {
        // None while it is down
        conductor: Option<Conductor>,
        incarnation: u64,
        store: ConductorProgress,
        // what the repeater holds: (the last slot that needs it, message)
        live: Vec<(Slot, Slot, WindowMessage)>,
        // of this incarnation
        open: BTreeMap<Slot, Timestamp>,
        // over all incarnations
        window_order: Vec<u64>,
        sent: Vec<(Slot, WindowMessage)>,
        // that had an effect
        calls: usize,
        crash: Option<(usize, CrashAt)>,
        // what the last start found in the store
        booted_with: ConductorProgress,
    }

    type DropRule = Box<dyn Fn(Timestamp, u64, u64, Slot, &WindowMessage) -> bool>;

    // Several conductors over a lossy network with repeats, and a stub that
    // completes slot s of node i `slot_delay(i, s)` after its usual time.
    struct Sim {
        n: u64,
        now: Timestamp,
        seq: u64,
        queue: BTreeMap<(Timestamp, u64), Ev>,
        nodes: Vec<Node>,
        // nodes without a conductor, which send what `hostile` says
        byzantine: Vec<u64>,
        drop: DropRule,
        slot_delay: Box<dyn Fn(u64, u64) -> Option<TimestampDelta>>,
        // first deadline per window, the same at every correct validator
        agreed: BTreeMap<u64, Timestamp>,
    }

    impl Sim {
        fn new(n: u64) -> Self {
            Self::with_byzantine(n, &[])
        }

        fn with_byzantine(n: u64, byzantine: &[u64]) -> Self {
            let node = |_| Node {
                conductor: None,
                incarnation: 0,
                store: genesis(),
                live: Vec::new(),
                open: BTreeMap::new(),
                window_order: Vec::new(),
                sent: Vec::new(),
                calls: 0,
                crash: None,
                booted_with: genesis(),
            };
            let mut sim = Self {
                n,
                now: at(0),
                seq: 0,
                queue: BTreeMap::new(),
                nodes: (0..n).map(node).collect(),
                byzantine: byzantine.to_vec(),
                drop: Box::new(|_, _, _, _, _| false),
                slot_delay: Box::new(|_, _| Some(TimestampDelta::ZERO)),
                agreed: BTreeMap::from([(0, GENESIS)]),
            };
            sim.schedule(REPEAT, Ev::Repeat);
            sim
        }

        fn correct(&self) -> Vec<u64> {
            let ids = 0..self.n;
            ids.filter(|id| !self.byzantine.contains(id)).collect()
        }

        fn schedule(&mut self, delay: TimestampDelta, ev: Ev) {
            self.schedule_at(self.now + delay, ev);
        }

        fn schedule_at(&mut self, time: Timestamp, ev: Ev) {
            self.seq += 1;
            self.queue.insert((time.max(self.now), self.seq), ev);
        }

        fn run(&mut self, end: Timestamp) {
            if self.now == at(0) {
                for id in self.correct() {
                    self.boot(id);
                }
            }
            loop {
                let next_ev = self.queue.keys().next().map(|(time, _)| *time);
                let due = |node: &Node| node.conductor.as_ref()?.next_due();
                let next_due = self.nodes.iter().filter_map(due).min();
                let next = next_ev.into_iter().chain(next_due).min().unwrap();
                if next > end {
                    self.now = end;
                    return;
                }
                self.now = self.now.max(next);
                // the messages of an instant go before its timers
                if next_ev == Some(next) {
                    let (_, ev) = self.queue.pop_first().unwrap();
                    self.handle(ev);
                    continue;
                }
                let now = self.now;
                for id in self.correct() {
                    if due(&self.nodes[id as usize]).is_some_and(|due| due <= now) {
                        self.call(id, |conductor| conductor.handle_due(now));
                        let left = due(&self.nodes[id as usize]);
                        assert!(left.is_none_or(|due| due > now), "a timer nobody clears");
                    }
                }
            }
        }

        fn handle(&mut self, ev: Ev) {
            let now = self.now;
            match ev {
                Ev::Deliver {
                    to,
                    from,
                    slot,
                    message,
                } => {
                    self.call(to, |conductor| {
                        conductor.handle_message(now, NodeId::dummy(from), slot, message);
                    });
                }
                Ev::Complete {
                    node,
                    incarnation,
                    slot,
                } => self.complete(node, incarnation, slot),
                Ev::Cert { node, cap } => {
                    self.cert(node, cap);
                    if self.nodes[node as usize].conductor.is_none() {
                        self.schedule(LATENCY, Ev::Cert { node, cap });
                    }
                }
                Ev::Restart(id) => self.boot(id),
                Ev::Repeat => {
                    for from in self.correct() {
                        if self.nodes[from as usize].conductor.is_none() {
                            continue;
                        }
                        for (_, slot, message) in self.nodes[from as usize].live.clone() {
                            self.broadcast(from, slot, &message);
                        }
                    }
                    for from in self.byzantine.clone() {
                        self.hostile(from);
                    }
                    self.schedule(REPEAT, Ev::Repeat);
                }
            }
        }

        fn broadcast(&mut self, from: u64, slot: Slot, message: &WindowMessage) {
            for to in 0..self.n {
                self.send(from, to, slot, message.clone());
            }
        }

        fn send(&mut self, from: u64, to: u64, slot: Slot, message: WindowMessage) {
            if from != to && (self.drop)(self.now, from, to, slot, &message) {
                return;
            }
            let deliver = Ev::Deliver {
                to,
                from,
                slot,
                message,
            };
            self.schedule(LATENCY, deliver);
        }

        // extreme deadlines, a different one to every other validator
        fn hostile(&mut self, from: u64) {
            for to in self.correct() {
                let value = if to % 2 == 0 { at(0) } else { NEVER };
                for window in 1..8 {
                    let slot = Slot(window * W);
                    self.send(from, to, slot, WindowMessage::Finalized(value));
                    for view in 0..4 {
                        for step in [
                            Step::Vote1,
                            Step::Proposal,
                            Step::Candidate,
                            Step::Safe,
                            Step::Vote2,
                        ] {
                            self.send(from, to, slot, coda(step, view, value));
                        }
                    }
                }
            }
        }

        fn boot(&mut self, id: u64) {
            let progress = self.nodes[id as usize].store.clone();
            let node = &mut self.nodes[id as usize];
            node.incarnation += 1;
            node.open.clear();
            node.booted_with = progress.clone();
            node.conductor = Some(conductor(self.n, id, progress, self.now));
            self.call(id, |_| ());
            let node = &self.nodes[id as usize];
            let Some(live) = &node.conductor else {
                return;
            };
            for record in &node.booted_with.windows.windows {
                // a crash during a chain cert leaves windows below its cap
                if record.window < live.lowest_window() {
                    assert!(!live.windows.contains_key(&record.window));
                } else if record.halted {
                    assert_eq!(live.first_deadline(record.window), record.deadline);
                }
            }
        }

        fn complete(&mut self, id: u64, incarnation: u64, slot: Slot) {
            let now = self.now;
            let node = &mut self.nodes[id as usize];
            let is_live = node.conductor.is_some() && node.incarnation == incarnation;
            if !is_live || slot < node.store.agreed_cap || node.store.halted.contains(&slot) {
                return;
            }
            // the slot's record is written in the call that halts it
            if self.call(id, |conductor| conductor.handle_slot_completed(now, slot)) {
                self.nodes[id as usize].store.halted.insert(slot);
            }
        }

        fn cert(&mut self, id: u64, cap: u64) {
            let now = self.now;
            self.call(id, |conductor| {
                conductor.handle_chain_cert(now, Slot(cap));
            });
        }

        fn stop(&mut self, id: u64) {
            self.nodes[id as usize].conductor = None;
        }

        // one call of the component: its records are written, then its
        // outputs are released, unless the node crashes in between; whether
        // the records were written
        fn call(&mut self, id: u64, f: impl FnOnce(&mut Conductor)) -> bool {
            let node = &mut self.nodes[id as usize];
            let Some(conductor) = node.conductor.as_mut() else {
                return false;
            };
            f(conductor);
            let outputs = drain(conductor);
            if outputs.is_empty() {
                return true;
            }
            node.calls += 1;
            let crash = node.crash.filter(|(call, _)| *call == node.calls);
            if let Some((_, when)) = crash {
                node.conductor = None;
                node.live.clear();
                node.crash = None;
                self.schedule(DOWN, Ev::Restart(id));
                if when == CrashAt::BeforePersist {
                    return false;
                }
            }
            let is_torn = crash.is_some_and(|(_, when)| when == CrashAt::BetweenPersists);
            let store = &mut self.nodes[id as usize].store;
            let before = store.windows.clone();
            let mut released = Vec::new();
            for (position, output) in outputs.into_iter().enumerate() {
                match output {
                    ConductorOutput::PersistWindows(windows) => {
                        assert_eq!(position, 0, "written before the others");
                        if !is_torn {
                            store.windows = windows;
                        }
                    }
                    output => {
                        // the cap, which the runtime writes first
                        if let ConductorOutput::CloseSlots { cap } = output {
                            store.agreed_cap = cap;
                            store.halted = store.halted.split_off(&cap);
                        }
                        released.push(output);
                    }
                }
            }
            if crash.is_none() {
                for output in released {
                    self.release(id, &before, output);
                }
            }
            true
        }

        // `before`: the records that the call found
        fn release(&mut self, id: u64, before: &WindowsPersist, output: ConductorOutput) {
            match output {
                ConductorOutput::PersistWindows(_) => unreachable!("written"),
                ConductorOutput::CloseSlots { cap } => {
                    let node = &mut self.nodes[id as usize];
                    assert_eq!(cap, node.store.agreed_cap);
                    node.live.retain(|(until, _, _)| *until >= cap);
                }
                ConductorOutput::OpenSlots(slots) => self.open(id, slots),
                ConductorOutput::Send(outbound) => {
                    let everyone = ValidatorSet::full(self.n as usize);
                    let CadenceWireMsg::Window { slot, message } = outbound.message else {
                        panic!("not a window message");
                    };
                    assert_eq!(outbound.to, Recipients::Validators(slot, everyone));
                    let Some(RepeatUntil::CapAdvanced(until)) = outbound.qos.repeat_until else {
                        panic!("sent once");
                    };
                    let node = &mut self.nodes[id as usize];
                    let window = slot.get() / W;
                    let record_in = |records: &WindowsPersist| {
                        let mut records = records.windows.iter();
                        records.find(|record| record.window == window).cloned()
                    };
                    let record = record_in(&node.store.windows).unwrap();
                    let before = record_in(before).map(|record| record.coda);
                    let written = match &message {
                        WindowMessage::Coda(message) => {
                            is_accounted_for(before.as_ref(), &record.coda, message)
                        }
                        WindowMessage::Finalized(value) => record.deadline == Some(*value),
                    };
                    assert!(written, "sent before it was persisted");
                    node.sent.push((slot, message.clone()));
                    if until >= node.store.agreed_cap {
                        node.live.push((until, slot, message.clone()));
                    }
                    self.broadcast(id, slot, &message);
                }
            }
        }

        fn open(&mut self, id: u64, slots: BTreeMap<Slot, Timestamp>) {
            let now = self.now;
            let node = &mut self.nodes[id as usize];
            let first = *slots.keys().next().expect("not empty");
            let window = first.get() / W;
            let last = node.open.keys().next_back();
            assert!(last.is_none_or(|last| *last < first), "out of order");
            node.window_order.push(window);
            let incomplete = |slot: &u64| {
                let slot = Slot(*slot);
                slot >= node.store.agreed_cap && !node.store.halted.contains(&slot)
            };
            let expected: Vec<u64> = (window * W..(window + 1) * W).filter(incomplete).collect();
            let opened: Vec<u64> = slots.keys().map(|slot| slot.get()).collect();
            assert_eq!(opened, expected, "the incomplete slots of one window");
            for (slot, deadline) in slots {
                let offset = slot.get() - window * W;
                let first = Timestamp::from_nanos(
                    deadline.as_nanos() - u128::from(offset * INTERVAL.as_nanos()),
                );
                let agreed = *self.agreed.entry(window).or_insert(first);
                assert_eq!(agreed, first, "window {window} at node {id}");
                let twice = node.open.insert(slot, deadline);
                assert!(twice.is_none(), "opened twice");
                if let Some(delay) = (self.slot_delay)(id, slot.get()) {
                    let complete = Ev::Complete {
                        node: id,
                        incarnation: node.incarnation,
                        slot,
                    };
                    self.seq += 1;
                    let time = deadline.max(now) + SLOT_TIME + delay;
                    self.queue.insert((time, self.seq), complete);
                }
            }
            // the conductor knows of the completion that this call reports
            let conductor = node.conductor.as_ref().expect("a live node");
            let incomplete = |slot: &&Slot| !conductor.is_completed(**slot);
            let left = node.open.keys().filter(incomplete).count() as u64;
            let most = 2 * W - config().sync_boundary_slots.get();
            assert!(left <= most, "node {id} has {left} open slots");
        }

        // the inputs of the correct validators, as they sent them
        fn inputs(&self, window: u64) -> Vec<Timestamp> {
            let nodes = self.correct().into_iter();
            let sent = nodes.flat_map(|id| &self.nodes[id as usize].sent);
            let inputs = sent.filter_map(|(slot, message)| match message {
                WindowMessage::Coda(vote)
                    if slot.get() == window * W
                        && vote.step == Step::Vote1
                        && vote.view == DUMMY_VIEW =>
                {
                    Some(vote.value)
                }
                _ => None,
            });
            inputs.collect()
        }

        fn has_open(&self, id: u64, window: u64) -> bool {
            self.nodes[id as usize].window_order.contains(&window)
        }

        // after a run: `windows` windows are open at `ids`, and every rule held
        fn check(&self, ids: &[u64], windows: u64) {
            for id in ids {
                assert!(self.has_open(*id, windows - 1), "node {id} is stuck");
            }
            let agreed: Vec<_> = self.agreed.iter().collect();
            for pair in agreed.windows(2) {
                let ((previous, before), (window, deadline)) = (pair[0], pair[1]);
                assert_eq!(*window, previous + 1);
                let least = before.checked_add_deltas(INTERVAL, W).unwrap();
                assert!(*deadline >= least, "window {window} is early");
                let inputs = self.inputs(*window);
                assert!(inputs.iter().any(|input| input <= deadline));
                assert!(inputs.iter().any(|input| input >= deadline));
            }
            for id in self.correct() {
                self.check_no_conflict(id);
            }
        }

        // the sending rules of Coda and one Finalized, over all incarnations
        fn check_no_conflict(&self, id: u64) {
            let mut once: BTreeMap<(Slot, View, Step), Timestamp> = BTreeMap::new();
            let mut finalized: BTreeMap<Slot, Timestamp> = BTreeMap::new();
            for (slot, message) in &self.nodes[id as usize].sent {
                match message {
                    WindowMessage::Finalized(value) => {
                        assert_eq!(finalized.entry(*slot).or_insert(*value), value);
                    }
                    WindowMessage::Coda(message) => {
                        if matches!(message.step, Step::Proposal | Step::Vote1 | Step::Vote2) {
                            let key = (*slot, message.view, message.step);
                            let first = once.entry(key).or_insert(message.value);
                            assert_eq!(*first, message.value, "node {id} equivocates");
                        }
                    }
                }
            }
            for (slot, message) in &self.nodes[id as usize].sent {
                if let WindowMessage::Coda(message) = message
                    && message.step == Step::Candidate
                    && let Some(vote) = once.get(&(*slot, message.view - 1, Step::Vote2))
                {
                    assert_eq!(*vote, message.value, "node {id} breaks its VOTE-2");
                }
            }
        }
    }

    // every node completes slot 1 late, node i by i * 10 ms more
    fn stalled(sim: &mut Sim) {
        sim.slot_delay = Box::new(|id, slot| {
            let delay = if slot == 1 { 600 + 10 * id } else { 0 };
            Some(TimestampDelta::from_millis(delay))
        });
    }

    #[test]
    fn on_time_every_window_has_its_natural_deadline() {
        let mut sim = Sim::new(4);
        sim.run(at(4_000));
        sim.check(&[0, 1, 2, 3], 9);
        for (window, deadline) in &sim.agreed {
            assert_eq!(*deadline, natural(*window));
        }
    }

    #[test]
    fn a_single_validator_agrees_with_itself() {
        let mut sim = Sim::new(1);
        sim.run(at(2_000));
        sim.check(&[0], 4);
        assert_eq!(sim.agreed[&3], natural(3));
    }

    #[test]
    fn a_stall_delays_the_next_window_and_the_ones_after_it() {
        let mut sim = Sim::new(4);
        sim.slot_delay =
            Box::new(|_, slot| Some(TimestampDelta::from_millis(if slot == 1 { 600 } else { 0 })));
        sim.run(at(4_000));
        sim.check(&[0, 1, 2, 3], 6);
        // slot 1 completes at 300 + 30 + 600; the input is Delta later
        assert_eq!(sim.agreed[&1], at(980));
        assert_eq!(sim.agreed[&2], at(1_380));
        assert_eq!(sim.agreed[&3], at(1_780));
    }

    #[test]
    fn different_inputs_agree_within_their_range() {
        let mut sim = Sim::new(4);
        stalled(&mut sim);
        sim.run(at(4_000));
        sim.check(&[0, 1, 2, 3], 6);
        assert_eq!(sim.inputs(1), vec![at(980), at(990), at(1_000), at(1_010)]);
        assert!(sim.agreed[&1] >= at(980) && sim.agreed[&1] <= at(1_010));
    }

    #[test]
    fn byzantine_validators_do_not_move_the_deadline_out_of_the_range() {
        for (n, byzantine) in [(4, vec![0]), (4, vec![3]), (7, vec![0, 1]), (7, vec![2, 5])] {
            for late in [false, true] {
                let mut sim = Sim::with_byzantine(n, &byzantine);
                if late {
                    stalled(&mut sim);
                }
                sim.run(at(5_000));
                sim.check(&sim.correct(), 6);
                if !late {
                    assert_eq!(sim.agreed[&5], natural(5));
                }
            }
        }
    }

    #[test]
    fn an_agreement_passes_a_silent_leader() {
        let mut sim = Sim::new(4);
        stalled(&mut sim);
        // validator 0 leads view 1
        sim.drop = Box::new(|_, from, _, _, message| {
            from == 0 && matches!(message, WindowMessage::Coda(message) if message.view > 0)
        });
        sim.run(at(5_000));
        sim.check(&[0, 1, 2, 3], 6);
        let voted_in_view_1 = sim.nodes[1].sent.iter().any(|(_, message)| {
            matches!(message, WindowMessage::Coda(message)
                if message.view == 1 && message.step == Step::Vote1)
        });
        assert!(
            voted_in_view_1,
            "the dummy view decided: no leader was needed"
        );
    }

    #[test]
    fn lost_messages_are_made_up_by_the_repeats() {
        for seed in 1..=8_u64 {
            let mut sim = Sim::new(4);
            stalled(&mut sim);
            let state = Cell::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            sim.drop = Box::new(move |_, _, _, _, _| {
                let mut next = state.get();
                next ^= next << 13;
                next ^= next >> 7;
                next ^= next << 17;
                state.set(next);
                next % 2 == 0
            });
            sim.run(at(8_000));
            sim.check(&[0, 1, 2, 3], 6);
        }
    }

    // The scenario that keeps D_v on the wire for one more window: validator
    // 3 misses the agreement on window 1 and jumps on a chain cert to its
    // end. Validator 0 helped until there and is silent from then on. The
    // inputs of validators 1 and 2 to window 2 differ, so no value has f+1
    // votes on either side without the input of validator 3, which needs D_1.
    #[test]
    fn a_jump_to_the_end_of_a_window_still_learns_its_deadline() {
        let mut sim = Sim::new(4);
        sim.slot_delay = Box::new(|id, slot| {
            let delay = if slot == 5 { 600 + 10 * id } else { 0 };
            Some(TimestampDelta::from_millis(delay))
        });
        // between two repeats: only a repeat after the jump can bring D_1
        let jump = at(1_525);
        sim.drop = Box::new(move |now, from, to, slot, _| {
            let missed = to == 3 && slot == Slot(4) && now < jump;
            missed || (from == 0 && slot >= Slot(8))
        });
        sim.run(jump);
        for id in [1, 2] {
            assert!(sim.has_open(id, 1));
            assert!(!sim.has_open(id, 2), "validator 3 was not needed");
        }
        assert!(!sim.has_open(3, 1));
        for id in 0..4 {
            sim.cert(id, 8);
        }
        sim.stop(0);
        sim.run(at(6_000));
        sim.check(&[1, 2, 3], 3);
        assert!(!sim.has_open(3, 1), "no slot of window 1 is left to open");
        assert!(sim.nodes[3].conductor.as_ref().unwrap().is_open(1));
    }

    #[test]
    fn a_jump_to_any_slot_rejoins_the_others() {
        for cap in 1..=20 {
            let mut sim = Sim::new(4);
            let jump = at(200 + 100 * cap + 50);
            sim.drop = Box::new(move |now, from, to, _, _| now < jump && (from == 3 || to == 3));
            // cut off, it completes nothing
            sim.slot_delay =
                Box::new(move |id, slot| (id != 3 || slot >= cap).then_some(TimestampDelta::ZERO));
            sim.run(jump);
            for id in 0..4 {
                sim.cert(id, cap);
            }
            sim.run(at(4_500));
            sim.check(&[0, 1, 2, 3], 8);
            let node = &sim.nodes[3];
            let skipped = node
                .open
                .keys()
                .filter(|slot| slot.get() >= W && slot.get() < cap);
            assert_eq!(skipped.count(), 0, "a slot below the cap opened");
            assert_eq!(sim.agreed[&7], natural(7));
        }
    }

    #[test]
    fn a_window_learned_before_its_predecessor_opens_after_it() {
        let mut sim = Sim::new(4);
        let learned = at(1_800);
        sim.drop = Box::new(move |now, _, to, slot, _| to == 3 && slot == Slot(4) && now < learned);
        sim.run(at(1_790));
        let halted = |record: &WindowPersist| record.window == 2 && record.halted;
        assert!(sim.nodes[3].store.windows.windows.iter().any(halted));
        assert_eq!(sim.nodes[3].window_order, [0]);
        sim.run(at(4_000));
        sim.check(&[0, 1, 2, 3], 7);
        assert_eq!(sim.nodes[3].window_order[..4], [0, 1, 2, 3]);
    }

    fn halted(window: u64, deadline: Timestamp) -> WindowPersist {
        WindowPersist {
            window,
            deadline: Some(deadline),
            halted: true,
            ..WindowPersist::default()
        }
    }

    // by the Finalized of a quorum of the others
    fn halt(conductor: &mut Conductor, window: u64, deadline: Timestamp) -> Vec<u64> {
        for from in [1, 2, 3] {
            let finalized = WindowMessage::Finalized(deadline);
            conductor.handle_message(at(1), NodeId::dummy(from), Slot(window * W), finalized);
        }
        assert!(conductor.windows[&window].agreement.is_halted());
        opened(&drain(conductor))
    }

    #[test]
    fn a_restart_keeps_a_halted_window_closed_until_the_sync_boundary() {
        let progress = ConductorProgress {
            windows: WindowsPersist {
                windows: vec![halted(1, at(5_000))],
            },
            ..genesis()
        };
        let mut conductor = conductor(4, 0, progress, at(0));
        assert_eq!(opened(&drain(&mut conductor)), [0, 1, 2, 3]);
        assert_eq!(conductor.deadline_of(Slot(4)), Some(at(5_000)));
        conductor.handle_slot_completed(at(1), Slot(0));
        assert!(opened(&drain(&mut conductor)).is_empty());
        assert!(!conductor.has_opened(Slot(4)));
        conductor.handle_slot_completed(at(1), Slot(1));
        assert_eq!(opened(&drain(&mut conductor)), [4, 5, 6, 7]);
        assert!(conductor.has_opened(Slot(4)));
    }

    #[test]
    fn a_window_waits_for_the_halt_before_it_after_a_cert_past_the_sync_boundary() {
        let mut conductor = conductor(4, 0, genesis(), at(0));
        drain(&mut conductor);
        assert!(halt(&mut conductor, 2, natural(2)).is_empty());
        assert!(conductor.handle_chain_cert(at(1), Slot(6)));
        assert!(opened(&drain(&mut conductor)).is_empty());
        assert_eq!(
            halt(&mut conductor, 1, natural(1)),
            [6, 7, 8, 9, 10, 11],
            "both windows, in their order"
        );
    }

    #[test]
    fn a_cert_past_the_last_slot_of_a_window_opens_the_next_one_at_once() {
        let mut conductor = conductor(4, 0, genesis(), at(0));
        drain(&mut conductor);
        assert!(halt(&mut conductor, 2, natural(2)).is_empty());
        // all of window 1 but its last slot
        assert!(conductor.handle_chain_cert(at(1), Slot(7)));
        assert!(opened(&drain(&mut conductor)).is_empty());
        assert!(conductor.handle_chain_cert(at(1), Slot(8)));
        assert_eq!(opened(&drain(&mut conductor)), [8, 9, 10, 11]);
        assert!(!conductor.has_opened(Slot(7)), "window 1 is not known");
    }

    // Both agreements have an input, so nothing else opens a window later on.
    #[test]
    fn one_call_opens_two_halted_windows_in_their_order() {
        let decided = |window| WindowPersist {
            coda: CodaPersist {
                started: true,
                ..CodaPersist::default()
            },
            ..halted(window, natural(window))
        };
        let progress = |agreed_cap| ConductorProgress {
            agreed_cap,
            halted: BTreeSet::new(),
            windows: WindowsPersist {
                windows: vec![decided(1), decided(2)],
            },
        };
        // past the sync boundary of window 1
        let cap = Slot(6);
        let mut restarted = conductor(4, 0, progress(cap), at(0));
        assert_eq!(opened(&drain(&mut restarted)), [6, 7, 8, 9, 10, 11]);

        let mut waiting = conductor(4, 0, progress(Slot::FIRST), at(0));
        assert_eq!(opened(&drain(&mut waiting)), [0, 1, 2, 3]);
        assert!(waiting.handle_chain_cert(at(1), cap));
        assert_eq!(opened(&drain(&mut waiting)), [6, 7, 8, 9, 10, 11]);
    }

    // the cap is in window 3, whose first slot is 12
    #[test]
    fn recovery_opens_the_windows_above_the_trimmed_ones() {
        let above = [halted(3, natural(3)), halted(4, natural(4))];
        for below in [vec![], vec![halted(2, natural(2))]] {
            let progress = ConductorProgress {
                agreed_cap: Slot(13),
                halted: BTreeSet::new(),
                windows: WindowsPersist {
                    windows: below.into_iter().chain(above.clone()).collect(),
                },
            };
            let mut conductor = conductor(4, 0, progress, at(0));
            assert_eq!(opened(&drain(&mut conductor)), [13, 14, 15]);
            assert!(!conductor.has_opened(Slot(16)));
            conductor.handle_slot_completed(at(1), Slot(13));
            assert_eq!(opened(&drain(&mut conductor)), [16, 17, 18, 19]);
        }
    }

    #[test]
    fn a_crash_at_any_call_keeps_the_deadlines_and_the_votes() {
        for when in [CrashAt::BeforePersist, CrashAt::AfterPersist] {
            // of window 1 at the restart: (messages sent, finalized, halted)
            let mut stages = BTreeSet::new();
            for call in 1.. {
                let mut sim = Sim::new(4);
                stalled(&mut sim);
                sim.nodes[1].crash = Some((call, when));
                // window 1 opens at about 1050, and the input to window 2
                // follows once slot 5 completes
                sim.run(at(1_250));
                if sim.nodes[1].crash.is_some() {
                    break;
                }
                sim.run(at(2_000));
                let node = &sim.nodes[1];
                assert_eq!(node.incarnation, 2);
                sim.check(&[0, 1, 2, 3], 4);
                let mut records = node.booted_with.windows.windows.iter();
                stages.insert(records.find(|record| record.window == 1).map(|record| {
                    let sent = !record.coda.sent.is_empty();
                    (sent, record.deadline.is_some(), record.halted)
                }));
            }
            let voted = Some((true, false, false));
            let finalized = Some((true, true, false));
            let halted = Some((true, true, true));
            assert!(stages.is_superset(&BTreeSet::from([None, voted, finalized, halted])));
        }
    }

    #[test]
    fn a_crash_at_any_call_between_chain_certs_rejoins() {
        for when in [
            CrashAt::BeforePersist,
            CrashAt::BetweenPersists,
            CrashAt::AfterPersist,
        ] {
            // starts from a cap whose windows were not dropped yet
            let mut stale = 0;
            for call in 1.. {
                let mut sim = Sim::new(4);
                stalled(&mut sim);
                sim.nodes[1].crash = Some((call, when));
                // the last one drops window 1
                for (time, cap) in [(1_000, 4), (1_420, 8), (1_830, 12)] {
                    for node in 0..4 {
                        sim.schedule_at(at(time), Ev::Cert { node, cap });
                    }
                }
                sim.run(at(1_900));
                if sim.nodes[1].crash.is_some() {
                    break;
                }
                sim.run(at(2_800));
                sim.check(&[0, 1, 2, 3], 6);
                let node = &sim.nodes[1];
                assert_eq!((node.incarnation, node.store.agreed_cap), (2, Slot(12)));
                let records = &node.store.windows.windows;
                assert!(records.iter().all(|record| record.window > 1));
                let found = &node.booted_with;
                let mut windows = found.windows.windows.iter();
                let is_stale = windows.any(|record| record.window == 1);
                stale += usize::from(found.agreed_cap == Slot(12) && is_stale);
            }
            assert_eq!(stale > 0, when == CrashAt::BetweenPersists);
        }
    }

    #[test]
    fn a_timer_that_decides_a_window_gives_the_next_input() {
        let progress = ConductorProgress {
            agreed_cap: Slot(8),
            ..genesis()
        };
        let mut conductor = conductor(4, 0, progress, at(0));
        // a view-2 decision that only lacks the vote of this validator
        for step in [Step::Safe, Step::Vote1, Step::Vote2] {
            for from in [1, 2] {
                let message = coda(step, 2, at(3_000));
                conductor.handle_message(at(1), NodeId::dummy(from), Slot(4), message);
            }
        }
        drain(&mut conductor);
        assert_eq!(conductor.first_deadline(1), None);
        let due = conductor.next_due().expect("the timer of view 2");
        conductor.handle_due(due);
        assert_eq!(conductor.first_deadline(1), Some(at(3_000)));
        let input = CadenceWireMsg::Window {
            slot: Slot(8),
            message: coda(Step::Vote1, DUMMY_VIEW, at(3_400)),
        };
        assert!(drain(&mut conductor).iter().any(|output| {
            matches!(output, ConductorOutput::Send(outbound) if outbound.message == input)
        }));
    }

    #[test]
    fn a_restart_with_every_validator_down_resumes_an_agreement() {
        for down_at in (900..1_100).step_by(5) {
            let mut sim = Sim::new(4);
            stalled(&mut sim);
            sim.run(at(down_at));
            for id in 0..4 {
                sim.stop(id);
                sim.nodes[id as usize].live.clear();
                sim.schedule(DOWN, Ev::Restart(id));
            }
            sim.run(at(4_000));
            sim.check(&[0, 1, 2, 3], 6);
        }
    }

    #[test]
    fn a_record_of_the_cap_alone_opens_its_window_once_its_deadline_is_known() {
        let progress = ConductorProgress {
            agreed_cap: Slot(10),
            ..genesis()
        };
        let mut conductor = conductor(4, 0, progress, at(0));
        assert!(drain(&mut conductor).is_empty());
        assert_eq!(conductor.deadline_of(Slot(10)), None);
        for from in [1, 2, 3] {
            let finalized = WindowMessage::Finalized(at(5_000));
            conductor.handle_message(at(1), NodeId::dummy(from), Slot(8), finalized);
        }
        assert_eq!(opened(&drain(&mut conductor)), vec![10, 11]);
        assert_eq!(conductor.deadline_of(Slot(10)), Some(at(5_200)));
    }

    #[test]
    fn recovery_opens_the_halted_windows_only_with_their_agreed_deadline() {
        let record = |window, deadline, halted| WindowPersist {
            window,
            coda: CodaPersist::default(),
            deadline: Some(deadline),
            halted,
        };
        let progress = ConductorProgress {
            agreed_cap: Slot(5),
            halted: [Slot(5), Slot(6)].into_iter().collect(),
            windows: WindowsPersist {
                windows: vec![record(1, at(5_000), true), record(2, at(9_000), false)],
            },
        };
        let mut conductor = conductor(4, 0, progress, at(0));
        let outputs = drain(&mut conductor);
        assert_eq!(opened(&outputs), vec![7]);
        // a halted slot whose record is replayed
        assert_eq!(conductor.deadline_of(Slot(6)), Some(at(5_200)));
        let finalized = |value| WindowMessage::Finalized(value);
        let sent = |slot, value| {
            outputs.iter().any(|output| {
                matches!(output, ConductorOutput::Send(outbound)
                    if outbound.message == CadenceWireMsg::Window { slot, message: finalized(value) })
            })
        };
        assert!(sent(Slot(4), at(5_000)) && sent(Slot(8), at(9_000)));
    }

    #[test]
    fn a_window_is_kept_until_the_cap_passes_the_next_one() {
        let mut sim = Sim::new(1);
        sim.run(at(1_500));
        let windows = |sim: &Sim| -> Vec<u64> {
            let records = sim.nodes[0].store.windows.windows.iter();
            records.map(|record| record.window).collect()
        };
        assert_eq!(windows(&sim), vec![1, 2, 3]);
        sim.cert(0, 11);
        assert_eq!(windows(&sim), vec![1, 2, 3]);
        assert!(
            sim.nodes[0]
                .live
                .iter()
                .any(|(_, slot, _)| *slot == Slot(4))
        );
        sim.cert(0, 12);
        assert_eq!(windows(&sim), vec![2, 3]);
        assert!(
            sim.nodes[0]
                .live
                .iter()
                .all(|(_, slot, _)| *slot != Slot(4))
        );
        assert_eq!(
            sim.nodes[0]
                .conductor
                .as_ref()
                .unwrap()
                .deadline_of(Slot(9)),
            Some(natural(2).checked_add_deltas(INTERVAL, 1).unwrap())
        );
    }

    #[test]
    fn hostile_messages_leave_no_trace() {
        let mut conductor = conductor(4, 0, genesis(), at(0));
        drain(&mut conductor);
        let finalized = WindowMessage::Finalized(NEVER);
        let far = u64::MAX / W * W;
        // window 0 has no agreement; 5 is not the first slot of a window
        for slot in [0, 5, 7, 12, far, u64::MAX - 1, u64::MAX] {
            conductor.handle_message(at(1), NodeId::dummy(1), Slot(slot), finalized.clone());
        }
        // no validator
        conductor.handle_message(at(1), NodeId::dummy(9), Slot(4), finalized);
        assert!(conductor.windows.is_empty());

        for slot in [4, 8] {
            for step in [
                Step::Vote1,
                Step::Proposal,
                Step::Candidate,
                Step::Safe,
                Step::Vote2,
            ] {
                for view in [0, 1, u64::MAX - 1, u64::MAX] {
                    let message = coda(step, view, NEVER);
                    conductor.handle_message(at(1), NodeId::dummy(1), Slot(slot), message);
                }
            }
        }
        assert!(drain(&mut conductor).is_empty());
        assert_eq!(conductor.next_due(), None);
        assert_eq!(conductor.windows.len(), 2);
    }

    #[test]
    fn an_input_waits_for_the_deadline_before_it() {
        let progress = ConductorProgress {
            agreed_cap: Slot(8),
            ..genesis()
        };
        let mut conductor = conductor(4, 0, progress, at(0));
        // window 2 is wholly ahead and window 1 complete, but D_1 is unknown
        assert!(drain(&mut conductor).is_empty());
        for from in [1, 2] {
            let finalized = WindowMessage::Finalized(at(3_000));
            conductor.handle_message(at(1), NodeId::dummy(from), Slot(4), finalized);
        }
        let outputs = drain(&mut conductor);
        let input = CadenceWireMsg::Window {
            slot: Slot(8),
            message: coda(Step::Vote1, DUMMY_VIEW, at(3_400)),
        };
        assert!(outputs.iter().any(|output| {
            matches!(output, ConductorOutput::Send(outbound) if outbound.message == input)
        }));
    }

    #[test]
    fn an_input_past_the_representable_range_is_clamped() {
        let record = WindowPersist {
            window: 1,
            deadline: Some(NEVER),
            halted: true,
            ..WindowPersist::default()
        };
        let progress = ConductorProgress {
            agreed_cap: Slot(6),
            halted: BTreeSet::new(),
            windows: WindowsPersist {
                windows: vec![record],
            },
        };
        let conductor = conductor(1, 0, progress, NEVER);
        assert_eq!(conductor.first_deadline(2), Some(NEVER));
        assert_eq!(conductor.deadline_of(Slot(11)), Some(NEVER));
    }

    #[test]
    fn a_chain_cert_closes_once_and_a_huge_one_opens_nothing() {
        for cap in [Slot(9), Slot(u64::MAX / 2), Slot::MAX, Slot::MAX_CAP] {
            let mut conductor = conductor(4, 0, genesis(), at(0));
            drain(&mut conductor);
            assert!(conductor.handle_chain_cert(at(1), cap));
            let outputs = drain(&mut conductor);
            assert_eq!(outputs, vec![ConductorOutput::CloseSlots { cap }]);
            assert!(!conductor.handle_chain_cert(at(1), cap));
            assert!(!conductor.handle_chain_cert(at(1), Slot(3)));
            assert!(drain(&mut conductor).is_empty());
            for slot in [cap.get(), cap.get() / W * W, u64::MAX] {
                let finalized = WindowMessage::Finalized(NEVER);
                conductor.handle_message(at(2), NodeId::dummy(1), Slot(slot), finalized);
            }
        }
    }

    #[test]
    fn a_completion_out_of_order_does_not_pass_the_sync_boundary() {
        let mut conductor = conductor(1, 0, genesis(), at(0));
        assert_eq!(opened(&drain(&mut conductor)), vec![0, 1, 2, 3]);
        conductor.handle_slot_completed(at(1), Slot(1));
        conductor.handle_slot_completed(at(1), Slot(7));
        assert!(drain(&mut conductor).is_empty());
        conductor.handle_slot_completed(at(1), Slot(0));
        let outputs = drain(&mut conductor);
        assert_eq!(opened(&outputs), vec![4, 5, 6, 7]);
        let closes =
            |output: &ConductorOutput| matches!(output, ConductorOutput::CloseSlots { .. });
        assert!(!outputs.iter().any(closes));
        // a cert below the completed cap still agrees
        assert!(conductor.handle_chain_cert(at(2), Slot(1)));
        assert_eq!(conductor.completion.cap, Slot(2));
    }

    #[test]
    fn a_sender_is_counted_once_by_its_index() {
        let mut conductor = conductor(4, 0, genesis(), at(0));
        drain(&mut conductor);
        for _ in 0..3 {
            let finalized = WindowMessage::Finalized(at(7_000));
            conductor.handle_message(at(1), NodeId::dummy(2), Slot(4), finalized);
        }
        assert_eq!(conductor.first_deadline(1), None);
        let index = conductor.windows[&1].validators.index_of(&NodeId::dummy(2));
        assert_eq!(index, Some(ValidatorIndex::new_unchecked(2)));
    }
}
