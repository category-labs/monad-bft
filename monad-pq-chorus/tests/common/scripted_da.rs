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

//! A runtime wrapper that feeds a node the DA events of a script, and
//! resolves `PullRoot` / `PullHeader` commands after a fixed delay, the way
//! `monad-pq-da` pulls a root from its voters.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    convert::Infallible,
    sync::Arc,
};

use monad_mcp_cadence::{
    spec::ProposalHeader as _,
    stub::{
        CadenceOutput, CadenceRuntime, Inbound, Outbound, Runtime, SlotConsensus, SlotLifecycle,
        types::{ProposalId, SignedProposalHeader},
    },
};
use monad_mcp_common::{Slot, Timestamp, TimestampDelta, stub::NodeId};
use monad_mcp_epoch::stub::election::Election;
use monad_pq_chorus::{
    PqHalt, PqLocalOut, PqSlotMessage,
    da::{ChorusDAEvent, PqDACommand, ProposalDAEvent},
    types::lane,
};

use super::{Conductor, LogHandle, Params, Plan, Wire, repeater::Repeater};

type Pending = BTreeMap<(Timestamp, u64), (Slot, ChorusDAEvent)>;

/// Every proposal any node may learn of, and whether it encodes validly.
pub struct Registry {
    proposals: HashMap<ProposalId, (SignedProposalHeader, bool)>,
    // no voter serves their chunks: a pull yields the header, never a resolution
    withheld: Vec<ProposalId>,
}

impl Registry {
    pub fn build(
        params: &Params,
        plan: &Plan,
        schedule: &dyn Election,
        withheld: Vec<ProposalId>,
    ) -> Self {
        let mut proposals = HashMap::new();
        for slot in (0..params.slots).map(Slot) {
            for j in occupied(schedule, slot) {
                for node in (0..params.n).map(NodeId::dummy) {
                    for lane in plan(node, slot, j) {
                        proposals.insert(lane.header.pid(), (lane.header, lane.valid));
                    }
                }
            }
        }
        Self {
            proposals,
            withheld,
        }
    }
}

fn occupied(schedule: &dyn Election, slot: Slot) -> Vec<usize> {
    schedule
        .proposers_at(slot)
        .map(|set| {
            set.iter()
                .filter(|(_, proposer)| proposer.is_some())
                .map(|(j, _)| usize::from(j))
                .collect()
        })
        .unwrap_or_default()
}

pub struct ScriptedDa<S: SlotConsensus> {
    inner: CadenceRuntime<S, Conductor>,
    pending: Pending,
    seq: u64,
    commands: Vec<(Slot, PqDACommand)>,
    registry: Arc<Registry>,
    pull_delay: TimestampDelta,
    now: Timestamp,
    log: LogHandle,
    repeater: Repeater,
    outbox: VecDeque<Outbound<Wire>>,
}

/// The scripted events of `node`, at absolute times.
pub fn script(
    node: NodeId,
    params: &Params,
    plan: &Plan,
    schedule: &dyn Election,
) -> Vec<(Timestamp, Slot, ChorusDAEvent)> {
    let mut events = Vec::new();
    let at = |slot: u64, offset: i64| {
        let ms = params.deadline(slot).as_nanos() as i64 / 1_000_000 + offset;
        Timestamp::from_millis(ms.max(0) as u64)
    };
    for slot in 0..params.slots {
        for j in occupied(schedule, Slot(slot)) {
            let lane_j = lane(j).expect("an occupied lane");
            for lane in plan(node, Slot(slot), j) {
                let pid = lane.header.pid();
                let mut push = |offset, event| {
                    let event = ChorusDAEvent { j: lane_j, event };
                    events.push((at(slot, offset), Slot(slot), event))
                };
                if let Some(offset) = lane.fulfilled_at {
                    push(offset, ProposalDAEvent::HeaderSeen(lane.header.clone()));
                    push(offset, ProposalDAEvent::ProposerObligationFulfilled(pid));
                }
                if let Some(offset) = lane.decoded_at {
                    push(offset, ProposalDAEvent::HeaderSeen(lane.header.clone()));
                    push(offset, resolution(pid, lane.valid));
                }
            }
        }
    }
    events
}

impl<S> ScriptedDa<S>
where
    S: SlotConsensus<
            Message = PqSlotMessage,
            LocalIn = ChorusDAEvent,
            LocalOut = PqLocalOut,
            FinalizationData = PqHalt,
        >,
{
    pub fn new(
        inner: CadenceRuntime<S, Conductor>,
        log: LogHandle,
        repeater: Repeater,
        events: Vec<(Timestamp, Slot, ChorusDAEvent)>,
        registry: Arc<Registry>,
        params: &Params,
    ) -> Self {
        let mut this = Self {
            inner,
            pending: BTreeMap::new(),
            seq: 0,
            commands: Vec::new(),
            registry,
            pull_delay: TimestampDelta::from_millis(params.pull_delay),
            now: Timestamp::GENESIS,
            log,
            repeater,
            outbox: VecDeque::new(),
        };
        for (at, slot, event) in events {
            this.push(at, slot, event);
        }
        // what the runtime output while starting up
        this.drain_outputs();
        this
    }

    fn push(&mut self, at: Timestamp, slot: Slot, event: ChorusDAEvent) {
        self.seq += 1;
        self.pending.insert((at, self.seq), (slot, event));
    }

    // the runtime's local outputs: DA commands are served, the rest observed
    fn drain_outputs(&mut self) {
        let now = self.now;
        while let Some(output) = self.inner.poll_output() {
            match output {
                CadenceOutput::Local(slot, PqLocalOut::DA(command)) => {
                    self.commands.push((slot, command));
                }
                CadenceOutput::Local(slot, PqLocalOut::Event(event)) => {
                    self.log.event(now, slot, &event);
                }
                CadenceOutput::Finalized(slot, halt) => {
                    self.log.halt(now, slot, &halt);
                    self.repeater.record(slot, &halt);
                }
                CadenceOutput::Lifecycle(SlotLifecycle::CapAdvance { cap }) => {
                    self.log.cap(now, cap);
                    self.repeater.cap_advance(cap);
                }
                CadenceOutput::Lifecycle(_) | CadenceOutput::CommitOptimistic(_) => {}
            }
        }
        self.serve_commands();
    }

    // pulls resolve after the pull delay from the voters' chunks
    fn serve_commands(&mut self) {
        let commands = std::mem::take(&mut self.commands);
        let at = self.now + self.pull_delay;
        for (slot, command) in commands {
            let pids: Vec<(usize, ProposalId, bool)> = match command {
                PqDACommand::PullRoot { j, pid, .. } => vec![(j, pid, true)],
                PqDACommand::PullHeader { j, missing } => missing
                    .into_iter()
                    .map(|(pid, _)| (j, pid, false))
                    .collect(),
                _ => continue,
            };
            for (j, pid, decode) in pids {
                let Some((header, valid)) = self.registry.proposals.get(&pid).cloned() else {
                    continue;
                };
                let j = lane(j).expect("a pulled root has a lane");
                self.push(
                    at,
                    slot,
                    ChorusDAEvent {
                        j,
                        event: ProposalDAEvent::HeaderSeen(header),
                    },
                );
                if decode && !self.registry.withheld.contains(&pid) {
                    self.push(
                        at,
                        slot,
                        ChorusDAEvent {
                            j,
                            event: resolution(pid, valid),
                        },
                    );
                }
            }
        }
    }

    fn deliver_due(&mut self, now: Timestamp) {
        while let Some(entry) = self.pending.first_entry() {
            if entry.key().0 > now {
                break;
            }
            let (slot, event) = entry.remove();
            self.inner.handle_input(now, (slot, event));
            self.drain_outputs();
        }
    }
}

fn resolution(pid: ProposalId, valid: bool) -> ProposalDAEvent {
    match valid {
        true => ProposalDAEvent::Decoded(pid),
        false => ProposalDAEvent::DecodingFailed(pid),
    }
}

impl<S> Runtime for ScriptedDa<S>
where
    S: SlotConsensus<
            Message = PqSlotMessage,
            LocalIn = ChorusDAEvent,
            LocalOut = PqLocalOut,
            FinalizationData = PqHalt,
        >,
{
    type Message = Wire;
    type LocalIn = Infallible;
    type LocalOut = Infallible;

    fn receive(&mut self, now: Timestamp, inbound: Inbound<Wire>) {
        self.now = now;
        self.inner.receive(now, inbound);
        self.drain_outputs();
    }

    fn poll_msg(&mut self) -> Option<Outbound<Wire>> {
        self.inner.poll_msg().or_else(|| self.outbox.pop_front())
    }

    fn handle_input(&mut self, _now: Timestamp, input: Infallible) {
        match input {}
    }

    fn poll_output(&mut self) -> Option<Infallible> {
        None
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.now = now;
        self.deliver_due(now);
        self.inner.handle_due(now);
        self.drain_outputs();
        self.outbox.extend(self.repeater.tick(now));
    }

    fn next_due(&self) -> Option<Timestamp> {
        let da = self.pending.keys().next().map(|(at, _)| *at);
        [self.inner.next_due(), da, self.repeater.next_due()]
            .into_iter()
            .flatten()
            .min()
    }
}
