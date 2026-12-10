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

//! A deterministic harness of N Cadence components, a fake DA and a
//! network with a repeater, and the scenarios run on it.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};

use monad_mcp_cadence::{
    spec::ProposalHeader as _,
    stub::env::{
        D33, EncodingScheme, MerkleHash, MerkleRoot, ProposalHeader, SignedProposalHeader,
    },
};
use monad_mcp_common::{
    SlotScoped,
    spec::{ProposalKeyPair as _, ValidatorData as _},
    stub::{NodeCredential, ProposalKeyPair, ValidatorData},
};
use monad_mcp_epoch::stub::election::FixedProposerSchedule;
use monad_pq_api::{
    ChorusDACommand, ChorusDAEvent, CommitPath, Component, Entry, EpochHandle, Inbound, Lane,
    Lanes, Metablock, NodeId, ProposalDAEvent, ProposalId, Recipients, RepeatUntil, Slot,
    SlotLifecycle, Timestamp, TimestampDelta, ValidatorSet,
    cadence::{CadenceInput, CadenceOutput},
    chain_sync::{ChainCert, ChainHash, ChainVote},
    persist::PersistStore,
};

use super::{
    Cadence, CadenceConfig, CadenceWireMsg,
    conductor::ConductorConfig,
    persist::{PersistKey, PersistValue},
};

const DELTA: TimestampDelta = TimestampDelta::from_millis(50);
const LATENCY: TimestampDelta = TimestampDelta::from_millis(10);
const INTERVAL: TimestampDelta = TimestampDelta::from_millis(100);
const GENESIS: Timestamp = Timestamp::from_millis(200);
const REPEAT: TimestampDelta = TimestampDelta::from_millis(60);

fn deadline(slot: u64) -> Timestamp {
    GENESIS.checked_add_deltas(INTERVAL, slot).unwrap()
}

fn at(millis: u64) -> Timestamp {
    Timestamp::from_millis(millis)
}

fn header(slot: u64, lane: u8, variant: u8) -> SignedProposalHeader {
    let scheme = EncodingScheme::D33(D33 {
        slot: Slot(slot),
        lane: Lane::new_unchecked(lane),
        depth: 1,
        msg_len: 100 + u32::from(variant),
        unix_ts: 0,
    });
    let root = MerkleRoot(MerkleHash([
        slot as u8, lane, variant, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 7,
    ]));
    let proposer = NodeId::dummy(u64::from(lane));
    SignedProposalHeader {
        header: ProposalHeader { root, scheme },
        sig: ProposalKeyPair::dummy(proposer).sign(&[]),
    }
}

// one root a proposer disseminated, to the validators in `reach` before
// the deadline
#[derive(Clone)]
struct Root {
    header: SignedProposalHeader,
    reach: Vec<u64>,
    valid: bool,
}

#[derive(Clone)]
enum Ev {
    Deliver {
        to: u64,
        from: u64,
        message: CadenceWireMsg,
    },
    Da {
        to: u64,
        slot: Slot,
        event: ChorusDAEvent,
    },
    Repeat,
    Crash(u64),
    Restart(u64),
    ChainCert {
        to: u64,
        cap: Slot,
    },
}

// what the harness saw of a node, across its restarts
#[derive(Default)]
struct Trace {
    commits: Vec<(Timestamp, Slot, Metablock, CommitPath)>,
    speculative: Vec<(Timestamp, Slot, Metablock)>,
    lifecycle: Vec<(Timestamp, SlotLifecycle)>,
    sent: Vec<(Timestamp, CadenceWireMsg)>,
    da: Vec<(Slot, ChorusDACommand)>,
    // Finalized deliveries per slot, by sender
    finalized_from: BTreeMap<Slot, BTreeSet<u64>>,
    // finalized_from size at the node's Completed
    finalized_at_completion: BTreeMap<Slot, usize>,
}

struct Node {
    cadence: Option<Cadence>,
    store: PersistStore<PersistKey, PersistValue>,
    // messages repeated until CapAgreed
    live: Vec<(Slot, Recipients, CadenceWireMsg)>,
    trace: Trace,
}

type DropRule = Box<dyn Fn(u64, u64, &CadenceWireMsg) -> bool>;

struct Sim {
    n: u64,
    num_lanes: u8,
    now: Timestamp,
    seq: u64,
    queue: BTreeMap<(Timestamp, u64), Ev>,
    nodes: Vec<Node>,
    epoch: EpochHandle,
    // per (slot, lane) the disseminated roots; absent: everyone, valid
    plans: BTreeMap<(u64, u8), Vec<Root>>,
    released: BTreeMap<u64, BTreeSet<u64>>,
    // (slot, lane, pid) DA resolved, with its validity
    resolved: Vec<(u64, u8, ProposalId, bool)>,
    // roots whose holders never relay (a Byzantine positive claim)
    unrelayed: Vec<ProposalId>,
    drop: DropRule,
}

impl Sim {
    fn new(n: u64, num_lanes: u8) -> Self {
        let proposers = (0..u64::from(num_lanes)).map(NodeId::dummy).collect();
        let epoch = EpochHandle::new(
            ValidatorData::dummy(n),
            FixedProposerSchedule::new(proposers),
        );
        let mut sim = Self {
            n,
            num_lanes,
            now: Timestamp::GENESIS,
            seq: 0,
            queue: BTreeMap::new(),
            nodes: Vec::new(),
            epoch,
            plans: BTreeMap::new(),
            released: BTreeMap::new(),
            resolved: Vec::new(),
            unrelayed: Vec::new(),
            drop: Box::new(|_, _, _| false),
        };
        for id in 0..n {
            sim.nodes.push(Node {
                cadence: Some(sim.cadence(id)),
                store: PersistStore::default(),
                live: Vec::new(),
                trace: Trace::default(),
            });
        }
        sim.schedule(REPEAT, Ev::Repeat);
        sim
    }

    fn f(&self) -> usize {
        ((self.n - 1) / 3) as usize
    }

    fn quorum(&self) -> usize {
        self.n as usize - self.f()
    }

    fn cadence(&self, id: u64) -> Cadence {
        let nz = |value| NonZeroU64::new(value).unwrap();
        let config = CadenceConfig {
            credential: NodeCredential::dummy(id),
            delta: DELTA,
            conductor: ConductorConfig::new(nz(4), nz(2), INTERVAL, GENESIS).unwrap(),
        };
        Cadence::new(config, self.epoch.clone())
    }

    fn plan(&mut self, slot: u64, lane: u8, roots: Vec<Root>) {
        self.plans.insert((slot, lane), roots);
    }

    fn roots(&self, slot: u64, lane: u8) -> Vec<Root> {
        self.plans.get(&(slot, lane)).cloned().unwrap_or_else(|| {
            vec![Root {
                header: header(slot, lane, 0),
                reach: (0..self.n).collect(),
                valid: true,
            }]
        })
    }

    fn schedule(&mut self, delay: TimestampDelta, ev: Ev) {
        self.schedule_at(self.now + delay, ev);
    }

    fn schedule_at(&mut self, time: Timestamp, ev: Ev) {
        self.seq += 1;
        self.queue.insert((time.max(self.now), self.seq), ev);
    }

    fn start(&mut self) {
        for id in 0..self.n {
            self.with_node(id, |cadence| cadence.recovered(at(0)));
        }
    }

    fn run_until(&mut self, end: Timestamp) {
        loop {
            let next_ev = self.queue.keys().next().map(|(time, _)| *time);
            let next_due = self
                .nodes
                .iter()
                .filter_map(|node| node.cadence.as_ref()?.next_due())
                .min();
            let next = match (next_ev, next_due) {
                (Some(a), Some(b)) => a.min(b),
                (a, b) => a.or(b).expect("something to do"),
            };
            if next > end {
                self.now = end;
                return;
            }
            self.now = next;
            if next_due == Some(next) {
                for id in 0..self.n {
                    let due = self.nodes[id as usize]
                        .cadence
                        .as_ref()
                        .and_then(Component::next_due);
                    if due.is_some_and(|due| due <= next) {
                        self.with_node(id, |cadence| cadence.handle_due(next));
                    }
                }
                continue;
            }
            let (_, ev) = self.queue.pop_first().expect("an event");
            self.handle_ev(ev);
        }
    }

    fn handle_ev(&mut self, ev: Ev) {
        let now = self.now;
        match ev {
            Ev::Deliver { to, from, message } => {
                if self.nodes[to as usize].cadence.is_none() {
                    return;
                }
                if let CadenceWireMsg::Finalized { slot, .. } = &message {
                    let trace = &mut self.nodes[to as usize].trace;
                    trace.finalized_from.entry(*slot).or_default().insert(from);
                }
                let inbound = Inbound {
                    sender: NodeId::dummy(from),
                    message,
                };
                self.with_node(to, |cadence| {
                    cadence.handle(now, CadenceInput::Message(inbound))
                });
            }
            Ev::Da { to, slot, event } => {
                self.with_node(to, |cadence| {
                    cadence.handle(now, CadenceInput::DAEvent(slot, event))
                });
            }
            Ev::Repeat => {
                for from in 0..self.n {
                    if self.nodes[from as usize].cadence.is_none() {
                        continue;
                    }
                    let live = self.nodes[from as usize].live.clone();
                    for (_, to, message) in live {
                        self.send(from, &to, message);
                    }
                }
                self.schedule(REPEAT, Ev::Repeat);
            }
            Ev::Crash(id) => {
                let node = &mut self.nodes[id as usize];
                node.cadence = None;
                // the network's repeats die with the process
                node.live.clear();
            }
            Ev::Restart(id) => {
                let mut cadence = self.cadence(id);
                for (key, value) in self.nodes[id as usize].store.entries() {
                    cadence.recover(*key, value.clone());
                }
                self.nodes[id as usize].cadence = Some(cadence);
                self.with_node(id, |cadence| cadence.recovered(now));
            }
            Ev::ChainCert { to, cap } => {
                let cert = ChainCert {
                    vote: ChainVote {
                        cap,
                        chain_hash: ChainHash::default(),
                    },
                    signers: ValidatorSet::full(self.n as usize),
                };
                self.with_node(to, |cadence| {
                    cadence.handle(now, CadenceInput::ChainCert(cert))
                });
            }
        }
    }

    // one call into a node, then its persists (the "fsync"), then its outputs
    fn with_node(&mut self, id: u64, call: impl FnOnce(&mut Cadence)) {
        let node = &mut self.nodes[id as usize];
        let Some(cadence) = node.cadence.as_mut() else {
            return;
        };
        call(cadence);
        // the gate: nothing is released before the persists are drained
        let early = cadence.poll();
        let persists = cadence.poll_persists();
        if let Some(output) = &early {
            assert!(
                persists.is_empty(),
                "an output released before its persists: {}",
                describe(output)
            );
        }
        for command in persists {
            node.store.apply(command);
        }
        let mut outputs: Vec<_> = early.into_iter().collect();
        while let Some(output) = cadence.poll() {
            outputs.push(output);
        }
        for output in outputs {
            self.handle_output(id, output);
        }
    }

    fn handle_output(&mut self, id: u64, output: CadenceOutput<CadenceWireMsg>) {
        let now = self.now;
        match output {
            CadenceOutput::Message(outbound) => {
                let node = &mut self.nodes[id as usize];
                node.trace.sent.push((now, outbound.message.clone()));
                if let Some(RepeatUntil::CapAdvanced(slot)) = outbound.qos.repeat_until {
                    node.live
                        .push((slot, outbound.to.clone(), outbound.message.clone()));
                }
                self.send(id, &outbound.to, outbound.message);
            }
            CadenceOutput::Lifecycle(event) => {
                let trace = &mut self.nodes[id as usize].trace;
                trace.lifecycle.push((now, event));
                match event {
                    SlotLifecycle::Opened { slot, deadline } => self.da_opened(id, slot, deadline),
                    SlotLifecycle::Completed { slot } => {
                        let count = trace.finalized_from.get(&slot).map_or(0, BTreeSet::len);
                        trace.finalized_at_completion.insert(slot, count);
                    }
                    SlotLifecycle::CapAgreed { cap } => {
                        self.nodes[id as usize]
                            .live
                            .retain(|(slot, _, _)| *slot >= cap);
                    }
                    SlotLifecycle::ExecAgreed { .. } => {}
                }
            }
            CadenceOutput::DACommand(slot, command) => {
                if command == ChorusDACommand::ReleaseChunks {
                    self.da_release(id, slot);
                }
                self.nodes[id as usize].trace.da.push((slot, command));
            }
            CadenceOutput::SpeculativeCommit(slot, metablock) => {
                self.nodes[id as usize]
                    .trace
                    .speculative
                    .push((now, slot, metablock));
            }
            CadenceOutput::Commit(slot, metablock, path) => {
                self.nodes[id as usize]
                    .trace
                    .commits
                    .push((now, slot, metablock, path));
            }
        }
    }

    fn send(&mut self, from: u64, to: &Recipients, message: CadenceWireMsg) {
        let Recipients::Validators(_, validators) = to else {
            panic!("slot messages go to validators");
        };
        for index in validators.iter() {
            let to = self.epoch.validators_at(message.slot()).unwrap();
            let to = u64::from(*to.node_id(index));
            if (self.drop)(from, to, &message) {
                continue;
            }
            let ev = Ev::Deliver {
                to,
                from,
                message: message.clone(),
            };
            self.schedule(LATENCY, ev);
        }
    }

    // a proposer's header and our own chunks arrive Δ/2 before the deadline;
    // deviation(F-da-replay): a restarted node's DA reports again what it
    // resolved, on the slot's Opened
    fn da_opened(&mut self, id: u64, slot: Slot, deadline: Timestamp) {
        let when = deadline.saturating_sub_delta(TimestampDelta::from_millis(25));
        for lane in 0..self.num_lanes {
            for root in self.roots(slot.get(), lane) {
                if !root.reach.contains(&id) {
                    continue;
                }
                let pid = root.header.pid();
                let j = Lane::new_unchecked(lane);
                for event in [
                    ProposalDAEvent::HeaderSeen(root.header.clone()),
                    ProposalDAEvent::ProposerObligationFulfilled(pid),
                ] {
                    let event = ChorusDAEvent { j, event };
                    self.schedule_at(
                        when,
                        Ev::Da {
                            to: id,
                            slot,
                            event,
                        },
                    );
                }
            }
        }
        let resolved: Vec<_> = self
            .resolved
            .iter()
            .filter(|(s, ..)| *s == slot.get())
            .copied()
            .collect();
        for (s, lane, pid, valid) in resolved {
            self.da_resolve_to(id, s, lane, pid, valid);
        }
    }

    // relays: a root decodes everywhere once f+1 of its holders released
    fn da_release(&mut self, id: u64, slot: Slot) {
        let released = self.released.entry(slot.get()).or_default();
        released.insert(id);
        let released = released.clone();
        for lane in 0..self.num_lanes {
            for root in self.roots(slot.get(), lane) {
                let pid = root.header.pid();
                let holders = root.reach.iter().filter(|r| released.contains(r)).count();
                if holders < self.f() + 1
                    || self.unrelayed.contains(&pid)
                    || self
                        .resolved
                        .iter()
                        .any(|(s, l, p, _)| *s == slot.get() && *l == lane && *p == pid)
                {
                    continue;
                }
                self.resolved.push((slot.get(), lane, pid, root.valid));
                for to in 0..self.n {
                    self.da_resolve_to(to, slot.get(), lane, pid, root.valid);
                }
            }
        }
    }

    fn da_resolve_to(&mut self, to: u64, slot: u64, lane: u8, pid: ProposalId, valid: bool) {
        let header = self
            .roots(slot, lane)
            .into_iter()
            .find(|root| root.header.pid() == pid)
            .expect("a planned root")
            .header;
        let j = Lane::new_unchecked(lane);
        let outcome = if valid {
            ProposalDAEvent::Decoded(pid)
        } else {
            ProposalDAEvent::DecodingFailed(pid)
        };
        for event in [ProposalDAEvent::HeaderSeen(header), outcome] {
            let event = ChorusDAEvent { j, event };
            let slot = Slot(slot);
            self.schedule(LATENCY, Ev::Da { to, slot, event });
        }
    }

    // a raw delivery under `from`, past the drop rule: a Byzantine sender
    fn inject_at(&mut self, time: Timestamp, from: u64, to: &[u64], message: CadenceWireMsg) {
        for to in to {
            let message = message.clone();
            self.schedule_at(
                time,
                Ev::Deliver {
                    to: *to,
                    from,
                    message,
                },
            );
        }
    }

    fn trace(&self, id: u64) -> &Trace {
        &self.nodes[id as usize].trace
    }

    fn commit(&self, id: u64, slot: u64) -> Option<&(Timestamp, Slot, Metablock, CommitPath)> {
        let mut commits = self.trace(id).commits.iter().filter(|c| c.1 == Slot(slot));
        let first = commits.next();
        // replays after a restart repeat the same commit
        for other in commits {
            assert_eq!((&other.2, other.3), (&first.unwrap().2, first.unwrap().3));
        }
        first
    }

    fn full_metablock(&self, slot: u64) -> Metablock {
        Lanes::new(self.num_lanes as usize, |lane: Lane| {
            Entry::Included(header(slot, usize::from(lane) as u8, 0).pid())
        })
    }

    // per node and slot: Commit before Completed, Completed only after a
    // quorum of Finalized, and every node commits the same metablock
    fn check_invariants(&self) {
        let mut decided: BTreeMap<Slot, Metablock> = BTreeMap::new();
        for id in 0..self.n {
            let trace = self.trace(id);
            let mut firsts: BTreeSet<Slot> = BTreeSet::new();
            // the first commit of each slot; later ones are replays
            let first_commits = trace.commits.iter().filter(|c| firsts.insert(c.1));
            for (time, slot, metablock, _) in first_commits {
                let agreed = decided.entry(*slot).or_insert_with(|| metablock.clone());
                assert_eq!(agreed, metablock, "disagreement at {slot:?}");
                let completed = trace
                    .lifecycle
                    .iter()
                    .find(|(_, event)| *event == SlotLifecycle::Completed { slot: *slot });
                if let Some((done, _)) = completed {
                    assert!(
                        time <= done,
                        "node {id}: Completed before Commit at {slot:?}"
                    );
                }
            }
            for (_, event) in &trace.lifecycle {
                if let SlotLifecycle::Completed { slot } = event {
                    assert!(
                        trace.commits.iter().any(|c| c.1 == *slot),
                        "node {id}: Completed without Commit at {slot:?}"
                    );
                    // own Finalized counts and is not a delivery when it
                    // completes from the others'
                    let seen = trace.finalized_at_completion[slot];
                    assert!(
                        seen + 1 >= self.quorum(),
                        "node {id}: Completed {slot:?} after {seen} Finalized"
                    );
                }
            }
        }
    }
}

fn describe(output: &CadenceOutput<CadenceWireMsg>) -> String {
    match output {
        CadenceOutput::Message(outbound) => format!("Message({:?})", outbound.message),
        CadenceOutput::Lifecycle(event) => format!("Lifecycle({event:?})"),
        CadenceOutput::DACommand(slot, command) => format!("DACommand({slot:?}, {command:?})"),
        CadenceOutput::SpeculativeCommit(slot, _) => format!("SpeculativeCommit({slot:?})"),
        CadenceOutput::Commit(slot, _, path) => format!("Commit({slot:?}, {path:?})"),
    }
}

fn sent_votes(trace: &Trace, slot: u64) -> (Vec<CadenceWireMsg>, Vec<CadenceWireMsg>) {
    let of_slot = |message: &&CadenceWireMsg| message.slot() == Slot(slot);
    let votes = trace
        .sent
        .iter()
        .map(|(_, message)| message)
        .filter(of_slot)
        .filter(|message| matches!(message, CadenceWireMsg::Vote { .. }))
        .cloned()
        .collect();
    let path_votes = trace
        .sent
        .iter()
        .map(|(_, message)| message)
        .filter(of_slot)
        .filter(|message| matches!(message, CadenceWireMsg::PathVote { .. }))
        .cloned()
        .collect();
    (votes, path_votes)
}

fn distinct(messages: &[CadenceWireMsg]) -> usize {
    let mut seen: Vec<&CadenceWireMsg> = Vec::new();
    for message in messages {
        if !seen.contains(&message) {
            seen.push(message);
        }
    }
    seen.len()
}

#[test]
fn fast_path_commits_every_lane_after_speculating() {
    let mut sim = Sim::new(4, 3);
    sim.start();
    sim.run_until(deadline(6));
    sim.check_invariants();
    for id in 0..4 {
        for slot in 0..4 {
            let (time, _, metablock, path) = sim.commit(id, slot).expect("committed").clone();
            assert_eq!(path, CommitPath::Fast, "node {id} slot {slot}");
            assert_eq!(metablock, sim.full_metablock(slot));
            let (spec_time, _, speculated) = sim
                .trace(id)
                .speculative
                .iter()
                .find(|s| s.1 == Slot(slot))
                .expect("speculated")
                .clone();
            assert!(spec_time <= time);
            assert_eq!(speculated, metablock);
            let completed = SlotLifecycle::Completed { slot: Slot(slot) };
            assert!(sim.trace(id).lifecycle.iter().any(|(_, e)| *e == completed));
        }
        // early voting: every lane reached, so the vote precedes the deadline
        let (votes, _) = sent_votes(sim.trace(id), 0);
        let first = sim
            .trace(id)
            .sent
            .iter()
            .find(|(_, m)| m == &votes[0])
            .unwrap()
            .0;
        assert!(first < deadline(0));
        let commands = &sim.trace(id).da;
        let pins = commands
            .iter()
            .filter(|(s, c)| *s == Slot(0) && matches!(c, ChorusDACommand::PinFinal { .. }))
            .count();
        assert_eq!(pins, 3);
    }
}

#[test]
fn a_lane_reaching_f_plus_one_is_included_through_coda() {
    let mut sim = Sim::new(4, 3);
    sim.plan(
        0,
        1,
        vec![Root {
            header: header(0, 1, 0),
            reach: vec![0, 1],
            valid: true,
        }],
    );
    sim.start();
    sim.run_until(deadline(5));
    sim.check_invariants();
    let mut coda = 0;
    for id in 0..4 {
        let (_, _, metablock, path) = sim.commit(id, 0).expect("committed").clone();
        assert_eq!(metablock, sim.full_metablock(0), "node {id}");
        assert!(matches!(path, CommitPath::Coda | CommitPath::HaltingGadget));
        coda += usize::from(path == CommitPath::Coda);
        // a fallback entry for lane 1 in the path vote
        let (_, path_votes) = sent_votes(sim.trace(id), 0);
        let CadenceWireMsg::PathVote { entries, .. } = &path_votes[0] else {
            unreachable!()
        };
        assert!(!entries[Lane::new_unchecked(1)].is_fast());
        assert!(sim.trace(id).speculative.iter().all(|s| s.1 != Slot(0)));
    }
    assert!(coda >= 1);
    // the next slots are fast again
    assert_eq!(sim.commit(0, 1).unwrap().3, CommitPath::Fast);
}

#[test]
fn an_undecodable_f_plus_one_root_falls_back_to_bottom_after_the_bound() {
    let mut sim = Sim::new(4, 2);
    let root = header(0, 1, 0);
    sim.unrelayed.push(root.pid());
    sim.plan(
        0,
        1,
        vec![Root {
            header: root.clone(),
            reach: vec![0, 1],
            valid: true,
        }],
    );
    sim.start();
    sim.run_until(deadline(5));
    sim.check_invariants();
    let bound = deadline(0) + DELTA * 2;
    for id in 0..4 {
        let (_, _, metablock, path) = sim.commit(id, 0).expect("committed");
        assert_ne!(*path, CommitPath::Fast);
        assert_eq!(metablock[Lane::new_unchecked(1)], Entry::Excluded);
        assert_eq!(
            metablock[Lane::new_unchecked(0)],
            Entry::Included(header(0, 0, 0).pid())
        );
        let (time, message) = sim
            .trace(id)
            .sent
            .iter()
            .find(|(_, m)| matches!(m, CadenceWireMsg::PathVote { slot: Slot(0), .. }))
            .expect("path vote");
        assert!(*time >= bound, "node {id} did not wait for DA");
        let CadenceWireMsg::PathVote { entries, .. } = message else {
            unreachable!()
        };
        assert_eq!(
            entries[Lane::new_unchecked(1)],
            crate::PathEntry::Fallback(Entry::Excluded)
        );
    }
    // validators that never saw the header ask DA to pull it
    for id in [2, 3] {
        let pulled = sim.trace(id).da.iter().any(|(slot, command)| {
            *slot == Slot(0)
                && matches!(command, ChorusDACommand::PullHeader { missing, .. } if missing[0].0 == root.pid())
        });
        assert!(pulled, "node {id}");
    }
}

#[test]
fn an_equivocating_proposer_does_not_split_the_validators() {
    let mut sim = Sim::new(4, 2);
    sim.plan(
        0,
        0,
        vec![
            Root {
                header: header(0, 0, 1),
                reach: vec![0, 1],
                valid: true,
            },
            Root {
                header: header(0, 0, 2),
                reach: vec![2, 3],
                valid: true,
            },
        ],
    );
    sim.start();
    sim.run_until(deadline(5));
    sim.check_invariants();
    let reference = sim.commit(0, 0).expect("committed").2.clone();
    // both roots decode with f+1 votes each: the tie goes to the lower pid,
    // every validator adopts it, and Coda's strong unanimity keeps it
    let (a, b) = (header(0, 0, 1).pid(), header(0, 0, 2).pid());
    let lower = if a.as_bytes() < b.as_bytes() { a } else { b };
    assert_eq!(reference[Lane::new_unchecked(0)], Entry::Included(lower));
    for id in 0..4 {
        let (_, _, metablock, path) = sim.commit(id, 0).expect("committed");
        assert_eq!(*metablock, reference);
        assert_ne!(*path, CommitPath::Fast);
    }
}

#[test]
fn an_invalid_encoding_is_excluded() {
    let mut sim = Sim::new(4, 2);
    sim.plan(
        0,
        1,
        vec![Root {
            header: header(0, 1, 0),
            reach: (0..4).collect(),
            valid: false,
        }],
    );
    sim.start();
    sim.run_until(deadline(4));
    sim.check_invariants();
    for id in 0..4 {
        let (_, _, metablock, path) = sim.commit(id, 0).expect("committed");
        assert_eq!(*path, CommitPath::Fast);
        assert_eq!(metablock[Lane::new_unchecked(1)], Entry::Excluded);
        assert_eq!(
            metablock[Lane::new_unchecked(0)],
            Entry::Included(header(0, 0, 0).pid())
        );
    }
}

#[test]
fn a_node_missing_the_votes_finalizes_through_the_halting_gadget() {
    let mut sim = Sim::new(4, 2);
    // node 3 hears no Vote, PathVote or Coda message of slot 0
    sim.drop = Box::new(|_, to, message| {
        to == 3 && message.slot() == Slot(0) && !matches!(message, CadenceWireMsg::Finalized { .. })
    });
    sim.start();
    sim.run_until(deadline(4));
    sim.check_invariants();
    let (_, _, metablock, path) = sim.commit(3, 0).expect("committed");
    assert_eq!(*path, CommitPath::HaltingGadget);
    assert_eq!(*metablock, sim.full_metablock(0));
    assert!(sim.trace(3).finalized_at_completion[&Slot(0)] >= sim.quorum() - 1);
    for id in 0..3 {
        assert_eq!(sim.commit(id, 0).unwrap().3, CommitPath::Fast);
    }
}

#[test]
fn completion_waits_for_a_quorum_of_finalized() {
    let mut sim = Sim::new(4, 2);
    // node 0 receives Finalized of slot 0 only from node 1
    sim.drop = Box::new(|from, to, message| {
        to == 0 && from >= 2 && matches!(message, CadenceWireMsg::Finalized { slot: Slot(0), .. })
    });
    sim.start();
    sim.run_until(deadline(3));
    sim.check_invariants();
    assert!(sim.commit(0, 0).is_some());
    let completed = SlotLifecycle::Completed { slot: Slot(0) };
    assert!(!sim.trace(0).lifecycle.iter().any(|(_, e)| *e == completed));
    for id in 1..4 {
        assert!(sim.trace(id).lifecycle.iter().any(|(_, e)| *e == completed));
    }
}

#[test]
fn a_crash_between_vote_and_path_vote_sends_no_second_vote() {
    let mut sim = Sim::new(4, 2);
    // node 2 is silent, so the quorum needs node 3 after its restart
    sim.drop = Box::new(|from, _, _| from == 2);
    let d = deadline(0);
    // node 3 votes early at D - 25ms; the others' votes would land at D - 15ms
    let crash = d.saturating_sub_delta(TimestampDelta::from_millis(20));
    sim.schedule_at(crash, Ev::Crash(3));
    sim.schedule_at(d + TimestampDelta::from_millis(20), Ev::Restart(3));
    sim.start();
    sim.run_until(deadline(5));
    sim.check_invariants();

    let trace = sim.trace(3);
    let before_crash = |m: &CadenceWireMsg| matches!(m, CadenceWireMsg::Vote { slot: Slot(0), .. });
    assert!(
        trace
            .sent
            .iter()
            .any(|(t, m)| *t < crash && before_crash(m))
    );
    assert!(
        !trace
            .sent
            .iter()
            .any(|(t, m)| *t < crash && matches!(m, CadenceWireMsg::PathVote { slot: Slot(0), .. })),
        "the crash falls between the vote and the path vote"
    );
    let (votes, path_votes) = sent_votes(trace, 0);
    assert!(
        votes.len() >= 2,
        "the vote is re-initiated after the restart"
    );
    assert_eq!(distinct(&votes), 1, "a second, different vote");
    assert!(distinct(&path_votes) <= 1, "a second, different path vote");
    let CadenceWireMsg::Vote { entries, .. } = &votes[0] else {
        unreachable!()
    };
    assert_eq!(*entries, sim.full_metablock(0), "no negative re-vote");
    // the path vote came after the restart
    let restart = d + TimestampDelta::from_millis(20);
    assert!(
        trace
            .sent
            .iter()
            .any(|(t, m)| *t >= restart
                && matches!(m, CadenceWireMsg::PathVote { slot: Slot(0), .. }))
    );
    for id in [0, 1, 3] {
        let (_, _, metablock, _) = sim.commit(id, 0).expect("committed");
        assert_eq!(*metablock, sim.full_metablock(0));
        assert!(sim.commit(id, 2).is_some(), "node {id} kept going");
    }
}

#[test]
fn a_restart_reopens_from_the_agreed_cap_and_replays_halted_slots() {
    let mut sim = Sim::new(4, 2);
    sim.start();
    sim.run_until(deadline(3));
    for id in 0..4 {
        sim.schedule(
            LATENCY,
            Ev::ChainCert {
                to: id,
                cap: Slot(2),
            },
        );
    }
    sim.run_until(deadline(3) + LATENCY * 2);
    let crash = sim.now;
    sim.schedule(TimestampDelta::from_millis(1), Ev::Crash(1));
    sim.schedule(TimestampDelta::from_millis(30), Ev::Restart(1));
    let before = sim.trace(1).sent.len();
    let committed_before: BTreeSet<Slot> = sim.trace(1).commits.iter().map(|c| c.1).collect();
    sim.run_until(deadline(7));
    sim.check_invariants();

    let trace = sim.trace(1);
    // nothing of slots 0 and 1 is reopened or resent
    let reopened = trace.lifecycle.iter().any(|(t, event)| {
        *t > crash && matches!(event, SlotLifecycle::Opened { slot, .. } if *slot < Slot(2))
    });
    assert!(!reopened);
    assert!(
        trace.sent[before..]
            .iter()
            .all(|(_, m)| m.slot() >= Slot(2))
    );
    // slot 2 halted before the crash and lies above the cap: it is reopened,
    // its own messages are re-sent unchanged, and its commit and completion
    // are replayed with the same metablock
    assert!(committed_before.contains(&Slot(2)));
    let restarted = |(t, _): &&(Timestamp, SlotLifecycle)| *t > crash;
    let after: Vec<SlotLifecycle> = trace
        .lifecycle
        .iter()
        .filter(restarted)
        .map(|(_, e)| *e)
        .collect();
    assert!(
        after
            .iter()
            .any(|e| matches!(e, SlotLifecycle::Opened { slot: Slot(2), .. }))
    );
    assert!(after.contains(&SlotLifecycle::Completed { slot: Slot(2) }));
    let replays = trace
        .commits
        .iter()
        .filter(|c| c.1 == Slot(2) && c.0 > crash)
        .count();
    assert_eq!(replays, 1);
    let resent = |kind: fn(&CadenceWireMsg) -> bool| {
        trace.sent[before..]
            .iter()
            .any(|(_, m)| m.slot() == Slot(2) && kind(m))
    };
    assert!(resent(|m| matches!(m, CadenceWireMsg::Vote { .. })));
    assert!(resent(|m| matches!(m, CadenceWireMsg::PathVote { .. })));
    assert!(resent(|m| matches!(m, CadenceWireMsg::Finalized { .. })));
    // every slot that halted before the crash keeps its one vote
    for slot in committed_before.iter().filter(|s| **s >= Slot(2)) {
        let (votes, path_votes) = sent_votes(trace, slot.get());
        assert_eq!(distinct(&votes), 1);
        assert_eq!(distinct(&path_votes), 1);
    }
    // no record below the cap survived in the store
    let keys: Vec<PersistKey> = sim.nodes[1].store.entries().map(|(k, _)| *k).collect();
    assert!(keys.iter().all(|k| *k >= PersistKey::Slot(Slot(2))));
    assert!(sim.commit(1, 6).is_some());
}

#[test]
fn a_chain_cert_closes_slots_and_forgets_their_records() {
    let mut sim = Sim::new(4, 2);
    sim.start();
    sim.run_until(deadline(4));
    sim.schedule(
        LATENCY,
        Ev::ChainCert {
            to: 0,
            cap: Slot(3),
        },
    );
    sim.run_until(deadline(4) + LATENCY * 2);
    let trace = sim.trace(0);
    assert!(
        trace
            .lifecycle
            .iter()
            .any(|(_, e)| *e == SlotLifecycle::CapAgreed { cap: Slot(3) })
    );
    let keys: Vec<PersistKey> = sim.nodes[0].store.entries().map(|(k, _)| *k).collect();
    assert!(keys.iter().all(|k| *k >= PersistKey::Slot(Slot(3))));
    assert!(keys.contains(&PersistKey::Conductor));
    // repeats of slots below the cap end
    assert!(
        sim.nodes[0]
            .live
            .iter()
            .all(|(slot, _, _)| *slot >= Slot(3))
    );
    // a repeated cert changes nothing
    let len = sim.trace(0).lifecycle.len();
    sim.schedule(
        LATENCY,
        Ev::ChainCert {
            to: 0,
            cap: Slot(3),
        },
    );
    sim.run_until(sim.now + LATENCY * 2);
    let cap_events = sim.trace(0).lifecycle[len..]
        .iter()
        .filter(|(_, e)| matches!(e, SlotLifecycle::CapAgreed { .. }))
        .count();
    assert_eq!(cap_events, 0);
}

#[test]
fn a_chain_cert_jumps_a_lagging_node() {
    let mut sim = Sim::new(4, 2);
    // node 3 hears nothing until the cert
    sim.drop = Box::new(|_, to, _| to == 3);
    sim.start();
    sim.run_until(deadline(9));
    assert!(sim.commit(3, 0).is_none());
    assert!(sim.commit(0, 8).is_some());
    sim.drop = Box::new(|_, _, _| false);
    sim.schedule(
        LATENCY,
        Ev::ChainCert {
            to: 3,
            cap: Slot(9),
        },
    );
    sim.run_until(deadline(16));
    sim.check_invariants();
    let trace = sim.trace(3);
    assert!(
        trace
            .lifecycle
            .iter()
            .any(|(_, e)| *e == SlotLifecycle::CapAgreed { cap: Slot(9) })
    );
    // the lagging node takes part again past the cap
    assert!(sim.commit(3, 14).is_some());
    assert!(trace.commits.iter().all(|c| c.1 >= Slot(9)));
}

#[test]
fn a_state_cert_is_passed_through_as_exec_agreed() {
    use monad_pq_api::{
        chain_sync::ChainHash,
        ledger::StateRoot,
        state_sync::{StateCert, StateVote},
    };

    let mut sim = Sim::new(4, 1);
    sim.start();
    // a vote names the last executed slot: slot 4 agrees on the cap 5
    let cert = |slot| StateCert {
        vote: StateVote {
            slot: Slot(slot),
            state_root: StateRoot::default(),
            chain_hash: ChainHash::default(),
        },
        signers: ValidatorSet::full(4),
    };
    sim.with_node(0, |cadence| {
        cadence.handle(at(1), CadenceInput::StateCert(cert(4)))
    });
    sim.with_node(0, |cadence| {
        cadence.handle(at(2), CadenceInput::StateCert(cert(3)))
    });
    let exec: Vec<_> = sim
        .trace(0)
        .lifecycle
        .iter()
        .filter(|(_, e)| matches!(e, SlotLifecycle::ExecAgreed { .. }))
        .collect();
    assert_eq!(exec.len(), 1);
    assert_eq!(exec[0].1, SlotLifecycle::ExecAgreed { cap: Slot(5) });
}

#[test]
fn eight_validators_five_lanes_commit_fast() {
    let mut sim = Sim::new(8, 5);
    sim.start();
    sim.run_until(deadline(4));
    sim.check_invariants();
    for id in 0..8 {
        let (_, _, metablock, path) = sim.commit(id, 0).expect("committed");
        assert_eq!(*path, CommitPath::Fast);
        assert_eq!(*metablock, sim.full_metablock(0));
    }
    for (_, message) in &sim.trace(0).sent {
        assert!(alloy_rlp::encode(message).len() < 1400);
    }
}

#[test]
fn eight_validators_include_an_f_plus_one_lane_through_coda() {
    let mut sim = Sim::new(8, 3);
    // 3 = f + 1 positive and 5 negative votes: below the quorum of 6 either way
    sim.plan(
        0,
        1,
        vec![Root {
            header: header(0, 1, 0),
            reach: vec![0, 1, 2],
            valid: true,
        }],
    );
    sim.start();
    sim.run_until(deadline(5));
    sim.check_invariants();
    let mut coda = 0;
    for id in 0..8 {
        let (_, _, metablock, path) = sim.commit(id, 0).expect("committed");
        assert_eq!(*metablock, sim.full_metablock(0), "node {id}");
        assert_ne!(*path, CommitPath::Fast);
        coda += usize::from(*path == CommitPath::Coda);
    }
    assert!(coda >= 1);
}

// the Coda messages a node sent for a slot, by (kind, view)
fn coda_sent(trace: &Trace, slot: u64) -> Vec<(u8, u64, CadenceWireMsg)> {
    use monad_pq_coda::CodaMessage;

    trace
        .sent
        .iter()
        .filter_map(|(_, message)| match message {
            CadenceWireMsg::Coda {
                slot: s,
                message: coda,
            } if *s == Slot(slot) => {
                let kind = match coda {
                    CodaMessage::Prepare { .. } => 0,
                    CodaMessage::Vote1 { .. } => 1,
                    CodaMessage::Vote2 { .. } => 2,
                    CodaMessage::Echo { .. } => return None,
                };
                Some((kind, coda.view(), message.clone()))
            }
            _ => None,
        })
        .collect()
}

#[test]
fn a_crash_inside_coda_recovers_its_votes() {
    let mut sim = Sim::new(4, 3);
    sim.plan(
        0,
        1,
        vec![Root {
            header: header(0, 1, 0),
            reach: vec![0, 1],
            valid: true,
        }],
    );
    // node 2 is silent, so Coda needs node 3 after its restart
    sim.drop = Box::new(|from, _, _| from == 2);
    let d = deadline(0);
    let crash = d + TimestampDelta::from_millis(115);
    sim.schedule_at(crash, Ev::Crash(3));
    sim.schedule_at(d + TimestampDelta::from_millis(160), Ev::Restart(3));
    sim.start();
    sim.run_until(deadline(6));
    sim.check_invariants();

    let trace = sim.trace(3);
    let before: Vec<_> = trace
        .sent
        .iter()
        .filter(|(t, m)| *t < crash && matches!(m, CadenceWireMsg::Coda { slot: Slot(0), .. }))
        .collect();
    assert!(!before.is_empty(), "node 3 was inside Coda at the crash");
    let sent = coda_sent(trace, 0);
    for (kind, view, message) in &sent {
        for (other_kind, other_view, other) in &sent {
            if kind == other_kind && view == other_view {
                assert_eq!(message, other, "two different Coda votes in view {view}");
            }
        }
    }
    assert!(
        sent.len() > before.len(),
        "Coda's votes are re-sent after the restart"
    );
    for id in [0, 1, 3] {
        let (_, _, metablock, path) = sim.commit(id, 0).expect("committed");
        assert_eq!(*metablock, sim.full_metablock(0), "node {id}");
        assert_ne!(*path, CommitPath::Fast);
    }
}

#[test]
fn eight_validators_with_f_byzantine_agree_on_the_full_metablock() {
    use monad_mcp_common::stub::KeyPair;

    use crate::PathEntry;

    let mut sim = Sim::new(8, 3);
    // validators 6 and 7 (f = 2) are Byzantine: their honest outputs are
    // dropped and only what they inject below arrives
    sim.drop = Box::new(|from, _, _| from >= 6);
    let honest: Vec<u64> = (0..6).collect();
    let lanes = |values: Vec<Option<ProposalId>>| Lanes::from_vec(values).unwrap().map(Entry::from);
    let full: Vec<Option<ProposalId>> = (0..3).map(|lane| Some(header(0, lane, 0).pid())).collect();
    let bogus = lanes(vec![Some(header(0, 0, 9).pid()), None, None]);
    let d = deadline(0);
    let early = d.saturating_sub_delta(TimestampDelta::from_millis(20));
    for byzantine in [6, 7] {
        let key = KeyPair::dummy(byzantine);
        // an equivocating vote: ⊥ to half the validators, the roots to the rest
        let negative = CadenceWireMsg::signed_vote(Slot(0), lanes(vec![None; 3]), &key);
        let positive = CadenceWireMsg::signed_vote(Slot(0), lanes(full.clone()), &key);
        sim.inject_at(early, byzantine, &[0, 1, 2], negative.clone());
        sim.inject_at(early, byzantine, &[3, 4, 5], positive);
        sim.inject_at(early, byzantine, &[3, 4, 5], negative);
        // malformed: two lanes; and a vote signed with another validator's key
        let short = CadenceWireMsg::signed_vote(Slot(0), lanes(vec![None; 2]), &key);
        sim.inject_at(early, byzantine, &honest, short);
        let stolen = CadenceWireMsg::signed_vote(Slot(0), lanes(vec![None; 3]), &KeyPair::dummy(0));
        sim.inject_at(early, byzantine, &honest, stolen);
        // fast ⊥ path votes on every lane, and a forged Finalized: f of them
        let path = CadenceWireMsg::signed_path_vote(
            Slot(0),
            Lanes::from_vec(vec![PathEntry::Fast(Entry::Excluded); 3]).unwrap(),
            &key,
        );
        sim.inject_at(d, byzantine, &honest, path);
        let forged = CadenceWireMsg::Finalized {
            slot: Slot(0),
            metablock: bogus.clone(),
        };
        sim.inject_at(early, byzantine, &honest, forged);
    }
    sim.start();
    sim.run_until(deadline(4));
    sim.check_invariants();
    for id in honest {
        let (_, _, metablock, path) = sim.commit(id, 0).expect("committed");
        assert_eq!(*metablock, sim.full_metablock(0), "node {id}");
        assert_eq!(*path, CommitPath::Fast, "node {id}");
        assert!(sim.commit(id, 2).is_some());
    }
}
