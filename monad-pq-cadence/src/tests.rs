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
    fmt::Debug,
    num::NonZeroU64,
    sync::Arc,
};

use monad_mcp_common::{
    SlotScoped,
    spec::{ProposalHeader as _, Stake as _, ValidatorData as _},
    stub::{KeyPair, NodeCredential, ValidatorData},
};
use monad_mcp_epoch::stub::election::FixedProposerSchedule;
use monad_pq_api::{
    ChorusDACommand, ChorusDAEvent, CommitPath, Component, Entry, EpochHandle, Inbound, Lane,
    Lanes, Metablock, NodeId, ProposalDAEvent, ProposalId, Recipients, RepeatUntil,
    SignedProposalHeader, Slot, SlotLifecycle, Timestamp, TimestampDelta, ValidatorIndex,
    ValidatorSet,
    cadence::{CadenceInput, CadenceOutput},
    chain_sync::{ChainCert, ChainHash, ChainVote},
    persist::PersistStore,
};
use monad_pq_coda::{Choice, CodaMessage, DUMMY_VIEW, Step};

use super::{
    Cadence, CadenceConfig, CadenceWireMsg, LaneMessage, PathEntry, SlotCodaMessage,
    conductor::ConductorConfig,
    message::WindowMessage,
    persist::{PersistKey, PersistValue, SlotPersist, WindowPersist},
    slot::test_util::{decoded, invalid, proposal_header},
};

const DELTA: TimestampDelta = TimestampDelta::from_millis(50);
const LATENCY: TimestampDelta = TimestampDelta::from_millis(10);
const INTERVAL: TimestampDelta = TimestampDelta::from_millis(100);
const GENESIS: Timestamp = Timestamp::from_millis(200);
const REPEAT: TimestampDelta = TimestampDelta::from_millis(60);
const SLOTS_PER_WINDOW: u64 = 4;

fn deadline(slot: u64) -> Timestamp {
    GENESIS.checked_add_deltas(INTERVAL, slot).unwrap()
}

fn at(millis: u64) -> Timestamp {
    Timestamp::from_millis(millis)
}

fn header(slot: u64, lane: u8, variant: u8) -> SignedProposalHeader {
    proposal_header(slot, lane, variant)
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
        root: RootId,
        step: DaStep,
    },
    Repeat,
    Crash(u64),
    Restart(u64),
    ChainCert {
        to: u64,
        cap: Slot,
    },
}

#[derive(Clone, Copy, PartialEq)]
struct RootId {
    slot: Slot,
    lane: u8,
    pid: ProposalId,
}

// what arrives at the DA of a node, or is due there
#[derive(Clone, Copy)]
enum DaStep {
    // the proposer's signed header and the node's own chunks
    Disseminated,
    // the chunks of this validator, without the signed header
    Relayed(u64),
    // ask every holder of the pin, and again after 2Δ
    PullRound,
    // ask the holders that a later pin added
    PullFrom(ValidatorSet),
    // a pull of this validator
    Pulled(u64),
    // the signed header, and those of the chunks of `from` and of the node
    // itself that `from` holds
    Served {
        from: u64,
        has_own: bool,
        has_requested: bool,
    },
}

// What the DA of one node has, as monad-mcp-da: a crash loses it all, and
// nothing is disseminated twice.
struct SimDa {
    // its passes over the pulls that wait are Δ apart from here
    started: Timestamp,
    // the open slots, with their deadlines
    deadlines: BTreeMap<Slot, Timestamp>,
    proposals: BTreeMap<(Slot, u8), Vec<Held>>,
}

struct Held {
    pid: ProposalId,
    has_header: bool,
    // whose chunks the node holds
    chunks_of: BTreeSet<u64>,
    is_decoded: bool,
    // the holders to pull from
    pin: Option<ValidatorSet>,
}

impl SimDa {
    fn new(started: Timestamp) -> Self {
        Self {
            started,
            deadlines: BTreeMap::new(),
            proposals: BTreeMap::new(),
        }
    }

    fn lane(&mut self, root: RootId) -> &mut Vec<Held> {
        self.proposals.entry((root.slot, root.lane)).or_default()
    }

    fn held(&mut self, root: RootId) -> &mut Held {
        let lane = self.lane(root);
        let position = lane.iter().position(|held| held.pid == root.pid);
        let position = position.unwrap_or_else(|| {
            lane.push(Held {
                pid: root.pid,
                has_header: false,
                chunks_of: BTreeSet::new(),
                is_decoded: false,
                pin: None,
            });
            lane.len() - 1
        });
        &mut lane[position]
    }

    // the first pass that is not before `time`
    fn pass_from(&self, time: Timestamp) -> Timestamp {
        let mut pass = self.started;
        while pass < time {
            pass = pass + DELTA;
        }
        pass
    }

    // chunks wait for their signed header only with a pin, or in a lane that
    // has no signed header yet
    fn keeps_chunks(&mut self, root: RootId) -> bool {
        let lane = self.lane(root);
        let mut own = lane.iter().filter(|held| held.pid == root.pid);
        own.any(|held| held.has_header || held.pin.is_some())
            || lane.iter().all(|held| !held.has_header)
    }

    fn add_header(&mut self, root: RootId) {
        self.held(root).has_header = true;
        let lane = self.lane(root);
        lane.retain(|held| held.has_header || held.pin.is_some());
    }
}

// what the harness saw of a node, across its restarts
#[derive(Default, PartialEq)]
struct Trace {
    commits: Vec<(Timestamp, Slot, Metablock, CommitPath)>,
    speculative: Vec<(Timestamp, Slot, Metablock)>,
    lifecycle: Vec<(Timestamp, SlotLifecycle)>,
    sent: Vec<(Timestamp, CadenceWireMsg)>,
    da: Vec<(Slot, ChorusDACommand)>,
    // Finalized deliveries per slot, by sender
    finalized_from: BTreeMap<Slot, BTreeSet<u64>>,
    // the stake of finalized_from and the node itself at its Completed:
    // its own Finalized counts and is not a delivery when it completes
    // from the others'
    finalized_at_completion: BTreeMap<Slot, u64>,
}

struct Node {
    cadence: Option<Cadence>,
    store: PersistStore<PersistKey, PersistValue>,
    // messages repeated until CapAgreed
    live: Vec<(Slot, Recipients, CadenceWireMsg)>,
    da: SimDa,
    trace: Trace,
}

type DropRule = Box<dyn Fn(u64, u64, &CadenceWireMsg) -> bool>;

// splitmix64
struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (mixed ^ (mixed >> 31)) % bound
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len() as u64) as usize]
    }
}

// a network with random delays below Δ, which may also lose messages
struct Weather {
    rng: Rng,
    loss_percent: u64,
}

struct Sim {
    n: u64,
    num_lanes: u8,
    // the validators of the epoch, the stake of node i, and, as in Chorus,
    // the thresholds of "f+1" and "2f+1": more than this much stake
    validators: Arc<ValidatorData>,
    stake_of: Vec<u64>,
    small_stake: u64,
    quorum_stake: u64,
    now: Timestamp,
    seq: u64,
    queue: BTreeMap<(Timestamp, u64), Ev>,
    nodes: Vec<Node>,
    epoch: EpochHandle,
    // per (slot, lane) the disseminated roots; absent: everyone, valid
    plans: BTreeMap<(u64, u8), Vec<Root>>,
    // roots whose holders never relay or serve (a Byzantine positive claim)
    unrelayed: Vec<ProposalId>,
    // roots whose relayed chunks never reach this validator; pulls still work
    lost_relays: Vec<(ProposalId, u64)>,
    // (by, to): the pulls of one validator that never reach another
    lost_pulls: Vec<(u64, u64)>,
    // validators whose DA neither relays nor serves
    byzantine: Vec<u64>,
    drop: DropRule,
    // None: every message takes LATENCY
    weather: Option<Weather>,
}

impl Sim {
    fn new(n: u64, num_lanes: u8) -> Self {
        Self::with(n, num_lanes, None)
    }

    // validator i has stake stakes[i]; the first num_lanes propose
    fn with_stakes(stakes: &[u64], num_lanes: u8) -> Self {
        Self::with(stakes.len() as u64, num_lanes, Some(stakes))
    }

    // without stakes, every validator has stake 1
    fn with(n: u64, num_lanes: u8, stakes: Option<&[u64]>) -> Self {
        let epoch = match stakes {
            None => {
                let proposers = (0..u64::from(num_lanes)).map(NodeId::dummy).collect();
                EpochHandle::new(
                    ValidatorData::dummy(n),
                    FixedProposerSchedule::new(proposers),
                )
            }
            Some(stakes) => {
                assert!(u64::from(num_lanes) <= n);
                monad_pq_test_util::epoch_with_stakes(stakes, u64::from(num_lanes))
            }
        };
        let validators = epoch.validators_at(Slot(0)).unwrap();
        let stake_of = (0..n)
            .map(|id| {
                let index = validators.index_of(&NodeId::dummy(id)).unwrap();
                validators.stake(index).amount()
            })
            .collect();
        let total = validators.total_stake();
        let small_stake = total.honest_threshold().amount();
        let quorum_stake = total.supermajority_threshold().amount();
        let mut sim = Self {
            n,
            num_lanes,
            validators,
            stake_of,
            small_stake,
            quorum_stake,
            now: Timestamp::GENESIS,
            seq: 0,
            queue: BTreeMap::new(),
            nodes: Vec::new(),
            epoch,
            plans: BTreeMap::new(),
            unrelayed: Vec::new(),
            lost_relays: Vec::new(),
            lost_pulls: Vec::new(),
            byzantine: Vec::new(),
            drop: Box::new(|_, _, _| false),
            weather: None,
        };
        for id in 0..n {
            sim.nodes.push(Node {
                cadence: Some(sim.cadence(id)),
                store: PersistStore::default(),
                live: Vec::new(),
                da: SimDa::new(Timestamp::GENESIS),
                trace: Trace::default(),
            });
        }
        sim.schedule(REPEAT, Ev::Repeat);
        sim
    }

    // the stake of the validators `ids`
    fn stake<'a>(&self, ids: impl IntoIterator<Item = &'a u64>) -> u64 {
        ids.into_iter().map(|id| self.stake_of[*id as usize]).sum()
    }

    // "f+1" of Chorus: more than a third of the stake
    fn is_small(&self, ids: &[u64]) -> bool {
        self.stake(ids) > self.small_stake
    }

    // "2f+1" of Chorus: more than two thirds of the stake
    fn is_quorum(&self, ids: &[u64]) -> bool {
        self.stake(ids) > self.quorum_stake
    }

    fn cadence(&self, id: u64) -> Cadence {
        let nz = |value| NonZeroU64::new(value).unwrap();
        let (window, boundary) = (nz(SLOTS_PER_WINDOW), nz(SLOTS_PER_WINDOW / 2));
        let config = CadenceConfig {
            credential: NodeCredential::dummy(id),
            delta: DELTA,
            conductor: ConductorConfig::new(window, boundary, INTERVAL, GENESIS).unwrap(),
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
            Ev::Da { to, root, step } => self.da_step(to, root, step),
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
                // the network's repeats and DA die with the process
                node.live.clear();
                node.da = SimDa::new(now);
                self.queue
                    .retain(|_, ev| !matches!(ev, Ev::Da { to, .. } if *to == id));
            }
            Ev::Restart(id) => {
                let mut cadence = self.cadence(id);
                for (key, value) in self.nodes[id as usize].store.entries() {
                    cadence.recover(*key, value.clone());
                }
                self.nodes[id as usize].cadence = Some(cadence);
                self.nodes[id as usize].da = SimDa::new(now);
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
                assert!(
                    self.is_persisted(id, &outbound.message),
                    "node {id} sent what it did not persist: {:?}",
                    outbound.message
                );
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
                    SlotLifecycle::Completed { slot } => self.completed(id, slot),
                    SlotLifecycle::CapAgreed { cap } => {
                        self.nodes[id as usize]
                            .live
                            .retain(|(slot, _, _)| *slot >= cap);
                    }
                    SlotLifecycle::ExecAgreed { .. } => {}
                }
            }
            CadenceOutput::DACommand(slot, command) => {
                match &command {
                    ChorusDACommand::Pin { j, pid, holders } => {
                        self.da_pin(id, slot, *j, *pid, *holders)
                    }
                    ChorusDACommand::Halt { j, pid } => {
                        let lane = (slot, usize::from(*j) as u8);
                        let held = self.nodes[id as usize].da.proposals.get_mut(&lane);
                        for held in held.into_iter().flatten() {
                            held.pin = held.pin.filter(|_| Some(held.pid) == *pid);
                        }
                    }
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

    // the stake of the Finalized a node completed a slot with. Out of line:
    // inlined into handle_output, it made every output about 4 % dearer.
    #[inline(never)]
    fn completed(&mut self, id: u64, slot: Slot) {
        let trace = &self.nodes[id as usize].trace;
        let from = trace.finalized_from.get(&slot).into_iter().flatten();
        let others: Vec<u64> = from.copied().filter(|from| *from != id).collect();
        let stake = self.stake(&others) + self.stake_of[id as usize];
        let trace = &mut self.nodes[id as usize].trace;
        trace.finalized_at_completion.insert(slot, stake);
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
            let Some(latency) = self.latency() else {
                continue;
            };
            let ev = Ev::Deliver {
                to,
                from,
                message: message.clone(),
            };
            self.schedule(latency, ev);
        }
    }

    // None: the message is lost
    fn latency(&mut self) -> Option<TimestampDelta> {
        let Some(Weather { rng, loss_percent }) = &mut self.weather else {
            return Some(LATENCY);
        };
        let is_lost = rng.below(100) < *loss_percent;
        let latency = TimestampDelta::from_millis(1 + rng.below(DELTA.as_millis() - 5));
        (!is_lost).then_some(latency)
    }

    // a proposer's header and our own chunks arrive Δ/2 before the deadline;
    // a slot that opens later than that has missed them
    fn da_opened(&mut self, id: u64, slot: Slot, deadline: Timestamp) {
        self.nodes[id as usize].da.deadlines.insert(slot, deadline);
        let when = deadline.saturating_sub_delta(TimestampDelta::from_millis(25));
        if when <= self.now {
            return;
        }
        for lane in 0..self.num_lanes {
            for planned in self.roots(slot.get(), lane) {
                if planned.reach.contains(&id) {
                    let pid = planned.header.pid();
                    let root = RootId { slot, lane, pid };
                    let step = DaStep::Disseminated;
                    self.schedule_at(when, Ev::Da { to: id, root, step });
                }
            }
        }
    }

    fn index(&self, id: u64) -> ValidatorIndex {
        self.validators
            .index_of(&NodeId::dummy(id))
            .expect("a validator")
    }

    fn da_pin(&mut self, id: u64, slot: Slot, j: Lane, pid: ProposalId, holders: ValidatorSet) {
        let now = self.now;
        // the proposer holds what it proposed
        let proposers = self.epoch.proposers_at(slot).unwrap();
        let proposer = proposers.proposer(j).expect("a proposer");
        let proposer = self.validators.index_of(&proposer).expect("a validator");
        let named = holders.union(&ValidatorSet::from_iter([proposer]));

        let lane = usize::from(j) as u8;
        let root = RootId { slot, lane, pid };
        let da = &mut self.nodes[id as usize].da;
        let first_pull = da.deadlines[&slot] + DELTA;
        let known = da.held(root).pin.replace(named);
        let (time, step) = match known {
            None if now < first_pull => (da.pass_from(first_pull), DaStep::PullRound),
            None => (now, DaStep::PullRound),
            Some(known) => {
                da.held(root).pin = Some(known.union(&named));
                if now < first_pull {
                    return;
                }
                let added = named.iter().filter(|holder| !known.contains(*holder));
                (now, DaStep::PullFrom(added.collect()))
            }
        };
        self.schedule_at(time, Ev::Da { to: id, root, step });
    }

    // a relay, a pull or an answer, over the same network as the messages
    fn da_send(&mut self, to: u64, root: RootId, step: DaStep) {
        if let Some(latency) = self.latency() {
            self.schedule(latency, Ev::Da { to, root, step });
        }
    }

    fn da_step(&mut self, to: u64, root: RootId, step: DaStep) {
        let now = self.now;
        let da = &mut self.nodes[to as usize].da;
        if !da.deadlines.contains_key(&root.slot) {
            return;
        }
        let withheld = self.unrelayed.contains(&root.pid) || self.byzantine.contains(&to);
        match step {
            DaStep::Disseminated => {
                self.da_header(to, root);
                self.da_event(to, root, ProposalDAEvent::ObligationFulfilled(root.pid));
                let held = self.nodes[to as usize].da.held(root);
                held.chunks_of.insert(to);
                self.da_decode(to, root);
                for other in (0..self.n).filter(|id| *id != to && !withheld) {
                    if !self.lost_relays.contains(&(root.pid, other)) {
                        self.da_send(other, root, DaStep::Relayed(to));
                    }
                }
            }
            DaStep::Relayed(from) => {
                if da.keeps_chunks(root) {
                    da.held(root).chunks_of.insert(from);
                    self.da_decode(to, root);
                }
            }
            DaStep::PullRound => {
                let next = da.pass_from(now + DELTA * 2);
                let held = da.held(root);
                if let (false, Some(holders)) = (held.is_decoded, held.pin) {
                    self.da_pull(to, root, holders);
                    self.schedule_at(next, Ev::Da { to, root, step });
                }
            }
            DaStep::PullFrom(holders) => {
                if !da.held(root).is_decoded {
                    self.da_pull(to, root, holders);
                }
            }
            DaStep::Pulled(by) => {
                // decoding a valid proposal gives every chunk, an invalid one none
                let is_valid = self.planned(root).valid;
                // a node that is down has no open slot and returned above
                let held = self.nodes[to as usize].da.held(root);
                if held.has_header && !withheld {
                    let has_all = held.is_decoded && is_valid;
                    let step = DaStep::Served {
                        from: to,
                        has_own: has_all || held.chunks_of.contains(&to),
                        has_requested: has_all || held.chunks_of.contains(&by),
                    };
                    self.da_send(by, root, step);
                }
            }
            DaStep::Served {
                from,
                has_own,
                has_requested,
            } => {
                self.da_header(to, root);
                let held = self.nodes[to as usize].da.held(root);
                held.chunks_of.extend(has_own.then_some(from));
                held.chunks_of.extend(has_requested.then_some(to));
                self.da_decode(to, root);
            }
        }
    }

    fn da_pull(&mut self, by: u64, root: RootId, holders: ValidatorSet) {
        for holder in holders.iter() {
            let to = u64::from(*self.validators.node_id(holder));
            if to != by && !self.lost_pulls.contains(&(by, to)) {
                self.da_send(to, root, DaStep::Pulled(by));
            }
        }
    }

    // the signed header, reported once
    fn da_header(&mut self, to: u64, root: RootId) {
        let da = &mut self.nodes[to as usize].da;
        if !da.held(root).has_header {
            da.add_header(root);
            let header = self.planned(root).header;
            self.da_event(to, root, ProposalDAEvent::HeaderReceived(header));
        }
    }

    // The chunks of f+1 validators decode. As in Chorus, f+1 is by stake: DA
    // assigns the chunks by stake, so one heavy validator can be enough.
    fn da_decode(&mut self, to: u64, root: RootId) {
        let held = self.nodes[to as usize].da.held(root);
        let owners: Vec<u64> = held.chunks_of.iter().copied().collect();
        if held.is_decoded || !held.has_header || !self.is_small(&owners) {
            return;
        }
        self.nodes[to as usize].da.held(root).is_decoded = true;
        let is_valid = self.planned(root).valid;
        let outcome = if is_valid { decoded } else { invalid };
        self.da_event(to, root, outcome(root.pid));
    }

    fn da_event(&mut self, to: u64, root: RootId, event: ProposalDAEvent) {
        let now = self.now;
        let j = Lane::new_unchecked(root.lane);
        let event = CadenceInput::DAEvent(root.slot, ChorusDAEvent { j, event });
        self.with_node(to, |cadence| cadence.handle(now, event));
    }

    fn planned(&self, root: RootId) -> Root {
        let mut planned = self.roots(root.slot.get(), root.lane).into_iter();
        let planned = planned.find(|planned| planned.header.pid() == root.pid);
        planned.expect("a planned root")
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

    // the Vote of a Byzantine validator in slot 0
    fn inject_vote(&mut self, time: Timestamp, from: u64, to: &[u64], entries: &[Entry]) {
        let entries = Lanes::from_vec(entries.to_vec()).unwrap();
        let vote = CadenceWireMsg::signed_vote(Slot(0), entries, &KeyPair::dummy(from));
        self.inject_at(time, from, to, vote);
    }

    fn inject_path(&mut self, time: Timestamp, from: u64, to: &[u64], entries: &[PathEntry]) {
        let entries = Lanes::from_vec(entries.to_vec()).unwrap();
        let vote = CadenceWireMsg::signed_path_vote(Slot(0), entries, &KeyPair::dummy(from));
        self.inject_at(time, from, to, vote);
    }

    fn trace(&self, id: u64) -> &Trace {
        &self.nodes[id as usize].trace
    }

    // the stored record of a slot
    fn record(&self, id: u64, slot: u64) -> Option<&SlotPersist> {
        let mut entries = self.nodes[id as usize].store.entries();
        entries.find_map(|(key, value)| match value {
            PersistValue::Slot(record) if *key == PersistKey::Slot(Slot(slot)) => Some(record),
            _ => None,
        })
    }

    // the stored record of the agreement on a window
    fn window_record(&self, id: u64, window: u64) -> Option<&WindowPersist> {
        let mut entries = self.nodes[id as usize].store.entries();
        let records = entries.find_map(|(key, value)| match value {
            PersistValue::Windows(records) if *key == PersistKey::Windows => Some(records),
            _ => None,
        })?;
        let mut windows = records.windows.iter();
        windows.find(|record| record.window == window)
    }

    // whether a restart from the store would send the message again
    fn is_persisted(&self, id: u64, message: &CadenceWireMsg) -> bool {
        let slot = message.slot().get();
        if let CadenceWireMsg::Window { message, .. } = message {
            let record = self.window_record(id, slot / SLOTS_PER_WINDOW);
            return record.is_some_and(|record| match message {
                WindowMessage::Coda(message) => record.coda.sent.contains(message),
                WindowMessage::Finalized(deadline) => record.deadline == Some(*deadline),
            });
        }
        let record = self.record(id, slot);
        record.is_some_and(|record| is_recorded(record, message))
    }

    // the entry of one lane that the node gave to the fallback
    fn adopted(&self, id: u64, slot: u64, lane: u8) -> Option<Entry> {
        let adopted = self.record(id, slot)?.adopted.as_ref()?;
        Some(adopted[Lane::new_unchecked(lane)])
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

    // per slot: Commit before Completed, Completed after a quorum of Finalized,
    // one metablock and one deadline over all nodes, no conflicting messages
    fn check_invariants(&self) {
        let mut decided: BTreeMap<Slot, Metablock> = BTreeMap::new();
        let mut deadlines: BTreeMap<Slot, Timestamp> = BTreeMap::new();
        for id in 0..self.n {
            let trace = self.trace(id);
            check_no_conflicting_messages(id, trace);
            for (_, event) in &trace.lifecycle {
                if let SlotLifecycle::Opened { slot, deadline } = event {
                    let agreed = deadlines.entry(*slot).or_insert(*deadline);
                    assert_eq!(agreed, deadline, "node {id}: the deadline of {slot:?}");
                }
            }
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
                    let stake = trace.finalized_at_completion[slot];
                    assert!(
                        stake > self.quorum_stake,
                        "node {id}: Completed {slot:?} after Finalized of stake {stake}"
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

// whether a restart from the record would send the message again
fn is_recorded(record: &SlotPersist, message: &CadenceWireMsg) -> bool {
    match message {
        CadenceWireMsg::Vote { entries, .. } => record.vote.as_ref() == Some(entries),
        CadenceWireMsg::PathVote { entries, .. } => record.path_vote.as_ref() == Some(entries),
        CadenceWireMsg::Finalized { metablock, .. } => {
            matches!(&record.finalized, Some((finalized, _)) if finalized == metablock)
        }
        CadenceWireMsg::Coda { messages, .. } => {
            messages.iter().all(|LaneMessage { lane, message }| {
                let coda = record.coda.as_ref();
                coda.is_some_and(|lanes| lanes[*lane].sent.contains(message))
            })
        }
        CadenceWireMsg::Window { .. } => false,
    }
}

// Over all restarts: one Vote, PathVote and Finalized per slot, one Finalized
// per window, and the rules of `check_coda_messages` per lane and per window.
fn check_no_conflicting_messages(id: u64, trace: &Trace) {
    // Slot, then the kind of message
    let mut once: BTreeMap<(Slot, u8), &CadenceWireMsg> = BTreeMap::new();
    let mut coda: BTreeMap<(Slot, usize), Vec<&SlotCodaMessage>> = BTreeMap::new();
    let mut windows: BTreeMap<Slot, Vec<&CodaMessage<Timestamp>>> = BTreeMap::new();
    for (_, message) in &trace.sent {
        let kind = match message {
            CadenceWireMsg::Vote { .. } => 0,
            CadenceWireMsg::PathVote { .. } => 1,
            CadenceWireMsg::Finalized { .. } => 2,
            CadenceWireMsg::Coda { slot, messages } => {
                for LaneMessage { lane, message } in messages {
                    let sent = coda.entry((*slot, usize::from(*lane))).or_default();
                    if !sent.contains(&message) {
                        sent.push(message);
                    }
                }
                continue;
            }
            CadenceWireMsg::Window { slot, message } => match message {
                WindowMessage::Finalized(_) => 3,
                WindowMessage::Coda(message) => {
                    let sent = windows.entry(*slot).or_default();
                    if !sent.contains(&message) {
                        sent.push(message);
                    }
                    continue;
                }
            },
        };
        let first = once.entry((message.slot(), kind)).or_insert(message);
        assert_eq!(
            *first, message,
            "node {id} sent a second, different message"
        );
    }
    for ((slot, lane), sent) in coda {
        check_coda_messages(&sent, &format!("node {id} {slot:?} lane {lane}"));
    }
    for (slot, sent) in windows {
        check_coda_messages(&sent, &format!("node {id} window at {slot:?}"));
    }
}

// The distinct messages of one sender in one instance: one PROPOSAL, VOTE-1
// and VOTE-2 per view, and no VOTE-2 beside a CANDIDATE for another value.
fn check_coda_messages<V: PartialEq + Debug>(sent: &[&CodaMessage<V>], instance: &str) {
    for (at, a) in sent.iter().enumerate() {
        for b in &sent[..at] {
            let is_repeated = a.step == b.step && a.view == b.view;
            let is_single = !matches!(a.step, Step::Candidate | Step::Safe);
            assert!(!(is_repeated && is_single), "{instance}: {a:?} and {b:?}");
            for (vote, candidate) in [(a, b), (b, a)] {
                let excluded = vote.step == Step::Vote2
                    && candidate.step == Step::Candidate
                    && candidate.view == vote.view + 1
                    && candidate.value != vote.value;
                assert!(!excluded, "{instance}: {vote:?} beside {candidate:?}");
            }
        }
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
        // the last pin of each lane names its committed root, with the
        // three other positive voters as holders
        let full = sim.full_metablock(0);
        for (j, entry) in full.indexed_iter() {
            let last = sim.trace(id).da.iter().rev().find_map(|(slot, command)| {
                let ChorusDACommand::Pin {
                    j: lane,
                    pid,
                    holders,
                } = command
                else {
                    return None;
                };
                (*slot == Slot(0) && *lane == j).then_some((*pid, *holders))
            });
            let (pid, holders) = last.expect("a pin for every lane");
            assert_eq!(Entry::Included(pid), *entry);
            assert_eq!(holders.len(), 3, "node {id}");
        }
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
        // nodes 2 and 3 waited for the proposal: a pull at D + Δ, answered
        if id >= 2 {
            let mut sent = sim.trace(id).sent.iter();
            let path_vote = sent.find(|(_, message)| *message == path_votes[0]);
            let answered = deadline(0) + DELTA + LATENCY * 2;
            assert_eq!(path_vote.unwrap().0, answered, "node {id}");
        }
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
    // Step 3 waits until the time of Step 5, and no longer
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
        assert_eq!(*time, bound, "node {id}");
        let CadenceWireMsg::PathVote { entries, .. } = message else {
            unreachable!()
        };
        assert_eq!(
            entries[Lane::new_unchecked(1)],
            PathEntry::Fallback(Entry::Excluded)
        );
    }
    // validators that never saw the header pin the root, naming its positive
    // voters as holders, so DA pulls the header and chunks from them
    let voters = ValidatorSet::from_iter([0, 1].map(|id| sim.index(id)));
    for id in [2, 3] {
        let pinned = sim.trace(id).da.iter().any(|(slot, command)| {
            let ChorusDACommand::Pin { j, pid, holders } = command else {
                return false;
            };
            *slot == Slot(0)
                && *j == Lane::new_unchecked(1)
                && *pid == root.pid()
                && voters.is_subset(holders)
        });
        assert!(pinned, "node {id}");
    }
}

// Proposer 0 is Byzantine: root A reaches node 1, root B nodes 2 and 3, and
// only node 2 gets its vote for B. Node 1 voted for A, which never decodes.
// It pins B beside A once B has f+1 votes, so it accepts node 2's Fast(B)
// and starts Coda.
#[test]
fn a_voter_pinned_to_a_rival_root_accepts_a_fast_entry() {
    let mut sim = Sim::new(4, 1);
    sim.drop = Box::new(|from, _, _| from == 0);
    let (a, b) = (header(0, 0, 1), header(0, 0, 2));
    let roots = vec![
        Root {
            header: a,
            reach: vec![1],
            valid: true,
        },
        Root {
            header: b.clone(),
            reach: vec![2, 3],
            valid: true,
        },
    ];
    sim.plan(0, 0, roots);
    let entries = Lanes::from_vec(vec![Entry::Included(b.pid())]).unwrap();
    let key = KeyPair::dummy(0);
    let vote = CadenceWireMsg::signed_vote(Slot(0), entries, &key);
    let early = deadline(0).saturating_sub_delta(TimestampDelta::from_millis(20));
    sim.inject_at(early, 0, &[2], vote);
    sim.start();
    sim.run_until(deadline(5));
    sim.check_invariants();
    for id in 1..4 {
        assert!(sim.commit(id, 0).is_some(), "node {id}");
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
    // each root has f+1 votes, so each node pins and decodes both: Coda
    // picks one of them
    let lane = Lane::new_unchecked(0);
    let (a, b) = (header(0, 0, 1).pid(), header(0, 0, 2).pid());
    let committed = reference[lane];
    assert!(
        [Entry::Included(a), Entry::Included(b)].contains(&committed),
        "{committed:?}"
    );
    for id in 0..4 {
        let (_, _, metablock, path) = sim.commit(id, 0).expect("committed");
        assert_eq!(*metablock, reference);
        assert_ne!(*path, CommitPath::Fast);
        // the pins of lane 0: the own root first, then its rival
        let (ours, rival) = if id < 2 { (a, b) } else { (b, a) };
        let mut pinned: Vec<ProposalId> = Vec::new();
        for (slot, command) in &sim.trace(id).da {
            let ChorusDACommand::Pin { j, pid, .. } = command else {
                continue;
            };
            if *slot == Slot(0) && *j == lane && !pinned.contains(pid) {
                pinned.push(*pid);
            }
        }
        assert_eq!(pinned, vec![ours, rival], "node {id}");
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
    assert!(sim.trace(3).finalized_at_completion[&Slot(0)] > sim.quorum_stake);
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
    // nothing of slots 0 and 1 is reopened or resent; the messages of a
    // window outlive its slots
    let reopened = trace.lifecycle.iter().any(|(t, event)| {
        *t > crash && matches!(event, SlotLifecycle::Opened { slot, .. } if *slot < Slot(2))
    });
    assert!(!reopened);
    assert!(
        trace.sent[before..]
            .iter()
            .filter(|(_, m)| !matches!(m, CadenceWireMsg::Window { .. }))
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

// the Coda messages a node sent for a lane of a slot, in order; a restart
// repeats them
fn coda_sent(trace: &Trace, slot: u64, lane: u8) -> Vec<(Timestamp, SlotCodaMessage)> {
    let mut sent = Vec::new();
    for (time, message) in &trace.sent {
        let CadenceWireMsg::Coda { slot: s, messages } = message else {
            continue;
        };
        let of_lane = messages
            .iter()
            .filter(|m| *s == Slot(slot) && m.lane == Lane::new_unchecked(lane));
        sent.extend(of_lane.map(|m| (*time, m.message)));
    }
    sent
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

    // check_invariants compared every vote of the two lives
    let sent = coda_sent(sim.trace(3), 0, 1);
    let (before, after): (Vec<_>, Vec<_>) = sent.into_iter().partition(|(t, _)| *t < crash);
    assert!(!before.is_empty(), "node 3 was inside Coda at the crash");
    for (_, message) in before {
        assert!(
            after.iter().any(|(_, again)| *again == message),
            "not re-sent after the restart: {message:?}"
        );
    }
    for id in [0, 1, 3] {
        let (_, _, metablock, path) = sim.commit(id, 0).expect("committed");
        assert_eq!(*metablock, sim.full_metablock(0), "node {id}");
        assert_ne!(*path, CommitPath::Fast);
    }
}

#[test]
fn eight_validators_with_f_byzantine_agree_on_the_full_metablock() {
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

fn root(lane: u8, variant: u8) -> Entry {
    Entry::Included(header(0, lane, variant).pid())
}

fn partial(lane: u8, variant: u8, reach: &[u64]) -> Root {
    Root {
        header: header(0, lane, variant),
        reach: reach.to_vec(),
        valid: true,
    }
}

// D-chorus-020. Lane 1 reaches validators 0 and 1. Validator 3 is Byzantine
// and claims a fast ⊥ for it without a quorum, which two negative votes make
// acceptable. So every node has a clean set that excludes the lane, complete
// before the one of the three fallback entries that includes it.
fn a_false_claim_of_exclusion(stakes: &[u64]) {
    let mut sim = Sim::with_stakes(stakes, 2);
    assert!(sim.is_small(&[0, 1]) && sim.is_small(&[2, 3]) && !sim.is_small(&[3]));
    assert!(sim.is_quorum(&[0, 1, 2]) && !sim.is_quorum(&[0, 1]));
    sim.drop = Box::new(|from, _, _| from == 3);
    sim.plan(0, 1, vec![partial(1, 0, &[0, 1])]);
    let d = deadline(0);
    sim.inject_vote(d, 3, &[0, 1, 2], &[root(0, 0), Entry::Excluded]);
    let claim = [
        PathEntry::Fast(root(0, 0)),
        PathEntry::Fast(Entry::Excluded),
    ];
    sim.inject_path(d + LATENCY, 3, &[0, 1, 2], &claim);
    sim.start();
    sim.run_until(deadline(6));
    sim.check_invariants();
    for id in 0..3 {
        assert_eq!(sim.adopted(id, 0, 1), Some(root(1, 0)), "node {id}");
        let (_, _, metablock, path) = sim.commit(id, 0).expect("committed");
        assert_eq!(*metablock, sim.full_metablock(0), "node {id}");
        assert_ne!(*path, CommitPath::Fast);
        assert!(sim.commit(id, 4).is_some(), "node {id} kept going");
    }
}

#[test]
fn a_false_claim_of_exclusion_does_not_exclude_a_lane() {
    a_false_claim_of_exclusion(&[1; 4]);
    a_false_claim_of_exclusion(&[4, 3, 4, 3]);
}

// Validator 0 proposes, leads view 1 and is Byzantine: it lets nodes 1 and 2
// adopt a root and node 3 adopt ⊥, and then it says nothing. The dummy view
// has no quorum for either, and view 1 no proposal.
fn a_split_with_an_offline_leader() -> Sim {
    let mut sim = Sim::new(4, 1);
    assert_eq!(sim.index(0), ValidatorIndex::new_unchecked(0));
    sim.drop = Box::new(|from, _, _| from == 0);
    sim.plan(0, 0, vec![partial(0, 0, &[0, 1])]);
    let d = deadline(0);
    sim.inject_vote(d, 0, &[1, 2], &[root(0, 0)]);
    sim.inject_vote(d, 0, &[3], &[Entry::Excluded]);
    let claim = [PathEntry::Fallback(root(0, 0))];
    sim.inject_path(d + LATENCY, 0, &[1, 2], &claim);
    sim
}

#[test]
fn coda_decides_in_view_one_with_its_leader_offline() {
    let mut sim = a_split_with_an_offline_leader();
    sim.start();
    sim.run_until(deadline(8));
    sim.check_invariants();
    assert_eq!(sim.adopted(1, 0, 0), Some(root(0, 0)));
    assert_eq!(sim.adopted(2, 0, 0), Some(root(0, 0)));
    assert_eq!(sim.adopted(3, 0, 0), Some(Entry::Excluded));
    for id in 1..4 {
        let (time, _, metablock, path) = sim.commit(id, 0).expect("committed");
        // the only value with support beyond f
        assert_eq!(*metablock, sim.full_metablock(0), "node {id}");
        assert_eq!(*path, CommitPath::Coda, "node {id}");
        let sent = coda_sent(sim.trace(id), 0, 0);
        let proposed = |m: &SlotCodaMessage| (m.step, m.view) == (Step::Proposal, 1);
        assert!(!sent.iter().any(|(_, m)| proposed(m)));
        // the quick timeout of 2Δ after entering the view, not the full 4Δ
        let first = |step, view| {
            let mut sent = sent.iter();
            sent.find(|(_, m)| (m.step, m.view) == (step, view))
                .map(|(time, _)| *time)
                .expect("sent")
        };
        let prepared = first(Step::Safe, 1);
        let voted = first(Step::Vote1, 1);
        assert!(voted >= prepared + DELTA * 2, "node {id}");
        assert!(*time < prepared + DELTA * 4, "node {id}");
        assert!(sim.commit(id, 3).is_some(), "node {id} kept going");
    }
}

fn completed_at(trace: &Trace, slot: u64) -> Option<Timestamp> {
    let completed = SlotLifecycle::Completed { slot: Slot(slot) };
    let mut lifecycle = trace.lifecycle.iter();
    let found = lifecycle.find(|(_, event)| *event == completed);
    found.map(|(time, _)| *time)
}

// deviation(P-fallback-on-demand). Validator 0 is Byzantine: its vote for
// the root of lane 0 reaches nodes 2 and 3, which hold the root, and its
// fast path vote for it reaches node 3 only; then it says nothing. Node 3
// finalizes on the fast path, alone: fewer than f + 1 correct validators
// did, so the halting gadget finalizes nobody. Nodes 1 and 2 need the
// fallback and start it at D + 2Δ, and it has a quorum only with node 3,
// which starts it when their first Coda messages arrive. All three halt,
// and the next window opens.
#[test]
fn a_validator_that_finalized_alone_joins_the_fallback_of_the_others() {
    let mut sim = Sim::new(4, 1);
    assert_eq!(sim.index(0), ValidatorIndex::new_unchecked(0));
    sim.drop = Box::new(|from, _, _| from == 0);
    sim.plan(0, 0, vec![partial(0, 0, &[0, 2, 3])]);
    let d = deadline(0);
    sim.inject_vote(d, 0, &[2, 3], &[root(0, 0)]);
    sim.inject_vote(d, 0, &[1], &[Entry::Excluded]);
    sim.inject_path(d + LATENCY, 0, &[3], &[PathEntry::Fast(root(0, 0))]);
    sim.start();
    sim.run_until(deadline(12));
    sim.check_invariants();

    let first_coda = |id| {
        let sent = coda_sent(sim.trace(id), 0, 0);
        sent.first().map(|(time, _)| *time).expect("took part")
    };
    let (fast, _, metablock, path) = sim.commit(3, 0).expect("committed");
    assert_eq!(*metablock, sim.full_metablock(0));
    assert_eq!(*path, CommitPath::Fast);
    for id in [1, 2] {
        let (_, _, metablock, path) = sim.commit(id, 0).expect("committed");
        assert_eq!(*metablock, sim.full_metablock(0), "node {id}");
        assert_eq!(*path, CommitPath::Coda, "node {id}");
        assert_eq!(first_coda(id), d + DELTA * 2, "node {id}");
    }
    // finalized before the adoption was due, and asked one latency after it
    assert!(*fast < d + DELTA * 2);
    assert_eq!(first_coda(3), d + DELTA * 2 + LATENCY);
    for id in 1..4 {
        assert_eq!(sim.adopted(id, 0, 0), Some(root(0, 0)), "node {id}");
        let halted = completed_at(sim.trace(id), 0).expect("halted");
        // the dummy view decides: three steps and Finalized after the request
        assert!(
            halted <= first_coda(3) + LATENCY * 4,
            "node {id}: {halted:?}"
        );
        assert!(sim.commit(id, 8).is_some(), "node {id} kept going");
    }
}

// deviation(P-fallback-on-demand). A stall of the whole network with the
// four slots of window 1 open: every validator casts its vote and hears
// nobody. The votes arrive after the heal, past D + 2Δ of every open slot:
// one call casts the path vote, the next finalizes on the fast path and
// finds the clean sets. Every validator finalizes so, nobody needs the
// fallback, and no Coda message is sent for any slot.
#[test]
fn a_full_stall_heals_without_a_coda_message() {
    let mut sim = Sim::new(4, 2);
    sim.start();
    let open = SLOTS_PER_WINDOW..2 * SLOTS_PER_WINDOW;
    let stalled = deadline(open.start).saturating_sub_delta(TimestampDelta::from_millis(40));
    sim.run_until(stalled);
    for id in 0..4 {
        for slot in open.clone() {
            let opened = SlotLifecycle::Opened {
                slot: Slot(slot),
                deadline: deadline(slot),
            };
            let mut lifecycle = sim.trace(id).lifecycle.iter();
            assert!(lifecycle.any(|(_, event)| *event == opened), "slot {slot}");
            assert!(sent_votes(sim.trace(id), slot).0.is_empty(), "slot {slot}");
        }
    }
    sim.drop = Box::new(|_, _, _| true);
    let healed = deadline(open.end) + DELTA * 40;
    sim.run_until(healed);
    for id in 0..4 {
        for slot in open.clone() {
            assert_eq!(sent_votes(sim.trace(id), slot).0.len(), 1, "slot {slot}");
            assert!(sim.commit(id, slot).is_none(), "slot {slot} is stalled");
        }
        let later = Slot(open.end);
        let mut lifecycle = sim.trace(id).lifecycle.iter();
        assert!(
            !lifecycle
                .any(|(_, e)| matches!(e, SlotLifecycle::Opened { slot, .. } if *slot >= later))
        );
    }
    sim.drop = Box::new(|_, _, _| false);
    sim.run_until(healed + INTERVAL * 20);
    sim.check_invariants();
    for id in 0..4 {
        for slot in 0..open.end + SLOTS_PER_WINDOW {
            let (_, _, metablock, path) = sim.commit(id, slot).expect("committed");
            // the next window opens too late for the proposals of its
            // first slot
            if slot < open.end {
                assert_eq!(*metablock, sim.full_metablock(slot), "slot {slot}");
            }
            assert_eq!(*path, CommitPath::Fast, "node {id}, slot {slot}");
            assert!(completed_at(sim.trace(id), slot).is_some(), "slot {slot}");
            for lane in 0..2 {
                let sent = coda_sent(sim.trace(id), slot, lane);
                assert!(sent.is_empty(), "node {id}, slot {slot}");
                assert_eq!(sim.adopted(id, slot, lane), None, "node {id}, slot {slot}");
            }
        }
    }
}

// Node 2 crashes at every stage of that fallback. check_invariants compares
// what it sent in its two lives.
#[test]
fn a_crash_anywhere_inside_coda_sends_no_conflicting_message() {
    let d = deadline(0);
    let mut inside = 0;
    for offset in (95..270).step_by(5) {
        let mut sim = a_split_with_an_offline_leader();
        let crash = d + TimestampDelta::from_millis(offset);
        let restart = crash + TimestampDelta::from_millis(35);
        sim.schedule_at(crash, Ev::Crash(2));
        sim.schedule_at(restart, Ev::Restart(2));
        sim.start();
        sim.run_until(deadline(12));
        sim.check_invariants();
        let sent = coda_sent(sim.trace(2), 0, 0);
        let (before, after): (Vec<_>, Vec<_>) = sent.into_iter().partition(|(t, _)| *t <= crash);
        for (_, message) in &before {
            assert!(
                after.iter().any(|(_, again)| again == message),
                "crash at D + {offset}: {message:?} is not repeated"
            );
        }
        let mut commits = sim.trace(2).commits.iter();
        let committed = commits.any(|c| c.1 == Slot(0) && c.0 <= crash);
        inside += usize::from(!before.is_empty() && !committed);
        for id in 1..4 {
            assert!(sim.commit(id, 0).is_some(), "crash at D + {offset}");
            assert!(sim.commit(id, 3).is_some(), "crash at D + {offset}");
        }
    }
    assert!(inside > 10, "only {inside} crashes hit a running fallback");
}

// Node 1 crashes at every stage of windows 1 and 2, from the agreement on the
// deadlines of window 1 on. check_invariants compares its two lives.
#[test]
fn a_crash_anywhere_in_later_windows_keeps_inputs_deadlines_and_votes() {
    let windows = 1..=2;
    // crashes that hit a running agreement, and an open window
    let (mut running, mut open) = (0, 0);
    // slot 1 is the last one the input to window 1 waits for
    let first = deadline(1);
    for offset in (0..1_100).step_by(7) {
        let mut sim = Sim::new(4, 2);
        let crash = first + TimestampDelta::from_millis(offset);
        sim.schedule_at(crash, Ev::Crash(1));
        sim.schedule_at(crash + TimestampDelta::from_millis(130), Ev::Restart(1));
        sim.start();
        sim.run_until(crash);
        let records: Vec<_> = windows
            .clone()
            .filter_map(|window| sim.window_record(1, window))
            .collect();
        running += usize::from(records.iter().any(|record| !record.halted));
        open += usize::from(records.iter().any(|record| record.halted));
        sim.run_until(deadline(20));
        sim.check_invariants();
        for window in windows.clone() {
            let slot = Slot(window * SLOTS_PER_WINDOW);
            let inputs = window_inputs(sim.trace(1), slot);
            // none if the others agreed while the node was behind
            assert!(inputs.len() <= 1, "crash at {crash:?}: inputs {inputs:?}");
        }
        for slot in 0..4 * SLOTS_PER_WINDOW {
            for id in 0..4 {
                let is_committed = sim.commit(id, slot).is_some();
                assert!(is_committed, "crash at {crash:?}: node {id} slot {slot}");
            }
            let (votes, path_votes) = sent_votes(sim.trace(1), slot);
            assert!(distinct(&votes) <= 1 && distinct(&path_votes) <= 1);
        }
    }
    assert!(running > 5 && open > 100, "{running} running, {open} open");
}

// `ids` crash together at `crash` and come back Δ later, without the data
// their DA held
fn restart_together(sim: &mut Sim, crash: Timestamp, ids: &[u64]) {
    for id in ids {
        sim.schedule_at(crash, Ev::Crash(*id));
        sim.schedule_at(crash + DELTA, Ev::Restart(*id));
    }
}

// every node commits `first` in slot 0 and every proposal of the slots after
fn check_recovered(sim: &Sim, first: &Metablock, case: &str) {
    sim.check_invariants();
    for id in 0..sim.n {
        for slot in 0..3 * SLOTS_PER_WINDOW {
            let expected = match slot {
                0 => first.clone(),
                _ => sim.full_metablock(slot),
            };
            let commit = sim.commit(id, slot);
            let (_, _, metablock, _) =
                commit.unwrap_or_else(|| panic!("{case}: node {id} did not commit slot {slot}"));
            assert_eq!(*metablock, expected, "{case}: node {id} slot {slot}");
        }
    }
}

// All validators crash together before anyone voted. The proposals are lost
// unless the nodes are back before they are disseminated, and the slot
// commits either way.
#[test]
fn a_restart_of_all_validators_before_the_votes_recovers() {
    let disseminated = deadline(0).saturating_sub_delta(TimestampDelta::from_millis(25));
    let (mut kept, mut lost) = (0, 0);
    for before in (0..=100).step_by(5) {
        let mut sim = Sim::new(4, 2);
        let crash = disseminated.saturating_sub_delta(TimestampDelta::from_millis(before));
        restart_together(&mut sim, crash, &[0, 1, 2, 3]);
        sim.start();
        sim.run_until(crash);
        for id in 0..4 {
            assert!(sent_votes(sim.trace(id), 0).0.is_empty(), "no vote yet");
        }
        sim.run_until(deadline(20));
        let first = if crash + DELTA < disseminated {
            kept += 1;
            sim.full_metablock(0)
        } else {
            lost += 1;
            Lanes::new(2, |_| Entry::Excluded)
        };
        check_recovered(&sim, &first, &format!("crash at {crash:?}"));
    }
    assert!(kept > 5 && lost > 5, "{kept} kept, {lost} lost");
}

// Two of four voted for the roots, too few for a fast entry. Nobody can get
// the data after the crash, so the bound of 2Δ excludes both lanes.
#[test]
fn a_restart_of_all_validators_with_votes_below_a_quorum_recovers() {
    let d = deadline(0);
    for before in (5..=20).step_by(5) {
        let mut sim = Sim::new(4, 2);
        sim.plan(0, 1, vec![partial(1, 0, &[0, 1])]);
        let crash = d.saturating_sub_delta(TimestampDelta::from_millis(before));
        restart_together(&mut sim, crash, &[0, 1, 2, 3]);
        sim.start();
        sim.run_until(crash);
        for id in 0..4 {
            let (votes, path_votes) = sent_votes(sim.trace(id), 0);
            assert_eq!(votes.len(), usize::from(id < 2), "node {id}");
            assert!(path_votes.is_empty(), "node {id}");
        }
        sim.run_until(deadline(20));
        let excluded = Lanes::new(2, |_| Entry::Excluded);
        check_recovered(&sim, &excluded, &format!("crash at D - {before}"));
    }
}

// All validators crash together once f+1 of them finalized: the metablock
// spreads by their Finalized, without any data.
#[test]
fn a_restart_of_all_validators_after_f_plus_one_finalized_recovers() {
    for finalizers in 2..=4 {
        let mut sim = Sim::new(4, 2);
        let crash = deadline(0) + TimestampDelta::from_millis(20);
        restart_together(&mut sim, crash, &[0, 1, 2, 3]);
        // until the crash only the first `finalizers` can finalize
        sim.drop = Box::new(move |_, to, message| match message {
            CadenceWireMsg::PathVote { .. } => to >= finalizers,
            CadenceWireMsg::Finalized { .. } => true,
            _ => false,
        });
        sim.start();
        sim.run_until(crash);
        sim.drop = Box::new(|_, _, _| false);
        for id in 0..4 {
            let is_finalized = sim.commit(id, 0).is_some();
            assert_eq!(is_finalized, id < finalizers, "node {id}");
        }
        sim.run_until(deadline(20));
        let full = sim.full_metablock(0);
        check_recovered(&sim, &full, &format!("{finalizers} finalized"));
        for id in finalizers..4 {
            let (_, _, _, path) = sim.commit(id, 0).expect("committed");
            assert_eq!(*path, CommitPath::HaltingGadget, "node {id}");
        }
    }
}

// All validators crash together inside the fallback, after everyone adopted:
// Coda needs no data, so the lane that reached only f+1 is still included.
#[test]
fn a_restart_of_all_validators_inside_coda_recovers() {
    let mut inside = 0;
    for offset in (100..=120).step_by(5) {
        let mut sim = Sim::new(4, 2);
        sim.plan(0, 1, vec![partial(1, 0, &[0, 1])]);
        let crash = deadline(0) + TimestampDelta::from_millis(offset);
        restart_together(&mut sim, crash, &[0, 1, 2, 3]);
        sim.start();
        sim.run_until(crash);
        for id in 0..4 {
            assert_eq!(sim.adopted(id, 0, 1), Some(root(1, 0)), "node {id}");
        }
        inside += usize::from((0..4).all(|id| sim.commit(id, 0).is_none()));
        sim.run_until(deadline(20));
        let full = sim.full_metablock(0);
        check_recovered(&sim, &full, &format!("crash at D + {offset}"));
    }
    assert!(inside > 0, "every crash came after the decision");
}

// Three of four crash together after every path vote and before they commit.
// Node 3 alone still has the data, whether it finalized before the crash or
// not. Its one Finalized is below f+1, so the first of the others to commit
// pulled the proposals from node 3.
#[test]
fn one_validator_that_kept_the_data_is_enough_to_recover_the_others() {
    for has_finalized in [false, true] {
        let mut sim = Sim::new(4, 2);
        let crash = deadline(0) + TimestampDelta::from_millis(20);
        restart_together(&mut sim, crash, &[0, 1, 2]);
        sim.drop = Box::new(move |_, to, message| {
            let is_path_vote = matches!(message, CadenceWireMsg::PathVote { .. });
            is_path_vote && !(has_finalized && to == 3)
        });
        sim.start();
        sim.run_until(crash);
        sim.drop = Box::new(|_, _, _| false);
        for id in 0..4 {
            assert_eq!(sent_votes(sim.trace(id), 0).1.len(), 1, "node {id}");
            let is_finalized = sim.commit(id, 0).is_some();
            assert_eq!(is_finalized, has_finalized && id == 3, "node {id}");
        }
        sim.run_until(deadline(20));
        let full = sim.full_metablock(0);
        let case = format!("node 3 kept the data, finalized: {has_finalized}");
        check_recovered(&sim, &full, &case);

        let first = (0..3)
            .map(|id| sim.commit(id, 0).expect("committed"))
            .min_by_key(|commit| commit.0)
            .unwrap();
        assert_eq!(first.3, CommitPath::Fast, "{case}");
        // the restart is past the first pull at D + Δ: a pull and its answer
        let pulled = crash + DELTA + LATENCY * 2;
        assert!(first.0 >= pulled, "{case}: {:?}", first.0);
    }
}

// As above, but nodes 0 and 1 are cut off from node 3 and hear of no
// Finalized. Their first pulls ask nodes that lost the data too; node 2 pulls
// it from node 3, and their next round, 2Δ after the first, from node 2.
#[test]
fn a_pull_is_repeated_until_a_holder_has_the_data_again() {
    let mut sim = Sim::new(4, 2);
    sim.lost_pulls = vec![(0, 3), (1, 3)];
    let crash = deadline(0) + TimestampDelta::from_millis(20);
    restart_together(&mut sim, crash, &[0, 1, 2]);
    sim.drop = Box::new(|_, _, message| matches!(message, CadenceWireMsg::PathVote { .. }));
    sim.start();
    sim.run_until(crash);
    sim.drop = Box::new(|from, to, message| {
        let is_finalized = matches!(message, CadenceWireMsg::Finalized { .. });
        to < 2 && message.slot() == Slot(0) && (from == 3 || is_finalized)
    });
    sim.run_until(deadline(3));
    sim.check_invariants();
    let restart = crash + DELTA;
    let (time, ..) = sim.commit(2, 0).expect("committed");
    assert!(*time < restart + DELTA * 2);
    for id in 0..2 {
        let (time, _, metablock, path) = sim.commit(id, 0).expect("committed");
        assert_eq!(*metablock, sim.full_metablock(0), "node {id}");
        assert_eq!(*path, CommitPath::Fast, "node {id}");
        assert_eq!(*time, restart + DELTA * 2 + LATENCY * 2, "node {id}");
    }
}

// Byzantine proposer 0 reaches validators 0, 1 and 2, serves no pull and tells
// nobody that it finalized. The relays to `cut_off` are lost, and validator 2
// loses its chunk in a restart at `crash`.
fn a_withholding_proposer_and_a_restarted_voter(cut_off: &[u64], crash: Timestamp) -> Sim {
    let mut sim = Sim::new(4, 1);
    sim.plan(0, 0, vec![partial(0, 0, &[0, 1, 2])]);
    let pid = header(0, 0, 0).pid();
    sim.lost_relays = cut_off.iter().map(|to| (pid, *to)).collect();
    sim.byzantine.push(0);
    sim.drop = Box::new(|from, _, message| {
        from == 0 && matches!(message, CadenceWireMsg::Finalized { .. })
    });
    restart_together(&mut sim, crash, &[2]);
    sim
}

// The chunks of validators 1 and 2 both reached validator 3, which had no
// signed header in time and voted ⊥. No voter that is left has two chunks, so
// the others need validator 3, which only its path vote names as a holder.
#[test]
fn a_path_voter_that_voted_bottom_serves_the_voters() {
    let crash = deadline(0) + TimestampDelta::from_millis(20);
    let mut sim = a_withholding_proposer_and_a_restarted_voter(&[1, 2], crash);
    let included = root(0, 0);
    sim.start();
    // the last moment before validator 2 is back
    sim.run_until(crash + TimestampDelta::from_millis(49));
    let lane = Lane::new_unchecked(0);
    for (id, voted) in [(1, included), (2, included), (3, Entry::Excluded)] {
        let record = sim.record(id, 0).expect("a record");
        let vote = record.vote.as_ref().map(|vote| vote[lane]);
        assert_eq!(vote, Some(voted), "node {id}");
        let path_vote = record.path_vote.as_ref().map(|vote| vote[lane]);
        assert_eq!(path_vote, Some(PathEntry::Fast(included)), "node {id}");
        assert!(sim.commit(id, 0).is_none(), "node {id}");
    }
    // from D + 2Δ on everyone is asked; the path vote names it before that
    let (slot, pid) = (Slot(0), header(0, 0, 0).pid());
    let path_voter = sim.index(3);
    let pin = sim.nodes[1].da.held(RootId { slot, lane: 0, pid }).pin;
    assert!(pin.is_some_and(|holders| holders.contains(path_voter)));
    sim.run_until(deadline(20));
    let full = sim.full_metablock(0);
    check_recovered(&sim, &full, "validator 3 decoded");
    // one Finalized is below f+1, so the second to commit had the data
    let mut commits: Vec<_> = (1..4).map(|id| sim.commit(id, 0).unwrap()).collect();
    commits.sort_by_key(|commit| commit.0);
    for commit in &commits[..2] {
        assert_eq!(commit.3, CommitPath::Fast);
    }
}

// Validator 3 hears the vote of validator 2 only after D + 2Δ, so it votes ⊥
// in both rounds, and decodes from the chunks of 1 and 2 after that. Then
// validator 2 restarts, and nothing says that validator 3 has the data.
#[test]
fn a_validator_that_decodes_after_voting_bottom_twice_serves_the_others() {
    let late = |offset| deadline(0) + TimestampDelta::from_millis(offset);
    let crash = late(190);
    let mut sim = a_withholding_proposer_and_a_restarted_voter(&[1, 2, 3], crash);
    let pulls_of = |by: u64| (0..4).map(move |to| (by, to));
    let silent = |from: u64, message: &CadenceWireMsg| {
        let is_late = matches!(
            message,
            CadenceWireMsg::Finalized { .. } | CadenceWireMsg::Coda { .. }
        );
        from == 0 && is_late
    };
    sim.lost_pulls = (1..4).flat_map(pulls_of).collect();
    sim.drop = Box::new(move |from, to, message| {
        let is_vote = matches!(message, CadenceWireMsg::Vote { .. });
        silent(from, message) || (is_vote && from == 2 && to == 3)
    });
    sim.start();
    sim.run_until(late(110));
    let lane = Lane::new_unchecked(0);
    let record = sim.record(3, 0).expect("a record");
    let vote = record.vote.as_ref().map(|vote| vote[lane]);
    assert_eq!(vote, Some(Entry::Excluded));
    let path_vote = record.path_vote.as_ref().map(|vote| vote[lane]);
    assert_eq!(path_vote, Some(PathEntry::Fallback(Entry::Excluded)));

    sim.drop = Box::new(move |from, _, message| silent(from, message));
    sim.lost_pulls = (1..3).flat_map(pulls_of).collect();
    sim.run_until(crash);
    sim.lost_pulls.clear();
    let (slot, pid) = (Slot(0), header(0, 0, 0).pid());
    for id in 1..4 {
        let held = sim.nodes[id].da.held(RootId { slot, lane: 0, pid });
        assert_eq!(held.is_decoded, id == 3, "node {id}");
    }
    sim.run_until(deadline(20));
    let full = sim.full_metablock(0);
    check_recovered(&sim, &full, "validator 3 decoded late");
}

// As above, but validator 3 never gets a second chunk: the correct validators
// share the chunk of validator 1, below f+1, and no pull may invent another.
#[test]
fn a_pull_brings_only_chunks_that_the_holder_has() {
    let crash = deadline(0) + TimestampDelta::from_millis(20);
    let mut sim = a_withholding_proposer_and_a_restarted_voter(&[1, 2, 3], crash);
    sim.start();
    sim.run_until(deadline(3));
    let (slot, pid) = (Slot(0), header(0, 0, 0).pid());
    for id in 1..4 {
        let held = sim.nodes[id].da.held(RootId { slot, lane: 0, pid });
        assert!(held.has_header && !held.is_decoded, "node {id}");
        assert_eq!(held.chunks_of, BTreeSet::from([1]), "node {id}");
    }
}

// The same run: the correct validators cannot decode the root they voted for.
#[test]
#[ignore = "F-da-replay: DA persists nothing, so one restarted voter can take the last chunk that made the root decodable, and slot 0 never commits"]
fn a_restarted_voter_does_not_stall_a_slot_whose_proposer_withholds() {
    let crash = deadline(0) + TimestampDelta::from_millis(20);
    let mut sim = a_withholding_proposer_and_a_restarted_voter(&[1, 2, 3], crash);
    sim.start();
    sim.run_until(crash);
    for id in 0..3 {
        let vote = sim.record(id, 0).and_then(|record| record.vote.as_ref());
        let entry = vote.map(|vote| vote[Lane::new_unchecked(0)]);
        assert_eq!(entry, Some(root(0, 0)), "node {id}");
    }
    sim.run_until(deadline(20));
    sim.check_invariants();
    let stuck: Vec<_> = (1..4)
        .filter(|id| sim.commit(*id, 0).is_none())
        .map(|id| {
            let lanes = &sim.nodes[id as usize].da.proposals;
            let held = lanes.get(&(Slot(0), 0)).into_iter().flatten();
            let chunks_of: Vec<_> = held.map(|held| held.chunks_of.clone()).collect();
            (id, chunks_of)
        })
        .collect();
    assert!(
        stuck.is_empty(),
        "validators that did not commit slot 0, with the owners of their chunks: {stuck:?}"
    );
}

// the distinct inputs of a node to the agreement on the window from `slot` on
fn window_inputs(trace: &Trace, slot: Slot) -> BTreeSet<Timestamp> {
    let inputs = trace.sent.iter().filter_map(|(_, message)| match message {
        CadenceWireMsg::Window {
            slot: of,
            message: WindowMessage::Coda(vote),
        } if *of == slot && vote.step == Step::Vote1 && vote.view == DUMMY_VIEW => Some(vote.value),
        _ => None,
    });
    inputs.collect()
}

// The Byzantine proposer 0 shows each correct node another picture: nodes 1
// and 2 adopt a root each, node 3 adopts ⊥. No input has support beyond f.
#[test]
fn a_lane_that_decides_empty_is_excluded() {
    let mut sim = Sim::new(4, 2);
    sim.drop = Box::new(|from, _, _| from == 0);
    let (a, b) = (root(0, 1), root(0, 2));
    let roots = vec![partial(0, 1, &[0, 1]), partial(0, 2, &[0, 2])];
    sim.plan(0, 0, roots);
    let d = deadline(0);
    let fallback = PathEntry::Fallback;
    let other = root(1, 0);
    for (to, entry) in [(1, a), (2, b), (3, Entry::Excluded)] {
        sim.inject_vote(d, 0, &[to], &[entry, other]);
        let path = [fallback(entry), PathEntry::Fast(other)];
        sim.inject_path(d + LATENCY, 0, &[to], &path);
    }
    sim.start();
    sim.run_until(deadline(8));
    sim.check_invariants();
    for (id, adopted) in [(1, a), (2, b), (3, Entry::Excluded)] {
        assert_eq!(sim.adopted(id, 0, 0), Some(adopted), "node {id}");
    }
    for id in 1..4 {
        let record = sim.record(id, 0).expect("a record");
        let coda = record.coda.as_ref().expect("a fallback");
        let decided = coda[Lane::new_unchecked(0)].decided.as_ref();
        // EMPTY itself, and not a decision for the input ⊥
        assert_eq!(decided, Some(&Choice::Empty), "node {id}");
        let (_, _, metablock, path) = sim.commit(id, 0).expect("committed");
        let entries: Vec<Entry> = metablock.iter().copied().collect();
        assert_eq!(entries, [Entry::Excluded, other], "node {id}");
        assert_eq!(*path, CommitPath::Coda, "node {id}");
        assert!(sim.commit(id, 3).is_some(), "node {id} kept going");
    }
}

// Everything a Byzantine validator can say in slot 0, at random times and to
// random validators.
fn inject_noise(sim: &mut Sim, rng: &mut Rng, from: u64) {
    let everyone: Vec<u64> = (0..sim.n).filter(|id| *id != from).collect();
    let d = deadline(0);
    let start = d.saturating_sub_delta(TimestampDelta::from_millis(40));
    let entry = |rng: &mut Rng, lane: u8| {
        // both proposals of lane 0, the proposal of the others, one that
        // nobody disseminated, or ⊥ (twice as likely)
        let options = [root(lane, 0), root(lane, 1), root(lane, 9)];
        let choice = rng.below(5) as usize;
        options.get(choice).copied().unwrap_or(Entry::Excluded)
    };
    for to in everyone {
        let after = |rng: &mut Rng, millis| start + TimestampDelta::from_millis(rng.below(millis));
        for _ in 0..2 {
            let entries: Vec<Entry> = (0..sim.num_lanes).map(|lane| entry(rng, lane)).collect();
            let time = after(rng, 100);
            sim.inject_vote(time, from, &[to], &entries);

            let entries: Vec<PathEntry> = (0..sim.num_lanes)
                .map(|lane| match rng.below(2) {
                    0 => PathEntry::Fast(entry(rng, lane)),
                    _ => PathEntry::Fallback(entry(rng, lane)),
                })
                .collect();
            let time = after(rng, 180);
            sim.inject_path(time, from, &[to], &entries);

            let metablock = Lanes::new(sim.num_lanes as usize, |lane: Lane| {
                entry(rng, usize::from(lane) as u8)
            });
            let slot = Slot(0);
            let time = after(rng, 300);
            sim.inject_at(
                time,
                from,
                &[to],
                CadenceWireMsg::Finalized { slot, metablock },
            );
        }
        for _ in 0..12 {
            let steps = [
                Step::Proposal,
                Step::Vote1,
                Step::Vote2,
                Step::Candidate,
                Step::Safe,
            ];
            // one lane more than there is
            let lane = rng.below(u64::from(sim.num_lanes) + 1) as u8;
            let value = match rng.below(4) {
                0 => Choice::Empty,
                _ => Choice::Value(entry(rng, lane.min(sim.num_lanes - 1))),
            };
            let message = CodaMessage {
                step: rng.pick(&steps),
                view: DUMMY_VIEW + rng.below(4),
                value,
            };
            let lane = Lane::new_unchecked(lane);
            let messages = vec![LaneMessage { lane, message }];
            let slot = Slot(0);
            let time = after(rng, 400);
            sim.inject_at(time, from, &[to], CadenceWireMsg::Coda { slot, messages });
        }
    }
}

struct Attack<'a> {
    stakes: &'a [u64],
    // includes proposer 0, which equivocates
    byzantine: &'a [u64],
    loss_percent: u64,
    // a correct validator that crashes in the slot and comes back
    restarts: Option<u64>,
}

fn run_attack(attack: &Attack, seed: u64) -> Sim {
    let mut rng = Rng(seed);
    let mut sim = Sim::with_stakes(attack.stakes, 3);
    assert!(!sim.is_small(attack.byzantine), "at most f");
    let byzantine = attack.byzantine.to_vec();
    sim.byzantine = byzantine.clone();
    sim.drop = Box::new(move |from, _, _| byzantine.contains(&from));
    // each validator gets one of the proposals of lane 0, both, or none
    let mut reach = [vec![0], vec![0]];
    for id in 1..sim.n {
        match rng.below(4) {
            0 => reach[0].push(id),
            1 => reach[1].push(id),
            2 => reach.iter_mut().for_each(|reach| reach.push(id)),
            _ => {}
        }
    }
    let mut roots = vec![partial(0, 0, &reach[0]), partial(0, 1, &reach[1])];
    roots[1].valid = rng.below(4) != 0;
    if rng.below(2) == 0 {
        roots.reverse();
    }
    sim.plan(0, 0, roots);
    for from in attack.byzantine {
        inject_noise(&mut sim, &mut rng, *from);
    }
    if let Some(id) = attack.restarts {
        let crash = deadline(0) + TimestampDelta::from_millis(rng.below(250));
        sim.schedule_at(crash, Ev::Crash(id));
        let restart = crash + TimestampDelta::from_millis(20 + rng.below(100));
        sim.schedule_at(restart, Ev::Restart(id));
    }
    let loss_percent = attack.loss_percent;
    sim.weather = Some(Weather { rng, loss_percent });
    sim.start();
    sim.run_until(deadline(25));
    sim.check_invariants();
    for id in (0..sim.n).filter(|id| !attack.byzantine.contains(id)) {
        for slot in 0..4 {
            assert!(
                sim.commit(id, slot).is_some(),
                "seed {seed}: node {id} is stuck in slot {slot}"
            );
        }
    }
    sim
}

const EQUAL: Attack = Attack {
    stakes: &[1; 7],
    byzantine: &[0, 6],
    loss_percent: 0,
    restarts: None,
};

// three validators, and less than a third of the stake; a fourth is heavy
const UNEQUAL: Attack = Attack {
    stakes: &[2, 6, 5, 4, 3, 2, 1],
    byzantine: &[0, 5, 6],
    loss_percent: 0,
    restarts: None,
};

#[test]
fn f_byzantine_validators_neither_split_nor_stall_nor_censor() {
    let mut paths = BTreeSet::new();
    for attack in [EQUAL, UNEQUAL] {
        for seed in 0..25 {
            let sim = run_attack(&attack, seed);
            let (_, _, metablock, path) = sim.commit(1, 0).unwrap();
            // the correct proposers reached everyone in a timely slot
            for lane in [1, 2] {
                let committed = metablock[Lane::new_unchecked(lane)];
                assert_eq!(committed, root(lane, 0), "seed {seed}");
            }
            let equivocated = metablock[Lane::new_unchecked(0)];
            assert_ne!(equivocated, root(0, 9), "seed {seed}");
            paths.insert((format!("{path:?}"), equivocated.is_included()));
        }
    }
    // the seeds reach both outcomes of the attacked lane, through Coda too
    assert!(paths.iter().any(|(_, included)| *included), "{paths:?}");
    assert!(paths.iter().any(|(_, included)| !*included), "{paths:?}");
    assert!(paths.iter().any(|(path, _)| path == "Coda"), "{paths:?}");
}

// Loss and a restart break the timing, so only safety and progress are left.
#[test]
fn an_attack_with_loss_and_a_restart_stays_safe_and_live() {
    for attack in [EQUAL, UNEQUAL] {
        let attack = Attack {
            loss_percent: 25,
            restarts: Some(2),
            ..attack
        };
        for seed in 100..120 {
            run_attack(&attack, seed);
        }
    }
}

// Unequal stakes. Every scenario checks agreement (check_invariants) and
// that the slots after the scenario's slot commit.

// Unit stakes are the default: a run with stake 1 each, given explicitly,
// is the run without stakes, event for event
#[test]
fn unit_stakes_reproduce_the_unweighted_run() {
    let run = |stakes: Option<&[u64]>| {
        let mut sim = Sim::with(8, 3, stakes);
        // an equivocating proposer, an f+1 lane, a silent and a restarted node
        let rivals = vec![
            Root {
                header: header(0, 0, 1),
                reach: vec![0, 1, 2],
                valid: true,
            },
            Root {
                header: header(0, 0, 2),
                reach: vec![3, 4, 5, 6, 7],
                valid: true,
            },
        ];
        sim.plan(0, 0, rivals);
        let lane = Root {
            header: header(1, 1, 0),
            reach: vec![0, 1, 2],
            valid: true,
        };
        sim.plan(1, 1, vec![lane]);
        sim.drop = Box::new(|from, _, _| from == 7);
        sim.schedule_at(deadline(1), Ev::Crash(6));
        sim.schedule_at(deadline(2), Ev::Restart(6));
        sim.start();
        sim.run_until(deadline(6));
        sim.check_invariants();
        assert!(sim.commit(0, 4).is_some());
        let traces: Vec<Trace> = sim.nodes.into_iter().map(|node| node.trace).collect();
        (sim.seq, traces)
    };
    assert!(run(None) == run(Some(&[1; 8])));
}

// Validator 0 holds just under a third of the stake and is silent: the
// others hold more than two thirds and commit on the fast path
#[test]
fn a_silent_validator_with_just_under_a_third_of_the_stake_keeps_the_fast_path() {
    let mut sim = Sim::with_stakes(&[32, 17, 17, 17, 17], 3);
    assert!(sim.stake(&[0]) * 3 < sim.stake(&[0, 1, 2, 3, 4]));
    sim.drop = Box::new(|from, _, _| from == 0);
    sim.start();
    sim.run_until(deadline(5));
    sim.check_invariants();
    for id in 0..5 {
        for slot in 0..3 {
            let (_, _, metablock, path) = sim.commit(id, slot).expect("committed");
            assert_eq!(
                *metablock,
                sim.full_metablock(slot),
                "node {id} slot {slot}"
            );
            assert_eq!(*path, CommitPath::Fast, "node {id} slot {slot}");
        }
    }
}

// Validator 0 holds two thirds of the stake. Lane 1's root reaches it alone:
// one holder, at most f by count, but more than a third of the stake, so it
// is a candidate that the light validators cannot outvote (their stake is a
// third). DA decodes it from the heavy holder, and Coda includes it.
#[test]
fn a_root_held_by_one_heavy_validator_decodes_and_is_included() {
    let mut sim = Sim::with_stakes(&[6, 1, 1, 1], 2);
    sim.plan(
        1,
        1,
        vec![Root {
            header: header(1, 1, 0),
            reach: vec![0],
            valid: true,
        }],
    );
    // a candidate, neither a quorum nor outvoted
    assert!(sim.is_small(&[0]) && !sim.is_quorum(&[0]));
    assert!(!sim.is_small(&[1, 2, 3]));
    sim.start();
    sim.run_until(deadline(6));
    sim.check_invariants();
    for id in 0..4 {
        let (_, _, metablock, path) = sim.commit(id, 1).expect("committed");
        assert_eq!(*metablock, sim.full_metablock(1), "node {id}");
        assert_ne!(*path, CommitPath::Fast, "node {id}");
        assert!(sim.commit(id, 4).is_some(), "node {id} kept going");
    }
}

// Four light validators crash at the start: more than f by count, less
// than a third of the stake. The heavy rest commits on the fast path.
#[test]
fn many_light_validators_crashing_keep_the_fast_path() {
    let mut sim = Sim::with_stakes(&[10, 10, 10, 1, 1, 1, 1], 3);
    let light = [3, 4, 5, 6];
    assert!(light.len() > (7 - 1) / 3 && !sim.is_small(&light));
    for id in light {
        sim.schedule_at(at(1), Ev::Crash(id));
    }
    sim.start();
    sim.run_until(deadline(5));
    sim.check_invariants();
    for id in 0..3 {
        for slot in 0..3 {
            let (_, _, metablock, path) = sim.commit(id, slot).expect("committed");
            assert_eq!(
                *metablock,
                sim.full_metablock(slot),
                "node {id} slot {slot}"
            );
            assert_eq!(*path, CommitPath::Fast, "node {id} slot {slot}");
        }
    }
}

// Proposer 0 equivocates: root A reaches the heavy validator 1 alone
// (one holder, more than a third of the stake), root B the three others.
// Both are candidates and decode; Coda picks one, the same at every node.
#[test]
fn an_equivocating_proposer_does_not_split_validators_of_unequal_stake() {
    let mut sim = Sim::with_stakes(&[2, 4, 2, 1], 2);
    let (a, b) = (header(0, 0, 1), header(0, 0, 2));
    let roots = vec![
        Root {
            header: a.clone(),
            reach: vec![1],
            valid: true,
        },
        Root {
            header: b.clone(),
            reach: vec![0, 2, 3],
            valid: true,
        },
    ];
    sim.plan(0, 0, roots);
    assert!(sim.is_small(&[1]) && sim.is_small(&[0, 2, 3]));
    sim.start();
    sim.run_until(deadline(6));
    sim.check_invariants();
    let lane = Lane::new_unchecked(0);
    let committed = sim.commit(0, 0).expect("committed").2[lane];
    assert!(
        [Entry::Included(a.pid()), Entry::Included(b.pid())].contains(&committed),
        "{committed:?}"
    );
    for id in 0..4 {
        let (_, _, _, path) = sim.commit(id, 0).expect("committed");
        assert_ne!(*path, CommitPath::Fast, "node {id}");
        assert!(sim.commit(id, 4).is_some(), "node {id} kept going");
    }
}
