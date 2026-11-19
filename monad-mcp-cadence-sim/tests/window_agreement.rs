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

//! The cadence conductor on the production ACS, one MVBA per window, under the dummy slot
//! consensus. A [`Probe`] around each conductor records it and plays the Byzantine validators.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::NonZeroU64,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use cadence::{
    CadenceMessage, CadenceWireMsg,
    conductor::{
        CadenceConductor, Conductor, ConductorConfig, ConductorMessage, ConductorOutput,
        DeadlineAgreementMessage,
        acs::{
            candidate_set::CandidateSet,
            mvba::{AcsContext, AcsMessage, MvbaAcs},
            submission::Submission,
            window_cert::WindowCertificate,
        },
    },
    message::{Outbound, Recipients},
    slot::{
        dummy::{DummySlotConsensus, DummySlotConsensusConfig},
        fallback::monad_mvba::MvbaMessage,
    },
    types::ValidatorData,
};
use monad_mcp_cadence::stub as cadence;
use monad_mcp_cadence_sim::{CadenceSwarmBuilder, SimMessage};
use monad_mcp_common::{
    Slot, Timestamp, TimestampDelta, WindowId,
    stub::{KeyPair, NodeId, Stake},
};
use monad_sim::Time;
use monad_sim_swarm::Network;

const SLOTS_PER_WINDOW: u64 = 10; // W
const SYNC_BOUNDARY_SLOTS: u64 = 5; // p
const SLOT_INTERVAL: TimestampDelta = TimestampDelta::from_millis(100); // tau
const DELTA: TimestampDelta = TimestampDelta::from_millis(50);
const LATENCY: Duration = Duration::from_millis(10);
const GENESIS_DEADLINE: Timestamp = Timestamp::from_millis(100);

type Inner = CadenceConductor<MvbaAcs>;
type Wire = SimMessage<CadenceWireMsg<DummySlotConsensus, Probe>>;

fn config() -> ConductorConfig {
    let slots_per_window = NonZeroU64::new(SLOTS_PER_WINDOW).unwrap();
    ConductorConfig::new(
        slots_per_window,
        NonZeroU64::new(SYNC_BOUNDARY_SLOTS).unwrap(),
        SLOT_INTERVAL,
        GENESIS_DEADLINE,
        slots_per_window, // one window behind triggers a cap jump
        DELTA,
    )
    .unwrap()
}

fn window_length() -> TimestampDelta {
    config().window_length().unwrap()
}

fn validator_data(n: u64) -> Arc<ValidatorData> {
    use monad_mcp_common::spec::KeyPair as _;

    let validators = (0..n).map(NodeId::dummy).collect::<Vec<_>>();
    let valset = validators.iter().map(|id| (*id, Stake::from(1))).collect();
    let mapping = validators
        .iter()
        .map(|id| (*id, id.keypair().pubkey()))
        .collect();
    Arc::new(ValidatorData::new(valset, mapping))
}

fn ms(millis: u64) -> Time {
    Time(i128::from(millis) * 1_000_000)
}

fn at_ms(millis: u64) -> Timestamp {
    Timestamp::from_millis(millis)
}

/// First deadline of `window` on the genesis-anchored schedule
fn natural(window: u64) -> Timestamp {
    GENESIS_DEADLINE
        .checked_add_deltas(window_length(), window)
        .unwrap()
}

fn first_slot(window: u64) -> Slot {
    Slot(window * SLOTS_PER_WINDOW)
}

/// What a validator's conductor did, as the test reads it back
#[derive(Clone, Default)]
struct Trace {
    /// Every slot opened, in order: when, and its deadline
    opened: Vec<(Slot, Timestamp, Timestamp)>,
    closed: Vec<(Timestamp, Slot)>,
    certs_in: Vec<(Timestamp, WindowId)>,
    requests: Vec<Timestamp>,
    /// Its own estimate per window, as first broadcast
    estimates: BTreeMap<WindowId, Timestamp>,
    mvba_sent: BTreeMap<WindowId, usize>,
    commit_views: BTreeMap<WindowId, BTreeSet<u64>>,
    /// Its proposals as a window MVBA leader, by window and view: the
    /// submitter and deadline of each submission in the set
    proposals: BTreeMap<(WindowId, u64), Vec<(usize, Timestamp)>>,
}

impl Trace {
    /// The window's first deadline, as the slots opened from its certificate
    /// say. Every opened slot of the window must agree with it
    fn first_deadline(&self, window: u64) -> Option<Timestamp> {
        let mut implied = self
            .opened
            .iter()
            .filter(|(slot, _, _)| slot.get() / SLOTS_PER_WINDOW == window)
            .map(|(slot, _, deadline)| {
                let offset = SLOT_INTERVAL.checked_mul(slot.get() % SLOTS_PER_WINDOW);
                deadline.saturating_sub_delta(offset.unwrap())
            });
        let first = implied.next()?;
        assert!(implied.all(|other| other == first), "window {window}");
        Some(first)
    }

    /// When the conductor opened `slot`, if it did
    fn opened_at(&self, slot: Slot) -> Option<Timestamp> {
        self.opened
            .iter()
            .find(|(opened, _, _)| *opened == slot)
            .map(|(_, at, _)| *at)
    }

    /// The slots opened with their deadline already passed
    fn expired(&self) -> Vec<Slot> {
        self.opened
            .iter()
            .filter(|(_, at, deadline)| at > deadline)
            .map(|(slot, _, _)| *slot)
            .collect()
    }
}

/// How a validator's conductor deviates from the protocol
#[derive(Clone)]
enum Behaviour {
    Correct,
    /// Its conductor's clock runs this far ahead of the network's
    ClockAhead(TimestampDelta),
    /// Each peer gets its own signed estimate: the one this returns for the
    /// honest submission
    Equivocate(fn(NodeId, &Submission) -> Timestamp),
    /// Once it holds window 1, asks for its certificate and sends every peer
    /// forged certificates for window 2 made from it
    Forge {
        asked: bool,
        forged: bool,
    },
}

/// A validator's conductor, recorded into a shared [`Trace`]
struct Probe {
    id: NodeId,
    key: KeyPair,
    peers: Vec<NodeId>,
    inner: Inner,
    behaviour: Behaviour,
    now: Timestamp,
    trace: Arc<Mutex<Trace>>,
    outputs: VecDeque<ConductorOutput<Self>>,
}

impl Probe {
    fn new(id: NodeId, n: u64, behaviour: Behaviour, trace: Arc<Mutex<Trace>>) -> Self {
        use monad_mcp_cadence::spec::validator::ValidatorData as _;

        let config = config();
        let validators = validator_data(n);
        let context = AcsContext {
            delta: config.delta(),
            retransmit_interval: config.submission_retransmit_interval(),
            window_length: config.window_length().unwrap(),
            self_index: validators.index_of(&id),
            key: Arc::new(id.keypair()),
            validator_data: validators.clone(),
        };
        Self {
            id,
            key: id.keypair(),
            peers: (0..n).map(NodeId::dummy).collect(),
            inner: Inner::genesis(config, validators, context).unwrap(),
            behaviour,
            now: Timestamp::GENESIS,
            trace,
            outputs: VecDeque::new(),
        }
    }

    /// The time the wrapped conductor reads
    fn local(&self, at: Timestamp) -> Timestamp {
        match self.behaviour {
            Behaviour::ClockAhead(ahead) => at + ahead,
            _ => at,
        }
    }

    fn record(&self) -> MutexGuard<'_, Trace> {
        self.trace.lock().expect("not poisoned")
    }

    fn drain(&mut self) {
        while let Some(output) = self.inner.poll() {
            self.observe(&output);
            match output {
                ConductorOutput::Send(outbound) => self.send(outbound),
                ConductorOutput::ScheduleAlarm(due, alarm) => {
                    let due = match self.behaviour {
                        Behaviour::ClockAhead(ahead) => due.saturating_sub_delta(ahead),
                        _ => due,
                    };
                    self.outputs
                        .push_back(ConductorOutput::ScheduleAlarm(due, alarm));
                }
                ConductorOutput::OpenSlots(slots) => {
                    self.outputs.push_back(ConductorOutput::OpenSlots(slots));
                }
                ConductorOutput::CloseSlots { cap } => {
                    self.outputs.push_back(ConductorOutput::CloseSlots { cap });
                }
            }
        }
    }

    // to every validator, this one included, as a broadcast goes
    fn send_to_everyone(&mut self, message: <Self as Conductor>::Message) {
        let outbound = Outbound {
            to: Recipients::Nodes(self.peers.clone()),
            message,
            qos: Default::default(),
        };
        self.outputs.push_back(ConductorOutput::Send(outbound));
    }

    fn send(&mut self, outbound: Outbound<<Self as Conductor>::Message>) {
        let Behaviour::Equivocate(estimate) = self.behaviour else {
            self.outputs.push_back(ConductorOutput::Send(outbound));
            return;
        };
        // an instance sends a submission only as its own broadcast
        let ConductorMessage::DeadlineAgreement(DeadlineAgreementMessage {
            window,
            acs_message: AcsMessage::Submission(honest),
        }) = &outbound.message
        else {
            self.outputs.push_back(ConductorOutput::Send(outbound));
            return;
        };
        for peer in self.peers.iter().filter(|peer| **peer != self.id) {
            let submission = Submission::new_signed(
                *window,
                honest.submitter,
                honest.prev_deadline,
                estimate(*peer, honest),
                &self.key,
            );
            let message = ConductorMessage::DeadlineAgreement(DeadlineAgreementMessage {
                window: *window,
                acs_message: AcsMessage::Submission(submission),
            });
            let outbound = Outbound {
                to: Recipients::Node(*peer),
                message,
                qos: Default::default(),
            };
            self.outputs.push_back(ConductorOutput::Send(outbound));
        }
    }

    fn observe(&self, output: &ConductorOutput<Inner>) {
        let now = self.now;
        let mut trace = self.record();
        match output {
            ConductorOutput::OpenSlots(slots) => {
                for (slot, deadline) in slots {
                    trace.opened.push((*slot, now, *deadline));
                }
            }
            ConductorOutput::CloseSlots { cap } => trace.closed.push((now, *cap)),
            ConductorOutput::Send(Outbound {
                message: ConductorMessage::WindowCertRequest,
                ..
            }) => {
                trace.requests.push(now);
            }
            ConductorOutput::Send(Outbound {
                message: ConductorMessage::DeadlineAgreement(message),
                ..
            }) => {
                let window = message.window;
                match &message.acs_message {
                    AcsMessage::Submission(own) => {
                        trace.estimates.entry(window).or_insert(own.deadline);
                    }
                    AcsMessage::Mvba(mvba) => {
                        *trace.mvba_sent.entry(window).or_default() += 1;
                        match mvba {
                            MvbaMessage::Commit(vote) => {
                                let views = trace.commit_views.entry(window).or_default();
                                views.insert(vote.scope.view.get());
                            }
                            MvbaMessage::PrePrepare(proposal) => {
                                let set = proposal.value.submissions().iter();
                                let set = set.map(|s| (s.submitter.get(), s.deadline)).collect();
                                trace.proposals.insert((window, proposal.view.get()), set);
                            }
                            _ => {}
                        }
                    }
                }
            }
            ConductorOutput::Send(_) | ConductorOutput::ScheduleAlarm(..) => {}
        }
    }

    fn holds_window_one(&self) -> bool {
        self.record().opened_at(first_slot(1)).is_some()
    }

    /// The genuine certificate relabelled for the next window, and the same
    /// with every estimate moved one window on, as window 2's would be
    fn forgeries(genuine: &WindowCertificate) -> [WindowCertificate; 2] {
        let next = WindowId(genuine.window.get() + 1);
        let relabelled = WindowCertificate {
            window: next,
            ..genuine.clone()
        };
        let moved = genuine
            .set
            .submissions()
            .iter()
            .map(|submission| Submission {
                window: next,
                prev_deadline: submission.prev_deadline + window_length(),
                deadline: submission.deadline + window_length(),
                ..submission.clone()
            });
        let moved = WindowCertificate {
            window: next,
            set: CandidateSet::new(moved.collect()),
            commit_qc: genuine.commit_qc.clone(),
        };
        [moved, relabelled]
    }
}

impl Conductor for Probe {
    type Alarm = <Inner as Conductor>::Alarm;
    type Message = <Inner as Conductor>::Message;

    fn handle_message(&mut self, at: Timestamp, sender: NodeId, message: Self::Message) {
        self.now = at;
        if let ConductorMessage::WindowCert(certificate) = &message {
            self.record().certs_in.push((at, certificate.window));
            if let Behaviour::Forge { forged, .. } = &mut self.behaviour
                && !*forged
                && certificate.window == WindowId(1)
            {
                *forged = true;
                for forgery in Self::forgeries(certificate) {
                    self.send_to_everyone(ConductorMessage::WindowCert(forgery));
                }
            }
        }
        self.inner.handle_message(self.local(at), sender, message);
        self.drain();
    }

    fn handle_alarm(&mut self, at: Timestamp, alarm: Self::Alarm) {
        self.now = at;
        self.inner.handle_alarm(self.local(at), alarm);
        self.drain();
    }

    fn handle_slot_finalization(&mut self, at: Timestamp, slot: Slot) {
        self.now = at;
        let holds_window_one = self.holds_window_one();
        if let Behaviour::Forge { asked, .. } = &mut self.behaviour
            && !*asked
            && holds_window_one
        {
            *asked = true;
            self.send_to_everyone(ConductorMessage::WindowCertRequest);
        }
        self.inner.handle_slot_finalization(self.local(at), slot);
        self.drain();
    }

    fn poll(&mut self) -> Option<ConductorOutput<Self>> {
        // the genesis window's slots wait in the wrapped conductor
        self.drain();
        self.outputs.pop_front()
    }
}

/// A finished run: each validator's trace and finalized slots
struct Run {
    traces: BTreeMap<NodeId, Trace>,
    finalized: BTreeMap<NodeId, Vec<Slot>>,
}

impl Run {
    /// `n` validators of equal stake until `until`; every validator votes on
    /// every slot and a slot finalizes at a supermajority of votes
    fn new(
        n: u64,
        network: Network<NodeId, Wire>,
        behaviour: impl Fn(NodeId) -> Behaviour,
        until: Timestamp,
    ) -> Self {
        let quorum = (n - (n - 1) / 3) as usize;
        let mut builder = CadenceSwarmBuilder::<DummySlotConsensus, Probe>::new();
        builder.set_network(network);
        builder.set_validators(validator_data(n));

        let mut traces = BTreeMap::new();
        for id in (0..n).map(NodeId::dummy) {
            let trace = Arc::new(Mutex::new(Trace::default()));
            traces.insert(id, trace.clone());
            let probe = Probe::new(id, n, behaviour(id), trace);
            let slot_config = DummySlotConsensusConfig { quorum };
            builder.add_node(id, probe, slot_config, Arc::new(id.keypair()));
        }

        let mut swarm = builder.build();
        swarm.run_until(until);

        let finalized = traces
            .keys()
            .map(|id| (*id, swarm.log().get_finalized_slots(*id)))
            .collect();
        let traces = traces
            .into_iter()
            .map(|(id, trace)| (id, trace.lock().expect("not poisoned").clone()))
            .collect();
        Self { traces, finalized }
    }

    fn trace(&self, node: u64) -> &Trace {
        &self.traces[&NodeId::dummy(node)]
    }

    /// The window's first deadline, the same at each of `nodes`
    fn first_deadline(&self, nodes: &[u64], window: u64) -> Timestamp {
        let deadlines: BTreeSet<_> = nodes
            .iter()
            .map(|node| {
                self.trace(*node)
                    .first_deadline(window)
                    .unwrap_or_else(|| panic!("node {node} opened nothing of window {window}"))
            })
            .collect();
        assert_eq!(deadlines.len(), 1, "window {window}: {deadlines:?}");
        deadlines.into_iter().next().unwrap()
    }

    /// Each node opens each slot once, and nodes that open a slot agree on
    /// its deadline
    fn assert_one_schedule(&self, nodes: &[u64]) {
        let mut deadlines: BTreeMap<Slot, Timestamp> = BTreeMap::new();
        for node in nodes {
            let mut seen = BTreeSet::new();
            for (slot, _, deadline) in &self.trace(*node).opened {
                assert!(seen.insert(*slot), "node {node} opened {slot:?} twice");
                let agreed = deadlines.entry(*slot).or_insert(*deadline);
                assert_eq!(agreed, deadline, "node {node} on {slot:?}");
            }
        }
    }

    /// The views any of `nodes` sent a commit vote in for `window`
    fn commit_views(&self, nodes: &[u64], window: u64) -> BTreeSet<u64> {
        let window = WindowId(window);
        nodes
            .iter()
            .flat_map(|node| self.trace(*node).commit_views.get(&window))
            .flatten()
            .copied()
            .collect()
    }

    /// The set the window decided: the leader's proposal in the one view
    /// commit votes were sent in
    fn certified_set(&self, nodes: &[u64], window: u64) -> Vec<(usize, Timestamp)> {
        let views = self.commit_views(nodes, window);
        assert_eq!(views.len(), 1, "window {window} committed in {views:?}");
        let key = (WindowId(window), *views.first().unwrap());
        self.traces
            .values()
            .find_map(|trace| trace.proposals.get(&key))
            .unwrap_or_else(|| panic!("no proposal for {key:?}"))
            .clone()
    }

    /// The estimates `nodes` submitted for `window`
    fn estimates(&self, nodes: &[u64], window: u64) -> Vec<Timestamp> {
        nodes
            .iter()
            .map(|node| self.trace(*node).estimates[&WindowId(window)])
            .collect()
    }

    fn finalized(&self, node: u64) -> &[Slot] {
        &self.finalized[&NodeId::dummy(node)]
    }
}

fn is_agreement(message: &Wire) -> bool {
    matches!(
        message,
        SimMessage::Cadence(CadenceMessage::Conductor(
            ConductorMessage::DeadlineAgreement(_)
        ))
    )
}

fn all(n: u64) -> Vec<u64> {
    (0..n).collect()
}

#[test]
fn the_config_fits_the_timing_budget() {
    // the plan's four conditions on its good-case estimates: ACS 5 delta, slot completion 3 delta
    let (delta, tau) = (DELTA.as_nanos(), SLOT_INTERVAL.as_nanos());
    let (acs_latency, open_to_complete) = (5 * delta, 3 * delta);
    let before_ready = (SYNC_BOUNDARY_SLOTS - 1) * tau;
    assert!(before_ready + open_to_complete + acs_latency <= SLOTS_PER_WINDOW * tau);
    assert!(before_ready + open_to_complete <= (SLOTS_PER_WINDOW - 1) * tau);
    assert!(delta < acs_latency);
    assert!(delta + acs_latency <= before_ready);
}

#[test]
fn windows_on_time_keep_the_natural_spacing() {
    let run = Run::new(
        4,
        Network::reliable(LATENCY),
        |_| Behaviour::Correct,
        at_ms(5_100),
    );
    let nodes = all(4);

    // on-time windows propose prev + W * tau, so first deadlines are one window apart
    run.assert_one_schedule(&nodes);
    for window in 0..=5 {
        assert_eq!(run.first_deadline(&nodes, window), natural(window));
    }
    for window in 1..=5 {
        assert_eq!(run.commit_views(&nodes, window), BTreeSet::from([1]));
    }
    for node in &nodes {
        let trace = run.trace(*node);
        assert!(trace.expired().is_empty(), "node {node}");
        assert_eq!(run.finalized(*node), (0..50).map(Slot).collect::<Vec<_>>());
    }
}

#[test]
fn a_late_window_slips_once_to_one_certified_deadline() {
    // the votes on window 1's sync boundary slot (deadline 1500) reach
    // validator i 600 + 20 i ms late, past window 2's natural first deadline
    let network = Network::with_link_latency(|link, _| {
        if (ms(1_450)..ms(1_550)).contains(&link.now) {
            Duration::from_millis(600 + 20 * u64::from(link.to))
        } else {
            LATENCY
        }
    })
    .min_latency(LATENCY);
    let run = Run::new(4, network, |_| Behaviour::Correct, at_ms(4_500));
    let nodes = all(4);
    run.assert_one_schedule(&nodes);

    assert_eq!(run.first_deadline(&nodes, 1), natural(1));
    // a late readiness proposes now + delta, and every validator installs one median of those
    let slipped = run.first_deadline(&nodes, 2);
    assert!(slipped > natural(2), "{slipped:?}");
    let estimates = run.estimates(&nodes, 2);
    let (earliest, latest) = (
        *estimates.iter().min().unwrap(),
        *estimates.iter().max().unwrap(),
    );
    assert!(earliest < latest, "{estimates:?}");
    assert!((earliest..=latest).contains(&slipped), "{slipped:?}");
    // equal stakes: the lower median of the certified set's estimates
    let set = run.certified_set(&nodes, 2);
    let mut certified: Vec<_> = set.into_iter().map(|(_, deadline)| deadline).collect();
    certified.sort();
    assert_eq!(slipped, certified[(certified.len() - 1) / 2]);

    // later windows keep one window length from the slipped deadline
    assert_eq!(run.first_deadline(&nodes, 3), slipped + window_length());
    assert_eq!(
        run.first_deadline(&nodes, 4),
        slipped + window_length() + window_length()
    );
    for node in &nodes {
        assert!(run.finalized(*node).contains(&Slot(39)), "node {node}");
    }
}

#[test]
fn a_validator_that_missed_the_agreement_installs_the_served_certificate() {
    // validator 3 finalizes the slots and submits, but no agreement message
    // to or from it arrives while the others decide window 1
    let late = NodeId::dummy(3);
    let network = Network::reliable(LATENCY).drop_if(move |link, message| {
        (ms(400)..ms(800)).contains(&link.now)
            && (link.from == late || link.to == late)
            && is_agreement(message)
    });
    let run = Run::new(4, network, |_| Behaviour::Correct, at_ms(3_100));
    let nodes = all(4);
    run.assert_one_schedule(&nodes);

    let trace = run.trace(3);
    assert!(!trace.mvba_sent.contains_key(&WindowId(1)));
    // a peer past the window answers the late validator's own submission with its certificate
    let (served_at, window) = trace.certs_in[0];
    assert_eq!(window, WindowId(1));
    assert!(served_at >= at_ms(800), "{served_at:?}");
    assert!(trace.requests.iter().all(|at| *at > served_at));

    assert_eq!(trace.opened_at(first_slot(1)), Some(served_at));
    for window in 0..=2 {
        assert_eq!(run.first_deadline(&nodes, window), natural(window));
    }
    assert!(trace.expired().is_empty());
    assert_eq!(run.finalized(3), (0..30).map(Slot).collect::<Vec<_>>());
}

#[test]
fn a_validator_behind_by_a_cap_jump_opens_nothing_before_a_certificate() {
    // validator 3 hears nothing until 1150: by then the others' cap is past
    // window 1's first slot, beyond the windows it has open
    let laggard = 3;
    let partition = ms(0)..ms(1_150);
    let network = Network::reliable(LATENCY).partition(partition, [[NodeId::dummy(laggard)]]);
    let run = Run::new(4, network, |_| Behaviour::Correct, at_ms(3_100));
    run.assert_one_schedule(&all(4));

    let trace = run.trace(laggard);
    let (jumped_at, cap) = trace.closed[0];
    assert!(cap > first_slot(1), "{cap:?}");
    let (installed_at, _) = trace.certs_in[0];
    // a cap jump closes slots and requests a certificate; only the certificate opens slots
    assert!(trace.requests.contains(&jumped_at));
    for (slot, at, _) in &trace.opened {
        assert!(
            *slot < first_slot(1) || *at >= installed_at,
            "{slot:?} at {at:?}"
        );
    }
    assert_eq!(trace.opened_at(cap), Some(installed_at));
    assert_eq!(trace.opened_at(Slot(cap.get() - 1)), None);
    for window in 1..=2 {
        assert_eq!(run.first_deadline(&all(4), window), natural(window));
    }
    let finalized = run.finalized(laggard);
    assert_eq!(finalized, (cap.get()..30).map(Slot).collect::<Vec<_>>());
}

#[test]
fn a_byzantine_minority_cannot_move_the_certified_deadline() {
    // of 7: window 1's first leader 2 runs 10 s ahead; 0, in every lowest-submitter set,
    // sends 1 and 3 an estimate below rule 6 and two different late ones to the rest
    let (equivocator, ahead) = (0, 2);
    let behaviour = |id: NodeId| match u64::from(id) {
        0 => Behaviour::Equivocate(|peer, honest| match u64::from(peer) {
            1 | 3 => (honest.prev_deadline + window_length()).saturating_sub_delta(SLOT_INTERVAL),
            5 => honest.deadline + TimestampDelta::from_millis(3_000),
            _ => honest.deadline + TimestampDelta::from_millis(1_000),
        }),
        2 => Behaviour::ClockAhead(TimestampDelta::from_millis(10_000)),
        _ => Behaviour::Correct,
    };
    let run = Run::new(7, Network::reliable(LATENCY), behaviour, at_ms(5_100));
    let correct = [1, 3, 4, 5, 6];
    run.assert_one_schedule(&correct);

    let mut equivocations_certified = 0;
    for window in 1..=4 {
        // a minority holds under half of any valid set's stake, so the median is a correct estimate
        let estimates = run.estimates(&correct, window);
        let certified = run.first_deadline(&correct, window);
        let earliest = *estimates.iter().min().unwrap();
        let latest = *estimates.iter().max().unwrap();
        assert!((earliest..=latest).contains(&certified), "window {window}");

        // rule 6: no certified estimate lies below the previous first deadline plus a window
        let earliest_allowed = run.first_deadline(&correct, window - 1) + window_length();
        let set = run.certified_set(&all(7), window);
        assert!(
            set.iter()
                .all(|(_, deadline)| *deadline >= earliest_allowed)
        );

        let honest = run.trace(equivocator).estimates[&WindowId(window)];
        let equivocated = |(submitter, deadline): &(usize, Timestamp)| {
            *submitter == equivocator as usize && *deadline != honest
        };
        equivocations_certified += set.iter().filter(|entry| equivocated(entry)).count();
    }
    // certified sets held the equivocator's differing estimates, and one certificate still holds
    assert!(equivocations_certified > 0);

    // the clock-ahead leader certified its own late estimate, and it moved nothing
    let set = run.certified_set(&all(7), 1);
    let late = run.trace(ahead).estimates[&WindowId(1)];
    assert!(set.contains(&(ahead as usize, late)), "{set:?}");
    assert!(late > natural(1) + window_length());
    assert_eq!(run.first_deadline(&correct, 1), natural(1));
}

#[test]
fn a_silent_first_leader_still_yields_one_certificate() {
    // validator 2 leads window 1's first view; its view-1 proposals never arrive
    let leader = NodeId::dummy(2);
    let network = Network::reliable(LATENCY).drop_if(move |link, message| {
        let SimMessage::Cadence(CadenceMessage::Conductor(ConductorMessage::DeadlineAgreement(
            message,
        ))) = message
        else {
            return false;
        };
        let AcsMessage::Mvba(MvbaMessage::PrePrepare(proposal)) = &message.acs_message else {
            return false;
        };
        link.from == leader && proposal.view.get() == 1
    });
    let run = Run::new(4, network, |_| Behaviour::Correct, at_ms(3_100));
    let nodes = all(4);
    run.assert_one_schedule(&nodes);

    // the view times out and the next leader's proposal decides
    assert_eq!(run.commit_views(&nodes, 1), BTreeSet::from([2]));
    assert_eq!(run.commit_views(&nodes, 2), BTreeSet::from([1]));
    let certified = run.first_deadline(&nodes, 1);
    assert_eq!(run.first_deadline(&nodes, 2), certified + window_length());
    for node in &nodes {
        assert_eq!(run.finalized(*node), (0..30).map(Slot).collect::<Vec<_>>());
    }
}

#[test]
fn a_forged_certificate_installs_nothing() {
    let forger = NodeId::dummy(3);
    let behaviour = move |id| {
        if id == forger {
            Behaviour::Forge {
                asked: false,
                forged: false,
            }
        } else {
            Behaviour::Correct
        }
    };
    let run = Run::new(4, Network::reliable(LATENCY), behaviour, at_ms(3_600));
    let nodes = all(4);
    run.assert_one_schedule(&nodes);

    for node in [0, 1, 2] {
        let trace = run.trace(node);
        let forged: Vec<_> = trace
            .certs_in
            .iter()
            .filter(|(_, window)| *window == WindowId(2))
            .map(|(at, _)| *at)
            .collect();
        let installed = trace.opened_at(first_slot(2)).unwrap();
        assert_eq!(forged.len(), 2, "node {node}");
        assert!(forged.iter().all(|at| *at < installed), "node {node}");
        // a certificate that does not verify installs nothing
        assert!(trace.opened.iter().all(|(_, at, _)| !forged.contains(at)));
    }
    for window in 0..=3 {
        assert_eq!(run.first_deadline(&nodes, window), natural(window));
    }
}
