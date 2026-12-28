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

//! A byzantine node misusing data availability: corrupt relays, refused or flooded pulls,
//! empty proposals, misplaced headers and pumped repeats, each with its control.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use bytes::Bytes;
use monad_mcp_common::spec::ProposalHeader as _;
use monad_mcp_ledger::{decode_sealed_batch, encode_batch};
use monad_mcp_node::{
    common::NodeCredential,
    da::{Chunk, ChunksSubset, FirstHopDissemination},
};
use monad_pq_api::{
    ChorusDAEvent, Entry, Inbound, Lane, Metablock, Outbound, ProposalDAEvent, ProposalId,
    ProposalScope, Qos, Recipients, WirePriority,
    da::{DAOutput, Pull},
    network::{AppMessage, NetworkInput, NetworkOutput, WireOutbound},
    proposing::ProposingOutput,
    transport::TransportOutput,
};
use monad_pq_harness::{
    prelude::*,
    sim::{LATENCY, time_at},
};

use crate::{
    da::{Attacked, SCHEME, SLOTS, base, committed, epoch, large, pulls, voted},
    rules::{delta, epoch_of, ms_after, offset_of, wait_until, with_node},
};

const PROPOSER: u64 = 0;
const ATTACKED: Attacked = Attacked {
    proposer: PROPOSER,
    slots: 26..40,
};
const HATCH: Range<Slot> = ATTACKED.hatch();
const BYZANTINE: u64 = 1;
const OTHER_OWNER: u64 = 2;
const VICTIM: u64 = 3;
const DIRECT_CHUNKS_AFTER_DEADLINE: Duration = Duration::from_millis(500);
const FLOODER: u64 = 3;
const FLOOD_EVERY: Duration = Duration::from_millis(10);
const PULLS_PER_FLOOD: usize = 8;
const DISPERSED_WITHIN: Duration = Duration::from_millis(15);
const STALL: Range<Slot> = Slot(20)..Slot(40);
const PUMPED: Range<u64> = 30..38;
const PUMPER: u64 = 2;
const PUMP_VICTIM: u64 = 0;
const OLD_SLOT: Slot = Slot(27);
const PUMP_AFTER: Duration = Duration::from_millis(20);
const REPEAT_INTERVAL: Duration = Duration::from_millis(50);
const BACKOFF_LIMIT: Duration = Duration::from_millis(400);
const HEADER_LEAD: Duration = Duration::from_millis(600);
const STALE_BY: u64 = 8;
const FORGED_VICTIMS: [u64; 2] = [2, 3];

type Frames = Arc<Mutex<BTreeSet<Bytes>>>;
type PerSlot = Arc<Mutex<BTreeMap<Slot, u64>>>;
type DaEvents = Arc<Mutex<Vec<(Offset, Slot, Lane, ProposalDAEvent)>>>;

fn direct_chunks_late(scenario: Scenario, senders: &[u64]) -> Scenario {
    let victim = NodeId::dummy(VICTIM);
    scenario.sim_delay_during(HATCH.start, HATCH.end, senders.to_vec(), move |config| {
        let epoch = epoch_of(config);
        Box::new(move |now, message, to| {
            let slot = ATTACKED.chunk(&epoch, message)?;
            if to != victim {
                return None;
            }
            wait_until(now, Offset::deadline(slot.0) + DIRECT_CHUNKS_AFTER_DEADLINE)
        })
    })
}

fn da_events(scenario: Scenario, node: u64) -> (Scenario, DaEvents) {
    let events = DaEvents::default();
    let record = Arc::clone(&events);
    let scenario = scenario.sim_observe(node, move |now, effect| {
        if let Effect::Da(DAOutput::Consensus(slot, ChorusDAEvent { j, event })) = effect {
            let mut events = record.lock().expect("not poisoned");
            events.push((offset_of(now), *slot, *j, event.clone()));
        }
    });
    (scenario, events)
}

fn decoded_at(events: &DaEvents, slot: Slot, lane: Lane) -> Option<Offset> {
    let events = events.lock().expect("not poisoned");
    events.iter().find_map(|(at, s, j, event)| {
        let decoded = matches!(event, ProposalDAEvent::Resolved(_, Ok(_)));
        (*s == slot && *j == lane && decoded).then_some(*at)
    })
}

fn decoded_payload(events: &DaEvents, slot: Slot, lane: Lane) -> Option<Bytes> {
    let events = events.lock().expect("not poisoned");
    events.iter().find_map(|(_, s, j, event)| match event {
        ProposalDAEvent::Resolved(_, Ok(payload)) if *s == slot && *j == lane => {
            Some(payload.clone())
        }
        _ => None,
    })
}

fn pid_of(event: &ProposalDAEvent) -> ProposalId {
    match event {
        ProposalDAEvent::HeaderReceived(signed) => signed.header.pid(),
        ProposalDAEvent::ObligationFulfilled(pid) | ProposalDAEvent::Resolved(pid, _) => *pid,
    }
}

fn events_of(events: &DaEvents, pid: ProposalId) -> Vec<(Offset, ProposalDAEvent)> {
    let events = events.lock().expect("not poisoned");
    events
        .iter()
        .filter(|(.., event)| pid_of(event) == pid)
        .map(|(at, .., event)| (*at, event.clone()))
        .collect()
}

fn included_everywhere(swarm: &Swarm<SimNode>, nodes: &[u64], slot: Slot, lane: Lane) {
    for node in nodes {
        let (entry, ..) = with_node(swarm, *node, |sim| committed(sim, slot, lane));
        assert!(entry.is_included(), "{slot:?} node {node}: {entry:?}");
    }
}

fn bump(counts: &PerSlot, slot: Slot) {
    *counts
        .lock()
        .expect("not poisoned")
        .entry(slot)
        .or_default() += 1;
}

fn count(counts: &PerSlot, slot: Slot) -> u64 {
    let counts = counts.lock().expect("not poisoned");
    counts.get(&slot).copied().unwrap_or_default()
}

struct CorruptRelays {
    inner: NodeRouter,
    epoch: EpochHandle,
    corrupted: Frames,
}

impl CorruptRelays {
    fn corrupt(&self, outbound: WireOutbound<WireMessage>) -> WireOutbound<WireMessage> {
        let WireMessage::Chunk(frame) = &outbound.message else {
            return outbound;
        };
        if ATTACKED.chunk(&self.epoch, &outbound.message).is_none() {
            return outbound;
        }
        let mut bytes = frame.to_vec();
        *bytes.last_mut().expect("a chunk frame") ^= 0xff;
        let frame = Bytes::from(bytes);
        let mut corrupted = self.corrupted.lock().expect("not poisoned");
        corrupted.insert(frame.clone());
        WireOutbound {
            message: WireMessage::Chunk(frame),
            ..outbound
        }
    }
}

impl Router<WireMessage> for CorruptRelays {
    fn route(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        let effect = match effect {
            Effect::Network(NetworkOutput::ToWire(outbound)) => {
                Effect::Network(NetworkOutput::ToWire(self.corrupt(outbound)))
            }
            other => other,
        };
        self.inner.route(now, effect, sink);
    }
}

fn corrupt_relays(scenario: Scenario) -> (Scenario, Frames, PerSlot) {
    let corrupted = Frames::default();
    let received = PerSlot::default();
    let sent = Arc::clone(&corrupted);
    let scenario = scenario.behavior(BYZANTINE, move |inner, config, _| CorruptRelays {
        inner,
        epoch: epoch_of(config),
        corrupted: Arc::clone(&sent),
    });
    let (seen, record) = (Arc::clone(&corrupted), Arc::clone(&received));
    let scenario = scenario.sim_observe(VICTIM, move |_, effect| {
        if let Effect::Transport(TransportOutput::FromWire(Inbound {
            sender,
            message: message @ WireMessage::Chunk(frame),
        })) = effect
            && *sender == NodeId::dummy(BYZANTINE)
            && seen.lock().expect("not poisoned").contains(frame)
        {
            bump(&record, da_scope(message).expect("a chunk").slot);
        }
    });
    (scenario, corrupted, received)
}

fn relays_decide(attacked: bool) -> Scenario {
    let scenario = direct_chunks_late(large(PROPOSER), &[PROPOSER]);
    let (scenario, corrupted, received) = match attacked {
        true => corrupt_relays(scenario),
        false => (scenario, Frames::default(), PerSlot::default()),
    };
    let (scenario, events) = da_events(scenario, VICTIM);
    scenario.sim_check(move |swarm, _| {
        assert_eq!(
            !corrupted.lock().expect("not poisoned").is_empty(),
            attacked
        );
        assert_eq!(with_node(swarm, VICTIM, pulls) > 0, attacked);
        for (slot, lane) in ATTACKED.lanes() {
            let deadline = Offset::deadline(slot.0);
            let decoded = decoded_at(&events, slot, lane).expect("decoded");
            let vote = with_node(swarm, VICTIM, |sim| voted(sim, slot, lane));
            if attacked {
                assert!(
                    count(&received, slot) > 0,
                    "{slot:?}: no corrupt relay landed"
                );
                assert!(decoded > deadline, "{slot:?}: decoded at {decoded:?}");
                assert!(
                    vote.is_none_or(|entry| !entry.is_included()),
                    "{slot:?}: {vote:?}"
                );
            } else {
                assert!(decoded < deadline, "{slot:?}: decoded at {decoded:?}");
                assert!(vote.is_some_and(|entry| entry.is_included()), "{slot:?}");
            }
            included_everywhere(swarm, &[PROPOSER, OTHER_OWNER, VICTIM], slot, lane);
        }
    })
}

struct RefusePulls {
    inner: NodeRouter,
    epoch: EpochHandle,
    refused: PerSlot,
}

impl Router<WireMessage> for RefusePulls {
    fn route(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        if let Effect::Network(NetworkOutput::Received(Inbound {
            message: AppMessage::Pull(pull),
            ..
        })) = &effect
        {
            if ATTACKED.scope(&self.epoch, pull.scope) {
                bump(&self.refused, pull.scope.slot);
            }
            return;
        }
        self.inner.route(now, effect, sink);
    }
}

fn holder_refuses(refusing: bool) -> Scenario {
    let scenario = direct_chunks_late(large(PROPOSER), &[PROPOSER, OTHER_OWNER]);
    let refused = PerSlot::default();
    let scenario = match refusing {
        true => {
            let refused = Arc::clone(&refused);
            scenario.behavior(BYZANTINE, move |inner, config, _| RefusePulls {
                inner,
                epoch: epoch_of(config),
                refused: Arc::clone(&refused),
            })
        }
        false => scenario,
    };
    let (scenario, events) = da_events(scenario, VICTIM);
    scenario.sim_check(move |swarm, _| {
        let epoch = epoch();
        for (slot, lane) in ATTACKED.lanes() {
            let deadline = Offset::deadline(slot.0);
            let decoded = decoded_at(&events, slot, lane).expect("decoded");
            let answered = with_node(swarm, BYZANTINE, |sim| {
                let after = time_at(deadline + delta());
                let chunks = ATTACKED.chunks_handed(sim, &epoch, VICTIM, slot);
                chunks.into_iter().filter(|at| *at >= after).count()
            });
            if refusing {
                assert!(
                    count(&refused, slot) > 0,
                    "{slot:?}: no pull reached the holder"
                );
                assert_eq!(answered, 0, "{slot:?}");
                let held = ms_after(decoded, deadline + DIRECT_CHUNKS_AFTER_DEADLINE);
                assert!(
                    held >= 0,
                    "{slot:?}: decoded {held} ms before the slow links"
                );
            } else {
                assert!(answered > 0, "{slot:?}: the holder answered no pull");
                let data_deadline = deadline + delta() * 3;
                assert!(decoded < data_deadline, "{slot:?}: decoded at {decoded:?}");
            }
            included_everywhere(swarm, &[PROPOSER, OTHER_OWNER, VICTIM], slot, lane);
        }
    })
}

struct PullFlood {
    inner: NodeRouter,
    epoch: EpochHandle,
    known: Vec<(ProposalScope, ProposalId)>,
    last: Option<Offset>,
    sent: Arc<AtomicU64>,
}

impl PullFlood {
    fn flood(&mut self, now: Offset, sink: &mut impl Sink<Routed<WireMessage>>) {
        if self.known.is_empty() || self.last.is_some_and(|last| now < last + FLOOD_EVERY) {
            return;
        }
        self.last = Some(now);
        for (scope, pid) in &self.known {
            for _ in 0..PULLS_PER_FLOOD {
                let pull = Pull {
                    scope: *scope,
                    pid: *pid,
                    signed_header: true,
                    mine: ChunksSubset::All,
                    yours: ChunksSubset::All,
                };
                let outbound = Outbound {
                    to: Recipients::Nodes(vec![NodeId::dummy(PROPOSER)]),
                    message: AppMessage::Pull(pull),
                    qos: Qos {
                        priority: WirePriority::High,
                        repeat_until: None,
                    },
                };
                sink.send(Routed::Network(NetworkInput::Send(outbound)));
                self.sent.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl Router<WireMessage> for PullFlood {
    fn route(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        if let Effect::Network(NetworkOutput::Received(Inbound {
            message: AppMessage::SignedHeader(header),
            ..
        })) = &effect
        {
            let scope = header.signed_header.header.scope;
            if ATTACKED.scope(&self.epoch, scope) {
                self.known.push((scope, header.pid()));
            }
        }
        self.flood(offset_of(now), sink);
        self.inner.route(now, effect, sink);
    }
}

#[derive(Debug, PartialEq)]
struct Serving {
    dispersed: usize,
    served: usize,
    bytes: usize,
    most_in_a_window: usize,
}

fn serving(node: &SimNode, epoch: &EpochHandle, to: u64, slot: Slot) -> Serving {
    let lane: Vec<&Sent> = node
        .sends()
        .iter()
        .filter(|sent| da_scope(&sent.message).is_some_and(|scope| scope.slot == slot))
        .filter(|sent| ATTACKED.scope(epoch, da_scope(&sent.message).expect("da")))
        .filter(|sent| sent.to.iter().any(|(id, _)| *id == NodeId::dummy(to)))
        .collect();
    let first = lane.iter().map(|sent| sent.at.0).min().expect("dispersed");
    let within = i128::try_from(DISPERSED_WITHIN.as_nanos()).expect("fits");
    let (dispersed, served): (Vec<&Sent>, Vec<&Sent>) = lane
        .into_iter()
        .partition(|sent| sent.at.0 <= first + within);
    let window = i128::try_from(delta().as_nanos()).expect("fits");
    let in_window = |start: i128| {
        let starting = |sent: &&&Sent| (0..window).contains(&(sent.at.0 - start));
        served.iter().filter(starting).count()
    };
    Serving {
        dispersed: dispersed.len(),
        served: served.len(),
        bytes: served.iter().map(|sent| sent.message.payload().len()).sum(),
        most_in_a_window: served
            .iter()
            .map(|sent| in_window(sent.at.0))
            .max()
            .unwrap_or(0),
    }
}

fn pull_flood(flooding: bool) -> Scenario {
    let sent = Arc::new(AtomicU64::new(0));
    let scenario = base().outcome(Outcome::Characterize);
    let scenario = match flooding {
        true => {
            let sent = Arc::clone(&sent);
            scenario.behavior(FLOODER, move |inner, config, _| PullFlood {
                inner,
                epoch: epoch_of(config),
                known: Vec::new(),
                last: None,
                sent: Arc::clone(&sent),
            })
        }
        false => scenario,
    };
    scenario.sim_check(move |swarm, _| {
        let epoch = epoch();
        let flooded = sent.load(Ordering::Relaxed);
        let received = with_node(swarm, PROPOSER, |sim| sim.delivered("da-pull"));
        println!("pulls sent by the flooder {flooded}, delivered to the proposer {received}");
        for (slot, _) in ATTACKED.lanes() {
            let serving = with_node(swarm, PROPOSER, |sim| serving(sim, &epoch, FLOODER, slot));
            println!("{slot:?}: {serving:?}");
            assert!(serving.dispersed > 0, "{slot:?}");
            if flooding {
                assert!(
                    serving.served >= 10 * serving.dispersed,
                    "{slot:?}: {serving:?}"
                );
                let frames_per_window = serving.dispersed + 1;
                assert!(
                    serving.most_in_a_window <= frames_per_window,
                    "{slot:?}: {serving:?}"
                );
            } else {
                assert_eq!((serving.served, serving.bytes), (0, 0), "{slot:?}");
            }
        }
        if flooding {
            assert!(
                received >= flooded / 2 && received > 1_000,
                "{received} of {flooded}"
            );
        } else {
            assert_eq!(received, 0);
        }
    })
}

fn bottom(slot: Slot) -> Metablock {
    epoch()
        .proposers_at(slot)
        .expect("in the epoch")
        .occupancy()
        .map(|_| Entry::Excluded)
}

fn repeats_of_old_slot(node: &SimNode, window: Range<Offset>) -> usize {
    let window = time_at(window.start)..time_at(window.end);
    node.sends()
        .iter()
        .filter(|sent| sent.kind == "vote" && message_slot(&sent.message) == Some(OLD_SLOT))
        .filter(|sent| window.contains(&sent.at))
        .count()
}

fn pumping(pumped: bool) -> Scenario {
    let scenario = base()
        .outcome(Outcome::Characterize)
        .repeater(REPEAT_INTERVAL, BACKOFF_LIMIT)
        .partition(STALL, [vec![0, 1], vec![2, 3]]);
    let scenario = match pumped {
        true => {
            let key = NodeId::dummy(PUMPER).keypair();
            let injections = PUMPED.map(|slot| Injection {
                at: Offset::deadline(slot) + PUMP_AFTER,
                to: PUMP_VICTIM,
                claimed: PUMPER,
                message: cadence_message(CadenceWireMsg::signed_vote(
                    Slot(slot),
                    bottom(Slot(slot)),
                    &key,
                )),
            });
            let fresh = PUMPED.count() as u64;
            scenario
                .byzantine(PUMPER)
                .inject(injections)
                .check(move |run, _| assert_eq!(run.delivered(0), fresh))
        }
        false => scenario,
    };
    scenario.sim_check(move |swarm, _| {
        let first = Offset::deadline(PUMPED.start) + PUMP_AFTER;
        let burst = first..first + REPEAT_INTERVAL * 3 + LATENCY;
        let in_burst = with_node(swarm, PUMP_VICTIM, |sim| repeats_of_old_slot(sim, burst.clone()));
        let after_later: Vec<usize> = (PUMPED.start + 2..PUMPED.end)
            .map(|slot| {
                let at = Offset::deadline(slot) + PUMP_AFTER;
                let window = at..at + REPEAT_INTERVAL * 2 + LATENCY;
                with_node(swarm, PUMP_VICTIM, |sim| repeats_of_old_slot(sim, window))
            })
            .collect();
        println!(
            "repeats of the {OLD_SLOT:?} vote: {in_burst} after the first, {after_later:?} after the later"
        );
        if pumped {
            assert!(in_burst >= 3, "{in_burst}");
        } else {
            assert!(in_burst <= 1, "{in_burst}");
        }
        assert!(after_later.iter().all(|repeats| *repeats <= 1), "{after_later:?}");
    })
}

struct EmptyProposals {
    inner: NodeRouter,
    emptied: Arc<AtomicU64>,
}

impl Router<WireMessage> for EmptyProposals {
    fn route(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        let effect = match effect {
            Effect::Proposing(ProposingOutput::Propose(scope, payload)) => {
                let (sealed_at, txs) = decode_sealed_batch(&payload).expect("a sealed batch");
                if !txs.is_empty() {
                    self.emptied.fetch_add(1, Ordering::Relaxed);
                }
                Effect::Proposing(ProposingOutput::Propose(
                    scope,
                    encode_batch(sealed_at, &[]),
                ))
            }
            other => other,
        };
        self.inner.route(now, effect, sink);
    }
}

fn txs_in(payload: &Bytes) -> usize {
    decode_sealed_batch(payload)
        .expect("a sealed batch")
        .1
        .len()
}

fn empty_proposals(emptying: bool) -> Scenario {
    let window = Offset::deadline(ATTACKED.slots.start - 8)..Offset::deadline(ATTACKED.slots.end);
    let scenario = base().source(Source::Mempool).txs([PROPOSER], window, 400);
    let emptied = Arc::new(AtomicU64::new(0));
    let scenario = match emptying {
        true => {
            let emptied = Arc::clone(&emptied);
            scenario.behavior(PROPOSER, move |inner, _, _| EmptyProposals {
                inner,
                emptied: Arc::clone(&emptied),
            })
        }
        false => scenario,
    };
    let (scenario, events) = da_events(scenario, VICTIM);
    scenario.sim_check(move |swarm, _| {
        assert_eq!(emptied.load(Ordering::Relaxed) > 0, emptying);
        let mut carried = 0;
        for (slot, lane) in ATTACKED.lanes() {
            let payload = decoded_payload(&events, slot, lane).expect("decoded");
            if emptying {
                assert_eq!(txs_in(&payload), 0, "{slot:?}");
            }
            carried += usize::from(txs_in(&payload) > 0);
            for node in 1..4 {
                let (entry, path, _) = with_node(swarm, node, |sim| committed(sim, slot, lane));
                assert!(entry.is_included(), "{slot:?} node {node}");
                assert_eq!(path, CommitPath::Fast, "{slot:?} node {node}");
            }
        }
        if !emptying {
            assert!(carried >= 5, "{carried}");
        }
    })
}

fn forged(scope: ProposalScope, signer: u64, fill: u8) -> FirstHopDissemination {
    let validators = epoch().validators_at(scope.slot).expect("in the epoch");
    let payload = Bytes::from(vec![fill; 4 << 10]);
    let credential = NodeCredential::dummy(signer);
    FirstHopDissemination::build(SCHEME, scope, &payload, &credential, &validators)
        .expect("a proposal")
}

fn injections(at: Offset, message: &WireMessage) -> Vec<Injection> {
    FORGED_VICTIMS
        .iter()
        .map(|to| Injection {
            at,
            to: *to,
            claimed: BYZANTINE,
            message: message.clone(),
        })
        .collect()
}

type Reached = Arc<Mutex<Vec<(u64, ProposalId)>>>;

fn headers_reaching_da(scenario: Scenario, pids: &[ProposalId]) -> (Scenario, Reached) {
    let reached = Reached::default();
    let scenario = FORGED_VICTIMS.iter().fold(scenario, |scenario, &victim| {
        let (pids, record) = (pids.to_vec(), Arc::clone(&reached));
        scenario.sim_observe(victim, move |_, effect| {
            if let Effect::Network(NetworkOutput::Received(Inbound {
                sender,
                message: AppMessage::SignedHeader(header),
            })) = effect
                && *sender == NodeId::dummy(BYZANTINE)
                && pids.contains(&header.pid())
            {
                let mut reached = record.lock().expect("not poisoned");
                reached.push((victim, header.pid()));
            }
        })
    });
    (scenario, reached)
}

fn victims_da_events(mut scenario: Scenario) -> (Scenario, BTreeMap<u64, DaEvents>) {
    let mut logs = BTreeMap::new();
    for victim in FORGED_VICTIMS {
        let (next, events) = da_events(scenario, victim);
        scenario = next;
        logs.insert(victim, events);
    }
    (scenario, logs)
}

fn header_received(seen: &[(Offset, ProposalDAEvent)]) -> bool {
    seen.iter()
        .any(|(_, event)| matches!(event, ProposalDAEvent::HeaderReceived(_)))
}

fn header_signed_by_the_byzantine_for_the_lane_of(owner: u64) -> Scenario {
    let lanes = Attacked {
        proposer: owner,
        slots: ATTACKED.slots,
    }
    .lanes();
    let mut forgeries = Vec::new();
    let mut sent = Vec::new();
    for (slot, lane) in lanes {
        let header = forged(ProposalScope::new(slot, lane), BYZANTINE, 1).signed_header_msg();
        forgeries.push((slot, lane, header.pid()));
        let message = WireMessage::SignedHeader(header.write());
        sent.extend(injections(Offset::deadline(slot.0) - HEADER_LEAD, &message));
    }
    let injected = sent.len() as u64;
    let scenario = base()
        .byzantine(BYZANTINE)
        .inject(sent)
        .check(move |run, _| assert_eq!(run.delivered(0), injected));
    let pids: Vec<ProposalId> = forgeries.iter().map(|(.., pid)| *pid).collect();
    let (scenario, reached) = headers_reaching_da(scenario, &pids);
    let (scenario, logs) = victims_da_events(scenario);
    scenario.sim_check(move |swarm, _| {
        let reached = reached.lock().expect("not poisoned");
        for victim in FORGED_VICTIMS {
            for (slot, lane, pid) in &forgeries {
                let arrived = reached.contains(&(victim, *pid));
                assert!(
                    arrived,
                    "{slot:?} node {victim}: the forgery never reached DA"
                );
                let seen = events_of(&logs[&victim], *pid);
                if owner == BYZANTINE {
                    assert!(header_received(&seen), "{slot:?} node {victim}: {seen:?}");
                    continue;
                }
                assert!(seen.is_empty(), "{slot:?} node {victim}: {seen:?}");
                let (entry, ..) = with_node(swarm, victim, |sim| committed(sim, *slot, *lane));
                let real = entry.pid().expect("the proposer's root");
                assert_ne!(real, *pid);
                let real_seen = events_of(&logs[&victim], real);
                assert!(header_received(&real_seen), "{slot:?} node {victim}");
            }
        }
    })
}

fn last_vote_at(node: &SimNode, slot: Slot) -> Offset {
    node.own_votes()
        .iter()
        .filter(|((voted, ..), _)| *voted == slot)
        .flat_map(|(_, by_message)| by_message.values().flat_map(|by| by.values()))
        .max()
        .copied()
        .expect("voted")
}

fn stale_header_and_chunks() -> Scenario {
    let mut stale = Vec::new();
    let mut headers = Vec::new();
    let mut chunks = Vec::new();
    let own = Attacked {
        proposer: BYZANTINE,
        slots: ATTACKED.slots,
    };
    for (slot, lane) in own.lanes() {
        let first_hop = forged(ProposalScope::new(slot, lane), BYZANTINE, 2);
        let header = first_hop.signed_header_msg();
        stale.push((slot, lane, header.pid()));
        let at = Offset::deadline(slot.0 + STALE_BY);
        headers.extend(injections(at, &WireMessage::SignedHeader(header.write())));
        for (owner, dissemination) in first_hop.into_disseminations(&[]) {
            let Some(to) = FORGED_VICTIMS
                .iter()
                .find(|id| NodeId::dummy(**id) == owner)
            else {
                continue;
            };
            for (chunk_id, data) in dissemination.chunks {
                let chunk = Chunk {
                    header: dissemination.header.clone(),
                    chunk_id,
                    data,
                };
                chunks.push(Injection {
                    at: at + LATENCY,
                    to: *to,
                    claimed: BYZANTINE,
                    message: WireMessage::Chunk(chunk.write()),
                });
            }
        }
    }
    let (sent_headers, sent_chunks) = (headers.len() as u64, chunks.len() as u64);
    let scenario = base()
        .byzantine(BYZANTINE)
        .inject(headers)
        .inject(chunks)
        .check(move |run, _| {
            assert_eq!(run.delivered(0), sent_headers);
            assert_eq!(run.delivered(1), sent_chunks);
        });
    let (scenario, logs) = victims_da_events(scenario);
    scenario.sim_check(move |swarm, _| {
        for victim in FORGED_VICTIMS {
            for (slot, lane, pid) in &stale {
                let seen = events_of(&logs[&victim], *pid);
                let decoded = seen
                    .iter()
                    .any(|(_, event)| matches!(event, ProposalDAEvent::Resolved(_, Ok(_))));
                assert!(
                    header_received(&seen) && decoded,
                    "{slot:?} node {victim}: {seen:?}"
                );
                let (entry, ..) = with_node(swarm, victim, |sim| committed(sim, *slot, *lane));
                assert_ne!(entry.pid(), Some(*pid), "{slot:?} node {victim}");
                let injected = Offset::deadline(slot.0 + STALE_BY);
                let last = with_node(swarm, victim, |sim| last_vote_at(sim, *slot));
                assert!(last < injected, "{slot:?} node {victim}: voted at {last:?}");
            }
        }
        assert_blocks_agree(swarm, Slot(SLOTS));
    })
}

scenario! {
    fn a_relay_owner_corrupting_its_chunks_leaves_a_validator_short_until_it_pulls() {
        relays_decide(true)
    }

    fn with_honest_relays_a_validator_without_the_proposer_s_chunks_decodes_before_the_deadline() {
        relays_decide(false)
    }

    fn a_pin_holder_that_never_answers_pulls_leaves_the_puller_to_the_slow_holders() {
        holder_refuses(true)
    }

    fn a_pin_holder_answering_pulls_lets_the_puller_decode_before_the_data_deadline() {
        holder_refuses(false)
    }

    fn a_pull_flood_makes_the_proposer_serve_the_flooder_again_after_dispersal() {
        pull_flood(true)
    }

    fn without_a_pull_flood_the_proposer_serves_nothing_after_dispersal() {
        pull_flood(false)
    }

    fn one_fresh_message_per_stalled_slot_resets_the_old_slots_repeats_only_once() {
        pumping(true)
    }

    fn in_a_stall_without_fresh_messages_the_old_slots_repeats_stay_backed_off() {
        pumping(false)
    }

    fn a_proposer_proposing_empty_batches_gets_its_lane_included_empty() {
        empty_proposals(true)
    }

    fn an_honest_mempool_proposer_s_lane_carries_txs() {
        empty_proposals(false)
    }

    fn headers_signed_by_a_non_owner_for_another_proposer_s_lane_never_reach_consensus() {
        header_signed_by_the_byzantine_for_the_lane_of(PROPOSER)
    }

    fn the_same_headers_for_the_signer_s_own_lane_reach_consensus() {
        header_signed_by_the_byzantine_for_the_lane_of(BYZANTINE)
    }

    fn a_stale_header_and_its_chunks_decode_but_change_no_vote_or_commit() {
        stale_header_and_chunks()
    }
}
