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

//! Old or repeated messages put back on the wire: cross-slot and below-cap replays, stale
//! chunks, a joiner fed old `Finalized`, repeats dropped or bunched and pull answers bounced
//! back, each with its control.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::Range,
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use monad_mcp_node::da::{ChunksSubset, SignedHeaderMsg};
use monad_pq_api::{
    Inbound, Metablock, Outbound, ProposalScope, Qos, Recipients, WirePriority,
    da::Pull,
    network::{AppMessage, NetworkInput, NetworkOutput, WireOutbound},
    transport::{TransportInput, TransportOutput},
};
use monad_pq_harness::{prelude::*, sim::time_at};

use crate::{
    da::da_logs,
    rules,
    rules::{Heard, coda_start, epoch, epoch_of, hear, ids, offset_of, with_node},
};

const SEED: u64 = 0x2E91;
const SLOTS: u64 = 60;
const SCHEME: Scheme = Scheme::D33LeanSig;
const REPLAYER: u64 = 3;
const CORRECT: [u64; 3] = [0, 1, 2];
const FINALIZED_REPLAYED: Range<u64> = 20..30;
const AHEAD: u64 = 8;
const WITHHELD: Range<u64> = 36..46;
const CODA_SLOTS: Range<u64> = 38..44;
const OLD_VOTES_REPLAYED: Range<u64> = 30..40;
const OLD_BY: u64 = 15;
const CAP_PROBED: Slot = Slot(24);
const STALL: Range<Slot> = Slot(20)..Slot(30);
const LATE_BY: Duration = Duration::from_millis(200);
const REPEAT_INTERVAL: Duration = Duration::from_millis(50);
const BACKOFF_LIMIT: Duration = Duration::from_millis(400);
const HELD_REPEATS: u32 = 3;
const HOLDER: u64 = 0;

fn base() -> Scenario {
    Scenario::new(Question::Protocol, 4)
        .seed(SEED)
        .slots(SLOTS)
        .scheme(SCHEME)
}

type Replayed = Arc<Mutex<Vec<CadenceWireMsg>>>;
type Honest = Arc<Mutex<Vec<CadenceWireMsg>>>;

fn heard_by(heard: &Heard, receiver: u64) -> Vec<(Offset, CadenceWireMsg)> {
    let heard = heard.lock().expect("not poisoned");
    heard
        .iter()
        .filter(|(to, from, ..)| *to == receiver && *from == NodeId::dummy(REPLAYER))
        .map(|(.., at, message)| (*at, message.clone()))
        .collect()
}

fn commit_of(node: &SimNode, slot: Slot) -> (Metablock, Offset) {
    let (metablock, _, at) = node.commits().get(&slot).expect("committed");
    (metablock.clone(), *at)
}

struct CrossSlot {
    inner: NodeRouter,
    held: BTreeMap<Slot, Vec<CadenceWireMsg>>,
    replayed: Replayed,
    honest: Honest,
}

impl CrossSlot {
    fn replay<W>(&self, sink: &mut impl Sink<Routed<W>>, message: CadenceWireMsg) {
        send_cadence(sink, ids(CORRECT), message.clone());
        self.replayed.lock().expect("not poisoned").push(message);
    }
}

impl<W> Router<W> for CrossSlot {
    fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
        if let Some(message) = outbound_cadence(&effect) {
            if let CadenceWireMsg::Coda { .. } = message {
                self.honest
                    .lock()
                    .expect("not poisoned")
                    .push(message.clone());
            }
            for held in self.held.remove(&cadence_slot(message)).unwrap_or_default() {
                self.replay(sink, held);
            }
            match message {
                CadenceWireMsg::Finalized { slot, metablock }
                    if FINALIZED_REPLAYED.contains(&slot.0) =>
                {
                    let ahead = CadenceWireMsg::Finalized {
                        slot: Slot(slot.0 + AHEAD),
                        metablock: metablock.clone(),
                    };
                    self.replay(sink, ahead);
                }
                CadenceWireMsg::Coda { slot, message } if CODA_SLOTS.contains(&slot.0) => {
                    let next = Slot(slot.0 + 1);
                    let coda = CadenceWireMsg::Coda {
                        slot: next,
                        message: message.clone(),
                    };
                    self.held.entry(next).or_default().push(coda);
                }
                _ => {}
            }
        }
        self.inner.route(now, effect, sink);
    }
}

fn coda_forced(scenario: Scenario) -> Scenario {
    let starved = ids([1, 2]);
    let from = NodeId::dummy(REPLAYER);
    scenario.sim_drop_during(
        Slot(WITHHELD.start - 8),
        Slot(WITHHELD.end),
        [REPLAYER],
        move |_| {
            let starved = starved.clone();
            Box::new(move |link, message| {
                matches!(
                    message.message,
                    WireMessage::SignedHeader(_) | WireMessage::Chunk(_)
                ) && link.from == from
                    && starved.contains(&link.to)
                    && da_scope(&message.message)
                        .is_some_and(|scope| WITHHELD.contains(&scope.slot.0))
            })
        },
    )
}

fn finalized_ahead_of_its_target(heard: &Heard, node: &SimNode, receiver: u64) -> usize {
    heard_by(heard, receiver)
        .into_iter()
        .filter(|(at, message)| match message {
            CadenceWireMsg::Finalized { slot, metablock } => {
                let (committed, decided) = commit_of(node, *slot);
                committed != *metablock && *at < decided
            }
            _ => false,
        })
        .count()
}

fn coda_into_an_open_slot(
    heard: &Heard,
    replayed: &Replayed,
    honest: &Honest,
    node: &SimNode,
    receiver: u64,
) -> usize {
    let replayed = replayed.lock().expect("not poisoned");
    let honest = honest.lock().expect("not poisoned");
    heard_by(heard, receiver)
        .into_iter()
        .filter(|(at, message)| {
            let CadenceWireMsg::Coda { slot, .. } = message else {
                return false;
            };
            replayed.contains(message)
                && !honest.contains(message)
                && coda_start(node, *slot).is_some_and(|start| start <= *at)
                && commit_of(node, *slot).1 > *at
        })
        .count()
}

fn cross_slot_replay(replaying_on: bool) -> Scenario {
    let heard = Heard::default();
    let scenario = coda_forced(base());
    let replayed = Replayed::default();
    let honest = Honest::default();
    let scenario = match replaying_on {
        true => {
            let (record, sent) = (Arc::clone(&replayed), Arc::clone(&honest));
            scenario.behavior(REPLAYER, move |inner, _, _| CrossSlot {
                inner,
                held: BTreeMap::new(),
                replayed: Arc::clone(&record),
                honest: Arc::clone(&sent),
            })
        }
        false => scenario.byzantine(REPLAYER),
    };
    hear(scenario, &CORRECT, &heard).sim_check(move |swarm, _| {
        let summary = summarize("cross-slot replay", swarm);
        assert_blocks_agree(swarm, Slot(SLOTS));
        for receiver in CORRECT {
            with_node(swarm, receiver, |node| {
                let finalized = finalized_ahead_of_its_target(&heard, node, receiver);
                let coda = coda_into_an_open_slot(&heard, &replayed, &honest, node, receiver);
                let on_coda = node.committed_on(CommitPath::Coda);
                println!("node {receiver}: replayed Finalized ahead of its target {finalized}, Coda into an open slot {coda}, Coda slots {on_coda:?}");
                assert!(CODA_SLOTS.map(Slot).all(|slot| on_coda.contains(&slot)), "{on_coda:?}\n{summary}");
                if replaying_on {
                    assert!(finalized > 0, "node {receiver}\n{summary}");
                    assert!(coda > 0, "node {receiver}\n{summary}");
                } else {
                    assert_eq!((finalized, coda), (0, 0), "node {receiver}\n{summary}");
                }
            });
        }
        let equivocated = with_node(swarm, REPLAYER, SimNode::equivocations);
        assert_eq!(!equivocated.is_empty(), replaying_on, "{equivocated:?}");
        for replay in replayed.lock().expect("not poisoned").iter() {
            if let CadenceWireMsg::Finalized { slot, metablock } = replay {
                let (committed, _) = with_node(swarm, 0, |node| commit_of(node, *slot));
                assert_ne!(&committed, metablock, "{slot:?}\n{summary}");
            }
        }
    })
}

struct OldVotes {
    inner: NodeRouter,
    own: BTreeMap<Slot, CadenceWireMsg>,
    replayed: Replayed,
}

impl<W> Router<W> for OldVotes {
    fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
        if let Some(vote @ CadenceWireMsg::Vote { slot, .. }) = outbound_cadence(&effect) {
            self.own.insert(*slot, vote.clone());
            let old = Slot(slot.0 - OLD_BY);
            if OLD_VOTES_REPLAYED.contains(&slot.0)
                && let Some(old) = self.own.get(&old)
            {
                send_cadence(sink, ids(CORRECT), old.clone());
                self.replayed
                    .lock()
                    .expect("not poisoned")
                    .push(old.clone());
            }
        }
        self.inner.route(now, effect, sink);
    }
}

fn old_votes_heard_after_their_commit(
    heard: &Heard,
    node: &SimNode,
    receiver: u64,
) -> Vec<(Slot, Offset)> {
    heard_by(heard, receiver)
        .into_iter()
        .filter_map(|(at, message)| match message {
            CadenceWireMsg::Vote { slot, .. } if commit_of(node, slot).1 < at => Some((slot, at)),
            _ => None,
        })
        .collect()
}

fn sent_about_after(node: &SimNode, slot: Slot, after: Offset) -> usize {
    let after = time_at(after);
    node.sends()
        .iter()
        .filter(|sent| sent.at > after && message_slot(&sent.message) == Some(slot))
        .count()
}

fn old_vote_replay(replaying_on: bool) -> Scenario {
    let heard = Heard::default();
    let replayed = Replayed::default();
    let scenario = match replaying_on {
        true => {
            let record = Arc::clone(&replayed);
            base().behavior(REPLAYER, move |inner, _, _| OldVotes {
                inner,
                own: BTreeMap::new(),
                replayed: Arc::clone(&record),
            })
        }
        false => base().byzantine(REPLAYER),
    };
    let caps: Arc<Mutex<BTreeMap<u64, Slot>>> = Arc::default();
    let probed = Arc::clone(&caps);
    hear(scenario, &CORRECT, &heard)
        .sim_probe(CAP_PROBED, move |swarm, _| {
            let mut caps = probed.lock().expect("not poisoned");
            for receiver in CORRECT {
                caps.insert(receiver, with_node(swarm, receiver, SimNode::agreed_cap));
            }
        })
        .sim_check(move |swarm, _| {
            let summary = summarize("old vote replay", swarm);
            assert_blocks_agree(swarm, Slot(SLOTS));
            let sent = replayed.lock().expect("not poisoned").len();
            for receiver in CORRECT {
                with_node(swarm, receiver, |node| {
                    let old = old_votes_heard_after_their_commit(&heard, node, receiver);
                    println!(
                        "node {receiver}: {} of {sent} old votes heard after their slot committed",
                        old.len()
                    );
                    if replaying_on {
                        assert_eq!(old.len(), sent, "node {receiver}\n{summary}");
                        assert!(sent >= 5, "{sent}");
                        let cap = caps.lock().expect("not poisoned")[&receiver];
                        for (slot, at) in old {
                            assert!(
                                slot < cap && at >= Offset::deadline(CAP_PROBED.0),
                                "node {receiver}: {slot:?} at {at:?}, agreed cap {cap:?} at \
                                 the deadline of slot {}",
                                CAP_PROBED.0
                            );
                            assert_eq!(
                                sent_about_after(node, slot, at),
                                0,
                                "node {receiver} answered the old vote of {slot:?}\n{summary}"
                            );
                        }
                    } else {
                        assert!(old.is_empty(), "node {receiver}: {old:?}");
                    }
                });
            }
            let equivocated = with_node(swarm, REPLAYER, SimNode::equivocations);
            assert!(
                equivocated.is_empty(),
                "the replayed vote is the one it sent: {equivocated:?}"
            );
        })
}

type FirstSeen<K> = Mutex<BTreeMap<K, Time>>;

fn stalled() -> Scenario {
    base()
        .repeater(REPEAT_INTERVAL, BACKOFF_LIMIT)
        .late_votes(STALL, 2, LATE_BY)
        .late_votes(STALL, 3, LATE_BY)
}

fn every_repeat(_: &Config) -> DropRule {
    Box::new(|_, message| matches!(message.message, WireMessage::Cadence(_)) && message.resend)
}

#[derive(Debug, Default)]
struct Repeats {
    handed: usize,
    dropped: usize,
    bunched: usize,
}

fn repeats(node: &SimNode) -> Repeats {
    let mut first: BTreeSet<(NodeId, Bytes)> = BTreeSet::new();
    let mut handed_at: BTreeMap<(NodeId, Bytes, Time), usize> = BTreeMap::new();
    let mut repeats = Repeats::default();
    for sent in node.sends() {
        let WireMessage::Cadence(payload) = &sent.message else {
            continue;
        };
        for (to, at) in &sent.to {
            *handed_at.entry((*to, payload.clone(), *at)).or_default() += 1;
            if !first.insert((*to, payload.clone())) {
                repeats.handed += 1;
            }
        }
        for to in &sent.dropped {
            if !first.insert((*to, payload.clone())) {
                repeats.dropped += 1;
            }
        }
    }
    let original_and_held = HELD_REPEATS as usize + 1;
    repeats.bunched = handed_at
        .values()
        .filter(|copies| **copies >= original_and_held)
        .count();
    repeats
}

fn every_slot_commits(run: &RunView<'_>, _: &Needs) {
    for node in 0..run.nodes() {
        let committed: BTreeSet<u64> = run.commits(node).map(|(slot, _)| slot.0).collect();
        let missing: Vec<u64> = (0..SLOTS)
            .filter(|slot| !committed.contains(slot))
            .collect();
        assert!(
            missing.is_empty(),
            "node {node} never committed {missing:?}"
        );
    }
}

fn dropping_repeats(dropping: bool) -> Scenario {
    let scenario = match dropping {
        true => stalled().sim_drop_during(
            STALL.start,
            Slot(STALL.end.0 + 3),
            [0, 1, 2, 3],
            every_repeat,
        ),
        false => stalled(),
    };
    scenario
        .check(every_slot_commits)
        .sim_check(move |swarm, _| {
            for id in swarm.node_ids() {
                let repeats = swarm.with_node(&id, repeats);
                println!("{id:?}: {repeats:?}");
                if dropping {
                    assert!(
                        repeats.dropped > 0 && repeats.handed == 0,
                        "{id:?}: {repeats:?}"
                    );
                } else {
                    assert!(
                        repeats.handed > 0 && repeats.dropped == 0,
                        "{id:?}: {repeats:?}"
                    );
                }
            }
        })
}

fn no_repeat_without_a_stall() -> Scenario {
    base()
        .repeater(REPEAT_INTERVAL, BACKOFF_LIMIT)
        .sim_check(|swarm, _| {
            for id in swarm.node_ids() {
                let repeats = swarm.with_node(&id, repeats);
                assert_eq!((repeats.handed, repeats.dropped), (0, 0), "{id:?}");
            }
        })
}

fn hold_three_repeats(_: &Config) -> DelayRule {
    let first: FirstSeen<(NodeId, Bytes)> = Mutex::default();
    let held = REPEAT_INTERVAL * HELD_REPEATS + Duration::from_millis(10);
    let held = i128::try_from(held.as_nanos()).expect("fits");
    Box::new(move |now, message, to| {
        let WireMessage::Cadence(payload) = message else {
            return None;
        };
        let mut first = first.lock().expect("not poisoned");
        let since = first.entry((to, payload.clone())).or_insert(now).0;
        let wait = u64::try_from(since + held - now.0).ok()?;
        (wait > 0).then(|| Duration::from_nanos(wait))
    })
}

fn holding_repeats(holding: bool) -> Scenario {
    let scenario = match holding {
        true => stalled().sim_delay_during(STALL.start, STALL.end, [HOLDER], hold_three_repeats),
        false => stalled(),
    };
    scenario
        .check(every_slot_commits)
        .sim_check(move |swarm, _| {
            assert_blocks_agree(swarm, Slot(SLOTS));
            let repeats = with_node(swarm, HOLDER, repeats);
            println!("node {HOLDER}: {repeats:?}");
            assert!(repeats.handed > 0, "{repeats:?}");
            if holding {
                assert!(repeats.bunched >= 10, "{repeats:?}");
            } else {
                assert_eq!(repeats.bunched, 0, "{repeats:?}");
            }
        })
}

const JOINER: u64 = 2;
const JOIN: u64 = 30;
const ORPHANED: Range<u64> = 24..30;
const AFTER_BOOT: Duration = Duration::from_millis(20);

fn bottom(slot: Slot) -> Metablock {
    rules::bottom(&epoch(4, SEED, SCHEME), slot)
}

fn orphaned_finalized(senders: &[u64]) -> Vec<Injection> {
    let at = Offset::deadline(JOIN) + AFTER_BOOT;
    let mut injections = Vec::new();
    for slot in ORPHANED.map(Slot) {
        for &claimed in senders {
            injections.push(Injection {
                at,
                to: JOINER,
                claimed,
                message: cadence_message(CadenceWireMsg::Finalized {
                    slot,
                    metablock: bottom(slot),
                }),
            });
        }
    }
    injections
}

type HeardAt = Arc<Mutex<Vec<(u64, Offset, Slot)>>>;

fn joiner_fed_old_finalized(senders: &'static [u64], outcome: Outcome) -> Scenario {
    let heard = HeardAt::default();
    let record = Arc::clone(&heard);
    let injections = orphaned_finalized(senders);
    let count = injections.len() as u64;
    base()
        .outcome(outcome)
        .byzantine(REPLAYER)
        .join(Slot(JOIN), JOINER, Stores::Empty)
        .inject(injections)
        .sim_observe(JOINER, move |now, effect| {
            if let Some((sender, CadenceWireMsg::Finalized { slot, metablock })) =
                inbound_cadence(effect)
                && sender != NodeId::dummy(JOINER)
                && *metablock == bottom(*slot)
            {
                let mut heard = record.lock().expect("not poisoned");
                heard.push((JOINER, offset_of(now), *slot));
            }
        })
        .check(move |run, _| {
            assert_eq!(run.delivered(0), count);
            let booted = run.booted(JOINER, 1).expect("booted");
            assert!(
                booted < Offset::deadline(JOIN) + AFTER_BOOT,
                "booted at {booted:?}"
            );
        })
        .sim_check(move |swarm, _| {
            let heard = heard.lock().expect("not poisoned");
            assert_eq!(heard.len() as u64, count, "{heard:?}");
            with_node(swarm, JOINER, |node| {
                for (_, at, slot) in heard.iter() {
                    let block = node.block_time(*slot).map(|time| time.0);
                    assert!(
                        block.is_none_or(|block| time_at(*at).0 < block),
                        "{slot:?} heard at {at:?}, block at {block:?}"
                    );
                }
            });
        })
}

fn joiner_keeps_the_chain(scenario: Scenario) -> Scenario {
    scenario.sim_check(|swarm, _| {
        let summary = summarize("joiner fed old finalized", swarm);
        assert_blocks_agree(swarm, Slot(SLOTS));
        with_node(swarm, JOINER, |node| {
            let synced = node.blocks_on(CommitPath::ChainSync);
            for slot in ORPHANED.map(Slot) {
                assert!(synced.contains(&slot), "{slot:?}\n{summary}");
                assert_ne!(
                    node.blocks()[&slot].entry.entries,
                    bottom(slot),
                    "{slot:?}\n{summary}"
                );
            }
        });
    })
}

fn joiner_finalizes_the_orphans(scenario: Scenario) -> Scenario {
    scenario.sim_check(|swarm, _| {
        let summary = summarize("joiner fed old finalized f+1", swarm);
        with_node(swarm, JOINER, |node| {
            assert!(
                node.blocks_on(CommitPath::ChainSync).is_empty(),
                "{summary}"
            );
            for slot in ORPHANED.map(Slot) {
                let (metablock, path, _) = node.commits()[&slot].clone();
                assert_eq!(metablock, bottom(slot), "{slot:?}\n{summary}");
                assert_eq!(path, CommitPath::HaltingGadget, "{slot:?}\n{summary}");
            }
        });
    })
}

const CACHED: Range<u64> = 20..30;
const STALE_BY: u64 = 10;
const DISPERSAL_LEAD: Duration = Duration::from_millis(500);

fn stale_from(slot: Slot) -> Offset {
    Offset::deadline(slot.0 + STALE_BY) - DISPERSAL_LEAD
}

type Frames = Arc<Mutex<BTreeSet<Bytes>>>;

struct StaleChunks {
    inner: NodeRouter,
    cached: BTreeMap<Slot, Vec<WireOutbound<WireMessage>>>,
    replayed: Frames,
}

impl Router<WireMessage> for StaleChunks {
    fn route(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        if let Effect::Network(NetworkOutput::ToWire(outbound)) = &effect
            && let WireMessage::Chunk(_) = &outbound.message
            && let Some(scope) = da_scope(&outbound.message)
        {
            let slot = scope.slot;
            if CACHED.contains(&slot.0) {
                self.cached.entry(slot).or_default().push(outbound.clone());
            }
            let stale = Slot(slot.0.saturating_sub(STALE_BY));
            for chunk in self.cached.remove(&stale).unwrap_or_default() {
                if let WireMessage::Chunk(frame) = &chunk.message {
                    self.replayed
                        .lock()
                        .expect("not poisoned")
                        .insert(frame.clone());
                }
                self.inner
                    .route(now, Effect::Network(NetworkOutput::ToWire(chunk)), sink);
            }
        }
        self.inner.route(now, effect, sink);
    }
}

fn stale_chunks(replaying_on: bool) -> Scenario {
    let replayed = Frames::default();
    let landed = HeardAt::default();
    let scenario = match replaying_on {
        true => {
            let record = Arc::clone(&replayed);
            base().behavior(REPLAYER, move |inner, _, _| StaleChunks {
                inner,
                cached: BTreeMap::new(),
                replayed: Arc::clone(&record),
            })
        }
        false => base().byzantine(REPLAYER),
    };
    let scenario = CORRECT.iter().fold(scenario, |scenario, &receiver| {
        let (replayed, landed) = (Arc::clone(&replayed), Arc::clone(&landed));
        scenario.sim_observe(receiver, move |now, effect| {
            if let Effect::Transport(TransportOutput::FromWire(Inbound {
                sender,
                message: message @ WireMessage::Chunk(frame),
            })) = effect
                && *sender == NodeId::dummy(REPLAYER)
                && replayed.lock().expect("not poisoned").contains(frame)
            {
                let slot = da_scope(message).expect("a chunk").slot;
                let mut landed = landed.lock().expect("not poisoned");
                landed.push((receiver, offset_of(now), slot));
            }
        })
    });
    let (scenario, logs) = da_logs(scenario, &CORRECT);
    scenario.sim_check(move |swarm, _| {
        let summary = summarize("stale chunks", swarm);
        assert_blocks_agree(swarm, Slot(SLOTS));
        let landed = landed.lock().expect("not poisoned");
        for receiver in CORRECT {
            let stale: Vec<(Offset, Slot)> = landed
                .iter()
                .filter(|(to, ..)| *to == receiver)
                .map(|(_, at, slot)| (*at, *slot))
                .collect();
            let late_events: Vec<(Offset, Slot)> = logs[&receiver]
                .lock()
                .expect("not poisoned")
                .iter()
                .filter(|(at, slot, ..)| *at >= stale_from(*slot))
                .map(|(at, slot, ..)| (*at, *slot))
                .collect();
            println!("node {receiver}: {} stale chunks landed, DA events about a slot from the dispersal {STALE_BY} slots on: {late_events:?}", stale.len());
            assert!(late_events.is_empty(), "node {receiver}: {late_events:?}\n{summary}");
            if replaying_on {
                assert!(stale.len() >= CACHED.count(), "node {receiver}: {stale:?}");
                with_node(swarm, receiver, |node| {
                    for (at, slot) in &stale {
                        assert!(
                            *at >= stale_from(*slot),
                            "node {receiver}: {slot:?} landed at {at:?}, before {:?}, the dispersal of slot {} \
                             ({STALE_BY} slots on)",
                            stale_from(*slot),
                            slot.0 + STALE_BY
                        );
                        assert!(commit_of(node, *slot).1 < *at, "node {receiver}: {slot:?} at {at:?}");
                    }
                });
            } else {
                assert!(stale.is_empty(), "node {receiver}: {stale:?}");
            }
        }
    })
}

const PULLED: Range<u64> = 20..30;
const ANSWERER: u64 = 0;

type Pulled = Arc<Mutex<Vec<(ProposalScope, Timestamp)>>>;

struct BounceAnswers {
    inner: NodeRouter,
    bouncing: bool,
    epoch: EpochHandle,
    pulled: HashMap<ProposalScope, Timestamp>,
    pulls: Pulled,
    bounced: Frames,
}

impl BounceAnswers {
    fn pull(
        &mut self,
        now: Timestamp,
        header: &SignedHeaderMsg,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        let scope = header.signed_header.header.scope;
        let answerer = NodeId::dummy(ANSWERER);
        let owner = self.epoch.proposers_at(scope.slot).ok();
        let owned = owner.and_then(|set| set.lane_of(&answerer));
        if !PULLED.contains(&scope.slot.0)
            || owned != Some(scope.lane)
            || self.pulled.contains_key(&scope)
        {
            return;
        }
        self.pulled.insert(scope, now);
        self.pulls.lock().expect("not poisoned").push((scope, now));
        let pull = Pull {
            scope,
            pid: header.pid(),
            signed_header: true,
            mine: ChunksSubset::All,
            yours: ChunksSubset::All,
        };
        let outbound = Outbound {
            to: Recipients::Nodes(vec![answerer]),
            message: AppMessage::Pull(pull),
            qos: Qos {
                priority: WirePriority::High,
                repeat_until: None,
            },
        };
        sink.send(Routed::Network(NetworkInput::Send(outbound)));
    }

    fn bounce(
        &self,
        now: Timestamp,
        message: &WireMessage,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        let (WireMessage::Chunk(frame) | WireMessage::SignedHeader(frame)) = message else {
            return;
        };
        let pulled = da_scope(message).and_then(|scope| self.pulled.get(&scope));
        if !pulled.is_some_and(|pulled| *pulled < now) {
            return;
        }
        self.bounced
            .lock()
            .expect("not poisoned")
            .insert(frame.clone());
        let back = WireOutbound {
            to: Recipients::Nodes(vec![NodeId::dummy(ANSWERER)]),
            message: message.clone(),
            qos: WirePriority::Regular,
        };
        sink.send(Routed::Transport(TransportInput::ToWire(back)));
    }
}

impl Router<WireMessage> for BounceAnswers {
    fn route(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        match &effect {
            Effect::Network(NetworkOutput::Received(Inbound {
                message: AppMessage::SignedHeader(header),
                ..
            })) => self.pull(now, header, sink),
            Effect::Transport(TransportOutput::FromWire(Inbound { sender, message }))
                if self.bouncing && *sender == NodeId::dummy(ANSWERER) =>
            {
                self.bounce(now, message, sink)
            }
            _ => {}
        }
        self.inner.route(now, effect, sink);
    }
}

fn answers(node: &SimNode, scope: ProposalScope, pulled: Time) -> Vec<Time> {
    node.sends()
        .iter()
        .filter(|sent| sent.at > pulled && da_scope(&sent.message) == Some(scope))
        .flat_map(|sent| sent.to.iter())
        .filter(|(id, _)| *id == NodeId::dummy(REPLAYER))
        .map(|(_, at)| *at)
        .collect()
}

fn sends_of_scope_after(node: &SimNode, scope: ProposalScope, after: Time) -> usize {
    node.sends()
        .iter()
        .filter(|sent| sent.at > after && da_scope(&sent.message) == Some(scope))
        .count()
}

fn bounced_answers(bouncing: bool) -> Scenario {
    let pulls = Pulled::default();
    let bounced = Frames::default();
    let landed: Arc<Mutex<Vec<Offset>>> = Arc::default();
    let (record_pulls, record_bounced) = (Arc::clone(&pulls), Arc::clone(&bounced));
    let (seen, record_landed) = (Arc::clone(&bounced), Arc::clone(&landed));
    base()
        .outcome(Outcome::Characterize)
        .behavior(REPLAYER, move |inner, config, _| BounceAnswers {
            inner,
            bouncing,
            epoch: epoch_of(config),
            pulled: HashMap::new(),
            pulls: Arc::clone(&record_pulls),
            bounced: Arc::clone(&record_bounced),
        })
        .sim_observe(ANSWERER, move |now, effect| {
            if let Effect::Transport(TransportOutput::FromWire(Inbound {
                sender,
                message: WireMessage::Chunk(frame) | WireMessage::SignedHeader(frame),
            })) = effect
                && *sender == NodeId::dummy(REPLAYER)
                && seen.lock().expect("not poisoned").contains(frame)
            {
                record_landed
                    .lock()
                    .expect("not poisoned")
                    .push(offset_of(now));
            }
        })
        .sim_check(move |swarm, _| {
            let pulls = pulls.lock().expect("not poisoned");
            let landed = landed.lock().expect("not poisoned");
            assert_eq!(pulls.len(), PULLED.count(), "{pulls:?}");
            let answered = with_node(swarm, ANSWERER, |node| {
                let mut answered = 0;
                for (scope, pulled) in pulls.iter() {
                    let pulled = time_at(offset_of(*pulled));
                    let answers = answers(node, *scope, pulled);
                    let last = *answers.iter().max().expect("the pull was answered");
                    let after = sends_of_scope_after(node, *scope, last);
                    assert_eq!(after, 0, "{scope:?}: sent again after its answer");
                    answered += answers.len();
                }
                answered
            });
            println!(
                "{answered} pull answers, {} bounced back to the answerer",
                landed.len()
            );
            match bouncing {
                true => assert_eq!(landed.len(), answered),
                false => assert!(landed.is_empty(), "{landed:?}"),
            }
        })
}

scenario! {
    fn a_byzantine_replaying_its_finalized_and_coda_into_other_slots_changes_no_commit() {
        cross_slot_replay(true)
    }

    fn without_cross_slot_replays_no_foreign_finalized_or_coda_reaches_a_slot() {
        cross_slot_replay(false)
    }

    fn a_byzantine_replaying_its_own_votes_below_the_cap_changes_nothing_and_is_no_equivocation() {
        old_vote_replay(true)
    }

    fn without_old_vote_replays_no_vote_arrives_after_its_slot_committed() {
        old_vote_replay(false)
    }

    fn dropping_every_repeat_in_a_vote_stall_still_commits_every_slot_from_the_originals() {
        dropping_repeats(true)
    }

    fn in_a_vote_stall_without_a_drop_the_repeats_reach_the_peers() {
        dropping_repeats(false)
    }

    fn without_a_stall_a_tuned_repeater_sends_no_repeat() {
        no_repeat_without_a_stall()
    }

    fn a_vote_and_its_three_repeats_released_together_change_nothing() {
        holding_repeats(true)
    }

    fn in_a_vote_stall_without_a_hold_no_two_copies_of_a_message_leave_together() {
        holding_repeats(false)
    }

    fn old_finalized_of_orphaned_metablocks_from_f_senders_leave_a_joiner_on_the_chain() {
        joiner_keeps_the_chain(joiner_fed_old_finalized(&[REPLAYER], Outcome::Assert))
    }

    #[ignore = "F-sender-auth, F-cadence-unsigned: Finalized is unsigned and the sender unauthenticated, so f+1 senders make a joiner finalize metablocks the chain never had"]
    fn old_finalized_of_orphaned_metablocks_from_f_plus_one_senders_leave_a_joiner_on_the_chain() {
        joiner_keeps_the_chain(joiner_fed_old_finalized(&[1, REPLAYER], Outcome::Assert))
    }

    fn old_finalized_of_orphaned_metablocks_from_f_plus_one_senders_fork_a_joiner_today() {
        joiner_finalizes_the_orphans(joiner_fed_old_finalized(
            &[1, REPLAYER],
            Outcome::ExpectViolation(Some(Safety::Agreement)),
        ))
    }

    fn stale_chunks_replayed_ten_slots_on_raise_no_da_event_and_change_no_commit() {
        stale_chunks(true)
    }

    fn without_stale_chunk_replays_no_chunk_of_a_committed_slot_lands() {
        stale_chunks(false)
    }

    fn pull_answers_bounced_back_to_the_answerer_draw_no_further_send() {
        bounced_answers(true)
    }

    fn pull_answers_kept_by_the_puller_draw_no_further_send() {
        bounced_answers(false)
    }
}
