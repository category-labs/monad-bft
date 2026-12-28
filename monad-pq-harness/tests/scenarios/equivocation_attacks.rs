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

//! Votes, path votes, `Finalized` and Coda messages told to one audience differently from another.

use std::{
    collections::BTreeSet,
    ops::Range,
    sync::{Arc, Mutex},
};

use alloy_rlp::Decodable as _;
use monad_mcp_common::{spec::validator::ValidatorData as _, stub::KeyPair};
use monad_pq_api::{Entry, Lane, Lanes, Metablock, ProposalId};
use monad_pq_cadence::PathEntry;
use monad_pq_coda::{CodaMessage, CodaMetablock, CodaValue};
use monad_pq_harness::prelude::*;

const SEED: u64 = 0xE9A7;
const SLOTS: u64 = 60;
const SLOT: Slot = Slot(20);
const SPLIT: Range<u64> = 20..24;
const LEAD: Duration = Duration::from_millis(800);

fn delta() -> Duration {
    TimingPreset::Sim.delta()
}

fn base(validators: u64) -> Scenario {
    Scenario::new(Question::Protocol, validators)
        .seed(SEED)
        .slots(SLOTS)
        .scheme(Scheme::D33LeanSig)
}

fn epoch(validators: u64) -> EpochHandle {
    ConfigGen::sim(validators, SEED)
        .scheme(Scheme::D33LeanSig)
        .node(0)
        .node
        .epoch_manager()
        .expect("schedules")
        .genesis()
}

fn occupied(validators: u64, slot: Slot) -> Lanes<bool> {
    epoch(validators)
        .proposers_at(slot)
        .expect("in the epoch")
        .occupancy()
}

fn lane_of(validators: u64, slot: Slot, proposer: u64) -> Lane {
    epoch(validators)
        .proposers_at(slot)
        .expect("in the epoch")
        .lane_of(&NodeId::dummy(proposer))
        .expect("a proposer of the slot")
}

fn bottom(validators: u64) -> Metablock {
    occupied(validators, SLOT).map(|_| Entry::Excluded)
}

fn fabricated(byte: u8) -> ProposalId {
    let mut rlp = vec![0xa0];
    rlp.extend([byte; 32]);
    ProposalId::decode(&mut &rlp[..]).expect("a pid")
}

fn ids(nodes: impl IntoIterator<Item = u64>) -> Vec<NodeId> {
    nodes.into_iter().map(NodeId::dummy).collect()
}

fn coda_wire(slot: Slot, message: &CodaMessage) -> WireMessage {
    cadence_message(CadenceWireMsg::Coda {
        slot,
        message: message.clone(),
    })
}

fn uniform(lanes: usize, value: CodaValue) -> CodaMetablock {
    Lanes::new(lanes, |_| value)
}

fn injection(at: Offset, to: u64, claimed: u64, message: &WireMessage) -> Injection {
    Injection {
        at,
        to,
        claimed,
        message: message.clone(),
    }
}

fn offset_of(now: Timestamp) -> Offset {
    Offset::from_nanos(i128::try_from(now.as_nanos()).expect("fits"))
}

fn withhold(scenario: Scenario, slots: Range<u64>, starved: &[u64]) -> Scenario {
    let starved = ids(starved.iter().copied());
    scenario.sim_drop_during(Slot(slots.start - 8), Slot(slots.end), [0], move |_| {
        let (starved, slots) = (starved.clone(), slots.clone());
        Box::new(move |link, message| {
            matches!(
                message.message,
                WireMessage::SignedHeader(_) | WireMessage::Chunk(_)
            ) && link.from == NodeId::dummy(0)
                && starved.contains(&link.to)
                && da_scope(&message.message).is_some_and(|scope| slots.contains(&scope.slot.0))
        })
    })
}

fn sent_cadence(node: &SimNode, kind: &str, slot: Slot) -> Vec<CadenceWireMsg> {
    node.sent_votes()
        .into_iter()
        .filter(|vote| vote.key.0 == slot && vote.key.1 == kind)
        .map(|vote| vote.message)
        .collect()
}

fn path_vote_of(swarm: &Swarm<SimNode>, node: u64, slot: Slot) -> (Lanes<PathEntry>, Offset) {
    swarm.with_node(&NodeId::dummy(node), |node| {
        let (bytes, incarnations) = node
            .own_votes()
            .iter()
            .filter(|((s, kind, _), _)| *s == slot && *kind == "path-vote")
            .flat_map(|(_, sent)| sent.iter())
            .next()
            .expect("a path vote");
        let at = *incarnations.values().next().expect("sent");
        match CadenceWireMsg::decode(&mut &bytes[..]).expect("decodes") {
            CadenceWireMsg::PathVote { entries, .. } => (entries, at),
            other => panic!("{other:?}"),
        }
    })
}

fn vote_of(swarm: &Swarm<SimNode>, node: u64, slot: Slot) -> Metablock {
    swarm.with_node(&NodeId::dummy(node), |node| {
        match sent_cadence(node, "vote", slot).pop() {
            Some(CadenceWireMsg::Vote { entries, .. }) => entries,
            other => panic!("{other:?}"),
        }
    })
}

fn view_one_input(swarm: &Swarm<SimNode>, node: u64, slot: Slot) -> CodaMetablock {
    swarm.with_node(&NodeId::dummy(node), |node| {
        let inputs: Vec<CodaMetablock> = sent_cadence(node, "coda-vote1", slot)
            .into_iter()
            .filter_map(|message| match message {
                CadenceWireMsg::Coda {
                    message: CodaMessage::Vote1 { view: 1, value },
                    ..
                } => Some(value),
                _ => None,
            })
            .collect();
        assert_eq!(inputs.len(), 1, "{inputs:?}");
        inputs[0].clone()
    })
}

fn coda_start(swarm: &Swarm<SimNode>, node: u64, slot: Slot) -> Offset {
    swarm.with_node(&NodeId::dummy(node), |node| {
        let sent = &node.own_votes()[&(slot, "coda-vote1", 1)];
        let incarnations = sent.values().next().expect("sent");
        *incarnations.values().next().expect("sent")
    })
}

type Heard = Arc<Mutex<Vec<(u64, NodeId, Offset, CadenceWireMsg)>>>;

fn hear(scenario: Scenario, receivers: &[u64], heard: &Heard) -> Scenario {
    receivers.iter().fold(scenario, |scenario, &receiver| {
        let heard = Arc::clone(heard);
        scenario.sim_observe(receiver, move |now, effect| {
            if let Some((sender, message)) = inbound_cadence(effect) {
                let mut heard = heard.lock().expect("not poisoned");
                heard.push((receiver, sender, offset_of(now), message.clone()));
            }
        })
    })
}

fn heard_from(
    heard: &Heard,
    receiver: u64,
    sender: u64,
    kind: &str,
    slot: Slot,
) -> Vec<(Offset, CadenceWireMsg)> {
    let heard = heard.lock().expect("not poisoned");
    heard
        .iter()
        .filter(|(to, from, _, message)| {
            *to == receiver
                && *from == NodeId::dummy(sender)
                && cadence_slot(message) == slot
                && wire_kind(&cadence_message(message.clone())) == kind
        })
        .map(|(_, _, at, message)| (*at, message.clone()))
        .collect()
}

type Twin = fn(&CadenceWireMsg, &KeyPair) -> Option<CadenceWireMsg>;

fn rootless_vote(message: &CadenceWireMsg, key: &KeyPair) -> Option<CadenceWireMsg> {
    let CadenceWireMsg::Vote { slot, entries, .. } = message else {
        return None;
    };
    let rootless = entries.clone().map(|_| Entry::Excluded);
    (SPLIT.contains(&slot.0) && rootless != *entries)
        .then(|| CadenceWireMsg::signed_vote(*slot, rootless, key))
}

fn fast_bottom_path_vote(message: &CadenceWireMsg, key: &KeyPair) -> Option<CadenceWireMsg> {
    let CadenceWireMsg::PathVote { slot, entries, .. } = message else {
        return None;
    };
    let fast_bottom = entries.clone().map(|_| PathEntry::Fast(Entry::Excluded));
    (SPLIT.contains(&slot.0) && fast_bottom != *entries)
        .then(|| CadenceWireMsg::signed_path_vote(*slot, fast_bottom, key))
}

struct SplitAudience {
    inner: NodeRouter,
    key: KeyPair,
    half_a: Vec<NodeId>,
    half_b: Vec<NodeId>,
    twin: Twin,
}

impl<W> Router<W> for SplitAudience {
    fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
        if let Some(message) = outbound_cadence(&effect)
            && let Some(twin) = (self.twin)(message, &self.key)
        {
            send_cadence(sink, self.half_a.clone(), message.clone());
            send_cadence(sink, self.half_b.clone(), twin);
            return;
        }
        self.inner.route(now, effect, sink);
    }
}

#[derive(Clone)]
struct Split {
    validators: u64,
    attackers: Vec<u64>,
    half_b: Vec<u64>,
    twin: Twin,
    kind: &'static str,
}

impl Split {
    fn half_a(&self, attacker: u64) -> Vec<u64> {
        (0..self.validators)
            .filter(|id| *id != attacker && !self.half_b.contains(id))
            .collect()
    }

    fn router(&self, attacker: u64, inner: NodeRouter, config: &Config) -> SplitAudience {
        SplitAudience {
            inner,
            key: config.node.cadence_key_pair.clone(),
            half_a: ids(self.half_a(attacker)),
            half_b: ids(self.half_b.clone()),
            twin: self.twin,
        }
    }

    fn scenario(self, judged: bool) -> Scenario {
        let scenario = withhold(base(self.validators), SPLIT, &self.half_b);
        let scenario = self.attackers.iter().fold(scenario, |scenario, &attacker| {
            let split = self.clone();
            if judged {
                scenario.sim_node(attacker, move |spec| {
                    let split = split.clone();
                    spec.wrap_router(move |inner, config, _| split.router(attacker, inner, config))
                })
            } else {
                scenario.behavior(attacker, move |inner, config, _| {
                    split.router(attacker, inner, config)
                })
            }
        });
        scenario.sim_check(move |swarm, _| self.assert_split(swarm))
    }

    fn assert_split(&self, swarm: &Swarm<SimNode>) {
        let summary = summarize("split", swarm);
        for &attacker in &self.attackers {
            let halves = [self.half_a(attacker), self.half_b.clone()]
                .map(|half| ids(half).into_iter().collect::<BTreeSet<NodeId>>());
            swarm.with_node(&NodeId::dummy(attacker), |node| {
                for slot in SPLIT.map(Slot) {
                    let told = halves.clone().map(|half| {
                        let sent = node.sends().iter().find(|sent| {
                            sent.kind == self.kind
                                && message_slot(&sent.message) == Some(slot)
                                && sent.dropped.is_empty()
                                && sent.to.iter().map(|(id, _)| *id).collect::<BTreeSet<_>>()
                                    == half
                        });
                        let sent = sent.unwrap_or_else(|| {
                            panic!("{attacker} told {half:?} nothing at {slot:?}\n{summary}")
                        });
                        sent.message.clone()
                    });
                    assert_ne!(told[0], told[1], "{attacker} at {slot:?}");
                }
            });
        }
    }
}

fn vote_split() -> Split {
    Split {
        validators: 4,
        attackers: vec![1],
        half_b: vec![2, 3],
        twin: rootless_vote,
        kind: "vote",
    }
}

fn path_vote_split(validators: u64) -> Split {
    let (attackers, half_b) = match validators {
        4 => (vec![1], vec![2, 3]),
        7 => (vec![1, 2], vec![4, 5, 6]),
        _ => unreachable!(),
    };
    Split {
        validators,
        attackers,
        half_b,
        twin: fast_bottom_path_vote,
        kind: "path-vote",
    }
}

fn vote_split_drops_the_withheld_root() -> Scenario {
    vote_split()
        .scenario(false)
        .outcome(Outcome::Characterize)
        .sim_check(|swarm, _| {
            let summary = summarize("vote split", swarm);
            let blocks = assert_blocks_agree(swarm, Slot(SLOTS));
            for slot in SPLIT.map(Slot) {
                let lane = lane_of(4, slot, 0);
                let (told_a, _) = path_vote_of(swarm, 0, slot);
                assert!(
                    matches!(told_a[lane], PathEntry::Fallback(Entry::Included(_))),
                    "{slot:?}\n{summary}"
                );
                for id in [2, 3] {
                    let (told_b, _) = path_vote_of(swarm, id, slot);
                    assert_eq!(
                        told_b[lane],
                        PathEntry::Fast(Entry::Excluded),
                        "{id} {slot:?}"
                    );
                }
                assert_eq!(
                    blocks[&slot].entries[lane],
                    Entry::Excluded,
                    "{slot:?}\n{summary}"
                );
                for id in [0, 2, 3].map(NodeId::dummy) {
                    let path = swarm.with_node(&id, |node| node.commits()[&slot].1);
                    assert_eq!(path, CommitPath::Coda, "{id:?} {slot:?}\n{summary}");
                }
            }
        })
}

fn finalized_sources(validators: u64) -> (Vec<u64>, Vec<u64>, Vec<u64>) {
    let senders: Vec<u64> = (0..f(validators)).collect();
    let receivers: Vec<u64> = (f(validators)..validators).collect();
    let (half_a, half_b) = receivers.split_at(receivers.len() / 2);
    (senders, half_a.to_vec(), half_b.to_vec())
}

fn finalized(slot: Slot, metablock: Metablock) -> WireMessage {
    cadence_message(CadenceWireMsg::Finalized { slot, metablock })
}

fn fast_everywhere(name: &'static str, swarm: &Swarm<SimNode>) {
    let summary = summarize(name, swarm);
    let blocks = assert_blocks_agree(swarm, Slot(SLOTS));
    assert_committed_on(swarm, Slot(SLOTS), CommitPath::Fast);
    let included = blocks[&SLOT].entries.iter().filter(|e| e.is_included());
    assert!(included.count() > 0, "{SLOT:?} is empty\n{summary}");
}

fn finalized_split(validators: u64) -> Scenario {
    let (senders, half_a, half_b) = finalized_sources(validators);
    let at = Offset::deadline(SLOT.0) - LEAD;
    let lanes = occupied(validators, SLOT);
    let forged_root = lanes.map(|occupied| {
        if occupied {
            Entry::Included(fabricated(4))
        } else {
            Entry::Excluded
        }
    });
    let told = [
        (half_a.clone(), bottom(validators)),
        (half_b.clone(), forged_root),
    ];
    let mut injections = Vec::new();
    for (half, metablock) in &told {
        let message = finalized(SLOT, metablock.clone());
        for &to in half {
            for &from in &senders {
                injections.push(injection(at, to, from, &message));
            }
        }
    }
    let heard = Heard::default();
    let receivers: Vec<u64> = half_a.iter().chain(&half_b).copied().collect();
    let count = injections.len() as u64;
    hear(base(validators), &receivers, &heard)
        .inject(injections)
        .check(move |run, _| assert_eq!(run.delivered(0), count))
        .sim_check(move |swarm, _| {
            assert_ne!(
                told[0].1, told[1].1,
                "the halves must be told different metablocks"
            );
            fast_everywhere("finalized split", swarm);
            for (half, metablock) in &told {
                for &to in half {
                    for &from in &senders {
                        let got = heard_from(&heard, to, from, "finalized", SLOT);
                        let first = match got.first() {
                            Some((_, CadenceWireMsg::Finalized { metablock, .. })) => metablock,
                            other => panic!("{to} heard {other:?} from {from}"),
                        };
                        assert_eq!(first, metablock, "{to} from {from}");
                        assert!(got.len() >= 2, "{to} never heard {from}'s own");
                    }
                }
            }
        })
}

fn coda_messages(validators: u64, view_values: &[(u64, CodaValue)]) -> Vec<CodaMessage> {
    let lanes = occupied(validators, SLOT).size();
    let mut messages = Vec::new();
    for &(view, value) in view_values {
        messages.push(CodaMessage::Vote1 {
            view,
            value: uniform(lanes, value),
        });
        messages.push(CodaMessage::Vote2 {
            view,
            lock: None,
            guard: uniform(lanes, value),
        });
        for lane in 0..lanes {
            let lane = Lane::from_u8(lane as u8).expect("a lane");
            messages.push(CodaMessage::Echo { view, lane, value });
        }
    }
    messages
}

const CODA_SLOTS: Range<u64> = 12..18;

fn coda_split() -> Scenario {
    let validators = 4;
    let claimed = 1;
    let told = [
        (vec![0, 2], CodaValue::Empty),
        (vec![3], CodaValue::Value(None)),
    ];
    let mut injections = Vec::new();
    for (half, value) in &told {
        let messages = coda_messages(validators, &[(1, *value), (2, *value)]);
        for slot in CODA_SLOTS {
            for step in 0..40 {
                let at = Offset::deadline(slot) + Duration::from_millis(20 * step);
                for message in &messages {
                    let message = coda_wire(Slot(slot), message);
                    for &to in half {
                        injections.push(injection(at, to, claimed, &message));
                    }
                }
            }
        }
    }
    let count = injections.len() as u64;
    let heard = Heard::default();
    let scenario = withhold(base(validators), 10..20, &[2, 3]);
    hear(scenario, &[0, 2, 3], &heard)
        .inject(injections)
        .check(move |run, _| assert_eq!(run.delivered(0), count))
        .sim_check(move |swarm, _| {
            for (half, value) in &told {
                for &to in half {
                    for slot in CODA_SLOTS.map(Slot) {
                        let start = coda_start(swarm, to, slot);
                        let kept = heard_from(&heard, to, claimed, "coda-vote1", slot)
                            .into_iter()
                            .find_map(|(at, message)| match message {
                                CadenceWireMsg::Coda {
                                    message: CodaMessage::Vote1 { view: 1, value },
                                    ..
                                } if at >= start => Some(value),
                                _ => None,
                            });
                        let kept = kept.unwrap_or_else(|| panic!("{to} at {slot:?}"));
                        assert!(
                            kept.iter().all(|v| v == value),
                            "Coda keeps nothing before it starts, so the first view-1 VOTE-1 \
                             from {claimed} after {to} started holds {claimed}'s seat; at \
                             {slot:?} it is {kept:?}, not the forged {value:?}"
                        );
                    }
                }
            }
        })
        .sim_check(|swarm, _| {
            let summary = summarize("coda split", swarm);
            assert_blocks_agree(swarm, Slot(SLOTS));
            for id in swarm.node_ids() {
                swarm.with_node(&id, |node| {
                    let coda = node.committed_on(CommitPath::Coda);
                    let forged = CODA_SLOTS.map(Slot);
                    assert!(
                        forged.into_iter().all(|slot| coda.contains(&slot)),
                        "{id:?} Coda {coda:?}\n{summary}"
                    );
                });
            }
        })
}

fn fabricated_fallback() -> Scenario {
    let validators = 4;
    let attacker = 3;
    let receivers = [0, 1, 2];
    let mut injections = Vec::new();
    for slot in SPLIT.map(Slot) {
        let entries = occupied(validators, slot).map(|occupied| {
            PathEntry::Fallback(if occupied {
                Entry::Included(fabricated(16))
            } else {
                Entry::Excluded
            })
        });
        let key = NodeId::dummy(attacker).keypair();
        let message = cadence_message(CadenceWireMsg::signed_path_vote(slot, entries, &key));
        for to in receivers {
            injections.push(injection(Offset::deadline(slot.0), to, attacker, &message));
        }
    }
    let heard = Heard::default();
    let count = injections.len() as u64;
    let scenario = withhold(base(validators), SPLIT, &[2, 3]).byzantine(attacker);
    hear(scenario, &receivers, &heard)
        .inject(injections)
        .check(move |run, _| assert_eq!(run.delivered(0), count))
        .sim_check(move |swarm, _| {
            let summary = summarize("fabricated fallback", swarm);
            let blocks = assert_blocks_agree(swarm, Slot(SLOTS));
            for slot in SPLIT.map(Slot) {
                let pids = blocks[&slot].entries.iter().filter_map(|e| e.pid());
                assert!(
                    pids.into_iter().all(|pid| pid != fabricated(16)),
                    "{slot:?}\n{summary}"
                );
                for to in receivers {
                    let first = heard_from(&heard, to, attacker, "path-vote", slot);
                    let fabricated_first = match first.first() {
                        Some((_, CadenceWireMsg::PathVote { entries, .. })) => entries
                            .iter()
                            .any(|e| *e == PathEntry::Fallback(Entry::Included(fabricated(16)))),
                        _ => false,
                    };
                    assert!(fabricated_first, "{to} at {slot:?}: {first:?}\n{summary}");
                }
            }
        })
}

const POLLUTER: u64 = 3;
const VICTIM: u64 = 0;

// node 2 path-votes Fallback(⊥), reaching the victim before node 1's Fallback(root)
fn polluted(inject: bool) -> Scenario {
    let validators = 4;
    let about = SLOT..Slot(SLOT.0 + 1);
    let window = Slot(SLOT.0 - 10)..Slot(SLOT.0 + 5);
    let scenario = withhold(base(validators), SLOT.0..SLOT.0 + 1, &[2, 3])
        .outcome(Outcome::Characterize)
        .rule(Rule {
            name: "node 1's vote reaches node 2 late".to_owned(),
            window: window.clone(),
            matcher: Match::any()
                .from([1])
                .to([2])
                .kinds(["vote"])
                .about(about.clone()),
            action: Action::Delay(Duration::from_secs(1)),
        })
        .rule(Rule {
            name: "node 1's path vote reaches the victim after node 2's".to_owned(),
            window,
            matcher: Match::any()
                .from([1])
                .to([VICTIM])
                .kinds(["path-vote"])
                .about(about),
            action: Action::Delay(Duration::from_millis(30)),
        })
        .sim_check(move |swarm, _| {
            let lane = lane_of(validators, SLOT, 0);
            let (own, _) = path_vote_of(swarm, VICTIM, SLOT);
            let (second, _) = path_vote_of(swarm, 2, SLOT);
            assert!(matches!(own[lane], PathEntry::Fallback(Entry::Included(_))));
            assert_eq!(second[lane], PathEntry::Fallback(Entry::Excluded));
        });
    if !inject {
        return scenario;
    }
    let polluted = lane_of(validators, SLOT, 0);
    let entries = occupied(validators, SLOT).map_indexed(|lane, _| {
        PathEntry::Fallback(if lane == polluted {
            Entry::Included(fabricated(24))
        } else {
            Entry::Excluded
        })
    });
    let key = NodeId::dummy(POLLUTER).keypair();
    let message = cadence_message(CadenceWireMsg::signed_path_vote(SLOT, entries, &key));
    scenario.byzantine(POLLUTER).inject([injection(
        Offset::deadline(SLOT.0) + delta() / 2,
        VICTIM,
        POLLUTER,
        &message,
    )])
}

fn victim_root(swarm: &Swarm<SimNode>) -> (Lane, CodaValue, CodaValue) {
    let lane = lane_of(4, SLOT, 0);
    let root = vote_of(swarm, VICTIM, SLOT)[lane].pid();
    assert!(root.is_some());
    let input = view_one_input(swarm, VICTIM, SLOT)[lane];
    (lane, CodaValue::Value(root), input)
}

fn pollution_adopts_bottom() -> Scenario {
    polluted(true)
        .check(|run, _| assert_eq!(run.delivered(0), 1))
        .sim_check(|swarm, _| {
            let (lane, _, input) = victim_root(swarm);
            assert_eq!(input, CodaValue::Value(None), "lane {lane:?}");
        })
}

fn unpolluted_adopts_the_root() -> Scenario {
    polluted(false).sim_check(|swarm, _| {
        let (lane, root, input) = victim_root(swarm);
        assert_eq!(input, root, "lane {lane:?}");
    })
}

const LATE_VOTER: u64 = 3;

fn deadline_adjacent(at: Offset, path_vote: PathEntry, path_voted_at: Offset) -> Scenario {
    let about = SLOT..Slot(SLOT.0 + 1);
    let key = NodeId::dummy(LATE_VOTER).keypair();
    let vote = cadence_message(CadenceWireMsg::signed_vote(SLOT, bottom(4), &key));
    let scenario = withhold(base(4), SLOT.0..SLOT.0 + 1, &[1, 2])
        .outcome(Outcome::Characterize)
        .byzantine(LATE_VOTER)
        .rule(Rule {
            name: "node 3's vote never reaches node 0".to_owned(),
            window: Slot(SLOT.0 - 10)..Slot(SLOT.0 + 5),
            matcher: Match::any()
                .from([LATE_VOTER])
                .to([0])
                .kinds(["vote"])
                .about(about),
            action: Action::Drop,
        });
    let heard = Heard::default();
    hear(scenario, &[0], &heard)
        .inject([injection(at, 0, LATE_VOTER, &vote)])
        .sim_check(move |swarm, _| {
            let votes = heard_from(&heard, 0, LATE_VOTER, "vote", SLOT);
            let times: Vec<Offset> = votes.iter().map(|(heard_at, _)| *heard_at).collect();
            assert_eq!(
                times,
                vec![at],
                "activation: the injected vote is heard exactly at {at:?}"
            );
            let lane = lane_of(4, SLOT, 0);
            let (entries, sent) = path_vote_of(swarm, 0, SLOT);
            assert_eq!(entries[lane], path_vote);
            assert_eq!(sent, path_voted_at);
        })
}

fn path_vote_time() -> Offset {
    Offset::deadline(SLOT.0) + delta()
}

fn vote_just_before_the_path_vote() -> Scenario {
    let at = path_vote_time() - Duration::from_millis(1);
    deadline_adjacent(at, PathEntry::Fast(Entry::Excluded), at)
}

fn vote_just_after_the_path_vote() -> Scenario {
    let at = path_vote_time() + Duration::from_millis(1);
    deadline_adjacent(at, PathEntry::Fallback(Entry::Excluded), path_vote_time())
}

const CASCADE_VICTIM: u64 = 3;

fn view_two_leader(validators: u64) -> u64 {
    let set = epoch(validators).validators_at(SLOT).expect("in the epoch");
    let leader = *set.node_id(set.checked_index(0).expect("a validator"));
    (0..validators)
        .find(|id| NodeId::dummy(*id) == leader)
        .expect("a member")
}

fn cascade_senders() -> [u64; 2] {
    let leader = view_two_leader(4);
    assert_ne!(leader, CASCADE_VICTIM);
    let other = (0..4)
        .find(|id| *id != leader && *id != CASCADE_VICTIM)
        .expect("a second sender");
    [leader, other]
}

fn coda_cascade() -> Scenario {
    let validators = 4;
    let lanes = occupied(validators, SLOT).size();
    let x = || uniform(lanes, CodaValue::Empty);
    let mut from_each: Vec<CodaMessage> = (0..lanes)
        .map(|lane| CodaMessage::Echo {
            view: 1,
            lane: Lane::from_u8(lane as u8).expect("a lane"),
            value: CodaValue::Empty,
        })
        .collect();
    from_each.push(CodaMessage::Vote1 {
        view: 2,
        value: x(),
    });
    from_each.push(CodaMessage::Vote2 {
        view: 2,
        lock: Some(x()),
        guard: x(),
    });
    let prepare = CodaMessage::Prepare {
        view: 2,
        value: x(),
    };
    let senders = cascade_senders();
    let mut injections = Vec::new();
    for step in 0..10 {
        let at = Offset::deadline(SLOT.0) + delta() * 2 + Duration::from_millis(step);
        let prepare = coda_wire(SLOT, &prepare);
        injections.push(injection(at, CASCADE_VICTIM, senders[0], &prepare));
        for claimed in senders {
            for message in &from_each {
                let message = coda_wire(SLOT, message);
                injections.push(injection(at, CASCADE_VICTIM, claimed, &message));
            }
        }
    }
    let count = injections.len() as u64;
    withhold(base(validators), SLOT.0..SLOT.0 + 1, &[2, 3])
        .inject(injections)
        .check(move |run, _| assert_eq!(run.delivered(0), count))
}

fn coda_cascade_forks_the_victim() -> Scenario {
    coda_cascade()
        .outcome(Outcome::ExpectViolation(Some(Safety::Agreement)))
        .sim_check(|swarm, _| {
            let summary = summarize("coda cascade f+1 today", swarm);
            let victim = NodeId::dummy(CASCADE_VICTIM);
            let (forked, path, _) = swarm.with_node(&victim, |node| node.commits()[&SLOT].clone());
            assert_eq!(path, CommitPath::Coda, "{summary}");
            assert!(forked.iter().all(|e| !e.is_included()), "{summary}");
            for id in (0..CASCADE_VICTIM).map(NodeId::dummy) {
                let (metablock, path, _) =
                    swarm.with_node(&id, |node| node.commits()[&SLOT].clone());
                assert_eq!(path, CommitPath::Coda, "{id:?}\n{summary}");
                assert!(
                    metablock.iter().any(|e| e.is_included()),
                    "{id:?}\n{summary}"
                );
            }
        })
}

const SWEEP: Range<u64> = 20..36;
const GENUINE_LEAD_MS: u64 = 460;

fn finalized_race(validators: u64) -> Scenario {
    let (senders, half_a, half_b) = finalized_sources(validators);
    let receivers: Vec<u64> = half_a.into_iter().chain(half_b).collect();
    let genuine = Duration::from_millis(GENUINE_LEAD_MS);
    let mut injections = Vec::new();
    for (step, slot) in SWEEP.enumerate() {
        let nudge = Duration::from_micros(250 * step as u64);
        let at = Offset::deadline(slot) - genuine - Duration::from_millis(2) + nudge;
        let message = finalized(Slot(slot), bottom(validators));
        for &to in &receivers {
            for &from in &senders {
                injections.push(injection(at, to, from, &message));
            }
        }
    }
    let heard = Heard::default();
    let count = injections.len() as u64;
    hear(base(validators), &receivers, &heard)
        .inject(injections)
        .check(move |run, _| assert_eq!(run.delivered(0), count))
        .sim_check(move |swarm, _| {
            fast_everywhere("finalized race", swarm);
            let (mut forged_first, mut genuine_first) = (0, 0);
            for &to in &receivers {
                for &from in &senders {
                    for slot in SWEEP.map(Slot) {
                        let got = heard_from(&heard, to, from, "finalized", slot);
                        let forged = got.iter().position(|(_, message)| {
                            matches!(message, CadenceWireMsg::Finalized { metablock, .. } if *metablock == bottom(validators))
                        });
                        match forged {
                            Some(0) => {
                                let (genuine_at, _) = got.get(1).unwrap_or_else(|| {
                                    panic!("{to} never heard {from}'s own at {slot:?}")
                                });
                                let gap = genuine_at.as_nanos() - got[0].0.as_nanos();
                                if gap <= 1_000_000 {
                                    forged_first += 1;
                                }
                            }
                            Some(_) => genuine_first += 1,
                            None => panic!("{to} never heard the forgery at {slot:?}"),
                        }
                    }
                }
            }
            assert!(
                forged_first > 0 && genuine_first > 0,
                "the sweep assumes a sender's own Finalized arrives {GENUINE_LEAD_MS} ms before \
                 the deadline; forged first by at most 1 ms: {forged_first}, genuine first: \
                 {genuine_first}"
            );
        })
}

scenario! {
    fn a_vote_split_between_two_audiences_makes_coda_drop_the_root_only_the_proposer_holds() {
        vote_split_drops_the_withheld_root()
    }

    fn a_vote_split_by_a_judged_node_fires_no_equivocation() {
        vote_split()
            .scenario(true)
            .outcome(Outcome::ExpectViolation(Some(Safety::NoEquivocation)))
    }

    fn path_vote_splits_from_f_attackers_keep_agreement_4() {
        path_vote_split(4).scenario(false)
    }

    fn path_vote_splits_from_f_attackers_keep_agreement_7() {
        path_vote_split(7).scenario(false)
    }

    fn a_path_vote_split_by_a_judged_node_fires_no_equivocation() {
        path_vote_split(4)
            .scenario(true)
            .outcome(Outcome::ExpectViolation(Some(Safety::NoEquivocation)))
    }

    fn finalized_split_between_two_audiences_from_f_senders_changes_nothing_4() {
        finalized_split(4)
    }

    fn finalized_split_between_two_audiences_from_f_senders_changes_nothing_7() {
        finalized_split(7)
    }

    fn coda_messages_split_between_two_audiences_from_f_senders_keep_agreement() {
        coda_split()
    }

    fn fabricated_fallback_entries_from_a_byzantine_voter_are_never_committed() {
        fabricated_fallback()
    }

    fn a_fabricated_fallback_entry_first_in_the_clean_set_makes_the_victim_adopt_bottom() {
        pollution_adopts_bottom()
    }

    fn without_a_fabricated_fallback_entry_the_victim_adopts_the_root() {
        unpolluted_adopts_the_root()
    }

    fn a_vote_heard_just_before_the_path_vote_makes_the_lane_fast() {
        vote_just_before_the_path_vote()
    }

    fn a_vote_heard_just_after_the_path_vote_leaves_the_lane_on_fallback() {
        vote_just_after_the_path_vote()
    }

    #[ignore = "F-sender-auth, F-cadence-unsigned: Coda messages are unsigned and the sender unauthenticated, so f+1 forged senders drive a victim's Coda to their value"]
    fn coda_messages_forged_from_f_plus_one_senders_change_nothing() {
        coda_cascade()
    }

    fn coda_messages_forged_from_f_plus_one_senders_fork_the_victim_today() {
        coda_cascade_forks_the_victim()
    }

    fn finalized_forged_just_before_the_genuine_copy_from_f_senders_changes_nothing_4() {
        finalized_race(4)
    }

    fn finalized_forged_just_before_the_genuine_copy_from_f_senders_changes_nothing_7() {
        finalized_race(7)
    }
}
