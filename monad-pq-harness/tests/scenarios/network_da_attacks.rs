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

//! Validators starved of a lane's chunks, and chunks that decode to another root.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use monad_mcp_node::da::{Chunk, SignedHeaderMsg, WireChunkId, taint};
use monad_pq_api::{Entry, Inbound, Lane, network::NetworkOutput, transport::TransportOutput};
use monad_pq_harness::{prelude::*, sim::time_at};

use crate::{
    da::{
        Attacked, base, committed, da_events, da_logs, decoded_at, epoch, failed_to_decode,
        header_at, large, pulls, voted,
    },
    rules::{epoch_of, ids, lane_of, wait_until, with_node},
};

const PROPOSER: u64 = 0;
const ATTACKED: Attacked = Attacked {
    proposer: PROPOSER,
    slots: 26..40,
};
const LEFT: Attacked = Attacked {
    proposer: 1,
    slots: 26..40,
};
const RIGHT: Attacked = Attacked {
    proposer: 2,
    slots: 26..40,
};
const LEFT_SIDE: [u64; 2] = [1, 3];
const RIGHT_SIDE: [u64; 2] = [0, 2];
const EARLY_HALF: [u64; 2] = [0, 1];
const LATE_HALF: [u64; 2] = [2, 3];
const INTO_THE_NEXT_SLOT: Duration = Duration::from_millis(50);
const VICTIM: u64 = 3;
const STARVED: [u64; 3] = [1, 2, 3];
const ALL: [u64; 4] = [0, 1, 2, 3];
const HOLLOW: Scheme = Scheme::D33HollowLeanSig;
// a taint reaches every live copy of the message: no other run may share the attack's payloads
const TAINTED_PAYLOADS_SEED: u64 = 0x7A17;
const UNTAINTED_PAYLOADS_SEED: u64 = TAINTED_PAYLOADS_SEED + 1;

type Arrivals = Arc<Mutex<Vec<(Slot, NodeId, WireChunkId)>>>;
type TaintedSlots = Arc<Mutex<BTreeSet<Slot>>>;

fn withhold_chunks(
    scenario: Scenario,
    lane: &'static Attacked,
    victims: &[u64],
    sent_before_the_deadline_only: bool,
) -> Scenario {
    let (hatch, to) = (lane.hatch(), ids(victims.iter().copied()));
    scenario.sim_drop_during(hatch.start, hatch.end, victims.to_vec(), move |config| {
        let (epoch, to) = (epoch_of(config), to.clone());
        Box::new(move |link, message| {
            let Some(slot) = lane.chunk(&epoch, &message.message) else {
                return false;
            };
            let dispersing = link.now < time_at(Offset::deadline(slot.0));
            to.contains(&link.to) && (dispersing || !sent_before_the_deadline_only)
        })
    })
}

fn chunks_arriving(scenario: Scenario, node: u64, lane: &'static Attacked) -> (Scenario, Arrivals) {
    let arrivals = Arrivals::default();
    let record = Arc::clone(&arrivals);
    let epoch = epoch();
    let scenario = scenario.sim_observe(node, move |_, effect| {
        if let Effect::Transport(TransportOutput::FromWire(Inbound {
            sender,
            message: message @ WireMessage::Chunk(frame),
        })) = effect
            && let Some(slot) = lane.chunk(&epoch, message)
        {
            let chunk = Chunk::read(frame.clone()).expect("a chunk");
            let mut arrivals = record.lock().expect("not poisoned");
            arrivals.push((slot, *sender, chunk.chunk_id));
        }
    });
    (scenario, arrivals)
}

fn arrived(arrivals: &Arrivals, slot: Slot, from: Option<u64>) -> Vec<WireChunkId> {
    let arrivals = arrivals.lock().expect("not poisoned");
    arrivals
        .iter()
        .filter(|(s, sender, _)| {
            *s == slot && from.is_none_or(|from| NodeId::dummy(from) == *sender)
        })
        .map(|(.., id)| *id)
        .collect()
}

fn root_vote(node: &SimNode, slot: Slot, lane: Lane) -> bool {
    voted(node, slot, lane).is_some_and(|entry| entry.is_included())
}

fn committed_at(
    swarm: &Swarm<SimNode>,
    nodes: &[u64],
    slot: Slot,
    lane: Lane,
) -> Vec<(Entry, CommitPath)> {
    nodes
        .iter()
        .map(|node| {
            let (entry, path, _) = with_node(swarm, *node, |sim| committed(sim, slot, lane));
            (entry, path)
        })
        .collect()
}

fn included_fast_everywhere(swarm: &Swarm<SimNode>, slot: Slot, lane: Lane) {
    for (node, (entry, path)) in committed_at(swarm, &ALL, slot, lane)
        .into_iter()
        .enumerate()
    {
        assert!(entry.is_included(), "{slot:?} node {node}: {entry:?}");
        assert_eq!(path, CommitPath::Fast, "{slot:?} node {node}");
    }
}

fn excluded_at(swarm: &Swarm<SimNode>, nodes: &[u64], slot: Slot, lane: Lane) -> Vec<CommitPath> {
    let commits = committed_at(swarm, nodes, slot, lane);
    assert!(
        commits.iter().all(|(entry, _)| *entry == Entry::Excluded),
        "{slot:?}: {commits:?}"
    );
    commits.into_iter().map(|(_, path)| path).collect()
}

fn roots(swarm: &Swarm<SimNode>, slot: Slot, lane: Lane) -> Vec<u64> {
    (0..4)
        .filter(|node| with_node(swarm, *node, |sim| root_vote(sim, slot, lane)))
        .collect()
}

fn disjoint_views(split: bool) -> Scenario {
    let scenario = match split {
        true => {
            let scenario = withhold_chunks(base(), &RIGHT, &LEFT_SIDE, false);
            withhold_chunks(scenario, &LEFT, &RIGHT_SIDE, false)
        }
        false => base(),
    };
    let (scenario, logs) = da_logs(scenario, &ALL);
    scenario.sim_check(move |swarm, _| {
        let healed = Offset::deadline(LEFT.hatch().end.0);
        let (mut tied, mut decided_by_coda) = (0, 0);
        let right_lanes: BTreeMap<Slot, Lane> = RIGHT.lanes().into_iter().collect();
        let both: Vec<(Slot, Lane, Lane)> = LEFT
            .lanes()
            .into_iter()
            .filter_map(|(slot, left)| Some((slot, left, *right_lanes.get(&slot)?)))
            .collect();
        assert!(both.len() >= 5, "{both:?}");
        for (slot, left, right) in both {
            let deadline = Offset::deadline(slot.0);
            for (side, own, other) in [(LEFT_SIDE, left, right), (RIGHT_SIDE, right, left)] {
                for node in side {
                    let log = &logs[&node];
                    assert!(decoded_at(log, slot, own).is_some(), "{slot:?} node {node}");
                    assert!(
                        header_at(log, slot, other).is_some(),
                        "{slot:?} node {node}"
                    );
                    let other_decoded = decoded_at(log, slot, other);
                    let starved = other_decoded.is_none_or(|at| at > healed);
                    let on_time = other_decoded.is_some_and(|at| at < deadline);
                    assert!(
                        if split { starved } else { on_time },
                        "{slot:?} node {node}"
                    );
                }
            }
            if !split {
                included_fast_everywhere(swarm, slot, left);
                included_fast_everywhere(swarm, slot, right);
                continue;
            }
            let tie =
                roots(swarm, slot, left) == LEFT_SIDE && roots(swarm, slot, right) == RIGHT_SIDE;
            let commits = [left, right].map(|lane| committed_at(swarm, &ALL, slot, lane));
            let coda = commits
                .iter()
                .flatten()
                .all(|(_, path)| *path == CommitPath::Coda);
            assert!(coda || !tie, "{slot:?}: {commits:?}");
            if !coda {
                continue;
            }
            tied += usize::from(tie);
            decided_by_coda += 1;
            let included: Vec<Lane> = [left, right]
                .into_iter()
                .zip(&commits)
                .filter(|(_, commits)| commits.iter().all(|(entry, _)| entry.is_included()))
                .map(|(lane, _)| lane)
                .collect();
            let excluded = commits
                .iter()
                .filter(|commits| commits.iter().all(|(entry, _)| *entry == Entry::Excluded))
                .count();
            assert_eq!((included.len(), excluded), (1, 1), "{slot:?}: {commits:?}");
            for node in 0..4 {
                let decoded = decoded_at(&logs[&node], slot, included[0]);
                assert!(decoded.is_some(), "{slot:?} node {node}");
            }
        }
        assert!(
            !split || (tied >= 5 && decided_by_coda >= 5),
            "{tied} {decided_by_coda}"
        );
    })
}

fn straddling(late: bool) -> Scenario {
    let late_half = ids(LATE_HALF);
    let hatch = ATTACKED.hatch();
    let scenario = match late {
        true => base().sim_delay_during(hatch.start, hatch.end, 0..4, move |config| {
            let (epoch, late_half) = (epoch_of(config), late_half.clone());
            Box::new(move |now, message, to| {
                let slot = ATTACKED.chunk(&epoch, message)?;
                if !late_half.contains(&to) {
                    return None;
                }
                wait_until(now, Offset::deadline(slot.0) + INTO_THE_NEXT_SLOT)
            })
        }),
        false => base(),
    };
    let (scenario, logs) = da_logs(scenario, &ALL);
    scenario.sim_check(move |swarm, needs| {
        for (slot, lane) in ATTACKED.lanes() {
            let deadline = Offset::deadline(slot.0);
            for node in EARLY_HALF.into_iter().chain(LATE_HALF) {
                let decoded = decoded_at(&logs[&node], slot, lane).expect("decoded");
                let header = header_at(&logs[&node], slot, lane).expect("a header");
                assert!(header < deadline, "{slot:?} node {node}");
                let in_next_slot =
                    decoded > deadline && decoded <= deadline + needs.slot_interval();
                let starved = late && LATE_HALF.contains(&node);
                assert_eq!(in_next_slot, starved, "{slot:?} node {node}: {decoded:?}");
                let root = with_node(swarm, node, |sim| root_vote(sim, slot, lane));
                assert_eq!(root, !starved, "{slot:?} node {node}");
            }
            for (node, (entry, path)) in committed_at(swarm, &ALL, slot, lane)
                .into_iter()
                .enumerate()
            {
                assert!(entry.is_included(), "{slot:?} node {node}");
                let expected = if late {
                    CommitPath::Coda
                } else {
                    CommitPath::Fast
                };
                assert_eq!(path, expected, "{slot:?} node {node}");
            }
        }
    })
}

fn deny_every_direct_chunk(scenario: Scenario) -> Scenario {
    let hatch = ATTACKED.hatch();
    scenario.sim_drop_during(hatch.start, hatch.end, [VICTIM], move |config| {
        let epoch = epoch_of(config);
        Box::new(move |link, message| {
            let direct = link.from == NodeId::dummy(PROPOSER) && link.to == NodeId::dummy(VICTIM);
            direct && ATTACKED.chunk(&epoch, &message.message).is_some()
        })
    })
}

fn denied_to_the_victim(node: &SimNode, epoch: &EpochHandle, slot: Slot) -> usize {
    node.sends()
        .iter()
        .filter(|sent| ATTACKED.chunk(epoch, &sent.message) == Some(slot))
        .filter(|sent| sent.dropped.contains(&NodeId::dummy(VICTIM)))
        .count()
}

fn direct_chunks_denied(denying: bool) -> Scenario {
    let scenario = match denying {
        true => deny_every_direct_chunk(large(PROPOSER)),
        false => large(PROPOSER),
    };
    let (scenario, arrivals) = chunks_arriving(scenario, VICTIM, &ATTACKED);
    let (scenario, events) = da_events(scenario, VICTIM);
    scenario.sim_check(move |swarm, _| {
        let epoch = epoch();
        assert_eq!(with_node(swarm, VICTIM, pulls), 0);
        for (slot, lane) in ATTACKED.lanes() {
            let (handed, denied) = with_node(swarm, PROPOSER, |sim| {
                let handed = ATTACKED.chunks_handed(sim, &epoch, VICTIM, slot).len();
                (handed, denied_to_the_victim(sim, &epoch, slot))
            });
            let direct = arrived(&arrivals, slot, Some(PROPOSER)).len();
            if denying {
                assert!(
                    denied > 0 && direct == 0 && handed == 0,
                    "{slot:?}: {denied}"
                );
            } else {
                assert!(
                    denied == 0 && direct == handed && handed > 0,
                    "{slot:?}: {direct}"
                );
            }
            let header = header_at(&events, slot, lane).expect("a header");
            let decoded = decoded_at(&events, slot, lane).expect("decoded");
            assert!(decoded < Offset::deadline(slot.0), "{slot:?}");
            assert_eq!(
                decoded > header,
                denying,
                "{slot:?}: {header:?} {decoded:?}"
            );
            assert!(
                with_node(swarm, VICTIM, |sim| root_vote(sim, slot, lane)),
                "{slot:?}"
            );
            included_fast_everywhere(swarm, slot, lane);
        }
    })
}

fn pull_blackhole(blackholed: bool) -> Scenario {
    let hatch = ATTACKED.hatch();
    let scenario = withhold_chunks(base(), &ATTACKED, &[VICTIM], true);
    let scenario = match blackholed {
        true => scenario
            .drop_kind(hatch.clone(), [VICTIM], [0, 1, 2], ["da-pull"])
            .check(|run, _| assert!(run.acted(0, WireAction::Drop) > 0)),
        false => scenario,
    };
    let (scenario, events) = da_events(scenario, VICTIM);
    scenario.sim_check(move |swarm, _| {
        assert!(with_node(swarm, VICTIM, pulls) > 0);
        let healed = Offset::deadline(hatch.end.0);
        for (slot, lane) in ATTACKED.lanes() {
            let deadline = Offset::deadline(slot.0);
            assert!(header_at(&events, slot, lane).is_some_and(|at| at < deadline));
            let decoded = decoded_at(&events, slot, lane).expect("decoded");
            if blackholed {
                assert!(decoded > healed, "{slot:?}: {decoded:?}");
            } else {
                let first_pull = deadline + preset::DELTA;
                assert!(
                    decoded > first_pull && decoded < deadline + preset::DELTA * 3,
                    "{slot:?}"
                );
            }
            let (entry, path, at) = with_node(swarm, VICTIM, |sim| committed(sim, slot, lane));
            assert!(entry.is_included(), "{slot:?}");
            assert_eq!(path, CommitPath::HaltingGadget, "{slot:?}");
            assert!(at < decoded, "{slot:?}");
            assert_eq!(with_node(swarm, VICTIM, |sim| voted(sim, slot, lane)), None);
        }
    })
}

struct Tainting {
    inner: NodeRouter,
    epoch: EpochHandle,
    tainted: TaintedSlots,
}

impl Router<WireMessage> for Tainting {
    fn route(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        if let Effect::Network(NetworkOutput::ToWire(outbound)) = &effect
            && let WireMessage::SignedHeader(frame) = &outbound.message
            && let Ok(message) = SignedHeaderMsg::read(frame.clone())
            && ATTACKED.scope(&self.epoch, message.signed_header.header.scope)
        {
            taint(&message.signed_header.header);
            let mut tainted = self.tainted.lock().expect("not poisoned");
            tainted.insert(message.signed_header.header.scope.slot);
        }
        self.inner.route(now, effect, sink);
    }
}

fn hollow_lanes(seed: u64) -> Vec<(Slot, Lane)> {
    let epoch = crate::rules::epoch(4, seed, HOLLOW);
    let lanes: Vec<(Slot, Lane)> = ATTACKED
        .slots
        .clone()
        .map(Slot)
        .filter_map(|slot| Some((slot, lane_of(&epoch, slot, PROPOSER)?)))
        .collect();
    assert!(lanes.len() >= 5, "{lanes:?}");
    lanes
}

fn mismatched_root(tainting: bool) -> Scenario {
    let tainted = TaintedSlots::default();
    let seed = match tainting {
        true => TAINTED_PAYLOADS_SEED,
        false => UNTAINTED_PAYLOADS_SEED,
    };
    let scenario = match tainting {
        true => {
            let tainted = Arc::clone(&tainted);
            large(PROPOSER)
                .seed(seed)
                .scheme(HOLLOW)
                .behavior(PROPOSER, move |inner, config, _| Tainting {
                    inner,
                    epoch: epoch_of(config),
                    tainted: Arc::clone(&tainted),
                })
        }
        false => base().seed(seed).scheme(HOLLOW),
    };
    let (scenario, logs) = da_logs(scenario, &STARVED);
    scenario.sim_check(move |swarm, _| {
        let tainted = tainted.lock().expect("not poisoned");
        let lanes = hollow_lanes(seed);
        if tainting {
            let attacked: BTreeSet<Slot> = lanes.iter().map(|(slot, _)| *slot).collect();
            assert_eq!(*tainted, attacked);
        }
        for (slot, lane) in lanes {
            for node in STARVED {
                let log = &logs[&node];
                assert!(header_at(log, slot, lane).is_some(), "{slot:?} node {node}");
                assert_eq!(
                    failed_to_decode(log, slot, lane),
                    tainting,
                    "{slot:?} node {node}"
                );
                assert_eq!(decoded_at(log, slot, lane).is_some(), !tainting, "{slot:?}");
                let root = with_node(swarm, node, |sim| root_vote(sim, slot, lane));
                assert!(tainting || root, "{slot:?} node {node}");
            }
            if tainting {
                let paths = excluded_at(swarm, &STARVED, slot, lane);
                assert!(
                    paths.iter().all(|path| *path == CommitPath::Fast),
                    "{slot:?}"
                );
            } else {
                included_fast_everywhere(swarm, slot, lane);
            }
        }
    })
}

fn headers_only(starving: bool) -> Scenario {
    let scenario = match starving {
        true => withhold_chunks(base(), &ATTACKED, &STARVED, false),
        false => base(),
    };
    let (mut scenario, logs) = da_logs(scenario, &STARVED);
    let mut arrivals = BTreeMap::new();
    for node in STARVED {
        let (next, arrived) = chunks_arriving(scenario, node, &ATTACKED);
        scenario = next;
        arrivals.insert(node, arrived);
    }
    scenario.sim_check(move |swarm, _| {
        for (slot, lane) in ATTACKED.lanes() {
            let deadline = Offset::deadline(slot.0);
            for node in STARVED {
                let header = header_at(&logs[&node], slot, lane);
                assert!(
                    header.is_some_and(|at| at < deadline),
                    "{slot:?} node {node}"
                );
                let chunks = arrived(&arrivals[&node], slot, None).len();
                assert_eq!(chunks == 0, starving, "{slot:?} node {node}: {chunks}");
                let decoded = decoded_at(&logs[&node], slot, lane).is_some();
                assert_eq!(decoded, !starving, "{slot:?} node {node}");
                let root = with_node(swarm, node, |sim| root_vote(sim, slot, lane));
                assert_eq!(root, !starving, "{slot:?} node {node}");
            }
            assert!(with_node(swarm, PROPOSER, |sim| root_vote(sim, slot, lane)));
            if starving {
                let paths = excluded_at(swarm, &ALL, slot, lane);
                assert!(
                    paths.iter().all(|path| *path == CommitPath::Fast),
                    "{slot:?}"
                );
            } else {
                included_fast_everywhere(swarm, slot, lane);
            }
        }
    })
}

scenario! {
    fn validators_each_seeing_only_one_proposer_s_chunks_tie_both_lanes_and_coda_includes_one() {
        disjoint_views(true)
    }

    fn validators_seeing_both_proposers_chunks_include_both_lanes_fast() {
        disjoint_views(false)
    }

    fn chunks_reaching_half_the_validators_in_the_next_slot_send_the_lane_to_coda() {
        straddling(true)
    }

    fn chunks_reaching_every_validator_in_their_slot_keep_the_lane_fast() {
        straddling(false)
    }

    fn a_validator_denied_the_proposer_s_direct_chunks_decodes_from_relays_without_a_pull() {
        direct_chunks_denied(true)
    }

    fn every_chunk_the_proposer_hands_a_validator_arrives() {
        direct_chunks_denied(false)
    }

    fn a_validator_whose_pulls_are_blackholed_finalizes_the_lane_and_decodes_only_once_they_flow() {
        pull_blackhole(true)
    }

    fn a_validator_that_missed_the_dispersal_decodes_by_pulling_before_the_data_deadline() {
        pull_blackhole(false)
    }

    fn chunks_that_decode_to_another_root_get_the_lane_excluded_by_every_correct_node() {
        mismatched_root(true)
    }

    fn chunks_that_encode_back_to_their_root_get_the_lane_included() {
        mismatched_root(false)
    }

    fn validators_given_headers_but_no_chunks_vote_bottom_and_no_one_finalizes_the_lane() {
        headers_only(true)
    }

    fn validators_given_their_chunks_vote_the_root_and_finalize_the_lane() {
        headers_only(false)
    }
}
