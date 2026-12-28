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

//! A proposer or chunk owner withholding or timing one lane's data, each with its control.

use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{Arc, Mutex},
};

use monad_mcp_node::config::{ProposalConfig, SourceKind};
use monad_pq_api::{ChorusDAEvent, Entry, Lane, ProposalDAEvent, da::DAOutput};
use monad_pq_cadence::PathEntry;
use monad_pq_harness::{
    prelude::*,
    sim::{LATENCY, time_at},
};

use crate::rules::{delta, ids, lag_ms, lane_of};

const SEED: u64 = 0xD15A;
const SCHEME: Scheme = Scheme::D33LeanSig;
const SLOTS: u64 = 60;
const ATTACKED: Range<u64> = 26..40;
const HATCH: Range<Slot> = Slot(ATTACKED.start - 6)..Slot(ATTACKED.end + 2);
const PROPOSER: u64 = 0;
const HOLDER: u64 = 1;
const STARVED: [u64; 2] = [2, 3];
const LATE: u64 = 3;
const RELAY_WITHHOLDER: u64 = 1;
const EARLY_LEAD: Duration = Duration::from_millis(200);
const RELEASED_AFTER_DEADLINE: Duration = Duration::from_millis(50);
const DIRECT_CHUNKS_AFTER_DEADLINE: Duration = Duration::from_millis(500);
const JUST_MS: i128 = 5;
const AFTER_VIEW_ONE_DECIDES_MS: i128 = 25;

#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    header: Option<Offset>,
    own_chunks: Option<Offset>,
    decoded: Option<Offset>,
}

type DaLog = Arc<Mutex<BTreeMap<(Slot, Lane), Seen>>>;
type Heard = Arc<Mutex<BTreeMap<Slot, Vec<Offset>>>>;

fn base() -> Scenario {
    Scenario::new(Question::Protocol, 4)
        .seed(SEED)
        .slots(SLOTS)
        .scheme(SCHEME)
}

// at 4 KiB one owner's chunks decode the proposal, so no relay is ever critical
fn large() -> Scenario {
    base().node_config(PROPOSER, |config| {
        config.node.proposal.source = SourceKind::Fixed;
        config.node.proposal.max_payload_bytes = Some(64 << 10);
    })
}

fn propose_before_deadline() -> Duration {
    ProposalConfig::default()
        .propose_before_deadline
        .as_duration()
}

fn epoch() -> EpochHandle {
    crate::rules::epoch(4, SEED, SCHEME)
}

fn epoch_of(config: &Config) -> EpochHandle {
    config.node.epoch_manager().expect("schedules").genesis()
}

fn attacked_lanes() -> Vec<(Slot, Lane)> {
    let epoch = epoch();
    let lanes: Vec<(Slot, Lane)> = ATTACKED
        .map(Slot)
        .filter_map(|slot| Some((slot, lane_of(&epoch, slot, PROPOSER)?)))
        .collect();
    assert!(lanes.len() >= 5, "{lanes:?}");
    lanes
}

fn offset_of(now: Timestamp) -> Offset {
    Offset::from_nanos(i128::try_from(now.as_nanos()).expect("fits"))
}

fn plus_ms(at: Offset, ms: i128) -> Offset {
    Offset::from_nanos(at.as_nanos() + ms * 1_000_000)
}

fn ms_after(at: Offset, from: Offset) -> i128 {
    (at.as_nanos() - from.as_nanos()) / 1_000_000
}

fn data_deadline(slot: Slot) -> Offset {
    Offset::deadline(slot.0) + delta() * 3
}

fn adoption_gate(slot: Slot) -> Offset {
    Offset::deadline(slot.0) + delta() * 2
}

fn attacked_lane_chunk(epoch: &EpochHandle, message: &WireMessage) -> Option<Slot> {
    let WireMessage::Chunk(_) = message else {
        return None;
    };
    let scope = da_scope(message)?;
    let own = lane_of(epoch, scope.slot, PROPOSER) == Some(scope.lane);
    (own && ATTACKED.contains(&scope.slot.0)).then_some(scope.slot)
}

fn wait_until(now: Time, arrival: Offset) -> Option<Duration> {
    let latency = i128::try_from(LATENCY.as_nanos()).expect("fits");
    let wait = u64::try_from(time_at(arrival).0 - latency - now.0).ok()?;
    (wait > 0).then(|| Duration::from_nanos(wait))
}

fn hold_chunks(
    scenario: Scenario,
    sender: u64,
    victims: &[u64],
    arrive_at: impl Fn(Slot) -> Offset + Clone + Send + Sync + 'static,
) -> Scenario {
    let victims = ids(victims.iter().copied());
    scenario.sim_delay_during(HATCH.start, HATCH.end, [sender], move |config| {
        let (epoch, victims, arrive_at) = (epoch_of(config), victims.clone(), arrive_at.clone());
        Box::new(move |now, message, to| {
            let slot = attacked_lane_chunk(&epoch, message)?;
            if !victims.contains(&to) {
                return None;
            }
            wait_until(now, arrive_at(slot))
        })
    })
}

fn honest_but_slow_link(
    scenario: Scenario,
    sender: u64,
    victims: &[u64],
    arrive_at: impl Fn(Slot) -> Offset + Clone + Send + Sync + 'static,
) -> Scenario {
    hold_chunks(scenario, sender, victims, arrive_at)
}

fn drop_chunks(scenario: Scenario, sender: u64, victims: &[u64]) -> Scenario {
    let victims = ids(victims.iter().copied());
    scenario.sim_drop_during(HATCH.start, HATCH.end, [sender], move |config| {
        let (epoch, victims) = (epoch_of(config), victims.clone());
        Box::new(move |link, message| {
            link.from == NodeId::dummy(sender)
                && victims.contains(&link.to)
                && attacked_lane_chunk(&epoch, &message.message).is_some()
        })
    })
}

fn path_votes_reach_late(scenario: Scenario, after_gate_ms: i128) -> Scenario {
    let others: Vec<u64> = (0..4).filter(|node| *node != LATE).collect();
    scenario.sim_delay_during(HATCH.start, HATCH.end, others, move |config| {
        let epoch = epoch_of(config);
        Box::new(move |now, message, to| {
            let slot = message_slot(message)?;
            let attacked = ATTACKED.contains(&slot.0) && lane_of(&epoch, slot, PROPOSER).is_some();
            if !attacked || to != NodeId::dummy(LATE) || wire_kind(message) != "path-vote" {
                return None;
            }
            wait_until(now, plus_ms(adoption_gate(slot), after_gate_ms))
        })
    })
}

fn da_log(scenario: Scenario, node: u64) -> (Scenario, DaLog) {
    let log = DaLog::default();
    let record = Arc::clone(&log);
    let scenario = scenario.sim_observe(node, move |now, effect| {
        let Effect::Da(DAOutput::Consensus(slot, ChorusDAEvent { j, event })) = effect else {
            return;
        };
        let at = offset_of(now);
        let mut log = record.lock().expect("not poisoned");
        let seen = log.entry((*slot, *j)).or_default();
        let first = match event {
            ProposalDAEvent::HeaderReceived(_) => &mut seen.header,
            ProposalDAEvent::ObligationFulfilled(_) => &mut seen.own_chunks,
            ProposalDAEvent::Resolved(_, Ok(_)) => &mut seen.decoded,
            ProposalDAEvent::Resolved(_, Err(_)) => return,
        };
        first.get_or_insert(at);
    });
    (scenario, log)
}

fn da_logs(mut scenario: Scenario, nodes: &[u64]) -> (Scenario, BTreeMap<u64, DaLog>) {
    let mut logs = BTreeMap::new();
    for node in nodes {
        let (next, log) = da_log(scenario, *node);
        scenario = next;
        logs.insert(*node, log);
    }
    (scenario, logs)
}

fn seen(logs: &BTreeMap<u64, DaLog>, node: u64, slot: Slot, lane: Lane) -> Seen {
    let log = logs[&node].lock().expect("not poisoned");
    log.get(&(slot, lane)).copied().unwrap_or_default()
}

fn path_votes_heard(scenario: Scenario, node: u64) -> (Scenario, Heard) {
    let heard = Heard::default();
    let record = Arc::clone(&heard);
    let scenario = scenario.sim_observe(node, move |now, effect| {
        if let Some((_, CadenceWireMsg::PathVote { slot, .. })) = inbound_cadence(effect) {
            let mut heard = record.lock().expect("not poisoned");
            heard.entry(*slot).or_default().push(offset_of(now));
        }
    });
    (scenario, heard)
}

fn with_node<T>(swarm: &Swarm<SimNode>, node: u64, read: impl FnOnce(&SimNode) -> T) -> T {
    swarm.with_node(&NodeId::dummy(node), read)
}

fn voted(node: &SimNode, slot: Slot, lane: Lane) -> Option<Entry> {
    node.sent_votes()
        .into_iter()
        .find_map(|sent| match sent.message {
            CadenceWireMsg::Vote {
                slot: voted,
                entries,
                ..
            } if voted == slot => Some(entries[lane]),
            _ => None,
        })
}

fn path_voted(node: &SimNode, slot: Slot, lane: Lane) -> Option<PathEntry> {
    node.sent_votes()
        .into_iter()
        .find_map(|sent| match sent.message {
            CadenceWireMsg::PathVote {
                slot: voted,
                entries,
                ..
            } if voted == slot => Some(entries[lane]),
            _ => None,
        })
}

fn sent_at(node: &SimNode, slot: Slot, kind: &str, view: u64) -> Option<Offset> {
    node.own_votes()
        .iter()
        .filter(|((voted, sent, at_view), _)| *voted == slot && *sent == kind && *at_view == view)
        .flat_map(|(_, by_message)| by_message.values().flat_map(|by| by.values()))
        .min()
        .copied()
}

fn committed(node: &SimNode, slot: Slot, lane: Lane) -> (Entry, CommitPath, Offset) {
    let (metablock, path, at) = node.commits().get(&slot).expect("committed");
    (metablock[lane], *path, *at)
}

fn included_on(node: &SimNode, slot: Slot, lane: Lane, on: CommitPath) -> bool {
    let (entry, path, _) = committed(node, slot, lane);
    entry.pid().is_some() && path == on
}

fn direct_chunks_handed(node: &SimNode, epoch: &EpochHandle, to: u64, slot: Slot) -> Vec<Time> {
    node.sends()
        .iter()
        .filter(|sent| attacked_lane_chunk(epoch, &sent.message) == Some(slot))
        .flat_map(|sent| sent.to.iter())
        .filter(|(recipient, _)| *recipient == NodeId::dummy(to))
        .map(|(_, at)| *at)
        .collect()
}

fn pulls(node: &SimNode) -> usize {
    node.sends()
        .iter()
        .filter(|sent| sent.kind == "da-pull")
        .count()
}

fn full_dispersal() -> Scenario {
    let (scenario, logs) = da_logs(large(), &[1, 2, 3]);
    scenario.sim_check(move |swarm, _| {
        for (slot, lane) in attacked_lanes() {
            let votes: Vec<Offset> = (0..4)
                .map(|node| {
                    with_node(swarm, node, |sim| {
                        assert!(included_on(sim, slot, lane, CommitPath::Fast), "{slot:?}");
                        assert!(voted(sim, slot, lane).is_some_and(|e| e.pid().is_some()));
                        sent_at(sim, slot, "vote", 0).expect("voted")
                    })
                })
                .collect();
            let (first, last) = (votes.iter().min(), votes.iter().max());
            let spread = ms_after(*last.expect("voted"), *first.expect("voted"));
            assert!(spread <= 20, "{slot:?}: votes at {votes:?}");
            for node in 1..4 {
                let decoded = seen(&logs, node, slot, lane).decoded.expect("decoded");
                assert!(decoded < Offset::deadline(slot.0), "{slot:?} node {node}");
            }
        }
    })
}

fn early_votes_for_a_subset() -> Scenario {
    let held = hold_chunks(large(), PROPOSER, &STARVED, |slot| {
        Offset::deadline(slot.0) - propose_before_deadline() + EARLY_LEAD
    });
    let (scenario, logs) = da_logs(held.outcome(Outcome::Characterize), &STARVED);
    scenario.sim_check(move |swarm, _| {
        for (slot, lane) in attacked_lanes() {
            let vote_at = |node| {
                with_node(swarm, node, |sim| {
                    assert!(voted(sim, slot, lane).is_some_and(|e| e.pid().is_some()));
                    sent_at(sim, slot, "vote", 0).expect("voted")
                })
            };
            let early = vote_at(PROPOSER).max(vote_at(HOLDER));
            for node in STARVED {
                let late = vote_at(node);
                let gap = ms_after(late, early);
                assert!(gap >= 150, "{slot:?} node {node}: {gap} ms after {early:?}");
                let own = seen(&logs, node, slot, lane).own_chunks.expect("arrived");
                assert!(own > early && own <= late, "{slot:?} node {node}: {own:?}");
            }
        }
    })
}

fn minimal_dispersal() -> Scenario {
    let withheld = drop_chunks(large(), PROPOSER, &STARVED);
    let (scenario, logs) = da_logs(withheld.outcome(Outcome::Characterize), &STARVED);
    scenario.sim_check(move |swarm, _| {
        for (slot, lane) in attacked_lanes() {
            let deadline = Offset::deadline(slot.0);
            for node in STARVED {
                let seen = seen(&logs, node, slot, lane);
                assert!(
                    seen.header.is_some_and(|at| at < deadline),
                    "{slot:?}: {seen:?}"
                );
                assert!(seen.own_chunks.is_none_or(|at| at > deadline), "{seen:?}");
                let vote = with_node(swarm, node, |sim| voted(sim, slot, lane));
                assert_eq!(vote, Some(Entry::Excluded), "{slot:?} node {node}");
            }
            for node in 0..4 {
                let coda = with_node(swarm, node, |sim| {
                    included_on(sim, slot, lane, CommitPath::Coda)
                });
                assert!(coda, "{slot:?} node {node}");
            }
        }
    })
}

fn relays_critical(scenario: Scenario) -> Scenario {
    hold_chunks(scenario, PROPOSER, &[LATE], |slot| {
        Offset::deadline(slot.0) + DIRECT_CHUNKS_AFTER_DEADLINE
    })
}

fn relays_decode_without_the_proposer() -> Scenario {
    let (scenario, logs) = da_logs(relays_critical(large()), &[LATE]);
    scenario.sim_check(move |swarm, _| {
        assert_eq!(with_node(swarm, LATE, pulls), 0);
        let epoch = epoch();
        for (slot, lane) in attacked_lanes() {
            let decoded = seen(&logs, LATE, slot, lane).decoded.expect("decoded");
            assert!(decoded < Offset::deadline(slot.0), "{slot:?}: {decoded:?}");
            let direct = with_node(swarm, PROPOSER, |sim| {
                direct_chunks_handed(sim, &epoch, LATE, slot)
            });
            assert!(
                !direct.is_empty(),
                "{slot:?}: no direct chunks to node {LATE}"
            );
            let late = direct
                .iter()
                .all(|at| *at > time_at(Offset::deadline(slot.0)));
            assert!(
                late,
                "{slot:?}: the proposer's own chunks reached node {LATE} by D"
            );
            let fast = with_node(swarm, LATE, |sim| {
                included_on(sim, slot, lane, CommitPath::Fast)
            });
            assert!(fast, "{slot:?}");
        }
    })
}

fn relay_withheld() -> Scenario {
    let attacked = drop_chunks(relays_critical(large()), RELAY_WITHHOLDER, &[LATE]);
    let (scenario, logs) = da_logs(attacked.outcome(Outcome::Characterize), &[LATE]);
    scenario.sim_check(move |swarm, _| {
        assert!(with_node(swarm, LATE, pulls) > 0);
        let direct = i128::try_from(DIRECT_CHUNKS_AFTER_DEADLINE.as_millis()).expect("fits");
        for (slot, lane) in attacked_lanes() {
            let decoded = seen(&logs, LATE, slot, lane).decoded.expect("decoded");
            let after = lag_ms(slot, decoded);
            assert!(
                after > 0 && after < direct,
                "{slot:?}: decoded {after} ms after D"
            );
            let gadget = with_node(swarm, LATE, |sim| {
                included_on(sim, slot, lane, CommitPath::HaltingGadget)
            });
            assert!(gadget, "{slot:?}");
        }
    })
}

fn released_after_the_deadline() -> Scenario {
    let victims = [1, 2, 3];
    let released = hold_chunks(large(), PROPOSER, &victims, |slot| {
        Offset::deadline(slot.0) + RELEASED_AFTER_DEADLINE
    });
    let (scenario, logs) = da_logs(released.outcome(Outcome::Characterize), &victims);
    scenario.sim_check(move |swarm, _| {
        for (slot, lane) in attacked_lanes() {
            let deadline = Offset::deadline(slot.0);
            for node in victims {
                let decoded = seen(&logs, node, slot, lane).decoded.expect("resolvable");
                assert!(decoded > deadline, "{slot:?} node {node}: {decoded:?}");
                let vote = with_node(swarm, node, |sim| voted(sim, slot, lane));
                assert_eq!(vote, Some(Entry::Excluded), "{slot:?} node {node}");
            }
            for node in 0..4 {
                let (entry, path, _) = with_node(swarm, node, |sim| committed(sim, slot, lane));
                assert_eq!(
                    (entry, path),
                    (Entry::Excluded, CommitPath::Fast),
                    "{slot:?}"
                );
            }
        }
    })
}

fn landing_at_the_data_deadline(after_ms: i128) -> Scenario {
    let arrive_at = move |slot| plus_ms(data_deadline(slot), after_ms);
    let held = hold_chunks(large(), PROPOSER, &STARVED, arrive_at);
    let held = honest_but_slow_link(held, HOLDER, &STARVED, arrive_at);
    let (scenario, logs) = da_logs(held.outcome(Outcome::Characterize), &STARVED);
    scenario.sim_check(move |swarm, _| {
        for (slot, lane) in attacked_lanes() {
            for node in STARVED {
                let decoded = seen(&logs, node, slot, lane).decoded.expect("decoded");
                assert_eq!(ms_after(decoded, data_deadline(slot)), after_ms, "{slot:?}");
                let (vote, path_vote) = with_node(swarm, node, |sim| {
                    (voted(sim, slot, lane), path_voted(sim, slot, lane))
                });
                assert_eq!(vote, Some(Entry::Excluded), "{slot:?} node {node}");
                let root = matches!(path_vote, Some(PathEntry::Fallback(Entry::Included(_))));
                let bottom = path_vote == Some(PathEntry::Fallback(Entry::Excluded));
                let expected = if after_ms < 0 { root } else { bottom };
                assert!(expected, "{slot:?} node {node}: {path_vote:?}");
            }
            for node in 0..4 {
                let coda = with_node(swarm, node, |sim| {
                    included_on(sim, slot, lane, CommitPath::Coda)
                });
                assert!(coda, "{slot:?} node {node}");
            }
        }
    })
}

fn clean_set_completed(after_gate_ms: i128) -> Scenario {
    let scenario = path_votes_reach_late(drop_chunks(large(), PROPOSER, &STARVED), after_gate_ms);
    let (scenario, heard) = path_votes_heard(scenario.outcome(Outcome::Characterize), LATE);
    scenario.sim_check(move |swarm, _| {
        let heard = heard.lock().expect("not poisoned");
        for (slot, lane) in attacked_lanes() {
            let gate = adoption_gate(slot);
            let mut arrivals = heard[&slot].clone();
            arrivals.sort();
            let completing = arrivals[1];
            assert_eq!(
                ms_after(completing, gate),
                after_gate_ms,
                "{slot:?}: the completing path vote's landing time is the attack's only trace before the gate"
            );
            let (_, others, decided) = with_node(swarm, PROPOSER, |sim| committed(sim, slot, lane));
            assert_eq!(others, CommitPath::Coda, "{slot:?}");
            let (entry, path, _) = with_node(swarm, LATE, |sim| committed(sim, slot, lane));
            let vote1 = with_node(swarm, LATE, |sim| sent_at(sim, slot, "coda-vote1", 1));
            assert!(entry.pid().is_some(), "{slot:?}");
            if after_gate_ms < AFTER_VIEW_ONE_DECIDES_MS {
                assert_eq!(path, CommitPath::Coda, "{slot:?}");
                let started = vote1.expect("took part in view 1");
                assert_eq!(ms_after(started, gate), after_gate_ms.max(0), "{slot:?}");
            } else {
                assert_eq!(path, CommitPath::HaltingGadget, "{slot:?}");
                assert!(vote1.is_none_or(|at| at > decided), "{slot:?}: {vote1:?}");
            }
        }
    })
}

scenario! {
    fn a_proposer_dispersing_in_full_keeps_its_lane_fast_with_every_vote_on_time() {
        full_dispersal()
    }

    fn a_proposer_holding_its_chunks_back_from_two_validators_has_the_others_vote_first() {
        early_votes_for_a_subset()
    }

    fn a_proposer_giving_its_chunks_to_one_owner_only_sends_its_lane_to_coda() {
        minimal_dispersal()
    }

    fn with_the_proposer_s_chunks_late_a_validator_decodes_from_two_owners_relays() {
        relays_decode_without_the_proposer()
    }

    fn an_owner_withholding_its_relays_leaves_a_validator_without_the_lane_until_it_pulls() {
        relay_withheld()
    }

    fn chunks_released_after_the_deadline_decode_but_the_lane_is_excluded() {
        released_after_the_deadline()
    }

    fn chunks_landing_just_before_the_data_deadline_give_the_starved_a_fallback_root() {
        landing_at_the_data_deadline(-JUST_MS)
    }

    fn chunks_landing_just_after_the_data_deadline_give_the_starved_a_fallback_bottom() {
        landing_at_the_data_deadline(JUST_MS)
    }

    fn a_clean_set_completed_just_before_the_adoption_gate_behaves_as_if_unattacked() {
        clean_set_completed(-JUST_MS)
    }

    fn a_clean_set_completed_just_after_the_adoption_gate_still_decides_in_view_one() {
        clean_set_completed(JUST_MS)
    }

    fn a_clean_set_completed_after_view_one_decides_misses_it_for_the_halting_gadget() {
        clean_set_completed(AFTER_VIEW_ONE_DECIDES_MS)
    }
}
