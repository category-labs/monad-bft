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

//! The metrics of one run (README.md lists them), from the ledger records,
//! the lifecycle probes and the network meters.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Write as _,
};

use monad_pq_api::{CommitPath, Entry, NodeId, Slot, Timestamp, TimestampDelta};
use monad_sim::Time;
use monad_sim_swarm::Swarm;
use serde_json::{Value, json};

use crate::{
    adapter::{self, SigModel, path_name},
    harness::{KindTraffic, SimNode, Traffic, assert_commits_agree},
    params::Params,
    run::{Outcome, Scenario},
};

pub struct Record {
    pub name: String,
    pub file: String,
    pub json: Value,
}

// a slot in a node's ledger: its BlockEntry was emitted
struct Finalized {
    // when the entry was emitted (in slot order, with its payloads), sim time
    at: i128,
    // Cadence's own commit of the slot here, if it made one, sim time
    committed_at: Option<i128>,
    path: CommitPath,
    // per lane: the proposer of the schedule, and whether its proposal is in
    lanes: Vec<(Option<NodeId>, bool)>,
    // included lanes whose proposal does not re-encode to its root
    invalid: u64,
    // the highest Coda view this node sent a VOTE-2 of for the slot; 0 is
    // the dummy view
    coda_view: Option<u64>,
}

impl Finalized {
    fn nonempty(&self) -> bool {
        self.lanes.iter().any(|(_, included)| *included)
    }
}

fn ms(nanos: i128) -> f64 {
    nanos as f64 / 1e6
}

fn signed_nanos(at: Timestamp) -> i128 {
    at.as_nanos() as i128
}

// nearest-rank percentiles of `values`
fn percentiles(values: &mut [f64]) -> Value {
    if values.is_empty() {
        return Value::Null;
    }
    values.sort_by(f64::total_cmp);
    let at = |p: f64| {
        let rank = ((p / 100.0) * values.len() as f64).ceil() as usize;
        round(values[rank.clamp(1, values.len()) - 1])
    };
    json!({
        "count": values.len(),
        "p50": at(50.0),
        "p90": at(90.0),
        "p99": at(99.0),
        "max": round(*values.last().unwrap()),
    })
}

fn round(value: f64) -> f64 {
    (value * 10.0).round() / 10.0
}

fn plus(a: Traffic, b: Traffic) -> Traffic {
    Traffic {
        messages: a.messages + b.messages,
        bytes: a.bytes + b.bytes,
    }
}

// the meter of a kind with the signature model's bytes
pub fn sized(traffic: Traffic, sig: SigModel, kind: &str) -> Traffic {
    Traffic {
        messages: traffic.messages,
        bytes: traffic.bytes + traffic.messages * sig.surcharge(kind) as u64,
    }
}

fn traffic_json(traffic: &KindTraffic, per_slot: f64) -> Value {
    let dropped_messages = traffic
        .sent
        .messages
        .saturating_sub(traffic.delivered.messages + traffic.discarded.messages);
    let dropped_bytes = traffic
        .sent
        .bytes
        .saturating_sub(traffic.delivered.bytes + traffic.discarded.bytes);
    json!({
        "sent_messages": traffic.sent.messages,
        "sent_bytes": traffic.sent.bytes,
        "delivered_messages": traffic.delivered.messages,
        "delivered_bytes": traffic.delivered.bytes,
        "discarded_messages": traffic.discarded.messages,
        "dropped_messages": dropped_messages,
        "dropped_bytes": dropped_bytes,
        "sent_messages_per_slot": round(traffic.sent.messages as f64 / per_slot),
        "sent_bytes_per_slot": round(traffic.sent.bytes as f64 / per_slot),
    })
}

// safety: no two nodes committed or emitted a slot differently
fn assert_agreement(swarm: &Swarm<SimNode>) {
    assert_commits_agree(swarm);
    let mut seen = BTreeMap::new();
    for id in swarm.node_ids() {
        swarm.with_node(&id, |node| {
            for (slot, record) in node.blocks() {
                let (first, agreed) = seen.entry(*slot).or_insert((id, record.entry.clone()));
                assert_eq!(
                    agreed, &record.entry,
                    "{id:?} and {first:?} emitted {slot:?}"
                );
            }
        });
    }
}

// a node's ledger: its emitted blocks with the probe's sim times
fn ledger_of(swarm: &Swarm<SimNode>, outcome: &Outcome, id: u64) -> BTreeMap<Slot, Finalized> {
    let probe = outcome.probes[&id].lock().unwrap();
    let nanos = |time: Time| time.0;
    swarm.with_node(&NodeId::dummy(id), |node| {
        let mut views: BTreeMap<Slot, u64> = BTreeMap::new();
        for key in node.own_votes().keys() {
            if key.kind == "coda-vote2" {
                let highest = views.entry(key.slot).or_default();
                *highest = (*highest).max(key.view);
            }
        }
        node.blocks()
            .iter()
            .map(|(slot, record)| {
                let entry = &record.entry;
                let lanes = record
                    .proposers
                    .iter()
                    .zip(entry.entries.iter())
                    .map(|(proposer, entry)| (*proposer, entry.is_included()))
                    .collect();
                let invalid = entry
                    .entries
                    .iter()
                    .zip(entry.proposals.iter())
                    .filter(|(entry, proposal)| entry.is_included() && proposal.is_none())
                    .count() as u64;
                let finalized = Finalized {
                    at: nanos(probe.block_at[slot]),
                    committed_at: probe.committed_at.get(slot).map(|(at, _)| nanos(*at)),
                    path: record.path,
                    lanes,
                    invalid,
                    coda_view: views.get(slot).copied(),
                };
                (*slot, finalized)
            })
            .collect()
    })
}

pub fn measure(scenario: &Scenario, outcome: &Outcome, params: &Params) -> Record {
    let swarm = &outcome.swarm;
    // safety: asserted, whatever the scenario
    assert_agreement(swarm);

    let faulty = scenario.faulty();
    let correct: Vec<u64> = (0..scenario.n).filter(|id| !faulty.contains(id)).collect();
    let ledgers: BTreeMap<u64, BTreeMap<Slot, Finalized>> = (0..scenario.n)
        .map(|id| (id, ledger_of(swarm, outcome, id)))
        .collect();
    let slots = scenario.slots;
    let deadline = |slot: u64| signed_nanos(scenario.deadline(slot));

    // per node
    let mut nodes = Vec::new();
    let mut paths: BTreeMap<&str, u64> = BTreeMap::new();
    let mut latencies = Vec::new();
    let mut latencies_by_path: BTreeMap<&str, Vec<f64>> = BTreeMap::new();
    let mut commit_latencies = Vec::new();
    let mut commit_latencies_by_path: BTreeMap<&str, Vec<f64>> = BTreeMap::new();
    // None: the node sent no VOTE-2 for the slot
    let mut coda_views: BTreeMap<Option<u64>, u64> = BTreeMap::new();
    let mut vote_equivocations = 0u64;
    for id in 0..scenario.n {
        let ledger = &ledgers[&id];
        let finalized = ledger.range(..Slot(slots)).count() as u64;
        let highest = ledger.keys().next_back().map(|slot| slot.0);
        // slots missing below the node's highest finalized slot (a state
        // sync skips the slots up to its anchor)
        let gaps = highest.map_or(0, |highest| highest + 1 - ledger.len() as u64);
        // the gaps as [from, to) ranges, the first 20
        let mut gap_ranges: Vec<[u64; 2]> = Vec::new();
        let mut next = 0u64;
        for slot in ledger.keys() {
            if slot.0 > next && gap_ranges.len() < 20 {
                gap_ranges.push([next, slot.0]);
            }
            next = slot.0 + 1;
        }
        let invalid: u64 = ledger
            .range(..Slot(slots))
            .map(|(_, record)| record.invalid)
            .sum();
        let probe = outcome.probes[&id].lock().unwrap();
        let cadence_commits = probe.committed_at.range(..Slot(slots)).count();
        let node = swarm.with_node(&NodeId::dummy(id), |node| {
            let (messages, bytes) = node
                .traffic()
                .iter()
                .map(|(kind, traffic)| sized(traffic.sent, scenario.sig, kind))
                .fold((0u64, 0u64), |(m, b), t| (m + t.messages, b + t.bytes));
            json!({
                "sent_messages": messages,
                "sent_bytes": bytes,
                "resent": node.resent(),
                "carried": node.carried().len(),
                "reemitted": node.reemitted(),
                "incarnation": node.incarnation(),
                "agreed_cap": node.agreed_cap().0,
                "exec_cap": node.exec_cap().0,
                "max_coda_view": node.max_coda_view(),
                "vote_equivocations": node.equivocations().len(),
            })
        });
        let mut json = json!({
            "id": id,
            "correct": !faulty.contains(&id),
            "finalized": finalized,
            "missing": slots - finalized,
            "gaps": gaps,
            "gap_ranges": gap_ranges,
            "invalid_proposals": invalid,
            "highest": highest,
            "cadence_commits": cadence_commits,
            "max_open": probe.max_open,
            "opened": probe.opened,
            "opened_late": probe.opened_late,
            "last_opened_late": probe.last_opened_late,
            "completed": probe.completed_count,
            "declined": probe.declined,
            "closed_unhalted": probe.closed_unhalted,
            "closed_uncommitted": probe.closed_uncommitted,
            "cap_jumps": probe.cap_jumps,
        });
        for (key, value) in node.as_object().expect("an object") {
            json[key] = value.clone();
        }
        nodes.push(json);
        if faulty.contains(&id) {
            continue;
        }
        vote_equivocations += node["vote_equivocations"].as_u64().unwrap_or(0);
        let mut node_paths: BTreeMap<&str, u64> = BTreeMap::new();
        for (slot, record) in ledger.range(..Slot(slots)) {
            let path = path_name(record.path);
            *paths.entry(path).or_default() += 1;
            *node_paths.entry(path).or_default() += 1;
            let latency = ms(record.at - deadline(slot.0));
            latencies.push(latency);
            latencies_by_path.entry(path).or_default().push(latency);
            if let Some(committed_at) = record.committed_at {
                let latency = ms(committed_at - deadline(slot.0));
                commit_latencies.push(latency);
                commit_latencies_by_path
                    .entry(path)
                    .or_default()
                    .push(latency);
            }
            if record.path == CommitPath::Coda {
                *coda_views.entry(record.coda_view).or_default() += 1;
            }
        }
        // this node's measured ledger records by path
        nodes.last_mut().expect("pushed")["paths"] = json!(node_paths);
    }

    // per slot, over the correct nodes
    let mut finalized_all = 0u64;
    let mut finalized_any = 0u64;
    let mut nonempty_slots = 0u64;
    let mut empty_slots = 0u64;
    let mut on_time = 0u64;
    // every correct node committed the slot through Cadence, on time
    let mut committed_on_time = 0u64;
    let on_time_nanos = i128::from(scenario.on_time_ms) * 1_000_000;
    // the latest emission of the slot over the correct nodes, if all did
    let mut all_at: BTreeMap<u64, (i128, bool)> = BTreeMap::new();
    for slot in 0..slots {
        let records: Vec<&Finalized> = correct
            .iter()
            .filter_map(|id| ledgers[id].get(&Slot(slot)))
            .collect();
        let Some(first) = records.first() else {
            continue;
        };
        finalized_any += 1;
        let full = first.nonempty();
        if full {
            nonempty_slots += 1;
        } else {
            empty_slots += 1;
        }
        if records.len() == correct.len() {
            finalized_all += 1;
            let latest = records.iter().map(|r| r.at).max().unwrap();
            if latest - deadline(slot) <= on_time_nanos {
                on_time += 1;
            }
            let committed = records
                .iter()
                .map(|r| r.committed_at)
                .collect::<Option<Vec<_>>>()
                .and_then(|at| at.into_iter().max());
            if committed.is_some_and(|latest| latest - deadline(slot) <= on_time_nanos) {
                committed_on_time += 1;
            }
            all_at.insert(slot, (latest, full));
        }
    }

    let recovery = scenario.heal_at.map(|heal| {
        let heal_nanos = signed_nanos(heal);
        let heal_slot = scenario.slot_at(heal);
        let mut missing = 0u64;
        let mut recovered = 0i128;
        let mut resume: Option<i128> = Some(0);
        // how the slots due by the heal that were emitted after it came
        let mut backlog_paths: BTreeMap<&str, u64> = BTreeMap::new();
        for id in &correct {
            let ledger = &ledgers[id];
            for slot in (0..slots).filter(|slot| deadline(*slot) <= heal_nanos) {
                match ledger.get(&Slot(slot)) {
                    Some(record) => {
                        recovered = recovered.max(record.at - heal_nanos);
                        if record.at > heal_nanos {
                            *backlog_paths.entry(path_name(record.path)).or_default() += 1;
                        }
                    }
                    None => missing += 1,
                }
            }
            // the node's first emission of a slot due after the heal
            let first = ledger
                .range(Slot(heal_slot)..Slot(slots))
                .map(|(_, record)| record.at)
                .min();
            resume = match (resume, first) {
                (Some(resume), Some(first)) => Some(resume.max(first - heal_nanos)),
                _ => None,
            };
        }
        let first_on_time = all_at
            .range(heal_slot..)
            .find(|(slot, (latest, full))| *full && latest - deadline(**slot) <= on_time_nanos)
            .map(|(slot, (latest, _))| (*slot, latest - heal_nanos));
        // the first slot due after the heal that every correct node
        // committed through Cadence itself
        let first_cadence = (heal_slot..slots).find(|slot| {
            correct.iter().all(|id| {
                ledgers[id]
                    .get(&Slot(*slot))
                    .is_some_and(|record| record.path != CommitPath::ChainSync)
            })
        });
        json!({
            "heal_ms": ms(heal_nanos),
            "heal_slot": heal_slot,
            "backlog_slots": heal_slot.min(slots),
            // (node, slot) pairs due by the heal that a correct node never
            // emitted
            "backlog_missing": missing,
            "backlog_paths": backlog_paths,
            // until every correct node emitted every slot due by the heal
            "recovery_ms": (missing == 0).then(|| round(ms(recovered.max(0)))),
            "resume_ms": resume.map(|resume| round(ms(resume.max(0)))),
            "first_on_time_slot": first_on_time.map(|(slot, _)| slot),
            "first_on_time_ms": first_on_time.map(|(_, at)| round(ms(at))),
            "first_cadence_slot": first_cadence,
        })
    });

    // lanes against the proposer schedule's occupancy: a lane held by a
    // correct proposer (not mute, selective, equivocating or silenced)
    // whose proposal the slot did not commit is lost; vacant lanes are not
    let silent: BTreeSet<u64> = scenario.silent_proposers.iter().copied().collect();
    let heal_slot = scenario.heal_at.map(|heal| scenario.slot_at(heal));
    let (mut lanes_total, mut occupied, mut occupied_correct, mut committed) =
        (0u64, 0u64, 0u64, 0u64);
    let (mut lost, mut lost_after_heal, mut lost_slots_after_heal) = (0u64, 0u64, 0u64);
    // per proposer: lanes it held (correct proposers only) and lost
    let mut held_by: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    for &slot in all_at.keys() {
        let Some(record) = correct.iter().find_map(|id| ledgers[id].get(&Slot(slot))) else {
            continue;
        };
        let mut lost_here = 0;
        for (holder, included) in &record.lanes {
            lanes_total += 1;
            committed += u64::from(*included);
            let Some(holder) = holder else {
                continue;
            };
            occupied += 1;
            let id = u64::from(*holder);
            if faulty.contains(&id) || silent.contains(&id) {
                continue;
            }
            occupied_correct += 1;
            let held = held_by.entry(id).or_default();
            held.0 += 1;
            if !included {
                lost += 1;
                lost_here += 1;
                held.1 += 1;
            }
        }
        if heal_slot.is_some_and(|heal| (heal..heal + 200).contains(&slot)) && lost_here > 0 {
            lost_after_heal += lost_here;
            lost_slots_after_heal += 1;
        }
    }
    // as proposer, over the slots every correct node finalized
    for node in nodes.iter_mut() {
        let id = node["id"].as_u64().expect("id");
        let (held, lost) = held_by.get(&id).copied().unwrap_or_default();
        node["lanes_held"] = json!(held);
        node["lanes_lost"] = json!(lost);
    }
    let lanes = json!({
        "total": lanes_total,
        "occupied": occupied,
        "occupied_correct": occupied_correct,
        "committed": committed,
        "lost_correct": lost,
        // in the 200 slots from the heal
        "lost_after_heal": heal_slot.map(|_| lost_after_heal),
        "lost_slots_after_heal": heal_slot.map(|_| lost_slots_after_heal),
    });

    // the timing claims, against GST: the heal, the last (re)boot, else
    // genesis. halt_after_gst_max_ms: the most any slot took, at the last
    // correct node, past max(GST, its deadline)
    let gst_at = scenario
        .heal_at
        .into_iter()
        .chain(scenario.restarts.iter().map(|(_, _, boot)| *boot))
        .chain(scenario.late.iter().map(|(_, boot)| *boot))
        .max();
    let gst = gst_at.map_or(i128::MIN, signed_nanos);
    let halt_after_gst = all_at
        .iter()
        .map(|(slot, (latest, _))| latest - deadline(*slot).max(gst))
        .max();
    let last_empty = all_at
        .iter()
        .filter(|(_, (_, full))| !*full)
        .map(|(slot, _)| *slot)
        .next_back();
    let last_opened_late = correct
        .iter()
        .filter_map(|id| outcome.probes[id].lock().unwrap().last_opened_late)
        .max();
    let timing = json!({
        "gst_ms": gst_at.map(|at| ms(signed_nanos(at))),
        "gst_slot": gst_at.map(|at| scenario.slot_at(at)),
        "halt_after_gst_max_ms": halt_after_gst.map(|nanos| round(ms(nanos))),
        "last_empty_slot": last_empty,
        "last_opened_late_slot": last_opened_late,
    });

    // traffic, over every node and the whole run: per slot some correct
    // node finalized, the tail after the measured slots included
    let finalized_run: BTreeSet<Slot> = correct
        .iter()
        .flat_map(|id| ledgers[id].keys().copied())
        .collect();
    let per_slot = finalized_run.len().max(1) as f64;
    let mut by_kind: BTreeMap<&'static str, KindTraffic> = BTreeMap::new();
    for id in 0..scenario.n {
        swarm.with_node(&NodeId::dummy(id), |node| {
            for (kind, traffic) in node.traffic() {
                let size = |traffic| sized(traffic, scenario.sig, kind);
                let sum = by_kind.entry(kind).or_default();
                sum.sent = plus(sum.sent, size(traffic.sent));
                sum.delivered = plus(sum.delivered, size(traffic.delivered));
                sum.discarded = plus(sum.discarded, size(traffic.discarded));
            }
        });
    }
    let total = by_kind
        .values()
        .fold(KindTraffic::default(), |sum, t| KindTraffic {
            sent: plus(sum.sent, t.sent),
            delivered: plus(sum.delivered, t.delivered),
            discarded: plus(sum.discarded, t.discarded),
        });
    let traffic: serde_json::Map<String, Value> = by_kind
        .iter()
        .map(|(kind, traffic)| (kind.to_string(), traffic_json(traffic, per_slot)))
        .collect();

    // the equivocated lanes (two signed pids) and which envelope the chain
    // took, the same at every node
    let equivocation = scenario.equivocator.as_ref().map(|_| {
        let seen = outcome.equivocated.lock().unwrap();
        let (mut both, mut a_won, mut b_won, mut none_won) = (0u64, 0u64, 0u64, 0u64);
        let mut equivocated_slots: BTreeSet<Slot> = BTreeSet::new();
        for ((slot, lane), pids) in seen.iter() {
            let (Some(a), Some(b)) = pids else {
                continue;
            };
            both += 1;
            equivocated_slots.insert(*slot);
            let entry = correct.iter().find_map(|id| {
                swarm.with_node(&NodeId::dummy(*id), |node| {
                    let record = node.blocks().get(slot)?;
                    Some(record.entry.entries.as_slice()[*lane])
                })
            });
            match entry {
                Some(Entry::Included(pid)) if pid.as_bytes() == a => a_won += 1,
                Some(Entry::Included(pid)) if pid.as_bytes() == b => b_won += 1,
                Some(Entry::Excluded) => none_won += 1,
                _ => {}
            }
        }
        json!({
            "lanes": both,
            "slots": equivocated_slots.len(),
            "committed_a": a_won,
            "committed_b": b_won,
            "committed_none": none_won,
        })
    });

    let node_slots = (slots * correct.len() as u64).max(1) as f64;
    let max_of = |key: &str| {
        nodes
            .iter()
            .filter(|node| node["correct"] == json!(true))
            .filter_map(|node| node[key].as_u64())
            .max()
            .unwrap_or(0)
    };
    let latency_json = percentiles(&mut latencies);
    let by_path = |latencies: &mut BTreeMap<&str, Vec<f64>>| -> serde_json::Map<String, Value> {
        latencies
            .iter_mut()
            .map(|(path, values)| (path.to_string(), percentiles(values)))
            .collect()
    };
    let end = scenario
        .deadline(slots)
        .checked_add_delta(TimestampDelta::from_millis(scenario.tail_ms))
        .expect("in range");
    let virtual_secs = ms(signed_nanos(end)) / 1e3;
    let wall_ms = outcome.wall.as_secs_f64() * 1e3;

    // bytes sent per validator and second of virtual time
    let mbps_per_node =
        total.sent.bytes as f64 * 8.0 / virtual_secs.max(1e-9) / scenario.n as f64 / 1e6;
    let partitions: Vec<Value> = scenario
        .partitions
        .iter()
        .map(|(window, groups)| {
            json!({
                "from_ms": ms(signed_nanos(window.start)),
                "to_ms": ms(signed_nanos(window.end)),
                "groups": groups,
            })
        })
        .collect();
    let times =
        |at: &[Timestamp]| -> Vec<f64> { at.iter().map(|at| ms(signed_nanos(*at))).collect() };
    let path_fraction: serde_json::Map<String, Value> = adapter::PATHS
        .iter()
        .map(|path| {
            let count = paths.get(path_name(*path)).copied().unwrap_or(0);
            let percent = round(100.0 * count as f64 / node_slots);
            (path_name(*path).to_string(), json!(percent))
        })
        .collect();
    let cadence = scenario.cadence();
    let mut json = json!({
        "label": params.label,
        "runtime": adapter::RUNTIME,
        "scenario": scenario.name(),
        "family": scenario.family,
        "variant": scenario.variant,
        "params": {
            "n": scenario.n,
            "f": scenario.f(),
            "seed": scenario.seed,
            "slots": slots,
            "sig": scenario.sig.name(),
            "da_scheme": format!("{:?}", adapter::scheme()),
            "delta_ms": scenario.delta_ms,
            "tau_ms": scenario.tau_ms,
            "lead_ms": scenario.lead_ms,
            "withhold_ms": scenario.withhold_ms,
            "repeater_ms": scenario.repeater_interval_ms(),
            "gate_width": cadence.concurrency.get(),
            "open_lead_ms": cadence.schedule.lead.as_millis(),
            "clock_skew_bound_ms": cadence.clock_skew.as_millis(),
            "book_window": cadence.book_window,
            "repeater_backoff_ms": scenario.repeater_backoff_ms(),
            "on_time_ms": scenario.on_time_ms,
            "network": scenario.network_json(),
            "engine": outcome.engine,
            "loss": scenario.loss,
            "partitions": partitions,
            "mute": scenario.mute,
            "silent_proposers": scenario.silent_proposers,
            "selective": scenario.selective,
            "equivocator": scenario.equivocator.as_ref().map(|(id, ..)| id),
            "restarts": scenario.restarts.iter().map(|(id, crash, boot)| json!([id, times(&[*crash, *boot])])).collect::<Vec<_>>(),
            "late": scenario.late.iter().map(|(id, boot)| json!([id, times(&[*boot])])).collect::<Vec<_>>(),
            "faulty": faulty,
        },
        "agreement": true,
        "slots": {
            "scheduled": slots,
            "finalized_all": finalized_all,
            "finalized_any": finalized_any,
            "nonempty": nonempty_slots,
            "empty": empty_slots,
            "on_time_all": on_time,
            "committed_on_time_all": committed_on_time,
        },
        "on_time_fraction": round(100.0 * on_time as f64 / slots.max(1) as f64),
        "paths": paths,
        "path_fraction": path_fraction,
        "coda_views": coda_views.iter().map(|(view, count)| (view.map_or("none".to_string(), |view| view.to_string()), json!(count))).collect::<serde_json::Map<_, _>>(),
        "gaps_max": max_of("gaps"),
        "missing_max": max_of("missing"),
        "invalid_proposals_max": max_of("invalid_proposals"),
        "vote_equivocations": vote_equivocations,
        "lanes": lanes,
        "phases": outcome.phases,
        "max_open": max_of("max_open"),
        "declined_max": max_of("declined"),
        "cap_jumps_max": max_of("cap_jumps"),
        "closed_uncommitted_max": max_of("closed_uncommitted"),
        "latency_ms": latency_json,
        "latency_ms_by_path": by_path(&mut latencies_by_path),
        "commit_latency_ms": percentiles(&mut commit_latencies),
        "commit_latency_ms_by_path": by_path(&mut commit_latencies_by_path),
        "recovery": recovery,
        "timing": timing,
        "traffic": {
            "per_slot_divisor": per_slot,
            "total": traffic_json(&total, per_slot),
            "sent_mbps_per_node": (mbps_per_node * 1e3).round() / 1e3,
            "by_kind": traffic,
        },
        "equivocation": equivocation,
        "nodes": nodes,
        "virtual_s": round(virtual_secs),
        "wall_ms": round(wall_ms),
    });
    // only when set: records without them read as before
    if let Some(bytes) = scenario.payload_bytes {
        json["params"]["payload_bytes"] = bytes.into();
    }
    if let Some(step) = scenario.sample_ms {
        json["params"]["sample_ms"] = step.into();
    }
    let file = format!(
        "{}--n{}-{}-seed{}.json",
        scenario.name().replace(['/', ' '], "_"),
        scenario.n,
        scenario.sig.name(),
        scenario.seed
    );
    Record {
        name: scenario.name(),
        file,
        json,
    }
}

pub fn emit(record: &Record, params: &Params) {
    let Some(dir) = &params.out else {
        return;
    };
    fs::create_dir_all(dir).expect("EVAL_OUT is a writable directory");
    let path = dir.join(&record.file);
    let mut file = fs::File::create(&path).expect("result file");
    writeln!(file, "{}", serde_json::to_string(&record.json).unwrap()).expect("written");
}

fn fmt_opt(value: &Value) -> String {
    match value {
        Value::Null => "-".to_string(),
        Value::Number(n) => match n.as_f64() {
            Some(f) if f.fract() == 0.0 => format!("{f:.0}"),
            Some(f) => format!("{f:.1}"),
            None => n.to_string(),
        },
        other => other.to_string(),
    }
}

pub fn print_table(records: &[Record]) {
    println!();
    println!(
        "| scenario | n | sig | seed | fin all/S | non-empty | on time | fast/coda/gadget/sync % | gaps | missing | lat p50/p99/max ms | commit p50/p99 ms | recovery ms | resume ms | 1st on-time ms | max open | jumps | msgs/slot | KB/slot | Mb/s/node | wall s |"
    );
    println!(
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"
    );
    for record in records {
        let j = &record.json;
        let p = &j["params"];
        let frac = |path: &str| fmt_opt(&j["path_fraction"][path]);
        let lat = &j["latency_ms"];
        let commit = &j["commit_latency_ms"];
        let rec = &j["recovery"];
        let get = |v: &Value, k: &str| fmt_opt(v.get(k).unwrap_or(&Value::Null));
        let total = &j["traffic"]["total"];
        println!(
            "| {} | {} | {} | {} | {}/{} | {} | {} | {}/{}/{}/{} | {} | {} | {}/{}/{} | {}/{} | {} | {} | {} | {} | {} | {} | {:.1} | {} | {:.1} |",
            record.name,
            p["n"],
            p["sig"].as_str().unwrap_or("?"),
            p["seed"],
            j["slots"]["finalized_all"],
            j["slots"]["scheduled"],
            j["slots"]["nonempty"],
            j["slots"]["on_time_all"],
            frac("fast"),
            frac("coda"),
            frac("gadget"),
            frac("chain-sync"),
            j["gaps_max"],
            j["missing_max"],
            get(lat, "p50"),
            get(lat, "p99"),
            get(lat, "max"),
            get(commit, "p50"),
            get(commit, "p99"),
            get(rec, "recovery_ms"),
            get(rec, "resume_ms"),
            get(rec, "first_on_time_ms"),
            j["max_open"],
            j["cap_jumps_max"],
            fmt_opt(&total["sent_messages_per_slot"]),
            total["sent_bytes_per_slot"].as_f64().unwrap_or(0.0) / 1024.0,
            fmt_opt(&j["traffic"]["sent_mbps_per_node"]),
            j["wall_ms"].as_f64().unwrap_or(0.0) / 1e3,
        );
    }
    println!();
}
