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

//! The metrics of one run (README.md lists them), from the ledgers, the
//! lifecycle probes, the network tap and the signature counters.

use std::{collections::BTreeMap, fs, io::Write as _};

use monad_mcp_common::{Slot, Timestamp};
use monad_pq_chorus::PqPath;
use monad_pq_node::common::NodeId;
use serde_json::{Value, json};

use crate::{
    adapter,
    harness::{Finalized, KindTraffic, assert_agreement},
    params::{Params, sig_name},
    run::{Outcome, Scenario},
};

pub struct Record {
    pub name: String,
    pub file: String,
    pub json: Value,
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

fn path_name(path: PqPath) -> &'static str {
    match path {
        PqPath::Fast => "fast",
        PqPath::Coda => "coda",
        PqPath::Gadget => "gadget",
    }
}

fn nonempty(record: &Finalized) -> bool {
    record
        .pattern
        .as_ref()
        .into_indexed_iter()
        .any(|(_, pid)| pid.is_some())
}

// the operators with more than one key (none: every key is an operator):
// their keys and the uplink the keys share
fn operators_json(scenario: &Scenario) -> Value {
    if !scenario.has_operators() {
        return Value::Null;
    }
    let single = scenario
        .operators
        .iter()
        .filter(|keys| keys.len() == 1)
        .count();
    let multi: Vec<Value> = scenario
        .operators
        .iter()
        .filter(|keys| keys.len() > 1)
        .map(|keys| {
            json!({
                "keys": keys,
                "uplink_mbps": scenario.operator_uplink_mbps(keys.len()),
            })
        })
        .collect();
    json!({
        "multi_key": multi,
        "single_key": single,
        "single_key_uplink_mbps": scenario.operator_uplink_mbps(1),
    })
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

pub fn measure(scenario: &Scenario, outcome: &Outcome, params: &Params) -> Record {
    let swarm = &outcome.swarm;
    // safety: asserted, whatever the scenario
    assert_agreement(swarm);

    let faulty = scenario.faulty();
    let correct: Vec<u64> = (0..scenario.n).filter(|id| !faulty.contains(id)).collect();
    let ledgers: BTreeMap<u64, BTreeMap<Slot, Finalized>> = (0..scenario.n)
        .map(|id| {
            let ledger = swarm.with_node(&NodeId::dummy(id), |node| node.finalized().clone());
            (id, ledger)
        })
        .collect();
    let slots = scenario.slots;
    let deadline = |slot: u64| signed_nanos(scenario.deadline(slot));

    // per node
    let mut nodes = Vec::new();
    let mut paths: BTreeMap<&str, u64> = BTreeMap::new();
    let mut latencies = Vec::new();
    let mut latencies_by_path: BTreeMap<&str, Vec<f64>> = BTreeMap::new();
    let mut coda_views: BTreeMap<u64, u64> = BTreeMap::new();
    for id in 0..scenario.n {
        let ledger = &ledgers[&id];
        let finalized = ledger.range(..Slot(slots)).count() as u64;
        let highest = ledger.keys().next_back().map(|slot| slot.0);
        // slots missing below the node's highest finalized slot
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
        // slots in the ledger without the payload of some committed lane
        let payloadless: Vec<u64> = ledger
            .range(..Slot(slots))
            .filter(|(_, record)| record.unresolved > 0)
            .map(|(slot, _)| slot.0)
            .collect();
        let mut payloadless_ranges: Vec<[u64; 2]> = Vec::new();
        for &slot in &payloadless {
            let extends = payloadless_ranges
                .last()
                .is_some_and(|range| range[1] == slot);
            if extends {
                payloadless_ranges.last_mut().expect("some")[1] = slot + 1;
            } else if payloadless_ranges.len() < 20 {
                payloadless_ranges.push([slot, slot + 1]);
            }
        }
        let probe = outcome.probes[&id].lock().unwrap();
        let traffic = swarm.with_node(&NodeId::dummy(id), |node| {
            node.traffic().values().fold((0u64, 0u64), |(m, b), t| {
                (m + t.sent.messages, b + t.sent.bytes)
            })
        });
        nodes.push(json!({
            "id": id,
            "correct": !faulty.contains(&id),
            "finalized": finalized,
            "missing": slots - finalized,
            "gaps": gaps,
            "gap_ranges": gap_ranges,
            "payloadless": payloadless.len(),
            "payloadless_ranges": payloadless_ranges,
            "complete": finalized - payloadless.len() as u64,
            "highest": highest,
            "max_open": probe.max_open,
            "max_fallback": probe.max_fallback,
            "opened": probe.opened,
            "opened_late": probe.opened_late,
            "last_opened_late": probe.last_opened_late,
            "completed": probe.completed_count,
            "closed_uncompleted": probe.closed_uncompleted,
            "cap_jumps": probe.cap_jumps,
            "sent_messages": traffic.0,
            "sent_bytes": traffic.1,
        }));
        if faulty.contains(&id) {
            continue;
        }
        let mut node_paths: BTreeMap<&str, u64> = BTreeMap::new();
        for (slot, record) in ledger.range(..Slot(slots)) {
            *paths.entry(path_name(record.path)).or_default() += 1;
            *node_paths.entry(path_name(record.path)).or_default() += 1;
            let latency = ms(signed_nanos(record.at) - deadline(slot.0));
            latencies.push(latency);
            latencies_by_path
                .entry(path_name(record.path))
                .or_default()
                .push(latency);
            if let Some(view) = record.at_view {
                *coda_views.entry(view).or_default() += 1;
            }
        }
        // this node's measured ledger records by path
        nodes.last_mut().expect("pushed")["paths"] = json!(node_paths);
    }

    // per slot, over the correct nodes
    let mut finalized_all = 0u64;
    // finalized with every committed payload at every correct node
    let mut complete_all = 0u64;
    let mut finalized_any = 0u64;
    let mut nonempty_slots = 0u64;
    let mut empty_slots = 0u64;
    let mut on_time = 0u64;
    let on_time_nanos = i128::from(scenario.on_time_ms) * 1_000_000;
    // the latest finalization of the slot over the correct nodes, if all did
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
        let full = nonempty(first);
        if full {
            nonempty_slots += 1;
        } else {
            empty_slots += 1;
        }
        if records.len() == correct.len() {
            finalized_all += 1;
            if records.iter().all(|record| record.unresolved == 0) {
                complete_all += 1;
            }
            let latest = records.iter().map(|r| signed_nanos(r.at)).max().unwrap();
            if latest - deadline(slot) <= on_time_nanos {
                on_time += 1;
            }
            all_at.insert(slot, (latest, full));
        }
    }

    let recovery = scenario.heal_at.map(|heal| {
        let heal_nanos = signed_nanos(heal);
        // payload-complete: a slot written without a payload is missing
        let mut missing = 0u64;
        let mut recovered = 0i128;
        // headers: any ledger record counts
        let mut header_missing = 0u64;
        let mut header_recovered = 0i128;
        let mut payloadless = 0u64;
        let mut resume: Option<i128> = Some(0);
        for id in &correct {
            let ledger = &ledgers[id];
            for slot in (0..slots).filter(|slot| deadline(*slot) <= heal_nanos) {
                match ledger.get(&Slot(slot)) {
                    Some(record) => {
                        let at = signed_nanos(record.at) - heal_nanos;
                        header_recovered = header_recovered.max(at);
                        if record.unresolved == 0 {
                            recovered = recovered.max(at);
                        } else {
                            payloadless += 1;
                            missing += 1;
                        }
                    }
                    None => {
                        missing += 1;
                        header_missing += 1;
                    }
                }
            }
            // the node's first finalization of a slot due after the heal
            let first = ledger
                .range(Slot(scenario.slot_at(heal))..Slot(slots))
                .map(|(_, record)| signed_nanos(record.at))
                .min();
            resume = match (resume, first) {
                (Some(resume), Some(first)) => Some(resume.max(first - heal_nanos)),
                _ => None,
            };
        }
        let first_on_time = all_at
            .range(scenario.slot_at(heal)..)
            .find(|(slot, (latest, full))| *full && latest - deadline(**slot) <= on_time_nanos)
            .map(|(slot, (latest, _))| (*slot, latest - heal_nanos));
        let backlog = scenario.slot_at(heal).min(slots);
        json!({
            "heal_ms": ms(heal_nanos),
            "heal_slot": scenario.slot_at(heal),
            "backlog_slots": backlog,
            // (node, slot) pairs due by the heal that a correct node never
            // finalized, or wrote without a committed payload
            "backlog_missing": missing,
            "backlog_payloadless": payloadless,
            // until every correct node holds every slot due by the heal with
            // all its payloads; header_recovery_ms: with any ledger record
            "recovery_ms": (missing == 0).then(|| round(ms(recovered.max(0)))),
            "header_missing": header_missing,
            "header_recovery_ms": (header_missing == 0).then(|| round(ms(header_recovered.max(0)))),
            "resume_ms": resume.map(|resume| round(ms(resume.max(0)))),
            "first_on_time_slot": first_on_time.map(|(slot, _)| slot),
            "first_on_time_ms": first_on_time.map(|(_, at)| round(ms(at))),
        })
    });

    // lanes against the proposer schedule's occupancy: a lane held by a
    // correct proposer (not mute, selective, equivocating or silenced)
    // whose proposal the slot did not commit is lost; vacant lanes are not
    let proposers = scenario
        .config(0, scenario.seed)
        .base
        .epoch_manager()
        .expect("epoch")
        .genesis();
    let silent: std::collections::BTreeSet<u64> =
        scenario.silent_proposers.iter().copied().collect();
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
        let Ok(set) = proposers.proposers_at(Slot(slot)) else {
            continue;
        };
        let lanes: Vec<bool> = record
            .pattern
            .as_ref()
            .into_indexed_iter()
            .map(|(_, pid)| pid.is_some())
            .collect();
        let mut lost_here = 0;
        for ((_, holder), included) in set.iter().zip(lanes.iter()) {
            lanes_total += 1;
            committed += u64::from(*included);
            let Some(holder) = holder else {
                continue;
            };
            occupied += 1;
            let id = u64::from(holder);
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
    // node finalized, the tail after the measured slots included (a slot
    // missing at a node that jumped still cost its messages)
    let finalized_run: std::collections::BTreeSet<Slot> = correct
        .iter()
        .flat_map(|id| ledgers[id].keys().copied())
        .collect();
    let per_slot = finalized_run.len().max(1) as f64;
    let mut by_kind: BTreeMap<&'static str, KindTraffic> = BTreeMap::new();
    for id in 0..scenario.n {
        swarm.with_node(&NodeId::dummy(id), |node| {
            for (kind, traffic) in node.traffic() {
                let sum = by_kind.entry(kind).or_default();
                sum.sent = sum.sent.plus(traffic.sent);
                sum.delivered = sum.delivered.plus(traffic.delivered);
                sum.discarded = sum.discarded.plus(traffic.discarded);
            }
        });
    }
    let total = by_kind
        .values()
        .fold(KindTraffic::default(), |sum, t| KindTraffic {
            sent: sum.sent.plus(t.sent),
            delivered: sum.delivered.plus(t.delivered),
            discarded: sum.discarded.plus(t.discarded),
        });
    let traffic: serde_json::Map<String, Value> = by_kind
        .iter()
        .map(|(kind, traffic)| (kind.to_string(), traffic_json(traffic, per_slot)))
        .collect();

    let mut signatures = serde_json::Map::new();
    let (mut signs, mut verifies) = (0u64, 0u64);
    for count in &outcome.signatures {
        let key = format!("{}/{}/{}", count.scheme, count.domain, count.op.name());
        signatures.insert(key, json!(count.count));
        match count.op {
            monad_pq_chorus::sig::meter::SigOp::Sign => signs += count.count,
            monad_pq_chorus::sig::meter::SigOp::Verify => verifies += count.count,
            _ => {}
        }
    }

    let mut evidence: BTreeMap<String, u64> = BTreeMap::new();
    for id in &correct {
        swarm.with_node(&NodeId::dummy(*id), |node| {
            for (_, found) in node.evidence() {
                let name = format!("{found:?}");
                let name = name
                    .split([' ', '{', '('])
                    .next()
                    .unwrap_or("?")
                    .to_string();
                *evidence.entry(name).or_default() += 1;
            }
        });
    }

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
    let by_path: serde_json::Map<String, Value> = latencies_by_path
        .iter_mut()
        .map(|(path, values)| (path.to_string(), percentiles(values)))
        .collect();
    let virtual_secs = ms(signed_nanos(
        scenario
            .deadline(slots)
            .checked_add_delta(monad_mcp_common::TimestampDelta::from_millis(
                scenario.tail_ms,
            ))
            .unwrap(),
    )) / 1e3;
    let wall_ms = outcome.wall.as_secs_f64() * 1e3;

    // payload bytes sent per validator and second of virtual time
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
    let json = json!({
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
            "sig": sig_name(scenario.sig),
            "delta_ms": scenario.delta_ms,
            "tau_ms": scenario.tau_ms,
            "lead_ms": scenario.lead_ms,
            "payload_bytes": scenario.payload_bytes,
            "operators": operators_json(scenario),
            "repeater_ms": scenario.repeater_ms,
            "on_time_ms": scenario.on_time_ms,
            "network": scenario.network_json(),
            "engine": outcome.engine,
            "loss": scenario.loss,
            "partitions": partitions,
            "mute": scenario.mute,
            "silent_proposers": scenario.silent_proposers,
            "selective": scenario.selective,
            "equivocator": scenario.equivocator.as_ref().map(|(id, ..)| id),
            "restarts": scenario.restarts.iter().map(|(id, crash, boot)| json!([id, ms(signed_nanos(*crash)), ms(signed_nanos(*boot))])).collect::<Vec<_>>(),
            "late": scenario.late.iter().map(|(id, boot)| json!([id, ms(signed_nanos(*boot))])).collect::<Vec<_>>(),
            "faulty": faulty,
        },
        "agreement": true,
        "slots": {
            "scheduled": slots,
            "finalized_all": finalized_all,
            "finalized_any": finalized_any,
            "complete_all": complete_all,
            "nonempty": nonempty_slots,
            "empty": empty_slots,
            "on_time_all": on_time,
        },
        "paths": paths,
        "path_fraction": paths.iter().map(|(path, count)| (path.to_string(), json!(round(100.0 * *count as f64 / node_slots)))).collect::<serde_json::Map<_, _>>(),
        "coda_views": coda_views.iter().map(|(view, count)| (view.to_string(), json!(count))).collect::<serde_json::Map<_, _>>(),
        "gaps_max": max_of("gaps"),
        "missing_max": max_of("missing"),
        "payloadless_max": max_of("payloadless"),
        "lanes": lanes,
        "phases": outcome.phases,
        "max_open": max_of("max_open"),
        "max_fallback": max_of("max_fallback"),
        "cap_jumps_max": max_of("cap_jumps"),
        "closed_uncompleted_max": max_of("closed_uncompleted"),
        "latency_ms": latency_json,
        "latency_ms_by_path": by_path,
        "recovery": recovery,
        "timing": timing,
        "traffic": {
            "per_slot_divisor": per_slot,
            "total": traffic_json(&total, per_slot),
            "sent_mbps_per_node": (mbps_per_node * 1e3).round() / 1e3,
            "by_kind": traffic,
        },
        "signatures": {
            "enabled": monad_pq_chorus::sig::meter::ENABLED,
            "sign": signs,
            "verify": verifies,
            "sign_per_slot": round(signs as f64 / per_slot),
            "verify_per_slot": round(verifies as f64 / per_slot),
            "by_key": signatures,
        },
        "evidence": evidence,
        "equivocated_slots": outcome.equivocated.lock().unwrap().len(),
        "nodes": nodes,
        "virtual_s": round(virtual_secs),
        "wall_ms": round(wall_ms),
    });
    let file = format!(
        "{}--n{}-{}-seed{}.json",
        scenario.name().replace(['/', ' '], "_"),
        scenario.n,
        sig_name(scenario.sig),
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
        "| scenario | n | sig | seed | fin all/S | non-empty | fast/coda/gadget % | gaps | missing | lat p50/p99/max ms | recovery ms | resume ms | 1st on-time ms | max open | jumps | msgs/slot | KB/slot | Mb/s/node | sign/verify per slot | wall s |"
    );
    println!("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|");
    for record in records {
        let j = &record.json;
        let p = &j["params"];
        let frac = |path: &str| fmt_opt(&j["path_fraction"].get(path).cloned().unwrap_or(json!(0)));
        let lat = &j["latency_ms"];
        let rec = &j["recovery"];
        let get = |v: &Value, k: &str| fmt_opt(v.get(k).unwrap_or(&Value::Null));
        let total = &j["traffic"]["total"];
        println!(
            "| {} | {} | {} | {} | {}/{} | {} | {}/{}/{} | {} | {} | {}/{}/{} | {} | {} | {} | {} | {} | {} | {:.1} | {} | {}/{} | {:.1} |",
            record.name,
            p["n"],
            p["sig"].as_str().unwrap_or("?"),
            p["seed"],
            j["slots"]["finalized_all"],
            j["slots"]["scheduled"],
            j["slots"]["nonempty"],
            frac("fast"),
            frac("coda"),
            frac("gadget"),
            j["gaps_max"],
            j["missing_max"],
            get(lat, "p50"),
            get(lat, "p99"),
            get(lat, "max"),
            get(rec, "recovery_ms"),
            get(rec, "resume_ms"),
            get(rec, "first_on_time_ms"),
            j["max_open"],
            j["cap_jumps_max"],
            fmt_opt(&total["sent_messages_per_slot"]),
            total["sent_bytes_per_slot"].as_f64().unwrap_or(0.0) / 1024.0,
            fmt_opt(&j["traffic"]["sent_mbps_per_node"]),
            fmt_opt(&j["signatures"]["sign_per_slot"]),
            fmt_opt(&j["signatures"]["verify_per_slot"]),
            j["wall_ms"].as_f64().unwrap_or(0.0) / 1e3,
        );
    }
    println!();
}
