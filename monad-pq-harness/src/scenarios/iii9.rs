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

//! III.9: SIGKILL node 2 after it has participated, delete its `pq-booted`
//! marker and restart it. Characterize whether it votes again, differently,
//! in slots it acted in before the crash, and whether evidence catches it.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
};

use monad_pq_harness::{
    run::{Run, RunOpts, SLOT_NS},
    timeline::unix_nanos,
};
use serde_json::{Value, json};

const NODE: usize = 2;

type Votes = BTreeMap<(u64, String), (BTreeSet<String>, u128)>;

fn sent_votes(run: &Run, incarnation: u32) -> (Votes, u64) {
    let mut votes = Votes::new();
    let mut suppressed = 0;
    for event in run.node_events("vote") {
        if event.node != NODE || event.incarnation != incarnation {
            continue;
        }
        let v = &event.value;
        if v["sent"] != true {
            suppressed += 1;
            continue;
        }
        let key = (
            v["slot"].as_u64().unwrap_or_default(),
            v["kind"].as_str().unwrap_or("?").to_string(),
        );
        let at: u128 = v["now_ns"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or_default();
        let entry = votes.entry(key).or_insert((BTreeSet::new(), u128::MAX));
        entry.0.insert(v["hash"].as_str().unwrap_or("").to_string());
        entry.1 = entry.1.min(at);
    }
    (votes, suppressed)
}

pub fn run(opts: RunOpts, kill_slot: u64, keep_marker: bool) -> Result<Value, String> {
    let slots = opts.slots;
    let mut run = Run::start(opts)?;
    run.wait_slot(kill_slot);
    run.kill(NODE);
    let killed_ns = unix_nanos();
    let marker = run.ledger_dir(NODE).join("pq-booted");
    let marker_existed = marker.exists();
    if !keep_marker {
        fs::remove_file(&marker).map_err(|e| format!("remove marker: {e}"))?;
        run.timeline
            .record("harness", json!({"ev": "marker_deleted", "node": NODE}));
    }
    run.restart(NODE)?;
    let restarted_ns = unix_nanos();
    run.wait_slot(slots + 2);
    let (before, _) = sent_votes(&run, 0);
    let (after, suppressed_after) = sent_votes(&run, 1);
    let mut summary = run.finish();
    let mut peers_final: BTreeMap<u64, (usize, u128)> = BTreeMap::new();
    for event in run.node_events("fin") {
        if event.node == NODE {
            continue;
        }
        let at: u128 = event.value["at_ns"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or_default();
        let entry = peers_final
            .entry(event.value["slot"].as_u64().unwrap_or_default())
            .or_default();
        entry.0 += 1;
        entry.1 = entry.1.max(at);
    }
    let peers = run.opts.n - 1;

    let slot_at = |ns: u128| ((ns.saturating_sub(run.genesis_ns)) / SLOT_NS) as u64;
    let restart_slot = slot_at(restarted_ns);
    let mut revoted = Vec::new();
    let mut conflicting = Vec::new();
    let mut conflicting_while_open = Vec::new();
    for (key, (hashes, revoted_at)) in &after {
        if let Some((earlier, _)) = before.get(key) {
            revoted.push(json!([key.0, key.1]));
            if hashes != earlier {
                conflicting.push(
                    json!({"slot": key.0, "kind": key.1, "before": earlier, "after": hashes}),
                );
                let closed = peers_final
                    .get(&key.0)
                    .is_some_and(|(count, last)| *count == peers && last < revoted_at);
                if !closed {
                    conflicting_while_open.push(json!([key.0, key.1]));
                }
            }
        }
    }
    let open_at_restart: BTreeSet<u64> = before
        .keys()
        .map(|k| k.0)
        .filter(|s| *s >= restart_slot)
        .collect();
    let after_hashes: BTreeSet<&String> = after.values().flat_map(|(h, _)| h).collect();
    let log = fs::read_to_string(run.dir.join(format!("node-{NODE}.log"))).unwrap_or_default();
    let evidence_against: Vec<Value> = summary["evidence"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|e| e["culprit"] == NODE)
        .collect();
    summary["iii9"] = json!({
        "node": NODE,
        "marker_deleted": !keep_marker,
        "marker_existed_at_kill": marker_existed,
        "kill_slot": slot_at(killed_ns),
        "restart_slot": restart_slot,
        "downtime_ms": (restarted_ns - killed_ns) as f64 / 1e6,
        "slots_voted_before_crash": before.keys().map(|k| k.0).collect::<BTreeSet<_>>().len(),
        "highest_slot_voted_before_crash": before.keys().map(|k| k.0).max(),
        "pre_crash_voted_slots_at_or_after_restart_slot": open_at_restart.len(),
        "slots_voted_after_restart": after.keys().map(|k| k.0).collect::<BTreeSet<_>>().len(),
        "lowest_slot_voted_after_restart": after.keys().map(|k| k.0).min(),
        "votes_suppressed_by_guard_after_restart": suppressed_after,
        "revoted_slot_kinds": revoted.len(),
        "distinct_vote_bodies_after_restart": after_hashes.len(),
        "conflicting_revotes": conflicting.len(),
        "conflicting_examples": conflicting.iter().take(5).collect::<Vec<_>>(),
        "conflicting_revotes_before_all_peers_finalized": conflicting_while_open,
        "dangerous_window_reached": !conflicting_while_open.is_empty(),
        "evidence_against_node": evidence_against,
        "log_first_boot_lines": log.matches("first boot: no guard").count(),
        "log_guard_lines": log.matches("restart: boot guard until").count(),
        "restart_class": if run.opts.in_process.is_some() {
            "unsupported: in-process restart reuses the node's dirs without joining its writers"
        } else {
            "native"
        },
    });
    Ok(summary)
}
