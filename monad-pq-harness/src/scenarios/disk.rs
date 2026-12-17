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

//! Storage-fault feasibility (III.35/36): from a slot on, node 1's writes
//! under its ledger dir fail with ENOSPC through an LD_PRELOAD shim. Does
//! the node notice, and does it keep finalizing?

use std::{fs, path::PathBuf};

use monad_pq_harness::run::{Run, RunOpts};
use serde_json::{Value, json};

const NODE: usize = 1;

fn stored_slots(ledger: &std::path::Path) -> usize {
    fs::read_dir(ledger.join("blocks")).map_or(0, |dir| {
        dir.filter_map(Result::ok)
            .filter(|e| !e.file_name().to_string_lossy().starts_with('.'))
            .count()
    })
}

pub fn run(mut opts: RunOpts, fail_slot: u64, shim: PathBuf) -> Result<Value, String> {
    let shim = fs::canonicalize(&shim).map_err(|e| format!("--shim {}: {e}", shim.display()))?;
    opts.fail_writes = Some((NODE, shim));
    let slots = opts.slots;
    let mut run = Run::start(opts)?;
    run.wait_slot(fail_slot);
    let stored_before = stored_slots(&run.ledger_dir(NODE));
    fs::write(run.fail_trigger(NODE), b"").map_err(|e| e.to_string())?;
    run.timeline
        .record("harness", json!({"ev": "writes_failing", "node": NODE}));
    run.wait_slot(slots + 2);
    let mut summary = run.finish();
    let stored: Vec<usize> = (0..run.opts.n)
        .map(|i| stored_slots(&run.ledger_dir(i)))
        .collect();
    let fins_after = run
        .node_events("fin")
        .iter()
        .filter(|e| e.node == NODE && e.value["slot"].as_u64().is_some_and(|s| s > fail_slot))
        .count();
    let log = fs::read_to_string(run.dir.join(format!("node-{NODE}.log"))).unwrap_or_default();
    let first_error = log
        .lines()
        .find(|l| l.contains("ledger write failed"))
        .map(str::to_string);
    summary["disk"] = json!({
        "node": NODE,
        "fail_slot": fail_slot,
        "stored_slots_at_trigger": stored_before,
        "stored_slots_per_node_at_end": stored,
        "finalized_after_trigger_via_tap": fins_after,
        "log_ledger_write_failed": log.matches("ledger write failed").count(),
        "log_evidence_errors": log.lines().filter(|l| l.contains("evidence") && l.contains("ERROR")).count(),
        "first_error_line": first_error,
    });
    Ok(summary)
}
