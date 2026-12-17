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

//! Clean control: no faults; agreement, finality latency, ⊥/fallback rate.

use monad_pq_harness::run::{Run, RunOpts};
use serde_json::{Value, json};

pub fn run(opts: RunOpts) -> Result<Value, String> {
    let slots = opts.slots;
    let mut run = Run::start(opts)?;
    run.wait_slot(slots + 2);
    let mut summary = run.finish();
    if summary["agreement"]["disagreeing_slots"]
        .as_array()
        .is_some_and(|d| !d.is_empty())
    {
        return Err(format!("agreement violated: {summary}"));
    }
    if summary["exited_with_error"].as_u64().unwrap_or_default() > 0 {
        return Err(format!("a node died: {summary}"));
    }
    let by_all = summary["agreement"]["slots_finalized_by_all"]
        .as_u64()
        .unwrap_or_default();
    summary["slots_short"] = json!(slots.saturating_sub(by_all));
    Ok(summary)
}
