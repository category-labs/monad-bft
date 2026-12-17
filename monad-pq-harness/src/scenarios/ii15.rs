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

//! II.15: the mux drops the final fragment of every fragmented message to
//! one victim. The three "lost in node" counts per link show where the
//! messages die: mux-delivered, tap-received, decoded-emitted.

use std::sync::Arc;

use monad_pq_harness::{
    mux::{Frame, Verdict},
    run::{Run, RunOpts},
};
use serde_json::{Value, json};

const VICTIM: usize = 3;

pub fn run(mut opts: RunOpts) -> Result<Value, String> {
    if !opts.ml_dsa {
        return Err("II.15 is vacuous without ML-DSA: nothing fragments".into());
    }
    opts.rule = Some(Arc::new(|frame: &Frame| match frame.fragment {
        Some((_, idx, count)) if frame.to == VICTIM && idx + 1 == count => Verdict::Drop,
        _ => Verdict::Deliver,
    }));
    let slots = opts.slots;
    let mut run = Run::start(opts)?;
    run.wait_slot(slots + 2);
    let mut summary = run.finish();
    let tap = run.last_counts();
    let links = summary["mux"]["links"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let mux_link = |from: usize, to: usize| {
        links
            .iter()
            .find(|l| l["from"] == from && l["to"] == to)
            .cloned()
            .unwrap_or(Value::Null)
    };
    let three = |from: usize, to: usize| {
        let mux = mux_link(from, to);
        let tap = tap
            .get(&(to, 0))
            .map(|l| l[from.to_string()].clone())
            .unwrap_or(Value::Null);
        let started = tap["first_fragments_in"].as_u64().unwrap_or_default();
        let reassembled = tap["decoded_from_fragments"].as_u64().unwrap_or_default();
        json!({
            "link": format!("{from}->{to}"),
            "mux_received": mux["received"],
            "mux_delivered": mux["delivered"],
            "mux_dropped": mux["dropped"],
            "mux_fragments_delivered": mux["fragments_delivered"],
            "tap_frames_received": tap["frames_in"],
            "tap_fragments_received": tap["fragments_in"],
            "tap_fragmented_messages_started": started,
            "tap_last_fragments_received": tap["last_fragments_in"],
            "decoded_emitted": tap["decoded"],
            "decoded_from_fragments": reassembled,
            "in_node_lost_fragmented_messages": started.saturating_sub(reassembled),
            "transport_kernel_loss_frames": mux["delivered"].as_u64().unwrap_or_default().saturating_sub(tap["frames_in"].as_u64().unwrap_or_default()),
        })
    };
    let activations: u64 = (0..VICTIM)
        .map(|from| {
            mux_link(from, VICTIM)["dropped"]
                .as_u64()
                .unwrap_or_default()
        })
        .sum();
    summary["ii15"] = json!({
        "victim": VICTIM,
        "rule_activations": activations,
        "victim_links": (0..VICTIM).map(|from| three(from, VICTIM)).collect::<Vec<_>>(),
        "control_links": [three(0, 1), three(VICTIM, 0)],
        "vacuous": activations == 0,
    });
    Ok(summary)
}
