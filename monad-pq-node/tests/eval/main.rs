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

//! The evaluation suite: whole PQ validators with the real DA on the
//! deterministic simulator, in virtual time, one JSON record per run. See
//! README.md. Run with
//! `cargo test --release -p monad-pq-node --test eval -- --nocapture --test-threads 1`.

// the scenario harness and the equivocating proposer, shared with
// tests/scenarios
#[path = "../scenarios/equivocator.rs"]
mod equivocator;
#[path = "../scenarios/harness.rs"]
mod harness;

mod adapter;
mod metrics;
mod params;
mod run;
mod scenarios;
