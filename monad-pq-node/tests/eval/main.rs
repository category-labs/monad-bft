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

//! The evaluation suite: whole pq nodes with the real pq DA on the
//! deterministic simulator, in virtual time, one JSON record per run. See
//! README.md. Run with
//! `cargo test --release -p monad-pq-node --test eval -- --nocapture --test-threads 1`.

// the scenario harness, shared with tests/scenarios
#[allow(dead_code)]
#[path = "../scenarios/harness.rs"]
mod harness;
#[allow(dead_code)]
#[path = "../scenarios/tamper.rs"]
mod tamper;

mod adapter;
mod byzantine;
mod metrics;
mod params;
mod run;
mod scenarios;
