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

//! Whole pq-node scenarios on the deterministic simulator, with the real
//! pq DA (§14.4). MCP_SIM_THREADS=n runs them on the parallel engine.

mod boot_guard;
mod byzantine_cap;
mod cap_jump;
mod equivocation;
mod forwarding;
mod harness;
mod loss;
mod metering;
mod ml_dsa;
mod mute;
mod partition;
mod priority;
mod reproducers;
mod tamper;
mod wan;
