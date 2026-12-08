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

//! Quantum Cadence on a fixed slot schedule (`docs/pq-fixed-schedule.md`):
//! the gate, the decline book, the range messages and the runtime that
//! replaces the classic `CadenceRuntime` + conductor for the PQ client.

pub mod book;
pub mod gate;
pub mod interval;
pub mod message;
pub mod runtime;
mod timers;

pub use book::{BookLimits, DeclineBook};
pub use gate::{Gate, GateStep, Schedule};
pub use interval::{IntervalSet, KeptRanges, quorum_cover};
pub use message::{
    FixedScheduleWire, RangePathVote, RangeVote, ScheduleMessage, SignedRange, SlotRange,
};
pub use runtime::{
    FixedScheduleRuntime, Lifecycle, RuntimeStats, ScheduleConfig, ScheduleConfigError,
    ScheduleOutput, Start,
};
