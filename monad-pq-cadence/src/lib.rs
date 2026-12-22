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

//! Cadence of the Quantum Cadence validator: Quantum Chorus slot consensus
//! (paper Alg. 1) with Coda as its fallback, under a conductor, behind
//! monad_pq_api::Component. Deviations are tagged `deviation(F-*/P-*)` and
//! indexed in docs/pq-node-api/findings.md.

mod cadence;
pub mod conductor;
mod halting;
mod message;
pub mod persist;
mod runtime;
pub mod slot;
mod slot_manager;
#[cfg(test)]
mod tests;
mod timers;
mod window;

pub use self::{
    cadence::{Cadence, CadenceConfig},
    message::{CadenceWireMsg, LaneMessage, PathEntry, SlotCodaMessage, WindowMessage},
};
