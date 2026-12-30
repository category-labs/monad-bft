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

//! One-shot Coda, a signature-free Byzantine agreement, as a sans-IO state
//! machine. A [`Rule`] makes it decide one value exactly (the fallback of a
//! slot) or a value in the range of the inputs (the Conductor's deadlines).

mod coda;
#[cfg(test)]
mod diff_tests;
mod message;
mod quorum;
#[cfg(test)]
mod reference;
mod rule;
#[cfg(test)]
mod tests;

pub use self::{
    coda::{Coda, CodaConfig, CodaOutput, VIEW_TIMEOUT},
    message::{Choice, CodaMessage, CodaPersist, CountedVote, DUMMY_VIEW, Step, View},
    quorum::{MultiPool, Quorums, StrongAgreement, VotePool, WeakAgreement},
    rule::{CodaValue, Exact, InRange, Rule},
};
