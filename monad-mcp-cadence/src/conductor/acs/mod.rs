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

pub mod candidate_set;
pub mod mvba;
pub mod nop;
pub mod submission;
pub mod window_cert;

use std::hash::Hash;

use super::types::{self, Timestamp, TimestampDelta, ValidatorIndex, WindowId};

/// A protocol for Agreement on a Core Set, one instance per window
pub trait Acs {
    /// What one validator proposes
    type Input;
    /// What proves the outcome to anyone
    type Decision: WindowDecision<Context = Self::Context> + Clone;
    type Message;
    type Timer: Clone + Eq + Hash;
    type Context;

    fn new(ctx: &Self::Context, window: WindowId) -> Self;

    /// The validator whose valid submission to the instance of `window`
    /// `message` is. It takes no instance, so it holds for a decided window
    fn submitter(
        ctx: &Self::Context,
        window: WindowId,
        message: &Self::Message,
    ) -> Option<ValidatorIndex>;

    /// Propose the data to be included in the core set. At most one
    /// proposal is allowed for each Acs instance.
    fn propose(&mut self, input: Self::Input);

    /// Handle a message received over network
    fn handle_message(&mut self, sender: ValidatorIndex, message: Self::Message);

    /// Handle a timer scheduled through `AcsOutput::ScheduleTimer`
    fn handle_timer(&mut self, timer: Self::Timer);

    /// Stop the instance: it sends nothing afterwards
    fn abandon(&mut self);

    /// Query whether the ACS has made an decision
    fn decision(&self) -> Option<&Self::Decision>;

    /// Whether the instance is still broadcasting a submission of its own. A
    /// peer past the window answers such a submission with its certificate
    fn has_pending_submission(&self) -> bool;

    fn poll(&mut self) -> Option<AcsOutput<Self::Message, Self::Timer>>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcsOutput<M, T> {
    /// A message that needs to be broadcasted to all peers, including
    /// self.
    Broadcast(M),
    Unicast {
        to: ValidatorIndex,
        message: M,
    },
    /// Arming a timer again replaces its earlier arm.
    ScheduleTimer {
        duration: TimestampDelta,
        timer: T,
    },
}

/// What the conductor reads from an ACS decision
pub trait WindowDecision: Sized {
    type Context;

    fn window(&self) -> WindowId;

    /// The first deadline of the window before this one
    fn prev_first_deadline(&self) -> Timestamp;

    /// The window's first deadline. The caller must guarantee that the
    /// decision verified against `ctx`
    fn first_deadline(&self, ctx: &Self::Context) -> Timestamp;

    fn verify(&self, ctx: &Self::Context) -> bool;
}

/// A validator's estimate of the next window's first deadline, on top of the
/// first deadline of the window before it
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeadlineProposal {
    pub prev_deadline: Timestamp,
    pub deadline: Timestamp,
}
